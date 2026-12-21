//! PerCore routing to owners, and layers that run once on the core a call is handed to.

use super::*;

/// With every core on one shared port, the kernel picks the accepting core;
/// every call still runs on its owner, through `PerCore::serve` and its
/// threads.
#[test]
fn serve_per_core_routes_to_the_owner() {
    const N: u32 = 4;

    fn per_core(core: Core) -> grpc_compio::server::Router {
        Server::builder()
            .core(&core)
            .route_by(HashPlacement::new(core.count()), shard_router)
            .add_service(Shard {
                core: core.id().get(),
            })
    }

    /// Calls over many connections, each answered by its key's owner.
    async fn calls_run_on_their_owner(addr: SocketAddr) {
        let placement = HashPlacement::new(N);
        for conn in 0..16u64 {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let c = Client::new(endpoint.connect_lazy());
            for key in conn * 8..conn * 8 + 8 {
                let (text, hinted) = where_is(&c, Some(key)).await.unwrap();
                let (core, ran_on) = text.split_once('/').unwrap();
                let owner = placement.owner(key).get();
                assert_eq!(core, owner.to_string());
                assert_eq!(ran_on, format!("grpc-compio-core-{owner}"));
                assert_eq!(hinted, Some(owner));
            }
            c.inner().close();
        }
    }

    {
        let server = grpc_compio::server::PerCore::new(N as usize)
            .serve("127.0.0.1:0".parse().unwrap(), per_core)
            .unwrap();
        let addr = server.local_addr().unwrap();
        let stats = server.stats();
        rt::block_on(calls_run_on_their_owner(addr));
        // Every core counts what it handed on and what it was handed.
        let cores: Vec<_> = stats.cores().collect();
        assert_eq!(cores.len(), N as usize);
        let out: u64 = cores.iter().map(|core| core.routed_out).sum();
        let into: u64 = cores.iter().map(|core| core.routed_in).sum();
        assert_eq!(out, into, "{cores:?}");
        assert!(
            out > 0,
            "some calls were accepted away from their owner: {cores:?}"
        );
        assert!(cores.iter().all(|core| core.cpu.is_none()));
        // A connection is counted on its core while it is served.
        rt::block_on(async {
            let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
            let c = Client::new(endpoint.connect_lazy());
            where_is(&c, Some(0)).await.unwrap();
            let open: u64 = stats.cores().map(|core| core.connections).sum();
            assert!(open >= 1, "{stats:?}");
            c.inner().close();
        });
        server.shutdown();
        server.join().unwrap();
        // Readable after the server is gone: nothing open any more.
        for core in stats.cores() {
            assert_eq!((core.connections, core.calls_in_flight), (0, 0), "{core:?}");
        }
    }
}

/// What the layered cluster's hooks saw, on every core.
static HOPS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Attaches a [`HopHook`] to every call.
struct HopLayer;

impl grpc_compio::service::Layer for HopLayer {
    async fn call(&self, mut call: Call, next: grpc_compio::service::Next<'_>) -> Status {
        let method = call.path().to_owned();
        HOPS.lock().unwrap().push(format!("{method} start"));
        call.hook(HopHook(method));
        next.run(call).await
    }
}

/// Logs the core each response came from and the end of the call.
struct HopHook(String);

impl grpc_compio::service::CallHook for HopHook {
    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        use prost::Message as _;
        let text = Msg::decode(message.clone()).unwrap().text;
        let core = text.split('/').next().unwrap().to_owned();
        HOPS.lock().unwrap().push(format!("{} from {core}", self.0));
        Ok(message)
    }

    fn on_end(&self, status: &mut Status) {
        HOPS.lock()
            .unwrap()
            .push(format!("{} end {:?}", self.0, status.code()));
    }
}

fn layered(server: Server) -> Server {
    server.layer(HopLayer)
}

/// What the hooks logged for calls to `method`.
fn logged(method: &str) -> Vec<String> {
    HOPS.lock()
        .unwrap()
        .iter()
        .filter(|e| e.starts_with(method))
        .cloned()
        .collect()
}

/// Waits until the log for `method` has an entry containing `what`, and
/// gives the log for it. The 10 s bound only stops a hang; nothing depends
/// on how long a step takes (#153).
async fn hops_until(method: &str, what: &str) -> Vec<String> {
    rt::timeout(Duration::from_secs(10), async {
        loop {
            let log = logged(method);
            if log.iter().any(|e| e.contains(what)) {
                return log;
            }
            rt::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {what:?} for {method}: {:?}", logged(method)))
}

/// A call handed to another core runs that core's layers, once, and its
/// hooks end once, however the call ends.
///
/// It waits on what the hooks log, not on time: a call is ended only once
/// core 1's layer has seen it. (A client deadline that could fire while the
/// call was still being handed over failed it under a slow coverage build:
/// the call then ended before core 1's layer ran, so no hook ever ended,
/// #153.) Whether a hook ended twice is checked once the cluster has
/// stopped and every call is over, rather than after a pause.
#[test]
fn layers_run_once_on_the_core_a_call_is_handed_to() {
    rt::test(|| async {
        HOPS.lock().unwrap().clear();
        let cluster = Cluster::hashed(2, layered).await;
        let key = HashPlacement::new(2).key_on(1);
        let c = cluster.client(0);
        c.inner().ready().await.unwrap();

        assert_from(&where_is(&c, Some(key)).await.unwrap().0, 1);
        assert_eq!(
            hops_until("/test.Shard/Where", " end ").await,
            [
                "/test.Shard/Where start",
                "/test.Shard/Where from 1",
                "/test.Shard/Where end Ok"
            ]
        );

        // A call that never answers, ended by the client once core 1's
        // layer has it: its hook ends once.
        let sleeping = rt::spawn({
            let c = c.clone();
            async move {
                c.unary(keyed(msg(0), key), "/test.Shard/Sleep", Codec::default())
                    .await
            }
        });
        hops_until("/test.Shard/Sleep", " start").await;
        drop(sleeping);
        let ended = hops_until("/test.Shard/Sleep", " end ").await;
        assert_eq!(
            ended,
            ["/test.Shard/Sleep start", "/test.Shard/Sleep end Cancelled"]
        );

        let resp = c
            .server_streaming(keyed(msg(0), key), "/test.Shard/Ticks", Codec::default())
            .await
            .unwrap();
        let mut ticks = resp.into_inner();
        ticks.message().await.unwrap().unwrap();
        drop(ticks);
        let ended = hops_until("/test.Shard/Ticks", " end ").await;
        assert_eq!(
            ended.last().unwrap(),
            "/test.Shard/Ticks end Cancelled",
            "{ended:?}"
        );
        assert!(ended.iter().all(|e| !e.contains(" from 0")), "{ended:?}");

        c.inner().close();
        cluster.stop().await;
        // Every call is over: each ran core 1's layer once, and its hooks
        // ended once.
        for method in [
            "/test.Shard/Where",
            "/test.Shard/Sleep",
            "/test.Shard/Ticks",
        ] {
            let log = logged(method);
            let count = |what: &str| log.iter().filter(|e| e.contains(what)).count();
            assert_eq!((count(" start"), count(" end ")), (1, 1), "{log:?}");
        }
    });
}
