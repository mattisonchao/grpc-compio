//! The interceptor examples end to end: the metrics interceptor counts and
//! times calls that end every way, and the auth interceptor sends its token and
//! retries an opening that fails. Runs on compio and on compio-sim.

use std::cell::Cell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{ClientInterceptor, ClientNext};
use grpc_compio::{Code, Request, Response, Status, rt};
use skill_interceptors_and_observers::{BearerAuth, CallMetrics};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Echo answers with the `authorization` it got; Fail fails; Sleep sleeps.
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    let auth = req
                        .metadata()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    Ok(Response::new(Msg { text: auth }))
                })
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req: Request<Msg>| async {
                    Err::<Response<Msg>, _>(Status::not_found("nothing"))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                grpc.unary(call, |_req: Request<Msg>| async {
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(Msg::default()))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// A one-shot stop signal.
#[derive(Clone, Default)]
struct Stop(Rc<(Cell<bool>, Cell<Option<Waker>>)>);

impl Stop {
    fn fire(&self) {
        self.0.0.set(true);
        if let Some(w) = self.0.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            if self.0.0.get() {
                Poll::Ready(())
            } else {
                self.0.1.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await;
    }
}

async fn serve(server: Server) -> (std::net::SocketAddr, Stop, rt::JoinHandle<()>) {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Stop::default();
    let mut server = server;
    let router = server.add_service(Svc);
    let wait = stop.clone().wait();
    let serving = rt::spawn(async move {
        router
            .listener(listener)
            .serve_with_shutdown(wait)
            .await
            .unwrap()
    });
    (addr, stop, serving)
}

fn call(path: &str) -> (Request<Msg>, &str) {
    (Request::new(Msg::default()), path)
}

#[test]
fn metrics_count_and_time_every_call() {
    rt::test(|| async {
        let metrics = CallMetrics::default();
        let quick = Server::builder().interceptor(metrics.clone());
        // A server of its own for the call that sleeps: on a busy machine a
        // quick call can take longer than the cap too.
        let capped = Server::builder()
            .timeout(Duration::from_millis(50))
            .interceptor(metrics.clone());
        let (quick, capped) = (serve(quick).await, serve(capped).await);
        for (server, path, code) in [
            (&quick, "/test.Svc/Echo", Code::Ok),
            (&quick, "/test.Svc/Echo", Code::Ok),
            (&quick, "/test.Svc/Fail", Code::NotFound),
            (&capped, "/test.Svc/Sleep", Code::DeadlineExceeded),
        ] {
            let endpoint = Endpoint::from_shared(format!("http://{}", server.0));
            let client = Client::new(endpoint.unwrap().connect_lazy());
            let (req, path) = call(path);
            let ended = client.unary(req, path, Codec::default()).await;
            let ended = ended.map_or_else(|status| status.code(), |_| Code::Ok);
            assert_eq!(ended, code, "{path}");
        }
        rt::sleep(Duration::from_millis(20)).await;
        let stats = metrics.snapshot();
        assert_eq!(stats["/test.Svc/Echo"].by_code[&Code::Ok], 2);
        assert_eq!(stats["/test.Svc/Fail"].by_code[&Code::NotFound], 1);
        // Cut short by the deadline, and still counted once.
        let sleep = &stats["/test.Svc/Sleep"];
        assert_eq!(sleep.by_code[&Code::DeadlineExceeded], 1);
        // It waited about the server's 50 ms cap. The deadline counts from
        // when the request arrived, a little before the interceptor's clock
        // starts, so the time measured can be just under 50 ms; a fast call
        // takes far less than 25.
        assert!(sleep.slowest >= Duration::from_millis(25), "{sleep:?}");
        assert!(sleep.slowest < Duration::from_secs(5), "{sleep:?}");
        for (_, stop, serving) in [quick, capped] {
            stop.fire();
            serving.await.unwrap();
        }
    });
}

#[test]
fn bearer_auth_sends_its_token() {
    rt::test(|| async {
        let (addr, stop, serving) = serve(Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy()
            .interceptor(BearerAuth::new("secret"));
        let client = Client::new(channel);
        let (req, path) = call("/test.Svc/Echo");
        let reply = client.unary(req, path, Codec::default()).await.unwrap();
        assert_eq!(reply.into_inner().text, "Bearer secret");
        stop.fire();
        serving.await.unwrap();
    });
}

/// Counts the openings that pass it, under the auth interceptor.
struct CountOpenings(Rc<Cell<u32>>);

impl ClientInterceptor for CountOpenings {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<grpc_compio::client::ClientStream, Status> {
        self.0.set(self.0.get() + 1);
        assert_eq!(request.metadata().get("authorization").unwrap(), "Bearer t");
        next.run(path, request).await
    }
}

#[test]
fn bearer_auth_retries_an_opening_that_fails_unavailable() {
    rt::test(|| async {
        // Nothing listens on port 1: every opening fails UNAVAILABLE.
        let addr = "127.0.0.1:1";
        let openings = Rc::new(Cell::new(0));
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy()
            .interceptor(BearerAuth::new("t").retries(2))
            .interceptor(CountOpenings(openings.clone()));
        let client = Client::new(channel);
        let (req, path) = call("/test.Svc/Echo");
        let err = client.unary(req, path, Codec::default()).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert_eq!(openings.get(), 3, "one opening and two retries");
    });
}
