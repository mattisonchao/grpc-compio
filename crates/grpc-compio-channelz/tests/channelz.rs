//! The channelz service end to end: a client calls a live server that
//! reports to channelz and serves it. Runs on compio and on
//! compio-sim.

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};

use grpc_compio::ConnectivityState;
use grpc_compio::channelz::{Channelz, TrackedChannel};
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt;
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request};
use grpc_compio_channelz::admin::add_admin_services;
use grpc_compio_channelz::pb::{
    self, GetChannelRequest, GetServerRequest, GetServerSocketsRequest, GetServersRequest,
    GetSocketRequest, GetSubchannelRequest, GetTopChannelsRequest,
};
use grpc_compio_channelz::{ChannelzClient, ChannelzService};

/// A one-shot signal, for shutting a server down.
#[derive(Clone, Default)]
struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

struct Running {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    fn target(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// A channel to the server that `channelz` tracks.
    fn tracked(&self, channelz: &Channelz) -> TrackedChannel<Channel> {
        let endpoint = Endpoint::from_shared(self.target()).unwrap();
        channelz.track(self.target(), endpoint.connect_lazy())
    }

    /// A channelz client on a channel that `channelz` tracks.
    fn client(&self, channelz: &Channelz) -> ChannelzClient<TrackedChannel<Channel>> {
        ChannelzClient::new(self.tracked(channelz))
    }
}

/// Serves channelz with the admin helper, on this core, on a free port.
async fn start_admin(channelz: &Channelz) -> Running {
    start(add_admin_services(Server::builder(), channelz)).await
}

async fn start(router: grpc_compio::server::Router) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

fn servers_from(start: i64, max: i64) -> GetServersRequest {
    GetServersRequest {
        start_server_id: start,
        max_results: max,
    }
}

#[test]
fn get_servers_and_top_channels_from_a_live_server() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = server.client(&channelz);

        let servers = client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        assert!(servers.end);
        assert_eq!(servers.server.len(), 1);
        let reported = &servers.server[0];
        let server_ref = reported.r#ref.as_ref().unwrap();
        assert!(server_ref.server_id > 0);
        assert_eq!(server_ref.name, server.addr.to_string());
        // This call itself has started.
        let data = reported.data.as_ref().unwrap();
        assert_eq!(data.calls_started, 1);
        assert!(data.last_call_started_timestamp.is_some());
        assert_eq!(reported.listen_socket.len(), 1);

        let top = client
            .get_top_channels(GetTopChannelsRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert!(top.end);
        assert_eq!(top.channel.len(), 1);
        let channel = &top.channel[0];
        let data = channel.data.as_ref().unwrap();
        assert_eq!(data.target, server.target());
        assert_eq!(
            data.state.as_ref().unwrap().state(),
            pb::channel_connectivity_state::State::Ready
        );
        // GetServers ended with OK; this call is still open.
        assert_eq!(data.calls_started, 2);
        assert_eq!(data.calls_succeeded, 1);
        assert_eq!(data.calls_failed, 0);

        // The server saw both calls end well.
        let server_id = server_ref.server_id;
        let reported = client
            .get_server(GetServerRequest { server_id })
            .await
            .unwrap()
            .into_inner()
            .server
            .unwrap();
        let data = reported.data.unwrap();
        assert_eq!((data.calls_started, data.calls_succeeded), (3, 2));

        // The listening socket is a socket, with the server's address.
        let listen_id = reported.listen_socket[0].socket_id;
        let listen = client
            .get_socket(GetSocketRequest {
                socket_id: listen_id,
                summary: false,
            })
            .await
            .unwrap()
            .into_inner()
            .socket
            .unwrap();
        assert_eq!(address(listen.local.as_ref()), Some(server.addr));
        assert!(listen.remote.is_none());

        server.shutdown().await;
    });
}

/// The socket address of a channelz address.
fn address(address: Option<&pb::Address>) -> Option<SocketAddr> {
    match address?.address.as_ref()? {
        pb::address::Address::TcpipAddress(tcp) => {
            let ip: std::net::IpAddr = match tcp.ip_address.len() {
                4 => <[u8; 4]>::try_from(&tcp.ip_address[..]).ok()?.into(),
                16 => <[u8; 16]>::try_from(&tcp.ip_address[..]).ok()?.into(),
                _ => return None,
            };
            Some(SocketAddr::new(ip, u16::try_from(tcp.port).ok()?))
        }
        _ => None,
    }
}

#[test]
fn server_sockets_count_streams_and_messages() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let tracked = server.tracked(&channelz);
        let client = ChannelzClient::new(tracked.clone());

        let servers = client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        let server_id = servers.server[0].r#ref.as_ref().unwrap().server_id;
        let sockets = client
            .get_server_sockets(GetServerSocketsRequest {
                server_id,
                start_socket_id: 0,
                max_results: 0,
            })
            .await
            .unwrap()
            .into_inner();
        assert!(sockets.end);
        assert_eq!(sockets.socket_ref.len(), 1, "the client's one connection");
        let socket_id = sockets.socket_ref[0].socket_id;

        let socket = client
            .get_socket(GetSocketRequest {
                socket_id,
                summary: false,
            })
            .await
            .unwrap()
            .into_inner()
            .socket
            .unwrap();
        let data = socket.data.unwrap();
        // GetServers and GetServerSockets ended; this one is open, its
        // request read.
        assert_eq!(data.streams_started, 3);
        assert_eq!(data.streams_succeeded, 2);
        assert_eq!(data.streams_failed, 0);
        assert_eq!(data.messages_received, 3);
        assert_eq!(data.messages_sent, 2);
        assert!(data.last_remote_stream_created_timestamp.is_some());
        assert!(data.last_message_received_timestamp.is_some());
        assert_eq!(address(socket.local.as_ref()), Some(server.addr));
        let remote = address(socket.remote.as_ref()).unwrap();
        assert_eq!(remote.ip(), server.addr.ip());

        // Once the client closes the connection, the socket goes away.
        tracked.inner().close();
        drop(client);
        let other = server.client(&channelz);
        let mut gone = false;
        for _ in 0..100 {
            let status = other
                .get_socket(GetSocketRequest {
                    socket_id,
                    summary: true,
                })
                .await;
            if status.is_err_and(|status| status.code() == Code::NotFound) {
                gone = true;
                break;
            }
            rt::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(gone, "the closed connection's socket is removed");

        server.shutdown().await;
    });
}

#[test]
fn failed_calls_count_as_failed() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let tracked = server.tracked(&channelz);
        let client = ChannelzClient::new(tracked.clone());

        let err = client
            .get_server(GetServerRequest { server_id: 9999 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client.get_servers(servers_from(0, -1)).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        let channel = tracked.node();
        let stats = channel.calls().stats();
        assert_eq!((stats.started, stats.succeeded, stats.failed), (2, 0, 2));

        let top = client
            .get_top_channels(GetTopChannelsRequest::default())
            .await
            .unwrap()
            .into_inner();
        let data = top.channel[0].data.as_ref().unwrap();
        assert_eq!(data.calls_failed, 2);
        let servers = client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        let data = servers.server[0].data.as_ref().unwrap();
        assert_eq!(data.calls_failed, 2);
        assert_eq!(data.calls_succeeded, 1);

        server.shutdown().await;
    });
}

#[test]
fn unknown_ids_and_wrong_kinds_are_not_found() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let tracked = server.tracked(&channelz);
        let client = ChannelzClient::new(tracked.clone());
        let channel_id = i64::try_from(tracked.node().id()).unwrap();

        let err = client
            .get_channel(GetChannelRequest { channel_id: 12345 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_subchannel(GetSubchannelRequest {
                subchannel_id: channel_id,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_socket(GetSocketRequest {
                socket_id: channel_id,
                summary: false,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_server_sockets(GetServerSocketsRequest {
                server_id: channel_id,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_server(GetServerRequest { server_id: -1 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);

        let found = client
            .get_channel(GetChannelRequest { channel_id })
            .await
            .unwrap()
            .into_inner()
            .channel
            .unwrap();
        assert_eq!(found.r#ref.unwrap().channel_id, channel_id);

        server.shutdown().await;
    });
}

#[test]
fn pages_through_servers() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let admin = start_admin(&channelz).await;
        let mut others = Vec::new();
        for _ in 0..3 {
            others.push(start_admin(&channelz).await);
        }
        let client = admin.client(&channelz);

        let mut seen = Vec::new();
        let mut start_id = 0;
        loop {
            let page = client
                .get_servers(servers_from(start_id, 1))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(page.server.len(), 1);
            let id = page.server[0].r#ref.as_ref().unwrap().server_id;
            seen.push(id);
            if page.end {
                break;
            }
            start_id = id + 1;
        }
        assert_eq!(seen.len(), 4);
        assert!(seen.windows(2).all(|w| w[0] < w[1]), "ascending: {seen:?}");

        let page = client
            .get_servers(servers_from(0, 2))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page.server.len(), 2);
        assert!(!page.end);

        // A server that stops is no longer listed.
        others.pop().unwrap().shutdown().await;
        let all = client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(all.server.len(), 3);
        assert!(all.end);

        for other in others {
            other.shutdown().await;
        }
        admin.shutdown().await;
    });
}

#[test]
fn reports_subchannels_registered_by_a_channel() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = server.client(&channelz);
        let parent = channelz.channel("dns:///backends");
        parent.set_state(ConnectivityState::Connecting);
        let sub = parent.subchannel("10.0.0.7:443");
        sub.set_state(ConnectivityState::TransientFailure);
        let socket = sub.socket(None, Some("10.0.0.7:443".parse().unwrap()));
        sub.calls().call_started();

        let found = client
            .get_subchannel(GetSubchannelRequest {
                subchannel_id: i64::try_from(sub.id()).unwrap(),
            })
            .await
            .unwrap()
            .into_inner()
            .subchannel
            .unwrap();
        let data = found.data.unwrap();
        assert_eq!(data.target, "10.0.0.7:443");
        assert_eq!(data.calls_started, 1);
        assert_eq!(
            data.state.unwrap().state(),
            pb::channel_connectivity_state::State::TransientFailure
        );
        assert_eq!(found.socket_ref.len(), 1);
        assert_eq!(
            found.socket_ref[0].socket_id,
            i64::try_from(socket.id()).unwrap()
        );

        let parent_found = client
            .get_channel(GetChannelRequest {
                channel_id: i64::try_from(parent.id()).unwrap(),
            })
            .await
            .unwrap()
            .into_inner()
            .channel
            .unwrap();
        assert_eq!(parent_found.subchannel_ref.len(), 1);
        let top = client
            .get_top_channels(GetTopChannelsRequest {
                start_channel_id: 0,
                max_results: 10,
            })
            .await
            .unwrap()
            .into_inner();
        // The client's channel and `parent`; never the subchannel.
        assert_eq!(top.channel.len(), 2);

        server.shutdown().await;
    });
}

#[test]
fn a_server_without_channelz_reports_nothing() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let mut builder = Server::builder();
        let plain =
            start(builder.add_service(ChannelzService::new(channelz.clone()).into_server())).await;
        let endpoint = Endpoint::from_shared(plain.target()).unwrap();
        let client = ChannelzClient::new(endpoint.connect_lazy());
        let servers = client
            .get_servers(Request::new(servers_from(0, 0)))
            .await
            .unwrap()
            .into_inner();
        assert!(servers.server.is_empty());
        assert!(servers.end);
        plain.shutdown().await;
    });
}

/// Every core of a per-core server reports its own server, and any core
/// answers for all of them.
#[cfg(not(compio_sim))]
#[test]
fn per_core_servers_answer_across_cores() {
    use grpc_compio::server::serve_per_core;

    let channelz = Channelz::new();
    let cores = 2;
    let factory_channelz = channelz.clone();
    let running = serve_per_core(cores, "127.0.0.1:0".parse().unwrap(), move |_core| {
        add_admin_services(Server::builder(), &factory_channelz)
    })
    .unwrap();
    let target = format!("http://{}", running.local_addr().unwrap());
    rt::block_on(async {
        let endpoint = Endpoint::from_shared(target.clone()).unwrap();
        let client = ChannelzClient::new(channelz.track(target.clone(), endpoint.connect_lazy()));
        // The cores register as they start.
        let mut servers = Vec::new();
        for _ in 0..200 {
            servers = client
                .get_servers(servers_from(0, 0))
                .await
                .unwrap()
                .into_inner()
                .server;
            if servers.len() == cores {
                break;
            }
            rt::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(servers.len(), cores);
        let started: i64 = servers
            .iter()
            .map(|s| s.data.as_ref().unwrap().calls_started)
            .sum();
        assert!(started >= 1);
        let top = client
            .get_top_channels(GetTopChannelsRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(top.channel.len(), 1);
    });
    running.shutdown();
    running.join().unwrap();
    let after = rt::block_on(channelz.servers(0, 0));
    assert!(after.items.is_empty(), "stopped cores leave nothing behind");
}

/// The test above on compio-sim: the per-core server and the client run in
/// a simulated process with two cores.
#[cfg(compio_sim)]
#[test]
fn per_core_servers_answer_across_cores() {
    use std::cell::Cell;

    use grpc_compio::server::PerCoreServer;

    rt::test(|| async {
        let done = Rc::new(Cell::new(false));
        let body = RefCell::new(Some({
            let done = done.clone();
            async move {
                let channelz = Channelz::new();
                let cores = 2;
                let factory_channelz = channelz.clone();
                let running =
                    PerCoreServer::start(cores, "127.0.0.1:0".parse().unwrap(), move |_core| {
                        add_admin_services(Server::builder(), &factory_channelz)
                    })
                    .await
                    .unwrap();
                let target = format!(
                    "http://{}",
                    running.local_addr().expect("start binds a shared address")
                );
                let endpoint = Endpoint::from_shared(target.clone()).unwrap();
                let client =
                    ChannelzClient::new(channelz.track(target.clone(), endpoint.connect_lazy()));
                let mut servers = Vec::new();
                for _ in 0..200 {
                    servers = client
                        .get_servers(servers_from(0, 0))
                        .await
                        .unwrap()
                        .into_inner()
                        .server;
                    if servers.len() == cores {
                        break;
                    }
                    rt::sleep(std::time::Duration::from_millis(5)).await;
                }
                assert_eq!(servers.len(), cores);
                let top = client
                    .get_top_channels(GetTopChannelsRequest::default())
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(top.channel.len(), 1);
                drop(client);
                running.shutdown();
                running.wait().await.unwrap();
                let after = channelz.servers(0, 0).await;
                assert!(after.items.is_empty(), "stopped cores leave nothing behind");
                done.set(true);
            }
        }));
        compio_sim::process::Builder::new("server")
            .cores(2)
            .spawn(move || {
                let body = body.borrow_mut().take();
                async move {
                    if let Some(body) = body {
                        body.await;
                    }
                }
            });
        while !done.get() {
            rt::sleep(std::time::Duration::from_millis(1)).await;
        }
    });
}

/// A channelz client on a channel that reports itself to `channelz`
/// through its endpoint.
fn reporting_client(server: &Running, channelz: &Channelz) -> ChannelzClient<Channel> {
    let endpoint = Endpoint::from_shared(server.target())
        .unwrap()
        .channelz(channelz);
    ChannelzClient::new(endpoint.connect_lazy())
}

#[test]
fn a_reporting_channel_shows_its_subchannel_and_connection() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = reporting_client(&server, &channelz);

        // The first call starts the channel, which registers then.
        client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        let top = client
            .get_top_channels(GetTopChannelsRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(top.channel.len(), 1);
        let channel = &top.channel[0];
        let data = channel.data.as_ref().unwrap();
        assert!(data.target.starts_with(&server.target()), "{}", data.target);
        assert_eq!(
            data.state.as_ref().unwrap().state(),
            pb::channel_connectivity_state::State::Ready
        );
        assert_eq!((data.calls_started, data.calls_succeeded), (2, 1));
        let trace = data.trace.as_ref().unwrap();
        let events: Vec<&str> = trace
            .events
            .iter()
            .map(|e| e.description.as_str())
            .collect();
        assert_eq!(events[0], "Channel created");
        assert!(events.contains(&"Child subchannel created"), "{events:?}");
        assert!(
            events.contains(&"Connectivity state changed to READY"),
            "{events:?}"
        );
        assert_eq!(channel.subchannel_ref.len(), 1);

        let subchannel_id = channel.subchannel_ref[0].subchannel_id;
        let sub = client
            .get_subchannel(GetSubchannelRequest { subchannel_id })
            .await
            .unwrap()
            .into_inner()
            .subchannel
            .unwrap();
        let data = sub.data.unwrap();
        assert_eq!(
            data.state.unwrap().state(),
            pb::channel_connectivity_state::State::Ready
        );
        assert_eq!((data.calls_started, data.calls_succeeded), (3, 2));
        assert_eq!(sub.socket_ref.len(), 1);

        let socket = client
            .get_socket(GetSocketRequest {
                socket_id: sub.socket_ref[0].socket_id,
                summary: false,
            })
            .await
            .unwrap()
            .into_inner()
            .socket
            .unwrap();
        assert_eq!(address(socket.remote.as_ref()), Some(server.addr));
        assert!(address(socket.local.as_ref()).is_some());
        let data = socket.data.unwrap();
        // Three calls ended; this one is open, its request sent.
        assert_eq!(data.streams_started, 4);
        assert_eq!(data.streams_succeeded, 3);
        assert_eq!(data.messages_sent, 4);
        assert_eq!(data.messages_received, 3);
        assert!(data.last_local_stream_created_timestamp.is_some());
        assert!(data.last_message_received_timestamp.is_some());
        assert!(socket.security.is_none());

        server.shutdown().await;
    });
}

#[test]
fn a_failed_call_counts_on_channel_subchannel_and_socket() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = reporting_client(&server, &channelz);
        let err = client
            .get_server(GetServerRequest { server_id: 424242 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let top = channelz.top_channels(0, 0).await;
        let channel = &top.items[0];
        assert_eq!((channel.calls.started, channel.calls.failed), (1, 1));
        let sub = channelz
            .subchannel_info(channel.subchannels[0].id)
            .await
            .unwrap();
        assert_eq!((sub.calls.started, sub.calls.failed), (1, 1));
        let socket = channelz.socket_info(sub.sockets[0].id).await.unwrap();
        assert_eq!(socket.stats.streams_failed, 1);
        server.shutdown().await;
    });
}

#[test]
fn a_dead_address_traces_the_failure() {
    rt::test(|| async {
        let channelz = Channelz::new();
        // Nothing listens there.
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let endpoint = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_timeout(std::time::Duration::from_millis(200))
            .channelz(&channelz);
        let channel = endpoint.connect_lazy();
        assert!(channel.ready().await.is_err());

        let top = channelz.top_channels(0, 0).await;
        let channel_info = &top.items[0];
        assert_eq!(channel_info.state, ConnectivityState::TransientFailure);
        let sub = channelz
            .subchannel_info(channel_info.subchannels[0].id)
            .await
            .unwrap();
        assert_eq!(sub.state, ConnectivityState::TransientFailure);
        assert!(sub.sockets.is_empty());
        assert!(
            sub.trace
                .events
                .iter()
                .any(|e| e.description.starts_with("Connection failed")),
            "{:?}",
            sub.trace.events
        );
        drop(channel);
    });
}

#[test]
fn a_server_counts_the_keepalives_it_sends() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start(add_admin_services(
            Server::builder().http2_keepalive_interval(std::time::Duration::from_millis(50)),
            &channelz,
        ))
        .await;
        let client = server.client(&channelz);
        let servers = client
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        let server_id = servers.server[0].r#ref.as_ref().unwrap().server_id;
        rt::sleep(std::time::Duration::from_millis(300)).await;
        let sockets = channelz
            .server_sockets(u64::try_from(server_id).unwrap(), 0, 0)
            .unwrap();
        let socket = channelz.socket_info(sockets.items[0].id).await.unwrap();
        assert!(socket.stats.keepalives_sent >= 1, "{:?}", socket.stats);
        server.shutdown().await;
    });
}

/// Another admin service joins channelz on the same server.
#[test]
fn admin_services_take_extra_services() {
    use grpc_compio::server::{Call, NamedService, Service};
    use grpc_compio::{Response, Status};
    use grpc_compio_channelz::admin::AdminServices;

    struct Extra;

    impl NamedService for Extra {
        const NAME: &'static str = "test.Extra";
    }

    impl Service for Extra {
        async fn call(&self, call: Call) -> Status {
            grpc_compio::server::Grpc::new(grpc_compio::codec::ProstCodec::<
                GetServersRequest,
                GetServersRequest,
            >::default())
            .unary(
                call,
                |req| async move { Ok(Response::new(req.into_inner())) },
            )
            .await
        }
    }

    rt::test(|| async {
        let channelz = Channelz::new();
        let admin = AdminServices::new(&channelz).add_service(Extra);
        assert_eq!(admin.names(), ["grpc.channelz.v1.Channelz", "test.Extra"]);
        let server = start(admin.add_to(Server::builder())).await;
        let channel = Endpoint::from_shared(server.target())
            .unwrap()
            .connect_lazy();
        let grpc = grpc_compio::client::Grpc::new(channel.clone());
        let echoed = grpc
            .unary(
                Request::new(servers_from(7, 0)),
                "/test.Extra/Echo",
                grpc_compio::codec::ProstCodec::<GetServersRequest, GetServersRequest>::default(),
            )
            .await
            .unwrap();
        assert_eq!(echoed.into_inner().start_server_id, 7);
        // Channelz is served and counts the extra service's call too.
        let servers = ChannelzClient::new(channel)
            .get_servers(servers_from(0, 0))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(servers.server[0].data.as_ref().unwrap().calls_succeeded, 1);
        server.shutdown().await;
    });
}

/// Negative ids are never found; states, severities, nested channels and
/// IPv6 addresses that the live tests don't produce map onto the wire.
#[test]
fn hand_registered_nodes_map_onto_the_wire() {
    use grpc_compio::channelz::Severity;
    use pb::channel_connectivity_state::State;
    use pb::channel_trace_event::Severity as Wire;

    rt::test(|| async {
        let channelz = Channelz::new();
        let server = start_admin(&channelz).await;
        let client = server.client(&channelz);

        let err = client
            .get_channel(GetChannelRequest { channel_id: -1 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_subchannel(GetSubchannelRequest { subchannel_id: -1 })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        let err = client
            .get_socket(GetSocketRequest {
                socket_id: -1,
                summary: false,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);

        let parent = channelz.channel("dns:///parent");
        parent.set_state(ConnectivityState::Idle);
        parent.trace(Severity::Error, "resolver failed");
        let nested = parent.channel("dns:///nested");
        nested.set_state(ConnectivityState::Shutdown);
        let local: SocketAddr = "[::1]:4000".parse().unwrap();
        let remote: SocketAddr = "[::1]:5000".parse().unwrap();
        let socket = parent.socket(Some(local), Some(remote));

        let channel_id = i64::try_from(parent.id()).unwrap();
        let found = client
            .get_channel(GetChannelRequest { channel_id })
            .await
            .unwrap()
            .into_inner()
            .channel
            .unwrap();
        let data = found.data.unwrap();
        assert_eq!(data.state.unwrap().state(), State::Idle);
        let events = data.trace.unwrap().events;
        assert!(
            events
                .iter()
                .any(|e| e.description == "resolver failed" && e.severity() == Wire::CtError),
            "{events:?}"
        );
        let nested_id = i64::try_from(nested.id()).unwrap();
        assert!(
            events.iter().any(|e| matches!(
                &e.child_ref,
                Some(pb::channel_trace_event::ChildRef::ChannelRef(r)) if r.channel_id == nested_id
            )),
            "{events:?}"
        );
        assert_eq!(found.channel_ref.len(), 1);

        let found = client
            .get_channel(GetChannelRequest {
                channel_id: nested_id,
            })
            .await
            .unwrap()
            .into_inner()
            .channel
            .unwrap();
        assert_eq!(found.data.unwrap().state.unwrap().state(), State::Shutdown);

        let found = client
            .get_socket(GetSocketRequest {
                socket_id: i64::try_from(socket.id()).unwrap(),
                summary: false,
            })
            .await
            .unwrap()
            .into_inner()
            .socket
            .unwrap();
        assert_eq!(address(found.local.as_ref()), Some(local));
        assert_eq!(address(found.remote.as_ref()), Some(remote));

        server.shutdown().await;
    });
}

#[test]
fn admin_services_format_their_names() {
    use grpc_compio::server::{Call, NamedService, Service};
    use grpc_compio_channelz::admin::AdminServices;

    struct Extra;

    impl NamedService for Extra {
        const NAME: &'static str = "test.Extra";
    }

    impl Service for Extra {
        async fn call(&self, _call: Call) -> grpc_compio::Status {
            grpc_compio::Status::ok("")
        }
    }

    rt::test(|| async {
        let channelz = Channelz::new();
        let admin = AdminServices::new(&channelz).add_service(Extra);
        let debug = format!("{admin:?}");
        assert!(debug.starts_with("AdminServices"), "{debug}");
        assert!(debug.contains("\"test.Extra\""), "{debug}");
    });
}
