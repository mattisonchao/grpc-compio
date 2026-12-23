//! A server and a client on a transport of their own: the client's
//! connector opens an in-memory pipe and hands the other end to the
//! server's external acceptor. TLS and HTTP/2 run over it as over TCP.
//!
//! ```text
//! cargo run -p skill-transports --bin custom-transport
//! ```

use std::cell::Cell;
use std::future::poll_fn;
use std::io;
use std::rc::Rc;
use std::task::{Poll, Waker};

use grpc_compio::client::{ConnectTarget, Endpoint};
use grpc_compio::server::{Accepted, Listener, Server};
use grpc_compio::{Request, Response, Status};

use hello_world::greeter_client::GreeterClient;
use hello_world::greeter_server::{Greeter, GreeterServer};
use hello_world::{HelloReply, HelloRequest};

#[allow(missing_docs)]
pub mod hello_world {
    grpc_compio::include_proto!("helloworld");
}

#[derive(Default)]
struct MyGreeter;

impl Greeter for MyGreeter {
    async fn say_hello(
        &self,
        request: Request<HelloRequest>,
    ) -> Result<Response<HelloReply>, Status> {
        Ok(Response::new(HelloReply {
            message: format!("Hello {}!", request.into_inner().name),
        }))
    }
}

/// Fires once, for the server's shutdown signal.
#[derive(Clone, Default)]
struct Stop {
    fired: Rc<Cell<bool>>,
    waker: Rc<Cell<Option<Waker>>>,
}

impl Stop {
    fn fire(&self) {
        self.fired.set(true);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            if self.fired.get() {
                return Poll::Ready(());
            }
            self.waker.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await;
    }
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The server takes the connections it is handed.
    let (listener, acceptor) = Listener::external();
    let stop = Stop::default();
    let router = Server::builder().add_service(GreeterServer::new(MyGreeter));
    let serving = compio::runtime::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );

    // Each dial makes a pipe: one end for the channel, one for the server.
    let channel = Endpoint::from_static("http://pipe.local").connect_with_connector_lazy(
        move |target: ConnectTarget| {
            println!("dialing {} over a pipe", target.uri());
            let (client, server) = tokio::io::duplex(64 * 1024);
            let handed = acceptor
                .hand_over(Accepted::new(server))
                .map(|()| client)
                .map_err(|error| io::Error::other(error.to_string()));
            async move { handed }
        },
    );

    let client = GreeterClient::new(channel);
    for name in ["pipe", "again"] {
        let reply = client
            .say_hello(Request::new(HelloRequest { name: name.into() }))
            .await?;
        println!("RESPONSE={:?}", reply.into_inner().message);
    }
    drop(client);
    stop.fire();
    serving.await.map_err(|_| "the server task failed")??;
    Ok(())
}
