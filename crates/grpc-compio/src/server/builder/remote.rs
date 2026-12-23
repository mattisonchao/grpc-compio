use std::rc::Rc;

use http::uri::Authority;

use super::Server;
use crate::client::Endpoint;
use crate::server::RemoteCalls;

impl Server {
    /// What the server does with a call whose key its placement says
    /// another server owns ([`Lookup::Remote`](crate::routing::Lookup::Remote)):
    /// redirect the client there, forward the call there, or decide per
    /// call ([`RemoteCalls::Auto`], the default once this is set: forward
    /// unless the client follows redirects). Without this setting, every
    /// such call is redirected.
    ///
    /// A forwarded call goes from the slot that holds it to the target, on
    /// a channel of that slot's own, one per target server, made with
    /// [`forward_endpoint`](Self::forward_endpoint), and steered to the
    /// slot the target names. Its request and response stream through
    /// unread, piece by piece as each side makes room, so a call of any
    /// kind and size works, and nothing waits for a whole stream:
    ///
    /// - its metadata goes as it came (not the hop-by-hop headers), and
    ///   its deadline's time left as `grpc-timeout`; the response's
    ///   metadata, messages, trailers and status come back as the target
    ///   sent them, its owner-slot hint left out;
    /// - a client that cancels, or a deadline that passes, cancels the call
    ///   at the target; a target that goes away fails the call
    ///   `UNAVAILABLE`, mid-stream too;
    /// - the target checks the call as any other: its own
    ///   [`authenticate`](Self::authenticate) and authorization policies.
    ///   It sees the client's credentials in the metadata (a bearer token
    ///   passes through), but the forwarding server as the connection's
    ///   peer, so a check of the client's TLS certificate sees this
    ///   server's instead;
    /// - the call is marked forwarded (`grpc-compio-forwarded`), and a
    ///   server never forwards a forwarded call: one whose key it doesn't
    ///   own either it redirects, and that redirect reaches the client
    ///   unchanged, never followed by this server.
    ///
    /// It needs [`route_by`](Self::route_by), whose placement gives the
    /// remote answers.
    ///
    /// ```
    /// use grpc_compio::server::{RemoteCalls, Server};
    ///
    /// let server = Server::builder().remote_calls(RemoteCalls::Auto);
    /// # drop(server);
    /// ```
    pub fn remote_calls(mut self, mode: RemoteCalls) -> Self {
        self.slot.set_remote_calls(mode);
        self
    }

    /// Makes the endpoint that calls forwarded to the server at an address
    /// go on ([`remote_calls`](Self::remote_calls)): for TLS, timeouts or
    /// HTTP/3. Without it, forwarded calls go over plain HTTP/2
    /// (`http://<address>`). It is called once per target server, on each
    /// slot.
    ///
    /// ```
    /// use grpc_compio::client::Endpoint;
    /// use grpc_compio::server::{RemoteCalls, Server};
    /// use std::time::Duration;
    ///
    /// let server = Server::builder()
    ///     .remote_calls(RemoteCalls::Forward)
    ///     .forward_endpoint(|addr| {
    ///         Endpoint::from_shared(format!("http://{addr}"))
    ///             .expect("a host:port makes a URI")
    ///             .connect_timeout(Duration::from_secs(1))
    ///     });
    /// # drop(server);
    /// ```
    pub fn forward_endpoint(mut self, make: impl Fn(&Authority) -> Endpoint + 'static) -> Self {
        self.slot.set_forward_endpoint(Rc::new(make));
        self
    }
}
