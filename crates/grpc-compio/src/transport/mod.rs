//! What carries calls, shared by clients and servers: the error type, TLS
//! settings, transport security handshakes other than TLS
//! ([`ClientHandshaker`] and [`ServerHandshaker`]), and the I/O both sides
//! use.
//!
//! It also names a few types at tonic's paths, so porting a tonic service
//! mostly means changing imports: `Server` and the `server` module (the same
//! as [`crate::server`]), and `Channel` and `Endpoint` (from `crate::client`).

pub(crate) mod bdp;
pub(crate) mod custom;
mod data_frames;
mod error;
mod frame_size;
// The server watches frame headers both ways; the client reads GOAWAY payloads.
#[cfg_attr(not(all(feature = "client", feature = "server")), allow(dead_code))]
pub(crate) mod frames;
pub(crate) mod handshake;
pub(crate) mod header_limits;
#[cfg(feature = "http3")]
pub(crate) mod http3;
#[cfg(all(feature = "client", feature = "server"))]
pub(crate) mod in_process;
pub(crate) mod io;
pub(crate) mod peer_settings;
pub(crate) mod tcp;
pub(crate) mod tcp_metrics;
#[cfg(feature = "tls")]
pub(crate) mod tls;
#[cfg(test)]
pub(crate) mod transport_tests;
#[cfg(unix)]
pub(crate) mod ucred;

pub use custom::CompioIo;
pub use custom::{AsyncRead, AsyncWrite, ReadBuf};
pub use error::Error;
pub use handshake::{BoxedIo, Handshaken};
#[cfg(feature = "http3")]
pub use http3::CongestionControl;
/// The rustls grpc-compio's TLS is built on, for configs made with
/// [`ServerTlsConfig::from_rustls`] and [`ClientTlsConfig::from_rustls`]:
/// build them with this version.
#[cfg(feature = "tls")]
pub use rustls;
/// A DER-encoded X.509 certificate, as [`Request::peer_certs`](crate::Request::peer_certs)
/// returns them.
#[cfg(feature = "tls")]
pub use rustls::pki_types::CertificateDer;
#[cfg(feature = "tls")]
pub use tls::{
    Certificate, CertificateProvider, CertificateStore, Crl, CrlProvider, DirectoryCrlProvider,
    DirectoryCrlProviderBuilder, Identity, KeyMaterial, PemFileWatcher, PemFileWatcherBuilder,
    SpiffeBundleMap, StaticCrlProvider,
};
#[cfg(all(feature = "tls", feature = "client"))]
pub use tls::{ClientTlsConfig, SanMatchers, ServerNameCheck, SubjectAltNames, TransportSecurity};
#[cfg(all(feature = "tls", feature = "server"))]
pub use tls::{ServerTlsConfig, ServerTransportSecurity};
#[cfg(unix)]
pub use ucred::UCred;

/// The server, at tonic's path `transport::server`: the same module as
/// [`crate::server`].
#[cfg(feature = "server")]
pub use crate::server;
/// The server builder, at tonic's path: the same type as
/// [`crate::server::Server`].
#[cfg(feature = "server")]
pub use crate::server::Server;

pub(crate) use self::data_frames::small_data_frame_budget;
pub(crate) use self::frame_size::legal_frame_size;
/// The client channel and its builder, at tonic's paths: the same types as
/// `crate::client::Channel` and `crate::client::Endpoint`.
#[cfg(feature = "client")]
pub use crate::client::{Channel, Endpoint};

/// Secures each connection a client dials, before HTTP/2 runs on it: the
/// extension point for transport security other than TLS, such as ALTS
/// (the `grpc-compio-alts` crate).
///
/// Set one with [`Endpoint::handshaker_with`](crate::client::Endpoint::handshaker_with).
/// The channel dials as usual (TCP, Unix socket, in-process, a
/// [`Connector`](crate::client::Connector), through a proxy), then calls
/// [`handshake`](Self::handshake) on the new stream, in place of TLS and
/// within the endpoint's connect timeout, and runs HTTP/2 over the stream
/// it gives back.
///
/// A handshake that fails fails the dial: waiting calls get `UNAVAILABLE`
/// with the error's message, and the channel tries again after its connect
/// backoff.
///
/// [`AUTH_INFO`](Self::AUTH_INFO) says how the connections are secured.
/// The channel goes by it for call credentials: those that need transport
/// security, such as a [`BearerToken`](crate::credentials::BearerToken),
/// are sent only when it gives privacy and integrity.
#[cfg(feature = "client")]
pub trait ClientHandshaker: 'static {
    /// How the connections this handshaker secures are protected.
    const AUTH_INFO: crate::credentials::AuthInfo;

    /// Secures `io`, a new connection to `target`.
    fn handshake(
        &self,
        io: BoxedIo,
        target: &crate::client::ConnectTarget,
    ) -> impl std::future::Future<Output = std::io::Result<Handshaken>>;
}

/// Secures each connection a server accepts, before HTTP/2 runs on it: the
/// extension point for transport security other than TLS, such as ALTS
/// (the `grpc-compio-alts` crate).
///
/// Set one with [`Server::handshaker_with`](crate::server::Server::handshaker_with).
/// The server calls [`handshake`](Self::handshake) on each accepted
/// connection in place of TLS, on the slot that accepted it, after its
/// [`ConnectionGate`](crate::server::ConnectionGate) and within its
/// [`handshake_timeout`](crate::server::Server::handshake_timeout), then
/// serves HTTP/2 over the stream it gives back. A connection whose
/// handshake fails or takes too long is closed.
///
/// Handlers see [`AUTH_INFO`](Self::AUTH_INFO) in
/// [`Request::auth_info`](crate::Request::auth_info), and the values the
/// handshake added with [`Handshaken::with_extension`] in the request's
/// extensions.
#[cfg(feature = "server")]
pub trait ServerHandshaker: 'static {
    /// How the connections this handshaker secures are protected.
    const AUTH_INFO: crate::credentials::AuthInfo;

    /// Secures `io`, a connection accepted from `peer`.
    fn handshake(
        &self,
        io: BoxedIo,
        peer: &crate::server::IncomingConnection,
    ) -> impl std::future::Future<Output = std::io::Result<Handshaken>>;
}
