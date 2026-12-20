//! What carries calls, shared by clients and servers: the error type, TLS
//! settings, and the I/O both sides use.
//!
//! It also names a few types at tonic's paths, so porting a tonic service
//! mostly means changing imports: `Server` and the `server` module (the same
//! as [`crate::server`]), and `Channel` and `Endpoint` (from `crate::client`).

pub(crate) mod bdp;
pub(crate) mod custom;
mod data_frames;
mod error;
mod frame_size;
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

pub use custom::CompioIo;
pub use custom::{AsyncRead, AsyncWrite, ReadBuf};
pub use error::Error;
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
    Certificate, CertificateProvider, CertificateStore, Identity, KeyMaterial, PemFileWatcher,
    PemFileWatcherBuilder,
};
#[cfg(all(feature = "tls", feature = "client"))]
pub use tls::{ClientTlsConfig, SanMatchers, ServerNameCheck, SubjectAltNames, TransportSecurity};
#[cfg(all(feature = "tls", feature = "server"))]
pub use tls::{ServerTlsConfig, ServerTransportSecurity};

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
