//! Unit tests. Token endpoints and metadata servers are fakes on
//! `rt::TcpListener`; they.

#[cfg(feature = "alts")]
mod alts;
mod aws;
mod cache;
mod credentials;
mod default;
mod external;
mod fake;
mod http;
mod json;
mod jwt;
mod rab;
mod sigv4;
