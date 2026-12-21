//! Unit tests. Token endpoints and metadata servers are fakes on
//! `rt::TcpListener`; they run on compio and under compio-sim.

mod cache;
mod credentials;
mod default;
mod fake;
mod http;
mod json;
mod jwt;
