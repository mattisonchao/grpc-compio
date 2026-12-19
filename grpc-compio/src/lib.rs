//! A gRPC framework for the [compio] runtime.
//!
//! grpc-compio is built for compio's model: one runtime and one thread per
//! core. Handlers are plain `async fn` with no `Send` bound and run on the
//! core that accepted the call. The protocol comes from [`h2`], and the API is
//! similar to [tonic]'s, changed where the per-core model needs it. See
//! `DESIGN.md` and `API.md` in the repository.
//!
//! ```
//! // The crate builds; the API arrives milestone by milestone.
//! assert_eq!(2 + 2, 4);
//! ```
//!
//! [compio]: https://github.com/compio-rs/compio
//! [`h2`]: https://github.com/hyperium/h2
//! [tonic]: https://github.com/hyperium/tonic
