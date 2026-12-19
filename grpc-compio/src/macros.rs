/// Pulls in the Rust module `grpc-compio-build` wrote for one protobuf
/// package.
///
/// The argument is the `package` name declared in the `.proto` file. With
/// `package route.guide;` the file is `$OUT_DIR/route.guide.rs`:
///
/// ```rust,ignore
/// pub mod route_guide {
///     grpc_compio::include_proto!("route.guide");
/// }
/// ```
///
/// The macro only looks in Cargo's [`OUT_DIR`]. When the build script sends
/// its output somewhere else, use `include!` with that path instead.
///
/// [`OUT_DIR`]: https://doc.rust-lang.org/cargo/reference/environment-variables.html#environment-variables-cargo-sets-for-build-scripts
#[macro_export]
macro_rules! include_proto {
    ($package:tt) => {
        include!(concat!(env!("OUT_DIR"), "/", $package, ".rs"));
    };
}
