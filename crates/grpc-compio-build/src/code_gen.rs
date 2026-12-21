//! Service code generation that works from any [`Service`] description,
//! not only one produced by `prost-build`.

use std::collections::HashSet;

use proc_macro2::TokenStream;

use crate::shared::Settings;
use crate::{Attributes, Service};

/// Generates the client and server modules for a [`Service`].
///
/// [`Builder`](crate::Builder) uses this for services read from `.proto`
/// files. Other code generators can implement [`Service`] and
/// [`Method`](crate::Method) for their own service descriptions and call it
/// directly.
///
/// ```
/// let mut generator = grpc_compio_build::CodeGenBuilder::new();
/// generator.emit_package(false).generate_default_stubs(true);
/// ```
#[derive(Debug)]
pub struct CodeGenBuilder {
    emit_package: bool,
    compile_well_known_types: bool,
    build_transport: bool,
    generate_default_stubs: bool,
    use_rc_self: bool,
    attributes: Attributes,
    disable_comments: HashSet<String>,
}

impl Default for CodeGenBuilder {
    fn default() -> Self {
        CodeGenBuilder {
            emit_package: true,
            compile_well_known_types: false,
            build_transport: true,
            generate_default_stubs: false,
            use_rc_self: false,
            attributes: Attributes::default(),
            disable_comments: HashSet::new(),
        }
    }
}

impl CodeGenBuilder {
    /// A generator with the default settings: the package is part of
    /// service names, well-known types come from `prost-types`, clients get
    /// `connect`, and the service trait has no default method bodies.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the proto package is part of the service's gRPC name and its
    /// method paths, as in `/helloworld.Greeter/SayHello`. On by default.
    pub fn emit_package(&mut self, enable: bool) -> &mut Self {
        self.emit_package = enable;
        self
    }

    /// The extra attributes to put on the generated modules, structs and
    /// traits. See [`Attributes`].
    pub fn attributes(&mut self, attributes: Attributes) -> &mut Self {
        self.attributes = attributes;
        self
    }

    /// Whether the well-known protobuf types are generated alongside the
    /// other messages, rather than taken from `prost-types`. Off by
    /// default.
    pub fn compile_well_known_types(&mut self, enable: bool) -> &mut Self {
        self.compile_well_known_types = enable;
        self
    }

    /// The services and methods, by full gRPC name, whose proto comments
    /// are not copied into the generated docs.
    pub fn disable_comments(&mut self, disable_comments: HashSet<String>) -> &mut Self {
        self.disable_comments = disable_comments;
        self
    }

    /// Whether every method of the service trait gets a default body that
    /// fails with `Unimplemented`. Off by default.
    pub fn generate_default_stubs(&mut self, generate_default_stubs: bool) -> &mut Self {
        self.generate_default_stubs = generate_default_stubs;
        self
    }

    /// Whether the methods of the service trait take `self: Rc<Self>`
    /// instead of `&self`. Off by default. See
    /// [`Builder::use_rc_self`](crate::Builder::use_rc_self).
    #[doc(alias = "use_arc_self")]
    pub fn use_rc_self(&mut self, enable: bool) -> &mut Self {
        self.use_rc_self = enable;
        self
    }

    /// Whether clients get a `connect` function that opens a
    /// `grpc_compio::client::Channel`. On by default.
    pub fn build_transport(&mut self, build_transport: bool) -> &mut Self {
        self.build_transport = build_transport;
        self
    }

    /// The client module for `service`. Message types are looked up under
    /// `proto_path`, such as `super`.
    pub fn generate_client(&self, service: &impl Service, proto_path: &str) -> TokenStream {
        crate::client::generate(service, &self.settings(proto_path))
    }

    /// The server module for `service`: the trait to implement and the
    /// server type. Message types are looked up under `proto_path`.
    pub fn generate_server(&self, service: &impl Service, proto_path: &str) -> TokenStream {
        crate::server::generate(service, &self.settings(proto_path))
    }

    fn settings<'a>(&'a self, proto_path: &'a str) -> Settings<'a> {
        Settings {
            emit_package: self.emit_package,
            proto_path,
            compile_well_known_types: self.compile_well_known_types,
            build_transport: self.build_transport,
            default_stubs: self.generate_default_stubs,
            rc_self: self.use_rc_self,
            attributes: &self.attributes,
            disable_comments: &self.disable_comments,
        }
    }
}

#[cfg(test)]
mod tests;
