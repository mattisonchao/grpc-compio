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
mod tests {
    use super::*;
    use quote::quote;

    struct Rpc {
        name: &'static str,
        ident: &'static str,
        streaming: (bool, bool),
        deprecated: bool,
        docs: Vec<&'static str>,
    }

    impl crate::Method for Rpc {
        type Comment = &'static str;
        fn name(&self) -> &str {
            self.name
        }
        fn identifier(&self) -> &str {
            self.ident
        }
        fn codec_path(&self) -> &str {
            "my_codecs::JsonCodec"
        }
        fn client_streaming(&self) -> bool {
            self.streaming.0
        }
        fn server_streaming(&self) -> bool {
            self.streaming.1
        }
        fn comment(&self) -> &[&'static str] {
            &self.docs
        }
        fn deprecated(&self) -> bool {
            self.deprecated
        }
        fn request_response_name(&self, proto_path: &str, _: bool) -> (TokenStream, TokenStream) {
            let base: syn::Path = syn::parse_str(proto_path).unwrap();
            (quote!(#base::Ping), quote!(#base::Pong))
        }
    }

    struct Svc {
        rpcs: Vec<Rpc>,
        docs: Vec<&'static str>,
    }

    impl Service for Svc {
        type Comment = &'static str;
        type Method = Rpc;
        fn name(&self) -> &str {
            "TableTennis"
        }
        fn package(&self) -> &str {
            "games.v2"
        }
        fn identifier(&self) -> &str {
            "TableTennis"
        }
        fn methods(&self) -> &[Rpc] {
            &self.rpcs
        }
        fn comment(&self) -> &[&'static str] {
            &self.docs
        }
    }

    fn rpc(name: &'static str, ident: &'static str, streaming: (bool, bool)) -> Rpc {
        Rpc {
            name,
            ident,
            streaming,
            deprecated: false,
            docs: vec!["rally docs"],
        }
    }

    fn sample() -> Svc {
        Svc {
            rpcs: vec![
                Rpc {
                    deprecated: true,
                    ..rpc("serve", "Serve", (false, false))
                },
                rpc("watch", "Watch", (false, true)),
                rpc("upload", "Upload", (true, false)),
                rpc("rally", "Rally", (true, true)),
            ],
            docs: vec!["service docs"],
        }
    }

    /// Generated code, normalised so tests can search it as text.
    fn text(tokens: TokenStream) -> String {
        let file: syn::File = syn::parse2(tokens).expect("generated code parses");
        prettyplease::unparse(&file)
    }

    #[test]
    fn client_has_one_method_per_rpc() {
        let code = text(CodeGenBuilder::new().generate_client(&sample(), "crate::pb"));
        assert!(code.contains("pub mod table_tennis_client"));
        assert!(code.contains("pub struct TableTennisClient<T>"));
        assert!(code.contains("pub async fn connect<D>"));
        assert!(code.contains("#[deprecated]\n        pub async fn serve("));
        assert!(code.contains("\"/games.v2.TableTennis/Rally\""));
        assert!(code.contains("GrpcMethod::new(\"games.v2.TableTennis\", \"Watch\")"));
        assert!(code.contains("my_codecs::JsonCodec::default()"));
        // Request streams of messages or of messages with write options.
        let compact: String = code.split_whitespace().collect();
        assert!(compact.contains(
            "IntoStreamingRequest<Message:std::convert::Into<grpc_compio::codec::Outgoing<crate::pb::Ping>"
        ));
        for runner in [
            ".unary(",
            ".server_streaming(",
            ".client_streaming(",
            ".streaming(",
        ] {
            assert!(code.contains(runner), "missing {runner}");
        }
        assert!(code.contains("/// service docs"));
        assert!(code.contains("/// rally docs"));
    }

    #[test]
    fn client_without_transport_has_no_connect() {
        let code = text(
            CodeGenBuilder::new()
                .build_transport(false)
                .generate_client(&sample(), "super"),
        );
        assert!(!code.contains("fn connect"));
        assert!(code.contains("pub fn new(inner: T)"));
    }

    #[test]
    fn server_dispatches_every_rpc() {
        let code = text(CodeGenBuilder::new().generate_server(&sample(), "super"));
        let squashed: String = code.split_whitespace().collect();
        assert!(code.contains("pub mod table_tennis_server"));
        assert!(code.contains("pub trait TableTennis: 'static"));
        assert!(code.contains("type WatchStream:"));
        assert!(code.contains("type RallyStream:"));
        assert!(!code.contains("type ServeStream"));
        assert!(code.contains("pub const SERVICE_NAME: &str = \"games.v2.TableTennis\";"));
        for (path, kind) in [
            ("Serve", "Unary"),
            ("Watch", "ServerStreaming"),
            ("Upload", "ClientStreaming"),
            ("Rally", "BidiStreaming"),
        ] {
            let arm = format!(
                "\"/games.v2.TableTennis/{path}\"=>{{Some(grpc_compio::service::CallType::{kind})}}"
            );
            assert!(squashed.contains(&arm), "missing {arm}");
        }
        assert!(
            code.contains(
                "request: grpc_compio::Request<grpc_compio::codec::Streaming<super::Ping>>"
            )
        );
    }

    #[test]
    fn default_stubs_replace_stream_types() {
        let code = text(
            CodeGenBuilder::new()
                .generate_default_stubs(true)
                .generate_server(&sample(), "super"),
        );
        assert!(!code.contains("Stream:"));
        let squashed: String = code.split_whitespace().collect();
        assert!(squashed.contains(
            "grpc_compio::Response<grpc_compio::codegen::BoxStream<grpc_compio::codec::Outgoing<super::Pong>"
        ));
        assert_eq!(code.matches("Status::unimplemented(").count(), 4 + 1);
    }

    #[test]
    fn rc_self_changes_the_receiver_and_the_call() {
        let squash = |code: String| code.split_whitespace().collect::<String>();
        let plain = squash(text(
            CodeGenBuilder::new().generate_server(&sample(), "super"),
        ));
        assert_eq!(plain.matches("(&self,request:").count(), 4);
        assert!(!plain.contains("Rc<Self>"));

        let code = squash(text(
            CodeGenBuilder::new()
                .use_rc_self(true)
                .generate_server(&sample(), "super"),
        ));
        assert_eq!(
            code.matches("(self:grpc_compio::codegen::Rc<Self>,request:")
                .count(),
            4
        );
        assert_eq!(
            code.matches("(grpc_compio::codegen::Rc::clone(&self.inner),request")
                .count(),
            4
        );
    }

    #[test]
    fn package_can_be_left_out() {
        let code = text(
            CodeGenBuilder::new()
                .emit_package(false)
                .generate_server(&sample(), "super"),
        );
        assert!(code.contains("SERVICE_NAME: &str = \"TableTennis\";"));
        assert!(code.contains("\"/TableTennis/Serve\""));
    }

    #[test]
    fn comments_can_be_disabled_per_item() {
        let quiet = ["games.v2.TableTennis", "games.v2.TableTennis.Rally"]
            .map(String::from)
            .into();
        let code = text(
            CodeGenBuilder::new()
                .disable_comments(quiet)
                .generate_client(&sample(), "super"),
        );
        assert!(!code.contains("service docs"));
        assert_eq!(code.matches("/// rally docs").count(), 3);
    }

    #[test]
    fn attributes_land_on_matching_items() {
        let mut attrs = Attributes::default();
        attrs.push_mod("games.v2", "#[cfg(feature = \"games\")]");
        attrs.push_struct("v2.TableTennis", "#[doc(hidden)]");
        attrs.push_struct(".v2", "#[non_exhaustive]");
        attrs.push_trait("TableTennis", "#[allow(clippy::all)]");
        attrs.push_trait("Other", "#[must_use]");
        let mut generator = CodeGenBuilder::new();
        generator.attributes(attrs);
        let code = text(generator.generate_server(&sample(), "super"));
        assert!(code.contains("#[cfg(feature = \"games\")]\npub mod table_tennis_server"));
        assert!(code.contains("#[doc(hidden)]\n    #[derive(Debug)]"));
        assert!(code.contains("#[allow(clippy::all)]"));
        assert!(!code.contains("#[non_exhaustive]"));
        assert!(!code.contains("#[must_use]\n    #[allow(async_fn_in_trait)]"));
    }
}
