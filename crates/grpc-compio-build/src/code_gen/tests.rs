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
    // By the method alone, so the server answers under a second name too.
    assert!(squashed.contains("matchmethod_of(call.path()){\"Serve\"=>{"));
    assert!(!code.contains("\"/games.v2.TableTennis/"));
    for (method, kind) in [
        ("Serve", "Unary"),
        ("Watch", "ServerStreaming"),
        ("Upload", "ClientStreaming"),
        ("Rally", "BidiStreaming"),
    ] {
        // prettyplease braces an arm only when it is long.
        let kind = format!("Some(grpc_compio::service::CallType::{kind})");
        let plain = format!("\"{method}\"=>{kind}");
        let braced = format!("\"{method}\"=>{{{kind}}}");
        assert!(
            squashed.contains(&plain) || squashed.contains(&braced),
            "missing {plain}"
        );
    }
    assert!(
        code.contains("request: grpc_compio::Request<grpc_compio::codec::Streaming<super::Ping>>")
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
    let code = text(
        CodeGenBuilder::new()
            .emit_package(false)
            .generate_client(&sample(), "super"),
    );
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
