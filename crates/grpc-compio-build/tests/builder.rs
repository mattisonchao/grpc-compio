//! The builder end to end: every setting reaches the generated code (or
//! `prost-build`), from a parsed `FileDescriptorSet` and from `.proto`
//! files through the bundled `protoc`, plus the errors and panics a
//! misconfigured build gets, and code generation for a hand-written
//! service.

use std::path::{Path, PathBuf};

use grpc_compio_build::{CodeGenBuilder, Config, FileDescriptorSet, Method, Service, configure};
use proc_macro2::TokenStream;
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, MethodDescriptorProto,
    MethodOptions, ServiceDescriptorProto, field_descriptor_proto,
};

/// A fresh, empty directory for one test.
fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "grpc-compio-build-{name}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn read(dir: &Path, file: &str) -> String {
    std::fs::read_to_string(dir.join(file)).unwrap()
}

fn message(name: &str) -> DescriptorProto {
    DescriptorProto {
        name: Some(name.to_owned()),
        field: vec![FieldDescriptorProto {
            name: Some("payload".to_owned()),
            number: Some(1),
            label: Some(field_descriptor_proto::Label::Optional as i32),
            r#type: Some(field_descriptor_proto::Type::Bytes as i32),
            json_name: Some("payload".to_owned()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn method(
    name: &str,
    input: &str,
    output: &str,
    client: bool,
    server: bool,
) -> MethodDescriptorProto {
    MethodDescriptorProto {
        name: Some(name.to_owned()),
        input_type: Some(input.to_owned()),
        output_type: Some(output.to_owned()),
        client_streaming: Some(client),
        server_streaming: Some(server),
        ..Default::default()
    }
}

/// `demo.proto`: two messages and a service with a method of each kind,
/// one taking `google.protobuf.Empty` and one deprecated.
fn demo() -> FileDescriptorSet {
    let mut deprecated = method("Old", ".demo.Req", ".demo.Resp", false, false);
    deprecated.options = Some(MethodOptions {
        deprecated: Some(true),
        ..Default::default()
    });
    FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("demo.proto".to_owned()),
            package: Some("demo".to_owned()),
            syntax: Some("proto3".to_owned()),
            dependency: vec!["google/protobuf/empty.proto".to_owned()],
            message_type: vec![message("Req"), message("Resp")],
            service: vec![ServiceDescriptorProto {
                name: Some("Demo".to_owned()),
                method: vec![
                    method("Unary", ".demo.Req", ".demo.Resp", false, false),
                    method("Upload", ".demo.Req", ".demo.Resp", true, false),
                    method("Download", ".demo.Req", ".demo.Resp", false, true),
                    method("Chat", ".demo.Req", ".demo.Resp", true, true),
                    method("Ping", ".google.protobuf.Empty", ".demo.Resp", false, false),
                    deprecated,
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

const DEMO_PROTO: &str = r#"
syntax = "proto3";
package demo;
import "google/protobuf/empty.proto";
message Req { bytes payload = 1; }
message Resp { bytes payload = 1; map<string, string> labels = 2; }
service Demo {
  rpc Unary(Req) returns (Resp);
  rpc Ping(google.protobuf.Empty) returns (Resp);
}
"#;

/// Every setting at once, from a parsed descriptor set.
#[test]
fn every_setting_reaches_the_generated_code() {
    let out = scratch("settings");
    configure()
        .out_dir(&out)
        .build_transport(false)
        .emit_package(true)
        .extern_path(".other.pkg", "::other")
        .field_attribute(".demo.Req.payload", "#[allow(dead_code)]")
        .message_attribute(".demo.Req", "#[derive(Eq)]")
        .enum_attribute(".demo", "#[allow(unused)]")
        .type_attribute(".demo.Resp", "#[derive(Hash)]")
        .boxed(".demo.Resp.payload")
        .btree_map(".")
        .bytes(".")
        .skip_debug([".demo.Resp"])
        .server_mod_attribute(".", "#[allow(clippy::all)]")
        .server_attribute("Demo", "#[derive(Debug)]")
        .client_mod_attribute(".", "#[allow(missing_docs)]")
        .client_attribute("Demo", "#[derive(Debug)]")
        .trait_attribute(".demo.Demo", "#[allow(async_fn_in_trait)]")
        .proto_path("crate::pb")
        .codec_path("crate::Codec")
        .compile_well_known_types(false)
        .extended_rust_types(true)
        .generate_default_stubs(true)
        .use_rc_self(true)
        .disable_comments(["demo.Demo.Unary"])
        .include_file("_include.rs")
        .compile_fds(demo())
        .unwrap();
    let code = read(&out, "demo.rs");
    for wanted in [
        "#[derive(Eq)]",
        "#[derive(Hash)]",
        "#[allow(dead_code)]",
        "#[allow(clippy::all)]",
        "#[allow(missing_docs)]",
        "#[allow(async_fn_in_trait)]",
        "crate::pb::Req",
        "crate::Codec",
        "#[deprecated]",
        "Rc<Self>",
    ] {
        assert!(code.contains(wanted), "{wanted} missing from:\n{code}");
    }
    assert!(read(&out, "_include.rs").contains("demo.rs"));
    std::fs::remove_dir_all(&out).unwrap();
}

/// A client-only and a server-only build, with the free functions'
/// defaults where they apply.
#[test]
fn client_or_server_alone() {
    let client = scratch("client-only");
    configure()
        .out_dir(&client)
        .build_server(false)
        .compile_fds(demo())
        .unwrap();
    let code = read(&client, "demo.rs");
    assert!(
        code.contains("DemoClient") && !code.contains("DemoServer"),
        "{code}"
    );

    let server = scratch("server-only");
    configure()
        .out_dir(&server)
        .build_client(false)
        .compile_fds_with_config(demo(), Config::new())
        .unwrap();
    let code = read(&server, "demo.rs");
    assert!(
        code.contains("DemoServer") && !code.contains("DemoClient"),
        "{code}"
    );

    // Neither: only the messages.
    let messages = scratch("messages-only");
    configure()
        .out_dir(&messages)
        .build_client(false)
        .build_server(false)
        .compile_fds(demo())
        .unwrap();
    assert!(!read(&messages, "demo.rs").contains("Demo"));
    for dir in [client, server, messages] {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// The bundled `protoc` compiles `.proto` files, writes the descriptor
/// set, and a second build reads it back without running `protoc`.
#[test]
fn proto_files_through_the_bundled_protoc() {
    let dir = scratch("protoc");
    let proto = dir.join("demo.proto");
    std::fs::write(&proto, DEMO_PROTO).unwrap();
    let out = dir.join("out");
    std::fs::create_dir_all(&out).unwrap();
    let fds = dir.join("demo.fds");
    configure()
        .out_dir(&out)
        .emit_rerun_if_changed(true)
        .file_descriptor_set_path(&fds)
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(&[&proto], &[&dir])
        .unwrap();
    let code = read(&out, "demo.rs");
    assert!(code.contains("DemoClient"), "{code}");
    assert!(fds.exists());

    // From the descriptor set alone.
    let again = dir.join("again");
    std::fs::create_dir_all(&again).unwrap();
    configure()
        .out_dir(&again)
        .emit_rerun_if_changed(false)
        .file_descriptor_set_path(&fds)
        .skip_protoc_run()
        .compile_protos(&[&proto], &[&dir])
        .unwrap();
    assert_eq!(read(&again, "demo.rs"), code);

    // `compile_well_known_types` and a `prost-build` config of one's own.
    let wkt = dir.join("wkt");
    std::fs::create_dir_all(&wkt).unwrap();
    configure()
        .out_dir(&wkt)
        .compile_well_known_types(true)
        .extern_path(".google.protobuf", "::prost_types")
        .compile_with_config(Config::new(), &[&proto], &[&dir])
        .unwrap();
    assert!(read(&wkt, "demo.rs").contains("DemoClient"));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `PROTOC` names the `protoc` to run instead of the bundled one. The
/// variable is set for a child run of this test binary, not in this
/// process.
#[test]
fn protoc_from_the_environment() {
    if std::env::var_os("GRPC_COMPIO_TEST_CHILD").is_some() {
        let dir = scratch("env-protoc");
        let proto = dir.join("demo.proto");
        std::fs::write(&proto, DEMO_PROTO).unwrap();
        // The bundled `protoc` brings its own include path; with `PROTOC`
        // set, pass it explicitly.
        let include = protoc_bin_vendored::include_path().unwrap();
        configure()
            .out_dir(&dir)
            .compile_protos(&[proto.as_path()], &[dir.as_path(), include.as_path()])
            .unwrap();
        assert!(read(&dir, "demo.rs").contains("DemoClient"));
        std::fs::remove_dir_all(&dir).unwrap();
        return;
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "protoc_from_the_environment", "--test-threads=1"])
        .env("GRPC_COMPIO_TEST_CHILD", "1")
        .env("PROTOC", protoc_bin_vendored::protoc_bin_path().unwrap())
        .status()
        .unwrap();
    assert!(status.success());
}

/// Without `out_dir` outside a build script there is nowhere to write; a
/// path without a directory has no include directory.
#[test]
fn errors_without_an_output_directory() {
    if std::env::var_os("OUT_DIR").is_some() {
        return;
    }
    let err = grpc_compio_build::compile_fds(demo()).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    let dir = scratch("no-out-dir");
    let proto = dir.join("demo.proto");
    std::fs::write(&proto, DEMO_PROTO).unwrap();
    let err = grpc_compio_build::compile_protos(&proto).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    let err = grpc_compio_build::compile_protos("").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}

/// Attribute source that isn't attributes, and a module path that doesn't
/// lex, fail the build script loudly.
#[test]
fn malformed_settings_panic() {
    let out = scratch("panics");
    let attribute = std::panic::catch_unwind(|| {
        configure()
            .out_dir(&out)
            .server_attribute(".", "not an attribute")
            .compile_fds(demo())
    });
    assert!(attribute.is_err());
    let rust_type = std::panic::catch_unwind(|| {
        configure()
            .out_dir(&out)
            .proto_path("unbalanced(")
            .compile_fds(demo())
    });
    assert!(rust_type.is_err());
}

/// The service generator on its own, as a caller driving `prost-build`
/// would use it: with neither side wanted, it adds nothing.
#[test]
fn service_generator_alone() {
    let mut generator = configure()
        .build_client(false)
        .build_server(false)
        .service_generator();
    let service = prost_build::Service {
        name: "Demo".to_owned(),
        proto_name: "Demo".to_owned(),
        package: "demo".to_owned(),
        comments: Default::default(),
        methods: Vec::new(),
        options: Default::default(),
    };
    let mut buf = String::new();
    generator.generate(service, &mut buf);
    assert!(buf.is_empty());
}

/// A hand-written service: methods aren't deprecated unless they say so.
#[test]
fn hand_written_service() {
    struct Svc(Vec<Unary>);
    struct Unary;

    impl Service for Svc {
        type Comment = String;
        type Method = Unary;

        fn name(&self) -> &str {
            "Svc"
        }
        fn package(&self) -> &str {
            "hand"
        }
        fn identifier(&self) -> &str {
            "Svc"
        }
        fn methods(&self) -> &[Unary] {
            &self.0
        }
        fn comment(&self) -> &[String] {
            &[]
        }
    }

    impl Method for Unary {
        type Comment = String;

        fn name(&self) -> &str {
            "call"
        }
        fn identifier(&self) -> &str {
            "Call"
        }
        fn codec_path(&self) -> &str {
            "crate::Codec"
        }
        fn client_streaming(&self) -> bool {
            false
        }
        fn server_streaming(&self) -> bool {
            false
        }
        fn comment(&self) -> &[String] {
            &[]
        }
        fn request_response_name(&self, _: &str, _: bool) -> (TokenStream, TokenStream) {
            (quote::quote!(crate::Req), quote::quote!(crate::Resp))
        }
    }

    let client = CodeGenBuilder::new()
        .generate_client(&Svc(vec![Unary]), "super")
        .to_string();
    assert!(client.contains("SvcClient"), "{client}");
    assert!(!client.contains("deprecated"), "{client}");
}
