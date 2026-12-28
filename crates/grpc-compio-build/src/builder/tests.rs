use super::*;
use prost_types::{
    FileDescriptorProto, FileDescriptorSet, MethodDescriptorProto, MethodOptions,
    ServiceDescriptorProto,
};

fn rules(primitives: &'static [&'static str]) -> TypeRules {
    TypeRules {
        codec_path: PROST_CODEC.to_owned(),
        primitives,
    }
}

/// Resolves `ty` and returns the type as a string without spaces.
fn resolved(rules: &TypeRules, ty: &str, proto_path: &str, compile_wkt: bool) -> String {
    rules
        .resolve(ty, proto_path, compile_wkt)
        .to_string()
        .split_whitespace()
        .collect()
}

#[test]
fn well_known_types_come_from_prost_types() {
    let r = rules(UNIT_ONLY);
    let cases = [
        (".google.protobuf.Empty", "()"),
        (
            ".google.protobuf.StringValue",
            "::prost::alloc::string::String",
        ),
        (".google.protobuf.FieldMask", "::prost_types::FieldMask"),
        (".google.protobuf.Struct", "::prost_types::Struct"),
        (".google.protobuf.Any", "::prost_types::Any"),
    ];
    for (ty, want) in cases {
        assert_eq!(resolved(&r, ty, "super", false), want, "{ty}");
    }
}

#[test]
fn compiled_well_known_types_are_local() {
    let r = rules(UNIT_ONLY);
    for name in ["Empty", "StringValue", "Duration"] {
        let ty = format!(".google.protobuf.{name}");
        assert_eq!(
            resolved(&r, &ty, "super", true),
            format!("super::google::protobuf::{name}")
        );
    }
}

#[test]
fn only_unit_is_a_primitive_by_default() {
    let r = rules(UNIT_ONLY);
    assert_eq!(resolved(&r, "()", "super", false), "()");
    // Without the extended rules a primitive name is taken as a message.
    assert_eq!(resolved(&r, "u64", "super", false), "super::u64");
}

#[test]
fn extended_rules_accept_primitives() {
    let r = rules(WITH_PRIMITIVES);
    for ty in WITH_PRIMITIVES {
        assert_eq!(resolved(&r, ty, "crate::pb", false), *ty);
    }
    // Only exact names count: a message whose name ends like one is not one.
    assert_eq!(resolved(&r, "Menu32", "super", false), "super::Menu32");
}

#[test]
fn absolute_paths_are_kept() {
    let r = rules(UNIT_ONLY);
    for ty in ["::shared::v1::Ping", "crate::pb::Pong"] {
        assert_eq!(resolved(&r, ty, "super", false), ty);
    }
}

#[test]
fn dotted_names_go_under_the_proto_path() {
    let r = rules(UNIT_ONLY);
    let cases = [
        ("Ping", "super", "super::Ping"),
        ("chat.v1.Message", "super", "super::chat::v1::Message"),
        (".chat.v1.Message", "super", "super::chat::v1::Message"),
        ("Ping", "crate::generated", "crate::generated::Ping"),
        ("super::other::Ping", "super", "super::super::other::Ping"),
    ];
    for (ty, base, want) in cases {
        assert_eq!(resolved(&r, ty, base, false), want, "{ty} under {base}");
    }
}

#[test]
fn methods_resolve_request_and_response_separately() {
    let method = ProstMethod {
        inner: prost_build::Method {
            name: "check".to_owned(),
            proto_name: "Check".to_owned(),
            comments: Default::default(),
            input_type: ".google.protobuf.Empty".to_owned(),
            output_type: "Status".to_owned(),
            input_proto_type: ".google.protobuf.Empty".to_owned(),
            output_proto_type: ".health.Status".to_owned(),
            options: MethodOptions {
                deprecated: Some(true),
                ..Default::default()
            },
            client_streaming: false,
            server_streaming: true,
        },
        types: rules(UNIT_ONLY),
    };
    use crate::Method as _;
    let (req, resp) = method.request_response_name("super", false);
    assert_eq!(req.to_string(), "()");
    assert_eq!(resp.to_string(), "super :: Status");
    assert!(method.deprecated());
    assert_eq!(method.codec_path(), PROST_CODEC);
}

/// A file with one message and a service that has one RPC of each shape.
fn pinger_fds() -> FileDescriptorSet {
    let rpc = |name: &str, client_streaming, server_streaming| MethodDescriptorProto {
        name: Some(name.to_owned()),
        input_type: Some(".ping.Ping".to_owned()),
        output_type: Some(".ping.Ping".to_owned()),
        client_streaming: Some(client_streaming),
        server_streaming: Some(server_streaming),
        ..Default::default()
    };
    FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("ping.proto".to_owned()),
            package: Some("ping".to_owned()),
            syntax: Some("proto3".to_owned()),
            message_type: vec![prost_types::DescriptorProto {
                name: Some("Ping".to_owned()),
                ..Default::default()
            }],
            service: vec![ServiceDescriptorProto {
                name: Some("Pinger".to_owned()),
                method: vec![
                    rpc("Once", false, false),
                    rpc("Listen", false, true),
                    rpc("Send", true, false),
                    rpc("Chat", true, true),
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// A fresh, empty directory for one test's output.
fn scratch_dir(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("grpc-compio-build-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn compiles_a_descriptor_set() {
    let dir = scratch_dir("fds");
    configure()
        .out_dir(&dir)
        .emit_rerun_if_changed(false)
        .compile_fds(pinger_fds())
        .unwrap();
    let code = std::fs::read_to_string(dir.join("ping.rs")).unwrap();
    assert!(code.contains("pub struct Ping {"));
    assert!(code.contains("pub mod pinger_server {"));
    assert!(code.contains("pub mod pinger_client {"));
    assert!(code.contains("\"/ping.Pinger/Chat\""));
    assert!(code.contains("type ListenStream:"));
    assert!(code.contains("pub async fn connect<D>"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn services_can_be_switched_off() {
    let dir = scratch_dir("no-services");
    configure()
        .out_dir(&dir)
        .build_client(false)
        .build_server(false)
        .compile_fds(pinger_fds())
        .unwrap();
    let code = std::fs::read_to_string(dir.join("ping.rs")).unwrap();
    assert!(code.contains("pub struct Ping {"));
    assert!(!code.contains("pinger_server") && !code.contains("pinger_client"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn builder_settings_reach_the_generated_code() {
    let dir = scratch_dir("settings");
    configure()
        .out_dir(&dir)
        .build_client(false)
        .build_transport(false)
        .emit_package(false)
        .generate_default_stubs(true)
        .codec_path("my::Codec")
        .server_attribute("Pinger", "#[doc(alias = \"pinger\")]")
        .trait_attribute("Pinger", "#[allow(clippy::needless_lifetimes)]")
        .compile_fds(pinger_fds())
        .unwrap();
    let code = std::fs::read_to_string(dir.join("ping.rs")).unwrap();
    assert!(!code.contains("pinger_client"));
    assert!(code.contains("SERVICE_NAME: &str = \"Pinger\";"));
    assert!(code.contains("\"Once\" =>"));
    assert!(code.contains("my::Codec::default()"));
    let squashed: String = code.split_whitespace().collect();
    assert!(squashed.contains("BoxStream<grpc_compio::codec::Outgoing<super::Ping>"));
    assert!(code.contains("#[doc(alias = \"pinger\")]"));
    assert!(code.contains("#[allow(clippy::needless_lifetimes)]"));
    let _ = std::fs::remove_dir_all(&dir);
}
