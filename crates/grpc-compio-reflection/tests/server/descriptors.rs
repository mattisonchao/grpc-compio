use super::*;

#[test]
fn build_rejects_bad_descriptors() {
    // A length prefix promising more bytes than follow.
    let truncated = [0x0a, 0x10, 0x00];
    assert!(
        Builder::configure()
            .register_encoded_file_descriptor_set(&truncated)
            .build()
            .is_err()
    );

    let mut nameless_service = proto("svc.proto", "svc", &[]);
    nameless_service
        .service
        .push(ServiceDescriptorProto::default());
    let err = Builder::configure()
        .register_file_descriptor_set(FileDescriptorSet {
            file: vec![nameless_service],
        })
        .build()
        .unwrap_err();
    assert!(!err.to_string().is_empty());

    let unnamed_file = FileDescriptorSet {
        file: vec![FileDescriptorProto::default()],
    };
    assert!(
        Builder::configure()
            .register_file_descriptor_set(unnamed_file)
            .build_v1()
            .is_err()
    );
}

#[test]
fn reflection_can_be_shared_across_threads() {
    fn shared<T: Clone + Send + Sync + 'static>() {}
    shared::<Reflection>();
}

/// Top-level enums, files without a package, extensions declared inside a
/// message, and length-delimited fields of the set other than its files
/// all index; `build_v1alpha` and `Debug` work.
#[test]
fn less_common_descriptor_shapes_index() {
    use prost_types::{EnumDescriptorProto, EnumValueDescriptorProto};

    let mut bare = proto("bare.proto", "", &[]);
    bare.package = None;
    bare.enum_type.push(EnumDescriptorProto {
        name: Some("Color".to_owned()),
        value: vec![EnumValueDescriptorProto {
            name: Some("RED".to_owned()),
            number: Some(0),
            options: None,
        }],
        ..Default::default()
    });
    bare.message_type.push(DescriptorProto {
        extension: vec![FieldDescriptorProto {
            name: Some("nested_ext".to_owned()),
            number: Some(100),
            extendee: Some(".Host".to_owned()),
            label: Some(Label::Optional as i32),
            r#type: Some(Type::Int32 as i32),
            ..Default::default()
        }],
        ..message("Holder")
    });
    bare.message_type.push(DescriptorProto {
        extension_range: vec![prost_types::descriptor_proto::ExtensionRange {
            start: Some(100),
            end: Some(200),
            options: None,
        }],
        ..message("Host")
    });
    // The set, then a length-delimited field 2 that isn't a file.
    let mut set = as_encoded_set(&bare.encode_to_vec());
    encode_key(2, WireType::LengthDelimited, &mut set);
    encode_varint(3, &mut set);
    set.extend_from_slice(b"abc");

    let reflection = Builder::configure()
        .register_encoded_file_descriptor_set(&set)
        .build()
        .unwrap();
    let debug = format!("{reflection:?}");
    assert!(debug.contains("Index"), "{debug}");
    assert!(debug.contains("symbols: "), "{debug}");

    rt::test(|| {
        let reflection = reflection.clone();
        async move {
            let answers = ask_all(
                &reflection,
                vec![
                    Ask::FileContainingSymbol("Color".to_owned()),
                    Ask::FileContainingSymbol("Color.RED".to_owned()),
                    Ask::FileContainingSymbol("Holder.nested_ext".to_owned()),
                    Ask::FileContainingExtension(ExtensionRequest {
                        containing_type: "Host".to_owned(),
                        extension_number: 100,
                    }),
                ],
            )
            .await;
            for answer in answers {
                assert_eq!(served_names(answer), ["bare.proto"]);
            }
        }
    });

    let server = Builder::configure()
        .register_encoded_file_descriptor_set(&set)
        .build_v1alpha()
        .unwrap();
    let _: v1alpha::server_reflection_server::ServerReflectionServer<_> = server;
}

/// Every kind of nameless declaration, and every way an encoded set can be
/// malformed, fails the build; a good one builds for v1.
#[test]
fn build_rejects_each_nameless_kind_and_malformed_sets() {
    use prost_types::{EnumDescriptorProto, EnumValueDescriptorProto, OneofDescriptorProto};

    let named_enum = |values: Vec<EnumValueDescriptorProto>| EnumDescriptorProto {
        name: Some("E".to_owned()),
        value: values,
        ..Default::default()
    };
    let nameless_field = FieldDescriptorProto::default();
    let cases: Vec<(&str, FileDescriptorProto)> = vec![
        ("message", {
            let mut f = proto("a.proto", "a", &[]);
            f.message_type.push(DescriptorProto::default());
            f
        }),
        ("field", {
            let mut f = proto("a.proto", "a", &[]);
            f.message_type.push(DescriptorProto {
                field: vec![nameless_field.clone()],
                ..message("M")
            });
            f
        }),
        ("oneof", {
            let mut f = proto("a.proto", "a", &[]);
            f.message_type.push(DescriptorProto {
                oneof_decl: vec![OneofDescriptorProto::default()],
                ..message("M")
            });
            f
        }),
        ("nested message", {
            let mut f = proto("a.proto", "a", &[]);
            f.message_type.push(DescriptorProto {
                nested_type: vec![DescriptorProto::default()],
                ..message("M")
            });
            f
        }),
        ("nested enum", {
            let mut f = proto("a.proto", "a", &[]);
            f.message_type.push(DescriptorProto {
                enum_type: vec![EnumDescriptorProto::default()],
                ..message("M")
            });
            f
        }),
        ("nested extension", {
            let mut f = proto("a.proto", "a", &[]);
            f.message_type.push(DescriptorProto {
                extension: vec![nameless_field.clone()],
                ..message("M")
            });
            f
        }),
        ("enum", {
            let mut f = proto("a.proto", "a", &[]);
            f.enum_type.push(EnumDescriptorProto::default());
            f
        }),
        ("enum value", {
            let mut f = proto("a.proto", "a", &[]);
            f.enum_type
                .push(named_enum(vec![EnumValueDescriptorProto::default()]));
            f
        }),
        ("extension", {
            let mut f = proto("a.proto", "a", &[]);
            f.extension.push(nameless_field.clone());
            f
        }),
        ("method", {
            let mut f = proto("a.proto", "a", &[]);
            f.service.push(ServiceDescriptorProto {
                name: Some("S".to_owned()),
                method: vec![MethodDescriptorProto::default()],
                ..Default::default()
            });
            f
        }),
    ];
    for (kind, file) in cases {
        let decoded = Builder::configure()
            .register_file_descriptor_set(FileDescriptorSet {
                file: vec![file.clone()],
            })
            .build();
        assert!(decoded.is_err(), "decoded nameless {kind}");
        let encoded = Builder::configure()
            .register_encoded_file_descriptor_set(&as_encoded_set(&file.encode_to_vec()))
            .build();
        assert!(encoded.is_err(), "encoded nameless {kind}");
    }

    let mut bad_key = Vec::new();
    encode_varint(0, &mut bad_key); // field number 0
    let mut bad_varint = Vec::new();
    encode_key(2, WireType::Varint, &mut bad_varint);
    bad_varint.push(0x80); // a varint that never ends
    let mut bad_length = Vec::new();
    encode_key(1, WireType::LengthDelimited, &mut bad_length);
    bad_length.push(0x80);
    let not_a_file = as_encoded_set(&[0xff, 0xff]);
    for (what, set) in [
        ("bad key", bad_key),
        ("bad varint", bad_varint),
        ("bad length", bad_length),
        ("not a file", not_a_file),
    ] {
        assert!(
            Builder::configure()
                .register_encoded_file_descriptor_set(&set)
                .build()
                .is_err(),
            "{what}"
        );
    }

    let encoded = shop().encode_to_vec();
    assert!(
        Builder::configure()
            .register_encoded_file_descriptor_set(&encoded)
            .build_v1()
            .is_ok()
    );
}

/// A request that doesn't decode fails the call with the decode error.
#[test]
fn a_malformed_request_fails_the_call() {
    /// Field 4 (`file_containing_symbol`, a string) as a varint.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Malformed {
        #[prost(int64, tag = "4")]
        symbol: i64,
    }

    rt::test(|| async {
        let reflection = shop_reflection(false);
        let code = against(&reflection, |channel| async move {
            let grpc = grpc_compio::client::Grpc::new(channel);
            let result = grpc
                .streaming(
                    Request::new(futures_util::stream::iter([Malformed { symbol: 7 }])),
                    "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
                    grpc_compio::codec::ProstCodec::<Malformed, v1::ServerReflectionResponse>::default(),
                )
                .await;
            match result {
                Ok(response) => response.into_inner().message().await.unwrap_err().code(),
                Err(status) => status.code(),
            }
        })
        .await;
        assert_eq!(code, Code::Internal);
    });
}
