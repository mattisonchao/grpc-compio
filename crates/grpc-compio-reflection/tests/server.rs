//! The reflection service over a real connection, through the generated
//! clients, on compio and on compio-sim.

use std::cell::RefCell;
use std::future::Future;
use std::rc::Rc;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, rt};
use grpc_compio_reflection::pb::v1::server_reflection_client::ServerReflectionClient;
use grpc_compio_reflection::pb::v1::server_reflection_request::MessageRequest as Ask;
use grpc_compio_reflection::pb::v1::server_reflection_response::MessageResponse as Answer;
use grpc_compio_reflection::pb::v1::{ExtensionRequest, ServerReflectionRequest};
use grpc_compio_reflection::pb::{v1, v1alpha};
use grpc_compio_reflection::server::{Builder, Reflection};
use prost::Message;
use prost::encoding::{WireType, encode_key, encode_varint};
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    MethodDescriptorProto, ServiceDescriptorProto,
};

/// Serves `reflection` (both versions) on a free port, runs `client`
/// against it, and stops the server once `client` is done.
async fn against<T, F, Fut>(reflection: &Reflection, client: F) -> T
where
    T: 'static,
    F: FnOnce(Channel) -> Fut,
    Fut: Future<Output = T> + 'static,
{
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let channel = Endpoint::from_shared(format!("http://{}", listener.local_addr().unwrap()))
        .unwrap()
        .connect_lazy();
    let result = Rc::new(RefCell::new(None));
    let slot = Rc::clone(&result);
    let work = client(channel);
    Server::builder()
        .add_service(reflection.v1())
        .add_service(reflection.v1alpha())
        .serve_with_listener(listener, async move {
            let value = work.await;
            *slot.borrow_mut() = Some(value);
        })
        .await
        .unwrap();
    result.take().expect("the client finished")
}

/// Sends every request on one v1 call and checks that each response
/// echoes its request.
async fn ask_all(reflection: &Reflection, asks: Vec<Ask>) -> Vec<Answer> {
    let requests: Vec<_> = asks
        .into_iter()
        .map(|ask| ServerReflectionRequest {
            host: "reflect.example".to_owned(),
            message_request: Some(ask),
        })
        .collect();
    let sent = requests.clone();
    let responses = against(reflection, |channel| async move {
        let mut call = ServerReflectionClient::new(channel)
            .server_reflection_info(Request::new(futures_util::stream::iter(requests)))
            .await
            .unwrap()
            .into_inner();
        let mut responses = Vec::new();
        while let Some(response) = call.message().await.unwrap() {
            responses.push(response);
        }
        responses
    })
    .await;
    assert_eq!(responses.len(), sent.len());
    responses
        .into_iter()
        .zip(sent)
        .map(|(response, request)| {
            assert_eq!(response.valid_host, "reflect.example");
            assert_eq!(response.original_request.as_ref(), Some(&request));
            response.message_response.expect("an answer")
        })
        .collect()
}

async fn ask_one(reflection: &Reflection, ask: Ask) -> Answer {
    ask_all(reflection, vec![ask]).await.pop().unwrap()
}

fn served_files(answer: Answer) -> Vec<Vec<u8>> {
    match answer {
        Answer::FileDescriptorResponse(files) => files.file_descriptor_proto,
        other => panic!("wanted files, got {other:?}"),
    }
}

fn served_names(answer: Answer) -> Vec<String> {
    served_files(answer)
        .iter()
        .map(|bytes| {
            FileDescriptorProto::decode(bytes.as_slice())
                .unwrap()
                .name()
                .to_owned()
        })
        .collect()
}

fn listed(answer: Answer) -> Vec<String> {
    match answer {
        Answer::ListServicesResponse(list) => {
            let mut names: Vec<_> = list.service.into_iter().map(|s| s.name).collect();
            names.sort();
            names
        }
        other => panic!("wanted a service list, got {other:?}"),
    }
}

fn not_found(answer: &Answer) -> bool {
    matches!(answer, Answer::ErrorResponse(e) if e.error_code == Code::NotFound as i32)
}

fn proto(name: &str, package: &str, imports: &[&str]) -> FileDescriptorProto {
    FileDescriptorProto {
        name: Some(name.to_owned()),
        package: Some(package.to_owned()),
        dependency: imports.iter().map(|s| (*s).to_owned()).collect(),
        syntax: Some("proto2".to_owned()),
        ..Default::default()
    }
}

fn message(name: &str) -> DescriptorProto {
    DescriptorProto {
        name: Some(name.to_owned()),
        ..Default::default()
    }
}

/// A small library: `shop/order.proto` imports `shop/money.proto` and
/// `common/time.proto`; `shop/money.proto` imports `common/time.proto` too.
/// `shop/audit.proto` extends `shop.Order` with fields 500 and 501.
fn shop() -> FileDescriptorSet {
    let mut time = proto("common/time.proto", "common", &[]);
    time.message_type.push(message("Instant"));

    let mut money = proto("shop/money.proto", "shop", &["common/time.proto"]);
    money.message_type.push(message("Amount"));

    let mut order = proto(
        "shop/order.proto",
        "shop",
        &["shop/money.proto", "common/time.proto"],
    );
    order.message_type.push(DescriptorProto {
        extension_range: vec![prost_types::descriptor_proto::ExtensionRange {
            start: Some(500),
            end: Some(600),
            options: None,
        }],
        ..message("Order")
    });
    order.service.push(ServiceDescriptorProto {
        name: Some("Checkout".to_owned()),
        method: vec![MethodDescriptorProto {
            name: Some("Pay".to_owned()),
            input_type: Some(".shop.Order".to_owned()),
            output_type: Some(".shop.Amount".to_owned()),
            ..Default::default()
        }],
        ..Default::default()
    });

    let mut audit = proto("shop/audit.proto", "shop.audit", &["shop/order.proto"]);
    for (name, number) in [("clerk", 501), ("till", 500)] {
        audit.extension.push(FieldDescriptorProto {
            name: Some(name.to_owned()),
            number: Some(number),
            extendee: Some(".shop.Order".to_owned()),
            label: Some(Label::Optional as i32),
            r#type: Some(Type::Int32 as i32),
            ..Default::default()
        });
    }
    audit.service.push(ServiceDescriptorProto {
        name: Some("Auditor".to_owned()),
        ..Default::default()
    });

    FileDescriptorSet {
        file: vec![time, money, order, audit],
    }
}

fn shop_reflection(describe_self: bool) -> Reflection {
    let encoded = shop().encode_to_vec();
    Builder::configure()
        .register_encoded_file_descriptor_set(&encoded)
        .include_reflection_service(describe_self)
        .build()
        .unwrap()
}

/// The encoding of a file carrying field 50_000, which `prost_types`
/// doesn't know and so would drop when decoding.
fn file_with_unknown_field() -> Vec<u8> {
    let mut file = proto("opts.proto", "opts", &[]);
    file.message_type.push(message("Tagged"));
    let mut bytes = file.encode_to_vec();
    encode_key(50_000, WireType::Varint, &mut bytes);
    encode_varint(42, &mut bytes);
    bytes
}

fn as_encoded_set(file: &[u8]) -> Vec<u8> {
    let mut set = Vec::new();
    encode_key(1, WireType::LengthDelimited, &mut set);
    encode_varint(file.len() as u64, &mut set);
    set.extend_from_slice(file);
    set
}

#[test]
fn lists_found_services_and_itself() {
    rt::test(|| async {
        let services =
            listed(ask_one(&shop_reflection(true), Ask::ListServices(String::new())).await);
        assert_eq!(
            services,
            [
                "grpc.reflection.v1.ServerReflection",
                "shop.Checkout",
                "shop.audit.Auditor"
            ]
        );

        let services =
            listed(ask_one(&shop_reflection(false), Ask::ListServices(String::new())).await);
        assert_eq!(services, ["shop.Checkout", "shop.audit.Auditor"]);
    });
}

#[test]
fn explicit_service_names_replace_the_found_ones() {
    rt::test(|| async {
        let encoded = shop().encode_to_vec();
        let reflection = Builder::configure()
            .register_encoded_file_descriptor_set(&encoded)
            .with_service_name("shop.Checkout")
            .with_service_name("not.in.Any.File")
            .build()
            .unwrap();
        let services = listed(ask_one(&reflection, Ask::ListServices(String::new())).await);
        assert_eq!(
            services,
            [
                "grpc.reflection.v1.ServerReflection",
                "not.in.Any.File",
                "shop.Checkout"
            ]
        );
    });
}

#[test]
fn describes_itself_unless_told_not_to() {
    rt::test(|| async {
        let own_file = Ask::FileByFilename("grpc/reflection/v1/reflection.proto".to_owned());
        let answer = ask_one(&shop_reflection(true), own_file.clone()).await;
        let expected = FileDescriptorSet::decode(v1::FILE_DESCRIPTOR_SET)
            .unwrap()
            .file[0]
            .encode_to_vec();
        assert_eq!(served_files(answer), [expected]);

        assert!(not_found(&ask_one(&shop_reflection(false), own_file).await));
    });
}

#[test]
fn every_kind_of_symbol_leads_to_its_file() {
    rt::test(|| async {
        let symbols = [
            "shop.Checkout",
            "shop.Checkout.Pay",
            "shop.Order",
            "shop.audit.till",
        ];
        let answers = ask_all(
            &shop_reflection(false),
            symbols
                .iter()
                .map(|s| Ask::FileContainingSymbol((*s).to_owned()))
                .collect(),
        )
        .await;
        let first_files: Vec<_> = answers
            .into_iter()
            .map(|a| served_names(a).swap_remove(0))
            .collect();
        assert_eq!(
            first_files,
            [
                "shop/order.proto",
                "shop/order.proto",
                "shop/order.proto",
                "shop/audit.proto"
            ]
        );
    });
}

#[test]
fn imports_follow_once_per_call() {
    rt::test(|| async {
        let answers = ask_all(
            &shop_reflection(false),
            vec![
                Ask::FileByFilename("shop/order.proto".to_owned()),
                Ask::FileByFilename("shop/audit.proto".to_owned()),
                Ask::FileContainingSymbol("common.Instant".to_owned()),
            ],
        )
        .await;
        let names: Vec<_> = answers.into_iter().map(served_names).collect();
        assert_eq!(
            names[0],
            ["shop/order.proto", "shop/money.proto", "common/time.proto"]
        );
        assert_eq!(names[1], ["shop/audit.proto"]);
        // Asked for directly, a file comes again.
        assert_eq!(names[2], ["common/time.proto"]);

        // A new call starts afresh.
        let again = ask_one(
            &shop_reflection(false),
            Ask::FileByFilename("shop/money.proto".to_owned()),
        )
        .await;
        assert_eq!(
            served_names(again),
            ["shop/money.proto", "common/time.proto"]
        );
    });
}

#[test]
fn extension_lookups() {
    rt::test(|| async {
        let answers = ask_all(
            &shop_reflection(false),
            vec![
                Ask::AllExtensionNumbersOfType("shop.Order".to_owned()),
                Ask::AllExtensionNumbersOfType("shop.Amount".to_owned()),
                Ask::FileContainingExtension(ExtensionRequest {
                    containing_type: "shop.Order".to_owned(),
                    extension_number: 501,
                }),
                Ask::FileContainingExtension(ExtensionRequest {
                    containing_type: "shop.Order".to_owned(),
                    extension_number: 502,
                }),
            ],
        )
        .await;
        let mut answers = answers.into_iter();

        let Some(Answer::AllExtensionNumbersResponse(order)) = answers.next() else {
            panic!("wanted extension numbers");
        };
        assert_eq!(order.base_type_name, "shop.Order");
        assert_eq!(order.extension_number, [500, 501]);

        let Some(Answer::AllExtensionNumbersResponse(amount)) = answers.next() else {
            panic!("wanted extension numbers");
        };
        assert_eq!(amount.base_type_name, "shop.Amount");
        assert!(amount.extension_number.is_empty());

        assert_eq!(
            served_names(answers.next().unwrap()),
            [
                "shop/audit.proto",
                "shop/order.proto",
                "shop/money.proto",
                "common/time.proto"
            ]
        );
        assert!(not_found(&answers.next().unwrap()));
    });
}

#[test]
fn misses_are_answered_and_the_call_continues() {
    rt::test(|| async {
        let answers = ask_all(
            &shop_reflection(false),
            vec![
                Ask::FileContainingSymbol("shop.Refund".to_owned()),
                Ask::FileByFilename("shop/refund.proto".to_owned()),
                Ask::AllExtensionNumbersOfType("shop.Refund".to_owned()),
                Ask::FileContainingExtension(ExtensionRequest {
                    containing_type: "shop.Refund".to_owned(),
                    extension_number: 500,
                }),
                Ask::FileByFilename("common/time.proto".to_owned()),
            ],
        )
        .await;
        assert!(answers[..4].iter().all(not_found), "{answers:?}");
        assert_eq!(served_names(answers[4].clone()), ["common/time.proto"]);
    });
}

#[test]
fn an_empty_request_fails_the_call() {
    rt::test(|| async {
        let reflection = shop_reflection(true);
        let status = against(&reflection, |channel| async move {
            let opened = ServerReflectionClient::new(channel)
                .server_reflection_info(Request::new(futures_util::stream::iter([
                    ServerReflectionRequest {
                        host: String::new(),
                        message_request: None,
                    },
                ])))
                .await;
            // The failure may arrive as the call opens or as its first
            // message, depending on whether headers were sent first.
            match opened {
                Err(status) => status,
                Ok(call) => call.into_inner().message().await.unwrap_err(),
            }
        })
        .await;
        assert_eq!(status.code(), Code::InvalidArgument);
    });
}

#[test]
fn unknown_descriptor_fields_reach_the_client() {
    rt::test(|| async {
        let raw = file_with_unknown_field();
        assert_ne!(
            FileDescriptorProto::decode(raw.as_slice())
                .unwrap()
                .encode_to_vec(),
            raw,
            "prost should drop the unknown field"
        );
        let set = as_encoded_set(&raw);
        let decoded = FileDescriptorSet {
            file: vec![FileDescriptorProto::decode(raw.as_slice()).unwrap()],
        };
        // The decoded copy, registered first, still loses to the encoded one.
        let reflection = Builder::configure()
            .register_file_descriptor_set(decoded)
            .register_encoded_file_descriptor_set(&set)
            .build()
            .unwrap();
        let answers = ask_all(
            &reflection,
            vec![
                Ask::FileByFilename("opts.proto".to_owned()),
                Ask::FileContainingSymbol("opts.Tagged".to_owned()),
            ],
        )
        .await;
        for answer in answers {
            assert_eq!(served_files(answer), std::slice::from_ref(&raw));
        }
    });
}

#[test]
fn v1alpha_clients_get_the_same_answers() {
    rt::test(|| async {
        use v1alpha::server_reflection_client::ServerReflectionClient as AlphaClient;
        use v1alpha::server_reflection_request::MessageRequest as AlphaAsk;
        use v1alpha::server_reflection_response::MessageResponse as AlphaAnswer;

        let reflection = shop_reflection(true);
        let asks = [
            AlphaAsk::ListServices(String::new()),
            AlphaAsk::FileContainingSymbol("shop.Checkout".to_owned()),
            AlphaAsk::FileContainingSymbol("shop.Nothing".to_owned()),
        ];
        let requests: Vec<_> = asks
            .into_iter()
            .map(|ask| v1alpha::ServerReflectionRequest {
                host: "old.example".to_owned(),
                message_request: Some(ask),
            })
            .collect();
        let responses = against(&reflection, |channel| async move {
            let mut call = AlphaClient::new(channel)
                .server_reflection_info(Request::new(futures_util::stream::iter(requests)))
                .await
                .unwrap()
                .into_inner();
            let mut out = Vec::new();
            while let Some(response) = call.message().await.unwrap() {
                out.push(response);
            }
            out
        })
        .await;
        assert_eq!(responses.len(), 3);
        assert!(responses.iter().all(|r| r.valid_host == "old.example"));
        let mut answers = responses.into_iter().map(|r| r.message_response.unwrap());

        let Some(AlphaAnswer::ListServicesResponse(list)) = answers.next() else {
            panic!("wanted a service list");
        };
        assert!(
            list.service
                .iter()
                .any(|s| s.name == "grpc.reflection.v1alpha.ServerReflection")
        );
        assert!(
            !list
                .service
                .iter()
                .any(|s| s.name == "grpc.reflection.v1.ServerReflection")
        );

        let Some(AlphaAnswer::FileDescriptorResponse(files)) = answers.next() else {
            panic!("wanted files");
        };
        assert_eq!(files.file_descriptor_proto.len(), 3);

        let Some(AlphaAnswer::ErrorResponse(error)) = answers.next() else {
            panic!("wanted an error");
        };
        assert_eq!(error.error_code, Code::NotFound as i32);
    });
}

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
