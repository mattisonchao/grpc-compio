/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

// Adapted from tonic-reflection 0.14.11 `tests/server.rs` and
// `tests/versions.rs` for grpc-compio, with tests of dependencies,
// extensions and errors added.

//! The reflection service end to end, over the generated clients. Runs on
//! compio and under the deterministic runtime.

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt;
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request};
use grpc_compio_reflection::pb::v1::server_reflection_client::ServerReflectionClient;
use grpc_compio_reflection::pb::v1::server_reflection_request::MessageRequest;
use grpc_compio_reflection::pb::v1::server_reflection_response::MessageResponse;
use grpc_compio_reflection::pb::v1::{
    ExtensionRequest, FILE_DESCRIPTOR_SET, ServerReflectionRequest, ServerReflectionResponse,
    ServiceResponse,
};
use grpc_compio_reflection::pb::v1alpha;
use grpc_compio_reflection::server::{Builder, Reflection};
use prost::Message;
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    ServiceDescriptorProto,
};

/// A one-shot signal, for shutting a server down.
#[derive(Clone, Default)]
struct Trigger(Rc<RefCell<(bool, Option<Waker>)>>);

impl Trigger {
    fn fire(&self) {
        let mut s = self.0.borrow_mut();
        s.0 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    async fn wait(self) {
        poll_fn(|cx| {
            let mut s = self.0.borrow_mut();
            if s.0 {
                Poll::Ready(())
            } else {
                s.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }
}

struct Running {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect_lazy()
    }
}

/// Serves `reflection` (both versions) on this core, on a free port.
async fn start(reflection: &Reflection) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let router = Server::builder()
        .add_service(reflection.v1())
        .add_service(reflection.v1alpha());
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

fn request(message_request: MessageRequest) -> ServerReflectionRequest {
    ServerReflectionRequest {
        host: String::new(),
        message_request: Some(message_request),
    }
}

/// Sends `requests` on one v1 call and returns every response.
async fn exchange(
    reflection: &Reflection,
    requests: Vec<ServerReflectionRequest>,
) -> Vec<ServerReflectionResponse> {
    let server = start(reflection).await;
    let client = ServerReflectionClient::new(server.channel());
    let n = requests.len();
    let mut inbound = client
        .server_reflection_info(Request::new(futures_util::stream::iter(requests)))
        .await
        .expect("request")
        .into_inner();
    let mut out = Vec::new();
    while let Some(response) = inbound.message().await.expect("successful response") {
        out.push(response);
    }
    // One response per request, in order.
    assert_eq!(out.len(), n);
    drop(inbound);
    server.shutdown().await;
    out
}

async fn make_test_reflection_request_for(
    reflection: &Reflection,
    request: ServerReflectionRequest,
) -> MessageResponse {
    let mut responses = exchange(reflection, vec![request.clone()]).await;
    let response = responses.pop().unwrap();
    assert_eq!(response.original_request, Some(request));
    response.message_response.expect("some MessageResponse")
}

async fn make_test_reflection_request(request: ServerReflectionRequest) -> MessageResponse {
    let reflection = Builder::configure().build().unwrap();
    make_test_reflection_request_for(&reflection, request).await
}

fn get_encoded_reflection_service_fd() -> Vec<u8> {
    let mut expected = Vec::new();
    FileDescriptorSet::decode(FILE_DESCRIPTOR_SET)
        .expect("decode reflection service file descriptor set")
        .file[0]
        .encode(&mut expected)
        .expect("encode reflection service file descriptor");
    expected
}

fn files(response: MessageResponse) -> Vec<Vec<u8>> {
    match response {
        MessageResponse::FileDescriptorResponse(descriptor) => descriptor.file_descriptor_proto,
        other => panic!("expected a FileDescriptorResponse, got {other:?}"),
    }
}

fn file_names(response: MessageResponse) -> Vec<String> {
    files(response)
        .iter()
        .map(|raw| {
            FileDescriptorProto::decode(raw.as_slice())
                .unwrap()
                .name()
                .to_owned()
        })
        .collect()
}

fn error_code(response: MessageResponse) -> Code {
    match response {
        MessageResponse::ErrorResponse(error) => Code::from_i32(error.error_code),
        other => panic!("expected an ErrorResponse, got {other:?}"),
    }
}

#[test]
fn test_list_services() {
    rt::test(|| async {
        let response =
            make_test_reflection_request(request(MessageRequest::ListServices(String::new())))
                .await;

        if let MessageResponse::ListServicesResponse(services) = response {
            assert_eq!(
                services.service,
                vec![ServiceResponse {
                    name: String::from("grpc.reflection.v1.ServerReflection")
                }]
            );
        } else {
            panic!("Expected a ListServicesResponse variant");
        }
    });
}

#[test]
fn test_file_by_filename() {
    rt::test(|| async {
        let response = make_test_reflection_request(request(MessageRequest::FileByFilename(
            String::from("grpc/reflection/v1/reflection.proto"),
        )))
        .await;

        let files = files(response);
        let file_descriptor_proto = files.first().expect("descriptor");
        assert_eq!(file_descriptor_proto, &get_encoded_reflection_service_fd());
    });
}

#[test]
fn test_file_containing_symbol() {
    rt::test(|| async {
        let response = make_test_reflection_request(request(MessageRequest::FileContainingSymbol(
            String::from("grpc.reflection.v1.ServerReflection"),
        )))
        .await;

        let files = files(response);
        let file_descriptor_proto = files.first().expect("descriptor");
        assert_eq!(file_descriptor_proto, &get_encoded_reflection_service_fd());
    });
}

/// Builds the raw bytes of a `FileDescriptorProto` that carries a field prost
/// does not know about, standing in for a custom option / extension such as
/// `google.api.http` (field `72295728`). prost drops unknown fields on decode,
/// so a decode/re-encode round-trip strips these bytes.
fn file_descriptor_with_custom_option() -> Vec<u8> {
    use prost::encoding::{WireType, encode_key, encode_varint};

    let fd = FileDescriptorProto {
        name: Some("custom_option.proto".to_string()),
        package: Some("test.custom".to_string()),
        message_type: vec![DescriptorProto {
            name: Some("Msg".to_string()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut raw = fd.encode_to_vec();

    // Append an extension-range field number that `prost_types` has no field for.
    encode_key(72295728, WireType::LengthDelimited, &mut raw);
    let payload = b"custom-option-value";
    encode_varint(payload.len() as u64, &mut raw);
    raw.extend_from_slice(payload);

    raw
}

/// Wraps encoded `FileDescriptorProto` bytes into an encoded `FileDescriptorSet`
/// (`repeated FileDescriptorProto file = 1`) verbatim, without a prost round-trip.
fn wrap_in_file_descriptor_set(file_bytes: &[u8]) -> Vec<u8> {
    use prost::encoding::{WireType, encode_key, encode_varint};

    let mut set = Vec::new();
    encode_key(1, WireType::LengthDelimited, &mut set);
    encode_varint(file_bytes.len() as u64, &mut set);
    set.extend_from_slice(file_bytes);
    set
}

#[test]
fn test_custom_options_are_preserved() {
    rt::test(|| async {
        let raw_file = file_descriptor_with_custom_option();

        // Sanity check the fixture: a naive prost decode/re-encode round-trip
        // (the behaviour this test guards against) strips the unknown field.
        let round_tripped = FileDescriptorProto::decode(raw_file.as_slice())
            .expect("decode file descriptor")
            .encode_to_vec();
        assert_ne!(
            round_tripped, raw_file,
            "fixture invalid: the unknown field should be dropped by a prost round-trip"
        );

        let encoded_set = wrap_in_file_descriptor_set(&raw_file);
        let reflection = Builder::configure()
            .register_encoded_file_descriptor_set(&encoded_set)
            .build()
            .unwrap();

        // The bytes served for both a file lookup and a symbol lookup must be
        // the original bytes, with the custom option intact.
        for message_request in [
            MessageRequest::FileByFilename("custom_option.proto".to_string()),
            MessageRequest::FileContainingSymbol("test.custom.Msg".to_string()),
        ] {
            let response =
                make_test_reflection_request_for(&reflection, request(message_request)).await;
            let served = files(response);
            assert_eq!(
                served.first().expect("descriptor"),
                &raw_file,
                "reflection must serve the original bytes, preserving custom options"
            );
        }
    });
}

#[test]
fn test_encoded_bytes_win_over_decoded_duplicate() {
    rt::test(|| async {
        // The same file is registered in both forms: as raw bytes carrying a
        // custom option, and as an already-decoded `FileDescriptorSet` (which
        // cannot carry the option). The lossless raw bytes must take
        // precedence.
        let raw_file = file_descriptor_with_custom_option();
        let encoded_set = wrap_in_file_descriptor_set(&raw_file);
        let decoded_dup = FileDescriptorSet {
            file: vec![
                FileDescriptorProto::decode(raw_file.as_slice()).expect("decode file descriptor"),
            ],
        };
        let reflection = Builder::configure()
            .register_encoded_file_descriptor_set(&encoded_set)
            .register_file_descriptor_set(decoded_dup)
            .build()
            .unwrap();

        let response = make_test_reflection_request_for(
            &reflection,
            request(MessageRequest::FileByFilename(
                "custom_option.proto".to_string(),
            )),
        )
        .await;
        assert_eq!(
            files(response).first().expect("descriptor"),
            &raw_file,
            "the option-preserving encoded bytes must win over a decoded duplicate"
        );
    });
}

#[test]
fn test_v1alpha() {
    rt::test(|| async {
        let reflection = Builder::configure().build().unwrap();
        let server = start(&reflection).await;
        let client =
            v1alpha::server_reflection_client::ServerReflectionClient::new(server.channel());
        let requests = vec![
            v1alpha::ServerReflectionRequest {
                host: "host".to_owned(),
                message_request: Some(
                    v1alpha::server_reflection_request::MessageRequest::ListServices(String::new()),
                ),
            },
            v1alpha::ServerReflectionRequest {
                host: "host".to_owned(),
                message_request: Some(
                    v1alpha::server_reflection_request::MessageRequest::FileContainingSymbol(
                        "grpc.reflection.v1alpha.ServerReflection".to_owned(),
                    ),
                ),
            },
        ];
        let mut inbound = client
            .server_reflection_info(Request::new(futures_util::stream::iter(requests)))
            .await
            .unwrap()
            .into_inner();

        let response = inbound.message().await.unwrap().unwrap();
        assert_eq!(response.valid_host, "host");
        let Some(v1alpha::server_reflection_response::MessageResponse::ListServicesResponse(list)) =
            response.message_response
        else {
            panic!("expected a ListServicesResponse");
        };
        let names: Vec<_> = list.service.into_iter().map(|s| s.name).collect();
        assert_eq!(names, ["grpc.reflection.v1alpha.ServerReflection"]);

        let response = inbound.message().await.unwrap().unwrap();
        let Some(v1alpha::server_reflection_response::MessageResponse::FileDescriptorResponse(
            files,
        )) = response.message_response
        else {
            panic!("expected a FileDescriptorResponse");
        };
        let file = FileDescriptorProto::decode(files.file_descriptor_proto[0].as_slice()).unwrap();
        assert_eq!(file.name(), "grpc/reflection/v1alpha/reflection.proto");
        assert!(inbound.message().await.unwrap().is_none());

        drop(inbound);
        server.shutdown().await;
    });
}

/// `a.proto` imports `b.proto`, which imports `c.proto`; `a.proto` also
/// extends `c.Base` with field 100, and defines a service.
fn chained_files() -> FileDescriptorSet {
    let file = |name: &str, package: &str, deps: &[&str]| FileDescriptorProto {
        name: Some(name.to_owned()),
        package: Some(package.to_owned()),
        dependency: deps.iter().map(|d| (*d).to_owned()).collect(),
        syntax: Some("proto2".to_owned()),
        ..Default::default()
    };
    let message = |name: &str| DescriptorProto {
        name: Some(name.to_owned()),
        ..Default::default()
    };
    let mut c = file("c.proto", "c", &[]);
    c.message_type.push(DescriptorProto {
        extension_range: vec![prost_types::descriptor_proto::ExtensionRange {
            start: Some(100),
            end: Some(200),
            options: None,
        }],
        ..message("Base")
    });
    let mut b = file("b.proto", "b", &["c.proto"]);
    b.message_type.push(message("Middle"));
    let mut a = file("a.proto", "a", &["b.proto"]);
    a.message_type.push(message("Top"));
    a.extension.push(FieldDescriptorProto {
        name: Some("tag".to_owned()),
        number: Some(100),
        extendee: Some(".c.Base".to_owned()),
        r#type: Some(prost_types::field_descriptor_proto::Type::String as i32),
        label: Some(prost_types::field_descriptor_proto::Label::Optional as i32),
        ..Default::default()
    });
    a.service.push(ServiceDescriptorProto {
        name: Some("Svc".to_owned()),
        ..Default::default()
    });
    FileDescriptorSet {
        file: vec![c, b, a],
    }
}

#[test]
fn files_come_with_their_dependencies_once() {
    rt::test(|| async {
        let encoded = chained_files().encode_to_vec();
        let reflection = Builder::configure()
            .register_encoded_file_descriptor_set(&encoded)
            .include_reflection_service(false)
            .build()
            .unwrap();
        let responses = exchange(
            &reflection,
            vec![
                request(MessageRequest::FileByFilename("b.proto".to_owned())),
                request(MessageRequest::FileContainingSymbol("a.Svc".to_owned())),
                request(MessageRequest::FileByFilename("b.proto".to_owned())),
            ],
        )
        .await;
        let mut names = responses
            .into_iter()
            .map(|r| file_names(r.message_response.unwrap()));
        // The file, then its imports.
        assert_eq!(names.next().unwrap(), ["b.proto", "c.proto"]);
        // Imports already sent on this call are left out.
        assert_eq!(names.next().unwrap(), ["a.proto"]);
        // The file asked for always comes.
        assert_eq!(names.next().unwrap(), ["b.proto"]);
    });
}

#[test]
fn extensions() {
    rt::test(|| async {
        let encoded = chained_files().encode_to_vec();
        let reflection = Builder::configure()
            .register_encoded_file_descriptor_set(&encoded)
            .build()
            .unwrap();
        let responses = exchange(
            &reflection,
            vec![
                request(MessageRequest::AllExtensionNumbersOfType(
                    "c.Base".to_owned(),
                )),
                request(MessageRequest::AllExtensionNumbersOfType(
                    "b.Middle".to_owned(),
                )),
                request(MessageRequest::FileContainingExtension(ExtensionRequest {
                    containing_type: "c.Base".to_owned(),
                    extension_number: 100,
                })),
                request(MessageRequest::FileContainingSymbol("a.tag".to_owned())),
            ],
        )
        .await;
        let mut responses = responses.into_iter().map(|r| r.message_response.unwrap());

        let Some(MessageResponse::AllExtensionNumbersResponse(numbers)) = responses.next() else {
            panic!("expected an AllExtensionNumbersResponse");
        };
        assert_eq!(numbers.base_type_name, "c.Base");
        assert_eq!(numbers.extension_number, [100]);

        let Some(MessageResponse::AllExtensionNumbersResponse(numbers)) = responses.next() else {
            panic!("expected an AllExtensionNumbersResponse");
        };
        assert!(numbers.extension_number.is_empty());

        assert_eq!(
            file_names(responses.next().unwrap()),
            ["a.proto", "b.proto", "c.proto"]
        );
        assert_eq!(file_names(responses.next().unwrap()), ["a.proto"]);
    });
}

#[test]
fn errors_answer_not_found_and_the_call_goes_on() {
    rt::test(|| async {
        let reflection = Builder::configure().build().unwrap();
        let responses = exchange(
            &reflection,
            vec![
                request(MessageRequest::FileByFilename("missing.proto".to_owned())),
                request(MessageRequest::FileContainingSymbol("no.Such".to_owned())),
                request(MessageRequest::FileContainingExtension(ExtensionRequest {
                    containing_type: "no.Such".to_owned(),
                    extension_number: 1,
                })),
                request(MessageRequest::AllExtensionNumbersOfType(
                    "no.Such".to_owned(),
                )),
                request(MessageRequest::ListServices(String::new())),
            ],
        )
        .await;
        let mut responses = responses.into_iter().map(|r| r.message_response.unwrap());
        for _ in 0..4 {
            assert_eq!(error_code(responses.next().unwrap()), Code::NotFound);
        }
        assert!(matches!(
            responses.next(),
            Some(MessageResponse::ListServicesResponse(_))
        ));
    });
}

#[test]
fn a_request_without_a_message_ends_the_call() {
    rt::test(|| async {
        let reflection = Builder::configure().build().unwrap();
        let server = start(&reflection).await;
        let client = ServerReflectionClient::new(server.channel());
        // No response comes first, so the status may end the call before
        // its headers (Trailers-Only) or after.
        let opened = client
            .server_reflection_info(Request::new(futures_util::stream::iter(vec![
                ServerReflectionRequest::default(),
            ])))
            .await;
        let status = match opened {
            Err(status) => status,
            Ok(response) => response.into_inner().message().await.unwrap_err(),
        };
        assert_eq!(status.code(), Code::InvalidArgument);
        server.shutdown().await;
    });
}

#[test]
fn list_services_from_descriptors_or_names() {
    rt::test(|| async {
        let encoded = chained_files().encode_to_vec();
        let all = Builder::configure()
            .register_encoded_file_descriptor_set(&encoded)
            .register_encoded_file_descriptor_set(grpc_compio_health::pb::FILE_DESCRIPTOR_SET)
            .build()
            .unwrap();
        let named = Builder::configure()
            .register_encoded_file_descriptor_set(&encoded)
            .with_service_name("a.Svc")
            .include_reflection_service(false)
            .build()
            .unwrap();
        let list = |reflection: Reflection| async move {
            let response = make_test_reflection_request_for(
                &reflection,
                request(MessageRequest::ListServices(String::new())),
            )
            .await;
            let MessageResponse::ListServicesResponse(list) = response else {
                panic!("expected a ListServicesResponse");
            };
            let mut names: Vec<_> = list.service.into_iter().map(|s| s.name).collect();
            names.sort();
            names
        };
        assert_eq!(
            list(all).await,
            [
                "a.Svc",
                "grpc.health.v1.Health",
                "grpc.reflection.v1.ServerReflection"
            ]
        );
        assert_eq!(list(named).await, ["a.Svc"]);
    });
}

#[test]
fn reflection_is_send_and_sync() {
    fn check<T: Send + Sync + Clone + 'static>() {}
    check::<Reflection>();
}

#[test]
fn invalid_descriptor_sets_fail_to_build() {
    // A truncated length-delimited field.
    assert!(
        Builder::configure()
            .register_encoded_file_descriptor_set(&[0x0a, 0x05, 0x01])
            .build()
            .is_err()
    );
    // A file without a name.
    let unnamed = FileDescriptorSet {
        file: vec![FileDescriptorProto::default()],
    };
    assert!(
        Builder::configure()
            .register_file_descriptor_set(unnamed)
            .build()
            .is_err()
    );
}
