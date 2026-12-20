//! The two protocol versions. Their messages are identical on the wire, so
//! all answers are worked out on `v1` types and `v1alpha` calls are
//! re-encoded on the way in and out.

use std::collections::HashSet;
use std::sync::Arc;

use grpc_compio::{Code, Status};
use prost::Message;

use super::index::{Index, Missing};
use crate::pb::v1::server_reflection_request::MessageRequest as Ask;
use crate::pb::v1::server_reflection_response::MessageResponse as Answer;
use crate::pb::v1::{
    ErrorResponse, ExtensionNumberResponse, FileDescriptorResponse, ListServiceResponse,
    ServerReflectionRequest, ServerReflectionResponse, ServiceResponse,
};

/// The state of one `ServerReflectionInfo` call.
#[derive(Debug)]
struct Session {
    index: Arc<Index>,
    /// This service's own name, when it should list itself.
    own_name: Option<&'static str>,
    /// Files this call has already been sent.
    sent: HashSet<String>,
}

impl Session {
    fn respond(
        &mut self,
        request: ServerReflectionRequest,
    ) -> Result<ServerReflectionResponse, Status> {
        let answer = match &request.message_request {
            Some(ask) => self.answer(ask).unwrap_or_else(|Missing(why)| {
                Answer::ErrorResponse(ErrorResponse {
                    error_code: Code::NotFound as i32,
                    error_message: why,
                })
            }),
            None => {
                return Err(Status::invalid_argument(
                    "reflection request has no message_request set",
                ));
            }
        };
        Ok(ServerReflectionResponse {
            valid_host: request.host.clone(),
            original_request: Some(request),
            message_response: Some(answer),
        })
    }

    fn answer(&mut self, ask: &Ask) -> Result<Answer, Missing> {
        let index = &*self.index;
        let file = match ask {
            Ask::ListServices(_) => {
                let service = index
                    .services()
                    .iter()
                    .map(String::as_str)
                    .chain(self.own_name)
                    .map(|name| ServiceResponse {
                        name: name.to_owned(),
                    })
                    .collect();
                return Ok(Answer::ListServicesResponse(ListServiceResponse {
                    service,
                }));
            }
            Ask::AllExtensionNumbersOfType(message) => {
                return Ok(Answer::AllExtensionNumbersResponse(
                    ExtensionNumberResponse {
                        extension_number: index.extension_numbers(message)?,
                        base_type_name: message.clone(),
                    },
                ));
            }
            Ask::FileByFilename(name) => index.file_named(name)?,
            Ask::FileContainingSymbol(symbol) => index.file_declaring(symbol)?,
            Ask::FileContainingExtension(ext) => {
                index.file_extending(&ext.containing_type, ext.extension_number)?
            }
        };
        Ok(Answer::FileDescriptorResponse(FileDescriptorResponse {
            file_descriptor_proto: index.with_imports(file, &mut self.sent),
        }))
    }
}

fn unchanged<T>(message: T) -> T {
    message
}

/// Moves a message between the two versions through its encoding.
fn reencode<From: Message, To: Message + Default>(message: From) -> To {
    To::decode(message.encode_to_vec().as_slice())
        .expect("v1 and v1alpha reflection messages have the same encoding")
}

macro_rules! version {
    ($version:ident, $inward:path, $outward:path) => {
        pub(crate) mod $version {
            use std::fmt;
            use std::pin::Pin;
            use std::sync::Arc;
            use std::task::{Context, Poll, ready};

            use futures_core::Stream;
            use grpc_compio::codec::Streaming;
            use grpc_compio::{Request, Response, Status};

            pub use crate::pb::$version::server_reflection_server::{
                SERVICE_NAME, ServerReflection, ServerReflectionServer,
            };
            use crate::pb::$version::{ServerReflectionRequest, ServerReflectionResponse};
            use crate::server::index::Index;

            /// The reflection service bound to one core (not `Send`). Get
            /// one through [`Reflection`](crate::server::Reflection) or
            /// [`Builder`](crate::server::Builder).
            #[derive(Debug)]
            pub struct ReflectionService {
                index: Arc<Index>,
                own_name: Option<&'static str>,
            }

            impl ReflectionService {
                pub(crate) fn new(index: Arc<Index>, describe_self: bool) -> Self {
                    ReflectionService {
                        index,
                        own_name: describe_self.then_some(SERVICE_NAME),
                    }
                }
            }

            impl ServerReflection for ReflectionService {
                type ServerReflectionInfoStream = ServerReflectionInfoStream;

                async fn server_reflection_info(
                    &self,
                    request: Request<Streaming<ServerReflectionRequest>>,
                ) -> Result<Response<ServerReflectionInfoStream>, Status> {
                    Ok(Response::new(ServerReflectionInfoStream {
                        incoming: request.into_inner(),
                        session: super::Session {
                            index: Arc::clone(&self.index),
                            own_name: self.own_name,
                            sent: Default::default(),
                        },
                    }))
                }
            }

            /// What a `ServerReflectionInfo` call sends back: exactly one
            /// response per request, in the order the requests came.
            pub struct ServerReflectionInfoStream {
                incoming: Streaming<ServerReflectionRequest>,
                session: super::Session,
            }

            // coverage: unreachable (only the generated server holds this stream; nothing can format it)
            impl fmt::Debug for ServerReflectionInfoStream {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.debug_struct("ServerReflectionInfoStream")
                        .field("files_sent", &self.session.sent.len())
                        .finish_non_exhaustive()
                }
            }

            impl Stream for ServerReflectionInfoStream {
                type Item = Result<ServerReflectionResponse, Status>;

                fn poll_next(
                    self: Pin<&mut Self>,
                    cx: &mut Context<'_>,
                ) -> Poll<Option<Self::Item>> {
                    let this = self.get_mut();
                    let next = ready!(Pin::new(&mut this.incoming).poll_next(cx));
                    Poll::Ready(next.map(|request| {
                        let request = $inward(request?);
                        this.session.respond(request).map($outward)
                    }))
                }
            }
        }
    };
}

version!(v1, super::unchanged, super::unchanged);
version!(v1alpha, super::reencode, super::reencode);
