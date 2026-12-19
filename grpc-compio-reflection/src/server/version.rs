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

// Adapted from tonic-reflection 0.14.11 `src/server/v1.rs` and
// `src/server/v1alpha.rs` for grpc-compio: one macro serves both versions,
// answers each request in the call's own task, and reports a failed lookup
// in an `ErrorResponse` without ending the call, as grpc-go does.

macro_rules! reflection_version {
    ($version:ident) => {
        pub(crate) mod $version {
            use std::collections::BTreeSet;
            use std::fmt;
            use std::pin::Pin;
            use std::sync::Arc;
            use std::task::{Context, Poll};

            use futures_core::Stream;
            use grpc_compio::codec::Streaming;
            use grpc_compio::{Code, Request, Response, Status};

            use crate::pb::$version::server_reflection_request::MessageRequest;
            use crate::pb::$version::server_reflection_response::MessageResponse;
            pub use crate::pb::$version::server_reflection_server::{
                SERVICE_NAME, ServerReflection, ServerReflectionServer,
            };
            use crate::pb::$version::{
                ErrorResponse, ExtensionNumberResponse, FileDescriptorResponse,
                ListServiceResponse, ServerReflectionRequest, ServerReflectionResponse,
                ServiceResponse,
            };
            use crate::server::{Lookup, NotFound, ReflectionServiceState};

            /// The reflection service on one core; it isn't `Send`. Made by
            /// [`Reflection`](crate::server::Reflection) or the
            /// [`Builder`](crate::server::Builder).
            #[derive(Debug)]
            pub struct ReflectionService {
                state: Arc<ReflectionServiceState>,
                own_name: Option<&'static str>,
            }

            impl ReflectionService {
                pub(crate) fn new(
                    state: Arc<ReflectionServiceState>,
                    own_name: Option<&'static str>,
                ) -> Self {
                    ReflectionService { state, own_name }
                }
            }

            impl ServerReflection for ReflectionService {
                type ServerReflectionInfoStream = ServerReflectionInfoStream;

                async fn server_reflection_info(
                    &self,
                    request: Request<Streaming<ServerReflectionRequest>>,
                ) -> Result<Response<ServerReflectionInfoStream>, Status> {
                    Ok(Response::new(ServerReflectionInfoStream {
                        requests: request.into_inner(),
                        state: self.state.clone(),
                        own_name: self.own_name,
                        sent: BTreeSet::new(),
                    }))
                }
            }

            /// The responses of a `ServerReflectionInfo` call: one for each
            /// request, in order.
            pub struct ServerReflectionInfoStream {
                requests: Streaming<ServerReflectionRequest>,
                state: Arc<ReflectionServiceState>,
                own_name: Option<&'static str>,
                /// The files this call has sent, which later responses leave
                /// out of the dependencies.
                sent: BTreeSet<String>,
            }

            impl fmt::Debug for ServerReflectionInfoStream {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.debug_struct("ServerReflectionInfoStream")
                        .finish_non_exhaustive()
                }
            }

            fn error(status: NotFound) -> MessageResponse {
                MessageResponse::ErrorResponse(ErrorResponse {
                    error_code: Code::NotFound as i32,
                    error_message: status.0,
                })
            }

            impl ServerReflectionInfoStream {
                fn files(&mut self, lookup: Lookup<'_>) -> MessageResponse {
                    match self.state.file_with_dependencies(lookup, &mut self.sent) {
                        Ok(file_descriptor_proto) => {
                            MessageResponse::FileDescriptorResponse(FileDescriptorResponse {
                                file_descriptor_proto,
                            })
                        }
                        Err(e) => error(e),
                    }
                }

                fn answer(&mut self, request: &MessageRequest) -> MessageResponse {
                    match request {
                        MessageRequest::FileByFilename(name) => self.files(Lookup::File(name)),
                        MessageRequest::FileContainingSymbol(symbol) => {
                            self.files(Lookup::Symbol(symbol))
                        }
                        MessageRequest::FileContainingExtension(ext) => self.files(
                            Lookup::Extension(&ext.containing_type, ext.extension_number),
                        ),
                        MessageRequest::AllExtensionNumbersOfType(name) => {
                            match self.state.extension_numbers(name) {
                                Ok(extension_number) => {
                                    MessageResponse::AllExtensionNumbersResponse(
                                        ExtensionNumberResponse {
                                            base_type_name: name.clone(),
                                            extension_number,
                                        },
                                    )
                                }
                                Err(e) => error(e),
                            }
                        }
                        MessageRequest::ListServices(_) => {
                            let service = self
                                .state
                                .list_services()
                                .iter()
                                .map(String::as_str)
                                .chain(self.own_name)
                                .map(|name| ServiceResponse {
                                    name: name.to_owned(),
                                })
                                .collect();
                            MessageResponse::ListServicesResponse(ListServiceResponse { service })
                        }
                    }
                }
            }

            impl Stream for ServerReflectionInfoStream {
                type Item = Result<ServerReflectionResponse, Status>;

                fn poll_next(
                    self: Pin<&mut Self>,
                    cx: &mut Context<'_>,
                ) -> Poll<Option<Self::Item>> {
                    let this = self.get_mut();
                    let request = match Pin::new(&mut this.requests).poll_next(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(None) => return Poll::Ready(None),
                        Poll::Ready(Some(Err(status))) => return Poll::Ready(Some(Err(status))),
                        Poll::Ready(Some(Ok(request))) => request,
                    };
                    let Some(message_request) = request.message_request.as_ref() else {
                        return Poll::Ready(Some(Err(Status::invalid_argument(
                            "invalid MessageRequest",
                        ))));
                    };
                    let message_response = this.answer(message_request);
                    Poll::Ready(Some(Ok(ServerReflectionResponse {
                        valid_host: request.host.clone(),
                        original_request: Some(request),
                        message_response: Some(message_response),
                    })))
                }
            }
        }
    };
}

reflection_version!(v1);
reflection_version!(v1alpha);
