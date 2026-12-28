//! Generates the server side of a service: a module `<service>_server`
//! holding the trait users implement and the `<Service>Server` that serves
//! it.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::Ident;

use crate::shared::{Settings, Shape, WireNames, doc_line, rust_path, snake_case};
use crate::{Method, Service};

pub(crate) fn generate<S: Service>(service: &S, settings: &Settings<'_>) -> TokenStream {
    let names = WireNames::of(service, settings.emit_package);
    let module = format_ident!("{}_server", snake_case(service.name()));
    let handler = format_ident!("{}", service.name());
    let server = format_ident!("{}Server", service.name());

    let handler_trait = handler_trait(service, settings, &names, &handler);
    // The server matches a call by its method alone: the router chose it by
    // the service, under its own name or the one it was added under
    // (`add_service_named`).
    let call_types = service.methods().iter().map(|m| {
        let method = m.identifier();
        let kind = Shape::of(m).call_type();
        quote!(#method => Some(grpc_compio::service::CallType::#kind),)
    });
    let idempotent_methods: Vec<&str> = service
        .methods()
        .iter()
        .filter(|m| m.idempotent())
        .map(Method::identifier)
        .collect();
    let is_idempotent = if idempotent_methods.is_empty() {
        TokenStream::new()
    } else {
        quote! {
            fn is_idempotent(&self, method: &str) -> bool {
                matches!(method_of(method), #(#idempotent_methods)|*)
            }
        }
    };
    let dispatch = service
        .methods()
        .iter()
        .map(|m| dispatch_arm(m, settings, &handler));

    let module_attrs = settings.attributes.for_mod(&names.package);
    let server_attrs = settings.attributes.for_struct(&names.service);
    let server_docs = settings.docs_for(&names.service, service.comment());
    let service_name = &names.service;
    let name_doc = doc_line("The full gRPC name of this service.");

    quote! {
        /// The server side of the service: the trait to implement and the
        /// type that serves it.
        #(#module_attrs)*
        pub mod #module {
            #![allow(
                unused_variables,
                dead_code,
                missing_docs,
                clippy::wildcard_imports,
                clippy::let_unit_value,
                clippy::double_must_use,
            )]

            #handler_trait

            #server_docs
            #(#server_attrs)*
            #[derive(Debug)]
            pub struct #server<T> {
                inner: grpc_compio::codegen::Rc<T>,
                accept_compression_encodings: grpc_compio::codec::EnabledCompressionEncodings,
                send_compression_encodings: grpc_compio::codec::EnabledCompressionEncodings,
                max_decoding_message_size: Option<usize>,
                max_encoding_message_size: Option<usize>,
                shielded: bool,
            }

            impl<T> #server<T> {
                /// Serves `inner`.
                pub fn new(inner: T) -> Self {
                    Self::from_rc(grpc_compio::codegen::Rc::new(inner))
                }

                /// Serves an implementation that is already shared, so the
                /// caller can keep a handle to it.
                pub fn from_rc(inner: grpc_compio::codegen::Rc<T>) -> Self {
                    #server {
                        inner,
                        accept_compression_encodings: Default::default(),
                        send_compression_encodings: Default::default(),
                        max_decoding_message_size: None,
                        max_encoding_message_size: None,
                        shielded: false,
                    }
                }

                /// Serves `inner`, passing every call through `interceptor`
                /// before it reaches the implementation.
                pub fn with_interceptor<F>(
                    inner: T,
                    interceptor: F,
                ) -> grpc_compio::service::InterceptedService<Self, F>
                where
                    F: grpc_compio::service::Interceptor,
                {
                    grpc_compio::service::InterceptedService::new(Self::new(inner), interceptor)
                }

                /// Accepts requests compressed with `encoding`.
                #[must_use]
                pub fn accept_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
                    self.accept_compression_encodings.enable(encoding);
                    self
                }

                /// Compresses responses with `encoding` when the client
                /// says it accepts it.
                #[must_use]
                pub fn send_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
                    self.send_compression_encodings.enable(encoding);
                    self
                }

                /// The largest request message, after decompression, that
                /// is accepted. Larger ones fail the call. The default is
                /// 4 MiB.
                #[must_use]
                pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
                    self.max_decoding_message_size = Some(limit);
                    self
                }

                /// The largest response message that may be sent. The
                /// default is no limit.
                #[must_use]
                pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
                    self.max_encoding_message_size = Some(limit);
                    self
                }

                /// Shields the handlers from the end of their call: once
                /// the client is gone (it reset the call, or its connection
                /// broke) or the call's deadline passed, a handler runs on
                /// to its end instead of being dropped where it waits. For
                /// handlers that change state in more than one step. Off by
                /// default. Dropshot calls this `HandlerTaskMode::Detached`.
                ///
                /// The client sees the call end as it would otherwise. The
                /// handler's reads and sends fail `Cancelled` from then on,
                /// and `Request::caller_gone` tells it, so it can stop
                /// wherever it waits for something that may never come: a
                /// handler that waits for ever keeps what it holds, a lock
                /// say, and no client ends it any more. A call whose caller
                /// is gone before its request message was taken never
                /// starts a unary or server-streaming handler, since reading
                /// the message fails. How a handler ended after its caller
                /// had gone is logged (debug), an error of its own as one; a
                /// panic goes where `HandlerPanics` says.
                ///
                /// Such a handler still counts against the server's limits
                /// of concurrent calls until it ends. A client that resets
                /// its calls and starts new ones leaves them all running,
                /// so serve shielded services to callers you trust. Its
                /// change may land after the client took the call as
                /// failed and moved on: the handler has to be able to tell
                /// an old call from a new one. A shutdown waits for it, and
                /// cancels it once its grace has passed: shielding is no
                /// replacement for being safe in a crash.
                #[must_use]
                pub fn shielded(mut self) -> Self {
                    self.shielded = true;
                    self
                }
            }

            impl<T> Clone for #server<T> {
                fn clone(&self) -> Self {
                    #server {
                        inner: grpc_compio::codegen::Rc::clone(&self.inner),
                        accept_compression_encodings: self.accept_compression_encodings,
                        send_compression_encodings: self.send_compression_encodings,
                        max_decoding_message_size: self.max_decoding_message_size,
                        max_encoding_message_size: self.max_encoding_message_size,
                        shielded: self.shielded,
                    }
                }
            }

            impl<T: #handler> grpc_compio::server::Service for #server<T> {
                fn call_type(&self, method: &str) -> Option<grpc_compio::service::CallType> {
                    match method_of(method) {
                        #(#call_types)*
                        _ => None,
                    }
                }

                #is_idempotent

                fn is_shielded(&self) -> bool {
                    self.shielded
                }

                fn request_settings(&self) -> grpc_compio::server::RequestSettings {
                    grpc_compio::server::RequestSettings::new()
                        .accept_compressed_encodings(self.accept_compression_encodings)
                        .max_decoding_message_size(self.max_decoding_message_size)
                }

                async fn call(&self, call: grpc_compio::server::Call) -> grpc_compio::Status {
                    match method_of(call.path()) {
                        #(#dispatch)*
                        _ => grpc_compio::Status::unimplemented(""),
                    }
                }
            }

            #name_doc
            pub const SERVICE_NAME: &str = #service_name;

            impl<T> grpc_compio::server::NamedService for #server<T> {
                const NAME: &'static str = SERVICE_NAME;
            }

            /// The method of `path` (`/package.Service/Method`). The router
            /// chose this server by the service, under its own name or the
            /// one it was added under, so the method alone picks the RPC.
            fn method_of(path: &str) -> &str {
                path.rsplit_once('/').map_or(path, |(_, method)| method)
            }
        }
    }
}

/// The trait users implement: one `async fn` per RPC, plus an associated
/// stream type per server-streaming RPC unless default stubs are on.
fn handler_trait<S: Service>(
    service: &S,
    settings: &Settings<'_>,
    names: &WireNames,
    handler: &Ident,
) -> TokenStream {
    let doc = doc_line(&format!(
        "The RPCs of the service. Implement it and serve it with `{}Server`.",
        service.name()
    ));
    let attrs = settings.attributes.for_trait(service.name());
    let items = service
        .methods()
        .iter()
        .map(|m| handler_method(m, settings, names));

    // Implementations run on one slot and their futures are not `Send`, so
    // `async fn` in this public trait is intended.
    quote! {
        #doc
        #(#attrs)*
        #[allow(async_fn_in_trait)]
        pub trait #handler: 'static {
            #(#items)*
        }
    }
}

fn handler_method<M: Method>(
    method: &M,
    settings: &Settings<'_>,
    names: &WireNames,
) -> TokenStream {
    let shape = Shape::of(method);
    let name = format_ident!("{}", method.name());
    let docs = settings.docs_for(&names.dotted(method), method.comment());
    let (req, resp) = settings.messages(method);
    let receiver = if settings.rc_self {
        quote!(self: grpc_compio::codegen::Rc<Self>)
    } else {
        quote!(&self)
    };

    let request = if shape.streams_requests() {
        quote!(grpc_compio::Request<grpc_compio::codec::Streaming<#req>>)
    } else {
        quote!(grpc_compio::Request<#req>)
    };
    let not_implemented = quote! {
        {
            Err(grpc_compio::Status::unimplemented("this method is not implemented"))
        }
    };

    if !shape.streams_responses() {
        let body = if settings.default_stubs {
            not_implemented
        } else {
            quote!(;)
        };
        return quote! {
            #docs
            async fn #name(#receiver, request: #request)
                -> std::result::Result<grpc_compio::Response<#resp>, grpc_compio::Status>
            #body
        };
    }

    if settings.default_stubs {
        return quote! {
            #docs
            async fn #name(#receiver, request: #request)
                -> std::result::Result<
                    grpc_compio::Response<
                        grpc_compio::codegen::BoxStream<grpc_compio::codec::Outgoing<#resp>>,
                    >,
                    grpc_compio::Status,
                >
            #not_implemented
        };
    }

    let stream = format_ident!("{}Stream", method.identifier());
    let stream_doc = doc_line(&format!(
        "The stream of responses `{}` returns.",
        method.name()
    ));
    quote! {
        #stream_doc
        type #stream: grpc_compio::codegen::Stream<
            Item: grpc_compio::codec::ResponseItem<#resp>,
        > + 'static;

        #docs
        async fn #name(#receiver, request: #request)
            -> std::result::Result<grpc_compio::Response<Self::#stream>, grpc_compio::Status>;
    }
}

/// The arm of `Service::call` that runs one RPC through `server::Grpc`.
fn dispatch_arm<M: Method>(method: &M, settings: &Settings<'_>, handler: &Ident) -> TokenStream {
    let identifier = method.identifier();
    let codec = rust_path(method.codec_path());
    let (req, resp) = settings.messages(method);
    let runner = Shape::of(method).runner();
    let name = format_ident!("{}", method.name());
    let inner = if settings.rc_self {
        quote!(grpc_compio::codegen::Rc::clone(&self.inner))
    } else {
        quote!(&self.inner)
    };
    // The codec names its message types: a response stream of `Outgoing`
    // items alone would leave them open.
    quote! {
        #identifier => {
            let codec = grpc_compio::codegen::codec_for::<_, #resp, #req>(#codec::default());
            let mut grpc = grpc_compio::server::Grpc::new(codec)
                .accept_compressed_encodings(self.accept_compression_encodings)
                .send_compressed_encodings(self.send_compression_encodings)
                .max_decoding_message_size(self.max_decoding_message_size)
                .max_encoding_message_size(self.max_encoding_message_size);
            grpc.#runner(call, |request| <T as #handler>::#name(#inner, request))
                .await
        }
    }
}
