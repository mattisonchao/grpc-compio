//! Generates the client side of a service: a module `<service>_client`
//! holding `<Service>Client`, with one method per RPC.

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::Ident;

use crate::shared::{Settings, Shape, WireNames, rust_path, snake_case};
use crate::{Method, Service};

pub(crate) fn generate<S: Service>(service: &S, settings: &Settings<'_>) -> TokenStream {
    let names = WireNames::of(service, settings.emit_package);
    let module = format_ident!("{}_client", snake_case(service.name()));
    let client = format_ident!("{}Client", service.name());

    let connect = if settings.build_transport {
        connect_impl(&client)
    } else {
        TokenStream::new()
    };
    let rpcs = service
        .methods()
        .iter()
        .map(|m| rpc_method(m, settings, &names));

    let module_attrs = settings.attributes.for_mod(&names.package);
    let client_attrs = settings.attributes.for_struct(&names.service);
    let client_docs = settings.docs_for(&names.service, service.comment());

    quote! {
        /// The client side of the service.
        #(#module_attrs)*
        pub mod #module {
            #![allow(
                unused_variables,
                dead_code,
                missing_docs,
                clippy::wildcard_imports,
                clippy::let_unit_value,
            )]

            #client_docs
            #(#client_attrs)*
            #[derive(Debug, Clone)]
            pub struct #client<T> {
                inner: grpc_compio::client::Grpc<T>,
            }

            #connect

            impl<T: grpc_compio::client::GrpcService> #client<T> {
                /// A client that sends its calls over `inner`.
                pub fn new(inner: T) -> Self {
                    #client {
                        inner: grpc_compio::client::Grpc::new(inner),
                    }
                }

                /// A client over `inner` that passes every call through
                /// `interceptor` before sending it.
                pub fn with_interceptor<F>(
                    inner: T,
                    interceptor: F,
                ) -> #client<grpc_compio::service::InterceptedService<T, F>>
                where
                    F: grpc_compio::service::ClientInterceptor,
                {
                    #client::new(grpc_compio::service::InterceptedService::new(inner, interceptor))
                }

                /// Compresses request messages with `encoding`. The server
                /// must accept it, or calls fail.
                #[must_use]
                pub fn send_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
                    self.inner = self.inner.send_compressed(encoding);
                    self
                }

                /// Tells the server it may compress responses with
                /// `encoding`, and decompresses them.
                #[must_use]
                pub fn accept_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
                    self.inner = self.inner.accept_compressed(encoding);
                    self
                }

                /// The largest response message, after decompression, that
                /// is accepted. Larger ones fail the call. The default is
                /// 4 MiB.
                #[must_use]
                pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
                    self.inner = self.inner.max_decoding_message_size(limit);
                    self
                }

                /// The largest request message that may be sent. The
                /// default is no limit.
                #[must_use]
                pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
                    self.inner = self.inner.max_encoding_message_size(limit);
                    self
                }

                #(#rpcs)*
            }
        }
    }
}

/// `connect`, for clients over a `grpc_compio::client::Channel`.
fn connect_impl(client: &Ident) -> TokenStream {
    quote! {
        impl #client<grpc_compio::client::Channel> {
            /// Connects to `dst` and returns a client over the new channel.
            pub async fn connect<D>(dst: D) -> std::result::Result<Self, grpc_compio::transport::Error>
            where
                D: TryInto<grpc_compio::client::Endpoint, Error = grpc_compio::transport::Error>,
            {
                let channel = dst.try_into()?.connect().await?;
                Ok(Self::new(channel))
            }
        }
    }
}

/// The client method for one RPC.
fn rpc_method<M: Method>(method: &M, settings: &Settings<'_>, names: &WireNames) -> TokenStream {
    let shape = Shape::of(method);
    let docs = settings.docs_for(&names.dotted(method), method.comment());
    let deprecated = if method.deprecated() {
        quote!(#[deprecated])
    } else {
        TokenStream::new()
    };
    let name = format_ident!("{}", method.name());
    let (req, resp) = settings.messages(method);

    let (param, into) = if shape.streams_requests() {
        (
            quote!(impl grpc_compio::IntoStreamingRequest<
                Message: std::convert::Into<grpc_compio::codec::Outgoing<#req>>,
            >),
            quote!(into_streaming_request),
        )
    } else {
        (
            quote!(impl grpc_compio::IntoRequest<#req>),
            quote!(into_request),
        )
    };
    let output = if shape.streams_responses() {
        quote!(grpc_compio::Response<grpc_compio::codec::Streaming<#resp>>)
    } else {
        quote!(grpc_compio::Response<#resp>)
    };

    let codec = rust_path(method.codec_path());
    let path = names.path(method);
    let service_name = &names.service;
    let method_name = method.identifier();
    let runner = shape.runner();
    let idempotent = if method.idempotent() {
        quote!(grpc_compio::codegen::mark_idempotent(&mut request);)
    } else {
        TokenStream::new()
    };

    quote! {
        #docs
        #deprecated
        pub async fn #name(
            &self,
            request: #param,
        ) -> std::result::Result<#output, grpc_compio::Status> {
            let mut request = request.#into();
            request
                .extensions_mut()
                .insert(grpc_compio::GrpcMethod::new(#service_name, #method_name));
            #idempotent
            self.inner.#runner(request, #path, #codec::default()).await
        }
    }
}
