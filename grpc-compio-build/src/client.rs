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
// Adapted from tonic-build 0.14.11 src/client.rs for grpc-compio.

use std::collections::HashSet;

use super::{Attributes, Method, Service};
use crate::{
    format_method_name, format_method_path, format_service_name, generate_doc_comments,
    naive_snake_case,
};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};

pub(crate) fn generate_internal<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    build_transport: bool,
    attributes: &Attributes,
    disable_comments: &HashSet<String>,
) -> TokenStream {
    let service_ident = quote::format_ident!("{}Client", service.name());
    let client_mod = quote::format_ident!("{}_client", naive_snake_case(service.name()));
    let methods = generate_methods(
        service,
        emit_package,
        proto_path,
        compile_well_known_types,
        disable_comments,
    );

    let connect = generate_connect(&service_ident, build_transport);

    let package = if emit_package { service.package() } else { "" };
    let service_name = format_service_name(service, emit_package);

    let service_doc = if disable_comments.contains(&service_name) {
        TokenStream::new()
    } else {
        generate_doc_comments(service.comment())
    };

    let mod_attributes = attributes.for_mod(package);
    let struct_attributes = attributes.for_struct(&service_name);

    quote! {
        /// Generated client implementations.
        #(#mod_attributes)*
        pub mod #client_mod {
            #![allow(
                unused_variables,
                dead_code,
                missing_docs,
                clippy::wildcard_imports,
                clippy::let_unit_value,
            )]

            #service_doc
            #(#struct_attributes)*
            #[derive(Debug, Clone)]
            pub struct #service_ident<T> {
                inner: grpc_compio::client::Grpc<T>,
            }

            #connect

            impl<T: grpc_compio::client::GrpcService> #service_ident<T> {
                pub fn new(inner: T) -> Self {
                    let inner = grpc_compio::client::Grpc::new(inner);
                    Self { inner }
                }

                /// A client on `inner` whose calls go through `interceptor`
                /// first.
                pub fn with_interceptor<F>(
                    inner: T,
                    interceptor: F,
                ) -> #service_ident<grpc_compio::service::InterceptedService<T, F>>
                where
                    F: grpc_compio::service::Interceptor,
                {
                    #service_ident::new(grpc_compio::service::InterceptedService::new(inner, interceptor))
                }

                /// Compress requests with the given encoding.
                ///
                /// This requires the server to support it otherwise it might respond with an
                /// error.
                #[must_use]
                pub fn send_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
                    self.inner = self.inner.send_compressed(encoding);
                    self
                }

                /// Enable decompressing responses.
                #[must_use]
                pub fn accept_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
                    self.inner = self.inner.accept_compressed(encoding);
                    self
                }

                /// Limits the maximum size of a decoded message.
                ///
                /// Default: `4MB`
                #[must_use]
                pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
                    self.inner = self.inner.max_decoding_message_size(limit);
                    self
                }

                /// Limits the maximum size of an encoded message.
                ///
                /// Default: `usize::MAX`
                #[must_use]
                pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
                    self.inner = self.inner.max_encoding_message_size(limit);
                    self
                }

                #methods
            }
        }
    }
}

fn generate_connect(service_ident: &syn::Ident, enabled: bool) -> TokenStream {
    if !enabled {
        return TokenStream::new();
    }
    quote! {
        impl #service_ident<grpc_compio::client::Channel> {
            /// Attempt to create a new client by connecting to a given endpoint.
            pub async fn connect<D>(dst: D) -> std::result::Result<Self, grpc_compio::transport::Error>
            where
                D: TryInto<grpc_compio::client::Endpoint, Error = grpc_compio::transport::Error>,
            {
                let conn = dst.try_into()?.connect().await?;
                Ok(Self::new(conn))
            }
        }
    }
}

fn generate_methods<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    disable_comments: &HashSet<String>,
) -> TokenStream {
    let mut stream = TokenStream::new();

    for method in service.methods() {
        if !disable_comments.contains(&format_method_name(service, method, emit_package)) {
            stream.extend(generate_doc_comments(method.comment()));
        }
        if method.deprecated() {
            stream.extend(quote!(#[deprecated]));
        }

        let method = match (method.client_streaming(), method.server_streaming()) {
            (false, false) => generate_unary(
                service,
                method,
                emit_package,
                proto_path,
                compile_well_known_types,
            ),
            (false, true) => generate_server_streaming(
                service,
                method,
                emit_package,
                proto_path,
                compile_well_known_types,
            ),
            (true, false) => generate_client_streaming(
                service,
                method,
                emit_package,
                proto_path,
                compile_well_known_types,
            ),
            (true, true) => generate_streaming(
                service,
                method,
                emit_package,
                proto_path,
                compile_well_known_types,
            ),
        };

        stream.extend(method);
    }

    stream
}

/// The parts every method's body shares: the codec, the path and the
/// `GrpcMethod` extension.
fn prelude<T: Service>(service: &T, method: &T::Method, emit_package: bool) -> TokenStream {
    let codec_name = syn::parse_str::<syn::Path>(method.codec_path()).unwrap();
    let path = format_method_path(service, method, emit_package);
    let service_name = format_service_name(service, emit_package);
    let method_name = method.identifier();
    quote! {
        let codec = #codec_name::default();
        let path = #path;
        req.extensions_mut()
            .insert(grpc_compio::GrpcMethod::new(#service_name, #method_name));
    }
}

fn generate_unary<T: Service>(
    service: &T,
    method: &T::Method,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
) -> TokenStream {
    let ident = format_ident!("{}", method.name());
    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);
    let prelude = prelude(service, method, emit_package);

    quote! {
        pub async fn #ident(
            &self,
            request: impl grpc_compio::IntoRequest<#request>,
        ) -> std::result::Result<grpc_compio::Response<#response>, grpc_compio::Status> {
            let mut req = request.into_request();
            #prelude
            self.inner.unary(req, path, codec).await
        }
    }
}

fn generate_server_streaming<T: Service>(
    service: &T,
    method: &T::Method,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
) -> TokenStream {
    let ident = format_ident!("{}", method.name());
    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);
    let prelude = prelude(service, method, emit_package);

    quote! {
        pub async fn #ident(
            &self,
            request: impl grpc_compio::IntoRequest<#request>,
        ) -> std::result::Result<
            grpc_compio::Response<grpc_compio::codec::Streaming<#response>>,
            grpc_compio::Status,
        > {
            let mut req = request.into_request();
            #prelude
            self.inner.server_streaming(req, path, codec).await
        }
    }
}

fn generate_client_streaming<T: Service>(
    service: &T,
    method: &T::Method,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
) -> TokenStream {
    let ident = format_ident!("{}", method.name());
    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);
    let prelude = prelude(service, method, emit_package);

    quote! {
        pub async fn #ident(
            &self,
            request: impl grpc_compio::IntoStreamingRequest<Message = #request>,
        ) -> std::result::Result<grpc_compio::Response<#response>, grpc_compio::Status> {
            let mut req = request.into_streaming_request();
            #prelude
            self.inner.client_streaming(req, path, codec).await
        }
    }
}

fn generate_streaming<T: Service>(
    service: &T,
    method: &T::Method,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
) -> TokenStream {
    let ident = format_ident!("{}", method.name());
    let (request, response) = method.request_response_name(proto_path, compile_well_known_types);
    let prelude = prelude(service, method, emit_package);

    quote! {
        pub async fn #ident(
            &self,
            request: impl grpc_compio::IntoStreamingRequest<Message = #request>,
        ) -> std::result::Result<
            grpc_compio::Response<grpc_compio::codec::Streaming<#response>>,
            grpc_compio::Status,
        > {
            let mut req = request.into_streaming_request();
            #prelude
            self.inner.streaming(req, path, codec).await
        }
    }
}
