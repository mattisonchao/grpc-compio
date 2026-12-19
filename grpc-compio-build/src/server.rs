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
// Adapted from tonic-build 0.14.11 src/server.rs for grpc-compio.

use std::collections::HashSet;

use super::{Attributes, Method, Service};
use crate::{
    format_method_name, format_method_path, format_service_name, generate_doc_comment,
    generate_doc_comments, naive_snake_case,
};
use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{Ident, Lit, LitStr};

pub(crate) fn generate_internal<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    attributes: &Attributes,
    disable_comments: &HashSet<String>,
    generate_default_stubs: bool,
) -> TokenStream {
    let server_service = quote::format_ident!("{}Server", service.name());
    let server_trait = quote::format_ident!("{}", service.name());
    let server_mod = quote::format_ident!("{}_server", naive_snake_case(service.name()));
    let methods = generate_methods(service, emit_package, &server_trait);
    let call_types = generate_call_types(service, emit_package);
    let trait_attributes = attributes.for_trait(service.name());
    let generated_trait = generate_trait(
        service,
        emit_package,
        proto_path,
        compile_well_known_types,
        server_trait.clone(),
        disable_comments,
        generate_default_stubs,
        trait_attributes,
    );
    let package = if emit_package { service.package() } else { "" };
    let service_name = format_service_name(service, emit_package);

    let service_doc = if disable_comments.contains(&service_name) {
        TokenStream::new()
    } else {
        generate_doc_comments(service.comment())
    };

    let named = generate_named(&server_service, &service_name);
    let mod_attributes = attributes.for_mod(package);
    let struct_attributes = attributes.for_struct(&service_name);

    let configure_compression_methods = quote! {
        /// Enable decompressing requests with the given encoding.
        #[must_use]
        pub fn accept_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
            self.accept_compression_encodings.enable(encoding);
            self
        }

        /// Compress responses with the given encoding, if the client supports it.
        #[must_use]
        pub fn send_compressed(mut self, encoding: grpc_compio::codec::CompressionEncoding) -> Self {
            self.send_compression_encodings.enable(encoding);
            self
        }
    };

    let configure_max_message_size_methods = quote! {
        /// Limits the maximum size of a decoded message.
        ///
        /// Default: `4MB`
        #[must_use]
        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.max_decoding_message_size = Some(limit);
            self
        }

        /// Limits the maximum size of an encoded message.
        ///
        /// Default: `usize::MAX`
        #[must_use]
        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.max_encoding_message_size = Some(limit);
            self
        }
    };

    quote! {
        /// Generated server implementations.
        #(#mod_attributes)*
        pub mod #server_mod {
            #![allow(
                unused_variables,
                dead_code,
                missing_docs,
                clippy::wildcard_imports,
                clippy::let_unit_value,
                clippy::double_must_use,
            )]

            #generated_trait

            #service_doc
            #(#struct_attributes)*
            #[derive(Debug)]
            pub struct #server_service<T> {
                inner: grpc_compio::codegen::Rc<T>,
                accept_compression_encodings: grpc_compio::codec::EnabledCompressionEncodings,
                send_compression_encodings: grpc_compio::codec::EnabledCompressionEncodings,
                max_decoding_message_size: Option<usize>,
                max_encoding_message_size: Option<usize>,
            }

            impl<T> #server_service<T> {
                pub fn new(inner: T) -> Self {
                    Self::from_rc(grpc_compio::codegen::Rc::new(inner))
                }

                pub fn from_rc(inner: grpc_compio::codegen::Rc<T>) -> Self {
                    Self {
                        inner,
                        accept_compression_encodings: Default::default(),
                        send_compression_encodings: Default::default(),
                        max_decoding_message_size: None,
                        max_encoding_message_size: None,
                    }
                }

                /// Wraps a new server for `inner` so each call goes through
                /// `interceptor` first.
                pub fn with_interceptor<F>(
                    inner: T,
                    interceptor: F,
                ) -> grpc_compio::service::InterceptedService<Self, F>
                where
                    F: grpc_compio::service::Interceptor,
                {
                    grpc_compio::service::InterceptedService::new(Self::new(inner), interceptor)
                }
                #configure_compression_methods

                #configure_max_message_size_methods
            }

            impl<T: #server_trait> grpc_compio::server::Service for #server_service<T> {
                fn call_type(&self, method: &str) -> Option<grpc_compio::service::CallType> {
                    match method {
                        #call_types
                        _ => None,
                    }
                }

                async fn call(&self, call: grpc_compio::server::Call) -> grpc_compio::Status {
                    match call.method() {
                        #methods

                        _ => grpc_compio::Status::unimplemented(""),
                    }
                }
            }

            impl<T> Clone for #server_service<T> {
                fn clone(&self) -> Self {
                    Self {
                        inner: self.inner.clone(),
                        accept_compression_encodings: self.accept_compression_encodings,
                        send_compression_encodings: self.send_compression_encodings,
                        max_decoding_message_size: self.max_decoding_message_size,
                        max_encoding_message_size: self.max_encoding_message_size,
                    }
                }
            }

            #named
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn generate_trait<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    server_trait: Ident,
    disable_comments: &HashSet<String>,
    generate_default_stubs: bool,
    trait_attributes: Vec<syn::Attribute>,
) -> TokenStream {
    let methods = generate_trait_methods(
        service,
        emit_package,
        proto_path,
        compile_well_known_types,
        disable_comments,
        generate_default_stubs,
    );
    let trait_doc = generate_doc_comment(format!(
        " Generated trait containing gRPC methods that should be implemented for use with {}Server.",
        service.name()
    ));

    // `async fn` in a public trait warns that callers can't require `Send`
    // futures. Handlers here run on one core and are not `Send` on purpose.
    quote! {
        #trait_doc
        #(#trait_attributes)*
        #[allow(async_fn_in_trait)]
        pub trait #server_trait : 'static {
            #methods
        }
    }
}

fn generate_trait_methods<T: Service>(
    service: &T,
    emit_package: bool,
    proto_path: &str,
    compile_well_known_types: bool,
    disable_comments: &HashSet<String>,
    generate_default_stubs: bool,
) -> TokenStream {
    let mut stream = TokenStream::new();

    for method in service.methods() {
        let name = quote::format_ident!("{}", method.name());

        let (req_message, res_message) =
            method.request_response_name(proto_path, compile_well_known_types);

        let method_doc =
            if disable_comments.contains(&format_method_name(service, method, emit_package)) {
                TokenStream::new()
            } else {
                generate_doc_comments(method.comment())
            };

        let request = if method.client_streaming() {
            quote!(grpc_compio::Request<grpc_compio::codec::Streaming<#req_message>>)
        } else {
            quote!(grpc_compio::Request<#req_message>)
        };

        let method = match (method.server_streaming(), generate_default_stubs) {
            (false, true) => {
                quote! {
                    #method_doc
                    async fn #name(&self, request: #request)
                        -> std::result::Result<grpc_compio::Response<#res_message>, grpc_compio::Status> {
                        Err(grpc_compio::Status::unimplemented("Not yet implemented"))
                    }
                }
            }
            (false, false) => {
                quote! {
                    #method_doc
                    async fn #name(&self, request: #request)
                        -> std::result::Result<grpc_compio::Response<#res_message>, grpc_compio::Status>;
                }
            }
            (true, true) => {
                quote! {
                    #method_doc
                    async fn #name(&self, request: #request)
                        -> std::result::Result<
                            grpc_compio::Response<grpc_compio::codegen::BoxStream<#res_message>>,
                            grpc_compio::Status,
                        > {
                        Err(grpc_compio::Status::unimplemented("Not yet implemented"))
                    }
                }
            }
            (true, false) => {
                let stream = quote::format_ident!("{}Stream", method.identifier());
                let stream_doc = generate_doc_comment(format!(
                    " Server streaming response type for the {} method.",
                    method.identifier()
                ));

                quote! {
                    #stream_doc
                    type #stream: grpc_compio::codegen::Stream<
                        Item = std::result::Result<#res_message, grpc_compio::Status>,
                    > + 'static;

                    #method_doc
                    async fn #name(&self, request: #request)
                        -> std::result::Result<grpc_compio::Response<Self::#stream>, grpc_compio::Status>;
                }
            }
        };

        stream.extend(method);
    }

    stream
}

fn generate_named(server_service: &syn::Ident, service_name: &str) -> TokenStream {
    let service_name = syn::LitStr::new(service_name, proc_macro2::Span::call_site());
    let name_doc = generate_doc_comment(" Generated gRPC service name");

    quote! {
        #name_doc
        pub const SERVICE_NAME: &str = #service_name;

        impl<T> grpc_compio::server::NamedService for #server_service<T> {
            const NAME: &'static str = SERVICE_NAME;
        }
    }
}

/// The match arms of the generated `Service::call`: one per method, each
/// running the call through `server::Grpc` with the method's handler.
fn generate_methods<T: Service>(
    service: &T,
    emit_package: bool,
    server_trait: &Ident,
) -> TokenStream {
    let mut stream = TokenStream::new();

    for method in service.methods() {
        let path = format_method_path(service, method, emit_package);
        let method_path = Lit::Str(LitStr::new(&path, Span::call_site()));
        let ident = quote::format_ident!("{}", method.name());
        let codec_name = syn::parse_str::<syn::Path>(method.codec_path()).unwrap();
        let kind = match (method.client_streaming(), method.server_streaming()) {
            (false, false) => quote!(unary),
            (false, true) => quote!(server_streaming),
            (true, false) => quote!(client_streaming),
            (true, true) => quote!(streaming),
        };

        stream.extend(quote! {
            #method_path => {
                let codec = #codec_name::default();
                let mut grpc = grpc_compio::server::Grpc::new(codec)
                    .apply_compression_config(
                        self.accept_compression_encodings,
                        self.send_compression_encodings,
                    )
                    .apply_max_message_size_config(
                        self.max_decoding_message_size,
                        self.max_encoding_message_size,
                    );
                grpc.#kind(call, |request| <T as #server_trait>::#ident(&self.inner, request))
                    .await
            }
        });
    }

    stream
}

/// The match arms of the generated `Service::call_type`: each method's
/// kind.
fn generate_call_types<T: Service>(service: &T, emit_package: bool) -> TokenStream {
    let mut stream = TokenStream::new();
    for method in service.methods() {
        let path = format_method_path(service, method, emit_package);
        let method_path = Lit::Str(LitStr::new(&path, Span::call_site()));
        let kind = match (method.client_streaming(), method.server_streaming()) {
            (false, false) => quote!(Unary),
            (false, true) => quote!(ServerStreaming),
            (true, false) => quote!(ClientStreaming),
            (true, true) => quote!(BidiStreaming),
        };
        stream.extend(quote! {
            #method_path => Some(grpc_compio::service::CallType::#kind),
        });
    }
    stream
}
