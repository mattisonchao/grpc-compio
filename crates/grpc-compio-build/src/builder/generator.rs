//! The `prost-build` service generator: what `prost-build` calls back for
//! every service it finds, and how a method's types and codec become Rust.

use proc_macro2::TokenStream;
use quote::quote;

use super::{Builder, UNIT_ONLY, WITH_PRIMITIVES};
use crate::{Attributes, CodeGenBuilder};

/// The part of a [`Builder`] that `prost-build` calls back for every
/// service it finds.
#[derive(Debug)]
pub(super) struct Generator {
    build_client: bool,
    build_server: bool,
    codegen: CodeGenBuilder,
    server_attributes: Attributes,
    client_attributes: Attributes,
    proto_path: String,
    types: TypeRules,
}

impl From<&Builder> for Generator {
    fn from(b: &Builder) -> Self {
        let mut codegen = CodeGenBuilder::new();
        codegen
            .emit_package(b.emit_package)
            .compile_well_known_types(b.compile_well_known_types)
            .build_transport(b.build_transport)
            .generate_default_stubs(b.generate_default_stubs)
            .use_rc_self(b.use_rc_self)
            .disable_comments(b.disable_comments.clone());
        Generator {
            build_client: b.build_client,
            build_server: b.build_server,
            codegen,
            server_attributes: b.server_attributes.clone(),
            client_attributes: b.client_attributes.clone(),
            proto_path: b.proto_path.clone(),
            types: TypeRules {
                codec_path: b.codec_path.clone(),
                primitives: if b.with_extended_rust_types {
                    WITH_PRIMITIVES
                } else {
                    UNIT_ONLY
                },
            },
        }
    }
}

impl prost_build::ServiceGenerator for Generator {
    fn generate(&mut self, service: prost_build::Service, buf: &mut String) {
        let service = ProstService::new(service, &self.types);
        let mut tokens = TokenStream::new();
        if self.build_server {
            self.codegen.attributes(self.server_attributes.clone());
            tokens.extend(self.codegen.generate_server(&service, &self.proto_path));
        }
        if self.build_client {
            self.codegen.attributes(self.client_attributes.clone());
            tokens.extend(self.codegen.generate_client(&service, &self.proto_path));
        }
        if tokens.is_empty() {
            return;
        }
        let file = syn::parse2(tokens).expect("generated service code is valid Rust");
        buf.push_str(&prettyplease::unparse(&file));
    }
}

/// How a `prost-build` method's message types and codec are turned into
/// Rust.
#[derive(Debug, Clone)]
pub(super) struct TypeRules {
    pub(super) codec_path: String,
    /// Non-path Rust types that are used as they are.
    pub(super) primitives: &'static [&'static str],
}

impl TypeRules {
    /// The Rust type for a message type as `prost-build` reports it.
    ///
    /// In order: well-known types come from `prost-types` (with `Empty` as
    /// `()` and `StringValue` as `String`) unless they are compiled too;
    /// allowed primitives and absolute paths (`::…`, `crate::…`) are used
    /// as they are; anything else is a dotted name under `proto_path`.
    pub(super) fn resolve(
        &self,
        ty: &str,
        proto_path: &str,
        compile_well_known_types: bool,
    ) -> TokenStream {
        if !compile_well_known_types && let Some(name) = ty.strip_prefix(".google.protobuf.") {
            return match name {
                "Empty" => quote!(()),
                "StringValue" => quote!(::prost::alloc::string::String),
                _ => parse_type(&format!("::prost_types::{name}")),
            };
        }
        if self.primitives.contains(&ty) || ty.starts_with("::") || ty.starts_with("crate::") {
            return parse_type(ty);
        }
        let relative = ty.trim_start_matches('.').replace('.', "::");
        parse_type(&format!("{proto_path}::{relative}"))
    }
}

fn parse_type(text: &str) -> TokenStream {
    text.parse()
        .unwrap_or_else(|e| panic!("`{text}` is not a Rust type: {e}"))
}

/// A `prost-build` service with its methods wrapped for
/// [`crate::Service`].
struct ProstService {
    inner: prost_build::Service,
    methods: Vec<ProstMethod>,
}

impl ProstService {
    fn new(mut inner: prost_build::Service, types: &TypeRules) -> Self {
        let methods = std::mem::take(&mut inner.methods)
            .into_iter()
            .map(|inner| ProstMethod {
                inner,
                types: types.clone(),
            })
            .collect();
        ProstService { inner, methods }
    }
}

impl crate::Service for ProstService {
    type Comment = String;
    type Method = ProstMethod;

    fn name(&self) -> &str {
        &self.inner.name
    }

    fn package(&self) -> &str {
        &self.inner.package
    }

    fn identifier(&self) -> &str {
        &self.inner.proto_name
    }

    fn methods(&self) -> &[ProstMethod] {
        &self.methods
    }

    fn comment(&self) -> &[String] {
        &self.inner.comments.leading
    }
}

/// A `prost-build` method together with the rules for its types.
pub(super) struct ProstMethod {
    pub(super) inner: prost_build::Method,
    pub(super) types: TypeRules,
}

impl crate::Method for ProstMethod {
    type Comment = String;

    fn name(&self) -> &str {
        &self.inner.name
    }

    fn identifier(&self) -> &str {
        &self.inner.proto_name
    }

    fn codec_path(&self) -> &str {
        &self.types.codec_path
    }

    fn client_streaming(&self) -> bool {
        self.inner.client_streaming
    }

    fn server_streaming(&self) -> bool {
        self.inner.server_streaming
    }

    fn comment(&self) -> &[String] {
        &self.inner.comments.leading
    }

    fn deprecated(&self) -> bool {
        self.inner.options.deprecated()
    }

    fn idempotent(&self) -> bool {
        use prost_types::method_options::IdempotencyLevel;
        matches!(
            self.inner.options.idempotency_level(),
            IdempotencyLevel::NoSideEffects | IdempotencyLevel::Idempotent
        )
    }

    fn request_response_name(
        &self,
        proto_path: &str,
        compile_well_known_types: bool,
    ) -> (TokenStream, TokenStream) {
        let resolve = |ty: &str| self.types.resolve(ty, proto_path, compile_well_known_types);
        (
            resolve(&self.inner.input_type),
            resolve(&self.inner.output_type),
        )
    }
}
