//! Pieces the client and server generators both need: the settings they
//! read, how names are spelled, and how comments become doc attributes.

use std::collections::HashSet;

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::Ident;

use crate::{Attributes, Method, Service};

/// Everything a generator needs to know besides the service itself.
pub(crate) struct Settings<'a> {
    pub(crate) emit_package: bool,
    pub(crate) proto_path: &'a str,
    pub(crate) compile_well_known_types: bool,
    pub(crate) build_transport: bool,
    pub(crate) default_stubs: bool,
    /// Service trait methods take `self: Rc<Self>` instead of `&self`.
    pub(crate) rc_self: bool,
    pub(crate) attributes: &'a Attributes,
    pub(crate) disable_comments: &'a HashSet<String>,
}

impl Settings<'_> {
    /// The message types a method takes and returns, as Rust paths.
    pub(crate) fn messages<M: Method>(&self, method: &M) -> (TokenStream, TokenStream) {
        method.request_response_name(self.proto_path, self.compile_well_known_types)
    }

    /// The doc attributes for an item whose gRPC name is `name`, or nothing
    /// if comments are disabled for it.
    pub(crate) fn docs_for<S: AsRef<str>>(&self, name: &str, lines: &[S]) -> TokenStream {
        if self.disable_comments.contains(name) {
            TokenStream::new()
        } else {
            doc_lines(lines)
        }
    }
}

/// The names one service is known by on the wire.
pub(crate) struct WireNames {
    /// The package prefix, empty when the package is not emitted.
    pub(crate) package: String,
    /// `package.Service`, or `Service` without a package.
    pub(crate) service: String,
}

impl WireNames {
    pub(crate) fn of<S: Service>(service: &S, emit_package: bool) -> Self {
        let package = if emit_package {
            service.package().to_owned()
        } else {
            String::new()
        };
        let service = if package.is_empty() {
            service.identifier().to_owned()
        } else {
            [package.as_str(), service.identifier()].join(".")
        };
        WireNames { package, service }
    }

    /// The HTTP/2 `:path` of a method: `/package.Service/Method`.
    pub(crate) fn path<M: Method>(&self, method: &M) -> String {
        format!("/{}/{}", self.service, method.identifier())
    }

    /// The dotted name of a method: `package.Service.Method`.
    pub(crate) fn dotted<M: Method>(&self, method: &M) -> String {
        format!("{}.{}", self.service, method.identifier())
    }
}

/// The four shapes of an RPC.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Shape {
    Unary,
    ServerStream,
    ClientStream,
    Bidi,
}

impl Shape {
    pub(crate) fn of<M: Method>(method: &M) -> Self {
        match (method.client_streaming(), method.server_streaming()) {
            (false, false) => Shape::Unary,
            (false, true) => Shape::ServerStream,
            (true, false) => Shape::ClientStream,
            (true, true) => Shape::Bidi,
        }
    }

    pub(crate) fn streams_requests(self) -> bool {
        matches!(self, Shape::ClientStream | Shape::Bidi)
    }

    pub(crate) fn streams_responses(self) -> bool {
        matches!(self, Shape::ServerStream | Shape::Bidi)
    }

    /// The method of `client::Grpc` and `server::Grpc` that runs a call of
    /// this shape.
    pub(crate) fn runner(self) -> Ident {
        format_ident!(
            "{}",
            match self {
                Shape::Unary => "unary",
                Shape::ServerStream => "server_streaming",
                Shape::ClientStream => "client_streaming",
                Shape::Bidi => "streaming",
            }
        )
    }

    /// The matching `grpc_compio::service::CallType` variant.
    pub(crate) fn call_type(self) -> Ident {
        format_ident!(
            "{}",
            match self {
                Shape::Unary => "Unary",
                Shape::ServerStream => "ServerStreaming",
                Shape::ClientStream => "ClientStreaming",
                Shape::Bidi => "BidiStreaming",
            }
        )
    }
}

/// Turns a CamelCase service name into a module name: every character is
/// lowercased and an underscore goes before each uppercase character that
/// is not the first.
pub(crate) fn snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (i, c) in name.chars().enumerate() {
        if i > 0 && c.is_uppercase() {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

/// One `#[doc = "..."]` attribute. A leading space is added so the line
/// renders like a `///` comment.
pub(crate) fn doc_line(text: &str) -> TokenStream {
    let text = if text.starts_with(' ') {
        text.to_owned()
    } else {
        format!(" {text}")
    };
    quote!(#[doc = #text])
}

/// A `#[doc]` attribute per line.
pub(crate) fn doc_lines<S: AsRef<str>>(lines: &[S]) -> TokenStream {
    lines.iter().map(|l| doc_line(l.as_ref())).collect()
}

/// Parses a Rust path given as a string, such as a codec path.
pub(crate) fn rust_path(text: &str) -> syn::Path {
    syn::parse_str(text).unwrap_or_else(|e| panic!("`{text}` is not a Rust path: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn module_names() {
        let cases = [
            ("Echo", "echo"),
            ("RouteGuide", "route_guide"),
            ("lowercase", "lowercase"),
            ("HTTPProxy", "h_t_t_p_proxy"),
            ("V2Api", "v2_api"),
        ];
        for (input, want) in cases {
            assert_eq!(snake_case(input), want, "{input}");
        }
    }

    #[test]
    fn doc_lines_get_a_leading_space() {
        assert_eq!(
            doc_line("hello").to_string(),
            quote!(#[doc = " hello"]).to_string()
        );
        assert_eq!(
            doc_line("  indented").to_string(),
            quote!(#[doc = "  indented"]).to_string()
        );
        assert!(doc_lines::<&str>(&[]).is_empty());
    }

    #[test]
    fn shapes() {
        assert!(!Shape::Unary.streams_requests() && !Shape::Unary.streams_responses());
        assert!(Shape::ServerStream.streams_responses() && !Shape::ServerStream.streams_requests());
        assert!(Shape::ClientStream.streams_requests() && !Shape::ClientStream.streams_responses());
        assert!(Shape::Bidi.streams_requests() && Shape::Bidi.streams_responses());
        assert_eq!(Shape::Bidi.runner().to_string(), "streaming");
        assert_eq!(Shape::Bidi.call_type().to_string(), "BidiStreaming");
    }
}
