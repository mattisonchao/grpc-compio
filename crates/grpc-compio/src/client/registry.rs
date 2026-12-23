//! Channel targets as gRPC names them (`dns:///host:port`, `unix:path`,
//! `ipv4:10.0.0.1:443,10.0.0.2`, ...), and the registry that maps each
//! target's scheme to the resolver that finds its addresses.
//!
//! See gRPC's [naming document]. A target is `scheme://authority/endpoint`
//! or `scheme:endpoint`. One that doesn't parse that way, or whose scheme
//! has no resolver, is taken as an endpoint for the registry's default
//! scheme, `dns`: `localhost:50051` means `dns:///localhost:50051`.
//!
//! [naming document]: https://github.com/grpc/grpc/blob/master/doc/naming.md

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::rc::Rc;

use super::resolver::{DnsResolver, NameResolver, ResolverUpdate, StaticResolver};
use crate::Status;
use crate::transport::Error;

/// The port of an address that names none: gRPC's default, 443.
pub const DEFAULT_PORT: u16 = 443;

/// A parsed channel target: `scheme://authority/endpoint`, or
/// `scheme:endpoint` with no authority.
///
/// ```
/// use grpc_compio::client::__internal::TargetUri;
///
/// let t = TargetUri::parse("dns:///example.com:8443").unwrap();
/// assert_eq!((t.scheme(), t.authority(), t.endpoint()), ("dns", "", "example.com:8443"));
///
/// let t = TargetUri::parse("unix:relative/path.sock").unwrap();
/// assert_eq!((t.scheme(), t.endpoint()), ("unix", "relative/path.sock"));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetUri {
    scheme: String,
    authority: String,
    endpoint: String,
    /// Whether it was written with `//`, so an authority (maybe empty).
    has_authority: bool,
}

impl TargetUri {
    /// Splits `target` into scheme, authority and endpoint. `None` when it
    /// has no scheme.
    pub fn parse(target: &str) -> Option<TargetUri> {
        let (scheme, rest) = target.split_once(':')?;
        let valid_scheme = scheme
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
        if !valid_scheme {
            return None;
        }
        let scheme = scheme.to_ascii_lowercase();
        Some(match rest.strip_prefix("//") {
            Some(rest) => {
                let (authority, endpoint) = rest.split_once('/').unwrap_or((rest, ""));
                TargetUri {
                    scheme,
                    authority: authority.to_owned(),
                    endpoint: endpoint.to_owned(),
                    has_authority: true,
                }
            }
            None => TargetUri {
                scheme,
                authority: String::new(),
                endpoint: rest.to_owned(),
                has_authority: false,
            },
        })
    }

    /// The scheme, in lower case: which resolver finds the addresses.
    pub fn scheme(&self) -> &str {
        &self.scheme
    }

    /// The authority between `//` and the next `/`; empty if none.
    pub fn authority(&self) -> &str {
        &self.authority
    }

    /// What the resolver resolves: the rest of the target.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl fmt::Display for TargetUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.has_authority {
            write!(f, "{}://{}/{}", self.scheme, self.authority, self.endpoint)
        } else {
            write!(f, "{}:{}", self.scheme, self.endpoint)
        }
    }
}

/// What a [`ResolverBuilder`] makes of a target.
#[non_exhaustive]
pub enum Resolution {
    /// A resolver for the addresses of the target's servers.
    Resolver(BoxResolver),
    /// A Unix domain socket: `unix:path` or `unix:///absolute/path`, as
    /// [`Endpoint::from_shared`](super::Endpoint::from_shared) takes it.
    Unix(String),
    /// The abstract Unix socket with this name, without the kernel's
    /// leading NUL (`unix-abstract:name`; Linux).
    UnixAbstract(Vec<u8>),
    /// A vsock context and port (`vsock:cid:port`; Linux).
    Vsock {
        /// The context ID: the machine (a virtual machine, or its host).
        cid: u32,
        /// The port.
        port: u32,
    },
}

impl fmt::Debug for Resolution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Resolution::Resolver(_) => f.write_str("Resolver(..)"),
            Resolution::Unix(path) => f.debug_tuple("Unix").field(path).finish(),
            Resolution::UnixAbstract(name) => f
                .debug_tuple("UnixAbstract")
                .field(&String::from_utf8_lossy(name))
                .finish(),
            Resolution::Vsock { cid, port } => f
                .debug_struct("Vsock")
                .field("cid", cid)
                .field("port", port)
                .finish(),
        }
    }
}

/// Makes the resolver for targets of one scheme. Register one with
/// [`ResolverRegistry::register`].
///
/// ```
/// use grpc_compio::client::resolver::{BoxResolver, Resolution, ResolverRegistry, StaticResolver};
/// use grpc_compio::client::__internal::{ResolverBuilder, TargetUri};
/// use grpc_compio::transport::Error;
///
/// /// `fixed:name` always means 10.0.0.1:50051.
/// struct Fixed;
///
/// impl ResolverBuilder for Fixed {
///     fn scheme(&self) -> &str {
///         "fixed"
///     }
///     fn build(&self, _target: &TargetUri) -> Result<Resolution, Error> {
///         let resolver = StaticResolver::new(["10.0.0.1:50051".parse().unwrap()]);
///         Ok(Resolution::Resolver(BoxResolver::new(resolver)))
///     }
/// }
///
/// let mut registry = ResolverRegistry::new();
/// registry.register(Fixed);
/// assert!(registry.build("fixed:anything").is_ok());
/// ```
pub trait ResolverBuilder: 'static {
    /// The scheme this builder resolves, in lower case.
    fn scheme(&self) -> &str;

    /// The resolver for `target`, whose scheme is this builder's.
    fn build(&self, target: &TargetUri) -> Result<Resolution, Error>;
}

/// The resolvers a channel can use, by target scheme.
///
/// [`ResolverRegistry::new`] knows gRPC's standard schemes:
///
/// | Target | Resolves to |
/// | --- | --- |
/// | `dns:[//authority/]host[:port]` | the host's addresses, looked up again when a connection fails, at most once every 30 s; with the `dns-records` feature, an authority (`dns://8.8.8.8/host`, port 53 by default) names the DNS server to ask |
/// | `ipv4:addr[:port][,addr[:port],...]` | those addresses |
/// | `ipv6:addr` or `ipv6:[addr]:port`, comma separated | those addresses |
/// | `unix:path`, `unix:///absolute/path` | that Unix domain socket |
/// | `unix-abstract:name` | that abstract Unix socket (Linux) |
/// | `vsock:cid:port` | that vsock port (Linux) |
/// | `passthrough:///host:port` | the address as given, looked up once if it is a name |
///
/// A missing port is 443. Without the `dns-records` feature, `dns` takes no
/// authority (no other DNS server).
#[derive(Clone)]
pub struct ResolverRegistry {
    builders: HashMap<String, Rc<dyn ResolverBuilder>>,
    default_scheme: String,
    /// Whether `dns` is still the built-in resolver.
    builtin_dns: bool,
}

impl ResolverRegistry {
    /// A registry with gRPC's standard schemes and `dns` as the default.
    pub fn new() -> Self {
        let mut registry = ResolverRegistry {
            builders: HashMap::new(),
            default_scheme: "dns".to_owned(),
            builtin_dns: true,
        };
        registry.register(Dns);
        registry.register(IpList {
            scheme: "ipv4",
            v6: false,
        });
        registry.register(IpList {
            scheme: "ipv6",
            v6: true,
        });
        registry.register(Unix);
        registry.register(UnixAbstract);
        registry.register(Vsock);
        registry.register(Passthrough);
        registry.builtin_dns = true;
        registry
    }

    /// Adds `builder` for its scheme, replacing any before.
    pub fn register(&mut self, builder: impl ResolverBuilder) {
        let scheme = builder.scheme().to_ascii_lowercase();
        if scheme == "dns" {
            self.builtin_dns = false;
        }
        self.builders.insert(scheme, Rc::new(builder));
    }

    /// Whether the registry has a resolver for `scheme`.
    pub fn has_scheme(&self, scheme: &str) -> bool {
        self.builders.contains_key(&scheme.to_ascii_lowercase())
    }

    /// Sets the scheme of targets that name none (or one the registry
    /// doesn't know). It must be registered.
    pub fn set_default_scheme(&mut self, scheme: &str) -> Result<(), Error> {
        let scheme = scheme.to_ascii_lowercase();
        if !self.builders.contains_key(&scheme) {
            return Err(Error::InvalidUri(format!(
                "no resolver for the default scheme {scheme:?}"
            )));
        }
        self.default_scheme = scheme;
        Ok(())
    }

    /// The target `target` stands for: as written if its scheme is
    /// registered, otherwise under the default scheme.
    pub fn target(&self, target: &str) -> TargetUri {
        match TargetUri::parse(target) {
            Some(parsed) if self.builders.contains_key(parsed.scheme()) => parsed,
            _ => TargetUri {
                scheme: self.default_scheme.clone(),
                authority: String::new(),
                endpoint: target.to_owned(),
                has_authority: true,
            },
        }
    }

    /// The built-in DNS resolver for `target`, if it is a `dns:` target and
    /// `dns` wasn't registered over: what lets an endpoint setting reach it.
    #[cfg(feature = "dns-records")]
    pub(crate) fn builtin_dns(&self, target: &TargetUri) -> Option<Result<DnsResolver, Error>> {
        (self.builtin_dns && target.scheme() == "dns").then(|| dns_resolver(target))
    }

    /// The resolution of `target`.
    pub fn build(&self, target: &str) -> Result<(TargetUri, Resolution), Error> {
        let target = self.target(target);
        let builder = &self.builders[target.scheme()];
        let resolution = builder.build(&target)?;
        Ok((target, resolution))
    }
}

impl Default for ResolverRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ResolverRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut schemes: Vec<&str> = self.builders.keys().map(String::as_str).collect();
        schemes.sort_unstable();
        f.debug_struct("ResolverRegistry")
            .field("schemes", &schemes)
            .field("default_scheme", &self.default_scheme)
            .finish()
    }
}

/// A [`NameResolver`] of any type, so a registry can hand out different
/// ones. Every [`Resolver`](super::resolver::Resolver) is a `NameResolver`,
/// so it boxes those too.
pub struct BoxResolver(Box<dyn ErasedResolver>);

impl BoxResolver {
    /// Boxes `resolver`.
    pub fn new(resolver: impl NameResolver) -> Self {
        BoxResolver(Box::new(resolver))
    }
}

impl fmt::Debug for BoxResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BoxResolver(..)")
    }
}

type NextFuture<'a> = Pin<Box<dyn Future<Output = Result<ResolverUpdate, Status>> + 'a>>;

trait ErasedResolver {
    fn next_boxed(&mut self) -> NextFuture<'_>;
    fn resolve_now_erased(&mut self);
    fn lb_registry_erased(&self) -> Option<crate::client::balance::policies::Registry>;
}

impl<R: NameResolver> ErasedResolver for R {
    fn next_boxed(&mut self) -> NextFuture<'_> {
        Box::pin(NameResolver::next(self))
    }

    fn resolve_now_erased(&mut self) {
        NameResolver::resolve_now(self);
    }

    fn lb_registry_erased(&self) -> Option<crate::client::balance::policies::Registry> {
        NameResolver::lb_registry(self)
    }
}

impl NameResolver for BoxResolver {
    fn next(&mut self) -> impl Future<Output = Result<ResolverUpdate, Status>> {
        self.0.next_boxed()
    }

    fn resolve_now(&mut self) {
        self.0.resolve_now_erased();
    }

    fn lb_registry(&self) -> Option<crate::client::balance::policies::Registry> {
        self.0.lb_registry_erased()
    }
}

mod builtin;

pub(crate) use self::builtin::*;

#[cfg(test)]
mod tests;
