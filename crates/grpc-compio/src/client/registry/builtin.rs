use super::*;

pub(super) fn invalid(target: &TargetUri, why: impl fmt::Display) -> Error {
    Error::InvalidUri(format!("{target}: {why}"))
}

/// Splits `host[:port]` or `[v6]:port` (a bracketed IPv6 address with or
/// without a port), with [`DEFAULT_PORT`] if none.
pub(super) fn host_port(s: &str) -> Option<(&str, u16)> {
    if let Some(rest) = s.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        let port = match after {
            "" => DEFAULT_PORT,
            _ => after.strip_prefix(':')?.parse().ok()?,
        };
        return Some((host, port));
    }
    match s.rsplit_once(':') {
        // More than one colon and no brackets: a bare IPv6 address.
        Some((host, _)) if host.contains(':') => Some((s, DEFAULT_PORT)),
        Some((host, port)) => Some((host, port.parse().ok()?)),
        None => Some((s, DEFAULT_PORT)),
    }
    .filter(|(host, _)| !host.is_empty())
}

/// The authority calls to `target` carry: its first address as
/// `host:port`, with an IPv6 address in brackets.
pub(crate) fn authority_of(target: &TargetUri) -> String {
    let first = target.endpoint().split(',').next().unwrap_or_default();
    match host_port(first) {
        Some((host, port)) if host.contains(':') => format!("[{host}]:{port}"),
        Some((host, port)) => format!("{host}:{port}"),
        None => first.to_owned(),
    }
}

pub(super) struct Dns;

impl ResolverBuilder for Dns {
    fn scheme(&self) -> &str {
        "dns"
    }

    fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
        dns_resolver(target).map(|resolver| Resolution::Resolver(BoxResolver::new(resolver)))
    }
}

/// The DNS resolver for a `dns:` target: getaddrinfo, or the DNS server its
/// authority names.
pub(super) fn dns_resolver(target: &TargetUri) -> Result<DnsResolver, Error> {
    let (host, port) =
        host_port(target.endpoint()).ok_or_else(|| invalid(target, "not host[:port]"))?;
    let resolver = DnsResolver::new(host, port);
    if target.authority().is_empty() {
        return Ok(resolver);
    }
    #[cfg(feature = "dns-records")]
    {
        let server = dns_server(target.authority())
            .ok_or_else(|| invalid(target, "the DNS server is not ip[:port]"))?;
        Ok(resolver.nameservers(server))
    }
    #[cfg(not(feature = "dns-records"))]
    Err(invalid(
        target,
        "a DNS server authority needs the dns-records feature",
    ))
}

/// The DNS server a `dns://<server>/` authority names: an IP address, IPv6
/// in brackets if a port follows, on port 53 unless one is given.
#[cfg(feature = "dns-records")]
pub(super) fn dns_server(authority: &str) -> Option<SocketAddr> {
    if let Ok(addr) = authority.parse::<SocketAddr>() {
        return Some(addr);
    }
    let ip = authority
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(authority);
    ip.parse::<IpAddr>()
        .ok()
        .map(|ip| SocketAddr::new(ip, super::super::resolver::dns_records::DNS_PORT))
}

/// `ipv4:` and `ipv6:`: a fixed, comma-separated list of addresses.
pub(super) struct IpList {
    pub(super) scheme: &'static str,
    pub(super) v6: bool,
}

impl ResolverBuilder for IpList {
    fn scheme(&self) -> &str {
        self.scheme
    }

    fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
        if !target.authority().is_empty() {
            return Err(invalid(target, "takes no authority"));
        }
        let addresses = target
            .endpoint()
            .split(',')
            .map(|item| {
                let (host, port) = host_port(item)?;
                let ip: IpAddr = host.parse().ok()?;
                (ip.is_ipv6() == self.v6).then_some(SocketAddr::new(ip, port))
            })
            .collect::<Option<Vec<_>>>()
            .filter(|list| !list.is_empty())
            .ok_or_else(|| {
                let kind = if self.v6 { "IPv6" } else { "IPv4" };
                invalid(target, format!("not a list of {kind} addresses"))
            })?;
        Ok(Resolution::Resolver(BoxResolver::new(StaticResolver::new(
            addresses,
        ))))
    }
}

pub(super) struct Unix;

impl ResolverBuilder for Unix {
    fn scheme(&self) -> &str {
        "unix"
    }

    fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
        if !target.authority().is_empty() {
            return Err(invalid(target, "takes no authority"));
        }
        if target.endpoint().is_empty() {
            return Err(invalid(target, "no path"));
        }
        // `unix:///abs` has an empty authority and the path after it.
        let path = if target.has_authority {
            format!("unix:///{}", target.endpoint())
        } else {
            format!("unix:{}", target.endpoint())
        };
        Ok(Resolution::Unix(path))
    }
}

/// `unix-abstract:name`: an abstract Unix socket, as gRPC C++ names it.
pub(super) struct UnixAbstract;

impl ResolverBuilder for UnixAbstract {
    fn scheme(&self) -> &str {
        "unix-abstract"
    }

    fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
        if target.has_authority {
            return Err(invalid(target, "takes no authority"));
        }
        if target.endpoint().is_empty() {
            return Err(invalid(target, "no name"));
        }
        Ok(Resolution::UnixAbstract(
            target.endpoint().as_bytes().to_vec(),
        ))
    }
}

/// `vsock:cid:port`, as gRPC C++ names it.
pub(super) struct Vsock;

impl ResolverBuilder for Vsock {
    fn scheme(&self) -> &str {
        "vsock"
    }

    fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
        if target.has_authority {
            return Err(invalid(target, "takes no authority"));
        }
        let (cid, port) = super::super::endpoint::parse_vsock(target.endpoint().as_bytes())?;
        Ok(Resolution::Vsock { cid, port })
    }
}

/// `passthrough:///host:port`: the address as given. A name is looked up
/// when the channel starts and not refreshed.
pub(super) struct Passthrough;

impl ResolverBuilder for Passthrough {
    fn scheme(&self) -> &str {
        "passthrough"
    }

    fn build(&self, target: &TargetUri) -> Result<Resolution, Error> {
        let (host, port) =
            host_port(target.endpoint()).ok_or_else(|| invalid(target, "not host[:port]"))?;
        let resolver = match host.parse::<IpAddr>() {
            Ok(ip) => BoxResolver::new(StaticResolver::new([SocketAddr::new(ip, port)])),
            Err(_) => BoxResolver::new(DnsResolver::new(host, port)),
        };
        Ok(Resolution::Resolver(resolver))
    }
}
