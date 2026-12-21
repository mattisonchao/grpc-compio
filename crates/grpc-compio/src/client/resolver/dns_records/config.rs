use super::*;

/// Rounds over the servers, unless `/etc/resolv.conf` says otherwise.
pub(super) const ATTEMPTS: u32 = 2;

/// The most servers taken from `/etc/resolv.conf`, as glibc (`MAXNS`).
pub(super) const MAX_SERVERS: usize = 3;

/// Where the system's resolver configuration lives.
pub(super) const RESOLV_CONF: &str = "/etc/resolv.conf";

/// Where the system's host table lives.
pub(super) const HOSTS: &str = "/etc/hosts";

/// Where the system names its lookup order (the `hosts:` line).
pub(super) const NSSWITCH_CONF: &str = "/etc/nsswitch.conf";

/// How many dots a name needs to be tried as is first, unless resolv.conf
/// says otherwise (c-ares's and glibc's default).
pub(super) const NDOTS: u32 = 1;

/// Where an address lookup looks, in the order of c-ares's `lookups`: the
/// host table (`f`) and DNS (`b`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// The host table, `/etc/hosts`.
    Files,
    /// The DNS servers.
    Dns,
}

/// The servers a lookup asks, and how patiently; and how names are tried:
/// the search list, `ndots`, the host table and the lookup order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DnsConfig {
    pub(super) servers: Vec<SocketAddr>,
    pub(super) try_timeout: Duration,
    pub(super) attempts: u32,
    /// The bound on the whole lookup: [`LOOKUP_TIMEOUT`], shorter in tests.
    pub(super) lookup_timeout: Duration,
    /// The search domains, without their trailing dots.
    pub(super) search: Vec<String>,
    /// How many dots a name needs to be tried as is before the search
    /// domains (c-ares's default, 1).
    pub(super) ndots: u32,
    /// The host table, if address lookups read one.
    pub(super) hosts: Option<Rc<str>>,
    /// Where address lookups look, in order.
    pub(super) lookups: Vec<Source>,
}

impl DnsConfig {
    /// Asks only `server`, with no search list and no host table. For a
    /// `dns://<server>/` target, [`with_system_names`](Self::with_system_names)
    /// adds the system's, as gRPC C++ does.
    pub(crate) fn server(server: SocketAddr) -> Self {
        DnsConfig {
            servers: vec![server],
            ..Self::empty()
        }
    }

    /// No servers, the default timeouts, no search list, `ndots` 1, DNS only.
    pub(super) fn empty() -> Self {
        DnsConfig {
            servers: Vec::new(),
            try_timeout: TRY_TIMEOUT,
            attempts: ATTEMPTS,
            lookup_timeout: LOOKUP_TIMEOUT,
            search: Vec::new(),
            ndots: NDOTS,
            hosts: None,
            lookups: vec![Source::Dns],
        }
    }

    /// The system's servers and names: `/etc/resolv.conf` with the
    /// `LOCALDOMAIN` and `RES_OPTIONS` overrides, the `hosts:` line of
    /// `/etc/nsswitch.conf`, and `/etc/hosts`, as c-ares reads them.
    pub(crate) fn system() -> Self {
        let localdomain = std::env::var("LOCALDOMAIN").ok();
        let res_options = std::env::var("RES_OPTIONS").ok();
        let nsswitch =
            rt::on_the_real_disk(|| std::fs::read_to_string(NSSWITCH_CONF)).unwrap_or_default();
        let mut config =
            Self::from_file(RESOLV_CONF).with_env(localdomain.as_deref(), res_options.as_deref());
        config.lookups = lookups(&nsswitch);
        config.hosts = Some(HOSTS.into());
        config
    }

    /// These servers, with the system's search list, `ndots`, host table
    /// and lookup order: gRPC C++ replaces only the servers for a
    /// `dns://<server>/` authority (`ares_set_servers_ports` after
    /// `ares_init_options`, in `ares_resolver.cc`).
    pub(crate) fn with_system_names(self) -> Self {
        let system = Self::system();
        DnsConfig {
            search: system.search,
            ndots: system.ndots,
            hosts: system.hosts,
            lookups: system.lookups,
            ..self
        }
    }

    /// The servers in the resolv.conf at `path`; with none (or no file),
    /// the local server, as glibc assumes.
    pub(super) fn from_file(path: &str) -> Self {
        let text = rt::on_the_real_disk(|| std::fs::read_to_string(path)).unwrap_or_default();
        Self::parse(&text)
    }

    /// Reads resolv.conf: the first three `nameserver` lines; `search`, or
    /// `domain` (the last of the two wins); and the `ndots:`, `timeout:` and
    /// `attempts:` options (the last two capped at 30 s and 5, as glibc).
    pub(super) fn parse(text: &str) -> Self {
        let mut config = Self::empty();
        for line in text.lines() {
            let mut words = line.split_whitespace();
            match words.next() {
                Some("nameserver") => {
                    let ip = words.next().and_then(|w| w.parse::<IpAddr>().ok());
                    if let Some(ip) = ip
                        && config.servers.len() < MAX_SERVERS
                    {
                        config.servers.push(SocketAddr::new(ip, DNS_PORT));
                    }
                }
                Some("search") => config.search = domains(words),
                Some("domain") => config.search = domains(words.take(1)),
                Some("options") => config.options(words),
                _ => {}
            }
        }
        if config.servers.is_empty() {
            config.servers = vec![
                SocketAddr::new(Ipv4Addr::LOCALHOST.into(), DNS_PORT),
                SocketAddr::new(Ipv6Addr::LOCALHOST.into(), DNS_PORT),
            ];
        }
        config
    }

    /// With the environment's overrides, as c-ares: `LOCALDOMAIN` replaces
    /// the search list, and `RES_OPTIONS` adds options.
    pub(super) fn with_env(mut self, localdomain: Option<&str>, res_options: Option<&str>) -> Self {
        if let Some(list) = localdomain {
            self.search = domains(list.split_whitespace());
        }
        if let Some(options) = res_options {
            self.options(options.split_whitespace());
        }
        self
    }

    /// Takes resolv.conf options; unknown ones and bad values are ignored.
    pub(super) fn options<'a>(&mut self, options: impl Iterator<Item = &'a str>) {
        for option in options {
            if let Some(n) = option.strip_prefix("ndots:")
                && let Ok(n) = n.parse::<u32>()
            {
                self.ndots = n;
            } else if let Some(secs) = option.strip_prefix("timeout:")
                && let Ok(secs) = secs.parse::<u64>()
            {
                self.try_timeout = Duration::from_secs(secs.clamp(1, 30));
            } else if let Some(n) = option.strip_prefix("attempts:")
                && let Ok(n) = n.parse::<u32>()
            {
                self.attempts = n.clamp(1, 5);
            }
        }
    }
}

/// Search domains, without trailing dots; empty ones dropped.
pub(super) fn domains<'a>(words: impl Iterator<Item = &'a str>) -> Vec<String> {
    words
        .map(|w| w.trim_end_matches('.'))
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The lookup order of nsswitch.conf's `hosts:` line, as c-ares reads it:
/// `files`/`file`/`local` for the host table and `dns`/`bind`/`resolve`
/// for DNS, each once, others ignored. Without one: the host table, then
/// DNS (c-ares's default `fb`).
pub(super) fn lookups(nsswitch: &str) -> Vec<Source> {
    let line = nsswitch.lines().find_map(|line| {
        let (database, sources) = line.split_once(':')?;
        (database.trim() == "hosts").then_some(sources)
    });
    let mut order = Vec::new();
    for word in line.unwrap_or_default().split_whitespace() {
        let source = match word.to_ascii_lowercase().as_str() {
            "dns" | "bind" | "bind4" | "bind6" | "resolv" | "resolve" => Source::Dns,
            "files" | "file" | "local" | "local4" | "local6" => Source::Files,
            _ => continue,
        };
        if !order.contains(&source) {
            order.push(source);
        }
    }
    if order.is_empty() {
        order = vec![Source::Files, Source::Dns];
    }
    order
}

/// The names to try for `name`, in order, as c-ares's
/// `ares_search_name_list`: a name ending in a dot as is only; a name with
/// at least `ndots` dots as is first, then with each search domain; any
/// other with each search domain first, then as is.
pub(crate) fn search_names(name: &str, search: &[String], ndots: u32) -> Vec<String> {
    if name.ends_with('.') {
        return vec![name.to_owned()];
    }
    let dots = u32::try_from(name.matches('.').count()).unwrap_or(u32::MAX);
    let suffixed = search.iter().map(|domain| format!("{name}.{domain}"));
    if dots >= ndots {
        std::iter::once(name.to_owned()).chain(suffixed).collect()
    } else {
        suffixed.chain(std::iter::once(name.to_owned())).collect()
    }
}

/// The addresses `hosts`, a host table, gives `name` (case-insensitively,
/// names and aliases alike), in the table's order.
pub(super) fn hosts_lookup(hosts: &str, name: &str) -> Vec<IpAddr> {
    let name = name.trim_end_matches('.');
    hosts
        .lines()
        .filter_map(|line| {
            let line = line.split('#').next().unwrap_or_default();
            let mut words = line.split_whitespace();
            let ip = words.next()?.parse::<IpAddr>().ok()?;
            words
                .any(|host| host.trim_end_matches('.').eq_ignore_ascii_case(name))
                .then_some(ip)
        })
        .collect()
}

/// Whether `name` is a localhost name (RFC 6761 6.3): `localhost`, or one
/// under it, with or without the trailing dot.
pub(super) fn is_localhost(name: &str) -> bool {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    name == "localhost" || name.ends_with(".localhost")
}

/// Whether `name` is under `.onion`, which is never looked up (RFC 7686).
pub(super) fn is_onion(name: &str) -> bool {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    name == "onion" || name.ends_with(".onion")
}
