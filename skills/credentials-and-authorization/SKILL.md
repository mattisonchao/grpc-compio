---
name: credentials-and-authorization
description: Attach call credentials (bearer tokens, your own) and channel credentials (TLS, local, insecure) to a client, reload certificates without restarting, check server names by SAN, and authorize calls on the server with RBAC policies, fixed or reloaded from a file (gRFC A43). Use when a grpc-compio service needs authentication or access control beyond plain TLS.
---

# Credentials and authorization

```mermaid
flowchart LR
    subgraph client
      cc["call credentials: per call metadata (Bearer token)"]
      ch["channel credentials: TLS, local or insecure"]
    end
    subgraph server
      tls["TLS / local check"] --> az["authorization policies"] --> h["handler"]
    end
    cc --> ch --> tls
```

- **Channel credentials** secure the connection: TLS, local (Unix sockets, in-process, loopback), or insecure.
- **Call credentials** add metadata to every call, such as an `authorization` header.
- On the server, **authorization policies** allow or deny each call before its handler runs.

Everything here lives in `grpc_compio::credentials` and `grpc_compio::authz`. TLS pieces need the `tls` feature; see [tls](../tls/SKILL.md) for certificates and mutual TLS.

## Client credentials

```rust
use grpc_compio::client::Endpoint;
use grpc_compio::credentials::{BearerToken, ChannelCredentials};
use grpc_compio::transport::{Certificate, ClientTlsConfig};

let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca_pem));
let credentials = ChannelCredentials::tls(tls).call_credentials(BearerToken::new(token)?);
let channel = Endpoint::from_static("https://api.example.com")
    .credentials(credentials)?
    .connect_lazy();
```

- `ChannelCredentials::tls(config)`, `::local()` or `::insecure()`, then `.call_credentials(c)` as many times as needed (composite credentials). `Endpoint::credentials` **replaces** any earlier TLS setting and **adds** the call credentials.
- `Endpoint::call_credentials(c)` adds call credentials alone. `call_credentials_with(|| make())` builds them on the channel's slot, so they need not be `Send`.
- **`BearerToken::new(token)`** sends `authorization: Bearer <token>`, marked sensitive. It fails with `TokenError` if the token is empty or not visible ASCII.
- **Your own credentials.** Implement `CallCredentials`. Its `metadata(&CredentialsRequest)` is async and returns the metadata to add. `CredentialsRequest` gives `service_url()` (`https://host/pkg.Service`), `method_name()` (the bare `Method`) and `protection()`.
- **Local credentials** only dial Unix sockets, in-process transports or loopback addresses. Any other address fails with `Unavailable`.
- **Balanced channels** use the first endpoint's call credentials for every call.
- **Per-call credentials.** `request.set_call_credentials(c)` (`c: CallCredentials + Send + Sync`) adds credentials to one call, asked after the channel's (gRPC C++ `ClientContext::set_credentials`); setting them again replaces them. To send several, build a `credentials::PerCallCredentials` (`new`, then `push`) and insert it in `request.extensions_mut()`. A route filter can do the same through `FilterRequest::extensions`: the channel reads them after the filters run. The rules in the table below apply to them too.

**When a call with credentials fails:**

| Situation | Status |
|---|---|
| The connection is weaker than `Privacy` and a credential requires transport security (the default; `BearerToken::allow_insecure(true)` lifts it) | `Unauthenticated`, before any credential runs. Loopback TCP counts as insecure. |
| A credential takes longer than the call's timeout | `DeadlineExceeded` |
| A credential fails | its code, except codes reserved for servers (`InvalidArgument`, `NotFound`, `AlreadyExists`, `FailedPrecondition`, `Aborted`, `OutOfRange`, `DataLoss`), which become `Internal` |

Credentials run in the order added, and their metadata is merged.

## Connection protection on the server

`request.auth_info()` (or `call.auth_info()`) tells a handler how the connection was secured:

| `AuthInfo` | Connection |
|---|---|
| `AuthKind::Tls`, `Privacy` | TLS |
| `AuthKind::Local`, `Privacy` | Unix socket, in-process |
| `AuthKind::Local`, `None` | loopback TCP |
| `AuthKind::Insecure`, `None` | plaintext |

`Server::builder().local_credentials(true)` closes every connection that isn't local as soon as it is accepted.

A call another server forwarded ([`Server::remote_calls`](../slot-routing/SKILL.md#keys-on-other-servers)) is authenticated and authorized again on the server that runs it, but its connection is the forwarding server's: `auth_info()`, the peer certificate and RBAC `principals` see **the forwarder's mTLS identity, not the client's**. The client's metadata (a bearer token) passes through unchanged. Where calls may be forwarded, authorize on tokens, or allow the servers' own identities.

## Reloading certificates

```rust
use std::sync::Arc;
use std::time::Duration;

use grpc_compio::server::Server;
use grpc_compio::transport::{PemFileWatcher, ServerTlsConfig};

let watcher = PemFileWatcher::builder()
    .identity("/etc/tls/tls.crt", "/etc/tls/tls.key")
    .roots("/etc/tls/ca.crt")
    .refresh_interval(Duration::from_secs(600)) // default: 1 hour
    .build()?;
let server = Server::builder()
    .tls_config(ServerTlsConfig::new().certificate_provider(Arc::new(watcher)))?;
```

- **When files are read.** The watcher reads the files again during a handshake once the interval has passed; it runs no thread or timer.
- **Which connections change.** New connections get the new certificates. Open connections keep theirs.
- **Bad files.** A half-written or bad rotation is skipped, and the last good material stays in use.
- **Pushing certificates yourself.** `CertificateStore::new(material)` and `.update(material)` let you push new material. Implement `CertificateProvider` for any other source.
- **Clients.** `ClientTlsConfig::certificate_provider` works the same way.

## Checking the server's name

`ClientTlsConfig::server_name_check(SanMatchers::new([StringMatch::exact("spiffe://example.org/api")]))` replaces the hostname check with a match on the certificate's subject alternative names (DNS, URI, email, IP); the chain must still lead to a trusted CA. A mismatch fails calls with `Unavailable`. To share one TLS setup across many endpoints, build `TransportSecurity::new(config)` once and apply it with `Endpoint::transport_security(&security)`.

## Authorization policies (RBAC)

```rust
use grpc_compio::authz::AuthorizationPolicy;

let policy = AuthorizationPolicy::from_json(r#"{
  "name": "store",
  "deny_rules": [{"name": "no-deletes", "request": {"paths": ["/pkg.Store/Delete*"]}}],
  "allow_rules": [
    {"name": "admins", "source": {"principals": ["spiffe://example.org/admin"]}},
    {"name": "reads", "request": {"paths": ["/pkg.Store/Get"], "headers": [{"key": "x-team", "values": ["*"]}]}}
  ]
}"#)?;
let server = Server::builder().authorization_policy(policy);
```

```mermaid
flowchart LR
    call["call"] --> d{"a deny rule matches?"}
    d -- "yes" --> no["PermissionDenied"]
    d -- "no" --> a{"an allow rule matches?"}
    a -- "yes" --> ok["next policy, then the handler"]
    a -- "no" --> no
```

**Policy JSON** (the gRPC authorization policy format):
- `name` and `allow_rules` are required, `deny_rules` is optional.
- A rule has an optional `source.principals` and `request.paths` / `request.headers[{key, values}]`.
- In patterns, `*` means present, `abc*` is a prefix and `*abc` a suffix; anything else is exact. A header's values are joined with `,` before matching.
- Rejected at parse time:
  - unknown fields and empty `values`;
  - pseudo-headers, `grpc-*`, `host` and hop-by-hop headers;
  - an audit logger in `audit_logging_options` whose type isn't registered, unless it has `"is_optional": true`; and a logger config its factory refuses, optional or not.

**Principals** match the client certificate: URI SANs, then DNS SANs, then the subject. This needs TLS with `client_ca_root`; without a client certificate no principal matches.

**Evaluation:**
- Calls must pass every policy added.
- The check runs before the method lookup, so a denied call to an unknown method still gets `PermissionDenied` ("unauthorized RPC request rejected").
- The rule that denied the call is logged at `DEBUG`, never sent to the client.

**Reloading from a file.** `PolicyFileWatcher::new(path, refresh_interval)` reads and parses the file (an invalid file is an error), then `Server::authorization_policy_watcher(watcher.clone())` checks calls against it. While the server serves, the file is read again every interval: new contents that parse decide the calls that start afterwards, on every slot; contents that don't parse are logged at `WARN` and the last good policy stays. Clone one watcher into each slot's server; one slot reads the file for all, and `watcher.reload()` reads it at once (for a signal handler). Reading stops once every clone of the watcher is dropped.

**Building in code.** `AuthorizationPolicy::new(name).deny_rule(rule).allow_rule(rule)` with `Rule::new(name).principal(..).permission(..)` builds the same policies. `Principal` and `Permission` also cover source and destination IPs (`Cidr`), ports, and `And`/`Or`/`Not`. A rule matches when any of its principals and any of its permissions match.

**Audit logging** (gRFC A59). A policy logs its decisions when its audit condition holds (`NONE`, `ON_DENY`, `ON_ALLOW`, `ON_DENY_AND_ALLOW`; deny includes "no allow rule matched"). Each call is logged at most once per policy, synchronously on the call's path, so a logger must not block.

```rust
use grpc_compio::authz::{AuditCondition, AuditContext, AuditLogger, AuthorizationPolicy};

// In JSON: the built-in stdout logger, one A59 JSON line per decision.
let policy = AuthorizationPolicy::from_json(r#"{
  "name": "store", "allow_rules": [{"name": "all"}],
  "audit_logging_options": {"audit_condition": "ON_DENY", "audit_loggers": [{"name": "stdout_logger"}]}
}"#)?;

// In code, with a logger of your own (Send + Sync: policies are shared by every slot).
struct Counter;
impl AuditLogger for Counter {
    fn log(&self, c: &AuditContext<'_>) {
        // c.rpc_method(), c.principal() (the client's SPIFFE ID), c.policy_name(),
        // c.matched_rule(), c.is_authorized()
    }
}
let policy = policy.audit_condition(AuditCondition::OnDenyAndAllow).audit_logger(Counter);
```

To name your own logger type in JSON policies, implement `AuditLoggerFactory` and call `register_audit_logger_factory` once, before parsing (process-wide, as C++). The `principal` is the client's SPIFFE ID: the certificate's only URI SAN, when it is a `spiffe://` ID, as in C++.

## See also

- [tls](../tls/SKILL.md): certificates, mutual TLS, reading peer certificates.
- [interceptors-and-observers](../interceptors-and-observers/SKILL.md): for checks a policy can't express.
- API: [`grpc_compio::credentials`](https://docs.rs/grpc-compio/latest/grpc_compio/credentials/), [`grpc_compio::authz`](https://docs.rs/grpc-compio/latest/grpc_compio/authz/).
