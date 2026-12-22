//! xDS interop tools, one binary with three commands:
//!
//! - `control-plane --port P --scenario FILE`: serves the resources of a
//!   JSON scenario (see `grpc_compio_xds::control_plane::Scenario`) over
//!   ADS until killed, and takes load reports (LRS) of its `"lrs": true`
//!   clusters every second, printing an `lrs cluster=... succeeded=...` line
//!   per cluster per report. `--ready-file F` writes F once it listens.
//! - `backend --port P --hostname H`: a plain grpc-compio TestService that
//!   answers EmptyCall and UnaryCall with its hostname (in the response and
//!   a `hostname` header), as the xDS interop clients count backends by.
//! - `xds-server --port P --hostname H [--xds-creds]`: the same TestService
//!   behind an xDS-enabled server (gRFC A36): its listener comes from the
//!   management server of the `GRPC_XDS_BOOTSTRAP` bootstrap; `--xds-creds`
//!   takes TLS from the filter chains (gRFC A29). Serving changes go to stderr.
//! - `certs --dir D`: a CA (`ca.pem`) and a certificate it signed
//!   (`cert.pem`, `key.pem`; SANs `spiffe://grpc-compio/interop` and
//!   `localhost`), for the TLS cases.
//! - `stats --server HOST:PORT --num-rpcs N [--timeout-sec T]`: asks an xDS
//!   interop client's LoadBalancerStatsService for the peers of its next N
//!   calls, and prints `peer count` lines; with `--accumulated`, prints
//!   `method status count` lines of every call so far.
//! - `client --server xds:///S --stats_port P [--qps N] [--metadata M]`:
//!   grpc-compio's xDS interop client (see `client.rs`).
//! - `csds --server HOST:PORT`: asks the CSDS service there (any xDS
//!   client's admin port) for its resources, and prints a
//!   `type name status version` line for each.
//! - `rls-server --port P [--key K] [--default T]`: a fake route lookup
//!   service: each lookup's target is the value of its key `K` (default
//!   `tenant`), else `T`, and it prints an `rls lookup` line.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::Endpoint;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::server::Server;
use grpc_compio::{Request, Response, Status};
use grpc_compio_xds::control_plane::{AdsServer, LrsServer, Scenario, Store};

mod client;

mod pb {
    #![allow(missing_docs, dead_code, clippy::all)]
    grpc_compio::include_proto!("grpc.testing");
}

use pb::load_balancer_stats_service_client::LoadBalancerStatsServiceClient;
use pb::test_service_server::{TestService, TestServiceServer};

/// `--name value` and `--name=value` arguments, and bare `--flag`s.
fn args() -> (String, BTreeMap<String, String>) {
    let mut it = std::env::args().skip(1).peekable();
    let command = it.next().unwrap_or_default();
    let mut out = BTreeMap::new();
    while let Some(a) = it.next() {
        let Some(name) = a.strip_prefix("--") else {
            continue;
        };
        if let Some((k, v)) = name.split_once('=') {
            out.insert(k.to_owned(), v.to_owned());
        } else if it.peek().is_some_and(|n| !n.starts_with("--")) {
            out.insert(name.to_owned(), it.next().unwrap_or_default());
        } else {
            out.insert(name.to_owned(), "true".to_owned());
        }
    }
    (command, out)
}

fn need<'a>(a: &'a BTreeMap<String, String>, k: &str) -> &'a str {
    a.get(k)
        .map(String::as_str)
        .unwrap_or_else(|| panic!("--{k} is required"))
}

struct Backend {
    hostname: String,
}

impl TestService for Backend {
    async fn empty_call(&self, _: Request<pb::Empty>) -> Result<Response<pb::Empty>, Status> {
        Ok(self.with_hostname(pb::Empty {}))
    }

    async fn unary_call(
        &self,
        request: Request<pb::SimpleRequest>,
    ) -> Result<Response<pb::SimpleResponse>, Status> {
        let size = request.get_ref().response_size.max(0) as usize;
        Ok(self.with_hostname(pb::SimpleResponse {
            payload: Some(pb::Payload {
                r#type: 0,
                body: vec![0; size],
            }),
            hostname: self.hostname.clone(),
            server_id: self.hostname.clone(),
            ..Default::default()
        }))
    }
}

impl Backend {
    fn with_hostname<T>(&self, message: T) -> Response<T> {
        let mut r = Response::new(message);
        if let Ok(v) = MetadataValue::try_from(self.hostname.as_str()) {
            r.metadata_mut().insert("hostname", v);
        }
        r
    }
}

async fn control_plane(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = format!("0.0.0.0:{}", need(a, "port")).parse()?;
    let scenario = Scenario::from_json(&std::fs::read_to_string(need(a, "scenario"))?)?;
    let store: Rc<Store> = Store::from_scenario(&scenario);
    if let Some(f) = a.get("ready-file") {
        std::fs::write(f, "ready\n")?;
    }
    // Load reports, one line per cluster per report, for the LRS cases.
    let lrs = LrsServer::new(
        scenario.lrs_clusters().to_vec(),
        Duration::from_secs(1),
        |l| {
            println!(
                "lrs cluster={} succeeded={} failed={} issued={} dropped={}",
                l.cluster, l.succeeded, l.failed, l.issued, l.dropped
            )
        },
    );
    Server::builder()
        .listen(addr)
        .add_service(AdsServer::new(store))
        .add_service(lrs)
        .serve()
        .await?;
    Ok(())
}

async fn backend(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = format!("0.0.0.0:{}", need(a, "port")).parse()?;
    let hostname = need(a, "hostname").to_owned();
    Server::builder()
        .listen(addr)
        .add_service(TestServiceServer::new(Backend { hostname }))
        .serve()
        .await?;
    Ok(())
}

/// A fake route lookup service: the target of every lookup is the value of
/// its `--key` key (else `--default`), and each lookup prints a line.
struct FakeRls {
    key: String,
    default: String,
}

impl grpc_compio_rls::pb::route_lookup_service_server::RouteLookupService for FakeRls {
    async fn route_lookup(
        &self,
        request: Request<grpc_compio_rls::pb::RouteLookupRequest>,
    ) -> Result<Response<grpc_compio_rls::pb::RouteLookupResponse>, Status> {
        let req = request.into_inner();
        let target = req
            .key_map
            .get(&self.key)
            .cloned()
            .unwrap_or_else(|| self.default.clone());
        println!(
            "rls lookup {}={:?} -> {target}",
            self.key,
            req.key_map.get(&self.key)
        );
        Ok(Response::new(grpc_compio_rls::pb::RouteLookupResponse {
            targets: vec![target],
            ..Default::default()
        }))
    }
}

async fn rls_server(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    use grpc_compio_rls::pb::route_lookup_service_server::RouteLookupServiceServer;
    let addr: SocketAddr = format!("0.0.0.0:{}", need(a, "port")).parse()?;
    let rls = FakeRls {
        key: a.get("key").cloned().unwrap_or_else(|| "tenant".to_owned()),
        default: a.get("default").cloned().unwrap_or_default(),
    };
    Server::builder()
        .listen(addr)
        .add_service(RouteLookupServiceServer::new(rls))
        .serve()
        .await?;
    Ok(())
}

async fn xds_server(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    use grpc_compio::server::{Listener, ListenerOptions};
    use grpc_compio_xds::bootstrap::Bootstrap;
    use grpc_compio_xds::client::XdsClient;
    use grpc_compio_xds::server::XdsServer;
    let addr: SocketAddr = format!("0.0.0.0:{}", need(a, "port")).parse()?;
    let hostname = need(a, "hostname").to_owned();
    let client = XdsClient::new(Bootstrap::from_env()?);
    let xds = XdsServer::new(client)
        .xds_credentials(a.contains_key("xds-creds"))
        .on_serving_status(|name, status| eprintln!("serving status of {name}: {status:?}"));
    let mut server = xds.configure(Server::builder());
    let router = server.add_service(TestServiceServer::new(Backend { hostname }));
    let listener = Listener::bind(addr, ListenerOptions::new()).await?;
    xds.serve_with_listener(router, listener, std::future::pending())
        .await?;
    Ok(())
}

fn certs(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    use rcgen::{
        BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, SanType,
    };
    let dir = std::path::Path::new(need(a, "dir"));
    std::fs::create_dir_all(dir)?;
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(DnType::CommonName, "grpc-compio interop CA");
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
    let mut leaf = CertificateParams::new(vec!["localhost".to_owned()])?;
    leaf.subject_alt_names
        .push(SanType::URI("spiffe://grpc-compio/interop".try_into()?));
    let key = KeyPair::generate()?;
    let cert = leaf.signed_by(&key, &ca)?;
    std::fs::write(dir.join("ca.pem"), ca.pem())?;
    std::fs::write(dir.join("cert.pem"), cert.pem())?;
    std::fs::write(dir.join("key.pem"), key.serialize_pem())?;
    Ok(())
}

async fn csds(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = Endpoint::from_shared(format!("http://{}", need(a, "server")))?;
    for e in grpc_compio_xds::csds::fetch_client_status(endpoint.connect_lazy()).await? {
        let ty = e.type_url.rsplit('.').next().unwrap_or(&e.type_url);
        let version = if e.version.is_empty() {
            "-"
        } else {
            &e.version
        };
        println!("{ty} {} {} {version}", e.name, e.status);
    }
    Ok(())
}

async fn stats(a: &BTreeMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = Endpoint::from_shared(format!("http://{}", need(a, "server")))?;
    let client = LoadBalancerStatsServiceClient::new(endpoint.connect_lazy());
    if a.contains_key("accumulated") {
        let r = client
            .get_client_accumulated_stats(pb::LoadBalancerAccumulatedStatsRequest {})
            .await?
            .into_inner();
        for (method, s) in r.stats_per_method {
            for (status, n) in s.result {
                println!("{method} {status} {n}");
            }
        }
        return Ok(());
    }
    let num_rpcs: i32 = need(a, "num-rpcs").parse()?;
    let timeout_sec: i32 = a.get("timeout-sec").map_or(Ok(30), |t| t.parse())?;
    let r = client
        .get_client_stats(pb::LoadBalancerStatsRequest {
            num_rpcs,
            timeout_sec,
            metadata_keys: vec![],
        })
        .await?
        .into_inner();
    for (peer, n) in r.rpcs_by_peer {
        println!("{peer} {n}");
    }
    if r.num_failures > 0 {
        println!("(failures) {}", r.num_failures);
    }
    Ok(())
}

#[compio::main]
async fn main() {
    let (command, a) = args();
    let result = match command.as_str() {
        "control-plane" => control_plane(&a).await,
        "backend" => backend(&a).await,
        "stats" => stats(&a).await,
        "csds" => csds(&a).await,
        "rls-server" => rls_server(&a).await,
        "client" => client::run(&a).await,
        "xds-server" => xds_server(&a).await,
        "certs" => certs(&a),
        other => {
            eprintln!(
                "usage: xds-interop control-plane|backend|xds-server|rls-server|stats|csds|client|certs ... (got {other:?})"
            );
            std::process::exit(2);
        }
    };
    if let Err(e) = result {
        eprintln!("xds-interop {command}: {e}");
        std::process::exit(1);
    }
}
