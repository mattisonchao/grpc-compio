//! Binding one address for every slot at once, once every slot
//! has made its servers: port 0 picks one port for all, and the UDP sockets join
//! their reuseport group in slot order, which HTTP/3 steering needs.

use std::net::SocketAddr;

use super::sockets;
#[cfg(feature = "http3")]
use super::votes::SteeringVotes;
use crate::server::listen_defaults;
use crate::server::listen_defaults::ListenSettings;
use crate::transport::Error;

/// What a server listens on: the same for the servers of one address on
/// every slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::server) struct Shape {
    pub(in crate::server) addr: SocketAddr,
    pub(in crate::server) tcp: bool,
    pub(in crate::server) udp: bool,
    /// The backlog and IP versions of its sockets.
    pub(in crate::server) settings: ListenSettings,
}

/// One slot's sockets of an address.
#[derive(Debug)]
pub(in crate::server) struct Sockets {
    pub(in crate::server) tcp: Option<std::net::TcpListener>,
    #[cfg_attr(not(feature = "http3"), allow(dead_code))]
    pub(in crate::server) udp: Option<Udp>,
}

/// A slot's UDP socket, and the steering votes of its group.
#[cfg(feature = "http3")]
pub(in crate::server) type Udp = (std::net::UdpSocket, std::sync::Arc<SteeringVotes>);

/// No HTTP/3 without the feature.
#[cfg(not(feature = "http3"))]
pub(in crate::server) type Udp = std::convert::Infallible;

/// Every address, bound for every slot.
pub(super) struct Bound {
    /// By server.
    pub(super) addrs: Vec<Option<SocketAddr>>,
    /// By slot, then by server.
    pub(super) per_slot: Vec<Vec<Option<Sockets>>>,
}

/// Fails if another socket holds a port the servers' `shapes` ask for
/// (port 0 finds a port no socket holds by itself), once the port has had
/// [`listen_defaults::HELD_PORT_WAIT`] to come free. Before [`bind_all`].
pub(super) async fn wait_unheld(shapes: &[Option<Shape>]) -> Result<(), Error> {
    let asked = shapes
        .iter()
        .flatten()
        .filter(|shape| shape.addr.port() != 0);
    for shape in asked {
        let addr = shape.addr;
        sockets::wait_unheld(*shape, listen_defaults::HELD_PORT_WAIT)
            .await
            .map_err(|source| Error::Bind { addr, source })?;
    }
    Ok(())
}

/// Binds the servers' `shapes` (`None`: nothing to bind) for `count` slots.
pub(super) fn bind_all(shapes: &[Option<Shape>], count: usize) -> Result<Bound, Error> {
    let mut addrs = Vec::with_capacity(shapes.len());
    let mut per_slot: Vec<Vec<Option<Sockets>>> = (0..count).map(|_| Vec::new()).collect();
    for shape in shapes {
        let Some(shape) = shape else {
            addrs.push(None);
            for sockets in &mut per_slot {
                sockets.push(None);
            }
            continue;
        };
        let (addr, bound) = bind(*shape, count)?;
        addrs.push(Some(addr));
        for (sockets, bound) in per_slot.iter_mut().zip(bound) {
            sockets.push(Some(bound));
        }
    }
    Ok(Bound { addrs, per_slot })
}

/// Binds `shape` for `count` slots: the bound address, and each slot's
/// sockets in slot order.
fn bind(shape: Shape, count: usize) -> Result<(SocketAddr, Vec<Sockets>), Error> {
    #[cfg(feature = "http3")]
    if shape.udp {
        return bind_with_udp(shape, count);
    }
    let addr = shape.addr;
    let tcp = sockets::reuse_port_sockets(addr, count, shape.settings)
        .map_err(|source| Error::Bind { addr, source })?;
    let local = tcp[0].local_addr()?;
    let sockets = tcp
        .into_iter()
        .map(|tcp| Sockets {
            tcp: Some(tcp),
            udp: None,
        })
        .collect();
    Ok((local, sockets))
}

#[cfg(feature = "http3")]
fn bind_with_udp(shape: Shape, count: usize) -> Result<(SocketAddr, Vec<Sockets>), Error> {
    use crate::transport::http3::reuseport;

    let at = |addr: SocketAddr| move |source| Error::Bind { addr, source };
    let settings = shape.settings;
    let mut local = shape.addr;
    let mut tcp = Vec::new();
    if shape.tcp {
        let first = sockets::first_socket_with_http3(local, settings).map_err(at(local))?;
        local = first.local_addr()?;
        tcp.push(Some(first));
        for _ in 1..count {
            let socket = sockets::reuse_port_socket(local, settings).map_err(at(local))?;
            tcp.push(Some(socket));
        }
    } else {
        tcp.resize_with(count, || None);
    }
    // In slot order: a socket's place in its group is its slot.
    let udp = reuseport::bind(local, count, settings.only_v6).map_err(at(local))?;
    local = udp[0].local_addr()?;
    let votes = std::sync::Arc::new(SteeringVotes::new(count, udp[0].try_clone()?));
    let sockets = tcp
        .into_iter()
        .zip(udp)
        .map(|(tcp, udp)| Sockets {
            tcp,
            udp: Some((udp, votes.clone())),
        })
        .collect();
    Ok((local, sockets))
}

/// What a server listens on, for messages.
pub(super) fn serves(shape: &Option<Shape>) -> String {
    let Some(shape) = shape else {
        return "a listener of its own".to_owned();
    };
    let mut serves = match (shape.tcp, shape.udp) {
        (true, false) => shape.addr.to_string(),
        (true, true) => format!("{} with HTTP/3", shape.addr),
        _ => format!("{} with HTTP/3 only", shape.addr),
    };
    if let Some(backlog) = shape.settings.backlog {
        serves.push_str(&format!(", backlog {backlog}"));
    }
    if shape.settings.only_v6 {
        serves.push_str(", IPv6 only");
    }
    serves
}

/// Fails if two servers of a slot want one port.
pub(super) fn check_ports(shapes: &[Option<Shape>]) -> Result<(), Error> {
    let ports: Vec<u16> = shapes
        .iter()
        .flatten()
        .map(|shape| shape.addr.port())
        .filter(|&port| port != 0)
        .collect();
    let twice = ports
        .iter()
        .enumerate()
        .find(|(at, port)| ports[..*at].contains(port));
    match twice {
        Some((_, port)) => Err(Error::Config(format!(
            "two servers listen on port {port}; give each add_server its own"
        ))),
        None => Ok(()),
    }
}
