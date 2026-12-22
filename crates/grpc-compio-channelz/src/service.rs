//! The channelz service: answers from a [`Channelz`] registry.

use std::net::SocketAddr;
use std::time::SystemTime;

use grpc_compio::ConnectivityState;
use grpc_compio::channelz::{
    CallStats, ChannelInfo, ChannelTrace, Channelz, EntityRef, Security, ServerInfo, Severity,
    SocketInfo, TraceChild,
};
use grpc_compio::{Request, Response, Status};

use crate::pb;
use crate::pb::channelz_server::Channelz as ChannelzApi;
use crate::pb::channelz_server::ChannelzServer;

/// Serves `grpc.channelz.v1.Channelz` from a [`Channelz`] registry. Turn it
/// into a [`ChannelzServer`] with [`into_server`](Self::into_server) on each
/// slot that serves it; every slot answers for the whole registry.
#[derive(Debug, Clone)]
pub struct ChannelzService {
    channelz: Channelz,
}

impl ChannelzService {
    /// Serves what `channelz` knows.
    pub fn new(channelz: Channelz) -> Self {
        ChannelzService { channelz }
    }

    /// Wraps this service in the generated [`ChannelzServer`], ready for
    /// `Server::add_service`.
    pub fn into_server(self) -> ChannelzServer<Self> {
        ChannelzServer::new(self)
    }
}

/// A start id from a request: negative means from the start.
fn start_id(id: i64) -> u64 {
    u64::try_from(id).unwrap_or(0)
}

/// A page size from a request: 0 lets the service choose; negative is an
/// error.
fn page_size(max: i64) -> Result<usize, Status> {
    usize::try_from(max).map_err(|_| Status::invalid_argument("max_results must not be negative"))
}

fn not_found(what: &str, id: i64) -> Status {
    Status::not_found(format!("no {what} with id {id}"))
}

impl ChannelzApi for ChannelzService {
    async fn get_top_channels(
        &self,
        request: Request<pb::GetTopChannelsRequest>,
    ) -> Result<Response<pb::GetTopChannelsResponse>, Status> {
        let request = request.into_inner();
        let max = page_size(request.max_results)?;
        let page = self
            .channelz
            .top_channels(start_id(request.start_channel_id), max)
            .await;
        Ok(Response::new(pb::GetTopChannelsResponse {
            channel: page.items.into_iter().map(channel).collect(),
            end: page.end,
        }))
    }

    async fn get_servers(
        &self,
        request: Request<pb::GetServersRequest>,
    ) -> Result<Response<pb::GetServersResponse>, Status> {
        let request = request.into_inner();
        let max = page_size(request.max_results)?;
        let page = self
            .channelz
            .servers(start_id(request.start_server_id), max)
            .await;
        Ok(Response::new(pb::GetServersResponse {
            server: page.items.into_iter().map(server).collect(),
            end: page.end,
        }))
    }

    async fn get_server(
        &self,
        request: Request<pb::GetServerRequest>,
    ) -> Result<Response<pb::GetServerResponse>, Status> {
        let id = request.get_ref().server_id;
        let found = match u64::try_from(id) {
            Ok(id) => self.channelz.server_info(id).await,
            Err(_) => None,
        };
        let found = found.ok_or_else(|| not_found("server", id))?;
        Ok(Response::new(pb::GetServerResponse {
            server: Some(server(found)),
        }))
    }

    async fn get_server_sockets(
        &self,
        request: Request<pb::GetServerSocketsRequest>,
    ) -> Result<Response<pb::GetServerSocketsResponse>, Status> {
        let request = request.into_inner();
        let max = page_size(request.max_results)?;
        let page = u64::try_from(request.server_id)
            .ok()
            .and_then(|id| {
                self.channelz
                    .server_sockets(id, start_id(request.start_socket_id), max)
            })
            .ok_or_else(|| not_found("server", request.server_id))?;
        Ok(Response::new(pb::GetServerSocketsResponse {
            socket_ref: page.items.into_iter().map(socket_ref).collect(),
            end: page.end,
        }))
    }

    async fn get_channel(
        &self,
        request: Request<pb::GetChannelRequest>,
    ) -> Result<Response<pb::GetChannelResponse>, Status> {
        let id = request.get_ref().channel_id;
        let found = match u64::try_from(id) {
            Ok(id) => self.channelz.channel_info(id).await,
            Err(_) => None,
        };
        let found = found.ok_or_else(|| not_found("channel", id))?;
        Ok(Response::new(pb::GetChannelResponse {
            channel: Some(channel(found)),
        }))
    }

    async fn get_subchannel(
        &self,
        request: Request<pb::GetSubchannelRequest>,
    ) -> Result<Response<pb::GetSubchannelResponse>, Status> {
        let id = request.get_ref().subchannel_id;
        let found = match u64::try_from(id) {
            Ok(id) => self.channelz.subchannel_info(id).await,
            Err(_) => None,
        };
        let found = found.ok_or_else(|| not_found("subchannel", id))?;
        Ok(Response::new(pb::GetSubchannelResponse {
            subchannel: Some(subchannel(found)),
        }))
    }

    async fn get_socket(
        &self,
        request: Request<pb::GetSocketRequest>,
    ) -> Result<Response<pb::GetSocketResponse>, Status> {
        let id = request.get_ref().socket_id;
        let found = match u64::try_from(id) {
            Ok(id) => self.channelz.socket_info(id).await,
            Err(_) => None,
        };
        let found = found.ok_or_else(|| not_found("socket", id))?;
        Ok(Response::new(pb::GetSocketResponse {
            socket: Some(socket(found)),
        }))
    }
}

/// An id on the wire. Ids count up from 1 and never get near `i64::MAX`.
fn wire_id(id: u64) -> i64 {
    i64::try_from(id).unwrap_or(i64::MAX)
}

fn count(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn timestamp(at: Option<SystemTime>) -> Option<prost_types::Timestamp> {
    at.map(prost_types::Timestamp::from)
}

fn channel_ref(entity: EntityRef) -> pb::ChannelRef {
    pb::ChannelRef {
        channel_id: wire_id(entity.id),
        name: entity.name,
    }
}

fn subchannel_ref(entity: EntityRef) -> pb::SubchannelRef {
    pb::SubchannelRef {
        subchannel_id: wire_id(entity.id),
        name: entity.name,
    }
}

fn socket_ref(entity: EntityRef) -> pb::SocketRef {
    pb::SocketRef {
        socket_id: wire_id(entity.id),
        name: entity.name,
    }
}

fn state(state: ConnectivityState) -> pb::ChannelConnectivityState {
    use pb::channel_connectivity_state::State;
    let state = match state {
        ConnectivityState::Idle => State::Idle,
        ConnectivityState::Connecting => State::Connecting,
        ConnectivityState::Ready => State::Ready,
        ConnectivityState::TransientFailure => State::TransientFailure,
        ConnectivityState::Shutdown => State::Shutdown,
        _ => State::Unknown, // coverage: unreachable (no other variant; non_exhaustive)
    };
    pb::ChannelConnectivityState {
        state: state.into(),
    }
}

fn channel_data(info: &ChannelInfo) -> pb::ChannelData {
    let calls: &CallStats = &info.calls;
    pb::ChannelData {
        state: Some(state(info.state)),
        target: info.target.clone(),
        calls_started: count(calls.started),
        calls_succeeded: count(calls.succeeded),
        calls_failed: count(calls.failed),
        last_call_started_timestamp: timestamp(calls.last_started),
        trace: Some(trace(&info.trace)),
        ..Default::default()
    }
}

fn channel(info: ChannelInfo) -> pb::Channel {
    pb::Channel {
        data: Some(channel_data(&info)),
        r#ref: Some(channel_ref(info.id)),
        channel_ref: info.channels.into_iter().map(channel_ref).collect(),
        subchannel_ref: info.subchannels.into_iter().map(subchannel_ref).collect(),
        socket_ref: info.sockets.into_iter().map(socket_ref).collect(),
    }
}

fn subchannel(info: ChannelInfo) -> pb::Subchannel {
    pb::Subchannel {
        data: Some(channel_data(&info)),
        r#ref: Some(subchannel_ref(info.id)),
        channel_ref: info.channels.into_iter().map(channel_ref).collect(),
        subchannel_ref: info.subchannels.into_iter().map(subchannel_ref).collect(),
        socket_ref: info.sockets.into_iter().map(socket_ref).collect(),
    }
}

fn server(info: ServerInfo) -> pb::Server {
    pb::Server {
        r#ref: Some(pb::ServerRef {
            server_id: wire_id(info.id.id),
            name: info.id.name,
        }),
        data: Some(pb::ServerData {
            calls_started: count(info.calls.started),
            calls_succeeded: count(info.calls.succeeded),
            calls_failed: count(info.calls.failed),
            last_call_started_timestamp: timestamp(info.calls.last_started),
            trace: Some(trace(&info.trace)),
        }),
        listen_socket: info.listen_sockets.into_iter().map(socket_ref).collect(),
    }
}

fn address(addr: SocketAddr) -> pb::Address {
    let ip_address = match addr.ip() {
        std::net::IpAddr::V4(ip) => ip.octets().to_vec(),
        std::net::IpAddr::V6(ip) => ip.octets().to_vec(),
    };
    pb::Address {
        address: Some(pb::address::Address::TcpipAddress(
            pb::address::TcpIpAddress {
                ip_address,
                port: i32::from(addr.port()),
            },
        )),
    }
}

fn socket(info: SocketInfo) -> pb::Socket {
    let stats = info.stats;
    pb::Socket {
        r#ref: Some(socket_ref(info.id)),
        data: Some(pb::SocketData {
            streams_started: count(stats.streams_started),
            streams_succeeded: count(stats.streams_succeeded),
            streams_failed: count(stats.streams_failed),
            messages_sent: count(stats.messages_sent),
            messages_received: count(stats.messages_received),
            keep_alives_sent: count(stats.keepalives_sent),
            last_local_stream_created_timestamp: timestamp(stats.last_local_stream_created),
            last_remote_stream_created_timestamp: timestamp(stats.last_remote_stream_created),
            last_message_sent_timestamp: timestamp(stats.last_message_sent),
            last_message_received_timestamp: timestamp(stats.last_message_received),
            peer_max_concurrent_streams: stats.peer_max_concurrent_streams.unwrap_or(0),
            received_goaway_error: stats.received_goaway,
            ..Default::default()
        }),
        local: info.local.map(address),
        remote: info.remote.map(address),
        security: info.security.map(security),
        remote_name: String::new(),
    }
}

fn trace(trace: &ChannelTrace) -> pb::ChannelTrace {
    use pb::channel_trace_event::{ChildRef, Severity as Wire};
    pb::ChannelTrace {
        num_events_logged: count(trace.events_logged),
        creation_timestamp: timestamp(Some(trace.created)),
        events: trace
            .events
            .iter()
            .map(|event| pb::ChannelTraceEvent {
                description: event.description.clone(),
                severity: match event.severity {
                    Severity::Info => Wire::CtInfo,
                    Severity::Warning => Wire::CtWarning,
                    Severity::Error => Wire::CtError,
                    _ => Wire::CtUnknown, // coverage: unreachable (no other variant; non_exhaustive)
                }
                .into(),
                timestamp: timestamp(Some(event.at)),
                child_ref: event.child.clone().and_then(|child| match child {
                    TraceChild::Channel(child) => Some(ChildRef::ChannelRef(channel_ref(child))),
                    TraceChild::Subchannel(child) => {
                        Some(ChildRef::SubchannelRef(subchannel_ref(child)))
                    }
                    _ => None, // coverage: unreachable (no other variant; non_exhaustive)
                }),
            })
            .collect(),
    }
}

fn security(security: Security) -> pb::Security {
    use pb::security::{Model, Tls, tls::CipherSuite};
    pb::Security {
        model: Some(Model::Tls(Tls {
            cipher_suite: Some(CipherSuite::StandardName(security.cipher_suite)),
            local_certificate: security.local_certificate.unwrap_or_default(),
            remote_certificate: security.remote_certificate.unwrap_or_default(),
        })),
    }
}
