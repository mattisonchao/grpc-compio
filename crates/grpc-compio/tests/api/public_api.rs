//! Names every public path of grpc-compio, so that moving an item (or a
//! module) without re-exporting it at its old path fails to compile here.
//! A new public item should be added here too; `just public-api-names` (part
//! of `just check` and CI) fails when one is missing.
#![allow(unused_imports)]

mod metrics;

use grpc_compio::BoxError as _;
use grpc_compio::CancellationHandle as _;
use grpc_compio::Code as _;
use grpc_compio::ConnectError as _;
use grpc_compio::ConnectivityState as _;
use grpc_compio::GrpcMethod as _;
use grpc_compio::IntoRequest as _;
use grpc_compio::IntoStreamingRequest as _;
use grpc_compio::Request as _;
use grpc_compio::Response as _;
use grpc_compio::Status as _;
use grpc_compio::TimeoutExpired as _;
#[cfg(feature = "client")]
use grpc_compio::client::Channel as _;
#[cfg(feature = "client")]
use grpc_compio::client::ClientStream as _;
#[cfg(feature = "client")]
use grpc_compio::client::Endpoint as _;
#[cfg(feature = "client")]
use grpc_compio::client::Grpc as _;
#[cfg(feature = "client")]
use grpc_compio::client::GrpcService as _;
#[cfg(feature = "client")]
use grpc_compio::client::SlotAwareChannel as _;
#[cfg(feature = "client")]
use grpc_compio::client::lb::Backend as _;
#[cfg(feature = "client")]
use grpc_compio::client::lb::PickInfo as _;
#[cfg(feature = "client")]
use grpc_compio::client::lb::Picker as _;
#[cfg(feature = "client")]
use grpc_compio::client::lb::Policy as _;
#[cfg(feature = "client")]
use grpc_compio::client::resolver::DnsResolver as _;
#[cfg(feature = "client")]
#[cfg(feature = "test-util")]
use grpc_compio::client::resolver::ManualResolver as _;
#[cfg(feature = "client")]
use grpc_compio::client::resolver::Resolver as _;
#[cfg(feature = "client")]
use grpc_compio::client::resolver::StaticResolver as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::HedgingDecision as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::HedgingPolicy as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::MAX_ATTEMPTS_LIMIT as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::MethodConfig as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::Pushback as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::RetryDecision as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::RetryPolicy as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::RetryState as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::RetryThrottler as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::RetryThrottling as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::ServiceConfig as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::ServiceConfigError as _;
use grpc_compio::codec::BufferSettings as _;
use grpc_compio::codec::Codec as _;
use grpc_compio::codec::CompressionEncoding as _;
use grpc_compio::codec::DecodeBuf as _;
use grpc_compio::codec::Decoder as _;
use grpc_compio::codec::EnabledCompressionEncodings as _;
use grpc_compio::codec::EncodeBuf as _;
use grpc_compio::codec::Encoder as _;
use grpc_compio::codec::MAX_SEND_MESSAGE_LEN as _;
use grpc_compio::codec::Outgoing as _;
use grpc_compio::codec::PREFIX_LEN as _;
#[cfg(feature = "prost")]
use grpc_compio::codec::ProstCodec as _;
#[cfg(feature = "prost")]
use grpc_compio::codec::ProstDecoder as _;
#[cfg(feature = "prost")]
use grpc_compio::codec::ProstEncoder as _;
use grpc_compio::codec::ResponseItem as _;
use grpc_compio::codec::SingleMessageCompressionOverride as _;
use grpc_compio::codec::Streaming as _;
use grpc_compio::codec::WriteOptions as _;
use grpc_compio::codec::decode_message as _;
use grpc_compio::codec::encode_message as _;
use grpc_compio::codec::message_prefix as _;
use grpc_compio::include_proto as _;
use grpc_compio::metadata::Ascii as _;
use grpc_compio::metadata::AsciiMetadataKey as _;
use grpc_compio::metadata::AsciiMetadataValue as _;
use grpc_compio::metadata::Binary as _;
use grpc_compio::metadata::BinaryMetadataKey as _;
use grpc_compio::metadata::BinaryMetadataValue as _;
use grpc_compio::metadata::Entry as _;
use grpc_compio::metadata::GRPC_CONTENT_TYPE as _;
use grpc_compio::metadata::GetAll as _;
use grpc_compio::metadata::Iter as _;
use grpc_compio::metadata::IterMut as _;
use grpc_compio::metadata::KeyAndMutValueRef as _;
use grpc_compio::metadata::KeyAndValueRef as _;
use grpc_compio::metadata::KeyRef as _;
use grpc_compio::metadata::Keys as _;
use grpc_compio::metadata::MetadataKey as _;
use grpc_compio::metadata::MetadataMap as _;
use grpc_compio::metadata::MetadataValue as _;
use grpc_compio::metadata::OccupiedEntry as _;
use grpc_compio::metadata::VacantEntry as _;
use grpc_compio::metadata::ValueDrain as _;
use grpc_compio::metadata::ValueIter as _;
use grpc_compio::metadata::ValueRef as _;
use grpc_compio::metadata::ValueRefMut as _;
use grpc_compio::metadata::Values as _;
use grpc_compio::metadata::ValuesMut as _;
use grpc_compio::metadata::errors::InvalidMetadataKey as _;
use grpc_compio::metadata::errors::InvalidMetadataValue as _;
use grpc_compio::metadata::errors::InvalidMetadataValueBytes as _;
use grpc_compio::metadata::errors::ToStrError as _;
use grpc_compio::routing::KeyRange as _;
use grpc_compio::routing::Lookup as _;
use grpc_compio::routing::Placement as _;
use grpc_compio::routing::RemoteTarget as _;
use grpc_compio::routing::Route as _;
use grpc_compio::routing::RouteKey as _;
use grpc_compio::routing::RouteRequest as _;
use grpc_compio::routing::Router as _;
use grpc_compio::routing::SlotId as _;
#[cfg(feature = "server")]
use grpc_compio::server::__internal::CallFilter as _;
#[cfg(feature = "server")]
use grpc_compio::server::Admission as _;
#[cfg(feature = "server")]
use grpc_compio::server::Call as _;
#[cfg(feature = "server")]
use grpc_compio::server::ConnectionGate as _;
#[cfg(feature = "server")]
use grpc_compio::server::Drain as _;
#[cfg(feature = "server")]
use grpc_compio::server::Grpc as _;
#[cfg(feature = "server")]
use grpc_compio::server::HandlerPanics as _;
#[cfg(feature = "server")]
use grpc_compio::server::IncomingCall as _;
#[cfg(feature = "server")]
use grpc_compio::server::IncomingConnection as _;
#[cfg(feature = "server")]
use grpc_compio::server::Listener as _;
#[cfg(feature = "server")]
use grpc_compio::server::ListenerOptions as _;
#[cfg(feature = "server")]
use grpc_compio::server::LoadShed as _;
#[cfg(feature = "server")]
use grpc_compio::server::NamedService as _;
#[cfg(all(feature = "server", feature = "client"))]
use grpc_compio::server::RemoteCalls as _;
#[cfg(feature = "server")]
use grpc_compio::server::RequestSettings as _;
#[cfg(feature = "server")]
use grpc_compio::server::Requests as _;
#[cfg(feature = "server")]
use grpc_compio::server::Responses as _;
#[cfg(feature = "server")]
use grpc_compio::server::Router as _;
#[cfg(feature = "server")]
use grpc_compio::server::Server as _;
#[cfg(feature = "server")]
use grpc_compio::server::ServerBridge as _;
#[cfg(feature = "server")]
use grpc_compio::server::Service as _;
use grpc_compio::service::CallHook as _;
use grpc_compio::service::CallInfo as _;
use grpc_compio::service::CallObserver as _;
use grpc_compio::service::CallSpan as _;
use grpc_compio::service::CallType as _;
#[cfg(feature = "client")]
use grpc_compio::service::ClientLayer as _;
#[cfg(feature = "client")]
use grpc_compio::service::ClientNext as _;
#[allow(deprecated)]
use grpc_compio::service::Intercept as _;
use grpc_compio::service::InterceptedService as _;
use grpc_compio::service::Interceptor as _;
use grpc_compio::service::InterceptorLayer as _;
#[cfg(feature = "server")]
use grpc_compio::service::Layer as _;
#[cfg(feature = "server")]
use grpc_compio::service::Layered as _;
#[cfg(feature = "server")]
use grpc_compio::service::Next as _;
use grpc_compio::service::OverloadEvent as _;
use grpc_compio::service::interceptor as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::Certificate as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::CertificateDer as _;
#[cfg(feature = "client")]
use grpc_compio::transport::Channel as _;
#[cfg(all(feature = "client", feature = "tls"))]
use grpc_compio::transport::ClientTlsConfig as _;
#[cfg(feature = "client")]
use grpc_compio::transport::Endpoint as _;
use grpc_compio::transport::Error as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::Identity as _;
#[cfg(feature = "server")]
use grpc_compio::transport::Server as _;
#[cfg(all(feature = "server", feature = "tls"))]
use grpc_compio::transport::ServerTlsConfig as _;
#[cfg(all(feature = "server", feature = "tls"))]
use grpc_compio::transport::ServerTransportSecurity as _;
#[cfg(feature = "server")]
use grpc_compio::transport::server::Router as _;

// Custom transports.
#[cfg(feature = "client")]
use grpc_compio::client::ConnectTarget as _;
#[cfg(feature = "client")]
use grpc_compio::client::Connector as _;
#[cfg(feature = "client")]
#[allow(deprecated)]
use grpc_compio::client::DialTarget as _;
#[cfg(feature = "client")]
use grpc_compio::client::TcpConnector as _;
#[cfg(feature = "server")]
use grpc_compio::server::Accepted as _;
#[cfg(feature = "server")]
use grpc_compio::server::Authenticate as _;
#[cfg(feature = "server")]
use grpc_compio::server::Bridged as _;
#[cfg(feature = "server")]
use grpc_compio::server::Cpus as _;
#[cfg(feature = "server")]
use grpc_compio::server::ExternalAcceptor as _;
#[cfg(feature = "server")]
use grpc_compio::server::FarSlots as _;
#[cfg(feature = "server")]
use grpc_compio::server::FromInterceptor as _;
#[cfg(feature = "server")]
use grpc_compio::server::HandOverError as _;
#[cfg(feature = "server")]
use grpc_compio::server::IntoMailbox as _;
#[cfg(feature = "server")]
use grpc_compio::server::IntoServer as _;
#[cfg(feature = "server")]
use grpc_compio::server::MailError as _;
#[cfg(feature = "server")]
use grpc_compio::server::MailErrorKind as _;
#[cfg(feature = "server")]
use grpc_compio::server::Mailbox as _;
#[cfg(feature = "server")]
use grpc_compio::server::MailboxRef as _;
#[cfg(feature = "server")]
use grpc_compio::server::RequestHead as _;
#[cfg(feature = "server")]
use grpc_compio::server::Slot as _;
#[cfg(feature = "server")]
use grpc_compio::server::SlotBridge as _;
#[cfg(feature = "server")]
use grpc_compio::server::SlotContext as _;
#[cfg(feature = "server")]
use grpc_compio::server::SlotHandle as _;
#[cfg(feature = "server")]
use grpc_compio::server::SlotStats as _;
#[cfg(feature = "server")]
use grpc_compio::server::Slots as _;
#[cfg(feature = "server")]
use grpc_compio::server::SlotsHandle as _;
#[cfg(feature = "server")]
use grpc_compio::server::SlotsObserver as _;
#[cfg(feature = "server")]
use grpc_compio::server::SlotsStats as _;
use grpc_compio::transport::AsyncRead as _;
use grpc_compio::transport::AsyncWrite as _;
use grpc_compio::transport::CompioIo as _;
use grpc_compio::transport::ReadBuf as _;

use grpc_compio::channelz::CallCounters as _;
use grpc_compio::channelz::CallStats as _;
use grpc_compio::channelz::ChannelInfo as _;
use grpc_compio::channelz::ChannelNode as _;
use grpc_compio::channelz::ChannelTrace as _;
use grpc_compio::channelz::Channelz as _;
use grpc_compio::channelz::DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE as _;
use grpc_compio::channelz::DEFAULT_PAGE_SIZE as _;
use grpc_compio::channelz::EntityRef as _;
use grpc_compio::channelz::Page as _;
use grpc_compio::channelz::Security as _;
use grpc_compio::channelz::ServerInfo as _;
use grpc_compio::channelz::ServerNode as _;
use grpc_compio::channelz::Severity as _;
use grpc_compio::channelz::SocketCounters as _;
use grpc_compio::channelz::SocketInfo as _;
use grpc_compio::channelz::SocketNode as _;
use grpc_compio::channelz::SocketStats as _;
use grpc_compio::channelz::TraceChild as _;
use grpc_compio::channelz::TraceEvent as _;
#[cfg(feature = "client")]
use grpc_compio::channelz::TrackedChannel as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::Attributes as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::BuildContext as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::CallCounter as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::CallTracker as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::ChildManager as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::EndpointId as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::EndpointPicker as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::EndpointState as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::FieldErrors as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::GracefulSwitch as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::LbConfig as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::LoadBalancer as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::Locality as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::NameResolver as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::Output as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::OverrideHost as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::PickArgs as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::PickResult as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::Picked as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::PickerUpdate as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::PolicyBuilder as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::PolicyWaker as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::Registry as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::ResolvedEndpoint as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::ResolverUpdate as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::Update as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::config_of as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::fixed_picker as _;
#[cfg(feature = "client")]
use grpc_compio::client::BalanceSender as _;
#[cfg(feature = "client")]
use grpc_compio::client::Balanced as _;
#[cfg(feature = "client")]
use grpc_compio::client::Change as _;
#[cfg(feature = "client")]
use grpc_compio::client::SendError as _;
#[cfg(feature = "client")]
use grpc_compio::client::lb::ConfiguredPolicy as _;
#[cfg(feature = "client")]
use grpc_compio::client::lb::LoadReport as _;
#[cfg(feature = "client")]
use grpc_compio::client::lb::SubchannelState as _;

// Used by the code grpc-compio-build generates (hidden from the docs, but
// generated code names these paths).
use grpc_compio::codegen::{
    BoxStream as _, Pin as _, Rc as _, Stream as _, box_stream as _, codec_for as _,
};

#[test]
fn every_public_path_still_resolves() {}
use grpc_compio::authz::AuthorizationPolicy as _;
use grpc_compio::authz::Cidr as _;
use grpc_compio::authz::CidrError as _;
use grpc_compio::authz::HeaderMatch as _;
use grpc_compio::authz::Permission as _;
use grpc_compio::authz::PolicyError as _;
use grpc_compio::authz::Principal as _;
use grpc_compio::authz::Rule as _;
use grpc_compio::authz::StringMatch as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::CallConfig as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::ConfigSelector as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::FilterRequest as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::FilterStart as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::ResolverBuilder as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::RouteFilter as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::RouteFilterCall as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::TargetUri as _;
#[cfg(feature = "client")]
use grpc_compio::client::Proxy as _;
#[cfg(feature = "client")]
use grpc_compio::client::ProxyError as _;
#[cfg(feature = "client")]
use grpc_compio::client::resolver::BoxResolver as _;
#[cfg(feature = "client")]
use grpc_compio::client::resolver::DEFAULT_PORT as _;
#[cfg(feature = "client")]
use grpc_compio::client::resolver::Resolution as _;
#[cfg(feature = "client")]
use grpc_compio::client::resolver::ResolverRegistry as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::RetryPolicyError as _;
use grpc_compio::credentials::AuthInfo as _;
use grpc_compio::credentials::AuthKind as _;
#[allow(deprecated)]
use grpc_compio::credentials::AuthType as _;
#[cfg(feature = "client")]
use grpc_compio::credentials::BearerToken as _;
#[cfg(feature = "client")]
use grpc_compio::credentials::CallCredentials as _;
#[cfg(feature = "client")]
use grpc_compio::credentials::ChannelCredentials as _;
#[cfg(feature = "client")]
use grpc_compio::credentials::CredentialsRequest as _;
use grpc_compio::credentials::Protection as _;
#[cfg(feature = "client")]
#[allow(deprecated)]
use grpc_compio::credentials::RequestInfo as _;
#[allow(deprecated)]
use grpc_compio::credentials::SecurityLevel as _;
#[cfg(feature = "client")]
use grpc_compio::credentials::TokenError as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::CertificateProvider as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::CertificateStore as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::KeyMaterial as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::PemFileWatcher as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::PemFileWatcherBuilder as _;
#[cfg(all(feature = "tls", feature = "client"))]
use grpc_compio::transport::SanMatchers as _;
#[cfg(all(feature = "tls", feature = "client"))]
use grpc_compio::transport::ServerNameCheck as _;
#[cfg(all(feature = "tls", feature = "client"))]
use grpc_compio::transport::SubjectAltNames as _;
#[cfg(all(feature = "tls", feature = "client"))]
use grpc_compio::transport::TransportSecurity as _;

// Audit logging, per-call credentials and compression levels, trace
// propagation, HTTP adapters, handshakers, CRLs and SPIFFE bundles.
use grpc_compio::PropagationOptions as _;
use grpc_compio::authz::AuditCondition as _;
use grpc_compio::authz::AuditContext as _;
use grpc_compio::authz::AuditLogger as _;
use grpc_compio::authz::AuditLoggerFactory as _;
use grpc_compio::authz::PolicyFileWatcher as _;
use grpc_compio::authz::StdoutAuditLogger as _;
use grpc_compio::authz::create_audit_logger as _;
use grpc_compio::authz::register_audit_logger_factory as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::CallEnd as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::EndpointLabels as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::GrpclbBalancer as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::GrpclbBalancers as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::Hostname as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::LOCALITY_LABEL as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::OwnEndpoints as _;
#[cfg(feature = "client")]
use grpc_compio::client::__internal::locality_label as _;
#[cfg(feature = "client")]
use grpc_compio::client::RetryStats as _;
#[cfg(feature = "client")]
use grpc_compio::client::TelemetryLabel as _;
#[cfg(feature = "client")]
use grpc_compio::client::service_config::FieldErrors as _;
use grpc_compio::codec::CompressionLevel as _;
#[cfg(feature = "client")]
use grpc_compio::credentials::PerCallCredentials as _;
#[cfg(feature = "server")]
use grpc_compio::server::Adapt as _;
#[cfg(feature = "server")]
use grpc_compio::server::BodyTranslator as _;
#[cfg(feature = "server")]
use grpc_compio::server::HttpAdapter as _;
#[cfg(feature = "http1")]
use grpc_compio::server::HttpBody as _;
#[cfg(feature = "http1")]
use grpc_compio::server::HttpBodyError as _;
#[cfg(feature = "http1")]
use grpc_compio::server::HttpRequestExt as _;
#[cfg(feature = "http1")]
use grpc_compio::server::HttpServer as _;
#[cfg(feature = "http1")]
use grpc_compio::server::HttpService as _;
#[cfg(feature = "server")]
use grpc_compio::server::Routes as _;
#[cfg(feature = "server")]
use grpc_compio::server::RoutesBuilder as _;
use grpc_compio::service::TracePropagator as _;
use grpc_compio::transport::BoxedIo as _;
#[cfg(feature = "client")]
use grpc_compio::transport::ClientHandshaker as _;
#[cfg(feature = "http3")]
use grpc_compio::transport::CongestionControl as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::Crl as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::CrlProvider as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::DirectoryCrlProvider as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::DirectoryCrlProviderBuilder as _;
use grpc_compio::transport::Handshaken as _;
#[cfg(feature = "server")]
use grpc_compio::transport::ServerHandshaker as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::SpiffeBundleMap as _;
#[cfg(feature = "tls")]
use grpc_compio::transport::StaticCrlProvider as _;
#[cfg(unix)]
use grpc_compio::transport::UCred as _;

// Methods whose signatures are part of the API: TLS trust roots and key logs.
#[cfg(all(feature = "tls", feature = "client"))]
mod client_tls_methods {
    use grpc_compio::transport::ClientTlsConfig;

    const _: fn(ClientTlsConfig, bool) -> ClientTlsConfig = ClientTlsConfig::default_roots;
    const _: fn(ClientTlsConfig) -> ClientTlsConfig = ClientTlsConfig::with_native_roots;
    const _: fn(ClientTlsConfig) -> ClientTlsConfig = ClientTlsConfig::with_enabled_roots;
    #[cfg(feature = "tls-webpki-roots")]
    const _: fn(ClientTlsConfig) -> ClientTlsConfig = ClientTlsConfig::with_webpki_roots;
    const _: fn(ClientTlsConfig) -> ClientTlsConfig = ClientTlsConfig::use_key_log;
    const _: fn(ClientTlsConfig, &str) -> ClientTlsConfig =
        |config, path| config.key_log_path(path);
}
#[cfg(all(feature = "tls", feature = "server"))]
mod server_tls_methods {
    use grpc_compio::transport::ServerTlsConfig;

    const _: fn(ServerTlsConfig) -> ServerTlsConfig = ServerTlsConfig::use_key_log;
    const _: fn(ServerTlsConfig, &str) -> ServerTlsConfig =
        |config, path| config.key_log_path(path);
}

/// The HTTP/2 limits, under the same names on both builders.
#[cfg(all(feature = "client", feature = "server"))]
#[test]
fn http2_limit_options_exist_on_both_builders() {
    let _ = grpc_compio::server::Server::builder()
        .max_frame_size(32 * 1024)
        .http2_max_header_list_size(16 * 1024)
        .http2_soft_max_header_list_size(8 * 1024)
        .http2_header_table_size(4096)
        .http2_encoder_header_table_size(None);
    let _ = grpc_compio::client::Endpoint::from_static("http://[::1]:50051")
        .max_frame_size(32 * 1024)
        .http2_max_header_list_size(16 * 1024)
        .http2_soft_max_header_list_size(8 * 1024)
        .http2_header_table_size(4096)
        .http2_encoder_header_table_size(None);
}
