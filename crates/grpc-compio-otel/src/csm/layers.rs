//! The layers that send a workload's metadata to its peers.

use std::cell::Cell;

use grpc_compio::client::ClientStream;
use grpc_compio::metadata::{AsciiMetadataValue, MetadataMap};
use grpc_compio::server::Call;
use grpc_compio::service::{CallHook, ClientLayer, ClientNext, Layer, Next};
use grpc_compio::{Request, Status};

use super::peer::{HEADER, is_peer_metadata};

/// The header value, ready to insert.
fn header_value(header: &str) -> AsciiMetadataValue {
    AsciiMetadataValue::try_from(header).expect("base64 is a valid header value")
}

/// Sends this workload's metadata on each call of a channel to a CSM
/// target: a [`ClientLayer`] from
/// [`CsmPlugin::client_layer`](super::CsmPlugin::client_layer). On a
/// channel to another target, it does nothing.
#[derive(Debug, Clone)]
pub struct CsmClientLayer {
    header: Option<AsciiMetadataValue>,
}

impl CsmClientLayer {
    pub(crate) fn new(header: Option<String>) -> Self {
        CsmClientLayer {
            header: header.as_deref().map(header_value),
        }
    }
}

impl ClientLayer for CsmClientLayer {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        if let Some(header) = &self.header {
            request.metadata_mut().insert(HEADER, header.clone());
        }
        next.run(path, request).await
    }
}

/// Sends this workload's metadata with each response of a server: a
/// [`Layer`] from [`CsmPlugin::server_layer`](super::CsmPlugin::server_layer).
/// It goes on the response headers, or on the trailers of a response that
/// is only a status, and only to a client that sent its own metadata (as
/// gRPC C++ does): other clients aren't in the mesh.
#[derive(Debug, Clone)]
pub struct CsmServerLayer {
    header: AsciiMetadataValue,
}

impl CsmServerLayer {
    pub(crate) fn new(header: String) -> Self {
        CsmServerLayer {
            header: header_value(&header),
        }
    }
}

impl Layer for CsmServerLayer {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        let from_peer = call.headers().get(HEADER).map(|v| v.as_bytes());
        if is_peer_metadata(from_peer) {
            call.hook(SendMetadata {
                header: self.header.clone(),
                sent: Cell::new(false),
            });
        }
        next.run(call).await
    }
}

/// Puts the header on the response headers, or else on the status.
struct SendMetadata {
    header: AsciiMetadataValue,
    sent: Cell<bool>,
}

impl CallHook for SendMetadata {
    fn on_response_headers(&self, metadata: &mut MetadataMap) {
        metadata.insert(HEADER, self.header.clone());
        self.sent.set(true);
    }

    fn on_end(&self, status: &mut Status) {
        if !self.sent.get() {
            status.metadata_mut().insert(HEADER, self.header.clone());
        }
    }
}
