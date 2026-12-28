use super::*;

/// The client's certificates of a TLS connection: never any without TLS.
#[cfg(feature = "tls")]
pub(in crate::server) type PeerCerts = crate::transport::tls::PeerCerts;
#[cfg(not(feature = "tls"))]
pub(in crate::server) type PeerCerts = std::convert::Infallible;

/// Checks the head of a request that arrived on `stream` (over any
/// transport) and adds what the connection knows to it. Gives back the
/// head, the stream, the response's content type and the call's deadline;
/// `None` when the request was refused, its answer sent or on its way.
pub(in crate::server) fn prepare<S: ServerStream>(
    mut head: http::request::Parts,
    mut stream: S,
    malformed: Malformed,
    info: ConnectInfo,
    peer_certs: Option<&PeerCerts>,
    extensions: Option<&http::Extensions>,
    config: &Config,
) -> Option<(http::request::Parts, S, HeaderValue, Option<Instant>)> {
    let start = match head::check(&head) {
        Ok(start) => start,
        Err(refusal) => {
            let mut no_metadata = HeaderMap::new();
            let answer = trailers_only(
                refusal.http_status,
                refusal.content_type,
                &mut no_metadata,
                &refusal.status,
            );
            // Only HTTP/2 pauses, and a deadline that passed before the
            // call started is no fault of the request's form: answered at
            // once, as in C++.
            if refusal.http_status == StatusCode::OK || malformed == Malformed::AtOnce {
                let _ = stream.send_headers(answer, true);
            } else {
                tarpit(stream, answer);
            }
            return None;
        }
    };
    // HTTP/2 and HTTP/3 refuse a head over the hard limit themselves;
    // between the limits, some are refused here.
    let size = header_limits::request_size(&head);
    if let Err(status) = config
        .header_limits
        .check_received(size, "request metadata")
    {
        tracing::debug!(size, %status, "refused a call for its metadata");
        let mut no_metadata = HeaderMap::new();
        let answer = trailers_only(
            StatusCode::OK,
            start.content_type,
            &mut no_metadata,
            &status,
        );
        let _ = stream.send_headers(answer, true);
        return None;
    }
    // Added before the observer starts, so it sees them as well. The
    // deadline and the observed duration both count from `arrived`.
    let arrived = rt::now();
    // The server's cap applies whether or not the client set a timeout.
    let timeout = [start.timeout, config.timeout].into_iter().flatten().min();
    let deadline = timeout.map(|t| later(arrived, t));
    let authority = received_authority(&head);
    head.extensions.insert(info);
    head.extensions.insert(CallArrived {
        at: arrived,
        deadline,
        authority,
        handed_off: false,
    });
    if let Some(level) = config.default_compression_level {
        head.extensions
            .insert(crate::codec::compression::DefaultCompressionLevel(level));
    }
    if let Some(extensions) = extensions {
        head.extensions.extend(extensions.clone());
    }
    #[cfg(feature = "tls")]
    if let Some(certs) = peer_certs {
        head.extensions
            .insert(crate::request::PeerCertificates(certs.clone()));
    }
    #[cfg(not(feature = "tls"))]
    let _ = peer_certs;
    Some((head, stream, start.content_type, deadline))
}

/// How a transport answers a request whose head is malformed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::server) enum Malformed {
    /// At once: HTTP/3 and HTTP/1.1.
    AtOnce,
    /// After a pause ([`tarpit`]): HTTP/2, as gRPC C++'s chttp2 does. C++
    /// has no tarpit on its other transports.
    Tarpit,
}

/// The shortest and longest pause before a malformed request is answered:
/// gRPC C++'s defaults (`grpc.http.tarpit_min_duration_ms` and
/// `grpc.http.tarpit_max_duration_ms`).
pub(super) const TARPIT_MIN: Duration = Duration::from_millis(100);
pub(super) const TARPIT_MAX: Duration = Duration::from_millis(1000);

/// Answers a malformed request after a pause, as gRPC C++ does (its
/// "tarpit"): it slows down a client that probes the server with bad
/// requests, and leaves the stream to HTTP/2 meanwhile, so that a frame the
/// client sends next on it still gets the stream error RFC 9113 requires
/// (a pseudo-header in trailers, a wrong content-length, HEADERS after
/// RST_STREAM) rather than the refusal.
pub(super) fn tarpit<S: ServerStream>(mut stream: S, answer: http::Response<()>) {
    let pause = tarpit_pause(rt::random_u64());
    rt::spawn(async move {
        rt::sleep(pause).await;
        // A stream the client reset meanwhile takes no answer.
        let _ = stream.send_headers(answer, true);
    })
    .detach();
}

/// A pause in [`TARPIT_MIN`, `TARPIT_MAX`], log-uniform over the range as
/// in gRPC C++, from a random draw.
pub(super) fn tarpit_pause(draw: u64) -> Duration {
    let (min, max) = (TARPIT_MIN.as_secs_f64(), TARPIT_MAX.as_secs_f64());
    let unit = (draw >> 11) as f64 / (1u64 << 53) as f64;
    let pause = (min.ln() + unit * (max.ln() - min.ln())).exp();
    Duration::from_secs_f64(pause.clamp(min, max))
}
