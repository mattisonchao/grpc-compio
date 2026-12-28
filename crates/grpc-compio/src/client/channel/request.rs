use super::*;

/// Opens another attempt of a call (a retry, a hedged attempt, or a refused
/// stream again), on a connection picked anew.
pub(super) struct Retry {
    pub(super) channel: Rc<ChannelShared>,
    pub(super) path: Box<str>,
    pub(super) wait_for_ready: bool,
    /// The call's extensions, which each attempt's pick sees too.
    pub(super) extensions: Rc<http::Extensions>,
    pub(super) filters: Option<Filters>,
    /// The call's deadline, which each attempt's `grpc-timeout` counts
    /// down to.
    pub(super) deadline: Option<Instant>,
    /// What the call's attempts share to follow redirects, when its
    /// channel follows them.
    pub(super) redirects: Option<Rc<RedirectedCall>>,
}

impl Reopen for Retry {
    fn reopen(&self, mut head: Request<()>) -> OpenFuture {
        // The filters see each attempt's headers.
        if let Some(filters) = &self.filters {
            let mut metadata = MetadataMap::from_headers(std::mem::take(head.headers_mut()));
            if let Err(status) = filters.request_headers(&mut metadata) {
                return Box::pin(async move { Err(status) });
            }
            *head.headers_mut() = metadata.into_headers();
        }
        // After an attempt that lost its server, the next tries the others
        // first.
        if let Some(call) = &self.redirects
            && let Some((lost, follow)) = call.elsewhere()
        {
            return self.reopen_elsewhere(call, lost, &*follow, head);
        }
        self.reopen_here(head)
    }
}

impl Retry {
    /// Opens the attempt with `head` on this channel, on a connection
    /// picked anew.
    pub(super) fn reopen_here(&self, mut head: Request<()>) -> OpenFuture {
        let channel = self.channel.clone();
        let path = self.path.clone();
        let wait_for_ready = self.wait_for_ready;
        let extensions = self.extensions.clone();
        let deadline = self.deadline;
        let redirects = self.redirects.clone();
        Box::pin(async move {
            let metadata = MetadataMap::from_headers(head.headers().clone());
            let info = PickInfo::new(&path, &metadata, &extensions);
            let mut chosen = channel.pick(Some(&info), wait_for_ready).await?;
            if let Some(added) = chosen.metadata.take() {
                let metadata = MetadataMap::from_headers(std::mem::take(head.headers_mut()));
                *head.headers_mut() = with_pick_metadata(metadata, added).into_headers();
            }
            let authority = extensions.get::<CallAuthority>().map(|a| &a.0);
            // `head` names the call's authority; this attempt may name the
            // one its pick gives.
            *head.uri_mut() = attempt_uri(head.uri(), authority, &chosen)?;
            send_time_left(head.headers_mut(), deadline)?;
            inject_trace(channel.propagator.as_ref(), head.headers_mut());
            let labels = std::mem::take(&mut chosen.labels);
            let (uri, headers) = match &redirects {
                Some(_) => (head.uri().clone(), head.headers().clone()),
                None => Default::default(),
            };
            let stream = chosen.transport.open(head).await?;
            let stream = Labeled::wrap(stream, labels, chosen.socket.clone());
            Ok(follow_redirects(stream, redirects.as_ref(), &uri, &headers))
        })
    }
}

/// The filters of one call, shared by the hooks that run them. Each hook
/// runs to its end before the next can start, so the cell is never
/// borrowed twice.
#[derive(Clone)]
pub(super) struct Filters(pub(super) Rc<RefCell<Vec<Box<dyn RouteFilterCall>>>>);

impl Filters {
    /// An attempt's request headers, through each filter in order.
    pub(super) fn request_headers(&self, headers: &mut MetadataMap) -> Result<(), Status> {
        for filter in self.0.borrow_mut().iter_mut() {
            filter.on_request_headers(headers)?;
        }
        Ok(())
    }

    /// The response headers, through each filter in reverse order.
    pub(super) fn response_headers(&self, headers: &mut MetadataMap) -> Result<(), Status> {
        for filter in self.0.borrow_mut().iter_mut().rev() {
            filter.on_response_headers(headers)?;
        }
        Ok(())
    }

    /// The call's end, through each filter in reverse order, once.
    pub(super) fn end(&self, status: &Status) {
        let filters = std::mem::take(&mut *self.0.borrow_mut());
        for mut filter in filters.into_iter().rev() {
            filter.on_end(status);
        }
    }
}

/// A call dropped before it ended (while it picked or opened its stream)
/// ends its filters CANCELLED once the last handle goes.
impl Drop for Filters {
    fn drop(&mut self) {
        if Rc::strong_count(&self.0) == 1 {
            self.end(&Status::cancelled("the call was dropped"));
        }
    }
}

pin_project_lite::pin_project! {
    /// Runs `work`, failing when `cancel` fires or at `deadline`: what
    /// [`bounded`] makes.
    ///
    /// A struct rather than an `async fn`: an `async fn` keeps the space of
    /// its arguments in every state, so `work` would be stored twice, and
    /// every layer of a call's opening holds one of these (#259).
    pub(super) struct Bounded<'a, W> {
        #[pin]
        work: W,
        deadline: Option<Instant>,
        cancel: Option<&'a CancellationHandle>,
        // Made only if `work` has to wait.
        timer: Option<Pin<Box<dyn Future<Output = ()>>>>,
    }
}

/// Runs `work`, failing when `cancel` fires or at `deadline`. The timer is
/// made only if `work` has to wait.
pub(super) fn bounded<'a, T, W>(
    deadline: Option<Instant>,
    cancel: Option<&'a CancellationHandle>,
    work: W,
) -> Bounded<'a, W>
where
    W: Future<Output = Result<T, Status>>,
{
    Bounded {
        work,
        deadline,
        cancel,
        timer: None,
    }
}

impl<T, W> Future for Bounded<'_, W>
where
    W: Future<Output = Result<T, Status>>,
{
    type Output = Result<T, Status>;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if let Some(cancel) = this.cancel
            && pin!(cancel.cancelled()).poll(cx).is_ready()
        {
            return Poll::Ready(Err(Status::cancelled("the call was cancelled")));
        }
        if let Poll::Ready(result) = this.work.poll(cx) {
            return Poll::Ready(result);
        }
        if let Some(deadline) = *this.deadline {
            let timer = this
                .timer
                .get_or_insert_with(|| Box::pin(rt::sleep_until(deadline)));
            if timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(deadline_exceeded()));
            }
        }
        Poll::Pending
    }
}

/// The call's deadline: from `grpc-timeout` in its metadata (written by
/// `Request::set_timeout`), or the endpoint's default, whichever is sooner;
/// and never later than the `parent` deadline it was propagated.
pub(super) fn deadline_of(
    metadata: &MetadataMap,
    default: Option<Duration>,
    parent: Option<Instant>,
) -> Option<Instant> {
    let requested = metadata
        .get("grpc-timeout")
        .and_then(|v| crate::timeout::decode_timeout(v.as_encoded_bytes()));
    let timeout = match (requested, default) {
        (Some(asked), Some(default)) => Some(asked.min(default)),
        (asked, default) => asked.or(default),
    };
    let own = timeout.map(|t| later(rt::now(), t));
    match (own, parent) {
        (Some(own), Some(parent)) => Some(own.min(parent)),
        (own, parent) => own.or(parent),
    }
}

/// Sets a stream's `grpc-timeout` to the time left until the call's
/// `deadline` as the stream opens, so the server's deadline is never later
/// than the client's: the time spent connecting, picking and on earlier
/// attempts is gone. As grpc-go and gRPC C++ send it.
///
/// A deadline that has already passed fails the call here, with
/// DEADLINE_EXCEEDED, so no stream opens for it (as gRPC C++ and grpc-go
/// fail it locally).
pub(super) fn send_time_left(
    headers: &mut HeaderMap,
    deadline: Option<Instant>,
) -> Result<(), Status> {
    let Some(deadline) = deadline else {
        return Ok(());
    };
    let left = deadline.saturating_duration_since(rt::now());
    if left.is_zero() {
        return Err(deadline_exceeded()); // coverage: unreachable (race: the deadline passes between the pick and the stream open)
    }
    if let Ok(value) = HeaderValue::try_from(crate::timeout::encode_timeout(left)) {
        headers.insert("grpc-timeout", value);
    } // coverage: unreachable (an encoded timeout is always a valid header value)
    Ok(())
}

/// The call's metadata with what its pick added: the pick's entries
/// replace the call's of the same keys.
pub(super) fn with_pick_metadata(metadata: MetadataMap, added: MetadataMap) -> MetadataMap {
    let mut headers = metadata.into_headers();
    let added = added.into_headers();
    for key in added.keys() {
        headers.remove(key);
    }
    for (key, value) in &added {
        headers.append(key.clone(), value.clone());
    }
    MetadataMap::from_headers(headers)
}

/// The request's URI and headers, for a call to `path` on `endpoint`,
/// naming `authority` if the call set one, else the endpoint's.
pub(in crate::client) fn head_of(
    endpoint: &Endpoint,
    path: &str,
    authority: Option<&Authority>,
    metadata: MetadataMap,
) -> Result<(Uri, HeaderMap), Status> {
    let mut uri = endpoint.uri().clone().into_parts();
    if let Some(authority) = authority.or_else(|| endpoint.authority_value()) {
        uri.authority = Some(authority.clone());
    } // coverage: unreachable (every endpoint has an authority)
    uri.scheme = Some(endpoint.call_scheme());
    uri.path_and_query = Some(
        PathAndQuery::from_maybe_shared(Bytes::copy_from_slice(path.as_bytes()))
            .map_err(|e| Status::internal(format!("invalid method path {path:?}: {e}")))?, // coverage: unreachable (`check_method_path` already refused an invalid method path)
    );
    let uri = Uri::from_parts(uri).map_err(|e| Status::internal(format!("invalid URI: {e}")))?;
    let mut headers = metadata.into_sanitized_headers();
    headers.insert(header::TE, HeaderValue::from_static("trailers"));
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/grpc"),
    );
    // The call's own user agent, if any, goes before the channel's.
    if let Some(ours) = endpoint.user_agent_value() {
        let agent = match headers.get(header::USER_AGENT) {
            Some(theirs) => {
                let both = [theirs.as_bytes(), b" ", ours.as_bytes()].concat();
                HeaderValue::from_bytes(&both).unwrap_or(ours)
            }
            None => ours,
        };
        headers.insert(header::USER_AGENT, agent);
    }
    Ok((uri, headers))
}

/// Writes the current span's trace context (the attempt's, which the
/// attempt's open runs in) into `headers`, with `propagator`.
pub(super) fn inject_trace(propagator: Option<&Propagator>, headers: &mut HeaderMap) {
    if let Some(propagator) = propagator {
        let mut metadata = MetadataMap::from_headers(std::mem::take(headers));
        propagator
            .0
            .inject(&tracing::Span::current(), &mut metadata);
        *headers = metadata.into_headers();
    }
}

/// The call metadata [`head_of`] made `headers` from: without the headers
/// it adds, and with the call's own user agent, `agent`, again. Reserved
/// headers it dropped stay dropped, as every head drops them.
pub(super) fn metadata_of_head(mut headers: HeaderMap, agent: Vec<HeaderValue>) -> MetadataMap {
    headers.remove(header::TE);
    headers.remove(header::CONTENT_TYPE);
    headers.remove(header::USER_AGENT);
    for value in agent {
        headers.append(header::USER_AGENT, value);
    }
    MetadataMap::from_headers(headers)
}

pub(in crate::client) fn request_head(uri: Uri, headers: HeaderMap) -> Request<()> {
    let mut head = Request::new(());
    *head.method_mut() = Method::POST;
    *head.uri_mut() = uri;
    *head.headers_mut() = headers;
    head
}
