use super::*;

impl ChannelShared {
    /// Picks a connection for `target` and opens the call's stream on it,
    /// trying once more on another if the first is going away.
    ///
    /// A failure gives back the call's `metadata` as it came when `keep`
    /// asks for it (and it wasn't lost on the way): nothing was sent.
    pub(super) async fn open(
        &self,
        target: &PickTarget<'_>,
        metadata: MetadataMap,
        deadline: Option<Instant>,
        cancel: Option<&CancellationHandle>,
        tally: &mut CallTally,
        keep: bool,
    ) -> Result<(Box<dyn CallStream>, Uri, HeaderMap, Chosen), (Status, Option<MetadataMap>)> {
        // A call that is already late wakes no idle channel.
        if deadline.is_some_and(|deadline| deadline <= rt::now()) {
            return Err((deadline_exceeded(), Some(metadata)));
        }
        let work = async {
            let info = target.info(&metadata);
            self.pick(Some(&info), target.wait_for_ready).await
        };
        let mut chosen = match bounded(deadline, cancel, work).await {
            Ok(chosen) => chosen,
            Err(status) => return Err((status, Some(metadata))),
        };
        tally.picked(&chosen.subchannel, chosen.socket.clone());
        // From here the metadata goes into the request's head. What a call
        // that may hand it back needs to take it out again: the metadata as
        // it came, if the pick changes it (rare); else its own user agent,
        // which the head's replaces.
        let (mut unchanged, mut agent) = match (keep, &chosen.metadata) {
            (false, _) => (None, Vec::new()),
            (true, Some(_)) => (Some(metadata.clone()), Vec::new()),
            (true, None) => {
                let agent = metadata.as_ref().get_all(header::USER_AGENT);
                (None, agent.iter().cloned().collect())
            }
        };
        let metadata = match chosen.metadata.take() {
            Some(added) => with_pick_metadata(metadata, added),
            None => metadata,
        };
        let authority = target.authority();
        let (uri, headers) = head_of(
            &chosen.subchannel.endpoint,
            target.path,
            authority,
            metadata,
        )
        .map_err(|status| (status, None))?; // coverage: unreachable (`head_of` fails only on a method path that `check_method_path` already refused)
        let mut failed = |status: Status, headers: HeaderMap| {
            let metadata = match unchanged.take() {
                Some(metadata) => Some(metadata),
                None => keep.then(|| metadata_of_head(headers, std::mem::take(&mut agent))),
            };
            (status, metadata)
        };
        let mut tried = false;
        loop {
            // The URI kept for later attempts is the call's; each attempt
            // may name the authority its own pick gives.
            let attempt = match attempt_uri(&uri, authority, &chosen) {
                Ok(attempt) => attempt,
                Err(status) => return Err(failed(status, headers)),
            };
            let mut head = request_head(attempt, headers.clone());
            // Whether the call may go out in HTTP/3 0-RTT early data.
            if let Some(&idempotent) = target.extensions.get::<Idempotent>() {
                head.extensions_mut().insert(idempotent);
            }
            if let Err(status) = send_time_left(head.headers_mut(), deadline) {
                return Err(failed(status, headers)); // coverage: unreachable (race: the deadline passes between the pick and the stream open)
            }
            inject_trace(self.propagator.as_ref(), head.headers_mut());
            let opened = chosen.transport.clone().open(head);
            match bounded(deadline, cancel, opened).await {
                Ok(stream) => {
                    let stream = Labeled::wrap(
                        stream,
                        std::mem::take(&mut chosen.labels),
                        chosen.socket.clone(),
                    );
                    return Ok((stream, uri, headers, chosen));
                }
                // The server is closing the connection (GOAWAY): the stream
                // never went out, so try once more on another.
                Err(status) if !tried && chosen.transport.is_ended() => {
                    tracing::debug!(%status, "the connection went away; picking again");
                    tried = true;
                    let metadata = MetadataMap::from_headers(headers.clone());
                    let info = target.info(&metadata);
                    let repick = self.pick(Some(&info), target.wait_for_ready);
                    // The first pick's call never happened: its tracker
                    // drops without an outcome.
                    chosen = match bounded(deadline, cancel, repick).await {
                        Ok(chosen) => chosen,
                        Err(status) => return Err(failed(status, headers)),
                    };
                    tally.picked(&chosen.subchannel, chosen.socket.clone());
                }
                Err(status) => {
                    // Picked, but never sent.
                    std::mem::take(&mut chosen.tracker).finish_with(CallEnd::not_sent());
                    return Err(failed(status, headers));
                }
            }
        }
    }

    /// Waits until a subchannel is ready, and picks a connection of it for
    /// `call`. Fails while every address fails, unless `wait_for_ready`.
    pub(super) async fn pick(
        &self,
        call: Option<&PickInfo<'_>>,
        wait_for_ready: bool,
    ) -> Result<Chosen, Status> {
        self.start();
        let (no_metadata, no_extensions) = (MetadataMap::new(), http::Extensions::new());
        let args = match call {
            Some(call) => PickArgs::new(call.path(), call.metadata(), call.extensions()),
            None => PickArgs::new("", &no_metadata, &no_extensions),
        };
        let custom = match (call, &self.custom) {
            (Some(call), Some(picker)) => Some(move |ready: &[Backend]| picker.pick(call, ready)),
            _ => None,
        };
        let custom = custom.as_ref().map(|f| f as &dyn Fn(&[Backend]) -> usize);
        let closes = self.closes.get();
        // gRFC A72's events, on the attempt's span: the call waited for the
        // resolver, or for a pick.
        let traced = call.is_some();
        let (mut unresolved, mut waited) = (false, false);
        loop {
            // `close` and `shutdown` end the calls waiting here.
            if let Some(ended) = self.ended_since(closes) {
                return Err(ended);
            }
            let (snapshot, version) = self.board.current();
            if !snapshot.is_resolved() {
                unresolved = true;
            } else if unresolved && traced {
                unresolved = false;
                tracing::debug!("Delayed name resolution complete");
            }
            match snapshot.pick(&args, wait_for_ready, custom) {
                Pick::Go {
                    id,
                    handle,
                    tracker,
                    metadata,
                    authority,
                    labels,
                } => {
                    let subchannel = handle.subchannel.clone();
                    let conns = loop {
                        match subchannel.pick() {
                            PickConn::Go(transport, socket) => {
                                if waited && traced {
                                    tracing::debug!("Delayed LB pick complete");
                                }
                                return Ok(Chosen {
                                    subchannel,
                                    transport,
                                    socket,
                                    id,
                                    tracker,
                                    metadata,
                                    authority,
                                    labels,
                                });
                            }
                            // The call stays with the subchannel the picker
                            // chose while it opens another connection, so
                            // the picker isn't asked twice for one call.
                            PickConn::Wait(conns) => {
                                // The board changes too when the channel
                                // closes.
                                waited = true;
                                poll_fn(|cx| {
                                    let board = self.board.poll_changed(cx, version);
                                    let mine = subchannel.conns.poll_changed(cx, conns);
                                    if board.is_ready() || mine.is_ready() {
                                        Poll::Ready(())
                                    } else {
                                        Poll::Pending
                                    }
                                })
                                .await;
                                if let Some(ended) = self.ended_since(closes) {
                                    return Err(ended);
                                }
                            }
                            PickConn::None(conns) => {
                                // Its connections went away since the
                                // snapshot.
                                subchannel.commands.push(SubCommand::Connect);
                                break conns;
                            }
                        }
                    };
                    waited = true;
                    poll_fn(|cx| {
                        let board = self.board.poll_changed(cx, version);
                        let mine = subchannel.conns.poll_changed(cx, conns);
                        if board.is_ready() || mine.is_ready() {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                }
                Pick::Queue { exit_idle, connect } => {
                    waited = true;
                    if exit_idle {
                        self.commands.push(Command::ExitIdle);
                    }
                    if let Some(id) = connect {
                        self.commands.push(Command::Connect(id));
                    }
                    self.board.changed(version).await;
                }
                Pick::Fail(status) => return Err(status),
            }
        }
    }
}

/// What a call's pick needs besides its metadata.
pub(super) struct PickTarget<'a> {
    pub(super) path: &'a str,
    pub(super) extensions: &'a http::Extensions,
    pub(super) wait_for_ready: bool,
}

impl PickTarget<'_> {
    /// The authority the call set for itself, if any.
    pub(super) fn authority(&self) -> Option<&Authority> {
        self.extensions.get::<CallAuthority>().map(|a| &a.0)
    }

    pub(super) fn info<'a>(&'a self, metadata: &'a MetadataMap) -> PickInfo<'a> {
        PickInfo::new(self.path, metadata, self.extensions)
    }
}

/// The URI of one attempt of a call whose URI is `uri`, on the connection
/// `chosen` picked, after checking the attempt's authority against it. The
/// call's own `authority` wins; else the pick's, if it gave one (xDS
/// authority rewriting, gRFC A81); else `uri`'s, the channel's.
pub(super) fn attempt_uri(
    uri: &Uri,
    authority: Option<&Authority>,
    chosen: &Chosen,
) -> Result<Uri, Status> {
    let endpoint = &chosen.subchannel.endpoint;
    check_call_authority(endpoint, &*chosen.transport, authority)?;
    let (None, Some(picked)) = (authority, &chosen.authority) else {
        return Ok(uri.clone());
    };
    check_picked_authority(endpoint, &*chosen.transport, picked)?;
    let mut parts = uri.clone().into_parts();
    parts.authority = Some(picked.clone());
    Uri::from_parts(parts).map_err(|e| Status::internal(format!("invalid URI: {e}")))
}

/// Over TLS, an attempt may name the authority its pick gave only if the
/// server's certificate is valid for its host too (gRFC A81's secure naming
/// check). TLS that checks the server by its own `server_name_check` (xDS's
/// SAN matchers) checks no host names, so it allows any.
pub(super) fn check_picked_authority(
    endpoint: &Endpoint,
    transport: &dyn ClientTransport,
    authority: &Authority,
) -> Result<(), Status> {
    #[cfg(feature = "tls")]
    if let Some(tls) = endpoint.tls()
        && tls.checks_host_names()
        && !tls.allows_host(authority.host(), transport.peer().certs.as_ref())
    {
        return Err(Status::unauthenticated(format!(
            "the authority {authority} the load balancer chose is not one the server's \
             certificate is valid for"
        )));
    }
    #[cfg(not(feature = "tls"))]
    let _ = (endpoint, transport, authority);
    Ok(())
}

/// Over TLS, a call that names its own `authority` may go on `transport`
/// only if the server's certificate is valid for its host too (or the host
/// is the name the connection checked), as gRPC C++ checks a call's host:
/// otherwise the call fails before it is sent.
pub(super) fn check_call_authority(
    endpoint: &Endpoint,
    transport: &dyn ClientTransport,
    authority: Option<&Authority>,
) -> Result<(), Status> {
    #[cfg(feature = "tls")]
    if let (Some(authority), Some(tls)) = (authority, endpoint.tls()) {
        let peer = transport.peer();
        if !tls.allows_host(authority.host(), peer.certs.as_ref()) {
            return Err(Status::unauthenticated(format!(
                "the call's authority {authority} is not one the server's certificate is valid for"
            )));
        }
    }
    #[cfg(not(feature = "tls"))]
    let _ = (endpoint, transport, authority);
    Ok(())
}
