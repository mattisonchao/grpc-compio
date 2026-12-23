use super::*;

impl ChannelShared {
    /// [`call_or_hand_back`](Self::call_or_hand_back)'s work: everything up
    /// to the call's open stream.
    pub(super) async fn open_call(
        self: &Rc<Self>,
        path: &str,
        mut request: GrpcRequest<()>,
        max_response_size: usize,
        hand_back: HandBack,
        credentials: Option<&Binding>,
    ) -> Result<ClientStream, Unsent> {
        let keep = hand_back == HandBack::Yes;
        if self.shut.get() {
            return Err(Unsent::new(shut_down(), keep.then_some(request)));
        }
        let active = self.activity.call_started();
        let authority = request.authority().cloned();
        let propagated = request.propagated().cloned();
        // A child of a server call is cancelled with it; one whose parent
        // already was never starts (as gRPC C++).
        if let Some(parent) = propagated.as_ref().and_then(|p| p.call.as_ref())
            && !parent.adopt(&request.cancellation_handle())
        {
            let cancelled = Status::cancelled("the parent call was cancelled");
            return Err(Unsent::new(cancelled, None));
        }
        let cancel = request.remove_cancellation_handle();
        let parent_deadline = propagated.and_then(|p| p.deadline);
        let asked_to_wait = request.wait_for_ready();
        let (mut metadata, mut extensions, ()) = request.into_parts();
        // The request as it came, to hand back: its parts, with its
        // cancellation handle again.
        let back = |status: Status, parts: Option<(MetadataMap, http::Extensions)>| {
            let request = parts.filter(|_| keep).map(|(metadata, mut extensions)| {
                if let Some(cancel) = &cancel {
                    extensions.insert(cancel.clone());
                }
                GrpcRequest::from_parts(metadata, extensions, ())
            });
            Unsent::new(status, request)
        };
        // A call made before the resolver's first result waits for it, so
        // that the resolver's config selector (xDS routes) configures it
        // (gRFC A31).
        if !matches!(*self.source, Source::List(_)) && !self.board.current().0.is_resolved() {
            self.start();
            // Waking the channel starts its resolver.
            self.commands.push(Command::ExitIdle);
            let deadline = deadline_of(&metadata, self.default_timeout, parent_deadline);
            let closes = self.closes.get();
            let resolved = async {
                loop {
                    // `close` and `shutdown` end the calls waiting here.
                    if let Some(ended) = self.ended_since(closes) {
                        return Err(ended);
                    }
                    let (snapshot, version) = self.board.current();
                    if snapshot.is_resolved() {
                        return Ok(());
                    }
                    self.board.changed(version).await;
                }
            };
            if let Err(status) = bounded(deadline, cancel.as_ref(), resolved).await {
                return Err(back(status, Some((metadata, extensions))));
            }
        }
        let selector = self.config_selector();
        let config = match selector.select(path, &metadata) {
            Ok(config) => config,
            Err(status) => return Err(back(status, Some((metadata, extensions)))),
        };
        // Started first, so the channel is in channelz to count this call.
        self.start();
        let mut tally = CallTally::start(self.channelz.borrow().as_deref());
        // The earliest of the call's own timeout, the endpoint's and the
        // config's wins.
        let default_timeout = match (self.default_timeout, config.timeout) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let deadline = deadline_of(&metadata, default_timeout, parent_deadline);
        // A connection steered to one slot never waits for ready, whatever
        // the call or its config ask: its caller sends the call on the
        // ordinary connection instead.
        let steered = self
            .source
            .defaults()
            .is_some_and(|e| e.steering().is_some());
        // Nor does a call a slot-aware channel would send elsewhere.
        let fail_fast = steered || extensions.get::<NoWaitForReady>().is_some();
        let wait_for_ready = !fail_fast && (asked_to_wait || config.wait_for_ready == Some(true));
        let max_response = config
            .max_response_message_bytes
            .map_or(max_response_size, |max| max.min(max_response_size));
        // What the config adds to the request (extensions for the picker,
        // filters that change its metadata) can't be taken out again: a
        // call that hands its request back keeps a copy first, but only
        // then, which a plain endpoint's config never does.
        let changes = !config.extensions.is_empty()
            || config.request_hash.is_some()
            || !config.filters.is_empty();
        let mut original = (keep && changes).then(|| (metadata.clone(), extensions.clone()));
        // What the config gives the picker joins the request's own
        // extensions, where pickers read it.
        extensions.extend(config.extensions.clone());
        if let Some(hash) = config.request_hash {
            extensions.insert(RequestHash(hash));
        }
        let policy = match (&config.retry_policy, &config.hedging_policy) {
            (Some(retry), _) => AttemptPolicy::Retry(retry.clone()),
            (None, Some(hedging)) => AttemptPolicy::Hedging(hedging.clone()),
            (None, None) => AttemptPolicy::Single,
        };

        let filters = if config.filters.is_empty() {
            None
        } else {
            let (calls, start) = start_filters(
                &config.filters,
                &mut FilterRequest::new(path, &mut metadata, &mut extensions),
            );
            let filters = Filters(Rc::new(RefCell::new(calls)));
            let delay = start.delay();
            let waited = if delay.is_zero() {
                Ok(())
            } else {
                let sleep = async {
                    rt::sleep(delay).await;
                    Ok(())
                };
                bounded(deadline, cancel.as_ref(), sleep).await
            };
            let started = waited
                .and(start.into_outcome())
                .and_then(|()| filters.request_headers(&mut metadata));
            if let Err(status) = started {
                filters.end(&status);
                return Err(back(status, original.take()));
            }
            Some(filters)
        };

        // compio-sim's RPC faults (`rt::sim::fault`): the call fails before it
        // reaches any server, or waits first, within its deadline.
        #[cfg(compio_sim)]
        if let Some(act) = crate::rt::sim::fault::client_call(path) {
            use crate::rt::sim::fault::Act;
            // The site takes no other fault.
            let mut injected = Ok(());
            if let Act::Wait(delay) = act {
                let wait = async move {
                    match delay {
                        Some(delay) => rt::sleep(delay).await,
                        None => std::future::pending().await,
                    }
                    Ok(())
                };
                injected = bounded(deadline, cancel.as_ref(), wait).await;
            }
            if let Act::Fail(status) = act {
                injected = Err(status);
            }
            if let Err(status) = injected {
                if let Some(filters) = &filters {
                    filters.end(&status);
                }
                let parts = original.take().unwrap_or((metadata, extensions));
                return Err(back(status, Some(parts)));
            }
        }

        // The call's own credentials, set by the caller or by a filter just
        // now, are asked after the channel's (as gRPC C++). They add
        // nothing if they fail, and stay with a request handed back, to be
        // asked again where it is sent; once they applied, they are gone.
        if let Some(per_call) = extensions.get::<PerCallCredentials>().cloned() {
            let authority = authority.as_ref().map(http::uri::Authority::as_str);
            let applied = match credentials {
                Some(binding) => {
                    let apply = binding.apply_per_call(&per_call, path, authority, &mut metadata);
                    bounded(deadline, cancel.as_ref(), apply).await
                }
                None => Err(Status::unavailable("the channel has no endpoint")),
            };
            if let Err(status) = applied {
                if let Some(filters) = &filters {
                    filters.end(&status);
                }
                let parts = original.take().unwrap_or((metadata, extensions));
                return Err(back(status, Some(parts)));
            }
            extensions.remove::<PerCallCredentials>();
        }

        let follow = self.follows_redirects(&mut metadata);
        let target = PickTarget {
            path,
            extensions: &extensions,
            wait_for_ready,
        };
        let opened = self
            .open(
                &target,
                metadata,
                deadline,
                cancel.as_ref(),
                &mut tally,
                keep,
            )
            .await;
        let (stream, uri, headers, chosen) = match opened {
            Ok(opened) => opened,
            Err((status, metadata)) => {
                if let Some(filters) = &filters {
                    filters.end(&status);
                }
                let parts = match original.take() {
                    Some(original) => Some(original),
                    None => metadata.map(|metadata| (metadata, extensions)),
                };
                return Err(back(status, parts));
            }
        };
        let extensions = Rc::new(extensions);
        let redirects = self.redirected_call(follow, path, &extensions, deadline);
        let stream = follow_redirects(stream, redirects.as_ref(), &uri, &headers);
        let socket = tally.socket.clone();
        let reopen = Rc::new(Retry {
            channel: self.clone(),
            path: path.into(),
            wait_for_ready,
            extensions,
            filters: filters.clone(),
            deadline,
            redirects,
        });
        let on_headers = filters.clone().map(|filters| -> HeadersHook {
            Box::new(move |headers: &mut MetadataMap| filters.response_headers(headers))
        });
        let stream = ClientStream::new(
            stream,
            CallOptions {
                deadline,
                max_message_len: max_response,
                cancel,
                retry: Some(RetryOptions {
                    reopen,
                    uri,
                    headers,
                    policy,
                    buffer: ReplayBuffer::new(self.per_call_buffer, self.buffers.clone()),
                    throttle: self.throttle.clone(),
                }),
                max_request_len: config.max_request_message_bytes,
                on_headers,
                socket,
                header_limits: self.header_limits,
            },
        );
        #[cfg(compio_sim)]
        stream.inject_faults(crate::rt::sim::fault::client_messages(path));
        // compio-sim's timing records (`rt::sim::timing`), while one is taken.
        #[cfg(compio_sim)]
        if let Some(timing) = crate::rt::sim::timing::call(path, deadline) {
            stream.inject_timing(timing.clone());
            stream.on_end(move |status| timing.call_ended(status));
        }
        if let Some(filters) = filters {
            stream.on_end(move |status| filters.end(status));
        }
        if tally.channel.is_some() {
            stream.on_end(move |status| tally.end(status.code() == Code::Ok));
        }
        // The call's outcome goes to the policy's counters, and a load
        // report in its trailers to the policy.
        let (id, tracker) = (chosen.id, chosen.tracker);
        let commands = self.commands.clone();
        stream.on_end_with_head(move |status, trailers, received| {
            tracker.finish_with(CallEnd::sent(status.code() == Code::Ok, received));
            if let Some(report) = trailers.and_then(orca::from_trailers) {
                commands.push(Command::LoadReport(id, report));
            }
        });
        // The call counts as activity until it ends.
        stream.on_end(move |_| drop::<ActiveCall>(active));
        Ok(stream)
    }

    /// The selector of a new call, as gRPC C++ chooses it (client_channel.cc,
    /// `UpdateServiceConfigInDataPlaneLocked`): the one the resolver gave,
    /// else the resolver's service config, else the channel's own (its
    /// service config, or one set by the application). The retry throttle
    /// follows the service config in force.
    pub(super) fn config_selector(&self) -> Rc<dyn ConfigSelector> {
        let (snapshot, _) = self.board.current();
        let resolver_config = snapshot.service_config();
        self.follow_throttling(resolver_config);
        match (snapshot.config_selector(), resolver_config) {
            (Some(selector), _) => Rc::clone(selector),
            (None, Some(config)) => Rc::clone(config) as Rc<dyn ConfigSelector>,
            (None, None) => Rc::clone(&self.selector.borrow()),
        }
    }

    /// Moves the retry throttle to the policy of the service config in
    /// force (`resolver_config`, else the channel's own), when that config
    /// changed since the last call.
    pub(super) fn follow_throttling(&self, resolver_config: Option<&Rc<ServiceConfig>>) {
        let mut applied = self.throttling_from.borrow_mut();
        let same = match (&*applied, resolver_config) {
            (Some(a), Some(b)) => Rc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if same {
            return;
        }
        let policy = match resolver_config {
            Some(config) => config.retry_throttling().copied(),
            None => self.default_throttling,
        };
        self.throttle
            .set(RetryThrottler::follow(self.throttle.get(), policy));
        *applied = resolver_config.cloned();
    }
}
