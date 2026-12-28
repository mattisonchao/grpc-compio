use super::*;

/// Fails a method path that names no method: one without its leading `/`
/// (`"a.B/C"`), or one a request can't carry. A server would answer it
/// `UNIMPLEMENTED` (as grpc-go's and gRPC C++'s do), so the call fails so
/// at once, without connecting: never `UNAVAILABLE`, which would have the
/// caller retry a call that can't work.
pub(super) fn check_method_path(path: &str) -> Result<(), Status> {
    let valid = path.starts_with('/') && http::uri::PathAndQuery::try_from(path).is_ok();
    if valid {
        Ok(())
    } else {
        Err(Status::unimplemented(format!(
            "malformed method name: {path:?}"
        )))
    }
}

impl Channel {
    /// This channel, with every call going through `interceptor`, after the
    /// interceptors added before it: the first added is the outermost.
    ///
    /// The channel it gives shares this one's connections, credentials and
    /// balancing; calls made on this one don't go through `interceptor`. It is
    /// still a `Channel`, so a generated client's type doesn't change.
    ///
    /// To add metadata, or to fail calls before they are sent, an async closure
    /// will do. To follow a call to its end, or to open it again, implement
    /// [`ClientInterceptor`].
    ///
    /// ```
    /// use grpc_compio::Request;
    /// use grpc_compio::client::Endpoint;
    ///
    /// let channel = Endpoint::from_static("http://[::1]:50051")
    ///     .connect_lazy()
    ///     .interceptor(async |_: &str, request: &mut Request<()>| {
    ///         request.metadata_mut().insert("x-client", "billing".parse().unwrap());
    ///         Ok(())
    ///     });
    /// ```
    ///
    /// ```
    /// use std::time::Instant;
    /// use grpc_compio::client::{ClientStream, Endpoint};
    /// use grpc_compio::service::{CallHook, ClientInterceptor, ClientNext};
    /// use grpc_compio::{Request, Status};
    ///
    /// /// Logs how long each call took, and how it ended.
    /// struct Timing;
    ///
    /// struct Ended(String, Instant);
    ///
    /// impl CallHook for Ended {
    ///     fn on_end(&self, status: &mut Status) {
    ///         println!("{}: {:?} in {:?}", self.0, status.code(), self.1.elapsed());
    ///     }
    /// }
    ///
    /// impl ClientInterceptor for Timing {
    ///     async fn call(
    ///         &self,
    ///         path: &str,
    ///         request: Request<()>,
    ///         next: ClientNext<'_>,
    ///     ) -> Result<ClientStream, Status> {
    ///         let start = Instant::now();
    ///         let stream = next.run(path, request).await?;
    ///         stream.hook(Ended(path.to_owned(), start));
    ///         Ok(stream)
    ///     }
    /// }
    ///
    /// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy().interceptor(Timing);
    /// ```
    ///
    /// [`ClientInterceptor`]: crate::service::ClientInterceptor
    pub fn interceptor(mut self, interceptor: impl crate::service::ClientInterceptor) -> Self {
        self.interceptors.push(interceptor);
        self
    }

    /// The old name of [`interceptor`](Self::interceptor).
    #[deprecated(since = "0.14.0", note = "renamed to `interceptor`")]
    pub fn layer(self, layer: impl crate::service::ClientInterceptor) -> Self {
        self.interceptor(layer)
    }

    /// This channel, with `observer` seeing every call made on it, after
    /// the observers added before it (and the
    /// [endpoint's](Endpoint::observer)): for metrics, tracing and logging.
    /// See [`CallObserver`](crate::service::CallObserver): the same trait
    /// as a server's.
    ///
    /// The observer sees a call start when it is made on the channel, before
    /// the channel's interceptors, and then each of its messages, its response
    /// headers and trailers, its attempts, and its end, with the status the
    /// caller gets. It sees calls that fail before they reach a server too. It
    /// can't change a call: a
    /// [`ClientInterceptor`](crate::service::ClientInterceptor) can.
    ///
    /// The channel it gives shares this one's connections, credentials,
    /// interceptors and balancing; calls made on this one aren't observed by
    /// `observer`. It is still a `Channel`, so a generated client's type
    /// doesn't change.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use grpc_compio::client::Endpoint;
    /// use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
    /// use grpc_compio::Status;
    ///
    /// /// Logs how long each call took, and how it ended.
    /// struct Timing;
    ///
    /// struct Span(String);
    ///
    /// impl CallObserver for Timing {
    ///     type Span = Span;
    ///     fn on_start(&self, call: &CallInfo<'_>) -> Span {
    ///         Span(call.path().to_owned())
    ///     }
    /// }
    ///
    /// impl CallSpan for Span {
    ///     fn on_end(self, status: &Status, elapsed: Duration) {
    ///         println!("{}: {:?} in {elapsed:?}", self.0, status.code());
    ///     }
    /// }
    ///
    /// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy().observer(Timing);
    /// ```
    pub fn observer(mut self, observer: impl crate::service::CallObserver) -> Self {
        self.observers.push(std::rc::Rc::new(observer));
        self
    }

    /// Opens a call past the interceptors.
    pub(super) async fn open(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        self.observers
            .open(request, |request| {
                self.open_unobserved(path, request, max_response_size)
            })
            .await
    }

    /// When a call with `request` must end, by its own timeout and the
    /// endpoint's default.
    pub(crate) fn deadline_of(&self, request: &Request<()>) -> Option<std::time::Instant> {
        self.shared.deadline_of(
            request.metadata(),
            request.propagated().and_then(|p| p.deadline),
        )
    }

    pub(super) async fn open_unobserved(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        check_method_path(path)?;
        if let Some(credentials) = &self.credentials {
            let authority = request.authority().map(|a| a.as_str().to_owned());
            let metadata = request.metadata_mut();
            credentials
                .apply(path, authority.as_deref(), metadata)
                .await?;
        }
        self.shared
            .call(
                path,
                request,
                max_response_size,
                self.credentials.as_deref(),
            )
            .await
    }

    /// Opens a call as [`GrpcService::call`] does, past this channel's
    /// observers and interceptors (`SlotAwareChannel`'s channels have none). A
    /// call that fails before any of it was sent hands its request back,
    /// for [`resend`](Self::resend) on another channel.
    pub(crate) async fn call_or_hand_back(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Unsent> {
        if let Err(status) = check_method_path(path) {
            return Err(Unsent::new(status, Some(request)));
        }
        if let Some(credentials) = &self.credentials {
            let authority = request.authority().map(|a| a.as_str().to_owned());
            let metadata = request.metadata_mut();
            // Credentials that fail add nothing: the request goes back as
            // it came.
            if let Err(status) = credentials
                .apply(path, authority.as_deref(), metadata)
                .await
            {
                return Err(Unsent::new(status, Some(request)));
            }
        } // coverage: unreachable (invariant: only SlotAwareChannel calls this, and its channels come from one endpoint, so they always have credentials; only balance_list of no endpoints has none (#185))
        let call = self.shared.call_or_hand_back(
            path,
            request,
            max_response_size,
            HandBack::Yes,
            self.credentials.as_deref(),
        );
        call.await.map_err(|mut unsent| {
            unsent.credentialed = self.credentials.as_ref().is_some_and(|b| !b.is_empty());
            unsent
        })
    }

    /// Sends `request`, which another channel of the same endpoint handed
    /// back (`credentialed`: with this channel's call credentials already),
    /// as [`resend`](Self::resend) does, handing it back again when the
    /// call fails before any of it was sent, for yet another channel.
    pub(crate) async fn try_resend(
        &self,
        path: &str,
        request: Request<()>,
        credentialed: bool,
        max_response_size: usize,
    ) -> Result<ClientStream, Unsent> {
        if !credentialed {
            return self
                .call_or_hand_back(path, request, max_response_size)
                .await;
        }
        let call = self.shared.call_or_hand_back(
            path,
            request,
            max_response_size,
            HandBack::Yes,
            self.credentials.as_deref(),
        );
        call.await.map_err(|mut unsent| {
            unsent.credentialed = true;
            unsent
        })
    }

    /// Sends a request another channel of the same endpoint handed back
    /// ([`call_or_hand_back`](Self::call_or_hand_back)), as this channel's
    /// call; one handed back with its call credentials isn't given them
    /// again. A request that was lost fails with the status it failed with.
    pub(crate) async fn resend(
        &self,
        path: &str,
        unsent: Unsent,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let Some(request) = unsent.request else {
            return Err(unsent.status);
        };
        // Invariant: `SlotAwareChannel` builds its base and steered
        // channels with no observers (it holds them, so each call is
        // observed once), no interceptors (its own run outside) and no call
        // limits (it admits each call once, over all its connections). So
        // the shortcut below, past `GrpcService::call`, skips only the
        // credentials, which the request carries already, and the path
        // check it passed. A change that gives these channels interceptors,
        // observers or limits must run them here too.
        debug_assert!(
            self.observers.is_empty()
                && self.interceptors.get().is_none()
                && self.shared.limits().is_empty(),
            "a channel that resends has no observers, interceptors or limits"
        );
        if unsent.credentialed {
            self.shared
                .call(
                    path,
                    request,
                    max_response_size,
                    self.credentials.as_deref(),
                )
                .await
        } else {
            GrpcService::call(self, path, request, max_response_size).await
        }
    }
}

impl CallTarget for Channel {
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(Channel::open(self, path, request, max_response_size))
    }
}

impl GrpcService for Channel {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let deadline = |request: &Request<()>| self.deadline_of(request);
        self.observers
            .call(path, request, deadline, |request| {
                self.call_interceptors(path, request, max_response_size)
            })
            .await
    }
}

impl Channel {
    /// Runs a call through the interceptors, then opens it.
    pub(super) async fn call_interceptors(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let place = self
            .shared
            .limits()
            .admit_if_any(|| self.deadline_of(&request))
            .await?;
        let stream = match self.interceptors.get() {
            None => self.open(path, request, max_response_size).await,
            Some(interceptors) => {
                ClientNext::new(interceptors, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }?;
        super::super::limit::hold(&stream, place);
        Ok(stream)
    }
}
