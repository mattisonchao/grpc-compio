use super::*;

impl Endpoint {
    /// Dials with TLS, using `config`.
    ///
    /// The server must select HTTP/2 with ALPN, as grpc-go requires. (Or
    /// select none, with
    /// [`ClientTlsConfig::assume_http2`](crate::transport::ClientTlsConfig::assume_http2).) An
    /// `https` endpoint needs this; an `http` one with it uses TLS too.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] if there is no CA certificate, a certificate or key
    /// doesn't parse, or the server name is invalid.
    /// [`Error::Config`] if the endpoint has a
    /// [`handshaker`](Self::handshaker_with).
    #[cfg(feature = "tls")]
    pub fn tls_config(mut self, config: crate::transport::ClientTlsConfig) -> Result<Self, Error> {
        if self.handshaker.is_some() {
            return Err(both_secured());
        }
        self.tls = Some(config.build(self.uri.host().unwrap_or_default())?);
        Ok(self)
    }

    /// Dials with TLS that was built already, replacing any
    /// [`tls_config`](Self::tls_config): for transport security that comes
    /// with the endpoint from elsewhere, as xDS gives it per endpoint
    /// (gRFC A29). Building happens once, in
    /// [`TransportSecurity::new`](crate::transport::TransportSecurity::new);
    /// this only names the server.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] if the server name is invalid.
    /// [`Error::Config`] if the endpoint has a
    /// [`handshaker`](Self::handshaker_with).
    #[cfg(feature = "tls")]
    pub fn transport_security(
        mut self,
        security: &crate::transport::TransportSecurity,
    ) -> Result<Self, Error> {
        if self.handshaker.is_some() {
            return Err(both_secured());
        }
        self.tls = Some(security.for_host(self.uri.host().unwrap_or_default())?);
        Ok(self)
    }

    /// How long the TLS handshake of a new connection may take, on its own:
    /// a server that doesn't finish it in time fails the dial, which backs
    /// off as any failed dial does. Default (and `None`): no limit but the
    /// dial's [`connect_timeout`](Self::connect_timeout), which covers the
    /// TCP connect and the handshake together, as in gRPC C++. HTTP/3's
    /// handshake has its own limit (see [`http3`](Self::http3)).
    #[cfg(feature = "tls")]
    pub fn tls_handshake_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.tls_handshake_timeout = timeout.into();
        self
    }

    /// The [`tls_handshake_timeout`](Self::tls_handshake_timeout) set, if any.
    #[cfg(feature = "tls")]
    pub fn get_tls_handshake_timeout(&self) -> Option<Duration> {
        self.tls_handshake_timeout
    }

    /// The TLS to dial with, if any.
    #[cfg(feature = "tls")]
    pub(crate) fn tls(&self) -> Option<&crate::transport::tls::ClientTls> {
        self.tls.as_ref()
    }

    /// Whether calls go over TLS: an `https` endpoint, or one with a TLS
    /// config.
    pub(crate) fn is_tls(&self) -> bool {
        #[cfg(feature = "tls")]
        if self.tls.is_some() {
            return true;
        }
        self.uri.scheme_str() == Some("https")
    }

    /// Secures each connection this endpoint dials with a handshaker that
    /// `make` makes on the slot that dials, once for each connection: the
    /// way to use transport security other than TLS, such as ALTS. See
    /// [`ClientHandshaker`](crate::transport::ClientHandshaker).
    ///
    /// The handshake runs where TLS would, after dialing (and any proxy
    /// tunnel) and within the connect timeout. Call credentials go by the
    /// handshaker's [`AUTH_INFO`](crate::transport::ClientHandshaker::AUTH_INFO).
    /// HTTP/3 doesn't run over a handshaker: [`http3(true)`](Self::http3)
    /// fails every dial, and the endpoint never moves to HTTP/3.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the endpoint uses TLS: an `https` URI, or a
    /// [`tls_config`](Self::tls_config). A connection is secured once.
    pub fn handshaker_with<H, F>(mut self, make: F) -> Result<Self, Error>
    where
        H: crate::transport::ClientHandshaker,
        F: Fn() -> H + Send + Sync + 'static,
    {
        if self.is_tls() {
            return Err(both_secured());
        }
        self.handshaker = Some(crate::transport::handshake::ClientHandshakerSource::client(
            make,
        ));
        Ok(self)
    }

    /// The handshaker that secures each connection, if any.
    pub(crate) fn handshaker(
        &self,
    ) -> Option<&crate::transport::handshake::ClientHandshakerSource> {
        self.handshaker.as_ref()
    }

    /// Adds call credentials: metadata, such as a
    /// [`BearerToken`](crate::credentials::BearerToken), that every call on
    /// the endpoint's channels carries. Call again to add more (composite
    /// call credentials); they are asked in the order they were added.
    ///
    /// Credentials that need transport security (the default) are sent only
    /// over TLS, or local credentials on a Unix socket or in-process
    /// transport. Elsewhere calls fail with `Unauthenticated` before they
    /// open. A balanced channel uses its first endpoint's (or its
    /// template's) call credentials for every call.
    ///
    /// Each channel made from the endpoint gets its own clone. For
    /// credentials that can't be cloned or sent to another thread, use
    /// [`call_credentials_with`](Self::call_credentials_with).
    pub fn call_credentials<C>(mut self, credentials: C) -> Self
    where
        C: crate::credentials::CallCredentials + Clone + Send + Sync,
    {
        self.call_credentials.push(credentials);
        self
    }

    /// Adds call credentials that `make` makes for each channel, on the
    /// channel's slot, when the channel is created: credentials that hold
    /// per-slot state (an `Rc`, a channel to a token service) need not be
    /// `Send`. Otherwise as [`call_credentials`](Self::call_credentials).
    pub fn call_credentials_with<C, F>(mut self, make: F) -> Self
    where
        C: crate::credentials::CallCredentials,
        F: Fn() -> C + Send + Sync + 'static,
    {
        self.call_credentials.push_with(make);
        self
    }

    /// Secures connections as `credentials` say, and adds their call
    /// credentials, if any: see
    /// [`ChannelCredentials`](crate::credentials::ChannelCredentials).
    /// Replaces an earlier [`tls_config`](Self::tls_config),
    /// [`handshaker`](Self::handshaker_with) or local setting; call
    /// credentials add to those already set.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] as [`tls_config`](Self::tls_config).
    pub fn credentials(
        mut self,
        credentials: crate::credentials::ChannelCredentials,
    ) -> Result<Self, Error> {
        use crate::credentials::ChannelKind;
        #[cfg(feature = "tls")]
        {
            self.tls = None;
        }
        self.local = false;
        self.handshaker = None;
        match credentials.kind {
            ChannelKind::Insecure => {}
            #[cfg(feature = "tls")]
            ChannelKind::Tls(config) => self = self.tls_config(*config)?,
            ChannelKind::Local => self.local = true,
        }
        self.call_credentials.extend(&credentials.calls);
        Ok(self)
    }

    /// An endpoint whose every dial fails: for settings that can't be
    /// applied, where falling back to weaker ones would be wrong.
    #[cfg(feature = "tls")]
    pub(crate) fn unusable(mut self) -> Self {
        self.target = Target::Unusable("its transport security cannot be applied");
        self
    }

    /// Whether only peers on this machine may be dialed.
    pub(crate) fn is_local_only(&self) -> bool {
        self.local
    }

    /// How well the endpoint's connections are protected: as its
    /// handshaker says when it has one; privacy and integrity over TLS, or
    /// with local credentials over a Unix socket or in-process; none
    /// otherwise.
    pub(crate) fn security_level(&self) -> crate::credentials::SecurityLevel {
        use crate::credentials::SecurityLevel;
        if let Some(handshaker) = &self.handshaker {
            return handshaker.auth_info().security_level();
        }
        let on_machine = !matches!(self.target, Target::Tcp | Target::Custom(_));
        // A TLS config, not the `https` scheme: without a config the dial
        // fails, and nothing is private.
        #[cfg(feature = "tls")]
        let tls = self.tls.is_some();
        #[cfg(not(feature = "tls"))]
        let tls = false;
        if tls || (self.local && on_machine) {
            SecurityLevel::PrivacyAndIntegrity
        } else {
            SecurityLevel::NoSecurity
        }
    }

    /// What a channel to this endpoint needs to apply its call credentials.
    pub(crate) fn call_credentials_binding(&self) -> std::rc::Rc<crate::credentials::Binding> {
        let authority = self.authority_value().map_or("", Authority::as_str);
        crate::credentials::Binding::new(
            &self.call_credentials,
            authority,
            self.security_level(),
            self.timeout,
        )
    }
}
