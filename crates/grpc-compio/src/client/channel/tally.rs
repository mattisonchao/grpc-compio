use super::*;

/// What channelz counts of one call: on its channel, then on the subchannel
/// and connection it picked. A call dropped before it ends counts as
/// failed.
pub(super) struct CallTally {
    pub(super) channel: Option<Rc<CallCounters>>,
    pub(super) subchannel: Option<Rc<CallCounters>>,
    pub(super) socket: Option<Rc<SocketCounters>>,
    pub(super) ended: bool,
}

impl CallTally {
    pub(super) fn start(node: Option<&ChannelNode>) -> Self {
        let channel = node.map(|node| node.calls_rc().clone());
        if let Some(channel) = &channel {
            channel.call_started();
        }
        CallTally {
            channel,
            subchannel: None,
            socket: None,
            ended: false,
        }
    }

    /// The call picked `subchannel` (the first time) and a connection with
    /// `socket`, on which it opens a stream.
    pub(super) fn picked(
        &mut self,
        subchannel: &SubchannelHandle,
        socket: Option<Rc<SocketCounters>>,
    ) {
        if self.channel.is_none() {
            return;
        }
        if self.subchannel.is_none()
            && let Some(node) = &subchannel.channelz
        {
            node.calls().call_started();
            self.subchannel = Some(node.calls_rc().clone());
        } // coverage: unreachable (race: a GOAWAY that lands between the pick and the stream open (channel.rs open, repick); since #205 it takes the connection out of the picker as it arrives (#185))
        // Its streams count themselves on the socket (`Labeled`, #206); the
        // socket also counts the call's messages.
        self.socket = socket;
    }

    pub(super) fn end(&mut self, ok: bool) {
        if std::mem::replace(&mut self.ended, true) {
            return;
        }
        if let Some(channel) = &self.channel {
            channel.call_ended(ok);
        }
        if let Some(subchannel) = &self.subchannel {
            subchannel.call_ended(ok);
        }
    }
}

impl Drop for CallTally {
    fn drop(&mut self) {
        self.end(false);
    }
}

/// The endpoint a subchannel dials: the channel's, secured and proxied as
/// its resolved endpoint says. Security that can't be applied fails every
/// dial rather than falling back to plaintext. A proxy tunnels the
/// connection with `CONNECT` to the endpoint's address (gRFC A86).
pub(super) fn with_security(
    mut endpoint: Endpoint,
    security: Option<super::super::owner::channel::DialSecurity>,
) -> Endpoint {
    let Some(security) = security else {
        return endpoint;
    };
    if let Some(proxy) = security.proxy {
        endpoint = endpoint.proxy(proxy);
    }
    #[cfg(feature = "tls")]
    if let Some(tls) = &security.tls {
        return match endpoint.clone().transport_security(tls) {
            Ok(secured) => secured,
            Err(error) => {
                tracing::error!(%error, "cannot apply the endpoint's transport security");
                endpoint.unusable()
            }
        };
    }
    endpoint
}
