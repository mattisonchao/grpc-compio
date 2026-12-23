//! Custom policies: waking the channel, adding metadata to a call, and the locality and optional labels a pick hands to the call's events.

use super::*;
use grpc_compio::client::__internal::WithRegistry;

// A policy with work of its own outside the channel (as RLS has): it waits
// for a lookup task to finish before it connects, and wakes the channel
// when the task is done.

struct Gated;

#[derive(Debug)]
struct GatedConfig;

impl PolicyBuilder for Gated {
    fn name(&self) -> &'static str {
        "gated"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(GatedConfig))
    }
}

impl LbConfig for GatedConfig {
    fn name(&self) -> &'static str {
        "gated"
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(GatedPolicy {
            waker: ctx.waker().clone(),
            done: Rc::default(),
            started: false,
            first: None,
            last_now: None,
            connected: false,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct GatedPolicy {
    waker: PolicyWaker,
    /// Set by the lookup task.
    done: Rc<std::cell::Cell<bool>>,
    started: bool,
    first: Option<EndpointId>,
    last_now: Option<Instant>,
    connected: bool,
}

struct To(EndpointId);

impl EndpointPicker for To {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0))
    }
}

impl LoadBalancer for GatedPolicy {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.first = update.endpoints?.first().map(|e| e.id);
        self.last_now = Some(now);
        if !self.started {
            self.started = true;
            let (done, waker) = (self.done.clone(), self.waker.clone());
            rt::spawn(async move {
                rt::sleep(std::time::Duration::from_millis(50)).await;
                done.set(true);
                waker.wake();
            })
            .detach();
        }
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.last_now = Some(now);
        if !self.connected || Some(id) != self.first {
            return;
        }
        match state {
            SubchannelState::Ready => out.publish(SubchannelState::Ready, Rc::new(To(id))),
            SubchannelState::Idle => out.connect(id),
            _ => {}
        }
    }

    fn exit_idle(&mut self, _now: Instant, _out: &mut Output) {}

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.last_now = Some(now);
        if self.done.get() && !self.connected {
            self.connected = true;
            if let Some(id) = self.first {
                out.connect(id);
            }
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        // The lookup is done: run the timer now.
        (self.done.get() && !self.connected)
            .then_some(self.last_now)
            .flatten()
    }
}

#[test]
fn a_policy_wakes_the_channel_when_its_own_work_is_done() {
    rt::test(|| async {
        let servers = backends(1).await;
        let mut registry = Registry::default();
        registry.register(Gated);
        let policy = Policy::from_json_with(&registry, r#"[{"gated": {}}]"#).unwrap();
        let feed = Feed::default();
        let channel = Channel::balance_with(
            template(),
            WithRegistry::new(feed.clone(), registry),
            policy,
        );
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([servers
            [0]
        .addr])])));
        let c = Client::new(channel.clone());
        // Nothing but the wake runs the policy once the lookup is done.
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        assert_eq!(who_with(&c, req).await.unwrap(), 1);
        stop(channel, servers).await;
    });
}

// A picker that adds metadata to the calls it picks for (as RLS adds
// x-google-rls-data).

struct Tagging;

#[derive(Debug)]
struct TaggingConfig;

impl PolicyBuilder for Tagging {
    fn name(&self) -> &'static str {
        "tagging"
    }

    fn parse_config(
        &self,
        _config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        Some(Rc::new(TaggingConfig))
    }
}

impl LbConfig for TaggingConfig {
    fn name(&self) -> &'static str {
        "tagging"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(TaggingPolicy { first: None })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct TaggingPolicy {
    first: Option<EndpointId>,
}

struct TagPicker(EndpointId);

impl EndpointPicker for TagPicker {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        let mut metadata = grpc_compio::metadata::MetadataMap::new();
        metadata.insert("x-pick-data", "picked".parse().unwrap());
        PickResult::Ready(Picked::new(self.0).with_metadata(metadata))
    }
}

impl LoadBalancer for TaggingPolicy {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        self.first = update.endpoints?.first().map(|e| e.id);
        if let Some(id) = self.first {
            out.connect(id);
        }
        out.publish_fixed(SubchannelState::Connecting);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        if Some(id) == self.first && state.is_ready() {
            out.publish(SubchannelState::Ready, Rc::new(TagPicker(id)));
        }
    }

    fn exit_idle(&mut self, _now: Instant, _out: &mut Output) {}
}

#[test]
fn a_picker_adds_metadata_to_the_call() {
    rt::test(|| async {
        let servers = backends(1).await;
        let mut registry = Registry::default();
        registry.register(Tagging);
        let policy = Policy::from_json_with(&registry, r#"[{"tagging": {}}]"#).unwrap();
        let feed = Feed::default();
        let channel = Channel::balance_with(
            template(),
            WithRegistry::new(feed.clone(), registry),
            policy,
        );
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([servers
            [0]
        .addr])])));
        let c = Client::new(channel.clone());
        // The server sees the picker's value, which replaced the call's.
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        req.metadata_mut()
            .insert("x-pick-data", "from-the-call".parse().unwrap());
        assert_eq!(
            who_with(&c, req).await.unwrap(),
            1000 + "picked".len() as i64
        );
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        assert_eq!(who_with(&c, req).await.unwrap(), 1006);
        stop(channel, servers).await;
    });
}

/// Records the locality each call's attempts were picked in.
#[derive(Clone)]
struct Localities(Rc<RefCell<Vec<String>>>);

impl CallObserver for Localities {
    type Span = Localities;

    fn on_start(&self, _call: &CallInfo<'_>) -> Localities {
        self.clone()
    }
}

impl CallSpan for Localities {
    fn on_locality(&self, locality: &str) {
        self.0.borrow_mut().push(locality.to_owned());
    }

    fn on_end(self, _status: &Status, _elapsed: std::time::Duration) {}
}

#[test]
fn a_picks_locality_reaches_the_calls_events() {
    rt::test(|| async {
        let servers = backends(2).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balance_with(
            template(),
            WithRegistry::new(feed.clone(), registry),
            Policy::default(),
        );
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {}}]}"#,
            )));
        let seen = Rc::new(RefCell::new(Vec::new()));
        let c = Client::new(channel.clone().observer(Localities(seen.clone())));
        for want in [20, 10, 20] {
            let mut req = Request::new(Num { value: 0 });
            req.extensions_mut().insert(Want(want));
            let resp = c
                .unary(req, "/test.Who/Who", Codec::default())
                .await
                .unwrap();
            assert_eq!(resp.into_inner().value, want / 10);
        }
        assert_eq!(
            *seen.borrow(),
            ["{zone=tag-20}", "{zone=tag-10}", "{zone=tag-20}"]
        );
        stop(channel, servers).await;
    });
}

/// Records every optional label each call's attempts were picked with.
#[derive(Clone)]
struct Labels(Rc<RefCell<Vec<(String, String)>>>);

impl CallObserver for Labels {
    type Span = Labels;

    fn on_start(&self, _call: &CallInfo<'_>) -> Labels {
        self.clone()
    }
}

impl CallSpan for Labels {
    fn on_optional_label(&self, key: &str, value: &str) {
        self.0.borrow_mut().push((key.to_owned(), value.to_owned()));
    }

    fn on_end(self, _status: &Status, _elapsed: std::time::Duration) {}
}

#[test]
fn a_picks_optional_labels_reach_the_calls_events_in_order() {
    rt::test(|| async {
        let servers = backends(2).await;
        let mut registry = Registry::default();
        registry.register(ByTag);
        let feed = Feed::default();
        let channel = Channel::balance_with(
            template(),
            WithRegistry::new(feed.clone(), registry),
            Policy::default(),
        );
        feed.push(Ok(ResolverUpdate::new(tagged(&servers))
            .with_service_config(
                r#"{"loadBalancingConfig": [{"by_tag": {}}]}"#,
            )));
        let labels = Rc::new(RefCell::new(Vec::new()));
        let localities = Rc::new(RefCell::new(Vec::new()));
        let c = Client::new(
            channel
                .clone()
                .observer(Labels(labels.clone()))
                .observer(Localities(localities.clone())),
        );
        let mut req = Request::new(Num { value: 0 });
        req.extensions_mut().insert(Want(10));
        c.unary(req, "/test.Who/Who", Codec::default())
            .await
            .unwrap();
        let owned = |k: &str, v: &str| (k.to_owned(), v.to_owned());
        assert_eq!(
            *labels.borrow(),
            [
                owned(LOCALITY_LABEL, "{zone=tag-10}"),
                owned("test.tag", "10")
            ],
            "every label, in the order the pick set them"
        );
        // A span that keeps the default hears only the locality.
        assert_eq!(*localities.borrow(), ["{zone=tag-10}"]);
        stop(channel, servers).await;
    });
}

#[test]
fn a_label_set_again_replaces_its_value() {
    rt::test(|| async {
        let picked = Picked::new(1)
            .with_label("a", "1")
            .with_locality(Rc::from("here"))
            .with_label("a", "2");
        assert_eq!(picked.label("a"), Some("2"));
        assert_eq!(picked.locality(), Some("here"));
        assert_eq!(picked.label(LOCALITY_LABEL), Some("here"));
        let all: Vec<(&str, &str)> = picked.labels().collect();
        assert_eq!(all, [("a", "2"), (LOCALITY_LABEL, "here")]);
        assert_eq!(Picked::new(2).locality(), None);
    });
}

/// A server that refuses each connection's first stream (REFUSED_STREAM:
/// never processed), then answers OK with an empty message, recording each
/// answered stream's `x-pick-data`.
async fn refusing_once(seen: Rc<RefCell<Vec<String>>>) -> SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            let seen = seen.clone();
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                let mut refused = false;
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    if !std::mem::replace(&mut refused, true) {
                        respond.send_reset(h2::Reason::REFUSED_STREAM);
                        continue;
                    }
                    let tag = request.headers().get("x-pick-data");
                    seen.borrow_mut()
                        .push(tag.map_or("", |v| v.to_str().unwrap()).to_owned());
                    let response = http::Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    let mut send = respond.send_response(response, false).unwrap();
                    send.send_data(bytes::Bytes::from_static(&[0, 0, 0, 0, 0]), false)
                        .unwrap();
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert("grpc-status", "0".parse().unwrap());
                    send.send_trailers(trailers).unwrap();
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

/// A refused stream is opened again on a new pick (a transparent retry),
/// and that attempt carries the metadata its own pick added (#185).
#[test]
fn a_retried_attempt_carries_its_picks_metadata() {
    rt::test(|| async {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let addr = refusing_once(seen.clone()).await;
        let mut registry = Registry::default();
        registry.register(Tagging);
        let policy = Policy::from_json_with(&registry, r#"[{"tagging": {}}]"#).unwrap();
        let feed = Feed::default();
        let channel = Channel::balance_with(
            template(),
            WithRegistry::new(feed.clone(), registry),
            policy,
        );
        feed.push(Ok(ResolverUpdate::new([ResolvedEndpoint::new([addr])])));
        let c = Client::new(channel.clone());
        let mut req = Request::new(Num { value: 0 });
        req.set_wait_for_ready(true);
        assert_eq!(who_with(&c, req).await.unwrap(), 0);
        assert_eq!(*seen.borrow(), ["picked"]);
        channel.close();
    });
}
