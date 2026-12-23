use super::*;

/// A policy that asks for its own endpoints at the addresses in
/// `ASK` (by last octet) on each update, and logs what it hears.
mod own {
    use std::any::Any;
    use std::cell::RefCell;

    use super::*;
    use crate::client::balance::policies::LoadBalancer;

    thread_local! {
        pub(super) static ASK: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
        pub(super) static LOG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    #[derive(Debug)]
    pub(super) struct Own;

    impl LbConfig for Own {
        fn name(&self) -> &'static str {
            "own"
        }

        fn build(&self, _: &BuildContext) -> Box<dyn LoadBalancer> {
            Box::new(Own)
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn log(line: String) {
        LOG.with(|log| log.borrow_mut().push(line));
    }

    impl LoadBalancer for Own {
        fn update(&mut self, update: Update, _: Instant, out: &mut Output) -> Result<(), Status> {
            let ids = |list: &[EndpointState]| list.iter().map(|e| e.id).collect::<Vec<_>>();
            let own = update
                .attributes
                .get::<OwnEndpoints>()
                .map(|o| ids(&o.endpoints));
            let endpoints = match &update.endpoints {
                Ok(list) => format!("{:?}", ids(list)),
                Err(status) => status.message().to_owned(),
            };
            log(format!("update {endpoints} own {own:?}"));
            let ask: Vec<ResolvedEndpoint> = ASK.with(|a| {
                a.borrow()
                    .iter()
                    .map(|n| ResolvedEndpoint::new([addr(*n)]))
                    .collect()
            });
            out.own_endpoints(ask);
            out.publish_fixed(SubchannelState::Connecting);
            Ok(())
        }

        fn endpoint_state(&mut self, id: u64, state: &SubchannelState, _: Instant, _: &mut Output) {
            log(format!(
                "state {id} {}",
                matches!(state, SubchannelState::Ready)
            ));
        }

        fn exit_idle(&mut self, _: Instant, _: &mut Output) {}
    }
}

#[test]
fn a_policy_gets_subchannels_of_its_own() {
    use self::own::{ASK, LOG, Own};

    let take = || LOG.with(|log| std::mem::take(&mut *log.borrow_mut()));
    ASK.with(|a| *a.borrow_mut() = vec![1, 9, 9]);
    let mut h = H::new(Policy::from_config(Rc::new(Own)));
    h.ev(Event::ExitIdle);
    // The own endpoint at the resolver's address shares its subchannel; the
    // same address twice is one subchannel.
    let resolved = h.resolved(&[1, 2]);
    assert_eq!(
        resolved,
        [
            "create 1 10.0.0.1",
            "create 2 10.0.0.2",
            "publish",
            "create 3 10.0.0.9"
        ]
    );
    assert_eq!(
        take(),
        [
            "update [1, 2] own None",
            "update [1, 2] own Some([1, 3, 3])"
        ]
    );
    // Its states reach the policy; the same list again changes nothing.
    h.sub(3, SubchannelState::Ready);
    assert_eq!(take(), ["state 3 true"]);
    // After a resolver error, it keeps both.
    assert!(
        h.ev(Event::Resolved(Err(Status::unavailable("down"))))
            .is_empty()
    );
    assert_eq!(take(), ["update down own Some([1, 3, 3])"]);
    // Letting them go removes the subchannels only it used.
    ASK.with(|a| a.borrow_mut().clear());
    assert_eq!(h.resolved(&[2]), ["remove 1", "remove 3"]);
    assert_eq!(
        take(),
        ["update [2] own Some([1, 3, 3])", "update [2] own None"]
    );
    // A closed channel forgets them.
    ASK.with(|a| *a.borrow_mut() = vec![9]);
    h.ev(Event::Close);
    assert!(h.owner.own.is_empty());
}

#[test]
fn endpoints_with_other_metric_labels_get_their_own_subchannel() {
    use crate::client::__internal::{EndpointLabels, Locality};

    let labelled = |cluster: &str| {
        ResolvedEndpoint::new([addr(1)])
            .with_attribute(EndpointLabels::new().with_label(BACKEND_SERVICE, cluster))
    };
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    let mut out = Vec::new();
    let update = ResolverUpdate::new([labelled("a"), labelled("b")]);
    h.owner.handle(Event::Resolved(Ok(update)), h.now, &mut out);
    let labels: Vec<SubchannelLabels> = out
        .iter()
        .filter_map(|a| match a {
            Action::CreateSubchannel { labels, .. } => Some(labels.clone()),
            _ => None,
        })
        .collect();
    // One address, two backend services: two subchannels (gRFC A94).
    assert_eq!(labels.len(), 2);
    assert_eq!(&*labels[0].backend_service, "a");
    assert_eq!(&*labels[1].backend_service, "b");
    assert_eq!(&*labels[0].locality, "");

    // The locality: from the labels, else from the Locality attribute.
    let name = r#"{"region":"r","zone":"z","subZone":""}"#;
    let attributes = Attributes::new().with(Locality::new(name, 1));
    assert_eq!(
        &*metric_labels(&attributes).locality,
        "{region=r, zone=z, sub_zone=}"
    );
    let attributes = attributes.with(EndpointLabels::new().with_label(LOCALITY_LABEL, "mine"));
    let labels = metric_labels(&attributes);
    assert_eq!((&*labels.locality, &*labels.backend_service), ("mine", ""));
}

/// Calls select nothing in particular: a stand-in for a resolver's
/// selector.
struct Marker;

impl ConfigSelector for Marker {
    fn select(
        &self,
        _path: &str,
        _md: &MetadataMap,
    ) -> Result<crate::client::__internal::CallConfig, Status> {
        Ok(crate::client::__internal::CallConfig::default())
    }
}

/// gRPC C++ client_channel.cc, `OnResolverResultChangedLocked`: a valid
/// service config is used whole, none falls back to the channel's own, and
/// an invalid one keeps the last valid config and selector.
#[test]
fn the_resolvers_service_config_and_selector_are_kept_as_cpp_keeps_them() {
    const TIMEOUT: &str = r#"{"methodConfig": [{"name": [{"service": "s"}], "timeout": "2s"}]}"#;
    let timeout = |owner: &ChannelOwner| {
        let config = owner.view().service_config.cloned()?;
        let call = config.select("/s/m", &MetadataMap::new()).unwrap();
        call.timeout
    };
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    let selector: Rc<dyn ConfigSelector> = Rc::new(Marker);
    let with = |json: Option<&str>, selector: Option<&Rc<dyn ConfigSelector>>| {
        let mut update = update(&[1]);
        update.service_config = json.map(str::to_owned);
        update.config_selector = selector.cloned();
        Event::Resolved(Ok(update))
    };

    // A valid config with a selector: both are taken.
    h.ev(with(Some(TIMEOUT), Some(&selector)));
    assert_eq!(timeout(&h.owner), Some(Duration::from_secs(2)));
    assert!(Rc::ptr_eq(
        h.owner.view().config_selector.unwrap(),
        &selector
    ));

    // An invalid one: the last valid config and its selector stay.
    h.ev(with(Some("{not json"), None));
    assert_eq!(timeout(&h.owner), Some(Duration::from_secs(2)));
    assert!(Rc::ptr_eq(
        h.owner.view().config_selector.unwrap(),
        &selector
    ));

    // None: the channel's own config, and no selector.
    h.ev(with(None, None));
    assert_eq!(timeout(&h.owner), None);
    assert!(h.owner.view().config_selector.is_none());

    // The snapshot carries what the view shows.
    h.ev(with(Some(TIMEOUT), None));
    let snapshot: Snapshot<u8> =
        Snapshot::new(h.owner.view(), BTreeMap::new(), Box::new([]), Box::new([]));
    assert!(snapshot.service_config().is_some());
    assert!(snapshot.config_selector().is_none());
}
/// The owner and its snapshots show their state.
#[test]
fn owners_and_snapshots_debug() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    let owner = format!("{:?}", h.owner);
    assert!(owner.starts_with("ChannelOwner { policy: "), "{owner}");
    assert!(owner.contains("subchannels: 2"), "{owner}");
    let snapshot = format!("{:?}", ready_snapshot(&[10, 20]));
    assert_eq!(snapshot, "Snapshot { state: Ready, subchannels: 2, .. }");
}

/// A load report for a subchannel the owner doesn't have changes nothing.
#[test]
fn a_load_report_for_an_unknown_subchannel_is_ignored() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1]);
    h.sub(1, SubchannelState::Ready);
    let report = LoadReport::default();
    assert!(h.ev(Event::LoadReport { id: 9, report }).is_empty());
}

/// A pick of a subchannel the snapshot has no handle for (gone since)
/// waits for the owner's next snapshot.
#[test]
fn a_pick_of_a_subchannel_gone_since_queues() {
    let md = MetadataMap::new();
    let ready = ready_snapshot(&[10]);
    let mut owner = owner(Policy::RoundRobin);
    let now = Instant::now();
    let mut out = Vec::new();
    owner.handle(Event::ExitIdle, now, &mut out);
    owner.handle(Event::Resolved(Ok(update(&[1]))), now, &mut out);
    let state = SubchannelState::Ready;
    owner.handle(Event::Subchannel { id: 1, state }, now, &mut out);
    let without: Snapshot<u8> =
        Snapshot::new(owner.view(), BTreeMap::new(), Box::new([]), Box::new([]));
    assert!(ready.is_ready() && without.is_ready());
    assert!(matches!(
        without.pick(&args(&md), false, None),
        Pick::Queue {
            exit_idle: false,
            connect: None
        }
    ));
}

/// Endpoints' transport security is the same when it is one build of it.
#[cfg(feature = "tls")]
#[test]
fn dial_security_compares_by_build() {
    use crate::transport::{Certificate, ClientTlsConfig, TransportSecurity};

    let rcgen::CertifiedKey { cert, .. } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let config = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem()));
    let one = TransportSecurity::new(config.clone()).unwrap();
    let other = TransportSecurity::new(config).unwrap();
    let of = |security: &TransportSecurity| {
        let endpoint = ResolvedEndpoint::new([addr(1)]).with_attribute(security.clone());
        dial_security(&endpoint.attributes).unwrap()
    };
    assert_eq!(of(&one), of(&one));
    assert_ne!(of(&one), of(&other));
}

/// #168: a new service config or config selector with the same endpoints
/// reaches calls, though the policy's picker stays the same; gRPC C++ swaps
/// them into the data plane on their own (client_channel.cc:1196-1232).
#[test]
fn a_new_config_or_selector_alone_is_published() {
    const TIMEOUT: &str = r#"{"methodConfig": [{"name": [{"service": "s"}], "timeout": "2s"}]}"#;
    let publishes = |actions: Vec<String>| actions.iter().any(|a| a == "publish");
    let with = |json: Option<&str>, selector: Option<Rc<dyn ConfigSelector>>| {
        let mut update = update(&[1]);
        update.service_config = json.map(str::to_owned);
        update.config_selector = selector;
        Event::Resolved(Ok(update))
    };
    let mut h = H::new(Policy::PickFirst);
    h.ev(Event::ExitIdle);
    h.resolved(&[1]);
    h.sub(1, SubchannelState::Ready);
    // The same result again: the picker stays, nothing to publish.
    assert!(!publishes(h.ev(with(None, None))));
    // A config, then none again, then a selector: each is published.
    assert!(publishes(h.ev(with(Some(TIMEOUT), None))));
    assert!(publishes(h.ev(with(None, None))));
    assert!(publishes(h.ev(with(None, Some(Rc::new(Marker))))));
    // An invalid config keeps the last valid one and its selector: nothing
    // new.
    assert!(publishes(h.ev(with(Some(TIMEOUT), None))));
    assert!(!publishes(h.ev(with(Some("{not json"), None))));
}
