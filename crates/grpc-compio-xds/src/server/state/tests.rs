use super::*;
use crate::resource::DecodeContext;
use crate::resource::listener::tests::router;
use crate::server::listener::tests::{
    chain, hcm_inline, hcm_rds, route_config, serve_prefix, server_listener,
};

const LOCAL: &str = "0.0.0.0:443";

fn listener(port: u32, rds: &[&str]) -> Rc<ServerListener> {
    let mut chains = Vec::new();
    for (i, name) in rds.iter().enumerate() {
        let matcher = Some(crate::pb::envoy::config::listener::v3::FilterChainMatch {
            source_ports: vec![i as u32 + 1],
            ..Default::default()
        });
        chains.push(chain(name, matcher, &hcm_rds(name, vec![router()])));
    }
    let default = chain(
        "default",
        None,
        &hcm_inline(route_config("rc", vec![serve_prefix("/")]), vec![router()]),
    );
    let pb = server_listener("l", "0.0.0.0", port, chains, Some(default));
    Rc::new(super::super::listener::validate(pb, &DecodeContext::default()).unwrap())
}

fn run(s: &mut ServingState, event: Event) -> Vec<Action> {
    let mut out = Vec::new();
    s.handle(event, &mut out);
    out
}

fn not_serving(why: &str) -> Action {
    Action::Status(ServingStatus::NotServing(why.into()))
}

#[test]
fn a_listener_without_rds_serves_at_once() {
    let mut s = ServingState::new(LOCAL.parse().unwrap());
    let l = listener(443, &[]);
    assert_eq!(
        run(&mut s, Event::Listener(l.clone())),
        [
            Action::Publish(Some(l.clone())),
            Action::Status(ServingStatus::Serving)
        ]
    );
    // The same listener again changes nothing.
    assert_eq!(run(&mut s, Event::Listener(Rc::new((*l).clone()))), []);
}

#[test]
fn port_zero_matches_any_port() {
    let mut s = ServingState::new(LOCAL.parse().unwrap());
    let out = run(&mut s, Event::Listener(listener(0, &[])));
    assert_eq!(out.last(), Some(&Action::Status(ServingStatus::Serving)));
}

#[test]
fn a_listener_waits_for_its_routes() {
    let mut s = ServingState::new(LOCAL.parse().unwrap());
    let l = listener(443, &["a", "b"]);
    assert_eq!(
        run(&mut s, Event::Listener(l.clone())),
        [Action::WatchRds("a".into()), Action::WatchRds("b".into())]
    );
    assert_eq!(run(&mut s, Event::RdsAnswered("a".into())), []);
    assert_eq!(run(&mut s, Event::RdsAnswered("other".into())), []);
    assert_eq!(
        run(&mut s, Event::RdsAnswered("b".into())),
        [
            Action::Publish(Some(l)),
            Action::Status(ServingStatus::Serving)
        ]
    );
}

#[test]
fn an_update_keeps_serving_the_old_listener_until_its_routes_answer() {
    let mut s = ServingState::new(LOCAL.parse().unwrap());
    run(&mut s, Event::Listener(listener(443, &["a"])));
    run(&mut s, Event::RdsAnswered("a".into()));
    let next = listener(443, &["b"]);
    assert_eq!(
        run(&mut s, Event::Listener(next.clone())),
        [Action::WatchRds("b".into())]
    );
    assert_eq!(
        run(&mut s, Event::RdsAnswered("b".into())),
        [Action::Publish(Some(next)), Action::UnwatchRds("a".into())]
    );
}

#[test]
fn another_address_or_a_missing_listener_stops_serving() {
    let mut s = ServingState::new(LOCAL.parse().unwrap());
    let out = run(&mut s, Event::Listener(listener(80, &[])));
    assert!(
        matches!(&out[..], [Action::Status(ServingStatus::NotServing(why))] if why.contains("not 0.0.0.0:443"))
    );
    run(&mut s, Event::Listener(listener(443, &["a"])));
    run(&mut s, Event::RdsAnswered("a".into()));
    assert_eq!(
        run(
            &mut s,
            Event::ListenerGone("the listener does not exist".into())
        ),
        [
            Action::Publish(None),
            Action::UnwatchRds("a".into()),
            not_serving("the listener does not exist")
        ]
    );
    // Back again.
    let l = listener(443, &[]);
    assert_eq!(
        run(&mut s, Event::Listener(l.clone())),
        [
            Action::Publish(Some(l)),
            Action::Status(ServingStatus::Serving)
        ]
    );
}

#[test]
fn errors_keep_the_listener_in_use() {
    let mut s = ServingState::new(LOCAL.parse().unwrap());
    assert_eq!(
        run(&mut s, Event::ListenerError("bad".into())),
        [not_serving("bad")]
    );
    assert_eq!(run(&mut s, Event::ListenerError("bad".into())), []);
    run(&mut s, Event::Listener(listener(443, &[])));
    assert_eq!(run(&mut s, Event::ListenerError("worse".into())), []);
}
