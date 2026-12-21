use super::*;

#[test]
fn balancer_settings_and_config_changes() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let made = Rc::new(Cell::new(0));
        let counted = made.clone();
        let p = policy()
            .call_timeout(Duration::from_secs(60))
            .subchannel_cache_interval(Duration::from_millis(50))
            .balancer_endpoint_with(move |b| {
                counted.set(counted.get() + 1);
                Endpoint::from_shared(format!("http://{}", b.address)).unwrap()
            });
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(p, json!({}), &updates);
        until(&c, "a").await;
        assert_eq!(made.get(), 1);
        // A resolver error keeps the balancer call and the list.
        updates.push_result(Err(Status::unavailable("dns down")));
        rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(pick(&c).await, "a ta");
        assert_eq!(w.lb.call_count(), 1);
        // A service config that names another service starts a new call.
        let config = r#"{"loadBalancingConfig": [{"grpclb": {"serviceName": "renamed"}}]}"#;
        updates.push(w.update(&[w.lb_addr]).with_service_config(config));
        for _ in 0..200 {
            if w.lb.names().iter().any(|n| n == "renamed") {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(w.lb.names(), ["service.example.com", "renamed"]);
        // A backend that leaves the list is let go after the cache interval.
        w.lb.send(server_list(&[E::B(w.b, "tb")]));
        until(&c, "b").await;
        rt::sleep(Duration::from_millis(200)).await;
        assert_eq!(pick(&c).await, "b tb");
        w.stop_all();
    });
}

#[test]
fn a_refusing_balancer_is_asked_again_with_backoff() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        w.lb.refuse.set(true);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        // Refused before any list: fallback at once.
        assert_eq!(pick(&c).await, "fallback");
        // The calls after 1 s and 2.6 s (give or take 20%) are refused too;
        // the one after that gets the list.
        rt::sleep(Duration::from_millis(1500)).await;
        w.lb.refuse.set(false);
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        w.stop_all();
    });
}

#[test]
fn balancers_come_from_dns_srv_records() {
    use grpc_compio::client::resolver::ResolverRegistry;

    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        // gRFC A5: `_grpclb._tcp.<host>` names the balancer; the host's own
        // address is the fallback backend.
        let dns = dns::FakeDns::start().await;
        dns.ip("svc.test", w.fallback.ip())
            .srv("_grpclb._tcp.svc.test", "lb.test", w.lb_addr.port())
            .ip("lb.test", w.lb_addr.ip());
        let mut registry = Registry::default();
        registry.register(policy());
        let policy = Policy::from_json_with(&registry, r#"[{"grpclb": {}}]"#).unwrap();
        let target = format!("dns://{}/svc.test:{}", dns.addr(), w.fallback.port());
        let channel =
            Channel::from_target_with(&target, &ResolverRegistry::default(), policy, |e| {
                e.dns_srv_queries(true)
            })
            .unwrap();
        let c = Client::new(channel);
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        // Without SRV queries, no balancer: the host's address, in fallback.
        let policy = Policy::from_json_with(&registry, r#"[{"grpclb": {}}]"#).unwrap();
        let channel =
            Channel::from_target_with(&target, &ResolverRegistry::default(), policy, |e| e)
                .unwrap();
        assert_eq!(pick(&Client::new(channel)).await, "fallback");
        w.stop_all();
    });
}
