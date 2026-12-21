use super::*;

#[test]
fn picks_follow_the_server_list_with_its_tokens() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![
            initial(None),
            server_list(&[E::B(w.a, "ta"), E::B(w.b, "tb"), E::B(w.a, "ta2")]),
        ]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        // Each backend entry in turn, once all are connected; `a` is listed
        // twice, with its tokens.
        until(&c, "b").await;
        let mut seen = Vec::new();
        for _ in 0..6 {
            seen.push(pick(&c).await);
        }
        seen.sort();
        assert_eq!(seen, ["a ta", "a ta", "a ta2", "a ta2", "b tb", "b tb"]);
        assert_eq!(w.lb.names(), ["service.example.com"]);
        // A new list replaces it.
        w.lb.send(server_list(&[E::B(w.b, "only-b")]));
        for _ in 0..500 {
            if pick(&c).await == "b only-b" {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        for _ in 0..3 {
            assert_eq!(pick(&c).await, "b only-b");
        }
        w.stop_all();
    });
}

#[test]
fn the_config_names_the_service_and_the_child_policy() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta"), E::B(w.b, "tb")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let config = json!({"serviceName": "other.svc", "childPolicy": [{"pick_first": {}}]});
        let c = w.client(policy(), config, &updates);
        until(&c, "a").await;
        // pick_first: every call to the first backend.
        for _ in 0..5 {
            assert_eq!(pick(&c).await, "a ta");
        }
        assert_eq!(w.lb.names(), ["other.svc"]);
        w.stop_all();
    });
}

#[test]
fn drops_fail_calls_and_are_reported() {
    rt::test(|| async {
        let w = World::start().await;
        let every = Duration::from_millis(100);
        w.lb.greet(vec![
            initial(Some(every)),
            server_list(&[
                E::B(w.a, "ta"),
                E::Drop("rate-limit"),
                E::Drop("rate-limit"),
                E::Drop("load"),
            ]),
        ]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        rt::sleep(every * 3).await;
        let before = w.lb.stats().len();
        let mut picks = Vec::new();
        for _ in 0..8 {
            picks.push(pick(&c).await);
        }
        let dropped = picks.iter().filter(|p| *p == "Unavailable").count();
        assert_eq!(dropped, 6, "{picks:?}");
        // A drop fails a call even when it waits for ready.
        let mut drop_seen = false;
        for _ in 0..4 {
            let mut request = Request::new(Ask {});
            request.set_wait_for_ready(true);
            let r = c
                .unary(
                    request,
                    "/test.Svc/Who",
                    ProstCodec::<Ask, Reply>::default(),
                )
                .await;
            if let Err(status) = r {
                assert_eq!(status.code(), Code::Unavailable);
                assert_eq!(status.message(), "drop directed by grpclb balancer");
                drop_seen = true;
            }
        }
        assert!(drop_seen);
        rt::sleep(every * 3).await;
        let reports: Vec<ClientStats> = w.lb.stats().split_off(before);
        let sum = |f: fn(&ClientStats) -> i64| reports.iter().map(f).sum::<i64>();
        assert_eq!(sum(|s| s.num_calls_started), 12);
        assert_eq!(sum(|s| s.num_calls_finished), 12);
        assert_eq!(sum(|s| s.num_calls_finished_known_received), 3);
        assert_eq!(sum(|s| s.num_calls_finished_with_client_failed_to_send), 0);
        let drops = |token: &str| {
            reports
                .iter()
                .flat_map(|s| &s.calls_finished_with_drop)
                .filter(|d| d.load_balance_token == token)
                .map(|d| d.num_calls)
                .sum::<i64>()
        };
        assert_eq!((drops("rate-limit"), drops("load")), (6, 3));
        assert!(reports.iter().all(|s| s.timestamp.is_some()));
        // With nothing to count, one empty report and then none.
        rt::sleep(every * 5).await;
        let quiet = w.lb.stats().len();
        rt::sleep(every * 5).await;
        assert_eq!(w.lb.stats().len(), quiet);
        let last = w.lb.stats().pop().unwrap();
        assert_eq!(last.num_calls_started, 0);
        w.stop_all();
    });
}
