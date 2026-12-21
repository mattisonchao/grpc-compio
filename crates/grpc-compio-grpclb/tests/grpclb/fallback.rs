use super::*;

#[test]
fn falls_back_until_the_first_server_list() {
    rt::test(|| async {
        let w = World::start().await;
        // The balancer takes the call but says nothing.
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let p = policy().fallback_timeout(Duration::from_millis(200));
        let c = w.client(p, json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        // The first list ends fallback.
        w.lb.send(server_list(&[E::B(w.a, "ta")]));
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        w.stop_all();
    });
}

#[test]
fn falls_back_at_once_without_balancers_or_when_they_are_down() {
    rt::test(|| async {
        let w = World::start().await;
        // No balancer named: the resolver's backends.
        let updates = Updates::default();
        updates.push(w.update(&[]));
        let c = w.client(policy(), json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        // The only balancer is down: the call fails before any list.
        let updates = Updates::default();
        updates.push(w.update(&[closed_port().await]));
        let start = rt::now();
        let c = w.client(policy(), json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        assert!(
            rt::now() - start < Duration::from_secs(5),
            "well before the fallback timeout"
        );
        w.stop_all();
    });
}

#[test]
fn the_balancer_can_order_fallback() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        // A response of a kind the client doesn't know is ignored.
        w.lb.send(LoadBalanceResponse::default());
        w.lb.send(fallback_response());
        until(&c, "fallback").await;
        w.lb.send(server_list(&[E::B(w.b, "tb")]));
        until(&c, "b").await;
        assert_eq!(pick(&c).await, "b tb");
        w.stop_all();
    });
}

#[test]
fn fails_over_to_the_next_balancer() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[closed_port().await, w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        assert_eq!(pick(&c).await, "a ta");
        w.stop_all();
    });
}

#[test]
fn the_balancer_call_starts_again_and_the_list_stays() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let c = w.client(policy(), json!({}), &updates);
        until(&c, "a").await;
        assert_eq!(w.lb.call_count(), 1);
        w.lb.greet(vec![]);
        w.lb.end_calls();
        // The call had answered: the next one starts at once.
        for _ in 0..100 {
            if w.lb.call_count() == 2 {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(w.lb.call_count(), 2);
        assert_eq!(pick(&c).await, "a ta", "the last list stays");
        w.lb.send(server_list(&[E::B(w.b, "tb")]));
        until(&c, "b").await;
        w.stop_all();
    });
}

#[test]
fn failing_backends_without_a_list_fall_back() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[w.lb_addr]));
        let p = policy().subchannel_cache_interval(Duration::from_millis(50));
        let c = w.client(p, json!({}), &updates);
        until(&c, "a").await;
        // The balancer goes away, and then the backend.
        w.lb.refuse.set(true);
        w.lb.end_calls();
        w.stop("a");
        until(&c, "fallback").await;
        w.stop_all();
    });
}

#[test]
fn a_new_balancer_list_starts_a_new_call() {
    rt::test(|| async {
        let w = World::start().await;
        w.lb.greet(vec![server_list(&[E::B(w.a, "ta")])]);
        let updates = Updates::default();
        updates.push(w.update(&[]));
        let c = w.client(policy(), json!({}), &updates);
        assert_eq!(pick(&c).await, "fallback");
        updates.push(w.update(&[w.lb_addr]));
        until(&c, "a").await;
        // A resolver error keeps the balancers and the list.
        assert_eq!(w.lb.call_count(), 1);
        w.stop_all();
    });
}
