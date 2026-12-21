use super::*;

const SEC: Duration = Duration::from_secs(1);

fn keys(v: &str) -> KeyMap {
    [("k".to_owned(), v.to_owned())].into_iter().collect()
}

fn answer(target: &str) -> Answer {
    Answer {
        targets: vec![target.to_owned()],
        header_data: format!("data-{target}"),
    }
}

fn cache() -> Cache {
    Cache::new(Settings {
        max_age: 60 * SEC,
        stale_age: 30 * SEC,
        size_limit: 1 << 20,
    })
}

fn view(c: &Cache, k: &KeyMap) -> Option<EntryView> {
    c.views().get(k).cloned()
}

fn route(c: &Cache, k: &KeyMap, now: Instant) -> Option<String> {
    match decide(view(c, k).as_ref(), now) {
        Pick::Route(a) => Some(a.targets[0].clone()),
        _ => None,
    }
}

#[test]
fn miss_then_answer_then_stale_refresh_then_expiry() {
    let mut c = cache();
    let t0 = Instant::now();
    let k = keys("a");
    assert!(matches!(decide(None, t0), Pick::Wait));
    let lookup = c.request(&k, t0, 0.9).unwrap();
    assert_eq!(lookup.reason, Reason::Miss);
    // Pending: no second lookup, calls wait.
    assert!(c.request(&k, t0, 0.9).is_none());
    assert!(matches!(decide(view(&c, &k).as_ref(), t0), Pick::Wait));

    c.response(&k, Ok(answer("t1")), t0 + SEC, 0.5);
    assert_eq!(route(&c, &k, t0 + SEC).as_deref(), Some("t1"));
    // Fresh: nothing to send.
    assert!(c.request(&k, t0 + 10 * SEC, 0.9).is_none());
    // Stale: a refresh with the old header data, while calls still route.
    let refresh = c.request(&k, t0 + 32 * SEC, 0.9).unwrap();
    assert_eq!(refresh.reason, Reason::Stale);
    assert_eq!(refresh.stale_header_data, "data-t1");
    assert!(c.request(&k, t0 + 32 * SEC, 0.9).is_none(), "one refresh");
    assert_eq!(route(&c, &k, t0 + 32 * SEC).as_deref(), Some("t1"));
    c.response(&k, Ok(answer("t2")), t0 + 33 * SEC, 0.5);
    assert_eq!(route(&c, &k, t0 + 34 * SEC).as_deref(), Some("t2"));
    // Expired: dropped, and calls wait for a new lookup.
    let late = t0 + 33 * SEC + 61 * SEC;
    assert_eq!(c.poll_timeout(), Some(t0 + 93 * SEC));
    assert!(route(&c, &k, late).is_none());
    c.expire(late);
    assert_eq!((c.len(), c.size()), (0, 0));
}

#[test]
fn failures_back_off_exponentially() {
    let mut c = cache();
    let t0 = Instant::now();
    let k = keys("a");
    c.request(&k, t0, 0.9).unwrap();
    c.response(&k, Err(Status::internal("boom")), t0, 0.5);
    match decide(view(&c, &k).as_ref(), t0) {
        Pick::Fail(s) => {
            assert_eq!(s.code(), Code::Unavailable);
            assert!(s.message().contains("boom"), "{s:?}");
        }
        other => panic!("{other:?}"),
    }
    assert!(c.request(&k, t0 + SEC / 2, 0.9).is_none(), "backing off");
    // After 1 s (no jitter at 0.5) a lookup may go again.
    assert!(matches!(
        decide(view(&c, &k).as_ref(), t0 + SEC),
        Pick::Wait
    ));
    let t1 = t0 + SEC;
    c.request(&k, t1, 0.9).unwrap();
    c.response(&k, Err(Status::internal("again")), t1, 0.5);
    assert!(matches!(
        decide(view(&c, &k).as_ref(), t1 + 1500 * Duration::from_millis(1)),
        Pick::Fail(_)
    ));
    assert!(matches!(
        decide(view(&c, &k).as_ref(), t1 + 1600 * Duration::from_millis(1)),
        Pick::Wait
    ));
    // An empty answer is a failure too.
    let t2 = t1 + 2 * SEC;
    c.request(&k, t2, 0.9).unwrap();
    c.response(
        &k,
        Ok(Answer {
            targets: vec![],
            header_data: String::new(),
        }),
        t2,
        0.5,
    );
    assert!(matches!(decide(view(&c, &k).as_ref(), t2), Pick::Fail(_)));
    // Success resets the back-off.
    let t3 = t2 + 10 * SEC;
    c.request(&k, t3, 0.9).unwrap();
    c.response(&k, Ok(answer("t")), t3, 0.5);
    assert!(view(&c, &k).unwrap().backoff.is_none());
}

#[test]
fn a_failed_refresh_keeps_the_answer() {
    let mut c = cache();
    let t0 = Instant::now();
    let k = keys("a");
    c.request(&k, t0, 0.9).unwrap();
    c.response(&k, Ok(answer("t1")), t0, 0.5);
    c.request(&k, t0 + 31 * SEC, 0.9).unwrap();
    c.response(&k, Err(Status::unavailable("down")), t0 + 31 * SEC, 0.5);
    assert_eq!(route(&c, &k, t0 + 31 * SEC).as_deref(), Some("t1"));
    // No new refresh while backing off.
    assert!(c.request(&k, t0 + 31 * SEC, 0.9).is_none());
    assert!(c.request(&k, t0 + 33 * SEC, 0.9).is_some());
}

#[test]
fn backoff_grows_to_its_cap() {
    assert_eq!(backoff(1, 0.5), SEC);
    assert_eq!(backoff(2, 0.5), Duration::from_millis(1600));
    assert_eq!(backoff(30, 0.5), Duration::from_secs(120));
    assert_eq!(backoff(1, 0.0), Duration::from_millis(800));
    assert_eq!(backoff(1, 1.0), Duration::from_millis(1200));
}

#[test]
fn throttled_lookups_back_off() {
    let mut c = cache();
    let t0 = Instant::now();
    // Eight unanswered lookups, then the throttle starts refusing.
    for i in 0..8 {
        c.request(&keys(&i.to_string()), t0, 0.99).unwrap();
    }
    let k = keys("x");
    assert!(c.request(&k, t0, 0.0).is_none());
    match decide(view(&c, &k).as_ref(), t0) {
        Pick::Fail(s) => assert!(s.message().contains("throttled"), "{s:?}"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_huge_max_age_never_expires() {
    // `max_age` may be huge with a `stale_age`; adding it to now once
    // overflowed the clock and panicked.
    let mut c = Cache::new(Settings {
        max_age: Duration::MAX,
        stale_age: Duration::MAX,
        size_limit: 1 << 20,
    });
    let t0 = Instant::now();
    let k = keys("a");
    c.request(&k, t0, 0.9).unwrap();
    c.response(&k, Ok(answer("t")), t0, 0.5);
    c.expire(t0 + 1000 * SEC);
    assert!(view(&c, &k).is_some());
}

#[test]
fn answered_errors_count_as_accepted() {
    let t0 = Instant::now();
    for (code, throttles) in [(Code::NotFound, false), (Code::Unavailable, true)] {
        let mut c = cache();
        for i in 0..20 {
            let k = keys(&i.to_string());
            c.request(&k, t0, 0.99).unwrap();
            c.response(&k, Err(Status::new(code, "no")), t0, 0.5);
        }
        let throttled = c.request(&keys("x"), t0, 0.5).is_none();
        assert_eq!(throttled, throttles, "{code:?}");
    }
}

fn answer6(c: &mut Cache, k: &str, at: Instant) {
    c.response(
        &keys(k),
        Ok(Answer {
            targets: vec!["t".into()],
            header_data: "123456".into(),
        }),
        at,
        0.5,
    );
}

#[test]
fn size_limit_evicts_least_recently_used() {
    let mut c = Cache::new(Settings {
        max_age: 60 * SEC,
        stale_age: 60 * SEC,
        size_limit: 3 * (ENTRY_OVERHEAD + 2 + 2 + 7),
    });
    let t0 = Instant::now();
    for (i, k) in ["a", "b", "c"].into_iter().enumerate() {
        let at = t0 + SEC * i as u32;
        c.request(&keys(k), at, 0.9).unwrap();
        answer6(&mut c, k, at);
    }
    assert_eq!(c.len(), 3);
    // "a" is used again, so "b" is the oldest when "d" comes, past the
    // entries' minimum age.
    assert!(c.request(&keys("a"), t0 + 9 * SEC, 0.9).is_none());
    c.request(&keys("d"), t0 + 10 * SEC, 0.9).unwrap();
    answer6(&mut c, "d", t0 + 10 * SEC);
    let mut left: Vec<_> = c.views().into_keys().map(|k| k["k"].clone()).collect();
    left.sort();
    assert_eq!(left, ["a", "c", "d"]);
    assert!(c.size() <= 3 * (ENTRY_OVERHEAD + 11));
    assert_eq!(c.targets(), ["t"].into_iter().collect());
}

/// #140, as gRPC C++ keeps lookups in flight apart from the cache: a
/// cache too small for one entry neither drops nor repeats a lookup in
/// flight, and keeps every answer for its minimum age.
#[test]
fn lookups_in_flight_outlive_a_full_cache() {
    let mut c = Cache::new(Settings {
        max_age: 60 * SEC,
        stale_age: 30 * SEC,
        size_limit: 1,
    });
    let t0 = Instant::now();
    let ks: Vec<KeyMap> = (0..8).map(|i| keys(&i.to_string())).collect();
    // Eight lookups at once, each sent once however often calls ask.
    for round in 0..3 {
        for k in &ks {
            let sent = c.request(k, t0, 0.99);
            assert_eq!(sent.is_some(), round == 0, "round {round}");
        }
    }
    assert_eq!(c.pending.len(), 8);
    assert_eq!((c.len(), c.size()), (0, 0), "nothing cached in flight");
    // Every answer is kept, the cache over its limit while they are
    // young.
    for (i, k) in ks.iter().enumerate() {
        c.response(k, Ok(answer(&format!("t{i}"))), t0 + SEC, 0.5);
    }
    assert!(c.pending.is_empty());
    for (i, k) in ks.iter().enumerate() {
        assert_eq!(route(&c, k, t0 + SEC).as_deref(), Some(&*format!("t{i}")));
        assert!(c.request(k, t0 + 2 * SEC, 0.99).is_none(), "cached");
    }
    // Once they are old enough, a new answer evicts the others.
    let late = keys("late");
    c.request(&late, t0 + 7 * SEC, 0.99).unwrap();
    c.response(&late, Ok(answer("x")), t0 + 7 * SEC, 0.5);
    assert_eq!(c.len(), 1);
    assert_eq!(route(&c, &late, t0 + 7 * SEC).as_deref(), Some("x"));
}

#[test]
fn a_refresh_in_flight_does_not_keep_an_expired_entry() {
    let mut c = cache();
    let t0 = Instant::now();
    let k = keys("a");
    c.request(&k, t0, 0.9).unwrap();
    c.response(&k, Ok(answer("t1")), t0, 0.5);
    // Stale: a refresh goes, and stays in flight past the answer's age.
    c.request(&k, t0 + 31 * SEC, 0.9).unwrap();
    c.expire(t0 + 61 * SEC);
    assert_eq!(c.len(), 0);
    assert!(
        c.request(&k, t0 + 61 * SEC, 0.9).is_none(),
        "still in flight"
    );
    // Its answer makes the entry again.
    c.response(&k, Ok(answer("t2")), t0 + 62 * SEC, 0.5);
    assert_eq!(route(&c, &k, t0 + 62 * SEC).as_deref(), Some("t2"));
}
