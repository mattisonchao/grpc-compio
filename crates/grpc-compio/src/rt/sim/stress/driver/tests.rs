use super::*;

fn report(change: impl FnOnce(&mut StreamReport)) -> Report {
    let mut stream = Stress::new(Kind::Bidi).messages(10).report(7);
    stream.status = Some(Status::new(Code::Ok, ""));
    stream.received = 10;
    change(&mut stream);
    Report {
        streams: vec![stream],
    }
}

#[test]
fn check_names_each_broken_invariant() {
    report(|_| {}).check().unwrap();
    type Case = (fn(&mut StreamReport), &'static str);
    let cases: [Case; 6] = [
        (|s| s.status = None, "stream 7 hung past its deadline"),
        (
            |s| s.foreign = 2,
            "stream 7 got 2 messages of other streams",
        ),
        (|s| s.duplicated = 1, "stream 7 duplicated 1 messages"),
        (|s| s.reordered = 3, "stream 7 reordered 3 messages"),
        (|s| s.lost = 4, "stream 7 lost 4 messages"),
        (
            |s| s.received = 9,
            "stream 7 ended OK with 9 of 10 messages",
        ),
    ];
    for (change, message) in cases {
        assert_eq!(report(change).check().unwrap_err().to_string(), message);
    }
    // A failed stream may stop short.
    let failed = report(|s| {
        s.status = Some(Status::unavailable("gone"));
        s.received = 3;
    });
    failed.check().unwrap();
    assert_eq!((failed.ok(), failed.failed()), (0, 1));
}
