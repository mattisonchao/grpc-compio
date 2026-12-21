use super::*;

#[test]
fn a_line_lists_every_site() {
    let tally = Tally::default();
    tally.add(3, Duration::from_millis(1500));
    tally.add(3, Duration::from_millis(1500));
    tally.add(4, Duration::from_millis(500));
    let line = tally.line(r#"a::"b""#, false);
    assert!(
            line.starts_with(
                r#"{"test":"a::\"b\"","failed":false,"seeds":2,"runs":3,"virtual_ms":3500,"sites":{"grpc.client.call":null,"#
            ),
            "{line}"
        );
    assert!(
        line.ends_with("\"grpc.server.shutdown\":null}}\n"),
        "{line}"
    );
    assert_eq!(line.matches(":null").count(), Site::ALL.len());
}
