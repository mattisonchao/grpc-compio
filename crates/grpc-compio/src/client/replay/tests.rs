use super::*;

const PREFIX: usize = crate::codec::PREFIX_LEN;

fn msg(len: usize) -> Bytes {
    Bytes::from(vec![7; len])
}

#[test]
fn keeps_messages_in_order_until_cleared() {
    let pool = BufferPool::new(1000);
    let mut b = ReplayBuffer::new(500, pool.clone());
    b.push(&msg(10), false).unwrap();
    b.push(&msg(20), true).unwrap();
    b.close();
    assert_eq!(
        b.messages()
            .iter()
            .map(|(m, c)| (m.len(), *c))
            .collect::<Vec<_>>(),
        [(10, false), (20, true)]
    );
    assert!(b.is_closed() && !b.overflowed());
    assert_eq!(pool.used(), 30 + 2 * PREFIX);
    b.clear();
    assert_eq!(pool.used(), 0);
    assert!(b.messages().is_empty());
    assert!(b.is_closed(), "the end of the request stays known");
}

#[test]
fn the_call_limit_counts_prefixes() {
    let pool = BufferPool::new(10_000);
    // Two empty messages fit in 10 bytes; a third doesn't.
    let mut b = ReplayBuffer::new(2 * PREFIX, pool.clone());
    b.push(&msg(0), false).unwrap();
    b.push(&msg(0), false).unwrap();
    assert_eq!(b.push(&msg(0), false), Err(Overflow));
    assert!(b.overflowed());
    assert!(b.messages().is_empty());
    assert_eq!(pool.used(), 0, "everything given back");
    // Later pushes are ignored.
    assert_eq!(b.push(&msg(0), false), Ok(()));
    assert!(b.messages().is_empty());
}

#[test]
fn the_channel_limit_is_shared() {
    let pool = BufferPool::new(2 * (100 + PREFIX));
    let mut a = ReplayBuffer::new(1000, pool.clone());
    let mut b = ReplayBuffer::new(1000, pool.clone());
    a.push(&msg(100), false).unwrap();
    b.push(&msg(100), false).unwrap();
    // Within b's own limit, but over the channel's.
    assert_eq!(b.push(&msg(1), false), Err(Overflow));
    assert_eq!(pool.used(), 100 + PREFIX, "b gave its bytes back");
    // Room again for another call.
    let mut c = ReplayBuffer::new(1000, pool.clone());
    c.push(&msg(100), false).unwrap();
    drop(a);
    drop(c);
    assert_eq!(pool.used(), 0, "dropping a buffer gives its bytes back");
    assert!(format!("{pool:?}").contains("limit"));
    assert!(format!("{b:?}").contains("overflowed: true"));
}
