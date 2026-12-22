use super::*;

#[test]
fn hash_stays_in_range_and_agrees() {
    let placement = HashPlacement::new(5);
    for key in 0..1000 {
        let key = RouteKey::from(key);
        assert!(placement.owner(key).get() < 5);
        assert_eq!(placement.owner(key), HashPlacement::new(5).owner(key));
    }
}

#[test]
fn table_balances_exactly() {
    let table = Table::new(4);
    for key in 0..10 {
        table.place(RouteKey::from(key));
    }
    let loads: Vec<usize> = (0..4).map(|slot| table.load(SlotId::new(slot))).collect();
    assert_eq!(loads, [3, 3, 2, 2]);
    // Placed once: asking again changes nothing.
    let owner = table.place(RouteKey::from(0));
    assert_eq!(table.place(RouteKey::from(0)), owner);
    assert_eq!(table.load(owner), 3);
}

#[test]
fn a_view_misses_once_per_key() {
    let table = Table::new(2);
    let view = TablePlacement::new(&table);
    let key = RouteKey::from_bytes(b"tenant-a");
    assert_eq!(view.lookup(key), Lookup::Miss);
    let owner = table.place(key);
    // Resolving fills this slot's copy.
    assert_eq!(view.place(key), owner);
    assert_eq!(view.lookup(key), Lookup::Slot(owner));
    // Another slot's view has its own copy.
    assert_eq!(TablePlacement::new(&table).lookup(key), Lookup::Miss);
}
