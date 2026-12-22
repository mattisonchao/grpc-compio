use super::*;

#[test]
fn a_group_numbers_its_slots() {
    let slots: Vec<Slot> = Slot::group(3).collect();
    let ids: Vec<u32> = slots.iter().map(|slot| slot.id().get()).collect();
    assert_eq!(ids, [0, 1, 2]);
    assert!(slots.iter().all(|slot| slot.count() == 3));
    assert_eq!(slots[0].slot_group().id(), slots[2].slot_group().id());
    let other: Vec<Slot> = Slot::group(3).collect();
    assert_ne!(other[0].slot_group().id(), slots[0].slot_group().id());
}

#[test]
fn send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Slot>();
}

#[test]
#[should_panic]
fn an_empty_group_panics() {
    let _ = Slot::group(0);
}
