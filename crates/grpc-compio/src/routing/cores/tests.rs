use super::*;

#[test]
fn a_group_numbers_its_cores() {
    let cores: Vec<Core> = Core::group(3).collect();
    let ids: Vec<u32> = cores.iter().map(|core| core.id().get()).collect();
    assert_eq!(ids, [0, 1, 2]);
    assert!(cores.iter().all(|core| core.count() == 3));
    assert_eq!(cores[0].core_group().id(), cores[2].core_group().id());
    let other: Vec<Core> = Core::group(3).collect();
    assert_ne!(other[0].core_group().id(), cores[0].core_group().id());
}

#[test]
fn send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Core>();
}

#[test]
#[should_panic]
fn an_empty_group_panics() {
    let _ = Core::group(0);
}
