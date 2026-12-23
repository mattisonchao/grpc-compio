use std::cell::Cell;

use super::*;

#[test]
fn interner_gives_each_value_one_id_up_to_its_bound() {
    let interner = Interner::default();
    assert_eq!(interner.id("a"), Some(0));
    assert_eq!(interner.id("b"), Some(1));
    assert_eq!(interner.id("a"), Some(0));
    assert_eq!(interner.value(1).as_str(), "b");
    for i in 2..MAX {
        assert!(interner.id(&format!("v{i}")).is_some());
    }
    assert_eq!(interner.id("one too many"), None);
    assert_eq!(interner.id("a"), Some(0), "kept values keep their ids");
}

#[test]
fn cache_makes_a_series_once_and_overflows_past_its_bound() {
    let cache: Cache<u32, u32> = Cache::default();
    let made = Cell::new(0);
    let make = |key: Option<&u32>| {
        made.set(made.get() + 1);
        key.map_or(u32::MAX, |k| *k)
    };
    let get = |key| {
        let mut seen = 0;
        cache.with(key, make, |h| seen = *h);
        seen
    };
    assert_eq!(get(Some(7)), 7);
    assert_eq!(get(Some(7)), 7);
    assert_eq!(made.get(), 1);
    assert_eq!(get(None), u32::MAX, "a label past its bound");
    for key in 0..MAX as u32 {
        get(Some(key + 100));
    }
    assert_eq!(get(Some(5)), u32::MAX, "a new series past the bound");
    assert_eq!(get(Some(7)), 7, "kept series stay");
}

#[test]
fn method_names_are_capped_as_other() {
    let methods = Interner::default();
    let id = methods.method_id("/a.B/C");
    assert_eq!(methods.method(id).value.as_str(), "a.B/C");
    for i in 1..MAX {
        methods.method_id(&format!("/s/m{i}"));
    }
    let past = methods.method_id("/s/new");
    assert_eq!(past, OTHER_METHOD);
    assert_eq!(methods.method(past).value.as_str(), "other");
    assert_eq!(methods.method_id("/a.B/C"), id);
}

#[test]
fn the_process_makes_a_bounded_number_of_series_of_a_metric() {
    let series = |n: usize| vec![KeyValue::new("n", n as i64)];
    for n in 0..PROCESS_MAX {
        assert!(admit("test.bounded", series(n)).is_some());
    }
    assert!(
        admit("test.bounded", series(PROCESS_MAX)).is_none(),
        "one too many"
    );
    assert!(admit("test.bounded", series(7)).is_some(), "made already");
    assert!(
        admit("test.other", series(PROCESS_MAX)).is_some(),
        "each metric its own"
    );
}
