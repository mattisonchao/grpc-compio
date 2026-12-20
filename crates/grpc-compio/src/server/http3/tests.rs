use super::*;

#[test]
fn a_connection_is_steered_only_when_its_initial_named_this_core() {
    let here = Some(CoreId::new(2));
    let to_two = cid::encode(2, [9; 5]);
    let to_three = cid::encode(3, [9; 5]);
    assert_eq!(steered_to(here, &to_two), here);
    assert_eq!(steered_to(here, &to_three), None, "steered elsewhere");
    assert_eq!(steered_to(here, &[0x13; 8]), None, "a generic client");
    assert_eq!(steered_to(None, &to_two), None, "no core known");
}
