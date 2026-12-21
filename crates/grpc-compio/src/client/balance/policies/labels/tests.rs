use super::*;

#[test]
fn a_key_set_again_keeps_its_place() {
    let mut labels = OptionalLabels::default();
    assert!(labels.is_empty());
    labels.set("a", Rc::from("1"));
    labels.set("b", Rc::from("2"));
    labels.set("a", Rc::from("3"));
    let all: Vec<(&str, &str)> = labels.iter().collect();
    assert_eq!(all, [("a", "3"), ("b", "2")]);
    assert_eq!(labels.get("b"), Some("2"));
    assert_eq!(labels.get("c"), None);
}
