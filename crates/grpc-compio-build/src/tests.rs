use super::attributes::pattern_matches;
use super::*;

#[test]
fn dot_matches_everything() {
    for name in [".acme", ".acme.billing.Invoices", "Invoices", ""] {
        assert!(pattern_matches(".", name), "{name}");
    }
}

#[test]
fn empty_pattern_matches_nothing() {
    assert!(!pattern_matches("", ""));
    assert!(!pattern_matches("", ".acme"));
}

#[test]
fn leading_dot_is_a_segment_prefix() {
    assert!(pattern_matches(".acme", ".acme.billing"));
    assert!(pattern_matches(".acme.billing", ".acme.billing.Invoices"));
    assert!(!pattern_matches(".acme", ".acmecorp.billing"));
    assert!(!pattern_matches(".ac", ".acme"));
    assert!(!pattern_matches(".billing", ".acme.billing"));
    assert!(!pattern_matches(".acme.billing.Invoices", ".acme.billing"));
}

#[test]
fn other_patterns_are_a_segment_suffix() {
    assert!(pattern_matches("Invoices", "acme.billing.Invoices"));
    assert!(pattern_matches("billing.Invoices", "acme.billing.Invoices"));
    assert!(pattern_matches("acme.billing", "acme.billing"));
    assert!(!pattern_matches("voices", "acme.billing.Invoices"));
    assert!(!pattern_matches("invoices", "acme.billing.Invoices"));
    assert!(!pattern_matches("x.acme.billing", "acme.billing"));
}

#[test]
fn attributes_are_picked_by_kind_and_pattern() {
    let mut attrs = Attributes::default();
    attrs.push_mod("acme", "#[cfg(unix)] #[doc(hidden)]");
    attrs.push_struct("billing.Invoices", "#[derive(Default)]");
    attrs.push_trait("Payments", "#[must_use]");

    assert_eq!(attrs.for_mod("acme").len(), 2);
    assert!(attrs.for_mod("other").is_empty());
    assert_eq!(attrs.for_struct("acme.billing.Invoices").len(), 1);
    assert!(attrs.for_struct("acme.billing.Payments").is_empty());
    assert_eq!(attrs.for_trait("Payments").len(), 1);
    assert!(attrs.for_trait("Invoices").is_empty());
}
