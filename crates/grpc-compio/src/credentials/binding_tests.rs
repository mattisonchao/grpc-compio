//! What a channel's call credentials binding and list show when debugged:
//! counts and the origin, never a credential.

use super::*;

#[test]
fn a_binding_and_a_list_debug_without_their_credentials() {
    let list = CallCredentialsList::default();
    assert_eq!(format!("{list:?}"), "CallCredentialsList(0)");
    let binding = Binding::new(&list, "example.com:443", SecurityLevel::NoSecurity, None);
    let debugged = format!("{binding:?}");
    assert!(debugged.starts_with("Binding"), "{debugged}");
    assert!(debugged.contains("credentials: 0"), "{debugged}");
    assert!(debugged.contains("https://example.com"), "{debugged}");
    assert!(debugged.contains("NoSecurity"), "{debugged}");
}
