use super::*;

#[test]
fn a_thread_name_keeps_its_number_within_15_bytes() {
    assert_eq!(thread("api", 2), "api-2");
    assert_eq!(thread("exactly-13-by", 7), "exactly-13-by-7");
    assert_eq!(thread("a-long-service-name", 7), "a-long-servic-7");
    assert_eq!(thread("a-long-service-name", 127), "a-long-serv-127");
    // Cut between characters, not inside one.
    assert_eq!(thread("ééééééé", 0), "éééééé-0");
    assert_eq!(slot("a-long-service-name", 127), "a-long-service-name-127");
}

#[test]
fn a_name_must_be_one_a_thread_can_have() {
    assert!(check("api").is_ok());
    assert!(matches!(check(""), Err(Error::Config(_))));
    assert!(matches!(check("a\0b"), Err(Error::Config(_))));
}
