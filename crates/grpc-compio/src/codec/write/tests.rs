use super::*;

#[test]
fn a_message_converts_with_the_defaults() {
    let outgoing: Outgoing<u32> = 7.into();
    assert_eq!(outgoing.into_parts(), (7, WriteOptions::new()));
}

#[test]
fn response_items_carry_their_options() {
    let last = WriteOptions::new().last_message(true);
    let with: Result<Outgoing<u32>, Status> = Ok(Outgoing::new(1, last));
    assert_eq!(with.into_outgoing().unwrap().into_parts(), (1, last));
    let plain: Result<u32, Status> = Ok(2);
    assert_eq!(
        ResponseItem::<u32>::into_outgoing(plain)
            .unwrap()
            .into_parts(),
        (2, WriteOptions::new())
    );
    let err: Result<u32, Status> = Err(Status::aborted("stop"));
    assert!(ResponseItem::<u32>::into_outgoing(err).is_err());
}
