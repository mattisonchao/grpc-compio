use super::*;

const S: Duration = Duration::from_secs(1);

#[test]
fn options_apply_in_order() {
    assert_eq!(plan(["error-code-14"], 0, "h"), [Step::Fail(14)]);
    assert_eq!(
        plan(["sleep-2,error-code-2"], 0, "h"),
        [Step::Sleep(2 * S), Step::Fail(2)]
    );
    assert_eq!(plan(["error-code-2, sleep-2"], 0, "h"), [Step::Fail(2)]);
    assert_eq!(plan(["keep-open,error-code-2"], 0, "h"), [Step::KeepOpen]);
    // Several header values run one after another.
    assert_eq!(
        plan(["sleep-1", "error-code-5"], 0, "h"),
        [Step::Sleep(S), Step::Fail(5)]
    );
    assert_eq!(plan([], 0, "h"), []);
}

#[test]
fn succeed_on_retry_attempt() {
    let behavior = ["succeed-on-retry-attempt-2,error-code-14"];
    assert_eq!(plan(behavior, 0, "h"), [Step::Fail(14)]);
    assert_eq!(plan(behavior, 1, "h"), [Step::Fail(14)]);
    assert_eq!(plan(behavior, 2, "h"), []);
    assert_eq!(plan(["succeed-on-retry-attempt-1,sleep-30"], 1, "h"), []);
    assert_eq!(
        plan(["succeed-on-retry-attempt-1,sleep-30"], 0, "h"),
        [Step::Sleep(30 * S)]
    );
}

#[test]
fn hostname_prefix() {
    assert_eq!(plan(["hostname=a error-code-2"], 0, "a"), [Step::Fail(2)]);
    assert_eq!(plan(["hostname=a error-code-2"], 0, "b"), []);
    assert_eq!(
        plan(["hostname=a error-code-2,error-code-3"], 0, "b"),
        [Step::Fail(3)]
    );
}

#[test]
fn unknown_options_are_ignored() {
    assert_eq!(
        plan(["nope,sleep-x,error-code-y,error-code-4"], 0, "h"),
        [Step::Fail(4)]
    );
}
