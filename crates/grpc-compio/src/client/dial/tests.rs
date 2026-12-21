use std::cell::RefCell;
use std::time::Duration;

use super::*;
use crate::{Status, rt};

#[test]
fn an_attempt_that_fails_after_the_next_started_leaves_the_race_to_it() {
    rt::test(|| async {
        let first: SocketAddr = "192.0.2.1:1".parse().unwrap();
        let second: SocketAddr = "192.0.2.2:1".parse().unwrap();
        let delay = Duration::from_millis(20);
        let started = RefCell::new(Vec::new());
        // The first attempt outlasts the delay, so the second starts on the
        // timer; only then does the first fail, while the second still
        // runs, and the race waits for the second.
        let won = race(&[first, second], delay, |address| {
            started.borrow_mut().push(address);
            let started = &started;
            async move {
                if address == first {
                    while started.borrow().len() < 2 {
                        rt::sleep(Duration::from_millis(5)).await;
                    }
                    Err(Status::unavailable("the first fails late"))
                } else {
                    rt::sleep(Duration::from_millis(50)).await;
                    Ok(address)
                }
            }
        })
        .await;
        assert_eq!(won.unwrap(), second);
        assert_eq!(started.into_inner(), [first, second]);
    });
}
