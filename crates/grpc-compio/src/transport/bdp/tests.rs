use std::time::Duration;

use super::*;

/// HTTP/2's default window, the smallest a connection starts with.
const INITIAL_WINDOW: u32 = 65_535;

/// One round trip in which `bytes` arrive, `rtt` long. Returns the new
/// window, if any.
fn round(bdp: &mut Bdp, total: &mut u64, now: &mut Instant, bytes: u64, rtt: u64) -> Option<u32> {
    *total += MIN_START;
    assert!(bdp.on_read(*total, *now, true), "a ping starts the round");
    *total += bytes - MIN_START;
    assert!(!bdp.on_read(*total, *now, true), "one ping at a time");
    *now += Duration::from_millis(rtt);
    bdp.on_pong(*now)
}

#[test]
fn a_full_window_grows_to_twice_the_sample() {
    let mut bdp = Bdp::new(INITIAL_WINDOW);
    let (mut total, mut now) = (0, Instant::now());
    // A round trip that fills the window: it doubles.
    assert_eq!(
        round(&mut bdp, &mut total, &mut now, 60_000, 10),
        Some(120_000)
    );
    assert_eq!(bdp.window(), 120_000);
    // Again.
    assert_eq!(
        round(&mut bdp, &mut total, &mut now, 100_000, 10),
        Some(200_000)
    );
}

#[test]
fn a_window_that_is_not_full_stays() {
    let mut bdp = Bdp::new(INITIAL_WINDOW);
    let (mut total, mut now) = (0, Instant::now());
    assert_eq!(round(&mut bdp, &mut total, &mut now, 30_000, 10), None);
    assert_eq!(bdp.window(), INITIAL_WINDOW);
}

#[test]
fn lower_bandwidth_than_seen_does_not_grow() {
    let mut bdp = Bdp::new(INITIAL_WINDOW);
    let (mut total, mut now) = (0, Instant::now());
    // A fast round: below the fill mark, but sets the bandwidth bar.
    assert_eq!(round(&mut bdp, &mut total, &mut now, 40_000, 1), None);
    // A slower one that fills the window: the link is not the limit.
    assert_eq!(round(&mut bdp, &mut total, &mut now, 50_000, 100), None);
}

#[test]
fn growth_stops_at_the_cap() {
    let mut bdp = Bdp::new(INITIAL_WINDOW);
    let (mut total, mut now) = (0, Instant::now());
    let mut window = INITIAL_WINDOW;
    for _ in 0..20 {
        if let Some(w) = round(&mut bdp, &mut total, &mut now, u64::from(window), 10) {
            window = w;
        }
        if window == MAX_WINDOW {
            break;
        }
    }
    assert_eq!(window, MAX_WINDOW);
    // No more pings once at the cap.
    assert!(!bdp.on_read(total + 10, now, true));
}

#[test]
fn a_configured_window_only_grows() {
    // The 1 MiB default: a round that doesn't fill it leaves it, as a
    // fast local link does, and one that does grows it.
    let mut bdp = Bdp::new(1 << 20);
    let (mut total, mut now) = (0, Instant::now());
    assert_eq!(round(&mut bdp, &mut total, &mut now, 60_000, 1), None);
    assert_eq!(bdp.window(), 1 << 20);
    assert_eq!(
        round(&mut bdp, &mut total, &mut now, 900_000, 20),
        Some(1_800_000)
    );
}

#[test]
fn waits_while_another_ping_is_out_and_ignores_stray_pongs() {
    let mut bdp = Bdp::new(INITIAL_WINDOW);
    let now = Instant::now();
    assert!(!bdp.on_read(1000, now, false));
    assert!(!bdp.pinging());
    assert_eq!(bdp.on_pong(now), None, "no BDP ping out");
    assert!(
        !bdp.on_read(1017, now, true),
        "a PING ACK alone starts nothing"
    );
    assert!(bdp.on_read(2000, now, true));
    assert!(bdp.pinging());
    assert!(!bdp.on_read(2000, now, true), "nothing new");
}
