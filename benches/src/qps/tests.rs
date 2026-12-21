use super::*;

#[test]
fn cpu_time_moves() {
    let start = Times::now();
    // Burn a little CPU.
    let mut x = 0u64;
    for i in 0..50_000_000u64 {
        x = x.wrapping_mul(31).wrapping_add(i);
    }
    assert_ne!(x, 1);
    let (wall, user, system) = start.since();
    assert!(wall > 0.0);
    assert!(user >= 0.0 && system >= 0.0);
    // On Linux the burn shows as user or system time.
    if cfg!(target_os = "linux") {
        assert!(user + system > 0.0, "{user} {system}");
    }
}
