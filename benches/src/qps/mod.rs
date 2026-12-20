//! A benchmark worker for gRPC's benchmark driver (`qps_json_driver` from
//! gRPC C++): it serves `grpc.testing.WorkerService`, and on the driver's
//! word starts a `BenchmarkService` server or a load-generating client with
//! grpc-compio, and reports their statistics. The same driver runs C++'s
//! (and other languages') workers, so the scenarios compare like with like.

pub mod client;
pub mod histogram;
pub mod server;
pub mod worker;

#[allow(missing_docs, clippy::all)]
pub mod pb {
    grpc_compio::include_proto!("grpc.testing");
}

use std::time::Instant;

/// Wall-clock and CPU time of this process, to report the change since a
/// reset as the driver expects.
#[derive(Debug, Clone, Copy)]
pub struct Times {
    wall: Instant,
    user: f64,
    system: f64,
    /// The machine's total and idle CPU time, in ticks.
    machine: (u64, u64),
}

impl Times {
    /// The times now.
    pub fn now() -> Self {
        let (user, system) = cpu_seconds();
        Times {
            wall: Instant::now(),
            user,
            system,
            machine: machine_cpu(),
        }
    }

    /// Seconds of wall-clock, user and system time since `self`.
    pub fn since(&self) -> (f64, f64, f64) {
        let now = Times::now();
        (
            now.wall.duration_since(self.wall).as_secs_f64(),
            now.user - self.user,
            now.system - self.system,
        )
    }

    /// Ticks of the machine's CPU time and idle time since `self`, as
    /// `/proc/stat` counts them (zero where there is none).
    pub fn machine_since(&self) -> (u64, u64) {
        let (total, idle) = machine_cpu();
        (
            total.saturating_sub(self.machine.0),
            idle.saturating_sub(self.machine.1),
        )
    }
}

/// User and system CPU seconds of this process, from `/proc/self/stat`
/// (Linux; zero elsewhere).
fn cpu_seconds() -> (f64, f64) {
    // Fields 14 and 15 are utime and stime, in clock ticks of 1/100 s
    // (USER_HZ). The command name (field 2) may hold spaces: count from the
    // last ')'.
    let Ok(stat) = std::fs::read_to_string("/proc/self/stat") else {
        return (0.0, 0.0);
    };
    let Some((_, rest)) = stat.rsplit_once(')') else {
        return (0.0, 0.0);
    };
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let ticks = |i: usize| {
        fields
            .get(i)
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    };
    (ticks(11) / 100.0, ticks(12) / 100.0)
}

/// The machine's total and idle (idle plus iowait) CPU ticks, from the
/// `cpu` line of `/proc/stat`.
fn machine_cpu() -> (u64, u64) {
    let Ok(stat) = std::fs::read_to_string("/proc/stat") else {
        return (0, 0);
    };
    let Some(line) = stat.lines().find(|l| l.starts_with("cpu ")) else {
        return (0, 0);
    };
    let ticks: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|v| v.parse().ok())
        .collect();
    let idle = ticks.get(3).copied().unwrap_or(0) + ticks.get(4).copied().unwrap_or(0);
    (ticks.iter().sum(), idle)
}

/// How many cores this machine has.
pub fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

#[cfg(test)]
mod tests {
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
        // On Linux the burn shows as user or system time. Not under
        // compio-sim, whose simulated process accounts no CPU time.
        if cfg!(all(target_os = "linux", not(compio_sim))) {
            assert!(user + system > 0.0, "{user} {system}");
        }
    }
}
