//! The machine's CPUs on Linux: the ones this process may run on, their
//! physical cores and NUMA nodes (from sysfs), the cgroup CPU quota, and
//! pinning a thread.

use std::fs;
use std::io;
use std::path::Path;

use rustix::thread::CpuSet;

use super::Cpu;

/// The CPUs this process may run on (its affinity mask), with their
/// topology. A CPU whose topology sysfs doesn't show is its own physical
/// core, on node 0.
pub(super) fn allowed_cpus() -> io::Result<Vec<Cpu>> {
    let set = rustix::thread::sched_getaffinity(None)?;
    let cpus = (0..CpuSet::MAX_CPU)
        .filter(|&id| set.is_set(id))
        .map(|id| describe(Path::new("/sys/devices/system/cpu"), id))
        .collect();
    Ok(cpus)
}

/// CPU `id` as `sysfs` (`/sys/devices/system/cpu`) describes it.
pub(super) fn describe(sysfs: &Path, id: usize) -> Cpu {
    let dir = sysfs.join(format!("cpu{id}"));
    let physical = fs::read_to_string(dir.join("topology/thread_siblings_list"))
        .ok()
        .and_then(|siblings| parse_cpu_list(&siblings))
        .and_then(|siblings| siblings.into_iter().min())
        .unwrap_or(id);
    let node = fs::read_dir(&dir)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let name = entry.ok()?.file_name();
            name.to_str()?.strip_prefix("node")?.parse::<usize>().ok()
        })
        .min()
        .unwrap_or(0);
    Cpu { id, physical, node }
}

/// A kernel CPU list such as `0-3,8,10-11`.
pub(super) fn parse_cpu_list(text: &str) -> Option<Vec<usize>> {
    let mut cpus = Vec::new();
    for part in text.trim().split(',').filter(|part| !part.is_empty()) {
        match part.split_once('-') {
            Some((first, last)) => {
                let (first, last) = (first.parse::<usize>().ok()?, last.parse::<usize>().ok()?);
                if first > last {
                    return None;
                }
                cpus.extend(first..=last);
            }
            None => cpus.push(part.parse().ok()?),
        }
    }
    Some(cpus)
}

/// The CPU quota of this process's cgroup (v2), in CPUs: the smallest
/// `cpu.max` of its cgroup and the ones above it. `None` without a quota.
pub(super) fn cpu_quota() -> Option<f64> {
    let cgroups = fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroups.lines().find_map(|line| line.strip_prefix("0::"))?;
    quota_under(Path::new("/sys/fs/cgroup"), path)
}

/// The smallest `cpu.max` quota on the way from cgroup `path` up to the
/// root, under the cgroup2 mount `root`.
pub(super) fn quota_under(root: &Path, path: &str) -> Option<f64> {
    let mut quota: Option<f64> = None;
    let mut dir = root.join(path.trim().trim_start_matches('/'));
    loop {
        if let Some(here) = fs::read_to_string(dir.join("cpu.max"))
            .ok()
            .and_then(|max| parse_cpu_max(&max))
        {
            quota = Some(quota.map_or(here, |quota| quota.min(here)));
        }
        if dir == root || !dir.pop() || !dir.starts_with(root) {
            return quota;
        }
    }
}

/// A cgroup `cpu.max` (`max 100000`, or `200000 100000` for two CPUs), in
/// CPUs; `None` without a quota.
pub(super) fn parse_cpu_max(text: &str) -> Option<f64> {
    let mut fields = text.split_whitespace();
    let quota = fields.next()?.parse::<f64>().ok()?;
    let period = fields
        .next()
        .map_or(Some(100_000.0), |period| period.parse::<f64>().ok())?;
    (period > 0.0).then(|| quota / period)
}

/// Pins the calling thread to `cpu`.
pub(super) fn pin_current_thread(cpu: usize) -> io::Result<()> {
    if cpu >= CpuSet::MAX_CPU {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "CPU {cpu} is past the largest CPU set ({})",
                CpuSet::MAX_CPU
            ),
        ));
    }
    let mut set = CpuSet::new();
    set.set(cpu);
    rustix::thread::sched_setaffinity(None, &set)?;
    Ok(())
}
