//! Which CPU each core of a per-core server runs on: [`CpuPlacement`], the
//! plan that maps cores to CPUs. compio pins each core's thread as its
//! runtime is built (`rt::block_on_pinned`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::transport::Error;

#[cfg(all(target_os = "linux", not(compio_sim)))]
mod topology;

/// Where the cores of a per-core server run: on any CPU the kernel picks,
/// or each pinned to a CPU of its own. Set with
/// [`PerCore::cpu_placement`](crate::server::PerCore::cpu_placement).
///
/// The pinned placements choose from the CPUs the process may run on (its
/// affinity mask, so a container's cpuset is respected), give every core a
/// CPU of its own, and fail with [`Error::Config`] before anything binds
/// when there aren't enough. Each core's runtime is built with compio's
/// `thread_affinity` set to its CPU, so the thread is pinned before the
/// io_uring driver exists, and the driver's kernel workers share the core's
/// CPU on purpose: the work they do is that core's. On Linux the pin is
/// checked once the runtime is built, and a core whose thread may run
/// anywhere else fails to start ([`PerCore::start`](crate::server::PerCore::start)
/// returns the error; the core never binds). Elsewhere pinning is best
/// effort: the plan assumes CPUs `0..n` with no topology, macOS takes the
/// CPU as an affinity hint, and nothing fails. Under `--cfg compio_sim` the
/// cores are simulated and placement does nothing.
///
/// Pinning keeps each core's caches and NUMA memory local, and makes the
/// kernel's connection steering (reuseport, the HTTP/3 steering program)
/// match the CPU that serves. It pays off on dedicated CPUs or cpusets,
/// multi-NUMA machines, and with steering; it helps little, or hurts, under
/// a CPU quota alone or on a shared, overloaded machine. Pinning doesn't
/// reserve a CPU: other processes still run there unless the CPUs are
/// isolated. See the `server` skill for the numbers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CpuPlacement {
    /// The kernel schedules each core's thread freely (the default).
    #[default]
    Unpinned,
    /// Each core on a distinct physical core, spread across NUMA nodes in
    /// turn: the most memory bandwidth. Hyperthread siblings are used only
    /// once every physical core has a core, with a warning.
    Spread,
    /// Each core on a distinct physical core, on as few NUMA nodes as
    /// possible: the cheapest calls between cores (`route_by`).
    /// Hyperthread siblings are used only once every physical core has a
    /// core, with a warning.
    Pack,
    /// Core `i` on CPU `cpus[i]`. The list has one CPU per core, with no
    /// duplicates, each one the process may run on. Use it to leave CPUs to
    /// network interrupts, or to give the cores that `route_by` sends
    /// control work to CPUs of their own.
    Explicit(Vec<usize>),
}

/// One CPU the process may run on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Cpu {
    /// Its number.
    pub(super) id: usize,
    /// Its physical core: the lowest CPU among its hyperthread siblings.
    pub(super) physical: usize,
    /// Its NUMA node.
    pub(super) node: usize,
}

/// The CPUs of the cores, from [`assign`].
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Assignment {
    pub(super) cpus: Vec<usize>,
    /// Some cores share a physical core with another (hyperthread
    /// siblings).
    pub(super) siblings: bool,
}

/// The CPU of each of `cores` cores under `placement`: `None` for every
/// core when it is unpinned (or simulated). Logs the plan, and warns when
/// a CPU quota makes pinning moot.
pub(super) fn plan(placement: &CpuPlacement, cores: usize) -> Result<Vec<Option<usize>>, Error> {
    if cfg!(compio_sim) || *placement == CpuPlacement::Unpinned {
        // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
        tracing::info!(
            cores,
            pinned = 0,
            ?placement,
            "per-core server: cores unpinned"
        );
        return Ok(vec![None; cores]);
    }
    let allowed = allowed_cpus()?;
    let assignment = assign(placement, cores, &allowed).map_err(Error::Config)?;
    if assignment.siblings {
        // coverage: unreachable (platform: needs fewer physical cores than the cores asked for)
        tracing::warn!(
            cores,
            ?placement,
            "per-core server: more cores than physical cores, some share one as hyperthread siblings"
        );
    }
    #[cfg(all(target_os = "linux", not(compio_sim)))]
    if let Some(quota) = topology::cpu_quota() {
        // coverage: unreachable (platform: needs a cgroup CPU quota smaller than the cpuset)
        if quota < allowed.len() as f64 {
            tracing::warn!(
                quota,
                allowed = allowed.len(),
                "per-core server: the cgroup CPU quota (cpu.max) is smaller than the CPUs it may use; \
                 pinned cores get throttled, and pinning helps little"
            );
        }
    }
    // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
    tracing::info!(
        cores,
        pinned = assignment.cpus.len(),
        cpus = ?assignment.cpus,
        ?placement,
        "per-core server: cores pinned"
    );
    Ok(assignment.cpus.into_iter().map(Some).collect())
}

/// The CPUs this process may run on: on Linux its affinity mask, with each
/// CPU's topology from sysfs; elsewhere CPUs `0..n` for the `n` the standard
/// library reports, each its own physical core on node 0 (the pin there is
/// best effort anyway).
fn allowed_cpus() -> Result<Vec<Cpu>, Error> {
    #[cfg(all(target_os = "linux", not(compio_sim)))]
    {
        // coverage: unreachable (os: sched_getaffinity on the calling thread fails)
        topology::allowed_cpus().map_err(|error| {
            Error::Config(format!(
                "can't read the CPUs this process may run on: {error}"
            ))
        })
    }
    #[cfg(not(all(target_os = "linux", not(compio_sim))))]
    {
        let count = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        Ok((0..count)
            .map(|id| Cpu {
                id,
                physical: id,
                node: 0,
            })
            .collect())
    }
}

/// The CPUs of `cores` cores under a pinned `placement`, chosen from
/// `allowed`, or why it can't be done.
pub(super) fn assign(
    placement: &CpuPlacement,
    cores: usize,
    allowed: &[Cpu],
) -> Result<Assignment, String> {
    match placement {
        CpuPlacement::Explicit(cpus) => explicit(cpus, cores, allowed),
        CpuPlacement::Spread | CpuPlacement::Pack => {
            if cores > allowed.len() {
                return Err(format!(
                    "{cores} cores, but this process may run on only {} CPUs ({}); \
                     a pinned core needs a CPU of its own",
                    allowed.len(),
                    list(allowed.iter().map(|cpu| cpu.id)),
                ));
            }
            Ok(by_topology(
                *placement == CpuPlacement::Spread,
                cores,
                allowed,
            ))
        }
        CpuPlacement::Unpinned => Ok(Assignment {
            cpus: Vec::new(),
            siblings: false,
        }),
    }
}

/// [`CpuPlacement::Explicit`]'s list, checked.
fn explicit(cpus: &[usize], cores: usize, allowed: &[Cpu]) -> Result<Assignment, String> {
    if cpus.len() != cores {
        return Err(format!(
            "an explicit CPU list needs one CPU per core: {cores} cores, {} CPUs",
            cpus.len()
        ));
    }
    let mut seen = BTreeSet::new();
    let mut physical = BTreeSet::new();
    for &id in cpus {
        let Some(cpu) = allowed.iter().find(|cpu| cpu.id == id) else {
            return Err(format!(
                "CPU {id} isn't one this process may run on ({})",
                list(allowed.iter().map(|cpu| cpu.id))
            ));
        };
        if !seen.insert(id) {
            return Err(format!(
                "CPU {id} is listed twice; each core needs a CPU of its own"
            ));
        }
        physical.insert(cpu.physical);
    }
    Ok(Assignment {
        cpus: cpus.to_vec(),
        siblings: physical.len() < cpus.len(),
    })
}

/// [`CpuPlacement::Spread`] (`spread`) or [`CpuPlacement::Pack`]: the first
/// CPU of each physical core, then the siblings, with the NUMA nodes in
/// turn (spread) or one after another, largest first (pack).
fn by_topology(spread: bool, cores: usize, allowed: &[Cpu]) -> Assignment {
    // node -> physical core -> its CPUs, all in order.
    let mut nodes: BTreeMap<usize, BTreeMap<usize, Vec<usize>>> = BTreeMap::new();
    for cpu in allowed {
        nodes
            .entry(cpu.node)
            .or_default()
            .entry(cpu.physical)
            .or_default()
            .push(cpu.id);
    }
    let mut nodes: Vec<Vec<Vec<usize>>> = nodes
        .into_values()
        .map(|physical| {
            physical
                .into_values()
                .map(|mut cpus| {
                    cpus.sort_unstable();
                    cpus
                })
                .collect()
        })
        .collect();
    if !spread {
        // The largest node first, so few cores fit on one; stable, so equal
        // nodes keep their order.
        nodes.sort_by_key(|node| std::cmp::Reverse(node.len()));
    }
    let physical_cores: usize = nodes.iter().map(Vec::len).sum();
    let deepest = nodes
        .iter()
        .flatten()
        .map(Vec::len)
        .max()
        .unwrap_or_default();
    let mut order = Vec::with_capacity(allowed.len());
    // Rank 0 is the first CPU of every physical core, rank 1 its first
    // sibling, and so on.
    for rank in 0..deepest {
        let per_node: Vec<Vec<usize>> = nodes
            .iter()
            .map(|node| {
                node.iter()
                    .filter_map(|cpus| cpus.get(rank).copied())
                    .collect()
            })
            .collect();
        if spread {
            let widest = per_node.iter().map(Vec::len).max().unwrap_or_default();
            for index in 0..widest {
                order.extend(per_node.iter().filter_map(|cpus| cpus.get(index).copied()));
            }
        } else {
            order.extend(per_node.into_iter().flatten());
        }
    }
    order.truncate(cores);
    Assignment {
        cpus: order,
        siblings: cores > physical_cores,
    }
}

/// CPU numbers as a comma-separated list.
fn list(cpus: impl Iterator<Item = usize>) -> String {
    cpus.map(|cpu| cpu.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests;
