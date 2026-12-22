use super::*;

/// CPUs `0..n` on `nodes` NUMA nodes of equal size, with `threads`
/// hyperthreads per physical core numbered Linux's usual way: the first
/// thread of every physical core first (0..n/threads), then their siblings.
fn machine(n: usize, nodes: usize, threads: usize) -> Vec<Cpu> {
    let physical_cores = n / threads;
    let per_node = physical_cores / nodes;
    (0..n)
        .map(|id| {
            let physical = id % physical_cores;
            Cpu {
                id,
                physical,
                node: physical / per_node,
            }
        })
        .collect()
}

fn cpus(placement: &SlotPlacement, slots: usize, allowed: &[Cpu]) -> Vec<usize> {
    assign(placement, slots, allowed).expect("assigns").cpus
}

#[test]
fn unpinned_is_the_default() {
    assert_eq!(SlotPlacement::default(), SlotPlacement::Unpinned);
    let plan = plan(&SlotPlacement::Unpinned, 3).expect("unpinned always plans");
    assert_eq!(plan, vec![None, None, None]);
    let assignment = assign(&SlotPlacement::Unpinned, 3, &[]).expect("nothing to check");
    assert!(assignment.cpus.is_empty());
}

#[test]
fn physical_cores_come_before_siblings() {
    // 4 physical cores with 2 threads each, one node: 0-3, siblings 4-7.
    let allowed = machine(8, 1, 2);
    for placement in [SlotPlacement::Spread, SlotPlacement::Pack] {
        let four = assign(&placement, 4, &allowed).expect("fits");
        assert_eq!(four.cpus, vec![0, 1, 2, 3], "{placement:?}");
        assert!(!four.siblings);
        let six = assign(&placement, 6, &allowed).expect("fits");
        assert_eq!(six.cpus, vec![0, 1, 2, 3, 4, 5], "{placement:?}");
        assert!(six.siblings, "two slots share a physical core");
    }
}

#[test]
fn spread_takes_numa_nodes_in_turn() {
    // 2 nodes of 4 physical cores with 2 threads: node 0 has physical
    // 0-3 (siblings 8-11), node 1 has 4-7 (siblings 12-15).
    let allowed = machine(16, 2, 2);
    assert_eq!(cpus(&SlotPlacement::Spread, 4, &allowed), vec![0, 4, 1, 5]);
    assert_eq!(
        cpus(&SlotPlacement::Spread, 10, &allowed),
        vec![0, 4, 1, 5, 2, 6, 3, 7, 8, 12]
    );
}

#[test]
fn pack_fills_one_numa_node_first() {
    let allowed = machine(16, 2, 2);
    assert_eq!(cpus(&SlotPlacement::Pack, 4, &allowed), vec![0, 1, 2, 3]);
    assert_eq!(
        cpus(&SlotPlacement::Pack, 10, &allowed),
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
    );
}

#[test]
fn pack_starts_on_the_largest_node() {
    // A cpuset with 1 CPU of node 0 and 3 of node 1.
    let allowed: Vec<Cpu> = [(0, 0), (4, 1), (5, 1), (6, 1)]
        .into_iter()
        .map(|(id, node)| Cpu {
            id,
            physical: id,
            node,
        })
        .collect();
    assert_eq!(cpus(&SlotPlacement::Pack, 3, &allowed), vec![4, 5, 6]);
    assert_eq!(cpus(&SlotPlacement::Spread, 3, &allowed), vec![0, 4, 5]);
}

#[test]
fn only_allowed_cpus_are_used() {
    // A cpuset of CPUs 2, 3 and 6 on a 2-thread machine: 2 and 6 are
    // siblings.
    let allowed: Vec<Cpu> = machine(8, 1, 2)
        .into_iter()
        .filter(|cpu| [2, 3, 6].contains(&cpu.id))
        .collect();
    let two = assign(&SlotPlacement::Spread, 2, &allowed).expect("fits");
    assert_eq!(two.cpus, vec![2, 3]);
    assert!(!two.siblings);
    assert_eq!(cpus(&SlotPlacement::Pack, 3, &allowed), vec![2, 3, 6]);
}

#[test]
fn more_slots_than_cpus_is_refused() {
    let allowed = machine(4, 1, 1);
    for placement in [SlotPlacement::Spread, SlotPlacement::Pack] {
        let error = assign(&placement, 5, &allowed).expect_err("too many slots");
        assert!(error.contains("5 slots"), "{error}");
        assert!(error.contains("0,1,2,3"), "{error}");
    }
}

#[test]
fn an_explicit_list_is_checked() {
    let allowed = machine(8, 1, 2);
    let ok = assign(&SlotPlacement::Explicit(vec![3, 1]), 2, &allowed).expect("valid");
    assert_eq!(ok.cpus, vec![3, 1]);
    assert!(!ok.siblings);
    let siblings = assign(&SlotPlacement::Explicit(vec![1, 5]), 2, &allowed).expect("valid");
    assert!(siblings.siblings, "1 and 5 are siblings");
    let short = assign(&SlotPlacement::Explicit(vec![1]), 2, &allowed).expect_err("short");
    assert!(short.contains("one CPU per slot"), "{short}");
    let outside = assign(&SlotPlacement::Explicit(vec![1, 9]), 2, &allowed).expect_err("CPU 9");
    assert!(outside.contains("CPU 9"), "{outside}");
    let twice = assign(&SlotPlacement::Explicit(vec![2, 2]), 2, &allowed).expect_err("twice");
    assert!(twice.contains("listed twice"), "{twice}");
}

#[cfg(all(target_os = "linux", not(compio_sim)))]
mod linux {
    use std::fs;

    use super::super::topology::{
        allowed_cpus, cpu_quota, describe, parse_cpu_list, parse_cpu_max, quota_under,
    };
    use super::*;

    /// A scratch directory under the target dir, removed when dropped.
    struct Scratch(std::path::PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("grpc-compio-cpus-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("scratch dir");
            Scratch(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn cpu_lists_parse() {
        assert_eq!(
            parse_cpu_list("0-3,8,10-11\n"),
            Some(vec![0, 1, 2, 3, 8, 10, 11])
        );
        assert_eq!(parse_cpu_list("5"), Some(vec![5]));
        assert_eq!(parse_cpu_list(""), Some(vec![]));
        assert_eq!(parse_cpu_list("3-1"), None);
        assert_eq!(parse_cpu_list("a"), None);
        assert_eq!(parse_cpu_list("1-b"), None);
    }

    #[test]
    fn cpu_max_parses() {
        assert_eq!(parse_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cpu_max("200000 100000\n"), Some(2.0));
        assert_eq!(parse_cpu_max("50000"), Some(0.5));
        assert_eq!(parse_cpu_max("1 0"), None);
        assert_eq!(parse_cpu_max(""), None);
    }

    #[test]
    fn sysfs_topology_is_read() {
        let sysfs = Scratch::new("sysfs");
        let cpu5 = sysfs.0.join("cpu5");
        fs::create_dir_all(cpu5.join("topology")).unwrap();
        fs::create_dir_all(cpu5.join("node1")).unwrap();
        fs::write(cpu5.join("topology/thread_siblings_list"), "1,5\n").unwrap();
        assert_eq!(
            describe(&sysfs.0, 5),
            Cpu {
                id: 5,
                physical: 1,
                node: 1
            }
        );
        // Nothing known: its own physical core, on node 0.
        assert_eq!(
            describe(&sysfs.0, 7),
            Cpu {
                id: 7,
                physical: 7,
                node: 0
            }
        );
    }

    #[test]
    fn the_smallest_quota_on_the_cgroup_path_wins() {
        let root = Scratch::new("cgroup");
        let leaf = root.0.join("a/b");
        fs::create_dir_all(&leaf).unwrap();
        fs::write(root.0.join("a/cpu.max"), "150000 100000\n").unwrap();
        fs::write(leaf.join("cpu.max"), "max 100000\n").unwrap();
        assert_eq!(quota_under(&root.0, "/a/b"), Some(1.5));
        fs::write(leaf.join("cpu.max"), "50000 100000\n").unwrap();
        assert_eq!(quota_under(&root.0, "/a/b"), Some(0.5));
        assert_eq!(quota_under(&root.0, "/"), None);
    }

    #[test]
    fn the_process_cpus_are_found() {
        let allowed = allowed_cpus().expect("affinity");
        assert!(!allowed.is_empty());
        // Whatever the machine has, the quota reads without failing.
        let _ = cpu_quota();
    }

    #[test]
    fn pinning_plans_from_the_allowed_cpus() {
        let allowed = allowed_cpus().expect("affinity");
        let first = allowed[0].id;
        assert_eq!(
            plan(&SlotPlacement::Explicit(vec![first]), 1).expect("allowed"),
            vec![Some(first)]
        );
        assert_eq!(plan(&SlotPlacement::Spread, 1).expect("one CPU").len(), 1);
        let error = plan(&SlotPlacement::Pack, allowed.len() + 1).expect_err("too many");
        assert!(matches!(error, Error::Config(_)), "{error}");
    }

    /// The pin is compio's (`thread_affinity`), checked afterwards: a CPU
    /// the process may run on pins the thread to it alone; one it may not
    /// run on leaves the thread unpinned, and the check says so.
    #[test]
    fn a_runtime_pinned_to_a_cpu_is_checked() {
        let allowed = allowed_cpus().expect("affinity");
        let cpu = allowed[0].id;
        let outside = allowed.last().expect("one CPU").id + 1;
        std::thread::spawn(move || {
            crate::rt::block_on_pinned(Some(cpu), |pinned| async move {
                pinned.expect("pins");
                assert_eq!(rustix::thread::sched_getcpu(), cpu);
            });
        })
        .join()
        .unwrap();
        std::thread::spawn(move || {
            crate::rt::block_on_pinned(Some(outside), |pinned| async move {
                let error = pinned.expect_err("not a CPU it may run on");
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
                assert!(
                    error.to_string().contains(&format!("CPU {outside}")),
                    "{error}"
                );
            });
        })
        .join()
        .unwrap();
        crate::rt::block_on_pinned(None, |pinned| async move {
            pinned.expect("nothing to pin");
        });
    }
}

/// Off Linux a pinned placement plans CPUs `0..n` and doesn't fail; compio
/// pins as well as the platform allows (a hint on macOS).
#[cfg(not(any(target_os = "linux", compio_sim)))]
#[test]
fn pinning_off_linux_is_best_effort() {
    let cpus = plan(&SlotPlacement::Spread, 1).expect("best effort");
    assert_eq!(cpus, vec![Some(0)]);
    std::thread::spawn(|| {
        crate::rt::block_on_pinned(Some(0), |pinned| async move {
            pinned.expect("best effort never fails");
        });
    })
    .join()
    .unwrap();
}
