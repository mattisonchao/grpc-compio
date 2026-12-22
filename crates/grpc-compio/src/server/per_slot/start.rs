use super::*;

impl PerSlot {
    /// The slots, each with its CPU, and the CPUs: checked before anything
    /// binds.
    pub(super) fn slots(&self) -> Result<(Vec<Slot>, PerSlotStats), Error> {
        let cpus = self.plan()?;
        let slots = new_slots(&cpus)?;
        let stats = PerSlotStats::new(slots[0].slot_group().clone(), cpus.into());
        Ok((slots, stats))
    }

    /// Each slot's CPU, checked before anything binds.
    pub(super) fn plan(&self) -> Result<Vec<Option<usize>>, Error> {
        if self.slots == 0 {
            return Err(Error::Config(
                "a per-slot server needs at least one slot".to_owned(),
            ));
        }
        check_slots(self.slots)?;
        cpus::plan(&self.placement, self.slots)
    }
}

/// A new group of slots, slot `i` on `cpus[i]`.
pub(in crate::server) fn new_slots(cpus: &[Option<usize>]) -> Result<Vec<Slot>, Error> {
    let count = u32::try_from(cpus.len())
        // coverage: unreachable (a plan has a CPU per slot, and 2^32 slots can't be planned)
        .map_err(|_| Error::Config(format!("{} slots is too many", cpus.len())))?;
    Ok(Slot::group(count)
        .zip(cpus)
        .map(|(slot, &cpu)| slot.with_cpu(cpu))
        .collect())
}
