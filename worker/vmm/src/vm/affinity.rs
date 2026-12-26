//! On heterogeneous hosts such as GB10, KVM reports the boot CPU's MIDR to
//! userspace but guest code can see the executing CPU's MIDR. Linux can
//! refuse to start a second CPU that needs a different erratum workaround.
//! Keep local vCPU threads on the model KVM reported, within the inherited
//! affinity. Other VMM threads and cluster machines keep their own placement.
use nix::sched::{CpuSet, sched_getaffinity};
use nix::unistd::Pid;

fn midr(cpu: usize) -> Option<u64> {
    let value = std::fs::read_to_string(format!(
        "/sys/devices/system/cpu/cpu{cpu}/regs/identification/midr_el1"
    ))
    .ok()?;
    u64::from_str_radix(value.trim().trim_start_matches("0x"), 16).ok()
}

pub(super) fn local(expected: Option<u64>) -> anyhow::Result<Option<CpuSet>> {
    let Some(expected) = expected else {
        return Ok(None);
    };
    select(expected, sched_getaffinity(Pid::from_raw(0))?, midr)
}

fn select(
    expected: u64,
    allowed: CpuSet,
    read: impl Fn(usize) -> Option<u64>,
) -> anyhow::Result<Option<CpuSet>> {
    let mut matching = CpuSet::new();
    let mut different = false;
    for cpu in 0..CpuSet::count() {
        if !allowed.is_set(cpu)? {
            continue;
        }
        match read(cpu) {
            Some(value) if value == expected => matching.set(cpu)?,
            Some(_) => different = true,
            None => {}
        }
    }
    // No identification files or no differing model: keep the current mask.
    if !different {
        return Ok(None);
    }
    anyhow::ensure!(
        matching != CpuSet::new(),
        "no CPU in the allowed set has KVM's MIDR {expected:#x}"
    );
    Ok(Some(matching))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_local_vcpu_uses_only_allowed_cpus_with_the_reported_midr() -> anyhow::Result<()> {
        let mut allowed = CpuSet::new();
        for cpu in [1, 5, 8] {
            allowed.set(cpu)?;
        }
        let read = |cpu| match cpu {
            0 | 1 => Some(0x410fd871),
            5 => Some(0x410fd851),
            _ => None,
        };
        let mut only = CpuSet::new();
        only.set(1)?;
        assert_eq!(select(0x410fd871, allowed, read)?, Some(only));
        assert!(select(0x410fd851, only, read).is_err());
        assert_eq!(select(0x410fd871, only, read)?, None);
        assert_eq!(select(0x410fd871, allowed, |_| None)?, None);
        Ok(())
    }
}
