//! What a machine's processors show it of themselves on arm64: the ID
//! registers it was given (the architecture's ID_AA64*_EL1 and MIDR_EL1), as
//! one line of text a worker can carry and compare without opening KVM.
//! Each register is read as 4-bit fields, and a host can show a machine as
//! much when every field is at least the machine's (a signed field, where 0xF
//! is "absent", is compared as signed), and its MIDR names the same
//! processor: the guest's kernel chooses its errata by it.

use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Register {
    Midr,
    Pfr0,
    Pfr1,
    Zfr0,
    Dfr0,
    Isar0,
    Isar1,
    Isar2,
    Mmfr0,
    Mmfr1,
    Mmfr2,
}

pub const REGISTERS: [Register; 11] = [
    Register::Midr,
    Register::Pfr0,
    Register::Pfr1,
    Register::Zfr0,
    Register::Dfr0,
    Register::Isar0,
    Register::Isar1,
    Register::Isar2,
    Register::Mmfr0,
    Register::Mmfr1,
    Register::Mmfr2,
];

impl Register {
    pub fn name(self) -> &'static str {
        match self {
            Self::Midr => "MIDR_EL1",
            Self::Pfr0 => "ID_AA64PFR0_EL1",
            Self::Pfr1 => "ID_AA64PFR1_EL1",
            Self::Zfr0 => "ID_AA64ZFR0_EL1",
            Self::Dfr0 => "ID_AA64DFR0_EL1",
            Self::Isar0 => "ID_AA64ISAR0_EL1",
            Self::Isar1 => "ID_AA64ISAR1_EL1",
            Self::Isar2 => "ID_AA64ISAR2_EL1",
            Self::Mmfr0 => "ID_AA64MMFR0_EL1",
            Self::Mmfr1 => "ID_AA64MMFR1_EL1",
            Self::Mmfr2 => "ID_AA64MMFR2_EL1",
        }
    }

    /// The register's (op0, op1, CRn, CRm, op2) in the A64 encoding.
    pub fn encoding(self) -> (u64, u64, u64, u64, u64) {
        match self {
            Self::Midr => (3, 0, 0, 0, 0),
            Self::Pfr0 => (3, 0, 0, 4, 0),
            Self::Pfr1 => (3, 0, 0, 4, 1),
            Self::Zfr0 => (3, 0, 0, 4, 4),
            Self::Dfr0 => (3, 0, 0, 5, 0),
            Self::Isar0 => (3, 0, 0, 6, 0),
            Self::Isar1 => (3, 0, 0, 6, 1),
            Self::Isar2 => (3, 0, 0, 6, 2),
            Self::Mmfr0 => (3, 0, 0, 7, 0),
            Self::Mmfr1 => (3, 0, 0, 7, 1),
            Self::Mmfr2 => (3, 0, 0, 7, 2),
        }
    }

    /// The fields whose 0xF means "absent" (signed fields, Arm ARM D19).
    fn signed(self, field: u32) -> bool {
        matches!(
            (self, field),
            (Self::Pfr0, 4 | 5) | (Self::Mmfr0, 6 | 7) | (Self::Dfr0, 2 | 9)
        )
    }

    fn from_name(name: &str) -> Option<Self> {
        REGISTERS
            .into_iter()
            .find(|register| register.name() == name)
    }
}

const MIDR_PROCESSOR: u64 = 0xff00_fff0;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shown(BTreeMap<Register, u64>);

impl Shown {
    pub fn of(values: impl IntoIterator<Item = (Register, u64)>) -> Self {
        Self(values.into_iter().collect())
    }

    #[cfg(target_arch = "aarch64")]
    pub(crate) fn midr(&self) -> Option<u64> {
        self.0.get(&Register::Midr).copied()
    }

    /// Each thing this shows that `host` cannot, named so that a person can
    /// look it up; empty when `host` can show all of it.
    pub fn lacks(&self, host: &Self) -> Vec<String> {
        let mut lacking = Vec::new();
        for (&register, &value) in &self.0 {
            let Some(&offered) = host.0.get(&register) else {
                lacking.push(format!("{} (this host does not say it)", register.name()));
                continue;
            };
            if register == Register::Midr {
                if value & MIDR_PROCESSOR != offered & MIDR_PROCESSOR {
                    lacking.push(format!(
                        "MIDR_EL1 {:#x} (this host's processor is {:#x})",
                        value & MIDR_PROCESSOR,
                        offered & MIDR_PROCESSOR
                    ));
                }
                continue;
            }
            for field in 0..16 {
                let wanted = (value >> (field * 4)) & 0xf;
                let has = (offered >> (field * 4)) & 0xf;
                let less = match register.signed(field) {
                    true => signed(has) < signed(wanted),
                    false => has < wanted,
                };
                if less {
                    lacking.push(format!(
                        "{} bits {}..{} {wanted:#x} (this host has {has:#x})",
                        register.name(),
                        field * 4,
                        field * 4 + 3
                    ));
                }
            }
        }
        lacking
    }
}

fn signed(nibble: u64) -> i8 {
    match nibble {
        0xf => -1,
        other => other as i8,
    }
}

impl fmt::Display for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for (register, value) in &self.0 {
            if !first {
                f.write_str(", ")?;
            }
            first = false;
            write!(f, "{} {value:#x}", register.name())?;
        }
        Ok(())
    }
}

/// What cannot be read as [`Shown`].
#[derive(Debug, thiserror::Error)]
#[error("what the machine's processors show it cannot be read at {at:?}")]
pub struct NotShown {
    at: String,
}

impl std::str::FromStr for Shown {
    type Err = NotShown;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut shown = BTreeMap::new();
        for part in text.split(", ").filter(|part| !part.is_empty()) {
            let read = || {
                let (name, value) = part.split_once(' ')?;
                let value = u64::from_str_radix(value.strip_prefix("0x")?, 16).ok()?;
                Some((Register::from_name(name)?, value))
            };
            let (register, value) = read().ok_or_else(|| NotShown {
                at: part.to_owned(),
            })?;
            shown.insert(register, value);
        }
        Ok(Self(shown))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V1: u64 = 0x411f_d401;

    fn shown(isar0: u64, pfr0: u64) -> Shown {
        Shown::of([
            (Register::Midr, V1),
            (Register::Isar0, isar0),
            (Register::Pfr0, pfr0),
        ])
    }

    #[test]
    fn what_is_shown_reads_back_as_it_was_written() {
        let one = shown(0x1021_1110_2120, 0x1100_0000_1111_1112);
        let text = one.to_string();
        assert_eq!(
            text,
            "MIDR_EL1 0x411fd401, ID_AA64PFR0_EL1 0x1100000011111112, ID_AA64ISAR0_EL1 0x102111102120"
        );
        assert_eq!(text.parse::<Shown>().unwrap(), one);
        assert_eq!("".parse::<Shown>().unwrap(), Shown::default());
        assert!("ID_AA64PFR9_EL1 0x1".parse::<Shown>().is_err());
    }

    #[test]
    fn a_host_with_as_much_or_more_lacks_nothing() {
        let machine = shown(0x1021_1110_2120, 0x11);
        assert!(machine.lacks(&machine).is_empty());
        assert!(machine.lacks(&shown(0x1021_1111_2120, 0x11)).is_empty());
    }

    #[test]
    fn a_host_with_a_field_lower_lacks_it_by_its_bits() {
        let machine = shown(0x0000_0000_0020, 0);
        assert_eq!(
            machine.lacks(&shown(0x0000_0000_0010, 0)),
            ["ID_AA64ISAR0_EL1 bits 4..7 0x2 (this host has 0x1)"]
        );
    }

    #[test]
    fn a_signed_field_absent_is_less_than_present() {
        let machine = shown(0, 0);
        let without_fp = shown(0, 0xf << 16);
        assert_eq!(machine.lacks(&without_fp).len(), 1);
        assert!(without_fp.lacks(&machine).is_empty());
    }

    #[test]
    fn double_lock_absent_is_less_than_present() {
        let with = Shown::of([(Register::Midr, V1), (Register::Dfr0, 0)]);
        let without = Shown::of([(Register::Midr, V1), (Register::Dfr0, 0xf << 36)]);
        assert_eq!(
            with.lacks(&without),
            ["ID_AA64DFR0_EL1 bits 36..39 0x0 (this host has 0xf)"]
        );
        assert!(without.lacks(&with).is_empty());
    }

    #[test]
    fn another_processor_is_named_by_its_midr() {
        let machine = shown(0, 0);
        let mut other = shown(0, 0);
        other.0.insert(Register::Midr, 0x410f_d0c0);
        assert_eq!(
            machine.lacks(&other),
            ["MIDR_EL1 0x4100d400 (this host's processor is 0x4100d0c0)"]
        );
        let mut revised = shown(0, 0);
        revised.0.insert(Register::Midr, 0x412f_d402);
        assert!(machine.lacks(&revised).is_empty());
    }
}
