//! A PL031 real-time clock (Arm's PrimeCell RTC, the kernel's
//! drivers/rtc/rtc-pl031.c): its data register reads the host's UTC time in
//! seconds, moved by what the machine loads into it.

use std::time::{SystemTime, UNIX_EPOCH};

const DATA: u64 = 0x000;
const LOAD: u64 = 0x008;
const CONTROL: u64 = 0x00c;
const IDENTITY: u64 = 0xfe0;
const IDENTITY_BYTES: [u8; 8] = [0x31, 0x10, 0x14, 0x00, 0x0d, 0xf0, 0x05, 0xb1];

#[derive(Default)]
pub struct Clock {
    offset: i64,
}

/// A timer a machine counts by, as x86-64's ACPI timer is: arm64 has none
/// of its own, its counter being the processors' (saved with them).
#[derive(Default)]
pub struct Timer {
    _none: (),
}

impl Timer {
    pub fn count(&self) -> u32 {
        0
    }

    pub fn set_count(&mut self, _count: u32) {}
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
        })
}

impl Clock {
    pub fn index(&self) -> u8 {
        0
    }

    pub fn set_index(&mut self, _index: u8) {}

    /// What the machine set the clock to: the seconds it reads ahead of the
    /// host's UTC.
    pub fn setting(&self) -> i64 {
        self.offset
    }

    /// Takes again what the machine set the clock to, from its state.
    pub fn set_setting(&mut self, setting: i64) {
        self.offset = setting;
    }

    fn register(&self, offset: u64) -> u32 {
        match offset {
            DATA | LOAD => (now() + self.offset) as u32,
            CONTROL => 1,
            IDENTITY..0x1000 => usize::try_from((offset - IDENTITY) / 4)
                .ok()
                .and_then(|index| IDENTITY_BYTES.get(index))
                .map_or(0, |byte| u32::from(*byte)),
            _ => 0,
        }
    }
}

impl crate::vm::bus::Device for Clock {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let value = self.register(offset & !3).to_le_bytes();
        let length = data.len().min(4);
        data[..length].copy_from_slice(&value[..length]);
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if offset == LOAD && data.len() == 4 {
            let mut word = [0; 4];
            word.copy_from_slice(data);
            self.offset = i64::from(u32::from_le_bytes(word)) - now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vm::bus::Device;

    fn read(clock: &mut Clock, offset: u64) -> u32 {
        let mut data = [0; 4];
        clock.read(offset, &mut data);
        u32::from_le_bytes(data)
    }

    #[test]
    fn the_clock_names_itself_as_a_pl031_primecell() {
        let mut clock = Clock::default();
        let bytes: Vec<u32> = (0..8)
            .map(|at| read(&mut clock, IDENTITY + at * 4))
            .collect();
        assert_eq!(bytes, IDENTITY_BYTES.map(u32::from));
    }

    #[test]
    fn the_clock_reads_the_host_s_time_and_keeps_what_is_loaded() {
        let mut clock = Clock::default();
        let host = now() as u32;
        assert!(read(&mut clock, DATA).abs_diff(host) <= 1);
        clock.write(LOAD, &1_000_u32.to_le_bytes());
        assert!(read(&mut clock, DATA).abs_diff(1_000) <= 1);
    }

    #[test]
    fn what_the_machine_set_the_clock_to_is_taken_again_from_its_state() {
        let mut clock = Clock::default();
        clock.write(LOAD, &(u32::try_from(now()).unwrap() + 3_600).to_le_bytes());
        let setting = clock.setting();
        assert!((3_599..=3_600).contains(&setting), "{setting}");
        let mut again = Clock::default();
        assert_eq!(again.setting(), 0, "a state of a build before sets nothing");
        again.set_setting(setting);
        let read = i64::from(read(&mut again, DATA));
        assert!(
            (now() + 3_599..=now() + 3_601).contains(&read),
            "it reads the host's UTC moved by the setting"
        );
    }
}
