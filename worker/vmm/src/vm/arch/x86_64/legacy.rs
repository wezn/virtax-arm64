use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc::UnboundedSender;

use crate::vm::Ending;
use crate::vm::bus::Device;

pub const SLEEP_CONTROL: u16 = 0;
pub const SLEEP_STATUS: u16 = 1;
pub const RESET: u16 = 2;
pub const RESET_VALUE: u8 = 0x01;
pub const SLEEP_TYPE_OFF: u8 = 5;
const SLEEP_ENABLE: u8 = 1 << 5;
const KEYBOARD_RESET: u8 = 0xfe;

pub struct Power {
    endings: UnboundedSender<Ending>,
}

impl Power {
    pub fn new(endings: UnboundedSender<Ending>) -> Self {
        Self { endings }
    }
}

impl Device for Power {
    fn read(&mut self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        let Some(&value) = data.first() else {
            return;
        };
        let ending = match offset {
            0 if value & SLEEP_ENABLE != 0 && (value >> 2) & 0x7 == SLEEP_TYPE_OFF => {
                Ending::PowerOff
            }
            2 if value == RESET_VALUE => Ending::Reset,
            _ => return,
        };
        tracing::info!(?ending, "the machine asks to end");
        let _ = self.endings.send(ending);
    }
}

pub struct Keyboard {
    endings: UnboundedSender<Ending>,
}

impl Keyboard {
    pub fn new(endings: UnboundedSender<Ending>) -> Self {
        Self { endings }
    }
}

impl Device for Keyboard {
    fn read(&mut self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if offset == 4 && data.first() == Some(&KEYBOARD_RESET) {
            tracing::debug!("the machine resets itself through the keyboard controller");
            let _ = self.endings.send(Ending::Reset);
        }
    }
}

pub const ACPI_TIMER_HZ: u128 = 3_579_545;
const ACPI_TIMER_MASK: u128 = (1 << 24) - 1;

/// The ACPI power-management timer an efi machine counts by: 24 bits at
/// 3.579545 MHz, from what it had counted at `since`.
pub struct AcpiTimer {
    since: Instant,
    from: u32,
}

impl Default for AcpiTimer {
    fn default() -> Self {
        Self {
            since: Instant::now(),
            from: 0,
        }
    }
}

impl AcpiTimer {
    /// What a timer that went on from `from` has counted `elapsed` later,
    /// in its 24 bits.
    fn counted(from: u32, elapsed: Duration) -> u32 {
        let ticks = u128::from(from) + elapsed.as_nanos() * ACPI_TIMER_HZ / 1_000_000_000;
        u32::try_from(ticks & ACPI_TIMER_MASK).unwrap_or(0)
    }

    /// What the timer has counted now.
    pub fn count(&self) -> u32 {
        Self::counted(self.from, self.since.elapsed())
    }

    /// Goes on from `count`, as the state of the machine says it had
    /// counted: it never starts again from nothing at a wake, a move or a
    /// start from a point.
    pub fn set_count(&mut self, count: u32) {
        self.since = Instant::now();
        self.from = u32::try_from(u128::from(count) & ACPI_TIMER_MASK).unwrap_or(0);
    }
}

impl Device for AcpiTimer {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let count = self.count().to_le_bytes();
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = start
                .checked_add(index)
                .and_then(|at| count.get(at))
                .copied()
                .unwrap_or(0);
        }
    }

    fn write(&mut self, _offset: u64, _data: &[u8]) {}
}

#[derive(Default)]
pub struct Clock {
    index: u8,
}

fn bcd(value: u64) -> u8 {
    (((value / 10) << 4) | (value % 10)) as u8
}

fn civil(days: i64) -> (i64, u64, u64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_index + 2) / 5 + 1) as u64;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    } as u64;
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

impl Clock {
    pub fn index(&self) -> u8 {
        self.index
    }

    /// What the machine set its real-time clock to: the CMOS clock takes no
    /// setting, and reads the host's UTC.
    pub fn setting(&self) -> i64 {
        0
    }

    pub fn set_setting(&mut self, _setting: i64) {}

    pub fn set_index(&mut self, index: u8) {
        self.index = index;
    }

    fn register(&self) -> u8 {
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        let days = i64::try_from(seconds / 86_400).unwrap_or(0);
        let (year, month, day) = civil(days);
        let of_day = seconds % 86_400;
        let year = u64::try_from(year).unwrap_or(0);
        match self.index & 0x7f {
            0x00 => bcd(of_day % 60),
            0x02 => bcd(of_day / 60 % 60),
            0x04 => bcd(of_day / 3600),
            0x06 => bcd(u64::try_from((days + 4).rem_euclid(7)).unwrap_or(0) + 1),
            0x07 => bcd(day),
            0x08 => bcd(month),
            0x09 => bcd(year % 100),
            0x0a => 0x26,
            0x0b => 0x02,
            0x0d => 0x80,
            0x32 => bcd(year / 100),
            _ => 0,
        }
    }
}

impl Device for Clock {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        let value = match offset {
            1 => self.register(),
            _ => self.index,
        };
        data.fill(value);
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if let (0, Some(&index)) = (offset, data.first()) {
            self.index = index;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_since_the_epoch_become_dates() {
        assert_eq!(civil(0), (1970, 1, 1));
        assert_eq!(civil(20_787), (2026, 11, 30));
        assert_eq!(civil(11_016), (2000, 2, 29));
    }

    #[test]
    fn the_acpi_timer_counts_at_its_frequency_in_24_bits() {
        assert_eq!(AcpiTimer::counted(0, Duration::ZERO), 0);
        assert_eq!(AcpiTimer::counted(0, Duration::from_millis(1)), 3579);
        assert_eq!(AcpiTimer::counted(0, Duration::from_secs(1)), 3_579_545);
        assert_eq!(
            AcpiTimer::counted(0, Duration::from_secs(5)),
            u32::try_from((5 * ACPI_TIMER_HZ) & ACPI_TIMER_MASK).unwrap()
        );
    }

    #[test]
    fn the_acpi_timer_goes_on_from_what_a_state_says_it_had_counted() {
        assert_eq!(AcpiTimer::counted(1_000, Duration::from_millis(1)), 4_579);
        assert_eq!(
            AcpiTimer::counted(
                u32::try_from(ACPI_TIMER_MASK).unwrap(),
                Duration::from_millis(1)
            ),
            3_578,
            "in its 24 bits"
        );
        let mut timer = AcpiTimer::default();
        std::thread::sleep(Duration::from_millis(20));
        timer.set_count(5_000_000);
        let count = timer.count();
        assert!(
            (5_000_000..5_000_000 + 3_580 * 10).contains(&count),
            "it counts on from the state's count, not from its build: {count}"
        );
        timer.set_count(u32::MAX);
        assert!(timer.count() <= u32::try_from(ACPI_TIMER_MASK).unwrap());
    }

    #[test]
    fn the_acpi_timer_reads_in_parts() {
        let mut timer = AcpiTimer::default();
        let mut high = [0xff; 2];
        timer.read(2, &mut high);
        assert_eq!(high[1], 0);
    }

    #[test]
    fn a_clock_register_is_in_bcd() {
        assert_eq!(bcd(59), 0x59);
        assert_eq!(bcd(7), 0x07);
    }
}
