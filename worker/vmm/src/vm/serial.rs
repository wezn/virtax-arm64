use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use vm_superio::serial::{NoEvents, SerialState};
use vm_superio::{Serial, Trigger};
use vmm_sys_util::eventfd::EventFd;

use super::bus::Device;
use crate::proto::saved;

pub struct Raise(pub EventFd);

impl Trigger for Raise {
    type E = io::Error;

    fn trigger(&self) -> io::Result<()> {
        self.0.write(1)
    }
}

/// The most bytes of the machine's serial output that wait for their reader.
pub const WAITING: usize = 1 << 20;

/// The most bytes of serial output forwarded at once.
pub const CHUNK: usize = 4096;

/// How long a reader that keeps falling behind goes before what it missed is
/// said, when it never catches up.
const SAID_AT_LEAST: Duration = Duration::from_secs(1);

/// Where the machine's serial output goes: at most [`WAITING`] bytes wait
/// for their reader; what comes past them is dropped and counted.
#[derive(Clone)]
pub struct Output {
    shared: Arc<Shared>,
    wake: mpsc::Sender<()>,
}

struct Shared {
    written: Mutex<Vec<u8>>,
    /// The bytes written that the reader has not taken yet.
    waiting: AtomicUsize,
    dropped: AtomicU64,
    machine: Mutex<Option<String>>,
}

/// What reads the machine's serial output.
pub struct Written {
    shared: Arc<Shared>,
    wake: mpsc::Receiver<()>,
    carried: Vec<u8>,
    at: usize,
    said: Instant,
}

pub fn output() -> (Output, Written) {
    let (wake, woken) = mpsc::channel(1);
    let shared = Arc::new(Shared {
        written: Mutex::new(Vec::new()),
        waiting: AtomicUsize::new(0),
        dropped: AtomicU64::new(0),
        machine: Mutex::new(None),
    });
    (
        Output {
            shared: shared.clone(),
            wake,
        },
        Written {
            shared,
            wake: woken,
            carried: Vec::new(),
            at: 0,
            said: Instant::now(),
        },
    )
}

impl Output {
    /// The machine whose output this is from now on, as what is dropped of
    /// it is said.
    pub fn serves(&self, machine: impl std::fmt::Display) {
        *lock(&self.shared.machine) = Some(machine.to_string());
    }

    fn machine(&self) -> String {
        lock(&self.shared.machine).clone().unwrap_or_default()
    }
}

/// What one console reader missed of the machine's serial output by falling
/// behind, said in the log at most once a [`SAID_AT_LEAST`], and once more as
/// the reader ends.
pub struct Missed {
    output: Output,
    missed: u64,
    said: Option<Instant>,
}

impl Missed {
    pub fn of(output: &Output) -> Self {
        Self {
            output: output.clone(),
            missed: 0,
            said: None,
        }
    }

    /// The reader skipped `pieces` pieces of output, each of at most
    /// [`CHUNK`] bytes.
    pub fn skipped(&mut self, pieces: u64) {
        self.missed += pieces;
        if self.said.is_none_or(|said| said.elapsed() >= SAID_AT_LEAST) {
            self.say();
        }
    }

    fn say(&mut self) {
        if self.missed == 0 {
            return;
        }
        let (missed, machine) = (self.missed, self.output.machine());
        tracing::warn!(
            %machine,
            "a console reader fell behind and missed {missed} pieces of the machine's serial output, each of at most {CHUNK} bytes"
        );
        self.missed = 0;
        self.said = Some(Instant::now());
    }
}

impl Drop for Missed {
    fn drop(&mut self) {
        self.say();
    }
}

impl Written {
    /// The next at most [`CHUNK`] bytes of serial output, as many as wait; or
    /// none once every [`Output`] is gone and nothing waits. What was
    /// dropped is said in the log once the reader has caught up, or once a
    /// second while it has not.
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        loop {
            if let Some(bytes) = self.taken() {
                return Some(bytes);
            }
            if self.wake.recv().await.is_none() {
                return self.taken();
            }
        }
    }

    /// [`Written::recv`], for what reads outside the runtime.
    pub fn blocking_recv(&mut self) -> Option<Vec<u8>> {
        loop {
            if let Some(bytes) = self.taken() {
                return Some(bytes);
            }
            if self.wake.blocking_recv().is_none() {
                return self.taken();
            }
        }
    }

    fn taken(&mut self) -> Option<Vec<u8>> {
        if self.at == self.carried.len() {
            self.carried = std::mem::take(&mut *lock(&self.shared.written));
            self.at = 0;
            if self.carried.is_empty() {
                return None;
            }
        }
        let end = self.carried.len().min(self.at + CHUNK);
        let bytes = self.carried[self.at..end].to_vec();
        self.at = end;
        let left = self
            .shared
            .waiting
            .fetch_sub(bytes.len(), Ordering::Relaxed)
            - bytes.len();
        let caught_up = left == 0;
        if caught_up || self.said.elapsed() >= SAID_AT_LEAST {
            self.say_dropped();
        }
        Some(bytes)
    }

    fn say_dropped(&mut self) {
        let dropped = self.shared.dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 {
            let machine = lock(&self.shared.machine).clone().unwrap_or_default();
            tracing::warn!(
                %machine,
                "{dropped} bytes of the machine's serial output were dropped: its reader fell behind"
            );
        }
        self.said = Instant::now();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub struct Out(pub Output);

impl io::Write for Out {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let shared = &self.0.shared;
        {
            let mut written = lock(&shared.written);
            let room = WAITING.saturating_sub(shared.waiting.load(Ordering::Relaxed));
            let kept = bytes.len().min(room);
            written.extend_from_slice(&bytes[..kept]);
            shared.waiting.fetch_add(kept, Ordering::Relaxed);
            if kept < bytes.len() {
                shared
                    .dropped
                    .fetch_add((bytes.len() - kept) as u64, Ordering::Relaxed);
            }
        }
        let _ = self.0.wake.try_send(());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub struct Port(Serial<Raise, NoEvents, Out>);

impl Port {
    pub fn new(interrupt: EventFd, out: Output) -> Self {
        Self(Serial::new(Raise(interrupt), Out(out)))
    }

    pub fn restore(saved: &saved::Serial, interrupt: EventFd, out: Output) -> anyhow::Result<Self> {
        let byte = |value: u32| u8::try_from(value);
        let state = SerialState {
            baud_divisor_low: byte(saved.baud_divisor_low)?,
            baud_divisor_high: byte(saved.baud_divisor_high)?,
            interrupt_enable: byte(saved.interrupt_enable)?,
            interrupt_identification: byte(saved.interrupt_identification)?,
            line_control: byte(saved.line_control)?,
            line_status: byte(saved.line_status)?,
            modem_control: byte(saved.modem_control)?,
            modem_status: byte(saved.modem_status)?,
            scratch: byte(saved.scratch)?,
            in_buffer: saved.in_buffer.clone(),
        };
        let serial = Serial::from_state(&state, Raise(interrupt), NoEvents, Out(out))
            .map_err(|error| anyhow::anyhow!("the serial port cannot be restored: {error:?}"))?;
        Ok(Self(serial))
    }

    pub fn save(&self) -> saved::Serial {
        let state = self.0.state();
        saved::Serial {
            baud_divisor_low: u32::from(state.baud_divisor_low),
            baud_divisor_high: u32::from(state.baud_divisor_high),
            interrupt_enable: u32::from(state.interrupt_enable),
            interrupt_identification: u32::from(state.interrupt_identification),
            line_control: u32::from(state.line_control),
            line_status: u32::from(state.line_status),
            modem_control: u32::from(state.modem_control),
            modem_status: u32::from(state.modem_status),
            scratch: u32::from(state.scratch),
            in_buffer: state.in_buffer,
        }
    }

    pub fn type_in(&mut self, bytes: &[u8]) -> usize {
        match self.0.enqueue_raw_bytes(bytes) {
            Ok(taken) => taken,
            Err(error) => {
                tracing::debug!(?error, "the serial port takes no more for now");
                0
            }
        }
    }
}

impl Device for Port {
    fn read(&mut self, offset: u64, data: &mut [u8]) {
        if let (Some(byte), Ok(offset)) = (data.first_mut(), u8::try_from(offset)) {
            *byte = self.0.read(offset);
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) {
        if let (Some(byte), Ok(offset)) = (data.first(), u8::try_from(offset))
            && let Err(error) = self.0.write(offset, *byte)
        {
            tracing::debug!(?error, "the serial port refused a write");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    /// Writes `count` bytes one at a time, as the serial port does.
    fn byte_by_byte(out: &mut Out, count: usize) {
        for byte in 0..count {
            out.write_all(&[byte as u8]).expect("a write is taken");
            out.flush().expect("a flush is taken");
        }
    }

    #[tokio::test]
    async fn a_boot_s_log_written_byte_by_byte_waits_whole_for_a_late_reader() {
        let (output, mut written) = output();
        let mut out = Out(output);
        byte_by_byte(&mut out, 64 << 10);
        drop(out);
        let mut read = Vec::new();
        while let Some(bytes) = written.recv().await {
            assert!(
                bytes.len() <= 4096,
                "{} bytes forwarded at once",
                bytes.len()
            );
            read.extend_from_slice(&bytes);
        }
        assert_eq!(read.len(), 64 << 10);
        assert!(read.iter().enumerate().all(|(at, byte)| *byte == at as u8));
        assert_eq!(written.shared.dropped.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn what_comes_past_so_many_waiting_bytes_is_counted_and_said() {
        let (output, mut written) = output();
        output.serves("m-1");
        let mut out = Out(output);
        byte_by_byte(&mut out, (1 << 20) + 100);
        assert_eq!(written.shared.dropped.load(Ordering::Relaxed), 100);
        let mut read = 0;
        while read < 1 << 20 {
            read += written.recv().await.expect("output waits").len();
        }
        assert_eq!(read, 1 << 20);
        assert_eq!(
            written.shared.dropped.load(Ordering::Relaxed),
            0,
            "said once the reader caught up"
        );
        byte_by_byte(&mut out, 10);
        assert_eq!(written.recv().await.map(|bytes| bytes.len()), Some(10));
        assert_eq!(written.shared.dropped.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn what_a_console_reader_missed_is_said_at_most_once_a_second_and_as_it_ends() {
        let (output, _written) = output();
        let mut missed = Missed::of(&output);
        missed.skipped(3);
        assert_eq!(missed.missed, 0, "the first is said at once");
        missed.skipped(2);
        missed.skipped(4);
        assert_eq!(missed.missed, 6, "within the second it is counted");
        missed.said = Some(Instant::now() - SAID_AT_LEAST);
        missed.skipped(1);
        assert_eq!(missed.missed, 0, "a second on, all of it is said");
        missed.skipped(0);
        missed.said = Some(Instant::now());
        missed.skipped(5);
        assert_eq!(missed.missed, 5);
        missed.say();
        assert_eq!(missed.missed, 0, "and what is left as the reader ends");
    }
}
