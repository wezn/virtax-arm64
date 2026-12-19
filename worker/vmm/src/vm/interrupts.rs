use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use kvm_bindings::KvmIrqRouting;
use kvm_ioctls::VmFd;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::arch;
use super::bus::{lock, read_le, write_le};
use crate::proto::saved;

pub const PINS: u32 = arch::PINS;
const ENTRY: u64 = 16;
const VECTOR_MASKED: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Msi {
    address_lo: u32,
    address_hi: u32,
    data: u32,
    device: u32,
}

pub struct Routes {
    vm: Arc<VmFd>,
    messages: arch::Messages,
    next: AtomicU32,
    held: Held,
    msi: Mutex<BTreeMap<u32, Msi>>,
}

impl Routes {
    /// The routes of a machine whose interrupt controller routes its message
    /// interrupts as `messages` says.
    pub fn new(vm: Arc<VmFd>, messages: arch::Messages) -> io::Result<Self> {
        let routes = Self {
            vm,
            messages,
            next: AtomicU32::new(PINS),
            held: Held::new(messages.most()),
            msi: Mutex::new(BTreeMap::new()),
        };
        routes.commit(&BTreeMap::new())?;
        Ok(routes)
    }

    pub fn vm(&self) -> &VmFd {
        &self.vm
    }

    fn allocate(&self) -> u32 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    fn hold(&self, count: u32) -> io::Result<()> {
        self.held.hold(count)
    }

    fn give_back(&self, count: u32) {
        self.held.give_back(count);
    }

    fn commit(&self, msi: &BTreeMap<u32, Msi>) -> io::Result<()> {
        let pins = (0..PINS).map(arch::pin_route);
        let messages = msi.iter().filter_map(|(gsi, route)| {
            self.messages.route(
                *gsi,
                route.address_lo,
                route.address_hi,
                route.data,
                route.device,
            )
        });
        let entries: Vec<_> = pins.chain(messages).collect();
        let routing = KvmIrqRouting::from_entries(&entries)
            .map_err(|error| io::Error::other(format!("{error:?}")))?;
        self.vm.set_gsi_routing(&routing).map_err(io::Error::from)
    }

    fn update(&self, changes: impl IntoIterator<Item = (u32, Option<Msi>)>) {
        let mut msi = lock(&self.msi);
        let mut changed = false;
        for (gsi, route) in changes {
            let before = match route {
                Some(route) => msi.insert(gsi, route),
                None => msi.remove(&gsi),
            };
            changed |= before != route;
        }
        if changed && let Err(error) = self.commit(&msi) {
            tracing::warn!(%error, "cannot route interrupts");
        }
    }
}

/// The message interrupts a machine's devices hold now, where its interrupt
/// controller bounds them: a device takes room for its vectors when it is
/// made and gives it back when it goes, so a machine that plugs and unplugs
/// devices is bounded by those it has, never by those it had.
struct Held {
    most: Option<u32>,
    live: AtomicU32,
}

impl Held {
    fn new(most: Option<u32>) -> Self {
        Self {
            most,
            live: AtomicU32::new(0),
        }
    }

    /// Room for `count` more: refused in words past the most.
    fn hold(&self, count: u32) -> io::Result<()> {
        let Some(most) = self.most else {
            return Ok(());
        };
        self.live
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |live| {
                live.checked_add(count).filter(|held| *held <= most)
            })
            .map(|_| ())
            .map_err(|_| {
                io::Error::other(format!(
                    "the machine's devices ask for more than the {most} message interrupts its interrupt controller gives them"
                ))
            })
    }

    fn give_back(&self, count: u32) {
        if self.most.is_some() {
            self.live.fetch_sub(count, Ordering::Relaxed);
        }
    }
}

struct Vector {
    gsi: u32,
    event: EventFd,
}

#[derive(Clone, Copy, Default)]
struct Entry {
    msi: Option<Msi>,
    address_lo: u32,
    address_hi: u32,
    data: u32,
    control: u32,
}

impl Entry {
    fn message(&self, device: u32) -> Msi {
        Msi {
            address_lo: self.address_lo,
            address_hi: self.address_hi,
            data: self.data,
            device,
        }
    }
}

struct State {
    enabled: bool,
    masked: bool,
    entries: Vec<Entry>,
    pending: Vec<bool>,
}

pub struct Msix {
    routes: Arc<Routes>,
    /// The device the messages are sent as (arm64's ITS translates by it):
    /// its slot's, set again when a restore puts it in another slot.
    device: AtomicU32,
    vectors: Vec<Vector>,
    state: Mutex<State>,
}

impl Msix {
    /// Sends the messages as `device` from now on: before a restore sets the
    /// routes, for a device put back in another slot than it was made in.
    pub fn set_device(&self, device: u32) {
        self.device.store(device, Ordering::Relaxed);
    }

    pub fn new(routes: Arc<Routes>, count: u16, device: u32) -> io::Result<Self> {
        routes.hold(u32::from(count))?;
        let vectors = (0..count)
            .map(|_| {
                let vector = Vector {
                    gsi: routes.allocate(),
                    event: EventFd::new(EFD_NONBLOCK)?,
                };
                routes
                    .vm()
                    .register_irqfd(&vector.event, vector.gsi)
                    .map_err(io::Error::from)?;
                Ok(vector)
            })
            .collect::<io::Result<Vec<_>>>()
            .inspect_err(|_| routes.give_back(u32::from(count)))?;
        let count = usize::from(count);
        Ok(Self {
            routes,
            device: AtomicU32::new(device),
            vectors,
            state: Mutex::new(State {
                enabled: false,
                masked: false,
                entries: vec![
                    Entry {
                        control: VECTOR_MASKED,
                        ..Entry::default()
                    };
                    count
                ],
                pending: vec![false; count],
            }),
        })
    }

    pub fn count(&self) -> u16 {
        u16::try_from(self.vectors.len()).unwrap_or(u16::MAX)
    }

    pub fn table_size(&self) -> u64 {
        self.vectors.len() as u64 * ENTRY
    }

    pub fn event(&self, vector: u16) -> Option<&EventFd> {
        self.vectors
            .get(usize::from(vector))
            .map(|vector| &vector.event)
    }

    pub fn trigger(&self, vector: u16) {
        let index = usize::from(vector);
        let mut state = lock(&self.state);
        let Some(entry) = state.entries.get(index).copied() else {
            return;
        };
        if deliverable(&state, &entry) {
            self.signal(index);
        } else {
            state.pending[index] = true;
        }
    }

    fn signal(&self, index: usize) {
        if let Err(error) = self.vectors[index].event.write(1) {
            tracing::warn!(%error, "cannot raise an interrupt");
        }
    }

    pub fn set_control(&self, enabled: bool, masked: bool) {
        let mut state = lock(&self.state);
        state.enabled = enabled;
        state.masked = masked;
        self.sync(&mut state);
    }

    pub fn read_table(&self, offset: u64, data: &mut [u8]) {
        let state = lock(&self.state);
        let Some(entry) = usize::try_from(offset / ENTRY)
            .ok()
            .and_then(|index| state.entries.get(index))
        else {
            data.fill(0);
            return;
        };
        let words = [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ];
        let mut bytes = [0u8; 16];
        for (chunk, word) in bytes.as_chunks_mut::<4>().0.iter_mut().zip(words) {
            chunk.copy_from_slice(&word.to_le_bytes());
        }
        let start = usize::try_from(offset % ENTRY).unwrap_or(0);
        let end = (start + data.len()).min(16);
        data[..end - start].copy_from_slice(&bytes[start..end]);
    }

    pub fn write_table(&self, offset: u64, data: &[u8]) {
        let mut state = lock(&self.state);
        let Some(index) = usize::try_from(offset / ENTRY)
            .ok()
            .filter(|index| *index < state.entries.len())
        else {
            return;
        };
        let entry = &mut state.entries[index];
        let mut words = [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ];
        let start = offset % ENTRY;
        let value = read_le(data);
        match (start, data.len()) {
            (0 | 8, 8) => {
                let word = usize::try_from(start / 4).unwrap_or(0);
                words[word] = value as u32;
                words[word + 1] = (value >> 32) as u32;
            }
            (0 | 4 | 8 | 12, 4) => {
                words[usize::try_from(start / 4).unwrap_or(0)] = value as u32;
            }
            _ => return,
        }
        [
            entry.address_lo,
            entry.address_hi,
            entry.data,
            entry.control,
        ] = words;
        self.sync(&mut state);
    }

    pub fn read_pending(&self, offset: u64, data: &mut [u8]) {
        let state = lock(&self.state);
        let mut bits = 0u64;
        for (bit, pending) in state
            .pending
            .iter()
            .enumerate()
            .skip(usize::try_from(offset * 8).unwrap_or(usize::MAX))
            .take(64)
        {
            if *pending {
                bits |= 1 << (bit % 64);
            }
        }
        write_le(data, bits);
    }

    fn sync(&self, state: &mut State) {
        let mut changes = Vec::new();
        for index in 0..state.entries.len() {
            let entry = state.entries[index];
            let route = deliverable(state, &entry)
                .then(|| entry.message(self.device.load(Ordering::Relaxed)));
            if route != entry.msi {
                state.entries[index].msi = route;
                changes.push((self.vectors[index].gsi, route));
            }
        }
        self.routes.update(changes);
        for index in 0..state.entries.len() {
            if state.pending[index] && deliverable(state, &state.entries[index]) {
                state.pending[index] = false;
                self.signal(index);
            }
        }
    }
}

impl Msix {
    pub fn save(&self) -> saved::Msix {
        let state = lock(&self.state);
        saved::Msix {
            enabled: state.enabled,
            masked: state.masked,
            vectors: state
                .entries
                .iter()
                .zip(&state.pending)
                .map(|(entry, pending)| saved::Vector {
                    address_lo: entry.address_lo,
                    address_hi: entry.address_hi,
                    data: entry.data,
                    control: entry.control,
                    pending: *pending,
                })
                .collect(),
        }
    }

    pub fn restore(&self, saved: &saved::Msix) -> anyhow::Result<()> {
        let mut guard = lock(&self.state);
        let state = &mut *guard;
        anyhow::ensure!(
            saved.vectors.len() == state.entries.len(),
            "the state has {} interrupt vectors for a device that has {}",
            saved.vectors.len(),
            state.entries.len()
        );
        state.enabled = saved.enabled;
        state.masked = saved.masked;
        for ((entry, pending), vector) in state
            .entries
            .iter_mut()
            .zip(state.pending.iter_mut())
            .zip(&saved.vectors)
        {
            *entry = Entry {
                msi: entry.msi,
                address_lo: vector.address_lo,
                address_hi: vector.address_hi,
                data: vector.data,
                control: vector.control,
            };
            *pending = vector.pending;
        }
        self.sync(state);
        Ok(())
    }
}

fn deliverable(state: &State, entry: &Entry) -> bool {
    state.enabled
        && !state.masked
        && entry.control & VECTOR_MASKED == 0
        && (entry.address_lo != 0 || entry.address_hi != 0)
}

impl Drop for Msix {
    fn drop(&mut self) {
        for vector in &self.vectors {
            let _ = self.routes.vm().unregister_irqfd(&vector.event, vector.gsi);
        }
        self.routes
            .update(self.vectors.iter().map(|vector| (vector.gsi, None)));
        self.routes
            .give_back(u32::try_from(self.vectors.len()).unwrap_or(u32::MAX));
    }
}

#[cfg(test)]
mod held_tests {
    use super::Held;

    #[test]
    fn a_bound_counts_the_vectors_held_now_not_those_ever_held() {
        let held = Held::new(Some(10));
        for _ in 0..100 {
            held.hold(6).unwrap();
            held.give_back(6);
        }
        held.hold(6).unwrap();
        held.hold(4).unwrap();
        let refused = held.hold(1).unwrap_err().to_string();
        assert!(
            refused.contains("more than the 10 message interrupts"),
            "{refused}"
        );
        held.give_back(4);
        held.hold(4).unwrap();
    }

    #[test]
    fn no_bound_refuses_nothing() {
        let held = Held::new(None);
        for _ in 0..10 {
            held.hold(u32::MAX).unwrap();
        }
    }
}
