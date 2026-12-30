use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use virtio_queue::desc::split::Descriptor;
use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes as _, GuestAddress, GuestMemoryMmap};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::inflight::Tracked;
use super::request::{self, Asked, ID_BYTES, Order};
use super::room::{Gate, Waiting};
use super::workers::Workers;
use super::{Block, CHAIN_MOST};

pub type Call = Arc<Mutex<Option<EventFd>>>;

pub struct Serving<B> {
    pub disk: Arc<B>,
    pub id: [u8; ID_BYTES],
    pub memory: Arc<GuestMemoryMmap>,
    pub workers: Arc<Workers>,
    pub gate: Arc<Gate>,
    pub mapped: Arc<super::Mapped>,
    /// The volume served, for what is said of its requests.
    pub volume: Arc<str>,
}

struct Shared<B> {
    index: usize,
    serving: Serving<B>,
    queue: Mutex<Queue>,
    call: Call,
    in_flight: Mutex<usize>,
    settled: Condvar,
    /// The ring's part of the vmm's region of what is in flight, if the
    /// session has one, and the counter the next request taken is marked
    /// with.
    tracked: Option<Tracked>,
    counter: AtomicU64,
}

/// A ring's start with the vmm's region: its part of it, the heads it marks
/// in flight to take again, and the counter to go on from.
pub struct Tracking {
    pub tracked: Tracked,
    pub again: Vec<u16>,
    pub counter: u64,
}

/// The descriptors of the chain at `head` of a ring of `size` whose table is
/// at `table`, taken again from what the region marks: as the ring's own
/// iterator (virtio-queue's `DescriptorChain`) gives them when it is first
/// taken, step for step, so that a request is served the same both times.
/// An indirect table is followed once, its head's next not looked at; one
/// of no entries, of a length not of whole entries, or of more than a ring
/// can have gives no more descriptors; a chain ends at a descriptor that
/// cannot be read, a next past its table, a second indirect table, its
/// table's count of steps, or 2^32 bytes. None only for a chain longer
/// than the device takes, which a first take refuses (see [`pass`]).
fn chain_at(memory: &GuestMemoryMmap, table: u64, size: u16, head: u16) -> Option<Vec<Descriptor>> {
    let mut table = table;
    let mut entries = size;
    let mut at = head;
    let mut steps = size;
    let mut bytes = 0u32;
    let mut indirect = false;
    let mut chain = Vec::new();
    while steps > 0 && at < entries {
        let Some(address) = table.checked_add(u64::from(at) * 16) else {
            break;
        };
        let Ok(descriptor) = memory.read_obj::<Descriptor>(GuestAddress(address)) else {
            break;
        };
        if descriptor.refers_to_indirect_table() {
            let length = descriptor.len();
            if indirect || !length.is_multiple_of(16) {
                break;
            }
            let Ok(count) = u16::try_from(length / 16) else {
                break;
            };
            (table, entries, at, steps, indirect) = (descriptor.addr().0, count, 0, count, true);
            continue;
        }
        let Some(more) = bytes.checked_add(descriptor.len()) else {
            break;
        };
        bytes = more;
        match descriptor.has_next() {
            true => {
                at = descriptor.next();
                steps -= 1;
            }
            false => steps = 0,
        }
        chain.push(descriptor);
        if chain.len() > CHAIN_MOST {
            return None;
        }
    }
    Some(chain)
}

#[cfg(test)]
#[path = "queue_tests.rs"]
mod tests;

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why a queue takes no more requests.
#[derive(Debug, thiserror::Error)]
pub enum Broken {
    #[error(
        "the guest says {waiting} requests wait in a ring of {size}: its available index {available} is not one this ring can reach from {next}"
    )]
    Index {
        available: u16,
        next: u16,
        waiting: u16,
        size: u16,
    },
    #[error(
        "the guest wrote a request at head {head} whose chain is longer than the {most} descriptors the device takes"
    )]
    Chain { head: u16, most: usize },
    #[error(transparent)]
    Queue(#[from] virtio_queue::Error),
}

/// The requests taken from a ring, each by its head.
type Taken = Vec<(u16, Vec<Descriptor>)>;

/// What one pass over a ring takes: at most the ring's size of requests,
/// each a chain no longer than the device takes (`CHAIN_MOST`), and whether
/// more may wait. A pass
/// that took a ring's worth says more wait with the guest's notifications
/// still off, so that what it took is carried out before the next pass,
/// whatever the guest goes on writing.
fn pass(queue: &mut Queue, memory: &GuestMemoryMmap) -> Result<(Taken, bool), Broken> {
    reachable(queue, memory)?;
    let size = queue.size();
    queue.disable_notification(memory)?;
    let mut taken = Vec::new();
    while taken.len() < usize::from(size) {
        let Some(chain) = queue.pop_descriptor_chain(memory) else {
            let more = queue.enable_notification(memory)?;
            return Ok((taken, more));
        };
        let head = chain.head_index();
        let descriptors: Vec<Descriptor> = chain.take(CHAIN_MOST + 1).collect();
        if descriptors.len() > CHAIN_MOST {
            return Err(Broken::Chain {
                head,
                most: CHAIN_MOST,
            });
        }
        taken.push((head, descriptors));
        #[cfg(test)]
        tests::popped();
    }
    Ok((taken, true))
}

/// Whether the ring the guest wrote is one a queue can take from: no more
/// requests wait in it than it has room for.
pub fn reachable(queue: &Queue, memory: &GuestMemoryMmap) -> Result<(), Broken> {
    let available = queue.avail_idx(memory, Ordering::Acquire)?.0;
    let next = queue.next_avail();
    let waiting = available.wrapping_sub(next);
    let size = queue.size();
    if waiting > size {
        return Err(Broken::Index {
            available,
            next,
            waiting,
            size,
        });
    }
    Ok(())
}

impl<B: Block> Shared<B> {
    fn answer(&self, head: u16, written: u32) {
        let memory = self.serving.memory.as_ref();
        // Answered only while the machine's memory is mapped: once it is let
        // go, the answer would reach memory of the storage server's own, and
        // the request stays marked in flight for the next session to do.
        self.serving.mapped.while_mapped(|| {
            let mut queue = locked(&self.queue);
            if let Some(tracked) = &self.tracked {
                tracked.answering(head);
            }
            if let Err(error) = queue.add_used(memory, head, written) {
                tracing::warn!(queue = self.index, %error, "cannot answer a request");
            }
            #[cfg(feature = "testing")]
            super::ending::reached(super::ending::Point::Answered);
            if let Some(tracked) = &self.tracked {
                tracked.answered(head, queue.next_used());
            }
            match queue.needs_notification(memory) {
                Ok(false) => {}
                Ok(true) | Err(_) => {
                    if let Some(call) = locked(&self.call).as_ref()
                        && let Err(error) = call.write(1)
                    {
                        tracing::warn!(queue = self.index, %error, "cannot call the frontend");
                    }
                }
            }
        });
        self.settle_one();
    }

    fn settle_one(&self) {
        let mut in_flight = locked(&self.in_flight);
        *in_flight -= 1;
        if *in_flight == 0 {
            self.settled.notify_all();
        }
    }

    fn carry_out(
        self: &Arc<Self>,
        head: u16,
        descriptors: Vec<Descriptor>,
        asked: Asked,
        done: Option<Box<dyn FnOnce() + Send>>,
    ) {
        let shared = self.clone();
        self.serving.workers.run(move || {
            let serving = &shared.serving;
            // A write that waits in the disk once the session has ended
            // (its memory let go) waits no more: it is not written, and not
            // answered below, so it stays in flight for a next session.
            let serving_for = crate::engine::serving::Serving::begin(serving.mapped.ended());
            let answer = request::handle(
                serving.memory.as_ref(),
                serving.mapped.as_ref(),
                serving.disk.as_ref(),
                &serving.id,
                &descriptors,
                asked,
            );
            #[cfg(feature = "testing")]
            super::ending::reached(super::ending::Point::Written);
            drop(serving_for);
            match answer.given_up {
                true => shared.settle_one(),
                false => shared.answer(head, answer.written),
            }
            if let Some(done) = done {
                done();
            }
        });
    }

    fn take(self: &Arc<Self>) -> Result<bool, Broken> {
        let memory = self.serving.memory.as_ref();
        let (taken, more) = pass(&mut locked(&self.queue), memory)?;
        if let Some(tracked) = &self.tracked {
            for (head, _) in &taken {
                tracked.taken(*head, self.counter.fetch_add(1, Ordering::Relaxed));
            }
        }
        self.dispatch(taken);
        Ok(more)
    }

    /// Takes again what the vmm's region marks in flight, in the order it was
    /// first taken, before anything new: marked still, it is carried out as
    /// when it was taken.
    fn take_again(self: &Arc<Self>, heads: &[u16]) {
        let memory = self.serving.memory.as_ref();
        let (table, size) = {
            let queue = locked(&self.queue);
            (queue.desc_table(), queue.size())
        };
        let mut again = Vec::with_capacity(heads.len());
        for head in heads {
            match chain_at(memory, table, size, *head) {
                Some(descriptors) => again.push((*head, descriptors)),
                None => {
                    tracing::warn!(
                        volume = %self.serving.volume,
                        queue = self.index,
                        head,
                        "a request marked in flight is not a chain the ring could have given (its guest changed it while the device held it): it is not taken again, and stays unanswered, so the guest waits for it until the machine is started again"
                    );
                }
            }
        }
        self.dispatch(again);
    }

    fn dispatch(self: &Arc<Self>, taken: Vec<(u16, Vec<Descriptor>)>) {
        let memory = self.serving.memory.as_ref();
        *locked(&self.in_flight) += taken.len();
        for (head, descriptors) in taken {
            let asked = request::asked(memory, &descriptors);
            match asked.order() {
                Order::Goes => self.carry_out(head, descriptors, asked, None),
                Order::Changes { flush } => {
                    let waiting = Box::new(Held {
                        shared: self.clone(),
                        head,
                        descriptors,
                        asked,
                        flush,
                    });
                    if let Some(now) = self.serving.gate.admit(waiting) {
                        now.go(Box::new(|| {}));
                    }
                }
            }
        }
    }

    fn settle(&self) {
        let mut in_flight = locked(&self.in_flight);
        while *in_flight > 0 {
            in_flight = self
                .settled
                .wait(in_flight)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

struct Held<B> {
    shared: Arc<Shared<B>>,
    head: u16,
    descriptors: Vec<Descriptor>,
    asked: Asked,
    flush: bool,
}

impl<B: Block> Waiting for Held<B> {
    fn flush(&self) -> bool {
        self.flush
    }

    fn go(self: Box<Self>, done: Box<dyn FnOnce() + Send>) {
        let Self {
            shared,
            head,
            descriptors,
            asked,
            ..
        } = *self;
        shared.carry_out(head, descriptors, asked, Some(done));
    }

    fn drop_unanswered(self: Box<Self>) {
        self.shared.settle_one();
    }
}

pub struct Running {
    stop: EventFd,
    thread: JoinHandle<u16>,
}

impl Running {
    pub fn start<B: Block>(
        index: usize,
        queue: Queue,
        kick: EventFd,
        call: Call,
        serving: Serving<B>,
        tracking: Option<Tracking>,
    ) -> std::io::Result<Self> {
        let stop = EventFd::new(EFD_NONBLOCK)?;
        let (tracked, again, counter) = match tracking {
            Some(Tracking {
                tracked,
                again,
                counter,
            }) => (Some(tracked), again, counter),
            None => (None, Vec::new(), 1),
        };
        let shared = Arc::new(Shared {
            index,
            serving,
            queue: Mutex::new(queue),
            call,
            in_flight: Mutex::new(0),
            settled: Condvar::new(),
            tracked,
            counter: AtomicU64::new(counter),
        });
        let stopping = stop.try_clone()?;
        let thread = std::thread::Builder::new()
            .name(format!("virtax-blk-q{index}"))
            .spawn(move || {
                shared.take_again(&again);
                run(&shared, &kick, &stopping)
            })?;
        Ok(Self { stop, thread })
    }

    pub fn stop(self) -> u16 {
        if let Err(error) = self.stop.write(1) {
            tracing::error!(%error, "cannot stop a queue");
        }
        self.thread.join().unwrap_or_else(|_| {
            tracing::error!("a queue's thread panicked");
            0
        })
    }
}

/// Takes and carries out the queue's requests whenever the guest kicks,
/// until it is stopped. A queue found broken is said to be once and takes
/// nothing more: whatever the guest writes or kicks, it waits to be stopped
/// and set up again, as a device reset does.
fn run<B: Block>(shared: &Arc<Shared<B>>, kick: &EventFd, stop: &EventFd) -> u16 {
    let mut ready = true;
    let mut broken = false;
    loop {
        while ready && !broken {
            match shared.take() {
                Ok(more) => ready = more,
                Err(error) => {
                    tracing::error!(queue = shared.index, %error, "the queue is broken; it takes no more requests until the device is set up again");
                    broken = true;
                }
            }
        }
        let mut polled = [
            libc::pollfd {
                fd: kick.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: polled is an array of two pollfd that outlives the call.
        let polling = unsafe { libc::poll(polled.as_mut_ptr(), 2, -1) };
        if polling < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            tracing::error!(queue = shared.index, "cannot wait for the queue");
            break;
        }
        if polled[1].revents != 0 {
            break;
        }
        if polled[0].revents != 0 {
            let _ = kick.read();
            ready = true;
        }
    }
    // On a save, what was taken after the vmm's stop forced the gate, and
    // held there because the disk is short of room, is sent now that nothing
    // more is taken: settle waits for every request taken, and the stop is
    // answered only once each is, so none may wait for room. At a session's
    // end the gate is abandoned first, with the machine's memory no longer
    // mapped, and this sends nothing.
    shared.serving.gate.force();
    shared.settle();
    locked(&shared.queue).next_avail()
}
