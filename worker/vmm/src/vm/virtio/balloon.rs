use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::JoinHandle;

use virtio_queue::{Queue, QueueT};
use vm_memory::{GuestAddress, GuestMemoryBackend, GuestMemoryMmap, GuestMemoryRegion};

use crate::vm::memory::Giver;

use super::ring::{self, Stop};
use super::{Activation, Active, Backend, Ending, Position, Positions, RING_EVENT_IDX, VERSION_1};

const QUEUE_SIZE: u16 = 128;
const REPORTING: u64 = 1 << 5;
/// Never offered: with it, a guest that poisons or zeroes the pages it frees
/// trusts a page it reported to read back as it left it, and a page given
/// back over a frozen layer reads as that layer has it.
#[cfg(test)]
const PAGE_POISON: u64 = 1 << 4;
const INFLATE: usize = 0;
const DEFLATE: usize = 1;
const REPORT: usize = 2;
const QUEUES: u16 = 3;
const CONFIG: usize = 8;

#[derive(Default)]
pub struct Given(AtomicU64);

impl Given {
    pub fn bytes(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

struct Worker {
    stop: Stop,
    thread: JoinHandle<Vec<Option<Queue>>>,
}

pub struct Balloon {
    given: Arc<Given>,
    giver: Arc<Giver>,
    worker: Option<Worker>,
}

impl Balloon {
    pub fn new(given: Arc<Given>, giver: Arc<Giver>) -> Self {
        Self {
            given,
            giver,
            worker: None,
        }
    }
}

impl Backend for Balloon {
    fn id(&self) -> u16 {
        5
    }

    fn class(&self) -> u32 {
        0x05_00_00
    }

    fn features(&self) -> u64 {
        VERSION_1 | RING_EVENT_IDX | REPORTING
    }

    fn queues(&self) -> u16 {
        QUEUES
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        let config = [0u8; CONFIG];
        for (byte, value) in data
            .iter_mut()
            .zip(config.iter().chain(std::iter::repeat(&0)))
        {
            *byte = *value;
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.reset().end();
        let stop = Stop::new()?;
        let serving = Serving {
            memory: activation.memory,
            given: self.given.clone(),
            giver: self.giver.clone(),
            stop: stop.clone(),
            queues: activation.queues,
        };
        let thread = std::thread::Builder::new()
            .name("virtax-balloon".into())
            .spawn(move || serving.run())?;
        self.worker = Some(Worker { stop, thread });
        Ok(())
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let Some(worker) = self.worker.take() else {
            return Ok(vec![None; usize::from(QUEUES)]);
        };
        worker.stop.set();
        let queues = worker
            .thread
            .join()
            .map_err(|_| anyhow::anyhow!("the balloon's queue thread panicked"))?;
        Ok(queues
            .iter()
            .map(|queue| queue.as_ref().map(Position::of))
            .collect())
    }

    fn reset(&mut self) -> Ending {
        let mut ending = Ending::default();
        if let Some(worker) = self.worker.take() {
            worker.stop.set();
            ending.join(worker.thread);
        }
        ending
    }
}

impl Drop for Balloon {
    fn drop(&mut self) {
        self.reset().end();
    }
}

struct Serving {
    memory: GuestMemoryMmap,
    given: Arc<Given>,
    giver: Arc<Giver>,
    stop: Stop,
    queues: Vec<Option<Active>>,
}

impl Serving {
    fn run(mut self) -> Vec<Option<Queue>> {
        let mut again = [false; QUEUES as usize];
        for index in [INFLATE, DEFLATE, REPORT] {
            again[index] = self.serve(index);
        }
        loop {
            if again.contains(&true) {
                for index in [INFLATE, DEFLATE, REPORT] {
                    if again[index] {
                        again[index] = self.serve(index);
                    }
                }
                continue;
            }
            let mut polled: Vec<libc::pollfd> = self
                .queues
                .iter()
                .map(|active| libc::pollfd {
                    fd: active.as_ref().map_or(-1, |active| active.kick.as_raw_fd()),
                    events: libc::POLLIN,
                    revents: 0,
                })
                .collect();
            polled.push(libc::pollfd {
                fd: self.stop.fd(),
                events: libc::POLLIN,
                revents: 0,
            });
            let count = libc::nfds_t::try_from(polled.len()).unwrap_or(0);
            // SAFETY: polled is a valid array of pollfd of that length that outlives the call.
            let ready = unsafe { libc::poll(polled.as_mut_ptr(), count, -1) };
            if ready < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            if polled.last().is_some_and(|stop| stop.revents != 0) {
                break;
            }
            for index in 0..self.queues.len() {
                if polled[index].revents != 0 {
                    if let Some(active) = &self.queues[index] {
                        let _ = active.kick.read();
                    }
                    again[index] = self.serve(index);
                }
            }
        }
        self.queues
            .into_iter()
            .map(|active| active.map(|active| active.queue))
            .collect()
    }

    /// Serves queue `index` for one pass: whether the pass spent its budget.
    fn serve(&mut self, index: usize) -> bool {
        let memory = &self.memory;
        let stop = &self.stop;
        let given = &self.given;
        let giver = &self.giver;
        let Some(Some(active)) = self.queues.get_mut(index) else {
            return false;
        };
        let served = (|| -> Result<bool, virtio_queue::Error> {
            let queue: &mut Queue = &mut active.queue;
            let mut pass = ring::Pass::budgeted(stop, queue);
            loop {
                queue.disable_notification(memory)?;
                if !ring::reachable(queue, memory) {
                    return Ok(false);
                }
                while let Some(chain) = pass.next(queue, memory) {
                    let head = chain.head_index();
                    if index == REPORT {
                        // The host is asked once for each run of places
                        // that follow one another, not once for each part.
                        let size = usize::from(queue.size());
                        let mut run: Option<(GuestAddress, u64)> = None;
                        let mut over = false;
                        for (part, descriptor) in chain.take(size + 1).enumerate() {
                            if part == size {
                                over = true;
                                break;
                            }
                            let (at, length) = (descriptor.addr(), u64::from(descriptor.len()));
                            run = match run {
                                Some((start, so_far))
                                    if start.0.checked_add(so_far) == Some(at.0) =>
                                {
                                    Some((start, so_far + length))
                                }
                                Some((start, so_far)) => {
                                    let bytes = give_back(memory, giver, start, so_far);
                                    given.0.fetch_add(bytes, Ordering::Relaxed);
                                    Some((at, length))
                                }
                                None => Some((at, length)),
                            };
                        }
                        if over {
                            ring::wrong(
                                queue,
                                "a request links more parts than the queue has places",
                            );
                            return Ok(false);
                        }
                        if let Some((start, length)) = run {
                            let bytes = give_back(memory, giver, start, length);
                            given.0.fetch_add(bytes, Ordering::Relaxed);
                        }
                    }
                    queue.add_used(memory, head, 0)?;
                }
                // Spent, it goes around again at once: what it used is told
                // when a pass finds the ring empty, as before.
                if pass.spent() {
                    return Ok(true);
                }
                if stop.is_set() {
                    break;
                }
                if !queue.enable_notification(memory)? {
                    break;
                }
            }
            if queue.needs_notification(memory)? {
                active.interrupt.trigger();
            }
            Ok(pass.spent())
        })();
        match served {
            Ok(spent) => spent,
            Err(error) => {
                tracing::warn!(%error, queue = index, "the balloon's queue failed");
                false
            }
        }
    }
}

/// Gives the host back the machine's memory from `at` on for `length`
/// bytes, region by region: what was given back.
fn give_back(memory: &GuestMemoryMmap, giver: &Giver, at: GuestAddress, length: u64) -> u64 {
    let (mut at, mut left, mut given) = (at, length, 0);
    while left > 0 {
        let Some(region) = memory.find_region(at) else {
            break;
        };
        let Some(file) = region.file_offset() else {
            break;
        };
        let within = at.0 - region.start_addr().0;
        let length = left.min(region.len() - within);
        given += giver.give_back(file.start() + within, length);
        left -= length;
        at = GuestAddress(at.0 + length);
    }
    given
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The balloon offers free page reporting and never page poisoning: a
    /// guest that would trust a reported page's bytes then turns reporting
    /// off itself, since the host module gives a page back as the layers
    /// below have it, not as the guest left it.
    #[test]
    fn the_balloon_reports_free_pages_and_never_offers_page_poisoning() {
        let file = Arc::new(tempfile::tempfile().unwrap());
        let balloon = Balloon::new(Arc::default(), Arc::new(Giver::Punch(file)));
        assert_ne!(balloon.features() & REPORTING, 0);
        assert_eq!(balloon.features() & PAGE_POISON, 0);
    }

    /// A range given back that does not begin or end on a page gives back
    /// only the whole pages within it: the bytes of a page it covers in part
    /// are kept, as a guest's own memory beside what it said is free.
    #[test]
    fn memory_given_back_by_a_punch_is_whole_pages_and_keeps_the_rest_of_a_page_it_covers_in_part()
    {
        use std::os::unix::fs::FileExt;
        let file = Arc::new(tempfile::tempfile().unwrap());
        file.write_all_at(&[0x5a; 4 * 4096], 0).unwrap();
        let giver = Giver::Punch(file.clone());
        assert_eq!(
            giver.give_back(100, 2 * 4096),
            4096,
            "the one whole page within"
        );
        let mut bytes = vec![0u8; 4 * 4096];
        file.read_exact_at(&mut bytes, 0).unwrap();
        assert!(
            bytes[..4096].iter().all(|byte| *byte == 0x5a),
            "the first page is kept whole"
        );
        assert!(
            bytes[4096..8192].iter().all(|byte| *byte == 0),
            "the page within is given back"
        );
        assert!(
            bytes[8192..].iter().all(|byte| *byte == 0x5a),
            "the page after is kept whole"
        );
        assert_eq!(
            giver.give_back(4196, 100),
            0,
            "less than a page gives nothing back"
        );
    }
}
