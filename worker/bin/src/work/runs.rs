//! Whether this worker has run each machine's guest since the machine came
//! here, as control asks before it brings a moved machine back (Reach.Runs),
//! and the machines this worker said it does not run. Such a saying is a
//! promise that the cluster acts on: from then on this worker takes nothing
//! more of that machine and never runs it, until the cluster places the
//! machine on it anew. The promises are kept in a file beside the worker's
//! other files, so that a worker started again keeps them too.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::bail;
use serde::{Deserialize, Serialize};

use crate::names::{MachineId, NodeName};
use crate::state::State;

/// What this worker knows of one machine's guest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Guest {
    /// Its guest is being started or resumed here now; `unsure` when whether
    /// it ran here was not known before (a vmm found paused, or a resume that
    /// did not say how it ended).
    Starting { unsure: bool },
    /// Its guest has run here since the machine came here.
    Ran,
    /// A vmm found here after this worker started again holds it paused:
    /// whether its guest ran here before is not known, and this worker has
    /// not resumed it since.
    Unknown,
    /// Its resume did not say how it ended, nor did its vmm: its guest may
    /// run. Never promised, whoever asks.
    MayRun,
}

/// The longest an answer waits for a start of the machine's guest that is
/// under way here to end. Whoever asks waits longer for the answer, so that a
/// worker that answers is never taken for one that does not.
pub const STARTING_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// What this worker answers when asked whether it runs a machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    /// Its guest has run here since it came.
    Runs,
    /// It has no vmm here, or one that holds it only built ahead or landed
    /// and never let run: it surely does not run here, and keeps to that.
    DoesNot,
    /// This worker cannot tell.
    CannotTell,
    /// Its guest is being started here now: ask again in a moment.
    Starting,
}

/// A promise that this worker does not run a machine, made with the cluster
/// at position `at` or past it (the asker's view, or this worker's own if that
/// was further): it ends once a view of this worker at or past `at` shows the
/// machine not on its way to this worker (brought back, stopped, or placed
/// anew).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Promise {
    #[serde(default)]
    at: u64,
}

#[derive(Debug, Default)]
pub struct RunsHere {
    guests: BTreeMap<MachineId, Guest>,
    /// What was known of the guest of a machine given up here whose guest ran
    /// or may have: kept while the machine is still on its way here, so that
    /// no promise is made over what the guest wrote.
    ended: BTreeMap<MachineId, Guest>,
    promised: BTreeMap<MachineId, Promise>,
    /// The machines this worker is opening the disks of, from the moment it
    /// orders them taken over until they are open here or every one is given
    /// up again: nothing is said or promised of their guests meanwhile, since
    /// a take-over ordered here may still land.
    opening: std::collections::BTreeSet<MachineId>,
    path: Option<PathBuf>,
    steps: Steps,
    /// The position of this worker's view when it was last followed.
    seen: u64,
    /// The machines' guests this worker holds are known: its promises are
    /// read and every vmm found when it started has said what it holds.
    /// Nothing is answered false, nor promised, before.
    ready: bool,
}

/// What the promises' file is written with.
struct Steps(Arc<dyn super::durable::Steps>);

impl Default for Steps {
    fn default() -> Self {
        Self(Arc::new(super::durable::Disk))
    }
}

impl std::fmt::Debug for Steps {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Steps")
    }
}

/// Shared between the worker and whoever answers for it.
pub type Runs = Arc<Mutex<RunsHere>>;

fn lock(runs: &Runs) -> std::sync::MutexGuard<'_, RunsHere> {
    runs.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Where the promises are kept: beside the file of what the worker holds.
pub fn path(held: &Path) -> PathBuf {
    held.with_file_name("said-not.json")
}

impl RunsHere {
    /// Keeps the promises on this worker's disk: whether they are kept.
    fn keep(&self) -> Result<(), String> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let steps = &*self.steps.0;
        let kept = match self.promised.is_empty() {
            true => super::durable::remove(steps, path, super::durable::Keeping::Synced)
                .map_err(|error| error.to_string()),
            false => serde_json::to_vec(&self.promised)
                .map_err(|error| error.to_string())
                .and_then(|bytes| {
                    super::durable::replace(steps, path, &bytes, super::durable::Keeping::Synced)
                        .map_err(|error| error.to_string())
                }),
        };
        if let Err(error) = &kept {
            tracing::error!(path = %path.display(), "the machines this worker said it does not run are not kept: {error}");
        }
        kept
    }
}

/// Keeps the promises at `path` from now on, and takes those kept there before
/// (as a worker started again finds them). A file there that does not read
/// stops the worker: forgotten promises would let a machine this worker said
/// it does not run start here too.
pub fn kept_at(runs: &Runs, path: PathBuf) -> anyhow::Result<()> {
    let found: BTreeMap<MachineId, Promise> =
        super::durable::read_kept_as(&path, "the machines this worker said it does not run")?
            .unwrap_or_default();
    let mut here = lock(runs);
    for (id, promise) in found {
        tracing::info!(%id, "this worker said it does not run the machine, before it started again: it keeps to that");
        here.promised.entry(id).or_insert(promise);
    }
    here.path = Some(path);
    Ok(())
}

/// Writes the promises' file with `steps` from now on.
pub fn written_with(runs: &Runs, steps: Arc<dyn super::durable::Steps>) {
    lock(runs).steps = Steps(steps);
}

/// What this worker answers of `id` now, to an asker whose view is at `at`
/// (if it says): from what this worker did with the guest, never from its
/// view, so at once. An answer that it does not run it is a promise, made
/// under the same lock that a start of its guest takes, and made only once it
/// is kept on this worker's disk: one it cannot keep it does not make, and
/// says instead that it cannot tell. With `keep`, a worker
/// that cannot tell (a vmm found paused after it started again, not resumed
/// since) promises too, since it has not run the guest since then.
pub fn answer(runs: &Runs, id: &MachineId, at: Option<u64>, keep: bool) -> Answer {
    let mut here = lock(runs);
    if !here.ready || here.opening.contains(id) {
        return Answer::CannotTell;
    }
    match here.guests.get(id).or_else(|| here.ended.get(id)) {
        Some(Guest::Ran) => Answer::Runs,
        Some(Guest::Starting { .. }) => Answer::Starting,
        Some(Guest::MayRun) => Answer::CannotTell,
        Some(Guest::Unknown) if !keep => Answer::CannotTell,
        Some(Guest::Unknown) | None => {
            let at = at.unwrap_or(0).max(here.seen);
            let before = here.promised.get(id).copied();
            let promise = here.promised.entry(id.clone()).or_default();
            if promise.at < at {
                promise.at = at;
            }
            if here.keep().is_err() {
                match before {
                    Some(before) => here.promised.insert(id.clone(), before),
                    None => here.promised.remove(id),
                };
                tracing::warn!(%id, "this worker cannot keep a saying that it does not run the machine, so it does not make it: it says it cannot tell");
                return Answer::CannotTell;
            }
            tracing::info!(%id, at, "this worker says it does not run the machine: it takes nothing more of it and never runs it until a view at or past that position has it not on its way here");
            Answer::DoesNot
        }
    }
}

/// Marks `id` as having its disks opened here, unless this worker promised
/// not to run it: then nothing of it is to be opened. While it is marked,
/// whether its guest runs here cannot be told, so nothing is promised.
pub fn begin_opening(runs: &Runs, id: &MachineId) -> anyhow::Result<()> {
    let mut here = lock(runs);
    if here.promised.contains_key(id) {
        bail!(
            "this worker said it does not run the machine, and the cluster has not placed it here anew: its disks are not opened here"
        );
    }
    here.opening.insert(id.clone());
    Ok(())
}

/// Whether `id`'s disks are being opened here, asked without answering.
#[cfg(test)]
pub fn is_opening(runs: &Runs, id: &MachineId) -> bool {
    lock(runs).opening.contains(id)
}

/// `id`'s disks are no longer being opened here.
pub fn opening(runs: &Runs, id: &MachineId, opening: bool) {
    let mut here = lock(runs);
    match opening {
        true => here.opening.insert(id.clone()),
        false => here.opening.remove(id),
    };
}

/// Refuses whatever this worker would take of `id` (what is sent of it, or
/// the call to run it) while it has promised not to run it.
pub fn takes(runs: &Runs, id: &MachineId) -> Result<(), String> {
    let promised = lock(runs).promised.contains_key(id);
    match promised {
        true => Err(format!(
            "this worker said it does not run machine {id}: it takes nothing more of it until the cluster places it here anew"
        )),
        false => Ok(()),
    }
}

/// Whether `id`'s guest may be started or resumed here now: never while this
/// worker has promised not to run it, nor while its latest view has the
/// machine neither on this worker nor moving to it (`toward`); otherwise it is
/// starting.
pub fn may_start(runs: &Runs, id: &MachineId, toward: bool) -> anyhow::Result<()> {
    let mut here = lock(runs);
    if here.promised.contains_key(id) {
        bail!(
            "this worker said it does not run the machine, and the cluster has not placed it here anew: its guest is not started"
        );
    }
    if !toward {
        bail!(
            "this worker's view has the machine neither on this worker nor moving to it: its guest is not started here"
        );
    }
    let unsure = match here.guests.get(id) {
        Some(Guest::Ran) => return Ok(()),
        Some(Guest::Unknown | Guest::MayRun) => true,
        Some(Guest::Starting { unsure }) => *unsure,
        None => here.ended.get(id).is_some_and(|ended| *ended != Guest::Ran),
    };
    here.ended.remove(id);
    here.guests.insert(id.clone(), Guest::Starting { unsure });
    Ok(())
}

/// `id`'s start or resume is over: its guest runs (`ran`), or it was left
/// paused or not started at all, and has not run here.
pub fn started(runs: &Runs, id: &MachineId, ran: bool) {
    let mut here = lock(runs);
    match ran {
        true => {
            here.guests.insert(id.clone(), Guest::Ran);
        }
        false => match here.guests.get(id) {
            Some(Guest::Starting { unsure: false }) => {
                here.guests.remove(id);
            }
            Some(Guest::Starting { unsure: true }) => {
                here.guests.insert(id.clone(), Guest::Unknown);
            }
            _ => {}
        },
    }
}

/// This worker knows the guests it holds now: its promises are read and every
/// vmm it found has said what it holds.
pub fn ready(runs: &Runs) {
    let mut here = lock(runs);
    if !here.ready {
        here.ready = true;
        tracing::info!(
            "this worker knows which guests it holds: it answers whether it runs a machine from now on"
        );
    }
}

/// `id`'s resume did not say how it ended: whether its guest runs here now
/// is not known, unless it is known to have run already.
pub fn unsure(runs: &Runs, id: &MachineId) {
    let mut here = lock(runs);
    if here.guests.get(id) != Some(&Guest::Ran) {
        here.guests.insert(id.clone(), Guest::MayRun);
    }
}

/// `id`'s vmm itself says its guest is paused (a pause it answered, or what
/// it holds): a guest that may have run since a resume that said nothing is
/// now as one found paused, which may be promised to an asker that keeps.
pub fn paused_said(runs: &Runs, id: &MachineId) {
    let mut here = lock(runs);
    if here.guests.get(id) == Some(&Guest::MayRun) {
        here.guests.insert(id.clone(), Guest::Unknown);
    }
}

/// A vmm found here holds `id` with its guest running, or paused.
pub fn found(runs: &Runs, id: &MachineId, running: bool) {
    let guest = if running { Guest::Ran } else { Guest::Unknown };
    lock(runs).guests.insert(id.clone(), guest);
}

/// `id` is no longer held here. A guest that ran here, or may have, is still
/// answered so while the machine is on its way here ([`follow`] ends it):
/// the cluster never brings back a machine over what its guest wrote here.
pub fn gone(runs: &Runs, id: &MachineId) {
    let mut here = lock(runs);
    match here.guests.remove(id) {
        Some(guest @ (Guest::Ran | Guest::MayRun | Guest::Unknown)) => {
            here.ended.insert(id.clone(), guest);
        }
        Some(Guest::Starting { .. }) | None => {}
    }
}

/// Follows each promise with this worker's view: `view` gives the position it
/// is at least at and the view, read after the promises are. A promise ends
/// once a view at or past its position shows its machine not on its way to
/// this worker: gone from the cluster, placed on another worker, or on this
/// one and not arriving (placed anew, by a start).
pub fn follow(runs: &Runs, view: impl FnOnce() -> (u64, Arc<State>), node: &NodeName) {
    let (seen, state) = view();
    let mut here = lock(runs);
    here.seen = here.seen.max(seen);
    here.ended.retain(|id, _| {
        state
            .machines
            .get(id)
            .is_some_and(|machine| machine.on.as_ref() == Some(node) && machine.arriving.is_some())
    });
    if here.promised.is_empty() {
        return;
    }
    let before = here.promised.clone();
    here.promised.retain(|id, promise| {
        if seen < promise.at {
            return true;
        }
        let arriving_here = state.machines.get(id).is_some_and(|machine| {
            machine.on.as_ref() == Some(node) && machine.arriving.is_some()
        });
        if !arriving_here {
            tracing::info!(%id, at = promise.at, seen, "the machine is no longer on its way here: what this worker said of it is over");
        }
        arriving_here
    });
    if here.promised != before {
        // One not kept leaves the file holding a promise that is over: a
        // worker started again keeps to it, the safe side, until it ends again.
        let _ = here.keep();
    }
}

#[cfg(test)]
pub fn promised(runs: &Runs, id: &MachineId) -> bool {
    lock(runs).promised.contains_key(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id() -> MachineId {
        MachineId::from("m")
    }

    fn machine(on: &str, arriving: Option<&str>) -> crate::state::Machine {
        crate::state::Machine {
            interrupt_controller: crate::state::InterruptController::GicV3,
            most: None,
            shape: crate::state::Shape {
                cpus: 1,
                memory: 1 << 20,
                boot: "root".into(),
                nets: Vec::new(),
            },
            boot: crate::state::Boot::Kernel {
                kernel: "/kernel".into(),
                command_line: String::new(),
                assets: None,
            },
            disks: Vec::new(),
            on: Some(NodeName::from(on)),
            phase: crate::state::Phase::Running,
            wanted: crate::state::Phase::Running,
            from: None,
            regions: Vec::new(),
            moving: None,
            gently: None,
            held_still_at_most: None,
            ended: None,
            arriving: arriving.map(NodeName::from),
            begin: None,
        }
    }

    fn view(on: &str, arriving: Option<&str>) -> Arc<State> {
        let mut state = State::new(64 << 20, Vec::new());
        state.machines.insert(id(), machine(on, arriving));
        Arc::new(state)
    }

    /// A machine whose guest ran here and that is given up here while it is
    /// still on its way here (its guest stopped by itself before the cluster
    /// knew it ran) is answered as run, never promised, until a view has it
    /// no longer arriving here: a back would go over what its guest wrote.
    #[test]
    fn a_guest_that_ran_and_was_given_up_is_never_promised_while_it_arrives() {
        let runs = Runs::default();
        let node = NodeName::from("worker-1");
        ready(&runs);
        may_start(&runs, &id(), true).unwrap();
        started(&runs, &id(), true);
        gone(&runs, &id());
        follow(&runs, || (5, view("worker-1", Some("worker-0"))), &node);
        assert_eq!(
            answer(&runs, &id(), Some(5), true),
            Answer::Runs,
            "its guest ran here: given up, it is still answered so while it arrives"
        );
        assert!(!promised(&runs, &id()));
        follow(&runs, || (6, view("worker-1", None)), &node);
        assert_eq!(
            answer(&runs, &id(), Some(6), false),
            Answer::DoesNot,
            "once it no longer arrives here, what was known of it is over"
        );
        let started_again = MachineId::from("again");
        may_start(&runs, &started_again, true).unwrap();
        started(&runs, &started_again, true);
        gone(&runs, &started_again);
        may_start(&runs, &started_again, true).unwrap();
        started(&runs, &started_again, false);
        assert_eq!(
            answer(&runs, &started_again, None, false),
            Answer::DoesNot,
            "a start here anew is what is known of it from then on"
        );
    }

    #[test]
    fn each_answer_follows_what_this_worker_did_with_the_guest() {
        let runs = Runs::default();
        assert_eq!(
            answer(&runs, &id(), None, false),
            Answer::CannotTell,
            "nothing is answered before this worker knows its guests"
        );
        ready(&runs);
        may_start(&runs, &id(), true).unwrap();
        assert_eq!(answer(&runs, &id(), None, false), Answer::Starting);
        started(&runs, &id(), true);
        assert_eq!(answer(&runs, &id(), None, false), Answer::Runs);
        may_start(&runs, &id(), true).unwrap();
        started(&runs, &id(), false);
        assert_eq!(
            answer(&runs, &id(), None, false),
            Answer::Runs,
            "a resume that fails does not undo that it ran"
        );
        gone(&runs, &id());
        found(&runs, &id(), false);
        assert_eq!(
            answer(&runs, &id(), None, false),
            Answer::CannotTell,
            "found paused after a restart"
        );
        assert_eq!(
            answer(&runs, &id(), Some(9), true),
            Answer::DoesNot,
            "asked to keep from running it, it promises: it has not resumed it since"
        );
        assert!(promised(&runs, &id()));
        let resumed = MachineId::from("resume-lost");
        may_start(&runs, &resumed, true).unwrap();
        unsure(&runs, &resumed);
        assert_eq!(
            answer(&runs, &resumed, Some(9), true),
            Answer::CannotTell,
            "a guest whose resume said nothing may run: never promised, even asked to keep"
        );
        assert!(!promised(&runs, &resumed));
        let other = MachineId::from("never-run");
        may_start(&runs, &other, true).unwrap();
        started(&runs, &other, false);
        assert_eq!(
            answer(&runs, &other, None, false),
            Answer::DoesNot,
            "built ahead or landed, never let run"
        );
        assert!(
            may_start(&runs, &MachineId::from("elsewhere"), false).is_err(),
            "never started while the view has it neither here nor moving here"
        );
    }

    #[test]
    fn a_promise_holds_from_the_askers_position_until_a_view_past_it_has_the_machine_not_arriving_here()
     {
        let directory = tempfile::tempdir().unwrap();
        let file = path(&directory.path().join("held.json"));
        let here = NodeName::from("worker-1");
        let runs = Runs::default();
        kept_at(&runs, file.clone()).unwrap();
        ready(&runs);
        follow(&runs, || (5, view("worker-0", None)), &here);
        assert_eq!(
            answer(&runs, &id(), Some(20), false),
            Answer::DoesNot,
            "answered at once, its view behind the asker's"
        );
        assert!(takes(&runs, &id()).is_err());
        assert!(may_start(&runs, &id(), true).is_err());
        let again = Runs::default();
        kept_at(&again, file.clone()).unwrap();
        assert!(
            promised(&again, &id()),
            "a worker started again keeps to it"
        );
        follow(&again, || (12, view("worker-0", None)), &here);
        assert!(
            promised(&again, &id()),
            "a view behind the asker's position ends nothing, whatever it shows"
        );
        follow(&again, || (20, view("worker-1", Some("worker-0"))), &here);
        assert!(promised(&again, &id()), "still on its way here");
        follow(&again, || (25, view("worker-0", None)), &here);
        assert!(!promised(&again, &id()), "brought back: it is over");
        assert!(!file.exists(), "and nothing is kept for it");
        let placed = Runs::default();
        ready(&placed);
        assert_eq!(answer(&placed, &id(), Some(30), false), Answer::DoesNot);
        follow(&placed, || (31, view("worker-1", None)), &here);
        assert!(
            !promised(&placed, &id()),
            "brought back and started here anew between two looks: it is over, and the start may run"
        );
        assert!(may_start(&placed, &id(), true).is_ok());
    }

    /// A power loss after the last promise ended leaves no promise to keep:
    /// the file's removal is made safe as it is removed.
    #[test]
    fn a_power_loss_after_the_last_promise_ends_keeps_none() {
        use super::super::durable::power_loss::{Lost, PowerLoss};
        let directory = tempfile::tempdir().unwrap();
        let file = path(&directory.path().join("held.json"));
        let here = NodeName::from("worker-1");
        let steps = Arc::new(PowerLoss::default());
        let runs = Runs::default();
        kept_at(&runs, file.clone()).unwrap();
        written_with(
            &runs,
            steps.clone() as Arc<dyn super::super::durable::Steps>,
        );
        ready(&runs);
        follow(&runs, || (5, view("worker-0", None)), &here);
        assert_eq!(answer(&runs, &id(), Some(20), false), Answer::DoesNot);
        assert!(file.exists(), "the promise is kept");
        follow(&runs, || (25, view("worker-0", None)), &here);
        assert!(!promised(&runs, &id()), "it is over");
        steps.lose(Lost::Names);
        assert!(!file.exists(), "a power loss puts no promise back");
        let again = Runs::default();
        kept_at(&again, file.clone()).unwrap();
        assert!(!promised(&again, &id()));
    }

    /// A saying that this worker does not run a machine is made only once it
    /// is kept on its disk: one its disk will not take is not made, the
    /// answer is that it cannot tell, and a worker started again has no
    /// promise; once the disk takes it, it is made.
    #[test]
    fn a_saying_this_worker_cannot_keep_is_not_made_and_it_says_it_cannot_tell() {
        struct Refusing(std::sync::atomic::AtomicBool);
        impl super::super::durable::Steps for Refusing {
            fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
                match self.0.load(std::sync::atomic::Ordering::SeqCst) {
                    true => Err(std::io::Error::from_raw_os_error(libc::ENOSPC)),
                    false => std::fs::write(path, bytes),
                }
            }
            fn sync(&self, _: &Path) -> std::io::Result<()> {
                Ok(())
            }
            fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
                std::fs::rename(from, to)
            }
            fn remove(&self, path: &Path) -> std::io::Result<()> {
                std::fs::remove_file(path)
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let file = path(&directory.path().join("held.json"));
        let steps = Arc::new(Refusing(std::sync::atomic::AtomicBool::new(true)));
        let runs = Runs::default();
        kept_at(&runs, file.clone()).unwrap();
        written_with(
            &runs,
            steps.clone() as Arc<dyn super::super::durable::Steps>,
        );
        ready(&runs);
        assert_eq!(answer(&runs, &id(), Some(20), false), Answer::CannotTell);
        assert!(!promised(&runs, &id()), "no promise is made");
        assert!(takes(&runs, &id()).is_ok(), "nothing of it is refused");
        assert!(!file.exists(), "nothing is kept");
        let again = Runs::default();
        kept_at(&again, file.clone()).unwrap();
        assert!(!promised(&again, &id()), "a worker started again has none");
        steps.0.store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(answer(&runs, &id(), Some(20), false), Answer::DoesNot);
        assert!(promised(&runs, &id()) && file.exists(), "kept, then made");
    }

    /// A file of promises that does not read, as a power loss could leave a
    /// file not made safe, stops the worker in words that name it: it is never
    /// taken for no promise.
    #[test]
    fn promises_that_do_not_read_stop_the_worker_in_words_that_name_the_file() {
        let directory = tempfile::tempdir().unwrap();
        let file = path(&directory.path().join("held.json"));
        std::fs::write(&file, [0u8; 24]).unwrap();
        let refused = kept_at(&Runs::default(), file.clone()).unwrap_err();
        let said = format!("{refused:#}");
        assert!(
            said.contains(&file.display().to_string())
                && said.contains("does not read as the machines this worker said it does not run")
                && said.contains("does not start"),
            "{said}"
        );
    }
}
