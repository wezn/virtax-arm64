//! A driver's writes to a queue it started, and a device whose queues
//! cannot be taken up again after a pause or from a saved state.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use vm_memory::{Address, Bytes, GuestAddress};

use super::*;

const MEMORY: u64 = 1 << 20;
const ACKNOWLEDGE: u8 = 1;
const DRIVER: u8 = 2;

fn memory() -> GuestMemoryMmap {
    GuestMemoryMmap::from_ranges(&[(GuestAddress(0), MEMORY as usize)]).expect("memory")
}

fn setting(desc: u64) -> Setting {
    Setting {
        size: 16,
        vector: NO_VECTOR,
        enabled: true,
        desc,
        avail: 0x2000,
        used: 0x3000,
    }
}

#[test]
fn a_queue_is_set_only_before_it_is_enabled_and_before_the_driver_is_ok() {
    let unset = Setting {
        enabled: false,
        ..setting(0x1000)
    };
    assert!(unset.writable(0), "before anything");
    assert!(unset.writable(ACKNOWLEDGE | DRIVER | FEATURES_OK));
    assert!(
        !unset.writable(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK),
        "not once the driver is ok"
    );
    assert!(
        !setting(0x1000).writable(0),
        "not once the queue is enabled"
    );
}

#[test]
fn a_queue_outside_the_machines_memory_or_across_two_regions_does_not_fit() {
    assert!(setting(0x1000).fits(256, &memory()).is_ok());
    assert!(setting(MEMORY + 0x1000).fits(256, &memory()).is_err());
    assert!(setting(0x1000).fits(256, &two_regions()).is_ok());
    assert!(
        setting(MEMORY - 128).fits(256, &two_regions()).is_err(),
        "a descriptor table of 256 bytes from 128 bytes before the second region"
    );
}

/// A backend that takes whatever it is given, counting its activations, or,
/// while `failing`, cannot start, as when the host cannot serve the device.
struct Taking {
    activated: Arc<AtomicUsize>,
    failing: Arc<AtomicBool>,
    /// How many times a mend of it was asked for.
    mends: Arc<AtomicUsize>,
    /// What it offers now: nothing, as a block whose link is down.
    offers: Arc<AtomicU64>,
}

impl Backend for Taking {
    fn id(&self) -> u16 {
        2
    }
    fn class(&self) -> u32 {
        0x01_8000
    }
    fn features(&self) -> u64 {
        self.offers.load(Ordering::SeqCst)
    }
    fn queues(&self) -> u16 {
        1
    }
    fn queue_size(&self) -> u16 {
        256
    }
    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }
    fn activate(&mut self, _activation: Activation) -> anyhow::Result<()> {
        self.activated.fetch_add(1, Ordering::SeqCst);
        anyhow::ensure!(
            !self.failing.load(Ordering::SeqCst),
            "the host cannot serve the device"
        );
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        Ok(vec![Some(Position::settled(0))])
    }
    fn reset(&mut self) -> crate::vm::virtio::Ending {
        crate::vm::virtio::Ending::default()
    }
    fn mend_later(&self) {
        self.mends.fetch_add(1, Ordering::SeqCst);
    }
}

fn transport(activated: &Arc<AtomicUsize>) -> Transport {
    transport_in(activated, memory())
}

/// Memory of two regions of 1 MiB each, the second straight after the
/// first, each a mapping of its own, as the machine's are.
fn two_regions() -> GuestMemoryMmap {
    GuestMemoryMmap::from_ranges(&[
        (GuestAddress(0), MEMORY as usize),
        (GuestAddress(MEMORY), MEMORY as usize),
    ])
    .expect("memory")
}

fn transport_in(activated: &Arc<AtomicUsize>, memory: GuestMemoryMmap) -> Transport {
    transport_of(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        activated,
        &Arc::new(AtomicBool::new(false)),
        memory,
    )
}

fn transport_of(
    label: Label,
    activated: &Arc<AtomicUsize>,
    failing: &Arc<AtomicBool>,
    memory: GuestMemoryMmap,
) -> Transport {
    transport_mended(label, activated, failing, &Arc::default(), memory)
}

/// As [`transport_of`], counting in `mends` each mend its backend is asked.
fn transport_mended(
    label: Label,
    activated: &Arc<AtomicUsize>,
    failing: &Arc<AtomicBool>,
    mends: &Arc<AtomicUsize>,
    memory: GuestMemoryMmap,
) -> Transport {
    transport_offering(
        label,
        activated,
        failing,
        mends,
        &Arc::new(AtomicU64::new(1 << 32)),
        memory,
    )
}

/// As [`transport_mended`], its backend offering what `offers` holds.
fn transport_offering(
    label: Label,
    activated: &Arc<AtomicUsize>,
    failing: &Arc<AtomicBool>,
    mends: &Arc<AtomicUsize>,
    offers: &Arc<AtomicU64>,
    memory: GuestMemoryMmap,
) -> Transport {
    let vm = crate::vm::arch::machine_for_tests();
    let routes = Arc::new(Routes::new(Arc::new(vm), Default::default()).expect("routes"));
    Transport::new(
        label,
        Box::new(Taking {
            activated: Arc::clone(activated),
            failing: Arc::clone(failing),
            mends: Arc::clone(mends),
            offers: Arc::clone(offers),
        }),
        routes,
        Arc::new(Windows(Vec::new())),
        memory,
        0xe000_0000,
        0,
    )
    .expect("a transport")
}

/// Sets queue 0 at `desc` and starts the device, as a driver does.
fn started(transport: &mut Transport, desc: u64) {
    transport.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER));
    transport.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK));
    transport.write_common(0x16, 0);
    transport.write_common(0x18, 16);
    transport.write_common(0x20, desc & 0xffff_ffff);
    transport.write_common(0x24, desc >> 32);
    transport.write_common(0x28, 0x2000);
    transport.write_common(0x30, 0x3000);
    transport.write_common(0x1c, 1);
    transport.write_common(
        0x14,
        u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK),
    );
}

/// A queue address written once the driver is ok is ignored: the device
/// is paused, saved, taken up again and restored as it was set.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_queue_address_written_once_the_driver_is_ok_changes_nothing_a_pause_or_a_restore_takes_up() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    assert_eq!(activated.load(Ordering::SeqCst), 1, "started by its driver");
    device.write_common(0x16, 0);
    device.write_common(0x20, MEMORY + 0x1000);
    device.write_common(0x18, 4);
    device.write_common(0x1c, 0);
    assert_eq!(device.read_common(0x20), 0x1000, "the address is as set");
    assert_eq!(device.read_common(0x18), 16, "the size is as set");
    assert_eq!(device.read_common(0x1c), 1, "the queue stays enabled");
    let saved = device.save().expect("saved");
    device.thaw();
    assert!(
        !device.lost() && device.running(),
        "taken up after the pause"
    );
    let mut restored = transport(&activated);
    restored.restore(&saved).expect("restored");
    assert!(restored.running(), "it runs on from the state");
}

/// A driver's start, a pause and its resume, and a restore each start the
/// device as they did, its status as its driver set it; a reset after any of
/// them lets its driver start it again, and a restored device is one its
/// driver started, so a start of it again without a reset starts nothing.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_start_a_resume_and_a_restore_start_the_device_and_a_reset_lets_its_driver_start_it_again() {
    let ok = u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK);
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    assert_eq!(activated.load(Ordering::SeqCst), 1, "started by its driver");
    assert_eq!(
        device.read_common(0x14),
        ok,
        "its status as its driver set it"
    );
    device.quiesce().expect("paused");
    device.thaw();
    assert_eq!(
        activated.load(Ordering::SeqCst),
        2,
        "started again after the pause"
    );
    assert!(device.running(), "it runs after the pause");
    assert_eq!(
        device.read_common(0x14),
        ok,
        "its status unchanged by the pause"
    );
    device.write_common(0x14, 0);
    started(&mut device, 0x1000);
    assert_eq!(
        activated.load(Ordering::SeqCst),
        3,
        "a reset lets its driver start it again"
    );
    assert_eq!(device.read_common(0x14), ok);
    let saved = device.save().expect("saved");
    device.thaw();
    let restored_activated = Arc::new(AtomicUsize::new(0));
    let mut restored = transport(&restored_activated);
    restored.restore(&saved).expect("restored");
    assert_eq!(
        restored_activated.load(Ordering::SeqCst),
        1,
        "started from the state"
    );
    assert!(restored.running(), "it runs on from the state");
    assert_eq!(restored.read_common(0x14), ok, "its status as saved");
    restored.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK));
    restored.write_common(0x14, ok);
    assert_eq!(
        restored_activated.load(Ordering::SeqCst),
        1,
        "a start without a reset starts nothing"
    );
    assert_eq!(restored.read_common(0x14), ok | u64::from(NEEDS_RESET));
    restored.write_common(0x14, 0);
    started(&mut restored, 0x1000);
    assert_eq!(
        restored_activated.load(Ordering::SeqCst),
        2,
        "a reset lets its driver start it again"
    );
    assert_eq!(restored.read_common(0x14), ok);
}

/// A block whose driver set DRIVER_OK again without a reset comes back from
/// its state as its driver left it: still needing a reset, nothing started,
/// until its driver gives it one.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_block_started_again_without_a_reset_comes_back_from_its_state_still_needing_one() {
    let ok = u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK);
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    device.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK));
    device.write_common(0x14, ok);
    assert_eq!(device.read_common(0x14), ok | u64::from(NEEDS_RESET));
    let saved = device.save().expect("saved");
    let restored_activated = Arc::new(AtomicUsize::new(0));
    let mut restored = transport(&restored_activated);
    restored.restore(&saved).expect("restored");
    assert_eq!(
        restored.read_common(0x14),
        ok | u64::from(NEEDS_RESET),
        "its status as its driver left it"
    );
    assert_eq!(
        restored_activated.load(Ordering::SeqCst),
        0,
        "nothing is started"
    );
    assert!(!restored.running() && !restored.lost());
    let again = restored.save().expect("saved again");
    let mut moved = transport(&restored_activated);
    moved.restore(&again).expect("restored again");
    assert_eq!(moved.read_common(0x14), ok | u64::from(NEEDS_RESET));
    moved.write_common(0x14, 0);
    started(&mut moved, 0x1000);
    assert_eq!(
        restored_activated.load(Ordering::SeqCst),
        1,
        "a reset lets its driver start it"
    );
    assert_eq!(moved.read_common(0x14), ok);
    let saved = moved.save().expect("saved once reset");
    assert!(
        !saved.transport.as_ref().expect("a transport").started_again,
        "a reset clears it"
    );
}

/// A block a build before left needing a reset when its link went down, its
/// state holding DRIVER_OK and NEEDS_RESET, goes on from its state.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_block_left_needing_a_reset_by_its_link_in_a_state_of_a_build_before_goes_on() {
    let ok = u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK);
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    let mut saved = device.save().expect("saved");
    saved.transport.as_mut().expect("a transport").status |= u32::from(NEEDS_RESET);
    let restored_activated = Arc::new(AtomicUsize::new(0));
    let mut restored = transport(&restored_activated);
    restored.restore(&saved).expect("restored");
    assert_eq!(restored.read_common(0x14), ok, "it needs no reset");
    assert_eq!(restored_activated.load(Ordering::SeqCst), 1, "it goes on");
    assert!(restored.running());
}

/// Queues that cannot be taken up again, as a state an earlier build saved
/// after such a write holds, leave the device needing a reset, not lost: the
/// machine runs on, and the state can be had back.
#[test]
#[ignore = "needs /dev/kvm"]
fn queues_that_cannot_be_taken_up_leave_the_device_needing_a_reset() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    assert_eq!(device.needing_reset(), None, "a sound device is not named");
    device.quiesce().expect("paused");
    device.settings[0].desc = MEMORY + 0x1000;
    device.thaw();
    assert!(!device.lost(), "not lost: the machine can run on");
    assert_ne!(device.status & NEEDS_RESET, 0, "it needs a reset");
    assert!(!device.running());
    assert_eq!(
        device.needing_reset().as_deref(),
        Some("block root"),
        "it is named by its kind and name"
    );

    let mut saved = device.save().expect("saved");
    let transport_state = saved.transport.as_mut().expect("a transport");
    transport_state.status &= !u32::from(NEEDS_RESET);
    let mut restored = transport(&activated);
    restored.restore(&saved).expect("the state is had back");
    assert_ne!(
        restored.status & NEEDS_RESET,
        0,
        "it comes back needing a reset"
    );

    restored.write_common(
        0x14,
        u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK),
    );
    assert_ne!(
        restored.status & NEEDS_RESET,
        0,
        "the driver does not clear it but by a reset"
    );
    assert_eq!(restored.needing_reset().as_deref(), Some("block root"));
    restored.write_common(0x14, 0);
    assert_eq!(restored.status, 0, "reset");
    assert_eq!(restored.needing_reset(), None, "reset, it is named no more");
    started(&mut restored, 0x1000);
    assert!(restored.running(), "set anew, it runs");
}

/// A device the host cannot start when its driver starts it needs a reset,
/// but is not named as one the machine left so: the queues it set are sound,
/// and the fault is not the machine's. Nor is it named once had back from a
/// state saved so.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_device_the_host_cannot_start_is_not_named_as_left_needing_a_reset() {
    let activated = Arc::new(AtomicUsize::new(0));
    let failing = Arc::new(AtomicBool::new(true));
    let eth0 = || Label {
        kind: saved::Kind::Net,
        name: String::from("eth0"),
    };
    let mut device = transport_of(eth0(), &activated, &failing, memory());
    started(&mut device, 0x1000);
    assert_eq!(activated.load(Ordering::SeqCst), 1, "the backend was asked");
    assert_ne!(device.status & NEEDS_RESET, 0, "it needs a reset");
    assert!(!device.running());
    assert_eq!(device.needing_reset(), None, "not named: the host failed");

    let saved = device.save().expect("saved");
    failing.store(false, Ordering::SeqCst);
    let mut restored = transport_of(eth0(), &activated, &failing, memory());
    restored.restore(&saved).expect("restored");
    assert_ne!(restored.status & NEEDS_RESET, 0, "it still needs a reset");
    assert_eq!(restored.needing_reset(), None, "nor named once restored");
    restored.write_common(0x14, 0);
    started(&mut restored, 0x1000);
    assert!(restored.running(), "reset and set anew, it runs");
}

/// A saved device whose ring runs from one region of the machine's memory
/// into the next, as a state saved before such rings were refused can hold,
/// comes back needing a reset: the machine comes up, the device keeps the
/// settings it was saved with, and its driver can set it anew.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_restored_device_whose_ring_crosses_two_regions_comes_back_needing_a_reset() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport_in(&activated, two_regions());
    started(&mut device, 0x1000);
    let mut saved = device.save().expect("saved");
    let across = MEMORY - 128;
    saved.transport.as_mut().expect("a transport").queues[0].desc = across;
    let mut restored = transport_in(&activated, two_regions());
    let before = activated.load(Ordering::SeqCst);
    restored
        .restore(&saved)
        .expect("the machine comes up from the state");
    assert_ne!(restored.status & NEEDS_RESET, 0, "the device needs a reset");
    assert!(!restored.running() && !restored.lost());
    assert_eq!(
        activated.load(Ordering::SeqCst),
        before,
        "nothing is handed to the backend"
    );
    assert_eq!(
        restored.read_common(0x20),
        across,
        "its saved settings are kept"
    );
}

#[test]
fn a_device_is_shown_by_its_kind_and_name_and_the_only_one_of_its_kind_by_its_name() {
    let shown = |kind, name: &str| {
        Label {
            kind,
            name: name.to_owned(),
        }
        .shown()
    };
    assert_eq!(shown(saved::Kind::Net, "eth0"), "net eth0");
    assert_eq!(shown(saved::Kind::Block, "root"), "block root");
    assert_eq!(shown(saved::Kind::Vsock, "vsock"), "vsock");
    assert_eq!(shown(saved::Kind::Balloon, "balloon"), "balloon");
    assert_eq!(shown(saved::Kind::Gpu, "gpu"), "gpu");
}

/// Where each activation of a device started its ring 0: how it was
/// activated, its next available and next used index.
type Starts = Arc<std::sync::Mutex<Vec<(Activated, u16, u16)>>>;

/// A backend that keeps where each of its activations starts ring 0, and,
/// while refusing, will not stop for requests still in flight.
struct Remembering(Starts, Arc<AtomicBool>);

impl Backend for Remembering {
    fn id(&self) -> u16 {
        2
    }
    fn class(&self) -> u32 {
        0x01_8000
    }
    fn features(&self) -> u64 {
        1 << 32
    }
    fn queues(&self) -> u16 {
        1
    }
    fn queue_size(&self) -> u16 {
        256
    }
    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }
    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        let queue = &activation.queues[0].as_ref().expect("ring 0").queue;
        self.0
            .lock()
            .unwrap()
            .push((activation.activated, queue.next_avail(), queue.next_used()));
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        if self.1.load(Ordering::SeqCst) {
            return Err(vhost_user::InFlight::for_tests().into());
        }
        Ok(vec![None])
    }
    fn reset(&mut self) -> crate::vm::virtio::Ending {
        crate::vm::virtio::Ending::default()
    }
}

fn remembering(memory: &GuestMemoryMmap, refusing: bool) -> (Transport, Starts) {
    let vm = crate::vm::arch::machine_for_tests();
    let routes = Arc::new(Routes::new(Arc::new(vm), Default::default()).expect("routes"));
    let starts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let device = Transport::new(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        Box::new(Remembering(
            starts.clone(),
            Arc::new(AtomicBool::new(refusing)),
        )),
        routes,
        Arc::new(Windows(Vec::new())),
        memory.clone(),
        0xe000_0000,
        0,
    )
    .expect("a transport");
    (device, starts)
}

/// A save refused because a block's storage server did not answer what it
/// took leaves no state, and the machine, resumed, goes on: the block from
/// the last request it was answered, on a new session.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_save_refused_for_requests_in_flight_leaves_the_block_going_on_from_what_was_answered() {
    let memory = memory();
    let (mut device, starts) = remembering(&memory, true);
    started(&mut device, 0x1000);
    memory.write_obj(7u16, GuestAddress(0x2002)).unwrap();
    memory.write_obj(4u16, GuestAddress(0x3002)).unwrap();
    let refused = device.save().expect_err("no state is taken");
    assert!(refused.downcast_ref::<vhost_user::InFlight>().is_some());
    assert!(device.lost(), "the block is to be joined again");
    device.thaw();
    device.repair();
    assert!(!device.lost() && device.running(), "it goes on");
    assert_eq!(
        starts.lock().unwrap().last().copied(),
        Some((Activated::AfterPause, 4, 4)),
        "from the last request the machine was answered"
    );
}

/// A block whose storage server went away with no save (it restarted, or
/// its link broke) while the machine wrote: the device goes on from the
/// used index in the machine's memory, so each request the machine gave
/// and was not answered is asked again, once, and none it was answered is.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_block_whose_link_broke_while_the_machine_wrote_asks_again_exactly_what_was_not_answered() {
    let memory = memory();
    let (mut device, starts) = remembering(&memory, false);
    started(&mut device, 0x1000);
    memory
        .write_obj(7u16, GuestAddress(0x2002))
        .expect("the machine gave 7 requests");
    memory
        .write_obj(4u16, GuestAddress(0x3002))
        .expect("and was answered 4");
    device.repair();
    assert!(device.running() && !device.lost(), "the device goes on");
    assert_eq!(
        *starts.lock().unwrap(),
        [(Activated::ByDriver, 0, 0), (Activated::AfterPause, 4, 4)],
        "requests 4, 5 and 6 are asked again; 0 to 3 are not"
    );
}

/// A device whose reset leaves an ending that takes a while: what a thread
/// of the device does as it ends.
struct Slowly {
    ended: Arc<AtomicBool>,
}

impl Backend for Slowly {
    fn id(&self) -> u16 {
        2
    }
    fn class(&self) -> u32 {
        0x01_8000
    }
    fn features(&self) -> u64 {
        1 << 32
    }
    fn queues(&self) -> u16 {
        1
    }
    fn queue_size(&self) -> u16 {
        256
    }
    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }
    fn activate(&mut self, _activation: Activation) -> anyhow::Result<()> {
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        Ok(vec![Some(Position::settled(0))])
    }
    fn reset(&mut self) -> crate::vm::virtio::Ending {
        let ended = self.ended.clone();
        let mut ending = crate::vm::virtio::Ending::default();
        ending.then(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            ended.store(true, Ordering::SeqCst);
        });
        ending
    }
}

/// A driver writes 0 to the device's status, as Linux's virtio-pci and the
/// firmware's driver do to reset it, and reads the status back: once its
/// write has returned the device has ended and the status reads 0 at once,
/// so a driver that does not wait for it finds the reset done.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_reset_written_to_the_status_is_done_when_the_write_returns() {
    let vm = crate::vm::arch::machine_for_tests();
    let routes = Arc::new(Routes::new(Arc::new(vm), Default::default()).expect("routes"));
    let ended = Arc::new(AtomicBool::new(false));
    let base = 0xe000_0000;
    let mut device = Transport::new(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        Box::new(Slowly {
            ended: ended.clone(),
        }),
        routes,
        Arc::new(Windows(vec![(base, 0x1000_0000)])),
        memory(),
        base,
        0,
    )
    .expect("a transport");
    device.config_write(
        crate::vm::pci::COMMAND,
        &crate::vm::pci::COMMAND_MEMORY.to_le_bytes(),
    );
    started(&mut device, 0x1000);
    let root = Arc::new(std::sync::Mutex::new(crate::vm::pci::Root::new()));
    assert!(crate::vm::bus::lock(&root).place(1, Box::new(device)));
    let mut window = crate::vm::pci::Window { root, base: 0 };
    use crate::vm::bus::Device as _;
    window.write(base + COMMON + 0x14, &[0]);
    assert!(
        ended.load(Ordering::SeqCst),
        "the device has ended once the write returns"
    );
    let mut status = [0xffu8];
    window.read(base + COMMON + 0x14, &mut status);
    assert_eq!(status, [0], "the status reads 0 at once");
}

/// A device whose start ends what served it before, as every device of the
/// vmm's own does: what was running ends only when let end.
struct Restarting {
    running: bool,
    gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    began: Arc<AtomicBool>,
    activated: Arc<AtomicUsize>,
}

impl Backend for Restarting {
    fn id(&self) -> u16 {
        2
    }
    fn class(&self) -> u32 {
        0x01_8000
    }
    fn features(&self) -> u64 {
        1 << 32
    }
    fn queues(&self) -> u16 {
        1
    }
    fn queue_size(&self) -> u16 {
        256
    }
    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }
    fn activate(&mut self, _activation: Activation) -> anyhow::Result<()> {
        self.reset().end();
        self.running = true;
        self.activated.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        Ok(vec![Some(Position::settled(0))])
    }
    fn reset(&mut self) -> crate::vm::virtio::Ending {
        let mut ending = crate::vm::virtio::Ending::default();
        if std::mem::take(&mut self.running) {
            let (gate, began) = (self.gate.clone(), self.began.clone());
            ending.then(move || {
                began.store(true, Ordering::SeqCst);
                let (open, told) = &*gate;
                let mut open = open.lock().unwrap();
                while !*open {
                    open = told.wait(open).unwrap();
                }
            });
        }
        ending
    }
}

/// A driver clears DRIVER_OK without a reset and sets it again: nothing is
/// started, the device says it needs a reset, and what served it ends once
/// the PCI root's lock is let go, before the write returns. Meanwhile
/// another device's registers are read. A reset and a start then start it.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_driver_s_start_over_a_running_device_starts_nothing_and_ends_it_with_the_root_free() {
    let vm = Arc::new(crate::vm::arch::machine_for_tests());
    let routes = Arc::new(Routes::new(vm, Default::default()).expect("routes"));
    let gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)> = Arc::default();
    let began = Arc::new(AtomicBool::new(false));
    let restarted = Arc::new(AtomicUsize::new(0));
    let (base, other) = (0xe000_0000, 0xe001_0000);
    let windows = Arc::new(Windows(vec![(base, 0x1000_0000)]));
    let made = |backend: Box<dyn Backend>, at| {
        let mut device = Transport::new(
            Label {
                kind: saved::Kind::Block,
                name: format!("at-{at:x}"),
            },
            backend,
            routes.clone(),
            windows.clone(),
            memory(),
            at,
            0,
        )
        .expect("a transport");
        device.config_write(
            crate::vm::pci::COMMAND,
            &crate::vm::pci::COMMAND_MEMORY.to_le_bytes(),
        );
        started(&mut device, 0x1000);
        device
    };
    let restarting = made(
        Box::new(Restarting {
            running: false,
            gate: gate.clone(),
            began: began.clone(),
            activated: restarted.clone(),
        }),
        base,
    );
    let activated = Arc::new(AtomicUsize::new(0));
    let reading = made(
        Box::new(Taking {
            activated,
            failing: Arc::new(AtomicBool::new(false)),
            mends: Arc::default(),
            offers: Arc::new(AtomicU64::new(1 << 32)),
        }),
        other,
    );
    let root = Arc::new(std::sync::Mutex::new(crate::vm::pci::Root::new()));
    assert!(crate::vm::bus::lock(&root).place(1, Box::new(restarting)));
    assert!(crate::vm::bus::lock(&root).place(2, Box::new(reading)));
    use crate::vm::bus::Device as _;
    let writing = std::thread::spawn({
        let root = root.clone();
        move || {
            let mut window = crate::vm::pci::Window { root, base: 0 };
            window.write(base + COMMON + 0x14, &[ACKNOWLEDGE | DRIVER | FEATURES_OK]);
            window.write(
                base + COMMON + 0x14,
                &[ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK],
            );
        }
    });
    let since = std::time::Instant::now();
    while !began.load(Ordering::SeqCst) {
        assert!(
            since.elapsed() < std::time::Duration::from_secs(5),
            "the start ends what ran before"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let read = std::thread::spawn({
        let root = root.clone();
        move || {
            let mut status = [0u8];
            crate::vm::pci::Window { root, base: 0 }.read(other + COMMON + 0x14, &mut status);
            status
        }
    });
    let since = std::time::Instant::now();
    while !read.is_finished() && since.elapsed() < std::time::Duration::from_secs(2) {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let read_meanwhile = read.is_finished();
    let written_meanwhile = writing.is_finished();
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    writing.join().unwrap();
    assert!(
        read_meanwhile,
        "another device's registers are read while the start ends what ran"
    );
    assert_eq!(
        read.join().unwrap(),
        [ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK]
    );
    assert!(
        !written_meanwhile,
        "the write returns once what ran has ended"
    );
    assert_eq!(restarted.load(Ordering::SeqCst), 1, "nothing is started");
    let mut window = crate::vm::pci::Window { root, base: 0 };
    let mut status = [0u8];
    window.read(base + COMMON + 0x14, &mut status);
    assert_eq!(
        status[0],
        ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK | NEEDS_RESET,
        "the device says it needs a reset"
    );
    began.store(false, Ordering::SeqCst);
    window.write(base + COMMON + 0x14, &[0]);
    window.write(base + COMMON + 0x14, &[ACKNOWLEDGE | DRIVER]);
    window.write(base + COMMON + 0x14, &[ACKNOWLEDGE | DRIVER | FEATURES_OK]);
    for (at, value) in [(0x20, 0x1000u32), (0x28, 0x2000), (0x30, 0x3000)] {
        window.write(base + COMMON + at, &value.to_le_bytes());
    }
    window.write(base + COMMON + 0x16, &0u16.to_le_bytes());
    window.write(base + COMMON + 0x18, &16u16.to_le_bytes());
    window.write(base + COMMON + 0x1c, &1u16.to_le_bytes());
    window.write(
        base + COMMON + 0x14,
        &[ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK],
    );
    window.read(base + COMMON + 0x14, &mut status);
    assert_eq!(status[0], ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK);
    assert_eq!(
        restarted.load(Ordering::SeqCst),
        2,
        "a reset and a start start the device"
    );
    assert!(
        !began.load(Ordering::SeqCst),
        "nothing ran beside it to end"
    );
}

/// A driver clears DRIVER_OK of a device of the vmm's own, its ring kept
/// full, and sets it again without a reset: the thread that served the ring
/// has ended once the write returns, and no other serves it, the device
/// saying it needs a reset. A reset and a start then serve each request
/// once.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_driver_s_start_over_a_running_device_leaves_no_thread_on_its_ring() {
    use crate::vm::bus::Device as _;
    const SIZE: u16 = 16;
    const CHAINS: u16 = 8;
    const REQUESTS: u64 = 0x8000;
    let vm = Arc::new(crate::vm::arch::machine_for_tests());
    let routes = Arc::new(Routes::new(vm, Default::default()).expect("routes"));
    let memory = memory();
    for chain in 0..CHAINS {
        let (first, second) = (u64::from(chain) * 2, u64::from(chain) * 2 + 1);
        let request = REQUESTS + u64::from(chain) * 8;
        let at = |index: u64| GuestAddress(0x1000 + index * 16);
        memory.write_obj(request, at(first)).unwrap();
        memory.write_obj(4u32, at(first).unchecked_add(8)).unwrap();
        memory.write_obj(1u16, at(first).unchecked_add(12)).unwrap();
        memory
            .write_obj(u16::try_from(second).unwrap(), at(first).unchecked_add(14))
            .unwrap();
        memory.write_obj(request + 4, at(second)).unwrap();
        memory.write_obj(4u32, at(second).unchecked_add(8)).unwrap();
        memory
            .write_obj(2u16, at(second).unchecked_add(12))
            .unwrap();
        memory.write_obj(0u32, GuestAddress(request)).unwrap();
    }
    let base = 0xe000_0000;
    let mut device = Transport::new(
        Label {
            kind: saved::Kind::Assets,
            name: String::from("kept-full"),
        },
        Box::new(super::pmem::Pmem::new(0, 0)),
        routes,
        Arc::new(Windows(vec![(base, 0x1000_0000)])),
        memory.clone(),
        base,
        0,
    )
    .expect("a transport");
    device.config_write(
        crate::vm::pci::COMMAND,
        &crate::vm::pci::COMMAND_MEMORY.to_le_bytes(),
    );
    started(&mut device, 0x1000);
    let root = Arc::new(std::sync::Mutex::new(crate::vm::pci::Root::new()));
    assert!(crate::vm::bus::lock(&root).place(1, Box::new(device)));
    let used = || memory.read_obj::<u16>(GuestAddress(0x3002)).unwrap();
    let offer = |given: u16, count: u16| {
        for index in 0..count {
            let given = given.wrapping_add(index);
            memory
                .write_obj(
                    (given % CHAINS) * 2,
                    GuestAddress(0x2004 + u64::from(given % SIZE) * 2),
                )
                .unwrap();
        }
        memory
            .write_obj(given.wrapping_add(count), GuestAddress(0x2002))
            .unwrap();
    };
    let kick = |root: &Arc<std::sync::Mutex<crate::vm::pci::Root>>| {
        crate::vm::pci::Window {
            root: root.clone(),
            base: 0,
        }
        .write(base + NOTIFY, &0u16.to_le_bytes());
    };
    let feeding = Arc::new(AtomicBool::new(true));
    let feeder = std::thread::spawn({
        let (memory, root, feeding) = (memory.clone(), root.clone(), feeding.clone());
        move || {
            let mut given = 0u16;
            while feeding.load(Ordering::SeqCst) {
                let used: u16 = memory.read_obj(GuestAddress(0x3002)).unwrap();
                while given.wrapping_sub(used) < CHAINS {
                    memory
                        .write_obj(
                            (given % CHAINS) * 2,
                            GuestAddress(0x2004 + u64::from(given % SIZE) * 2),
                        )
                        .unwrap();
                    given = given.wrapping_add(1);
                }
                memory.write_obj(given, GuestAddress(0x2002)).unwrap();
                crate::vm::pci::Window {
                    root: root.clone(),
                    base: 0,
                }
                .write(base + NOTIFY, &0u16.to_le_bytes());
                std::thread::yield_now();
            }
            given
        }
    });
    let since = std::time::Instant::now();
    while used() < SIZE * 4 {
        assert!(
            since.elapsed() < std::time::Duration::from_secs(5),
            "the device serves its ring"
        );
        std::thread::yield_now();
    }
    let mut window = crate::vm::pci::Window {
        root: root.clone(),
        base: 0,
    };
    window.write(base + COMMON + 0x14, &[ACKNOWLEDGE | DRIVER | FEATURES_OK]);
    window.write(
        base + COMMON + 0x14,
        &[ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK],
    );
    let served = used();
    feeding.store(false, Ordering::SeqCst);
    let given = feeder.join().unwrap();
    let mut status = [0u8];
    window.read(base + COMMON + 0x14, &mut status);
    assert_ne!(
        status[0] & NEEDS_RESET,
        0,
        "the device says it needs a reset"
    );
    offer(given, CHAINS.min(SIZE - given.wrapping_sub(served)));
    kick(&root);
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert_eq!(
        used(),
        served,
        "no thread serves the ring once the write returns"
    );

    window.write(base + COMMON + 0x14, &[0]);
    memory.write_obj(0u16, GuestAddress(0x2002)).unwrap();
    memory.write_obj(0u16, GuestAddress(0x3002)).unwrap();
    window.write(base + COMMON + 0x14, &[ACKNOWLEDGE | DRIVER]);
    window.write(base + COMMON + 0x14, &[ACKNOWLEDGE | DRIVER | FEATURES_OK]);
    window.write(base + COMMON + 0x16, &0u16.to_le_bytes());
    window.write(base + COMMON + 0x18, &SIZE.to_le_bytes());
    for (at, value) in [(0x20, 0x1000u32), (0x28, 0x2000), (0x30, 0x3000)] {
        window.write(base + COMMON + at, &value.to_le_bytes());
    }
    window.write(base + COMMON + 0x1c, &1u16.to_le_bytes());
    window.write(
        base + COMMON + 0x14,
        &[ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK],
    );
    offer(0, CHAINS);
    kick(&root);
    let since = std::time::Instant::now();
    while used() != CHAINS {
        assert!(
            since.elapsed() < std::time::Duration::from_secs(5),
            "a reset and a start serve the ring: {} of {CHAINS}",
            used()
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert_eq!(used(), CHAINS, "each request is served once");
}

/// A device whose link broke while it ran, and that its driver then reset,
/// is not lost: a pause leaves it resumable while it stays reset, and its
/// driver starts it again afresh.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_device_its_driver_reset_after_its_link_broke_is_resumable_and_starts_again() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    Function::lose(&mut device);
    assert!(device.lost(), "its link broke while it ran");
    device.write_common(0x14, 0);
    assert!(!device.lost(), "reset by its driver, nothing of it is owed");
    device.quiesce().expect("paused");
    device.thaw();
    device.repair();
    assert!(!device.lost(), "and a resume finds nothing lost");
    started(&mut device, 0x1000);
    assert!(device.running() && !device.lost());
    assert_eq!(
        activated.load(Ordering::SeqCst),
        2,
        "its driver started it again"
    );
}

/// A driver that writes a queue's addresses eight bytes at once sets each
/// whole, as one that writes them four bytes at a time does.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_queue_address_written_eight_bytes_at_once_is_set_whole() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    device.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER));
    device.write_common(0x16, 0);
    for (offset, address) in [
        (0x20, 0x1_2345_6000u64),
        (0x28, 0x2_0000_1000),
        (0x30, 0x3_0000_2000),
    ] {
        Function::bar_write(&mut device, offset, &address.to_le_bytes());
        let mut read = [0u8; 8];
        Function::bar_read(&mut device, offset, &mut read);
        assert_eq!(u64::from_le_bytes(read), address, "at {offset:#x}");
    }
}

/// A block whose driver's start found its storage server out of reach waits
/// for it, without holding a resume up, and is started as its driver asked
/// once the server is back: its driver resets no device on its own.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_block_its_driver_could_not_start_for_want_of_its_link_starts_once_the_link_is_back() {
    let activated = Arc::new(AtomicUsize::new(0));
    let failing = Arc::new(AtomicBool::new(true));
    let mut device = transport_of(
        Label {
            kind: saved::Kind::Block,
            name: String::from("data"),
        },
        &activated,
        &failing,
        memory(),
    );
    started(&mut device, 0x1000);
    assert!(!device.running(), "its start was refused");
    assert!(
        Function::unjoined(&device) && !device.lost(),
        "it waits, holding no resume up"
    );
    device.repair();
    assert!(
        !device.running() && Function::unjoined(&device),
        "still out of reach, it waits on"
    );
    failing.store(false, Ordering::SeqCst);
    device.repair();
    assert!(device.running(), "the link back, it runs");
    assert!(!Function::unjoined(&device) && !device.lost());
    assert_eq!(activated.load(Ordering::SeqCst), 3);
}

#[test]
fn shared_memory_has_a_separate_probeable_64_bit_pci_bar() {
    let mut config = Config::new(&Identity {
        vendor: 0x1af4,
        device: 0x1050,
        revision: 1,
        class: 0x03_8000,
        subsystem_vendor: 0x1af4,
        subsystem: 0x40,
    });
    let gib = 1_u64 << 30;
    let low = Windows(vec![(gib, 2 * gib)]);
    let windows = Windows(vec![(gib, 2 * gib), (8 * gib, 4 * gib)]);
    assert!(shared_memory_bar(&mut config, &low, 1, gib).is_err());
    for bad in [0, 1024, gib - 1, 8 * gib] {
        assert!(shared_memory_bar(&mut config, &windows, 1, bad).is_err());
    }
    shared_memory_bar(&mut config, &windows, 1, gib).unwrap();
    assert_eq!(
        shared_memory_base(&config, &windows, gib).unwrap(),
        11 * gib
    );
    assert_eq!(&config.bytes()[0x40..0x48], &[9, 0, 24, 8, 2, 1, 0, 0]);
    assert_eq!(config.get32(0x48), 0);
    assert_eq!(config.get32(0x4c), gib as u32);
    assert_eq!(config.get32(0x50), 0);
    assert_eq!(config.get32(0x54), 0);
    config.write(SHM_BAR, &[0xff; 8]);
    assert_eq!(config.get32(SHM_BAR), 0xc000_000c);
    assert_eq!(config.get32(SHM_BAR + 4), u32::MAX);
    assert!(shared_memory_base(&config, &windows, gib).is_err());
    config.write(SHM_BAR, &(9 * gib + 4096).to_le_bytes());
    assert_eq!(shared_memory_base(&config, &windows, gib).unwrap(), 9 * gib);
    config.write(SHM_BAR, &gib.to_le_bytes());
    assert!(shared_memory_base(&config, &windows, gib).is_err());
}

#[test]
fn shared_memory_encodes_the_high_size_word_for_large_bars() {
    let mut config = Config::new(&Identity {
        vendor: 0x1af4,
        device: 0x1050,
        revision: 1,
        class: 0x03_8000,
        subsystem_vendor: 0x1af4,
        subsystem: 0x40,
    });
    let gib = 1_u64 << 30;
    let windows = Windows(vec![(8 * gib, 16 * gib)]);
    shared_memory_bar(&mut config, &windows, 1, 8 * gib).unwrap();
    assert_eq!(
        shared_memory_base(&config, &windows, 8 * gib).unwrap(),
        16 * gib
    );
    assert_eq!(config.get32(0x4c), 0);
    assert_eq!(config.get32(0x54), 2);
    config.write(SHM_BAR, &[0xff; 8]);
    assert_eq!(config.get32(SHM_BAR), 0xc);
    assert_eq!(config.get32(SHM_BAR + 4), 0xffff_fffe);
    config.write(SHM_BAR, &(9 * gib).to_le_bytes());
    assert_eq!(
        shared_memory_base(&config, &windows, 8 * gib).unwrap(),
        8 * gib
    );
}

/// The turn of a mend asked for a block whose driver's start found its
/// backend out of reach starts only such a block: one its driver started
/// since is left as it is, never started a second time, as a broken link's
/// turn would.
#[test]
#[ignore = "needs /dev/kvm"]
fn an_unjoined_turn_starts_only_a_block_still_waiting_and_leaves_one_started() {
    let activated = Arc::new(AtomicUsize::new(0));
    let failing = Arc::new(AtomicBool::new(false));
    let mut root = crate::vm::pci::Root::new();
    let slot = root.free().expect("a free slot");
    let mut device = transport_of(
        Label {
            kind: saved::Kind::Block,
            name: String::from("data"),
        },
        &activated,
        &failing,
        memory(),
    );
    started(&mut device, 0x1000);
    assert!(root.place(slot, Box::new(device)));
    assert!(!root.repair_unjoined(slot), "nothing waits");
    assert_eq!(
        activated.load(Ordering::SeqCst),
        1,
        "the started block is left as it is"
    );

    let waiting = Arc::new(AtomicUsize::new(0));
    let away = Arc::new(AtomicBool::new(true));
    let other = root.free().expect("another free slot");
    let mut device = transport_of(
        Label {
            kind: saved::Kind::Block,
            name: String::from("more"),
        },
        &waiting,
        &away,
        memory(),
    );
    started(&mut device, 0x1000);
    assert!(root.place(other, Box::new(device)));
    assert!(
        root.repair_unjoined(other),
        "its backend still away, it waits"
    );
    away.store(false, Ordering::SeqCst);
    assert!(
        !root.repair_unjoined(other),
        "its backend back, it is started"
    );
    assert_eq!(waiting.load(Ordering::SeqCst), 3);
}

/// A block a state holds as left needing a reset by its link, restored while
/// its storage server is still out of reach: the machine comes back, the
/// block waits for its server without holding a resume up, and it is started
/// once the server is back.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_block_restored_needing_a_reset_by_its_link_while_its_server_is_away_comes_back_waiting() {
    let label = || Label {
        kind: saved::Kind::Block,
        name: String::from("data"),
    };
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport_of(
        label(),
        &activated,
        &Arc::new(AtomicBool::new(false)),
        memory(),
    );
    started(&mut device, 0x1000);
    let mut saved = device.save().expect("saved");
    saved.transport.as_mut().expect("a transport").status |= u32::from(NEEDS_RESET);
    let restored_activated = Arc::new(AtomicUsize::new(0));
    let away = Arc::new(AtomicBool::new(true));
    let mut restored = transport_of(label(), &restored_activated, &away, memory());
    restored
        .restore(&saved)
        .expect("the machine comes back with its block's server away");
    assert!(!restored.running(), "the block waits");
    assert!(
        Function::unjoined(&restored) && !restored.lost(),
        "holding no resume up"
    );
    away.store(false, Ordering::SeqCst);
    restored.repair();
    assert!(
        restored.running() && !Function::unjoined(&restored),
        "its server back, it runs"
    );
}

/// A block waiting for its backend, started once at a resume while the
/// backend is still away (as a machine held paused at its restore is), asks
/// for its mend again: it is started once the backend is back, without
/// another pause.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_block_started_in_vain_at_a_resume_asks_for_its_mend_again() {
    let activated = Arc::new(AtomicUsize::new(0));
    let away = Arc::new(AtomicBool::new(true));
    let mends = Arc::new(AtomicUsize::new(0));
    let mut device = transport_mended(
        Label {
            kind: saved::Kind::Block,
            name: String::from("data"),
        },
        &activated,
        &away,
        &mends,
        memory(),
    );
    started(&mut device, 0x1000);
    assert_eq!(
        mends.load(Ordering::SeqCst),
        1,
        "its driver's start asked for a mend"
    );
    device.repair();
    assert_eq!(
        mends.load(Ordering::SeqCst),
        2,
        "a start in vain asks for it again"
    );
    assert!(!device.running() && Function::unjoined(&device));
    away.store(false, Ordering::SeqCst);
    device.repair();
    assert!(
        device.running(),
        "the backend back, the mend's turn starts it"
    );
}

/// Asks for features 0 and 32 of a device that offers 32 alone, settles them
/// and starts the device, as a driver that asks beyond the offer would.
fn asked_beyond_the_offer(transport: &mut Transport) {
    transport.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER));
    transport.write_common(0x08, 0);
    transport.write_common(0x0c, 1);
    transport.write_common(0x08, 1);
    transport.write_common(0x0c, 1);
    transport.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK));
    transport.write_common(0x16, 0);
    transport.write_common(0x18, 16);
    transport.write_common(0x20, 0x1000);
    transport.write_common(0x28, 0x2000);
    transport.write_common(0x30, 0x3000);
    transport.write_common(0x1c, 1);
    transport.write_common(
        0x14,
        u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK),
    );
}

/// A device runs only with what it offers: what its driver asks for beyond
/// that is refused at the start, which starts nothing and leaves the device
/// needing a reset, and its state, holding none of it, is carried on.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_device_starts_only_with_features_it_offers_and_its_state_holds_no_other() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    asked_beyond_the_offer(&mut device);
    assert_eq!(activated.load(Ordering::SeqCst), 0, "nothing is started");
    let status = device.read_common(0x14);
    assert_eq!(
        status & u64::from(FEATURES_OK),
        0,
        "the features are refused"
    );
    assert_ne!(status & u64::from(NEEDS_RESET), 0, "it needs a reset");
    let saved = device.save().expect("saved");
    assert_eq!(
        saved
            .transport
            .as_ref()
            .expect("a transport")
            .driver_features,
        1 << 32,
        "only what the device offers is in its state"
    );
    let restored_activated = Arc::new(AtomicUsize::new(0));
    let mut restored = transport(&restored_activated);
    restored.restore(&saved).expect("its state is carried on");
    assert_eq!(restored_activated.load(Ordering::SeqCst), 0);
    assert!(!restored.running(), "it still needs a reset");
    restored.write_common(0x14, 0);
    started(&mut restored, 0x1000);
    assert_eq!(
        restored_activated.load(Ordering::SeqCst),
        1,
        "a reset lets its driver start it with what it offers"
    );
}

/// What a driver asks for is fixed once FEATURES_OK is set: a write of it
/// after changes nothing the device runs with or saves.
#[test]
#[ignore = "needs /dev/kvm"]
fn features_written_once_they_are_settled_change_nothing() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    device.write_common(0x08, 0);
    device.write_common(0x0c, 1);
    assert_eq!(device.read_common(0x0c), 0, "the write is ignored");
    let saved = device.save().expect("saved");
    device.thaw();
    let mut restored = transport(&activated);
    restored.restore(&saved).expect("its state is carried on");
    assert!(restored.running(), "it runs on from the state");
}

/// A state of a build before may hold features a driver asked for beyond
/// the offer and never had settled: it is carried on with them left out,
/// the device needing a reset when that build started it anyway. Features
/// settled that the device no longer offers are still refused.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_state_holding_features_never_settled_is_carried_on_without_them() {
    let activated = Arc::new(AtomicUsize::new(0));
    let mut device = transport(&activated);
    started(&mut device, 0x1000);
    let saved = device.save().expect("saved");
    device.thaw();
    let mut unsettled = saved.clone();
    let transport_of_it = unsettled.transport.as_mut().expect("a transport");
    transport_of_it.driver_features |= 1;
    transport_of_it.status = u32::from(ACKNOWLEDGE | DRIVER | DRIVER_OK);
    let restored_activated = Arc::new(AtomicUsize::new(0));
    let mut restored = transport(&restored_activated);
    restored
        .restore(&unsettled)
        .expect("carried on without what was never settled");
    assert_eq!(
        restored_activated.load(Ordering::SeqCst),
        0,
        "nothing is started"
    );
    assert_ne!(restored.read_common(0x14) & u64::from(NEEDS_RESET), 0);
    assert_eq!(
        restored
            .save()
            .expect("saved again")
            .transport
            .expect("a transport")
            .driver_features
            & 1,
        0
    );
    let mut settled = saved;
    settled
        .transport
        .as_mut()
        .expect("a transport")
        .driver_features |= 1;
    assert!(
        transport(&restored_activated).restore(&settled).is_err(),
        "settled features no longer offered are refused"
    );
}

/// A block saved while its link is down offers nothing then, though its
/// driver settled its features and runs with them: its state keeps them,
/// and it restores and goes on with them.
#[test]
#[ignore = "needs /dev/kvm"]
fn features_settled_are_kept_whole_by_a_state_taken_while_the_device_offers_nothing() {
    let label = Label {
        kind: saved::Kind::Block,
        name: String::from("root"),
    };
    let activated = Arc::new(AtomicUsize::new(0));
    let offers = Arc::new(AtomicU64::new(1 << 32));
    let mut device = transport_offering(
        label.clone(),
        &activated,
        &Arc::new(AtomicBool::new(false)),
        &Arc::default(),
        &offers,
        memory(),
    );
    device.write_common(0x14, u64::from(ACKNOWLEDGE | DRIVER));
    device.write_common(0x08, 1);
    device.write_common(0x0c, 1);
    started(&mut device, 0x1000);
    assert_eq!(activated.load(Ordering::SeqCst), 1, "started by its driver");
    offers.store(0, Ordering::SeqCst);
    let saved = device.save().expect("saved");
    device.thaw();
    assert_eq!(
        saved
            .transport
            .as_ref()
            .expect("a transport")
            .driver_features,
        1 << 32,
        "the state keeps what its driver settled"
    );
    let restored_activated = Arc::new(AtomicUsize::new(0));
    let mut restored = transport_offering(
        label,
        &restored_activated,
        &Arc::new(AtomicBool::new(false)),
        &Arc::default(),
        &Arc::new(AtomicU64::new(1 << 32)),
        memory(),
    );
    restored.restore(&saved).expect("restored");
    assert!(restored.running(), "it goes on");
    restored.write_common(0x08, 1);
    assert_eq!(
        restored.read_common(0x0c),
        1,
        "with the features its driver settled"
    );
}

/// A backend that counts its resets and its ends.
struct Ends {
    resets: Arc<AtomicUsize>,
    ends: Arc<AtomicUsize>,
}

impl Backend for Ends {
    fn id(&self) -> u16 {
        2
    }
    fn class(&self) -> u32 {
        0x01_8000
    }
    fn features(&self) -> u64 {
        1 << 32
    }
    fn queues(&self) -> u16 {
        1
    }
    fn queue_size(&self) -> u16 {
        256
    }
    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }
    fn activate(&mut self, _activation: Activation) -> anyhow::Result<()> {
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        Ok(vec![Some(Position::settled(0))])
    }
    fn reset(&mut self) -> crate::vm::virtio::Ending {
        self.resets.fetch_add(1, Ordering::SeqCst);
        crate::vm::virtio::Ending::default()
    }
    fn end(&mut self) -> crate::vm::virtio::Ending {
        self.ends.fetch_add(1, Ordering::SeqCst);
        crate::vm::virtio::Ending::default()
    }
}

/// A device whose machine goes (its transport dropped, as a stop drops the
/// machine or a removal takes the device away) is ended, never reset: a
/// block ended asks nothing of its storage server. Its driver's own reset is
/// a reset.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_device_whose_machine_goes_is_ended_and_one_its_driver_resets_is_reset() {
    let (resets, ends) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let vm = crate::vm::arch::machine_for_tests();
    let routes = Arc::new(Routes::new(Arc::new(vm), Default::default()).expect("routes"));
    let mut transport = Transport::new(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        Box::new(Ends {
            resets: resets.clone(),
            ends: ends.clone(),
        }),
        routes,
        Arc::new(Windows(Vec::new())),
        memory(),
        0xe000_0000,
        0,
    )
    .expect("a transport");
    started(&mut transport, 0x1000);
    transport.write_common(0x14, 0);
    assert_eq!(
        resets.load(Ordering::SeqCst),
        1,
        "its driver's reset resets it"
    );
    assert_eq!(ends.load(Ordering::SeqCst), 0);
    drop(transport);
    assert_eq!(
        ends.load(Ordering::SeqCst),
        1,
        "its machine's going ends it"
    );
    assert_eq!(resets.load(Ordering::SeqCst), 1, "and resets it no more");
}

/// A backend that says whether it serves its queues now: from its start
/// until its reset or its quiesce, counting each.
#[derive(Clone, Default)]
struct Serving {
    serving: Arc<AtomicBool>,
    starts: Arc<AtomicUsize>,
    resets: Arc<AtomicUsize>,
    quiesces: Arc<AtomicUsize>,
}

impl Backend for Serving {
    fn id(&self) -> u16 {
        2
    }
    fn class(&self) -> u32 {
        0x01_8000
    }
    fn features(&self) -> u64 {
        1 << 32
    }
    fn queues(&self) -> u16 {
        1
    }
    fn queue_size(&self) -> u16 {
        256
    }
    fn read_config(&self, _offset: u64, data: &mut [u8]) {
        data.fill(0);
    }
    fn activate(&mut self, _activation: Activation) -> anyhow::Result<()> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.serving.store(true, Ordering::SeqCst);
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        self.quiesces.fetch_add(1, Ordering::SeqCst);
        self.serving.store(false, Ordering::SeqCst);
        Ok(vec![Some(Position::settled(0))])
    }
    fn reset(&mut self) -> crate::vm::virtio::Ending {
        self.resets.fetch_add(1, Ordering::SeqCst);
        self.serving.store(false, Ordering::SeqCst);
        crate::vm::virtio::Ending::default()
    }
}

fn serving_transport(serving: &Serving) -> Transport {
    let vm = crate::vm::arch::machine_for_tests();
    let routes = Arc::new(Routes::new(Arc::new(vm), Default::default()).expect("routes"));
    Transport::new(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        Box::new(serving.clone()),
        routes,
        Arc::new(Windows(Vec::new())),
        memory(),
        0xe000_0000,
        0,
    )
    .expect("a transport")
}

/// A started block whose driver writes `taken_back`, a status that takes
/// back a bit it set, without a reset: served no more from then on. Its
/// backend is reset at once, the device says it needs a reset, a state
/// taken afterwards holds it stopped, and from that state it comes back
/// needing a reset, never lost and never started, until its driver resets it.
fn taken_back_without_a_reset(taken_back: u8) {
    let ok = u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK);
    let serving = Serving::default();
    let mut device = serving_transport(&serving);
    started(&mut device, 0x1000);
    assert!(
        serving.serving.load(Ordering::SeqCst),
        "started by its driver"
    );
    device.write_common(0x14, u64::from(taken_back));
    assert!(
        !serving.serving.load(Ordering::SeqCst),
        "nothing goes on serving its queues behind the machine's back"
    );
    assert_eq!(
        serving.resets.load(Ordering::SeqCst),
        1,
        "its backend is reset"
    );
    assert_eq!(
        device.read_common(0x14) & u64::from(NEEDS_RESET),
        u64::from(NEEDS_RESET),
        "it says it needs a reset"
    );
    let saved = device.save().expect("saved");
    assert_eq!(
        serving.quiesces.load(Ordering::SeqCst),
        0,
        "the save finds it stopped already"
    );
    device.thaw();
    assert!(
        !serving.serving.load(Ordering::SeqCst),
        "the machine running on after the save starts nothing"
    );
    let transport = saved.transport.as_ref().expect("a transport");
    assert!(
        transport.started_again,
        "the state holds it needing a reset"
    );
    let again = Serving::default();
    let mut restored = serving_transport(&again);
    restored.restore(&saved).expect("restored");
    assert!(!restored.running() && !restored.lost());
    assert_eq!(again.starts.load(Ordering::SeqCst), 0, "nothing is started");
    assert_eq!(
        restored.read_common(0x14) & u64::from(NEEDS_RESET),
        u64::from(NEEDS_RESET)
    );
    restored.write_common(0x14, ok);
    assert_eq!(
        again.starts.load(Ordering::SeqCst),
        0,
        "a start without a reset starts nothing"
    );
    restored.write_common(0x14, 0);
    started(&mut restored, 0x1000);
    assert_eq!(
        again.starts.load(Ordering::SeqCst),
        1,
        "a reset lets its driver start it"
    );
    assert_eq!(restored.read_common(0x14), ok);
}

#[test]
#[ignore = "needs /dev/kvm"]
fn a_driver_that_takes_driver_ok_back_without_a_reset_is_served_no_more() {
    taken_back_without_a_reset(ACKNOWLEDGE | DRIVER | FEATURES_OK);
}

#[test]
#[ignore = "needs /dev/kvm"]
fn a_driver_that_takes_features_ok_back_without_a_reset_is_served_no_more() {
    taken_back_without_a_reset(ACKNOWLEDGE | DRIVER | DRIVER_OK);
}

/// A started block whose link is down, so that it offers nothing, and whose
/// driver writes the status it already has again, takes nothing back: it is
/// served on, and needs no reset.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_status_written_again_as_it_is_while_a_block_offers_nothing_takes_nothing_back() {
    let ok = u64::from(ACKNOWLEDGE | DRIVER | FEATURES_OK | DRIVER_OK);
    let activated = Arc::new(AtomicUsize::new(0));
    let offers = Arc::new(AtomicU64::new(1 << 32));
    let mut device = transport_offering(
        Label {
            kind: saved::Kind::Block,
            name: String::from("root"),
        },
        &activated,
        &Arc::new(AtomicBool::new(false)),
        &Arc::default(),
        &offers,
        memory(),
    );
    device.write_common(0x08, 1);
    device.write_common(0x0c, 1);
    started(&mut device, 0x1000);
    assert_eq!(activated.load(Ordering::SeqCst), 1, "started by its driver");
    offers.store(0, Ordering::SeqCst);
    device.write_common(0x14, ok);
    assert_eq!(
        device.read_common(0x14) & u64::from(NEEDS_RESET),
        0,
        "it needs no reset"
    );
    assert!(device.running(), "it is served on");
}
