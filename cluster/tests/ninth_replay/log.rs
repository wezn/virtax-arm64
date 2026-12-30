//! The steps the ninth rules gate, made once in a log at the eighth rules
//! and again after the raise to the ninth, for the replay of one log by a
//! build of either: a machine arriving (switched to a worker that has not
//! run it) moved again, resized, plugged and unplugged and brought back; a
//! drained worker leaving; and, after the raise alone, since no door
//! proposes them before it, pins and unpins, a pin refused for room, the
//! workers' word of what they have of it, a machine placed by it, and the
//! last worker a pin names leaving; and what a worker holds for a disk
//! removed while it is made, a disk removed while it still has it and a
//! point failed before its state is kept, held until it gives it back.
//! Rolls no dice: the same seed's log is the same changes.

use virtax_cluster::proto;
use virtax_cluster::proto::change::Change as C;
use virtax_cluster::proto::reported::Reported;
use virtax_machine::proto as model;

/// A step the gates of the ninth rules decide, by the place of its change
/// in the log.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Gate {
    /// `ninth && called_off.is_none()`: the bring back of a machine arriving.
    BringBack,
    /// The same, of a machine arriving whose move was called off.
    BringBackCalledOff,
    /// A move of a machine arriving.
    MovedAgain,
    /// `not_arriving`: a resize of a machine arriving.
    Resize,
    /// `not_arriving`: a block plugged into a machine arriving.
    Plug,
    /// `not_arriving`: that block unplugged.
    Unplug,
    /// A drained worker leaves, which from the ninth rules drops it from
    /// every pin.
    Left,
    /// A pin refused for room (`room_for`).
    NoRoom,
    /// A pin to every worker.
    Pinned,
    /// A pin taken away.
    Unpinned,
    /// A pin to named workers.
    PinnedTo,
    /// A worker says it has a pinned layer whole.
    SaidWhole,
    /// A worker says it lacks room for a pinned layer.
    SaidLacking,
    /// A worker says it has nothing of what is pinned.
    SaidNothing,
    /// A machine of a pinned disk, asked for on no worker.
    PlacedByPin,
    /// The first worker says it has the pinned layer whole too.
    SaidWholeBoth,
    /// The pin narrowed to the second worker alone, both having it whole.
    Narrowed,
    /// A machine of a copy of the pinned disk, asked for on no worker in
    /// the same breath: on the worker the pin still names.
    PlacedAfterNarrowing,
    /// The last worker a pin names leaves.
    LastNamedLeft,
    /// A disk removed while it is made: its maker still holds its places.
    MakingRemoved,
    /// The maker gives them back.
    MakingGivenBack,
    /// A disk removed after it was unplugged, while its worker still has
    /// it: the worker still holds its live layer's places.
    HeldRemoved,
    /// The worker gives them back.
    HeldGivenBack,
    /// A point fails as its machine stops before its state is kept: the
    /// worker still holds the state's places.
    PointFailed,
    /// The worker gives them back.
    PointGivenBack,
}

pub struct Ninth {
    pub changes: Vec<proto::Change>,
    /// Each gated step, by the place of its change in `changes`, and
    /// whether it is after the raise.
    pub gates: Vec<(usize, Gate, bool)>,
    /// The place of the raise to the ninth rules.
    pub raised: usize,
    sequence: u64,
    after: bool,
}

const SEGMENT: u64 = 64 << 20;

fn disk_layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(name))),
    }
}

impl Ninth {
    /// `before`, a log at the eighth rules, with the gated steps, the raise
    /// and the gated steps again.
    pub fn after(before: Vec<proto::Change>) -> Self {
        let mut log = Ninth {
            changes: before,
            gates: Vec::new(),
            raised: 0,
            sequence: 1 << 20,
            after: false,
        };
        log.workers("a");
        log.arriving("a");
        log.leaving("a");
        log.raise();
        log.after = true;
        log.workers("b");
        log.arriving("b");
        log.leaving("b");
        log.pins("b");
        log.held("b");
        log
    }

    fn push(&mut self, change: C) {
        self.changes.push(proto::Change {
            change: Some(change),
        });
    }

    fn gate(&mut self, gate: Gate, change: C) {
        self.gates.push((self.changes.len(), gate, self.after));
        self.push(change);
    }

    fn stamped(&mut self, by: &str, reported: Reported) {
        self.sequence += 1;
        self.push(C::Reported(proto::Reported {
            reported: Some(reported),
            by: String::from(by),
            incarnation: 1,
            sequence: self.sequence,
            made_of: None,
        }));
    }

    fn report(&mut self, reported: Reported) {
        self.push(C::Reported(proto::Reported {
            reported: Some(reported),
            ..Default::default()
        }));
    }

    /// A worker `name` of x86-64, alive, whose own disk is `disk` bytes.
    fn worker(&mut self, name: &str, address: u8, disk: u64) {
        let (to, build) = match self.after {
            true => (9, "build9"),
            false => (8, "build8"),
        };
        self.push(C::Join(proto::JoinNode {
            name: String::from(name),
            at: format!("10.0.9.{address}"),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(proto::Applies { from: 5, to }),
            has: Some(model::Has {
                architecture: model::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        }));
        self.push(C::Health(proto::FoundHealth {
            node: String::from(name),
            found: proto::Found::Alive as i32,
        }));
        self.push(C::Built(proto::Built {
            node: String::from(name),
            build: String::from(build),
            applies: Some(proto::Applies { from: 5, to }),
            size: None,
            of_itself: false,
        }));
        self.capacity(name, address, disk);
    }

    fn capacity(&mut self, name: &str, address: u8, disk: u64) {
        self.push(C::Capacity(proto::Capacity {
            node: String::from(name),
            cpus: 64,
            memory_total: 512 << 30,
            memory_in_use: Some(0),
            segment: SEGMENT,
            pool: ["storage-1", "storage-2"]
                .iter()
                .map(|pool| proto::PoolStretch {
                    pool: String::from(*pool),
                    from: (u64::from(address) + 64) << 40,
                    to: (u64::from(address) + 65) << 40,
                })
                .collect(),
            volumes: ["storage-1", "storage-2"]
                .iter()
                .map(|pool| proto::PoolSeen {
                    pool: String::from(*pool),
                    size: 4 << 40,
                })
                .collect(),
            disk: Some(disk),
            disk_told: true,
            ..Default::default()
        }));
    }

    /// The two workers of side `side`, `{side}-w1` and `{side}-w2`.
    fn workers(&mut self, side: &str) {
        let base = if side == "a" { 10 } else { 20 };
        self.worker(&format!("{side}-w1"), base + 1, 1 << 40);
        self.worker(&format!("{side}-w2"), base + 2, 1 << 40);
    }

    /// A ready disk `id` whose base layer is sealed at `segments` places of
    /// its own.
    fn disk(&mut self, id: &str, by: &str, segments: u64, from: u64) {
        self.push(C::CreateDisk(proto::CreateDisk {
            id: String::from(id),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{id}-live"),
            base: format!("{id}-base"),
        }));
        let places: Vec<proto::Segment> = (0..segments)
            .map(|at| proto::Segment {
                on: String::from("storage-1"),
                at: ((1 << 16) + from + at) << 26,
                r#use: None,
            })
            .collect();
        self.grant(&format!("{id}-base"), by, &places);
        self.stamped(by, Reported::Whole(disk_layer(&format!("{id}-base"))));
        self.report(Reported::Ready(proto::ReadyDisk {
            layer: String::new(),
            disk: String::from(id),
            size: 0,
            says: None,
        }));
    }

    fn grant(&mut self, layer: &str, by: &str, places: &[proto::Segment]) {
        self.grant_to(disk_layer(layer), by, places);
    }

    fn grant_to(&mut self, layer: proto::StoredLayerName, by: &str, places: &[proto::Segment]) {
        let Some((first, also)) = places.split_first() else {
            return;
        };
        self.stamped(
            by,
            Reported::Granted(proto::reported::Granted {
                granted: Some(first.clone()),
                to: Some(layer),
                by: String::from(by),
                also: also.to_vec(),
                ..Default::default()
            }),
        );
    }

    fn machine(&mut self, id: &str, disk: &str, on: &str) {
        self.push(C::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from(disk),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: Some(model::MostGiven {
                            cpus: Some(2),
                            memory: Some(2 << 30),
                        }),
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from(on),
        }));
    }

    fn running(&mut self, machine: &str, on: &str) {
        self.report(Reported::Transition(proto::Transition {
            machine: String::from(machine),
            to: model::Phase::Running as i32,
            on: String::from(on),
        }));
    }

    /// A machine of side `side` running on its first worker, moved to the
    /// second and switched there, so that it arrives; then resized, plugged,
    /// unplugged and moved again while it arrives, and brought back.
    fn arriving(&mut self, side: &str) {
        let (from, to) = (format!("{side}-w1"), format!("{side}-w2"));
        let disk = format!("{side}-d1");
        let block = format!("{side}-d2");
        let machine = format!("{side}-m1");
        let offset = if side == "a" { 0 } else { 256 };
        self.disk(&disk, &from, 2, offset);
        self.disk(&block, &from, 1, offset + 16);
        self.machine(&machine, &disk, &from);
        self.running(&machine, &from);
        let live: Vec<proto::Segment> = (0..2)
            .map(|at| proto::Segment {
                on: String::from("storage-2"),
                at: ((1 << 16) + offset + 32 + at) << 26,
                r#use: None,
            })
            .collect();
        self.grant(&format!("{disk}-live"), &from, &live);
        self.arrives(&machine, &disk, &from, &to, &live);
        self.gate(
            Gate::Resize,
            C::ResizeMachine(proto::ResizeMachine {
                machine: machine.clone(),
                cpus: Some(2),
                memory: None,
            }),
        );
        self.gate(
            Gate::Plug,
            C::PlugDevice(proto::PlugDevice {
                machine: machine.clone(),
                device: Some(proto::NewDevice {
                    kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                        name: String::from("data"),
                        disk: block.clone(),
                        ..Default::default()
                    })),
                }),
            }),
        );
        self.gate(
            Gate::Unplug,
            C::UnplugDevice(proto::UnplugDevice {
                machine: machine.clone(),
                name: String::from("data"),
            }),
        );
        self.gate(Gate::BringBack, Self::back(&machine, &from, &to));
        self.arrives(&machine, &disk, &from, &to, &live);
        self.report(Reported::Stayed(proto::reported::Stayed {
            machine: machine.clone(),
            why: String::from("the destination cannot open its disks"),
            doing: proto::Doing::Move as i32,
            ..Default::default()
        }));
        self.gate(Gate::BringBackCalledOff, Self::back(&machine, &from, &to));
        self.arrives(&machine, &disk, &from, &to, &live);
        self.gate(
            Gate::MovedAgain,
            C::MoveMachine(proto::MoveMachine {
                machine,
                to: from,
                held_still_at_most: None,
                ..Default::default()
            }),
        );
    }

    fn back(machine: &str, from: &str, to: &str) -> C {
        C::BringBack(proto::BringBack {
            machine: String::from(machine),
            from: String::from(from),
            to: String::from(to),
        })
    }

    /// `machine`, on `from`, moved to `to` and switched there with its
    /// disk's live layer held at `live`: it arrives.
    fn arrives(
        &mut self,
        machine: &str,
        disk: &str,
        from: &str,
        to: &str,
        live: &[proto::Segment],
    ) {
        self.push(C::MoveMachine(proto::MoveMachine {
            machine: String::from(machine),
            to: String::from(to),
            held_still_at_most: None,
            ..Default::default()
        }));
        self.push(C::Switch(proto::Switch {
            machine: String::from(machine),
            from: String::from(from),
            to: String::from(to),
            volumes: vec![proto::switch::Volume {
                volume: String::from(disk),
                live: format!("{disk}-live"),
                end: 4096,
                sequence: 1,
                held: live.to_vec(),
            }],
            incarnation: 0,
            sequence: 0,
        }));
    }

    /// A worker of side `side` joined, drained and gone.
    fn leaving(&mut self, side: &str) {
        let name = format!("{side}-w3");
        let base = if side == "a" { 13 } else { 23 };
        self.worker(&name, base, 1 << 40);
        self.push(C::Drain(proto::DrainNode { node: name.clone() }));
        self.gate(Gate::Left, C::Leave(proto::LeaveNode { node: name }));
    }

    /// Every node the log named says its build applies the ninth rules, and
    /// they are raised.
    fn raise(&mut self) {
        let mut named: Vec<String> = Vec::new();
        for change in &self.changes {
            let node = match &change.change {
                Some(C::Join(join)) => &join.name,
                Some(C::Built(built)) => &built.node,
                _ => continue,
            };
            if !named.contains(node) {
                named.push(node.clone());
            }
        }
        for node in named {
            self.push(C::Health(proto::FoundHealth {
                node: node.clone(),
                found: proto::Found::Alive as i32,
            }));
            self.push(C::Built(proto::Built {
                node,
                build: String::from("build9"),
                applies: Some(proto::Applies { from: 5, to: 9 }),
                size: None,
                of_itself: false,
            }));
        }
        self.raised = self.changes.len();
        self.push(C::RaiseRules(proto::RaiseRules {
            controls: Vec::new(),
            to: 9,
            judged: Vec::new(),
        }));
    }

    fn pin(&mut self, gate: Gate, disk: &str, pinned: bool, to: &[&str]) {
        self.gate(
            gate,
            C::Pin(proto::Pin {
                thing: Some(proto::pin::Thing::Disk(String::from(disk))),
                pinned,
                to: to.iter().map(|name| String::from(*name)).collect(),
            }),
        );
    }

    fn said(&mut self, gate: Gate, node: &str, whole: &[&str], lacking: &[(&str, u64)]) {
        self.gate(
            gate,
            C::PinnedSaid(proto::PinnedSaid {
                node: String::from(node),
                whole: whole.iter().map(|layer| disk_layer(layer)).collect(),
                lacking: lacking
                    .iter()
                    .map(|(layer, lacks)| proto::PinLacking {
                        layer: Some(disk_layer(layer)),
                        lacks: Some(*lacks),
                    })
                    .collect(),
            }),
        );
    }

    /// After the raise: a disk of eight segments pinned to every worker
    /// while one has room for less, and again once it has; what the workers
    /// say they have of it; a machine of it placed; the pin narrowed to one
    /// worker while both have it whole, and a machine of a copy of it placed
    /// at once; unpinned; pinned to one worker that then leaves.
    fn pins(&mut self, side: &str) {
        let (one, two) = (format!("{side}-w1"), format!("{side}-w2"));
        let disk = format!("{side}-pinned");
        let base = format!("{disk}-base");
        self.disk(&disk, &one, 8, 512);
        self.capacity(&two, 22, 4 * SEGMENT);
        self.pin(Gate::NoRoom, &disk, true, &[]);
        self.capacity(&two, 22, 1 << 40);
        self.pin(Gate::Pinned, &disk, true, &[]);
        self.said(Gate::SaidLacking, &one, &[], &[(&base, 3 * SEGMENT)]);
        self.said(Gate::SaidWhole, &two, &[&base], &[]);
        self.said(Gate::SaidNothing, &one, &[], &[]);
        self.gates
            .push((self.changes.len(), Gate::PlacedByPin, true));
        self.machine(&format!("{side}-m2"), &disk, "");
        self.said(Gate::SaidWholeBoth, &one, &[&base], &[]);
        self.pin(Gate::Narrowed, &disk, true, &[&two]);
        let copy = format!("{side}-copy");
        self.push(C::CopyDisk(proto::CopyDisk {
            id: copy.clone(),
            made: None,
            disk: disk.clone(),
            described: None,
            live: format!("{copy}-live"),
            source_live: format!("{disk}-live-after-copy"),
        }));
        self.gates
            .push((self.changes.len(), Gate::PlacedAfterNarrowing, true));
        self.machine(&format!("{side}-m3"), &copy, "");
        self.pin(Gate::Unpinned, &disk, false, &[]);
        let three = format!("{side}-w4");
        self.worker(&three, 24, 1 << 40);
        self.pin(Gate::PinnedTo, &disk, true, &[&three]);
        self.push(C::Drain(proto::DrainNode {
            node: three.clone(),
        }));
        self.gate(
            Gate::LastNamedLeft,
            C::Leave(proto::LeaveNode { node: three }),
        );
    }

    /// `count` places of storage-1 from `from` on, as the log's grants
    /// name them.
    fn places(from: u64, count: u64) -> Vec<proto::Segment> {
        (0..count)
            .map(|at| proto::Segment {
                on: String::from("storage-1"),
                at: ((1 << 16) + from + at) << 26,
                r#use: None,
            })
            .collect()
    }

    /// The gate `gate` at the change `by`'s give-back of `places` of
    /// `layer` makes.
    fn given_back(
        &mut self,
        gate: Gate,
        by: &str,
        layer: proto::StoredLayerName,
        places: &[proto::Segment],
    ) {
        self.gates.push((self.changes.len(), gate, self.after));
        self.stamped(
            by,
            Reported::GivenBack(proto::reported::GivenBack {
                layer: Some(layer),
                segments: places
                    .iter()
                    .map(|place| proto::SegmentAt {
                        on: place.on.clone(),
                        at: place.at,
                    })
                    .collect(),
                node: String::from(by),
                runs: Vec::new(),
            }),
        );
    }

    /// After the raise: what a worker holds for a layer that goes without
    /// its word stays held until it gives it back. A disk removed while it
    /// is made; a disk unplugged and removed while its worker still has it;
    /// a point failed as its machine stops before its state is kept.
    fn held(&mut self, side: &str) {
        let one = format!("{side}-w1");
        let making = format!("{side}-making");
        self.push(C::CreateDisk(proto::CreateDisk {
            id: making.clone(),
            made: None,
            size: 1 << 30,
            described: None,
            live: format!("{making}-live"),
            base: format!("{making}-base"),
        }));
        let made = Self::places(1024, 2);
        self.grant(&format!("{making}-base"), &one, &made);
        self.gate(
            Gate::MakingRemoved,
            C::RemoveDisk(proto::RemoveDisk {
                disk: making.clone(),
            }),
        );
        self.given_back(
            Gate::MakingGivenBack,
            &one,
            disk_layer(&format!("{making}-base")),
            &made,
        );

        let (boot, held, machine) = (
            format!("{side}-d4"),
            format!("{side}-held"),
            format!("{side}-m4"),
        );
        self.disk(&boot, &one, 1, 1040);
        self.disk(&held, &one, 1, 1044);
        self.machine(&machine, &boot, &one);
        self.running(&machine, &one);
        self.push(C::PlugDevice(proto::PlugDevice {
            machine: machine.clone(),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("data"),
                    disk: held.clone(),
                    ..Default::default()
                })),
            }),
        }));
        let live = Self::places(1048, 2);
        self.grant(&format!("{held}-live"), &one, &live);
        self.push(C::UnplugDevice(proto::UnplugDevice {
            machine: machine.clone(),
            name: String::from("data"),
        }));
        self.gate(
            Gate::HeldRemoved,
            C::RemoveDisk(proto::RemoveDisk { disk: held.clone() }),
        );
        self.given_back(
            Gate::HeldGivenBack,
            &one,
            disk_layer(&format!("{held}-live")),
            &live,
        );

        let point = format!("{side}-p1");
        self.push(C::CaptureMachine(proto::CaptureMachine {
            machine: machine.clone(),
            point: point.clone(),
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: format!("{point}-boot"),
                live: format!("{point}-live"),
            }],
            ..Default::default()
        }));
        self.report(Reported::Taken(proto::TakenHere {
            point: point.clone(),
            of: Some(proto::Taken::default()),
            machine: String::new(),
        }));
        let state = Self::places(1052, 2);
        let layer = proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(point.clone())),
        };
        self.grant_to(layer.clone(), &one, &state);
        self.push(C::StopMachine(proto::StopMachine {
            machine: machine.clone(),
            force: true,
            grace: 0,
        }));
        self.gate(
            Gate::PointFailed,
            C::Reported(proto::Reported {
                reported: Some(Reported::Transition(proto::Transition {
                    machine,
                    to: model::Phase::Stopped as i32,
                    on: one.clone(),
                })),
                ..Default::default()
            }),
        );
        self.given_back(Gate::PointGivenBack, &one, layer, &state);
    }
}
