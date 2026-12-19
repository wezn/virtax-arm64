//! The agreed state's protobuf maps held as tables, a row per entry: each
//! row is wire-identical to prost's map entry (the key at tag 1, the value
//! at tag 2, either left out when it is its default), and the tables stand
//! in the order of their keys ([`Kind::KEY_ORDERED`]), so every node writes
//! a map's entries alike, where prost wrote them in hash order.

use super::table::{Field, Kind, NoIndexes};
use crate::proto;

/// A map entry's row: how it is made from a key and a value, and kept as
/// prost would write that entry.
pub trait Entry: Sized {
    /// The row as prost would write its entry: a value equal to its default
    /// is left out (`None` for a message value), also when it was read from
    /// bytes that wrote it.
    fn normal(self) -> Self;
}

/// A map's entries as prost reads a map: each as prost would write it
/// ([`Entry::normal`]), and of two entries of one key the later, where a
/// list's table refuses both.
fn entries<K: Kind>(rows: Vec<K::Row>) -> Vec<K::Row>
where
    K::Row: Entry,
{
    let mut last = std::collections::BTreeMap::new();
    for row in rows {
        let row = row.normal();
        last.insert(K::key(&row), row);
    }
    last.into_values().collect()
}

/// The default of a message value, for a row whose value was left out.
fn default_of<T: Default + 'static + Send + Sync>(
    once: &'static std::sync::OnceLock<T>,
) -> &'static T {
    once.get_or_init(T::default)
}

/// An entry of the agreed state's `control_builds`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ControlBuild {
    #[prost(string, tag = "1")]
    pub node: String,
    #[prost(string, tag = "2")]
    pub build: String,
    /// From rules 6: how many processors the control node's host has, as it
    /// last said.
    #[prost(uint32, optional, tag = "3")]
    pub cpus: Option<u32>,
    /// From rules 6: how much memory its host has, as it last said.
    #[prost(uint64, optional, tag = "4")]
    pub memory_total: Option<u64>,
    /// From rules 8: what the control node's host has, as it last said.
    #[prost(message, optional, tag = "5")]
    pub has: Option<virtax_machine::proto::Has>,
}

impl ControlBuild {
    pub fn new(node: String, build: String) -> Self {
        Self {
            node,
            build,
            cpus: None,
            memory_total: None,
            has: None,
        }
    }
}

impl Entry for ControlBuild {
    fn normal(self) -> Self {
        self
    }
}

/// Each control node's build, as it last said it: never taken out, so a control node dropped from the configuration stays.
pub struct ControlBuilds;

impl Field for ControlBuilds {
    const FIELD: &'static str = "control_builds";
    type Key = String;
    type Row = ControlBuild;
}

impl Kind for ControlBuilds {
    const KEY_ORDERED: bool = true;
    type Indexes = NoIndexes;

    fn key(row: &ControlBuild) -> String {
        row.node.clone()
    }

    fn taken_in(rows: Vec<ControlBuild>) -> Vec<ControlBuild> {
        entries::<Self>(rows)
    }
}

/// An entry of the agreed state's `control_applies`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ControlApplied {
    #[prost(string, tag = "1")]
    pub node: String,
    #[prost(message, optional, tag = "2")]
    pub applies: Option<proto::Applies>,
}

impl ControlApplied {
    pub fn new(node: String, applies: proto::Applies) -> Self {
        Self {
            node,
            applies: Some(applies),
        }
        .normal()
    }

    /// The entry's value: its default when it was left out.
    pub fn applies(&self) -> &proto::Applies {
        static DEFAULT: std::sync::OnceLock<proto::Applies> = std::sync::OnceLock::new();
        self.applies
            .as_ref()
            .unwrap_or_else(|| default_of(&DEFAULT))
    }
}

impl Entry for ControlApplied {
    fn normal(mut self) -> Self {
        if self.applies.as_ref() == Some(&proto::Applies::default()) {
            self.applies = None;
        }
        self
    }
}

/// The rules each control node's build applies, as it last said it.
pub struct ControlApplies;

impl Field for ControlApplies {
    const FIELD: &'static str = "control_applies";
    type Key = String;
    type Row = ControlApplied;
}

impl Kind for ControlApplies {
    const KEY_ORDERED: bool = true;
    type Indexes = NoIndexes;

    fn key(row: &ControlApplied) -> String {
        row.node.clone()
    }

    fn taken_in(rows: Vec<ControlApplied>) -> Vec<ControlApplied> {
        entries::<Self>(rows)
    }
}

/// An entry of the agreed state's `carried`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CarriedPoint {
    #[prost(string, tag = "1")]
    pub point: String,
    #[prost(string, tag = "2")]
    pub hidden: String,
}

impl CarriedPoint {
    pub fn new(point: String, hidden: String) -> Self {
        Self { point, hidden }
    }
}

impl Entry for CarriedPoint {
    fn normal(self) -> Self {
        self
    }
}

/// Each point captured from a hibernated machine, by the hidden point whose kept state it carries: most reads ask by the hidden point (ByHidden).
pub struct Carried;

impl Field for Carried {
    const FIELD: &'static str = "carried";
    type Key = String;
    type Row = CarriedPoint;
}

impl Kind for Carried {
    const KEY_ORDERED: bool = true;
    type Indexes = CarriedIndexes;

    fn key(row: &CarriedPoint) -> String {
        row.point.clone()
    }

    fn taken_in(rows: Vec<CarriedPoint>) -> Vec<CarriedPoint> {
        entries::<Self>(rows)
    }
}

/// An entry of the agreed state's `point_on`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PointOn {
    #[prost(string, tag = "1")]
    pub point: String,
    #[prost(string, tag = "2")]
    pub worker: String,
}

impl PointOn {
    pub fn new(point: String, worker: String) -> Self {
        Self { point, worker }
    }
}

impl Entry for PointOn {
    fn normal(self) -> Self {
        self
    }
}

/// The worker each point was captured on.
pub struct PointsOn;

impl Field for PointsOn {
    const FIELD: &'static str = "point_on";
    type Key = String;
    type Row = PointOn;
}

impl Kind for PointsOn {
    const KEY_ORDERED: bool = true;
    type Indexes = NoIndexes;

    fn key(row: &PointOn) -> String {
        row.point.clone()
    }

    fn taken_in(rows: Vec<PointOn>) -> Vec<PointOn> {
        entries::<Self>(rows)
    }
}

/// An entry of the agreed state's `pools`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Pool {
    #[prost(string, tag = "1")]
    pub node: String,
    #[prost(message, optional, tag = "2")]
    pub pool: Option<proto::WorkerPool>,
}

impl Pool {
    pub fn new(node: String, pool: proto::WorkerPool) -> Self {
        Self {
            node,
            pool: Some(pool),
        }
        .normal()
    }

    /// The entry's value: its default when it was left out.
    pub fn pool(&self) -> &proto::WorkerPool {
        static DEFAULT: std::sync::OnceLock<proto::WorkerPool> = std::sync::OnceLock::new();
        self.pool.as_ref().unwrap_or_else(|| default_of(&DEFAULT))
    }
}

impl Entry for Pool {
    fn normal(mut self) -> Self {
        if self.pool.as_ref() == Some(&proto::WorkerPool::default()) {
            self.pool = None;
        }
        self
    }
}

/// Each worker's pieces of the pool; the row keeps the stretches list as the map's value did.
pub struct Pools;

impl Field for Pools {
    const FIELD: &'static str = "pools";
    type Key = String;
    type Row = Pool;
}

impl Kind for Pools {
    const KEY_ORDERED: bool = true;
    type Indexes = PoolIndexes;

    fn key(row: &Pool) -> String {
        row.node.clone()
    }

    fn taken_in(rows: Vec<Pool>) -> Vec<Pool> {
        entries::<Self>(rows)
    }
}

/// An entry of the agreed state's `pool_sizes`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PoolSize {
    #[prost(string, tag = "1")]
    pub volume: String,
    #[prost(uint64, tag = "2")]
    pub size: u64,
}

impl PoolSize {
    pub fn new(volume: String, size: u64) -> Self {
        Self { volume, size }
    }
}

impl Entry for PoolSize {
    fn normal(self) -> Self {
        self
    }
}

/// The largest size reported for each pool volume: never taken out.
pub struct PoolSizes;

impl Field for PoolSizes {
    const FIELD: &'static str = "pool_sizes";
    type Key = String;
    type Row = PoolSize;
}

impl Kind for PoolSizes {
    const KEY_ORDERED: bool = true;
    type Indexes = NoIndexes;

    fn key(row: &PoolSize) -> String {
        row.volume.clone()
    }

    fn taken_in(rows: Vec<PoolSize>) -> Vec<PoolSize> {
        entries::<Self>(rows)
    }
}

/// An entry of the agreed state's `called_off`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CallOff {
    #[prost(string, tag = "1")]
    pub machine: String,
    #[prost(message, optional, tag = "2")]
    pub off: Option<proto::CalledOff>,
}

impl CallOff {
    pub fn new(machine: String, off: proto::CalledOff) -> Self {
        Self {
            machine,
            off: Some(off),
        }
        .normal()
    }

    /// The entry's value: its default when it was left out.
    pub fn off(&self) -> &proto::CalledOff {
        static DEFAULT: std::sync::OnceLock<proto::CalledOff> = std::sync::OnceLock::new();
        self.off.as_ref().unwrap_or_else(|| default_of(&DEFAULT))
    }
}

impl Entry for CallOff {
    fn normal(mut self) -> Self {
        if self.off.as_ref() == Some(&proto::CalledOff::default()) {
            self.off = None;
        }
        self
    }
}

/// Each machine's last move or wake called off, kept beside its Placed.called_off so that the times survive the latter's clearing.
pub struct CallsOff;

impl Field for CallsOff {
    const FIELD: &'static str = "called_off";
    type Key = String;
    type Row = CallOff;
}

impl Kind for CallsOff {
    const KEY_ORDERED: bool = true;
    type Indexes = NoIndexes;

    fn key(row: &CallOff) -> String {
        row.machine.clone()
    }

    fn taken_in(rows: Vec<CallOff>) -> Vec<CallOff> {
        entries::<Self>(rows)
    }
}

/// An entry of the agreed state's `asked_on`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct AskOn {
    #[prost(string, tag = "1")]
    pub machine: String,
    #[prost(string, tag = "2")]
    pub worker: String,
}

impl AskOn {
    pub fn new(machine: String, worker: String) -> Self {
        Self { machine, worker }
    }
}

impl Entry for AskOn {
    fn normal(self) -> Self {
        self
    }
}

/// The worker a start or wake of each machine named.
pub struct AskedOn;

impl Field for AskedOn {
    const FIELD: &'static str = "asked_on";
    type Key = String;
    type Row = AskOn;
}

impl Kind for AskedOn {
    const KEY_ORDERED: bool = true;
    type Indexes = NoIndexes;

    fn key(row: &AskOn) -> String {
        row.machine.clone()
    }

    fn taken_in(rows: Vec<AskOn>) -> Vec<AskOn> {
        entries::<Self>(rows)
    }
}

crate::index!(
    /// The points captured that carry a hidden point, by the hidden point.
    pub ByHidden on Carried: String = |row| Some(row.hidden.clone())
);
crate::indexes!(
    /// The indexes of what is carried.
    pub CarriedIndexes for Carried { ByHidden }
);

crate::index!(
    /// The workers' pools by the segment they say, for those that say one.
    pub BySegment on Pools: u64 = |row| Some(row.pool().segment).filter(|segment| *segment != 0)
);
crate::indexes!(
    /// The indexes of the workers' pools.
    pub PoolIndexes for Pools { BySegment }
);
