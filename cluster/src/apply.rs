use std::collections::{BTreeSet, HashMap, HashSet};

use prost::Message;
use serde::{Deserialize, Serialize};
use virtax_machine::proto as model;

use crate::proto;
use crate::state::{
    AskOn, AskedOn, ByDisk, ByHidden, ByMachine, CallOff, CallsOff, Carried, CarriedPoint,
    Certificates, ControlApplied, ControlApplies, ControlBuild, ControlBuilds, Credentials,
    DiskByState, DiskSettling, DiskState, Disks, KeyByHash, Keys, LayerKey, Layers, Listeners,
    MachineAddress, MachineDisk, MachineFrom, MachineOn, Machines, Members, Networks, PointOn,
    Points, PointsOn, Pools, RangeByAddress, RangeByHolder, Ranges, Region, Regions, State, Stores,
    Taken, Unready, VolumeByHolder, VolumeByLayer, Volumes, is_worker, member_name,
};
use model::{Kind, Phase};
use proto::chain_layer::Is;
use proto::change::Change;
use proto::reported::Reported;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Done(Answer),
    Refused(Refusal),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answer {
    pub type_name: String,
    pub bytes: Vec<u8>,
}

impl Answer {
    pub(crate) fn of<M: Named>(message: &M) -> Self {
        Self {
            type_name: String::from(M::NAME),
            bytes: message.encode_to_vec(),
        }
    }

    pub fn decode<M: Message + Default>(&self) -> Result<M, prost::DecodeError> {
        M::decode(self.bytes.as_slice())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refusal {
    pub code: i32,
    pub reason: String,
    pub detail_type: String,
    pub detail: Vec<u8>,
}

impl Refusal {
    pub fn code(&self) -> tonic::Code {
        tonic::Code::from_i32(self.code)
    }

    pub fn decode<M: Message + Default>(&self) -> Result<M, prost::DecodeError> {
        M::decode(self.detail.as_slice())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Invalid,
    Missing,
    Conflict,
    Exhausted,
    Forbidden,
    Unavailable,
}

impl Class {
    pub fn code(self) -> tonic::Code {
        match self {
            Self::Invalid => tonic::Code::InvalidArgument,
            Self::Missing => tonic::Code::NotFound,
            Self::Conflict => tonic::Code::FailedPrecondition,
            Self::Exhausted => tonic::Code::ResourceExhausted,
            Self::Forbidden => tonic::Code::PermissionDenied,
            Self::Unavailable => tonic::Code::Unavailable,
        }
    }
}

pub trait Named: Message {
    const NAME: &'static str;
}

pub trait Failure: Named {
    const CLASS: Class;
    const REASON: &'static str;
}

impl<F: Failure> From<F> for Refusal {
    fn from(failure: F) -> Self {
        Self {
            code: F::CLASS.code() as i32,
            reason: String::from(F::REASON),
            detail_type: String::from(F::NAME),
            detail: failure.encode_to_vec(),
        }
    }
}

macro_rules! named {
    ($($kind:ty => $name:literal),* $(,)?) => {
        $(impl Named for $kind {
            const NAME: &'static str = $name;
        })*
    };
}

macro_rules! failures {
    ($($kind:ty => $name:literal, $class:ident, $reason:literal);* $(;)?) => {
        $(
            impl Named for $kind {
                const NAME: &'static str = $name;
            }
            impl Failure for $kind {
                const CLASS: Class = Class::$class;
                const REASON: &'static str = $reason;
            }
        )*
    };
}

named! {
    model::Network => "virtax.machine.Network",
    model::Disk => "virtax.machine.Disk",
    model::Point => "virtax.machine.Point",
    model::SecretStore => "virtax.machine.SecretStore",
    model::RegistryCredential => "virtax.machine.RegistryCredential",
    proto::Placed => "virtax.cluster.Placed",
    proto::Wanted => "virtax.cluster.Wanted",
    proto::Member => "virtax.cluster.Member",
    proto::ApiKey => "virtax.cluster.ApiKey",
    proto::Removed => "virtax.cluster.Removed",
    proto::Left => "virtax.cluster.Left",
    proto::Revoked => "virtax.cluster.Revoked",
    proto::SignedOut => "virtax.cluster.SignedOut",
    proto::Started => "virtax.cluster.Started",
    proto::SignInAttempt => "virtax.cluster.SignInAttempt",
    proto::WaitingPairing => "virtax.cluster.WaitingPairing",
    proto::Noted => "virtax.cluster.Noted",
    proto::Repeated => "virtax.cluster.Repeated",
    proto::ReportOutcomes => "virtax.cluster.ReportOutcomes",
    proto::RoomHanded => "virtax.cluster.RoomHanded",
    proto::PublicPort => "virtax.cluster.PublicPort",
    proto::Gateway => "virtax.cluster.Gateway",
    proto::SshKey => "virtax.cluster.SshKey",
    proto::Host => "virtax.cluster.Host",
    proto::Zone => "virtax.cluster.Zone",
    proto::Certificate => "virtax.cluster.Certificate",
}

failures! {
    proto::SegmentTaken => "virtax.cluster.SegmentTaken", Conflict, "the segment is not free";
    model::NoSuchNetwork => "virtax.machine.NoSuchNetwork", Missing, "no such network";
    model::NotAVni => "virtax.machine.NotAVni", Invalid, "this is not a number a fabric knows a routed network by";
    model::NotATarget => "virtax.machine.NotATarget", Invalid, "this is not a route target";
    model::NoTargets => "virtax.machine.NoTargets", Invalid, "a connected network imports at least one route target and exports at least one";
    model::NoRangeGiven => "virtax.machine.NoRangeGiven", Invalid, "a connected network needs a range of its own";
    model::InOwnAddresses => "virtax.machine.InOwnAddresses", Invalid, "the range of a connected network shares addresses with the addresses the cluster gives its own machines";
    model::NotConnected => "virtax.machine.NotConnected", Conflict, "the network is not connected to anything outside the cluster";
    model::NetConnected => "virtax.machine.NetConnected", Conflict, "the net is on a connected network, which the outside reaches through the fabric it is connected to";
    model::NoEndpointThere => "virtax.machine.NoEndpointThere", Conflict, "the worker the machine is on has no endpoint in the fabric with a session up";
    model::NoSuchDisk => "virtax.machine.NoSuchDisk", Missing, "no such disk";
    model::NoSuchPoint => "virtax.machine.NoSuchPoint", Missing, "no such point";
    model::PointFailed => "virtax.machine.PointFailed", Conflict, "the point could not be kept, and never becomes ready";
    model::NoRoom => "virtax.machine.NoRoom", Exhausted, "no worker has room for the machine";
    model::NoRoomToPin => "virtax.machine.NoRoomToPin", Exhausted, "a worker's own disk has no room to keep all of it";
    model::WorkerOtherArchitecture => "virtax.machine.WorkerOtherArchitecture", Conflict, "the worker is of another architecture than what is pinned";
    model::NoFirmwareThere => "virtax.machine.NoFirmwareThere", Unavailable, "efi machines of arm64 are not there yet: the firmware for them is not part of virtax";
    model::OtherArchitecture => "virtax.machine.OtherArchitecture", Conflict, "the boot disk is of another architecture than the machine";
    model::GicV2Processors => "virtax.machine.GicV2Processors", Invalid, "a machine with a gic-v2 has at most 8 processors";
    model::NoInterruptControllerThere => "virtax.machine.NoInterruptControllerThere", Invalid, "only an arm64 machine has an interrupt controller to choose";
    model::NetworkInUse => "virtax.machine.NetworkInUse", Conflict, "machines still have nets on the network";
    model::DiskInUse => "virtax.machine.DiskInUse", Conflict, "a machine has the disk as a block";
    model::DiskFrozen => "virtax.machine.DiskFrozen", Conflict, "a frozen disk can be copied, and no machine can have it as a block: copy it and give the copy";
    model::DiskHeld => "virtax.machine.DiskHeld", Conflict, "a point still has the disk";
    model::DiskNotLetGo => "virtax.machine.DiskNotLetGo", Conflict, "a worker has not let the disk go yet";
    model::DiskNotWhole => "virtax.machine.DiskNotWhole", Conflict, "the disk was let go by a move that did not finish, and its newest writes were never made whole in the pool";
    model::DiskLost => "virtax.machine.DiskLost", Conflict, "the disk's newest writes were on a worker whose local store lost them";
    model::NotReady => "virtax.machine.NotReady", Conflict, "it is still being made";
    model::NeverReady => "virtax.machine.NeverReady", Conflict, "the disk could not be made, and never becomes ready";
    model::NameTwice => "virtax.machine.NameTwice", Invalid, "two devices of a machine have the same name";
    model::NothingToRun => "virtax.machine.NothingToRun", Invalid, "no command was given, and the boot disk was not made from an image that says what to run";
    model::NotSmaller => "virtax.machine.NotSmaller", Invalid, "a disk can be made larger, never smaller";
    model::Mismatch => "virtax.machine.Mismatch", Conflict, "the devices do not line up with the point the machine is to start from";
    model::AddressTaken => "virtax.machine.AddressTaken", Conflict, "another net in the cluster has the address";
    model::NotOfTheNetwork => "virtax.machine.NotOfTheNetwork", Invalid, "the address is not one of the network's range";
    model::RangeTaken => "virtax.machine.RangeTaken", Conflict, "the range shares addresses with another network's range, or holds an address a net already has";
    model::NoInit => "virtax.machine.NoInit", Conflict, "nothing of virtax runs inside an efi machine";
    model::NoSuchStore => "virtax.machine.NoSuchStore", Missing, "no such secret store";
    model::NoSuchSecret => "virtax.machine.NoSuchSecret", Missing, "no such secret";
    model::NoSuchCredential => "virtax.machine.NoSuchCredential", Missing, "no such registry credential";
    model::OtherRegistry => "virtax.machine.OtherRegistry", Invalid, "the credential is for another registry than the image's";
    model::SecretInUse => "virtax.machine.SecretInUse", Conflict, "something still refers to the secret";
    model::StoreInUse => "virtax.machine.StoreInUse", Conflict, "something still refers to a secret in the store";
    model::OverLimit => "virtax.machine.OverLimit", Invalid, "a name, a label or a tag is longer than it may be, or there are too many of something";
    model::NoSuchMachine => "virtax.machine.NoSuchMachine", Missing, "no such machine";
    model::WrongPhase => "virtax.machine.WrongPhase", Conflict, "the machine cannot do this in the phase it is in";
    model::NameInUse => "virtax.machine.NameInUse", Conflict, "the machine has a block or a net of this name already";
    model::NoSuchDevice => "virtax.machine.NoSuchDevice", Missing, "the machine has no block or net of this name";
    model::OverMost => "virtax.machine.OverMost", Invalid, "more than the machine can be grown to";
    model::NotAStep => "virtax.machine.NotAStep", Invalid, "a running machine's memory changes in steps of 128 MiB from what it started with";
    model::NotASignal => "virtax.machine.NotASignal", Invalid, "this is not the name of a signal";
    model::BootBlockStays => "virtax.machine.BootBlockStays", Conflict, "a machine cannot lose the block it starts from";
    proto::NoSuchNode => "virtax.cluster.NoSuchNode", Missing, "no such node";
    proto::NotDrained => "virtax.cluster.NotDrained", Conflict, "the worker still has machines on it";
    proto::NotWorker => "virtax.cluster.NotWorker", Invalid, "the node is not a worker";
    proto::PoolFull => "virtax.cluster.PoolFull", Exhausted, "the pool has no room left to hand out";
    proto::NotItsWorker => "virtax.cluster.NotItsWorker", Forbidden, "only the worker the machine is on, or is moving to, reports of it";
    proto::KeyTooLong => "virtax.cluster.KeyTooLong", Invalid, "the change makes something whose key is longer than a node can keep";
    proto::NotItsVolume => "virtax.cluster.NotItsVolume", Forbidden, "only the worker that has a volume reports what is written to it";
    proto::NotSwitched => "virtax.cluster.NotSwitched", Conflict, "the cluster is not as the switch expects it: the machine stays where it is";
    proto::RunsThere => "virtax.cluster.RunsThere", Conflict, "the worker the machine moved to runs it";
    proto::NotArriving => "virtax.cluster.NotArriving", Conflict, "the machine is not between two workers";
    proto::CannotFollow => "virtax.cluster.CannotFollow", Conflict, "the node's build cannot apply the rules the cluster has agreed to";
    proto::NodeNameTaken => "virtax.cluster.NodeNameTaken", Conflict, "a control node of the cluster has this name";
    proto::NoSuchKey => "virtax.cluster.NoSuchKey", Missing, "no such API key";
    proto::Malformed => "virtax.cluster.Malformed", Invalid, "the change does not carry what applying it needs";
    proto::NotWaiting => "virtax.cluster.NotWaiting", Missing, "nothing of that is waiting; it may have taken too long";
    proto::TooManyWaiting => "virtax.control.access.TooManyWaiting", Exhausted, "too many sign-ins or pairings are waiting; ask again later";
    proto::NoAddressFree => "virtax.cluster.NoAddressFree", Exhausted, "no address of the machines' block is free";
    proto::NoSuchRange => "virtax.cluster.NoSuchRange", Missing, "no such range";
    proto::NoSuchPort => "virtax.cluster.NoSuchPort", Missing, "no such public port";
    proto::NotInRange => "virtax.cluster.NotInRange", Invalid, "the address is not one of the range's";
    proto::NotForPorts => "virtax.cluster.NotForPorts", Invalid, "the range's addresses are for hosts, and none of their ports is given out";
    proto::PortNotGiven => "virtax.cluster.PortNotGiven", Invalid, "the range never gives out this port";
    proto::PortTaken => "virtax.cluster.PortTaken", Conflict, "the port is taken";
    proto::NoFreePort => "virtax.cluster.NoFreePort", Exhausted, "no port is free";
    proto::NoSuchGateway => "virtax.cluster.NoSuchGateway", Missing, "no such gateway";
    proto::NoSuchSshKey => "virtax.cluster.NoSuchSshKey", Missing, "the gateway has no such key";
    proto::NotAKey => "virtax.cluster.NotAKey", Invalid, "this is not a public key in OpenSSH's form";
    proto::NotABlock => "virtax.cluster.NotABlock", Invalid, "this is not a block of addresses";
    proto::KeyTwice => "virtax.cluster.KeyTwice", Conflict, "the gateway has this key already";
    proto::NoSuchHost => "virtax.cluster.NoSuchHost", Missing, "no such host";
    proto::NotHibernated => "virtax.cluster.NotHibernated", Conflict, "the machine is not hibernated, or it is waking already";
    proto::DiskInDoubt => "virtax.cluster.DiskInDoubt", Conflict, "what the disk holds cannot be vouched for: a layer it shares names a place in the pool that another layer holds";
    proto::HostDoesNotWake => "virtax.cluster.HostDoesNotWake", Forbidden, "the host does not wake that machine";
    proto::HostNameTaken => "virtax.cluster.HostNameTaken", Conflict, "another host has this name in DNS";
    proto::Unneeded => "virtax.cluster.Unneeded", Invalid, "a host that passes TLS through has no certificate";
    proto::NoSuchZone => "virtax.cluster.NoSuchZone", Missing, "no such zone";
    proto::NoSuchRecord => "virtax.cluster.NoSuchRecord", Missing, "the zone has no such record";
    proto::ZoneTaken => "virtax.cluster.ZoneTaken", Conflict, "another zone already covers this name, or a name under it";
    proto::NotInZone => "virtax.cluster.NotInZone", Invalid, "the name is not in the zone";
    proto::MadeByCluster => "virtax.cluster.MadeByCluster", Conflict, "the cluster made this record, and only the cluster changes it";
    proto::AliasAlone => "virtax.cluster.AliasAlone", Conflict, "a name that has an alias has no other record";
    proto::ZoneInUse => "virtax.cluster.ZoneInUse", Conflict, "hosts or certificates still use names in the zone";
    proto::NoSuchIssuer => "virtax.cluster.NoSuchIssuer", Missing, "the configuration has no such issuer";
    proto::NoSuchCertificate => "virtax.cluster.NoSuchCertificate", Missing, "no such certificate";
    proto::NoIssuer => "virtax.cluster.NoIssuer", Invalid, "no certificate and no issuer were given, and the configuration names no default issuer";
    proto::OutsideZones => "virtax.cluster.OutsideZones", Invalid, "an issuer that proves over DNS can only get names in the cluster's zones";
    proto::NotCovered => "virtax.cluster.NotCovered", Invalid, "the certificate does not cover the host's name in DNS";
    proto::CannotProveWildcard => "virtax.cluster.CannotProveWildcard", Invalid, "an ACME issuer proving over HTTP cannot get a certificate for a wildcard";
    proto::NotACertificate => "virtax.cluster.NotACertificate", Invalid, "the secrets do not hold a certificate and the key that goes with it";
    proto::NotIssued => "virtax.cluster.NotIssued", Invalid, "only a certificate from an issuer can be got anew";
    proto::CertificateInUse => "virtax.cluster.CertificateInUse", Conflict, "hosts still show the certificate";
    proto::NoSuchHostService => "virtax.cluster.NoSuchHostService", Missing, "the configuration has no such host service";
    proto::NoSuchGuestService => "virtax.cluster.NoSuchGuestService", Missing, "the configuration has no such guest service";
}

pub struct Limits {
    pub name: usize,
    pub labels: usize,
    pub key: usize,
    pub value: usize,
    pub tags: usize,
    pub tag: usize,
}

pub const LIMITS: Limits = Limits {
    name: 128,
    labels: 64,
    key: 63,
    value: 255,
    tags: 64,
    tag: 63,
};

pub const BOOT_BLOCK: &str = "boot";

pub trait Described {
    fn parts(&self) -> (&str, &HashMap<String, String>, &[String]);
    fn parts_mut(&mut self) -> (&mut String, &mut HashMap<String, String>, &mut Vec<String>);
}

macro_rules! described_things {
    ($($kind:ty),*) => {
        $(impl Described for $kind {
            fn parts(&self) -> (&str, &HashMap<String, String>, &[String]) {
                (&self.name, &self.labels, &self.tags)
            }
            fn parts_mut(&mut self) -> (&mut String, &mut HashMap<String, String>, &mut Vec<String>) {
                (&mut self.name, &mut self.labels, &mut self.tags)
            }
        })*
    };
}

described_things!(
    proto::KeptNetwork,
    model::Disk,
    model::Point,
    model::SecretStore,
    model::RegistryCredential,
    proto::Placed,
    proto::ApiKey,
    proto::PublicPort,
    proto::Gateway,
    proto::SshKey,
    proto::Host,
    proto::Zone,
    proto::Certificate
);

pub fn within_limits(described: &model::Described) -> Result<(), model::OverLimit> {
    use model::over_limit::What;
    let over = |what: What| Err(model::OverLimit { what: what as i32 });
    let long = |text: &str, most: usize| text.chars().count() > most;
    if described
        .name
        .as_deref()
        .is_some_and(|name| long(name, LIMITS.name))
    {
        return over(What::Name);
    }
    if let Some(labels) = &described.labels {
        if labels.labels.len() > LIMITS.labels {
            return over(What::Labels);
        }
        if labels.labels.keys().any(|key| long(key, LIMITS.key)) {
            return over(What::Key);
        }
        if labels
            .labels
            .values()
            .any(|value| long(value, LIMITS.value))
        {
            return over(What::Value);
        }
    }
    if let Some(tags) = &described.tags {
        if once(tags.tags.clone()).len() > LIMITS.tags {
            return over(What::Tags);
        }
        if tags.tags.iter().any(|tag| long(tag, LIMITS.tag)) {
            return over(What::Tag);
        }
    }
    Ok(())
}

pub fn described<T: Described>(thing: &mut T, by: model::Described) {
    let (name, labels, tags) = thing.parts_mut();
    if let Some(given) = by.name {
        *name = given;
    }
    if let Some(given) = by.labels {
        *labels = given.labels;
    }
    if let Some(given) = by.tags {
        *tags = once(given.tags);
    }
}

pub fn matching<'a, T: Described>(
    things: &'a [T],
    by: &'a model::Matching,
) -> impl Iterator<Item = &'a T> {
    things.iter().filter(move |thing| {
        let (name, labels, tags) = thing.parts();
        by.name.as_deref().is_none_or(|wanted| wanted == name)
            && by
                .labels
                .iter()
                .all(|(key, value)| labels.get(key) == Some(value))
            && by.tags.iter().all(|tag| tags.contains(tag))
    })
}

fn once(tags: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    tags.into_iter()
        .filter(|tag| seen.insert(tag.clone()))
        .collect()
}

fn inherited(
    mut given: model::Described,
    labels: &HashMap<String, String>,
    tags: &[String],
) -> model::Described {
    given.labels.get_or_insert_with(|| model::Labels {
        labels: labels.clone(),
    });
    given.tags.get_or_insert_with(|| model::Tags {
        tags: tags.to_vec(),
    });
    given
}

type Applied = Result<Answer, Refusal>;

/// Applies `change` to the node's [`State`], its tables with it: with
/// [`apply_noting`] and [`apply_again`], the only way a change is applied.
pub fn apply_to(state: &mut State, change: proto::Change) -> Outcome {
    apply_noting(state, change).outcome
}

/// What applying one change came to, beside its outcome.
pub struct Noted {
    pub outcome: Outcome,
    /// Whether the collection that ends it changed anything.
    pub collected: Collected,
    /// What the change wrote to the state's tables, and nothing else: taken
    /// from the state as the change ends, so the state holds none between
    /// changes. The first change after a state is taken in whole says so.
    pub touched: crate::state::Touched,
}

/// The words DiskNotLetGo had below the eleventh rules.
const NOT_LET_GO_BEFORE: &str = "another worker has not let the disk go yet";

/// The words DiskFrozen had below the eleventh rules.
const FROZEN_BEFORE: &str = "a frozen disk can be copied, and no machine can have it as a block";

/// The failures whose words changed with the eleventh rules, each with the
/// words it had below them.
const WORDS_BEFORE: [(&str, &str); 2] = [
    ("virtax.machine.DiskNotLetGo", NOT_LET_GO_BEFORE),
    ("virtax.machine.DiskFrozen", FROZEN_BEFORE),
];

/// `refusal` in the words it has at the rules `state` applies: below the
/// eleventh, a failure whose words changed with them keeps the words it
/// had ([`WORDS_BEFORE`]), so that a build before them, beside this one,
/// leaves the same outcome for every change.
fn in_its_words(state: &State, mut refusal: Refusal) -> Refusal {
    if !crate::rules::eleventh(state)
        && let Some((_, before)) = WORDS_BEFORE
            .iter()
            .find(|(name, _)| *name == refusal.detail_type)
    {
        (*before).clone_into(&mut refusal.reason);
    }
    refusal
}

/// Applies `change` as [`apply_to`] does, and says what it came to: see [`Noted`].
pub fn apply_noting(state: &mut State, change: proto::Change) -> Noted {
    let before = keys_looked_at(state, &change).then(|| state.copy_noting());
    let mut noted = applied_noting(state, change);
    if let Some(before) = before
        && let Some(refusal) = key_too_long(state, &noted.touched)
    {
        *state = before;
        noted = Noted {
            outcome: Outcome::Refused(refusal),
            collected: Collected::Nothing,
            touched: state.take_touched(),
        };
    }
    noted
}

/// Whether the keys of the rows `change` makes are looked at as it is
/// applied to `state`: from the sixth rules, and only for a change long
/// enough to make one the store cannot keep, as the door looks. The length
/// is that of `change` as this build encodes it again, not of the entry's
/// bytes: every node of the sixth rules runs a build that knows the same
/// fields of a change (a field only newer rules know is never proposed
/// before they are agreed), so every node sizes the same entry alike; and
/// the bound is a quarter of the longest key, far below any change that
/// makes one, so a length near it decides nothing. A build
/// that proposes without the door (0.1.9 and older) could still send one,
/// and it would hold every node that keeps it.
fn keys_looked_at(state: &State, change: &proto::Change) -> bool {
    let long = change.encoded_len() >= crate::proposer::LOOKED_AT_FROM;
    long && crate::rules::sixth(state)
}

/// The refusal of a change, `state` after it, that `touched` rows whose key
/// the store cannot keep: the rows the door refuses before it proposes one.
fn key_too_long(state: &State, touched: &crate::state::Touched) -> Option<Refusal> {
    match crate::state::unkeepable_key(state, touched)? {
        crate::state::Unkeepable::LongKey { kind, length } => {
            Some(Refusal::from(proto::KeyTooLong {
                kind,
                length: u64::try_from(length).unwrap_or(u64::MAX),
                most: crate::state::LONGEST_KEY as u64,
            }))
        }
        crate::state::Unkeepable::EmptyKey { .. } | crate::state::Unkeepable::LongValue { .. } => {
            None
        }
    }
}

/// Applies `change` as [`apply_noting`] does, but without looking at the
/// keys of the rows it makes: what the door looks at those keys in, so that
/// it refuses a change whose key the store cannot keep before it is
/// proposed, at every rules, in its own words.
pub(crate) fn applied_noting(state: &mut State, change: proto::Change) -> Noted {
    #[cfg(debug_assertions)]
    images::SETTLED_BEFORE.set(images::settled(state));
    #[cfg(debug_assertions)]
    pool::COLLECTED_BEFORE.set(images::settled(state) && pool::collected(state));
    let applied = match change.change {
        Some(change) => applied(state, change),
        None => Err(malformed("the change is empty")),
    };
    let (outcome, collected) = match applied {
        Ok(answer) => (Outcome::Done(answer), settle(state)),
        Err(refusal) => (
            Outcome::Refused(in_its_words(state, refusal)),
            Collected::Nothing,
        ),
    };
    #[cfg(debug_assertions)]
    images::SETTLED_BEFORE.set(false);
    #[cfg(debug_assertions)]
    pool::COLLECTED_BEFORE.set(false);
    Noted {
        outcome,
        collected,
        touched: state.take_touched(),
    }
}

/// Applies one of `node`'s own changes as [`apply_own_noting`] does.
#[cfg(test)]
pub(crate) fn apply_own(state: &mut State, change: proto::Change, node: &str) -> Outcome {
    apply_own_noting(state, change, node).0
}

/// Applies one of `node`'s own changes, still on its way to agreement, to a
/// copy of the agreed state, as the agreed change will be applied. A report
/// that a layer is whole or a point's state kept, naming its places, is
/// agreed with `node` as its reporter (the node's program names itself when
/// it stamps a report it proposes), so it is applied here as `node`'s too.
/// Neither its sequence nor whether `node` may report it is judged here: a
/// report the cluster will answer as one it applied before is in the view
/// until it leaves it. Every other change is applied as it is.
/// Says what it wrote to the state's tables beside its outcome.
pub(crate) fn apply_own_noting(
    state: &mut State,
    change: proto::Change,
    node: &str,
) -> (Outcome, crate::state::Touched) {
    let own = match &change.change {
        Some(Change::Reported(reported))
            if reported.by.is_empty()
                && reported.made_of.is_some()
                && matches!(
                    reported.reported,
                    Some(Reported::Whole(_) | Reported::Kept(_))
                ) =>
        {
            proto::Reported {
                by: String::from(node),
                ..reported.clone()
            }
        }
        _ => {
            let noted = apply_noting(state, change);
            return (noted.outcome, noted.touched);
        }
    };
    let outcome = match self::reported(state, own) {
        Ok(answer) => {
            settle(state);
            Outcome::Done(answer)
        }
        Err(refusal) => Outcome::Refused(in_its_words(state, refusal)),
    };
    (outcome, state.take_touched())
}

/// Applies `change` again to a copy that is where the state was when the
/// change was first applied, `collected` being what the collection did that
/// first time. A change whose keys are looked at (see [`keys_looked_at`])
/// is applied whole, as it was the first time, so that it is refused again
/// if it was. A collection that changed nothing then is not run again, and
/// that is exact: what a collection does is a function of the state it is
/// handed alone, and the copy comes to the same state before it, since it
/// starts from the same state and applies the same change with the same
/// passes, each a function of the change and the state alone. A copy that
/// still ended elsewhere is what the machine's compare of copies catches.
pub fn apply_again(state: &mut State, change: proto::Change, collected: Collected) -> Outcome {
    if collected == Collected::Something || keys_looked_at(state, &change) {
        return apply_to(state, change);
    }
    let applied = match change.change {
        Some(change) => applied(state, change),
        None => Err(malformed("the change is empty")),
    };
    let outcome = match applied {
        Ok(answer) => {
            let (_, passes) = SETTLE
                .split_last()
                .expect("the collection is the last pass");
            for (_, pass) in passes {
                pass(state);
            }
            Outcome::Done(answer)
        }
        Err(refusal) => Outcome::Refused(in_its_words(state, refusal)),
    };
    drop(state.take_touched());
    outcome
}

pub use pool::Collected;

type Pass = fn(&mut State);

/// What follows every change that is applied, in order, each pass by its
/// name.
const SETTLE: [(&str, Pass); 10] = [
    ("hosts", |state| public::settle_hosts(state)),
    ("copies", |state| settle_copies(state)),
    ("unplaced", |state| settle_unplaced(state)),
    ("points", |state| fail_points(state)),
    ("unstartable", |state| stop_unstartable(state)),
    ("stranded", |state| tell_stranded(state)),
    ("asked on", |state| forget_asked_on(state)),
    ("called off", |state| forget_called_off(state)),
    ("disks waiting", |state| forget_disks_waiting(state)),
    ("pool", |state| {
        pool::collect(state);
    }),
];

fn settle(state: &mut State) -> Collected {
    let (_, passes) = SETTLE
        .split_last()
        .expect("the collection is the last pass");
    for (_, pass) in passes {
        pass(state);
    }
    let collected = pool::collect(state);
    state.mark_settled();
    collected
}

fn tell_stranded(state: &mut State) {
    for machine in state
        .table::<Machines>()
        .by_in_order::<crate::state::MachineStranded>(..)
    {
        tracing::error!(
            machine = machine.id,
            phase = ?machine.phase(),
            wanted = ?machine.wanted(),
            "a machine rests in a phase nothing carries it from to the one it is wanted in"
        );
    }
}

/// The keys of `K` the change being applied wrote; `None` when the kind
/// was taken in whole since the last take, so that a pass looks at every
/// row. From the fifth rules on only: below them a pass looks at every row
/// as it always did.
pub(super) fn written<K: crate::state::Registered>(state: &State) -> Option<BTreeSet<K::Key>> {
    match state.touched().of::<K>() {
        None => Some(BTreeSet::new()),
        Some(crate::state::Rows::Whole) => None,
        Some(crate::state::Rows::Changed(changed)) => Some(changed.keys().cloned().collect()),
    }
}

/// A machine that waits to be started or woken where a worker was asked.
fn waits_on_a_worker(machine: &proto::Placed) -> bool {
    machine.on.is_none() && matches!(machine.wanted(), Phase::Running | Phase::Paused)
}

/// Forgets the worker a start or a wake asked of every machine that no
/// longer waits. Such a row goes stale only where the change wrote its
/// machine or the row itself, so from the fifth rules those are all it
/// looks at; every row otherwise.
fn forget_asked_on(state: &mut State) {
    if let (Some(machines), Some(asked)) = (written::<Machines>(state), written::<AskedOn>(state)) {
        let gone: Vec<String> = machines
            .union(&asked)
            .filter(|machine| state.table::<AskedOn>().get(*machine).is_some())
            .filter(|machine| {
                !state
                    .table::<Machines>()
                    .get(*machine)
                    .is_some_and(waits_on_a_worker)
            })
            .cloned()
            .collect();
        for machine in gone {
            state.delete::<AskedOn>(&machine);
        }
        return;
    }
    let waiting: HashSet<String> = state
        .table::<Machines>()
        .by::<crate::state::MachineUnsettled>(..)
        .filter(|machine| waits_on_a_worker(machine))
        .map(|machine| machine.id.clone())
        .collect();
    let gone: Vec<String> = state
        .table::<AskedOn>()
        .in_order()
        .filter(|asked| !waiting.contains(&asked.machine))
        .map(|asked| asked.machine.clone())
        .collect();
    for machine in gone {
        state.delete::<AskedOn>(&machine);
    }
}

/// Forgets what was called off of every machine that is gone. Such a row
/// goes stale only where the change took its machine out or wrote the row
/// itself, so from the fifth rules those are all it looks at; every row
/// otherwise.
fn forget_called_off(state: &mut State) {
    if let (Some(machines), Some(calls)) = (written::<Machines>(state), written::<CallsOff>(state))
    {
        let gone: Vec<String> = machines
            .union(&calls)
            .filter(|machine| state.table::<CallsOff>().get(*machine).is_some())
            .filter(|machine| state.table::<Machines>().get(*machine).is_none())
            .cloned()
            .collect();
        for machine in gone {
            state.delete::<CallsOff>(&machine);
        }
        return;
    }
    let gone: Vec<String> = state
        .table::<CallsOff>()
        .in_order()
        .filter(|off| state.table::<Machines>().get(&off.machine).is_none())
        .map(|off| off.machine.clone())
        .collect();
    for machine in gone {
        state.delete::<CallsOff>(&machine);
    }
}

fn forget_disks_waiting(state: &mut State) {
    let waiting: Vec<String> = state
        .table::<Disks>()
        .waiting()
        .map(|disk| disk.id.clone())
        .collect();
    for id in waiting {
        update_disk(state, &id, |disk| disk.waiting = None);
    }
}

fn put_disk(state: &mut State, disk: model::Disk) {
    let Ok(_) = state.put::<Disks>(disk);
}

/// Changes the disk `id` where it stands, as [`State::update`] does: what
/// `change` gave, or `None` when there is no such disk.
fn update_disk<T>(
    state: &mut State,
    id: &str,
    change: impl FnOnce(&mut model::Disk) -> T,
) -> Option<T> {
    let Ok(made) = state.update::<Disks, T>(&String::from(id), change)?;
    Some(made)
}

/// [`update_disk`] for a change that names the disk: refused as
/// [`disk_at`] refuses one there is none of.
fn changed_disk<T>(
    state: &mut State,
    id: &str,
    change: impl FnOnce(&mut model::Disk) -> T,
) -> Result<T, Refusal> {
    match update_disk(state, id, change) {
        Some(made) => Ok(made),
        None => Err(no_such_disk(id)),
    }
}

#[cfg(test)]
mod measure_tests;

fn applied(state: &mut State, change: Change) -> Applied {
    match change {
        Change::HoldAddresses(hold) => hold_addresses(state, hold),
        Change::Built(built) => self::built(state, built),
        Change::RaiseRules(raise) => raise_rules(state, &raise),
        Change::BringBack(back) => bring_back(state, &back),
        Change::Identify(identify) => self::identify(state, &identify),
        Change::SetLicense(set) => set_license(state, set),
        Change::JudgeCertificates(judge) => match crate::rules::eleventh(state) {
            true => {
                public::take_judged(state, &judge.judged);
                noted()
            }
            false => Err(malformed("the change is empty")),
        },
        Change::EndpointSaid(said) => match crate::rules::seventh(state) {
            true => fabric::endpoint_said(state, said),
            false => Err(unknown_below_seventh()),
        },
        Change::HasSaid(said) => match crate::rules::eighth(state) {
            true => architecture::has_said(state, said),
            false => Err(unknown_below_eighth()),
        },
        Change::Pin(pin) => match crate::rules::ninth(state) {
            true => pin::pin(state, pin),
            false => Err(unknown_below_ninth()),
        },
        Change::PinnedSaid(said) => match crate::rules::ninth(state) {
            true => pin::pinned_said(state, said),
            false => Err(unknown_below_ninth()),
        },
        Change::Capacity(change) => place::capacity(state, change),
        Change::CreateCredential(change) => registries::create(state, change),
        Change::UpdateCredential(change) => registries::change(state, change),
        Change::RemoveCredential(change) => registries::remove(state, change),
        Change::NodeHeld(held) => node_held(state, held),
        Change::CertificateIssued(issued) => public::certificate_issued(state, issued),
        Change::CertificateFailed(failed) => public::certificate_failed(state, failed),
        Change::CertificateOrdered(ordered) => public::certificate_ordered(state, ordered),
        Change::AcmeAccount(account) => public::acme_account(state, account),
        Change::Prove(prove) => public::prove(state, prove),
        Change::Proved(proved) => public::proved(state, &proved.certificate),
        Change::Reported(reported) => order::reported(state, reported),
        Change::ReportedMany(many) => {
            use proto::report_outcomes::{
                Answered, Outcome as Told, Refused, outcome::Outcome as One,
            };
            let outcomes = many
                .reports
                .into_iter()
                .map(|reported| Told {
                    outcome: Some(match order::reported(state, reported) {
                        Ok(answer) => One::Answered(Answered {
                            type_name: answer.type_name,
                            bytes: answer.bytes,
                        }),
                        Err(refusal) => One::Refused(Refused {
                            code: refusal.code,
                            reason: refusal.reason,
                            detail_type: refusal.detail_type,
                            detail: refusal.detail,
                        }),
                    }),
                })
                .collect();
            Ok(Answer::of(&proto::ReportOutcomes { outcomes }))
        }
        Change::Join(change) => join(state, change),
        Change::Drain(change) => membership(state, &change.node, proto::Membership::Draining),
        Change::Undrain(change) => membership(state, &change.node, proto::Membership::Serving),
        Change::Exclude(change) => placement(state, &change.node, proto::Placement::Excluded),
        Change::Include(change) => placement(state, &change.node, proto::Placement::Included),
        Change::Leave(change) => leave(state, change),
        Change::Health(change) => health(state, change),
        Change::LeaderElected(_) => Ok(Answer::of(&proto::Noted {})),
        Change::CreateNetwork(change) => create_network(state, change),
        Change::UpdateNetwork(change) => {
            let seventh = crate::rules::seventh(state);
            match state.update::<Networks, Applied>(&change.network, |network| {
                let by = change.described.unwrap_or_default();
                within_limits(&by)?;
                let reconnected = match change.extern_.as_ref().filter(|_| seventh) {
                    Some(extern_) => Some(fabric::reconnected(network, extern_)?),
                    None => None,
                };
                described(network, by);
                if let Some(reconnected) = reconnected {
                    network.extern_ = Some(reconnected);
                }
                Ok(Answer::of(&crate::state::answered(network)))
            }) {
                Some(Ok(applied)) => applied,
                Some(Err(never)) => match never {},
                None => Err(no_such_network(&change.network)),
            }
        }
        Change::RemoveNetwork(change) => remove_network(state, change),
        Change::CreateDisk(change) => create_disk(state, change),
        Change::DiskFromImage(change) => disk_from_image(state, change),
        Change::DiskFromUrl(change) => disk_from_url(state, change),
        Change::CopyDisk(change) => copy_disk(state, change),
        Change::GrowDisk(change) => grow_disk(state, change),
        Change::UpdateDisk(change) => {
            changed_disk(state, &change.disk, |disk| update(disk, change.described))?
        }
        Change::RemoveDisk(change) => remove_disk(state, change),
        Change::CreateMachine(change) => create_machine(state, change),
        Change::UpdateMachine(change) => change_machine(state, &change.machine, |machine| {
            update(machine, change.described)
        })?,
        Change::RemoveMachine(change) => remove_machine(state, change),
        Change::StartMachine(change) => start(state, change),
        Change::StopMachine(change) => {
            let before = machine_at(state, &change.machine)?;
            let stopping = (before.wanted() == Phase::Stopped && before.phase() != Phase::Stopped)
                .then_some(before.gently);
            let answer = want(
                state,
                &change.machine,
                &[
                    Phase::Running,
                    Phase::Paused,
                    Phase::Hibernated,
                    Phase::Stopped,
                ],
                Phase::Stopped,
            )?;
            let stopped = change_machine(state, &change.machine, |machine| {
                machine.arriving = None;
                if machine.phase() == Phase::Hibernated && machine.on.is_none() {
                    return None;
                }
                if machine.phase() == Phase::Stopped {
                    machine.on = None;
                    machine.waiting = None;
                }
                let asked = (!change.force).then_some(change.grace);
                machine.gently = match stopping {
                    Some(None) => None,
                    Some(Some(given)) => asked.map(|asked| asked.min(given)),
                    None => asked,
                };
                Some(match machine.gently {
                    Some(_) => wanted(machine),
                    None => answer,
                })
            })?;
            let answer = match stopped {
                Some(answer) => Ok(answer),
                None => stop_hibernated(state, change.machine),
            };
            // From the fourteenth rules a machine that was never run, stopped,
            // leaves its worker at once: a drain that waited for it ends.
            if crate::rules::fourteenth(state) {
                settle_drains(state);
            }
            answer
        }
        Change::PauseMachine(change) => {
            settled(state, &change.machine)?;
            want(state, &change.machine, &[Phase::Running], Phase::Paused)
        }
        Change::ResumeMachine(change) => {
            settled(state, &change.machine)?;
            want(state, &change.machine, &[Phase::Paused], Phase::Running)
        }
        Change::HibernateMachine(change) => settled(state, &change.machine).and_then(|()| {
            let answer = want(
                state,
                &change.machine,
                &[Phase::Running, Phase::Paused],
                Phase::Hibernated,
            )?;
            change_machine(state, &change.machine, |machine| machine.called_off = None)?;
            Ok(answer)
        }),
        Change::WakeMachine(change) => wake(state, change),
        Change::WakeForHost(change) => {
            public::wakes_for(state, &change)?;
            wake(
                state,
                proto::WakeMachine {
                    machine: change.machine,
                    on: String::new(),
                },
            )
        }
        Change::CaptureMachine(change) => capture(state, change),
        Change::MoveMachine(change) => move_machine(state, change),
        Change::Switch(change) => switch::switch(state, change),
        Change::ResizeMachine(change) => resize(state, change),
        Change::PlugDevice(change) => plug(state, change),
        Change::UnplugDevice(change) => unplug(state, change),
        Change::SetEgress(change) => egress(state, change),
        Change::SetNames(change) => set_names(state, change),
        Change::SetEnvironment(change) => environment(state, change),
        Change::SetServices(change) => services(state, change),
        Change::UpdatePoint(change) => {
            let described = change.described;
            let Some(Ok(updated)) =
                state.update::<Points, _>(&change.point, |point| update(point, described))
            else {
                return Err(model::NoSuchPoint {
                    point: change.point,
                }
                .into());
            };
            updated
        }
        Change::RemovePoint(change) => remove_point(state, change),
        Change::CreateStore(change) => create_store(state, change),
        Change::UpdateStore(change) => {
            store_at(state, &change.store)?;
            let by = change.described.unwrap_or_default();
            within_limits(&by)?;
            match state.update::<Stores, _>(&change.store, |kept| update(store_mut(kept), Some(by)))
            {
                Some(Ok(updated)) => updated,
                None => Err(no_such_store(&change.store)),
            }
        }
        Change::SetSecret(change) => set_secret(state, change),
        Change::SetAllSecrets(change) => set_all_secrets(state, change),
        Change::RemoveSecret(change) => remove_secret(state, change),
        Change::RemoveStore(change) => remove_store(state, change),
        Change::CreateKey(change) => create_key(state, change),
        Change::UpdateKey(change) => {
            key_at(state, &change.key, &change.of)?;
            let by = change.described.unwrap_or_default();
            within_limits(&by)?;
            match state.update::<Keys, _>(&change.key, |kept| update(key_mut(kept), Some(by))) {
                Some(Ok(updated)) => updated,
                None => Err(proto::NoSuchKey { key: change.key }.into()),
            }
        }
        Change::RevokeKey(change) => {
            key_at(state, &change.key, &change.of)?;
            state.delete::<Keys>(&change.key);
            Ok(Answer::of(&proto::Revoked {
                revoked: change.key,
            }))
        }
        Change::StartSession(change) => start_session(state, change),
        Change::SignOut(change) => {
            state.delete::<crate::state::Sessions>(&change.hash);
            Ok(Answer::of(&proto::SignedOut {
                signed_out: change.person,
            }))
        }
        Change::AllocatePort(change) => public::allocate_port(state, change),
        Change::UpdatePort(change) => public::update_port(state, change),
        Change::PointPort(change) => public::point_port(state, change),
        Change::AllowPort(change) => public::allow_port(state, change),
        Change::ReleasePort(change) => public::release_port(state, change),
        Change::CreateGateway(change) => public::create_gateway(state, change),
        Change::UpdateGateway(change) => public::update_gateway(state, change),
        Change::PointGateway(change) => public::point_gateway(state, change),
        Change::AllowGateway(change) => public::allow_gateway(state, change),
        Change::AuthorizeSshKey(change) => public::authorize(state, change),
        Change::RevokeSshKey(change) => public::revoke(state, change),
        Change::RemoveGateway(change) => public::remove_gateway(state, change),
        Change::CreateHost(change) => public::create_host(state, change),
        Change::UpdateHost(change) => public::update_host(state, change),
        Change::PointHost(change) => public::point_host(state, change),
        Change::CertifyHost(change) => public::certify_host(state, change),
        Change::AllowHost(change) => public::allow_host(state, change),
        Change::ProxyHost(change) => public::proxy_host(state, change),
        Change::RemoveHost(change) => public::remove_host(state, change),
        Change::CreateZone(change) => public::create_zone(state, change),
        Change::UpdateZone(change) => public::update_zone(state, change),
        Change::SetRecord(change) => public::set_record(state, change),
        Change::UnsetRecord(change) => public::unset_record(state, change),
        Change::RemoveZone(change) => public::remove_zone(state, change),
        Change::ZoneDelegated(change) => public::zone_delegated(state, change),
        Change::HostResolved(change) => public::host_resolved(state, change),
        Change::BeginSignIn(change) => waiting::begin_sign_in(state, change),
        Change::TakeSignIn(change) => waiting::take_sign_in(state, change),
        Change::Pair(change) => waiting::pair(state, change),
        Change::ApprovePairing(change) => waiting::approve_pairing(state, change),
        Change::TakePairing(change) => waiting::take_pairing(state, change),
        Change::SetOwnNames(change) => public::set_own_names(state, change),
        Change::GivenCertificate(change) => public::given_certificate(state, change),
        Change::IssueCertificate(change) => public::issue_certificate(state, change),
        Change::UpdateCertificate(change) => public::update_certificate(state, change),
        Change::RenewCertificate(change) => public::renew_certificate(state, change),
        Change::RemoveCertificate(change) => public::remove_certificate(state, change),
    }
}

/// [`malformed`], for the tests that hold a refusal to its words.
#[cfg(test)]
pub(crate) fn malformed_for_tests(what: &str) -> Refusal {
    malformed(what)
}

/// [`malformed`], for the places named by runs.
pub(crate) fn malformed_for_runs(what: &str) -> Refusal {
    malformed(what)
}

fn malformed(what: &str) -> Refusal {
    proto::Malformed {
        what: String::from(what),
    }
    .into()
}

fn given(text: &str, what: &str) -> Result<(), Refusal> {
    if text.is_empty() {
        return Err(malformed(what));
    }
    Ok(())
}

fn update<T: Described + Named + Clone>(thing: &mut T, by: Option<model::Described>) -> Applied {
    let by = by.unwrap_or_default();
    within_limits(&by)?;
    described(thing, by);
    Ok(Answer::of(thing))
}

fn removed(id: String) -> Answer {
    Answer::of(&proto::Removed { removed: id })
}

fn no_such_network(id: &str) -> Refusal {
    model::NoSuchNetwork {
        network: String::from(id),
    }
    .into()
}

fn network_of<'a>(state: &'a State, id: &str) -> Result<&'a proto::KeptNetwork, Refusal> {
    state
        .table::<Networks>()
        .get(&String::from(id))
        .ok_or_else(|| no_such_network(id))
}

fn disk_at<'a>(state: &'a State, id: &str) -> Result<&'a model::Disk, Refusal> {
    state
        .table::<Disks>()
        .get(&String::from(id))
        .ok_or_else(|| no_such_disk(id))
}

fn no_such_disk(id: &str) -> Refusal {
    model::NoSuchDisk {
        disk: String::from(id),
    }
    .into()
}

fn no_such_machine(id: &str) -> Refusal {
    model::NoSuchMachine {
        machine: String::from(id),
    }
    .into()
}

/// The machine of `id`.
fn machine_of<'s>(state: &'s State, id: &str) -> Option<&'s proto::Placed> {
    state.table::<Machines>().get(&String::from(id))
}

fn machine_at<'s>(state: &'s State, id: &str) -> Result<&'s proto::Placed, Refusal> {
    machine_of(state, id).ok_or_else(|| no_such_machine(id))
}

/// Every machine, in the order they were made.
fn machines(state: &State) -> impl Iterator<Item = &proto::Placed> {
    state.table::<Machines>().in_order()
}

/// Changes the machine of `id` where it stands, as `change` says, and gives
/// what `change` gave.
fn change_machine<T>(
    state: &mut State,
    id: &str,
    change: impl FnOnce(&mut proto::Placed) -> T,
) -> Result<T, Refusal> {
    // From the fourteenth rules what a machine waits for is said by the worker
    // it arrives from as well as by the one it is on; once it arrives no
    // more, what either said is over.
    let fourteenth = crate::rules::fourteenth(state);
    let mut arrived = false;
    let Ok(made) = state
        .update::<Machines, T>(&String::from(id), |machine| {
            let arriving = machine.arriving.is_some();
            let made = change(machine);
            if fourteenth && arriving && machine.arriving.is_none() {
                machine.waiting = None;
                arrived = true;
            }
            made
        })
        .ok_or_else(|| no_such_machine(id))?;
    if arrived {
        state.delete::<crate::state::WaitingSaid>(&String::from(id));
    }
    Ok(made)
}

fn point_of<'a>(state: &'a State, id: &str) -> Result<&'a model::Point, Refusal> {
    state
        .table::<Points>()
        .get(&String::from(id))
        .ok_or_else(|| {
            model::NoSuchPoint {
                point: String::from(id),
            }
            .into()
        })
}

fn store_at<'a>(state: &'a State, id: &str) -> Result<&'a proto::KeptStore, Refusal> {
    state
        .table::<Stores>()
        .get(&id.to_owned())
        .ok_or_else(|| no_such_store(id))
}

fn no_such_store(id: &str) -> Refusal {
    model::NoSuchStore {
        store: String::from(id),
    }
    .into()
}

/// Changes the store of `id` where it stands.
fn change_store(
    state: &mut State,
    id: &str,
    change: impl FnOnce(&mut proto::KeptStore) -> Answer,
) -> Applied {
    match state.update::<Stores, _>(&id.to_owned(), change) {
        Some(Ok(answer)) => Ok(answer),
        None => Err(no_such_store(id)),
    }
}

fn key_at<'a>(state: &'a State, id: &str, of: &str) -> Result<&'a proto::KeptKey, Refusal> {
    state
        .table::<Keys>()
        .get(&id.to_owned())
        .filter(|kept| kept.key.as_ref().is_some_and(|key| key.of == of))
        .ok_or_else(|| {
            proto::NoSuchKey {
                key: String::from(id),
            }
            .into()
        })
}

fn member_at<'a>(state: &'a State, node: &str) -> Result<&'a proto::Member, Refusal> {
    state
        .table::<Members>()
        .get(&String::from(node))
        .ok_or_else(|| {
            proto::NoSuchNode {
                node: String::from(node),
            }
            .into()
        })
}

fn worker_at<'a>(state: &'a State, node: &str) -> Result<&'a proto::Member, Refusal> {
    let member = member_at(state, node)?;
    if !is_worker(member) {
        return Err(proto::NotWorker {
            node: String::from(node),
        }
        .into());
    }
    Ok(member)
}

/// Changes the member of `node` where it stands: every write but a join
/// and a leave.
fn in_place(state: &mut State, node: &str, change: impl FnOnce(&mut proto::Member)) {
    let _ = state.update::<Members, ()>(&String::from(node), change);
}

fn join(state: &mut State, change: proto::JoinNode) -> Applied {
    given(&change.name, "the node's name")?;
    if let Ok(member) = member_at(state, &change.name) {
        return Ok(Answer::of(member));
    }
    let applies = change.applies.unwrap_or(proto::Applies { from: 1, to: 1 });
    let agreed = crate::rules_of(state);
    if !(applies.from <= agreed && agreed <= applies.to) {
        return Err(proto::CannotFollow {
            applies: Some(applies),
            agreed,
        }
        .into());
    }
    if crate::rules::eighth(state) && state.table::<ControlBuilds>().get(&change.name).is_some() {
        return Err(proto::NodeNameTaken { node: change.name }.into());
    }
    let (kind, placement) = match change.kind() {
        proto::NodeKind::Ingress => (
            proto::learner::Kind::Ingress(proto::Ingress {
                name: change.name,
                at: change.at,
            }),
            None,
        ),
        proto::NodeKind::Worker => (
            proto::learner::Kind::Worker(proto::Worker {
                name: change.name,
                at: change.at,
            }),
            Some(proto::Placement::Included as i32),
        ),
    };
    let eighth = crate::rules::eighth(state);
    let worker = placement.is_some();
    let has = change.has.filter(|_| eighth);
    let held = (eighth && worker && has.is_none()).then(|| String::from(crate::HAS_UNSAID));
    let member = proto::Member {
        node: Some(proto::Learner { kind: Some(kind) }),
        membership: proto::Membership::Serving as i32,
        placement,
        health: proto::Health::Alive as i32,
        has,
        held,
        ..Default::default()
    };
    let Ok(_) = state.put::<Members>(member.clone());
    Ok(Answer::of(&member))
}

fn membership(state: &mut State, node: &str, to: proto::Membership) -> Applied {
    worker_at(state, node)?;
    in_place(state, node, |member| member.set_membership(to));
    settle_drains(state);
    Ok(Answer::of(worker_at(state, node)?))
}

fn placement(state: &mut State, node: &str, to: proto::Placement) -> Applied {
    worker_at(state, node)?;
    in_place(state, node, |member| member.placement = Some(to as i32));
    Ok(Answer::of(worker_at(state, node)?))
}

fn leave(state: &mut State, change: proto::LeaveNode) -> Applied {
    let member = member_at(state, &change.node)?;
    if is_worker(member) && member.membership() != proto::Membership::Drained {
        // From the fourteenth rules a worker no machine is on any more, not
        // drained yet, is told the disks it still holds: what it waits for.
        // None while machines are on it: they alone keep it.
        let disks = match crate::rules::fourteenth(state)
            && state.table::<Machines>().count::<MachineOn>(&change.node) == 0
        {
            true => state
                .table::<Volumes>()
                .on::<VolumeByHolder>(&change.node)
                .map(|volume| volume.name.clone())
                .collect(),
            false => Vec::new(),
        };
        return Err(proto::NotDrained {
            node: change.node,
            disks,
        }
        .into());
    }
    let dead = member.health() == proto::Health::Dead;
    let held: Vec<String> = state
        .table::<Volumes>()
        .on::<VolumeByHolder>(&change.node)
        .map(|volume| volume.name.clone())
        .collect();
    // From the fourteenth rules a worker that holds a disk it has not let go
    // does not leave; a dead one leaves, and what it held is said lost by it
    // and stays held by it: a disk is never left nobody's with writes only
    // that worker had.
    let fourteenth = crate::rules::fourteenth(state);
    if fourteenth && !held.is_empty() && !dead {
        return Err(proto::NotDrained {
            node: change.node,
            disks: held,
        }
        .into());
    }
    state.delete::<Members>(&change.node);
    state.delete::<Pools>(&change.node);
    if crate::rules::ninth(state) {
        pin::worker_left(state, &change.node);
    }
    if fourteenth {
        words_of_one_gone(state, &change.node);
    }
    for name in held {
        match fourteenth {
            true => lost::mark(state, &name, Some(change.node.clone())),
            false => {
                state.update::<Volumes, _>(&String::from(&name), |volume| volume.held = None);
            }
        }
    }
    state.delete::<crate::state::ReportedUpTo>(&change.node);
    if state.table::<Listeners>().get(&change.node).is_some() {
        let before = listeners(state);
        state.delete::<Listeners>(&change.node);
        public::refresh_name_servers(state, &before, None);
    }
    // From the fourteenth rules a node that leaves holds no address: the
    // hosts' records are made again without it, and another node's
    // configuration may name it.
    if fourteenth {
        let rows: Vec<proto::Range> = state
            .table::<Ranges>()
            .by_in_order::<RangeByHolder>(&change.node..=&change.node)
            .map(|range| {
                let mut range = range.clone();
                range.held.retain(|held| held.by != change.node);
                range
            })
            .collect();
        if !rows.is_empty() {
            let freed: BTreeSet<String> = state
                .table::<Ranges>()
                .by_in_order::<RangeByHolder>(&change.node..=&change.node)
                .flat_map(|range| range.held.iter())
                .filter(|held| held.by == change.node)
                .map(|held| held.address.clone())
                .collect();
            for row in rows {
                let Ok(_) = state.put::<Ranges>(row);
            }
            public::refresh_hosts(state);
            public::gateways_held_again(state, &freed);
        }
    }
    Ok(Answer::of(&proto::Left { left: change.node }))
}

fn health(state: &mut State, change: proto::FoundHealth) -> Applied {
    member_at(state, &change.node)?;
    let health = match change.found() {
        proto::Found::Alive => proto::Health::Alive,
        proto::Found::Dead => proto::Health::Dead,
    };
    in_place(state, &change.node, |member| member.set_health(health));
    // From the fourteenth rules a draining worker found dead is drained once
    // no machine is on it, whatever disks it holds: the death may be what it
    // waited for.
    if crate::rules::fourteenth(state) {
        settle_drains(state);
    }
    Ok(Answer::of(member_at(state, &change.node)?))
}

fn settle_drains(state: &mut State) {
    let draining = proto::Membership::Draining;
    if state
        .table::<Members>()
        .count::<crate::state::MemberByMembership>(&draining)
        == 0
    {
        return;
    }
    let machines = state.table::<Machines>();
    let fourteenth = crate::rules::fourteenth(state);
    let drained: Vec<String> = state
        .table::<Members>()
        .on::<crate::state::MemberByMembership>(&draining)
        .filter(|member| {
            let Some(name) = member_name(member) else {
                return false;
            };
            let name = String::from(name);
            machines.count::<MachineOn>(&name) == 0
                && (!fourteenth
                    || member.health() == proto::Health::Dead
                    || lets_nothing_go(state, &name))
        })
        .filter_map(member_name)
        .map(String::from)
        .collect();
    for node in drained {
        in_place(state, &node, |member| {
            member.set_membership(proto::Membership::Drained);
        });
    }
}

/// From the fourteenth rules, what the drain of `worker`, a member that is
/// draining, still waits for: [`held_back`]. None for any other member, and
/// below the fourteenth rules.
pub fn holding(state: &State, worker: &str) -> Option<proto::Holding> {
    let member = state.table::<Members>().get(&String::from(worker))?;
    if !crate::rules::fourteenth(state)
        || !crate::state::is_worker(member)
        || member.membership() != proto::Membership::Draining
    {
        return None;
    }
    Some(held_back(state, worker))
}

/// What `worker` has still to let go: the disks it holds, but one it said
/// lost, which it can never let go and which does not hold its drain; and
/// the machines that moved from it and are still on their way (until such
/// a machine runs where it went, its move may be undone back to it). Each in
/// id order. What a draining worker says it holds, and what its drain waits
/// for: the one reckoning of both.
fn held_back(state: &State, worker: &str) -> proto::Holding {
    let worker = String::from(worker);
    let mut disks: Vec<String> = state
        .table::<Volumes>()
        .on::<VolumeByHolder>(&worker)
        .filter(|volume| volume.lost.as_ref() != Some(&worker))
        .map(|volume| volume.name.clone())
        .collect();
    disks.sort();
    let mut arriving: Vec<String> = state
        .table::<Machines>()
        .in_order()
        .filter(|machine| {
            machine
                .arriving
                .as_ref()
                .is_some_and(|arriving| arriving.from == worker)
        })
        .map(|machine| machine.id.clone())
        .collect();
    arriving.sort();
    proto::Holding { disks, arriving }
}

/// From the fourteenth rules, whether `worker` has nothing left to let go:
/// what it holds back ([`held_back`]) is empty.
fn lets_nothing_go(state: &State, worker: &str) -> bool {
    let held = held_back(state, worker);
    held.disks.is_empty() && held.arriving.is_empty()
}

/// Every node that answers DNS, in blob order: what refreshing the name
/// servers takes out before it writes them again.
fn listeners(state: &State) -> Vec<proto::Listener> {
    state.table::<Listeners>().in_order().cloned().collect()
}

/// Takes every region of `machine` out, as a retain of the list did: every
/// row under the machine's keys, whatever their ordinals.
pub(crate) fn forget_regions(state: &mut State, machine: &str) {
    state.delete_range::<Regions>((machine.to_owned(), 0)..=(machine.to_owned(), u64::MAX));
}

fn fresh_id(state: &State, id: &str) -> Result<(), Refusal> {
    given(id, "a new id")?;
    let taken = state.table::<Networks>().get(&String::from(id)).is_some()
        || state.table::<Credentials>().get(&id.to_owned()).is_some()
        || state.table::<Disks>().get(&String::from(id)).is_some()
        || machine_of(state, id).is_some()
        || state.table::<Points>().get(&String::from(id)).is_some()
        || state.table::<Stores>().get(&id.to_owned()).is_some()
        || state.table::<Keys>().get(&id.to_owned()).is_some();
    if taken {
        return Err(malformed("a new id that nothing has"));
    }
    Ok(())
}

fn create_network(state: &mut State, change: proto::CreateNetwork) -> Applied {
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    fresh_id(state, &change.id)?;
    let extern_ = change.extern_.filter(|_| crate::rules::seventh(state));
    let scope = match fabric::connecting(extern_.as_ref())? {
        None => fabric::Scope::Cluster,
        Some(evpn) => {
            if change.range.is_none() {
                return Err(model::NoRangeGiven {}.into());
            }
            fabric::Scope::Evpn(evpn.vni)
        }
    };
    if let Some(range) = &change.range {
        range_free(state, range, scope)?;
        if scope != fabric::Scope::Cluster {
            let own = change
                .own
                .as_deref()
                .ok_or_else(|| malformed("the addresses the cluster gives its own machines"))?;
            in_own_addresses(range, own)?;
        }
    }
    let mut network = proto::KeptNetwork {
        id: change.id,
        made: change.made,
        range: change.range,
        extern_,
        ..Default::default()
    };
    described(&mut network, by);
    let answer = crate::state::answered(&network);
    let Ok(_) = state.put::<Networks>(network);
    Ok(Answer::of(&answer))
}

/// A connected network's range shares no address with `own`, the addresses
/// the cluster gives its own machines, as the change carries them.
fn in_own_addresses(range: &str, own: &str) -> Result<(), Refusal> {
    let block =
        block_of(range).ok_or_else(|| malformed("an IPv4 block for the network's range"))?;
    let addresses = block_of(own)
        .ok_or_else(|| malformed("the addresses the cluster gives its own machines"))?;
    if block.0 < addresses.0.saturating_add(addresses.1)
        && addresses.0 < block.0.saturating_add(block.1)
    {
        return Err(model::InOwnAddresses {
            range: String::from(range),
            addresses: String::from(own),
        }
        .into());
    }
    Ok(())
}

fn devices(shape: Option<&model::Shape>) -> impl Iterator<Item = &model::device::Kind> {
    shape
        .into_iter()
        .flat_map(|shape| shape.devices.iter())
        .filter_map(|device| device.kind.as_ref())
}

fn blocks(shape: Option<&model::Shape>) -> impl Iterator<Item = &model::BlockDevice> {
    devices(shape).filter_map(|kind| match kind {
        model::device::Kind::Block(block) => Some(block),
        model::device::Kind::Net(_) => None,
    })
}

fn nets(shape: Option<&model::Shape>) -> impl Iterator<Item = &model::NetDevice> {
    devices(shape).filter_map(|kind| match kind {
        model::device::Kind::Net(net) => Some(net),
        model::device::Kind::Block(_) => None,
    })
}

fn device_name(kind: &model::device::Kind) -> &str {
    match kind {
        model::device::Kind::Block(block) => &block.name,
        model::device::Kind::Net(net) => &net.name,
    }
}

fn remove_network(state: &mut State, change: proto::RemoveNetwork) -> Applied {
    network_of(state, &change.network)?;
    if state
        .table::<Machines>()
        .count::<crate::state::MachineNetwork>(&change.network)
        > 0
    {
        return Err(model::NetworkInUse {
            network: change.network,
        }
        .into());
    }
    state.delete::<Networks>(&change.network);
    Ok(removed(change.network))
}

fn disk_layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Disk(String::from(name))),
    }
}

fn memory_layer(name: &str) -> proto::StoredLayerName {
    proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::Memory(String::from(name))),
    }
}

fn point_state(layer: &proto::StoredLayerName) -> Option<&str> {
    match layer.name.as_ref()? {
        proto::stored_layer_name::Name::State(point) => Some(point),
        proto::stored_layer_name::Name::Disk(_) | proto::stored_layer_name::Name::Memory(_) => None,
    }
}

/// Finds the stored layer `layer`, or makes it last, and changes it with
/// `change`, keeping its place. A layer the state has is changed only where
/// `unchanged` says the change would alter it, so a layer as it should be
/// is read and not copied.
fn stored(
    state: &mut State,
    layer: proto::StoredLayerName,
    unchanged: impl FnOnce(&proto::StoredLayer) -> bool,
    change: impl FnOnce(&mut proto::StoredLayer),
) {
    let key = LayerKey::named(&layer);
    if let Some(known) = state.table::<Layers>().get(&key) {
        if !unchanged(known) {
            state.update::<Layers, _>(&key, change);
        }
        return;
    }
    let mut made = proto::StoredLayer {
        layer: Some(layer),
        whole: false,
        here: Vec::new(),
    };
    change(&mut made);
    let Ok(_) = state.put::<Layers>(made);
}

/// Makes the stored layer `layer` last if the state has it not.
fn known_layer(state: &mut State, layer: proto::StoredLayerName) {
    stored(state, layer, |_| true, |_| {});
}

/// The stored layer `layer`, made last if the state has it not, whole.
fn stored_whole(state: &mut State, layer: proto::StoredLayerName) {
    stored(
        state,
        layer,
        |known| known.whole,
        |known| known.whole = true,
    );
}

/// The stored layer `layer`, if the state has it.
fn stored_layer<'a>(
    state: &'a State,
    layer: &proto::StoredLayerName,
) -> Option<&'a proto::StoredLayer> {
    state.table::<Layers>().get(&LayerKey::named(layer))
}

/// Whether the stored layer `layer` is whole.
fn whole_layer(state: &State, layer: &proto::StoredLayerName) -> bool {
    stored_layer(state, layer).is_some_and(|known| known.whole)
}

/// The volume of disk `name`.
fn volume<'a>(state: &'a State, name: &str) -> Option<&'a proto::Volume> {
    state.table::<Volumes>().get(&String::from(name))
}

/// `state` with `volumes` and `layers` put, each in its order, for the
/// tests.
#[cfg(test)]
pub(crate) fn state_of(
    mut state: State,
    volumes: Vec<proto::Volume>,
    layers: Vec<proto::StoredLayer>,
) -> State {
    for volume in volumes {
        let Ok(_) = state.put::<Volumes>(volume);
    }
    for layer in layers {
        let Ok(_) = state.put::<Layers>(layer);
    }
    drop(state.take_touched());
    state
}

/// Changes the volume of disk `name` with `change` at its place, for the
/// tests: the volume is there.
#[cfg(test)]
pub(crate) fn edit_volume(state: &mut State, name: &str, change: impl FnOnce(&mut proto::Volume)) {
    let Some(Ok(())) = state.update::<Volumes, _>(&String::from(name), change) else {
        panic!("the volume {name}");
    };
}

/// Every volume, in the order the state lists them, for the tests.
#[cfg(test)]
pub(crate) fn listed_volumes(state: &State) -> Vec<&proto::Volume> {
    state.table::<Volumes>().in_order().collect()
}

/// Every stored layer, in the order the state lists them, for the tests.
#[cfg(test)]
pub(crate) fn listed_layers(state: &State) -> Vec<&proto::StoredLayer> {
    state.table::<Layers>().in_order().collect()
}

/// The volumes whose chain has the disk layer `layer`, by name: no order.
fn volumes_with<'a>(state: &'a State, layer: &str) -> impl Iterator<Item = &'a proto::Volume> {
    state
        .table::<Volumes>()
        .by::<VolumeByLayer>(String::from(layer)..=String::from(layer))
}

fn chain_layer(name: &str, is: Is) -> proto::ChainLayer {
    proto::ChainLayer {
        layer: String::from(name),
        is: is as i32,
    }
}

fn new_disk(
    state: &mut State,
    disk: model::Disk,
    by: model::Described,
    chain: Vec<proto::ChainLayer>,
) -> Answer {
    let mut disk = disk;
    described(&mut disk, by);
    for layer in &chain {
        known_layer(state, disk_layer(&layer.layer));
    }
    let Ok(_) = state.put::<Volumes>(proto::Volume {
        name: disk.id.clone(),
        size: disk.size,
        chain,
        open: None,
        held: None,
        left: None,
        captures: Vec::new(),
        lost: None,
    });
    let answer = Answer::of(&disk);
    put_disk(state, disk);
    answer
}

fn create_disk(state: &mut State, change: proto::CreateDisk) -> Applied {
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    fresh_id(state, &change.id)?;
    given(&change.base, "the disk's base layer")?;
    given(&change.live, "the disk's live layer")?;
    let disk = model::Disk {
        id: change.id,
        size: change.size,
        made: change.made,
        ..Default::default()
    };
    let Ok(_) = state.put::<crate::state::Makings>(proto::Making {
        disk: disk.id.clone(),
        from: Some(proto::making::From::Empty(change.size)),
        credentials: None,
        digest: String::new(),
        architecture: None,
    });
    Ok(new_disk(
        state,
        disk,
        by,
        vec![
            chain_layer(&change.base, Is::Frozen),
            chain_layer(&change.live, Is::Live),
        ],
    ))
}

fn disk_from_image(state: &mut State, change: proto::DiskFromImage) -> Applied {
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    fresh_id(state, &change.id)?;
    given(&change.live, "the disk's live layer")?;
    if let Some(proto::image_credentials::Password::Secret(secret)) = change
        .credentials
        .as_ref()
        .and_then(|credentials| credentials.password.as_ref())
    {
        secret_exists(state, secret)?;
    }
    let credentials = match change.credential.as_str() {
        "" => change.credentials,
        _ if change.credentials.is_some() => {
            return Err(malformed(
                "a credential or a user name and a password, not both",
            ));
        }
        credential => Some(registries::signs_in(state, credential, &change.image)?),
    };
    let architecture = crate::rules::eighth(state).then(|| {
        change
            .architecture
            .unwrap_or(architecture::not_said() as i32)
    });
    let Ok(_) = state.put::<crate::state::Makings>(proto::Making {
        disk: change.id.clone(),
        from: Some(proto::making::From::Image(change.image)),
        credentials,
        digest: String::new(),
        architecture,
    });
    let disk = model::Disk {
        id: change.id,
        made: change.made,
        architecture,
        ..Default::default()
    };
    Ok(new_disk(
        state,
        disk,
        by,
        vec![chain_layer(&change.live, Is::Live)],
    ))
}

fn disk_from_url(state: &mut State, change: proto::DiskFromUrl) -> Applied {
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    fresh_id(state, &change.id)?;
    given(&change.base, "the disk's base layer")?;
    given(&change.live, "the disk's live layer")?;
    let Ok(_) = state.put::<crate::state::Makings>(proto::Making {
        disk: change.id.clone(),
        from: Some(proto::making::From::Url(change.url)),
        credentials: None,
        digest: String::new(),
        architecture: None,
    });
    let disk = model::Disk {
        id: change.id,
        made: change.made,
        ..Default::default()
    };
    Ok(new_disk(
        state,
        disk,
        by,
        vec![
            chain_layer(&change.base, Is::Frozen),
            chain_layer(&change.live, Is::Live),
        ],
    ))
}

fn freeze(volume: &mut proto::Volume, live: &str) {
    match volume.chain.last_mut() {
        Some(top) if top.is() == Is::Live && top.layer == live => {}
        Some(top) if top.is() == Is::Live => {
            top.set_is(Is::Frozen);
            volume.chain.push(chain_layer(live, Is::Live));
        }
        _ => {}
    }
}

/// Whether a worker has the volume, or may still write to it: one has it
/// open, or still holds it after its machine stopped or it was unplugged,
/// until it says it let it go, with writes that may not be in the pool yet.
fn written_by_a_worker(volume: &proto::Volume) -> bool {
    volume.open.is_some() || volume.held.is_some()
}

/// A disk a worker still holds without having it open, its machine stopped
/// or hibernated or the disk unplugged, whose live layer has nothing in the
/// pool yet, is not frozen for a copy or a capture until that worker lets it
/// go: the layer may still get writes only that worker has, and nothing
/// would ever make it whole if it got none. Once let go, its live layer is
/// renamed; a disk open on a worker, or held with segments under its live
/// layer, is frozen as it is.
fn let_go(state: &State, disk: &str) -> Result<(), Refusal> {
    let Some(volume) = volume(state, disk) else {
        return Ok(());
    };
    let empty_top = volume
        .chain
        .last()
        .filter(|top| top.is() == Is::Live)
        .is_some_and(|top| !pool::has_segments(state, &disk_layer(&top.layer)));
    match &volume.held {
        Some(holder) if volume.open.is_none() && empty_top => Err(model::DiskNotLetGo {
            disk: String::from(disk),
            worker: holder.clone(),
        }
        .into()),
        _ => Ok(()),
    }
}

/// Whether `disk` holds a layer that was let go without being made whole:
/// some place of a layer of its chain is held by a worker that neither has
/// open nor holds any volume whose chain has that layer. A worker that writes
/// a layer holds its places until it seals them; one that let its volume go
/// as it was (a move agreed whose machine never ran where it went), or that
/// froze a layer and stopped before its whole was agreed, leaves them held,
/// and no other worker seals them. Marking such a disk for a copy or a point
/// would share a layer readable nowhere. A live layer is made whole by a
/// start and a stop; a frozen one only where its places are held.
pub fn not_whole(state: &State, disk: &str) -> Option<model::DiskNotWhole> {
    let volume = volume(state, disk)?;
    let mut broken = false;
    let mut finishers: BTreeSet<&str> = BTreeSet::new();
    for layer in &volume.chain {
        let name = disk_layer(&layer.layer);
        let writers: HashSet<&str> = volumes_with(state, &layer.layer)
            .flat_map(|other| [other.open.as_deref(), other.held.as_deref()])
            .flatten()
            .collect();
        let holders: BTreeSet<&str> = state
            .segments()
            .held_for(&name)
            .filter(|(_, held)| !writers.contains(held.by.as_str()))
            .map(|(_, held)| held.by.as_str())
            .collect();
        if holders.is_empty() {
            continue;
        }
        broken = true;
        if layer.is() == Is::Frozen {
            finishers.extend(holders);
        }
    }
    broken.then(|| model::DiskNotWhole {
        disk: String::from(disk),
        worker: match finishers.len() {
            1 => finishers.first().map(|worker| String::from(*worker)),
            _ => None,
        },
    })
}

/// Why `disk` is not given to a machine, nor removed: no machine has it,
/// yet a worker still holds it, open nowhere, for the machine it was taken
/// from (unplugged, or its machine removed) until that worker says it let
/// it go: that machine's guest may still have it. Asked again once the
/// worker has let it go, the same call goes through. A disk a machine still
/// has is left to the refusal of a disk in use. Control asks it before it
/// proposes a plug, a machine or a removal of a disk.
/// From the eleventh rules, the change itself refuses what control refuses
/// before proposing ([`held_for_another`]): a disk a worker still holds for
/// the machine it was taken from goes to no other machine and is not
/// removed. Below them the change takes it, as every build before did.
fn not_held_for_another(state: &State, disk: &str) -> Result<(), Refusal> {
    match held_for_another(state, disk).filter(|_| crate::rules::eleventh(state)) {
        Some(refusal) => Err(refusal.into()),
        None => Ok(()),
    }
}

pub fn held_for_another(state: &State, disk: &str) -> Option<model::DiskNotLetGo> {
    if using(state, disk).is_some() || lost::lost(state, disk).is_some() {
        return None;
    }
    let volume = volume(state, disk)?;
    let holder = volume.held.as_ref().filter(|_| volume.open.is_none())?;
    Some(model::DiskNotLetGo {
        disk: String::from(disk),
        worker: holder.clone(),
    })
}

/// Whether `disk` is still being let go, or is nobody's to mark yet: the
/// machine that has it is on its way between two workers (until it runs on
/// one of them the worker it came from may still take it back); it is being
/// stopped or hibernated and has not stopped or hibernated yet, or its disk
/// is still open on a worker while it is wanted stopped (its worker lets the
/// disk go first, whole or, for a machine that never ran there, unfrozen);
/// or a worker holds it, has it open no more, and has not yet made its live
/// layer whole (its let-go is under way). Asked again a moment later, the
/// same call goes through.
pub fn not_let_go(state: &State, disk: &str) -> Option<model::DiskNotLetGo> {
    let volume = volume(state, disk);
    let of_disk = || {
        let disk = String::from(disk);
        state
            .table::<Machines>()
            .by_in_order::<MachineDisk>(disk.clone()..=disk)
    };
    if let Some(machine) = of_disk().find(|machine| machine.arriving.is_some()) {
        return Some(model::DiskNotLetGo {
            disk: String::from(disk),
            worker: machine
                .arriving
                .as_ref()
                .map(|arriving| arriving.from.clone())
                .unwrap_or_default(),
        });
    }
    let open = volume.and_then(|volume| volume.open.clone());
    if let Some(machine) = of_disk().find(|machine| {
        let leaving = matches!(machine.wanted(), Phase::Stopped | Phase::Hibernated);
        let left = matches!(machine.phase(), Phase::Stopped | Phase::Hibernated);
        leaving && (!left || (machine.wanted() == Phase::Stopped && open.is_some()))
    }) {
        return Some(model::DiskNotLetGo {
            disk: String::from(disk),
            worker: open
                .clone()
                .or_else(|| machine.on.clone())
                .unwrap_or_default(),
        });
    }
    let volume = volume?;
    let holder = volume.held.as_deref().filter(|_| volume.open.is_none())?;
    let live = volume
        .chain
        .last()
        .filter(|top| top.is() == Is::Live)
        .map(|top| disk_layer(&top.layer))?;
    state
        .segments()
        .is_held(&live)
        .then(|| model::DiskNotLetGo {
            disk: String::from(disk),
            worker: String::from(holder),
        })
}

/// Why a copy of `disk` is refused for the cluster's state as `state` has
/// it: the disk is still being let go ([`not_let_go`]), or it holds a layer
/// let go without being made whole ([`not_whole`]). Control's API asks it
/// before it proposes a copy, and from the fourth rules on the copy's own
/// change asks it again of the state it lands on.
pub fn copy_refused(state: &State, disk: &str) -> Option<Refusal> {
    copy_refused_in_any_words(state, disk).map(|refusal| in_its_words(state, refusal))
}

fn copy_refused_in_any_words(state: &State, disk: &str) -> Option<Refusal> {
    in_doubt(state, [disk])
        .map(Refusal::from)
        .or_else(|| not_let_go(state, disk).map(Refusal::from))
        .or_else(|| {
            not_whole(state, disk).map(|not_whole| {
                using(state, disk)
                    .and_then(|machine| machine_of(state, &machine))
                    .and_then(|machine| between_phases(state, machine))
                    .unwrap_or_else(|| Refusal::from(not_whole))
            })
        })
}

/// From the tenth rules, the refusal of a machine between phases, starting
/// most of all, in place of a disk of it taken for one a move left not
/// whole: its worker holds places for the disk as soon as the guest writes,
/// before it says the machine runs and has the disk open, and those are no
/// sign of a move that did not finish. None below the tenth rules, whose
/// refusals keep their words, and for a machine settled in its phase.
fn between_phases(state: &State, machine: &proto::Placed) -> Option<Refusal> {
    let unsettled = machine.phase != machine.wanted || machine.moving.is_some();
    (crate::rules::tenth(state) && unsettled).then(|| on_its_way(machine))
}

/// Why a capture of `machine` is refused for the cluster's state as `state`
/// has it: the machine is on its way between two workers, a disk of it is
/// still being let go, or one holds a layer let go without being made whole;
/// none for a machine `state` does not have. Asked as [`copy_refused`] is.
pub fn capture_refused(state: &State, machine: &str) -> Option<Refusal> {
    capture_refused_in_any_words(state, machine).map(|refusal| in_its_words(state, refusal))
}

fn capture_refused_in_any_words(state: &State, machine: &str) -> Option<Refusal> {
    let machine = machine_of(state, machine)?;
    let disks: Vec<&str> = blocks(machine.shape.as_ref())
        .map(|block| block.disk.as_str())
        .collect();
    if crate::rules::doubt_held(state)
        && let Some(doubted) = in_doubt(state, disks.iter().copied())
    {
        return Some(doubted.into());
    }
    if let Some(arriving) = &machine.arriving {
        return Some(
            model::DiskNotLetGo {
                disk: disks
                    .first()
                    .map(|disk| String::from(*disk))
                    .unwrap_or_default(),
                worker: arriving.from.clone(),
            }
            .into(),
        );
    }
    disks
        .iter()
        .find_map(|disk| not_let_go(state, disk))
        .map(Refusal::from)
        .or_else(|| {
            disks
                .iter()
                .find_map(|disk| not_whole(state, disk))
                .map(|not_whole| {
                    between_phases(state, machine).unwrap_or_else(|| Refusal::from(not_whole))
                })
        })
}

/// The volumes of a disk, those whose chain has a layer, or every volume
/// when neither is given, as `state` has them: who has each open or still holds it, and each layer of its chain,
/// live or frozen, whole or not, and how many segments it has.
pub fn volumes_looked(
    state: &State,
    of: Option<&proto::volumes_request::Of>,
) -> Vec<proto::VolumeLook> {
    use proto::volumes_request::Of;
    let volumes = state.table::<Volumes>();
    let matched: Vec<&proto::Volume> = match of {
        Some(Of::Disk(disk)) => volumes.get(disk).into_iter().collect(),
        Some(Of::Layer(layer)) => volumes
            .by_in_order::<VolumeByLayer>(layer.clone()..=layer.clone())
            .collect(),
        None => volumes.in_order().collect(),
    };
    let named: HashSet<proto::StoredLayerName> = matched
        .iter()
        .flat_map(|volume| volume.chain.iter().map(|known| disk_layer(&known.layer)))
        .collect();
    let whole: HashSet<&proto::StoredLayerName> = named
        .iter()
        .filter(|layer| whole_layer(state, layer))
        .collect();
    let segments = places_of(state, &named);
    matched
        .into_iter()
        .map(|volume| proto::VolumeLook {
            name: volume.name.clone(),
            open: volume.open.clone(),
            held: volume.held.clone(),
            chain: volume
                .chain
                .iter()
                .map(|known| {
                    let name = disk_layer(&known.layer);
                    proto::LayerLook {
                        layer: known.layer.clone(),
                        live: known.is() == Is::Live,
                        whole: whole.contains(&name),
                        segments: segments.get(&name).copied().unwrap_or(0),
                    }
                })
                .collect(),
        })
        .collect()
}

/// How many of the pool's places name each of `layers`, held or sealed.
fn places_of<'a>(
    state: &'a State,
    layers: &HashSet<proto::StoredLayerName>,
) -> HashMap<&'a proto::StoredLayerName, u32> {
    state.segments().count_each(layers)
}

fn frozen_layers(state: &mut State, disk: &str, live: &str) -> Vec<proto::ChainLayer> {
    let Some(known) = volume(state, disk) else {
        return Vec::new();
    };
    let empty = !written_by_a_worker(known)
        && known
            .chain
            .last()
            .filter(|top| top.is() == Is::Live)
            .is_some_and(|top| !pool::has_segments(state, &disk_layer(&top.layer)));
    state.update::<Volumes, _>(&String::from(disk), |volume| {
        match volume.chain.last_mut() {
            Some(top) if empty => top.layer = String::from(live),
            _ => freeze(volume, live),
        }
    });
    let chain: Vec<_> = volume(state, disk)
        .into_iter()
        .flat_map(|volume| volume.chain.iter())
        .filter(|layer| layer.is() == Is::Frozen)
        .cloned()
        .collect();
    known_layer(state, disk_layer(live));
    chain
}

/// From the fourteenth rules a node that leaves says no more why a machine
/// waits: its words go from every machine arriving, and each shows the
/// other worker's, if it said any.
fn words_of_one_gone(state: &mut State, node: &str) {
    let rows: Vec<proto::WaitingSaid> = state
        .table::<crate::state::WaitingSaid>()
        .in_order()
        .filter(|said| said.words.iter().any(|words| words.by == node))
        .cloned()
        .collect();
    for mut said in rows {
        said.words.retain(|words| words.by != node);
        let shown = said.words.last().map(|words| words.why.clone());
        let machine = said.machine.clone();
        let Ok(_) = state.put::<crate::state::WaitingSaid>(said);
        let _ = change_machine(state, &machine, |machine| machine.waiting = shown);
    }
}

fn waiting(state: &mut State, report: proto::reported::Waiting, by: &str) -> Applied {
    let why = report.why.filter(|why| !why.is_empty());
    let arriving = crate::rules::fourteenth(state)
        .then(|| machine_at(state, &report.machine).ok())
        .flatten()
        .and_then(|machine| {
            Some((
                machine.arriving.as_ref()?.from.clone(),
                machine.waiting.clone(),
            ))
        });
    let Some((from, standing)) = arriving else {
        return change_machine(state, &report.machine, |machine| {
            machine.waiting = why;
            Ok(Answer::of(&*machine))
        })?;
    };
    // From the fourteenth rules, while the machine arrives, each of its two
    // workers says its own words: what one says no more takes out its own
    // words alone, and the words said last of those that stand are shown.
    // Words that stood before any was said since it began to arrive are the
    // worker's it came from, which had it then.
    let key = report.machine.clone();
    let mut said = state
        .table::<crate::state::WaitingSaid>()
        .get(&key)
        .cloned()
        .unwrap_or_else(|| proto::WaitingSaid {
            machine: key.clone(),
            words: standing
                .map(|why| proto::WaitingWords { by: from, why })
                .into_iter()
                .collect(),
        });
    said.words.retain(|words| words.by != by);
    if let Some(why) = &why {
        said.words.push(proto::WaitingWords {
            by: String::from(by),
            why: why.clone(),
        });
    }
    let shown = said.words.last().map(|words| words.why.clone());
    let Ok(_) = state.put::<crate::state::WaitingSaid>(said);
    change_machine(state, &report.machine, |machine| {
        machine.waiting = shown;
        Ok(Answer::of(&*machine))
    })?
}

#[cfg(test)]
mod waiting_tests;

#[cfg(test)]
mod waiting_bounded_tests;

#[cfg(test)]
mod where_tests;

fn disk_waiting(state: &mut State, report: proto::reported::DiskWaiting) -> Applied {
    changed_disk(state, &report.disk, |disk| {
        disk.waiting = report.why.filter(|why| !why.is_empty() && !disk.ready);
        Answer::of(&*disk)
    })
}

#[cfg(test)]
mod disk_waiting_tests;
#[cfg(test)]
mod disks_tests;

fn empty(state: &mut State, layer: &str) -> Applied {
    given(layer, "the empty layer")?;
    let name = disk_layer(layer);
    let mut named: Vec<&proto::Volume> = state
        .table::<Volumes>()
        .by_in_order::<VolumeByLayer>(String::from(layer)..=String::from(layer))
        .collect();
    named.sort_by(|one, other| one.name.cmp(&other.name));
    let mut frozen = false;
    for volume in named {
        if volume.open.is_some() {
            return Err(malformed("a layer that no open volume has"));
        }
        if volume.held.is_some() {
            return Err(malformed(
                "a layer that no worker still holds: its holder may push writes for it",
            ));
        }
        frozen |= volume
            .chain
            .iter()
            .any(|known| known.layer == layer && known.is() == Is::Frozen);
    }
    if !frozen || pool::has_segments(state, &name) {
        return Err(malformed("a frozen layer that nothing was ever written to"));
    }
    stored_whole(state, name);
    settle_points(state);
    noted()
}

fn built(state: &mut State, built: proto::Built) -> Applied {
    given(&built.node, "the node whose build is told")?;
    // From the fifteenth rules the build of a node that is no member is kept
    // only as a control node says it of itself: a member's build agreed
    // after it left is noted, and keeps no row of a control node.
    if crate::rules::fifteenth(state) && !built.of_itself && member_at(state, &built.node).is_err()
    {
        return Ok(Answer::of(&proto::Noted {}));
    }
    let size = built.size.filter(|_| crate::rules::sixth(state));
    match member_at(state, &built.node) {
        Ok(_) => {
            in_place(state, &built.node, |member| {
                if member.build.as_deref() != Some(built.build.as_str()) || built.applies.is_some()
                {
                    member.applies = built.applies;
                }
                member.build = Some(built.build);
                if let Some(size) = size {
                    member.cpus = Some(size.cpus);
                    member.memory_total = Some(size.memory_total);
                }
            });
        }
        Err(_) => {
            let changed = state
                .table::<ControlBuilds>()
                .get(&built.node)
                .map(|known| &known.build)
                != Some(&built.build);
            match built.applies {
                Some(applies) => {
                    let Ok(_) = state
                        .put::<ControlApplies>(ControlApplied::new(built.node.clone(), applies));
                }
                None if changed => {
                    state.delete::<ControlApplies>(&built.node);
                }
                None => {}
            }
            let said = state
                .table::<ControlBuilds>()
                .get(&built.node)
                .map(|known| (known.cpus, known.memory_total))
                .unwrap_or_default();
            let (cpus, memory_total) =
                size.map_or(said, |size| (Some(size.cpus), Some(size.memory_total)));
            let mut row = ControlBuild::new(built.node, built.build);
            row.cpus = cpus;
            row.memory_total = memory_total;
            let Ok(_) = state.put::<ControlBuilds>(row);
        }
    }
    Ok(Answer::of(&proto::Noted {}))
}

/// This build's refusal of a change of the sixth rules while the cluster
/// applies older ones: such a change is never proposed before then, so it
/// is refused and changes nothing. (A build of the fifth rules never comes
/// this far with one: it reads its bytes as no change it knows, and holds
/// the node, applying nothing more.)
fn unknown_below_sixth() -> Refusal {
    malformed("the change is empty")
}

/// The same for a change of the seventh rules while the cluster applies
/// older ones.
fn unknown_below_seventh() -> Refusal {
    malformed("the change is empty")
}

/// This build's refusal of a change of the eighth rules while the cluster
/// applies older ones, as for the seventh.
fn unknown_below_eighth() -> Refusal {
    malformed("the change is empty")
}

/// This build's refusal of a change of the ninth rules while the cluster
/// applies older ones, as for the eighth.
fn unknown_below_ninth() -> Refusal {
    malformed("the change is empty")
}

#[cfg(test)]
mod connected_below_tests;

/// The cluster is given its id: the first that is agreed is its id for
/// good, and one that comes after changes nothing. From the sixth rules.
fn identify(state: &mut State, identify: &proto::Identify) -> Applied {
    if !crate::rules::sixth(state) {
        return Err(unknown_below_sixth());
    }
    let id = <[u8; 16]>::try_from(identify.id.as_slice())
        .map_err(|_| malformed("a cluster id of 16 bytes"))?;
    if state.id().is_none() {
        state.set_id(id);
    }
    noted()
}

/// The cluster's license is the text given, in place of the one it had, or
/// none: kept as the text alone, never as anything worked out from it. From
/// the sixth rules.
fn set_license(state: &mut State, set: proto::SetLicense) -> Applied {
    if !crate::rules::sixth(state) {
        return Err(unknown_below_sixth());
    }
    state.set_license(set.text);
    noted()
}

/// The cluster's rules are raised: from this change on every node applies
/// changes by them. They are never lowered, and raising them to what is
/// agreed already changes nothing.
fn raise_rules(state: &mut State, raise: &proto::RaiseRules) -> Applied {
    let agreed = crate::rules_of(state);
    if raise.to <= agreed {
        return Err(malformed("rules newer than the agreed ones"));
    }
    let controls = Some(raise.controls.as_slice()).filter(|controls| !controls.is_empty());
    if !crate::rules::all_can_raising(state, raise.to, controls) {
        return Err(malformed(
            "rules every control node and every member can apply, as the state says",
        ));
    }
    let below_the_tenth = !crate::rules::tenth(state);
    let below_the_eleventh = !crate::rules::eleventh(state);
    let below_the_fourteenth = !crate::rules::fourteenth(state);
    let below_the_fifteenth = !crate::rules::fifteenth(state);
    crate::rules::fifth::raised_to(state, raise.to);
    if below_the_tenth && crate::rules::tenth(state) {
        holds_nothing::at_the_raise(state);
    }
    if below_the_eleventh && crate::rules::eleventh(state) {
        eleventh::at_the_raise(state, raise);
    }
    if below_the_fourteenth && crate::rules::fourteenth(state) {
        held_by_nodes_only(state);
    }
    if below_the_fifteenth
        && crate::rules::fifteenth(state)
        && let Some(controls) = controls
    {
        builds_left_behind_forgotten(state, controls);
    }
    noted()
}

/// The fifteenth raise's step: the build and the rules the record keeps of a
/// name that is neither a member nor one of `controls`, the control nodes
/// the raise's leader's configuration names, are forgotten: such a name is
/// no control node after it, and may join again. What such a node held is
/// held by none, as at the fourteenth raise.
fn builds_left_behind_forgotten(state: &mut State, controls: &[String]) {
    let left = crate::rules::left_behind(state, controls);
    if left.is_empty() {
        return;
    }
    for (node, _) in &left {
        state.delete::<ControlBuilds>(node);
        state.delete::<ControlApplies>(node);
    }
    held_by_nodes_only(state);
}

/// The fourteenth raise's step: at the raise, an address held by a node that
/// is no member is held by none (one that left before the raise, or one that
/// never joined); a known control node keeps what it holds. Such a node's
/// DNS listener goes too. The zones' name servers, the hosts' records and the
/// gateways on those addresses are made again, as a leave from the
/// fourteenth rules leaves them.
fn held_by_nodes_only(state: &mut State) {
    let known = |node: &String| {
        state.table::<Members>().get(node).is_some()
            || state.table::<ControlBuilds>().get(node).is_some()
    };
    let rows: Vec<proto::Range> = state
        .table::<Ranges>()
        .in_order()
        .filter(|range| range.held.iter().any(|held| !known(&held.by)))
        .map(|range| {
            let mut range = range.clone();
            range.held.retain(|held| known(&held.by));
            range
        })
        .collect();
    let silenced: Vec<String> = state
        .table::<Listeners>()
        .in_order()
        .map(|listener| listener.node.clone())
        .filter(|node| !known(node))
        .collect();
    if rows.is_empty() && silenced.is_empty() {
        return;
    }
    let freed: BTreeSet<String> = state
        .table::<Ranges>()
        .in_order()
        .flat_map(|range| range.held.iter())
        .filter(|held| !known(&held.by))
        .map(|held| held.address.clone())
        .collect();
    for row in rows {
        let Ok(_) = state.put::<Ranges>(row);
    }
    // Nor does it answer DNS: its listener goes, and the zones' name servers
    // are made again without it.
    let before = listeners(state);
    for node in &silenced {
        state.delete::<Listeners>(node);
    }
    public::refresh_name_servers(state, &before, None);
    public::refresh_hosts(state);
    public::gateways_held_again(state, &freed);
}

/// A machine the cluster moved, and which the worker it moved to has not run,
/// is on the worker it came from again: that worker has its disks again, as
/// it had them before the switch, and the places held for their live layers.
/// Only while the machine is arriving, whatever is wanted of it: one wanted
/// hibernated stays wanted so, and is hibernated there. A stop ended arriving.
/// Only under the second rules.
fn bring_back(state: &mut State, back: &proto::BringBack) -> Applied {
    let ninth = crate::rules::ninth(state);
    let times = times_called_off(state, &back.machine);
    let (to, from, disks, undone) = change_machine(state, &back.machine, |machine| {
        let to = match (machine.arriving.is_some(), machine.on.clone()) {
            (true, Some(to)) => to,
            (false, Some(on))
                if matches!(machine.wanted(), Phase::Running | Phase::Paused)
                    && matches!(machine.phase(), Phase::Running | Phase::Paused) =>
            {
                return Err(control_runs_there(&back.machine, &on));
            }
            _ => {
                return Err(proto::NotArriving {
                    machine: back.machine.clone(),
                }
                .into());
            }
        };
        if !names_the_arrival(back, machine, &to) {
            return Err(proto::NotArriving {
                machine: back.machine.clone(),
            }
            .into());
        }
        let Some(arriving) = machine.arriving.take() else {
            return Err(control_runs_there(&back.machine, &to));
        };
        let from = arriving.from;
        machine.on = Some(from.clone());
        machine.moving = None;
        let undone = (ninth && machine.called_off.is_none()).then(|| {
            format!("the move was undone: it was brought back to {from} before {to} ran it")
        });
        if let Some(why) = &undone {
            machine.called_off = Some(proto::LastCalledOff {
                doing: proto::Doing::Move.into(),
                why: why.clone(),
                at: None,
            });
        }
        let disks: HashSet<String> = blocks(machine.shape.as_ref())
            .map(|block| block.disk.clone())
            .collect();
        Ok((to, from, disks, undone))
    })??;
    // Made once the machine arrives no more, as the record has it then.
    let answer = Answer::of(machine_at(state, &back.machine)?);
    if let Some(why) = undone {
        let Ok(_) = state.put::<CallsOff>(CallOff::new(
            back.machine.clone(),
            proto::CalledOff {
                doing: proto::Doing::Move.into(),
                why,
                times,
                at: None,
            },
        ));
    }
    let mut live: HashSet<proto::StoredLayerName> = HashSet::new();
    for disk in &disks {
        state.update::<Volumes, _>(&String::from(disk), |volume| {
            volume.open = Some(from.clone());
            volume.held = Some(from.clone());
            volume.left = None;
            if let Some(top) = volume.chain.last().filter(|top| top.is() == Is::Live) {
                live.insert(disk_layer(&top.layer));
            }
        });
    }
    state.hand_over(&to, &from, &live);
    // From the fourteenth rules a worker a move is undone off has the
    // machine no more: a drain that waited for it ends.
    if crate::rules::fourteenth(state) {
        settle_drains(state);
    }
    Ok(answer)
}

/// Whether `back` names the arrival `machine` is on: the worker it comes
/// from and `to`, the one it arrives on.
fn names_the_arrival(back: &proto::BringBack, machine: &proto::Placed, to: &str) -> bool {
    machine
        .arriving
        .as_ref()
        .is_some_and(|arriving| arriving.from == back.from)
        && back.to == to
}

fn control_runs_there(machine: &str, on: &str) -> Refusal {
    proto::RunsThere {
        machine: String::from(machine),
        on: String::from(on),
    }
    .into()
}

/// What holds a member up, as it said, under the second rules: nothing is
/// placed on a member that is held up. Every build before them refused the
/// change, and the first rules still do.
fn node_held(state: &mut State, change: proto::NodeHeld) -> Applied {
    member_at(state, &change.node)?;
    let held = change.held.filter(|held| !held.is_empty());
    in_place(state, &change.node, |member| member.held = held);
    Ok(Answer::of(member_at(state, &change.node)?))
}

#[cfg(test)]
mod raise_tests;

#[cfg(test)]
mod second_tests;

#[cfg(test)]
mod key_tests;

#[cfg(test)]
mod built_tests;

#[cfg(test)]
mod left_behind_tests;

#[cfg(test)]
mod sixth_tests;

/// Whether `address` is held, in any range, by a node other than `node`:
/// from the fifth rules an address has one holder, the node that held it
/// first, and a hold of it by another node takes in nothing for it.
pub(crate) fn held_by_another(state: &State, address: &str, node: &str) -> bool {
    let address = String::from(address);
    state
        .table::<Ranges>()
        .on::<RangeByAddress>(&address)
        .flat_map(|range| range.held.iter())
        .any(|held| held.address == address && held.by != node)
}

/// The raise's step for the ranges: an address held by more than one node
/// keeps only its first holder, the one the walk of the ranges in the order
/// they stand found first below the fifth rules, so that from the raise
/// the ranges may stand in the order of their keys and no address names
/// another holder.
pub(crate) fn addresses_held_once(state: &mut State) {
    let mut first: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut rows: Vec<proto::Range> = Vec::new();
    for range in state.table::<Ranges>().in_order() {
        let mut row = range.clone();
        row.held.retain(|held| match first.get(&held.address) {
            Some(by) => *by == held.by,
            None => {
                first.insert(held.address.clone(), held.by.clone());
                true
            }
        });
        if row != *range {
            rows.push(row);
        }
    }
    for row in rows {
        let Ok(_) = state.put::<Ranges>(row);
    }
}

/// Whether `node` may hold addresses: from the fourteenth rules only a
/// member or a control node the cluster knows; a node that left holds none,
/// whatever it says.
pub(crate) fn may_hold(state: &State, node: &str) -> bool {
    let node = String::from(node);
    !crate::rules::fourteenth(state)
        || state.table::<Members>().get(&node).is_some()
        || state.table::<ControlBuilds>().get(&node).is_some()
}

fn hold_addresses(state: &mut State, hold: proto::HoldAddresses) -> Applied {
    given(&hold.node, "the node that holds the addresses")?;
    if !may_hold(state, &hold.node) {
        tracing::info!(
            node = hold.node,
            "a hold of a node that is no member changes nothing"
        );
        return noted();
    }
    let before = listeners(state);
    state.delete::<Listeners>(&hold.node);
    if let Some(dns) = hold.dns {
        let Ok(_) = state.put::<Listeners>(proto::Listener {
            node: hold.node.clone(),
            dns: Some(dns),
        });
    }
    public::refresh_name_servers(state, &before, None);
    // From the fourteenth rules a gateway names the node that holds its
    // address now: the addresses this hold may move, before and after it.
    let moved: BTreeSet<String> = match crate::rules::fourteenth(state) {
        true => state
            .table::<Ranges>()
            .by_in_order::<RangeByHolder>(&hold.node..=&hold.node)
            .flat_map(|range| range.held.iter())
            .filter(|held| held.by == hold.node)
            .map(|held| held.address.clone())
            .chain(hold.held.iter().map(|held| held.address.clone()))
            .collect(),
        false => BTreeSet::new(),
    };
    let mut rows: Vec<proto::Range> = state
        .table::<Ranges>()
        .by_in_order::<RangeByHolder>(&hold.node..=&hold.node)
        .map(|range| {
            let mut range = range.clone();
            range.held.retain(|held| held.by != hold.node);
            range
        })
        .collect();
    for held in hold.held {
        if held_by_another(state, &held.address, &hold.node) {
            continue;
        }
        let entry = proto::range::Held {
            address: held.address,
            by: hold.node.clone(),
        };
        let at = match rows.iter().position(|row| row.name == held.range) {
            Some(at) => at,
            None => {
                let row = match state.table::<Ranges>().get(&held.range) {
                    Some(row) => row.clone(),
                    None => proto::Range {
                        name: held.range.clone(),
                        ..Default::default()
                    },
                };
                rows.push(row);
                rows.len() - 1
            }
        };
        let row = &mut rows[at];
        row.r#use = held.r#use;
        row.blocks = held.blocks;
        row.only = held.only;
        row.held.push(entry);
    }
    for row in rows {
        if state.table::<Ranges>().get(&row.name) != Some(&row) {
            let Ok(_) = state.put::<Ranges>(row);
        }
    }
    public::refresh_hosts(state);
    public::gateways_held_again(state, &moved);
    noted()
}

#[cfg(test)]
mod ranges_tests;

fn never_ready(disk: &model::Disk) -> Result<(), Refusal> {
    match &disk.failed {
        Some(why) => Err(model::NeverReady {
            disk: disk.id.clone(),
            why: why.clone(),
        }
        .into()),
        None => Ok(()),
    }
}

/// Makes ready each disk still being made whose frozen layers are whole in
/// the pool: from the tenth rules every one of them, since a copy of a disk
/// in use holds what was written below its top frozen layer too; below
/// them only the top one. A point's disk waiting for the worker's word
/// holds nothing yet and waits.
fn settle_copies(state: &mut State) {
    let making = state.table::<crate::state::Makings>();
    let waiting: Vec<&model::Disk> = state
        .table::<Disks>()
        .settling()
        .filter(|disk| making.get(&disk.id).is_none())
        .filter(|disk| !waits_for_word(state, &disk.id))
        .collect();
    if waiting.is_empty() {
        return;
    }
    let tenth = crate::rules::tenth(state);
    let ready: Vec<String> = waiting
        .into_iter()
        .filter(|disk| {
            volume(state, &disk.id).is_some_and(|volume| {
                let mut frozen = volume
                    .chain
                    .iter()
                    .rev()
                    .filter(|layer| layer.is() == Is::Frozen)
                    .map(|layer| whole_layer(state, &disk_layer(&layer.layer)));
                match tenth {
                    true => frozen.all(|whole| whole),
                    false => frozen.next().is_none_or(|whole| whole),
                }
            })
        })
        .map(|disk| disk.id.clone())
        .collect();
    for id in ready {
        update_disk(state, &id, |disk| disk.ready = true);
    }
}

#[cfg(test)]
mod copy_tests;

fn copy_disk(state: &mut State, change: proto::CopyDisk) -> Applied {
    if let Some(refusal) = copy_refused(state, &change.disk) {
        return Err(refusal);
    }
    lost::refused(state, [change.disk.as_str()])?;
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    let source = disk_at(state, &change.disk)?.clone();
    never_ready(&source)?;
    if !source.ready {
        return Err(model::NotReady {
            what: Some(model::not_ready::What::Disk(source.id)),
        }
        .into());
    }
    fresh_id(state, &change.id)?;
    given(&change.live, "the copy's live layer")?;
    let_go(state, &source.id)?;
    if !source.frozen {
        given(&change.source_live, "the disk's new live layer")?;
    }
    let open = volume(state, &source.id).is_some_and(written_by_a_worker);
    let mut chain = frozen_layers(state, &source.id, &change.source_live);
    chain.push(chain_layer(&change.live, Is::Live));
    let disk = model::Disk {
        id: change.id,
        size: source.size,
        ready: !open,
        says: source.says.clone(),
        made: change.made,
        architecture: source.architecture,
        ..Default::default()
    };
    let by = inherited(by, &source.labels, &source.tags);
    Ok(new_disk(state, disk, by, chain))
}

fn grow_disk(state: &mut State, change: proto::GrowDisk) -> Applied {
    let disk = disk_at(state, &change.disk)?;
    if change.size < disk.size {
        return Err(model::NotSmaller { size: change.size }.into());
    }
    if disk.frozen {
        return Err(model::DiskFrozen { disk: change.disk }.into());
    }
    lost::refused(state, [change.disk.as_str()])?;
    let answer = changed_disk(state, &change.disk, |disk| {
        disk.size = change.size;
        Answer::of(&*disk)
    })?;
    state.update::<Volumes, _>(&String::from(&change.disk), |volume| {
        volume.size = change.size
    });
    Ok(answer)
}

fn using(state: &State, disk: &str) -> Option<String> {
    let disk = String::from(disk);
    state
        .table::<Machines>()
        .by_in_order::<MachineDisk>(disk.clone()..=disk)
        .next()
        .map(|machine| machine.id.clone())
}

fn remove_disk(state: &mut State, change: proto::RemoveDisk) -> Applied {
    disk_at(state, &change.disk)?;
    if let Some(machine) = using(state, &change.disk) {
        return Err(model::DiskInUse {
            disk: change.disk,
            machine,
        }
        .into());
    }
    not_held_for_another(state, &change.disk)?;
    if let Some(point) = state
        .in_taken_order::<Points>(
            state
                .table::<Points>()
                .by_in_order::<ByDisk>(change.disk.clone()..=change.disk.clone()),
        )
        .first()
    {
        return Err(model::DiskHeld {
            disk: change.disk,
            point: point.id.clone(),
        }
        .into());
    }
    for point in captures_waiting_on(state, &change.disk) {
        fail_point(state, &point, String::from(TAKEN_FROM_THE_MACHINE));
    }
    images::removed_disk(state, &change.disk);
    let release = match state
        .table::<crate::state::Makings>()
        .get(&change.disk)
        .is_some()
    {
        true => pool::Release::Sealed,
        false => pool::Release::unsaid(state),
    };
    let layers: Vec<proto::StoredLayerName> = volume(state, &change.disk)
        .map(|volume| {
            volume
                .chain
                .iter()
                .map(|layer| disk_layer(&layer.layer))
                .collect()
        })
        .unwrap_or_default();
    let holder = volume(state, &change.disk).and_then(|volume| volume.held.clone());
    state.delete::<Disks>(&change.disk);
    state.delete::<Volumes>(&change.disk);
    state.delete::<crate::state::Makings>(&change.disk);
    pool::release(state, &layers, release);
    // From the fourteenth rules a draining worker that held only this disk
    // is drained once it is gone.
    if crate::rules::fourteenth(state) && holder.is_some() {
        settle_drains(state);
    }
    Ok(removed(change.disk))
}

fn usable_disk(
    state: &State,
    id: &str,
    machine: &str,
    claimed: &mut HashSet<String>,
) -> Result<(), Refusal> {
    let disk = disk_at(state, id)?;
    never_ready(disk)?;
    if !disk.ready {
        return Err(model::NotReady {
            what: Some(model::not_ready::What::Disk(String::from(id))),
        }
        .into());
    }
    if disk.frozen {
        return Err(model::DiskFrozen {
            disk: String::from(id),
        }
        .into());
    }
    if let Some(user) = using(state, id) {
        return Err(model::DiskInUse {
            disk: String::from(id),
            machine: user,
        }
        .into());
    }
    if !claimed.insert(String::from(id)) {
        return Err(model::DiskInUse {
            disk: String::from(id),
            machine: String::from(machine),
        }
        .into());
    }
    Ok(())
}

#[cfg(test)]
mod address_tests;
#[cfg(test)]
mod range_tests;
#[cfg(test)]
mod secret_set_tests;
#[cfg(test)]
mod wake_for_host_tests;

/// An IPv4 block as its first address and its size.
fn block_of(block: &str) -> Option<(u32, u32)> {
    let (address, prefix) = block.split_once('/')?;
    let address: std::net::Ipv4Addr = address.parse().ok()?;
    let prefix: u32 = prefix.parse().ok()?;
    if !(1..=32).contains(&prefix) {
        return None;
    }
    let size = 1u32.checked_shl(32 - prefix).unwrap_or(0);
    let size = if prefix == 32 { 1 } else { size };
    Some((u32::from(address) & !(size - 1), size))
}

fn holds(block: (u32, u32), address: &str) -> bool {
    address.parse::<std::net::Ipv4Addr>().is_ok_and(|address| {
        (block.0..block.0.saturating_add(block.1)).contains(&u32::from(address))
    })
}

/// The ranges of the networks that have one.
fn ranges(state: &State, scope: fabric::Scope) -> Vec<(u32, u32)> {
    state
        .table::<Networks>()
        .in_order()
        .filter(|network| fabric::scope_of_row(network) == scope)
        .filter_map(|network| block_of(network.range.as_deref()?))
        .collect()
}

/// The addresses of the nets of `scope`, as they are written.
fn addresses_in(state: &State, scope: fabric::Scope) -> impl Iterator<Item = &str> {
    machines(state)
        .flat_map(|machine| nets(machine.shape.as_ref()))
        .filter(move |net| fabric::Scope::of_carried(net.scope) == scope)
        .filter_map(|net| net.address.as_deref())
}

/// A network may take `range`: it shares no address with another network's
/// range and holds no address a net already has.
fn range_free(state: &State, range: &str, scope: fabric::Scope) -> Result<(), Refusal> {
    let block =
        block_of(range).ok_or_else(|| malformed("an IPv4 block for the network's range"))?;
    let taken = |network: Option<String>, address: Option<String>| -> Refusal {
        model::RangeTaken {
            range: String::from(range),
            network,
            address,
        }
        .into()
    };
    let overlapping = state.table::<Networks>().in_order().filter(|network| {
        fabric::scope_of_row(network) == scope
            && network
                .range
                .as_deref()
                .and_then(block_of)
                .is_some_and(|other| {
                    block.0 < other.0.saturating_add(other.1)
                        && other.0 < block.0.saturating_add(block.1)
                })
    });
    let named = overlapping.min_by(|one, other| one.id.cmp(&other.id));
    if let Some(network) = named {
        return Err(taken(Some(network.id.clone()), None));
    }
    if let Some(address) = addresses_in(state, scope).find(|address| holds(block, address)) {
        return Err(taken(None, Some(String::from(address))));
    }
    Ok(())
}

/// The addresses of `addresses` that are IPv4 addresses, as numbers. An
/// address reads as a number only in the one form a number is written in, so
/// a number is in here exactly when its written form is among `addresses`.
fn numbered<'a>(addresses: impl Iterator<Item = &'a str>) -> HashSet<u32> {
    addresses
        .filter_map(|address| address.parse::<std::net::Ipv4Addr>().ok())
        .map(u32::from)
        .collect()
}

/// The addresses machines' nets have, and those `claimed` and `kept`, as
/// numbers.
/// The addresses of a change's nets so far, each within its scope.
type Claimed = HashSet<(fabric::Scope, String)>;

fn unavailable(
    state: &State,
    scope: fabric::Scope,
    claimed: &Claimed,
    kept: &[String],
) -> HashSet<u32> {
    numbered(
        addresses_in(state, scope)
            .chain(
                claimed
                    .iter()
                    .filter(|(of, _)| *of == scope)
                    .map(|(_, address)| address.as_str()),
            )
            .chain(kept.iter().map(String::as_str)),
    )
}

/// A free address of a network's own range: the first that no net has and
/// that is not claimed or kept.
fn free_in_range(
    state: &State,
    range: &str,
    scope: fabric::Scope,
    claimed: &Claimed,
    kept: &[String],
) -> Result<String, Refusal> {
    let (first, size) =
        block_of(range).ok_or_else(|| malformed("an IPv4 block for the network's range"))?;
    let unavailable = unavailable(state, scope, claimed, kept);
    (0..size)
        .map(|offset| first + offset)
        .find(|candidate| !unavailable.contains(candidate))
        .map(|chosen| std::net::Ipv4Addr::from(chosen).to_string())
        .ok_or_else(|| {
            proto::NoAddressFree {
                block: String::from(range),
            }
            .into()
        })
}

/// A free address of `block` for a net of a network without a range of its
/// own: the first past the block's first two that no net has, that is not
/// claimed or kept, and that no network's range holds.
fn free_address(
    state: &State,
    block: &str,
    claimed: &Claimed,
    kept: &[String],
) -> Result<String, Refusal> {
    let unreadable = || malformed("an IPv4 block of addresses for machines");
    let (address, prefix) = block.split_once('/').ok_or_else(unreadable)?;
    let address: std::net::Ipv4Addr = address.parse().map_err(|_| unreadable())?;
    let prefix: u32 = prefix.parse().map_err(|_| unreadable())?;
    if !(1..=30).contains(&prefix) {
        return Err(unreadable());
    }
    let size = 1u32 << (32 - prefix);
    let first = (u32::from(address) & !(size - 1)) + 2;
    let unavailable = unavailable(state, fabric::Scope::Cluster, claimed, kept);
    let ranges = ranges(state, fabric::Scope::Cluster);
    (0..size - 3)
        .map(|offset| first + offset)
        .find(|candidate| {
            !unavailable.contains(candidate)
                && !ranges
                    .iter()
                    .any(|range| (range.0..range.0.saturating_add(range.1)).contains(candidate))
        })
        .map(|chosen| std::net::Ipv4Addr::from(chosen).to_string())
        .ok_or_else(|| {
            proto::NoAddressFree {
                block: String::from(block),
            }
            .into()
        })
}

#[cfg(test)]
mod walks_tests;

fn usable_address(
    state: &State,
    scope: fabric::Scope,
    address: &str,
    claimed: &mut Claimed,
    kept: &[String],
) -> Result<(), Refusal> {
    given(address, "the net's address")?;
    let taken = kept.iter().any(|kept| kept == address)
        || state
            .table::<Machines>()
            .count::<MachineAddress>(&(scope.carried(), String::from(address)))
            > 0;
    if taken || !claimed.insert((scope, String::from(address))) {
        return Err(model::AddressTaken {
            address: String::from(address),
        }
        .into());
    }
    Ok(())
}

fn placed_device(
    state: &State,
    device: proto::NewDevice,
    machine: &str,
    disks: &mut HashSet<String>,
    addresses: &mut Claimed,
) -> Result<model::device::Kind, Refusal> {
    match device.kind {
        Some(proto::new_device::Kind::Block(block)) => {
            usable_disk(state, &block.disk, machine, disks)?;
            Ok(model::device::Kind::Block(block))
        }
        Some(proto::new_device::Kind::Net(net)) => {
            let network = network_of(state, &net.network)?;
            let scope = fabric::scope_of(state, network);
            let range = network.range.clone();
            let address = match (net.address.as_str(), range) {
                ("", Some(range)) => free_in_range(state, &range, scope, addresses, &net.kept)?,
                ("", None) => free_address(state, &net.pick_from, addresses, &net.kept)?,
                (given, Some(range)) => {
                    if !block_of(&range).is_some_and(|block| holds(block, given)) {
                        return Err(model::NotOfTheNetwork {
                            address: String::from(given),
                            range,
                        }
                        .into());
                    }
                    String::from(given)
                }
                (given, None) => {
                    if ranges(state, scope)
                        .iter()
                        .any(|range| holds(*range, given))
                    {
                        return Err(model::AddressTaken {
                            address: String::from(given),
                        }
                        .into());
                    }
                    String::from(given)
                }
            };
            usable_address(state, scope, &address, addresses, &net.kept)?;
            Ok(model::device::Kind::Net(model::NetDevice {
                name: net.name,
                network: net.network,
                address: Some(address),
                egress: Some(net.egress.unwrap_or(model::Egress {
                    egress: Some(model::egress::Egress::Everything(true)),
                })),
                names: net.names,
                scope: scope.carried(),
            }))
        }
        None => Err(malformed("the device's kind")),
    }
}

fn secret_exists(state: &State, secret: &model::SecretRef) -> Result<(), Refusal> {
    let store = store_at(state, &secret.store)?;
    if !store_of(store).secrets.contains(&secret.name) {
        return Err(model::NoSuchSecret {
            secret: Some(secret.clone()),
        }
        .into());
    }
    Ok(())
}

fn environment_refers(state: &State, environment: &model::Environment) -> Result<(), Refusal> {
    let mut keys: Vec<&String> = environment.env.keys().collect();
    keys.sort();
    for value in keys.into_iter().filter_map(|key| environment.env.get(key)) {
        if let Some(model::env_value::EnvValue::Secret(secret)) = &value.env_value {
            secret_exists(state, secret)?;
        }
    }
    for store in &environment.env_from {
        store_at(state, store)?;
    }
    for file in &environment.files {
        if let Some(secret) = &file.secret {
            secret_exists(state, secret)?;
        }
    }
    Ok(())
}

fn with_image(
    environment: model::Environment,
    says: Option<&model::ImageSays>,
) -> model::Environment {
    let mut env: HashMap<String, model::EnvValue> = says
        .map(|says| {
            says.env
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        model::EnvValue {
                            env_value: Some(model::env_value::EnvValue::Value(value.clone())),
                        },
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    env.extend(environment.env);
    model::Environment { env, ..environment }
}

const SIGNALS: [&str; 31] = [
    "HUP", "INT", "QUIT", "ILL", "TRAP", "ABRT", "IOT", "BUS", "FPE", "KILL", "USR1", "SEGV",
    "USR2", "PIPE", "ALRM", "TERM", "STKFLT", "CHLD", "CONT", "STOP", "TSTP", "TTIN", "TTOU",
    "URG", "XCPU", "XFSZ", "VTALRM", "PROF", "WINCH", "IO", "PWR",
];

pub fn a_signal(name: &str) -> bool {
    let real_time = |rest: &str, sign: char| {
        rest.is_empty()
            || rest.strip_prefix(sign).is_some_and(|n| {
                !n.starts_with('0') && n.parse::<u8>().is_ok_and(|n| (1..=30).contains(&n))
            })
    };
    SIGNALS.contains(&name)
        || name == "SYS"
        || name
            .strip_prefix("RTMIN")
            .is_some_and(|rest| real_time(rest, '+'))
        || name
            .strip_prefix("RTMAX")
            .is_some_and(|rest| real_time(rest, '-'))
}

#[cfg(test)]
mod signal_tests;

fn filled(
    inside: model::Inside,
    says: Option<&model::ImageSays>,
) -> Result<model::Inside, model::NothingToRun> {
    let mut run = inside.run.unwrap_or_default();
    if let Some(says) = says {
        if run.command.is_empty() {
            run.command.clone_from(&says.command);
        }
        if run.args.is_empty() {
            run.args.clone_from(&says.args);
        }
        if run.workdir.is_none() {
            run.workdir.clone_from(&says.workdir);
        }
        if run.user.is_none() {
            run.user.clone_from(&says.user);
        }
        if run.stop_signal.is_none() {
            run.stop_signal.clone_from(&says.stop_signal);
        }
    }
    if run.command.is_empty() && run.args.is_empty() {
        return Err(model::NothingToRun::default());
    }
    Ok(model::Inside {
        run: Some(run),
        environment: Some(with_image(inside.environment.unwrap_or_default(), says)),
        services: inside.services,
    })
}

#[cfg(test)]
mod filled_tests;

struct Started {
    kind: Kind,
    cpus: u32,
    memory: u64,
    most: Option<model::Most>,
    disk: String,
    inside: Option<model::Inside>,
    from: Option<model::Point>,
    /// From the eighth rules: the architecture an efi machine was said to
    /// be of, outright.
    architecture: Option<i32>,
    /// From the eighth rules: the interrupt controller an oci machine was
    /// said to have, outright.
    interrupt_controller: Option<i32>,
}

const STEP: u64 = 128 << 20;

fn stepped(memory: u64, most: u64) -> u64 {
    match most.checked_sub(memory) {
        Some(more) => memory + more / STEP * STEP,
        None => most,
    }
}

fn a_step(now: u64, asked: u64, most: u64) -> Result<(), Refusal> {
    let off = i128::from(asked) - i128::from(now);
    if off.rem_euclid(i128::from(STEP)) == 0 {
        return Ok(());
    }
    let below = i128::from(now) + off.div_euclid(i128::from(STEP)) * i128::from(STEP);
    let below = u64::try_from(below.max(0)).unwrap_or(0);
    let above = below.checked_add(STEP).filter(|above| *above <= most);
    Err(model::NotAStep { below, above }.into())
}

#[cfg(test)]
mod steps_tests;

fn started(state: &State, start: Option<model::Start>) -> Result<Started, Refusal> {
    let sized = |size: Option<model::Size>| {
        let size = size.unwrap_or_default();
        let mut most = size.most.map_or(
            model::Most {
                cpus: size.cpus,
                memory: size.memory,
            },
            |most| model::Most {
                cpus: most.cpus.unwrap_or(0),
                memory: most.memory.unwrap_or(0),
            },
        );
        most.memory = stepped(size.memory, most.memory);
        (size.cpus, size.memory, Some(most))
    };
    match start.and_then(|start| start.from) {
        Some(model::start::From::Oci(oci)) => {
            let (cpus, memory, most) = sized(oci.size);
            let says = disk_at(state, &oci.disk)?.says.as_ref();
            let inside = oci.inside.unwrap_or_default();
            if let Some(signal) = inside
                .run
                .as_ref()
                .and_then(|run| run.stop_signal.as_ref())
                .filter(|signal| !a_signal(signal))
            {
                return Err(model::NotASignal {
                    signal: signal.clone(),
                }
                .into());
            }
            if let Some(environment) = &inside.environment {
                environment_refers(state, environment)?;
            }
            let inside = filled(inside, says).map_err(|_| model::NothingToRun {
                disk: oci.disk.clone(),
            })?;
            Ok(Started {
                kind: Kind::Oci,
                cpus,
                memory,
                most,
                disk: oci.disk,
                inside: Some(inside),
                from: None,
                architecture: None,
                interrupt_controller: oci.interrupt_controller,
            })
        }
        Some(model::start::From::Efi(efi)) => {
            let (cpus, memory, most) = sized(efi.size);
            Ok(Started {
                kind: Kind::Efi,
                cpus,
                memory,
                most,
                disk: efi.disk,
                inside: None,
                from: None,
                architecture: efi.architecture,
                interrupt_controller: None,
            })
        }
        Some(model::start::From::Point(from)) => {
            let point = point_of(state, &from.point)?.clone();
            if let Some(why) = point.failed.clone() {
                return Err(model::PointFailed {
                    point: point.id,
                    why,
                }
                .into());
            }
            let shape = point.shape.clone().unwrap_or_default();
            let inside = point.inside.clone().or_else(|| {
                machine_of(state, &point.of).and_then(|machine| machine.inside.clone())
            });
            Ok(Started {
                kind: shape.kind(),
                cpus: shape.cpus,
                memory: shape.memory,
                most: shape.most,
                disk: from.disk,
                inside,
                from: Some(point),
                architecture: None,
                interrupt_controller: None,
            })
        }
        None => Err(malformed("what the machine starts from")),
    }
}

#[cfg(test)]
mod point_inside_tests;

#[cfg(test)]
mod doubt_held_tests;

#[cfg(test)]
mod point_secrets_tests;

/// Why a machine to be made from `point`, over the boot disk `boot` and the
/// blocks `blocks` (each by its name and its disk), is refused for its disks:
/// each block the point names is given only a disk of the same size as the
/// point's disk of that name, that holds what it holds and to which nothing
/// has been written since: a copy of it, or the very disk the point was
/// taken of. Any other disk is refused as not lining up with the point,
/// naming the block. A block the point does not name, a point there is
/// none of and one not ready are left to the change, which refuses them.
/// Control asks it before it proposes the machine.
pub fn point_disks_refused<'a>(
    state: &State,
    point: &str,
    boot: &'a str,
    blocks: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<Refusal> {
    let point = state.table::<Points>().get(&String::from(point))?;
    let given: HashMap<&str, &str> = std::iter::once((BOOT_BLOCK, boot)).chain(blocks).collect();
    point.disks.iter().find_map(|own| {
        let disk = given.get(own.name.as_str())?;
        (!holds_what_it_holds(state, &own.disk, disk)).then(|| {
            model::Mismatch {
                device: own.name.clone(),
            }
            .into()
        })
    })
}

/// Whether `disk` is of the same size as the point's disk `own`, holds what
/// it holds and has nothing written to it since: its frozen layers, but for
/// those that hold nothing, are `own`'s, no worker has it or may still write
/// to it, and its live layer holds nothing.
fn holds_what_it_holds(state: &State, own: &str, disk: &str) -> bool {
    let disks = state.table::<Disks>();
    let (Some(of_point), Some(given)) = (
        disks.get(&String::from(own)),
        disks.get(&String::from(disk)),
    ) else {
        return false;
    };
    if of_point.size != given.size {
        return false;
    }
    let holding = |volume: &proto::Volume| -> Vec<String> {
        volume
            .chain
            .iter()
            .filter(|layer| layer.is() == Is::Frozen)
            .filter(|layer| pool::has_segments(state, &disk_layer(&layer.layer)))
            .map(|layer| layer.layer.clone())
            .collect()
    };
    let (Some(of_point), Some(given)) = (volume(state, own), volume(state, disk)) else {
        return false;
    };
    let unwritten = !written_by_a_worker(given)
        && given
            .chain
            .last()
            .filter(|top| top.is() == Is::Live)
            .is_none_or(|top| !pool::has_segments(state, &disk_layer(&top.layer)));
    unwritten && holding(given) == holding(of_point)
}

fn lines_up(point: &model::Point, ours: &[model::device::Kind]) -> Result<(), Refusal> {
    let theirs: Vec<&model::device::Kind> = devices(point.shape.as_ref())
        .filter(|kind| device_name(kind) != BOOT_BLOCK)
        .collect();
    let same_kind = |a: &model::device::Kind, b: &model::device::Kind| {
        matches!(
            (a, b),
            (model::device::Kind::Block(_), model::device::Kind::Block(_))
                | (model::device::Kind::Net(_), model::device::Kind::Net(_))
        )
    };
    let mismatch = |name: &str| -> Refusal {
        model::Mismatch {
            device: String::from(name),
        }
        .into()
    };
    for their in &theirs {
        let name = device_name(their);
        if !ours
            .iter()
            .any(|our| device_name(our) == name && same_kind(our, their))
        {
            return Err(mismatch(name));
        }
    }
    for our in ours {
        let name = device_name(our);
        if !theirs.iter().any(|their| device_name(their) == name) {
            return Err(mismatch(name));
        }
    }
    Ok(())
}

#[cfg(test)]
mod placement_tests;

#[cfg(test)]
mod placement_point_tests;

#[cfg(test)]
mod fifth_tests;

/// From the eleventh rules: a net of a machine made from `point` that leaves
/// its egress out lets out what the point's net of the same name let out when
/// the point was taken (every net of such a machine is one of the point's:
/// [`lines_up`]); one whose net said none is left as it was given, everything.
/// Below them every net is as given.
fn egress_from_the_point(mut device: proto::NewDevice, point: &model::Point) -> proto::NewDevice {
    if let Some(proto::new_device::Kind::Net(net)) = &mut device.kind
        && net.egress.is_none()
    {
        net.egress = devices(point.shape.as_ref()).find_map(|kind| match kind {
            model::device::Kind::Net(theirs) if theirs.name == net.name => theirs.egress.clone(),
            _ => None,
        });
    }
    device
}

#[cfg(test)]
mod point_egress_tests;

fn create_machine(state: &mut State, change: proto::CreateMachine) -> Applied {
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    fresh_id(state, &change.id)?;
    let start = started(state, change.start)?;
    let mut names = HashSet::from([String::from(BOOT_BLOCK)]);
    for device in &change.devices {
        let name = match &device.kind {
            Some(proto::new_device::Kind::Block(block)) => &block.name,
            Some(proto::new_device::Kind::Net(net)) => &net.name,
            None => return Err(malformed("the device's kind")),
        };
        if !names.insert(name.clone()) {
            return Err(model::NameTwice { name: name.clone() }.into());
        }
    }
    not_held_for_another(state, &start.disk)?;
    if crate::rules::eleventh(state)
        && let Some(point) = &start.from
    {
        let blocks = change
            .devices
            .iter()
            .filter_map(|device| match &device.kind {
                Some(proto::new_device::Kind::Block(block)) => {
                    Some((block.name.as_str(), block.disk.as_str()))
                }
                _ => None,
            });
        if let Some(refusal) = point_disks_refused(state, &point.id, &start.disk, blocks) {
            return Err(refusal);
        }
        if let Some(refusal) = point_secrets_refused(state, &point.id) {
            return Err(refusal);
        }
    }
    for device in &change.devices {
        if let Some(proto::new_device::Kind::Block(block)) = &device.kind {
            not_held_for_another(state, &block.disk)?;
        }
    }
    lost::refused(
        state,
        std::iter::once(start.disk.as_str()).chain(change.devices.iter().filter_map(|device| {
            match &device.kind {
                Some(proto::new_device::Kind::Block(block)) => Some(block.disk.as_str()),
                _ => None,
            }
        })),
    )?;
    if crate::rules::doubt_held(state) {
        let blocks = change
            .devices
            .iter()
            .filter_map(|device| match &device.kind {
                Some(proto::new_device::Kind::Block(block)) => Some(block.disk.as_str()),
                _ => None,
            });
        if let Some(doubted) = in_doubt(state, std::iter::once(start.disk.as_str()).chain(blocks)) {
            return Err(doubted.into());
        }
        if let Some(point) = &start.from
            && let Some(doubted) = point_in_doubt(state, &point.id)
        {
            return Err(doubted.into());
        }
    }
    let mut disks = HashSet::new();
    let mut addresses = HashSet::new();
    usable_disk(state, &start.disk, &change.id, &mut disks)?;
    let given = match (crate::rules::eleventh(state), &start.from) {
        (true, Some(point)) => change
            .devices
            .into_iter()
            .map(|device| egress_from_the_point(device, point))
            .collect(),
        _ => change.devices,
    };
    let devices = given
        .into_iter()
        .map(|device| placed_device(state, device, &change.id, &mut disks, &mut addresses))
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(point) = &start.from {
        lines_up(point, &devices)?;
    }
    let needs = match crate::rules::eighth(state) {
        true => Some(architecture::with_controller(
            state,
            architecture::machine_needs(
                state.table::<Disks>().get(&start.disk),
                start.kind == Kind::Efi,
                start.architecture,
                start.from.as_ref().map(architecture::point_needs_of),
            )?,
            start.interrupt_controller,
            start.from.is_some(),
            start.cpus,
            start.most.map(|most| most.cpus),
        )?),
        false => None,
    };
    let need = place::Need {
        cpus: start.cpus,
        memory: start.memory,
        reach: place::Reach::of(&devices),
        needs,
        under: match &start.from {
            Some(point) => place::Under::Point(point.id.clone()),
            None => place::Under::Nothing,
        },
        memo: None,
    };
    let unready = start
        .from
        .as_ref()
        .filter(|point| !point.ready)
        .and_then(|point| {
            state
                .table::<PointsOn>()
                .get(&point.id)
                .map(|known| known.worker.clone())
                .or_else(|| machine_of(state, &point.of).and_then(|machine| machine.on.clone()))
        });
    let open = place::where_open(
        state,
        std::iter::once(start.disk.as_str()).chain(devices.iter().filter_map(
            |device| match device {
                model::device::Kind::Block(block) => Some(block.disk.as_str()),
                _ => None,
            },
        )),
    );
    let made_with: Vec<String> = std::iter::once(start.disk.clone())
        .chain(devices.iter().filter_map(|device| match device {
            model::device::Kind::Block(block) => Some(block.disk.clone()),
            _ => None,
        }))
        .collect();
    let from = place::MadeFrom {
        point: start.from.as_ref().map(|point| point.id.as_str()),
        disks: &made_with,
    };
    let on = match unready {
        Some(theirs) if change.on.is_empty() => place::on(state, &theirs, &need, None, from)?,
        _ => place::near(state, &change.on, &need, open, from)?,
    };
    let boot = model::device::Kind::Block(model::BlockDevice {
        name: String::from(BOOT_BLOCK),
        disk: start.disk,
        mount_at: None,
    });
    let shape = model::Shape {
        cpus: start.cpus,
        memory: start.memory,
        most: start.most,
        kind: start.kind as i32,
        devices: std::iter::once(boot)
            .chain(devices)
            .map(|kind| model::Device { kind: Some(kind) })
            .collect(),
    };
    let by = match &start.from {
        Some(point) => inherited(by, &point.labels, &point.tags),
        None => by,
    };
    let mut machine = proto::Placed {
        id: change.id,
        shape: Some(shape),
        inside: start.inside,
        on: Some(on),
        phase: Phase::Stopped as i32,
        wanted: Phase::Running as i32,
        made: change.made,
        from: start.from.as_ref().map(|point| carrier(state, &point.id)),
        needs,
        ..Default::default()
    };
    described(&mut machine, by);
    let Ok(_) = state.put::<Machines>(machine.clone());
    Ok(Answer::of(&machine))
}

fn wrong_phase(phase: Phase) -> Refusal {
    model::WrongPhase {
        phase: phase as i32,
        toward: None,
    }
    .into()
}

fn on_its_way(machine: &proto::Placed) -> Refusal {
    model::WrongPhase {
        phase: machine.phase,
        toward: Some(machine.wanted),
    }
    .into()
}

fn remove_machine(state: &mut State, change: proto::RemoveMachine) -> Applied {
    let machine = machine_at(state, &change.machine)?;
    if !worker_gone(state, machine.on.as_deref()) {
        settled(state, &change.machine)?;
    }
    let machine = machine_at(state, &change.machine)?;
    if !matches!(machine.wanted(), Phase::Stopped | Phase::Hibernated) {
        return Err(wrong_phase(machine.wanted()));
    }
    let removed_machine = state
        .delete::<Machines>(&change.machine)
        .ok_or_else(|| no_such_machine(&change.machine))?;
    state.delete::<crate::state::WaitingSaid>(&change.machine);
    let disks: HashSet<String> = blocks(removed_machine.shape.as_ref())
        .map(|block| block.disk.clone())
        .collect();
    for disk in &disks {
        if volume(state, disk).is_some_and(|volume| volume.open.is_some()) {
            state.update::<Volumes, _>(&String::from(disk), |volume| volume.open = None);
        }
    }
    forget_regions(state, &change.machine);
    drop_taken_of(state, &change.machine, |state, known| {
        carries(state, &known.point)
    });
    public::forget_machine(state, &change.machine);
    settle_drains(state);
    Ok(removed(change.machine))
}

#[cfg(test)]
mod remove_tests;

fn worker_gone(state: &State, on: Option<&str>) -> bool {
    let Some(on) = on else { return false };
    !state
        .table::<Members>()
        .get(&String::from(on))
        .is_some_and(|member| is_worker(member) && member.health() == proto::Health::Alive)
}

fn wanted(machine: &proto::Placed) -> Answer {
    Answer::of(&proto::Wanted {
        machine: machine.id.clone(),
        wanted: machine.wanted,
        gently: machine.gently,
    })
}

fn settle_unplaced(state: &mut State) {
    let stopping: Vec<String> = state
        .table::<Machines>()
        .by_in_order::<crate::state::MachineHibernatedToStop>(..)
        .map(|machine| machine.id.clone())
        .collect();
    for machine in stopping {
        let _ = stop_hibernated(state, machine);
    }
    let made = state.table::<Machines>().clone();
    let unsettled: Vec<String> = state
        .in_taken_order::<Machines>(made.by_in_order::<crate::state::MachineUnsettled>(..))
        .into_iter()
        .map(|machine| machine.id.clone())
        .collect();
    // One reckoning of what every pick reads, for the whole pass: right
    // while the pass places nothing, and reckoned again after it does.
    let memo = std::rc::Rc::new(place::Memo::default());
    let mut reckoned: std::collections::BTreeMap<
        (String, u32, u64, std::collections::BTreeSet<String>),
        Option<String>,
    > = std::collections::BTreeMap::new();
    for machine in unsettled.iter().filter_map(|id| made.get(id)) {
        let id = machine.id.as_str();
        let stuck = machine.on.is_none()
            || machine.phase() == Phase::Hibernated
            || !matches!(machine.wanted(), Phase::Running | Phase::Paused);
        if machine.moving.is_some() && stuck {
            let _ = change_machine(state, id, |machine| machine.moving = None);
            memo.placed();
            reckoned.clear();
        }
        if machine.on.is_some() || !matches!(machine.wanted(), Phase::Running | Phase::Paused) {
            continue;
        }
        let need = place::Need {
            memo: Some(std::rc::Rc::clone(&memo)),
            ..place::Need::of_machine(state, machine)
        };
        let disks = disks_of(machine);
        let named = state
            .table::<AskedOn>()
            .get(&String::from(id))
            .map(|asked| asked.worker.clone())
            .unwrap_or_default();
        let says = |state: &State, why: &str| {
            state
                .table::<Machines>()
                .get(&String::from(id))
                .is_some_and(|machine| {
                    machine.on.is_none() && machine.waiting.as_deref() == Some(why)
                })
        };
        let from = machine.from.clone();
        let _ = match place::to_start(state, &named, &need, &disks, from.as_deref()) {
            Ok(place::Placing::Waits(why)) if says(state, &why) => Ok(()),
            Ok(placing) => {
                if matches!(placing, place::Placing::On(_)) {
                    state.delete::<AskedOn>(&String::from(id));
                    memo.placed();
                    // What a worker is given changed: what each is short
                    // of is reckoned again.
                    reckoned.clear();
                }
                change_machine(state, id, |machine| placed(machine, placing))
            }
            Err(_) => {
                // From the thirteenth rules the machine's waiting says which
                // workers are short and of what, from a refusal's reckoning,
                // once for each size, worker named and the layers under the
                // machine in this pass: machines with the same under them
                // share one.
                let short = match crate::rules::thirteenth(state) {
                    true => reckoned
                        .entry((
                            named.clone(),
                            need.cpus,
                            need.memory,
                            memo.layers_of(state, &need.under),
                        ))
                        .or_insert_with(|| {
                            place::short_of_whom(
                                state,
                                (!named.is_empty()).then_some(named.as_str()),
                                None,
                                need.cpus,
                                need.memory,
                                &need.under,
                            )
                        })
                        .clone(),
                    false => None,
                };
                let room = match short {
                    Some(short) => short,
                    None if named.is_empty() => String::from("no worker has room for it"),
                    None => format!("{named} has no room for it"),
                };
                let fabric = place::only_the_fabric_why(state, &named, &need);
                let why = match fabric {
                    Some(fabric) => format!("{room}: {fabric}"),
                    None => room,
                };
                if says(state, &why) {
                    Ok(())
                } else {
                    change_machine(state, id, |machine| machine.waiting = Some(why))
                }
            }
        };
    }
}

fn settled(state: &State, id: &str) -> Result<(), Refusal> {
    let machine = machine_at(state, id)?;
    if machine.phase != machine.wanted || machine.moving.is_some() {
        return Err(on_its_way(machine));
    }
    Ok(())
}

/// A machine that rests in a phase nothing carries it from to the one it is
/// wanted in: no worker turns a stopped machine into a paused or hibernated
/// one, nor a hibernated one into a paused one.
pub fn stranded(machine: &proto::Placed) -> bool {
    machine.moving.is_none()
        && matches!(
            (machine.phase(), machine.wanted()),
            (Phase::Stopped, Phase::Paused | Phase::Hibernated)
                | (Phase::Hibernated, Phase::Paused)
        )
}

#[cfg(test)]
mod between_phases_tests;
#[cfg(test)]
mod change_cost_tests;

fn want(state: &mut State, id: &str, from: &[Phase], to: Phase) -> Applied {
    change_machine(state, id, |machine| {
        if !from.contains(&machine.wanted()) {
            return Err(wrong_phase(machine.wanted()));
        }
        machine.set_wanted(to);
        machine.gently = None;
        Ok(wanted(machine))
    })?
}

fn start(state: &mut State, change: proto::StartMachine) -> Applied {
    machine_at(state, &change.machine)?;
    settled(state, &change.machine)?;
    let machine = machine_at(state, &change.machine)?;
    if machine.wanted() != Phase::Stopped {
        return Err(wrong_phase(machine.wanted()));
    }
    if let Some(doubted) = in_doubt(state, disks_of(machine).iter().map(String::as_str)) {
        return Err(doubted.into());
    }
    lost::refused(state, disks_of(machine).iter().map(String::as_str))?;
    if crate::rules::eleventh(state)
        && let Some(refusal) = start_secrets_refused(state, &change.machine)
    {
        return Err(refusal);
    }
    let machine = machine_at(state, &change.machine)?;
    let need = place::Need::of_machine(state, machine);
    let placing = match (&machine.on, change.on.is_empty()) {
        (Some(on), true) => place::Placing::On(on.clone()),
        _ => place::to_start(
            state,
            &change.on,
            &need,
            &disks_of(machine),
            machine.from.as_deref(),
        )?,
    };
    asked(state, &change.machine, &change.on, &placing);
    let tenth = crate::rules::tenth(state);
    let answer = change_machine(state, &change.machine, |machine| {
        machine.arriving = None;
        if tenth {
            machine.ended = None;
        }
        machine.set_wanted(Phase::Running);
        machine.called_off = None;
        placed(machine, placing);
        wanted(machine)
    });
    // From the fifteenth rules the arrival it ends may have been the last
    // thing a draining worker waited for: it drains then.
    if answer.is_ok() && crate::rules::fifteenth(state) {
        settle_drains(state);
    }
    answer
}

fn asked(state: &mut State, machine: &str, on: &str, placing: &place::Placing) {
    match placing {
        place::Placing::Waits(_) if !on.is_empty() => {
            let Ok(_) = state.put::<AskedOn>(AskOn::new(String::from(machine), String::from(on)));
        }
        _ => {
            state.delete::<AskedOn>(&String::from(machine));
        }
    }
}

fn disks_of(machine: &proto::Placed) -> Vec<String> {
    blocks(machine.shape.as_ref())
        .map(|block| block.disk.clone())
        .collect()
}

fn placed(machine: &mut proto::Placed, placing: place::Placing) {
    match placing {
        place::Placing::On(on) => {
            machine.on = Some(on);
            machine.waiting = None;
        }
        place::Placing::Waits(why) => {
            machine.on = None;
            machine.waiting = Some(why);
        }
    }
}

fn dropped(state: &mut State, report: &proto::reported::Dropped) -> Applied {
    given(&report.node, "the worker that let the volumes go")?;
    let mut let_go = Vec::new();
    let eleventh = crate::rules::eleventh(state);
    let twelfth = crate::rules::twelfth(state);
    for name in &report.volumes {
        let held_by_it = volume(state, name).is_some_and(|volume| {
            volume.held.as_deref() == Some(report.node.as_str())
                && !(eleventh
                    && volume.open.as_deref() == Some(report.node.as_str())
                    && eleventh::in_use_on(state, name, &report.node))
                && !(twelfth && volume.lost.is_some())
        });
        if held_by_it {
            state.update::<Volumes, _>(&String::from(name), |volume| volume.held = None);
            let_go.push(name.as_str());
        }
    }
    record_never_written(state, &let_go);
    // From the fourteenth rules a draining worker is drained only once it
    // holds no disk: the one it let go may have been its last.
    if crate::rules::fourteenth(state) && !let_go.is_empty() {
        settle_drains(state);
    }
    noted()
}

/// From the fifth rules, each frozen layer of the volumes `let_go` that
/// nothing was ever written to, and that no volume standing on it still has
/// open or held, is recorded empty and whole, as a worker's report of it
/// empty would record it: the disk let go, nobody is left to say so.
fn record_never_written(state: &mut State, let_go: &[&str]) {
    let frozen: BTreeSet<String> = let_go
        .iter()
        .filter_map(|name| volume(state, name))
        .flat_map(|volume| volume.chain.iter())
        .filter(|known| known.is() == Is::Frozen)
        .map(|known| known.layer.clone())
        .collect();
    let mut recorded = false;
    for layer in frozen {
        let name = disk_layer(&layer);
        let unwritten = !whole_layer(state, &name)
            && !pool::has_segments(state, &name)
            && state
                .table::<Volumes>()
                .by::<VolumeByLayer>(layer.clone()..=layer.clone())
                .all(|volume| !written_by_a_worker(volume));
        if unwritten {
            stored_whole(state, name);
            recorded = true;
        }
    }
    if recorded {
        settle_points(state);
    }
}

#[cfg(test)]
mod machine_indexes_tests;
#[cfg(test)]
mod machines_tests;
#[cfg(test)]
mod no_room_tests;
#[cfg(test)]
mod settled_tests;

#[cfg(test)]
mod start_tests;

#[cfg(test)]
mod move_called_off_tests;
#[cfg(test)]
mod reported_many_tests;

#[cfg(test)]
mod point_carried_tests;

#[cfg(test)]
mod fourth_tests;

#[cfg(test)]
mod held_until_given_back_tests;
#[cfg(test)]
mod point_failed_tests;

#[cfg(test)]
mod phase_table_tests;

#[cfg(test)]
mod memory_given_back_tests;
#[cfg(test)]
mod reported_changed_tests;

#[cfg(test)]
mod held_tests;
#[cfg(test)]
mod not_whole_tests;

#[cfg(test)]
mod move_held_tests;

#[cfg(test)]
mod stop_tests;

#[cfg(test)]
mod frozen_from_holder_tests;
#[cfg(test)]
mod stuck_move_tests;

fn wake(state: &mut State, change: proto::WakeMachine) -> Applied {
    machine_at(state, &change.machine)?;
    settled(state, &change.machine)?;
    let machine = machine_at(state, &change.machine)?;
    if machine.wanted() != Phase::Hibernated {
        return Err(wrong_phase(machine.wanted()));
    }
    lost::refused(state, disks_of(machine).iter().map(String::as_str))?;
    let need = place::Need::of_machine(state, machine);
    let placing = place::to_start(
        state,
        &change.on,
        &need,
        &disks_of(machine),
        machine.from.as_deref(),
    )?;
    asked(state, &change.machine, &change.on, &placing);
    let answer = change_machine(state, &change.machine, |machine| {
        machine.arriving = None;
        machine.set_wanted(Phase::Running);
        placed(machine, placing);
        wanted(machine)
    });
    // From the fifteenth rules the arrival it ends may have been the last
    // thing a draining worker waited for: it drains then.
    if answer.is_ok() && crate::rules::fifteenth(state) {
        settle_drains(state);
    }
    answer
}

fn running(machine: &proto::Placed) -> Result<(), Refusal> {
    if machine.wanted() != Phase::Running {
        return Err(wrong_phase(machine.wanted()));
    }
    if machine.phase() != Phase::Running {
        return Err(on_its_way(machine));
    }
    Ok(())
}

fn move_machine(state: &mut State, change: proto::MoveMachine) -> Applied {
    let machine = machine_at(state, &change.machine)?;
    if !change.to.is_empty() && machine.moving.as_deref() == Some(change.to.as_str()) {
        return Ok(Answer::of(machine));
    }
    settled(state, &change.machine)?;
    let machine = machine_at(state, &change.machine)?;
    if crate::rules::ninth(state) && machine.arriving.is_some() {
        return Err(on_its_way(machine));
    }
    if !change.draining.is_empty() {
        let still_on = machine.on.as_deref() == Some(change.draining.as_str());
        let still_drains = state
            .table::<Members>()
            .get(&change.draining)
            .is_some_and(|member| member.membership() == proto::Membership::Draining);
        if !still_on || !still_drains {
            return Err(wrong_phase(machine.phase()));
        }
    }
    let wanted = machine.wanted();
    if !matches!(wanted, Phase::Running | Phase::Paused) {
        return Err(wrong_phase(wanted));
    }
    let Some(from) = machine.on.clone() else {
        return Err(wrong_phase(machine.phase()));
    };
    let from = Some(from);
    if !change.to.is_empty()
        && (from.as_deref() == Some(change.to.as_str())
            || machine.moving.as_deref() == Some(change.to.as_str()))
    {
        return Ok(Answer::of(machine));
    }
    let need = place::Need::of_machine(state, machine);
    let to = match place::on(
        state,
        &change.to,
        &need,
        from.as_deref(),
        place::MadeFrom::NOTHING,
    ) {
        Ok(to) => to,
        Err(refusal) if !change.draining.is_empty() && crate::rules::eighth(state) => {
            let why: Option<model::NoRoom> = (refusal.detail_type == "virtax.machine.NoRoom")
                .then(|| refusal.decode().ok())
                .flatten();
            // From the thirteenth rules a plain NoRoom says too why the
            // machine stays: what each worker it could go to is short of.
            let short = || {
                crate::rules::thirteenth(state)
                    .then(|| {
                        place::short_of_whom(
                            state,
                            None,
                            from.as_deref(),
                            need.cpus,
                            need.memory,
                            &need.under,
                        )
                    })
                    .flatten()
            };
            let stays = why
                .and_then(|why| why.why.or_else(short))
                .map(|why| format!("{DRAIN_STAYS}{why}"));
            return match stays {
                Some(stays) => change_machine(state, &change.machine, |machine| {
                    machine.waiting = Some(stays);
                    Answer::of(&*machine)
                }),
                None => Err(refusal),
            };
        }
        Err(refusal) => return Err(refusal),
    };
    change_machine(state, &change.machine, |machine| {
        machine.moving = Some(to);
        machine.arriving = None;
        machine.held_still_at_most = change.held_still_at_most;
        machine.called_off = None;
        if machine
            .waiting
            .as_deref()
            .is_some_and(|waiting| waiting.starts_with(DRAIN_STAYS))
        {
            machine.waiting = None;
        }
        Answer::of(&*machine)
    })
}

/// How a machine says, from the eighth rules, why its draining worker cannot
/// move it, before the words of the refusal its move met: it stays, running,
/// until a worker can take it.
pub const DRAIN_STAYS: &str = "it stays where it is while its worker drains: ";

fn moved(state: &mut State, moved: proto::reported::Moved) -> Applied {
    given(&moved.to, "the worker the machine moved to")?;
    given(&moved.from, "the point the machine carries on from")?;
    machine_at(state, &moved.machine)?;
    worker_at(state, &moved.to)?;
    if machine_at(state, &moved.machine)?.moving.as_deref() != Some(moved.to.as_str()) {
        return Err(malformed(
            "a move to the worker the machine is being moved to",
        ));
    }
    if state.table::<Taken>().get(&moved.from).is_none() {
        return Err(model::NoSuchPoint { point: moved.from }.into());
    }
    let (left, disks, answer) = change_machine(state, &moved.machine, |machine| {
        let left = machine.on.replace(moved.to.clone());
        machine.from = Some(moved.from.clone());
        machine.set_phase(Phase::Stopped);
        let disks: HashSet<String> = blocks(machine.shape.as_ref())
            .map(|block| block.disk.clone())
            .collect();
        (left, disks, Answer::of(&*machine))
    })?;
    let mut layers = HashSet::new();
    for disk in &disks {
        state.update::<Volumes, _>(&String::from(disk), |volume| {
            volume.open = Some(moved.to.clone());
            volume.held = Some(moved.to.clone());
            layers.extend(volume.chain.iter().map(|layer| disk_layer(&layer.layer)));
        });
    }
    if let Some(left) = left.filter(|left| *left != moved.to) {
        state.hand_over(&left, &moved.to, &layers);
    }
    state.update::<Taken, _>(&moved.from, |taken| {
        taken.machine.clone_from(&moved.machine);
    });
    forget_regions(state, &moved.machine);
    // From the fifteenth rules a machine carried on elsewhere from a point,
    // with its disks, may leave its draining worker nothing: it drains then.
    if crate::rules::fifteenth(state) {
        settle_drains(state);
    }
    Ok(answer)
}

fn stayed(state: &mut State, stayed: proto::reported::Stayed, by: &str) -> Applied {
    let id = stayed.machine.clone();
    let doing = stayed.doing();
    let machine = machine_at(state, &id)?;
    let eleventh = crate::rules::eleventh(state);
    // From the thirteenth rules a worker that finds a machine's process gone
    // while the cluster has it running or paused says that run ended, before
    // it starts the machine again: every point of the machine not yet taken
    // was asked of the run that ended, and fails. Its phase and its wanted
    // phase stay as they are: the machine runs again.
    // From the thirteenth rules a Run word that names a point is the
    // worker's word that that one point was asked of a run that ended unseen
    // before the raise: it fails that point alone, while it is the machine's,
    // not ready, not failed and not taken, and changes nothing else.
    if crate::rules::thirteenth(state) && doing == proto::Doing::Run && !stayed.point.is_empty() {
        let open = state
            .table::<Points>()
            .get(&stayed.point)
            .is_some_and(|point| point.of == id && !point.ready && point.failed.is_none())
            && state.table::<Taken>().get(&stayed.point).is_none();
        if open {
            fail_point(state, &stayed.point, String::from(NEVER_TAKEN));
        }
        return Ok(Answer::of(machine_at(state, &id)?));
    }
    if crate::rules::thirteenth(state)
        && doing == proto::Doing::Run
        && matches!(machine.phase(), Phase::Running | Phase::Paused)
    {
        let open: Vec<String> = state
            .table::<Points>()
            .in_order()
            .filter(|point| point.of == id && !point.ready && point.failed.is_none())
            .filter(|point| state.table::<Taken>().get(&point.id).is_none())
            .map(|point| point.id.clone())
            .collect();
        for point in open {
            fail_point(state, &point, String::from(RUN_ENDED));
        }
        return Ok(Answer::of(machine_at(state, &id)?));
    }
    // From the eleventh rules a worker calls off a start that keeps failing,
    // while the machine is still wanted up and has not run; and says that a
    // machine it ran ended by a fault, once it is stopped. Below them a
    // worker says neither, and either is nothing.
    let told = match doing {
        proto::Doing::Move => true,
        proto::Doing::Hibernation => {
            matches!(machine.phase(), Phase::Running | Phase::Paused)
                && !stayed.point.is_empty()
                && machine.from.as_deref() == Some(stayed.point.as_str())
        }
        proto::Doing::Start => {
            eleventh
                && (machine.phase() == Phase::Stopped || woken(state, machine))
                && matches!(machine.wanted(), Phase::Running | Phase::Paused)
        }
        proto::Doing::Run => eleventh && machine.phase() == Phase::Stopped,
    };
    if !told {
        return Ok(Answer::of(machine));
    }
    let given_up = matches!(doing, proto::Doing::Start | proto::Doing::Run);
    // From the fourteenth rules a wake given up leaves the machine as it was
    // before the wake: wanted hibernated, from the same point.
    let wake_given_up = doing == proto::Doing::Start && woken(state, machine);
    let hibernating = doing == proto::Doing::Hibernation && machine.wanted() == Phase::Hibernated;
    if doing == proto::Doing::Move && !stayed.point.is_empty() {
        let point = stayed.point.clone();
        let named = state.table::<Points>().get(&point).is_some()
            || carries(state, &point)
            || state.table::<Machines>().count::<MachineFrom>(&point) > 0;
        if !named {
            state.delete::<Taken>(&point);
            pool::free_said(
                state,
                &proto::StoredLayerName {
                    name: Some(proto::stored_layer_name::Name::State(point)),
                },
                by,
            );
        }
    }
    let dropped = match hibernating {
        true => drop_hibernated_taken(state, &id),
        false => HashSet::new(),
    };
    let times = times_called_off(state, &stayed.machine);
    let fifteenth = crate::rules::fifteenth(state);
    change_machine(state, &id, |machine| {
        if doing == proto::Doing::Move {
            machine.moving = None;
        }
        if hibernating {
            let phase = machine.phase();
            machine.set_wanted(phase);
            forget_dropped_from(machine, &dropped);
        }
        if given_up {
            machine.set_wanted(match wake_given_up {
                true => Phase::Hibernated,
                false => Phase::Stopped,
            });
            machine.on = None;
            machine.waiting = None;
            machine.gently = None;
            // From the fifteenth rules a start given up ends the arrival it
            // was: on no worker, the move can no longer be brought back, and
            // the worker it came from no longer waits for it.
            if fifteenth {
                machine.arriving = None;
            }
        }
        machine.called_off = Some(proto::LastCalledOff {
            doing: doing.into(),
            why: stayed.why.clone(),
            at: stayed.at,
        });
    })?;
    // From the fourteenth rules a start given up leaves its worker: a drain
    // that waited for the machine ends, as when it stops.
    if given_up && crate::rules::fourteenth(state) {
        settle_drains(state);
    }
    let Ok(_) = state.put::<CallsOff>(CallOff::new(
        stayed.machine,
        proto::CalledOff {
            doing: doing.into(),
            why: stayed.why,
            times,
            at: stayed.at,
        },
    ));
    Ok(Answer::of(machine_at(state, &id)?))
}

/// From the fourteenth rules, whether `machine` is being woken: wanted up
/// while still hibernated, from its point. A start of it the worker gives
/// up is a wake given up.
fn woken(state: &State, machine: &proto::Placed) -> bool {
    crate::rules::fourteenth(state)
        && machine.phase() == Phase::Hibernated
        && machine.from.is_some()
        && matches!(machine.wanted(), Phase::Running | Phase::Paused)
}

fn resize(state: &mut State, change: proto::ResizeMachine) -> Applied {
    machine_at(state, &change.machine)?;
    settled(state, &change.machine)?;
    let machine = machine_at(state, &change.machine)?;
    not_arriving(machine, crate::rules::ninth(state))?;
    running(machine)?;
    let shape = machine.shape.clone().unwrap_or_default();
    let mut most = shape.most.unwrap_or(model::Most {
        cpus: shape.cpus,
        memory: shape.memory,
    });
    if crate::rules::eighth(state)
        && architecture::needed(architecture::needs_of(machine))
            == Some(model::InterruptController::GicV2)
    {
        most.cpus = most.cpus.min(architecture::GIC_V2_MOST);
    }
    let cpus = change.cpus.unwrap_or(shape.cpus);
    let memory = change.memory.unwrap_or(shape.memory);
    if cpus > most.cpus || memory > most.memory {
        return Err(model::OverMost { most: Some(most) }.into());
    }
    a_step(shape.memory, memory, most.memory)?;
    if let Some(on) = machine.on.clone() {
        place::grows(state, &on, cpus, memory.saturating_sub(shape.memory))?;
    }
    change_machine(state, &change.machine, |machine| {
        let shape = machine.shape.get_or_insert_with(Default::default);
        shape.cpus = cpus;
        shape.memory = memory;
        Answer::of(&*machine)
    })
}

/// Whether a block or net may come to or leave the machine now: not while it
/// hibernates, nor while it moves, since what the worker it moves to builds
/// ahead for it has the devices it had when its move began.
/// From the ninth rules (`ninth`), a machine that has moved and that the
/// worker it moved to has not run yet is on its way: what would change its
/// shape waits until that worker runs it or it is brought back.
fn not_arriving(machine: &proto::Placed, ninth: bool) -> Result<(), Refusal> {
    match ninth && machine.arriving.is_some() {
        true => Err(on_its_way(machine)),
        false => Ok(()),
    }
}

fn pluggable(machine: &proto::Placed, ninth: bool) -> Result<(), Refusal> {
    if machine.wanted() == Phase::Hibernated || machine.phase() == Phase::Hibernated {
        return Err(wrong_phase(Phase::Hibernated));
    }
    if machine.moving.is_some() {
        return Err(on_its_way(machine));
    }
    not_arriving(machine, ninth)
}

fn plug(state: &mut State, change: proto::PlugDevice) -> Applied {
    let machine = machine_at(state, &change.machine)?;
    pluggable(machine, crate::rules::ninth(state))?;
    let device = change.device.unwrap_or_default();
    let name = match &device.kind {
        Some(proto::new_device::Kind::Block(block)) => block.name.clone(),
        Some(proto::new_device::Kind::Net(net)) => net.name.clone(),
        None => return Err(malformed("the device's kind")),
    };
    if devices(machine.shape.as_ref()).any(|kind| device_name(kind) == name) {
        return Err(model::NameInUse { name }.into());
    }
    if let Some(proto::new_device::Kind::Block(block)) = &device.kind {
        if crate::rules::doubt_held(state)
            && let Some(doubted) = in_doubt(state, [block.disk.as_str()])
        {
            return Err(doubted.into());
        }
        lost::refused(state, [block.disk.as_str()])?;
        not_held_for_another(state, &block.disk)?;
    }
    let kind = placed_device(
        state,
        device,
        &change.machine,
        &mut HashSet::new(),
        &mut HashSet::new(),
    )?;
    if let model::device::Kind::Net(net) = &kind
        && net.scope.is_some()
    {
        let machine = machine_at(state, &change.machine)?;
        endpoint_there(state, machine)?;
        let pointed = state
            .table::<crate::state::Ports>()
            .by_in_order::<crate::state::PortByMachine>(machine.id.clone()..=machine.id.clone())
            .any(|port| port.to.as_ref().is_some_and(|to| to.net == net.name));
        if pointed {
            return Err(net_connected(machine, net));
        }
        if nets(machine.shape.as_ref()).next().is_none() {
            way_in_by_first_net(state, machine, net)?;
        }
    }
    let opened = match (&kind, open_on(machine_at(state, &change.machine)?)) {
        (model::device::Kind::Block(block), Some(on)) => Some((block.disk.clone(), on)),
        _ => None,
    };
    if let Some((disk, on)) = &opened
        && let Some(holder) = volume(state, disk).and_then(|volume| volume.held.clone())
        && holder != *on
    {
        return Err(model::DiskNotLetGo {
            disk: disk.clone(),
            worker: holder,
        }
        .into());
    }
    let answer = change_machine(state, &change.machine, |machine| {
        machine
            .shape
            .get_or_insert_with(Default::default)
            .devices
            .push(model::Device { kind: Some(kind) });
        Answer::of(&*machine)
    })?;
    if let Some((disk, on)) = opened {
        state.update::<Volumes, _>(&String::from(&disk), |volume| {
            volume.open = Some(on.clone());
            volume.held = Some(on);
        });
    }
    Ok(answer)
}

fn net_connected(machine: &proto::Placed, net: &model::NetDevice) -> Refusal {
    model::NetConnected {
        machine: machine.id.clone(),
        net: net.name.clone(),
    }
    .into()
}

/// `net` may become the first net of `machine` only if it is of the
/// cluster's own, or no host and no SSH gateway's forwarding points at the
/// machine: those reach a machine by its first net.
fn way_in_by_first_net(
    state: &State,
    machine: &proto::Placed,
    net: &model::NetDevice,
) -> Result<(), Refusal> {
    if net.scope.is_none() {
        return Ok(());
    }
    let id = machine.id.clone();
    let reached = state
        .table::<crate::state::Hosts>()
        .count::<crate::state::HostByMachine>(&id)
        > 0
        || state
            .table::<crate::state::Gateways>()
            .count::<crate::state::GatewayByMachine>(&id)
            > 0;
    match reached {
        true => Err(net_connected(machine, net)),
        false => Ok(()),
    }
}

/// A machine that runs or is paused on a worker, or is wanted so there, is
/// given a net of a connected network only when that worker's endpoint has
/// a session up and its build follows the seventh rules; a stopped or
/// hibernated one takes it, and is then placed by it.
fn endpoint_there(state: &State, machine: &proto::Placed) -> Result<(), Refusal> {
    let placed = matches!(machine.phase(), Phase::Running | Phase::Paused)
        || matches!(machine.wanted(), Phase::Running | Phase::Paused);
    let Some(on) = machine.on.as_deref().filter(|_| placed) else {
        return Ok(());
    };
    match fabric::carries(state, worker_at(state, on)?) {
        true => Ok(()),
        false => Err(model::NoEndpointThere {
            node: String::from(on),
        }
        .into()),
    }
}

/// The worker a machine's volumes are open on, as its last transition set
/// them: the one it runs or is paused on.
fn open_on(machine: &proto::Placed) -> Option<String> {
    match machine.phase() {
        Phase::Running | Phase::Paused => machine.on.clone(),
        _ => None,
    }
}

fn unplug(state: &mut State, change: proto::UnplugDevice) -> Applied {
    let ninth = crate::rules::ninth(state);
    let eleventh = crate::rules::eleventh(state);
    if let Ok(machine) = machine_at(state, &change.machine) {
        not_arriving(machine, ninth)?;
        let after = nets(machine.shape.as_ref()).find(|net| net.name != change.name);
        let first = nets(machine.shape.as_ref()).next();
        if let Some(after) = after
            && first.is_some_and(|first| first.name == change.name)
        {
            way_in_by_first_net(state, machine, after)?;
        }
    }
    let (removed, answer) =
        change_machine(state, &change.machine, |machine| -> Result<_, Refusal> {
            pluggable(machine, ninth)?;
            if change.name == BOOT_BLOCK {
                return Err(model::BootBlockStays { block: change.name }.into());
            }
            let paused = machine.phase() == model::Phase::Paused;
            let (phase, toward) = (machine.phase, machine.wanted);
            let shape = machine.shape.get_or_insert_with(Default::default);
            let Some(position) = shape.devices.iter().position(|device| {
                device
                    .kind
                    .as_ref()
                    .is_some_and(|kind| device_name(kind) == change.name)
            }) else {
                return Err(model::NoSuchDevice { name: change.name }.into());
            };
            // From the eleventh rules a block is not taken from a paused
            // machine: its guest cannot let the disk go, nor write what it
            // still holds for it, until it runs. A net is.
            if eleventh
                && paused
                && matches!(
                    shape.devices[position].kind,
                    Some(model::device::Kind::Block(_))
                )
            {
                return Err(model::WrongPhase {
                    phase,
                    toward: Some(toward),
                }
                .into());
            }
            let removed = shape.devices.remove(position);
            Ok((removed, Answer::of(&*machine)))
        })??;
    if let Some(model::device::Kind::Block(block)) = removed.kind
        && volume(state, &block.disk).is_some_and(|volume| volume.open.is_some())
    {
        state.update::<Volumes, _>(&String::from(&block.disk), |volume| volume.open = None);
    }
    Ok(answer)
}

fn egress(state: &mut State, change: proto::SetEgress) -> Applied {
    change_machine(state, &change.machine, |machine| {
        let net = machine
            .shape
            .iter_mut()
            .flat_map(|shape| shape.devices.iter_mut())
            .find_map(|device| match device.kind.as_mut() {
                Some(model::device::Kind::Net(net)) if net.name == change.net => Some(net),
                _ => None,
            });
        let Some(net) = net else {
            return Err(model::NoSuchDevice { name: change.net }.into());
        };
        net.egress = Some(change.egress.unwrap_or_default());
        Ok(Answer::of(&*machine))
    })?
}

fn set_names(state: &mut State, change: proto::SetNames) -> Applied {
    change_machine(state, &change.machine, |machine| {
        let net = machine
            .shape
            .iter_mut()
            .flat_map(|shape| shape.devices.iter_mut())
            .find_map(|device| match device.kind.as_mut() {
                Some(model::device::Kind::Net(net)) if net.name == change.net => Some(net),
                _ => None,
            });
        let Some(net) = net else {
            return Err(model::NoSuchDevice { name: change.net }.into());
        };
        net.names = change.names;
        Ok(Answer::of(&*machine))
    })?
}

fn inside_of(state: &State, id: &str) -> Result<(), Refusal> {
    let machine = machine_at(state, id)?;
    if machine.shape.as_ref().map(model::Shape::kind) == Some(Kind::Efi) {
        return Err(model::NoInit {
            machine: machine.id.clone(),
        }
        .into());
    }
    Ok(())
}

fn boot_says(state: &State, machine: &proto::Placed) -> Option<model::ImageSays> {
    let boot = blocks(machine.shape.as_ref()).find(|block| block.name == BOOT_BLOCK)?;
    state.table::<Disks>().get(&boot.disk)?.says.clone()
}

fn environment(state: &mut State, change: proto::SetEnvironment) -> Applied {
    machine_at(state, &change.machine)?;
    inside_of(state, &change.machine)?;
    let environment = change.environment.unwrap_or_default();
    environment_refers(state, &environment)?;
    let says = boot_says(state, machine_at(state, &change.machine)?);
    change_machine(state, &change.machine, |machine| {
        machine
            .inside
            .get_or_insert_with(Default::default)
            .environment = Some(with_image(environment, says.as_ref()));
        Answer::of(&*machine)
    })
}

fn services(state: &mut State, change: proto::SetServices) -> Applied {
    machine_at(state, &change.machine)?;
    inside_of(state, &change.machine)?;
    change_machine(state, &change.machine, |machine| {
        machine.inside.get_or_insert_with(Default::default).services = change.services;
        Answer::of(&*machine)
    })
}

/// What a capture's disks are refused for when they do not name the
/// machine's blocks as the capture finds them: a block with no disk, or a
/// disk with no block. Only a plug or an unplug agreed after the disks were
/// named gives either.
pub const CAPTURE_CROSSED: [&str; 2] = [
    "a disk for every block of the machine",
    "a disk for every block of the machine and no more",
];

fn capture(state: &mut State, change: proto::CaptureMachine) -> Applied {
    if let Some(refusal) = capture_refused(state, &change.machine) {
        return Err(refusal);
    }
    if let Ok(machine) = machine_at(state, &change.machine) {
        lost::refused(state, disks_of(machine).iter().map(String::as_str))?;
    }
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    let machine = machine_at(state, &change.machine)?.clone();
    settled(state, &change.machine)?;
    if !matches!(
        machine.wanted(),
        Phase::Running | Phase::Paused | Phase::Hibernated
    ) {
        return Err(wrong_phase(machine.wanted()));
    }
    let kept_hibernation = machine
        .from
        .clone()
        .filter(|_| machine.wanted() == Phase::Hibernated && machine.phase() == Phase::Hibernated)
        .filter(|from| {
            state
                .table::<Taken>()
                .get(from)
                .is_some_and(|taken| taken.kept)
        });
    fresh_id(state, &change.point)?;
    let held = crate::rules::tenth(state) && kept_hibernation.is_none();
    let blocks: Vec<model::BlockDevice> = blocks(machine.shape.as_ref()).cloned().collect();
    let mut new = HashSet::new();
    for block in &blocks {
        let Some(captured) = change.disks.iter().find(|disk| disk.name == block.name) else {
            return Err(malformed(CAPTURE_CROSSED[0]));
        };
        fresh_id(state, &captured.disk)?;
        given(&captured.live, "the disk's new live layer")?;
        let_go(state, &block.disk)?;
        if !new.insert(captured.disk.clone()) {
            return Err(malformed("a new id that nothing has"));
        }
    }
    if change.disks.len() != blocks.len() {
        return Err(malformed(CAPTURE_CROSSED[1]));
    }
    let mut disks = Vec::with_capacity(blocks.len());
    for block in &blocks {
        let Some(captured) = change.disks.iter().find(|disk| disk.name == block.name) else {
            continue;
        };
        let source = state
            .table::<Disks>()
            .get(&block.disk)
            .cloned()
            .unwrap_or_default();
        let chain = if held {
            asked_while_held(state, &block.disk, &captured.disk);
            Vec::new()
        } else {
            frozen_layers(state, &block.disk, &captured.live)
        };
        let disk = model::Disk {
            id: captured.disk.clone(),
            size: source.size,
            ready: kept_hibernation.is_some(),
            frozen: true,
            says: source.says,
            made: change.made,
            architecture: source.architecture,
            ..Default::default()
        };
        new_disk(state, disk, model::Described::default(), chain);
        disks.push(model::PointDisk {
            name: block.name.clone(),
            disk: captured.disk.clone(),
        });
    }
    let mut point = model::Point {
        id: change.point.clone(),
        of: machine.id.clone(),
        shape: machine.shape.clone(),
        inside: machine.inside.clone(),
        disks,
        ready: kept_hibernation.is_some(),
        made: change.made,
        needs: crate::rules::eighth(state).then(|| architecture::needs_of(&machine)),
        ..Default::default()
    };
    described(&mut point, inherited(by, &machine.labels, &machine.tags));
    if let Some(hidden) = kept_hibernation {
        let Ok(_) = state.put::<Carried>(CarriedPoint::new(change.point, hidden));
    }
    if let Some(on) = machine.on.clone() {
        let Ok(_) = state.put::<PointsOn>(PointOn::new(point.id.clone(), on));
    }
    let Ok(_) = state.put::<Points>(point.clone());
    Ok(Answer::of(&point))
}

/// Forgets what the volumes of `point`'s machine's disks note of its
/// capture: the point is removed, or failed before its word came. Nothing
/// below the tenth rules, which note no capture.
fn forget_captures(state: &mut State, point: &model::Point) {
    if !crate::rules::tenth(state) {
        return;
    }
    let disks: HashSet<&str> = point.disks.iter().map(|disk| disk.disk.as_str()).collect();
    for block in blocks(point.shape.as_ref()) {
        if volume(state, &block.disk).is_some_and(|volume| {
            volume
                .captures
                .iter()
                .any(|capture| disks.contains(capture.disk.as_str()))
        }) {
            state.update::<Volumes, _>(&block.disk, |volume| {
                volume
                    .captures
                    .retain(|capture| !disks.contains(capture.disk.as_str()));
            });
        }
    }
}

fn carrier(state: &State, point: &str) -> String {
    state
        .table::<Carried>()
        .get(&String::from(point))
        .map(|carried| carried.hidden.clone())
        .unwrap_or_else(|| String::from(point))
}

/// Whether some point captured carries the hidden point `point`.
fn carries(state: &State, point: &str) -> bool {
    state
        .table::<Carried>()
        .count::<ByHidden>(&String::from(point))
        > 0
}

/// How many times `machine`'s moves or wakes have been called off, with the
/// one being called off now.
fn times_called_off(state: &State, machine: &str) -> u64 {
    state
        .table::<CallsOff>()
        .get(&String::from(machine))
        .map_or(0, |called_off| called_off.off().times)
        .saturating_add(1)
}

fn remove_point(state: &mut State, change: proto::RemovePoint) -> Applied {
    let point = point_of(state, &change.point)?.clone();
    state.delete::<Points>(&point.id);
    let mut layers = vec![proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::State(point.id.clone())),
    }];
    if let Some(taken) = state.table::<Taken>().get(&point.id) {
        for region in taken.taken.iter().flat_map(|made| &made.memory) {
            layers.extend(region.layers.iter().map(|layer| memory_layer(layer)));
        }
    }
    for disk in &point.disks {
        if let Some(volume) = volume(state, &disk.disk) {
            layers.extend(volume.chain.iter().map(|layer| disk_layer(&layer.layer)));
        }
    }
    let frozen: HashSet<&str> = point.disks.iter().map(|disk| disk.disk.as_str()).collect();
    for disk in &frozen {
        state.delete::<Disks>(&String::from(*disk));
    }
    for disk in &point.disks {
        state.delete::<Volumes>(&disk.disk);
    }
    forget_captures(state, &point);
    state.delete::<Taken>(&point.id);
    if let Some(hidden) = state
        .delete::<Carried>(&point.id)
        .map(|carried| carried.hidden)
        && !carries(state, &hidden)
        && state.table::<Machines>().count::<MachineFrom>(&hidden) == 0
    {
        state.delete::<Taken>(&hidden);
    }
    state.delete::<PointsOn>(&point.id);
    pool::release(state, &layers, pool::Release::Sealed);
    Ok(removed(point.id))
}

fn refers_to_secret(state: &State, secret: &model::SecretRef) -> bool {
    state
        .table::<Machines>()
        .count::<crate::state::MachineSecret>(&(secret.store.clone(), secret.name.clone()))
        > 0
        || registries::refers_to(state, secret)
        || state
            .table::<Certificates>()
            .count::<crate::state::CertificateBySecret>(&(
                secret.store.clone(),
                secret.name.clone(),
            ))
            > 0
        || state
            .table::<crate::state::Makings>()
            .in_order()
            .filter_map(|making| making.credentials.as_ref())
            .any(|credentials| {
                matches!(&credentials.password,
                        Some(proto::image_credentials::Password::Secret(named)) if named == secret)
            })
}

/// The environment `point` keeps: its machine's when the point was taken.
fn point_environment(point: &model::Point) -> Option<&model::Environment> {
    point.inside.as_ref()?.environment.as_ref()
}

/// The points not failed that name `secret`, as an env value or as a secret
/// file, in the environment their machine had when each was taken
/// ([`crate::state::PointSecret`]). A failed point never becomes ready and
/// no machine is made from it, so it holds nothing.
pub fn points_naming<'a>(
    state: &'a State,
    secret: &'a model::SecretRef,
) -> impl Iterator<Item = &'a model::Point> {
    let named = (secret.store.clone(), secret.name.clone());
    state
        .table::<Points>()
        .on::<crate::state::PointSecret>(&named)
        .collect::<Vec<_>>()
        .into_iter()
}

/// The points not failed whose environment, as their machine had it when
/// each was taken, is taken from the store `store`
/// ([`crate::state::PointEnvFrom`]).
pub fn points_taking_from<'a>(
    state: &'a State,
    store: &'a str,
) -> impl Iterator<Item = &'a model::Point> {
    let store = String::from(store);
    state
        .table::<Points>()
        .on::<crate::state::PointEnvFrom>(&store)
        .collect::<Vec<_>>()
        .into_iter()
}

/// Whether a point not failed names `secret`, counted on its index.
fn named_by_a_point(state: &State, secret: &model::SecretRef) -> bool {
    state
        .table::<Points>()
        .count::<crate::state::PointSecret>(&(secret.store.clone(), secret.name.clone()))
        > 0
}

/// Why the secret `secret` is not removed: something refers to it, a point
/// as a machine. Control asks it before it proposes the removal.
pub fn secret_removal_refused(state: &State, secret: &model::SecretRef) -> Option<Refusal> {
    (refers_to_secret(state, secret) || named_by_a_point(state, secret)).then(|| {
        model::SecretInUse {
            secret: Some(secret.clone()),
        }
        .into()
    })
}

/// Why the store `store` is not removed: something refers to a secret in
/// it or takes its environment from it, a point as a machine. Control asks
/// it before it proposes the removal; a store there is none of is left to
/// the change.
pub fn store_removal_refused(state: &State, store: &str) -> Option<Refusal> {
    let kept = state.table::<Stores>().get(&String::from(store))?;
    let store_seen = store_of(kept);
    let by_a_point = state
        .table::<Points>()
        .count::<crate::state::PointEnvFrom>(&String::from(store))
        > 0
        || store_seen.secrets.iter().any(|name| {
            let secret = model::SecretRef {
                store: String::from(store),
                name: name.clone(),
            };
            named_by_a_point(state, &secret)
        });
    (refers_to_store(state, &store_seen) || by_a_point).then(|| {
        model::StoreInUse {
            store: String::from(store),
        }
        .into()
    })
}

/// Why setting the store `store` to hold the secrets `kept` alone is
/// refused: a secret it would drop is referred to, by a point as by a
/// machine. Control asks it before it proposes the change.
pub fn secrets_dropped_refused<'a>(
    state: &State,
    store: &str,
    kept: impl IntoIterator<Item = &'a str>,
) -> Option<Refusal> {
    let kept: HashSet<&str> = kept.into_iter().collect();
    let before = store_of(state.table::<Stores>().get(&String::from(store))?);
    before
        .secrets
        .iter()
        .filter(|name| !kept.contains(name.as_str()))
        .find_map(|name| {
            secret_removal_refused(
                state,
                &model::SecretRef {
                    store: String::from(store),
                    name: name.clone(),
                },
            )
        })
}

/// Why a machine made from `point` is refused for its secrets: a secret or a
/// store the environment the point keeps names is gone, as for any machine
/// that names one. A point there is none of is left to the change. Control
/// asks it before it proposes the machine.
pub fn point_secrets_refused(state: &State, point: &str) -> Option<Refusal> {
    let point = state.table::<Points>().get(&String::from(point))?;
    environment_refers(state, point_environment(point)?).err()
}

/// Why a start of `machine` is refused for its secrets: a secret or a store
/// its own environment names is gone. A machine there is none of is left to
/// the change. Control asks it before it proposes the start; the change asks
/// it from the eleventh rules.
pub fn start_secrets_refused(state: &State, machine: &str) -> Option<Refusal> {
    let machine = state.table::<Machines>().get(&String::from(machine))?;
    let environment = machine.inside.as_ref()?.environment.as_ref()?;
    environment_refers(state, environment).err()
}

fn refers_to_store(state: &State, store: &model::SecretStore) -> bool {
    let named = |name: &String| model::SecretRef {
        store: store.id.clone(),
        name: name.clone(),
    };
    store
        .secrets
        .iter()
        .any(|name| refers_to_secret(state, &named(name)))
        || state
            .table::<Machines>()
            .count::<crate::state::MachineEnvFrom>(&store.id)
            > 0
}

fn store_mut(kept: &mut proto::KeptStore) -> &mut model::SecretStore {
    kept.store.get_or_insert_with(Default::default)
}

fn store_of(kept: &proto::KeptStore) -> model::SecretStore {
    kept.store.clone().unwrap_or_default()
}

fn key_mut(kept: &mut proto::KeptKey) -> &mut proto::ApiKey {
    kept.key.get_or_insert_with(Default::default)
}

fn names(sealed: &HashMap<String, Vec<u8>>) -> Vec<String> {
    let mut names: Vec<String> = sealed.keys().cloned().collect();
    names.sort();
    names
}

fn create_store(state: &mut State, change: proto::CreateStore) -> Applied {
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    fresh_id(state, &change.id)?;
    let mut store = model::SecretStore {
        id: change.id,
        secrets: names(&change.sealed),
        made: change.made,
        ..Default::default()
    };
    described(&mut store, by);
    let answer = Answer::of(&store);
    let set = change
        .made
        .map(|made| {
            change
                .sealed
                .keys()
                .map(|name| (name.clone(), made))
                .collect()
        })
        .unwrap_or_default();
    let Ok(_) = state.put::<Stores>(proto::KeptStore {
        store: Some(store),
        sealed: change.sealed,
        set,
    });
    Ok(answer)
}

fn set_secret(state: &mut State, change: proto::SetSecret) -> Applied {
    let judged = change.judged;
    let Some(secret) = change.secret else {
        return Err(malformed("the secret"));
    };
    given(&secret.name, "the secret's name")?;
    store_at(state, &secret.store)?;
    let answer = change_store(state, &secret.store, |kept| {
        kept.sealed.insert(secret.name.clone(), change.sealed);
        match change.made {
            Some(made) => kept.set.insert(secret.name.clone(), made),
            None => kept.set.remove(&secret.name),
        };
        let store = store_mut(kept);
        if !store.secrets.contains(&secret.name) {
            store.secrets.push(secret.name);
            store.secrets.sort();
        }
        Answer::of(store)
    })?;
    if crate::rules::eleventh(state) {
        public::take_judged(state, &judged);
    }
    Ok(answer)
}

fn set_all_secrets(state: &mut State, change: proto::SetAllSecrets) -> Applied {
    let kept = names(&change.sealed);
    if crate::rules::eleventh(state)
        && let Some(refusal) =
            secrets_dropped_refused(state, &change.store, kept.iter().map(String::as_str))
    {
        return Err(refusal);
    }
    let before = store_of(store_at(state, &change.store)?);
    if let Some(name) = before
        .secrets
        .iter()
        .filter(|name| !kept.contains(name))
        .find(|name| {
            refers_to_secret(
                state,
                &model::SecretRef {
                    store: change.store.clone(),
                    name: (*name).clone(),
                },
            )
        })
    {
        return Err(model::SecretInUse {
            secret: Some(model::SecretRef {
                store: change.store,
                name: name.clone(),
            }),
        }
        .into());
    }
    let set = change
        .made
        .map(|made| {
            change
                .sealed
                .keys()
                .map(|name| (name.clone(), made))
                .collect()
        })
        .unwrap_or_default();
    let answer = change_store(state, &change.store, |store| {
        store.set = set;
        store.sealed = change.sealed;
        store_mut(store).secrets = kept;
        Answer::of(store_mut(store))
    })?;
    if crate::rules::eleventh(state) {
        public::take_judged(state, &change.judged);
    }
    Ok(answer)
}

fn remove_secret(state: &mut State, change: proto::RemoveSecret) -> Applied {
    let Some(secret) = change.secret else {
        return Err(malformed("the secret"));
    };
    secret_exists(state, &secret)?;
    if refers_to_secret(state, &secret) {
        return Err(model::SecretInUse {
            secret: Some(secret),
        }
        .into());
    }
    if crate::rules::eleventh(state)
        && let Some(refusal) = secret_removal_refused(state, &secret)
    {
        return Err(refusal);
    }
    store_at(state, &secret.store)?;
    change_store(state, &secret.store, |kept| {
        kept.sealed.remove(&secret.name);
        kept.set.remove(&secret.name);
        let store = store_mut(kept);
        store.secrets.retain(|name| *name != secret.name);
        Answer::of(store)
    })
}

fn remove_store(state: &mut State, change: proto::RemoveStore) -> Applied {
    let store = store_of(store_at(state, &change.store)?);
    if refers_to_store(state, &store) {
        return Err(model::StoreInUse {
            store: change.store,
        }
        .into());
    }
    if crate::rules::eleventh(state)
        && let Some(refusal) = store_removal_refused(state, &change.store)
    {
        return Err(refusal);
    }
    state.delete::<Stores>(&change.store);
    Ok(removed(change.store))
}

fn create_key(state: &mut State, change: proto::CreateKey) -> Applied {
    let by = change.described.unwrap_or_default();
    within_limits(&by)?;
    fresh_id(state, &change.id)?;
    given(&change.of, "the person the key is of")?;
    if state.table::<Keys>().count::<KeyByHash>(&change.hash) > 0 {
        return Err(malformed("a key whose hash no other key has"));
    }
    let mut key = proto::ApiKey {
        id: change.id,
        of: change.of,
        made: change.made,
        expires: change.expires,
        ..Default::default()
    };
    described(&mut key, by);
    let answer = Answer::of(&key);
    let Ok(_) = state.put::<Keys>(proto::KeptKey {
        key: Some(key),
        hash: change.hash,
    });
    Ok(answer)
}

fn start_session(state: &mut State, change: proto::StartSession) -> Applied {
    if change.hash.is_empty() {
        return Err(malformed("the session's hash"));
    }
    let Some(person) = change.person else {
        return Err(malformed("the person the session is of"));
    };
    let answer = Answer::of(&proto::Started {
        person: Some(person.clone()),
        until: change.until,
    });
    state.delete::<crate::state::Sessions>(&change.hash);
    let Ok(_) = state.put::<crate::state::People>(person.clone());
    let Ok(_) = state.put::<crate::state::Sessions>(proto::KeptSession {
        person: Some(person),
        hash: change.hash,
        until: change.until,
    });
    Ok(answer)
}

fn noted() -> Applied {
    Ok(Answer::of(&proto::Noted {}))
}

fn reported(state: &mut State, reported: proto::Reported) -> Applied {
    let by = reported.by;
    let at = (reported.incarnation, reported.sequence);
    let made_of = reported.made_of;
    match reported.reported {
        Some(Reported::DiskWaiting(report)) => disk_waiting(state, report),
        Some(Reported::RoomWanted(report)) => room::wanted(state, report),
        Some(Reported::RoomGiven(report)) => room::given_back(state, report),
        Some(Reported::GivenBack(report)) => pool::given_back(state, &report),
        Some(Reported::Local(local)) => pool::local(state, &by, &local),
        Some(Reported::Dropped(report)) => dropped(state, &report),
        Some(Reported::Transition(transition)) => transitioned(state, transition),
        Some(Reported::Granted(granted)) => {
            let (Some(segment), Some(layer)) = (granted.granted, granted.to) else {
                return Err(malformed("the segment and the layer it is granted to"));
            };
            given(&granted.by, "the worker the segment is granted to")?;
            let runs = pool::places_of_runs(&granted.runs)?;
            let places: Vec<(String, u64)> = std::iter::once(segment)
                .chain(granted.also)
                .map(|segment| (segment.on, segment.at))
                .chain(runs)
                .collect();
            let mut named: HashSet<(&str, u64)> = HashSet::new();
            for (on, at) in &places {
                if let Some((_, known)) = state.segments().at(on, *at)
                    && !matches!(known.r#use, None | Some(proto::segment::Use::Free(_)))
                {
                    return Err(segment_taken(known));
                }
                if !named.insert((on.as_str(), *at)) {
                    return Err(proto::SegmentTaken {
                        on: on.clone(),
                        at: *at,
                    }
                    .into());
                }
            }
            if let Some(point) = point_state(&layer)
                && !pool::point_known(state, point)
            {
                return Err(model::NoSuchPoint {
                    point: String::from(point),
                }
                .into());
            }
            let (incarnation, sequence) = match by == granted.by {
                true => at,
                false => (u64::MAX, u64::MAX),
            };
            let held = proto::segment::Use::Held(proto::segment::Held {
                by: granted.by,
                layer: Some(layer.clone()),
                incarnation,
                sequence,
            });
            if point_state(&layer).is_none() {
                known_layer(state, layer);
            }
            state.hold_all(places.iter().map(|(on, at)| (on.as_str(), *at)), &held);
            noted()
        }
        Some(Reported::Whole(layer)) => {
            let segments = pool::has_segments(state, &layer);
            if let Some(point) = point_state(&layer)
                && !pool::point_known(state, point)
            {
                if !segments {
                    return Err(model::NoSuchPoint {
                        point: String::from(point),
                    }
                    .into());
                }
                pool::free_said(state, &layer, &by);
                return noted();
            }
            if !segments {
                return Err(malformed("a layer that has segments granted to it"));
            }
            let sealing = whole::sealing(state, &layer, &by, made_of.as_ref());
            let doubted = whole::names_another_layer(state, &layer, made_of.as_ref());
            if point_state(&layer).is_none() {
                stored_whole(state, layer.clone());
            }
            whole::seal(state, &layer, &by, sealing);
            if doubted {
                doubt(state, &layer);
            }
            match point_state(&layer) {
                Some(point) => kept_sealed(state, String::from(point)),
                None => {
                    settle_points(state);
                    noted()
                }
            }
        }
        Some(Reported::Frozen(frozen)) => {
            given(&frozen.live, "the volume's new live layer")?;
            let Some(known) = volume(state, &frozen.frozen) else {
                return Err(model::NoSuchDisk {
                    disk: frozen.frozen,
                }
                .into());
            };
            if known.chain.iter().any(|known| known.layer == frozen.live) {
                tracing::info!(
                    volume = frozen.frozen,
                    live = frozen.live,
                    by,
                    "a freeze whose live layer the volume has already is ignored"
                );
                return noted();
            }
            state.update::<Volumes, _>(&String::from(&frozen.frozen), |volume| {
                freeze(volume, &frozen.live)
            });
            known_layer(state, disk_layer(&frozen.live));
            noted()
        }
        Some(Reported::Here(here)) => {
            let on = here.on.clone();
            stored(
                state,
                memory_layer(&here.here),
                |layer| layer.here.contains(&on),
                |layer| {
                    if !layer.here.contains(&here.on) {
                        layer.here.push(here.on);
                    }
                },
            );
            noted()
        }
        Some(Reported::Gone(gone)) => {
            let layer = memory_layer(&gone.gone);
            state.update::<Layers, _>(&LayerKey::named(&layer), |known| {
                known.here.retain(|node| *node != gone.on);
            });
            noted()
        }
        Some(Reported::Kept(point)) => kept(state, point, &by, made_of.as_ref()),
        Some(Reported::Ready(ready)) => images::disk_ready(state, ready),
        Some(Reported::Failed(failed)) => images::disk_failed(state, failed),
        Some(Reported::Resolved(resolved)) => images::resolved(state, resolved),
        Some(Reported::Unreadable(unreadable)) => images::unreadable(state, unreadable),
        Some(Reported::Moved(report)) => moved(state, report),
        Some(Reported::Stayed(report)) => stayed(state, report, &by),
        Some(Reported::Empty(layer)) => empty(state, &layer),
        Some(Reported::Waiting(report)) => waiting(state, report, &by),
        Some(Reported::Taken(taken)) => {
            if let Some(refusal) = taken_of_failed(state, &taken.point) {
                return Err(refusal);
            }
            given(&taken.point, "the point that was taken")?;
            let of = taken
                .of
                .ok_or_else(|| malformed("what the point is made of"))?;
            let hidden = state.table::<Points>().get(&taken.point).is_none();
            let taken_of = match taken.machine.as_str() {
                "" => taken
                    .point
                    .split_once('.')
                    .map_or_else(String::new, |(machine, _)| String::from(machine)),
                machine => String::from(machine),
            };
            let tops = if crate::rules::tenth(state) && !hidden {
                held_capture_chains(state, &taken.point, &taken_of, &of)?
            } else {
                HeldChains::default()
            };
            if tops.missing {
                fail_point(state, &taken.point, String::from(TAKEN_FROM_THE_MACHINE));
                return noted();
            }
            if tops.swapped {
                fail_point(state, &taken.point, String::from(PUT_IN_ITS_PLACE));
                return noted();
            }
            let tops = tops.named;
            let mut of = of;
            for disk in &mut of.disks {
                disk.top.clear();
            }
            let owner = machine_of(state, &taken_of)
                .filter(|machine| machine.wanted() == Phase::Hibernated && machine.from.is_none())
                .map(|machine| machine.id.clone());
            if hidden && owner.is_none() {
                tracing::info!(
                    point = taken.point,
                    machine = taken_of,
                    "a hidden point is tied to no hibernating machine"
                );
            }
            let tied = owner.filter(|_| hidden);
            match state.table::<Taken>().get(&taken.point) {
                Some(_) => {
                    state.update::<Taken, _>(&taken.point, |known| {
                        known.taken = Some(of);
                        if let Some(owner) = &tied {
                            known.machine.clone_from(owner);
                        }
                    });
                }
                None => {
                    let Ok(_) = state.put::<Taken>(proto::PointTaken {
                        point: taken.point.clone(),
                        taken: Some(of),
                        kept: false,
                        machine: tied.clone().unwrap_or_default(),
                    });
                }
            }
            if let Some(tied) = tied {
                change_machine(state, &tied, |machine| {
                    machine.from = Some(taken.point.clone());
                })?;
                drop_taken_of(state, &tied, |state, known| {
                    known.point == taken.point || carries(state, &known.point)
                });
            }
            for named in tops {
                for layer in &named.chain {
                    known_layer(state, disk_layer(&layer.layer));
                }
                state.update::<Volumes, _>(&named.of, |volume| {
                    volume.captures.retain(|capture| capture.disk != named.disk);
                });
                state.update::<Volumes, _>(&named.disk, |volume| volume.chain = named.chain);
            }
            settle_points(state);
            noted()
        }
        Some(Reported::Regions(regions)) if regions.changed => {
            machine_at(state, &regions.machine)?;
            regions_changed(state, regions);
            noted()
        }
        Some(Reported::Regions(regions)) => {
            machine_at(state, &regions.machine)?;
            if unchanged::regions(state, &regions).is_some() {
                return noted();
            }
            forget_regions(state, &regions.machine);
            let Ok(()) =
                state.put_many::<Regions>((0u64..).zip(regions.are).map(|(ordinal, region)| {
                    Region {
                        ordinal,
                        region: proto::MachineRegion {
                            machine: regions.machine.clone(),
                            at: region.at,
                            size: region.size,
                            layers: region.layers,
                        },
                    }
                }));
            noted()
        }
        Some(Reported::Ended(ended)) => {
            let known = machine_at(state, &ended.machine)?;
            let how = match ended.how {
                Some(proto::ended::How::Code(code)) => proto::placed::Ended::Code(code),
                Some(proto::ended::How::Signal(signal)) => proto::placed::Ended::Signal(signal),
                None => return Err(malformed("how the command ended")),
            };
            if crate::rules::tenth(state) && known.wanted() == Phase::Stopped {
                tracing::info!(
                    machine = ended.machine,
                    "a command that ends once its machine is wanted stopped ends by that stop, or ended before: the machine's own end is not recorded again"
                );
                return Ok(Answer::of(known));
            }
            change_machine(state, &ended.machine, |machine| {
                machine.ended = Some(how);
                machine.set_wanted(Phase::Stopped);
                Answer::of(&*machine)
            })
        }
        Some(Reported::HoldsNothing(layer)) if crate::rules::tenth(state) => {
            holds_nothing::said(state, &layer)
        }
        Some(Reported::Reached(reached)) if crate::rules::eleventh(state) => {
            reached::said(state, reached, &by)
        }
        Some(Reported::Lost(lost)) if crate::rules::twelfth(state) => {
            self::lost::said(state, &lost, &by)
        }
        Some(Reported::Found(found)) if crate::rules::twelfth(state) => {
            self::lost::found(state, &found, &by)
        }
        Some(
            Reported::HoldsNothing(_)
            | Reported::Reached(_)
            | Reported::Lost(_)
            | Reported::Found(_),
        )
        | None => Err(malformed("what was reported")),
    }
}

/// Applies what a worker said changed of a machine's regions: each region
/// it names gone is taken out, each it puts takes the place of the one at the
/// same `at` or comes after the others. Only the rows whose ordinal now holds
/// another region are written, and the rows past the machine's new last one
/// taken out, so its ordinals still run from 0 with no gap, in its order.
fn regions_changed(state: &mut State, regions: proto::Regions) {
    let machine = regions.machine;
    let had: Vec<proto::MachineRegion> = state
        .table::<Regions>()
        .of_machine(&machine)
        .cloned()
        .collect();
    let removed: HashSet<u64> = regions.removed.into_iter().collect();
    let mut put = regions.put;
    let as_machine_region = |region: proto::MemoryRegion| proto::MachineRegion {
        machine: machine.clone(),
        at: region.at,
        size: region.size,
        layers: region.layers,
    };
    let mut now: Vec<proto::MachineRegion> = Vec::with_capacity(had.len() + put.len());
    for known in &had {
        if removed.contains(&known.at) {
            continue;
        }
        match put.iter().position(|region| region.at == known.at) {
            Some(at) => now.push(as_machine_region(put.remove(at))),
            None => now.push(known.clone()),
        }
    }
    now.extend(put.into_iter().map(as_machine_region));
    let written: Vec<Region> = (0u64..)
        .zip(now.iter())
        .filter(|(ordinal, region)| had.get(*ordinal as usize) != Some(*region))
        .map(|(ordinal, region)| Region {
            ordinal,
            region: region.clone(),
        })
        .collect();
    let Ok(()) = state.put_many::<Regions>(written);
    if now.len() < had.len() {
        state.delete_range::<Regions>(
            (machine.clone(), now.len() as u64)..=(machine.clone(), u64::MAX),
        );
    }
}

fn segment_taken(segment: &proto::Segment) -> Refusal {
    proto::SegmentTaken {
        on: segment.on.clone(),
        at: segment.at,
    }
    .into()
}

/// From the tenth rules: a capture of a machine a worker holds is noted on
/// the volume of the machine's disk `of`, with the top frozen layer that disk
/// has at the ask, until the worker's word names the chain of the point's
/// disk `disk`.
fn asked_while_held(state: &mut State, of: &str, disk: &str) {
    let asked = volume(state, of)
        .and_then(|volume| {
            volume
                .chain
                .iter()
                .rev()
                .find(|layer| layer.is() == Is::Frozen)
        })
        .map(|layer| layer.layer.clone())
        .unwrap_or_default();
    state.update::<Volumes, _>(&String::from(of), |volume| {
        volume.captures.push(proto::HeldCapture {
            disk: String::from(disk),
            asked,
            left: Vec::new(),
        });
    });
}

/// From the tenth rules, whether the disk `disk` of `point` waits for the
/// worker's word to name its chain: its capture is still noted on the
/// volume of the machine's disk. Until then it holds nothing of what it is
/// to hold, so it is neither ready nor copied, and nor is its point.
fn unnamed(state: &State, point: &model::Point, disk: &model::PointDisk) -> bool {
    crate::rules::tenth(state)
        && blocks(point.shape.as_ref())
            .find(|block| block.name == disk.name)
            .and_then(|block| volume(state, &block.disk))
            .is_some_and(|volume| {
                volume
                    .captures
                    .iter()
                    .any(|capture| capture.disk == disk.disk)
            })
}

/// Whether the disk `disk` is a point's that waits for the worker's word
/// ([`unnamed`]).
fn waits_for_word(state: &State, disk: &str) -> bool {
    crate::rules::tenth(state)
        && state
            .table::<Points>()
            .on::<ByDisk>(&String::from(disk))
            .any(|point| {
                point
                    .disks
                    .iter()
                    .any(|known| known.disk == disk && unnamed(state, point, known))
            })
}

/// The points, neither ready nor failed, whose capture of the machine's
/// disk `disk` still waits for the worker's word: once the disk is removed
/// nothing is left to name their disks from, so they fail.
fn captures_waiting_on(state: &State, disk: &str) -> Vec<String> {
    let Some(volume) = volume(state, disk) else {
        return Vec::new();
    };
    let mut points: Vec<String> = volume
        .captures
        .iter()
        .flat_map(|capture| {
            state
                .table::<Points>()
                .on::<ByDisk>(&capture.disk)
                .filter(|point| !point.ready && point.failed.is_none())
                .map(|point| point.id.clone())
        })
        .collect();
    points.dedup();
    points
}

/// `layer` read through what left `capture`'s disk as holding nothing: a
/// layer that left is read as the layer that was under it, and so on, down
/// to one still in the chain, or none.
fn read_through<'a>(capture: &'a proto::HeldCapture, layer: &'a str) -> &'a str {
    let mut layer = layer;
    while let Some(left) = capture.left.iter().find(|left| left.layer == layer) {
        layer = left.under.as_str();
    }
    layer
}

/// From the thirteenth rules, why a point fails whose machine's run ended,
/// unseen by its worker, before the point was taken.
const RUN_ENDED: &str = "its machine's run ended before the point was taken";

/// From the thirteenth rules, why a point fails that its worker named as
/// never to be taken: asked of a run that ended unseen, or agreed before the
/// worker had seen the run after it, which it may be of.
const NEVER_TAKEN: &str = "its worker never takes it: it was asked of its machine's run that ended, or agreed before the worker had seen the run that followed";

/// Why a point fails whose disk can no longer be named: a disk of its
/// machine was unplugged, or removed after that, before the worker took it.
const TAKEN_FROM_THE_MACHINE: &str =
    "a disk of its machine was taken from the machine before the point was taken";

/// From the eleventh rules, why a point fails whose machine has another
/// disk under one of its blocks than it had at the ask: one was put in its
/// place before the point was taken.
const PUT_IN_ITS_PLACE: &str =
    "another disk was put in the place of a disk of its machine before the point was taken";

/// What the worker's word names of a held point's disks: the chain each one
/// it names takes, and whether a disk whose capture is noted is one the word
/// names nothing for, its machine's disk unplugged before the worker took
/// the point; from the eleventh rules also one whose machine, or whose
/// block in it, is gone, whatever the word names.
#[derive(Default)]
struct HeldChains {
    named: Vec<HeldChain>,
    missing: bool,
    /// From the eleventh rules: a block whose capture is noted under which
    /// the machine now has another disk than the one it had at the ask: one
    /// put in its place before the worker took the point.
    swapped: bool,
}

/// The chain a point's disk takes from the worker's word, with the disk of
/// the machine whose volume noted its capture.
struct HeldChain {
    disk: String,
    of: String,
    chain: Vec<proto::ChainLayer>,
}

/// From the tenth rules, the chain each disk of the point `point` takes from
/// the worker's word that it took it: a capture of a machine a worker held
/// names no chain at the ask, and its point's disk names the frozen layers of
/// the machine's disk up to the one the word gives as its top. Only a disk
/// whose capture its machine's disk still notes is named; one named already,
/// or asked below the tenth rules, is left as it is. One whose capture is
/// noted but that the word names no disk for can never be named: the
/// machine's disk was unplugged before the worker took the point.
///
/// A top left out says the disk holds nothing, and is taken only of a disk
/// with no frozen layer. A top that left the chain as holding nothing since
/// is read as the layer under it. A top the chain does not have as frozen is
/// refused, and so is one below the top frozen layer the disk had at the
/// ask: the layers above that are the hold's own freezes, and a point's disk
/// without one of them would lack what the machine wrote.
fn held_capture_chains(
    state: &State,
    point: &str,
    taken_of: &str,
    of: &proto::Taken,
) -> Result<HeldChains, Refusal> {
    let Some(point) = state.table::<Points>().get(&String::from(point)) else {
        return Ok(HeldChains::default());
    };
    let mut named = Vec::new();
    let mut missing = false;
    let mut swapped = false;
    let eleventh = crate::rules::eleventh(state);
    let now = match taken_of {
        "" => machine_of(state, &point.of),
        named => machine_of(state, named),
    };
    for disk in &point.disks {
        let Some(at_the_ask) = blocks(point.shape.as_ref()).find(|block| block.name == disk.name)
        else {
            continue;
        };
        let Some(machine_disk) = volume(state, &at_the_ask.disk) else {
            continue;
        };
        let Some(capture) = machine_disk
            .captures
            .iter()
            .find(|capture| capture.disk == disk.disk)
        else {
            continue;
        };
        let Some(taken) = of.disks.iter().find(|taken| taken.name == disk.name) else {
            missing = true;
            continue;
        };
        if eleventh {
            let under_its_block = now.and_then(|machine| {
                blocks(machine.shape.as_ref()).find(|block| block.name == disk.name)
            });
            match under_its_block {
                None => {
                    missing = true;
                    continue;
                }
                Some(block) if block.disk != at_the_ask.disk => {
                    swapped = true;
                    continue;
                }
                Some(_) => {}
            }
        }
        let frozen: Vec<&proto::ChainLayer> = machine_disk
            .chain
            .iter()
            .filter(|layer| layer.is() == Is::Frozen)
            .collect();
        let at = |layer: &str| frozen.iter().position(|known| known.layer == layer);
        let floor = match read_through(capture, &capture.asked) {
            "" => None,
            asked => Some(at(asked).ok_or_else(|| {
                malformed("a captured disk whose top frozen layer at the ask is in its chain")
            })?),
        };
        let top = match (taken.top.as_str(), read_through(capture, &taken.top)) {
            ("", _) if !frozen.is_empty() => {
                return Err(malformed(
                    "the top frozen layer of a captured disk that has frozen layers",
                ));
            }
            (_, "") => None,
            (_, top) => Some(at(top).ok_or_else(|| {
                malformed("a top that is a frozen layer of the captured disk's chain")
            })?),
        };
        if top < floor {
            return Err(malformed(
                "a top no lower than the top frozen layer the captured disk had at the ask",
            ));
        }
        named.push(HeldChain {
            disk: disk.disk.clone(),
            of: machine_disk.name.clone(),
            chain: top.map_or_else(Vec::new, |top| {
                frozen[..=top]
                    .iter()
                    .map(|layer| (*layer).clone())
                    .collect()
            }),
        });
    }
    Ok(HeldChains {
        named,
        missing,
        swapped,
    })
}

/// Why a worker's word that it took `point` changes nothing: the cluster has
/// the point as failed, and a failed point never becomes ready. The leader
/// asks it before it proposes such a word, and from the fourth rules on the
/// word's own change asks it again of the state it lands on.
pub fn taken_of_failed(state: &State, point: &str) -> Option<Refusal> {
    let point = state.table::<Points>().get(&String::from(point))?;
    let why = point.failed.clone()?;
    Some(
        model::PointFailed {
            point: point.id.clone(),
            why,
        }
        .into(),
    )
}

/// `by` reported `point`'s state kept, naming the places it is made of
/// when its storage server knows them all: they are sealed as a whole
/// layer's are ([`whole`]).
fn kept(state: &mut State, point: String, by: &str, of: Option<&proto::Places>) -> Applied {
    let layer = proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::State(point.clone())),
    };
    if !pool::point_known(state, &point) {
        if !pool::has_segments(state, &layer) {
            return Err(model::NoSuchPoint { point }.into());
        }
        pool::free_said(state, &layer, by);
        return noted();
    }
    if !pool::has_segments(state, &layer) {
        return Err(malformed("a point whose state has segments granted to it"));
    }
    let sealing = whole::sealing(state, &layer, by, of);
    let doubted = whole::names_another_layer(state, &layer, of);
    whole::seal(state, &layer, by, sealing);
    if doubted {
        doubt(state, &layer);
    }
    kept_sealed(state, point)
}

/// From the fifth rules: `layer` was told whole naming a place in the pool
/// that another layer holds, so every disk and point that shares it says
/// that what it holds cannot be vouched for; a disk or point that says so
/// already keeps its first reason.
fn doubt(state: &mut State, layer: &proto::StoredLayerName) {
    let why = format!(
        "{} was told whole naming a place in the pool that another layer holds",
        whole::layer_shown(Some(layer))
    );
    let disks: BTreeSet<String> = match layer.name.as_ref() {
        Some(proto::stored_layer_name::Name::Disk(name)) => volumes_with(state, name)
            .map(|volume| volume.name.clone())
            .collect(),
        _ => BTreeSet::new(),
    };
    for disk in &disks {
        let says = state
            .table::<Disks>()
            .get(disk)
            .is_some_and(|known| known.doubtful.is_some());
        if !says {
            state.update::<Disks, _>(disk, |known| known.doubtful = Some(why.clone()));
        }
    }
    let points: Vec<String> = state
        .table::<Points>()
        .in_order()
        .filter(|point| point.doubtful.is_none())
        .filter(|point| {
            point_state(layer) == Some(point.id.as_str())
                || point.disks.iter().any(|known| disks.contains(&known.disk))
        })
        .map(|point| point.id.clone())
        .collect();
    for point in points {
        state.update::<Points, _>(&point, |known| known.doubtful = Some(why.clone()));
    }
}

/// From the fifth rules, the first of `disks` that cannot be vouched for.
fn in_doubt<'d>(
    state: &State,
    disks: impl IntoIterator<Item = &'d str>,
) -> Option<proto::DiskInDoubt> {
    disks
        .into_iter()
        .find(|disk| {
            state
                .table::<Disks>()
                .get(&String::from(*disk))
                .is_some_and(|known| known.doubtful.is_some())
        })
        .map(|disk| proto::DiskInDoubt {
            disk: String::from(disk),
        })
}

/// From the [`crate::rules::DOUBT_HELD`] rules, why no machine is made from
/// `point`: it is doubtful, as a point is once one of its disks is in
/// doubt. Said as [`in_doubt`] says it, naming the point's first disk in
/// doubt, else its first disk.
fn point_in_doubt(state: &State, point: &str) -> Option<proto::DiskInDoubt> {
    let known = state.table::<Points>().get(&String::from(point))?;
    let disks = || known.disks.iter().map(|disk| disk.disk.as_str());
    if let Some(doubted) = in_doubt(state, disks()) {
        return Some(doubted);
    }
    known.doubtful.as_ref()?;
    Some(proto::DiskInDoubt {
        disk: disks().next().map(String::from).unwrap_or_default(),
    })
}

/// A known point's state kept, its places sealed already.
fn kept_sealed(state: &mut State, point: String) -> Applied {
    let judged = state
        .update::<Taken, _>(&point, |taken| taken.kept = true)
        .is_some();
    let waits = state
        .table::<Points>()
        .get(&point)
        .is_some_and(|known| known.disks.iter().any(|disk| unnamed(state, known, disk)));
    if !judged && waits {
        let Ok(_) = state.put::<Taken>(proto::PointTaken {
            point: point.clone(),
            taken: None,
            kept: true,
            machine: String::new(),
        });
    } else if !judged {
        state.update::<Points, _>(&point, |known| {
            if !(known.failed.is_some()) {
                known.ready = true;
            }
        });
    }
    settle_points(state);
    noted()
}

#[cfg(test)]
mod taken_tests;

#[cfg(test)]
mod point_tests;

#[cfg(test)]
mod points_held_tests;

#[cfg(test)]
mod points_cost_tests;

#[cfg(test)]
mod points_fifth_tests;

/// Fails every point that is not ready yet and that nothing can finish any
/// more, and gives back what was already kept of it.
fn fail_points(state: &mut State) {
    let workers = state.table::<Members>();
    let mut failed = Vec::new();
    for point in state
        .table::<Points>()
        .by_in_order::<Unready>(false..=false)
    {
        let kept = state
            .table::<Taken>()
            .get(&point.id)
            .is_some_and(|taken| taken.kept);
        let machine = machine_of(state, &point.of);
        let why = match machine {
            None if !kept => Some("its machine was removed before the point's state was kept"),
            Some(machine)
                if !kept
                    && machine.moving.is_none()
                    && matches!(machine.phase(), Phase::Stopped | Phase::Hibernated) =>
            {
                Some(match machine.phase() {
                    Phase::Hibernated => {
                        "its machine was hibernated before the point's state was kept"
                    }
                    _ => "its machine stopped before the point's state was kept",
                })
            }
            _ => None,
        };
        let why = why.or_else(|| {
            state
                .table::<PointsOn>()
                .get(&point.id)
                .map(|on| &on.worker)
                .filter(|worker| workers.get(*worker).is_none())
                .map(
                    |_| "the worker that had it left the cluster before the point's state was kept",
                )
        });
        if let Some(why) = why {
            failed.push((point.id.clone(), String::from(why)));
        }
    }
    for (id, why) in failed {
        fail_point(state, &id, why);
    }
}

/// Fails the point `id`, not ready, for `why`, and gives back what was
/// already kept of it.
fn fail_point(state: &mut State, id: &str, why: String) {
    let id = String::from(id);
    if crate::rules::tenth(state)
        && let Some(point) = state.table::<Points>().get(&id).cloned()
    {
        forget_captures(state, &point);
    }
    fail_frozen(state, &id, &why);
    state.update::<Points, _>(&id, |point| point.failed = Some(why));
    state.delete::<Carried>(&id);
    state.delete::<Taken>(&id);
    state.delete::<PointsOn>(&id);
    pool::free(
        state,
        &proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(id)),
        },
        pool::Release::unsaid(state),
    );
}

#[cfg(test)]
mod same_order_tests;

/// From the fifth rules: each disk the point `id` froze that is not made
/// yet is failed with it, so whoever waits for that disk hears that it
/// could not be made, as of a disk whose image could not be made. A disk
/// made already stays as it is.
fn fail_frozen(state: &mut State, id: &str, why: &str) {
    let Some(point) = state.table::<Points>().get(&String::from(id)) else {
        return;
    };
    let frozen: Vec<String> = point
        .disks
        .iter()
        .map(|disk| disk.disk.clone())
        .filter(|disk| {
            state
                .table::<Disks>()
                .get(disk)
                .is_some_and(|disk| !disk.ready)
        })
        .collect();
    let told = format!("its point {id} failed: {why}");
    for disk in frozen {
        update_disk(state, &disk, |disk| disk.failed = Some(told.clone()));
    }
}

/// A machine made from a point and waiting to start rests stopped, and says
/// why, once that point has failed or is gone: nothing can start it from it.
fn stop_unstartable(state: &mut State) {
    let mut stopped = false;
    let starting: Vec<(String, String)> = state
        .table::<Machines>()
        .by_in_order::<crate::state::MachineStartingFrom>(..)
        .filter_map(|machine| Some((machine.id.clone(), machine.from.clone()?)))
        .collect();
    for (id, from) in starting {
        let named = state
            .table::<Carried>()
            .on::<ByHidden>(&from)
            .map(|carried| carried.point.clone())
            .next()
            .unwrap_or_else(|| from.clone());
        let failed = |id: &String| state.table::<Points>().get(id)?.failed.clone();
        let why = match failed(&named).or_else(|| failed(&from)) {
            Some(why) => format!("its point {named} failed: {why}"),
            None if !pool::point_known(state, &from) => {
                format!("the point it was to carry on from, {named}, is gone")
            }
            None => continue,
        };
        let _ = change_machine(state, &id, |machine| {
            machine.set_wanted(Phase::Stopped);
            machine.on = None;
            machine.moving = None;
            machine.from = None;
            machine.waiting = None;
            machine.called_off = Some(proto::LastCalledOff {
                doing: proto::Doing::Start.into(),
                why: why.clone(),
                at: None,
            });
        });
        let times = times_called_off(state, &id);
        let Ok(_) = state.put::<CallsOff>(CallOff::new(
            id,
            proto::CalledOff {
                doing: proto::Doing::Start.into(),
                why,
                times,
                at: None,
            },
        ));
        stopped = true;
    }
    // From the fourteenth rules a machine stopped for want of its point
    // leaves its worker: a drain that waited for it ends.
    if stopped && crate::rules::fourteenth(state) {
        settle_drains(state);
    }
}

fn settle_points(state: &mut State) {
    let disks_whole = |state: &State, point: &model::Point| {
        point.disks.iter().all(|disk| {
            !unnamed(state, point, disk)
                && volume(state, &disk.disk).is_none_or(|volume| {
                    volume
                        .chain
                        .iter()
                        .filter(|layer| layer.is() == Is::Frozen)
                        .all(|layer| whole_layer(state, &disk_layer(&layer.layer)))
                })
        })
    };
    let memory = |taken: &proto::PointTaken| {
        taken.taken.as_ref().is_none_or(|made| {
            made.memory
                .iter()
                .flat_map(|region| region.layers.iter())
                .all(|layer| whole_layer(state, &memory_layer(layer)))
        })
    };
    let judged = false..=false;
    let made_ready: Vec<String> = state
        .table::<Points>()
        .by::<Unready>(judged)
        .filter(|point| {
            state
                .table::<Taken>()
                .get(&point.id)
                .is_some_and(|taken| taken.kept && memory(taken) && disks_whole(state, point))
        })
        .map(|point| point.id.clone())
        .collect();
    for id in &made_ready {
        state.update::<Points, _>(id, |point| point.ready = true);
    }
    let (points, taken) = (
        state.table::<Points>().clone(),
        state.table::<Taken>().clone(),
    );
    let held_ready = |disk: &String| {
        points
            .on::<ByDisk>(disk)
            .any(|point| point.ready && !(point.failed.is_some()) && taken.get(&point.id).is_some())
    };
    let disks = state.table::<Disks>();
    let ready_disks: Vec<String> = disks
        .by::<DiskSettling>(..)
        .chain(
            disks
                .by::<DiskByState>(DiskState::Failed..=DiskState::Failed)
                .filter(|disk| !disk.ready),
        )
        .filter(|disk| held_ready(&disk.id))
        .map(|disk| disk.id.clone())
        .collect();
    for id in ready_disks {
        if disk_at(state, &id).is_ok_and(|disk| !disk.ready) {
            update_disk(state, &id, |disk| disk.ready = true);
        }
    }
}

fn stop_hibernated(state: &mut State, machine: String) -> Applied {
    transitioned(
        state,
        proto::Transition {
            machine: machine.clone(),
            to: Phase::Stopped as i32,
            on: String::new(),
        },
    )?;
    change_machine(state, &machine, |machine| {
        machine.from = None;
        wanted(machine)
    })
}

#[cfg(test)]
mod hibernated_stop_tests;

#[cfg(test)]
mod given_up_tests;

#[cfg(test)]
mod stopped_in_hibernation_tests;

#[cfg(test)]
mod hibernation_called_off_tests;

/// Takes out what was taken of the points tied to `machine`, but for the
/// rows `kept` keeps.
fn drop_taken_of(
    state: &mut State,
    machine: &str,
    kept: impl Fn(&State, &proto::PointTaken) -> bool,
) {
    let read: &State = state;
    let gone: Vec<String> = read
        .table::<Taken>()
        .on::<ByMachine>(&String::from(machine))
        .filter(|known| !kept(read, known))
        .map(|known| known.point.clone())
        .collect();
    for point in gone {
        state.delete::<Taken>(&point);
    }
}

/// Takes out what was taken of `point` if it is tied to `machine`.
pub(super) fn drop_taken_tied(state: &mut State, point: &str, machine: &str) {
    let point = String::from(point);
    if state
        .table::<Taken>()
        .get(&point)
        .is_some_and(|known| known.machine == machine)
    {
        state.delete::<Taken>(&point);
    }
}

/// Drops what a called-off hibernation of `machine` took: every
/// point of it, kept or not, that no point or carried move names.
#[cfg(test)]
fn drop_hibernation(state: &mut State, machine: &str) {
    let dropped = drop_hibernated_taken(state, machine);
    let _ = change_machine(state, machine, |machine| {
        forget_dropped_from(machine, &dropped);
    });
}

/// Takes out what a machine's hibernation took that no point names and
/// nothing carries, and answers those points.
fn drop_hibernated_taken(state: &mut State, machine: &str) -> HashSet<String> {
    let dropped: HashSet<String> = state
        .table::<Taken>()
        .on::<ByMachine>(&String::from(machine))
        .filter(|known| {
            state.table::<Points>().get(&known.point).is_none() && !carries(state, &known.point)
        })
        .map(|known| known.point.clone())
        .collect();
    for point in &dropped {
        state.delete::<Taken>(point);
    }
    dropped
}

/// A machine no longer comes from a point its hibernation took and that
/// was taken out.
fn forget_dropped_from(machine: &mut proto::Placed, dropped: &HashSet<String>) {
    if machine
        .from
        .as_ref()
        .is_some_and(|from| dropped.contains(from))
    {
        machine.from = None;
    }
}

const STOPPED_FIRST: &str = "the machine was stopped before it could be hibernated";

/// Whether `from` names neither a point of the record nor a kept
/// hibernation: what a machine stopped in its own hibernation was to carry
/// on from, half made.
pub(crate) fn unkept_from(state: &State, from: &str) -> bool {
    let from = String::from(from);
    state.table::<Points>().get(&from).is_none()
        && !state
            .table::<Taken>()
            .get(&from)
            .is_some_and(|taken| taken.kept)
}

fn transitioned(state: &mut State, transition: proto::Transition) -> Applied {
    let to = transition.to();
    // From the eleventh rules a machine stopped while its own hibernation
    // was under way keeps no point to carry on from: the one its `from`
    // names is the hibernation's, half made: no point of the record and no
    // kept hibernation. A machine made from a point keeps it, to start from
    // it, and so does one made from a point that carries a kept hibernation.
    let from_unkept = to == Phase::Stopped
        && crate::rules::eleventh(state)
        && machine_at(state, &transition.machine)
            .ok()
            .and_then(|machine| machine.from.as_ref())
            .is_some_and(|from| unkept_from(state, from));
    let (woke, stopped_first, arrived, carried, through, open, disks, answer) =
        change_machine(state, &transition.machine, |machine| {
            let woke = machine.phase() == Phase::Hibernated
                && matches!(to, Phase::Running | Phase::Paused);
            if machine.phase == machine.wanted && to == Phase::Stopped {
                machine.set_wanted(to);
            }
            let short = machine.phase != machine.wanted;
            machine.set_phase(to);
            if short && machine.phase == machine.wanted {
                machine.waiting = None;
            }
            let stopped_first = (to == Phase::Stopped)
                .then(|| machine.wanted())
                .filter(|wanted| matches!(wanted, Phase::Hibernated | Phase::Paused));
            if stopped_first.is_some() {
                machine.set_wanted(Phase::Stopped);
                machine.waiting = None;
            }
            if stopped_first == Some(Phase::Hibernated) {
                machine.called_off = Some(proto::LastCalledOff {
                    doing: proto::Doing::Hibernation.into(),
                    why: String::from(STOPPED_FIRST),
                    at: None,
                });
            }
            if matches!(to, Phase::Hibernated | Phase::Stopped) {
                machine.moving = None;
            }
            if matches!(to, Phase::Hibernated | Phase::Stopped)
                && !matches!(machine.wanted(), Phase::Running | Phase::Paused)
            {
                machine.on = None;
            }
            if to == Phase::Stopped {
                machine.gently = None;
            }
            if matches!(to, Phase::Running | Phase::Paused) && !transition.on.is_empty() {
                machine.on = Some(transition.on.clone());
            }
            if matches!(to, Phase::Running | Phase::Paused | Phase::Stopped) {
                machine.arriving = None;
            }
            let arrived = matches!(to, Phase::Running | Phase::Paused)
                && machine.moving.is_some()
                && machine.moving == machine.on;
            let carried = machine.from.clone();
            if from_unkept {
                machine.from = None;
            }
            if arrived {
                machine.moving = None;
            }
            let through = (arrived || matches!(to, Phase::Stopped | Phase::Hibernated))
                && stopped_first != Some(Phase::Hibernated);
            if through {
                machine.called_off = None;
            }
            if arrived || (to == Phase::Running && machine.wanted() == Phase::Running) {
                machine.from = None;
            }
            let open = match to {
                Phase::Running | Phase::Paused => machine.on.clone(),
                Phase::Stopped | Phase::Hibernated => None,
            };
            let disks: HashSet<String> = blocks(machine.shape.as_ref())
                .map(|block| block.disk.clone())
                .collect();
            let answer = Answer::of(&*machine);
            (
                woke,
                stopped_first,
                arrived,
                carried,
                through,
                open,
                disks,
                answer,
            )
        })?;
    for disk in &disks {
        let unchanged = volume(state, disk)
            .is_none_or(|volume| volume.open == open && (open.is_none() || volume.held == open));
        if !unchanged {
            state.update::<Volumes, _>(&String::from(disk), |volume| {
                volume.open.clone_from(&open);
                if open.is_some() {
                    volume.held.clone_from(&open);
                }
            });
        }
    }
    if through {
        state.delete::<CallsOff>(&transition.machine);
    }
    if stopped_first == Some(Phase::Hibernated) {
        let times = times_called_off(state, &transition.machine);
        let Ok(_) = state.put::<CallsOff>(CallOff::new(
            transition.machine.clone(),
            proto::CalledOff {
                doing: proto::Doing::Hibernation.into(),
                why: String::from(STOPPED_FIRST),
                times,
                at: None,
            },
        ));
    }
    if matches!(to, Phase::Stopped | Phase::Hibernated) {
        forget_regions(state, &transition.machine);
    }
    if to == Phase::Stopped {
        drop_taken_of(state, &transition.machine, |state, known| {
            carries(state, &known.point)
        });
    }
    if arrived && let Some(point) = &carried {
        drop_taken_tied(state, point, &transition.machine);
    }
    if woke
        && let Some(point) = carried
        && !carries(state, &point)
    {
        drop_taken_tied(state, &point, &transition.machine);
        let kept = proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(point)),
        };
        pool::release(state, &[kept], pool::Release::Sealed);
    }
    settle_drains(state);
    Ok(answer)
}

#[cfg(test)]
mod collect_tests;
pub(crate) mod eleventh;
#[cfg(test)]
mod granted_set_tests;
pub mod lost;

mod holds_nothing;
mod reached;
#[cfg(test)]
mod reached_tests;

pub(crate) mod images;
pub mod made_empty;
mod order;
#[cfg(test)]
mod order_tests;
#[cfg(test)]
mod overlap_tests;
mod place;
/// What a worker is short of for a machine, as placement judges it: for the words a caller is told.
pub use place::{
    Reckoned, SHORTS_NAMED, Short, Under, reckon, short_of, short_of_whom, under_machine, why_short,
};

pub mod fabric;

pub mod architecture;
pub mod pin;

#[cfg(test)]
mod fabric_tests;
#[cfg(test)]
mod paused_unplug_tests;
mod registries;
mod room;
/// The size of the pieces the cluster hands a pool volume out in, one to a worker at a time.
pub use room::PIECE as POOL_PIECE;
pub use room::no_piece;
#[cfg(test)]
mod room_tests;
mod switch;
#[cfg(test)]
mod switch_tests;
pub use registries::{registry, registry_of};
#[cfg(test)]
mod registries_tests;

pub fn memory_given(state: &State, worker: &str) -> u64 {
    place::given_to(state, worker)
}

/// The size of the storage engine's segments, for a worker whose record of
/// the pool does not say it.
pub const SEGMENT: u64 = 64 << 20;

/// The segment size a worker's pieces are counted in: what its record says,
/// else what another worker's says, else [`SEGMENT`]. A record made when a
/// worker was first handed a piece, rather than from the stretches it named,
/// says nothing.
pub fn segment_of(state: &State, pool: &proto::WorkerPool) -> u64 {
    if pool.segment != 0 {
        return pool.segment;
    }
    state
        .table::<Pools>()
        .highest::<crate::state::BySegment>()
        .copied()
        .unwrap_or(SEGMENT)
}

/// How many places held or sealed lie in `stretches` (on `pool` alone when
/// given), each place listed counted once however many of the stretches it
/// lies in: the places in them read, no other.
pub fn taken_in(places: Segments<'_>, stretches: &[proto::PoolStretch], pool: Option<&str>) -> u64 {
    let mut spans: Vec<(&str, u64, u64)> = stretches
        .iter()
        .filter(|stretch| pool.is_none_or(|pool| stretch.pool == pool))
        .filter(|stretch| stretch.from < stretch.to)
        .map(|stretch| (stretch.pool.as_str(), stretch.from, stretch.to))
        .collect();
    spans.sort_unstable();
    let mut merged: Vec<(&str, u64, u64)> = Vec::with_capacity(spans.len());
    for (on, from, to) in spans {
        match merged.last_mut() {
            Some(last) if last.0 == on && from <= last.2 => last.2 = last.2.max(to),
            _ => merged.push((on, from, to)),
        }
    }
    merged
        .into_iter()
        .map(|(on, from, to)| u64::try_from(places.used_in(on, from, to)).unwrap_or(u64::MAX))
        .fold(0, u64::saturating_add)
}

pub fn pool_of(state: &State, worker: &str) -> Option<(u64, u64)> {
    let pool = state.table::<Pools>().get(&String::from(worker))?.pool();
    let total: u64 = pool
        .stretches
        .iter()
        .map(|stretch| stretch.to.saturating_sub(stretch.from))
        .fold(0, u64::saturating_add);
    let held = taken_in(state.segments(), &pool.stretches, None);
    let used = held.saturating_mul(segment_of(state, pool));
    Some((total, total.saturating_sub(used)))
}

#[cfg(test)]
pub(crate) mod held;

mod pool;
pub use pool::{Counts, Segments};
#[cfg(test)]
mod pool_tests;
pub(crate) mod public;
pub(crate) mod unchanged;
#[cfg(test)]
mod unchanged_tests;
mod waiting;
pub use waiting::{ATTEMPT_LASTS, WAITING_AT_MOST};
mod whole;
#[cfg(test)]
mod whole_tests;

pub use public::{proof_name, proving_left};

pub use public::{Block, covers, dns_name, under};

#[cfg(test)]
#[allow(deprecated, reason = "tests build and read agreed states whole")]
mod tests {
    use super::*;

    fn apply(state: &mut State, change: proto::Change) -> Outcome {
        apply_to(state, change)
    }

    fn images(state: &State) -> Vec<proto::ImageLayer> {
        state
            .table::<crate::state::Images>()
            .in_order()
            .cloned()
            .collect()
    }

    fn making(state: &State) -> Vec<proto::Making> {
        state
            .table::<crate::state::Makings>()
            .in_order()
            .cloned()
            .collect()
    }

    fn change(change: Change) -> proto::Change {
        proto::Change {
            change: Some(change),
        }
    }

    fn done<M: Message + Default>(outcome: Outcome) -> M {
        match outcome {
            Outcome::Done(answer) => answer.decode().unwrap(),
            Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
        }
    }

    fn refused(outcome: Outcome) -> Refusal {
        match outcome {
            Outcome::Done(answer) => panic!("done: {answer:?}"),
            Outcome::Refused(refusal) => refusal,
        }
    }

    fn named(name: &str) -> Option<model::Described> {
        Some(model::Described {
            name: Some(String::from(name)),
            ..Default::default()
        })
    }

    fn cluster() -> State {
        let mut state = State::default();
        done::<proto::Member>(apply(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: None,
            })),
        ));
        done::<model::Network>(apply_to(
            &mut state,
            change(Change::CreateNetwork(proto::CreateNetwork {
                extern_: None,
                own: None,
                id: String::from("n1"),
                made: None,
                described: named("lan"),
                range: None,
            })),
        ));
        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from("d1"),
                made: None,
                size: 1 << 30,
                described: named("root"),
                live: String::from("l1"),
                base: String::from("base"),
            })),
        ));
        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Ready(proto::ReadyDisk {
                    layer: String::new(),
                    disk: String::from("d1"),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            })),
        ));
        state
    }

    fn efi_machine(id: &str, disk: &str, address: &str) -> proto::Change {
        change(Change::CreateMachine(proto::CreateMachine {
            id: String::from(id),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from(disk),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: named("vm"),
            devices: vec![proto::NewDevice {
                kind: Some(proto::new_device::Kind::Net(proto::NewNet {
                    name: String::from("eth0"),
                    network: String::from("n1"),
                    address: String::from(address),
                    egress: None,
                    names: vec![String::from("db.backend.internal")],
                    pick_from: String::new(),
                    kept: Vec::new(),
                })),
            }],
            on: String::from("w1"),
        }))
    }

    fn transition(state: &mut State, machine: &str, to: Phase) {
        done::<proto::Placed>(apply(
            state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Transition(proto::Transition {
                    machine: String::from(machine),
                    to: to as i32,
                    on: String::new(),
                })),
                ..Default::default()
            })),
        ));
    }

    #[test]
    fn a_created_machine_is_stopped_wanted_running_on_its_worker() {
        let mut state = cluster();
        let placed: proto::Placed = done(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        assert_eq!(placed.phase(), Phase::Stopped);
        assert_eq!(placed.wanted(), Phase::Running);
        assert_eq!(placed.on.as_deref(), Some("w1"));
        assert_eq!(placed.name, "vm");
        assert_eq!(blocks(placed.shape.as_ref()).count(), 1);
        assert_eq!(held::machines(&state), vec![placed]);
    }

    #[test]
    fn a_refused_change_leaves_the_state_as_it_was() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        let before = state.clone();
        let refusal = refused(apply_to(
            &mut state,
            change(Change::RemoveDisk(proto::RemoveDisk {
                disk: String::from("d1"),
            })),
        ));
        assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
        assert_eq!(refusal.detail_type, "virtax.machine.DiskInUse");
        let detail: model::DiskInUse = refusal.decode().unwrap();
        assert_eq!(detail.machine, "m1");
        assert_eq!(state, before);
    }

    #[test]
    fn an_address_is_held_by_one_net() {
        let mut state = cluster();
        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from("d2"),
                made: None,
                size: 1,
                described: None,
                live: String::from("l2"),
                base: String::from("base"),
            })),
        ));
        apply_to(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Ready(proto::ReadyDisk {
                    layer: String::new(),
                    disk: String::from("d2"),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            })),
        );
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        let before = state.clone();
        let refusal = refused(apply_to(&mut state, efi_machine("m2", "d2", "10.1.0.2")));
        assert_eq!(refusal.detail_type, "virtax.machine.AddressTaken");
        assert_eq!(state, before);
    }

    #[test]
    fn a_disk_not_ready_cannot_be_a_block() {
        let mut state = cluster();
        apply_to(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from("d2"),
                made: None,
                size: 1,
                described: None,
                live: String::from("l2"),
                base: String::from("base"),
            })),
        );
        let refusal = refused(apply_to(&mut state, efi_machine("m1", "d2", "10.1.0.2")));
        assert_eq!(refusal.detail_type, "virtax.machine.NotReady");
    }

    #[test]
    fn wanted_phases_follow_the_operations() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        let machine = || String::from("m1");
        let pause = |state: &mut State| {
            apply(
                state,
                change(Change::PauseMachine(proto::PauseMachine {
                    machine: machine(),
                })),
            )
        };
        let wanted: proto::Wanted = done(pause(&mut state));
        assert_eq!(wanted.wanted(), Phase::Paused);
        let refusal = refused(pause(&mut state));
        assert_eq!(refusal.detail_type, "virtax.machine.WrongPhase");
        transition(&mut state, "m1", Phase::Paused);
        let wanted: proto::Wanted = done(apply_to(
            &mut state,
            change(Change::ResumeMachine(proto::ResumeMachine {
                machine: machine(),
            })),
        ));
        assert_eq!(wanted.wanted(), Phase::Running);
        transition(&mut state, "m1", Phase::Running);
        let wanted: proto::Wanted = done(apply_to(
            &mut state,
            change(Change::HibernateMachine(proto::HibernateMachine {
                machine: machine(),
            })),
        ));
        assert_eq!(wanted.wanted(), Phase::Hibernated);
        transition(&mut state, "m1", Phase::Hibernated);
        assert_eq!(held::machine(&state, 0).on, None);
        let wanted: proto::Wanted = done(apply_to(
            &mut state,
            change(Change::WakeMachine(proto::WakeMachine {
                machine: machine(),
                on: String::from("w1"),
            })),
        ));
        assert_eq!(wanted.wanted(), Phase::Running);
        assert_eq!(held::machine(&state, 0).on.as_deref(), Some("w1"));
    }

    #[test]
    fn a_machine_that_stops_by_itself_is_wanted_stopped() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        assert_eq!(listed_volumes(&state)[0].open.as_deref(), Some("w1"));
        transition(&mut state, "m1", Phase::Stopped);
        assert_eq!(held::machine(&state, 0).wanted(), Phase::Stopped);
        assert_eq!(listed_volumes(&state)[0].open, None);
    }

    #[test]
    fn a_machine_is_removed_once_stopped_and_its_disk_stays() {
        let mut state = cluster();
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        let remove = |state: &mut State| {
            apply(
                state,
                change(Change::RemoveMachine(proto::RemoveMachine {
                    machine: String::from("m1"),
                })),
            )
        };
        assert_eq!(
            refused(remove(&mut state)).detail_type,
            "virtax.machine.WrongPhase"
        );
        transition(&mut state, "m1", Phase::Running);
        apply_to(
            &mut state,
            change(Change::StopMachine(proto::StopMachine {
                machine: String::from("m1"),
                force: false,
                grace: 10,
            })),
        );
        transition(&mut state, "m1", Phase::Stopped);
        let gone: proto::Removed = done(remove(&mut state));
        assert_eq!(gone.removed, "m1");
        assert!(state.table::<Machines>().is_empty());
        assert_eq!(state.table::<Disks>().len(), 1);
        let gone: proto::Removed = done(apply_to(
            &mut state,
            change(Change::RemoveNetwork(proto::RemoveNetwork {
                network: String::from("n1"),
            })),
        ));
        assert_eq!(gone.removed, "n1");
    }

    #[test]
    fn a_network_with_nets_on_it_stays() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        let refusal = refused(apply_to(
            &mut state,
            change(Change::RemoveNetwork(proto::RemoveNetwork {
                network: String::from("n1"),
            })),
        ));
        assert_eq!(refusal.detail_type, "virtax.machine.NetworkInUse");
    }

    #[test]
    fn a_copy_shares_the_frozen_layers_and_takes_the_labels() {
        let mut state = cluster();
        apply_to(
            &mut state,
            change(Change::UpdateDisk(proto::UpdateDisk {
                disk: String::from("d1"),
                described: Some(model::Described {
                    labels: Some(model::Labels {
                        labels: HashMap::from([(String::from("env"), String::from("prod"))]),
                    }),
                    ..Default::default()
                }),
            })),
        );
        grant(&mut state, 0, &disk_layer("l1"));
        done::<proto::Noted>(report(&mut state, Reported::Whole(disk_layer("l1"))));
        let copy: model::Disk = done(apply_to(
            &mut state,
            change(Change::CopyDisk(proto::CopyDisk {
                id: String::from("d2"),
                made: None,
                disk: String::from("d1"),
                described: None,
                live: String::from("l3"),
                source_live: String::from("l2"),
            })),
        ));
        assert_eq!(copy.name, "");
        assert_eq!(copy.labels.get("env").map(String::as_str), Some("prod"));
        let chains: Vec<Vec<&str>> = listed_volumes(&state)
            .into_iter()
            .map(|volume| {
                volume
                    .chain
                    .iter()
                    .map(|layer| layer.layer.as_str())
                    .collect()
            })
            .collect();
        assert_eq!(
            chains,
            vec![vec!["base", "l1", "l2"], vec!["base", "l1", "l3"]]
        );
        let by = model::Matching {
            labels: HashMap::from([(String::from("env"), String::from("prod"))]),
            ..Default::default()
        };
        let disks: Vec<model::Disk> = state.table::<Disks>().in_order().cloned().collect();
        let found: Vec<&str> = matching(&disks, &by).map(|disk| disk.id.as_str()).collect();
        assert_eq!(found, vec!["d1", "d2"]);
    }

    #[test]
    fn a_capture_takes_the_facts_of_the_block_s_own_disk_second_in_blob_order() {
        let mut state = cluster();
        done::<model::Disk>(apply(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from("d2"),
                made: None,
                size: 3 << 30,
                described: named("data"),
                live: String::from("l2"),
                base: String::from("base2"),
            })),
        ));
        done::<model::Disk>(apply(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Ready(proto::ReadyDisk {
                    layer: String::new(),
                    disk: String::from("d2"),
                    size: 0,
                    says: None,
                })),
                ..Default::default()
            })),
        ));
        let order: Vec<&str> = state
            .table::<Disks>()
            .in_order()
            .map(|disk| disk.id.as_str())
            .collect();
        assert_eq!(order, ["d1", "d2"], "the machine's disk is the second");
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d2", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        done::<model::Point>(apply(
            &mut state,
            change(Change::CaptureMachine(proto::CaptureMachine {
                machine: String::from("m1"),
                point: String::from("p1"),
                made: None,
                described: None,
                disks: vec![proto::CapturedDisk {
                    name: String::from(BOOT_BLOCK),
                    disk: String::from("d9"),
                    live: String::from("l9"),
                }],
            })),
        ));
        let frozen = disk_at(&state, "d9").unwrap();
        assert_eq!(frozen.size, 3 << 30, "the size of d2, not of d1");
        assert!(frozen.frozen);
    }

    #[test]
    fn a_capture_freezes_the_disks_and_the_point_holds_them() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        let point: model::Point = done(apply_to(
            &mut state,
            change(Change::CaptureMachine(proto::CaptureMachine {
                machine: String::from("m1"),
                point: String::from("p1"),
                made: None,
                described: None,
                disks: vec![proto::CapturedDisk {
                    name: String::from(BOOT_BLOCK),
                    disk: String::from("d9"),
                    live: String::from("l2"),
                }],
            })),
        ));
        assert!(!point.ready);
        assert_eq!(point.disks[0].disk, "d9");
        let frozen = disk_at(&state, "d9").unwrap();
        assert!(frozen.frozen);
        let refusal = refused(apply_to(
            &mut state,
            change(Change::RemoveDisk(proto::RemoveDisk {
                disk: String::from("d9"),
            })),
        ));
        assert_eq!(refusal.detail_type, "virtax.machine.DiskHeld");
        let p1 = proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(String::from("p1"))),
        };
        for unbacked in [
            Reported::Kept(String::from("p1")),
            Reported::Whole(p1.clone()),
        ] {
            let refusal = refused(apply_to(
                &mut state,
                change(Change::Reported(proto::Reported {
                    reported: Some(unbacked),
                    ..Default::default()
                })),
            ));
            assert_eq!(refusal.detail_type, "virtax.cluster.Malformed");
            assert!(!state.table::<Points>().in_order().next().unwrap().ready);
        }
        done::<proto::Noted>(apply_to(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Granted(proto::reported::Granted {
                    runs: Vec::new(),
                    granted: Some(proto::Segment {
                        on: String::from("pool-a"),
                        at: 0,
                        r#use: None,
                    }),
                    to: Some(p1.clone()),
                    by: String::from("worker-0"),
                    also: Vec::new(),
                })),
                ..Default::default()
            })),
        ));
        done::<proto::Noted>(apply_to(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Whole(p1.clone())),
                ..Default::default()
            })),
        ));
        assert!(state.table::<Points>().in_order().next().unwrap().ready);
        assert_eq!(
            state
                .segments()
                .get(0)
                .and_then(|segment| segment.r#use.clone()),
            Some(proto::segment::Use::Sealed(proto::segment::Sealed {
                layer: Some(p1.clone()),
            }))
        );
        assert!(
            listed_layers(&state)
                .iter()
                .all(|layer| layer.layer.as_ref() != Some(&p1))
        );
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemovePoint(proto::RemovePoint {
                point: String::from("p1"),
            })),
        ));
        assert!(disk_at(&state, "d9").is_err());
        assert_eq!(
            state
                .segments()
                .get(0)
                .and_then(|segment| segment.r#use.clone()),
            Some(proto::segment::Use::Free(proto::segment::Free {}))
        );
        let refusal = refused(apply_to(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Granted(proto::reported::Granted {
                    runs: Vec::new(),
                    granted: Some(proto::Segment {
                        on: String::from("pool-a"),
                        at: 1,
                        r#use: None,
                    }),
                    to: Some(p1.clone()),
                    by: String::from("worker-0"),
                    also: Vec::new(),
                })),
                ..Default::default()
            })),
        ));
        assert_eq!(refusal.detail_type, "virtax.machine.NoSuchPoint");
    }

    fn segment(at: u64) -> proto::Segment {
        proto::Segment {
            on: String::from("pool-a"),
            at,
            r#use: None,
        }
    }

    fn grant(state: &mut State, at: u64, to: &proto::StoredLayerName) {
        done::<proto::Noted>(report(
            state,
            Reported::Granted(proto::reported::Granted {
                runs: Vec::new(),
                granted: Some(segment(at)),
                to: Some(to.clone()),
                by: String::from("w1"),
                also: Vec::new(),
            }),
        ));
    }

    fn use_of(state: &State, at: u64) -> Option<proto::segment::Use> {
        state
            .segments()
            .iter()
            .find(|known| known.at == at)
            .and_then(|known| known.r#use.clone())
    }

    fn is_free(state: &State, at: u64) -> bool {
        matches!(use_of(state, at), Some(proto::segment::Use::Free(_)))
    }

    #[test]
    fn a_layer_with_no_segment_is_never_whole() {
        let mut state = cluster();
        let refusal = refused(report(&mut state, Reported::Whole(disk_layer("base"))));
        assert_eq!(refusal.detail_type, "virtax.cluster.Malformed");
        assert!(
            listed_layers(&state)
                .iter()
                .any(|layer| layer.layer == Some(disk_layer("base")) && !layer.whole)
        );
        grant(&mut state, 0, &disk_layer("base"));
        done::<proto::Noted>(report(&mut state, Reported::Whole(disk_layer("base"))));
        assert!(matches!(
            use_of(&state, 0),
            Some(proto::segment::Use::Sealed(_))
        ));
    }

    #[test]
    fn removing_a_disk_frees_the_segments_of_the_layers_only_it_had() {
        let mut state = cluster();
        grant(&mut state, 0, &disk_layer("base"));
        done::<proto::Noted>(report(&mut state, Reported::Whole(disk_layer("base"))));
        grant(&mut state, 1, &disk_layer("l1"));
        done::<proto::Noted>(report(&mut state, Reported::Whole(disk_layer("l1"))));
        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::CopyDisk(proto::CopyDisk {
                id: String::from("d2"),
                made: None,
                disk: String::from("d1"),
                described: None,
                live: String::from("l3"),
                source_live: String::from("l2"),
            })),
        ));
        grant(&mut state, 2, &disk_layer("l2"));
        for disk in ["d1", "d2"] {
            done::<proto::Removed>(apply_to(
                &mut state,
                change(Change::RemoveDisk(proto::RemoveDisk {
                    disk: String::from(disk),
                })),
            ));
            let left = disk == "d1";
            assert_eq!(!is_free(&state, 0), left, "base after {disk}");
            assert_eq!(!is_free(&state, 1), left, "l1 after {disk}");
        }
        assert!(is_free(&state, 2));
        assert!(
            listed_layers(&state)
                .iter()
                .all(|layer| layer.layer != Some(disk_layer("base")))
        );
        grant(&mut state, 0, &disk_layer("again"));
    }

    #[test]
    fn a_point_removed_while_its_state_is_kept_frees_it_once_it_is_whole() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        done::<model::Point>(apply_to(
            &mut state,
            change(Change::CaptureMachine(proto::CaptureMachine {
                machine: String::from("m1"),
                point: String::from("p1"),
                made: None,
                described: None,
                disks: vec![proto::CapturedDisk {
                    name: String::from(BOOT_BLOCK),
                    disk: String::from("d9"),
                    live: String::from("l2"),
                }],
            })),
        ));
        let p1 = proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(String::from("p1"))),
        };
        grant(&mut state, 5, &p1);
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemovePoint(proto::RemovePoint {
                point: String::from("p1"),
            })),
        ));
        assert!(matches!(
            use_of(&state, 5),
            Some(proto::segment::Use::Held(_))
        ));
        done::<proto::Noted>(report(&mut state, Reported::Whole(p1.clone())));
        assert!(is_free(&state, 5));
        let refusal = refused(report(&mut state, Reported::Whole(p1)));
        assert_eq!(refusal.detail_type, "virtax.machine.NoSuchPoint");
    }

    fn hold(state: &mut State, node: &str, dns: Option<(&str, &str)>) {
        done::<proto::Noted>(apply(
            state,
            change(Change::HoldAddresses(proto::HoldAddresses {
                node: String::from(node),
                held: Vec::new(),
                dns: dns.map(|(address, name)| proto::Dns {
                    address: String::from(address),
                    name: String::from(name),
                }),
            })),
        ));
    }

    fn records_of<'a>(zone: &'a proto::Zone, name: &str) -> Vec<&'a proto::DnsRecord> {
        zone.records
            .iter()
            .filter(|record| record.name == name)
            .collect()
    }

    fn first_zone(state: &State) -> &proto::Zone {
        state
            .table::<crate::state::Zones>()
            .in_order()
            .next()
            .expect("a zone")
    }

    #[test]
    fn a_zones_name_servers_are_the_ingress_nodes_listeners() {
        let mut state = State::default();
        hold(
            &mut state,
            "ingress-0",
            Some(("109.94.97.83", "NS1.staging.virtax.dev.")),
        );
        let zone: proto::Zone = done(apply_to(
            &mut state,
            change(Change::CreateZone(proto::CreateZone {
                id: String::from("z1"),
                made: None,
                domain: String::from("staging.virtax.dev"),
                name_servers: vec![String::from("1.1.1.1")],
                described: None,
            })),
        ));
        assert_eq!(zone.name_servers, ["ns1.staging.virtax.dev"]);
        let records = records_of(&zone, "ns1.staging.virtax.dev");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].kind(), proto::RecordKind::A);
        assert_eq!(records[0].values, ["109.94.97.83"]);
        assert_eq!(records[0].by(), proto::dns_record::By::Cluster);

        hold(
            &mut state,
            "ingress-1",
            Some(("192.0.2.7", "ns2.example.net")),
        );
        assert_eq!(
            first_zone(&state).name_servers,
            ["ns1.staging.virtax.dev", "ns2.example.net"]
        );
        assert!(records_of(first_zone(&state), "ns2.example.net").is_empty());

        hold(
            &mut state,
            "ingress-0",
            Some(("109.94.97.84", "ns1.staging.virtax.dev")),
        );
        let records = records_of(first_zone(&state), "ns1.staging.virtax.dev");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].values, ["109.94.97.84"]);

        done::<proto::Member>(apply_to(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from("ingress-0"),
                at: String::from("10.0.0.2"),
                kind: proto::NodeKind::Ingress as i32,
                applies: None,
                has: None,
            })),
        ));
        done::<proto::Left>(apply_to(
            &mut state,
            change(Change::Leave(proto::LeaveNode {
                node: String::from("ingress-0"),
            })),
        ));
        assert_eq!(first_zone(&state).name_servers, ["ns2.example.net"]);
        assert!(records_of(first_zone(&state), "ns1.staging.virtax.dev").is_empty());

        hold(&mut state, "ingress-1", None);
        assert!(first_zone(&state).name_servers.is_empty());
    }

    fn written(state: &mut State, at: &mut u64, layer: &proto::StoredLayerName) {
        grant(state, *at, layer);
        *at += 1;
        done::<proto::Noted>(report(state, Reported::Whole(layer.clone())));
    }

    fn taken(state: &mut State, point: &str, memory: &str) {
        done::<proto::Noted>(report(
            state,
            Reported::Taken(proto::TakenHere {
                point: String::from(point),
                of: Some(proto::Taken {
                    memory: vec![proto::MemoryRegion {
                        at: 0,
                        size: 1 << 20,
                        layers: vec![String::from(memory)],
                    }],
                    disks: Vec::new(),
                }),
                machine: String::new(),
            }),
        ));
    }

    fn state_of(point: &str) -> proto::StoredLayerName {
        proto::StoredLayerName {
            name: Some(proto::stored_layer_name::Name::State(String::from(point))),
        }
    }

    fn captured(state: &mut State, machine: &str, point: &str, disk: &str, live: &str) {
        done::<model::Point>(apply(
            state,
            change(Change::CaptureMachine(proto::CaptureMachine {
                machine: String::from(machine),
                point: String::from(point),
                made: None,
                described: None,
                disks: vec![proto::CapturedDisk {
                    name: String::from(BOOT_BLOCK),
                    disk: String::from(disk),
                    live: String::from(live),
                }],
            })),
        ));
    }

    fn held(state: &State) -> Vec<String> {
        state
            .segments()
            .iter()
            .filter(|segment| !matches!(segment.r#use, Some(proto::segment::Use::Free(_))))
            .map(|segment| format!("{}:{:?}", segment.at, segment.r#use))
            .collect()
    }

    #[test]
    fn whatever_nothing_refers_to_any_more_is_freed_and_the_pool_ends_empty() {
        let mut state = cluster();
        let mut at = 0;
        written(&mut state, &mut at, &disk_layer("base"));
        grant(&mut state, at, &disk_layer("l1"));
        at += 1;
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);

        captured(&mut state, "m1", "p1", "d9", "l2");
        taken(&mut state, "p1", "m1.a");
        written(&mut state, &mut at, &state_of("p1"));
        written(&mut state, &mut at, &memory_layer("m1.a"));
        done::<proto::Noted>(report(&mut state, Reported::Whole(disk_layer("l1"))));
        grant(&mut state, at, &disk_layer("l2"));
        at += 1;

        captured(&mut state, "m1", "p2", "d10", "l3");
        taken(&mut state, "p2", "m1.b");
        grant(&mut state, at, &state_of("p2"));
        grant(&mut state, at + 1, &memory_layer("m1.b"));
        at += 2;
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemovePoint(proto::RemovePoint {
                point: String::from("p2"),
            })),
        ));
        assert!(
            !is_free(&state, at - 1),
            "a capture cut short is still being written"
        );
        done::<proto::Noted>(report(&mut state, Reported::Whole(memory_layer("m1.b"))));
        done::<proto::Noted>(report(&mut state, Reported::Whole(state_of("p2"))));
        assert!(is_free(&state, at - 1) && is_free(&state, at - 2));

        from_image(&mut state, "d5");
        done::<model::Disk>(resolve(&mut state, "d5", ALPINE));
        written(&mut state, &mut at, &disk_layer(ALPINE_LAYER));
        made(&mut state, "d5", &alpine_says());
        from_image(&mut state, "d6");
        assert!(done::<model::Disk>(resolve(&mut state, "d6", ALPINE)).ready);
        grant(&mut state, at, &disk_layer("d6-live"));
        at += 1;

        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::CreateDisk(proto::CreateDisk {
                id: String::from("d2"),
                made: None,
                size: 1 << 30,
                described: None,
                live: String::from("l4"),
                base: String::from("base2"),
            })),
        ));
        done::<model::Disk>(report(
            &mut state,
            Reported::Ready(proto::ReadyDisk {
                layer: String::new(),
                disk: String::from("d2"),
                size: 0,
                says: None,
            }),
        ));
        written(&mut state, &mut at, &disk_layer("base2"));
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m2", "d2", "10.1.0.3")));
        transition(&mut state, "m2", Phase::Running);
        done::<proto::Wanted>(apply_to(
            &mut state,
            change(Change::HibernateMachine(proto::HibernateMachine {
                machine: String::from("m2"),
            })),
        ));
        taken(&mut state, "m2.hibernate.1", "m2.a");
        written(&mut state, &mut at, &state_of("m2.hibernate.1"));
        written(&mut state, &mut at, &memory_layer("m2.a"));
        transition(&mut state, "m2", Phase::Hibernated);
        assert_eq!(
            state
                .table::<Taken>()
                .in_order()
                .filter(|known| known.machine == "m2")
                .count(),
            1
        );

        let stop = Change::StopMachine(proto::StopMachine {
            machine: String::from("m1"),
            force: false,
            grace: 0,
        });
        done::<proto::Wanted>(apply_to(&mut state, change(stop)));
        transition(&mut state, "m1", Phase::Stopped);
        for machine in ["m1", "m2"] {
            done::<proto::Removed>(apply_to(
                &mut state,
                change(Change::RemoveMachine(proto::RemoveMachine {
                    machine: String::from(machine),
                })),
            ));
        }
        assert!(
            state
                .table::<Taken>()
                .in_order()
                .all(|known| known.point == "p1")
        );
        assert!(
            !held(&state).is_empty(),
            "the point p1 still holds what it was taken with"
        );

        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemovePoint(proto::RemovePoint {
                point: String::from("p1"),
            })),
        ));
        for disk in ["d5", "d1", "d6", "d2"] {
            done::<proto::Removed>(apply_to(
                &mut state,
                change(Change::RemoveDisk(proto::RemoveDisk {
                    disk: String::from(disk),
                })),
            ));
        }
        assert_eq!(held(&state), Vec::<String>::new());
        assert!(images(&state).is_empty());
        assert!(state.table::<Taken>().is_empty());
        assert!(
            listed_layers(&state)
                .iter()
                .all(|layer| !layer.here.is_empty())
        );
        from_image(&mut state, "d7");
        let made_again: model::Disk = done(resolve(&mut state, "d7", ALPINE));
        assert!(!made_again.ready);
        assert_eq!(images(&state)[0].maker, "d7");
        assert_ne!(
            chain(&state, "d7")[0].0,
            ALPINE_LAYER,
            "a name is never used twice"
        );
    }

    #[test]
    fn a_kept_state_is_sealed_and_freed_with_its_point_also_when_kept_after_the_point_is_gone() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        captured(&mut state, "m1", "p1", "d9", "l2");
        taken(&mut state, "p1", "m1.a");
        grant(&mut state, 0, &state_of("p1"));
        done::<proto::Noted>(report(&mut state, Reported::Kept(String::from("p1"))));
        assert!(matches!(
            use_of(&state, 0),
            Some(proto::segment::Use::Sealed(_))
        ));
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemovePoint(proto::RemovePoint {
                point: String::from("p1"),
            })),
        ));
        assert!(is_free(&state, 0));

        captured(&mut state, "m1", "p2", "d10", "l3");
        taken(&mut state, "p2", "m1.b");
        grant(&mut state, 1, &state_of("p2"));
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemovePoint(proto::RemovePoint {
                point: String::from("p2"),
            })),
        ));
        assert!(matches!(
            use_of(&state, 1),
            Some(proto::segment::Use::Held(_))
        ));
        done::<proto::Noted>(report(&mut state, Reported::Kept(String::from("p2"))));
        assert!(is_free(&state, 1));
        let refusal = refused(report(&mut state, Reported::Kept(String::from("p2"))));
        assert_eq!(refusal.detail_type, "virtax.machine.NoSuchPoint");
    }

    fn whole(state: &State, layer: &str) -> bool {
        listed_layers(state)
            .iter()
            .any(|known| known.layer == Some(disk_layer(layer)) && known.whole)
    }

    #[test]
    fn a_copy_of_a_disk_never_written_has_no_empty_frozen_layer_and_its_machine_can_start() {
        let mut state = cluster();
        let mut at = 0;
        from_image(&mut state, "d5");
        done::<model::Disk>(resolve(&mut state, "d5", ALPINE));
        written(&mut state, &mut at, &disk_layer(ALPINE_LAYER));
        made(&mut state, "d5", &alpine_says());
        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::CopyDisk(proto::CopyDisk {
                id: String::from("d6"),
                made: None,
                disk: String::from("d5"),
                described: None,
                live: String::from("d6-live"),
                source_live: String::from("d5-live-2"),
            })),
        ));
        assert_eq!(
            chain(&state, "d6"),
            [
                (String::from(ALPINE_LAYER), Is::Frozen),
                (String::from("d6-live"), Is::Live)
            ]
        );
        assert_eq!(
            chain(&state, "d5"),
            [
                (String::from(ALPINE_LAYER), Is::Frozen),
                (String::from("d5-live-2"), Is::Live)
            ]
        );
        for (layer, is) in chain(&state, "d6") {
            if is == Is::Frozen {
                assert!(whole(&state, &layer), "{layer} is whole");
            }
        }
        let placed: proto::Placed = done(apply_to(&mut state, efi_machine("m9", "d6", "10.1.0.9")));
        assert_eq!(placed.id, "m9");
    }

    #[test]
    fn a_frozen_layer_nothing_was_written_to_is_recorded_empty_and_whole() {
        let mut state = cluster();
        let mut at = 0;
        from_image(&mut state, "d5");
        done::<model::Disk>(resolve(&mut state, "d5", ALPINE));
        written(&mut state, &mut at, &disk_layer(ALPINE_LAYER));
        made(&mut state, "d5", &alpine_says());
        let mut changed = volume(&state, "d5").unwrap().clone();
        changed.chain.last_mut().unwrap().set_is(Is::Frozen);
        changed.chain.push(chain_layer("d5-live-2", Is::Live));
        let Ok(_) = state.put::<Volumes>(changed);
        let empty = |layer: &str| Reported::Empty(String::from(layer));
        assert_eq!(
            refused(report(&mut state, empty(ALPINE_LAYER))).detail_type,
            "virtax.cluster.Malformed"
        );
        assert_eq!(
            refused(report(&mut state, empty("d5-live-2"))).detail_type,
            "virtax.cluster.Malformed"
        );
        done::<proto::Noted>(report(&mut state, empty("d5-live")));
        assert!(whole(&state, "d5-live"));
    }

    #[test]
    fn a_machine_moves_only_when_its_worker_says_so() {
        let mut state = cluster();
        done::<proto::Member>(apply_to(
            &mut state,
            change(Change::Join(proto::JoinNode {
                name: String::from("w2"),
                at: String::from("10.0.0.2"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: None,
            })),
        ));
        for worker in ["w1", "w2"] {
            done::<proto::Member>(apply_to(
                &mut state,
                change(Change::Health(proto::FoundHealth {
                    node: String::from(worker),
                    found: proto::Found::Alive as i32,
                })),
            ));
        }
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        transition(&mut state, "m1", Phase::Running);
        let on = held::machine(&state, 0).on.clone().unwrap();
        let other = if on == "w1" { "w2" } else { "w1" };
        let move_to = |to: &str| {
            change(Change::MoveMachine(proto::MoveMachine {
                machine: String::from("m1"),
                to: String::from(to),
                held_still_at_most: None,
                draining: String::new(),
            }))
        };
        let here: proto::Placed = done(apply_to(&mut state, move_to(&on)));
        assert_eq!(here.moving, None, "a move to where it is changes nothing");
        done::<proto::Wanted>(apply_to(
            &mut state,
            change(Change::PauseMachine(proto::PauseMachine {
                machine: String::from("m1"),
            })),
        ));
        transition(&mut state, "m1", Phase::Paused);
        let paused: proto::Placed = done(apply_to(&mut state, move_to(other)));
        assert_eq!(
            paused.moving.as_deref(),
            Some(other),
            "a paused machine is moved too"
        );
        done::<proto::Placed>(report(
            &mut state,
            Reported::Stayed(proto::reported::Stayed {
                machine: String::from("m1"),
                why: String::from("tried while paused"),
                doing: proto::Doing::Move.into(),
                at: None,
                point: String::new(),
            }),
        ));
        done::<proto::Wanted>(apply_to(
            &mut state,
            change(Change::ResumeMachine(proto::ResumeMachine {
                machine: String::from("m1"),
            })),
        ));
        transition(&mut state, "m1", Phase::Running);
        let asked: proto::Placed = done(apply_to(&mut state, move_to(other)));
        assert_eq!(asked.moving.as_deref(), Some(other));
        assert_eq!(
            asked.on.as_deref(),
            Some(on.as_str()),
            "a wish alone never moves it"
        );

        done::<proto::Placed>(report(
            &mut state,
            Reported::Stayed(proto::reported::Stayed {
                machine: String::from("m1"),
                why: String::from("the other worker is full"),
                doing: proto::Doing::Move.into(),
                at: None,
                point: String::new(),
            }),
        ));
        assert_eq!(held::machine(&state, 0).moving, None);
        assert_eq!(held::machine(&state, 0).on.as_deref(), Some(on.as_str()));
        assert_eq!(
            held::machine(&state, 0)
                .called_off
                .as_ref()
                .map(|off| (off.doing(), off.why.as_str())),
            Some((proto::Doing::Move, "the other worker is full"))
        );

        let asked_again: proto::Placed = done(apply_to(&mut state, move_to(other)));
        assert_eq!(
            asked_again.called_off, None,
            "a new move asked for is never shown beside the old call-off"
        );
        taken(&mut state, "m1.move.1", "m1.a");
        let moved: proto::Placed = done(report(
            &mut state,
            Reported::Moved(proto::reported::Moved {
                machine: String::from("m1"),
                to: String::from(other),
                from: String::from("m1.move.1"),
            }),
        ));
        assert_eq!(moved.on.as_deref(), Some(other));
        assert_eq!(moved.from.as_deref(), Some("m1.move.1"));
        assert_eq!(moved.phase(), Phase::Stopped);
        assert_eq!(moved.wanted(), Phase::Running);
        assert_eq!(volume(&state, "d1").unwrap().open.as_deref(), Some(other));
        assert!(
            state
                .table::<Taken>()
                .in_order()
                .any(|known| known.point == "m1.move.1" && known.machine == "m1")
        );

        done::<proto::Placed>(report(
            &mut state,
            Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::from(other),
            }),
        ));
        let running = &held::machine(&state, 0);
        assert_eq!(running.moving, None);
        assert_eq!(running.from, None);
        assert_eq!(running.on.as_deref(), Some(other));
        assert_eq!(
            running.called_off, None,
            "a move that goes through forgets the last call-off"
        );
        assert!(state.table::<CallsOff>().is_empty());
        assert!(
            state
                .table::<Taken>()
                .in_order()
                .all(|known| known.point != "m1.move.1")
        );
    }

    #[test]
    fn a_nets_names_are_kept_in_its_shape_and_replaced_whole() {
        let mut state = cluster();
        done::<proto::Placed>(apply(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        let names_of = |state: &State| -> Vec<String> {
            nets(held::machine(state, 0).shape.as_ref())
                .flat_map(|net| net.names.clone())
                .collect()
        };
        assert_eq!(names_of(&state), ["db.backend.internal"]);
        let set = |net: &str, names: &[&str]| {
            change(Change::SetNames(proto::SetNames {
                machine: String::from("m1"),
                net: String::from(net),
                names: names.iter().map(|name| String::from(*name)).collect(),
            }))
        };
        done::<proto::Placed>(apply_to(&mut state, set("eth0", &["db", "primary.db"])));
        assert_eq!(names_of(&state), ["db", "primary.db"]);
        assert_eq!(
            refused(apply_to(&mut state, set("eth9", &["db"]))).detail_type,
            "virtax.machine.NoSuchDevice"
        );
        done::<proto::Placed>(apply_to(&mut state, set("eth0", &[])));
        assert!(names_of(&state).is_empty());
    }

    #[test]
    fn an_image_made_again_after_its_only_disk_was_removed_is_made_under_a_new_name() {
        let mut state = cluster();
        let mut at = 0;
        from_image(&mut state, "d5");
        done::<model::Disk>(resolve(&mut state, "d5", ALPINE));
        written(&mut state, &mut at, &disk_layer(ALPINE_LAYER));
        made(&mut state, "d5", &alpine_says());
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemoveDisk(proto::RemoveDisk {
                disk: String::from("d5"),
            })),
        ));
        from_image(&mut state, "d6");
        let waiting: model::Disk = done(resolve(&mut state, "d6", ALPINE));
        assert!(!waiting.ready);
        assert_eq!(
            images(&state)[0].maker,
            "d6",
            "the new disk is told to make it"
        );
        let layer = chain(&state, "d6")[0].0.clone();
        assert_ne!(layer, ALPINE_LAYER, "a layer's name is never used twice");
        written(&mut state, &mut at, &disk_layer(&layer));
        let ready = made(&mut state, "d6", &alpine_says());
        assert!(ready.ready);
        from_image(&mut state, "d7");
        assert!(done::<model::Disk>(resolve(&mut state, "d7", ALPINE)).ready);
    }

    #[test]
    fn a_disk_stuck_on_a_layer_name_used_before_is_made_under_a_new_one() {
        let mut state = cluster();
        from_image(&mut state, "d9");
        done::<model::Disk>(resolve(&mut state, "d9", ALPINE));
        let old = "image-0123456789abcdef01234567-1";
        let mut changed = volume(&state, "d9").unwrap().clone();
        changed.chain[0].layer = String::from(old);
        let Ok(_) = state.put::<Volumes>(changed);
        let mut image = images(&state)[0].clone();
        image.layer = String::from(old);
        let Ok(_) = state.put::<crate::state::Images>(image);
        done::<proto::Noted>(report(
            &mut state,
            Reported::Here(proto::reported::Here {
                here: String::from("anything"),
                on: String::from("w1"),
            }),
        ));
        let renamed = chain(&state, "d9")[0].0.clone();
        assert_ne!(renamed, old);
        assert_eq!(images(&state)[0].layer, renamed);
        assert_eq!(images(&state)[0].maker, "d9");
        assert!(!images(&state)[0].made);
    }

    #[test]
    fn too_long_a_name_is_over_the_limit() {
        let mut state = State::default();
        let refusal = refused(apply(
            &mut state,
            change(Change::CreateNetwork(proto::CreateNetwork {
                extern_: None,
                own: None,
                id: String::from("n1"),
                made: None,
                described: named(&"x".repeat(LIMITS.name + 1)),
                range: None,
            })),
        ));
        assert_eq!(refusal.code(), tonic::Code::InvalidArgument);
        let detail: model::OverLimit = refusal.decode().unwrap();
        assert_eq!(detail.what(), model::over_limit::What::Name);
        assert!(state.table::<Networks>().is_empty());
    }

    #[test]
    fn a_worker_drains_once_its_machines_are_gone_and_then_leaves() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(&mut state, efi_machine("m1", "d1", "10.1.0.2")));
        let member: proto::Member = done(apply_to(
            &mut state,
            change(Change::Drain(proto::DrainNode {
                node: String::from("w1"),
            })),
        ));
        assert_eq!(member.membership(), proto::Membership::Draining);
        let leave = |state: &mut State| {
            apply(
                state,
                change(Change::Leave(proto::LeaveNode {
                    node: String::from("w1"),
                })),
            )
        };
        assert_eq!(
            refused(leave(&mut state)).detail_type,
            "virtax.cluster.NotDrained"
        );
        transition(&mut state, "m1", Phase::Running);
        apply_to(
            &mut state,
            change(Change::HibernateMachine(proto::HibernateMachine {
                machine: String::from("m1"),
            })),
        );
        transition(&mut state, "m1", Phase::Hibernated);
        assert_eq!(
            crate::state::members::member_at(&state, 0).membership(),
            proto::Membership::Drained
        );
        let left: proto::Left = done(leave(&mut state));
        assert_eq!(left.left, "w1");
    }

    #[test]
    fn a_secret_in_use_stays() {
        let mut state = State::default();
        done::<model::SecretStore>(apply(
            &mut state,
            change(Change::CreateStore(proto::CreateStore {
                id: String::from("s1"),
                made: None,
                sealed: HashMap::from([(String::from("token"), vec![1, 2, 3])]),
                described: None,
            })),
        ));
        let secret = model::SecretRef {
            store: String::from("s1"),
            name: String::from("token"),
        };
        held::put(
            &mut state,
            proto::Placed {
                id: String::from("m1"),
                inside: Some(model::Inside {
                    environment: Some(model::Environment {
                        env: HashMap::from([(
                            String::from("TOKEN"),
                            model::EnvValue {
                                env_value: Some(model::env_value::EnvValue::Secret(secret.clone())),
                            },
                        )]),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let refusal = refused(apply_to(
            &mut state,
            change(Change::RemoveSecret(proto::RemoveSecret {
                secret: Some(secret.clone()),
            })),
        ));
        assert_eq!(refusal.detail_type, "virtax.machine.SecretInUse");
        let refusal = refused(apply_to(
            &mut state,
            change(Change::RemoveStore(proto::RemoveStore {
                store: String::from("s1"),
            })),
        ));
        assert_eq!(refusal.detail_type, "virtax.machine.StoreInUse");
        let kept = state
            .table::<Stores>()
            .get(&String::from("s1"))
            .expect("the store stays");
        assert_eq!(store_of(kept).secrets, vec![String::from("token")]);
        assert!(
            kept.sealed.get("token").map(Vec::as_slice) == Some(&[1, 2, 3][..]),
            "the secret's sealed value stays"
        );
    }

    #[test]
    fn a_key_is_seen_only_by_its_person() {
        let mut state = State::default();
        done::<proto::ApiKey>(apply(
            &mut state,
            change(Change::CreateKey(proto::CreateKey {
                id: String::from("k1"),
                of: String::from("ann"),
                made: None,
                expires: None,
                described: named("ci"),
                hash: vec![9],
            })),
        ));
        let revoke = |state: &mut State, of: &str| {
            apply(
                state,
                change(Change::RevokeKey(proto::RevokeKey {
                    key: String::from("k1"),
                    of: String::from(of),
                })),
            )
        };
        assert_eq!(
            state
                .table::<Keys>()
                .get(&String::from("k1"))
                .map(|kept| kept.hash.clone()),
            Some(vec![9])
        );
        assert_eq!(
            refused(revoke(&mut state, "bob")).detail_type,
            "virtax.cluster.NoSuchKey"
        );
        let revoked: proto::Revoked = done(revoke(&mut state, "ann"));
        assert_eq!(revoked.revoked, "k1");
        assert!(state.table::<Keys>().is_empty());
    }

    #[test]
    fn a_second_key_of_one_hash_is_refused() {
        let mut state = State::default();
        let key = |id: &str| {
            change(Change::CreateKey(proto::CreateKey {
                id: String::from(id),
                of: String::from("ann"),
                made: None,
                expires: None,
                described: named("ci"),
                hash: vec![9],
            }))
        };
        done::<proto::ApiKey>(apply(&mut state, key("k1")));
        let _ = refused(apply(&mut state, key("k2")));
        assert_eq!(state.table::<Keys>().len(), 1);
    }

    #[test]
    fn a_disk_from_an_image_is_made_then_ready_and_its_copies_keep_what_it_says() {
        let mut state = State::default();
        let disk: model::Disk = done(apply(
            &mut state,
            change(Change::DiskFromImage(proto::DiskFromImage {
                id: String::from("d1"),
                made: None,
                image: String::from("alpine"),
                credentials: None,
                described: None,
                live: String::from("l1"),
                ..Default::default()
            })),
        ));
        assert!(!disk.ready);
        assert_eq!(making(&state).len(), 1);
        let says = model::ImageSays {
            image: String::from("alpine"),
            command: vec![String::from("/bin/sh")],
            ..Default::default()
        };
        let ready: model::Disk = done(apply_to(
            &mut state,
            change(Change::Reported(proto::Reported {
                reported: Some(Reported::Ready(proto::ReadyDisk {
                    layer: String::new(),
                    disk: String::from("d1"),
                    size: 4096,
                    says: Some(says.clone()),
                })),
                ..Default::default()
            })),
        ));
        assert!(ready.ready);
        assert_eq!(ready.size, 4096);
        assert_eq!(listed_volumes(&state)[0].size, 4096);
        assert!(making(&state).is_empty());
        let copy: model::Disk = done(apply_to(
            &mut state,
            change(Change::CopyDisk(proto::CopyDisk {
                id: String::from("d2"),
                made: None,
                disk: String::from("d1"),
                described: None,
                live: String::from("l3"),
                source_live: String::from("l2"),
            })),
        ));
        assert_eq!(copy.says, Some(says));
    }

    const ALPINE: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const ALPINE_LAYER: &str = "image-0123456789abcdef01234567-n1";

    fn from_image(state: &mut State, id: &str) -> model::Disk {
        done(apply(
            state,
            change(Change::DiskFromImage(proto::DiskFromImage {
                id: String::from(id),
                made: None,
                image: String::from("alpine:3.20"),
                credentials: None,
                described: None,
                live: format!("{id}-live"),
                ..Default::default()
            })),
        ))
    }

    fn resolve(state: &mut State, disk: &str, digest: &str) -> Outcome {
        report(
            state,
            Reported::Resolved(proto::reported::Resolved {
                disk: String::from(disk),
                digest: String::from(digest),
            }),
        )
    }

    fn made(state: &mut State, disk: &str, says: &model::ImageSays) -> model::Disk {
        done(report(
            state,
            Reported::Ready(proto::ReadyDisk {
                layer: String::new(),
                disk: String::from(disk),
                size: 4096,
                says: Some(says.clone()),
            }),
        ))
    }

    fn failed_to_make(state: &mut State, disk: &str) -> model::Disk {
        done(report(
            state,
            Reported::Failed(proto::reported::Failed {
                failed: String::from(disk),
                why: String::from("the registry went away"),
            }),
        ))
    }

    fn disk<'a>(state: &'a State, id: &str) -> &'a model::Disk {
        disk_at(state, id).unwrap()
    }

    fn chain(state: &State, id: &str) -> Vec<(String, Is)> {
        volume(state, id)
            .unwrap()
            .chain
            .iter()
            .map(|layer| (layer.layer.clone(), layer.is()))
            .collect()
    }

    fn alpine_says() -> model::ImageSays {
        model::ImageSays {
            image: String::from("alpine:3.20"),
            command: vec![String::from("/bin/sh")],
            ..Default::default()
        }
    }

    #[test]
    fn an_image_layer_is_named_by_the_digest_and_made_once_for_every_disk_of_it() {
        let mut state = State::default();
        let first = from_image(&mut state, "d1");
        assert!(!first.ready);
        assert_eq!(chain(&state, "d1"), [(String::from("d1-live"), Is::Live)]);
        from_image(&mut state, "d2");
        done::<model::Disk>(resolve(&mut state, "d1", ALPINE));
        done::<model::Disk>(resolve(&mut state, "d2", ALPINE));
        assert_eq!(
            chain(&state, "d2"),
            [
                (String::from(ALPINE_LAYER), Is::Frozen),
                (String::from("d2-live"), Is::Live)
            ]
        );
        assert_eq!(images(&state).len(), 1);
        assert_eq!(images(&state)[0].layer, ALPINE_LAYER);
        assert_eq!(images(&state)[0].maker, "d1");
        assert_eq!(making(&state)[1].digest, ALPINE);

        let says = alpine_says();
        assert!(made(&mut state, "d1", &says).ready);
        assert!(making(&state).is_empty());
        let waited = disk(&state, "d2");
        assert!(waited.ready);
        assert_eq!(waited.size, 4096);
        assert_eq!(waited.says, Some(says.clone()));
        assert!(images(&state)[0].made);
        assert!(images(&state)[0].maker.is_empty());

        from_image(&mut state, "d3");
        let later: model::Disk = done(resolve(&mut state, "d3", ALPINE));
        assert!(later.ready);
        assert_eq!(later.size, 4096);
        assert_eq!(later.says, Some(says));
        assert!(making(&state).is_empty());
        assert_eq!(listed_volumes(&state)[2].size, 4096);
    }

    #[test]
    fn a_resolved_report_is_taken_once_and_a_bad_or_other_digest_is_refused() {
        let mut state = State::default();
        from_image(&mut state, "d1");
        let refusal = refused(resolve(&mut state, "d1", "sha256:abc"));
        assert_eq!(refusal.detail_type, "virtax.cluster.Malformed");
        let refusal = refused(resolve(&mut state, "d1", &ALPINE.to_uppercase()));
        assert_eq!(refusal.detail_type, "virtax.cluster.Malformed");
        done::<model::Disk>(resolve(&mut state, "d1", ALPINE));
        let before = state.clone();
        done::<model::Disk>(resolve(&mut state, "d1", ALPINE));
        assert_eq!(state, before);
        let other = ALPINE.replace("0123", "4567");
        let refusal = refused(resolve(&mut state, "d1", &other));
        assert_eq!(refusal.detail_type, "virtax.cluster.Malformed");
        made(&mut state, "d1", &alpine_says());
        let before = state.clone();
        done::<model::Disk>(resolve(&mut state, "d1", ALPINE));
        assert_eq!(state, before);
        refused(resolve(&mut state, "d1", &other));
    }

    #[test]
    fn a_maker_that_fails_gives_the_layer_up_and_the_next_disk_makes_a_new_one() {
        let mut state = State::default();
        from_image(&mut state, "d1");
        from_image(&mut state, "d2");
        done::<model::Disk>(resolve(&mut state, "d1", ALPINE));
        done::<model::Disk>(resolve(&mut state, "d2", ALPINE));
        let failed = failed_to_make(&mut state, "d1");
        assert_eq!(failed.failed.as_deref(), Some("the registry went away"));
        let waited = disk(&state, "d2");
        assert!(!waited.ready);
        assert!(
            waited
                .failed
                .as_deref()
                .is_some_and(|why| why.ends_with("the registry went away"))
        );
        assert!(making(&state).is_empty());
        assert!(images(&state).is_empty());

        from_image(&mut state, "d3");
        done::<model::Disk>(resolve(&mut state, "d3", ALPINE));
        assert_eq!(images(&state)[0].maker, "d3");
        assert_eq!(
            chain(&state, "d3")[0].0,
            "image-0123456789abcdef01234567-n3"
        );
    }

    #[test]
    fn an_unreadable_layer_is_made_again_and_its_disks_say_to_be_made_again() {
        let mut state = cluster();
        from_image(&mut state, "d2");
        done::<model::Disk>(resolve(&mut state, "d2", ALPINE));
        made(&mut state, "d2", &alpine_says());
        done::<model::Disk>(apply_to(
            &mut state,
            change(Change::CopyDisk(proto::CopyDisk {
                id: String::from("d3"),
                made: None,
                disk: String::from("d2"),
                described: None,
                live: String::from("d3-live"),
                source_live: String::from("d2-live-2"),
            })),
        ));
        done::<proto::Noted>(report(
            &mut state,
            Reported::Unreadable(proto::reported::Unreadable {
                layer: String::from(ALPINE_LAYER),
                why: String::from("two first segments"),
            }),
        ));
        for broken in ["d2", "d3"] {
            assert!(
                disk(&state, broken)
                    .failed
                    .as_deref()
                    .is_some_and(|why| why.contains("remove the disk and make it again")),
                "{broken}"
            );
        }
        assert_eq!(disk(&state, "d1").failed, None);
        let refusal = refused(apply_to(&mut state, efi_machine("m1", "d2", "10.1.0.2")));
        assert_eq!(refusal.detail_type, "virtax.machine.NeverReady");
        assert!(images(&state).is_empty());

        let before = state.clone();
        done::<proto::Noted>(report(
            &mut state,
            Reported::Unreadable(proto::reported::Unreadable {
                layer: String::from(ALPINE_LAYER),
                why: String::from("two first segments"),
            }),
        ));
        assert_eq!(state, before);

        from_image(&mut state, "d4");
        let new: model::Disk = done(resolve(&mut state, "d4", ALPINE));
        assert!(!new.ready);
        assert_eq!(images(&state)[0].maker, "d4");
        assert_eq!(
            chain(&state, "d4")[0].0,
            "image-0123456789abcdef01234567-n3"
        );
    }

    #[test]
    fn removing_the_disk_that_makes_a_layer_hands_the_making_to_one_that_waits() {
        let mut state = State::default();
        from_image(&mut state, "d1");
        from_image(&mut state, "d2");
        done::<model::Disk>(resolve(&mut state, "d1", ALPINE));
        done::<model::Disk>(resolve(&mut state, "d2", ALPINE));
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemoveDisk(proto::RemoveDisk {
                disk: String::from("d1"),
            })),
        ));
        assert_eq!(images(&state)[0].maker, "d2");
        made(&mut state, "d2", &alpine_says());
        assert!(disk(&state, "d2").ready);
        assert!(images(&state)[0].made);
    }

    #[test]
    fn a_session_is_kept_until_it_signs_out() {
        let mut state = State::default();
        done::<proto::Started>(apply(
            &mut state,
            change(Change::StartSession(proto::StartSession {
                person: Some(proto::Person {
                    id: String::from("ann"),
                    email: String::from("ann@example.com"),
                    name: None,
                }),
                hash: vec![7],
                until: None,
            })),
        ));
        assert_eq!(state.table::<crate::state::Sessions>().len(), 1);
        let out: proto::SignedOut = done(apply_to(
            &mut state,
            change(Change::SignOut(proto::SignOut {
                person: String::from("ann"),
                hash: vec![7],
            })),
        ));
        assert_eq!(out.signed_out, "ann");
        assert!(state.table::<crate::state::Sessions>().is_empty());
    }

    fn report(state: &mut State, reported: Reported) -> Outcome {
        apply(
            state,
            change(Change::Reported(proto::Reported {
                reported: Some(reported),
                ..Default::default()
            })),
        )
    }

    #[test]
    fn a_segment_is_granted_only_while_it_is_free() {
        let mut state = cluster();
        let grant = |by: &str| {
            Reported::Granted(proto::reported::Granted {
                runs: Vec::new(),
                granted: Some(proto::Segment {
                    on: String::from("pool-0"),
                    at: 7,
                    r#use: None,
                }),
                to: Some(disk_layer("l1")),
                by: String::from(by),
                also: Vec::new(),
            })
        };
        done::<proto::Noted>(report(&mut state, grant("w1")));
        let taken = refused(report(&mut state, grant("w2")));
        assert_eq!(taken.detail_type, "virtax.cluster.SegmentTaken");
        assert_eq!(taken.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn a_command_that_ended_leaves_its_machine_wanted_stopped_and_regions_are_kept() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(
            &mut state,
            change(Change::CreateMachine(proto::CreateMachine {
                id: String::from("m1"),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Oci(Box::new(model::FromOci {
                        interrupt_controller: None,
                        disk: String::from("d1"),
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 1 << 30,
                            most: None,
                        }),
                        inside: Some(model::Inside {
                            run: Some(model::Run {
                                command: vec![String::from("true")],
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                    }))),
                }),
                described: None,
                devices: Vec::new(),
                on: String::from("w1"),
            })),
        ));
        done::<proto::Noted>(report(
            &mut state,
            Reported::Regions(proto::Regions {
                machine: String::from("m1"),
                are: vec![proto::MemoryRegion {
                    at: 0,
                    size: 1 << 30,
                    layers: vec![String::from("mem-1")],
                }],
                ..Default::default()
            }),
        ));
        assert_eq!(state.table::<Regions>().len(), 1);
        let ended = done::<proto::Placed>(report(
            &mut state,
            Reported::Ended(proto::Ended {
                machine: String::from("m1"),
                how: Some(proto::ended::How::Code(3)),
            }),
        ));
        assert_eq!(ended.wanted(), Phase::Stopped);
        assert_eq!(ended.ended, Some(proto::placed::Ended::Code(3)));
    }
    #[test]
    fn a_machine_whose_worker_is_dead_is_removed_without_waiting_for_it() {
        let mut state = cluster();
        done::<proto::Placed>(apply_to(
            &mut state,
            change(Change::CreateMachine(proto::CreateMachine {
                id: String::from("m1"),
                made: None,
                start: Some(model::Start {
                    from: Some(model::start::From::Oci(Box::new(model::FromOci {
                        interrupt_controller: None,
                        disk: String::from("d1"),
                        size: Some(model::Size {
                            cpus: 1,
                            memory: 1 << 30,
                            most: None,
                        }),
                        inside: Some(model::Inside {
                            run: Some(model::Run {
                                command: vec![String::from("true")],
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                    }))),
                }),
                described: None,
                devices: Vec::new(),
                on: String::from("w1"),
            })),
        ));
        done::<proto::Placed>(report(
            &mut state,
            Reported::Transition(proto::Transition {
                machine: String::from("m1"),
                to: Phase::Running as i32,
                on: String::new(),
            }),
        ));
        done::<proto::Wanted>(apply_to(
            &mut state,
            change(Change::StopMachine(proto::StopMachine {
                machine: String::from("m1"),
                force: true,
                grace: 0,
            })),
        ));
        let waiting = refused(apply_to(
            &mut state,
            change(Change::RemoveMachine(proto::RemoveMachine {
                machine: String::from("m1"),
            })),
        ));
        assert_eq!(waiting.detail_type, "virtax.machine.WrongPhase");
        done::<proto::Member>(apply_to(
            &mut state,
            change(Change::Health(proto::FoundHealth {
                node: String::from("w1"),
                found: proto::Found::Dead as i32,
            })),
        ));
        done::<proto::Removed>(apply_to(
            &mut state,
            change(Change::RemoveMachine(proto::RemoveMachine {
                machine: String::from("m1"),
            })),
        ));
        assert!(state.table::<Machines>().is_empty());
    }
}
