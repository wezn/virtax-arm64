use serde_json::json;
use virtax::{Client, Doing, Machine, NodeName, Phase};
use virtax_client::api::cluster::{self as cluster_api, event::What, machine_called_off};
use virtax_client::api::followed_again::FollowedAgain;

use crate::failure::{Class, Failure};
use crate::json::Json;
use crate::out::{Out, Status, View};

type Cluster = cluster_api::cluster_client::ClusterClient<virtax_client::Link>;

/// What a wait ends at: a phase, or a move that has landed.
#[derive(Clone)]
pub enum Until {
    Phase(Phase),
    /// A move, as its answer said it: from the worker the machine was on, to
    /// the one it was going to (`None` when the answer did not say).
    Moved {
        from: Option<NodeName>,
        to: Option<NodeName>,
    },
}

/// The cluster's events, followed from before the operation is asked for so that none is missed: about one machine,
/// or about every machine until the one asked for is known (a machine being made has no id before it is made).
pub struct Following {
    client: Client,
    cluster: Cluster,
    machine: String,
    /// None while the events could not be followed again: the machine is read meanwhile, and they are tried again at
    /// each next.
    events: Option<Box<tonic::Streaming<cluster_api::Event>>>,
    followed: FollowedAgain,
}

/// How long the operation waits for its stream of events to have started; it is asked for only once the stream has.
/// Control fixes where a stream begins when it starts it, so everything from then on is in it, the call-off of what
/// is asked included; asked for before, what is done before the stream starts would be told to no one, and a read
/// cannot tell a call-off from the one before it. A stream that does not start in time fails the wait, nothing asked.
const STARTED_WITHIN: std::time::Duration = std::time::Duration::from_secs(10);

/// How often a wait reads the machine although no event about it came, as the SDKs do: a read that answered from
/// before the last event (one control node can tell of a change a moment before another, which the reads go to,
/// shows it) or a stream lost unseen then holds the wait up only until the next read.
const READ_EVERY: std::time::Duration = std::time::Duration::from_secs(3);

pub async fn follow(client: &Client, machine: &str) -> Result<Following, Failure> {
    let cluster = client.services().cluster.clone();
    Ok(Following {
        client: client.clone(),
        events: Some(start(&cluster, Some(machine)).await?),
        cluster,
        machine: machine.to_owned(),
        followed: FollowedAgain::default(),
    })
}

/// Every machine's events, for a wait whose machine is known only once it is asked for.
pub async fn follow_all(client: &Client) -> Result<Following, Failure> {
    let cluster = client.services().cluster.clone();
    Ok(Following {
        client: client.clone(),
        events: Some(start(&cluster, None).await?),
        cluster,
        machine: String::new(),
        followed: FollowedAgain::default(),
    })
}

async fn start(
    cluster: &Cluster,
    machine: Option<&str>,
) -> Result<Box<tonic::Streaming<cluster_api::Event>>, Failure> {
    let mut cluster = cluster.clone();
    let request = cluster_api::EventsRequest {
        after: None,
        follow: Some(true),
        machine: machine.map(str::to_owned),
        node: None,
    };
    match tokio::time::timeout(STARTED_WITHIN, cluster.events(request)).await {
        Ok(opened) => Ok(Box::new(opened?.into_inner())),
        Err(_) => Err(Failure::unavailable(
            "the cluster's events did not start within 10 s, so nothing was asked; ask again, or ask without waiting",
        )),
    }
}

/// How long the events wait before they are followed again after they ended or broke, as in the SDKs.
const FOLLOWED_AGAIN: std::time::Duration = std::time::Duration::from_millis(250);

/// The events followed again a moment after they ended or broke, from `after`; none when that fails, and the wait
/// goes on by reading, as the SDKs' waits do.
async fn open(
    cluster: &mut Cluster,
    machine: Option<&str>,
    after: Option<u64>,
) -> Option<Box<tonic::Streaming<cluster_api::Event>>> {
    tokio::time::sleep(FOLLOWED_AGAIN).await;
    let request = cluster_api::EventsRequest {
        after,
        follow: Some(true),
        machine: machine.map(str::to_owned),
        node: None,
    };
    match tokio::time::timeout(STARTED_WITHIN, cluster.events(request)).await {
        Ok(Ok(opened)) => Some(Box::new(opened.into_inner())),
        Ok(Err(_)) | Err(_) => None,
    }
}

/// A machine once it is where it was asked to be.
pub struct Arrived(pub Machine);

impl Arrived {
    pub fn json(&self) -> Json {
        let mut answer = json!({ "machine": self.0.id.as_str(), "phase": self.0.phase.as_str() });
        if let Some(on) = &self.0.on {
            answer["on"] = on.as_str().into();
        }
        Json::from(answer)
    }

    pub fn phase_view(&self) -> View {
        View::Text(format!("The machine {} is {}.", self.0.id, self.0.phase))
    }

    pub fn on_view(&self) -> View {
        View::Text(format!(
            "The machine {} is on {}.",
            self.0.id,
            self.0.on.as_ref().map_or("no worker", |on| on.as_str())
        ))
    }
}

impl Until {
    /// Whether a call-off of `doing` ends this wait: what it waits for,
    /// and for running also the run of a machine whose vmm ended by a fault
    /// before the wait saw it running.
    fn called_off_by(&self, doing: Doing) -> bool {
        match self {
            Self::Moved { .. } => doing == Doing::Move,
            Self::Phase(Phase::Hibernated) => doing == Doing::Hibernation,
            Self::Phase(Phase::Running) => matches!(doing, Doing::Start | Doing::Run),
            Self::Phase(_) => false,
        }
    }
}

fn arrived(machine: &Machine, until: &Until) -> bool {
    match until {
        Until::Phase(wanted) => machine.phase == *wanted,
        Until::Moved { .. } => {
            machine.moving.is_none()
                && machine.arriving.is_none()
                && matches!(machine.phase, Phase::Running | Phase::Paused)
        }
    }
}

/// What the next event says of the machine.
enum Next {
    About,
    /// It moved to this worker: put there at the switch of a move.
    Moved(String),
    /// What was asked of it was called off: which of its operations, and
    /// the failure that says so.
    CalledOff(Doing, Failure),
}

/// Whether a read shows the move to `to` landed: the machine on `to` and no longer arriving there, so that the move
/// can no longer be undone, whether or not a later move takes it on from there; or already arriving elsewhere from
/// `to`, which it can only be once it had landed there.
fn landed(machine: &Machine, to: &NodeName) -> bool {
    let there = machine.on.as_ref() == Some(to) && machine.arriving.is_none();
    there || machine.arriving.as_ref() == Some(to)
}

/// The one predicate of a waited move from `from` to `to`, the same as the SDKs', judged on each read in this order:
/// landed (`Ok`), whatever is asked of the machine afterwards; a call-off the cluster recorded, counted only while the
/// machine is not on `to` and only once a read is known to be at or past this move (`Seen`), before which it may be
/// the move's before it; undone, on `from` with nothing under way, nothing arriving and no call-off, as a bring-back
/// leaves it on a cluster below rules 9, which records none, and only once the switch was seen (a read with it on `to`,
/// or the event that it moved to `to`), since a read from a node behind the move's agreement shows the
/// very same record from before the move; on a third worker with nothing under way and nothing arriving (`Ok`): moved
/// on, or placed again, before a read saw it land, and the wait says where it is now, with no error; otherwise
/// `None`, read again. The SDKs end a wait as overtaken when the machine is meanwhile wanted other than running or
/// paused; vx has no such ending and reads on. Known and left so: a move that lands and a second that lands it back
/// on `from` before any read saw the first reads as undone, since the switch was seen.
fn moved(
    machine: &Machine,
    from: Option<&NodeName>,
    to: &NodeName,
    seen: Seen,
) -> Option<Result<(), Failure>> {
    if landed(machine, to) {
        return Some(Ok(()));
    }
    if let Some(off) = &machine.called_off
        && off.doing == Doing::Move
        && machine.on.as_ref() != Some(to)
        && seen.current
    {
        return Some(Err(called_off_as(
            machine.id.as_str(),
            off.doing,
            off.why.clone(),
        )));
    }
    if machine.moving.is_some() || machine.arriving.is_some() {
        return None;
    }
    match machine.on.as_ref() {
        Some(on) if Some(on) == from => seen.switched.then(|| Err(undone(machine.id.as_str(), on))),
        Some(on) if on != to => Some(Ok(())),
        _ => None,
    }
}

/// What a move's wait has seen of the move so far.
#[derive(Clone, Copy, Default)]
struct Seen {
    /// Its switch: a read with the machine on `to`, or the event that it
    /// moved there. A record merely arriving from elsewhere may be an earlier
    /// move's, far behind.
    switched: bool,
    /// A read at or past the move's agreement: one with the machine moving to
    /// `to`, or the switch, or a call-off's event since the events were
    /// followed. Before that a read may still show the call-off of the move
    /// before it, which this move cleared only once it was applied.
    current: bool,
}

impl Seen {
    fn read(&mut self, machine: &Machine, to: &NodeName) {
        let switched = machine.on.as_ref() == Some(to);
        self.switched |= switched;
        self.current |= switched || machine.moving.as_ref() == Some(to);
    }
}

/// The call-off of a move undone by a bring-back that no call-off records,
/// in the wait's own words: see `moved`.
fn undone(machine: &str, from: &NodeName) -> Failure {
    called_off_as(
        machine,
        Doing::Move,
        format!("the move was undone: the machine is on {from} again"),
    )
}

fn called_off(machine: &str, off: &cluster_api::MachineCalledOff) -> (Doing, Failure) {
    let doing = match off.doing() {
        machine_called_off::Doing::Move => Doing::Move,
        machine_called_off::Doing::Hibernation => Doing::Hibernation,
        machine_called_off::Doing::Start => Doing::Start,
        machine_called_off::Doing::Run => Doing::Run,
    };
    (doing, called_off_as(machine, doing, off.why.clone()))
}

fn called_off_as(machine: &str, doing: Doing, why: String) -> Failure {
    Failure::new(Class::Conflict, "the operation was called off")
        .detail("machine", machine)
        .detail("doing", doing.as_str())
        .detail("why", why)
}

fn about(what: &What, machine: &str) -> bool {
    match what {
        What::MachineCreated(one) => one.machine == machine,
        What::MachineRemoved(one) => one.machine == machine,
        What::MachinePhase(one) => one.machine == machine,
        What::MachineMoved(one) => one.machine == machine,
        What::MachineCalledOff(one) => one.machine == machine,
        What::Changed(one) => one.id == machine,
        _ => false,
    }
}

impl Following {
    /// Narrows a following of every machine to the one that was made.
    pub fn of(mut self, machine: &str) -> Self {
        machine.clone_into(&mut self.machine);
        self
    }

    /// Waits until the machine is there, saying what is being done and, whenever it changes, what the machine waits
    /// for. The machine is read once at the start and again whenever an event about it arrives; a lost stream is
    /// followed again from the position before the last one seen, and while they cannot be, read every READ_EVERY.
    ///
    /// A move is over only by a read that shows it landed: the machine on the worker it was going to and no longer
    /// arriving there, or arriving elsewhere from there. The event that it moved there is
    /// said at the switch, while the worker it came from can still bring it back, so it only has the machine read
    /// again: a move brought back ends in its call-off, never as landed. A drain or another move that takes it on
    /// from there does not undo a move that landed, and its own call-off is not this move's.
    pub async fn until(mut self, out: Out, doing: &str, until: Until) -> Result<Arrived, Failure> {
        out.status(Status::Doing, doing);
        let mut said: Option<String> = None;
        let mut seen = Seen::default();
        loop {
            let mut machine = self.client.machines().get(self.machine.as_str()).await?;
            if let Until::Moved { from, to: Some(to) } = &until {
                seen.read(&machine, to);
                match moved(&machine, from.as_ref(), to, seen) {
                    Some(Ok(())) => {
                        if landed(&machine, to) {
                            machine.on = Some(to.clone());
                        }
                        return Ok(Arrived(machine));
                    }
                    Some(Err(failure)) => return Err(failure),
                    None => {}
                }
            } else {
                if let Some(off) = &machine.called_off
                    && until.called_off_by(off.doing)
                {
                    return Err(called_off_as(&self.machine, off.doing, off.why.clone()));
                }
                if arrived(&machine, &until) {
                    return Ok(Arrived(machine));
                }
            }
            if machine.waiting.is_some() && machine.waiting != said {
                said.clone_from(&machine.waiting);
                if let Some(waiting) = &said {
                    out.status(Status::Doing, &format!("Waiting for: {waiting}"));
                }
            }
            let next = tokio::time::timeout(READ_EVERY, self.next())
                .await
                .unwrap_or(Next::About);
            match (next, &until) {
                (Next::Moved(moved), Until::Moved { to: Some(to), .. }) if moved == to.as_str() => {
                    seen.switched = true;
                    seen.current = true;
                }
                // Only a call-off of what the wait is for ends it, as a read
                // judges it; one of another operation of the machine makes
                // the wait read the machine again.
                (Next::CalledOff(doing, off), Until::Phase(_)) if until.called_off_by(doing) => {
                    return Err(off);
                }
                (Next::CalledOff(..), _) => seen.current = true,
                _ => {}
            }
        }
    }

    /// Waits for the next event about the machine: that it moved, and where to; that what was asked of it was called
    /// off; or anything else about it.
    async fn next(&mut self) -> Next {
        loop {
            let message = match &mut self.events {
                Some(events) => events.message().await,
                None => Ok(None),
            };
            let event = match message {
                Ok(Some(event)) => event,
                Ok(None) | Err(_) => {
                    self.events = None;
                    let after = self.followed.after(None);
                    self.events = open(&mut self.cluster, Some(&self.machine), after).await;
                    return Next::About;
                }
            };
            if !self.followed.fresh(&event) {
                continue;
            }
            match &event.what {
                Some(What::MachineCalledOff(off)) if off.machine == self.machine => {
                    let (doing, off) = called_off(&self.machine, off);
                    return Next::CalledOff(doing, off);
                }
                Some(What::MachineMoved(moved)) if moved.machine == self.machine => {
                    return Next::Moved(moved.to.clone());
                }
                Some(what) if about(what, &self.machine) => return Next::About,
                _ => {}
            }
        }
    }
}
