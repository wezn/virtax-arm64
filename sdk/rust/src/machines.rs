//! Making, finding and changing machines.

use std::time::Duration;

use virtax_client::api::{inside as inside_api, machine as api};

use crate::Error;
use crate::client::Client;
use crate::ids::{DiskId, MachineId, NetworkId, NodeName, PointId, StoreId};
use crate::machine::{
    Block, Device, Egress, EnvValue, Environment, Inside, Kind, Machine, Most, Net, Phase,
    SecretFile, Size, UsesService, WhenItEnds,
};
use crate::point::{Point, ReadyPoint};
use crate::units::Bytes;
use crate::wait::{Arriving, Until, Watch};
use crate::wire::{self, Carried, Describing, Matching, describing, matching, sends};

impl Client {
    /// Making and finding machines.
    #[must_use]
    pub fn machines(&self) -> Machines {
        Machines {
            client: self.clone(),
        }
    }

    /// One machine, by its id, to change it or ask about it.
    #[must_use]
    pub fn machine(&self, id: impl Into<MachineId>) -> MachineHandle {
        MachineHandle {
            client: self.clone(),
            id: id.into(),
        }
    }
}

/// Making and finding machines: [`Client::machines`].
#[derive(Clone, Debug)]
pub struct Machines {
    client: Client,
}

impl Machines {
    /// A new oci machine: virtax's kernel and init, running what the boot disk's image says, or the command given.
    /// The boot disk is usually made with [`Disks::from_image`](crate::Disks::from_image).
    ///
    /// ```no_run
    /// # async fn example(client: virtax::Client, boot: virtax::DiskId, network: virtax::NetworkId) -> Result<(), virtax::Error> {
    /// use virtax::{Arrival, Bytes, Net, Size, WhenItEnds};
    ///
    /// let made = client
    ///     .machines()
    ///     .create_oci(&boot, Size::new(2, Bytes::gib(4)))
    ///     .name("web")
    ///     .env("LOG_LEVEL", "info")
    ///     .when_it_ends(WhenItEnds::RestartOnFailure)
    ///     .net(Net::new("main", &network))
    ///     .wait()
    ///     .await?;
    /// if let Arrival::Arrived(machine) = made {
    ///     println!("{} runs on {:?}", machine.id, machine.on);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn create_oci(&self, boot: impl Into<DiskId>, size: Size) -> CreateOci {
        CreateOci {
            common: Common::new(self.client.clone()),
            boot: boot.into(),
            size,
            inside: Inside::default(),
            interrupt_controller: None,
        }
    }

    /// A new efi machine: it starts through firmware from a boot disk that brings its own system, usually made with
    /// [`Disks::from_url`](crate::Disks::from_url).
    pub fn create_efi(&self, boot: impl Into<DiskId>, size: Size) -> CreateEfi {
        CreateEfi {
            common: Common::new(self.client.clone()),
            boot: boot.into(),
            size,
            architecture: None,
        }
    }

    /// A new machine that carries on from a point, as the same kind and at the same size, with `boot` as its boot
    /// disk: a copy of the point's boot disk, or the very disk the point was taken of when nothing has written to it
    /// since. Its devices line up with the point's by name.
    pub fn create_from_point(
        &self,
        point: impl Into<PointId>,
        boot: impl Into<DiskId>,
    ) -> CreateFromPoint {
        CreateFromPoint {
            common: Common::new(self.client.clone()),
            point: point.into(),
            boot: boot.into(),
        }
    }

    /// One machine.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchMachine`](crate::Missing::NoSuchMachine) when there is none of this id.
    pub async fn get(&self, id: impl Into<MachineId>) -> Result<Machine, Error> {
        let request = api::GetRequest {
            machine: id.into().into(),
        };
        let placed = self.client.services.machine.clone().get(request).await?;
        Machine::from_wire(placed.into_inner())
    }

    /// Every machine, or fewer when the list is narrowed.
    pub fn list(&self) -> ListMachines {
        ListMachines {
            client: self.client.clone(),
            request: api::ListRequest::default(),
            matching: Matching::default(),
        }
    }
}

/// One machine, to change it or ask about it: [`Client::machine`].
#[derive(Clone, Debug)]
pub struct MachineHandle {
    client: Client,
    id: MachineId,
}

impl MachineHandle {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> &MachineId {
        &self.id
    }

    /// The serial port of a running machine: what arrives from `typed` is typed into it, and the answer is what it
    /// writes, as it writes it. It works whatever runs inside, and for an efi machine it is the only way in beside
    /// its nets.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchMachine`](crate::Missing::NoSuchMachine), [`Conflict::WrongPhase`](crate::Conflict::WrongPhase)
    /// when it does not run, and [`Unavailable::Unreachable`](crate::Unavailable::Unreachable) when its worker does
    /// not answer, at once or in the stream.
    pub async fn console<S>(
        &self,
        typed: S,
    ) -> Result<
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<Vec<u8>, Error>> + Send>>,
        Error,
    >
    where
        S: tokio_stream::Stream<Item = Vec<u8>> + Send + 'static,
    {
        use tokio_stream::StreamExt;
        let start = api::ConsoleRequest {
            request: Some(api::console_request::Request::Machine(
                self.id.clone().into(),
            )),
        };
        let typed = crate::pieces::pieces(Box::pin(typed), crate::pieces::cut).map(|bytes| {
            api::ConsoleRequest {
                request: Some(api::console_request::Request::Typed(api::Chunk { bytes })),
            }
        });
        let (typed, holding) = crate::inside::until_given_up(typed);
        let written = self
            .client
            .services
            .machine
            .clone()
            .console(tokio_stream::once(start).chain(typed))
            .await?;
        Ok(crate::inside::held(
            Box::pin(
                written
                    .into_inner()
                    .map(|chunk| chunk.map(|chunk| chunk.bytes).map_err(Error::from)),
            ),
            holding,
        ))
    }

    /// Runs a command inside the running machine: what `typed` gives is its input (bytes, a terminal's new size, a
    /// signal, or the end of it), and the answer is what it writes as it writes it, ending with how it ended. A shell
    /// with a terminal is one such command.
    ///
    /// # Errors
    ///
    /// [`Invalid::NotAsGiven`](crate::Invalid::NotAsGiven) for a timeout finer than a second, before anything is
    /// sent; [`Invalid::NoSuchUser`](crate::Invalid::NoSuchUser); and
    /// [`Missing::NoSuchMachine`](crate::Missing::NoSuchMachine), [`Conflict::NoInit`](crate::Conflict::NoInit),
    /// [`Conflict::WrongPhase`](crate::Conflict::WrongPhase) or
    /// [`Unavailable::Unreachable`](crate::Unavailable::Unreachable), at once or in the stream.
    pub async fn exec<S>(
        &self,
        exec: crate::Exec,
        typed: S,
    ) -> Result<
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<crate::Written, Error>> + Send>>,
        Error,
    >
    where
        S: tokio_stream::Stream<Item = crate::Typed> + Send + 'static,
    {
        self.client.exec(self.id.clone(), exec, typed).await
    }

    /// Joins again a kept command by the name it was given ([`Exec::name`](crate::Exec::name)): what `typed` gives is
    /// its input from now on, and the answer is what it writes from now on. The caller that had it is told
    /// [`Written::Taken`](crate::Written::Taken).
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchExec`](crate::Missing::NoSuchExec) when no command of that name is kept, and the machine's
    /// own refusals as [`MachineHandle::exec`] has them.
    pub async fn join<S>(
        &self,
        name: impl Into<String>,
        typed: S,
    ) -> Result<
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<crate::Written, Error>> + Send>>,
        Error,
    >
    where
        S: tokio_stream::Stream<Item = crate::Typed> + Send + 'static,
    {
        self.client
            .join_exec(self.id.clone(), name.into(), None, typed)
            .await
    }

    /// Joins again a kept command whose call broke, going on exactly after the `had` bytes of what it wrote
    /// (output and errors together, and the bytes each [`Written::Missed`](crate::Written::Missed) said are gone)
    /// the caller has had, and typing again what `kept` has that the command had not
    /// read, before what `typed` gives: nothing it wrote and nothing typed is lost or given twice, unless more than
    /// is kept came meanwhile, which [`Written::Missed`](crate::Written::Missed) says. When the input was ended, its
    /// end is typed again after those bytes, for it may have been lost with the call: without a terminal whenever it
    /// was typed, for a keeper made by [`KeptInput::for_exec`](crate::KeptInput::for_exec); else only when the
    /// command had not read all that was typed, as an end on a terminal is a key. The answer begins with
    /// [`Written::Joined`](crate::Written::Joined). What `typed` gives is kept too, for the join after.
    ///
    /// # Errors
    ///
    /// As [`MachineHandle::join`].
    pub async fn join_again<S>(
        &self,
        name: impl Into<String>,
        had: u64,
        kept: &crate::KeptInput,
        typed: S,
    ) -> Result<
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<crate::Written, Error>> + Send>>,
        Error,
    >
    where
        S: tokio_stream::Stream<Item = crate::Typed> + Send + 'static,
    {
        use tokio_stream::StreamExt as _;
        let (send, receive) = tokio::sync::mpsc::channel::<crate::Typed>(16);
        let mut answers = self
            .client
            .join_exec(
                self.id.clone(),
                name.into(),
                Some(had),
                tokio_stream::wrappers::ReceiverStream::new(receive),
            )
            .await?;
        // Init says it first and at once; one before joins said it never does, and the join goes on with nothing
        // typed again.
        let first = tokio::time::timeout(std::time::Duration::from_secs(5), answers.next())
            .await
            .unwrap_or(None);
        let (again, end_again) = match &first {
            Some(Ok(crate::Written::Joined { read })) => (kept.from(*read), kept.ends_again(*read)),
            _ => (Vec::new(), false),
        };
        let typed = kept.keep(typed);
        tokio::spawn(async move {
            if !again.is_empty() && send.send(crate::Typed::Chunk(again)).await.is_err() {
                return;
            }
            // An end still on its way when the call broke is lost: it goes again after the bytes.
            if end_again && send.send(crate::Typed::End).await.is_err() {
                return;
            }
            let mut typed = std::pin::pin!(typed);
            while let Some(said) = typed.next().await {
                if send.send(said).await.is_err() {
                    return;
                }
            }
        });
        Ok(Box::pin(tokio_stream::iter(first).chain(answers)))
    }

    /// A connection to a port or a socket inside the machine that travels over the machine's own channel: it works
    /// for a machine with no net at all. What `sent` gives arrives there; the answer is what comes back. Each
    /// direction ends by itself, as on a TCP connection: the end of `sent` ends what is sent, and the answer ends
    /// where the machine's end ends what it sends, while what `sent` still gives goes on arriving there until `sent`
    /// ends. Dropping the answer before its end cuts the tunnel: the machine's end is reset, never told an end, even
    /// while `sent` goes on; a unix socket has no reset, and is closed, which its peer reads as an end. Through a control or a machine of a build before halves, the tunnel is over when the
    /// machine's end ends what it sends, and one before cuts takes a cut for an end.
    ///
    /// # Errors
    ///
    /// [`Missing::NothingListens`](crate::Missing::NothingListens), and the machine's own refusals as
    /// [`MachineHandle::exec`] has them.
    pub async fn tunnel<S>(
        &self,
        to: crate::TunnelTo,
        sent: S,
    ) -> Result<
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<Vec<u8>, Error>> + Send>>,
        Error,
    >
    where
        S: tokio_stream::Stream<Item = Vec<u8>> + Send + 'static,
    {
        self.client.tunnel(self.id.clone(), to, sent).await
    }

    /// What the machine's command has written since the machine started, or only its last `tail` lines, and then,
    /// with `follow`, each line as it is written.
    ///
    /// # Errors
    ///
    /// The machine's own refusals as [`MachineHandle::exec`] has them.
    pub async fn logs(
        &self,
        follow: bool,
        tail: Option<u32>,
    ) -> Result<
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<crate::Line, Error>> + Send>>,
        Error,
    > {
        self.client.logs(self.id.clone(), follow, tail).await
    }

    /// One call to an operation of a guest service the machine has, its method named as gRPC names it: each item
    /// `said` gives is one whole message of the request, encoded, and each item answered one of the answer. A call
    /// whose `said` gives nothing has no message, and an operation that takes one empty message is called with one
    /// item of no bytes (`tokio_stream::once(Vec::new())`). The service opens no network port for it.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchService`](crate::Missing::NoSuchService), and the machine's own refusals as
    /// [`MachineHandle::exec`] has them.
    pub async fn call<S>(
        &self,
        service: impl Into<String>,
        method: impl Into<String>,
        said: S,
    ) -> Result<
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<Vec<u8>, Error>> + Send>>,
        Error,
    >
    where
        S: tokio_stream::Stream<Item = Vec<u8>> + Send + 'static,
    {
        self.client
            .call(self.id.clone(), service.into(), method.into(), said)
            .await
    }

    /// How the machine's move goes, as the worker it is leaving tells it: where it stands now, then each step and
    /// each round of its memory as it ends, with how much is left to send, and at the end how long the machine was
    /// held still, or why the move was called off.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchMachine`](crate::Missing::NoSuchMachine), [`Conflict::NotMoving`](crate::Conflict::NotMoving)
    /// when it is not moving, and [`Unavailable::Unreachable`](crate::Unavailable::Unreachable) when the worker does
    /// not answer, at once or in the stream.
    pub async fn moving(
        &self,
    ) -> Result<
        std::pin::Pin<
            Box<dyn tokio_stream::Stream<Item = Result<crate::MoveProgress, Error>> + Send>,
        >,
        Error,
    > {
        use tokio_stream::StreamExt;
        let request = api::MovingRequest {
            machine: self.id.clone().into(),
        };
        let progress = self.client.services.machine.clone().moving(request).await?;
        Ok(Box::pin(progress.into_inner().map(|progress| {
            progress
                .map(crate::moving::MoveProgress::from_wire)
                .map_err(Error::from)
        })))
    }

    /// The files inside the machine, an oci machine, as its user sees them.
    #[must_use]
    pub fn fs(&self) -> crate::Fs {
        crate::Fs::new(self.client.clone(), self.id.clone())
    }

    /// The machine as the cluster has it now.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchMachine`](crate::Missing::NoSuchMachine) when there is none of this id.
    pub async fn get(&self) -> Result<Machine, Error> {
        self.client.machines().get(&self.id).await
    }

    /// Changes its name, labels or tags, whatever it is doing.
    pub fn update(&self) -> UpdateMachine {
        UpdateMachine {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Removes a stopped or a hibernated machine: [`RemoveMachine`]. Its disks stay, the boot disk too, and the
    /// answer names them, unless [`RemoveMachine::disks`] removes them after it.
    pub fn remove(&self) -> RemoveMachine {
        RemoveMachine {
            client: self.client.clone(),
            id: self.id.clone(),
            disks: None,
        }
    }

    /// Starts a stopped machine: it boots again from its boot disk.
    pub fn start(&self) -> Lifecycle {
        self.lifecycle(Step::Start)
    }

    /// Stops it: it loses its memory and keeps its disks. Unless forced, a running machine is first asked to shut
    /// down, and is ended after its grace. So is a paused one, which runs again for its shutdown and no longer, and
    /// one held still for its hibernation or a move, which is let go first.
    pub fn stop(&self) -> Stop {
        Stop {
            client: self.client.clone(),
            id: self.id.clone(),
            force: None,
            grace: None,
        }
    }

    /// Pauses a running machine: it keeps its memory where it is and does nothing until it is resumed.
    pub fn pause(&self) -> Lifecycle {
        self.lifecycle(Step::Pause)
    }

    /// Resumes a paused machine.
    pub fn resume(&self) -> Lifecycle {
        self.lifecycle(Step::Resume)
    }

    /// Hibernates a running or a paused machine: its memory is put away in the pool and it uses no worker. It stays
    /// the same machine, with its id, devices, disks and addresses.
    pub fn hibernate(&self) -> Lifecycle {
        self.lifecycle(Step::Hibernate)
    }

    /// Wakes a hibernated machine: it carries on where it left off.
    pub fn wake(&self) -> Lifecycle {
        self.lifecycle(Step::Wake)
    }

    fn lifecycle(&self, step: Step) -> Lifecycle {
        Lifecycle {
            client: self.client.clone(),
            id: self.id.clone(),
            step,
        }
    }

    /// Takes a point of a running, paused or hibernated machine: its memory and every disk at one instant, which
    /// machines can then be made from.
    pub fn capture(&self) -> Capture {
        Capture {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Moves a running or a paused machine to another worker without stopping it; the cluster picks the worker
    /// unless [`Move::to`] names one. The answer comes at once, with where it is going.
    pub fn move_(&self) -> Move {
        Move {
            client: self.client.clone(),
            id: self.id.clone(),
            to: None,
            held_still_at_most: None,
        }
    }

    /// Brings back a machine the cluster moved to a worker which has not run it: it is on the worker it came from
    /// again, which lets it run on. The worker it moved to is asked first whether it runs it; when that worker is
    /// silent, only [`Back::silent`] brings it back.
    pub fn back(&self) -> Back {
        Back {
            client: self.client.clone(),
            id: self.id.clone(),
            silent: false,
        }
    }

    /// Changes how many processors and how much memory a running machine has, to the totals given.
    pub fn resize(&self) -> Resize {
        Resize {
            client: self.client.clone(),
            id: self.id.clone(),
            cpus: None,
            memory: None,
        }
    }

    /// Gives the machine one more block or net; a running machine sees it appear.
    ///
    /// # Errors
    ///
    /// [`Conflict::NameInUse`](crate::Conflict::NameInUse) when it has a device of that name already.
    pub async fn plug(&self, device: impl Into<Device>) -> Result<Machine, Error> {
        let request = api::PlugRequest {
            machine: self.id.clone().into(),
            device: Some(device.into().wire()),
        };
        let placed = self.client.services.machine.clone().plug(request).await?;
        Machine::from_wire(placed.into_inner())
    }

    /// Takes the block or the net of this name away; a running machine sees it go. The disk stays.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDevice`](crate::Missing::NoSuchDevice) when it has none of that name, and
    /// [`Conflict::BootBlockStays`](crate::Conflict::BootBlockStays) for its boot disk.
    pub async fn unplug(&self, name: &str) -> Result<Machine, Error> {
        let request = api::UnplugRequest {
            machine: self.id.clone().into(),
            name: name.to_owned(),
        };
        let placed = self.client.services.machine.clone().unplug(request).await?;
        Machine::from_wire(placed.into_inner())
    }

    /// What the machine may send to the outside through the net of this name from now on.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDevice`](crate::Missing::NoSuchDevice) when it has no net of that name.
    pub async fn egress(&self, net: &str, egress: Egress) -> Result<Machine, Error> {
        let request = api::EgressRequest {
            machine: self.id.clone().into(),
            net: net.to_owned(),
            egress: Some(egress.wire()),
        };
        let placed = self.client.services.machine.clone().egress(request).await?;
        Machine::from_wire(placed.into_inner())
    }

    /// The names the net is found by on its network from now on, in place of the ones it had.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDevice`](crate::Missing::NoSuchDevice) when it has no net of that name.
    pub async fn names<N: Into<String>>(
        &self,
        net: &str,
        names: impl IntoIterator<Item = N>,
    ) -> Result<Machine, Error> {
        let request = api::NamesRequest {
            machine: self.id.clone().into(),
            net: net.to_owned(),
            names: names.into_iter().map(Into::into).collect(),
        };
        let placed = self.client.services.machine.clone().names(request).await?;
        Machine::from_wire(placed.into_inner())
    }

    /// What an oci machine's command is given from now on, in place of what it had.
    ///
    /// # Errors
    ///
    /// [`Conflict::NoInit`](crate::Conflict::NoInit) for an efi machine.
    pub async fn set_environment(&self, environment: Environment) -> Result<Machine, Error> {
        let request = inside_api::EnvironmentRequest {
            machine: self.id.clone().into(),
            environment: Some(environment.wire()),
        };
        let placed = self
            .client
            .services
            .inside
            .clone()
            .environment(request)
            .await?;
        Machine::from_wire(placed.into_inner())
    }

    /// The guest services an oci machine uses from now on, in place of the ones it had.
    ///
    /// # Errors
    ///
    /// [`Conflict::NoInit`](crate::Conflict::NoInit) for an efi machine.
    pub async fn set_services(
        &self,
        services: impl IntoIterator<Item = UsesService>,
    ) -> Result<Machine, Error> {
        let request = inside_api::ServicesRequest {
            machine: self.id.clone().into(),
            services: services.into_iter().map(UsesService::wire).collect(),
        };
        let placed = self
            .client
            .services
            .inside
            .clone()
            .services(request)
            .await?;
        Machine::from_wire(placed.into_inner())
    }

    /// The machine as it is now, then again each time something of it has changed, until it is removed.
    ///
    /// It reads the machine once, then once more for each event about it, and gives it only when it differs from the
    /// last one given; phases the machine passed through between two reads are not seen.
    ///
    /// ```no_run
    /// # async fn example(client: virtax::Client, id: virtax::MachineId) {
    /// let mut changes = client.machine(&id).watch();
    /// while let Some(machine) = changes.next().await {
    ///     match machine {
    ///         Ok(machine) => println!("{} is {}", machine.id, machine.phase),
    ///         Err(failed) => eprintln!("{failed}"),
    ///     }
    /// }
    /// # }
    /// ```
    pub fn watch(&self) -> Watch {
        Watch::start(self.client.clone(), self.id.clone())
    }

    /// Waits until the machine is in `phase`, without asking anything of it, and answers it as it is then: so a
    /// machine whose command ends by itself is waited for until it has stopped, and then says how its command ended.
    /// It follows the cluster's events from before it reads the machine, has no time limit of its own, and dropping
    /// it gives up only the wait. A machine nothing carries to `phase` is waited for until the wait is dropped.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchMachine`](crate::Missing::NoSuchMachine) when it is removed meanwhile, or was not there; and
    /// what reading it or following the events gives.
    pub async fn until(&self, phase: Phase) -> Result<Machine, Error> {
        let mut changes = self.watch();
        while let Some(now) = changes.next().await {
            let now = now?;
            if now.phase == phase {
                return Ok(now);
            }
        }
        Err(self.get().await.err().unwrap_or_else(|| {
            Error::Missing(crate::Missing::NoSuchMachine {
                machine: self.id.clone(),
            })
        }))
    }

    /// Gives a running machine this many more processors.
    ///
    /// Reads the machine, then asks for the total: two callers at once can undo one another. Where that matters,
    /// use [`resize`](Self::resize) with the total.
    ///
    /// # Errors
    ///
    /// As [`get`](Self::get) and [`resize`](Self::resize).
    pub async fn add_cpus(&self, more: u32) -> Result<Machine, Error> {
        let now = self.get().await?;
        let total = u128::from(now.shape.cpus) + u128::from(more);
        self.resize()
            .cpus(wire::as_given("cpus", Carried::Total(total))?)
            .await
    }

    /// Gives a running machine this much more memory, in steps of 128 MiB.
    ///
    /// Reads the machine, then asks for the total: two callers at once can undo one another. Where that matters,
    /// use [`resize`](Self::resize) with the total.
    ///
    /// # Errors
    ///
    /// As [`get`](Self::get) and [`resize`](Self::resize).
    pub async fn add_memory(&self, more: Bytes) -> Result<Machine, Error> {
        let now = self.get().await?;
        let total = now.shape.memory.whole() + more.whole();
        self.resize()
            .memory(Bytes::new(wire::as_given("memory", Carried::Total(total))?))
            .await
    }

    /// Gives an oci machine's command one more variable, or a new value for one it has.
    ///
    /// Reads the machine, then sets its whole environment: two callers at once can undo one another. Where that
    /// matters, use [`set_environment`](Self::set_environment) with the whole environment.
    ///
    /// # Errors
    ///
    /// As [`get`](Self::get) and [`set_environment`](Self::set_environment).
    pub async fn set_env(
        &self,
        name: impl Into<String>,
        value: impl Into<EnvValue>,
    ) -> Result<Machine, Error> {
        let now = self.get().await?;
        let mut environment = now
            .inside
            .map(|inside| inside.environment)
            .unwrap_or_default();
        environment.env.insert(name.into(), value.into());
        self.set_environment(environment).await
    }

    /// Has an oci machine use one more guest service, or the same one with a new configuration.
    ///
    /// Reads the machine, then sets all its services: two callers at once can undo one another. Where that
    /// matters, use [`set_services`](Self::set_services) with every service.
    ///
    /// # Errors
    ///
    /// As [`get`](Self::get) and [`set_services`](Self::set_services).
    pub async fn add_service(&self, service: UsesService) -> Result<Machine, Error> {
        let now = self.get().await?;
        let mut services: Vec<UsesService> = now
            .inside
            .map(|inside| inside.services)
            .unwrap_or_default()
            .into_iter()
            .filter(|uses| uses.service != service.service)
            .collect();
        services.push(service);
        self.set_services(services).await
    }

    /// Has an oci machine stop using the guest service of this name.
    ///
    /// Reads the machine, then sets all its services: two callers at once can undo one another. Where that
    /// matters, use [`set_services`](Self::set_services) with every service.
    ///
    /// # Errors
    ///
    /// As [`get`](Self::get) and [`set_services`](Self::set_services).
    pub async fn remove_service(&self, service: &str) -> Result<Machine, Error> {
        let now = self.get().await?;
        let services: Vec<UsesService> = now
            .inside
            .map(|inside| inside.services)
            .unwrap_or_default()
            .into_iter()
            .filter(|uses| uses.service != service)
            .collect();
        self.set_services(services).await
    }

    /// Gives the machine the disk as one more block, under the next free name: `block0`, `block1`, and so on.
    ///
    /// Reads the machine to pick the name, then plugs the block: two callers at once can pick the same name, and the
    /// second is refused with [`Conflict::NameInUse`](crate::Conflict::NameInUse). Where that matters, use
    /// [`plug`](Self::plug) with a [`Block`] of your own name.
    pub fn add_block(&self, disk: impl Into<DiskId>) -> AddBlock {
        AddBlock {
            handle: self.clone(),
            block: Block::new(String::new(), disk),
        }
    }

    /// Gives the machine one more net on the network, under the next free name: `net0`, `net1`, and so on.
    ///
    /// Reads the machine to pick the name, then plugs the net: two callers at once can pick the same name, and the
    /// second is refused with [`Conflict::NameInUse`](crate::Conflict::NameInUse). Where that matters, use
    /// [`plug`](Self::plug) with a [`Net`] of your own name.
    pub fn add_net(&self, network: impl Into<NetworkId>) -> AddNet {
        AddNet {
            handle: self.clone(),
            net: Net::new(String::new(), network),
        }
    }

    async fn next_name(&self, kind: &str) -> Result<String, Error> {
        let now = self.get().await?;
        let taken: Vec<&str> = now.shape.devices.iter().map(Device::name).collect();
        Ok((0_usize..)
            .map(|index| format!("{kind}{index}"))
            .find(|name| !taken.contains(&name.as_str()))
            .unwrap_or_default())
    }
}

/// Lists machines: narrow it with its methods, then `.await` it.
#[derive(Debug)]
#[must_use = "a list is asked for only when it is awaited"]
pub struct ListMachines {
    client: Client,
    request: api::ListRequest,
    matching: Matching,
}

impl ListMachines {
    /// Only those on this worker.
    pub fn on(mut self, worker: impl Into<NodeName>) -> Self {
        self.request.on = Some(worker.into().into());
        self
    }

    /// Only those in this phase.
    pub fn phase(mut self, phase: Phase) -> Self {
        self.request.phase = Some(phase.wire().into());
        self
    }

    /// Only those of this kind.
    pub fn kind(mut self, kind: Kind) -> Self {
        self.request.kind = Some(kind.wire().into());
        self
    }

    /// Only those with a net on this network.
    pub fn network(mut self, network: impl Into<NetworkId>) -> Self {
        self.request.network = Some(network.into().into());
        self
    }

    /// Only those with this disk.
    pub fn disk(mut self, disk: impl Into<DiskId>) -> Self {
        self.request.disk = Some(disk.into().into());
        self
    }

    matching!();
}

sends!(ListMachines => Vec<Machine>, |this| {
    let mut request = this.request;
    request.matching = this.matching.wire();
    let list = this.client.services.machine.clone().list(request).await?;
    list.into_inner()
        .machines
        .into_iter()
        .map(Machine::from_wire)
        .collect()
});

#[derive(Clone, Debug)]
struct Common {
    client: Client,
    described: Describing,
    devices: Vec<Device>,
    on: Option<NodeName>,
}

impl Common {
    fn new(client: Client) -> Self {
        Self {
            client,
            described: Describing::default(),
            devices: Vec::new(),
            on: None,
        }
    }

    fn request(self, start: virtax_machine::proto::start::From) -> (Client, api::CreateRequest) {
        let request = api::CreateRequest {
            start: Some(virtax_machine::proto::Start { from: Some(start) }),
            described: self.described.wire(),
            devices: self.devices.into_iter().map(Device::wire).collect(),
            on: self.on.map(String::from),
        };
        (self.client, request)
    }
}

macro_rules! creating {
    () => {
        /// Gives it this name. Any number of machines can have the same name: only the id tells them apart.
        pub fn name(mut self, name: impl Into<String>) -> Self {
            self.common.described.name(name);
            self
        }

        /// Gives it this label, with this value.
        pub fn label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
            self.common.described.label(key, value);
            self
        }

        /// Gives it this tag.
        pub fn tag(mut self, tag: impl Into<String>) -> Self {
            self.common.described.tag(tag);
            self
        }

        /// Gives it one more disk, beside its boot disk.
        pub fn block(mut self, block: Block) -> Self {
            self.common.devices.push(Device::Block(block));
            self
        }

        /// Gives it a net on a network.
        pub fn net(mut self, net: Net) -> Self {
            self.common.devices.push(Device::Net(net));
            self
        }

        /// Puts it on this worker rather than the one the cluster picks.
        pub fn on(mut self, worker: impl Into<NodeName>) -> Self {
            self.common.on = Some(worker.into());
            self
        }

        /// Makes the machine, then waits until it runs: see [`Arriving`].
        pub fn wait(self) -> Arriving {
            let (client, request) = match self.into_request() {
                Ok(asked) => asked,
                Err(refused) => return Arriving::refused(refused),
            };
            Arriving::new(
                client.clone(),
                None,
                Until::Phase(Phase::Running),
                Some(crate::Doing::Start),
                async move {
                    let placed = client.services.machine.clone().create(request).await?;
                    Ok(MachineId::from(placed.into_inner().id))
                },
            )
        }
    };
}

/// Makes an oci machine: [`Machines::create_oci`]. Add to it with its methods, then `.await` it, or
/// [`wait`](Self::wait) until it runs.
#[derive(Clone, Debug)]
#[must_use = "a machine is made only when this is awaited"]
pub struct CreateOci {
    common: Common,
    boot: DiskId,
    size: Size,
    inside: Inside,
    interrupt_controller: Option<crate::InterruptController>,
}

impl CreateOci {
    creating!();

    /// For an arm64 machine, the interrupt controller it has for life: gic-v3, or gic-v2 for a machine of at most 8
    /// processors, which runs only on workers that give one; unless said, what the cluster chooses.
    ///
    /// # Errors
    ///
    /// When awaited, [`Invalid::NoInterruptControllerThere`](crate::Invalid::NoInterruptControllerThere) for a boot
    /// disk of another architecture than arm64, and [`Invalid::GicV2Processors`](crate::Invalid::GicV2Processors)
    /// for a gic-v2 with more than 8 processors.
    pub fn interrupt_controller(mut self, controller: crate::InterruptController) -> Self {
        self.interrupt_controller = Some(controller);
        self
    }

    /// Never grown past this while it runs.
    pub fn most(mut self, most: Most) -> Self {
        self.size.most = Some(most);
        self
    }

    /// Runs this in place of what the image says to run first.
    pub fn command<S: Into<String>>(mut self, command: impl IntoIterator<Item = S>) -> Self {
        self.inside.run.command = command.into_iter().map(Into::into).collect();
        self
    }

    /// Gives the command these arguments in place of the image's own.
    pub fn args<S: Into<String>>(mut self, args: impl IntoIterator<Item = S>) -> Self {
        self.inside.run.args = args.into_iter().map(Into::into).collect();
        self
    }

    /// Runs the command in this directory.
    pub fn workdir(mut self, workdir: impl Into<String>) -> Self {
        self.inside.run.workdir = Some(workdir.into());
        self
    }

    /// Runs the command as this user, by name or number.
    pub fn user(mut self, user: impl Into<String>) -> Self {
        self.inside.run.user = Some(user.into());
        self
    }

    /// What happens when the command ends; the machine stops unless said.
    pub fn when_it_ends(mut self, when: WhenItEnds) -> Self {
        self.inside.run.when_it_ends = Some(when);
        self
    }

    /// Asks the command to end with this signal when the machine is stopped, such as `TERM` or `RTMIN+3`.
    pub fn stop_signal(mut self, signal: impl Into<String>) -> Self {
        self.inside.run.stop_signal = Some(signal.into());
        self
    }

    /// Gives the command this variable: text, or a secret.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<EnvValue>) -> Self {
        self.inside
            .environment
            .env
            .insert(name.into(), value.into());
        self
    }

    /// Gives the command every secret of the store as a variable of the same name.
    pub fn env_from(mut self, store: impl Into<StoreId>) -> Self {
        self.inside.environment.env_from.push(store.into());
        self
    }

    /// Writes a secret into a file inside the machine.
    pub fn file(mut self, file: SecretFile) -> Self {
        self.inside.environment.files.push(file);
        self
    }

    /// Has the machine use this guest service.
    pub fn service(mut self, service: UsesService) -> Self {
        self.inside.services.push(service);
        self
    }

    fn into_request(self) -> Result<(Client, api::CreateRequest), Error> {
        let size = self.size.wire("start.oci.size")?;
        Ok(self
            .common
            .request(virtax_machine::proto::start::From::Oci(Box::new(
                virtax_machine::proto::FromOci {
                    interrupt_controller: self
                        .interrupt_controller
                        .map(|controller| controller.wire() as i32),
                    disk: self.boot.into(),
                    size: Some(size),
                    inside: Some(self.inside.wire()),
                },
            ))))
    }
}

/// Makes an efi machine: [`Machines::create_efi`]. Add to it with its methods, then `.await` it, or
/// [`wait`](Self::wait) until it runs.
#[derive(Clone, Debug)]
#[must_use = "a machine is made only when this is awaited"]
pub struct CreateEfi {
    common: Common,
    boot: DiskId,
    size: Size,
    architecture: Option<crate::Architecture>,
}

impl CreateEfi {
    creating!();

    /// Never grown past this while it runs.
    pub fn most(mut self, most: Most) -> Self {
        self.size.most = Some(most);
        self
    }

    /// The architecture of the system on its boot disk, which a disk that brings its own system does not say; unless
    /// said, what the cluster chooses.
    ///
    /// # Errors
    ///
    /// When awaited, [`Conflict::OtherArchitecture`](crate::Conflict::OtherArchitecture) for a boot disk of another
    /// architecture, [`Unavailable::NoFirmwareThere`](crate::Unavailable::NoFirmwareThere) for arm64 while virtax
    /// carries no firmware for it, and [`Unavailable::RulesNotAgreed`](crate::Unavailable::RulesNotAgreed) for any but
    /// x86-64 while the cluster's rules do not know architectures.
    pub fn architecture(mut self, architecture: crate::Architecture) -> Self {
        self.architecture = Some(architecture);
        self
    }

    fn into_request(self) -> Result<(Client, api::CreateRequest), Error> {
        let size = self.size.wire("start.efi.size")?;
        Ok(self.common.request(virtax_machine::proto::start::From::Efi(
            virtax_machine::proto::FromEfi {
                architecture: self
                    .architecture
                    .map(|architecture| architecture.wire() as i32),
                disk: self.boot.into(),
                size: Some(size),
            },
        )))
    }
}

/// Makes a machine that carries on from a point: [`Machines::create_from_point`]. Add to it with its methods, then
/// `.await` it, or [`wait`](Self::wait) until it runs.
#[derive(Clone, Debug)]
#[must_use = "a machine is made only when this is awaited"]
pub struct CreateFromPoint {
    common: Common,
    point: PointId,
    boot: DiskId,
}

impl CreateFromPoint {
    creating!();

    fn into_request(self) -> Result<(Client, api::CreateRequest), Error> {
        Ok(self
            .common
            .request(virtax_machine::proto::start::From::Point(
                virtax_machine::proto::FromPoint {
                    point: self.point.into(),
                    disk: self.boot.into(),
                },
            )))
    }
}

macro_rules! created {
    ($builder:ty) => {
        sends!($builder => Machine, |this| {
            let (client, request) = this.into_request()?;
            let placed = client.services.machine.clone().create(request).await?;
            Machine::from_wire(placed.into_inner())
        });
    };
}

created!(CreateOci);
created!(CreateEfi);
created!(CreateFromPoint);

/// Changes a machine's name, labels or tags: [`MachineHandle::update`]. What is given replaces what it had,
/// whole; an empty name takes the name away.
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct UpdateMachine {
    client: Client,
    id: MachineId,
    described: Describing,
}

impl UpdateMachine {
    describing!();
}

sends!(UpdateMachine => Machine, |this| {
    let request = api::UpdateRequest {
        machine: this.id.into(),
        described: this.described.wire(),
    };
    let placed = this.client.services.machine.clone().update(request).await?;
    Machine::from_wire(placed.into_inner())
});

#[derive(Clone, Copy, Debug)]
enum Step {
    Start,
    Pause,
    Resume,
    Hibernate,
    Wake,
}

impl Step {
    const fn until(self) -> Phase {
        match self {
            Self::Start | Self::Resume | Self::Wake => Phase::Running,
            Self::Pause => Phase::Paused,
            Self::Hibernate => Phase::Hibernated,
        }
    }

    const fn doing(self) -> Option<crate::Doing> {
        match self {
            Self::Start | Self::Wake => Some(crate::Doing::Start),
            Self::Hibernate => Some(crate::Doing::Hibernation),
            Self::Pause | Self::Resume => None,
        }
    }
}

/// Asks for a machine to start, pause, resume, hibernate or wake. `.await` it for the answer, which comes as soon
/// as the cluster has agreed, or [`wait`](Self::wait) until the machine is there.
#[derive(Clone, Debug)]
#[must_use = "nothing is asked until this is awaited"]
pub struct Lifecycle {
    client: Client,
    id: MachineId,
    step: Step,
}

async fn ask(client: &Client, id: MachineId, step: Step) -> Result<crate::Wanted, Error> {
    let mut machine = client.services.machine.clone();
    let machine_id: String = id.into();
    let wanted = match step {
        Step::Start => {
            machine
                .start(api::StartRequest {
                    machine: machine_id,
                })
                .await?
        }
        Step::Pause => {
            machine
                .pause(api::PauseRequest {
                    machine: machine_id,
                })
                .await?
        }
        Step::Resume => {
            machine
                .resume(api::ResumeRequest {
                    machine: machine_id,
                })
                .await?
        }
        Step::Hibernate => {
            machine
                .hibernate(api::HibernateRequest {
                    machine: machine_id,
                })
                .await?
        }
        Step::Wake => {
            machine
                .wake(api::WakeRequest {
                    machine: machine_id,
                })
                .await?
        }
    };
    Ok(crate::Wanted::from_wire(wanted.into_inner()))
}

impl Lifecycle {
    /// Asks, then waits until the machine is there: see [`Arriving`].
    pub fn wait(self) -> Arriving {
        let id = self.id.clone();
        let client = self.client.clone();
        Arriving::new(
            self.client,
            Some(self.id),
            Until::Phase(self.step.until()),
            self.step.doing(),
            async move {
                ask(&client, id.clone(), self.step).await?;
                Ok(id)
            },
        )
    }
}

sends!(Lifecycle => crate::Wanted, |this| ask(&this.client, this.id, this.step).await);

/// Asks for a machine to stop: [`MachineHandle::stop`]. `.await` it for the answer, or [`wait`](Self::wait)
/// until the machine has stopped.
#[derive(Clone, Debug)]
#[must_use = "nothing is asked until this is awaited"]
pub struct Stop {
    client: Client,
    id: MachineId,
    force: Option<bool>,
    grace: Option<Duration>,
}

impl Stop {
    /// Ends it at once, without asking it to shut down.
    pub fn force(mut self) -> Self {
        self.force = Some(true);
        self
    }

    /// Gives a running machine this long to shut down by itself before it is ended; ten seconds unless said. In
    /// whole seconds: a span with a part of a second is refused, [`Invalid::NotAsGiven`](crate::Invalid::NotAsGiven),
    /// before anything is sent.
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = Some(grace);
        self
    }

    async fn ask(client: &Client, request: api::StopRequest) -> Result<crate::Wanted, Error> {
        let wanted = client.services.machine.clone().stop(request).await?;
        Ok(crate::Wanted::from_wire(wanted.into_inner()))
    }

    fn request(&self) -> Result<api::StopRequest, Error> {
        Ok(api::StopRequest {
            machine: self.id.clone().into(),
            force: self.force,
            grace: self
                .grace
                .map(|grace| wire::as_given("grace", Carried::Seconds(grace)))
                .transpose()?,
        })
    }

    /// Asks, then waits until the machine has stopped: see [`Arriving`].
    pub fn wait(self) -> Arriving {
        let request = match self.request() {
            Ok(request) => request,
            Err(refused) => return Arriving::refused(refused),
        };
        let client = self.client.clone();
        let id = self.id.clone();
        Arriving::new(
            self.client,
            Some(self.id),
            Until::Phase(Phase::Stopped),
            None,
            async move {
                Self::ask(&client, request).await?;
                Ok(id)
            },
        )
    }
}

sends!(Stop => crate::Wanted, |this| {
    let request = this.request()?;
    Stop::ask(&this.client, request).await
});

/// Takes a point of a machine: [`MachineHandle::capture`].
#[derive(Clone, Debug)]
#[must_use = "nothing is taken until this is awaited"]
pub struct Capture {
    client: Client,
    id: MachineId,
    described: Describing,
}

impl Capture {
    /// Takes the point, then waits until it is ready or could not be kept: [`ReadyPoint`].
    pub fn wait(self) -> ReadyPoint {
        let client = self.client.clone();
        ReadyPoint::after(client, std::future::IntoFuture::into_future(self))
    }

    describing!();
}

sends!(Capture => Point, |this| {
    let request = api::CaptureRequest {
        machine: this.id.into(),
        described: this.described.wire(),
    };
    let point = this.client.services.machine.clone().capture(request).await?;
    Point::from_wire(point.into_inner())
});

/// Moves a machine to another worker: [`MachineHandle::move_`]. `.await` it for the answer, or
/// [`wait`](Self::wait) until it runs where it went.
#[derive(Clone, Debug)]
#[must_use = "nothing is moved until this is awaited"]
pub struct Move {
    client: Client,
    id: MachineId,
    to: Option<NodeName>,
    held_still_at_most: Option<Duration>,
}

impl Move {
    /// To this worker, rather than the one the cluster picks.
    pub fn to(mut self, worker: impl Into<NodeName>) -> Self {
        self.to = Some(worker.into());
        self
    }

    /// Holds the machine still for the switch for no longer than this, such as 50 ms, rather than what the cluster
    /// is set to. The rounds of the move aim at it, or at the cluster's aim when that is shorter, and a switch that
    /// cannot be done within it is called off: the machine runs on where it was. In whole milliseconds: a span with a
    /// part of a millisecond is refused, [`Invalid::NotAsGiven`](crate::Invalid::NotAsGiven), before anything is sent.
    pub fn held_still_at_most(mut self, span: Duration) -> Self {
        self.held_still_at_most = Some(span);
        self
    }

    fn request(&self) -> Result<api::MoveRequest, Error> {
        Ok(api::MoveRequest {
            machine: self.id.clone().into(),
            to: self.to.clone().map(String::from),
            held_still_at_most: self
                .held_still_at_most
                .map(|span| wire::as_given("held_still_at_most", Carried::Millis(span)))
                .transpose()?,
        })
    }

    /// Asks, then waits until the machine runs, or is paused, where it went: see [`Arriving`]. It has got there only
    /// once it is on the worker the move's answer said it was going to, and that worker no longer holds it as arriving: until then the worker it came from can still bring
    /// it back, and a move brought back ends in its call-off.
    pub fn wait(self) -> Arriving {
        let request = match self.request() {
            Ok(request) => request,
            Err(refused) => return Arriving::refused(refused),
        };
        let client = self.client.clone();
        Arriving::moving(self.client, self.id, async move {
            let placed = client
                .services
                .machine
                .clone()
                .r#move(request)
                .await?
                .into_inner();
            let to = placed.moving.map(NodeName::from);
            let from = to.as_ref().and(placed.on.map(NodeName::from));
            Ok((from, to))
        })
    }
}

sends!(Move => Machine, |this| {
    let request = this.request()?;
    let placed = this.client.services.machine.clone().r#move(request).await?;
    Machine::from_wire(placed.into_inner())
});

/// Brings back a machine moved to a worker which has not run it: [`MachineHandle::back`].
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct Back {
    client: Client,
    id: MachineId,
    silent: bool,
}

impl Back {
    /// The worker it moved to is down or cut off, and the caller has made sure it does not run the machine.
    pub fn silent(mut self) -> Self {
        self.silent = true;
        self
    }
}

sends!(Back => Machine, |this| {
    let request = api::BackRequest {
        machine: this.id.clone().into(),
        silent: this.silent.then_some(true),
    };
    let placed = this.client.services.machine.clone().back(request).await?;
    Machine::from_wire(placed.into_inner())
});

/// Changes a running machine's processors and memory to the totals given: [`MachineHandle::resize`].
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct Resize {
    client: Client,
    id: MachineId,
    cpus: Option<u32>,
    memory: Option<Bytes>,
}

impl Resize {
    /// This many processors in all.
    pub fn cpus(mut self, cpus: u32) -> Self {
        self.cpus = Some(cpus);
        self
    }

    /// This much memory in all, in steps of 128 MiB from what it started with.
    pub fn memory(mut self, memory: Bytes) -> Self {
        self.memory = Some(memory);
        self
    }
}

sends!(Resize => Machine, |this| {
    let request = api::ResizeRequest {
        machine: this.id.into(),
        cpus: this.cpus,
        memory: this.memory.map(|memory| memory.sent("memory")).transpose()?,
    };
    let placed = this.client.services.machine.clone().resize(request).await?;
    Machine::from_wire(placed.into_inner())
});

/// Gives a machine a disk under the next free name: [`MachineHandle::add_block`].
#[derive(Clone, Debug)]
#[must_use = "nothing is added until this is awaited"]
pub struct AddBlock {
    handle: MachineHandle,
    block: Block,
}

impl AddBlock {
    /// An oci machine mounts the disk's file system here.
    pub fn mount_at(mut self, path: impl Into<String>) -> Self {
        self.block.mount_at = Some(path.into());
        self
    }
}

sends!(AddBlock => Machine, |this| {
    let mut block = this.block;
    block.name = this.handle.next_name("block").await?;
    this.handle.plug(block).await
});

/// Gives a machine a net under the next free name: [`MachineHandle::add_net`].
#[derive(Clone, Debug)]
#[must_use = "nothing is added until this is awaited"]
pub struct AddNet {
    handle: MachineHandle,
    net: Net,
}

impl AddNet {
    /// With this address, which has to be free.
    pub fn address(mut self, address: impl Into<String>) -> Self {
        self.net.address = Some(address.into());
        self
    }

    /// Sending to the outside only as this says.
    pub fn egress(mut self, egress: Egress) -> Self {
        self.net = self.net.egress(egress);
        self
    }

    /// Found on its network by this name too; several add up.
    pub fn found_as(mut self, name: impl Into<String>) -> Self {
        self.net.names.push(name.into());
        self
    }
}

sends!(AddNet => Machine, |this| {
    let mut net = this.net;
    net.name = this.handle.next_name("net").await?;
    this.handle.plug(net).await
});

/// Which of a removed machine's disks go after it: [`RemoveMachine::disks`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoveDisks {
    /// Its boot disk alone.
    Boot,
    /// Every disk it had.
    All,
}

/// What a removal did: the machine, the disks removed after it, and the disks it left, the boot disk first.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Removed {
    /// The machine.
    pub removed: MachineId,
    /// The disks removed after it; none unless [`RemoveMachine::disks`] was given.
    pub disks: Vec<DiskId>,
    /// The disks it had that stay.
    pub left: Vec<DiskId>,
}

/// Removes a machine: [`MachineHandle::remove`]. `.await` it, with [`disks`](Self::disks) to remove its disks too.
///
/// # Errors
///
/// [`Conflict::WrongPhase`](crate::Conflict::WrongPhase) when it is running or paused: stop it first. With
/// [`disks`](Self::disks), the first disk that cannot be removed ends it with that disk's failure; the machine and
/// the disks before that one are removed by then; and an answer that names no disk at all, as a control node of a
/// build before it named them gives, or one that could not tell which disks the machine had at that change, ends it
/// with [`Unavailable::DisksNotSaid`](crate::Unavailable::DisksNotSaid), no disk removed.
#[derive(Clone, Debug)]
#[must_use = "nothing is removed until this is awaited"]
pub struct RemoveMachine {
    client: Client,
    id: MachineId,
    disks: Option<RemoveDisks>,
}

impl RemoveMachine {
    /// Removes its boot disk, or every disk it had, after it, one `disk.remove` after another.
    pub fn disks(mut self, disks: RemoveDisks) -> Self {
        self.disks = Some(disks);
        self
    }
}

sends!(RemoveMachine => Removed, |this| {
    let request = api::RemoveRequest {
        machine: this.id.into(),
    };
    let answer = this.client.services.machine.clone().remove(request).await?.into_inner();
    let mut left: Vec<DiskId> = answer.left.into_iter().map(DiskId::from).collect();
    if this.disks.is_some() && left.is_empty() {
        return Err(Error::Unavailable(crate::Unavailable::DisksNotSaid {
            machine: answer.removed.into(),
        }));
    }
    let going = match this.disks {
        None => 0,
        Some(RemoveDisks::Boot) => left.len().min(1),
        Some(RemoveDisks::All) => left.len(),
    };
    let mut disks = Vec::with_capacity(going);
    for disk in left.drain(..going) {
        this.client.disk(&disk).remove().await?;
        disks.push(disk);
    }
    Ok(Removed {
        removed: answer.removed.into(),
        disks,
        left,
    })
});
