//! Disks: the blocks machines boot from and keep their data on.

use std::collections::BTreeMap;
use std::time::SystemTime;

use std::future::IntoFuture;

use virtax_client::api::disk as api;
use virtax_machine::proto as model;

use crate::Error;
use crate::client::Client;
use crate::ids::{CredentialId, DiskId, NodeName};
use crate::machine::SecretRef;
use crate::units::Bytes;
use crate::wire::{self, Describing, Matching, describing, matching, sends};

/// Whether a disk can be used yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiskState {
    /// It is still being made, as a disk from an image is until the image has been turned into a block.
    Making {
        /// Why it is not ready yet, in words, when that is known.
        waiting: Option<String>,
    },
    /// It can be used.
    Ready,
    /// It could not be made, and never becomes ready.
    Failed {
        /// Why, in words.
        why: String,
    },
}

/// What an OCI image says to run, kept with a disk made from it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ImageSays {
    /// The image.
    pub image: String,
    /// What it runs first.
    pub command: Vec<String>,
    /// Its arguments.
    pub args: Vec<String>,
    /// Its variables.
    pub env: BTreeMap<String, String>,
    /// The directory it runs in.
    pub workdir: Option<String>,
    /// The user it runs as.
    pub user: Option<String>,
    /// The signal that asks it to end.
    pub stop_signal: Option<String>,
}

/// How far the cluster has got with keeping a pinned disk or point on every worker that could run a machine made from
/// it. Pinning is worked towards, never waited for: each worker fetches what it lacks by itself.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Pinned {
    /// The workers that have all of it on their own disks now.
    pub on: Vec<NodeName>,
    /// The workers it is pinned to, when it was pinned to some and not to all.
    pub to: Option<Vec<NodeName>>,
    /// How many workers it is to be on: those it was pinned to, or else every worker of its architecture the cluster
    /// has. It is on all of them when `on` names that many, and on none yet while there is no such worker. A disk
    /// that says no architecture, one made empty or from a URL, is kept on every worker of the cluster.
    pub workers: u32,
    /// Why a worker has not all of it yet, in words, when that is known: it is being fetched, or that worker's own
    /// disk has no room for it.
    pub waiting: Option<String>,
}

impl Pinned {
    pub(crate) fn from_wire(pinned: Option<model::Pinned>) -> Option<Self> {
        pinned.map(|pinned| Self {
            on: pinned.on.into_iter().map(NodeName::from).collect(),
            to: (!pinned.to.is_empty())
                .then(|| pinned.to.into_iter().map(NodeName::from).collect()),
            workers: pinned.workers,
            waiting: pinned.waiting.and_then(wire::some),
        })
    }
}

/// A disk, as the cluster has it.
///
/// A machine's flush of it is answered as soon as the storage server on its worker has the write, in memory, and the
/// worker pushes it to the pool in the background. A worker that is told to stop pushes everything first; only a
/// worker that dies without warning loses what it had not pushed yet, never more than one layer may have unpushed.
/// No setting makes a flush wait for the pool.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Disk {
    /// Its id.
    pub id: DiskId,
    /// Its name; empty when it was given none.
    pub name: String,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was made.
    pub made: Option<SystemTime>,
    /// Its size; a disk from an image or a URL has it once it is ready.
    pub size: Bytes,
    /// Whether it can be used yet.
    pub state: DiskState,
    /// Whether it never changes: a frozen disk can be copied, and no machine can have it as a block. The disks of a
    /// point are frozen.
    pub frozen: bool,
    /// What the image it was made from says to run.
    pub says: Option<ImageSays>,
    /// Why what the disk holds cannot be vouched for: a layer it shares was told whole naming a place in the pool that
    /// another layer holds. Such a disk is not copied and no machine is started from it
    /// ([`Conflict::DiskInDoubt`](crate::Conflict::DiskInDoubt)), from rules 5. From the rules that hold it, it is put
    /// to no new use either: no machine is made with it, it is plugged into none, and no machine that has it is
    /// captured. A machine that has it runs on.
    pub doubtful: Option<String>,
    /// The worker whose local store does not have the disk's newest writes, as it said: such a disk can be removed
    /// and is not used ([`Conflict::DiskLost`](crate::Conflict::DiskLost)) unless that worker's store comes back with
    /// them. From rules 12.
    pub lost: Option<NodeName>,
    /// For a disk made from an image, the architecture of the image's variant it was made of, kept with every copy;
    /// none for a disk made empty or from an address, which says nothing of what it holds, and for one the cluster made
    /// before it knew architectures.
    pub architecture: Option<crate::Architecture>,
    /// There when the disk is pinned: how far the cluster has got with keeping it on every worker of its
    /// architecture.
    pub pinned: Option<Pinned>,
}

impl Disk {
    pub(crate) fn from_wire(disk: model::Disk) -> Self {
        let architecture = disk.architecture.and_then(crate::Architecture::of_wire);
        let state = match (disk.ready, disk.failed.and_then(wire::some)) {
            (_, Some(why)) => DiskState::Failed { why },
            (true, None) => DiskState::Ready,
            (false, None) => DiskState::Making {
                waiting: disk.waiting.and_then(wire::some),
            },
        };
        Self {
            id: disk.id.into(),
            name: disk.name,
            labels: wire::labels(disk.labels),
            tags: disk.tags,
            made: wire::time(disk.made.as_ref()),
            size: Bytes::new(disk.size),
            state,
            frozen: disk.frozen,
            says: disk
                .says
                .filter(|says| !says.image.is_empty())
                .map(|says| ImageSays {
                    image: says.image,
                    command: says.command,
                    args: says.args,
                    env: wire::labels(says.env),
                    workdir: says.workdir,
                    user: says.user,
                    stop_signal: says.stop_signal,
                }),
            doubtful: disk.doubtful.and_then(wire::some),
            lost: disk.lost.and_then(wire::some).map(NodeName::from),
            architecture,
            pinned: Pinned::from_wire(disk.pinned),
        }
    }
}

impl Client {
    /// Making and finding disks.
    #[must_use]
    pub fn disks(&self) -> Disks {
        Disks {
            client: self.clone(),
        }
    }

    /// One disk, by its id.
    #[must_use]
    pub fn disk(&self, id: impl Into<DiskId>) -> DiskHandle {
        DiskHandle {
            client: self.clone(),
            id: id.into(),
        }
    }
}

/// Making and finding disks: [`Client::disks`].
#[derive(Clone, Debug)]
pub struct Disks {
    client: Client,
}

impl Disks {
    /// A new disk of this size, made in the background: an empty ext4 file system that is ready once it is made.
    /// `.wait()` on the builder, or [`DiskHandle::ready`], waits for it; a machine given a disk that is not ready yet
    /// is refused with [`Conflict::NotReady`](crate::Conflict::NotReady).
    ///
    /// ```no_run
    /// # async fn example(client: virtax::Client) -> Result<(), virtax::Error> {
    /// let data = client.disks().create(virtax::Bytes::gib(20)).name("data").wait().await?;
    /// println!("{} is {:?}", data.id, data.state);
    /// # Ok(())
    /// # }
    /// ```
    pub fn create(&self, size: Bytes) -> CreateDisk {
        CreateDisk {
            client: self.client.clone(),
            size,
            described: Describing::default(),
        }
    }

    /// A new disk with an OCI image's files, such as `docker.io/library/postgres:17`, made in the background: it
    /// answers at once, and `.wait()` on the builder, or [`DiskHandle::ready`], waits until the image is a disk. It
    /// boots an oci machine.
    pub fn from_image(&self, image: impl Into<String>) -> FromImage {
        FromImage {
            client: self.client.clone(),
            image: image.into(),
            signed_in: None,
            architecture: None,
            described: Describing::default(),
        }
    }

    /// A new disk that holds, byte for byte, the raw disk image a URL serves, made in the background: it answers at
    /// once, and `.wait()` on the builder, or [`DiskHandle::ready`], waits until all of it has arrived. It boots an efi
    /// machine.
    pub fn from_url(&self, url: impl Into<String>) -> FromUrl {
        FromUrl {
            client: self.client.clone(),
            url: url.into(),
            described: Describing::default(),
        }
    }

    /// One disk.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDisk`](crate::Missing::NoSuchDisk) when there is none of this id.
    pub async fn get(&self, id: impl Into<DiskId>) -> Result<Disk, Error> {
        let request = api::GetRequest {
            disk: id.into().into(),
        };
        let disk = self.client.services.disk.clone().get(request).await?;
        Ok(Disk::from_wire(disk.into_inner()))
    }

    /// Every disk, or fewer when the list is narrowed.
    pub fn list(&self) -> ListDisks {
        ListDisks {
            client: self.client.clone(),
            request: api::ListRequest::default(),
            matching: Matching::default(),
        }
    }
}

/// One disk: [`Client::disk`].
#[derive(Clone, Debug)]
pub struct DiskHandle {
    client: Client,
    id: DiskId,
}

impl DiskHandle {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> &DiskId {
        &self.id
    }

    /// The disk as the cluster has it now.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDisk`](crate::Missing::NoSuchDisk) when there is none of this id.
    pub async fn get(&self) -> Result<Disk, Error> {
        self.client.disks().get(&self.id).await
    }

    /// Answers when the disk is ready, or could not be made, however long that takes.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDisk`](crate::Missing::NoSuchDisk) when there is none of this id.
    pub async fn ready(&self) -> Result<Disk, Error> {
        let request = api::ReadyRequest {
            disk: self.id.clone().into(),
        };
        let disk = self.client.services.disk.clone().ready(request).await?;
        Ok(Disk::from_wire(disk.into_inner()))
    }

    /// Makes the disk this large; a running machine that has it sees the new size at once.
    ///
    /// # Errors
    ///
    /// [`Invalid::NotSmaller`](crate::Invalid::NotSmaller) for a smaller size,
    /// [`Conflict::DiskFrozen`](crate::Conflict::DiskFrozen) for a frozen disk, and
    /// [`Conflict::NotReady`](crate::Conflict::NotReady) for a disk still being made: grow it once it is ready.
    pub async fn grow(&self, size: Bytes) -> Result<Disk, Error> {
        let request = api::GrowRequest {
            disk: self.id.clone().into(),
            size: size.sent("size")?,
        };
        let disk = self.client.services.disk.clone().grow(request).await?;
        Ok(Disk::from_wire(disk.into_inner()))
    }

    /// A new disk that shares everything this one holds at this instant, and from then on writes to a layer of its
    /// own. Nothing is copied, yet it is made in the background like any disk: `.wait()` on the builder, or
    /// [`DiskHandle::ready`], waits for it.
    pub fn copy(&self) -> CopyDisk {
        CopyDisk {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Changes its name, labels or tags.
    pub fn update(&self) -> UpdateDisk {
        UpdateDisk {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Pins the disk: the cluster keeps all of it, every layer it reads from, on the own disk of every worker of its
    /// architecture, or of the workers named with [`PinDisk::on`], so that a machine made from it starts without
    /// reading the pool, and placement puts such a machine on a worker that has it when it can. Of a disk that is
    /// not frozen, only what no longer changes is kept. Answered at once, with the disk as it is then; a disk pinned
    /// already is kept where this pin says from then on.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDisk`](crate::Missing::NoSuchDisk) when there is none of this id,
    /// [`Conflict::NotReady`](crate::Conflict::NotReady) while it is being made,
    /// [`Missing::NoSuchNode`](crate::Missing::NoSuchNode), [`Invalid::NotWorker`](crate::Invalid::NotWorker) and
    /// [`Conflict::WorkerOtherArchitecture`](crate::Conflict::WorkerOtherArchitecture) for a worker named that is
    /// none of its architecture, [`Exhausted::NoRoomToPin`](crate::Exhausted::NoRoomToPin) when a worker's own
    /// disk has no room for all of it: then nothing is pinned, and
    /// [`Unavailable::RulesNotAgreed`](crate::Unavailable::RulesNotAgreed) while the cluster has not agreed to rules 9.
    pub fn pin(&self) -> PinDisk {
        PinDisk {
            client: self.client.clone(),
            id: self.id.clone(),
            on: Vec::new(),
        }
    }

    /// Stops keeping the disk on every worker: each keeps what it has of it as any layer of the pool, while there is
    /// room. A disk that was not pinned stays as it is.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchDisk`](crate::Missing::NoSuchDisk) when there is none of this id, and
    /// [`Unavailable::RulesNotAgreed`](crate::Unavailable::RulesNotAgreed) while the cluster has not agreed to rules 9.
    pub async fn unpin(&self) -> Result<Disk, Error> {
        let request = api::UnpinRequest {
            disk: self.id.clone().into(),
        };
        let disk = self.client.services.disk.clone().unpin(request).await?;
        Ok(Disk::from_wire(disk.into_inner()))
    }

    /// Removes a disk no machine has as a block; what it shares with other disks stays for them.
    ///
    /// # Errors
    ///
    /// [`Conflict::DiskInUse`](crate::Conflict::DiskInUse) while a machine has it, and
    /// [`Conflict::DiskHeld`](crate::Conflict::DiskHeld) while a point has it.
    pub async fn remove(&self) -> Result<DiskId, Error> {
        let request = api::RemoveRequest {
            disk: self.id.clone().into(),
        };
        let removed = self.client.services.disk.clone().remove(request).await?;
        Ok(removed.into_inner().removed.into())
    }
}

/// Pins a disk: [`DiskHandle::pin`].
#[derive(Clone, Debug)]
#[must_use = "a disk is pinned only when this is awaited"]
pub struct PinDisk {
    client: Client,
    id: DiskId,
    on: Vec<NodeName>,
}

impl PinDisk {
    /// A worker to keep it on; call once for each. Every worker of its architecture when none is named.
    pub fn on(mut self, worker: impl Into<NodeName>) -> Self {
        self.on.push(worker.into());
        self
    }
}

sends!(PinDisk => Disk, |this| {
    let request = api::PinRequest {
        disk: this.id.into(),
        on: this.on.into_iter().map(String::from).collect(),
    };
    let disk = this.client.services.disk.clone().pin(request).await?;
    Ok(Disk::from_wire(disk.into_inner()))
});

/// Makes an empty disk: [`Disks::create`].
#[derive(Clone, Debug)]
#[must_use = "a disk is made only when this is awaited"]
pub struct CreateDisk {
    client: Client,
    size: Bytes,
    described: Describing,
}

impl CreateDisk {
    /// Makes the disk, then waits until it is ready or could not be made: [`ReadyDisk`].
    pub fn wait(self) -> ReadyDisk {
        ReadyDisk::after(self.client.clone(), self.into_future())
    }

    describing!();
}

sends!(CreateDisk => Disk, |this| {
    let request = api::CreateRequest {
        size: this.size.sent("size")?,
        described: this.described.wire(),
    };
    let disk = this.client.services.disk.clone().create(request).await?;
    Ok(Disk::from_wire(disk.into_inner()))
});

/// Makes a disk and waits until it is ready or could not be made: the disk-making builders' `.wait()`. It is the call
/// that makes the disk and then [`DiskHandle::ready`], two calls. A disk that could not be made comes back with
/// [`DiskState::Failed`] and the reason.
#[must_use = "nothing is made until this is awaited"]
pub struct ReadyDisk(
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Disk, Error>> + Send>>,
);

impl std::fmt::Debug for ReadyDisk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadyDisk")
    }
}

impl ReadyDisk {
    fn after(
        client: Client,
        made: impl std::future::Future<Output = Result<Disk, Error>> + Send + 'static,
    ) -> Self {
        Self(Box::pin(async move {
            let disk = made.await?;
            client.disk(&disk.id).ready().await
        }))
    }
}

impl std::future::Future for ReadyDisk {
    type Output = Result<Disk, Error>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

/// The password a disk from a private image signs in to its registry with. Its [`Debug`] never shows a written-out
/// password.
#[derive(Clone, PartialEq, Eq)]
pub enum Password {
    /// Written out.
    Text(String),
    /// A secret the cluster keeps.
    Secret(SecretRef),
}

impl std::fmt::Debug for Password {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Text(_) => f.write_str("Text(…)"),
            Self::Secret(secret) => f.debug_tuple("Secret").field(secret).finish(),
        }
    }
}

impl From<SecretRef> for Password {
    fn from(secret: SecretRef) -> Self {
        Self::Secret(secret)
    }
}

impl From<&str> for Password {
    fn from(text: &str) -> Self {
        Self::Text(text.to_owned())
    }
}

impl From<String> for Password {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

#[derive(Clone, Debug)]
enum SignedIn {
    Credential(CredentialId),
    As {
        username: String,
        password: Password,
    },
}

/// Makes a disk from an OCI image: [`Disks::from_image`].
#[derive(Clone, Debug)]
#[must_use = "a disk is made only when this is awaited"]
pub struct FromImage {
    client: Client,
    image: String,
    signed_in: Option<SignedIn>,
    architecture: Option<crate::Architecture>,
    described: Describing,
}

impl FromImage {
    /// Makes the disk, then waits until it is ready or could not be made: [`ReadyDisk`].
    pub fn wait(self) -> ReadyDisk {
        ReadyDisk::after(self.client.clone(), self.into_future())
    }

    /// Fetches the image signed in as this registry credential, which has to be for the image's registry.
    pub fn credential(mut self, credential: impl Into<CredentialId>) -> Self {
        self.signed_in = Some(SignedIn::Credential(credential.into()));
        self
    }

    /// Fetches the image signed in as this user, for this one image.
    pub fn sign_in(mut self, username: impl Into<String>, password: impl Into<Password>) -> Self {
        self.signed_in = Some(SignedIn::As {
            username: username.into(),
            password: password.into(),
        });
        self
    }

    /// Makes the disk of the image's variant of this architecture; unless said, of what the cluster chooses. The disk
    /// fails, and never becomes ready, when the image has no variant of it.
    ///
    /// # Errors
    ///
    /// When awaited, [`Unavailable::RulesNotAgreed`](crate::Unavailable::RulesNotAgreed) for any architecture but
    /// x86-64 while the cluster's rules do not know architectures.
    pub fn architecture(mut self, architecture: crate::Architecture) -> Self {
        self.architecture = Some(architecture);
        self
    }

    describing!();
}

sends!(FromImage => Disk, |this| {
    let (credentials, credential) = match this.signed_in {
        None => (None, None),
        Some(SignedIn::Credential(credential)) => (None, Some(credential.into())),
        Some(SignedIn::As { username, password }) => (
            Some(api::Credentials {
                username,
                password: Some(match password {
                    Password::Text(text) => api::credentials::Password::Text(text),
                    Password::Secret(secret) => api::credentials::Password::Secret(secret.wire()),
                }),
            }),
            None,
        ),
    };
    let request = api::FromImageRequest {
        image: this.image,
        credentials,
        credential,
        described: this.described.wire(),
        architecture: this.architecture.map(|architecture| architecture.wire() as i32),
    };
    let disk = this.client.services.disk.clone().from_image(request).await?;
    Ok(Disk::from_wire(disk.into_inner()))
});

/// Makes a disk from a raw disk image a URL serves: [`Disks::from_url`].
#[derive(Clone, Debug)]
#[must_use = "a disk is made only when this is awaited"]
pub struct FromUrl {
    client: Client,
    url: String,
    described: Describing,
}

impl FromUrl {
    /// Makes the disk, then waits until it is ready or could not be made: [`ReadyDisk`].
    pub fn wait(self) -> ReadyDisk {
        ReadyDisk::after(self.client.clone(), self.into_future())
    }

    describing!();
}

sends!(FromUrl => Disk, |this| {
    let request = api::FromUrlRequest {
        url: this.url,
        described: this.described.wire(),
    };
    let disk = this.client.services.disk.clone().from_url(request).await?;
    Ok(Disk::from_wire(disk.into_inner()))
});

/// Copies a disk: [`DiskHandle::copy`].
#[derive(Clone, Debug)]
#[must_use = "a disk is copied only when this is awaited"]
pub struct CopyDisk {
    client: Client,
    id: DiskId,
    described: Describing,
}

impl CopyDisk {
    /// Makes the disk, then waits until it is ready or could not be made: [`ReadyDisk`].
    pub fn wait(self) -> ReadyDisk {
        ReadyDisk::after(self.client.clone(), self.into_future())
    }

    describing!();
}

sends!(CopyDisk => Disk, |this| {
    let request = api::CopyRequest {
        disk: this.id.into(),
        described: this.described.wire(),
    };
    let disk = this.client.services.disk.clone().copy(request).await?;
    Ok(Disk::from_wire(disk.into_inner()))
});

/// Changes a disk's name, labels or tags: [`DiskHandle::update`]. What is given replaces what it had, whole.
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct UpdateDisk {
    client: Client,
    id: DiskId,
    described: Describing,
}

impl UpdateDisk {
    describing!();
}

sends!(UpdateDisk => Disk, |this| {
    let request = api::UpdateRequest {
        disk: this.id.into(),
        described: this.described.wire(),
    };
    let disk = this.client.services.disk.clone().update(request).await?;
    Ok(Disk::from_wire(disk.into_inner()))
});

/// Lists disks: narrow it with its methods, then `.await` it.
#[derive(Debug)]
#[must_use = "a list is asked for only when it is awaited"]
pub struct ListDisks {
    client: Client,
    request: api::ListRequest,
    matching: Matching,
}

impl ListDisks {
    /// Only frozen disks, or only those that are not.
    pub fn frozen(mut self, frozen: bool) -> Self {
        self.request.frozen = Some(frozen);
        self
    }

    /// Only disks that no machine has as a block.
    pub fn unused(mut self) -> Self {
        self.request.unused = Some(true);
        self
    }

    matching!();
}

sends!(ListDisks => Vec<Disk>, |this| {
    let mut request = this.request;
    request.matching = this.matching.wire();
    let list = this.client.services.disk.clone().list(request).await?;
    Ok(list.into_inner().disks.into_iter().map(Disk::from_wire).collect())
});
