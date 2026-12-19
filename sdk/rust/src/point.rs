//! Points: a machine at one instant, its memory and every disk of the same moment, to make machines from.

use std::collections::BTreeMap;
use std::time::SystemTime;

use virtax_client::api::point as api;
use virtax_machine::proto as model;

use crate::Error;
use crate::client::Client;
use crate::disk::Disk;
use crate::ids::{DiskId, MachineId, PointId};
use crate::machine::{Inside, Shape};
use crate::wire::{self, Describing, Matching, describing, matching, sends};

/// Whether a point can start machines on any worker yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PointState {
    /// It is being kept in the pool; until then only the worker its machine was on can use it.
    Keeping,
    /// All of it is in the pool, and any worker can start a machine from it.
    Ready,
    /// It could not be kept, and never becomes ready: remove it.
    Failed {
        /// Why, in words.
        why: String,
    },
}

/// One of a point's disks, frozen as it was at that instant.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PointDisk {
    /// The block's name in the machine.
    pub name: String,
    /// The frozen disk.
    pub disk: DiskId,
}

/// A point, as the cluster has it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Point {
    /// Its id.
    pub id: PointId,
    /// The machine it was taken of.
    pub of: MachineId,
    /// Its name; empty when it was given none.
    pub name: String,
    /// Its labels.
    pub labels: BTreeMap<String, String>,
    /// Its tags.
    pub tags: Vec<String>,
    /// When it was taken.
    pub made: Option<SystemTime>,
    /// The machine's shape at that instant.
    pub shape: Shape,
    /// Each of the machine's disks as it was at that instant, frozen.
    pub disks: Vec<PointDisk>,
    /// For an oci machine: what it ran and was given at that instant.
    pub inside: Option<Inside>,
    /// Whether it can start machines on any worker yet.
    pub state: PointState,
    /// Why what the point holds cannot be vouched for: a layer it shares was told whole naming a place in the pool
    /// that another layer holds. No machine is started from it.
    pub doubtful: Option<String>,
    /// What its machine needed of a worker, and what a machine made from it needs.
    pub needs: crate::Needs,
}

impl Point {
    /// The frozen disk of the block of this name, such as `boot`.
    #[must_use]
    pub fn disk(&self, name: &str) -> Option<&DiskId> {
        self.disks
            .iter()
            .find(|disk| disk.name == name)
            .map(|disk| &disk.disk)
    }

    pub(crate) fn from_wire(point: model::Point) -> Result<Self, Error> {
        let doubtful = point.doubtful.clone().and_then(wire::some);
        let state = match (point.ready, point.failed.and_then(wire::some)) {
            (_, Some(why)) => PointState::Failed { why },
            (true, None) => PointState::Ready,
            (false, None) => PointState::Keeping,
        };
        Ok(Self {
            id: point.id.into(),
            of: point.of.into(),
            name: point.name,
            labels: wire::labels(point.labels),
            tags: point.tags,
            made: wire::time(point.made.as_ref()),
            shape: Shape::from_wire(point.shape.unwrap_or_default())?,
            disks: point
                .disks
                .into_iter()
                .map(|disk| PointDisk {
                    name: disk.name,
                    disk: disk.disk.into(),
                })
                .collect(),
            inside: point.inside.map(Inside::from_wire),
            state,
            doubtful,
            needs: crate::Needs::from_wire(point.needs),
        })
    }
}

impl Client {
    /// Finding points; a point is taken with [`MachineHandle::capture`](crate::MachineHandle::capture).
    #[must_use]
    pub fn points(&self) -> Points {
        Points {
            client: self.clone(),
        }
    }

    /// One point, by its id.
    #[must_use]
    pub fn point(&self, id: impl Into<PointId>) -> PointHandle {
        PointHandle {
            client: self.clone(),
            id: id.into(),
        }
    }
}

/// Finding points: [`Client::points`].
#[derive(Clone, Debug)]
pub struct Points {
    client: Client,
}

impl Points {
    /// One point.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPoint`](crate::Missing::NoSuchPoint) when there is none of this id.
    pub async fn get(&self, id: impl Into<PointId>) -> Result<Point, Error> {
        let request = api::GetRequest {
            point: id.into().into(),
        };
        let point = self.client.services.point.clone().get(request).await?;
        Point::from_wire(point.into_inner())
    }

    /// Every point, or fewer when the list is narrowed.
    pub fn list(&self) -> ListPoints {
        ListPoints {
            client: self.client.clone(),
            of: None,
            matching: Matching::default(),
        }
    }
}

/// One point: [`Client::point`].
#[derive(Clone, Debug)]
pub struct PointHandle {
    client: Client,
    id: PointId,
}

impl PointHandle {
    /// Its id.
    #[must_use]
    pub fn id(&self) -> &PointId {
        &self.id
    }

    /// The point as the cluster has it now.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPoint`](crate::Missing::NoSuchPoint) when there is none of this id.
    pub async fn get(&self) -> Result<Point, Error> {
        self.client.points().get(&self.id).await
    }

    /// Answers when the point is ready, or has failed, however long that takes.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPoint`](crate::Missing::NoSuchPoint) when there is none of this id.
    pub async fn ready(&self) -> Result<Point, Error> {
        let request = api::ReadyRequest {
            point: self.id.clone().into(),
        };
        let point = self.client.services.point.clone().ready(request).await?;
        Point::from_wire(point.into_inner())
    }

    /// A boot disk to carry on from the point with, made and waited for in one call: it waits until the point is
    /// ready, copies the point's boot disk and waits until the copy is ready, and answers the copy, for
    /// [`Machines::create_from_point`](crate::Machines::create_from_point). With a disk of your own, wait with
    /// [`PointHandle::ready`] alone. Dropping it gives up the wait only: a copy once asked for stays.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPoint`](crate::Missing::NoSuchPoint) when there is none of this id;
    /// [`Conflict::PointFailed`](crate::Conflict::PointFailed) when it could not be kept and never becomes ready;
    /// [`Missing::NoSuchDevice`](crate::Missing::NoSuchDevice) when its machine had no block named `boot`; and
    /// what [`DiskHandle::copy`](crate::DiskHandle::copy) and [`DiskHandle::ready`](crate::DiskHandle::ready) give.
    pub async fn boot_disk(&self) -> Result<Disk, Error> {
        let point = self.ready().await?;
        if let PointState::Failed { why } = point.state {
            return Err(Error::Conflict(crate::Conflict::PointFailed {
                point: point.id,
                why,
            }));
        }
        let Some(boot) = point.disk("boot") else {
            return Err(Error::Missing(crate::Missing::NoSuchDevice {
                name: "boot".to_owned(),
            }));
        };
        self.client.disk(boot).copy().wait().await
    }

    /// Changes its name, labels or tags.
    pub fn update(&self) -> UpdatePoint {
        UpdatePoint {
            client: self.client.clone(),
            id: self.id.clone(),
            described: Describing::default(),
        }
    }

    /// Removes the point, and its frozen disks with it. What machines and disks made from it share with it stays.
    ///
    /// # Errors
    ///
    /// [`Missing::NoSuchPoint`](crate::Missing::NoSuchPoint) when there is none of this id.
    pub async fn remove(&self) -> Result<PointId, Error> {
        let request = api::RemoveRequest {
            point: self.id.clone().into(),
        };
        let removed = self.client.services.point.clone().remove(request).await?;
        Ok(removed.into_inner().removed.into())
    }
}

/// Changes a point's name, labels or tags: [`PointHandle::update`]. What is given replaces what it had, whole.
#[derive(Clone, Debug)]
#[must_use = "nothing changes until this is awaited"]
pub struct UpdatePoint {
    client: Client,
    id: PointId,
    described: Describing,
}

impl UpdatePoint {
    describing!();
}

sends!(UpdatePoint => Point, |this| {
    let request = api::UpdateRequest {
        point: this.id.into(),
        described: this.described.wire(),
    };
    let point = this.client.services.point.clone().update(request).await?;
    Point::from_wire(point.into_inner())
});

/// Lists points: narrow it with its methods, then `.await` it.
#[derive(Debug)]
#[must_use = "a list is asked for only when it is awaited"]
pub struct ListPoints {
    client: Client,
    of: Option<MachineId>,
    matching: Matching,
}

impl ListPoints {
    /// Only the points of this machine.
    pub fn of(mut self, machine: impl Into<MachineId>) -> Self {
        self.of = Some(machine.into());
        self
    }

    matching!();
}

sends!(ListPoints => Vec<Point>, |this| {
    let request = api::ListRequest {
        of: this.of.map(String::from),
        matching: this.matching.wire(),
    };
    let list = this.client.services.point.clone().list(request).await?;
    list.into_inner()
        .points
        .into_iter()
        .map(Point::from_wire)
        .collect()
});

/// A point being taken and waited for: [`Capture::wait`](crate::Capture::wait). `.await` it for the point once it is
/// ready, after the call that takes it and then [`PointHandle::ready`], two calls. A point that could not be kept
/// comes back with [`PointState::Failed`] and the reason.
#[must_use = "nothing is taken until this is awaited"]
pub struct ReadyPoint(
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Point, Error>> + Send>>,
);

impl std::fmt::Debug for ReadyPoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadyPoint")
    }
}

impl ReadyPoint {
    pub(crate) fn after(
        client: Client,
        taken: impl std::future::Future<Output = Result<Point, Error>> + Send + 'static,
    ) -> Self {
        Self(Box::pin(async move {
            let point = taken.await?;
            client.point(&point.id).ready().await
        }))
    }
}

impl std::future::Future for ReadyPoint {
    type Output = Result<Point, Error>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}
