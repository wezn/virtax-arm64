use tonic::{Request, Response, Status};
use virtax_cluster::proto::{
    CopyDisk, CreateDisk, DiskFromImage, DiskFromUrl, GrowDisk, ImageCredentials, RemoveDisk,
    Removed, UpdateDisk, change::Change, image_credentials,
};
use virtax_cluster::state::Disks;
use virtax_control_api::disk::disk_server::Disk as Service;
use virtax_control_api::disk::{
    CopyRequest, CreateRequest, FromImageRequest, FromUrlRequest, GetRequest, GrowRequest,
    ListAnswer, ListRequest, PinRequest, ReadyRequest, RemoveAnswer, RemoveRequest, UnpinRequest,
    UpdateRequest, credentials,
};
use virtax_machine::proto::{Disk, NoSuchDisk};

use crate::api::{Agrees, Api, Kind, new_id, now};
use crate::failure;
use crate::things::matches;

pub fn no_such_disk(disk: &str) -> Status {
    failure::failure(
        tonic::Code::NotFound,
        "no such disk",
        "virtax.machine.NoSuchDisk",
        &NoSuchDisk {
            disk: disk.to_owned(),
        },
    )
}

#[tonic::async_trait]
impl Service for Api {
    async fn create(&self, request: Request<CreateRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::CreateDisk(CreateDisk {
            id: new_id(Kind::Disk)?,
            made: Some(now()),
            size: request.size,
            described: request.described,
            live: new_id(Kind::Layer)?,
            base: new_id(Kind::Layer)?,
        }))
        .await
        .map(Response::new)
    }

    async fn from_image(
        &self,
        request: Request<FromImageRequest>,
    ) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        if request.credentials.is_some() && request.credential.is_some() {
            return Err(Status::invalid_argument(
                "a disk from an image signs in with a credential or with a user name and a password, not both",
            ));
        }
        let state = self.state();
        if request.architecture.is_some_and(|architecture| {
            architecture != virtax_machine::proto::Architecture::X8664 as i32
        }) && !virtax_cluster::rules::eighth(&state)
        {
            return Err(self.rules_not_agreed(&state, virtax_cluster::rules::EIGHTH));
        }
        drop(state);
        let credential = request.credential.unwrap_or_default();
        let credentials = request
            .credentials
            .map(|credentials| {
                let password = match credentials.password {
                    Some(credentials::Password::Text(text)) => Some(
                        image_credentials::Password::Sealed(self.seal(text.as_bytes())?),
                    ),
                    Some(credentials::Password::Secret(secret)) => {
                        Some(image_credentials::Password::Secret(secret))
                    }
                    None => None,
                };
                Ok::<_, Status>(ImageCredentials {
                    username: credentials.username,
                    password,
                })
            })
            .transpose()?;
        self.propose(Change::DiskFromImage(DiskFromImage {
            architecture: request.architecture,
            id: new_id(Kind::Disk)?,
            made: Some(now()),
            image: request.image,
            credentials,
            described: request.described,
            live: new_id(Kind::Layer)?,
            credential,
        }))
        .await
        .map(Response::new)
    }

    async fn from_url(&self, request: Request<FromUrlRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        self.propose(Change::DiskFromUrl(DiskFromUrl {
            id: new_id(Kind::Disk)?,
            made: Some(now()),
            url: request.url,
            described: request.described,
            live: new_id(Kind::Layer)?,
            base: new_id(Kind::Layer)?,
        }))
        .await
        .map(Response::new)
    }

    async fn copy(&self, request: Request<CopyRequest>) -> Result<Response<Disk>, Status> {
        crate::given::Given::given(request.get_ref())?;
        copied(self, request.into_inner()).await.map(Response::new)
    }

    async fn grow(&self, request: Request<GrowRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let disk = grown(self, request).await?;
        Ok(Response::new(crate::pinned::disk(&self.state(), disk)))
    }

    async fn pin(&self, request: Request<PinRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let disk: Disk = crate::pinned::proposed(
            self,
            &self.control_names(),
            virtax_cluster::proto::pin::Thing::Disk(request.disk),
            Some(request.on),
        )
        .await?;
        Ok(Response::new(crate::pinned::disk(&self.state(), disk)))
    }

    async fn unpin(&self, request: Request<UnpinRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let disk: Disk = crate::pinned::proposed(
            self,
            &self.control_names(),
            virtax_cluster::proto::pin::Thing::Disk(request.disk),
            None,
        )
        .await?;
        Ok(Response::new(crate::pinned::disk(&self.state(), disk)))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        got(&self.state(), &request.disk).map(Response::new)
    }

    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListAnswer>, Status> {
        let request = request.into_inner();
        let disks = listed(&self.state(), &request);
        Ok(Response::new(ListAnswer { disks }))
    }

    async fn update(&self, request: Request<UpdateRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let disk: Disk = self
            .propose(Change::UpdateDisk(UpdateDisk {
                disk: request.disk,
                described: request.described,
            }))
            .await?;
        Ok(Response::new(crate::pinned::disk(&self.state(), disk)))
    }

    async fn ready(&self, request: Request<ReadyRequest>) -> Result<Response<Disk>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        let id = request.disk;
        self.cluster
            .repository()
            .until(|state| settled(state, &id))
            .await
            .unwrap_or_else(|| Err(Status::unavailable("this node stopped")))
            .map(Response::new)
    }

    async fn remove(
        &self,
        request: Request<RemoveRequest>,
    ) -> Result<Response<RemoveAnswer>, Status> {
        let request = request.into_inner();
        crate::given::Given::given(&request)?;
        if let Some(refusal) = virtax_cluster::apply::held_for_another(&self.state(), &request.disk)
        {
            return Err(crate::failure::refused(&refusal));
        }
        self.propose::<Removed>(Change::RemoveDisk(RemoveDisk { disk: request.disk }))
            .await
            .map(|removed| {
                Response::new(RemoveAnswer {
                    removed: removed.removed,
                })
            })
    }
}

/// The disk `id`, as `state` holds it.
fn got(state: &virtax_cluster::state::State, id: &str) -> Result<Disk, Status> {
    state
        .table::<Disks>()
        .get(&id.to_owned())
        .cloned()
        .map(|disk| crate::pinned::disk(state, disk))
        .ok_or_else(|| no_such_disk(id))
}

/// The disk `id` once it is ready or failed in `state`; refused when there
/// is no such disk; nothing while it is still being made.
fn settled(state: &virtax_cluster::state::State, id: &str) -> Option<Result<Disk, Status>> {
    match state.table::<Disks>().get(&id.to_owned()) {
        None => Some(Err(no_such_disk(id))),
        Some(disk) if disk.ready || disk.failed.is_some() => {
            Some(Ok(crate::pinned::disk(state, disk.clone())))
        }
        Some(_) => None,
    }
}

/// The disks `request` asks for, in the order they were made.
fn listed(state: &virtax_cluster::state::State, request: &ListRequest) -> Vec<Disk> {
    let used = |disk: &Disk| in_use(state, &disk.id);
    state
        .taken_order::<Disks>()
        .filter(|disk| request.frozen.is_none_or(|frozen| disk.frozen == frozen))
        .filter(|disk| request.unused.is_none_or(|unused| !unused || !used(disk)))
        .filter(|disk| matches(*disk, request.matching.as_ref()))
        .map(|disk| crate::pinned::disk(state, disk.clone()))
        .collect()
}

#[cfg(test)]
mod listed_tests;

/// The disk `request` grows, grown: refused while it is not ready yet.
pub(crate) async fn grown(agrees: &impl Agrees, request: GrowRequest) -> Result<Disk, Status> {
    let state = agrees.state();
    if let Some(refusal) = virtax_cluster::apply::lost::lost(&state, &request.disk) {
        return Err(crate::failure::refused(&refusal));
    }
    // A disk still being made takes the size of what it is made from once it
    // is made: it is grown once it is ready, as it is copied.
    if state
        .table::<Disks>()
        .get(&request.disk)
        .is_some_and(|disk| !disk.ready)
    {
        return Err(crate::failure::refused(&virtax_machine::proto::NotReady {
            what: Some(virtax_machine::proto::not_ready::What::Disk(request.disk)),
        }));
    }
    agrees
        .propose(Change::GrowDisk(GrowDisk {
            disk: request.disk,
            size: request.size,
        }))
        .await
}

#[cfg(test)]
mod grow_tests;

/// A copy as the cluster decides it. Under the fourth rules applying the copy
/// refuses a disk not let go or not made whole, so this node's copy of the
/// state, which may be behind, is not asked; before them it is the only one
/// that refuses.
pub(crate) async fn copied(agrees: &impl Agrees, request: CopyRequest) -> Result<Disk, Status> {
    if let Some(refusal) = virtax_cluster::apply::lost::lost(&agrees.state(), &request.disk) {
        return Err(crate::failure::refused(&refusal));
    }
    agrees
        .propose(Change::CopyDisk(CopyDisk {
            id: new_id(Kind::Disk)?,
            made: Some(now()),
            disk: request.disk,
            described: request.described,
            live: new_id(Kind::Layer)?,
            source_live: new_id(Kind::Layer)?,
        }))
        .await
}

/// Whether a machine has `disk` as a block.
fn in_use(state: &virtax_cluster::state::State, disk: &str) -> bool {
    state
        .table::<virtax_cluster::state::Machines>()
        .count::<virtax_cluster::state::MachineDisk>(&String::from(disk))
        > 0
}

#[cfg(test)]
mod in_use_tests;

#[cfg(test)]
mod held_remove_tests;
