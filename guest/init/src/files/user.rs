use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use tokio::sync::oneshot;
use tonic::Status;

use super::failure::Failure;
use super::passwd::{self, Unresolved};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct User {
    pub name: String,
    pub uid: u32,
    pub gid: u32,
    pub groups: Vec<u32>,
    pub home: Vec<u8>,
}

impl User {
    pub fn resolve(root: BorrowedFd<'_>, written: &str) -> Result<Self, Unresolved> {
        passwd::resolve(root, written)
    }
}

#[derive(Debug)]
pub struct Place {
    root: OwnedFd,
    user: User,
}

impl Place {
    pub fn new(root: OwnedFd, user: User) -> Self {
        Self { root, user }
    }

    pub(crate) fn root(&self) -> BorrowedFd<'_> {
        self.root.as_fd()
    }

    pub(crate) fn home(&self) -> &[u8] {
        &self.user.home
    }

    fn by(self, name: Option<&str>) -> Result<Self, Status> {
        match name {
            None => Ok(self),
            Some(name) => {
                let user = User::resolve(self.root(), name).map_err(|unresolved| {
                    Status::from(match unresolved {
                        Unresolved::NoSuchUser(user) => Failure::NoSuchUser(user),
                    })
                })?;
                Ok(Self { user, ..self })
            }
        }
    }
}

pub(crate) fn as_user<T: Send + 'static>(
    place: Place,
    named: Option<String>,
    work: impl FnOnce(&Place) -> Result<T, Status> + Send + 'static,
) -> oneshot::Receiver<Result<T, Status>> {
    let (answer, answered) = oneshot::channel();
    let spawned = std::thread::Builder::new()
        .name("virtax-files".to_owned())
        .spawn(move || {
            let done = place.by(named.as_deref()).and_then(|place| {
                take_on(&place.user)?;
                work(&place)
            });
            if answer.send(done).is_err() {
                tracing::debug!("a file operation ended after its caller left");
            }
        });
    if let Err(error) = spawned {
        tracing::warn!(%error, "cannot start a file operation");
    }
    answered
}

pub(crate) async fn answer<T>(answered: oneshot::Receiver<Result<T, Status>>) -> Result<T, Status> {
    answered
        .await
        .map_err(|_| Status::unavailable("the file operation could not be done"))?
}

fn take_on(user: &User) -> Result<(), Status> {
    let mut wanted = user.groups.clone();
    wanted.sort_unstable();
    wanted.dedup();
    if current_groups()? != wanted {
        // SAFETY: the pointer and length describe `wanted`, which outlives the call; the raw
        // syscall changes this thread's groups only, unlike glibc's setgroups which changes all.
        let set = unsafe { libc::syscall(libc::SYS_setgroups, wanted.len(), wanted.as_ptr()) };
        if set != 0 {
            return Err(cannot_take_on(user));
        }
    }
    // SAFETY: setfsgid and setfsuid take plain integers and change this thread only; -1 asks
    // for the current value without changing it.
    let taken = unsafe {
        libc::syscall(libc::SYS_setfsgid, user.gid);
        libc::syscall(libc::SYS_setfsuid, user.uid);
        (
            libc::syscall(libc::SYS_setfsgid, -1),
            libc::syscall(libc::SYS_setfsuid, -1),
        )
    };
    match taken == (i64::from(user.gid), i64::from(user.uid)) {
        true => Ok(()),
        false => Err(cannot_take_on(user)),
    }
}

fn current_groups() -> Result<Vec<u32>, Status> {
    // SAFETY: a count of zero only asks how many groups there are.
    let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
    let mut groups = vec![0; usize::try_from(count).map_err(|_| no_groups())?];
    // SAFETY: `groups` has room for `count` entries.
    let count = unsafe { libc::getgroups(count, groups.as_mut_ptr()) };
    groups.truncate(usize::try_from(count).map_err(|_| no_groups())?);
    groups.sort_unstable();
    groups.dedup();
    Ok(groups)
}

fn no_groups() -> Status {
    Status::unavailable("init cannot read its own groups")
}

fn cannot_take_on(user: &User) -> Status {
    tracing::warn!(
        uid = user.uid,
        gid = user.gid,
        "cannot act as the machine's user"
    );
    Status::unavailable("init cannot act as the machine's user")
}
