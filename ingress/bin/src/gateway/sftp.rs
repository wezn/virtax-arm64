use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use russh_sftp::protocol::{
    Attrs, Data, File, FileAttributes, FileMode, Handle, Name, OpenFlags, SftpHandle, SftpString,
    Status, StatusCode,
};
use russh_sftp::server::{Handler, StatusReply};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;

use super::inside::{
    Entry, EntryType, FileFailed, FilePath, Files, Held, Listed, Opening, Settings,
};

/// The most a file opened for writing is, and the most one session keeps in
/// the ingress's memory for every file it has open for writing together.
const MOST_BUFFERED: u64 = 1 << 30;
/// What the sessions of a host whose memory cannot be read keep together.
const BUFFERED_WITHOUT_MEMORY: u64 = 256 << 20;
const MOST_READ: u32 = 256 * 1024;
/// The most handles a session has open at once, of every kind together: one
/// more is refused as a server whose process has run out of open files
/// refuses it. The files init holds are among them, so this is also the most
/// a session has init hold, the same as the most init holds for every
/// session together, which is what keeps init (PID 1) in descriptors: one
/// session may use all of it.
const MOST_HELD: usize = 256;
const LISTED_AT_ONCE: usize = 100;
const SENT_AT_ONCE: usize = 1 << 20;
const NEW_FILE_MODE: u32 = 0o644;
const PERMISSION_BITS: u32 = 0o7777;

pub fn serve<S>(init: Files, stream: S)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    serve_within(init, stream, Budget::new(MOST_BUFFERED), node_budget());
}

fn serve_within<S>(init: Files, stream: S, session: Arc<Budget>, node: Arc<Budget>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let files = Answering {
        init,
        opened: HashMap::new(),
        made: 0,
        opens_unknown: false,
        session,
        node,
    };
    tokio::spawn(russh_sftp::server::run(stream, files));
}

/// What every session on this node keeps in memory together for the files
/// it has open for writing: a quarter of the host's memory.
fn node_budget() -> Arc<Budget> {
    static NODE: LazyLock<Arc<Budget>> = LazyLock::new(|| {
        Budget::new(
            nix::sys::sysinfo::sysinfo()
                .map_or(BUFFERED_WITHOUT_MEMORY, |info| info.ram_total() / 4),
        )
    });
    NODE.clone()
}

/// Bytes kept in the ingress's memory for files opened for writing, by one
/// session or by every session on the node together.
struct Budget {
    most: u64,
    used: AtomicU64,
}

impl Budget {
    fn new(most: u64) -> Arc<Self> {
        Arc::new(Self {
            most,
            used: AtomicU64::new(0),
        })
    }

    fn take(&self, bytes: u64) -> bool {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= self.most)
            })
            .is_ok()
    }

    fn give(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// What one file opened for writing takes of its session's budget and of
/// the node's, given back as it shrinks, is closed, or its session ends.
struct Charge {
    session: Arc<Budget>,
    node: Arc<Budget>,
    bytes: u64,
}

impl Charge {
    fn to(&mut self, bytes: u64) -> Answer<()> {
        match bytes.checked_sub(self.bytes) {
            Some(more) => {
                if !self.session.take(more) {
                    return Err(too_large());
                }
                if !self.node.take(more) {
                    self.session.give(more);
                    return Err(too_large());
                }
            }
            None => {
                let less = self.bytes - bytes;
                self.session.give(less);
                self.node.give(less);
            }
        }
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.session.give(self.bytes);
        self.node.give(self.bytes);
    }
}

struct Answering {
    init: Files,
    opened: HashMap<Vec<u8>, Opened>,
    made: u64,
    /// The machine's init is of a build before `Open`: its files are read at
    /// their path anew for each piece, as they were then.
    opens_unknown: bool,
    session: Arc<Budget>,
    node: Arc<Budget>,
}

enum Opened {
    Reading(Reading),
    Writing(Writing),
    /// A directory opened to be listed, at its path.
    Listing(FilePath, Listing),
}

/// A file opened to be read: held by init, so that every piece is of the
/// file that was at the path at the opening; or, under an init of a build
/// before `Open`, its path.
enum Reading {
    Held(Box<Held>),
    Path(FilePath),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    AtOffset,
    AtEnd,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    Unchanged,
    Changed,
}

struct Writing {
    path: FilePath,
    buffer: Vec<u8>,
    mode: Option<u32>,
    placement: Placement,
    change: Change,
    charge: Charge,
    /// What the client asked to change that is not the file's bytes or mode:
    /// its times and its owner, set once it is written at its close.
    then: Settings,
    /// Opened for a new file (exclusive): written at the close only where
    /// nothing is then, and refused if anything is.
    new: bool,
}

/// A directory opened to be listed: its path until the first READDIR, then
/// init's listing, a page asked of it for each READDIR, until its end; or how
/// it failed, which every READDIR after is told again: a listing cut short
/// never reads as one at its end.
enum Listing {
    Unread(FilePath),
    Reading(Listed),
    Read,
    Failed(FileFailed),
}

enum Follow {
    Resolved,
    Own,
}

type Answer<T> = Result<T, StatusReply>;

fn refused(failed: &FileFailed) -> StatusReply {
    let code = match failed {
        FileFailed::NotFound(_) => StatusCode::NoSuchFile,
        FileFailed::Denied(_) => StatusCode::PermissionDenied,
        FileFailed::Unsupported => StatusCode::OpUnsupported,
        _ => StatusCode::Failure,
    };
    code.with_message(failed.to_string())
}

/// What an sftp client's attributes ask to change.
fn settings_of(attrs: &FileAttributes) -> Settings {
    let at = |seconds: Option<u32>| {
        seconds.map(|seconds| UNIX_EPOCH + std::time::Duration::from_secs(u64::from(seconds)))
    };
    Settings {
        mode: attrs.permissions.map(|bits| bits & PERMISSION_BITS),
        size: attrs.size,
        accessed: at(attrs.atime),
        modified: at(attrs.mtime),
        uid: attrs.uid,
        gid: attrs.gid,
    }
}

fn failure(message: &str) -> StatusReply {
    StatusCode::Failure.with_message(message)
}

fn ok(id: u32) -> Status {
    Status {
        id,
        status_code: StatusCode::Ok,
        error_message: "Ok".to_owned(),
        language_tag: "en-US".to_owned(),
    }
}

fn type_bits(kind: EntryType) -> FileMode {
    match kind {
        EntryType::File => FileMode::REG,
        EntryType::Directory => FileMode::DIR,
        EntryType::Symlink => FileMode::LNK,
        EntryType::Other => FileMode::empty(),
    }
}

fn attributes(entry: &Entry, follow: Follow) -> FileAttributes {
    let kind = match follow {
        Follow::Own => entry.kind,
        Follow::Resolved => entry.target.unwrap_or(entry.kind),
    };
    let seconds = entry
        .modified
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u32::try_from(since.as_secs()).unwrap_or(u32::MAX)
        });
    FileAttributes {
        size: Some(entry.size),
        uid: Some(entry.uid),
        user: None,
        gid: Some(entry.gid),
        group: None,
        permissions: Some(type_bits(kind).bits() | (entry.mode & PERMISSION_BITS)),
        atime: Some(seconds),
        mtime: Some(seconds),
    }
}

fn home_if_empty(path: SftpString) -> FilePath {
    match path.as_bytes() {
        b"" => b".".to_vec(),
        bytes => bytes.to_vec(),
    }
}

/// A name as the client is given it: its bytes as the machine has them,
/// UTF-8 or not, so that two names are never made one.
fn text(bytes: &[u8]) -> SftpString {
    SftpString::from(bytes)
}

fn length_of(size: usize) -> u64 {
    u64::try_from(size).unwrap_or(u64::MAX)
}

fn too_large() -> StatusReply {
    failure("the file is larger than a gateway takes in one write")
}

impl Writing {
    fn place(&mut self, offset: u64, data: &[u8]) -> Answer<()> {
        let end = offset
            .checked_add(length_of(data.len()))
            .ok_or_else(too_large)?;
        if end > length_of(self.buffer.len()) {
            self.resize(end)?;
        }
        let start = usize::try_from(offset).map_err(|_| too_large())?;
        let end = usize::try_from(end).map_err(|_| too_large())?;
        if let Some(window) = self.buffer.get_mut(start..end) {
            window.copy_from_slice(data);
        }
        Ok(())
    }

    /// The file made `size` long, refused beyond what a gateway takes in one
    /// write or what the session and the node have left to keep.
    fn resize(&mut self, size: u64) -> Answer<()> {
        if size > MOST_BUFFERED {
            return Err(too_large());
        }
        let length = usize::try_from(size).map_err(|_| too_large())?;
        if length > self.buffer.len() {
            self.charge.to(size)?;
            self.buffer.resize(length, 0);
        } else if length < self.buffer.len() {
            self.buffer.truncate(length);
            self.buffer.shrink_to_fit();
            self.charge.to(size)?;
        }
        Ok(())
    }
}

fn must_be_regular(entry: &Entry) -> Answer<()> {
    match entry.target {
        Some(EntryType::File) => Ok(()),
        Some(EntryType::Directory) => Err(failure("this is a directory")),
        Some(EntryType::Symlink | EntryType::Other) | None => Err(failure(
            "only a regular file can be read or written this way",
        )),
    }
}

impl Answering {
    fn keep(&mut self, opened: Opened) -> SftpHandle {
        let handle = self.made.to_string().into_bytes();
        self.made = self.made.wrapping_add(1);
        self.opened.insert(handle.clone(), opened);
        SftpHandle::from(handle)
    }

    fn room(&self) -> Answer<()> {
        match self.opened.len() < MOST_HELD {
            true => Ok(()),
            false => Err(failure("Too many open files")),
        }
    }

    fn charge(&self) -> Charge {
        Charge {
            session: self.session.clone(),
            node: self.node.clone(),
            bytes: 0,
        }
    }

    fn opened(&mut self, handle: &SftpHandle) -> Answer<&mut Opened> {
        self.opened
            .get_mut(handle.as_bytes())
            .ok_or_else(|| failure("no such handle"))
    }

    async fn entry(&self, path: FilePath) -> Answer<Entry> {
        self.init
            .stat(path)
            .await
            .map_err(|failed| refused(&failed))
    }

    async fn existing(&self, path: &FilePath) -> Answer<Option<Entry>> {
        match self.init.stat(path.clone()).await {
            Ok(entry) => Ok(Some(entry)),
            Err(FileFailed::NotFound(_)) => Ok(None),
            Err(failed) => Err(refused(&failed)),
        }
    }

    async fn open_for_writing(
        &mut self,
        path: FilePath,
        flags: OpenFlags,
        attrs: &FileAttributes,
    ) -> Answer<SftpHandle> {
        let existing = self.existing(&path).await?;
        let mut charge = self.charge();
        let (buffer, mode, change) = match existing {
            Some(_) if flags.contains(OpenFlags::EXCLUDE) => {
                return Err(failure("something is at this path already"));
            }
            Some(entry) => {
                must_be_regular(&entry)?;
                if flags.contains(OpenFlags::TRUNCATE) {
                    (Vec::new(), None, Change::Changed)
                } else if entry.size > MOST_BUFFERED {
                    return Err(too_large());
                } else {
                    let contents = self.read_charged(&path, entry.size, &mut charge).await?;
                    (contents, None, Change::Unchanged)
                }
            }
            None if flags.contains(OpenFlags::CREATE) => {
                let mode = attrs
                    .permissions
                    .map_or(NEW_FILE_MODE, |bits| bits & PERMISSION_BITS);
                (Vec::new(), Some(mode), Change::Changed)
            }
            None => return Err(StatusCode::NoSuchFile.with_message("nothing is at this path")),
        };
        let placement = match flags.contains(OpenFlags::APPEND) {
            true => Placement::AtEnd,
            false => Placement::AtOffset,
        };
        Ok(self.keep(Opened::Writing(Writing {
            path,
            buffer,
            mode,
            placement,
            change,
            charge,
            then: Settings::default(),
            new: flags.contains(OpenFlags::EXCLUDE),
        })))
    }

    /// The whole of the file at `path`, found `size` long: read no further
    /// than is charged first (one byte more, which tells that it grew since,
    /// and is charged too), and read again with more charged while it grows,
    /// up to what a gateway takes in one write.
    async fn read_charged(
        &self,
        path: &FilePath,
        size: u64,
        charge: &mut Charge,
    ) -> Answer<Vec<u8>> {
        let mut most = size;
        loop {
            let asked = match most < MOST_BUFFERED {
                true => most + 1,
                false => MOST_BUFFERED,
            };
            charge.to(asked)?;
            let contents = self
                .init
                .read(path.clone(), None, Some(asked))
                .await
                .map_err(|failed| refused(&failed))?;
            let read = length_of(contents.bytes.len());
            if read <= most {
                // At the bound no byte more is read: the file's size after
                // tells whether it is past it.
                if read == MOST_BUFFERED && self.entry(path.clone()).await?.size > MOST_BUFFERED {
                    return Err(too_large());
                }
                charge.to(read)?;
                return Ok(Vec::from(contents.bytes));
            }
            most = most.saturating_mul(2).clamp(most + 1, MOST_BUFFERED);
        }
    }

    /// The file at `path` opened to be read: held by init when it can, so
    /// that every piece is of this one file; else its path, as before.
    async fn open_for_reading(&mut self, path: FilePath) -> Answer<Reading> {
        if !self.opens_unknown {
            match self.init.open(path.clone()).await {
                Ok(Opening::Held(held)) => return Ok(Reading::Held(held)),
                Ok(Opening::Unknown) => self.opens_unknown = true,
                Err(failed) => return Err(refused(&failed)),
            }
        }
        must_be_regular(&self.entry(path.clone()).await?)?;
        Ok(Reading::Path(path))
    }

    async fn flush(&self, writing: Writing) -> Answer<()> {
        let Writing {
            path,
            buffer,
            mode,
            change,
            charge,
            then,
            new,
            ..
        } = writing;
        if change == Change::Unchanged {
            return self.set_then(path, then).await;
        }
        let all = Bytes::from(buffer);
        let size = length_of(all.len());
        let (send, arrive) = mpsc::channel(4);
        let sending = async move {
            let mut start = 0;
            while start < all.len() {
                let end = all.len().min(start.saturating_add(SENT_AT_ONCE));
                if send.send(all.slice(start..end)).await.is_err() {
                    return;
                }
                start = end;
            }
        };
        let (written, ()) = tokio::join!(
            self.init.write(path.clone(), mode, Some(size), new, arrive),
            sending
        );
        drop(charge);
        written.map_err(|failed| refused(&failed))?;
        // An owner given clears the set-id bits of the mode just written:
        // the mode goes again in the last set, with the owner, which init
        // sets first, so that the file keeps the mode it was given.
        let then = match (then.uid.is_some() || then.gid.is_some(), mode) {
            (true, Some(mode)) => Settings {
                mode: Some(mode),
                ..then
            },
            _ => then,
        };
        self.set_then(path, then).await
    }

    /// Sets on the file just written what was asked of it while it was being
    /// written: its times, which the write would otherwise have made new.
    async fn set_then(&self, path: FilePath, then: Settings) -> Answer<()> {
        if then.is_empty() {
            return Ok(());
        }
        self.init
            .set(path, then)
            .await
            .map(|_| ())
            .map_err(|failed| refused(&failed))
    }
}

impl Handler for Answering {
    type Error = StatusReply;

    fn unimplemented(&self) -> Self::Error {
        StatusCode::OpUnsupported.into()
    }

    async fn open(
        &mut self,
        id: u32,
        filename: SftpString,
        pflags: OpenFlags,
        attrs: FileAttributes,
    ) -> Answer<Handle> {
        self.room()?;
        let path = home_if_empty(filename);
        let writes = pflags.intersects(
            OpenFlags::WRITE | OpenFlags::APPEND | OpenFlags::CREATE | OpenFlags::TRUNCATE,
        );
        let handle = if writes {
            self.open_for_writing(path, pflags, &attrs).await?
        } else {
            let reading = self.open_for_reading(path).await?;
            self.keep(Opened::Reading(reading))
        };
        Ok(Handle { id, handle })
    }

    async fn close(&mut self, id: u32, handle: SftpHandle) -> Answer<Status> {
        let opened = self
            .opened
            .remove(handle.as_bytes())
            .ok_or_else(|| failure("no such handle"))?;
        match opened {
            Opened::Writing(writing) => self.flush(writing).await?,
            // A file held is let go as its handle is dropped here.
            Opened::Reading(_) | Opened::Listing(..) => {}
        }
        Ok(ok(id))
    }

    async fn read(&mut self, id: u32, handle: SftpHandle, offset: u64, len: u32) -> Answer<Data> {
        let length = len.min(MOST_READ);
        let init = self.init.clone();
        let data = match self.opened(&handle)? {
            Opened::Reading(Reading::Held(held)) => held
                .piece(offset, length)
                .await
                .map_err(|failed| refused(&failed))?
                .to_vec(),
            Opened::Reading(Reading::Path(path)) => init
                .read(path.clone(), Some(offset), Some(u64::from(length)))
                .await
                .map_err(|failed| refused(&failed))?
                .bytes
                .to_vec(),
            Opened::Writing(writing) => {
                let start = usize::try_from(offset).unwrap_or(usize::MAX);
                let end = start
                    .saturating_add(usize::try_from(length).unwrap_or(usize::MAX))
                    .min(writing.buffer.len());
                writing
                    .buffer
                    .get(start..end)
                    .map(<[u8]>::to_vec)
                    .unwrap_or_default()
            }
            Opened::Listing(..) => return Err(failure("this handle is a directory")),
        };
        if data.is_empty() {
            return Err(StatusCode::Eof.into());
        }
        Ok(Data { id, data })
    }

    async fn write(
        &mut self,
        id: u32,
        handle: SftpHandle,
        offset: u64,
        data: Vec<u8>,
    ) -> Answer<Status> {
        let Opened::Writing(writing) = self.opened(&handle)? else {
            return Err(
                StatusCode::PermissionDenied.with_message("the handle is not open for writing")
            );
        };
        let at = match writing.placement {
            Placement::AtOffset => offset,
            Placement::AtEnd => length_of(writing.buffer.len()),
        };
        writing.place(at, &data)?;
        writing.change = Change::Changed;
        Ok(ok(id))
    }

    async fn lstat(&mut self, id: u32, path: SftpString) -> Answer<Attrs> {
        let entry = self.entry(home_if_empty(path)).await?;
        Ok(Attrs {
            id,
            attrs: attributes(&entry, Follow::Own),
        })
    }

    async fn stat(&mut self, id: u32, path: SftpString) -> Answer<Attrs> {
        let entry = self.entry(home_if_empty(path)).await?;
        match entry.target {
            Some(_) => Ok(Attrs {
                id,
                attrs: attributes(&entry, Follow::Resolved),
            }),
            None => Err(StatusCode::NoSuchFile.with_message("the symlink leads nowhere")),
        }
    }

    async fn fstat(&mut self, id: u32, handle: SftpHandle) -> Answer<Attrs> {
        let init = self.init.clone();
        let attrs = match self.opened(&handle)? {
            Opened::Reading(Reading::Held(held)) => attributes(held.entry(), Follow::Resolved),
            Opened::Reading(Reading::Path(path)) => {
                let entry = init
                    .stat(path.clone())
                    .await
                    .map_err(|failed| refused(&failed))?;
                attributes(&entry, Follow::Resolved)
            }
            Opened::Writing(writing) => {
                let size = length_of(writing.buffer.len());
                match init.stat(writing.path.clone()).await {
                    Ok(entry) => FileAttributes {
                        size: Some(size),
                        ..attributes(&entry, Follow::Resolved)
                    },
                    Err(FileFailed::NotFound(_)) => FileAttributes {
                        size: Some(size),
                        permissions: Some(
                            FileMode::REG.bits() | writing.mode.unwrap_or(NEW_FILE_MODE),
                        ),
                        ..FileAttributes::empty()
                    },
                    Err(failed) => return Err(refused(&failed)),
                }
            }
            Opened::Listing(..) => return Err(failure("this handle is a directory")),
        };
        Ok(Attrs { id, attrs })
    }

    async fn setstat(
        &mut self,
        id: u32,
        path: SftpString,
        attrs: FileAttributes,
    ) -> Answer<Status> {
        let path = home_if_empty(path);
        let settings = settings_of(&attrs);
        if settings.is_empty() {
            self.entry(path).await?;
            return Ok(ok(id));
        }
        self.init
            .set(path, settings)
            .await
            .map_err(|failed| refused(&failed))?;
        Ok(ok(id))
    }

    /// The file or directory a handle has changed at its path, as setstat
    /// does; on a file being written, its size and mode go with its bytes
    /// when it is written at its close, and its times and owner are set
    /// then, once it is (the write would otherwise make its times new, and
    /// it replaces the file, so its owner too). An empty set first asks init
    /// whether it has `set` at all, so that an init that has not refuses the
    /// change now; it does not ask whether the change may be made. An owner
    /// is asked of init now too when the file is there already, so that one
    /// the user may not give is refused now and not at close.
    async fn fsetstat(
        &mut self,
        id: u32,
        handle: SftpHandle,
        attrs: FileAttributes,
    ) -> Answer<Status> {
        let settings = settings_of(&attrs);
        let path = match self.opened(&handle)? {
            Opened::Writing(writing) => {
                if let Some(size) = settings.size {
                    writing.resize(size)?;
                    writing.change = Change::Changed;
                }
                if let Some(bits) = settings.mode {
                    writing.mode = Some(bits);
                    writing.change = Change::Changed;
                }
                let then = Settings {
                    mode: None,
                    size: None,
                    ..settings
                };
                if then.is_empty() {
                    return Ok(ok(id));
                }
                let path = writing.path.clone();
                match self.init.set(path.clone(), Settings::default()).await {
                    Err(FileFailed::Unsupported) => {
                        return Err(refused(&FileFailed::Unsupported));
                    }
                    Ok(_) if then.uid.is_some() || then.gid.is_some() => {
                        let owner = Settings {
                            uid: then.uid,
                            gid: then.gid,
                            ..Settings::default()
                        };
                        self.init
                            .set(path, owner)
                            .await
                            .map_err(|failed| refused(&failed))?;
                    }
                    _ => {}
                }
                let Opened::Writing(writing) = self.opened(&handle)? else {
                    return Err(failure("no such handle"));
                };
                let before = writing.then;
                writing.then = Settings {
                    accessed: then.accessed.or(before.accessed),
                    modified: then.modified.or(before.modified),
                    uid: then.uid.or(before.uid),
                    gid: then.gid.or(before.gid),
                    ..before
                };
                return Ok(ok(id));
            }
            Opened::Reading(Reading::Held(held)) => held.entry().path.clone(),
            Opened::Reading(Reading::Path(path)) | Opened::Listing(path, _) => path.clone(),
        };
        if settings.is_empty() {
            return Ok(ok(id));
        }
        self.init
            .set(path, settings)
            .await
            .map_err(|failed| refused(&failed))?;
        Ok(ok(id))
    }

    async fn opendir(&mut self, id: u32, path: SftpString) -> Answer<Handle> {
        self.room()?;
        let path = home_if_empty(path);
        match self.entry(path.clone()).await?.target {
            Some(EntryType::Directory) => {}
            Some(EntryType::File | EntryType::Symlink | EntryType::Other) | None => {
                return Err(failure("a part of the path is not a directory"));
            }
        }
        let handle = self.keep(Opened::Listing(path.clone(), Listing::Unread(path)));
        Ok(Handle { id, handle })
    }

    async fn readdir(&mut self, id: u32, handle: SftpHandle) -> Answer<Name> {
        let init = self.init.clone();
        let Opened::Listing(_, listing) = self.opened(&handle)? else {
            return Err(failure("this handle is not a directory"));
        };
        if let Listing::Unread(path) = listing {
            let listed = init
                .listing(path.clone())
                .await
                .map_err(|failed| refused(&failed))?;
            *listing = Listing::Reading(listed);
        }
        let listed = match listing {
            Listing::Reading(listed) => listed,
            Listing::Failed(failed) => return Err(refused(failed)),
            Listing::Unread(_) | Listing::Read => return Err(StatusCode::Eof.into()),
        };
        let page = match listed.page(LISTED_AT_ONCE).await {
            Ok(page) => page,
            Err(failed) => {
                let answer = refused(&failed);
                *listing = Listing::Failed(failed);
                return Err(answer);
            }
        };
        if page.is_empty() {
            *listing = Listing::Read;
            return Err(StatusCode::Eof.into());
        }
        let files = page
            .iter()
            .map(|entry| File::new(text(&entry.name), attributes(entry, Follow::Own)))
            .collect();
        Ok(Name { id, files })
    }

    async fn remove(&mut self, id: u32, filename: SftpString) -> Answer<Status> {
        let path = home_if_empty(filename);
        // A file or a symlink alone, as sftp's remove is: a directory, even
        // an empty one, goes by rmdir.
        if self.entry(path.clone()).await?.kind == EntryType::Directory {
            return Err(failure("this is a directory"));
        }
        self.init
            .remove(path, false)
            .await
            .map_err(|failed| refused(&failed))?;
        Ok(ok(id))
    }

    async fn mkdir(&mut self, id: u32, path: SftpString, attrs: FileAttributes) -> Answer<Status> {
        let path = home_if_empty(path);
        if self.existing(&path).await?.is_some() {
            return Err(failure("something is at this path already"));
        }
        self.init
            .mkdir(path, attrs.permissions.map(|bits| bits & PERMISSION_BITS))
            .await
            .map_err(|failed| refused(&failed))?;
        Ok(ok(id))
    }

    async fn rmdir(&mut self, id: u32, path: SftpString) -> Answer<Status> {
        let path = home_if_empty(path);
        match self.entry(path.clone()).await?.kind {
            EntryType::Directory => {}
            EntryType::File | EntryType::Symlink | EntryType::Other => {
                return Err(failure("this is not a directory"));
            }
        }
        self.init
            .remove(path, false)
            .await
            .map_err(|failed| refused(&failed))?;
        Ok(ok(id))
    }

    async fn realpath(&mut self, id: u32, path: SftpString) -> Answer<Name> {
        let real = self
            .init
            .realpath(home_if_empty(path))
            .await
            .map_err(|failed| refused(&failed))?;
        Ok(Name {
            id,
            files: vec![File::dummy(text(&real))],
        })
    }

    async fn rename(
        &mut self,
        id: u32,
        oldpath: SftpString,
        newpath: SftpString,
    ) -> Answer<Status> {
        self.init
            .rename(home_if_empty(oldpath), home_if_empty(newpath), false)
            .await
            .map_err(|failed| refused(&failed))?;
        Ok(ok(id))
    }

    async fn readlink(&mut self, id: u32, path: SftpString) -> Answer<Name> {
        let target = self
            .entry(home_if_empty(path))
            .await?
            .symlink
            .ok_or_else(|| failure("this is not a symlink"))?;
        Ok(Name {
            id,
            files: vec![File::dummy(text(&target))],
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use russh_sftp::client::SftpSession;
    use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
    use virtax_machine::MachineId;

    use super::*;
    use crate::gateway::inside::Backend;

    async fn session(root: &std::path::Path) -> SftpSession {
        let init = Backend::fake(root.to_path_buf())
            .init(&MachineId::from("m"))
            .files(None);
        let (client, server) = tokio::io::duplex(1 << 20);
        serve(init, server);
        SftpSession::new(client).await.unwrap()
    }

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    /// Far past any wait that succeeds, however slow the machine: a wait
    /// that reaches it never would have.
    const NEVER: Duration = Duration::from_secs(30);

    /// Waits until `done`, which a session's work done in the background
    /// (a file closed as it is dropped, a session that ended) brings about.
    async fn until(what: &str, mut done: impl FnMut() -> bool) {
        let started = std::time::Instant::now();
        while !done() {
            assert!(started.elapsed() < NEVER, "{what} never came");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Whether the file at `path` holds `contents` now.
    fn holds(path: &std::path::Path, contents: &[u8]) -> bool {
        std::fs::read(path).is_ok_and(|now| now == contents)
    }

    /// Opens `path` once a file closed by being dropped has been closed: the
    /// close goes in the background, and until it is done the open is
    /// refused as one too many.
    async fn opened_once_closed(sftp: &SftpSession, path: &str) {
        let started = std::time::Instant::now();
        loop {
            match sftp.open(path).await {
                Ok(_) => return,
                Err(refused) if refused.to_string().contains("Too many open files") => {
                    assert!(
                        started.elapsed() < NEVER,
                        "the file dropped was never closed"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(refused) => panic!("{refused}"),
            }
        }
    }

    #[tokio::test]
    async fn a_file_written_through_sftp_is_read_back_listed_renamed_and_removed() {
        let root = tempfile::tempdir().unwrap();
        let sftp = session(root.path()).await;

        sftp.create_dir("/notes").await.unwrap();
        let mut file = sftp.create("/notes/a.txt").await.unwrap();
        file.write_all(b"hello, machine").await.unwrap();
        file.shutdown().await.unwrap();
        drop(file);
        let written = root.path().join("notes/a.txt");
        until("the file's close", || holds(&written, b"hello, machine")).await;

        let mut read = String::new();
        sftp.open("/notes/a.txt")
            .await
            .unwrap()
            .read_to_string(&mut read)
            .await
            .unwrap();
        assert_eq!(read, "hello, machine");

        let metadata = sftp.metadata("/notes/a.txt").await.unwrap();
        assert_eq!(metadata.size, Some(14));
        assert!(metadata.is_regular());

        let names: Vec<_> = sftp
            .read_dir("/notes")
            .await
            .unwrap()
            .map(|entry| String::from_utf8_lossy(entry.file_name().as_bytes()).into_owned())
            .collect();
        assert_eq!(names, vec!["a.txt".to_owned()]);

        sftp.rename("/notes/a.txt", "/notes/b.txt").await.unwrap();
        assert!(root.path().join("notes/b.txt").exists());
        sftp.remove_file("/notes/b.txt").await.unwrap();
        sftp.remove_dir("/notes").await.unwrap();
        assert!(!root.path().join("notes").exists());
        assert_eq!(sftp.canonicalize(".").await.unwrap().as_bytes(), b"/");
    }

    /// A name is taken and given as its bytes: two files whose names differ
    /// only in a byte that is no UTF-8 arrive as two, are listed under their
    /// own names, and are fetched, resolved and followed by them.
    #[tokio::test]
    async fn names_that_are_not_utf8_pass_as_their_bytes() {
        use std::os::unix::ffi::OsStrExt as _;
        let root = tempfile::tempdir().unwrap();
        let sftp = session(root.path()).await;
        sftp.create_dir("/mine").await.unwrap();
        let names: [&[u8]; 2] = [b"caf\xe8.txt", b"caf\xe9.txt"];
        for name in names {
            let path = [&b"/mine/"[..], name].concat();
            let mut file = sftp.create(path.as_slice()).await.unwrap();
            file.write_all(name).await.unwrap();
            file.shutdown().await.unwrap();
        }
        until("both files' close", || {
            names.iter().all(|name| {
                holds(
                    &root
                        .path()
                        .join("mine")
                        .join(std::ffi::OsStr::from_bytes(name)),
                    name,
                )
            })
        })
        .await;
        let mut on_disk: Vec<Vec<u8>> = std::fs::read_dir(root.path().join("mine"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().as_bytes().to_vec())
            .collect();
        on_disk.sort();
        assert_eq!(
            on_disk,
            names.map(<[u8]>::to_vec),
            "two files, under their own names"
        );

        let mut listed: Vec<Vec<u8>> = sftp
            .read_dir("/mine")
            .await
            .unwrap()
            .map(|entry| entry.file_name().into_bytes())
            .collect();
        listed.sort();
        assert_eq!(
            listed,
            names.map(<[u8]>::to_vec),
            "listed under their own names"
        );

        for name in names {
            let path = [&b"/mine/"[..], name].concat();
            let mut read = Vec::new();
            sftp.open(path.as_slice())
                .await
                .unwrap()
                .read_to_end(&mut read)
                .await
                .unwrap();
            assert_eq!(read, name, "fetched under its own name");
            assert_eq!(
                sftp.canonicalize(path.as_slice()).await.unwrap().as_bytes(),
                path.as_slice(),
                "resolved under its own name"
            );
        }
        let link = root.path().join(std::ffi::OsStr::from_bytes(b"link\xff"));
        std::os::unix::fs::symlink(std::ffi::OsStr::from_bytes(b"mine/caf\xe8.txt"), &link)
            .unwrap();
        assert_eq!(
            sftp.read_link(&b"/link\xff"[..]).await.unwrap().as_bytes(),
            b"mine/caf\xe8.txt",
            "followed to its own name"
        );
    }

    /// A file fetched is one file from its opening to its end: a new file
    /// renamed over its path, or its path removed, between two pieces changes
    /// nothing of what the pieces come from, nor of what fstat says of it.
    #[tokio::test]
    async fn a_file_read_is_the_one_opened_whatever_is_renamed_over_its_path() {
        const SIZE: usize = 3 << 20;
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("state"), vec![b'A'; SIZE]).unwrap();
        let sftp = session(root.path()).await;

        let mut file = sftp.open("/state").await.unwrap();
        let mut first = vec![0u8; 1 << 15];
        file.read_exact(&mut first).await.unwrap();
        assert!(first.iter().all(|byte| *byte == b'A'));

        std::fs::write(root.path().join("state.new"), vec![b'B'; SIZE / 2]).unwrap();
        std::fs::rename(root.path().join("state.new"), root.path().join("state")).unwrap();

        let size = file.metadata().await.unwrap().size;
        assert_eq!(
            size,
            Some(SIZE as u64),
            "fstat says what the file opened is"
        );
        file.seek(std::io::SeekFrom::Start(2 << 20)).await.unwrap();
        let mut later = vec![0u8; 1 << 15];
        file.read_exact(&mut later).await.unwrap();
        assert!(
            later.iter().all(|byte| *byte == b'A'),
            "a piece after the rename came from the file renamed over the path: {:?}",
            String::from_utf8_lossy(&later[..8])
        );

        std::fs::remove_file(root.path().join("state")).unwrap();
        file.seek(std::io::SeekFrom::Start((SIZE - (1 << 15)) as u64))
            .await
            .unwrap();
        let mut last = vec![0u8; 1 << 15];
        file.read_exact(&mut last).await.unwrap();
        assert!(
            last.iter().all(|byte| *byte == b'A'),
            "nor did its removal end it"
        );
    }

    /// Under an init of a build before `Open`, a file is read at its path
    /// anew for each piece, as it was before: every read still answers, and
    /// what was renamed over the path is what the pieces after come from.
    /// A raw sftp client served by `backend` over `root`.
    async fn raw(backend: Backend) -> russh_sftp::client::RawSftpSession {
        let init = backend.init(&MachineId::from("m")).files(None);
        let (client, server) = tokio::io::duplex(1 << 20);
        serve(init, server);
        let raw = russh_sftp::client::RawSftpSession::new(client);
        raw.init().await.unwrap();
        raw
    }

    /// A file written through the gateway keeps the mode it was given, its
    /// set-id bits among it, whatever owner it is given: the owner given
    /// while it is written does not take them at its close.
    #[tokio::test]
    async fn a_written_file_keeps_its_set_id_bits_whatever_owner_it_is_given() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let root = tempfile::tempdir().unwrap();
        let (own, group) = {
            let root = std::fs::metadata(root.path()).unwrap();
            (root.uid(), root.gid())
        };
        let raw = raw(Backend::fake(root.path().to_path_buf())).await;
        let handle = raw
            .open(
                "/tool",
                OpenFlags::CREATE | OpenFlags::WRITE | OpenFlags::TRUNCATE,
                FileAttributes::empty(),
            )
            .await
            .unwrap()
            .handle;
        raw.write(handle.clone(), 0, b"#!/bin/sh\n".to_vec())
            .await
            .unwrap();
        raw.fsetstat(
            handle.clone(),
            asked(|attrs| {
                attrs.permissions = Some(0o4755);
                attrs.uid = Some(own);
                attrs.gid = Some(group);
            }),
        )
        .await
        .unwrap();
        raw.close(handle).await.unwrap();
        let written = std::fs::metadata(root.path().join("tool")).unwrap();
        assert_eq!(written.permissions().mode() & 0o7777, 0o4755);
        assert_eq!((written.uid(), written.gid()), (own, group));
    }

    /// An sftp open that asks for a new file is refused, and writes nothing,
    /// if anything is at the path when the file is written at its close:
    /// of two such opens the second close is refused, and a file made at the
    /// path meanwhile is kept.
    #[tokio::test]
    async fn an_open_for_a_new_file_writes_only_where_nothing_is_at_its_close() {
        let root = tempfile::tempdir().unwrap();
        let one = raw(Backend::fake(root.path().to_path_buf())).await;
        let other = raw(Backend::fake(root.path().to_path_buf())).await;
        let new = OpenFlags::CREATE | OpenFlags::WRITE | OpenFlags::EXCLUDE;
        let first = one
            .open("/lock", new, FileAttributes::empty())
            .await
            .unwrap()
            .handle;
        let second = other
            .open("/lock", new, FileAttributes::empty())
            .await
            .unwrap()
            .handle;
        one.write(first.clone(), 0, b"one".to_vec()).await.unwrap();
        other
            .write(second.clone(), 0, b"other".to_vec())
            .await
            .unwrap();
        assert_eq!(code_of(one.close(first).await), StatusCode::Ok);
        assert_ne!(code_of(other.close(second).await), StatusCode::Ok);
        assert_eq!(std::fs::read(root.path().join("lock")).unwrap(), b"one");

        let late = one
            .open("/late", new, FileAttributes::empty())
            .await
            .unwrap()
            .handle;
        one.write(late.clone(), 0, b"from sftp".to_vec())
            .await
            .unwrap();
        std::fs::write(root.path().join("late"), b"from the machine").unwrap();
        assert_ne!(code_of(one.close(late).await), StatusCode::Ok);
        assert_eq!(
            std::fs::read(root.path().join("late")).unwrap(),
            b"from the machine"
        );
        let left: Vec<_> = std::fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left.len(), 2, "nothing else is left: {left:?}");

        // A link put at the path after the open is something there too:
        // nothing is written through it.
        let linked = one
            .open("/linked", new, FileAttributes::empty())
            .await
            .unwrap()
            .handle;
        one.write(linked.clone(), 0, b"through".to_vec())
            .await
            .unwrap();
        std::os::unix::fs::symlink("elsewhere", root.path().join("linked")).unwrap();
        assert_ne!(code_of(one.close(linked).await), StatusCode::Ok);
        assert!(root.path().join("elsewhere").symlink_metadata().is_err());
    }

    /// What stands in for init where the gateway is tried answers remove as
    /// init does: the files API's own cases, the same ones init's test runs.
    #[tokio::test]
    async fn the_stand_in_for_init_answers_each_case_of_remove_as_init_does() {
        use virtax_init_proto::remove_cases::{Answer, CASES, lay};
        let root = tempfile::tempdir().unwrap();
        let init = Backend::fake(root.path().to_path_buf())
            .init(&MachineId::from("m"))
            .files(None);
        for (n, case) in CASES.iter().enumerate() {
            let name = format!("case-{n}");
            let at = root.path().join(&name);
            lay(case.laid, &at);
            let answer = init
                .remove(format!("/{name}").into_bytes(), case.recursive)
                .await;
            match (case.answer, answer) {
                (Answer::Removed, Ok(_)) => {
                    assert!(at.symlink_metadata().is_err(), "{case:?}");
                }
                (Answer::NotEmpty, Err(FileFailed::NotEmpty(_))) => {
                    assert!(at.exists(), "{case:?}");
                }
                (Answer::NotFound, Err(FileFailed::NotFound(_))) => {}
                (_, answer) => panic!("{case:?}: {answer:?}"),
            }
        }
    }

    /// An sftp rmdir removes an empty directory and refuses one that is
    /// not; an sftp remove takes a file or a symlink, never a directory.
    #[tokio::test]
    async fn rmdir_removes_an_empty_directory_and_remove_no_directory() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("empty")).unwrap();
        std::fs::create_dir_all(root.path().join("full/deeper")).unwrap();
        std::fs::write(root.path().join("full/deeper/leaf"), b"x").unwrap();
        std::fs::create_dir(root.path().join("kept")).unwrap();
        std::os::unix::fs::symlink("kept", root.path().join("to-kept")).unwrap();
        let raw = raw(Backend::fake(root.path().to_path_buf())).await;

        assert_eq!(code_of(raw.remove("/kept").await), StatusCode::Failure);
        assert!(root.path().join("kept").is_dir());
        assert_eq!(code_of(raw.remove("/to-kept").await), StatusCode::Ok);
        assert!(root.path().join("to-kept").symlink_metadata().is_err());
        assert!(root.path().join("kept").is_dir());

        assert_eq!(code_of(raw.rmdir("/empty").await), StatusCode::Ok);
        assert!(!root.path().join("empty").exists());
        assert_ne!(code_of(raw.rmdir("/full").await), StatusCode::Ok);
        assert!(root.path().join("full/deeper/leaf").exists());
    }

    fn asked(change: impl FnOnce(&mut FileAttributes)) -> FileAttributes {
        let mut attrs = FileAttributes::empty();
        change(&mut attrs);
        attrs
    }

    fn code_of<T: std::fmt::Debug>(
        answer: Result<T, russh_sftp::client::error::Error>,
    ) -> StatusCode {
        match answer {
            Ok(_) => StatusCode::Ok,
            Err(russh_sftp::client::error::Error::Status(status)) => status.status_code,
            Err(error) => panic!("{error}"),
        }
    }

    /// What a client asks to change of a file by its path is changed in the
    /// machine: its permissions, its size and its times.
    #[tokio::test]
    async fn setstat_changes_the_permissions_the_size_and_the_times() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("f");
        std::fs::write(&file, b"0123456789").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        let raw = raw(Backend::fake(root.path().to_path_buf())).await;

        raw.setstat("/f", asked(|attrs| attrs.permissions = Some(0o600)))
            .await
            .unwrap();
        assert_eq!(std::fs::metadata(&file).unwrap().mode() & 0o7777, 0o600);
        raw.setstat("/f", asked(|attrs| attrs.size = Some(3)))
            .await
            .unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"012");
        raw.setstat(
            "/f",
            asked(|attrs| {
                attrs.atime = Some(1_000_000_000);
                attrs.mtime = Some(1_100_000_000);
            }),
        )
        .await
        .unwrap();
        let looked = std::fs::metadata(&file).unwrap();
        assert_eq!(
            (looked.atime(), looked.mtime()),
            (1_000_000_000, 1_100_000_000)
        );
        assert_eq!(
            code_of(
                raw.setstat("/nothing", asked(|attrs| attrs.permissions = Some(0o600)))
                    .await
            ),
            StatusCode::NoSuchFile
        );
    }

    /// By a handle, a file open to be read, a directory open to be listed
    /// and a file open to be written are changed as by their paths; the
    /// times of a file written are set once it is, at its close.
    #[tokio::test]
    async fn fsetstat_changes_what_a_handle_has_of_every_kind() {
        use std::os::unix::fs::MetadataExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("read"), b"0123456789").unwrap();
        std::fs::create_dir(root.path().join("dir")).unwrap();
        let raw = raw(Backend::fake(root.path().to_path_buf())).await;

        let read = raw
            .open("/read", OpenFlags::READ, FileAttributes::empty())
            .await
            .unwrap()
            .handle;
        raw.fsetstat(
            read.clone(),
            asked(|attrs| {
                attrs.permissions = Some(0o640);
                attrs.atime = Some(1_000_000_000);
                attrs.mtime = Some(1_000_000_000);
            }),
        )
        .await
        .unwrap();
        let looked = std::fs::metadata(root.path().join("read")).unwrap();
        assert_eq!(
            (looked.mode() & 0o7777, looked.mtime()),
            (0o640, 1_000_000_000)
        );
        raw.close(read).await.unwrap();

        let dir = raw.opendir("/dir").await.unwrap().handle;
        raw.fsetstat(dir.clone(), asked(|attrs| attrs.permissions = Some(0o700)))
            .await
            .unwrap();
        let looked = std::fs::metadata(root.path().join("dir")).unwrap();
        assert_eq!(looked.mode() & 0o7777, 0o700);
        raw.close(dir).await.unwrap();

        let written = raw
            .open(
                "/written",
                OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::TRUNCATE,
                FileAttributes::empty(),
            )
            .await
            .unwrap()
            .handle;
        raw.write(written.clone(), 0, b"hello".to_vec())
            .await
            .unwrap();
        raw.fsetstat(
            written.clone(),
            asked(|attrs| {
                attrs.permissions = Some(0o600);
                attrs.atime = Some(1_200_000_000);
                attrs.mtime = Some(1_200_000_000);
            }),
        )
        .await
        .unwrap();
        raw.close(written).await.unwrap();
        let looked = std::fs::metadata(root.path().join("written")).unwrap();
        assert_eq!(
            std::fs::read(root.path().join("written")).unwrap(),
            b"hello"
        );
        assert_eq!(
            (looked.mode() & 0o7777, looked.mtime()),
            (0o600, 1_200_000_000)
        );
    }

    /// A size and a mode without the owner's own write, asked in one SETSTAT,
    /// are both made: the size first.
    #[tokio::test]
    async fn setstat_makes_the_size_before_the_mode() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // SAFETY: getuid cannot fail.
        if unsafe { libc::getuid() } == 0 {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("f");
        std::fs::write(&file, b"0123456789").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        let raw = raw(Backend::fake(root.path().to_path_buf())).await;
        raw.setstat(
            "/f",
            asked(|attrs| {
                attrs.permissions = Some(0o444);
                attrs.size = Some(2);
            }),
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"01");
        assert_eq!(std::fs::metadata(&file).unwrap().mode() & 0o7777, 0o444);
    }

    /// On a file being written that is there already, an owner the user may
    /// not give is refused at the fsetstat, not at the close.
    #[tokio::test]
    async fn a_chown_on_a_file_being_written_is_refused_at_once() {
        // SAFETY: getuid cannot fail.
        if unsafe { libc::getuid() } == 0 {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f"), b"x").unwrap();
        let raw = raw(Backend::fake(root.path().to_path_buf())).await;
        let written = raw
            .open(
                "/f",
                OpenFlags::WRITE | OpenFlags::TRUNCATE,
                FileAttributes::empty(),
            )
            .await
            .unwrap()
            .handle;
        raw.write(written.clone(), 0, b"hello".to_vec())
            .await
            .unwrap();
        assert_eq!(
            code_of(
                raw.fsetstat(written.clone(), asked(|attrs| attrs.uid = Some(0)))
                    .await
            ),
            StatusCode::PermissionDenied
        );
        raw.close(written).await.unwrap();
        assert_eq!(std::fs::read(root.path().join("f")).unwrap(), b"hello");
    }

    /// An owner the session's user may not give is refused as the machine
    /// refuses it, and nothing is answered done.
    #[tokio::test]
    async fn a_chown_the_user_may_not_do_is_refused() {
        // SAFETY: getuid cannot fail.
        if unsafe { libc::getuid() } == 0 {
            return;
        }
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f"), b"x").unwrap();
        let raw = raw(Backend::fake(root.path().to_path_buf())).await;
        let given = asked(|attrs| {
            attrs.uid = Some(0);
            attrs.gid = Some(0);
        });
        assert_eq!(
            code_of(raw.setstat("/f", given.clone()).await),
            StatusCode::PermissionDenied
        );
        let handle = raw
            .open("/f", OpenFlags::READ, FileAttributes::empty())
            .await
            .unwrap()
            .handle;
        assert_eq!(
            code_of(raw.fsetstat(handle, given).await),
            StatusCode::PermissionDenied
        );
    }

    /// Under an init of a build before `set` a change is answered as
    /// unsupported, never as done; a file written goes in whole as before,
    /// with the mode asked of its handle.
    #[tokio::test]
    async fn under_an_init_without_set_a_change_is_unsupported() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f"), b"x").unwrap();
        std::fs::set_permissions(
            root.path().join("f"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        let raw = raw(Backend::fake_without_set(root.path().to_path_buf())).await;
        assert_eq!(
            code_of(
                raw.setstat("/f", asked(|attrs| attrs.permissions = Some(0o600)))
                    .await
            ),
            StatusCode::OpUnsupported
        );
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            std::fs::metadata(root.path().join("f")).unwrap().mode() & 0o7777,
            0o644
        );
        let written = raw
            .open(
                "/written",
                OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::TRUNCATE,
                FileAttributes::empty(),
            )
            .await
            .unwrap()
            .handle;
        raw.write(written.clone(), 0, b"hello".to_vec())
            .await
            .unwrap();
        assert_eq!(
            code_of(
                raw.fsetstat(
                    written.clone(),
                    asked(|attrs| {
                        attrs.permissions = Some(0o600);
                        attrs.mtime = Some(1_200_000_000);
                        attrs.atime = Some(1_200_000_000);
                    })
                )
                .await
            ),
            StatusCode::OpUnsupported
        );
        raw.close(written).await.unwrap();
        assert_eq!(
            std::fs::read(root.path().join("written")).unwrap(),
            b"hello"
        );
    }

    #[tokio::test]
    async fn under_an_init_without_open_a_file_is_read_at_its_path_as_before() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("state"), vec![b'A'; 1 << 20]).unwrap();
        let init = Backend::fake_without_open(root.path().to_path_buf())
            .init(&MachineId::from("m"))
            .files(None);
        let (client, server) = tokio::io::duplex(1 << 20);
        serve(init, server);
        let sftp = SftpSession::new(client).await.unwrap();

        let mut file = sftp.open("/state").await.unwrap();
        let mut first = vec![0u8; 1 << 15];
        file.read_exact(&mut first).await.unwrap();
        assert!(first.iter().all(|byte| *byte == b'A'));
        std::fs::write(root.path().join("state.new"), vec![b'B'; 1 << 20]).unwrap();
        std::fs::rename(root.path().join("state.new"), root.path().join("state")).unwrap();
        file.seek(std::io::SeekFrom::Start(3 << 18)).await.unwrap();
        let mut later = vec![0u8; 1 << 15];
        file.read_exact(&mut later).await.unwrap();
        assert!(
            later.iter().all(|byte| *byte == b'B'),
            "read at its path, as before"
        );
    }

    /// A session holds at most MOST_HELD files open to be read; one more is
    /// refused as a server out of open files refuses it, and closing one
    /// lets another be opened.
    #[tokio::test]
    async fn a_session_holds_at_most_so_many_files_open_to_be_read() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f"), b"contents").unwrap();
        let sftp = session(root.path()).await;
        let mut held = Vec::new();
        for _ in 0..MOST_HELD {
            held.push(sftp.open("/f").await.unwrap());
        }
        let refused = sftp.open("/f").await.err().expect("refused");
        assert!(
            refused.to_string().contains("Too many open files"),
            "{refused}"
        );
        drop(held.pop());
        opened_once_closed(&sftp, "/f").await;
    }

    /// A file written through sftp is one file from its opening to its close:
    /// what is renamed over its path meanwhile is replaced by it, whole.
    #[tokio::test]
    async fn a_file_written_is_whole_whatever_is_renamed_over_its_path_meanwhile() {
        let root = tempfile::tempdir().unwrap();
        let sftp = session(root.path()).await;
        let mut file = sftp.create("/put").await.unwrap();
        file.write_all(&vec![b'A'; 1 << 20]).await.unwrap();
        std::fs::write(root.path().join("other"), vec![b'B'; 10]).unwrap();
        std::fs::rename(root.path().join("other"), root.path().join("put")).unwrap();
        file.write_all(&vec![b'A'; 1 << 20]).await.unwrap();
        file.shutdown().await.unwrap();
        drop(file);
        let put = root.path().join("put");
        until("the file's close", || holds(&put, &vec![b'A'; 2 << 20])).await;
    }

    #[tokio::test]
    async fn a_write_at_an_offset_keeps_the_rest_of_the_file() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f"), b"0123456789").unwrap();
        let sftp = session(root.path()).await;

        let mut file = sftp.open_with_flags("/f", OpenFlags::WRITE).await.unwrap();
        file.seek(std::io::SeekFrom::Start(4)).await.unwrap();
        file.write_all(b"ab").await.unwrap();
        file.shutdown().await.unwrap();
        drop(file);
        let f = root.path().join("f");
        until("the file's close", || holds(&f, b"0123ab6789")).await;
    }

    /// MOST_HELD is the most handles a session has open, of every kind
    /// together: files opened for writing and directories opened to be
    /// listed count as files opened to be read do, under an init without
    /// `Open` too, and one more is refused as a server out of open files
    /// refuses it.
    #[tokio::test]
    async fn a_session_has_at_most_so_many_handles_open_of_every_kind() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f"), b"contents").unwrap();
        let sftp = session(root.path()).await;
        let mut open = Vec::new();
        for n in 0..MOST_HELD {
            open.push(sftp.create(format!("/w{n}")).await.unwrap());
        }
        let too_many = |refused: russh_sftp::client::error::Error| {
            assert!(
                refused.to_string().contains("Too many open files"),
                "{refused}"
            );
        };
        too_many(sftp.create("/one-more").await.err().expect("refused"));
        too_many(sftp.open("/f").await.err().expect("refused"));
        too_many(sftp.read_dir("/").await.err().expect("refused"));
        drop(open.pop());
        opened_once_closed(&sftp, "/f").await;

        let init = Backend::fake_without_open(root.path().to_path_buf())
            .init(&MachineId::from("m"))
            .files(None);
        let (client, server) = tokio::io::duplex(1 << 20);
        serve(init, server);
        let before_open = SftpSession::new(client).await.unwrap();
        let mut read = Vec::new();
        for _ in 0..MOST_HELD {
            read.push(before_open.open("/f").await.unwrap());
        }
        too_many(before_open.open("/f").await.err().expect("refused"));
    }

    /// A size set on a file opened for writing beyond what a gateway takes
    /// in one write is refused, as a write that far is: the file is not
    /// cut short of it, and is left as it was.
    #[tokio::test]
    async fn a_size_beyond_what_a_gateway_takes_is_refused_not_cut_short() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("f"), b"before").unwrap();
        let sftp = session(root.path()).await;
        let file = sftp.open_with_flags("/f", OpenFlags::WRITE).await.unwrap();
        let refused = file
            .set_metadata(FileAttributes {
                size: Some(MOST_BUFFERED + 1),
                ..FileAttributes::empty()
            })
            .await
            .expect_err("refused");
        assert!(refused.to_string().contains("larger than"), "{refused}");
        drop(file);
        settle().await;
        assert_eq!(std::fs::read(root.path().join("f")).unwrap(), b"before");
    }

    async fn session_within(
        root: &std::path::Path,
        session: Arc<Budget>,
        node: Arc<Budget>,
    ) -> SftpSession {
        let init = Backend::fake(root.to_path_buf())
            .init(&MachineId::from("m"))
            .files(None);
        let (client, server) = tokio::io::duplex(1 << 20);
        serve_within(init, server, session, node);
        SftpSession::new(client).await.unwrap()
    }

    async fn written(file: &mut russh_sftp::client::fs::File, data: &[u8]) -> std::io::Result<()> {
        file.write_all(data).await?;
        file.flush().await
    }

    fn larger(refused: impl std::fmt::Display) {
        assert!(refused.to_string().contains("larger than"), "{refused}");
    }

    /// What a session keeps in memory for its files open for writing is
    /// bounded for all of them together, however little it sends to fill
    /// them: a write far into a file, or a size set on it, beyond what is
    /// left is refused, and what a file kept is given back as it shrinks or
    /// is closed.
    #[tokio::test]
    async fn a_session_keeps_at_most_so_much_for_its_files_open_for_writing() {
        const BOUND: u64 = 1 << 20;
        let root = tempfile::tempdir().unwrap();
        let kept = Budget::new(BOUND);
        let sftp = session_within(root.path(), kept.clone(), Budget::new(MOST_BUFFERED)).await;
        let mut first = sftp.create("/first").await.unwrap();
        first
            .seek(std::io::SeekFrom::Start(BOUND - 1))
            .await
            .unwrap();
        written(&mut first, b"x").await.unwrap();
        let mut second = sftp.create("/second").await.unwrap();
        larger(written(&mut second, b"y").await.expect_err("refused"));
        let sized = sftp.create("/sized").await.unwrap();
        larger(
            sized
                .set_metadata(FileAttributes {
                    size: Some(1),
                    ..FileAttributes::empty()
                })
                .await
                .expect_err("refused"),
        );
        first
            .set_metadata(FileAttributes {
                size: Some(BOUND / 2),
                ..FileAttributes::empty()
            })
            .await
            .unwrap();
        written(&mut second, &[b'y'; 1 << 10]).await.unwrap();
        first.shutdown().await.unwrap();
        drop(first);
        until("the first file's close", || {
            kept.used.load(Ordering::Acquire) <= BOUND / 2
        })
        .await;
        let mut third = sftp.create("/third").await.unwrap();
        third
            .write_all(&vec![b'z'; (BOUND / 2) as usize])
            .await
            .unwrap();
        third.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
        let length =
            |name: &str| std::fs::metadata(root.path().join(name)).map_or(0, |file| file.len());
        until("the files' closes", || {
            length("first") == BOUND / 2 && length("third") == BOUND / 2
        })
        .await;
    }

    /// Every session on a node keeps at most so much together: what one
    /// keeps is refused to another until it closes its file, or its session
    /// ends without closing it.
    #[tokio::test]
    async fn the_sessions_of_a_node_keep_at_most_so_much_together() {
        const BOUND: u64 = 1 << 20;
        let root = tempfile::tempdir().unwrap();
        let node = Budget::new(BOUND);
        let one = session_within(root.path(), Budget::new(MOST_BUFFERED), node.clone()).await;
        let other = session_within(root.path(), Budget::new(MOST_BUFFERED), node.clone()).await;
        let mut filled = one.create("/filled").await.unwrap();
        filled
            .seek(std::io::SeekFrom::Start(BOUND - 1))
            .await
            .unwrap();
        written(&mut filled, b"x").await.unwrap();
        let mut waiting = other.create("/waiting").await.unwrap();
        larger(written(&mut waiting, b"y").await.expect_err("refused"));
        drop(filled);
        drop(one);
        until("the ended session's giving back", || {
            node.used.load(Ordering::Acquire) == 0
        })
        .await;
        written(&mut waiting, b"y").await.unwrap();
    }

    /// A directory is listed as init gives it, a READDIR's worth at a time:
    /// every name comes once, at most LISTED_AT_ONCE to an answer, and the
    /// listing ends with EOF.
    #[tokio::test]
    async fn a_large_directory_is_listed_whole_a_readdir_at_a_time() {
        const NAMES: usize = 1050;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("many")).unwrap();
        for n in 0..NAMES {
            std::fs::write(root.path().join(format!("many/f{n}")), b"").unwrap();
        }
        let (client, server) = tokio::io::duplex(1 << 20);
        let init = Backend::fake(root.path().to_path_buf())
            .init(&MachineId::from("m"))
            .files(None);
        serve(init, server);
        let raw = russh_sftp::client::RawSftpSession::new(client);
        raw.init().await.unwrap();
        let handle = raw.opendir("/many").await.unwrap().handle;
        let mut names = std::collections::BTreeSet::new();
        loop {
            match raw.readdir(handle.clone()).await {
                Ok(answer) => {
                    assert!(!answer.files.is_empty() && answer.files.len() <= LISTED_AT_ONCE);
                    for file in answer.files {
                        assert!(
                            names.insert(file.filename.as_bytes().to_vec()),
                            "told twice"
                        );
                    }
                }
                Err(russh_sftp::client::error::Error::Status(status))
                    if status.status_code == StatusCode::Eof =>
                {
                    break;
                }
                Err(error) => panic!("{error}"),
            }
        }
        assert_eq!(names.len(), NAMES);
        raw.close(handle).await.unwrap();
    }

    /// A file opened for writing whole that grows between its stat and its
    /// read is read no further than is charged: it is read again with more
    /// charged while that fits, and refused once it does not, never read
    /// past the bound first.
    #[tokio::test]
    async fn a_file_that_grows_before_it_is_read_is_read_no_further_than_is_charged() {
        const BOUND: u64 = 64 << 10;
        let root = tempfile::tempdir().unwrap();
        for (grown_to, fits) in [(BOUND / 2, true), (4 * BOUND, false)] {
            std::fs::write(root.path().join("f"), b"0123456789").unwrap();
            let (backend, fake) = Backend::fake_growing_to(root.path().to_path_buf(), grown_to);
            let init = backend.init(&MachineId::from("m")).files(None);
            let (client, server) = tokio::io::duplex(1 << 20);
            let session = Budget::new(BOUND);
            serve_within(init, server, session.clone(), Budget::new(MOST_BUFFERED));
            let sftp = SftpSession::new(client).await.unwrap();
            let opened = sftp.open_with_flags("/f", OpenFlags::WRITE).await;
            assert!(
                fake.largest_read() <= BOUND,
                "read {} past the bound {BOUND}",
                fake.largest_read()
            );
            match fits {
                true => {
                    let file = opened.expect("taken whole");
                    assert_eq!(file.metadata().await.unwrap().size, Some(grown_to));
                    assert_eq!(session.used.load(Ordering::Acquire), grown_to);
                }
                false => {
                    larger(opened.err().expect("refused"));
                    until("the refused file's giving back", || {
                        session.used.load(Ordering::Acquire) == 0
                    })
                    .await;
                }
            }
        }
    }

    #[tokio::test]
    async fn a_missing_file_is_told_as_missing() {
        let root = tempfile::tempdir().unwrap();
        let sftp = session(root.path()).await;
        assert!(sftp.open("/nothing").await.is_err());
        assert!(!sftp.try_exists("/nothing").await.unwrap());
    }
}
