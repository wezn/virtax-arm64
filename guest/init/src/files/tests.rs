use std::ffi::OsStr;
use std::fs;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tonic::transport::{Channel, Server};
use virtax_guest_program::failure_detail;
use virtax_init_proto::files::files_client::FilesClient;
use virtax_init_proto::files::{
    self as proto, BrowseRequest, BrowseStart, Chunk, Entry, EntryType, ListRequest, MkdirRequest,
    PageAsk, ReadRequest, RealpathRequest, RemoveRequest, RenameRequest, SetRequest, StatRequest,
    WriteRequest, read,
};

use super::passwd::from_tables;
use super::{Files, Place, User, not_begun};

const HOME: &[u8] = b"/home/me";

struct Machine {
    _dir: TempDir,
    root: PathBuf,
    client: FilesClient<Channel>,
    stop: CancellationToken,
    user: Option<String>,
}

impl Drop for Machine {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Machine {
    async fn start() -> Self {
        Self::as_user(me()).await
    }

    async fn as_user(user: User) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        fs::create_dir_all(root.join("home/me")).unwrap();
        let opened = OwnedFd::from(fs::File::open(&root).unwrap());
        let files = Files::new(move || Ok(Place::new(opened.try_clone()?, user.clone())));
        Self::serve(dir, root, files).await
    }

    async fn serve(dir: TempDir, root: PathBuf, files: Files) -> Self {
        let socket = dir.path().join("files.sock");
        let stop = CancellationToken::new();
        let router = Server::builder().add_service(files.server());
        let serving = stop.clone();
        let at = socket.clone();
        tokio::spawn(async move { virtax_guest_program::serve_unix(router, &at, serving).await });
        while !socket.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let client = FilesClient::new(virtax_guest_program::unix_channel(socket));
        Self {
            _dir: dir,
            root,
            client,
            stop,
            user: None,
        }
    }

    fn by(&mut self, user: Option<&str>) {
        self.user = user.map(str::to_owned);
    }

    fn at(&self, inside: &str) -> PathBuf {
        self.root.join(inside.trim_start_matches('/'))
    }

    fn at_bytes(&self, inside: &[u8]) -> PathBuf {
        self.root.join(
            Path::new(OsStr::from_bytes(inside))
                .strip_prefix("/")
                .unwrap(),
        )
    }

    async fn write(&self, path: &[u8], bytes: &[u8]) -> Result<Entry, tonic::Status> {
        self.write_with(path, None, None, bytes).await
    }

    async fn write_with(
        &self,
        path: &[u8],
        mode: Option<u32>,
        size: Option<u64>,
        bytes: &[u8],
    ) -> Result<Entry, tonic::Status> {
        self.write_as(path, mode, size, None, bytes).await
    }

    /// A write that asks for a new file: put only where nothing is.
    async fn write_new(&self, path: &[u8], bytes: &[u8]) -> Result<Entry, tonic::Status> {
        self.write_as(path, None, Some(bytes.len() as u64), Some(true), bytes)
            .await
    }

    async fn write_as(
        &self,
        path: &[u8],
        mode: Option<u32>,
        size: Option<u64>,
        new: Option<bool>,
        bytes: &[u8],
    ) -> Result<Entry, tonic::Status> {
        let mut messages = vec![WriteRequest {
            path: path.to_vec(),
            mode,
            size,
            bytes: None,
            user: self.user.clone(),
            new,
        }];
        for chunk in bytes.chunks(1000) {
            messages.push(WriteRequest {
                bytes: Some(Chunk {
                    bytes: chunk.to_vec(),
                }),
                ..WriteRequest::default()
            });
        }
        self.client
            .clone()
            .write(tokio_stream::iter(messages))
            .await
            .map(tonic::Response::into_inner)
    }

    async fn stat(&self, path: &[u8]) -> Result<Entry, tonic::Status> {
        self.client
            .clone()
            .stat(StatRequest {
                path: path.to_vec(),
                user: self.user.clone(),
            })
            .await
            .map(tonic::Response::into_inner)
    }

    async fn read(
        &self,
        path: &[u8],
        offset: Option<u64>,
        length: Option<u64>,
    ) -> Result<(Entry, Vec<u8>, u64, usize), tonic::Status> {
        let mut answers = self
            .client
            .clone()
            .read(ReadRequest {
                path: path.to_vec(),
                offset,
                length,
                user: self.user.clone(),
            })
            .await?
            .into_inner();
        let mut entry = None;
        let mut bytes = Vec::new();
        let mut chunks = 0;
        while let Some(answer) = answers.next().await {
            match answer?.read.unwrap() {
                read::Read::Entry(first) => {
                    assert!(entry.is_none() && bytes.is_empty(), "the entry comes first");
                    entry = Some(first);
                }
                read::Read::Chunk(chunk) => {
                    assert!(entry.is_some());
                    chunks += 1;
                    bytes.extend(chunk.bytes);
                }
                read::Read::End(end) => {
                    assert!(answers.next().await.is_none(), "the end comes last");
                    return Ok((entry.unwrap(), bytes, end.sent, chunks));
                }
            }
        }
        panic!("the read never said its end");
    }

    async fn list(&self, path: &[u8]) -> Result<Vec<Entry>, tonic::Status> {
        let mut answers = self
            .client
            .clone()
            .list(ListRequest {
                path: path.to_vec(),
                user: self.user.clone(),
            })
            .await?
            .into_inner();
        let mut entries = Vec::new();
        while let Some(entry) = answers.next().await {
            entries.push(entry?);
        }
        Ok(entries)
    }

    async fn set(&self, mut request: SetRequest) -> Result<Entry, tonic::Status> {
        request.user = self.user.clone();
        self.client
            .clone()
            .set(request)
            .await
            .map(tonic::Response::into_inner)
    }

    async fn mkdir(&self, path: &[u8], mode: Option<u32>) -> Result<Entry, tonic::Status> {
        self.client
            .clone()
            .mkdir(MkdirRequest {
                path: path.to_vec(),
                mode,
                user: self.user.clone(),
            })
            .await
            .map(tonic::Response::into_inner)
    }

    async fn remove(&self, path: &[u8], recursive: Option<bool>) -> Result<Vec<u8>, tonic::Status> {
        self.client
            .clone()
            .remove(RemoveRequest {
                path: path.to_vec(),
                recursive,
                user: self.user.clone(),
            })
            .await
            .map(|answer| answer.into_inner().removed)
    }

    async fn rename(
        &self,
        from: &[u8],
        to: &[u8],
        overwrite: Option<bool>,
    ) -> Result<Entry, tonic::Status> {
        self.client
            .clone()
            .rename(RenameRequest {
                from: from.to_vec(),
                to: to.to_vec(),
                overwrite,
                user: self.user.clone(),
            })
            .await
            .map(tonic::Response::into_inner)
    }

    async fn realpath(&self, path: &[u8]) -> Result<Vec<u8>, tonic::Status> {
        self.client
            .clone()
            .realpath(RealpathRequest {
                path: path.to_vec(),
                user: self.user.clone(),
            })
            .await
            .map(|answer| answer.into_inner().path)
    }
}

fn me() -> User {
    User {
        name: "me".to_owned(),
        uid: nix::unistd::getuid().as_raw(),
        gid: nix::unistd::getgid().as_raw(),
        groups: nix::unistd::getgroups()
            .unwrap()
            .into_iter()
            .map(nix::unistd::Gid::as_raw)
            .collect(),
        home: HOME.to_vec(),
    }
}

fn refused<T: std::fmt::Debug>(answer: Result<T, tonic::Status>, code: Code) -> tonic::Status {
    match answer {
        Err(status) => {
            assert_eq!(status.code(), code, "{status:?}");
            status
        }
        Ok(answer) => panic!("expected {code:?}, got {answer:?}"),
    }
}

trait HasPath: prost::Message + Default {
    fn path(self) -> Vec<u8>;
}

macro_rules! has_path {
    ($($name:ident),*) => {$(
        impl HasPath for proto::$name {
            fn path(self) -> Vec<u8> {
                self.path
            }
        }
    )*};
}

has_path!(
    NotFound,
    Denied,
    Exists,
    IsDirectory,
    NotDirectory,
    NotEmpty,
    NotRegular,
    Busy,
    Loop
);

fn path_of<T: HasPath>(status: &tonic::Status, name: &str) -> Vec<u8> {
    failure_detail::<T>(status, &format!("virtax.files.{name}"))
        .unwrap_or_else(|| panic!("{status:?} has no {name}"))
        .path()
}

fn kind(entry: &Entry) -> EntryType {
    entry.r#type()
}

fn target(entry: &Entry) -> Option<EntryType> {
    entry
        .target
        .map(|target| EntryType::try_from(target).unwrap())
}

fn leftovers(root: &Path) -> Vec<PathBuf> {
    fs::read_dir(root)
        .unwrap()
        .map(|found| found.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .as_bytes()
                .starts_with(b".virtax-write-")
        })
        .collect()
}

#[tokio::test]
async fn a_written_file_reads_back_with_its_entry_first_and_its_end_last() {
    let machine = Machine::start().await;
    let contents: Vec<u8> = (0..300_000u32).map(|n| (n % 251) as u8).collect();
    let written = machine.write(b"/data/blob", &contents).await.unwrap();
    assert_eq!(kind(&written), EntryType::File);
    assert_eq!(target(&written), Some(EntryType::File));
    assert_eq!(written.size, contents.len() as u64);
    assert_eq!(written.mode, 0o644);
    assert_eq!(written.path, b"/data/blob");
    assert_eq!(written.name, b"blob");
    assert_eq!(written.uid, me().uid);
    assert!(written.modified.is_some());
    assert_eq!(fs::read(machine.at("data/blob")).unwrap(), contents);

    let (entry, bytes, sent, chunks) = machine.read(b"/data/blob", None, None).await.unwrap();
    assert_eq!(entry, written);
    assert_eq!(bytes, contents);
    assert_eq!(sent, contents.len() as u64);
    assert_eq!(chunks, 3);

    let (_, part, sent, _) = machine
        .read(b"/data/blob", Some(1000), Some(5))
        .await
        .unwrap();
    assert_eq!(part, contents[1000..1005]);
    assert_eq!(sent, 5);
    let (_, tail, sent, _) = machine
        .read(b"/data/blob", Some(299_990), None)
        .await
        .unwrap();
    assert_eq!(tail, contents[299_990..]);
    assert_eq!(sent, 10);
    let (_, none, sent, _) = machine
        .read(b"/data/blob", Some(400_000), Some(10))
        .await
        .unwrap();
    assert!(none.is_empty());
    assert_eq!(sent, 0);
}

#[tokio::test]
async fn an_empty_file_is_written_and_read() {
    let machine = Machine::start().await;
    let written = machine.write(b"/empty", b"").await.unwrap();
    assert_eq!(written.size, 0);
    let (_, bytes, sent, chunks) = machine.read(b"/empty", None, None).await.unwrap();
    assert!(bytes.is_empty());
    assert_eq!((sent, chunks), (0, 0));
}

#[tokio::test]
async fn a_relative_path_starts_in_the_users_home() {
    let machine = Machine::start().await;
    let written = machine.write(b"notes/today.txt", b"hello").await.unwrap();
    assert_eq!(written.path, b"notes/today.txt");
    assert_eq!(
        fs::read(machine.at("home/me/notes/today.txt")).unwrap(),
        b"hello"
    );
    assert_eq!(
        machine.realpath(b"notes/../x").await.unwrap(),
        b"/home/me/x"
    );
}

#[tokio::test]
async fn names_that_are_not_utf8_work_everywhere() {
    let machine = Machine::start().await;
    let name: &[u8] = b"caf\xe9-\xff\xfe";
    let path = [b"/odd/", name].concat();
    machine.write(&path, b"bytes").await.unwrap();
    assert_eq!(fs::read(machine.at_bytes(&path)).unwrap(), b"bytes");
    let entry = machine.stat(&path).await.unwrap();
    assert_eq!(entry.name, name);
    let listed = machine.list(b"/odd").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, name);
    assert_eq!(listed[0].path, path);
    let moved = [b"/odd/\x80", name].concat();
    assert_eq!(
        machine.rename(&path, &moved, None).await.unwrap().name,
        [b"\x80", name].concat()
    );
    assert_eq!(machine.realpath(&moved).await.unwrap(), moved);
    let (_, bytes, _, _) = machine.read(&moved, None, None).await.unwrap();
    assert_eq!(bytes, b"bytes");
    assert_eq!(machine.remove(&moved, None).await.unwrap(), moved);
}

#[tokio::test]
async fn a_path_that_is_empty_or_has_a_zero_byte_is_refused() {
    let machine = Machine::start().await;
    for path in [&b""[..], b"/a\0b"] {
        let status = refused(machine.stat(path).await, Code::InvalidArgument);
        assert!(failure_detail::<proto::BadPath>(&status, "virtax.files.BadPath").is_some());
        refused(machine.write(path, b"x").await, Code::InvalidArgument);
        refused(machine.list(path).await, Code::InvalidArgument);
        refused(machine.realpath(path).await, Code::InvalidArgument);
        refused(
            machine.rename(b"/a", path, None).await,
            Code::InvalidArgument,
        );
    }
}

#[tokio::test]
async fn a_symlink_is_answered_as_itself_with_what_it_resolves_to() {
    let machine = Machine::start().await;
    fs::write(machine.at("file"), b"twelve bytes").unwrap();
    symlink("file", machine.at("to-file")).unwrap();
    symlink("/nowhere/at/all", machine.at("dangling")).unwrap();
    symlink("loop-b", machine.at("loop-a")).unwrap();
    symlink("loop-a", machine.at("loop-b")).unwrap();
    symlink("/home", machine.at("to-dir")).unwrap();

    let to_file = machine.stat(b"/to-file").await.unwrap();
    assert_eq!(kind(&to_file), EntryType::Symlink);
    assert_eq!(target(&to_file), Some(EntryType::File));
    assert_eq!(to_file.size, 12);
    assert_eq!(to_file.symlink.as_deref(), Some(&b"file"[..]));

    let dangling = machine.stat(b"/dangling").await.unwrap();
    assert_eq!(kind(&dangling), EntryType::Symlink);
    assert_eq!(target(&dangling), None);
    assert_eq!(dangling.size, b"/nowhere/at/all".len() as u64);
    assert_eq!(dangling.symlink.as_deref(), Some(&b"/nowhere/at/all"[..]));

    let looping = machine.stat(b"/loop-a").await.unwrap();
    assert_eq!(kind(&looping), EntryType::Symlink);
    assert_eq!(target(&looping), None);

    let to_dir = machine.stat(b"/to-dir").await.unwrap();
    assert_eq!(target(&to_dir), Some(EntryType::Directory));

    let file = machine.stat(b"/file").await.unwrap();
    assert_eq!(
        (kind(&file), target(&file), file.symlink),
        (EntryType::File, Some(EntryType::File), None)
    );

    let status = refused(machine.stat(b"/loop-a/x").await, Code::InvalidArgument);
    assert_eq!(path_of::<proto::Loop>(&status, "Loop"), b"/loop-a/x");
    refused(machine.realpath(b"/loop-a").await, Code::InvalidArgument);
    refused(
        machine.read(b"/loop-a", None, None).await,
        Code::InvalidArgument,
    );
    let status = refused(machine.stat(b"/dangling/x").await, Code::NotFound);
    assert_eq!(
        path_of::<proto::NotFound>(&status, "NotFound"),
        b"/dangling/x"
    );
    let status = refused(machine.stat(b"/file/x").await, Code::FailedPrecondition);
    assert_eq!(
        path_of::<proto::NotDirectory>(&status, "NotDirectory"),
        b"/file/x"
    );
    let long = [b"/".as_slice(), &[b'n'; 300]].concat();
    let status = refused(machine.stat(&long).await, Code::InvalidArgument);
    assert!(failure_detail::<proto::TooLong>(&status, "virtax.files.TooLong").is_some());
}

#[tokio::test]
async fn paths_stay_inside_the_machines_root() {
    let machine = Machine::start().await;
    symlink("/../../../../../../etc", machine.at("escape")).unwrap();
    symlink("../../../../../../etc/passwd", machine.at("home/me/up")).unwrap();
    assert_eq!(
        machine.realpath(b"/escape/passwd").await.unwrap(),
        b"/etc/passwd"
    );
    assert_eq!(machine.realpath(b"/../../..").await.unwrap(), b"/");
    refused(machine.stat(b"/escape/passwd").await, Code::NotFound);
    refused(machine.read(b"up", None, None).await, Code::NotFound);
    machine.write(b"/escape/passwd", b"inside").await.unwrap();
    assert_eq!(fs::read(machine.at("etc/passwd")).unwrap(), b"inside");
}

/// Inside a root, the kernel gives up a lookup that walks a `..` when
/// anything on the system is renamed meanwhile; such a path is still found,
/// or not found, as it is, and never reads as a failed disk.
#[tokio::test(flavor = "multi_thread")]
async fn a_path_through_dot_dot_is_found_while_the_system_renames() {
    let machine = Machine::start().await;
    symlink("../../../../../../etc/passwd", machine.at("home/me/up")).unwrap();
    fs::create_dir_all(machine.at("etc")).unwrap();
    let renamed = tempfile::tempdir().unwrap();
    let (stop, renaming) = (
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        renamed.path().to_path_buf(),
    );
    let renamer = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            fs::write(renaming.join("a"), b"").unwrap();
            while !stop.load(std::sync::atomic::Ordering::Relaxed)
                && fs::rename(renaming.join("a"), renaming.join("b")).is_ok()
                && fs::rename(renaming.join("b"), renaming.join("a")).is_ok()
            {}
        })
    };
    for _ in 0..50 {
        refused(machine.read(b"up", None, None).await, Code::NotFound);
        refused(
            machine.stat(b"/home/me/../../etc/passwd").await,
            Code::NotFound,
        );
    }
    fs::write(machine.at("etc/passwd"), b"inside").unwrap();
    for _ in 0..50 {
        assert_eq!(machine.read(b"up", None, None).await.unwrap().1, b"inside");
        assert_eq!(
            machine.realpath(b"/home/me/../me/up").await.unwrap(),
            b"/etc/passwd"
        );
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    renamer.join().unwrap();
}

#[tokio::test]
async fn a_write_goes_through_a_symlink_to_what_it_points_to() {
    let machine = Machine::start().await;
    fs::write(machine.at("real"), b"old").unwrap();
    symlink("real", machine.at("link")).unwrap();
    symlink("made/by/write", machine.at("dangling")).unwrap();

    let written = machine.write(b"/link", b"new contents").await.unwrap();
    assert_eq!(kind(&written), EntryType::Symlink);
    assert_eq!(target(&written), Some(EntryType::File));
    assert_eq!(written.size, 12);
    assert!(
        fs::symlink_metadata(machine.at("link"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read(machine.at("real")).unwrap(), b"new contents");

    machine
        .write(b"/dangling", b"now it leads somewhere")
        .await
        .unwrap();
    assert_eq!(
        fs::read(machine.at("made/by/write")).unwrap(),
        b"now it leads somewhere"
    );
}

#[tokio::test]
async fn a_write_keeps_an_existing_files_mode_unless_given_one() {
    let machine = Machine::start().await;
    fs::write(machine.at("kept"), b"x").unwrap();
    fs::set_permissions(machine.at("kept"), fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(machine.write(b"/kept", b"y").await.unwrap().mode, 0o600);
    let given = machine.write_with(b"/kept", Some(0o751), None, b"z").await;
    assert_eq!(given.unwrap().mode, 0o751);
    assert_eq!(
        fs::metadata(machine.at("kept")).unwrap().mode() & 0o7777,
        0o751
    );
    let new = machine.write_with(b"/new", Some(0o4711), None, b"z").await;
    assert_eq!(new.unwrap().mode, 0o4711);
}

#[tokio::test]
async fn a_write_refuses_what_is_not_a_regular_file() {
    let machine = Machine::start().await;
    fs::create_dir(machine.at("dir")).unwrap();
    nix::unistd::mkfifo(
        &machine.at("fifo"),
        nix::sys::stat::Mode::from_bits_truncate(0o644),
    )
    .unwrap();
    fs::write(machine.at("file"), b"x").unwrap();
    let status = refused(machine.write(b"/dir", b"x").await, Code::FailedPrecondition);
    assert_eq!(
        path_of::<proto::IsDirectory>(&status, "IsDirectory"),
        b"/dir"
    );
    refused(machine.write(b"/", b"x").await, Code::FailedPrecondition);
    let status = refused(
        machine.write(b"/fifo", b"x").await,
        Code::FailedPrecondition,
    );
    assert_eq!(
        path_of::<proto::NotRegular>(&status, "NotRegular"),
        b"/fifo"
    );
    let status = refused(
        machine.write(b"/file/below", b"x").await,
        Code::FailedPrecondition,
    );
    assert_eq!(
        path_of::<proto::NotDirectory>(&status, "NotDirectory"),
        b"/file/below"
    );

    let status = refused(
        machine.read(b"/dir", None, None).await,
        Code::FailedPrecondition,
    );
    assert_eq!(
        path_of::<proto::IsDirectory>(&status, "IsDirectory"),
        b"/dir"
    );
    let status = refused(
        machine.read(b"/fifo", None, None).await,
        Code::FailedPrecondition,
    );
    assert_eq!(
        path_of::<proto::NotRegular>(&status, "NotRegular"),
        b"/fifo"
    );
    let status = refused(machine.read(b"/missing", None, None).await, Code::NotFound);
    assert_eq!(path_of::<proto::NotFound>(&status, "NotFound"), b"/missing");
    assert_eq!(leftovers(&machine.root), Vec::<PathBuf>::new());
}

#[tokio::test]
async fn a_write_of_the_wrong_size_leaves_the_file_as_it_was() {
    let machine = Machine::start().await;
    fs::write(machine.at("sized"), b"before").unwrap();
    for (said, sent) in [(10u64, &b"short"[..]), (3, b"too long")] {
        let status = refused(
            machine.write_with(b"/sized", None, Some(said), sent).await,
            Code::InvalidArgument,
        );
        let mismatch =
            failure_detail::<proto::SizeMismatch>(&status, "virtax.files.SizeMismatch").unwrap();
        assert_eq!(mismatch.said, said);
        assert_ne!(mismatch.arrived, said);
        assert_eq!(fs::read(machine.at("sized")).unwrap(), b"before");
    }
    machine
        .write_with(b"/sized", None, Some(5), b"after")
        .await
        .unwrap();
    assert_eq!(fs::read(machine.at("sized")).unwrap(), b"after");
    assert_eq!(leftovers(&machine.root), Vec::<PathBuf>::new());
}

#[tokio::test]
async fn a_write_cut_short_leaves_the_file_as_it_was() {
    let machine = Machine::start().await;
    fs::write(machine.at("precious"), b"the old contents").unwrap();
    let (sending, sent) = mpsc::channel(4);
    let mut client = machine.client.clone();
    let call = tokio::spawn(async move { client.write(ReceiverStream::new(sent)).await });
    sending
        .send(WriteRequest {
            path: b"/precious".to_vec(),
            bytes: Some(Chunk {
                bytes: b"half of the new".to_vec(),
            }),
            ..WriteRequest::default()
        })
        .await
        .unwrap();
    let mut waited = 0;
    while leftovers(&machine.root).is_empty() {
        assert!(waited < 500, "the write never began");
        tokio::time::sleep(Duration::from_millis(10)).await;
        waited += 1;
    }
    assert_eq!(
        fs::read(machine.at("precious")).unwrap(),
        b"the old contents"
    );
    call.abort();
    let mut waited = 0;
    while !leftovers(&machine.root).is_empty() {
        assert!(waited < 500, "the cut write left its temporary file");
        tokio::time::sleep(Duration::from_millis(10)).await;
        waited += 1;
    }
    assert_eq!(
        fs::read(machine.at("precious")).unwrap(),
        b"the old contents"
    );
    drop(sending);
}

fn set_of(path: &[u8]) -> SetRequest {
    SetRequest {
        path: path.to_vec(),
        ..SetRequest::default()
    }
}

#[tokio::test]
async fn set_changes_the_mode_the_size_and_the_times_and_nothing_else() {
    let machine = Machine::start().await;
    machine.write(b"/f", b"0123456789").await.unwrap();
    fs::set_permissions(machine.at("f"), fs::Permissions::from_mode(0o644)).unwrap();
    let set = machine
        .set(SetRequest {
            mode: Some(0o600),
            ..set_of(b"/f")
        })
        .await
        .unwrap();
    assert_eq!((set.mode, set.size), (0o600, 10));
    assert_eq!(
        fs::metadata(machine.at("f")).unwrap().mode() & 0o7777,
        0o600
    );

    let cut = machine
        .set(SetRequest {
            size: Some(4),
            ..set_of(b"/f")
        })
        .await
        .unwrap();
    assert_eq!(cut.size, 4);
    assert_eq!(fs::read(machine.at("f")).unwrap(), b"0123");
    machine
        .set(SetRequest {
            size: Some(6),
            ..set_of(b"/f")
        })
        .await
        .unwrap();
    assert_eq!(fs::read(machine.at("f")).unwrap(), b"0123\0\0");

    let then = prost_types::Timestamp {
        seconds: 1_000_000_000,
        nanos: 0,
    };
    let timed = machine
        .set(SetRequest {
            modified: Some(then),
            ..set_of(b"/f")
        })
        .await
        .unwrap();
    assert_eq!(timed.modified.map(|at| at.seconds), Some(1_000_000_000));
    let looked = fs::metadata(machine.at("f")).unwrap();
    assert_eq!(looked.mtime(), 1_000_000_000);
    assert_ne!(looked.atime(), 1_000_000_000, "the access time is left");
    assert_eq!(looked.mode() & 0o7777, 0o600, "the mode is left");
    machine
        .set(SetRequest {
            accessed: Some(then),
            ..set_of(b"/f")
        })
        .await
        .unwrap();
    assert_eq!(
        fs::metadata(machine.at("f")).unwrap().atime(),
        1_000_000_000
    );
}

/// The size is made before the mode: an owner who asks a mode without its own
/// write and a size in one set gets both.
#[tokio::test]
async fn set_makes_the_size_before_the_mode() {
    // SAFETY: getuid cannot fail.
    if unsafe { libc::getuid() } == 0 {
        return;
    }
    let machine = Machine::start().await;
    machine.write(b"/f", b"0123456789").await.unwrap();
    fs::set_permissions(machine.at("f"), fs::Permissions::from_mode(0o644)).unwrap();
    let set = machine
        .set(SetRequest {
            mode: Some(0o444),
            size: Some(2),
            ..set_of(b"/f")
        })
        .await
        .unwrap();
    assert_eq!((set.mode, set.size), (0o444, 2));
    assert_eq!(fs::read(machine.at("f")).unwrap(), b"01");
}

/// An owner and a mode asked in one set are both had: a set-user-id mode and
/// a set-group-id mode each survive a set that gives an owner too.
#[tokio::test]
async fn set_keeps_a_set_user_id_and_a_set_group_id_mode_asked_with_an_owner() {
    let machine = Machine::start().await;
    machine.write(b"/f", b"x").await.unwrap();
    let me = fs::metadata(machine.at("f")).unwrap();
    for mode in [0o4755, 0o2755, 0o6755] {
        fs::set_permissions(machine.at("f"), fs::Permissions::from_mode(0o755)).unwrap();
        let set = machine
            .set(SetRequest {
                mode: Some(mode),
                uid: Some(me.uid()),
                gid: Some(me.gid()),
                ..set_of(b"/f")
            })
            .await
            .unwrap();
        assert_eq!(set.mode, mode, "{mode:o} as answered");
        assert_eq!(
            fs::metadata(machine.at("f")).unwrap().mode() & 0o7777,
            mode,
            "{mode:o} on the file"
        );
    }
}

/// An owner and a mode asked together: the file first keeps only the bits it
/// has and is asked too (no set-id bit), then takes its owner, then the mode
/// asked; so no moment is more open than both the old and the new.
#[test]
fn set_narrows_the_mode_before_the_owner_and_gives_the_mode_asked_after() {
    use super::ops::{Step, steps};
    let file = libc::S_IFREG;
    let directory = libc::S_IFDIR;
    assert_eq!(
        steps(true, Some(0o600), Some(file | 0o640)),
        vec![Step::Mode(0o600), Step::Owner, Step::Mode(0o600)]
    );
    assert_eq!(
        steps(true, Some(0o6750), Some(file | 0o644)),
        vec![Step::Mode(0o640), Step::Owner, Step::Mode(0o6750)]
    );
    // What holds something back is kept at every step: the sticky bit of a
    // directory like /tmp, and a directory's set-group-id.
    assert_eq!(
        steps(true, Some(0o1777), Some(directory | 0o1777)),
        vec![Step::Mode(0o1777), Step::Owner, Step::Mode(0o1777)]
    );
    assert_eq!(
        steps(true, Some(0o2775), Some(directory | 0o2775)),
        vec![Step::Mode(0o2775), Step::Owner, Step::Mode(0o2775)]
    );
    assert_eq!(
        steps(true, Some(0o1755), Some(file | 0o1644)),
        vec![Step::Mode(0o1644), Step::Owner, Step::Mode(0o1755)]
    );
    assert_eq!(steps(true, None, None), vec![Step::Owner]);
    assert_eq!(steps(false, Some(0o4755), None), vec![Step::Mode(0o4755)]);
    assert_eq!(steps(false, None, None), vec![]);
}

/// A set whose owner is refused leaves the file's mode as it was.
#[tokio::test]
async fn set_refused_its_owner_leaves_the_mode_as_it_was() {
    // SAFETY: getuid cannot fail.
    if unsafe { libc::getuid() } == 0 {
        return;
    }
    let machine = Machine::start().await;
    machine.write(b"/f", b"x").await.unwrap();
    fs::set_permissions(machine.at("f"), fs::Permissions::from_mode(0o644)).unwrap();
    let refused = machine
        .set(SetRequest {
            mode: Some(0o600),
            uid: Some(0),
            ..set_of(b"/f")
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(
        fs::metadata(machine.at("f")).unwrap().mode() & 0o7777,
        0o644
    );
}

#[tokio::test]
async fn set_follows_a_symlink_and_a_size_is_for_a_regular_file_only() {
    let machine = Machine::start().await;
    machine.write(b"/target", b"x").await.unwrap();
    symlink("/target", machine.at("link")).unwrap();
    machine
        .set(SetRequest {
            mode: Some(0o640),
            ..set_of(b"/link")
        })
        .await
        .unwrap();
    assert_eq!(
        fs::metadata(machine.at("target")).unwrap().mode() & 0o7777,
        0o640
    );
    machine.mkdir(b"/d", None).await.unwrap();
    let refused = machine
        .set(SetRequest {
            size: Some(0),
            ..set_of(b"/d")
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    let missing = machine.set(set_of(b"/nothing")).await.unwrap_err();
    assert_eq!(missing.code(), Code::NotFound);
}

#[tokio::test]
async fn set_refuses_an_owner_the_user_may_not_give() {
    let machine = Machine::start().await;
    machine.write(b"/f", b"x").await.unwrap();
    // SAFETY: getuid cannot fail.
    if unsafe { libc::getuid() } == 0 {
        return;
    }
    let refused = machine
        .set(SetRequest {
            uid: Some(0),
            ..set_of(b"/f")
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    let me = fs::metadata(machine.at("f")).unwrap();
    let kept = machine
        .set(SetRequest {
            uid: Some(me.uid()),
            gid: Some(me.gid()),
            ..set_of(b"/f")
        })
        .await
        .unwrap();
    assert_eq!((kept.uid, kept.gid), (me.uid(), me.gid()));
}

#[tokio::test]
async fn mkdir_makes_every_directory_on_the_way() {
    let machine = Machine::start().await;
    let made = machine.mkdir(b"/a/b/c", None).await.unwrap();
    assert_eq!(kind(&made), EntryType::Directory);
    assert_eq!((made.mode, made.path.as_slice()), (0o755, &b"/a/b/c"[..]));
    assert_eq!(
        fs::metadata(machine.at("a/b")).unwrap().mode() & 0o7777,
        0o755
    );
    assert_eq!(
        machine.mkdir(b"/a/b/c", Some(0o700)).await.unwrap().mode,
        0o755
    );
    assert_eq!(
        machine.mkdir(b"/a/x", Some(0o777)).await.unwrap().mode,
        0o777
    );
    assert_eq!(
        kind(&machine.mkdir(b"/", None).await.unwrap()),
        EntryType::Directory
    );
    fs::write(machine.at("a/file"), b"x").unwrap();
    let status = refused(
        machine.mkdir(b"/a/file", None).await,
        Code::FailedPrecondition,
    );
    assert_eq!(path_of::<proto::Exists>(&status, "Exists"), b"/a/file");
    let status = refused(
        machine.mkdir(b"/a/file/deeper", None).await,
        Code::FailedPrecondition,
    );
    assert_eq!(
        path_of::<proto::NotDirectory>(&status, "NotDirectory"),
        b"/a/file/deeper"
    );
    symlink("a/b", machine.at("to-b")).unwrap();
    let through = machine.mkdir(b"/to-b", None).await.unwrap();
    assert_eq!(target(&through), Some(EntryType::Directory));
    machine.mkdir(b"/to-b/through", None).await.unwrap();
    assert!(machine.at("a/b/through").is_dir());
}

#[tokio::test]
async fn remove_takes_files_symlinks_and_empty_directories_and_a_full_one_only_when_recursive() {
    let machine = Machine::start().await;
    fs::write(machine.at("file"), b"x").unwrap();
    fs::create_dir_all(machine.at("tree/deep/deeper")).unwrap();
    fs::write(machine.at("tree/deep/deeper/leaf"), b"x").unwrap();
    fs::write(machine.at("tree/top"), b"x").unwrap();
    symlink("/file", machine.at("tree/link")).unwrap();
    symlink("tree", machine.at("to-tree")).unwrap();

    assert_eq!(
        machine.remove(b"/to-tree", None).await.unwrap(),
        b"/to-tree"
    );
    assert!(machine.at("tree/top").exists());
    let status = refused(
        machine.remove(b"/tree", None).await,
        Code::FailedPrecondition,
    );
    assert_eq!(path_of::<proto::NotEmpty>(&status, "NotEmpty"), b"/tree");
    assert!(machine.at("tree/deep/deeper/leaf").exists());
    machine.remove(b"/tree", Some(true)).await.unwrap();
    assert!(!machine.at("tree").exists());
    assert!(machine.at("file").exists());
    machine.remove(b"/file", None).await.unwrap();
    assert!(!machine.at("file").exists());

    let status = refused(machine.remove(b"/file", None).await, Code::NotFound);
    assert_eq!(path_of::<proto::NotFound>(&status, "NotFound"), b"/file");
    for root in [&b"/"[..], b"//", b"/.", b"/home/.."] {
        let status = refused(
            machine.remove(root, Some(true)).await,
            Code::FailedPrecondition,
        );
        assert_eq!(path_of::<proto::Busy>(&status, "Busy"), root);
    }
    assert!(machine.at("home/me").is_dir());
}

#[tokio::test]
async fn rename_overwrites_unless_told_not_to() {
    let machine = Machine::start().await;
    fs::write(machine.at("one"), b"1").unwrap();
    fs::write(machine.at("two"), b"2").unwrap();
    let status = refused(
        machine.rename(b"/one", b"/two", Some(false)).await,
        Code::FailedPrecondition,
    );
    assert_eq!(path_of::<proto::Exists>(&status, "Exists"), b"/two");
    assert_eq!(fs::read(machine.at("two")).unwrap(), b"2");
    let moved = machine.rename(b"/one", b"/two", None).await.unwrap();
    assert_eq!((moved.path.as_slice(), moved.size), (&b"/two"[..], 1));
    assert!(!machine.at("one").exists());
    machine
        .rename(b"/two", b"three", Some(false))
        .await
        .unwrap();
    assert_eq!(fs::read(machine.at("home/me/three")).unwrap(), b"1");

    fs::create_dir_all(machine.at("full/inside")).unwrap();
    fs::create_dir(machine.at("empty")).unwrap();
    let status = refused(
        machine.rename(b"/empty", b"/full", None).await,
        Code::FailedPrecondition,
    );
    assert_eq!(path_of::<proto::NotEmpty>(&status, "NotEmpty"), b"/full");
    let status = refused(
        machine.rename(b"/missing", b"/elsewhere", None).await,
        Code::NotFound,
    );
    assert_eq!(path_of::<proto::NotFound>(&status, "NotFound"), b"/missing");
    symlink("full", machine.at("link")).unwrap();
    let moved = machine
        .rename(b"/link", b"/moved-link", None)
        .await
        .unwrap();
    assert_eq!(kind(&moved), EntryType::Symlink);
    assert!(machine.at("full/inside").is_dir());
}

#[tokio::test]
async fn realpath_follows_symlinks_and_keeps_missing_parts() {
    let machine = Machine::start().await;
    fs::create_dir_all(machine.at("a/b")).unwrap();
    symlink("a/b", machine.at("ab")).unwrap();
    symlink("../..", machine.at("a/b/up")).unwrap();
    symlink("/a", machine.at("a/b/abs")).unwrap();
    fs::write(machine.at("a/file"), b"x").unwrap();
    for (path, real) in [
        (&b"/ab"[..], &b"/a/b"[..]),
        (b"/ab/up", b"/"),
        (b"/ab/abs/b/./up/a", b"/a"),
        (b"/ab/missing/../x", b"/a/b/x"),
        (b"/ab/missing/more/./parts", b"/a/b/missing/more/parts"),
        (b"/ab/missing/../../b/abs", b"/a"),
        (b"/a/file/under", b"/a/file/under"),
        (b"/../..//a/./b/", b"/a/b"),
        (b"/", b"/"),
    ] {
        assert_eq!(
            machine.realpath(path).await.unwrap(),
            real,
            "{}",
            path.escape_ascii()
        );
    }
}

#[tokio::test]
async fn list_gives_every_entry_of_a_large_directory() {
    let machine = Machine::start().await;
    let many = machine.at("many");
    fs::create_dir(&many).unwrap();
    for n in 0..3000 {
        fs::write(many.join(format!("f{n}")), n.to_string()).unwrap();
    }
    fs::create_dir(many.join("sub")).unwrap();
    symlink("sub", many.join("link")).unwrap();
    let listed = machine.list(b"/many/").await.unwrap();
    assert_eq!(listed.len(), 3002);
    let mut names: Vec<_> = listed.iter().map(|entry| entry.name.clone()).collect();
    names.sort();
    names.dedup();
    assert_eq!(names.len(), 3002);
    let f7 = listed.iter().find(|entry| entry.name == b"f7").unwrap();
    assert_eq!((f7.path.as_slice(), f7.size), (&b"/many/f7"[..], 1));
    let link = listed.iter().find(|entry| entry.name == b"link").unwrap();
    assert_eq!(
        (kind(link), target(link)),
        (EntryType::Symlink, Some(EntryType::Directory))
    );
    assert_eq!(machine.list(b"/many/sub").await.unwrap(), vec![]);
    let status = refused(machine.list(b"/many/f1").await, Code::FailedPrecondition);
    assert_eq!(
        path_of::<proto::NotDirectory>(&status, "NotDirectory"),
        b"/many/f1"
    );
    refused(machine.list(b"/nowhere").await, Code::NotFound);
}

#[tokio::test]
async fn the_machines_user_needs_permission() {
    if nix::unistd::geteuid().is_root() {
        return;
    }
    let machine = Machine::start().await;
    fs::create_dir(machine.at("locked")).unwrap();
    fs::write(machine.at("locked/file"), b"x").unwrap();
    fs::set_permissions(machine.at("locked"), fs::Permissions::from_mode(0o500)).unwrap();
    let status = refused(
        machine.write(b"/locked/new", b"x").await,
        Code::PermissionDenied,
    );
    assert_eq!(path_of::<proto::Denied>(&status, "Denied"), b"/locked/new");
    refused(
        machine.remove(b"/locked/file", None).await,
        Code::PermissionDenied,
    );
    fs::set_permissions(machine.at("locked"), fs::Permissions::from_mode(0o000)).unwrap();
    refused(machine.list(b"/locked").await, Code::PermissionDenied);
    refused(
        machine.realpath(b"/locked/file").await,
        Code::PermissionDenied,
    );
    fs::set_permissions(machine.at("locked"), fs::Permissions::from_mode(0o700)).unwrap();
}

#[tokio::test]
async fn operations_are_done_as_the_machines_user() {
    if !nix::unistd::geteuid().is_root() {
        return;
    }
    let nobody = User {
        name: "nobody".to_owned(),
        uid: 65534,
        gid: 65534,
        groups: vec![65534],
        home: HOME.to_vec(),
    };
    let machine = Machine::as_user(nobody).await;
    fs::set_permissions(&machine.root, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(
        machine.root.parent().unwrap(),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::os::unix::fs::chown(machine.at("home/me"), Some(65534), Some(65534)).unwrap();
    let status = refused(
        machine.write(b"/owned-by-root", b"x").await,
        Code::PermissionDenied,
    );
    assert_eq!(
        path_of::<proto::Denied>(&status, "Denied"),
        b"/owned-by-root"
    );
    let written = machine.write(b"mine", b"x").await.unwrap();
    assert_eq!((written.uid, written.gid), (65534, 65534));
    fs::write(machine.at("home/me/roots"), b"x").unwrap();
    fs::set_permissions(
        machine.at("home/me/roots"),
        fs::Permissions::from_mode(0o666),
    )
    .unwrap();
    refused(machine.write(b"roots", b"y").await, Code::PermissionDenied);
    assert_eq!(fs::read(machine.at("home/me/roots")).unwrap(), b"x");
    fs::write(machine.at("secret"), b"x").unwrap();
    fs::set_permissions(machine.at("secret"), fs::Permissions::from_mode(0o600)).unwrap();
    refused(
        machine.read(b"/secret", None, None).await,
        Code::PermissionDenied,
    );
}

#[tokio::test]
async fn nothing_is_reached_before_the_machine_has_begun() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_owned();
    let machine = Machine::serve(dir, root, Files::new(|| Err(not_begun()))).await;
    refused(machine.stat(b"/").await, Code::Unavailable);
    refused(machine.write(b"/x", b"x").await, Code::Unavailable);
    refused(machine.list(b"/").await, Code::Unavailable);
}

#[tokio::test]
async fn a_rewritten_file_keeps_its_owner() {
    if !nix::unistd::geteuid().is_root() {
        return;
    }
    let machine = Machine::start().await;
    fs::write(machine.at("theirs"), b"x").unwrap();
    std::os::unix::fs::chown(machine.at("theirs"), Some(65534), Some(65533)).unwrap();
    let written = machine.write(b"/theirs", b"rewritten").await.unwrap();
    assert_eq!((written.uid, written.gid), (65534, 65533));
    let made = machine.write(b"/mine", b"new").await.unwrap();
    assert_eq!((made.uid, made.gid), (0, 0));
}

fn users(machine: &Machine, passwd: &str, group: &str) {
    fs::create_dir_all(machine.at("etc")).unwrap();
    fs::write(machine.at("etc/passwd"), passwd).unwrap();
    fs::write(machine.at("etc/group"), group).unwrap();
}

fn no_such_user(status: &tonic::Status) -> String {
    failure_detail::<proto::NoSuchUser>(status, "virtax.files.NoSuchUser")
        .unwrap_or_else(|| panic!("{status:?} has no NoSuchUser"))
        .user
}

#[tokio::test]
async fn a_named_user_is_looked_up_in_the_machines_own_files() {
    let mut me = me();
    let gid = me.gid;
    if !me.groups.contains(&gid) {
        return;
    }
    me.groups.retain(|group| *group != gid);
    let mut machine = Machine::start().await;
    let listed: String = me
        .groups
        .iter()
        .map(|group| format!("g{group}:x:{group}:root,someone,other\n"))
        .collect();
    users(
        &machine,
        &format!(
            "# not a user\nroot:x:0:0:root:/root:/bin/sh\nbroken:x:nope:0::/:/bin/sh\nsomeone:x:{}:{gid}:Some One:/home/someone:/bin/sh\n",
            me.uid
        ),
        &format!("{listed}apart:x:4242:other\n"),
    );
    fs::create_dir_all(machine.at("home/someone")).unwrap();
    machine.by(Some("someone"));
    let written = machine.write(b"theirs", b"x").await.unwrap();
    assert_eq!(written.path, b"theirs");
    assert_eq!(fs::read(machine.at("home/someone/theirs")).unwrap(), b"x");
    assert_eq!(machine.realpath(b".").await.unwrap(), b"/home/someone");
    machine.by(None);
    assert_eq!(machine.realpath(b".").await.unwrap(), HOME);
    let found = User::resolve(fs::File::open(&machine.root).unwrap().as_fd(), "someone").unwrap();
    let mut groups = me.groups.clone();
    groups.push(gid);
    groups.sort_unstable();
    groups.dedup();
    assert_eq!(
        found,
        User {
            name: "someone".to_owned(),
            uid: me.uid,
            gid,
            groups,
            home: b"/home/someone".to_vec(),
        }
    );
}

#[tokio::test]
async fn a_user_the_machine_does_not_have_is_refused_by_every_operation() {
    let mut machine = Machine::start().await;
    users(&machine, "root:x:0:0:root:/root:/bin/sh\n", "root:x:0:\n");
    fs::write(machine.at("there"), b"x").unwrap();
    for name in [
        "stranger",
        "",
        "root:x",
        "stranger:root",
        ":0",
        "0:",
        "4294967295",
        "99999999999",
    ] {
        machine.by(Some(name));
        let refusals = [
            machine.stat(b"/there").await.err(),
            machine.read(b"/there", None, None).await.err(),
            machine.list(b"/").await.err(),
            machine.write(b"/new", b"x").await.err(),
            machine.mkdir(b"/made", None).await.err(),
            machine.remove(b"/there", None).await.err(),
            machine.rename(b"/there", b"/moved", None).await.err(),
            machine.realpath(b"/there").await.err(),
        ];
        for refusal in refusals {
            let status = refusal.expect("an operation by a stranger was done");
            assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
            assert_eq!(no_such_user(&status), name);
        }
    }
    assert!(machine.at("there").exists());
    assert!(!machine.at("new").exists() && !machine.at("made").exists());
    fs::remove_dir_all(machine.at("etc")).unwrap();
    machine.by(Some("root"));
    let status = refused(machine.stat(b"/there").await, Code::InvalidArgument);
    assert_eq!(no_such_user(&status), "root");
}

#[tokio::test]
async fn the_named_user_is_who_the_operation_is_done_as() {
    if !nix::unistd::geteuid().is_root() {
        return;
    }
    let nobody = User {
        name: "nobody".to_owned(),
        uid: 65534,
        gid: 65534,
        groups: vec![65534],
        home: HOME.to_vec(),
    };
    let mut machine = Machine::as_user(nobody).await;
    fs::set_permissions(&machine.root, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(
        machine.root.parent().unwrap(),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    users(
        &machine,
        "root:x:0:0:root:/root:/bin/sh\nguest:x:4000:4000::/home/guest:/bin/sh\n",
        "root:x:0:\nguest:x:4000:\nreaders:x:4242:someone,guest\n",
    );
    fs::create_dir_all(machine.at("home/guest")).unwrap();
    std::os::unix::fs::chown(machine.at("home/guest"), Some(4000), Some(4000)).unwrap();
    fs::write(machine.at("shared"), b"for readers").unwrap();
    std::os::unix::fs::chown(machine.at("shared"), Some(0), Some(4242)).unwrap();
    fs::set_permissions(machine.at("shared"), fs::Permissions::from_mode(0o640)).unwrap();

    refused(
        machine.write(b"/by-root", b"x").await,
        Code::PermissionDenied,
    );
    refused(
        machine.read(b"/shared", None, None).await,
        Code::PermissionDenied,
    );

    machine.by(Some("guest"));
    let (_, read, _, _) = machine.read(b"/shared", None, None).await.unwrap();
    assert_eq!(read, b"for readers");
    let written = machine.write(b"mine", b"x").await.unwrap();
    assert_eq!((written.uid, written.gid), (4000, 4000));
    assert!(machine.at("home/guest/mine").exists());
    refused(
        machine.write(b"/by-root", b"x").await,
        Code::PermissionDenied,
    );

    machine.by(Some("root"));
    let written = machine.write(b"/by-root", b"x").await.unwrap();
    assert_eq!((written.uid, written.gid), (0, 0));
}

const PASSWD: &[u8] = b"root:x:0:0:root:/root:/bin/sh
alice:x:1000:1000:Alice:/home/alice:/bin/sh
odd:x:1001:1001::relative:/bin/sh
";
const GROUP: &[u8] = b"root:x:0:
alice:x:1000:
staff:x:50:alice,bob
docker:x:998:alice
";

fn resolved(written: &str) -> (String, u32, u32, Vec<u32>, String) {
    let user = from_tables(PASSWD, GROUP, written).unwrap();
    (
        user.name,
        user.uid,
        user.gid,
        user.groups,
        String::from_utf8(user.home).unwrap(),
    )
}

#[test]
fn a_user_is_written_as_a_name_or_a_number_and_then_a_group() {
    assert_eq!(
        resolved("alice"),
        (
            "alice".into(),
            1000,
            1000,
            vec![50, 998, 1000],
            "/home/alice".to_owned()
        )
    );
    assert_eq!(resolved("1000"), resolved("alice"));
    assert_eq!(
        resolved("0"),
        ("root".into(), 0, 0, vec![0], "/root".to_owned())
    );
    assert_eq!(
        resolved("1000:1000"),
        (
            "alice".into(),
            1000,
            1000,
            vec![50, 998, 1000],
            "/home/alice".to_owned()
        )
    );
    assert_eq!(
        resolved("alice:staff"),
        (
            "alice".into(),
            1000,
            50,
            vec![50, 998],
            "/home/alice".to_owned()
        )
    );
    assert_eq!(
        resolved("alice:50"),
        (
            "alice".into(),
            1000,
            50,
            vec![50, 998],
            "/home/alice".to_owned()
        )
    );
    assert_eq!(
        resolved("alice:7777"),
        (
            "alice".into(),
            1000,
            7777,
            vec![50, 998, 7777],
            "/home/alice".to_owned()
        )
    );
    assert_eq!(
        resolved("4242"),
        ("4242".into(), 4242, 4242, vec![4242], "/".to_owned())
    );
    assert_eq!(
        resolved("4242:staff"),
        ("4242".into(), 4242, 50, vec![50], "/".to_owned())
    );
    assert_eq!(
        resolved("odd"),
        ("odd".into(), 1001, 1001, vec![1001], "/".to_owned())
    );
}

#[test]
fn a_name_or_a_group_the_machine_lacks_is_no_such_user() {
    for written in [
        "bob",
        "alice:nobody",
        "4242:nobody",
        "",
        ":",
        ":staff",
        "alice:",
        "alice:staff:more",
        "4294967295",
        "0:4294967295",
        "4294967296",
        "-1",
        "+1",
    ] {
        assert_eq!(
            from_tables(PASSWD, GROUP, written).err(),
            Some(written.to_owned()),
            "{written:?}"
        );
    }
    assert_eq!(from_tables(b"", b"", "0").unwrap().home, b"/");
    assert_eq!(from_tables(b"", b"", "root").err(), Some("root".to_owned()));
}

#[tokio::test]
async fn a_user_can_be_named_by_number() {
    if !nix::unistd::geteuid().is_root() {
        return;
    }
    let mut machine = Machine::start().await;
    fs::set_permissions(&machine.root, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(
        machine.root.parent().unwrap(),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    users(
        &machine,
        "root:x:0:0:root:/root:/bin/sh\nguest:x:4000:4000::/home/guest:/bin/sh\n",
        "root:x:0:\nguest:x:4000:\nreaders:x:4242:guest\n",
    );
    fs::create_dir_all(machine.at("home/guest")).unwrap();
    std::os::unix::fs::chown(machine.at("home/guest"), Some(4000), Some(4000)).unwrap();

    machine.by(Some("4000:4242"));
    let written = machine.write(b"numbered", b"x").await.unwrap();
    assert_eq!((written.uid, written.gid), (4000, 4242));
    assert!(machine.at("home/guest/numbered").exists());

    machine.by(Some("65534"));
    assert_eq!(machine.realpath(b".").await.unwrap(), b"/");
    let status = refused(machine.write(b"x", b"x").await, Code::PermissionDenied);
    assert_eq!(path_of::<proto::Denied>(&status, "Denied"), b"x");
    fs::create_dir(machine.at("open")).unwrap();
    fs::set_permissions(machine.at("open"), fs::Permissions::from_mode(0o777)).unwrap();
    let written = machine.write(b"/open/theirs", b"x").await.unwrap();
    assert_eq!((written.uid, written.gid), (65534, 65534));
}

/// Whether this process holds the file at `path` open: what an opened file
/// is let go by.
fn held(path: &Path) -> bool {
    let wanted = path.as_os_str().as_bytes();
    fs::read_dir("/proc/self/fd").unwrap().flatten().any(|fd| {
        fs::read_link(fd.path()).is_ok_and(|to| {
            let to = to.as_os_str().as_bytes();
            to == wanted || to.strip_prefix(wanted) == Some(b" (deleted)")
        })
    })
}

/// Whether `path` is let go (held open no more) within a few seconds.
async fn let_go_soon(path: &Path) -> bool {
    for _ in 0..50 {
        if !held(path) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

fn piece(offset: u64, length: u64) -> proto::OpenRequest {
    proto::OpenRequest {
        request: Some(proto::open_request::Request::Piece(proto::Piece {
            offset,
            length,
        })),
    }
}

async fn chunk(answers: &mut tonic::Streaming<proto::Opened>) -> Vec<u8> {
    match answers
        .message()
        .await
        .unwrap()
        .and_then(|opened| opened.opened)
    {
        Some(proto::opened::Opened::Piece(piece)) => piece.bytes,
        other => panic!("a piece, not {other:?}"),
    }
}

/// An opened file is the file that was at the path at its opening, read at
/// the offsets asked in any order, whatever is renamed over the path or
/// removed from it meanwhile; it is let go when the caller ends what it asks,
/// and when the call is cut.
#[tokio::test]
async fn an_opened_file_is_the_one_at_its_path_at_the_opening_until_it_is_let_go() {
    const SIZE: usize = 3 << 20;
    let machine = Machine::start().await;
    let at = machine.at("/home/me/state");
    fs::write(&at, vec![b'A'; SIZE]).unwrap();

    let (ask, asked) = mpsc::channel(4);
    ask.send(proto::OpenRequest {
        request: Some(proto::open_request::Request::Start(proto::OpenStart {
            path: b"state".to_vec(),
            user: None,
        })),
    })
    .await
    .unwrap();
    let mut answers = machine
        .client
        .clone()
        .open(ReceiverStream::new(asked))
        .await
        .unwrap()
        .into_inner();
    let Some(proto::opened::Opened::Entry(entry)) = answers
        .message()
        .await
        .unwrap()
        .and_then(|opened| opened.opened)
    else {
        panic!("an open answers its entry first");
    };
    assert_eq!(entry.size, SIZE as u64);
    ask.send(piece(0, 1 << 15)).await.unwrap();
    assert_eq!(chunk(&mut answers).await, vec![b'A'; 1 << 15]);

    fs::write(machine.at("/home/me/state.new"), vec![b'B'; SIZE / 2]).unwrap();
    fs::rename(machine.at("/home/me/state.new"), &at).unwrap();
    ask.send(piece(2 << 20, 1 << 15)).await.unwrap();
    assert_eq!(
        chunk(&mut answers).await,
        vec![b'A'; 1 << 15],
        "renamed over"
    );
    fs::remove_file(&at).unwrap();
    ask.send(piece(1 << 20, 5)).await.unwrap();
    assert_eq!(
        chunk(&mut answers).await,
        b"AAAAA",
        "removed, and asked out of order"
    );
    ask.send(piece(SIZE as u64 - 3, 10)).await.unwrap();
    assert_eq!(chunk(&mut answers).await, b"AAA", "fewer at the end");
    ask.send(piece(SIZE as u64, 10)).await.unwrap();
    assert!(chunk(&mut answers).await.is_empty(), "none past it");
    ask.send(piece(0, 8 << 20)).await.unwrap();
    assert_eq!(
        chunk(&mut answers).await.len(),
        1 << 20,
        "a piece is a MiB at most"
    );

    assert!(held(&at));
    drop(ask);
    assert!(
        answers.message().await.unwrap().is_none(),
        "ended as its caller ended"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!held(&at), "let go once its caller ended what it asks");

    // A call cut: what its caller asks never ends, and the call is dropped.
    fs::write(&at, vec![b'C'; 10]).unwrap();
    let start = proto::OpenRequest {
        request: Some(proto::open_request::Request::Start(proto::OpenStart {
            path: b"/home/me/state".to_vec(),
            user: None,
        })),
    };
    let socket = machine._dir.path().join("files.sock");
    let connection = std::os::unix::net::UnixStream::connect(&socket).unwrap();
    let cut = connection.try_clone().unwrap();
    connection.set_nonblocking(true).unwrap();
    let connection = std::sync::Mutex::new(Some(connection));
    let channel = tonic::transport::Endpoint::from_static("http://localhost")
        .connect_with_connector(tower::service_fn(move |_: tonic::transport::Uri| {
            let taken = connection.lock().unwrap().take();
            async move {
                let taken = taken.ok_or_else(|| std::io::Error::other("one connection only"))?;
                tokio::net::UnixStream::from_std(taken).map(hyper_util::rt::TokioIo::new)
            }
        }))
        .await
        .unwrap();
    let _answers = FilesClient::new(channel)
        .open(tokio_stream::iter([start]).chain(tokio_stream::pending()))
        .await
        .unwrap()
        .into_inner();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(held(&at));
    cut.shutdown(std::net::Shutdown::Both).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!held(&at), "let go once the call was cut");
}

/// Only a regular file that is there is opened.
#[tokio::test]
async fn only_a_regular_file_is_opened() {
    let machine = Machine::start().await;
    fs::create_dir(machine.at("/home/me/dir")).unwrap();
    for (path, code) in [
        (&b"nothing-here"[..], Code::NotFound),
        (&b"dir"[..], Code::FailedPrecondition),
    ] {
        let start = proto::OpenRequest {
            request: Some(proto::open_request::Request::Start(proto::OpenStart {
                path: path.to_vec(),
                user: None,
            })),
        };
        let refused = machine
            .client
            .clone()
            .open(tokio_stream::iter([start]))
            .await
            .map(|_| ())
            .expect_err("refused");
        assert_eq!(
            refused.code(),
            code,
            "{}: {refused:?}",
            String::from_utf8_lossy(path)
        );
    }
}

/// A start of an open of `path`.
fn opening(path: &[u8]) -> proto::OpenRequest {
    proto::OpenRequest {
        request: Some(proto::open_request::Request::Start(proto::OpenStart {
            path: path.to_vec(),
            user: None,
        })),
    }
}

/// The entry an opened or read file is said to have is of that file, never of
/// one renamed over its path as it was opened: its size is what is read of it,
/// for Read and for Open, while the path is renamed over again and again.
#[tokio::test(flavor = "multi_thread")]
async fn the_entry_of_a_file_opened_is_of_the_file_opened_while_its_path_is_renamed_over() {
    let machine = Machine::start().await;
    let at = machine.at("/home/me/state");
    let new = machine.at("/home/me/state.new");
    fs::write(&at, vec![b'0'; 1000]).unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let renaming = std::thread::spawn({
        let (at, new, stop) = (at.clone(), new.clone(), std::sync::Arc::clone(&stop));
        move || {
            let mut round = 0usize;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                round += 1;
                fs::write(
                    &new,
                    vec![b'0' + (round % 10) as u8; 1000 * (1 + round % 3)],
                )
                .unwrap();
                fs::rename(&new, &at).unwrap();
                std::thread::sleep(Duration::from_micros(300));
            }
        }
    });
    let (mut reads, mut opens) = (0, 0);
    for _ in 0..300 {
        let mut said = machine
            .client
            .clone()
            .read(ReadRequest {
                path: b"state".to_vec(),
                offset: None,
                length: None,
                user: None,
            })
            .await
            .unwrap()
            .into_inner();
        let (mut size, mut arrived) = (None, 0);
        while let Some(read) = said.message().await.unwrap() {
            match read.read {
                Some(read::Read::Entry(entry)) => size = Some(entry.size),
                Some(read::Read::Chunk(chunk)) => arrived += chunk.bytes.len() as u64,
                _ => {}
            }
        }
        assert_eq!(size, Some(arrived), "a Read's entry is of the file read");
        reads += 1;

        let (ask, asked) = mpsc::channel(2);
        ask.send(opening(b"state")).await.unwrap();
        ask.send(piece(0, 1 << 20)).await.unwrap();
        let mut answers = machine
            .client
            .clone()
            .open(ReceiverStream::new(asked))
            .await
            .unwrap()
            .into_inner();
        let Some(proto::opened::Opened::Entry(entry)) = answers
            .message()
            .await
            .unwrap()
            .and_then(|opened| opened.opened)
        else {
            panic!("an open answers its entry first");
        };
        let bytes = chunk(&mut answers).await;
        assert_eq!(
            entry.size,
            bytes.len() as u64,
            "an Open's entry is of the file opened"
        );
        opens += 1;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    renaming.join().unwrap();
    assert_eq!((reads, opens), (300, 300));
}

/// An opening overtaken by a rename between its look and its opening is
/// tried again, so that a file that was at the path all along is not said to
/// be missing; one overtaken every time is.
#[test]
fn an_opening_overtaken_by_a_rename_is_tried_again() {
    use super::ops::{Opening, tried};
    let mut tries = 0;
    let opened = tried(b"f", || {
        tries += 1;
        match tries {
            1 | 2 => Err(Opening::Overtaken),
            _ => Ok(tries),
        }
    });
    assert!(matches!(opened, Ok(3)));
    let mut tries = 0;
    let missing = tried::<()>(b"f", || {
        tries += 1;
        Err(Opening::Overtaken)
    });
    assert!(missing.is_err());
    assert_eq!(tries, 5, "tried a few times, then refused");
}

/// Init holds at most so many files for Open at once; one more is refused
/// RESOURCE_EXHAUSTED until one is let go. A file whose caller asks nothing
/// for so long is let go, and a piece asked after fails.
#[tokio::test]
async fn init_holds_so_many_files_open_at_most_and_lets_an_idle_one_go() {
    let machine = Machine::start().await;
    let at = machine.at("/home/me/f");
    fs::write(&at, b"contents").unwrap();
    let mut holding = Vec::new();
    for _ in 0..super::MOST_HELD {
        let (ask, asked) = mpsc::channel(2);
        ask.send(opening(b"f")).await.unwrap();
        let answers = machine
            .client
            .clone()
            .open(ReceiverStream::new(asked))
            .await
            .unwrap()
            .into_inner();
        holding.push((ask, answers));
    }
    let refused = machine
        .client
        .clone()
        .open(tokio_stream::iter([opening(b"f")]).chain(tokio_stream::pending()))
        .await
        .map(|_| ())
        .expect_err("one more is refused");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    drop(holding.pop());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (ask, asked) = mpsc::channel(2);
    ask.send(opening(b"f")).await.unwrap();
    let mut answers = machine
        .client
        .clone()
        .open(ReceiverStream::new(asked))
        .await
        .expect("one let go, another held")
        .into_inner();
    answers.message().await.unwrap().expect("its entry");
    drop(holding);

    tokio::time::sleep(super::IDLE + Duration::from_millis(300)).await;
    assert!(!held(&at), "let go after asking nothing for so long");
    let _ = ask.send(piece(0, 4)).await;
    let after = answers.message().await;
    assert!(
        !matches!(after, Ok(Some(_))),
        "a piece asked of a file let go fails: {after:?}"
    );
}

/// A directory being listed is held as an opened file is: counted with
/// them, so that one more listing, or one more Open, is refused
/// RESOURCE_EXHAUSTED past the most; and a listing no one takes from for so
/// long is let go, its directory closed, and fails: never ends as if whole.
#[tokio::test]
async fn a_listing_is_held_as_an_opened_file_is_and_let_go_when_no_one_takes_from_it() {
    const NAMES: usize = 5000;
    let machine = Machine::start().await;
    let at = machine.at("/home/me/many");
    fs::create_dir(&at).unwrap();
    // Names long enough that each entry's frame is one h2 takes as no
    // overhead (256 bytes or more): the listings below are held unread, and
    // small frames held so would have h2 end the whole connection.
    for n in 0..NAMES {
        fs::write(at.join(format!("{n:0>200}")), b"").unwrap();
    }
    fs::write(machine.at("/home/me/f"), b"contents").unwrap();
    let listing = || ListRequest {
        path: b"many".to_vec(),
        user: machine.user.clone(),
    };
    let mut listings = Vec::new();
    for _ in 0..super::MOST_HELD {
        let mut answers = machine
            .client
            .clone()
            .list(listing())
            .await
            .unwrap()
            .into_inner();
        answers.next().await.unwrap().unwrap();
        listings.push(answers);
    }
    let refused = machine
        .client
        .clone()
        .list(listing())
        .await
        .map(|_| ())
        .expect_err("one listing more is refused");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    let refused = machine
        .client
        .clone()
        .open(tokio_stream::iter([opening(b"f")]).chain(tokio_stream::pending()))
        .await
        .map(|_| ())
        .expect_err("and so is an Open");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    drop(listings.pop());
    tokio::time::sleep(Duration::from_millis(100)).await;
    machine
        .client
        .clone()
        .list(listing())
        .await
        .expect("one let go, another listed");

    tokio::time::sleep(super::IDLE + Duration::from_millis(300)).await;
    assert!(
        let_go_soon(&at).await,
        "its directory closed after no one took from it for so long"
    );
    let mut answers = listings.pop().unwrap();
    let mut taken = 1;
    let ended = loop {
        match answers.next().await {
            Some(Ok(_)) => taken += 1,
            Some(Err(status)) => break Some(status),
            None => break None,
        }
    };
    let failed = ended.expect("a listing let go fails, never ends as if whole");
    assert_eq!(failed.code(), Code::Aborted, "{failed:?}");
    assert!(taken < NAMES, "{taken}");
}

fn browsing(path: &[u8], user: Option<String>) -> BrowseRequest {
    BrowseRequest {
        request: Some(proto::browse_request::Request::Start(BrowseStart {
            path: path.to_vec(),
            user,
        })),
    }
}

fn page_of(most: u32) -> BrowseRequest {
    BrowseRequest {
        request: Some(proto::browse_request::Request::Page(PageAsk { most })),
    }
}

/// The entries of the page `answers` gives next; None when it says no page.
async fn next_page(
    answers: &mut tonic::Streaming<proto::Browsed>,
) -> Result<Option<Vec<Entry>>, tonic::Status> {
    match answers.message().await? {
        Some(proto::Browsed {
            browsed: Some(proto::browsed::Browsed::Page(page)),
        }) => Ok(Some(page.entries)),
        Some(other) => panic!("not a page: {other:?}"),
        None => Ok(None),
    }
}

/// A directory browsed gives its entry, then a page of at most what is asked
/// (and at most a hundred) each time one is asked, every name once, and an
/// empty page once all are given; nothing comes that was not asked.
#[tokio::test]
async fn a_directory_browsed_gives_a_page_each_time_one_is_asked() {
    const NAMES: usize = 250;
    let machine = Machine::start().await;
    let at = machine.at("/home/me/many");
    fs::create_dir(&at).unwrap();
    for n in 0..NAMES {
        fs::write(at.join(format!("f{n}")), b"").unwrap();
    }
    let (ask, asked) = mpsc::channel(2);
    ask.send(browsing(b"many", machine.user.clone()))
        .await
        .unwrap();
    let mut answers = machine
        .client
        .clone()
        .browse(ReceiverStream::new(asked))
        .await
        .unwrap()
        .into_inner();
    let first = answers.message().await.unwrap().unwrap();
    assert!(
        matches!(&first.browsed, Some(proto::browsed::Browsed::Directory(entry)) if entry.name == b"many"),
        "{first:?}"
    );
    let mut names = std::collections::BTreeSet::new();
    let mut sizes = Vec::new();
    loop {
        ask.send(page_of(1000)).await.unwrap();
        let page = next_page(&mut answers).await.unwrap().expect("a page");
        if page.is_empty() {
            break;
        }
        sizes.push(page.len());
        for entry in page {
            assert!(names.insert(entry.name), "told twice");
        }
    }
    assert_eq!(names.len(), NAMES);
    assert_eq!(sizes, [100, 100, 50], "at most a hundred a page");
    ask.send(page_of(3)).await.unwrap();
    assert_eq!(
        next_page(&mut answers).await.unwrap(),
        Some(Vec::new()),
        "and empty after"
    );
    drop(ask);
    assert_eq!(next_page(&mut answers).await.unwrap(), None);
}

/// A directory browsed is held as an opened file is: counted with them, so
/// that one more browse, or one more Open, is refused RESOURCE_EXHAUSTED
/// past the most; one whose caller asks nothing for so long is let go, and
/// a page asked after fails, never reads as its end.
#[tokio::test]
async fn a_directory_browsed_is_held_as_an_opened_file_is_and_let_go_when_idle() {
    let machine = Machine::start().await;
    let at = machine.at("/home/me/many");
    fs::create_dir(&at).unwrap();
    fs::write(at.join("a"), b"").unwrap();
    fs::write(machine.at("/home/me/f"), b"contents").unwrap();
    let open_one = || async {
        let (ask, asked) = mpsc::channel(2);
        ask.send(browsing(b"many", machine.user.clone()))
            .await
            .unwrap();
        let answers = machine
            .client
            .clone()
            .browse(ReceiverStream::new(asked))
            .await;
        (ask, answers)
    };
    let mut browses = Vec::new();
    for _ in 0..super::MOST_HELD {
        let (ask, answers) = open_one().await;
        let mut answers = answers.unwrap().into_inner();
        answers.message().await.unwrap().expect("its entry");
        browses.push((ask, answers));
    }
    let (_, refused) = open_one().await;
    let refused = refused.map(|_| ()).expect_err("one browse more is refused");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    let refused = machine
        .client
        .clone()
        .open(tokio_stream::iter([opening(b"f")]).chain(tokio_stream::pending()))
        .await
        .map(|_| ())
        .expect_err("and so is an Open");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    drop(browses.pop());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (_still, again) = open_one().await;
    again.expect("one let go, another browsed");

    tokio::time::sleep(super::IDLE + Duration::from_millis(300)).await;
    assert!(
        let_go_soon(&at).await,
        "its directory closed after nothing was asked for so long"
    );
    let (ask, mut answers) = browses.pop().unwrap();
    let _ = ask.send(page_of(10)).await;
    let after = next_page(&mut answers).await;
    let failed = after.expect_err("a page asked of a directory let go fails, never as its end");
    assert_eq!(failed.code(), Code::Aborted, "{failed:?}");
}

/// Measurement only: fs write and read through init at 1 MiB and 1 GiB, and
/// a write of 10,000 small pieces, on the file system TMPDIR is on.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn measure_fs_through_init() {
    const PIECE: usize = 1 << 20;
    let machine = Machine::start().await;
    let median = |mut took: Vec<f64>| {
        took.sort_by(f64::total_cmp);
        (took[took.len() / 2], took[0], took[took.len() - 1])
    };
    let write = |path: &'static str, size: usize, piece: usize| {
        let mut client = machine.client.clone();
        async move {
            let mut asked = vec![proto::WriteRequest {
                path: path.as_bytes().to_vec(),
                size: Some(size as u64),
                ..Default::default()
            }];
            let mut left = size;
            while left > 0 {
                let now = left.min(piece);
                asked.push(proto::WriteRequest {
                    bytes: Some(Chunk {
                        bytes: vec![7; now],
                    }),
                    ..Default::default()
                });
                left -= now;
            }
            let started = std::time::Instant::now();
            client.write(tokio_stream::iter(asked)).await.unwrap();
            started.elapsed().as_secs_f64() * 1000.0
        }
    };
    let read = |path: &'static str, size: usize| {
        let mut client = machine.client.clone();
        async move {
            let started = std::time::Instant::now();
            let mut answers = client
                .read(ReadRequest {
                    path: path.as_bytes().to_vec(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            let mut got = 0usize;
            while let Some(said) = answers.message().await.unwrap() {
                if let Some(read::Read::Chunk(chunk)) = said.read {
                    got += chunk.bytes.len();
                }
            }
            assert_eq!(got, size);
            started.elapsed().as_secs_f64() * 1000.0
        }
    };
    for (what, size, rounds) in [("1 MiB", 1usize << 20, 21), ("1 GiB", 1usize << 30, 3)] {
        let (mut wrote, mut read_back) = (Vec::new(), Vec::new());
        for _ in 0..rounds {
            wrote.push(write("/home/me/big", size, PIECE).await);
            read_back.push(read("/home/me/big", size).await);
        }
        println!(
            "MEASURED fs write {what}: median {:.1} ms (range {:.1}..{:.1})",
            median(wrote.clone()).0,
            median(wrote.clone()).1,
            median(wrote).2
        );
        println!(
            "MEASURED fs read {what}: median {:.1} ms (range {:.1}..{:.1})",
            median(read_back.clone()).0,
            median(read_back.clone()).1,
            median(read_back).2
        );
    }
    let mut small = Vec::new();
    for _ in 0..7 {
        small.push(write("/home/me/small", 10_000 * 100, 100).await);
    }
    println!(
        "MEASURED a write of 10,000 pieces of 100 bytes: median {:.1} ms (range {:.1}..{:.1})",
        median(small.clone()).0,
        median(small.clone()).1,
        median(small).2
    );
}

/// A browse as a user the machine lacks is refused at once, as a List is:
/// its work never runs, and its refusal is said.
#[tokio::test]
async fn a_directory_browsed_as_a_user_the_machine_lacks_is_refused() {
    let machine = Machine::start().await;
    fs::create_dir(machine.at("/home/me/many")).unwrap();
    let lacked = Some("no-such-user".to_owned());
    let mut answers = machine
        .client
        .clone()
        .list(ListRequest {
            path: b"many".to_vec(),
            user: lacked.clone(),
        })
        .await
        .map(tonic::Response::into_inner);
    let listed = match &mut answers {
        Ok(answers) => answers.next().await.expect("an answer").map(|_| ()),
        Err(status) => Err(status.clone()),
    }
    .expect_err("a List is refused");
    let (ask, asked) = mpsc::channel(2);
    ask.send(browsing(b"many", lacked)).await.unwrap();
    let browsed = tokio::time::timeout(
        Duration::from_secs(5),
        machine.client.clone().browse(ReceiverStream::new(asked)),
    )
    .await
    .expect("a browse is answered")
    .map(|_| ())
    .expect_err("and so is a browse");
    assert_eq!(browsed.code(), listed.code(), "{browsed:?} {listed:?}");
    assert_eq!(
        browsed.message(),
        "the machine has no such user",
        "{browsed:?}"
    );
}

/// A page asked of none is a whole page, never an empty one that reads as
/// the end.
#[tokio::test]
async fn a_page_asked_of_none_is_a_whole_page() {
    let machine = Machine::start().await;
    let at = machine.at("/home/me/some");
    fs::create_dir(&at).unwrap();
    for n in 0..3 {
        fs::write(at.join(format!("f{n}")), b"").unwrap();
    }
    let (ask, asked) = mpsc::channel(2);
    ask.send(browsing(b"some", machine.user.clone()))
        .await
        .unwrap();
    let mut answers = machine
        .client
        .clone()
        .browse(ReceiverStream::new(asked))
        .await
        .unwrap()
        .into_inner();
    answers.message().await.unwrap().unwrap();
    ask.send(page_of(0)).await.unwrap();
    assert_eq!(
        next_page(&mut answers)
            .await
            .unwrap()
            .map(|page| page.len()),
        Some(3)
    );
}

/// A directory browsed is said to be a directory, as its stat says.
#[tokio::test]
async fn a_directory_browsed_is_said_to_be_a_directory() {
    let machine = Machine::start().await;
    fs::create_dir(machine.at("/home/me/d")).unwrap();
    let (ask, asked) = mpsc::channel(2);
    ask.send(browsing(b"d", machine.user.clone()))
        .await
        .unwrap();
    let mut answers = machine
        .client
        .clone()
        .browse(ReceiverStream::new(asked))
        .await
        .unwrap()
        .into_inner();
    let first = answers.message().await.unwrap().unwrap();
    let Some(proto::browsed::Browsed::Directory(entry)) = first.browsed else {
        panic!("not its entry: {first:?}");
    };
    assert_eq!(entry.r#type(), EntryType::Directory, "{entry:?}");
    assert_eq!(entry.target(), EntryType::Directory, "{entry:?}");
    assert_eq!(entry, machine.stat(b"d").await.unwrap(), "as Stat says");
}

/// A browse whose caller asks for pages and reads none of them is let go
/// once nothing has been taken for so long, as a List is: its directory is
/// closed while its caller still holds the call.
#[tokio::test]
async fn a_browse_whose_caller_reads_nothing_is_let_go() {
    let machine = Machine::start().await;
    let at = machine.at("/home/me/many");
    fs::create_dir(&at).unwrap();
    for n in 0..12_000 {
        fs::write(at.join(format!("{n:0>250}")), b"").unwrap();
    }
    let (ask, asked) = mpsc::channel(256);
    ask.send(browsing(b"many", machine.user.clone()))
        .await
        .unwrap();
    for _ in 0..120 {
        ask.send(page_of(100)).await.unwrap();
    }
    let answers = machine
        .client
        .clone()
        .browse(ReceiverStream::new(asked))
        .await
        .unwrap()
        .into_inner();
    tokio::time::sleep(super::IDLE * 4).await;
    assert!(let_go_soon(&at).await, "its directory is let go");
    let mut answers = answers;
    let ended = loop {
        match answers.message().await {
            Ok(Some(_)) => {}
            Ok(None) => break None,
            Err(status) => break Some(status),
        }
    };
    let failed = ended.expect("a browse let go fails, never ends as if whole");
    assert_eq!(failed.code(), Code::Aborted, "{failed:?}");
    drop(ask);
}

/// The directories Mkdir makes are given their mode each, and nothing else
/// is changed: not what another program puts at a new directory's name
/// meanwhile, nor what that points at.
#[tokio::test]
async fn mkdir_changes_the_mode_of_what_it_makes_alone() {
    let machine = Machine::start().await;
    let parent = machine.at("/home/me/p");
    fs::create_dir(&parent).unwrap();
    let other = machine.at("/home/me/other");
    fs::write(&other, b"").unwrap();
    fs::set_permissions(&other, fs::Permissions::from_mode(0o600)).unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let swapping = {
        let (parent, other, stop) = (parent.clone(), other.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut n = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                n += 1;
                if fs::rename(parent.join("a"), parent.join(format!("moved-{n}"))).is_ok() {
                    let _ = symlink(&other, parent.join("a"));
                }
            }
        })
    };
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(5) {
        let _ = machine.mkdir(b"p/a/b", Some(0o711)).await;
        let _ = fs::remove_file(parent.join("a"));
        let _ = fs::remove_dir_all(parent.join("a"));
        if fs::metadata(&other).unwrap().mode() & 0o7777 != 0o600 {
            break;
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    swapping.join().unwrap();
    assert_eq!(
        fs::metadata(&other).unwrap().mode() & 0o7777,
        0o600,
        "what the name was swapped for is untouched"
    );
    let made = machine.mkdir(b"p/all/the/way", Some(0o777)).await.unwrap();
    assert_eq!(made.mode, 0o777, "the mode asked, whatever the umask");
    let special = machine.mkdir(b"p/special", Some(0o2750)).await.unwrap();
    assert_eq!(special.mode, 0o2750, "setgid too, given to what was made");
    assert_eq!(
        fs::metadata(parent.join("all/the/way")).unwrap().mode() & 0o7777,
        0o777
    );
}

/// Nor is another directory put at a new directory's name meanwhile, of the
/// same owner: it keeps its own mode.
#[tokio::test]
async fn mkdir_leaves_a_directory_put_at_its_name_as_it_is() {
    let machine = Machine::start().await;
    let parent = machine.at("/home/me/p");
    let pool = parent.join("pool");
    fs::create_dir_all(&pool).unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let swapping = {
        let (parent, pool, stop) = (parent.clone(), pool.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut n = 0u64;
            let mut ready = Vec::new();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                if ready.is_empty() {
                    for _ in 0..200 {
                        n += 1;
                        let other = pool.join(format!("other-{n}"));
                        fs::create_dir(&other).unwrap();
                        fs::set_permissions(&other, fs::Permissions::from_mode(0o700)).unwrap();
                        fs::write(other.join("other"), b"").unwrap();
                        ready.push(other);
                    }
                }
                n += 1;
                if fs::rename(parent.join("a"), parent.join(format!("moved-{n}"))).is_ok() {
                    let other = ready.pop().unwrap();
                    let _ = fs::rename(&other, parent.join("a"));
                }
            }
        })
    };
    let mut changed = Vec::new();
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(8) && changed.is_empty() {
        let _ = machine.mkdir(b"p/a/b", Some(0o711)).await;
        for entry in fs::read_dir(&parent).unwrap().flatten() {
            let path = entry.path();
            if path == pool {
                continue;
            }
            if path.join("other").exists() {
                let mode = fs::metadata(&path).map_or(0o700, |seen| seen.mode() & 0o7777);
                if mode != 0o700 {
                    changed.push(format!("{}: {mode:o}", path.display()));
                }
            }
            let _ = fs::remove_dir_all(&path);
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    swapping.join().unwrap();
    assert!(
        changed.is_empty(),
        "the other directories keep 0700: {changed:?}"
    );
}

/// A directory browsed by a symlink's path is said as Stat says that path:
/// the link's own mode, owner and times, the directory's size and type.
#[tokio::test]
async fn a_directory_browsed_by_a_symlink_is_said_as_stat_says_it() {
    let machine = Machine::start().await;
    let directory = machine.at("/home/me/d");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let long_ago = std::fs::FileTimes::new()
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_000_000_000));
    fs::File::open(&directory)
        .unwrap()
        .set_times(long_ago)
        .unwrap();
    symlink("d", machine.at("/home/me/l")).unwrap();
    let (ask, asked) = mpsc::channel(2);
    ask.send(browsing(b"l", machine.user.clone()))
        .await
        .unwrap();
    let mut answers = machine
        .client
        .clone()
        .browse(ReceiverStream::new(asked))
        .await
        .unwrap()
        .into_inner();
    let first = answers.message().await.unwrap().unwrap();
    let Some(proto::browsed::Browsed::Directory(entry)) = first.browsed else {
        panic!("not its entry: {first:?}");
    };
    let stat = machine.stat(b"l").await.unwrap();
    assert_eq!(stat.r#type(), EntryType::Symlink, "{stat:?}");
    assert_eq!(stat.target(), EntryType::Directory, "{stat:?}");
    assert_eq!(entry, stat, "as Stat says");
}

/// A write that asks for a new file puts it only where nothing is: a path
/// that holds something is refused as Exists and keeps what it held, and a
/// path that holds nothing gets the file.
#[tokio::test]
async fn a_new_file_is_written_only_where_nothing_is() {
    let machine = Machine::start().await;
    fs::write(machine.at("held"), b"first").unwrap();
    let status = refused(
        machine.write_new(b"/held", b"second").await,
        Code::FailedPrecondition,
    );
    assert_eq!(path_of::<proto::Exists>(&status, "Exists"), b"/held");
    assert_eq!(fs::read(machine.at("held")).unwrap(), b"first");
    machine.write_new(b"/fresh", b"only").await.unwrap();
    assert_eq!(fs::read(machine.at("fresh")).unwrap(), b"only");
    let left: Vec<_> = fs::read_dir(machine.at(""))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().starts_with('.'))
        .collect();
    assert_eq!(
        left,
        Vec::<std::ffi::OsString>::new(),
        "no temporary file is left"
    );
}

/// A write that asks for a new file looks at the path's own name, never
/// through a link: a link there, dangling or not, is something at the path,
/// and nothing is written to where it points.
#[tokio::test]
async fn a_new_file_is_not_written_through_a_link() {
    let machine = Machine::start().await;
    symlink("/elsewhere", machine.at("dangling")).unwrap();
    fs::write(machine.at("target"), b"kept").unwrap();
    symlink("/target", machine.at("pointing")).unwrap();
    for (link, path) in [
        ("dangling", b"/dangling".as_slice()),
        ("pointing", b"/pointing".as_slice()),
    ] {
        let status = refused(
            machine.write_new(path, b"through").await,
            Code::FailedPrecondition,
        );
        assert_eq!(path_of::<proto::Exists>(&status, "Exists"), path);
        assert!(
            machine
                .at(link)
                .symlink_metadata()
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }
    assert!(
        machine.at("elsewhere").symlink_metadata().is_err(),
        "nothing made through the link"
    );
    assert_eq!(fs::read(machine.at("target")).unwrap(), b"kept");
}

/// A new file is put only where nothing is at the rename itself: what is put
/// at the path after the write began, while its bytes still arrive, refuses
/// it, and stays as it is.
#[tokio::test]
async fn a_new_file_is_refused_where_something_came_while_it_was_written() {
    let machine = Machine::start().await;
    let (send, sent) = tokio::sync::mpsc::channel(4);
    send.send(WriteRequest {
        path: b"/raced".to_vec(),
        size: Some(5),
        user: machine.user.clone(),
        new: Some(true),
        ..WriteRequest::default()
    })
    .await
    .unwrap();
    let mut client = machine.client.clone();
    let writing = tokio::spawn(async move {
        client
            .write(tokio_stream::wrappers::ReceiverStream::new(sent))
            .await
            .map(tonic::Response::into_inner)
    });
    // Past the early look once init has made its temporary file beside it.
    let started = std::time::Instant::now();
    while !fs::read_dir(machine.at("")).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with('.')
    }) {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "init never began the write"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    fs::write(machine.at("raced"), b"first").unwrap();
    send.send(WriteRequest {
        bytes: Some(Chunk {
            bytes: b"after".to_vec(),
        }),
        ..WriteRequest::default()
    })
    .await
    .unwrap();
    drop(send);
    let status = refused(writing.await.unwrap(), Code::FailedPrecondition);
    assert_eq!(path_of::<proto::Exists>(&status, "Exists"), b"/raced");
    assert_eq!(fs::read(machine.at("raced")).unwrap(), b"first");
    let left: Vec<_> = fs::read_dir(machine.at(""))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().starts_with('.'))
        .collect();
    assert_eq!(
        left,
        Vec::<std::ffi::OsString>::new(),
        "no temporary file is left"
    );
}

/// Remove answers each of the files API's own cases as the API says, and so
/// does what stands in for init where the gateway is tried: both are held
/// to the same cases (virtax_init_proto::remove_cases).
#[tokio::test]
async fn remove_answers_each_case_of_the_files_api() {
    use virtax_init_proto::remove_cases::{Answer, CASES, lay};
    let machine = Machine::start().await;
    for (n, case) in CASES.iter().enumerate() {
        let name = format!("case-{n}");
        lay(case.laid, &machine.at(&name));
        let path = format!("/{name}");
        let answer = machine.remove(path.as_bytes(), Some(case.recursive)).await;
        match case.answer {
            Answer::Removed => {
                answer.unwrap_or_else(|status| panic!("{case:?}: {status:?}"));
                assert!(machine.at(&name).symlink_metadata().is_err(), "{case:?}");
            }
            Answer::NotEmpty => {
                let status = refused(answer, Code::FailedPrecondition);
                assert_eq!(
                    path_of::<proto::NotEmpty>(&status, "NotEmpty"),
                    path.as_bytes(),
                    "{case:?}"
                );
                assert!(machine.at(&name).exists(), "{case:?}");
            }
            Answer::NotFound => {
                refused(answer, Code::NotFound);
            }
        }
    }
}

/// An rmdir refused as EEXIST, as POSIX lets a file system answer for a
/// directory that is not empty, is NotEmpty, as ENOTEMPTY is; other
/// refusals are as they are.
#[test]
fn a_directory_not_removed_as_eexist_is_not_empty() {
    use super::failure::Kind;
    use nix::errno::Errno;
    assert!(matches!(
        super::ops::not_removed(Errno::EEXIST),
        Kind::NotEmpty
    ));
    assert!(matches!(
        super::ops::not_removed(Errno::ENOTEMPTY),
        Kind::NotEmpty
    ));
    assert!(matches!(
        super::ops::not_removed(Errno::EACCES),
        Kind::Denied
    ));
}

/// A file being read and a file being written are held as an opened file
/// is: counted with them, so that one more read, write, listing or Open is
/// refused RESOURCE_EXHAUSTED past the most; and one whose caller takes or
/// sends nothing for so long is let go: the read fails, the write fails and
/// is written nowhere, and the file is closed.
#[tokio::test]
async fn reads_and_writes_are_counted_as_opened_files_are_and_let_go_when_idle() {
    let machine = Machine::start().await;
    let big = machine.at("/home/me/big");
    fs::File::create(&big).unwrap().set_len(64 << 20).unwrap();
    let read = || ReadRequest {
        path: b"big".to_vec(),
        offset: None,
        length: None,
        user: machine.user.clone(),
    };
    let mut reads = Vec::new();
    for _ in 0..super::MOST_HELD / 2 {
        let mut answers = machine
            .client
            .clone()
            .read(read())
            .await
            .unwrap()
            .into_inner();
        answers.next().await.unwrap().unwrap();
        reads.push(answers);
    }
    let mut writes = Vec::new();
    for n in 0..super::MOST_HELD - super::MOST_HELD / 2 {
        let first = WriteRequest {
            path: format!("written-{n}").into_bytes(),
            size: Some(5),
            user: machine.user.clone(),
            ..WriteRequest::default()
        };
        let mut client = machine.client.clone();
        writes.push(tokio::spawn(async move {
            client
                .write(tokio_stream::iter([first]).chain(tokio_stream::pending()))
                .await
        }));
    }
    // Every write is counted once init has made its temporary file.
    let started = std::time::Instant::now();
    let temporaries = || {
        fs::read_dir(machine.at("/home/me"))
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".virtax-write-")
            })
            .count()
    };
    while temporaries() < writes.len() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "init never began the writes"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let refused = machine
        .client
        .clone()
        .read(read())
        .await
        .map(|_| ())
        .expect_err("one read more is refused");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    let refused = machine
        .client
        .clone()
        .open(tokio_stream::iter([opening(b"big")]).chain(tokio_stream::pending()))
        .await
        .map(|_| ())
        .expect_err("and so is an Open");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    let refused = machine
        .write(b"/home/me/one-more", b"x")
        .await
        .expect_err("and so is one more write");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    drop(reads.pop());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let another = machine
        .client
        .clone()
        .read(read())
        .await
        .expect("one let go, another read")
        .into_inner();
    // Its bytes are not asked: the reads held unread above hold the
    // connection's window, which h2 shares between them.
    reads.push(another);

    tokio::time::sleep(super::IDLE + Duration::from_millis(300)).await;
    for write in writes {
        let failed = write.await.unwrap().expect_err("a write let go fails");
        assert_eq!(failed.code(), Code::Aborted, "{failed:?}");
    }
    assert!(let_go_soon(&big).await, "the file read is closed");
    for mut answers in reads {
        let ended = loop {
            match answers.next().await {
                Some(Ok(_)) => {}
                Some(Err(status)) => break Some(status),
                None => break None,
            }
        };
        let failed = ended.expect("a read let go fails, never ends as if whole");
        assert_eq!(failed.code(), Code::Aborted, "{failed:?}");
    }
    let left: Vec<_> = fs::read_dir(machine.at("/home/me"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name != "big")
        .collect();
    assert_eq!(left, Vec::<std::ffi::OsString>::new(), "nothing is written");
}

/// A write whose bytes keep arriving is never idle, however long it takes.
#[tokio::test]
async fn a_slow_write_is_not_idle_while_its_bytes_arrive() {
    let machine = Machine::start().await;
    let (send, sent) = mpsc::channel(4);
    send.send(WriteRequest {
        path: b"slow".to_vec(),
        size: Some(4),
        user: machine.user.clone(),
        ..WriteRequest::default()
    })
    .await
    .unwrap();
    let mut client = machine.client.clone();
    let writing = tokio::spawn(async move { client.write(ReceiverStream::new(sent)).await });
    for byte in *b"slow" {
        tokio::time::sleep(super::IDLE / 2).await;
        send.send(WriteRequest {
            bytes: Some(Chunk { bytes: vec![byte] }),
            ..WriteRequest::default()
        })
        .await
        .unwrap();
    }
    drop(send);
    writing.await.unwrap().expect("written");
    assert_eq!(fs::read(machine.at("/home/me/slow")).unwrap(), b"slow");
}

/// A write replaces a file whole and keeps its owner: a user who cannot give
/// a new file that owner is refused before anything is sent, not after.
#[tokio::test]
async fn a_write_that_cannot_keep_the_file_s_owner_is_refused_before_its_bytes() {
    if !nix::unistd::geteuid().is_root() {
        return;
    }
    let machine = Machine::as_user(User {
        name: "nobody".to_owned(),
        uid: 65534,
        gid: 65534,
        groups: vec![65534],
        home: HOME.to_vec(),
    })
    .await;
    fs::create_dir(machine.at("shared")).unwrap();
    fs::set_permissions(machine.at("shared"), fs::Permissions::from_mode(0o777)).unwrap();
    fs::write(machine.at("shared/theirs"), b"theirs").unwrap();
    std::os::unix::fs::chown(machine.at("shared/theirs"), Some(65533), Some(65534)).unwrap();
    fs::set_permissions(
        machine.at("shared/theirs"),
        fs::Permissions::from_mode(0o664),
    )
    .unwrap();
    let (send, receive) = mpsc::channel(4);
    send.send(WriteRequest {
        path: b"/shared/theirs".to_vec(),
        ..WriteRequest::default()
    })
    .await
    .unwrap();
    let answered = tokio::time::timeout(
        Duration::from_secs(10),
        machine.client.clone().write(ReceiverStream::new(receive)),
    )
    .await
    .expect("the write is answered while its bytes have not ended");
    let refused = answered.unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied, "{refused:?}");
    drop(send);
    assert_eq!(fs::read(machine.at("shared/theirs")).unwrap(), b"theirs");
    let left: Vec<_> = fs::read_dir(machine.at("shared")).unwrap().collect();
    assert_eq!(left.len(), 1, "nothing staged is left beside it");
}

/// A writer who may give any owner (root) gives the old file's owner to the
/// new one only once all its bytes have come: while they arrive, the staged
/// file is the writer's, so the old owner cannot open or link the part that
/// has come.
#[tokio::test]
async fn a_write_by_root_gives_the_staged_file_its_owner_only_after_its_bytes() {
    if !nix::unistd::geteuid().is_root() {
        return;
    }
    let machine = Machine::start().await;
    fs::write(machine.at("theirs"), b"theirs").unwrap();
    std::os::unix::fs::chown(machine.at("theirs"), Some(65533), Some(65533)).unwrap();
    let (send, receive) = mpsc::channel(4);
    send.send(WriteRequest {
        path: b"/theirs".to_vec(),
        ..WriteRequest::default()
    })
    .await
    .unwrap();
    send.send(WriteRequest {
        bytes: Some(Chunk {
            bytes: b"half".to_vec(),
        }),
        ..WriteRequest::default()
    })
    .await
    .unwrap();
    let mut client = machine.client.clone();
    let writing = tokio::spawn(async move { client.write(ReceiverStream::new(receive)).await });
    let staged = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let found = fs::read_dir(&machine.root)
                .unwrap()
                .filter_map(Result::ok)
                .map(|entry| entry.path())
                .find(|path| {
                    path.file_name()
                        .is_some_and(|name| name != "theirs" && name != "home")
                });
            if let Some(found) = found
                && fs::metadata(&found).is_ok_and(|seen| seen.len() == 4)
            {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the staged file holds what has come");
    assert_ne!(
        fs::metadata(&staged).unwrap().uid(),
        65533,
        "the old owner's while its bytes arrive"
    );
    send.send(WriteRequest {
        bytes: Some(Chunk {
            bytes: b" and the rest".to_vec(),
        }),
        ..WriteRequest::default()
    })
    .await
    .unwrap();
    drop(send);
    let written = writing.await.unwrap().unwrap().into_inner();
    assert_eq!((written.uid, written.gid), (65533, 65533));
    assert_eq!(
        fs::read(machine.at("theirs")).unwrap(),
        b"half and the rest"
    );
}
