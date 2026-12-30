#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use fake::{Fake, failure};
use prost::Message;
use tokio_stream::StreamExt;
use tonic::{Code, Status};
use virtax::{
    Bytes, Class, Conflict, Entry, EntryType, Error, Exhausted, Forbidden, Invalid, Missing, Read,
    Unavailable,
};
use virtax_client::api::fs as api;
use virtax_client::api::fs::write_request::Request as Write;

fn entry(path: &[u8]) -> api::Entry {
    api::Entry {
        name: path.rsplit(|byte| *byte == b'/').next().unwrap().to_vec(),
        path: path.to_vec(),
        r#type: api::EntryType::Symlink.into(),
        target: Some(api::EntryType::File.into()),
        size: 5,
        mode: 0o644,
        modified: Some(prost_types::Timestamp {
            seconds: 1_796_000_592,
            nanos: 0,
        }),
        uid: 1000,
        gid: 100,
        symlink: Some(b"real\xff".to_vec()),
    }
}

#[tokio::test]
async fn each_file_operation_sends_what_it_was_given_as_the_user_named() {
    let (fake, client) = Fake::start().await;
    let fs = client.machine("mch_1").fs().user("deploy:staff");
    let _read = fs
        .read("/etc/hosts", Some(Bytes::new(10)), Some(Bytes::kib(1)))
        .await
        .unwrap();
    fs.write(
        b"/tmp/\xffname".to_vec(),
        tokio_stream::iter([b"hel".to_vec(), b"lo".to_vec()]),
        Some(0o600),
        Some(Bytes::new(5)),
    )
    .await
    .unwrap();
    fs.stat("a").await.unwrap();
    let _listed = fs.list("/srv").await.unwrap();
    fs.mkdir("/srv/data", Some(0o700)).await.unwrap();
    fs.remove("/srv/old", true).await.unwrap();
    fs.rename("/srv/a", "/srv/b", false).await.unwrap();
    fs.realpath("../x").await.unwrap();
    assert_eq!(
        fake.methods(),
        [
            "Fs.Read",
            "Fs.Write",
            "Fs.Write",
            "Fs.Write",
            "Fs.Stat",
            "Fs.List",
            "Fs.Mkdir",
            "Fs.Remove",
            "Fs.Rename",
            "Fs.Realpath"
        ],
        "a write is one call: its start, then each chunk"
    );
    let user = Some("deploy:staff".to_owned());
    let [read] = fake
        .asked::<api::ReadRequest>("Fs.Read")
        .try_into()
        .unwrap();
    assert_eq!(
        read,
        api::ReadRequest {
            machine: "mch_1".into(),
            path: b"/etc/hosts".to_vec(),
            offset: Some(10),
            length: Some(1024),
            user: user.clone(),
        }
    );
    let [start, first, second] = fake
        .asked::<api::WriteRequest>("Fs.Write")
        .try_into()
        .unwrap();
    assert_eq!(
        start.request,
        Some(Write::Start(api::WriteStart {
            machine: "mch_1".into(),
            path: b"/tmp/\xffname".to_vec(),
            mode: Some(0o600),
            size: Some(5),
            user: user.clone(),
        }))
    );
    assert_eq!(
        (first.request, second.request),
        (
            Some(Write::Chunk(api::Chunk {
                bytes: b"hel".to_vec()
            })),
            Some(Write::Chunk(api::Chunk {
                bytes: b"lo".to_vec()
            }))
        )
    );
    let [stat] = fake
        .asked::<api::StatRequest>("Fs.Stat")
        .try_into()
        .unwrap();
    assert_eq!((stat.path.as_slice(), stat.user), (&b"a"[..], user.clone()));
    let [mkdir] = fake
        .asked::<api::MkdirRequest>("Fs.Mkdir")
        .try_into()
        .unwrap();
    assert_eq!(mkdir.mode, Some(0o700));
    let [remove] = fake
        .asked::<api::RemoveRequest>("Fs.Remove")
        .try_into()
        .unwrap();
    assert_eq!(remove.recursive, Some(true));
    let [rename] = fake
        .asked::<api::RenameRequest>("Fs.Rename")
        .try_into()
        .unwrap();
    assert_eq!(
        (rename.from, rename.to, rename.overwrite),
        (b"/srv/a".to_vec(), b"/srv/b".to_vec(), Some(false))
    );
    let [realpath] = fake
        .asked::<api::RealpathRequest>("Fs.Realpath")
        .try_into()
        .unwrap();
    assert_eq!(realpath.user, user);

    client.machine("mch_1").fs().stat("b").await.unwrap();
    let [_, bare] = fake
        .asked::<api::StatRequest>("Fs.Stat")
        .try_into()
        .unwrap();
    assert_eq!(
        bare.user, None,
        "the machine's own user unless one is named"
    );
}

#[tokio::test]
async fn a_number_the_field_cannot_hold_is_refused_before_anything_is_sent() {
    let (fake, client) = Fake::start().await;
    let fs = client.machine("mch_1").fs();
    let past = Bytes::tib(1 << 24);
    for error in [
        fs.read("a", Some(past), None).await.err().unwrap(),
        fs.read("a", None, Some(past)).await.err().unwrap(),
        fs.write("a", tokio_stream::empty(), None, Some(past))
            .await
            .unwrap_err(),
    ] {
        assert!(
            matches!(error, Error::Invalid(Invalid::NotAsGiven { .. })),
            "{error:?}"
        );
    }
    assert!(fake.methods().is_empty(), "{:?}", fake.methods());
}

#[tokio::test]
async fn a_read_gives_the_entry_then_the_bytes_then_how_many_were_sent() {
    let (fake, client) = Fake::start().await;
    fake.stream(
        "Fs.Read",
        &[
            api::Read {
                read: Some(api::read::Read::Entry(entry(b"/etc/hosts"))),
            },
            api::Read {
                read: Some(api::read::Read::Bytes(b"hel".to_vec())),
            },
            api::Read {
                read: Some(api::read::Read::Bytes(b"lo".to_vec())),
            },
            api::Read {
                read: Some(api::read::Read::End(api::End { sent: 5 })),
            },
        ],
    );
    let read: Vec<Read> = client
        .machine("mch_1")
        .fs()
        .read("/etc/hosts", None, None)
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    let [
        Read::Entry(first),
        Read::Chunk(a),
        Read::Chunk(b),
        Read::End { sent },
    ] = read.as_slice()
    else {
        panic!("{read:?}")
    };
    assert_eq!(first.path, b"/etc/hosts");
    assert_eq!(first.name, b"hosts");
    assert_eq!(
        (first.r#type, first.target),
        (EntryType::Symlink, Some(EntryType::File))
    );
    assert_eq!(
        (first.size, first.mode, first.uid, first.gid),
        (Bytes::new(5), 0o644, 1000, 100)
    );
    assert!(first.modified.is_some());
    assert_eq!(first.symlink.as_deref(), Some(&b"real\xff"[..]));
    assert_eq!([a.as_slice(), b.as_slice()].concat(), b"hello");
    assert_eq!(*sent, Bytes::new(5));
}

#[tokio::test]
async fn a_list_gives_each_entry_and_a_failure_on_the_way_comes_typed_in_the_stream() {
    let (fake, client) = Fake::start().await;
    let plain = api::Entry {
        target: None,
        symlink: None,
        r#type: api::EntryType::Directory.into(),
        ..entry(b"/srv/d")
    };
    fake.stream("Fs.List", &[entry(b"/srv/l"), plain]);
    fake.end_with("Fs.List", || {
        failure(
            Code::Unavailable,
            "the disk under the file system failed",
            "virtax.control.fs.IoError",
            api::IoError {
                path: b"/srv".to_vec(),
            }
            .encode_to_vec(),
        )
    });
    let listed: Vec<Result<Entry, Error>> = client
        .machine("mch_1")
        .fs()
        .list("/srv")
        .await
        .unwrap()
        .collect()
        .await;
    let [Ok(link), Ok(dir), Err(error)] = listed.as_slice() else {
        panic!("{listed:?}")
    };
    assert_eq!(link.r#type, EntryType::Symlink);
    assert_eq!(
        (dir.r#type, dir.target, dir.symlink.as_ref()),
        (EntryType::Directory, None, None)
    );
    assert!(
        matches!(error, Error::Unavailable(Unavailable::IoError { path }) if path == b"/srv"),
        "{error:?}"
    );
}

#[tokio::test]
async fn single_answers_read_back_whole() {
    let (fake, client) = Fake::start().await;
    let fs = client.machine("mch_1").fs();
    fake.answer("Fs.Stat", &entry(b"/a"));
    fake.answer("Fs.Write", &entry(b"/w"));
    fake.answer("Fs.Mkdir", &entry(b"/m"));
    fake.answer("Fs.Rename", &entry(b"/r"));
    fake.answer(
        "Fs.Remove",
        &api::RemoveAnswer {
            removed: b"/gone\xff".to_vec(),
        },
    );
    fake.answer(
        "Fs.Realpath",
        &api::RealpathAnswer {
            path: b"/home/u/x".to_vec(),
        },
    );
    assert_eq!(fs.stat("/a").await.unwrap().path, b"/a");
    assert_eq!(
        fs.write("/w", tokio_stream::empty(), None, None)
            .await
            .unwrap()
            .path,
        b"/w"
    );
    assert_eq!(fs.mkdir("/m", None).await.unwrap().path, b"/m");
    assert_eq!(fs.rename("/x", "/r", true).await.unwrap().path, b"/r");
    assert_eq!(fs.remove("/gone", false).await.unwrap(), b"/gone\xff");
    assert_eq!(fs.realpath("x").await.unwrap(), b"/home/u/x");
}

type Row = (Status, Class, fn(&Error) -> bool);

fn sent(code: Code, sentence: &str, name: &str, detail: Vec<u8>) -> Status {
    failure(code, sentence, name, detail)
}

#[tokio::test]
async fn every_failure_of_the_files_comes_as_its_class_with_its_fields() {
    let (fake, client) = Fake::start().await;
    let path = || b"/srv/\xffx".to_vec();
    let shown = "/srv/\u{fffd}x";
    let rows: Vec<Row> = vec![
        (
            sent(
                Code::NotFound,
                "nothing is at this path",
                "virtax.control.fs.NotFound",
                api::NotFound { path: path() }.encode_to_vec(),
            ),
            Class::Missing,
            |e| matches!(e, Error::Missing(Missing::NotFound { path }) if path == b"/srv/\xffx"),
        ),
        (
            sent(
                Code::PermissionDenied,
                "the machine's user may not do this here",
                "virtax.control.fs.Denied",
                api::Denied { path: path() }.encode_to_vec(),
            ),
            Class::Forbidden,
            |e| matches!(e, Error::Forbidden(Forbidden::Denied { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "something is at this path already",
                "virtax.control.fs.Exists",
                api::Exists { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::Exists { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "this is a directory",
                "virtax.control.fs.IsDirectory",
                api::IsDirectory { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::IsDirectory { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "a part of the path is not a directory",
                "virtax.control.fs.NotDirectory",
                api::NotDirectory { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::NotDirectory { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "the directory is not empty",
                "virtax.control.fs.NotEmpty",
                api::NotEmpty { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::NotEmpty { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "only a regular file can be read or written this way",
                "virtax.control.fs.NotRegular",
                api::NotRegular { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::NotRegular { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "the path is in use, as a mount point is",
                "virtax.control.fs.Busy",
                api::Busy { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::Busy { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "the two paths are on different file systems",
                "virtax.control.fs.CrossDevice",
                api::CrossDevice { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::CrossDevice { .. })),
        ),
        (
            sent(
                Code::FailedPrecondition,
                "the file system cannot be written",
                "virtax.control.fs.ReadOnly",
                api::ReadOnly { path: path() }.encode_to_vec(),
            ),
            Class::Conflict,
            |e| matches!(e, Error::Conflict(Conflict::ReadOnly { .. })),
        ),
        (
            sent(
                Code::InvalidArgument,
                "symlinks on the path lead in a circle",
                "virtax.control.fs.Loop",
                api::Loop { path: path() }.encode_to_vec(),
            ),
            Class::Invalid,
            |e| matches!(e, Error::Invalid(Invalid::Loop { .. })),
        ),
        (
            sent(
                Code::InvalidArgument,
                "a name on the path is too long",
                "virtax.control.fs.TooLong",
                api::TooLong { path: path() }.encode_to_vec(),
            ),
            Class::Invalid,
            |e| matches!(e, Error::Invalid(Invalid::TooLong { .. })),
        ),
        (
            sent(
                Code::InvalidArgument,
                "this is not a path: it is empty or has a zero byte in it",
                "virtax.control.fs.BadPath",
                api::BadPath {}.encode_to_vec(),
            ),
            Class::Invalid,
            |e| matches!(e, Error::Invalid(Invalid::BadPath)),
        ),
        (
            sent(
                Code::InvalidArgument,
                "fewer or more bytes arrived than the write said it would send",
                "virtax.control.fs.SizeMismatch",
                api::SizeMismatch {
                    said: 5,
                    arrived: 3,
                }
                .encode_to_vec(),
            ),
            Class::Invalid,
            |e| matches!(e, Error::Invalid(Invalid::SizeMismatch { said, arrived }) if (said.get(), arrived.get()) == (5, 3)),
        ),
        (
            sent(
                Code::InvalidArgument,
                "the machine has no such user",
                "virtax.control.fs.NoSuchUser",
                api::NoSuchUser {
                    user: "nobody".into(),
                }
                .encode_to_vec(),
            ),
            Class::Invalid,
            |e| matches!(e, Error::Invalid(Invalid::NoSuchUser { user }) if user == "nobody"),
        ),
        (
            sent(
                Code::InvalidArgument,
                "the machine has no such user",
                "virtax.init.NoSuchUser",
                api::NoSuchUser {
                    user: "nobody".into(),
                }
                .encode_to_vec(),
            ),
            Class::Invalid,
            |e| matches!(e, Error::Invalid(Invalid::NoSuchUser { user }) if user == "nobody"),
        ),
        (
            sent(
                Code::ResourceExhausted,
                "the file system is full",
                "virtax.control.fs.NoSpace",
                api::NoSpace { path: path() }.encode_to_vec(),
            ),
            Class::Exhausted,
            |e| matches!(e, Error::Exhausted(Exhausted::NoSpace { .. })),
        ),
        (
            sent(
                Code::Unavailable,
                "the disk under the file system failed",
                "virtax.control.fs.IoError",
                api::IoError { path: path() }.encode_to_vec(),
            ),
            Class::Unavailable,
            |e| matches!(e, Error::Unavailable(Unavailable::IoError { .. })),
        ),
    ];
    for (status, class, is) in rows {
        let reason = status.message().to_owned();
        fake.fail("Fs.Stat", status);
        let error = client.machine("mch_1").fs().stat("x").await.unwrap_err();
        assert!(is(&error), "{reason}: {error:?}");
        assert_eq!(error.class(), Some(class), "{reason}");
        let display = error.to_string();
        assert!(display.starts_with(&reason), "{display}");
        if display.contains("(path ") {
            assert!(display.contains(shown), "{display}");
        }
    }
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn a_path_in_a_failure_is_base64_in_json_as_bytes_are() {
    let (fake, client) = Fake::start().await;
    fake.fail(
        "Fs.Stat",
        failure(
            Code::NotFound,
            "nothing is at this path",
            "virtax.control.fs.NotFound",
            api::NotFound {
                path: b"/srv/\xffx".to_vec(),
            }
            .encode_to_vec(),
        ),
    );
    let error = client.machine("mch_1").fs().stat("x").await.unwrap_err();
    assert_eq!(
        serde_json::to_value(&error).unwrap(),
        serde_json::json!({ "failure": "missing", "reason": "nothing is at this path", "path": "L3Nydi//eA==" })
    );
}

/// Bytes a caller gives to be written arrive whole and in order however it cut them: a piece larger than one message
/// may be is cut by the SDK.
#[tokio::test]
async fn a_write_given_a_piece_larger_than_a_message_arrives_whole() {
    const MIB: usize = 1 << 20;
    let (fake, client) = Fake::start().await;
    fake.answer("Fs.Write", &entry(b"/data"));
    let whole: Vec<u8> = [vec![b'a'; MIB], vec![b'b'; 5 * MIB], vec![b'c'; MIB]].concat();
    let given = vec![
        whole[..MIB].to_vec(),
        whole[MIB..6 * MIB].to_vec(),
        whole[6 * MIB..].to_vec(),
    ];
    client
        .machine("mch_1")
        .fs()
        .write("/data", tokio_stream::iter(given), None, None)
        .await
        .unwrap();
    let sent: Vec<Vec<u8>> = fake
        .asked::<api::WriteRequest>("Fs.Write")
        .into_iter()
        .filter_map(|request| match request.request {
            Some(Write::Chunk(chunk)) => Some(chunk.bytes),
            _ => None,
        })
        .collect();
    assert!(
        sent.iter()
            .all(|piece| !piece.is_empty() && piece.len() <= MIB)
    );
    assert!(sent.concat() == whole);
}

#[derive(Debug)]
struct Unread;

impl std::fmt::Display for Unread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the input could not be read")
    }
}

impl std::error::Error for Unread {}

/// How the fake saw each write's input end, once it has seen `count` of them.
async fn ends(fake: &Fake, count: usize) -> Vec<&'static str> {
    for _ in 0..200 {
        let seen = fake::lock(&fake.state.writes_ended).clone();
        if seen.len() >= count {
            return seen;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    fake::lock(&fake.state.writes_ended).clone()
}

/// An input that fails is never taken for the file's end: try_write cuts the call and answers the input's own failure,
/// where the same pieces through write, the failure left out as a stream of bytes must, end the call as if whole.
#[tokio::test]
async fn a_write_whose_input_fails_is_cut_never_ended() {
    let (fake, client) = Fake::start().await;
    fake.answer("Fs.Write", &entry(b"/f"));
    let fs = client.machine("mch_1").fs();
    let failing = tokio_stream::iter(vec![Ok(b"one".to_vec()), Ok(b"two".to_vec()), Err(Unread)]);
    match fs.try_write("/f", failing, None, None).await {
        Err(virtax::WriteFailed::Input(Unread)) => {}
        other => panic!("the input's own failure, not {other:?}"),
    }
    assert_eq!(ends(&fake, 1).await, ["cut"]);
    let sent: Vec<Vec<u8>> = fake
        .asked::<api::WriteRequest>("Fs.Write")
        .into_iter()
        .filter_map(|request| match request.request {
            Some(Write::Chunk(chunk)) => Some(chunk.bytes),
            _ => None,
        })
        .collect();
    assert_eq!(sent.concat(), b"onetwo");

    let unfailing = tokio_stream::iter(vec![b"one".to_vec(), b"two".to_vec()]);
    fs.write("/f", unfailing, None, None).await.unwrap();
    assert_eq!(ends(&fake, 2).await, ["cut", "ended"]);
}

#[tokio::test]
async fn a_write_whose_input_does_not_fail_answers_as_write_does() {
    let (fake, client) = Fake::start().await;
    fake.answer("Fs.Write", &entry(b"/f"));
    let whole = tokio_stream::iter(vec![Ok::<_, Unread>(b"one".to_vec())]);
    let written = client
        .machine("mch_1")
        .fs()
        .try_write("/f", whole, None, None)
        .await;
    assert_eq!(written.unwrap().path, b"/f");
    assert_eq!(ends(&fake, 1).await, ["ended"]);
    fake.fail("Fs.Write", Status::resource_exhausted("no space"));
    let refused = client
        .machine("mch_1")
        .fs()
        .try_write(
            "/f",
            tokio_stream::iter(vec![Ok::<_, Unread>(b"x".to_vec())]),
            None,
            None,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(virtax::WriteFailed::Write(Error::Exhausted(_)))
        ),
        "{refused:?}"
    );
}
