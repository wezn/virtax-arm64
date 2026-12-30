use std::io::Read as _;
use std::path::Path;

use virtax_init_proto::init::File;

use super::{RECORD, tell};

fn file(path: &str, bytes: &[u8]) -> File {
    File {
        path: path.into(),
        bytes: bytes.to_vec(),
        mode: Some(0o400),
        user: None,
    }
}

fn at(root: &Path, path: &str) -> std::path::PathBuf {
    root.join(path.trim_start_matches('/'))
}

/// What a machine is told of its files is the whole of them: a file init
/// wrote and is no longer told of is gone at that telling, on tmpfs or on
/// disk alike; one told again holds its new value; one init never wrote is
/// left. The record does it, so it holds from one boot to the next.
#[test]
fn a_file_no_longer_told_is_removed_and_one_told_anew_holds_its_new_value() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(at(root.path(), "/etc")).unwrap();
    std::fs::write(at(root.path(), "/etc/theirs"), b"not init's").unwrap();
    tell(
        root.path(),
        &[
            file("/run/secrets/k1", b"VAL_1"),
            file("/etc/k1_disk", b"VAL_1"),
            file("/etc/kept", b"old"),
        ],
        &[],
    )
    .unwrap();
    // A telling with nothing of this boot's in memory: only the record knows.
    tell(root.path(), &[file("/etc/kept", b"new")], &[]).unwrap();
    for gone in ["/run/secrets/k1", "/etc/k1_disk"] {
        assert!(
            !at(root.path(), gone).exists(),
            "{gone} is no longer told, and still there"
        );
    }
    assert_eq!(std::fs::read(at(root.path(), "/etc/kept")).unwrap(), b"new");
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/theirs")).unwrap(),
        b"not init's"
    );
    let left: Vec<_> = std::fs::read_dir(at(root.path(), "/etc"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    assert_eq!(left, ["kept", "theirs"], "no staged name is left either");
}

/// A file init wrote that a program in the machine replaced, or wrote
/// into, is that program's now: it is left when init is no longer told of
/// it.
#[test]
fn a_file_a_program_replaced_or_wrote_into_is_left() {
    let root = tempfile::tempdir().unwrap();
    tell(
        root.path(),
        &[
            file("/etc/replaced", b"init's"),
            file("/etc/grown", b"init's"),
        ],
        &[],
    )
    .unwrap();
    std::fs::write(at(root.path(), "/etc/replaced.new"), b"a program's").unwrap();
    std::fs::rename(
        at(root.path(), "/etc/replaced.new"),
        at(root.path(), "/etc/replaced"),
    )
    .unwrap();
    let grown = at(root.path(), "/etc/grown");
    let mut permissions = std::fs::metadata(&grown).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o600);
    std::fs::set_permissions(&grown, permissions).unwrap();
    std::fs::write(&grown, b"init's, and more").unwrap();
    tell(root.path(), &[], &[]).unwrap();
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/replaced")).unwrap(),
        b"a program's"
    );
    assert_eq!(std::fs::read(&grown).unwrap(), b"init's, and more");
}

/// With no record (an init from before records were kept handed over), a
/// file told earlier in this boot is removed only while it holds exactly
/// what init was told of it.
#[test]
fn with_no_record_a_file_told_earlier_is_removed_while_it_holds_what_init_wrote() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(at(root.path(), "/etc")).unwrap();
    std::fs::write(at(root.path(), "/etc/same"), b"VAL_1").unwrap();
    std::fs::write(at(root.path(), "/etc/changed"), b"a program's").unwrap();
    tell(
        root.path(),
        &[],
        &[file("/etc/same", b"VAL_1"), file("/etc/changed", b"VAL_1")],
    )
    .unwrap();
    assert!(!at(root.path(), "/etc/same").exists());
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/changed")).unwrap(),
        b"a program's"
    );
}

/// A file to remove whose directory is gone is gone already: nothing is
/// made on the way to it.
#[test]
fn removing_a_file_makes_nothing_on_the_way() {
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/opt/app/secret", b"x")], &[]).unwrap();
    std::fs::remove_dir_all(at(root.path(), "/opt")).unwrap();
    tell(root.path(), &[], &[]).unwrap();
    assert!(!at(root.path(), "/opt").exists());
}

/// The record does not grow with the tellings: a path told again and again
/// is in it twice at most, as the file written now and the one it replaced
/// (still there until the rename, which a telling cut before it needs; the
/// next telling drops it by its status alone).
#[test]
fn a_path_told_again_and_again_is_in_the_record_twice_at_most() {
    use prost::Message as _;
    let root = tempfile::tempdir().unwrap();
    for round in 0..5u8 {
        tell(root.path(), &[file("/etc/k1", &[b'a' + round; 8])], &[]).unwrap();
    }
    let record =
        super::Record::decode(std::fs::read(at(root.path(), RECORD)).unwrap().as_slice()).unwrap();
    let inode = std::os::unix::fs::MetadataExt::ino(
        &std::fs::metadata(at(root.path(), "/etc/k1")).unwrap(),
    );
    assert_eq!(record.wrote.len(), 2, "{:?}", record.wrote);
    assert_eq!(
        record.wrote[0].inode, inode,
        "the file written now comes first"
    );
    assert_ne!(record.wrote[1].inode, inode, "then the one it replaced");
}

/// A path told twice holds the last told of it.
#[test]
fn a_path_told_twice_holds_the_last() {
    let root = tempfile::tempdir().unwrap();
    tell(
        root.path(),
        &[file("/etc/k1", b"first"), file("/etc/./k1", b"last")],
        &[],
    )
    .unwrap();
    assert_eq!(std::fs::read(at(root.path(), "/etc/k1")).unwrap(), b"last");
    assert_eq!(names(&at(root.path(), "/etc")), ["k1"]);
}

/// Init's record is its own: it is never written as a machine's file,
/// however a path spells its way to it, and the record stays as it was.
#[test]
fn the_record_is_not_a_machines_file_by_any_spelling() {
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/etc/k1", b"VAL_1")], &[]).unwrap();
    let record = std::fs::read(at(root.path(), RECORD)).unwrap();
    for spelled in [
        "/var/lib//virtax/written",
        "/var/lib/./virtax/written",
        "/var/lib/x/../virtax/written",
        "/var/../var/lib/virtax/./written",
    ] {
        let refused = tell(root.path(), &[file(spelled, b"x")], &[]).expect_err("refused");
        assert!(refused.to_string().contains(RECORD), "{spelled}: {refused}");
        assert_eq!(
            std::fs::read(at(root.path(), RECORD)).unwrap(),
            record,
            "{spelled}: the record is as it was"
        );
    }
}

/// A file rewritten in place with the same size and left with init's own
/// write time (as one rewritten within a tick of the clock is) is another's
/// all the same: its bytes are not init's, and it is left.
#[test]
fn a_file_rewritten_in_place_with_init_s_size_and_time_is_left() {
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/etc/k1", b"VAL_1")], &[]).unwrap();
    let path = at(root.path(), "/etc/k1");
    let written = std::fs::metadata(&path).unwrap().modified().unwrap();
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o600);
    std::fs::set_permissions(&path, permissions).unwrap();
    std::fs::write(&path, b"MINE1").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(written)
        .unwrap();
    tell(root.path(), &[], &[]).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"MINE1");
}

/// A record whose directory, or which itself, another may change is not
/// read: the telling begins it again, and removes nothing by it.
#[test]
fn a_record_that_is_not_init_s_alone_is_not_read() {
    use std::os::unix::fs::PermissionsExt;
    for loosen in ["/var/lib/virtax", RECORD] {
        let root = tempfile::tempdir().unwrap();
        tell(root.path(), &[file("/etc/k1", b"VAL_1")], &[]).unwrap();
        let loose = at(root.path(), loosen);
        let mut permissions = std::fs::metadata(&loose).unwrap().permissions();
        permissions.set_mode(permissions.mode() | 0o022);
        std::fs::set_permissions(&loose, permissions).unwrap();
        tell(root.path(), &[], &[]).unwrap();
        assert!(
            at(root.path(), "/etc/k1").exists(),
            "{loosen} writable by others: its record is not read"
        );
    }
}

/// A telling cut short before it recorded a file it wrote (a move, init's
/// replacement): the next telling that no longer tells it removes it while
/// it holds what init was told, as with no record.
#[test]
fn a_file_a_cut_telling_never_recorded_is_removed_by_the_next() {
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/etc/kept", b"K")], &[]).unwrap();
    std::fs::write(at(root.path(), "/etc/unrecorded"), b"VAL_1").unwrap();
    std::fs::write(at(root.path(), "/etc/changed"), b"a program's").unwrap();
    let earlier = [
        file("/etc/kept", b"K"),
        file("/etc/unrecorded", b"VAL_1"),
        file("/etc/changed", b"VAL_1"),
    ];
    tell(root.path(), &[file("/etc/kept", b"K")], &earlier).unwrap();
    assert!(!at(root.path(), "/etc/unrecorded").exists());
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/changed")).unwrap(),
        b"a program's"
    );
    assert_eq!(std::fs::read(at(root.path(), "/etc/kept")).unwrap(), b"K");
}

/// A program that holds a removed file open reads what it opened until it
/// closes it: nothing takes an open file away.
#[test]
fn a_program_that_holds_a_removed_file_open_reads_what_it_opened() {
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/run/secrets/k1", b"VAL_1")], &[]).unwrap();
    let mut held = std::fs::File::open(at(root.path(), "/run/secrets/k1")).unwrap();
    tell(root.path(), &[], &[]).unwrap();
    assert!(!at(root.path(), "/run/secrets/k1").exists());
    let mut read = Vec::new();
    held.read_to_end(&mut read).unwrap();
    assert_eq!(read, b"VAL_1");
}

fn names(directory: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A staged copy a stop left beside a file init writes (`.<name>.virtax-<n>`,
/// holding what was written) goes at the telling; a name only like it, or
/// one beside another file, is left.
#[test]
fn every_staged_copy_beside_a_file_init_writes_goes() {
    let root = tempfile::tempdir().unwrap();
    let etc = at(root.path(), "/etc");
    std::fs::create_dir_all(&etc).unwrap();
    for left in [
        ".k1.virtax-1",
        ".k1.virtax-4711",
        ".k1.virtax-x",
        ".k1.virtax-",
        ".k2.virtax-1",
    ] {
        std::fs::write(etc.join(left), b"VAL_0").unwrap();
    }
    std::fs::create_dir(etc.join(".k1.virtax-9")).unwrap();
    tell(root.path(), &[file("/etc/k1", b"VAL_1")], &[]).unwrap();
    assert_eq!(
        names(&etc),
        [
            ".k1.virtax-",
            ".k1.virtax-9",
            ".k1.virtax-x",
            ".k2.virtax-1",
            "k1"
        ]
    );
}

/// A file on record that is no longer told goes with its staged copies,
/// also when only the staged copy is there (a stop that came before the
/// rename was kept); beside a path init neither writes nor has on record a
/// staged copy is left: it cannot be told from a person's file.
#[test]
fn a_file_let_go_takes_its_staged_copies_with_it_and_another_path_keeps_its_own() {
    let root = tempfile::tempdir().unwrap();
    tell(
        root.path(),
        &[file("/etc/k1_disk", b"VAL_1"), file("/etc/k2", b"VAL_2")],
        &[],
    )
    .unwrap();
    let etc = at(root.path(), "/etc");
    // As a forced stop leaves it: the rename lost, the copy under its staged name.
    std::fs::rename(etc.join("k1_disk"), etc.join(".k1_disk.virtax-1")).unwrap();
    std::fs::write(etc.join(".k2.virtax-1"), b"VAL_2").unwrap();
    std::fs::write(etc.join(".theirs.virtax-1"), b"a person's").unwrap();
    tell(root.path(), &[], &[]).unwrap();
    assert_eq!(names(&etc), [".theirs.virtax-1"]);
}

/// What a telling put in place is kept: a file system shut down at once
/// after it is answered, as a forced stop does, with nothing of its
/// journal flushed, has the file under its own name when it is mounted
/// again, and no staged copy.
#[test]
#[ignore = "needs root: ./check runs it with sudo"]
fn as_root_a_file_told_is_there_under_its_name_after_a_stop_at_once() {
    use std::process::Command;
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&std::fs::metadata("/proc/self").unwrap()),
        0,
        "the test mounts a file system, so it runs as root"
    );
    let place = tempfile::tempdir().unwrap();
    let image = place.path().join("disk.img");
    let mounted = place.path().join("root");
    std::fs::create_dir(&mounted).unwrap();
    std::fs::File::create(&image)
        .unwrap()
        .set_len(64 << 20)
        .unwrap();
    let run = |command: &mut Command| {
        let done = command.status().unwrap();
        assert!(done.success(), "{command:?}: {done}");
    };
    run(Command::new("mkfs.ext4").args(["-q", "-F"]).arg(&image));
    let attached = Command::new("losetup")
        .args(["--find", "--show"])
        .arg(&image)
        .output()
        .unwrap();
    assert!(attached.status.success(), "{attached:?}");
    let device = String::from_utf8(attached.stdout)
        .unwrap()
        .trim()
        .to_owned();
    let mount = || run(Command::new("mount").arg(&device).arg(&mounted));
    mount();
    tell(&mounted, &[file("/etc/k1_disk", b"VAL_1")], &[]).unwrap();
    // A shutdown with no flush of the journal: what was not made to last is lost.
    run(Command::new("xfs_io")
        .args(["-x", "-c", "shutdown"])
        .arg(&mounted));
    run(Command::new("umount").arg(&mounted));
    mount();
    let etc = names(&mounted.join("etc"));
    let record = names(&mounted.join("var/lib/virtax"));
    let held = std::fs::read(mounted.join("etc/k1_disk")).unwrap_or_default();
    run(Command::new("umount").arg(&mounted));
    run(Command::new("losetup").arg("--detach").arg(&device));
    assert_eq!(
        etc,
        ["k1_disk"],
        "the file is there under its own name, nothing staged"
    );
    assert_eq!(
        record,
        ["written"],
        "init's record is kept under its own name too"
    );
    assert_eq!(held, b"VAL_1", "and it is whole");
}

fn status(path: &Path) -> (u64, std::time::SystemTime) {
    let seen = std::fs::metadata(path).unwrap();
    (
        std::os::unix::fs::MetadataExt::ino(&seen),
        seen.modified().unwrap(),
    )
}

/// A telling that changes nothing writes nothing: every file told is there
/// as told, none goes, so no file, no record and no directory is touched.
#[test]
fn a_telling_that_changes_nothing_writes_nothing() {
    let root = tempfile::tempdir().unwrap();
    let told = [file("/etc/k1", b"VAL_1"), file("/run/secrets/k2", b"VAL_2")];
    tell(root.path(), &told, &[]).unwrap();
    let paths = [
        "/etc/k1",
        "/run/secrets/k2",
        RECORD,
        "/etc",
        "/var/lib/virtax",
    ];
    let before: Vec<_> = paths
        .iter()
        .map(|path| status(&at(root.path(), path)))
        .collect();
    std::thread::sleep(std::time::Duration::from_millis(20));
    tell(root.path(), &told, &told).unwrap();
    let after: Vec<_> = paths
        .iter()
        .map(|path| status(&at(root.path(), path)))
        .collect();
    assert_eq!(before, after, "nothing was written");
}

/// Of files told again, only the one that changed is written.
#[test]
fn of_files_told_again_only_the_one_that_changed_is_written() {
    let root = tempfile::tempdir().unwrap();
    tell(
        root.path(),
        &[file("/etc/k1", b"VAL_1"), file("/etc/k2", b"VAL_2")],
        &[],
    )
    .unwrap();
    let k1 = status(&at(root.path(), "/etc/k1"));
    let k2 = status(&at(root.path(), "/etc/k2"));
    tell(
        root.path(),
        &[file("/etc/k1", b"VAL_1"), file("/etc/k2", b"NEW_2")],
        &[],
    )
    .unwrap();
    assert_eq!(
        status(&at(root.path(), "/etc/k1")),
        k1,
        "unchanged, left as it is"
    );
    assert_ne!(
        status(&at(root.path(), "/etc/k2")).0,
        k2.0,
        "changed, written"
    );
    assert_eq!(std::fs::read(at(root.path(), "/etc/k2")).unwrap(), b"NEW_2");
}

/// A mode told anew is applied though the bytes are the same.
#[test]
fn a_mode_told_anew_alone_is_applied() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/etc/k1", b"VAL_1")], &[]).unwrap();
    let mut wider = file("/etc/k1", b"VAL_1");
    wider.mode = Some(0o440);
    tell(root.path(), &[wider], &[]).unwrap();
    let mode = std::fs::metadata(at(root.path(), "/etc/k1"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o7777, 0o440);
}

/// A file changed behind init's back, its size kept and its time set back
/// (so that its status is still the one init left), holds other bytes: it
/// is written again as told. One removed behind init's back is written
/// again too.
#[test]
fn a_file_changed_or_removed_behind_inits_back_is_written_again() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let told = [file("/etc/k1", b"VAL_1"), file("/etc/k2", b"VAL_2")];
    tell(root.path(), &told, &[]).unwrap();
    let k1 = at(root.path(), "/etc/k1");
    let written = std::fs::metadata(&k1).unwrap().modified().unwrap();
    std::fs::set_permissions(&k1, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(&k1, b"MINE1").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&k1)
        .unwrap()
        .set_modified(written)
        .unwrap();
    // Its mode back as init left it: a change of mode moves no write time.
    std::fs::set_permissions(&k1, std::fs::Permissions::from_mode(0o400)).unwrap();
    assert_eq!(std::fs::metadata(&k1).unwrap().modified().unwrap(), written);
    std::fs::remove_file(at(root.path(), "/etc/k2")).unwrap();
    tell(root.path(), &told, &told).unwrap();
    assert_eq!(std::fs::read(&k1).unwrap(), b"VAL_1");
    assert_eq!(std::fs::read(at(root.path(), "/etc/k2")).unwrap(), b"VAL_2");
}

/// An owner told anew is applied though the bytes and mode are the same.
#[test]
#[ignore = "needs root: ./check runs it with sudo"]
fn as_root_an_owner_told_anew_alone_is_applied() {
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&std::fs::metadata("/proc/self").unwrap()),
        0,
        "the test gives a file another owner, so it runs as root"
    );
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(at(root.path(), "/etc")).unwrap();
    std::fs::write(
        at(root.path(), "/etc/passwd"),
        b"root:x:0:0::/root:/bin/sh\nnobody:x:65534:65534::/:/bin/false\n",
    )
    .unwrap();
    std::fs::write(
        at(root.path(), "/etc/group"),
        b"root:x:0:\nnogroup:x:65534:\n",
    )
    .unwrap();
    tell(root.path(), &[file("/etc/k1", b"VAL_1")], &[]).unwrap();
    let mut theirs = file("/etc/k1", b"VAL_1");
    theirs.user = Some("nobody".to_owned());
    tell(root.path(), &[theirs], &[]).unwrap();
    let seen = std::fs::metadata(at(root.path(), "/etc/k1")).unwrap();
    assert_eq!(
        (
            std::os::unix::fs::MetadataExt::uid(&seen),
            std::os::unix::fs::MetadataExt::gid(&seen)
        ),
        (65534, 65534)
    );
}

/// A telling cut short leaves staged copies beside what it was told and
/// beside the record; the next one, though it tells what is there already,
/// clears them, and writes nothing else.
#[test]
fn a_telling_that_changes_nothing_still_clears_what_a_cut_one_staged() {
    let root = tempfile::tempdir().unwrap();
    let told = [file("/etc/k1", b"VAL_1")];
    tell(root.path(), &told, &[]).unwrap();
    let copies = [
        at(root.path(), "/etc/.k1.virtax-4242"),
        at(root.path(), "/var/lib/virtax/.written.virtax-4242"),
    ];
    for copy in &copies {
        std::fs::write(copy, b"VAL_2").unwrap();
    }
    let k1 = status(&at(root.path(), "/etc/k1"));
    let record = status(&at(root.path(), RECORD));
    tell(root.path(), &told, &told).unwrap();
    for copy in &copies {
        assert!(!copy.exists(), "{} is cleared", copy.display());
    }
    assert_eq!(status(&at(root.path(), "/etc/k1")), k1, "left as it is");
    assert_eq!(status(&at(root.path(), RECORD)), record, "not written");
}

/// A file no longer told goes though every file still told is unchanged,
/// as when a telling was cut before its removals: the record still names
/// it, and so the next telling removes it.
#[test]
fn a_file_no_longer_told_goes_though_the_rest_are_unchanged() {
    let root = tempfile::tempdir().unwrap();
    tell(
        root.path(),
        &[file("/etc/k1", b"VAL_1"), file("/etc/k2", b"VAL_2")],
        &[],
    )
    .unwrap();
    let k1 = status(&at(root.path(), "/etc/k1"));
    tell(root.path(), &[file("/etc/k1", b"VAL_1")], &[]).unwrap();
    assert!(!at(root.path(), "/etc/k2").exists());
    assert_eq!(status(&at(root.path(), "/etc/k1")), k1, "left as it is");
}

/// Measurement only: tellings after a first, at a root on the file system
/// TMPDIR is on: of files left as they are, of one among them changed, and
/// of every one told anew.
#[test]
#[ignore = "a measurement"]
fn measure_tellings() {
    let cases: [(&str, usize, usize, usize); 6] = [
        ("1 of 1 MiB unchanged", 1, 1 << 20, 0),
        ("1 unchanged", 1, 200, 0),
        ("100 unchanged", 100, 200, 0),
        ("100, one changed", 100, 200, 1),
        ("1 told anew", 1, 200, 1),
        ("100 told anew", 100, 200, 100),
    ];
    for (what, count, size, changing) in cases {
        let root = tempfile::tempdir().unwrap();
        let told = |round: u8| -> Vec<File> {
            (0..count)
                .map(|n| {
                    let fill = if n < changing { b'a' + round } else { b'a' };
                    file(&format!("/etc/app/secret-{n}"), &vec![fill; size])
                })
                .collect()
        };
        tell(root.path(), &told(0), &[]).unwrap();
        let mut took = Vec::new();
        for round in 1..=40u8 {
            let started = std::time::Instant::now();
            tell(root.path(), &told(round), &[]).unwrap();
            took.push(started.elapsed().as_secs_f64() * 1000.0);
        }
        took.sort_by(f64::total_cmp);
        println!(
            "MEASURED a telling, {what}: median {:.3} ms (p10 {:.3}, p90 {:.3}; {} runs)",
            took[took.len() / 2],
            took[took.len() / 10],
            took[took.len() * 9 / 10],
            took.len()
        );
    }
}

fn identity(path: &Path) -> (u64, u64) {
    let seen = std::fs::metadata(path).unwrap();
    (
        std::os::unix::fs::MetadataExt::dev(&seen),
        std::os::unix::fs::MetadataExt::ino(&seen),
    )
}

/// A telling that renamed its files into place and failed before it synced
/// their directories may have left them in memory only: the next telling
/// writes every file again, as one that compares nothing, and once one has
/// settled a telling leaves what is there as told.
#[test]
fn a_telling_after_one_that_failed_once_placed_writes_every_file_again() {
    use std::os::unix::fs::PermissionsExt;
    if nix::unistd::geteuid().is_root() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    tell(
        root.path(),
        &[file("/etc/k1", b"VAL_1"), file("/srv/k2", b"VAL_2")],
        &[],
    )
    .unwrap();
    let told = [file("/etc/k1", b"NEW_1")];
    let srv = at(root.path(), "/srv");
    std::fs::set_permissions(&srv, std::fs::Permissions::from_mode(0o555)).unwrap();
    assert!(
        tell(root.path(), &told, &[]).is_err(),
        "k1 placed, then k2 cannot go"
    );
    std::fs::set_permissions(&srv, std::fs::Permissions::from_mode(0o755)).unwrap();
    let k1 = status(&at(root.path(), "/etc/k1"));
    tell(root.path(), &told, &[]).unwrap();
    let again = status(&at(root.path(), "/etc/k1"));
    assert_ne!(again.0, k1.0, "k1 written again, though it is as told");
    assert_eq!(std::fs::read(at(root.path(), "/etc/k1")).unwrap(), b"NEW_1");
    assert!(!at(root.path(), "/srv/k2").exists());
    tell(root.path(), &told, &[]).unwrap();
    assert_eq!(status(&at(root.path(), "/etc/k1")), again, "settled: left");
}

/// An init's first telling knows nothing of one before it in this boot, nor
/// what is in memory: it writes every file as told.
#[test]
fn an_inits_first_telling_writes_every_file_as_told() {
    let root = tempfile::tempdir().unwrap();
    let told = [file("/etc/k1", b"VAL_1")];
    tell(root.path(), &told, &[]).unwrap();
    let k1 = status(&at(root.path(), "/etc/k1"));
    super::settled_roots().remove(&identity(root.path()));
    tell(root.path(), &told, &told).unwrap();
    let again = status(&at(root.path(), "/etc/k1"));
    assert_ne!(again.0, k1.0, "written");
    tell(root.path(), &told, &told).unwrap();
    assert_eq!(status(&at(root.path(), "/etc/k1")), again, "settled: left");
}

/// A file whose bytes are no longer in memory costs as much to read as to
/// write: it is written, not read. Once its bytes are in memory again, it
/// is left. (On a file system that is memory itself it is always left.)
#[test]
fn a_file_whose_bytes_are_not_in_memory_is_written_not_read() {
    let beside = std::env::current_exe().unwrap();
    let root = tempfile::tempdir_in(beside.parent().unwrap()).unwrap();
    let told = [file("/etc/k1", &[7; 1 << 16])];
    tell(root.path(), &told, &[]).unwrap();
    let k1 = at(root.path(), "/etc/k1");
    let opened = std::fs::File::open(&k1).unwrap();
    nix::fcntl::posix_fadvise(
        &opened,
        0,
        0,
        nix::fcntl::PosixFadviseAdvice::POSIX_FADV_DONTNEED,
    )
    .unwrap();
    drop(opened);
    let before = status(&k1);
    tell(root.path(), &told, &told).unwrap();
    let on_memory =
        nix::sys::statfs::statfs(&k1).unwrap().filesystem_type() == nix::sys::statfs::TMPFS_MAGIC;
    match on_memory {
        true => assert_eq!(status(&k1), before, "read, and left"),
        false => assert_ne!(status(&k1).0, before.0, "written"),
    }
    let written = status(&k1);
    tell(root.path(), &told, &told).unwrap();
    assert_eq!(status(&k1), written, "in memory again: left");
}

/// A mode told with a file's type in it is the mode of its last twelve
/// bits, as it is applied: told again, the file is left.
#[test]
fn a_mode_told_with_its_type_is_left_when_told_again() {
    let root = tempfile::tempdir().unwrap();
    let mut told = file("/etc/k1", b"VAL_1");
    told.mode = Some(0o100_400);
    tell(root.path(), std::slice::from_ref(&told), &[]).unwrap();
    let k1 = status(&at(root.path(), "/etc/k1"));
    tell(root.path(), std::slice::from_ref(&told), &[]).unwrap();
    assert_eq!(status(&at(root.path(), "/etc/k1")), k1);
}

/// With no owner told, a file in a directory that gives its own group has
/// that group, as one init makes there: told again, it is left.
#[test]
fn a_file_with_no_owner_told_in_a_directory_giving_its_group_is_left() {
    use std::os::unix::fs::PermissionsExt;
    let ours = nix::unistd::getegid();
    let Some(other) = nix::unistd::getgroups()
        .unwrap()
        .into_iter()
        .find(|group| *group != ours)
    else {
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let etc = at(root.path(), "/etc");
    std::fs::create_dir_all(&etc).unwrap();
    nix::unistd::chown(&etc, None, Some(other)).unwrap();
    std::fs::set_permissions(&etc, std::fs::Permissions::from_mode(0o2755)).unwrap();
    let told = [file("/etc/k1", b"VAL_1")];
    tell(root.path(), &told, &[]).unwrap();
    let k1 = status(&at(root.path(), "/etc/k1"));
    tell(root.path(), &told, &[]).unwrap();
    assert_eq!(status(&at(root.path(), "/etc/k1")), k1);
}

/// Measurement only, as root: tellings of files left as they are, at a
/// root on the file system TMPDIR is on, warm and cold. Cold is an init's
/// start after a stop: nothing in memory, no telling before it.
#[test]
#[ignore = "a measurement, as root"]
fn measure_tellings_cold_and_warm() {
    let cases: [(&str, usize, usize); 3] = [
        ("100 of 1 MiB", 100, 1 << 20),
        ("1,000 of 4 KiB", 1000, 4 << 10),
        ("100 of 200 B", 100, 200),
    ];
    let median = |mut took: Vec<f64>| {
        took.sort_by(f64::total_cmp);
        (took[took.len() / 2], took[0], took[took.len() - 1])
    };
    for (what, count, size) in cases {
        let root = tempfile::tempdir().unwrap();
        let told: Vec<File> = (0..count)
            .map(|n| file(&format!("/etc/app/secret-{n}"), &vec![b'a'; size]))
            .collect();
        tell(root.path(), &told, &[]).unwrap();
        let (mut cold, mut warm, mut let_go) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..9 {
            nix::unistd::sync();
            std::fs::write("/proc/sys/vm/drop_caches", b"3").unwrap();
            super::settled_roots().clear();
            let started = std::time::Instant::now();
            tell(root.path(), &told, &told).unwrap();
            cold.push(started.elapsed().as_secs_f64() * 1000.0);
            let started = std::time::Instant::now();
            tell(root.path(), &told, &told).unwrap();
            warm.push(started.elapsed().as_secs_f64() * 1000.0);
            nix::unistd::sync();
            std::fs::write("/proc/sys/vm/drop_caches", b"3").unwrap();
            let started = std::time::Instant::now();
            tell(root.path(), &told, &told).unwrap();
            let_go.push(started.elapsed().as_secs_f64() * 1000.0);
        }
        let (cold, warm, let_go) = (median(cold), median(warm), median(let_go));
        println!(
            "MEASURED {what}: cold {:.1} ms ({:.1}..{:.1}), warm {:.2} ms ({:.2}..{:.2}), let go {:.1} ms ({:.1}..{:.1})",
            cold.0, cold.1, cold.2, warm.0, warm.1, warm.2, let_go.0, let_go.1, let_go.2
        );
    }
}

/// Runs the ignored test `test` of this binary in a process of its own,
/// under init's own limit as PID 1 (1,024 open files), so that no other test
/// runs under that limit; whether it passed is read from what it says, since
/// another test may reap any child of this process first.
fn under_inits_limit(test: &str) {
    use std::io::Read as _;
    use std::os::unix::process::CommandExt as _;
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            test,
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    // SAFETY: only getrlimit and setrlimit, system calls, between fork and
    // exec.
    unsafe {
        child.pre_exec(|| {
            let mut limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            limit.rlim_cur = limit.rlim_cur.min(1024);
            match libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) {
                0 => Ok(()),
                _ => Err(std::io::Error::last_os_error()),
            }
        });
    }
    let mut running = child.spawn().unwrap();
    let mut errors = running.stderr.take().unwrap();
    let said_wrong = std::thread::spawn(move || {
        let mut said = String::new();
        let _ = errors.read_to_string(&mut said);
        said
    });
    let mut said = String::new();
    running
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    let said_wrong = said_wrong.join().unwrap();
    // Read to its end, it has ended; its status is not waited for, since
    // another test may reap any child of this process first.
    let _ = running.wait();
    assert!(
        said.contains("test result: ok. 1 passed"),
        "{said}{said_wrong}"
    );
}

/// A telling of any size holds few files open: one of 5,000 files works
/// within init's own limit.
#[test]
fn a_telling_of_5000_files_works_within_inits_own_limit_of_open_files() {
    under_inits_limit("told::tests::with_inits_limit_a_telling_of_5000_files");
}

/// A telling into any number of directories holds few of them open: one
/// into 2,000 directories works within init's own limit.
#[test]
fn a_telling_into_2000_directories_works_within_inits_own_limit_of_open_files() {
    under_inits_limit("told::tests::with_inits_limit_a_telling_into_2000_directories");
}

/// Run by the test above, in a process of its own under init's limit.
#[test]
#[ignore = "run by a_telling_into_2000_directories_works_within_inits_own_limit_of_open_files"]
fn with_inits_limit_a_telling_into_2000_directories() {
    let root = tempfile::tempdir().unwrap();
    let told: Vec<File> = (0..2000)
        .map(|n| file(&format!("/etc/app/{n}/k"), b"VAL"))
        .collect();
    tell(root.path(), &told, &[]).unwrap();
    let mut renewed = told.clone();
    renewed[1234].bytes = b"NEW".to_vec();
    renewed.pop();
    tell(root.path(), &renewed, &told).unwrap();
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/app/1234/k")).unwrap(),
        b"NEW"
    );
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/app/0/k")).unwrap(),
        b"VAL"
    );
    assert!(!at(root.path(), "/etc/app/1999/k").exists());
}

/// Run by the test above, in a process of its own under init's limit.
#[test]
#[ignore = "run by a_telling_of_5000_files_works_within_inits_own_limit_of_open_files"]
fn with_inits_limit_a_telling_of_5000_files() {
    let root = tempfile::tempdir().unwrap();
    let told: Vec<File> = (0..5000)
        .map(|n| file(&format!("/etc/app/{}/k-{n}", n % 7), b"VAL"))
        .collect();
    tell(root.path(), &told, &[]).unwrap();
    let mut renewed = told.clone();
    renewed[1234].bytes = b"NEW".to_vec();
    renewed.pop();
    tell(root.path(), &renewed, &told).unwrap();
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/app/2/k-1234")).unwrap(),
        b"NEW"
    );
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/app/0/k-0")).unwrap(),
        b"VAL"
    );
    assert!(!at(root.path(), "/etc/app/1/k-4999").exists());
}

/// A file written and let go is placed only in the directory it was written
/// in: when another directory has taken that one's way, it is placed
/// nowhere, and its staged copy (what it was told) is taken away from the
/// directory it was written in, wherever that went.
#[test]
fn a_file_whose_directory_moved_before_its_placing_is_placed_nowhere_and_leaves_no_copy() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(at(root.path(), "/etc")).unwrap();
    let mut staged = crate::machine::stage_file(
        root.path(),
        &file("/etc/k1", b"VAL_1"),
        |_, _| Ok(()),
        crate::machine::Durable::Later,
    )
    .unwrap();
    staged.let_go();
    std::fs::rename(at(root.path(), "/etc"), at(root.path(), "/old")).unwrap();
    std::fs::create_dir(at(root.path(), "/etc")).unwrap();
    let top = super::top(root.path()).unwrap();
    let found = crate::way::existing(&top, b"etc").unwrap();
    assert!(staged.place_in(&found).is_err(), "refused");
    for directory in ["/etc", "/old"] {
        let left: Vec<_> = std::fs::read_dir(at(root.path(), directory))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(left.is_empty(), "{directory} holds {left:?}");
    }
}

/// A file in the place of one init wrote, whose status is not the one init
/// left, is another's, and init knows it by its status alone: none of its
/// bytes are read.
#[test]
fn a_file_whose_status_is_not_init_s_is_left_without_its_bytes_read() {
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/etc/app/one", b"init's")], &[]).unwrap();
    let theirs = vec![7u8; 4 << 20];
    std::fs::write(at(root.path(), "/etc/app/one.new"), &theirs).unwrap();
    std::fs::rename(
        at(root.path(), "/etc/app/one.new"),
        at(root.path(), "/etc/app/one"),
    )
    .unwrap();
    super::READ.with(|read| read.set(0));
    tell(root.path(), &[], &[]).unwrap();
    assert_eq!(
        std::fs::read(at(root.path(), "/etc/app/one")).unwrap(),
        theirs
    );
    assert_eq!(
        super::READ.with(std::cell::Cell::get),
        0,
        "none of what was put there is read"
    );
}

/// What is at a file's name when its bytes are read must be the very file
/// whose status was judged: another put there between the two is another's,
/// whatever it holds, and none of it is read.
#[test]
fn a_file_put_in_the_place_of_init_s_after_its_status_is_left_unread() {
    let root = tempfile::tempdir().unwrap();
    tell(root.path(), &[file("/etc/app/one", b"init's")], &[]).unwrap();
    let theirs = at(root.path(), "/etc/app/theirs");
    std::fs::write(&theirs, b"init's").unwrap();
    let place = at(root.path(), "/etc/app/one");
    let (from, to) = (theirs.clone(), place.clone());
    super::BETWEEN.with(|between| {
        *between.borrow_mut() = Some(Box::new(move |at| {
            if at == super::Between::Remove {
                std::fs::rename(&from, &to).unwrap();
                super::READ.with(|read| read.set(0));
            }
        }));
    });
    super::READ.with(|read| read.set(u64::MAX));
    tell(root.path(), &[], &[]).unwrap();
    super::BETWEEN.with(|between| between.borrow_mut().take());
    assert_eq!(
        std::fs::read(&place).ok().as_deref(),
        Some(&b"init's"[..]),
        "the file put there is left"
    );
    assert!(!theirs.exists(), "it was moved into the place");
    assert_eq!(
        super::READ.with(std::cell::Cell::get),
        0,
        "none of what was put there is read"
    );
}

/// A name as long as the machine's file system takes: 255 bytes.
fn longest() -> String {
    "a".repeat(255)
}

/// As long in three-byte characters: 85 of them.
fn longest_wide() -> String {
    "€".repeat(85)
}

/// A told file under any name the machine's file system takes is put in
/// place, the longest among them, in bytes or in characters, beside a short
/// one: what init writes beside its place before it appears is never longer
/// than the name itself may be.
#[test]
fn a_file_of_the_longest_name_a_file_system_takes_is_put_in_place() {
    let root = tempfile::tempdir().unwrap();
    let etc = at(root.path(), "/etc");
    std::fs::create_dir_all(&etc).unwrap();
    let (long, wide) = (longest(), longest_wide());
    assert_eq!((long.len(), wide.len()), (255, 255));
    tell(
        root.path(),
        &[
            file(&format!("/etc/{long}"), b"LONG"),
            file(&format!("/etc/{wide}"), b"WIDE"),
            file("/etc/short", b"SHORT"),
        ],
        &[],
    )
    .expect("every file is put in place");
    assert_eq!(std::fs::read(etc.join(&long)).unwrap(), b"LONG");
    assert_eq!(std::fs::read(etc.join(&wide)).unwrap(), b"WIDE");
    assert_eq!(std::fs::read(etc.join("short")).unwrap(), b"SHORT");
    let mut want = vec![long, wide, String::from("short")];
    want.sort();
    assert_eq!(names(&etc), want, "nothing staged is left beside them");
}

/// A staged copy a stopped telling left beside a file of the longest name
/// is found from the file's own name and cleared at the next telling.
#[test]
fn a_staged_copy_of_the_longest_name_a_stop_left_is_cleared_at_the_next_telling() {
    let root = tempfile::tempdir().unwrap();
    let etc = at(root.path(), "/etc");
    std::fs::create_dir_all(&etc).unwrap();
    let long = longest();
    for pid in [1, 4711] {
        let left = crate::machine::staged_name(long.as_bytes(), pid);
        assert!(left.len() <= 255, "a staged name fits beside the file");
        std::fs::write(
            etc.join(<std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(&left)),
            b"CUT",
        )
        .unwrap();
    }
    tell(root.path(), &[file(&format!("/etc/{long}"), b"WHOLE")], &[]).unwrap();
    assert_eq!(names(&etc), std::slice::from_ref(&long));
    assert_eq!(std::fs::read(etc.join(&long)).unwrap(), b"WHOLE");
}

/// A name longer than the file system takes is refused as before, and
/// nothing is put in place under it, nor left beside it.
#[test]
fn a_name_longer_than_a_file_system_takes_is_refused_with_nothing_left() {
    let root = tempfile::tempdir().unwrap();
    let etc = at(root.path(), "/etc");
    std::fs::create_dir_all(&etc).unwrap();
    let too_long = "a".repeat(256);
    let refused = tell(root.path(), &[file(&format!("/etc/{too_long}"), b"X")], &[]);
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(names(&etc), Vec::<String>::new());
}

/// A short name is never staged under its digest, so a machine's own file of
/// that form beside it is no staged copy, and stays: the clearing is as
/// narrow as the staging.
#[test]
fn a_file_named_as_a_short_name_s_digest_is_no_staged_copy_and_stays() {
    let root = tempfile::tempdir().unwrap();
    let etc = at(root.path(), "/etc");
    std::fs::create_dir_all(&etc).unwrap();
    let theirs = format!(".{}.virtax-1", crate::machine::staged_digest(b"x"));
    std::fs::write(etc.join(&theirs), b"THEIRS").unwrap();
    tell(root.path(), &[file("/etc/x", b"TOLD")], &[]).unwrap();
    let mut want = vec![theirs.clone(), String::from("x")];
    want.sort();
    assert_eq!(names(&etc), want);
    assert_eq!(std::fs::read(etc.join(&theirs)).unwrap(), b"THEIRS");
}

/// A told file is never a staged copy: one whose name is a staged form of
/// another told name in its directory is put in place and stays, at this
/// telling and the next.
#[test]
fn a_told_file_named_as_another_s_staged_copy_stays() {
    let root = tempfile::tempdir().unwrap();
    let etc = at(root.path(), "/etc");
    std::fs::create_dir_all(&etc).unwrap();
    let told = [file("/etc/x", b"X"), file("/etc/.x.virtax-1", b"ALSO")];
    tell(root.path(), &told, &[]).unwrap();
    assert_eq!(names(&etc), [".x.virtax-1", "x"]);
    tell(root.path(), &told, &told).unwrap();
    assert_eq!(names(&etc), [".x.virtax-1", "x"], "and at the next telling");
    assert_eq!(std::fs::read(etc.join(".x.virtax-1")).unwrap(), b"ALSO");
}
