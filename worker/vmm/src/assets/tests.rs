use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;

use super::*;

#[derive(Debug, PartialEq, Eq)]
enum Seen {
    Directory,
    File(Vec<u8>),
    Link(PathBuf),
}

fn seen(root: &Path) -> BTreeMap<PathBuf, Seen> {
    let mut all = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).expect("a directory") {
            let path = entry.expect("an entry").path();
            let relative = path.strip_prefix(root).expect("inside").to_path_buf();
            let kind = fs::symlink_metadata(&path).expect("metadata").file_type();
            let what = if kind.is_symlink() {
                Seen::Link(fs::read_link(&path).expect("a link"))
            } else if kind.is_dir() {
                pending.push(path.clone());
                Seen::Directory
            } else {
                Seen::File(fs::read(&path).expect("a file"))
            };
            all.insert(relative, what);
        }
    }
    all
}

fn extracted(image: &Path) -> (tempfile::TempDir, BTreeMap<PathBuf, Seen>) {
    let out = tempfile::tempdir().expect("a directory");
    let target = out.path().join("x");
    let status = Command::new("fsck.erofs")
        .arg(format!("--extract={}", target.display()))
        .arg(image)
        .status()
        .expect("fsck.erofs from erofs-utils runs");
    assert!(status.success(), "fsck.erofs finds the image sound");
    let all = seen(&target);
    (out, all)
}

fn regular(contents: &[u8], meta: Meta) -> Addition {
    Addition::Regular {
        meta,
        contents: contents.to_vec(),
    }
}

fn sample(root: &Path) {
    fs::create_dir_all(root.join("init/lib")).expect("dirs");
    fs::create_dir_all(root.join("services/web/bin")).expect("dirs");
    fs::write(root.join("init/root"), vec![7u8; 5000]).expect("write");
    fs::set_permissions(root.join("init/root"), fs::Permissions::from_mode(0o755)).expect("mode");
    fs::write(
        root.join("init/lib/libc.so.6"),
        (0..200_000u32).map(|n| n as u8).collect::<Vec<_>>(),
    )
    .expect("write");
    fs::write(root.join("init/empty"), b"").expect("write");
    fs::write(root.join("init/page"), vec![1u8; 4096]).expect("write");
    fs::write(root.join("-dash"), b"sorts before the dot").expect("write");
    symlink("libc.so.6", root.join("init/lib/libc.so")).expect("link");
    for n in 0..400 {
        fs::write(
            root.join(format!(
                "services/web/bin/a-rather-long-name-for-file-number-{n:04}"
            )),
            n.to_string(),
        )
        .expect("write");
    }
}

fn image_of(from: &[PathBuf]) -> (tempfile::TempDir, PathBuf) {
    let cache = tempfile::tempdir().expect("a directory");
    let path = Assets {
        from: from.to_vec(),
    }
    .image(cache.path())
    .expect("the image is made");
    let plain = cache.path().join("plain.erofs");
    fs::write(&plain, seen::plain(&path)).expect("written");
    (cache, plain)
}

#[test]
fn the_image_holds_every_file_of_the_directory() {
    let source = tempfile::tempdir().expect("a directory");
    sample(source.path());
    let (_cache, image) = image_of(&[source.path().to_path_buf()]);
    assert_eq!(
        fs::metadata(&image).expect("made").len() % erofs::ALIGNMENT,
        0
    );
    let (_out, inside) = extracted(&image);
    assert_eq!(inside, seen(source.path()));
}

#[test]
fn the_same_files_make_the_same_image_once() {
    let source = tempfile::tempdir().expect("a directory");
    sample(source.path());
    let cache = tempfile::tempdir().expect("a directory");
    let assets = Assets {
        from: vec![source.path().to_path_buf()],
    };
    let first = assets.image(cache.path()).expect("made");
    let second = assets.image(cache.path()).expect("made");
    assert_eq!(first, second);
    fs::write(source.path().join("init/root"), b"another").expect("write");
    assert_ne!(assets.image(cache.path()).expect("made"), first);
}

/// Sets the times of every entry under `root`, `root` itself included, to
/// `seconds` after the epoch and `nanos` more.
fn touched(root: &Path, seconds: u64, nanos: u32) {
    let at = std::time::UNIX_EPOCH + std::time::Duration::new(seconds, nanos);
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let kind = fs::symlink_metadata(&path).expect("metadata").file_type();
        if kind.is_symlink() {
            continue;
        }
        if kind.is_dir() {
            for entry in fs::read_dir(&path).expect("a directory") {
                pending.push(entry.expect("an entry").path());
            }
        }
        fs::File::open(&path)
            .expect("opened")
            .set_times(fs::FileTimes::new().set_modified(at).set_accessed(at))
            .expect("times set");
    }
}

/// Two workers given the same files at different times, as a rollout copies
/// them, make the same assets byte for byte and under the same name.
#[test]
fn the_same_files_copied_at_different_times_make_the_same_image_under_the_same_name() {
    let early = tempfile::tempdir().expect("a directory");
    let late = tempfile::tempdir().expect("a directory");
    sample(early.path());
    sample(late.path());
    touched(early.path(), 1_764_771_092, 846_213_783);
    touched(late.path(), 1_764_771_533, 435_858_769);
    let (early_cache, early_image) = image_of(&[early.path().to_path_buf()]);
    let (late_cache, late_image) = image_of(&[late.path().to_path_buf()]);
    assert_eq!(
        fs::read(&early_image).expect("read"),
        fs::read(&late_image).expect("read"),
        "the same files make the same image, whenever they came"
    );
    let names = |cache: &Path| -> Vec<_> {
        let mut names: Vec<_> = fs::read_dir(cache.join("seen"))
            .expect("the seen images")
            .map(|entry| entry.expect("an entry").file_name())
            .collect();
        names.sort();
        names
    };
    assert_eq!(names(early_cache.path()), names(late_cache.path()));
}

#[test]
fn a_later_directory_wins_a_clash() {
    let first = tempfile::tempdir().expect("a directory");
    let second = tempfile::tempdir().expect("a directory");
    fs::create_dir_all(first.path().join("init")).expect("dirs");
    fs::create_dir_all(second.path().join("init")).expect("dirs");
    fs::write(first.path().join("init/root"), b"first").expect("write");
    fs::write(first.path().join("init/only-first"), b"1").expect("write");
    fs::write(second.path().join("init/root"), b"second").expect("write");
    fs::create_dir_all(second.path().join("services")).expect("dirs");
    let (_cache, image) = image_of(&[first.path().to_path_buf(), second.path().to_path_buf()]);
    let (_out, inside) = extracted(&image);
    assert_eq!(
        inside[Path::new("init/root")],
        Seen::File(b"second".to_vec())
    );
    assert_eq!(
        inside[Path::new("init/only-first")],
        Seen::File(b"1".to_vec())
    );
    assert_eq!(inside[Path::new("services")], Seen::Directory);
}

#[test]
fn a_file_added_later_appears_and_nothing_else_moves() {
    let source = tempfile::tempdir().expect("a directory");
    sample(source.path());
    let out = tempfile::tempdir().expect("a directory");
    let path = out.path().join("image");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .expect("a file");
    let tree = Node::merged(&[source.path().to_path_buf()]).expect("read");
    let mut image = Image::create(&tree, Room::default(), 0, &file).expect("made");
    let before = fs::read(&path).expect("read");
    let meta = Meta {
        permissions: 0o644,
        uid: 0,
        gid: 0,
        mtime: 1_700_000_000,
        nsec: 0,
    };
    let library = vec![9u8; 10_000];
    image
        .add(&file, Path::new("init/0123abcd"), &regular(&library, meta))
        .expect("added");
    image
        .add(
            &file,
            Path::new("services/db/bin/db"),
            &regular(b"a service", meta),
        )
        .expect("added");
    for n in 0..60 {
        image
            .add(
                &file,
                Path::new(&format!("init/{n:064x}")),
                &regular(n.to_string().as_bytes(), meta),
            )
            .expect("added");
    }
    assert!(matches!(
        image.add(&file, Path::new("init/root"), &regular(b"x", meta)),
        Err(Refused::Exists(_))
    ));
    assert!(matches!(
        image.add(&file, Path::new("init/root/below"), &regular(b"x", meta)),
        Err(Refused::NotADirectory(_))
    ));
    assert!(matches!(
        image.add(&file, Path::new("../escape"), &regular(b"x", meta)),
        Err(Refused::Path(_))
    ));
    let after = fs::read(&path).expect("read");
    assert_eq!(before.len(), after.len());
    let (_out, inside) = extracted(&path);
    let mut expected = seen(source.path());
    expected.insert("init/0123abcd".into(), Seen::File(library));
    expected.insert("services/db".into(), Seen::Directory);
    expected.insert("services/db/bin".into(), Seen::Directory);
    expected.insert(
        "services/db/bin/db".into(),
        Seen::File(b"a service".to_vec()),
    );
    for n in 0..60 {
        expected.insert(
            format!("init/{n:064x}").into(),
            Seen::File(n.to_string().into_bytes()),
        );
    }
    assert_eq!(inside, expected);
    let rewritten = before
        .chunks(erofs::BLOCK as usize)
        .zip(after.chunks(erofs::BLOCK as usize))
        .filter(|(was, is)| was.iter().any(|byte| *byte != 0) && was != is)
        .count();
    assert!(
        rewritten <= 6,
        "{rewritten} blocks that held something changed"
    );
}

/// The name of the image this vmm makes of [`guest_like`]'s files.
const GUEST_LIKE: &str = "54af45e920594c5391cef82ce8371a830ab9e608c25890fa4b6c9959e05df64e";

/// Bytes that look like nothing in particular, the same on every host.
fn pattern(length: usize, seed: u32) -> Vec<u8> {
    let mut state = seed;
    (0..length)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect()
}

/// Files shaped like a guest's assets (init, its library, the C library with a
/// link, the guest's module, a guest service with a directory of many names),
/// every mode set, so that nothing of the host running the test reaches them.
fn guest_like(root: &Path) {
    let directory = |relative: &str| {
        let path = root.join(relative);
        fs::create_dir_all(&path).expect("a directory");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("mode");
    };
    let file = |relative: &str, contents: Vec<u8>, mode: u32| {
        let path = root.join(relative);
        fs::write(&path, contents).expect("written");
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).expect("mode");
    };
    for relative in [
        "",
        "init",
        "init/lib",
        "kernel",
        "services",
        "services/web",
        "services/web/bin",
    ] {
        directory(relative);
    }
    file("init/root", pattern(300_001, 1), 0o755);
    file(
        "init/7cc37f3e6f84077c1f06144dd4e671899733ae49dbdcc0bb50cafd2290c1949a",
        pattern(70_000, 2),
        0o644,
    );
    file("init/lib/ld-linux-x86-64.so.2", pattern(20_000, 3), 0o755);
    file("init/lib/libc.so.6", pattern(4096, 4), 0o755);
    file("init/lib/empty", Vec::new(), 0o644);
    symlink("libc.so.6", root.join("init/lib/libc.so")).expect("a link");
    file("kernel/virtax_guest.ko", pattern(21_224, 5), 0o644);
    file(
        "services/web.json",
        br#"{"run":["/bin/web"]}"#.to_vec(),
        0o644,
    );
    for n in 0..300 {
        file(
            &format!("services/web/bin/a-rather-long-name-for-file-number-{n:04}"),
            n.to_string().into_bytes(),
            0o644,
        );
    }
}

/// The image of the same files keeps its name from build to build: a state is
/// carried on only over the very image it names.
#[test]
fn the_image_of_the_same_files_keeps_its_name_from_build_to_build() {
    let source = tempfile::tempdir().expect("a directory");
    guest_like(source.path());
    let cache = tempfile::tempdir().expect("a directory");
    let image = Assets {
        from: vec![source.path().to_path_buf()],
    }
    .image(cache.path())
    .expect("the image is made");
    let name = image
        .file_stem()
        .and_then(|stem| stem.to_str())
        .expect("a name");
    assert_eq!(
        name, GUEST_LIKE,
        "this vmm names the image of the same files {name}, where the vmm before named it \
         {GUEST_LIKE}: it lays the image out otherwise. A machine's state is carried on only over \
         the very image it names, so until every worker runs this vmm, every move or wake between \
         a worker with the old layout and one with the new goes through a point (longer holds, \
         busy machines may be called off), and a running machine's image is never made again \
         as it was. A change that means this must either keep making the old layout for the \
         machines whose state names it, or accept that cost and say so in its pull request and \
         its release; then GUEST_LIKE becomes the new name."
    );
}

const GUEST_LIKE_GAINED: &str = "94b4305b62eda2fcbedab2ba37a68554e3b9034b6fcfd45fd3a0a44615ab717a";

/// What a running machine's assets become when they gain init's next library
/// and a guest service keeps its name from build to build: a worker getting
/// ready for a move may have the very same assets from the worker the machine
/// runs on, and the gains are made by vmms of older builds than the workers'.
#[test]
fn the_image_of_the_same_files_with_the_same_gains_keeps_its_name_from_build_to_build() {
    let source = tempfile::tempdir().expect("a directory");
    guest_like(source.path());
    let added = tempfile::tempdir().expect("a directory");
    let library = added.path().join("library");
    fs::write(&library, pattern(90_000, 6)).expect("written");
    fs::set_permissions(&library, fs::Permissions::from_mode(0o644)).expect("mode");
    let service = added.path().join("db");
    fs::create_dir_all(service.join("bin")).expect("a directory");
    fs::set_permissions(&service, fs::Permissions::from_mode(0o755)).expect("mode");
    fs::set_permissions(service.join("bin"), fs::Permissions::from_mode(0o755)).expect("mode");
    fs::write(service.join("bin/db"), pattern(12_345, 7)).expect("written");
    fs::set_permissions(service.join("bin/db"), fs::Permissions::from_mode(0o755)).expect("mode");
    let cache = tempfile::tempdir().expect("a directory");
    let mut shown = Assets {
        from: vec![source.path().to_path_buf()],
    }
    .shown(cache.path())
    .expect("the image is made");
    shown
        .gain(
            &library,
            &"init/2b0f8a7e1d4c63a95e7b10f2c8d4a6e9b3f5c7d1e2a4b6c8d0e1f3a5b7c9d1e3"
                .parse()
                .expect("a place"),
        )
        .expect("the library is gained");
    shown
        .gain(&service, &"services/db".parse().expect("a place"))
        .expect("the service is gained");
    let (name, _) = shown.seen(cache.path()).expect("the gained image is kept");
    assert_eq!(
        name.as_str(),
        GUEST_LIKE_GAINED,
        "this vmm names the image of the same files with the same gains {name}, where the vmm \
         before named it {GUEST_LIKE_GAINED}: it adds files to an image otherwise, so the same \
         gains made by this vmm and by an older one give images under different names. A move \
         still takes a machine's image from the worker it runs on, but a change that means this \
         must say so in its pull request and its release; then GUEST_LIKE_GAINED becomes the new \
         name."
    );
}

fn read_now() -> u64 {
    tree::READ.with(std::cell::Cell::get)
}

/// Assets of the sample, its files settled: their last change older than
/// a look must be for its digest to be kept.
fn settled() -> (tempfile::TempDir, tempfile::TempDir, Assets) {
    let source = tempfile::tempdir().expect("a directory");
    sample(source.path());
    std::thread::sleep(look::SETTLED + std::time::Duration::from_millis(50));
    let cache = tempfile::tempdir().expect("a directory");
    let assets = Assets {
        from: vec![source.path().to_path_buf()],
    };
    (source, cache, assets)
}

#[test]
fn assets_shown_again_over_files_unchanged_read_none_of_them() {
    let (_source, cache, assets) = settled();
    let before = read_now();
    let first = assets.shown(cache.path()).expect("shown");
    assert!(read_now() > before, "the first showing reads the files");
    let read = read_now();
    for _ in 0..3 {
        let again = assets.shown(cache.path()).expect("shown");
        assert_eq!(again.name(), first.name());
    }
    assert_eq!(
        read_now(),
        read,
        "a showing over files unchanged reads none of them"
    );
}

#[test]
fn a_file_replaced_by_a_rename_gives_the_new_assets_at_the_next_showing() {
    let (source, cache, assets) = settled();
    let old = assets.shown(cache.path()).expect("shown").name().clone();
    let root = source.path().join("init/root");
    let new = source.path().join("init/.root.new");
    fs::write(&new, vec![8u8; 5000]).expect("write");
    fs::set_permissions(&new, fs::Permissions::from_mode(0o755)).expect("mode");
    fs::rename(&new, &root).expect("rename");
    let after = assets.shown(cache.path()).expect("shown").name().clone();
    assert_ne!(after, old, "the replaced file makes other assets");
    let fresh = tempfile::tempdir().expect("a directory");
    assert_eq!(
        assets.shown(fresh.path()).expect("shown").name(),
        &after,
        "the very assets the files make now"
    );
}

#[test]
fn a_file_changed_in_place_gives_the_new_assets_at_the_next_showing() {
    let (source, cache, assets) = settled();
    let old = assets.shown(cache.path()).expect("shown").name().clone();
    {
        use std::os::unix::fs::FileExt;
        let file = OpenOptions::new()
            .write(true)
            .open(source.path().join("init/lib/libc.so.6"))
            .expect("open");
        file.write_all_at(b"changed", 1000).expect("write");
    }
    let after = assets.shown(cache.path()).expect("shown").name().clone();
    assert_ne!(
        after, old,
        "the same file, its size the same, changed in place"
    );
    let fresh = tempfile::tempdir().expect("a directory");
    assert_eq!(assets.shown(fresh.path()).expect("shown").name(), &after);
}

#[test]
fn files_changed_within_the_settling_time_are_read_at_every_showing() {
    let source = tempfile::tempdir().expect("a directory");
    sample(source.path());
    let cache = tempfile::tempdir().expect("a directory");
    let assets = Assets {
        from: vec![source.path().to_path_buf()],
    };
    let first = assets.shown(cache.path()).expect("shown").name().clone();
    let read = read_now();
    assert_eq!(assets.shown(cache.path()).expect("shown").name(), &first);
    assert!(
        read_now() > read,
        "no digest is kept under a look not settled: the files are read again"
    );
    std::thread::sleep(look::SETTLED + std::time::Duration::from_millis(50));
    assets.shown(cache.path()).expect("shown");
    let read = read_now();
    assets.shown(cache.path()).expect("shown");
    assert_eq!(read_now(), read, "once settled, its digest is kept");
}

#[test]
fn a_file_added_or_removed_gives_the_new_assets_at_the_next_showing() {
    let (source, cache, assets) = settled();
    let old = assets.shown(cache.path()).expect("shown").name().clone();
    fs::write(source.path().join("init/lib/libinit.so.2"), b"kept beside").expect("write");
    let added = assets.shown(cache.path()).expect("shown").name().clone();
    assert_ne!(added, old);
    fs::remove_file(source.path().join("init/lib/libinit.so.2")).expect("remove");
    assert_eq!(
        assets.shown(cache.path()).expect("shown").name(),
        &old,
        "the files as they were make the assets they made"
    );
}

#[test]
fn assets_shown_by_a_vmm_before_an_upgrade_landed_are_not_what_a_later_take_carries_on_over() {
    let (source, cache, assets) = settled();
    // A spare showed the assets as they were, and its digest is kept.
    let before = assets.shown(cache.path()).expect("shown").name().clone();
    let read = read_now();
    assets.shown(cache.path()).expect("shown");
    assert_eq!(read_now(), read, "kept under the files' look");
    // The upgrade's files land: a library added beside, init replaced.
    fs::write(
        source.path().join("init/lib/libinit.so.20"),
        pattern(70_000, 9),
    )
    .expect("write");
    let new = source.path().join("init/.root.new");
    fs::write(&new, pattern(5000, 10)).expect("write");
    fs::rename(&new, source.path().join("init/root")).expect("rename");
    let after = assets.shown(cache.path()).expect("shown").name().clone();
    assert_ne!(
        after, before,
        "the take after the upgrade shows the new files"
    );
    let fresh = tempfile::tempdir().expect("a directory");
    assert_eq!(assets.shown(fresh.path()).expect("shown").name(), &after);
}

#[test]
fn a_digest_kept_under_another_scheme_s_look_is_never_found() {
    let (_source, cache, assets) = settled();
    let ours = Look::of(&assets.from).expect("a look");
    let theirs = look::Look::under_scheme(&assets.from, b"virtax assets erofs 0").expect("a look");
    assert_ne!(
        theirs, ours,
        "the same files, looked at by a build that digests them otherwise"
    );
    let again = look::Look::under_scheme(&assets.from, b"virtax assets erofs 0").expect("a look");
    assert!(theirs.remember(&again, cache.path(), &"0".repeat(64)));
    assert_eq!(
        theirs.remembered(cache.path()).as_deref(),
        Some("0".repeat(64).as_str())
    );
    assert_eq!(
        ours.remembered(cache.path()),
        None,
        "what the other build kept is not ours"
    );
    let shown = assets.shown(cache.path()).expect("shown");
    let fresh = tempfile::tempdir().expect("a directory");
    assert_eq!(
        shown.name(),
        assets.shown(fresh.path()).expect("shown").name()
    );
}

#[test]
fn files_whose_modification_time_is_in_the_future_settle_by_their_change_time() {
    let source = tempfile::tempdir().expect("a directory");
    sample(source.path());
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(365 * 24 * 3600);
    fs::File::options()
        .write(true)
        .open(source.path().join("init/root"))
        .expect("open")
        .set_modified(later)
        .expect("a time in the future, as an archive may set");
    std::thread::sleep(look::SETTLED + std::time::Duration::from_millis(50));
    let cache = tempfile::tempdir().expect("a directory");
    let assets = Assets {
        from: vec![source.path().to_path_buf()],
    };
    assets.shown(cache.path()).expect("shown");
    let read = read_now();
    assets.shown(cache.path()).expect("shown");
    assert_eq!(
        read_now(),
        read,
        "settled by its change time: its digest is kept"
    );
}

#[test]
fn assets_found_again_are_said_used_whatever_the_mount_does_with_access_times() {
    let (_source, cache, assets) = settled();
    let name = assets.shown(cache.path()).expect("shown").name().clone();
    let file = seen::kept(cache.path(), &name);
    let long_ago = std::time::SystemTime::now() - std::time::Duration::from_secs(30 * 24 * 3600);
    fs::File::open(&file)
        .expect("open")
        .set_times(
            fs::FileTimes::new()
                .set_modified(long_ago)
                .set_accessed(long_ago),
        )
        .expect("used long ago");
    assets.shown(cache.path()).expect("found again");
    let modified = fs::metadata(&file)
        .expect("metadata")
        .modified()
        .expect("a time");
    assert!(
        modified > std::time::SystemTime::now() - std::time::Duration::from_secs(60),
        "found again, it is said used now: {modified:?}"
    );
}

/// Whether the worker's sweep finds `path` mapped under `cache`: the very
/// function it asks, so that this test and the sweep cannot disagree.
fn mapped_here(cache: &Path, path: &Path) -> bool {
    let path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    seen::mapped_under(&cache.join(seen::SEEN)).contains(&path)
}

#[test]
fn the_file_the_gained_assets_are_kept_in_stays_mapped_while_they_are_named() {
    let source = tempfile::tempdir().expect("a directory");
    sample(source.path());
    let added = tempfile::tempdir().expect("a directory");
    let library = added.path().join("library");
    fs::write(&library, pattern(90_000, 6)).expect("written");
    // The cache reached through a link, as a directory moved to another disk
    // and linked back: the kernel prints its mappings resolved.
    let disk = tempfile::tempdir().expect("a directory");
    fs::create_dir_all(disk.path().join("moved")).expect("a directory");
    let linked = disk.path().join("vmm-assets");
    std::os::unix::fs::symlink(disk.path().join("moved"), &linked).expect("a link");
    let cache = linked.as_path();
    let mut shown = Assets {
        from: vec![source.path().to_path_buf()],
    }
    .shown(cache)
    .expect("the image is made");
    let (_, first) = shown.seen(cache).expect("seen");
    assert!(
        mapped_here(cache, &first),
        "the machine maps the file it was shown"
    );
    shown
        .gain(&library, &"init/0a1b2c".parse().expect("a place"))
        .expect("the library is gained");
    let (_, gained) = shown.seen(cache).expect("the gained image is kept");
    assert_ne!(gained, first);
    assert!(
        mapped_here(cache, &gained),
        "the file the gained assets are kept in is mapped, so the worker's sweep keeps it"
    );
    let (_, again) = shown.seen(cache).expect("seen again");
    assert_eq!(again, gained);
    drop(shown);
    assert!(!mapped_here(cache, &gained), "and let go with the assets");
}
