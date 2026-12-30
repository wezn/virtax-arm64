//! What the cluster's build id counts: the files that are built, and only
//! those.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

mod build_id {
    include!("../build_id.rs");
}

use build_id::{NAMED, NOT_BUILT, SOURCES, Uncounted, build_id, checkout, counted};

fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the cluster crate is in the repository")
        .to_path_buf()
}

#[test]
fn the_build_id_is_the_one_counted_from_the_repositorys_sources() {
    let (id, _) = build_id(&repository(), SOURCES, NAMED).expect("counted");
    assert_eq!(id, crate::BUILD);
    let counted = counted(&repository(), SOURCES, NAMED).expect("counted");
    assert_eq!(
        counted.not_by_git, None,
        "git names the files of this checkout"
    );
    let files = counted.files;
    assert!(
        files.iter().all(|path| {
            path.extension()
                .is_some_and(|extension| extension == "rs" || extension == "proto")
                || NAMED.contains(&path.to_string_lossy().as_ref())
        }),
        "{files:?}"
    );
}

/// A tree of one source of each kind and a script, under a directory.
fn tree() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("a directory");
    std::fs::create_dir_all(dir.path().join("crate/src/deeper")).expect("made");
    std::fs::create_dir_all(dir.path().join("crate/proto")).expect("made");
    std::fs::write(
        dir.path().join("crate/src/deeper/apply.rs"),
        "fn apply() {}\n",
    )
    .expect("written");
    std::fs::write(
        dir.path().join("crate/proto/change.proto"),
        "message Change {}\n",
    )
    .expect("written");
    std::fs::write(dir.path().join("crate/build.rs"), "fn main() {}\n").expect("written");
    dir
}

const TREE_SOURCES: &[&str] = &["crate/src", "crate/proto"];
const TREE_NAMED: &[&str] = &["crate/build.rs"];

fn id_of(dir: &Path) -> Result<String, Uncounted> {
    build_id(dir, TREE_SOURCES, TREE_NAMED).map(|(id, _)| id)
}

#[test]
fn a_file_that_is_not_built_does_not_change_the_id() {
    let dir = tree();
    let without = id_of(dir.path()).expect("counted");
    for licence in [
        "crate/proto/LICENSE",
        "crate/src/LICENSE",
        "crate/src/deeper/LICENSE",
    ] {
        std::fs::write(dir.path().join(licence), "a licence\n").expect("written");
        assert_eq!(
            id_of(dir.path()).expect("counted"),
            without,
            "{licence} present"
        );
    }
    assert!(NOT_BUILT.contains(&"LICENSE"));
}

#[test]
fn one_byte_of_a_source_or_a_script_changed_changes_the_id() {
    let dir = tree();
    let before = id_of(dir.path()).expect("counted");
    let mut seen = BTreeSet::from([before.clone()]);
    for file in [
        "crate/src/deeper/apply.rs",
        "crate/proto/change.proto",
        "crate/build.rs",
    ] {
        let path = dir.path().join(file);
        let kept = std::fs::read(&path).expect("read");
        let mut changed = kept.clone();
        changed[0] ^= 1;
        std::fs::write(&path, &changed).expect("written");
        let id = id_of(dir.path()).expect("counted");
        assert!(seen.insert(id), "{file}: one byte changed, the same id");
        std::fs::write(&path, &kept).expect("written");
        assert_eq!(
            id_of(dir.path()).expect("counted"),
            before,
            "{file} put back"
        );
    }
}

#[test]
fn a_source_moved_or_added_changes_the_id() {
    let dir = tree();
    let before = id_of(dir.path()).expect("counted");
    std::fs::rename(
        dir.path().join("crate/src/deeper/apply.rs"),
        dir.path().join("crate/src/apply.rs"),
    )
    .expect("moved");
    let moved = id_of(dir.path()).expect("counted");
    assert_ne!(moved, before, "a source moved");
    std::fs::write(dir.path().join("crate/src/empty.rs"), "").expect("written");
    assert_ne!(
        id_of(dir.path()).expect("counted"),
        moved,
        "an empty source added"
    );
}

/// No stray file fails a build or changes the id: a path with a hidden
/// component (judged before its extension, as emacs's lock `.#apply.rs`,
/// a dangling link), a symbolic link to a source or a directory (never
/// followed), and the leftovers of editors and patches.
#[test]
fn stray_files_do_not_change_the_id_nor_fail_it() {
    let dir = tree();
    let without = id_of(dir.path()).expect("counted");
    let at = |path: &str| dir.path().join(path);
    std::fs::create_dir_all(at("crate/src/.idea")).expect("made");
    std::fs::write(at("crate/src/.idea/workspace.xml"), "<project/>").expect("written");
    std::fs::write(at("crate/src/.idea/scratch.rs"), "fn idea() {}").expect("written");
    std::os::unix::fs::symlink("someone@host.4242:1", at("crate/src/deeper/.#apply.rs"))
        .expect("linked");
    std::os::unix::fs::symlink("deeper/apply.rs", at("crate/src/linked.rs")).expect("linked");
    std::os::unix::fs::symlink("deeper", at("crate/src/linked_dir")).expect("linked");
    for left in [
        "crate/src/deeper/#apply.rs#",
        "crate/src/deeper/apply.rs~",
        "crate/src/deeper/apply.rs.orig",
        "crate/src/deeper/apply.rs.rej",
        "crate/src/deeper/apply.rs.bak",
        "crate/src/deeper/.apply.rs.swp",
        "crate/proto/change.proto.swp",
        "crate/proto/change.proto.orig",
    ] {
        std::fs::write(at(left), "left behind\n").expect("written");
    }
    assert_eq!(id_of(dir.path()).expect("counted"), without);
    std::fs::write(at("crate/src/deeper/table.json"), "{}").expect("written");
    assert_eq!(
        id_of(dir.path()),
        Err(Uncounted::Unknown("crate/src/deeper/table.json".to_owned())),
        "a file of another kind is still refused"
    );
}

fn git(dir: &Path, args: &[&str]) {
    let status = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .status()
        .expect("git runs");
    assert!(status.success(), "git {args:?}");
}

/// In a git checkout the id counts the files git names: a scratch source
/// not checked in, and a file of another kind not checked in, leave it as
/// it is; once added, the source changes it. Outside a checkout the same
/// scratch source on disk is counted.
#[test]
fn in_a_checkout_only_what_git_names_is_counted() {
    let dir = tree();
    let walked = id_of(dir.path()).expect("counted");
    git(dir.path(), &["init", "-q"]);
    git(dir.path(), &["add", "-A"]);
    assert!(checkout(dir.path()));
    let checked_in = id_of(dir.path()).expect("counted");
    assert_eq!(
        checked_in, walked,
        "the same files, named by git or found on disk"
    );
    std::fs::write(dir.path().join("crate/src/scratch.rs"), "fn scratch() {}\n").expect("written");
    std::fs::write(dir.path().join("crate/src/notes.json"), "{}").expect("written");
    assert_eq!(
        id_of(dir.path()).expect("counted"),
        checked_in,
        "nothing not checked in counts"
    );
    git(dir.path(), &["add", "crate/src/scratch.rs"]);
    let added = id_of(dir.path()).expect("counted");
    assert_ne!(added, checked_in, "the scratch source, added, counts");
    std::fs::remove_dir_all(dir.path().join(".git")).expect("removed");
    std::fs::remove_file(dir.path().join("crate/src/notes.json")).expect("removed");
    assert_eq!(
        id_of(dir.path()).expect("counted"),
        added,
        "outside a checkout, what is on disk"
    );
}

#[test]
fn a_file_of_another_kind_under_the_sources_is_refused_in_words() {
    let dir = tree();
    std::fs::write(dir.path().join("crate/src/deeper/table.json"), "{}").expect("written");
    let Err(refused) = id_of(dir.path()) else {
        panic!("counted");
    };
    assert_eq!(
        refused,
        Uncounted::Unknown("crate/src/deeper/table.json".to_owned())
    );
    assert!(refused.to_string().contains("NOT_BUILT"), "{refused}");
}

/// The features the cluster's sources are built with do not change how a
/// change is applied, so the id need not count them:
/// - `from-rest`, `rules-five`, `keeper-rig` and `rules-at` only add
///   functions, for the tests and tools (`put_again`, `into_rest`, `raised`,
///   `start_applying`) and the power-cut rig's seeded fault in the keeper: a
///   build without the feature cannot call them, so no path a node applies
///   by can;
/// - `apply-held` adds a wait before a node applies an entry, while a test
///   holds it (`apply_held::hold`): the entry applied, and what it writes,
///   are the same, only later;
/// - `counted` and `telemetry` also swap an implementation, under
///   `cfg(not(..))`: counting reads and writes for the tests that hold them
///   against a no-op, tracing against none; neither changes what is
///   written.
///
/// A source that names another feature fails here, so that whether the id
/// must count it is decided.
#[test]
fn the_sources_name_only_features_that_do_not_change_how_a_change_is_applied() {
    const KNOWN: &[&str] = &[
        "from-rest",
        "rules-five",
        "keeper-rig",
        "rules-at",
        "apply-held",
        "counted",
        "telemetry",
        "proposals-said",
    ];
    let root = repository();
    let mut named = BTreeSet::new();
    for path in counted(&root, SOURCES, NAMED).expect("counted").files {
        let text = std::fs::read_to_string(root.join(&path)).expect("read");
        for (at, _) in text.match_indices("feature = \"") {
            let rest = &text[at + "feature = \"".len()..];
            let name = &rest[..rest.find('"').expect("a closing quote")];
            named.insert((name.to_owned(), path.display().to_string()));
        }
    }
    let unknown: Vec<_> = named
        .iter()
        .filter(|(name, _)| !KNOWN.contains(&name.as_str()))
        .collect();
    assert!(unknown.is_empty(), "{unknown:?}");
}
