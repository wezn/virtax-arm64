//! Assets are checked against their name where they are made from the pool
//! and where a file already on a worker is first used; a keep checks nothing
//! of the name: what it puts in the pool is never used without that check.

use super::*;
use virtax_storage::engine::SeenFile;

fn named(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Every file under `dir` whose name is `name`.
fn found(dir: &std::path::Path, name: &str) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.file_name().is_some_and(|file| file == name) {
                found.push(path);
            }
        }
    }
    found
}

/// A point kept with a seen file that does not hold what its name says is
/// kept, the name not hashed at the keep; fetched with its assets on a worker
/// that has no file of that name, it is refused where the assets would be
/// made from the pool, and no file of that name is made there.
#[test]
fn a_state_kept_with_misnamed_assets_is_refused_where_they_are_made_from_the_pool() {
    let place = Place::small();
    let point = PointId::from("p-misnamed");
    let state = pattern(81, 64 * 1024);
    let mut assets = vec![0; 4 * MIB as usize];
    assets[..MIB as usize].copy_from_slice(&pattern(82, MIB as usize));
    let file = place.dir.path().join("taken-on.assets");
    std::fs::write(&file, &assets).expect("the assets");
    let mut other = assets.clone();
    other[0] ^= 1;
    let name = named(&other);
    let keeping = place.worker("worker-0");
    keeping
        .keep_state_seeing(
            &point,
            &state,
            Some(&SeenFile {
                assets: name.clone(),
                file,
            }),
        )
        .expect("kept: the keep does not hash the name");
    let _ = keeping.stop();

    let fetching = place.worker("worker-1");
    let refused = fetching
        .fetch_state_seeing(&point, true)
        .expect_err("assets that are not their name are never made as it");
    assert!(
        refused
            .to_string()
            .contains("do not hold what their name says"),
        "it says why: {refused}"
    );
    assert_eq!(
        found(place.dir.path(), &format!("{name}.assets")),
        Vec::<std::path::PathBuf>::new(),
        "no file of that name is made"
    );
    let state_alone = fetching
        .fetch_state(&point)
        .expect("the state itself is read");
    assert_eq!(state_alone, state);
    let _ = fetching.stop();
}
