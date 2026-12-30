//! The assets a running machine's vmm names, kept by the worker's sweep
//! whatever its budget and its disk: a capture, a hibernation or a move of
//! the machine reads that file.

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn assets_a_vmm_names_stay_through_a_sweep_past_any_budget_and_the_machine_hibernates_and_wakes()
 {
    let staged = Staged::up(56).await;
    staged.machine("mch-named", SMALL).await;
    let named = crate::seen_kept::named_by_vmms(&staged.directory.path().join("vmm")).await;
    assert!(named.unanswered.is_empty(), "{named:?}");
    let [file] = named.files.iter().collect::<Vec<_>>()[..] else {
        panic!("the machine's vmm names one file: {named:?}");
    };
    let file = file.clone();
    let cache = file
        .parent()
        .and_then(Path::parent)
        .expect("the file is in a cache's seen/")
        .to_path_buf();
    // Used long ago, as a gained file is that no process maps, past the
    // budget and on a disk said short of room.
    let long_ago = std::time::SystemTime::now() - Duration::from_secs(3600);
    std::fs::File::open(&file)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new()
                .set_accessed(long_ago)
                .set_modified(long_ago),
        )
        .unwrap();
    let swept = crate::seen_kept::pass(&cache, None, &named, 0, &|| Some(0));
    assert!(!swept.removed.contains(&file), "{swept:?}");
    assert!(file.exists(), "the file its vmm names stays");
    staged.hibernate("mch-named").await;
    staged
        .until_phase("mch-named", model::Phase::Hibernated)
        .await;
    staged.wake_and_compare("mch-named").await;
    std::fs::File::open(&file)
        .unwrap()
        .set_times(
            std::fs::FileTimes::new()
                .set_accessed(long_ago)
                .set_modified(long_ago),
        )
        .unwrap();
    let without = crate::seen_kept::sweep(
        &cache,
        &BTreeSet::new(),
        0,
        std::time::SystemTime::now(),
        &|| Some(0),
    );
    assert!(
        without.removed.contains(&file),
        "and only because its vmm names it: unnamed, it would go"
    );
    staged.down().await;
}
