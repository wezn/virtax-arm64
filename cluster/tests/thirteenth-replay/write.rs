//! Run in the commit `make` is given, as its tests/thirteenth_replay_write.rs:
//! that build applies each log kept here, a change a line, and writes what
//! it came to, its chain and where it held, into the directory
//! VIRTAX_WRITE_THIRTEENTH_REPLAY names. The log is read as bytes, so the build
//! needs none of the kinds the log's later part names.

#![allow(deprecated, reason = "tests build and read agreed states whole")]
#![allow(dead_code, reason = "shared with the replay test")]

#[path = "same_state/adapter.rs"]
mod adapter;
#[path = "same_state/canonical.rs"]
mod canonical;
#[path = "ninth_replay/run.rs"]
mod run;

#[test]
fn the_kept_logs_are_applied_and_what_they_came_to_written() {
    let out = std::path::PathBuf::from(
        std::env::var_os("VIRTAX_WRITE_THIRTEENTH_REPLAY").expect("where to write is named"),
    );
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/thirteenth-replay");
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    let start = std::fs::read_to_string(here.join("starts")).expect("the starts are kept");
    for line in start.lines() {
        let (seed, bytes) = line.split_once(' ').expect("a seed and its start");
        let log: Vec<Vec<u8>> = std::fs::read_to_string(here.join(format!("seed-{seed}.log")))
            .expect("the log is kept")
            .lines()
            .map(run::unhex)
            .collect();
        let ran = run::run(&shape, &run::unhex(bytes), &log, |_, _, _| {});
        std::fs::write(out.join(format!("seed-{seed}.rules-12")), run::written(&ran))
            .expect("the run is written");
    }
}
