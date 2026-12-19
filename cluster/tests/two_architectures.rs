//! The log a cluster of x86-64 and arm64 nodes applies through the raise to
//! the eighth rules leaves, after every change, the same outcome and the same
//! state on either architecture. The log of each seed, at the seventh rules
//! raised to the eighth by its middle step (`generated_raising_to_eighth`),
//! is applied as `same_state` applies one, and the first four bytes of the
//! chain of digests over each change's outcome and the whole state it left,
//! written out in one fixed way (`canonical`), are kept in
//! two-architectures/seed-N, a line each. A build of either architecture
//! must leave that very chain, so a difference is found at the change that
//! made it, by whichever architecture's run it is.
//!
//! A change to the generator or to what a change does changes the chain:
//! the fixtures are then written again, by this test run with
//! VIRTAX_WRITE_TWO_ARCHITECTURES set, on one architecture; the other's run
//! is what shows them right.

#![allow(deprecated, reason = "tests build and read agreed states whole")]
#![allow(
    dead_code,
    reason = "the generator and the adapter are shared with same_state, which uses the rest of them"
)]

#[path = "same_state/adapter.rs"]
mod adapter;
#[path = "same_state/canonical.rs"]
mod canonical;
#[path = "same_state/generator.rs"]
mod generator;

use sha2::{Digest, Sha256};
use virtax_cluster::apply::Outcome;
use virtax_cluster::proto;
use virtax_machine::proto as model;

const SEEDS: [u64; 2] = [3, 8];
const STEPS: usize = 300;
const WRITE: &str = "VIRTAX_WRITE_TWO_ARCHITECTURES";

/// The first four bytes of the chain after each change of the log of `seed`,
/// in hex, a line each, and where the raise is.
fn marks(shape: &canonical::Shape, seed: u64) -> (String, usize) {
    let (changes, raised) = generator::generated_raising_to_eighth(seed, STEPS);
    let mut state = adapter::hold_whole(&generator::start(7, seed));
    let mut chain = [0u8; 32];
    let mut marks = String::new();
    for change in changes {
        let mut next = Sha256::new();
        next.update(chain);
        match adapter::apply(&mut state, change) {
            Outcome::Done(answer) => {
                next.update(b"done");
                next.update(answer.type_name.as_bytes());
                next.update(canonical::canonical_message(
                    shape,
                    &answer.type_name,
                    &answer.bytes,
                ));
            }
            Outcome::Refused(refusal) => {
                next.update(b"refused");
                next.update(refusal.reason.as_bytes());
                next.update(refusal.detail_type.as_bytes());
                next.update(canonical::canonical_message(
                    shape,
                    &refusal.detail_type,
                    &refusal.detail,
                ));
            }
        }
        next.update(canonical::canonical(shape, &adapter::whole(&state)));
        chain = next.finalize().into();
        for byte in &chain[..4] {
            marks.push_str(&format!("{byte:02x}"));
        }
        marks.push('\n');
    }
    (marks, raised)
}

#[test]
fn the_log_raised_to_the_eighth_rules_leaves_the_same_chain_on_either_architecture() {
    let pool = canonical::descriptors();
    let shape = canonical::Shape::of(&pool);
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/two-architectures");
    let writing = std::env::var_os(WRITE).is_some();
    let mut differ = Vec::new();
    for seed in SEEDS {
        let (marks, raised) = marks(&shape, seed);
        assert!(raised > 0, "the log of seed {seed} raises the rules");
        let fixture = here.join(format!("seed-{seed}"));
        if writing {
            std::fs::write(&fixture, &marks).expect("the fixture is written");
            continue;
        }
        let kept = std::fs::read_to_string(&fixture).expect("the fixture is there");
        if let Some((at, (ours, theirs))) = marks
            .lines()
            .zip(kept.lines())
            .enumerate()
            .find(|(_, (ours, theirs))| ours != theirs)
        {
            differ.push(format!(
                "seed {seed}: change {at} (the raise is at {raised}) leaves {ours}, the fixture {theirs}"
            ));
        } else if marks.lines().count() != kept.lines().count() {
            differ.push(format!(
                "seed {seed}: {} changes, the fixture {}",
                marks.lines().count(),
                kept.lines().count()
            ));
        }
    }
    assert!(
        differ.is_empty(),
        "on {}, not the chain the fixtures keep (written again with {WRITE} set when the log or what a change does changed):\n{}",
        std::env::consts::ARCH,
        differ.join("\n")
    );
}
