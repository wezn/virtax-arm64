//! Writes the log a replay on two architectures applies: the log of SEED at
//! the seventh rules raised to the eighth by its middle step
//! (`generated_raising_to_eighth`), each change length-delimited and
//! encoded, to OUT, as the `apply_log` example reads a log. Prints where the
//! raise is. Apply it at rules 7 with `apply_log` by an x86-64 build and by
//! an arm64 build: the outcomes and the chain must be the same byte for
//! byte, and the states the same by the `same` example.
//!
//! cargo run -p virtax-cluster --example eighth_log -- SEED STEPS OUT

#![allow(
    dead_code,
    reason = "the generator is shared with the tests, which use the rest of it"
)]

#[path = "../tests/same_state/generator.rs"]
mod generator;

use prost::Message;
use virtax_cluster::proto;
use virtax_machine::proto as model;

fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [seed, steps, out] = args.as_slice() else {
        return Err(std::io::Error::other("eighth_log SEED STEPS OUT"));
    };
    let seed: u64 = seed.parse().map_err(std::io::Error::other)?;
    let steps: usize = steps.parse().map_err(std::io::Error::other)?;
    let (changes, raised) = generator::generated_raising_to_eighth(seed, steps);
    let mut bytes = Vec::new();
    for change in &changes {
        change
            .encode_length_delimited(&mut bytes)
            .map_err(std::io::Error::other)?;
    }
    std::fs::write(out, bytes)?;
    println!(
        "{} changes, raised to the eighth rules at {raised}",
        changes.len()
    );
    Ok(())
}
