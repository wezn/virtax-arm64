pub mod proto {
    tonic::include_proto!("virtax.vmm");

    pub const METHODS: &[(&str, &[&str])] = include!(concat!(env!("OUT_DIR"), "/methods.rs"));

    pub mod saved {
        tonic::include_proto!("virtax.vmm.saved");
    }
}

pub mod assets;
pub mod call;
pub mod fitting;
#[cfg(test)]
mod lacking;
pub mod orders;
pub mod saved;
pub mod storage;
pub mod vm;

pub use proto::*;

/// How long the vmm, once it stops serving, waits for its last telemetry to be flushed and closed.
pub const CLOSING: std::time::Duration = std::time::Duration::from_secs(3);
/// How long it then waits for its telemetry providers to shut down; skipped when the close did not end in time,
/// since its flush is what hung.
pub const SHUTTING: std::time::Duration = std::time::Duration::from_secs(2);
/// How long its runtime's end waits for work still running: a blocking task that never ends (a flush whose answer
/// needed the runtime's own workers) must not keep the process from exiting.
pub const ENDING: std::time::Duration = std::time::Duration::from_secs(1);
/// The longest the vmm takes to exit once it stops serving: CLOSING + SHUTTING + ENDING, 6 s. The worker kills a vmm
/// that has not exited after its own ENDING (10 s), and asserts that this stays below it.
pub const STOPS_WITHIN: std::time::Duration =
    std::time::Duration::from_secs(CLOSING.as_secs() + SHUTTING.as_secs() + ENDING.as_secs());
