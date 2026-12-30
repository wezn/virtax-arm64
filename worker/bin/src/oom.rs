//! The worker's use of [`virtax_program::oom`]: what it starts for long is
//! set as it starts, and said once when it does not run at that.

pub use virtax_program::oom::{HOST_SERVICE, VMM, set_own};

/// Says once, for the process `pid` the worker has just started as `what`,
/// when it does not run at the `wanted` value: the kernel would not end it in
/// the order virtax sets when the host runs out of memory.
pub fn said(what: &str, pid: u32, wanted: &[u8]) {
    if let Some(found) = virtax_program::oom::unlike(pid, wanted) {
        tracing::warn!(
            pid,
            %found,
            wanted = %String::from_utf8_lossy(wanted),
            "{what} runs at oom_score_adj {found}, not {}: when the host runs out of memory the kernel does not end it in the order virtax sets",
            String::from_utf8_lossy(wanted)
        );
    }
}

#[cfg(test)]
mod tests;
