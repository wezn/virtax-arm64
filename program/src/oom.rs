//! What the kernel ends first when a host runs out of memory. Every unit of
//! virtax runs at -900, ended only when nothing else is left, and a child
//! inherits its parent's value: so what virtax starts for long, and what it
//! starts whose memory grows with what it is given, is set as it starts,
//! before it runs anything of its own.

/// A machine's vmm: ended before any other program of the host, so that one
/// machine is lost, never what every machine depends on.
pub const VMM: &[u8] = b"500";

/// A host service: the user's program, ended as any program of the host is.
pub const HOST_SERVICE: &[u8] = b"0";

/// A tool a disk is made with (e2fsck, resize2fs, mke2fs), whose memory grows
/// with the file system: ended as any program of the host is.
pub const TOOL: &[u8] = b"0";

/// Sets this process's own `oom_score_adj` to `score`, with nothing but
/// `open`, `write` and `close`, so that it may run between fork and exec:
/// async-signal-safe, as it allocates nothing and takes no lock. Raising it
/// needs no privilege; a process whose /proc cannot be written is left as it
/// was, as starting it matters more, and its starter says so ([`of`]).
pub fn set_own(score: &[u8]) {
    // SAFETY: the path is NUL-terminated and static; the buffer is live for
    // the call and of the length given.
    unsafe {
        let fd = libc::open(
            c"/proc/self/oom_score_adj".as_ptr(),
            libc::O_WRONLY | libc::O_CLOEXEC,
        );
        if fd >= 0 {
            let _ = libc::write(fd, score.as_ptr().cast(), score.len());
            libc::close(fd);
        }
    }
}

/// The `oom_score_adj` the process `pid` runs at, or nothing once it has
/// ended or when /proc cannot be read.
pub fn of(pid: u32) -> Option<String> {
    std::fs::read_to_string(format!("/proc/{pid}/oom_score_adj"))
        .ok()
        .map(|said| said.trim().to_owned())
}

/// What the process `pid` runs at when that is not `wanted`: nothing when it
/// is, or when it can no longer be read.
pub fn unlike(pid: u32, wanted: &[u8]) -> Option<String> {
    of(pid).filter(|found| found.as_bytes() != wanted)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A process that runs at another value than the one wanted is told by
    /// what it runs at; one that runs at it, or has ended, by nothing.
    #[test]
    fn what_a_process_runs_at_is_told_only_when_it_is_not_what_was_wanted() {
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("a process");
        let at = of(child.id()).expect("it runs");
        assert_eq!(unlike(child.id(), at.as_bytes()), None);
        assert_eq!(unlike(child.id(), b"999").as_deref(), Some(at.as_str()));
        child.kill().expect("it ends");
        child.wait().expect("it is gone");
        assert_eq!(unlike(child.id(), b"999"), None);
    }
}
