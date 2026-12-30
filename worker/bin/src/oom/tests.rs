use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

use crate::vmm::{Processes, Program};

/// What a file holds once it holds a line, within a few seconds.
fn read_when_written(path: &std::path::Path) -> String {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(text) = std::fs::read_to_string(path)
            && text.ends_with('\n')
        {
            return text.trim().to_owned();
        }
        assert!(
            Instant::now() < until,
            "{} is never written",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A vmm the worker starts is the first the kernel ends when the host runs out
/// of memory, whatever the worker itself is set to: the spare ones the worker
/// starts ahead of time start the same way.
#[tokio::test]
async fn a_vmm_the_worker_starts_is_ended_before_anything_else() {
    let directory = tempfile::tempdir().expect("a directory");
    let program = directory.path().join("virtax-vmm");
    std::fs::write(
        &program,
        "#!/bin/sh\n[ \"$1\" = --orders ] || exit 1\ncat /proc/self/oom_score_adj > \"$2.score\"\n",
    )
    .expect("the stand-in");
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).expect("its mode");
    let socket = directory.path().join("vmm-1.sock");
    Program {
        program,
        blocks: directory.path().join("blocks.sock"),
        assets: None,
    }
    .spawn(&socket)
    .expect("the vmm starts");
    assert_eq!(
        read_when_written(&socket.with_extension("sock.score")),
        "500"
    );
}
