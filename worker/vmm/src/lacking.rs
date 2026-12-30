//! A test that needs what its host cannot give (a vhost-net device, a tap
//! named to it, a clocksource) says so, and ends without failing: on standard
//! error, and as one line in the file VIRTAX_CHECK_SKIPPED names, so that
//! ./check counts it apart from the tests that ran.

use std::io::Write;
use std::path::Path;

/// Says that the running test lacks `what`, in one line beginning `LACKING`.
pub(crate) fn lacks(what: &str) {
    let thread = std::thread::current();
    let test = thread.name().unwrap_or("a test");
    let line = format!("LACKING {test}: {what}\n");
    eprint!("{line}");
    if let Ok(file) = std::env::var("VIRTAX_CHECK_SKIPPED") {
        // Opened, never made: root may not make a file of another user's in
        // /tmp (protected_regular), and ./check makes it. One write, whole:
        // tests run side by side.
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .append(true)
            .open(Path::new(&file))
        {
            drop(file.write_all(line.as_bytes()));
        }
    }
}

/// Whether this host has a vhost-net device; said when it has none.
pub(crate) fn vhost_net() -> bool {
    let here = Path::new(crate::vm::virtio::net::VHOST_NET).exists();
    if !here {
        lacks("this host has no /dev/vhost-net (no vhost_net module)");
    }
    here
}

/// The value of the variable `name`; said when it is not set.
pub(crate) fn given(name: &str) -> Option<String> {
    let value = std::env::var(name).ok();
    if value.is_none() {
        lacks(&format!("{name} is not set"));
    }
    value
}
