//! What keeps a test that changes the host it runs on (its routes, addresses,
//! links, mounts or hostname) off any host but one made for it.
//!
//! Such a test is ignored and run by a parent test inside namespaces of its
//! own (`unshare --map-root-user --net`, `--mount`, `--uts`): the parent runs
//! it through [`command`], which tells it which namespaces it left. Run any
//! other way (`--ignored` as root on a developer's machine or an agent's), it
//! would change that machine itself: [`refuse_on_this_host`] fails it before
//! it changes anything. Inside a machine made to be thrown away, the variable
//! [`IN_A_MACHINE`] says so, and it runs.

use std::path::Path;
use std::process::Command;

/// A namespace a test may change, as `/proc/self/ns` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Namespace {
    Net,
    Mount,
    Uts,
}

impl Namespace {
    const fn name(self) -> &'static str {
        match self {
            Self::Net => "net",
            Self::Mount => "mnt",
            Self::Uts => "uts",
        }
    }

    fn variable(self) -> String {
        format!("VIRTAX_INIT_TEST_LEFT_{}", self.name().to_uppercase())
    }

    /// This process's namespace of this kind, as the kernel names it.
    fn here(self) -> Option<String> {
        std::fs::read_link(Path::new("/proc/self/ns").join(self.name()))
            .ok()
            .map(|link| link.to_string_lossy().into_owned())
    }
}

/// Set, to anything, only inside a machine made to be thrown away: there a
/// test that changes the host it runs on may run as it is.
pub const IN_A_MACHINE: &str = "VIRTAX_INIT_TEST_IN_A_MACHINE";

/// `program` (a wrapper such as `unshare` with its arguments, then this
/// test's own program), told which of this process's namespaces of `kinds`
/// it leaves, so that the test it runs knows it is away from them.
pub fn command(program: &str, kinds: &[Namespace]) -> Command {
    let mut command = Command::new(program);
    for kind in kinds {
        if let Some(here) = kind.here() {
            command.env(kind.variable(), here);
        }
    }
    command
}

/// Fails the test unless it runs away from this host in each of `kinds`: in
/// a namespace other than the one its parent left, or inside a machine made
/// to be thrown away. Called first, before the test changes anything.
pub fn refuse_on_this_host(kinds: &[Namespace]) {
    if std::env::var_os(IN_A_MACHINE).is_some() {
        return;
    }
    for kind in kinds {
        let left = std::env::var(kind.variable()).ok();
        let here = kind.here();
        assert!(
            away(left.as_deref(), here.as_deref()),
            "not inside a machine: this test would change this host ({} namespace {}); its parent test runs it in one of its own",
            kind.name(),
            here.as_deref().unwrap_or("unknown"),
        );
    }
}

/// Whether a process is away from the namespace its parent `left`, being in
/// `here`: both known, and not the same.
fn away(left: Option<&str>, here: Option<&str>) -> bool {
    left.zip(here).is_some_and(|(left, here)| left != here)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_test_is_away_only_in_a_namespace_other_than_the_one_its_parent_left() {
        assert!(away(Some("net:[1]"), Some("net:[2]")));
        assert!(!away(Some("net:[1]"), Some("net:[1]")), "its parent's own");
        assert!(
            !away(None, Some("net:[1]")),
            "run by nothing that made it one"
        );
        assert!(!away(Some("net:[1]"), None));
    }

    #[test]
    fn a_test_run_on_this_host_by_nothing_that_made_it_a_namespace_is_refused() {
        if std::env::var_os(IN_A_MACHINE).is_some() {
            return;
        }
        let refused = std::panic::catch_unwind(|| refuse_on_this_host(&[Namespace::Net]));
        assert!(refused.is_err());
    }
}
