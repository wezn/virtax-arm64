//! A machine moves only to a worker whose processors can show it all that
//! its own show it where it runs: one that cannot says so at once, and the
//! move ends before the machine is held still.

use virtax_vmm::vm::arch::Shown;

use super::handover::{Handed, hand_over_ending, hand_over_named};
use super::*;

/// What processors show, in this architecture's words: x86-64's cpuid
/// leaves, arm64's ID registers. The same cases in each: what the moving
/// machine is shown, a worker that shows less, one that shows more, what the
/// one that shows less lacks and what it does not, and a form this worker
/// cannot read.
#[cfg(not(target_arch = "aarch64"))]
mod words {
    pub const SHOWN: &str =
        "leaf 0x7.0 Ebx 0x1, leaf 0x7.0 Ecx 0x80, leaf 0x80000008.0 Ebx 0x100000";
    pub const LESS: &str = "leaf 0x7.0 Ebx 0xffffffff, leaf 0x80000008.0 Ebx 0x1";
    pub const MORE: &str =
        "leaf 0x7.0 Ebx 0xffffffff, leaf 0x7.0 Ecx 0xffffffff, leaf 0x80000008.0 Ebx 0xffffffff";
    pub const LACKING: [&str; 2] = [
        "leaf 0x7.0 Ecx 0x80 (bit 7)",
        "leaf 0x80000008.0 Ebx 0x100000 (bit 20)",
    ];
    pub const NOT_LACKING: &str = "Ebx 0x1 ";
    pub const UNREADABLE: &str = "leaf 0x7.0 Ecx 0x80 avx512f";
}

#[cfg(target_arch = "aarch64")]
mod words {
    pub const SHOWN: &str = "ID_AA64ISAR0_EL1 0x10, ID_AA64ISAR1_EL1 0x1, ID_AA64MMFR2_EL1 0x100";
    pub const LESS: &str = "ID_AA64ISAR0_EL1 0x0, ID_AA64ISAR1_EL1 0x1, ID_AA64MMFR2_EL1 0x0";
    pub const MORE: &str = "ID_AA64ISAR0_EL1 0x20, ID_AA64ISAR1_EL1 0x2, ID_AA64MMFR2_EL1 0x200";
    pub const LACKING: [&str; 2] = [
        "ID_AA64ISAR0_EL1 bits 4..7 0x1 (this host has 0x0)",
        "ID_AA64MMFR2_EL1 bits 8..11 0x1 (this host has 0x0)",
    ];
    pub const NOT_LACKING: &str = "ID_AA64ISAR1_EL1";
    pub const UNREADABLE: &str = "ID_AA64ISAR0_EL1 0x10 aes";
}

/// What the moving machine's processors show it where it runs.
const SHOWN: &str = words::SHOWN;

/// What worker-1's processors can show a machine, for a machine named so:
/// less than [`SHOWN`], the same, or more. `None` for every other machine,
/// whose worker-1 does not know and so compares nothing.
pub(super) fn here_for(machine: &str) -> Option<Shown> {
    let here = if machine.contains("shows-less") {
        words::LESS
    } else if machine.contains("shows-same") {
        SHOWN
    } else if machine.contains("shows-more") {
        words::MORE
    } else {
        return None;
    };
    Some(here.parse().expect("what a host shows reads"))
}

/// The MSRs worker-1's KVM takes, for a machine named so: all those the
/// moving machine's state carries, or all but one. `None` for every other
/// machine, whose MSRs worker-1 does not compare.
pub(super) fn msrs_for(machine: &str) -> Option<Vec<u32>> {
    if machine.contains("msrs-lacking") {
        Some(vec![0x10, 0x174])
    } else if machine.contains("msrs-all") {
        Some(vec![0x10, 0x174, 0x1db, 0x1dc])
    } else {
        None
    }
}

/// The MSRs the moving machine's state carries where it runs.
const CARRIED: [u32; 3] = [0x10, 0x1db, 0x1dc];

fn built(shown: &str) -> vmm::AsBuilt {
    vmm::AsBuilt {
        memory: 64 * MIB,
        room_cpus: 1,
        room_memory: 64 * MIB,
        queues: 1,
        present: vec![0],
        reporting: true,
        blocks: vec![vmm::BlockQueues {
            name: "root".into(),
            queues: 1,
        }],
        shown: shown.to_owned(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_worker_whose_processors_show_less_refuses_the_machine_at_once_and_it_is_never_held_still()
 {
    let Handed {
        expected,
        comings,
        redirects,
        stayed,
        took,
        pauses,
        state,
        ..
    } = hand_over_ending("shows-less", Some(built(SHOWN)), "worker-0").await;
    assert!(
        expected.is_empty(),
        "worker-1 keeps nothing for the machine: {expected:?}"
    );
    assert_eq!(pauses, 0, "the machine is never held still");
    assert!(
        !CHUNKS
            .lock()
            .unwrap()
            .iter()
            .any(|(machine, _)| machine == "shows-less"),
        "nothing of its memory is sent"
    );
    assert!(
        comings.is_empty() && redirects.is_empty(),
        "nothing else of it is sent: {comings:?} {redirects:?}"
    );
    assert!(
        state.points.is_empty(),
        "it is not tried the longer way, through a point: {:?}",
        state.points.keys().collect::<Vec<_>>()
    );
    let [why] = stayed.as_slice() else {
        panic!("the move ends once, and says why: {stayed:?}");
    };
    for named in [
        "worker-1 can never run the machine",
        words::LACKING[0],
        words::LACKING[1],
    ] {
        assert!(
            why.contains(named),
            "it names the worker and what it lacks ({named}): {why}"
        );
    }
    assert!(
        !why.contains(words::NOT_LACKING),
        "what worker-1 can show is not named: {why}"
    );
    assert!(
        took < crate::work::REACHING,
        "a worker that can never run the machine is not asked again: the move ended after {took:?}"
    );
    let machine = &state.machines[&MachineId::from("shows-less")];
    assert_eq!(machine.on, Some("worker-0".into()));
    assert_eq!(machine.moving, None);
}

#[tokio::test]
async fn a_worker_whose_processors_show_as_much_or_more_takes_the_machine() {
    for name in ["shows-same", "shows-more"] {
        let Handed {
            expected, pauses, ..
        } = hand_over_named(name, Some(built(SHOWN))).await;
        let [Some(said)] = expected.as_slice() else {
            panic!("{name}: worker-1 expects the machine once: {expected:?}");
        };
        assert_eq!(
            said.shown, SHOWN,
            "{name}: it is told what the machine is shown"
        );
        assert!(
            pauses > 0,
            "{name}: the machine moves, held still at the end"
        );
    }
}

/// A worker whose KVM does not take an MSR the machine's state carries
/// takes the machine all the same: what the state carries is the host's
/// list, not the machine's, and an MSR left at its reset value is left out
/// of the restore, whose answer decides.
#[tokio::test]
async fn a_worker_whose_kvm_lacks_an_msr_the_machine_carries_takes_it_and_its_restore_decides() {
    let Handed { expected, .. } = hand_over_named(
        "msrs-lacking",
        Some(vmm::AsBuilt {
            msrs: CARRIED.to_vec(),
            ..built("")
        }),
    )
    .await;
    assert_eq!(expected.len(), 1, "worker-1 expects it: {expected:?}");
}

/// A worker whose KVM takes every MSR the machine's state carries takes it.
#[tokio::test]
async fn a_worker_whose_kvm_takes_every_msr_the_machine_carries_takes_it() {
    let Handed { expected, .. } = hand_over_named(
        "msrs-all",
        Some(vmm::AsBuilt {
            msrs: CARRIED.to_vec(),
            ..built("")
        }),
    )
    .await;
    assert_eq!(expected.len(), 1, "worker-1 expects it: {expected:?}");
}

/// A vmm of a build before says nothing of the MSRs: nothing is compared, and
/// the restore decides, as before.
#[tokio::test]
async fn a_machine_whose_vmm_does_not_say_its_msrs_moves_as_before() {
    let Handed { expected, .. } = hand_over_named("msrs-lacking-unsaid", Some(built(""))).await;
    assert_eq!(expected.len(), 1, "worker-1 expects it: {expected:?}");
}

/// A worker of a build before says nothing of what the machine is shown:
/// then nothing is compared, and the move goes as it went before.
#[tokio::test]
async fn a_machine_whose_worker_does_not_say_what_it_is_shown_moves_as_before() {
    let Handed { expected, .. } = hand_over_named("shows-less-unsaid", Some(built(""))).await;
    assert_eq!(
        expected.len(),
        1,
        "worker-1 expects it though its processors show less: {expected:?}"
    );
}

/// A worker of a later build may say what the machine is shown in a form this
/// one cannot read: it is not compared, and the restore decides.
#[tokio::test]
async fn a_machine_whose_shown_this_worker_cannot_read_moves_and_its_restore_decides() {
    let Handed { expected, .. } =
        hand_over_named("shows-less-unread", Some(built(words::UNREADABLE))).await;
    assert_eq!(
        expected.len(),
        1,
        "worker-1 expects it though its processors show less: {expected:?}"
    );
}

/// A worker of a build before reads an expect that says what the machine is
/// shown as one that does not: the field is new, and skipped by it.
#[test]
fn a_worker_of_a_build_before_reads_what_the_machine_is_shown_as_nothing() {
    use prost::Message;

    #[derive(Clone, PartialEq, prost::Message)]
    struct Before {
        #[prost(uint64, tag = "1")]
        memory: u64,
        #[prost(uint32, tag = "4")]
        queues: u32,
        #[prost(optional, string, tag = "8")]
        assets: Option<String>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct ExpectBefore {
        #[prost(string, tag = "1")]
        machine: String,
        #[prost(message, optional, tag = "3")]
        built: Option<Before>,
    }
    let sent = crate::proto::ExpectRequest {
        machine: "m".into(),
        built: Some(vmm::AsBuilt {
            assets: Some("a".into()),
            ..built(SHOWN)
        }),
        ..Default::default()
    };
    let read = ExpectBefore::decode(sent.encode_to_vec().as_slice()).expect("it reads");
    assert_eq!(
        read,
        ExpectBefore {
            machine: "m".into(),
            built: Some(Before {
                memory: 64 * MIB,
                queues: 1,
                assets: Some("a".into()),
            }),
        }
    );
}

/// A worker whose processors cannot show the machine what it is shown says so
/// at the Expect, and is not asked again in that run of the machine: a
/// second move to it, as a drain that picks it again asks, is called off at
/// once, holding nothing.
#[tokio::test]
async fn a_second_move_to_a_worker_whose_processors_show_less_is_called_off_at_once() {
    let handed = hand_over_ending("shows-less-moved-again", Some(built(SHOWN)), "worker-0").await;
    let (pauses_before, _, took) = handed.twice.expect("moved twice");
    assert_eq!(handed.pauses, pauses_before, "never held still");
    assert!(
        took < Duration::from_secs(2),
        "called off at once: {took:?}"
    );
    let [.., last] = handed.stayed.as_slice() else {
        panic!("the moves end, each saying why: {:?}", handed.stayed);
    };
    assert!(
        last.contains("worker-1 can never run the machine, as it said before in this run of it"),
        "{last}"
    );
}
