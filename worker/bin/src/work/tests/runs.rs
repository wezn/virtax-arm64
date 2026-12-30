//! What a worker answers when asked whether it runs a machine (Reach.Runs),
//! and that a machine it said it does not run is never started behind the
//! cluster's back.

use super::overtaken::holders;
use super::*;
use crate::work::runs::{self as runs_here, Answer};

/// A machine whose guest has run here since it came is said to run here; one
/// with no vmm here is said not to.
#[tokio::test]
async fn a_machine_that_ran_here_runs_and_one_with_no_vmm_does_not() {
    let bench = Bench::new().await;
    bench.create("runs-ran", "10.64.0.3").await;
    want(&bench.local, phase_of("runs-ran", Phase::Running)).await;
    assert_eq!(
        runs_here::answer(&bench.runs, &MachineId::from("runs-ran"), None, false),
        Answer::Runs
    );
    assert_eq!(
        runs_here::answer(&bench.runs, &MachineId::from("runs-nowhere"), None, false),
        Answer::DoesNot
    );
    bench.end().await;
}

/// A worker asked while it starts a machine, before its guest runs, says it
/// does not run it; the cluster then brings the machine back to the worker it
/// came from, and this worker never starts its guest, though its start was
/// under way.
#[tokio::test]
async fn a_machine_said_not_to_run_here_and_brought_back_is_never_started_here() {
    let bench = Bench::new().await;
    bench
        .here
        .lock()
        .unwrap()
        .warming_slowly
        .insert("runs-back.root".into());
    bench.create("runs-back", "10.64.0.3").await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        holders(&bench.processes, "runs-back"),
        0,
        "its start waits for its disk"
    );
    assert_eq!(
        runs_here::answer(&bench.runs, &MachineId::from("runs-back"), None, false),
        Answer::DoesNot,
        "its guest has not run here"
    );
    bench
        .local
        .change(|state| {
            let back = state
                .machines
                .get_mut(&MachineId::from("runs-back"))
                .unwrap();
            back.on = Some("worker-1".into());
            back.moving = None;
        })
        .unwrap();
    bench
        .here
        .lock()
        .unwrap()
        .warming_slowly
        .remove("runs-back.root");
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            holders(&bench.processes, "runs-back"),
            0,
            "the guest of a machine brought back is never started here"
        );
    }
    bench.end().await;
}

/// A hibernation asked of a machine on its way to this worker waits until it
/// runs here or is brought back: the worker does not hibernate its copy
/// meanwhile, and says why; once the machine is no longer arriving, it does.
/// The cluster here drops the running phase this worker says, so that the
/// machine stays arriving for as long as the test needs.
#[tokio::test]
async fn a_hibernation_of_a_machine_arriving_here_waits_until_it_is_no_longer_arriving() {
    let bench = Bench::new().await;
    bench.create("runs-sleeps", "10.64.0.3").await;
    want(&bench.local, phase_of("runs-sleeps", Phase::Running)).await;
    bench.local.drop_transitions(true);
    bench
        .local
        .change(|state| {
            let m = state
                .machines
                .get_mut(&MachineId::from("runs-sleeps"))
                .unwrap();
            m.arriving = Some("worker-9".into());
        })
        .unwrap();
    want(
        &bench.local,
        Want::Want {
            machine: "runs-sleeps".into(),
            phase: Phase::Hibernated,
        },
    )
    .await;
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            bench.phase("runs-sleeps"),
            Phase::Running,
            "not hibernated while it is arriving"
        );
    }
    assert!(
        crate::waiting::reason(
            &MachineId::from("runs-sleeps"),
            crate::waiting::Source::Worker
        )
        .is_some_and(|why| why.contains("hibernation waits")),
        "and it says why"
    );
    bench
        .local
        .change(|state| {
            state
                .machines
                .get_mut(&MachineId::from("runs-sleeps"))
                .unwrap()
                .arriving = None;
        })
        .unwrap();
    bench.local.drop_transitions(false);
    want(&bench.local, phase_of("runs-sleeps", Phase::Hibernated)).await;
    bench.end().await;
}

/// A resume whose answer is lost after the vmm resumed the guest leaves this
/// worker unable to tell whether the guest runs: asked then, it does not say
/// it does not run it, and promises nothing.
#[tokio::test]
async fn a_resume_whose_answer_is_lost_is_never_taken_for_a_guest_that_does_not_run() {
    let bench = Bench::new().await;
    let id = MachineId::from("runs-resume-reply-lost");
    bench.create("runs-resume-reply-lost", "10.64.0.3").await;
    want(
        &bench.local,
        phase_of("runs-resume-reply-lost", Phase::Running),
    )
    .await;
    for phase in [Phase::Paused] {
        want(
            &bench.local,
            Want::Want {
                machine: "runs-resume-reply-lost".into(),
                phase,
            },
        )
        .await;
        want(&bench.local, phase_of("runs-resume-reply-lost", phase)).await;
    }
    runs_here::gone(&bench.runs, &id);
    want(
        &bench.local,
        Want::Want {
            machine: "runs-resume-reply-lost".into(),
            phase: Phase::Running,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let answer = runs_here::answer(&bench.runs, &id, None, false);
    assert_ne!(
        answer,
        Answer::DoesNot,
        "a guest that may run is never said not to run"
    );
    assert_ne!(
        runs_here::answer(&bench.runs, &id, Some(1), true),
        Answer::DoesNot,
        "not even to an asker that brings it back on anything but that it runs"
    );
    assert!(
        !runs_here::promised(&bench.runs, &id),
        "and nothing is promised"
    );
    bench.end().await;
}

/// Runs `name` here, pauses it, forgets what this worker knew of its guest
/// (as for a machine that came here paused), and asks it to run: the vmm
/// resumes it and the answer is lost.
async fn resumed_without_an_answer(bench: &Bench, name: &str) {
    bench.create(name, "10.64.0.3").await;
    want(&bench.local, phase_of(name, Phase::Running)).await;
    want(
        &bench.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Paused,
        },
    )
    .await;
    want(&bench.local, phase_of(name, Phase::Paused)).await;
    runs_here::gone(&bench.runs, &MachineId::from(name));
    want(
        &bench.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Running,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    want(
        &bench.local,
        Want::Want {
            machine: name.into(),
            phase: Phase::Paused,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
}

/// A guest whose resume said nothing, paused afterwards by its vmm, which
/// says so: to an asker that keeps it is said not to run, and promised.
#[tokio::test]
async fn a_guest_paused_on_its_vmms_word_after_a_lost_resume_is_promised_to_an_asker_that_keeps() {
    let bench = Bench::new().await;
    let name = "runs-resume-reply-lost-then-paused";
    resumed_without_an_answer(&bench, name).await;
    let id = MachineId::from(name);
    assert_eq!(
        runs_here::answer(&bench.runs, &id, Some(1), true),
        Answer::DoesNot
    );
    assert!(runs_here::promised(&bench.runs, &id));
    bench.end().await;
}

/// The same, with the pause's answer lost too and the vmm saying nothing
/// since: whether the guest runs is still not known, and nothing is promised.
#[tokio::test]
async fn a_guest_whose_pause_answer_is_lost_too_is_still_never_promised() {
    let bench = Bench::new().await;
    let name = "runs-resume-reply-lost-pause-reply-lost";
    resumed_without_an_answer(&bench, name).await;
    let id = MachineId::from(name);
    assert_eq!(
        runs_here::answer(&bench.runs, &id, Some(1), true),
        Answer::CannotTell
    );
    assert!(!runs_here::promised(&bench.runs, &id));
    bench.end().await;
}

/// As the record has it from the fourteenth rules, the cluster here takes
/// why a machine waits from the worker it arrives from, which holds it still,
/// and below them turns it down: the worker the machine is on reports it.
#[tokio::test]
async fn from_the_fourteenth_rules_the_worker_a_machine_arrives_from_says_why_it_waits() {
    let bench = Bench::new().await;
    bench.create("runs-waits", "10.64.0.4").await;
    want(&bench.local, phase_of("runs-waits", Phase::Running)).await;
    bench
        .local
        .change(|state| {
            let m = state
                .machines
                .get_mut(&MachineId::from("runs-waits"))
                .unwrap();
            m.on = Some("worker-9".into());
            m.arriving = Some(bench.local.node().clone());
        })
        .unwrap();
    let waits = || Change::Waiting {
        machine: MachineId::from("runs-waits"),
        why: Some(String::from("held still")),
    };
    let refused = bench.local.decide(waits()).await;
    assert!(
        refused
            .as_ref()
            .is_err_and(|why| why.contains("its worker reports it")),
        "{refused:?}"
    );
    bench.local.at_the_fourteenth_rules();
    assert_eq!(bench.local.decide(waits()).await, Ok(()));
    bench.end().await;
}
