//! A machine carried on runs its first processor alone until its guest says
//! it has taken its new randomness, and [`ALONE`] at most once it runs.

use super::*;

/// Whether processor `id` would run now.
fn runs(gate: &Gate, id: usize) -> bool {
    gate.wanted_by(id) == Wanted::Run
}

#[test]
fn the_first_processor_runs_alone_until_the_guest_says_it_took_its_randomness() {
    let gate = Gate::new(Wanted::Pause, vec![true; 3]);
    gate.first_alone();
    gate.set(Wanted::Run);
    assert!(runs(&gate, 0), "the first runs");
    assert!(!runs(&gate, 1) && !runs(&gate, 2), "the others wait");
    let alone = gate.all_may_run().expect("it ran alone");
    assert!(alone < ALONE, "{alone:?}");
    assert!(runs(&gate, 1) && runs(&gate, 2), "then all run");
    assert_eq!(gate.all_may_run(), None, "a second word changes nothing");
}

#[test]
fn the_others_run_all_the_same_once_the_first_ran_alone_for_the_longest_it_may() {
    let gate = Gate::new(Wanted::Run, vec![true; 2]);
    gate.first_alone();
    assert!(!runs(&gate, 1));
    std::thread::sleep(ALONE + Duration::from_millis(5));
    assert!(
        runs(&gate, 1),
        "it runs once the first ran alone for {ALONE:?}"
    );
}

/// A machine carried on paused counts its wait only from when it runs: its
/// other processors are held then too.
#[test]
fn a_machine_carried_on_paused_holds_its_others_from_when_it_runs() {
    let gate = Gate::new(Wanted::Pause, vec![true; 2]);
    gate.first_alone();
    std::thread::sleep(ALONE + Duration::from_millis(5));
    gate.set(Wanted::Run);
    assert!(!runs(&gate, 1), "still held: the machine has only just run");
}

/// A processor parked while it is held is let go by the guest's word, at
/// once and not at the end of its wait.
#[test]
fn a_parked_processor_is_let_go_by_the_guest_s_word() {
    let gate = Arc::new(Gate::new(Wanted::Run, vec![true; 2]));
    gate.first_alone();
    let parked = {
        let gate = gate.clone();
        std::thread::spawn(move || {
            let began = std::time::Instant::now();
            assert_eq!(gate.park(1), Wanted::Run);
            began.elapsed()
        })
    };
    std::thread::sleep(Duration::from_millis(2));
    gate.all_may_run();
    let waited = parked.join().expect("the processor's thread ends");
    assert!(waited < ALONE, "let go at the word, after {waited:?}");
}
