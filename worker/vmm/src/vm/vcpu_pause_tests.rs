//! A pause waits for each processor whose thread still runs, and for no
//! other: one whose thread ended never parks.

use super::*;

/// A thread that takes processor `id` through the gate as a processor's
/// does, parking while it is held.
fn parking(gate: &Arc<Gate>, id: usize) -> JoinHandle<()> {
    let gate = gate.clone();
    std::thread::spawn(move || {
        loop {
            match gate.wanted_by(id) {
                Wanted::Pause => {
                    if gate.park(id) == Wanted::Stop {
                        return;
                    }
                }
                Wanted::Stop => return,
                Wanted::Run => std::thread::sleep(Duration::from_millis(1)),
            }
        }
    })
}

fn processors(gate: &Arc<Gate>, threads: Vec<JoinHandle<()>>) -> Arc<Processors> {
    install();
    Arc::new(Processors {
        gate: gate.clone(),
        running: threads
            .into_iter()
            .map(|thread| Processor { thread })
            .collect(),
        vcpus: Vec::new(),
        share: Arc::new(std::sync::atomic::AtomicU64::new(1.0f64.to_bits())),
        throttler: Mutex::new(None),
    })
}

/// What a pause of `processors` found, when it returns within `within`.
fn paused_within(processors: &Arc<Processors>, within: Duration) -> Option<Paused> {
    let (done, paused) = std::sync::mpsc::channel();
    let pausing = processors.clone();
    std::thread::spawn(move || {
        let _ = done.send(pausing.pause());
    });
    paused.recv_timeout(within).ok()
}

#[test]
fn a_pause_waits_only_for_the_processors_whose_threads_still_run() {
    let gate = Arc::new(Gate::new(Wanted::Run, vec![true, true, true]));
    let ended = std::thread::spawn(|| {});
    while !ended.is_finished() {
        std::thread::sleep(Duration::from_millis(1));
    }
    let processors = processors(&gate, vec![parking(&gate, 0), ended, parking(&gate, 2)]);
    assert_eq!(
        paused_within(&processors, Duration::from_secs(5)),
        Some(Paused::Ended),
        "the two processors still running parked, and the pause says one ended"
    );
    processors.resume();
}

#[test]
fn a_pause_still_waits_for_a_processor_that_runs_and_has_not_parked() {
    let gate = Arc::new(Gate::new(Wanted::Run, vec![true, true]));
    let (go, held) = std::sync::mpsc::channel::<()>();
    let busy = std::thread::spawn(move || {
        let _ = held.recv();
    });
    let processors = processors(&gate, vec![parking(&gate, 0), busy]);
    assert_eq!(
        paused_within(&processors, Duration::from_millis(300)),
        None,
        "a running processor that has not parked is waited on"
    );
    drop(go);
    assert_eq!(
        paused_within(&processors, Duration::from_secs(5)),
        Some(Paused::Ended),
        "and not once its thread ended, which the pause says"
    );
    processors.resume();
}

#[test]
fn a_pause_of_processors_that_all_park_holds_the_machine_whole() {
    let gate = Arc::new(Gate::new(Wanted::Run, vec![true, true]));
    let processors = processors(&gate, vec![parking(&gate, 0), parking(&gate, 1)]);
    assert_eq!(
        paused_within(&processors, Duration::from_secs(5)),
        Some(Paused::Whole)
    );
    processors.resume();
}

/// A throttle of a paused machine neither wakes nor kicks its parked
/// processors: they stay parked until the machine runs again.
#[test]
fn a_paused_machine_s_processors_are_not_woken_by_a_throttle() {
    let gate = Arc::new(Gate::new(Wanted::Pause, vec![true]));
    let processors = processors(&gate, vec![parking(&gate, 0)]);
    assert!(gate.all_parked(1, Duration::from_secs(5)), "it parks");
    let before = lock(&gate.state).woken;
    processors.throttle(0.5);
    std::thread::sleep(Duration::from_millis(200));
    processors.throttle(1.0);
    assert_eq!(
        lock(&gate.state).woken,
        before,
        "not woken by the throttle while paused"
    );
}
