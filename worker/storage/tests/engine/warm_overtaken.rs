//! A warm that a let-go of its volume overtook opens nothing of it: no
//! disk, no layer, no push, no dir; a warm after the let-go opens it.

use super::*;

const SIZE: u64 = 16 * MIB;

fn pushes_of(prefix: &str) -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("the threads")
        .filter_map(Result::ok)
        .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
        .filter(|comm| {
            comm.trim_end()
                .starts_with(&format!("virtax-push-{prefix}"))
        })
        .count()
}

/// A warm of a volume not open here has read its record when a drop of it
/// begins and ends (finding it not open, telling it dropped): the warm then
/// opens nothing of it, and a warm after the drop opens it as before.
#[test]
fn a_warm_a_let_go_overtook_opens_nothing_and_one_after_it_opens() {
    let place = Place::small();
    let volume = VolumeName::from("qzv");
    place
        .record
        .put("qzv", SIZE, &[], Some("qzv-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let dir = place.dir.path().join("worker-0/layers/qzv-0");
    let pause = virtax_storage::engine::warm_paused::before_its_slot("qzv");
    let warming = {
        let engine = Arc::clone(&engine);
        let volume = volume.clone();
        thread::spawn(move || engine.warm(&volume).map(|_| ()))
    };
    pause.reached();
    engine
        .drop_volume(&volume)
        .expect("the drop, of a volume not open here");
    let dir_after_drop = dir.exists();
    pause.go();
    let warmed = warming.join().expect("the warm");
    assert!(
        matches!(warmed, Err(EngineError::NoSuchVolume(_))),
        "a warm the drop overtook is refused: {warmed:?}"
    );
    assert!(engine.disk(&volume).is_none(), "no disk is open");
    assert!(
        engine.log_stats(&LayerName::from("qzv-0")).is_none(),
        "no layer of it is open"
    );
    thread::sleep(Duration::from_millis(200));
    assert_eq!(pushes_of("qzv"), 0, "no push of it runs");
    assert_eq!(dir.exists(), dir_after_drop, "its dir as the drop left it");
    let disk = engine
        .warm(&volume)
        .expect("a warm after the drop opens it");
    drop(disk);
    let _ = engine.stop();
}
