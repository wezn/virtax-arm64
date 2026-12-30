use super::*;

fn engine(dir: &std::path::Path) -> Arc<Engine> {
    Engine::new(super::super::EngineConfig {
        node: super::super::cluster::NodeName::from("worker-test"),
        local: dir.to_path_buf(),
        pools: std::collections::HashMap::new(),
        chunk: super::super::CHUNK,
        segment: super::super::SEGMENT,
        cluster: crate::link::Link::new(),
        pieces: 4,
    })
    .expect("an engine")
}

/// Two works on one memory layer at once (two brings of it, or a save
/// beside a bring): the first to end leaves the other counted, and the
/// layer is written here until the last ends.
#[test]
fn a_memory_layer_worked_on_twice_is_worked_on_until_the_last_work_ends() {
    let dir = tempfile::tempdir().expect("a dir");
    let engine = engine(dir.path());
    let layer = MemoryLayerName::try_from("m-1".to_owned()).expect("a name");
    let any = AnyLayer::Memory(layer.clone());
    let first = engine.working_on(&layer, InUse::Brought).expect("one");
    let second = engine.working_on(&layer, InUse::Saved).expect("two");
    drop(first);
    assert!(engine.writes(&any), "the second work still runs");
    assert_eq!(
        engine.forget_memory(&layer).expect("asked"),
        Some(InUse::Saved),
        "nothing of it is forgotten while a work runs"
    );
    drop(second);
    assert!(!engine.writes(&any), "no work runs");
    let _ = engine.stop();
}

/// Two keeps of one point at once: the first to end leaves the other
/// counted, and its state is written here until the last ends.
#[test]
fn a_point_kept_twice_is_kept_until_the_last_keep_ends() {
    let dir = tempfile::tempdir().expect("a dir");
    let engine = engine(dir.path());
    let point = super::super::cluster::PointId::from("p-1");
    let any = AnyLayer::State(point.clone());
    let first = engine.keeping_on(&point).expect("one");
    let second = engine.keeping_on(&point).expect("two");
    drop(first);
    assert!(engine.writes(&any), "the second keep still runs");
    drop(second);
    assert!(!engine.writes(&any), "no keep runs");
    let _ = engine.stop();
}
