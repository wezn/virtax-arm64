//! A layer given up here leaves nothing of it running or said: its push
//! ends, and a copy let go on purpose says nothing of it.

use super::*;
use std::sync::OnceLock;
use virtax_storage::durable::{slow_starts, slow_syncs};

const SIZE: u64 = 16 * MIB;

/// The warnings and errors said in this test program that name `layer`.
fn said_of(layer: &str) -> Vec<String> {
    said()
        .lock()
        .expect("said")
        .iter()
        .filter(|line| line.contains(layer))
        .cloned()
        .collect()
}

fn said() -> &'static Mutex<Vec<String>> {
    static SAID: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    SAID.get_or_init(|| {
        let _ = tracing::subscriber::set_global_default(Said);
        Mutex::new(Vec::new())
    })
}

/// Keeps every warning and error said of these tests' layers, as one line
/// of its fields.
struct Said;

struct Line(String);

impl tracing::field::Visit for Line {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {}={value:?}", field.name()));
    }
}

impl tracing::Subscriber for Said {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::WARN
    }
    // Said once for every call site: what is below a warning is never
    // built, in any test of this program.
    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::WARN)
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        // Only what names these tests' own layers is kept: the others' lines
        // go nowhere, as with no subscriber.
        if line.0.contains("qzl") || line.0.contains("qzw") {
            said().lock().expect("said").push(line.0);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// The push threads of layers whose name begins with `prefix` (a thread's
/// name keeps its first 15 bytes: "virtax-push-" and three of the name).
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

/// A volume dropped right after a freeze, before the freeze's sync thread
/// made the new live layer's link safe: the new layer's push ends once it is
/// given up, and says nothing more of its link.
#[test]
fn the_push_of_a_layer_given_up_before_its_link_is_safe_ends() {
    said();
    let place = Place::small();
    let volume = VolumeName::from("qzl");
    place
        .record
        .put("qzl", SIZE, &[], Some("qzl-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    scribble(&mut Model::new(SIZE), &disk, 71, 8);
    let link = place.dir.path().join("worker-0/layers/qzl-1/follows");
    slow_starts(&link, Duration::from_secs(1));
    engine
        .freeze(&volume, LayerName::from("qzl-1"))
        .expect("a freeze");
    drop(disk);
    engine.drop_volume(&volume).expect("the volume is dropped");
    slow_starts(&link, Duration::ZERO);
    let since = Instant::now();
    while pushes_of("qzl") > 0 && since.elapsed() < Duration::from_secs(20) {
        thread::sleep(Duration::from_millis(100));
    }
    let left = pushes_of("qzl");
    let before = said_of("qzl-1").len();
    thread::sleep(Duration::from_secs(3));
    let after = said_of("qzl-1").len();
    let _ = engine.stop();
    assert_eq!(left, 0, "no push of a layer given up is left running");
    assert_eq!(
        after,
        before,
        "nothing more is said of it: {:?}",
        said_of("qzl-1")
    );
}

/// A frozen layer's copy let go of with its volume while the record that it
/// is safe is still being written: the record is written before the copy
/// goes, or not at all, and nothing is said of a copy let go on purpose.
#[test]
fn a_whole_layers_copy_let_go_on_purpose_says_nothing() {
    said();
    let place = Place::small();
    let volume = VolumeName::from("qzw");
    place
        .record
        .put("qzw", SIZE, &[], Some("qzw-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    scribble(&mut Model::new(SIZE), &disk, 72, 8);
    let frozen = place.dir.path().join("worker-0/layers/qzw-0");
    slow_syncs(&frozen, Duration::from_millis(1500));
    engine
        .freeze(&volume, LayerName::from("qzw-1"))
        .expect("a freeze");
    drop(disk);
    engine.drop_volume(&volume).expect("the volume is dropped");
    thread::sleep(Duration::from_secs(3));
    slow_syncs(&frozen, Duration::ZERO);
    let _ = engine.stop();
    let said: Vec<String> = said_of("qzw-0")
        .into_iter()
        .filter(|line| line.contains("not recorded safe"))
        .collect();
    assert!(
        said.is_empty(),
        "a copy let go on purpose is said: {said:?}"
    );
    assert!(!frozen.exists(), "the copy is gone");
}

/// A layer given up here whose push does not end at once (a pool write
/// that does not answer): the wait for it holds no warm of another volume.
#[test]
fn a_give_up_waiting_for_a_push_holds_no_warm_of_another_volume() {
    let place = Place::small();
    place
        .record
        .put("qzh", SIZE, &[], Some("qzh-0"), Some("worker-0"));
    place
        .record
        .put("qzo", SIZE, &[], Some("qzo-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("qzh")).expect("warm");
    scribble(&mut Model::new(SIZE), &disk, 73, 4);
    drop(disk);
    virtax_storage::engine::given_up_lingers(Some(("qzh", Duration::from_secs(4))));
    let dropping = {
        let engine = Arc::clone(&engine);
        thread::spawn(move || engine.drop_volume(&VolumeName::from("qzh")))
    };
    // The drop has reached what follows its give-up before the other warm.
    thread::sleep(Duration::from_millis(1500));
    let began = Instant::now();
    let other = engine.warm(&VolumeName::from("qzo")).expect("warm another");
    let took = began.elapsed();
    let dropped = dropping.join().expect("the drop");
    virtax_storage::engine::given_up_lingers(None);
    dropped.expect("dropped");
    drop(other);
    let _ = engine.stop();
    assert!(
        took < Duration::from_secs(1),
        "a warm of another volume waited {took:?} for a give-up's push"
    );
}

/// A drop that gives up two layers whose pushes both do not end: it waits
/// for them against one deadline, STOP_WAITS_MOST from its start, not one
/// each.
#[test]
fn a_drop_waits_one_deadline_for_all_the_layers_it_gives_up() {
    let place = Place::small();
    place
        .record
        .put("qzd", SIZE, &[], Some("qzd-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let volume = VolumeName::from("qzd");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 31, 4);
    disk.flush().expect("a flush");
    engine
        .freeze(&volume, LayerName::from("qzd-1"))
        .expect("frozen");
    scribble(&mut model, &disk, 32, 4);
    disk.flush().expect("a flush");
    settle(&engine);
    drop(disk);
    // Each push counts as not ended for twice the drop's wait.
    let most = virtax_storage::engine::STOP_WAITS_MOST;
    virtax_storage::engine::given_up_lingers(Some(("qzd", most * 2)));
    let began = Instant::now();
    let dropped = engine.drop_volume(&volume);
    let took = began.elapsed();
    virtax_storage::engine::given_up_lingers(None);
    dropped.expect("dropped");
    let _ = engine.stop();
    assert!(
        took < most + Duration::from_secs(3),
        "a drop of two layers whose pushes do not end waited {took:?}, more than one deadline"
    );
}
