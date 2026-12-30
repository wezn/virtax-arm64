use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use virtax_machine::Bytes;
use virtax_storage::engine::{
    AnyLayer, Asking, Chain, Cluster, Disk, DiskError, DropFor, Engine, EngineConfig, EngineError,
    FilePool, InUse, LOG_BOUND_PERCENT, LayerName, LocalLayer, MemoryLayerName, NoSuchDiskLayer,
    NoSuchLayer, NoSuchPoint, NoSuchVolume, NodeName, PageSink, PageSource, Pages, PointId,
    PoolFailure, PoolFull, PoolIo, PoolName, ReadDone, Readability, Refused, RoomKept, Segment,
    Told, Use, Volume, VolumeName, WriteDone, readability,
};

#[macro_use]
#[path = "engine/through.rs"]
mod through;
use through::Through;

const MIB: u64 = 1 << 20;

struct State {
    volumes: HashMap<VolumeName, Volume>,
    segments: Vec<Segment>,
    told: Vec<(NodeName, Told)>,
    volume_asks: u64,
    /// Records the cluster agrees, one each time a freeze is told: as a
    /// capture agreed while a freeze is under way would.
    agreed_at_freeze: std::collections::VecDeque<Volume>,
    /// The free segments kept for what is new, as a worker keeps them: a
    /// live layer of a volume that exists is granted none while the free
    /// ones are at or under this, and may be lent as a worker lends.
    kept: usize,
    /// Set by a test: a segment asked for is answered only once it is let
    /// go, as a worker slow to answer would.
    grants_held: bool,
    /// Set by a test: how many loans are lent before one waits, as a worker
    /// slow to answer would leave a push to place what a copy began; none,
    /// every loan is answered at once.
    lends_before_held: Option<usize>,
}

impl State {
    fn free(&self) -> usize {
        self.segments
            .iter()
            .filter(|segment| segment.usage == Use::Free)
            .count()
    }

    /// Whether `layer` is the live layer of a volume that exists, as a
    /// worker's state has it: not once a freeze to another live layer was
    /// told for its volume, which a worker's state would agree.
    fn writes_of_an_existing_disk(&self, layer: &AnyLayer) -> bool {
        let AnyLayer::Disk(name) = layer else {
            return false;
        };
        self.volumes.iter().any(|(volume, found)| {
            found.chain.live.as_ref() == Some(name)
                && !self.told.iter().any(|(_, told)| {
                    matches!(told, Told::Frozen { volume: frozen, live, .. } if frozen == volume && live != name)
                })
        })
    }

    fn grant(&mut self, node: &NodeName, layer: AnyLayer) -> Option<Segment> {
        let free = self
            .segments
            .iter_mut()
            .find(|segment| segment.usage == Use::Free)?;
        free.usage = Use::Held {
            by: node.clone(),
            layer,
        };
        Some(free.clone())
    }
}

#[derive(Clone)]
struct Record {
    state: Arc<Mutex<State>>,
}

impl Record {
    fn new(pool: &str, size: u64, segment: u64) -> Self {
        Self::range(pool, 0, size, segment)
    }

    fn range(pool: &str, from: u64, to: u64, segment: u64) -> Self {
        let segments = (from / segment..to / segment)
            .map(|index| Segment {
                on: PoolName::from(pool),
                at: index * segment,
                usage: Use::Free,
            })
            .collect();
        Self {
            state: Arc::new(Mutex::new(State {
                volumes: HashMap::new(),
                segments,
                told: Vec::new(),
                volume_asks: 0,
                agreed_at_freeze: std::collections::VecDeque::new(),
                kept: 0,
                grants_held: false,
                lends_before_held: None,
            })),
        }
    }

    fn view(&self, node: &str) -> Arc<View> {
        Arc::new(View {
            node: NodeName::from(node),
            record: self.clone(),
        })
    }

    fn put(&self, name: &str, size: u64, frozen: &[&str], live: Option<&str>, open: Option<&str>) {
        let volume = Volume {
            name: VolumeName::from(name),
            size,
            chain: Chain {
                frozen: frozen.iter().map(|layer| LayerName::from(*layer)).collect(),
                live: live.map(LayerName::from),
            },
            open: open.map(NodeName::from),
            left: None,
        };
        self.state
            .lock()
            .expect("record")
            .volumes
            .insert(volume.name.clone(), volume);
    }

    /// As [`Self::put`], keeping where the volume's live layer was left.
    fn put_left_kept(
        &self,
        name: &str,
        size: u64,
        frozen: &[&str],
        live: Option<&str>,
        open: Option<&str>,
    ) {
        let left = self
            .state
            .lock()
            .expect("record")
            .volumes
            .get(&VolumeName::from(name))
            .and_then(|volume| volume.left.clone());
        self.put(name, size, frozen, live, open);
        if let Some(volume) = self
            .state
            .lock()
            .expect("record")
            .volumes
            .get_mut(&VolumeName::from(name))
        {
            volume.left = left;
        }
    }

    fn free(&self, pool: &str, from: u64, to: u64, segment: u64) {
        let mut state = self.state.lock().expect("record");
        state
            .segments
            .extend((from / segment..to / segment).map(|index| Segment {
                on: PoolName::from(pool),
                at: index * segment,
                usage: Use::Free,
            }));
    }

    fn told(&self) -> Vec<Told> {
        let state = self.state.lock().expect("record");
        state.told.iter().map(|(_, told)| told.clone()).collect()
    }

    fn whole(&self, layer: &AnyLayer) -> bool {
        self.told()
            .iter()
            .any(|told| matches!(told, Told::Whole { layer: whole, .. } if whole == layer))
    }

    /// The places each whole told of `layer` names, in order: none for a
    /// whole that names none.
    fn wholes_of(&self, layer: &AnyLayer) -> Vec<Option<BTreeSet<(PoolName, u64)>>> {
        self.told()
            .into_iter()
            .filter_map(|told| match told {
                Told::Whole { layer: whole, of } if whole == *layer => {
                    Some(of.map(|of| of.into_iter().collect()))
                }
                _ => None,
            })
            .collect()
    }

    /// The places the record has for `layer`, held or sealed.
    fn places_of(&self, layer: &AnyLayer) -> BTreeSet<(PoolName, u64)> {
        let state = self.state.lock().expect("record");
        state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(layer))
            .map(|segment| (segment.on.clone(), segment.at))
            .collect()
    }

    fn sealed(&self, layer: &AnyLayer) -> usize {
        let state = self.state.lock().expect("record");
        state
            .segments
            .iter()
            .filter(
                |segment| matches!(&segment.usage, Use::Sealed { layer: held } if held == layer),
            )
            .count()
    }
}

struct View {
    node: NodeName,
    record: Record,
}

impl Cluster for View {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        let mut state = self.record.state.lock().expect("record");
        state.volume_asks += 1;
        let found = state
            .volumes
            .get(volume)
            .cloned()
            .ok_or(Asking::No(NoSuchVolume {
                volume: volume.clone(),
            }))?;
        let segments = state
            .segments
            .iter()
            .filter(|segment| segment.usage != Use::Free)
            .cloned()
            .collect();
        Ok((found, segments))
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        while self.record.state.lock().expect("record").grants_held {
            thread::sleep(Duration::from_millis(2));
        }
        let mut state = self.record.state.lock().expect("record");
        if state.writes_of_an_existing_disk(&layer) && state.free() <= state.kept {
            return Err(Asking::No(PoolFull));
        }
        state.grant(&self.node, layer).ok_or(Asking::No(PoolFull))
    }

    fn room(&self) -> Option<(u64, u64)> {
        let state = self.record.state.lock().expect("record");
        Some((state.free() as u64, state.kept as u64))
    }

    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        loop {
            let mut state = self.record.state.lock().expect("record");
            match state.lends_before_held {
                Some(0) => {
                    drop(state);
                    thread::sleep(Duration::from_millis(2));
                }
                Some(left) => {
                    state.lends_before_held = Some(left - 1);
                    break;
                }
                None => break,
            }
        }
        let mut state = self.record.state.lock().expect("record");
        let lendable = state.writes_of_an_existing_disk(&layer) && count > 0 && count <= returns;
        if !lendable || state.free() < count as usize {
            return Vec::new();
        }
        (0..count)
            .filter_map(|_| state.grant(&self.node, layer.clone()))
            .collect()
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        let state = self.record.state.lock().expect("record");
        let wanted = AnyLayer::Memory(layer.clone());
        let segments: Vec<Segment> = state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&wanted))
            .cloned()
            .collect();
        if segments.is_empty() {
            return Err(Asking::No(NoSuchLayer {
                layer: layer.clone(),
            }));
        }
        Ok(segments)
    }

    fn disk_layer(&self, layer: &LayerName) -> Result<Vec<Segment>, Asking<NoSuchDiskLayer>> {
        let state = self.record.state.lock().expect("record");
        let wanted = AnyLayer::Disk(layer.clone());
        let segments: Vec<Segment> = state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&wanted))
            .cloned()
            .collect();
        if segments.is_empty() {
            return Err(Asking::No(NoSuchDiskLayer {
                layer: layer.clone(),
            }));
        }
        Ok(segments)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        let state = self.record.state.lock().expect("record");
        let wanted = AnyLayer::State(point.clone());
        Ok(state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&wanted))
            .cloned()
            .collect())
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        let state = self.record.state.lock().expect("record");
        Ok(state
            .segments
            .iter()
            .filter(|segment| segment.on == *on && segment.at == at)
            .filter(|segment| segment.usage != Use::Free)
            .cloned()
            .collect())
    }

    fn tell(&self, told: Told) {
        let mut state = self.record.state.lock().expect("record");
        let sealing = match &told {
            Told::Whole { layer, .. } => Some(layer.clone()),
            Told::Kept { point, .. } => Some(AnyLayer::State(point.clone())),
            _ => None,
        };
        if let Some(layer) = &sealing {
            for segment in &mut state.segments {
                if segment.layer() == Some(layer) {
                    segment.usage = Use::Sealed {
                        layer: layer.clone(),
                    };
                }
            }
        }
        if let Told::GivenBack { layer, segments } = &told {
            for segment in &mut state.segments {
                let named = segments
                    .iter()
                    .any(|(on, at)| *on == segment.on && *at == segment.at);
                let held = matches!(&segment.usage, Use::Held { by, layer: held } if *by == self.node && held == layer);
                if named && held {
                    segment.usage = Use::Free;
                }
            }
        }
        if matches!(told, Told::Frozen { .. })
            && let Some(agreed) = state.agreed_at_freeze.pop_front()
        {
            state.volumes.insert(agreed.name.clone(), agreed);
        }
        state.told.push((self.node.clone(), told));
    }
}

struct Place {
    dir: tempfile::TempDir,
    pool: Arc<FilePool>,
    /// With `VIRTAX_TEST_POOL=bucket`, the bucket every worker of the place
    /// has a pool volume of, each worker its own: a bucket held in memory,
    /// with `VIRTAX_TEST_BUCKET_MS` of latency a request.
    bucket: Option<(TestBucket, virtax_storage::bucket::Settings)>,
    /// With `VIRTAX_TEST_TALLY` set and a bucket: what the place's workers
    /// asked of it, by object, printed when the place ends; with it `strict`,
    /// the shapes' rules asserted then too.
    tally: Option<Arc<tally::Tally>>,
    record: Record,
    segment: u64,
    chunk: u64,
}

impl Drop for Place {
    fn drop(&mut self) {
        // On the zonal stand-in: nothing a client of the store must never do
        // (a write handle sent), in any test.
        if let Some((TestBucket::Zonal(zonal), _)) = &self.bucket
            && !thread::panicking()
        {
            let violations = zonal.stand_in.violations();
            assert!(
                violations.is_empty(),
                "the zonal client did what a client of the store must never do: {violations:?}"
            );
        }
        if let Some(tally) = &self.tally {
            println!(
                "what {} asked of its bucket:",
                thread::current().name().unwrap_or("a test")
            );
            tally.print();
            // With VIRTAX_TEST_TALLY=strict, the shapes hold in every test: no
            // checkpoint slot appended to, no piece that grows put whole over
            // a writing there on the tag the pool kept.
            if std::env::var("VIRTAX_TEST_TALLY").is_ok_and(|tally| tally == "strict")
                && !thread::panicking()
            {
                let (appended, rewritten) = tally.shapes_broken();
                assert!(
                    appended.is_empty(),
                    "a checkpoint slot appended to: {appended:?}"
                );
                assert!(
                    rewritten.is_empty(),
                    "a piece that grows put whole over a writing there: {rewritten:?}"
                );
            }
        }
    }
}

/// The bucket a place's workers share when the suite runs on a bucket pool
/// (`VIRTAX_TEST_POOL`: `bucket`, held in memory, appending with
/// `VIRTAX_TEST_BUCKET_APPENDS`; `remote`, the S3 client over the S3
/// stand-in; `zonal`, the zonal client over the zonal stand-in; `real`):
/// pieces of a quarter of the place's segment, so that a segment has several.
fn bucket_for(size: u64, segment: u64) -> Option<(TestBucket, virtax_storage::bucket::Settings)> {
    let pool = std::env::var("VIRTAX_TEST_POOL");
    let latency = std::env::var("VIRTAX_TEST_BUCKET_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
        .map_or(Duration::ZERO, Duration::from_millis);
    let settings = suite_settings(size, segment);
    let bucket = match pool.as_deref() {
        Ok("bucket") => {
            let objects = match std::env::var_os("VIRTAX_TEST_BUCKET_APPENDS") {
                Some(_) => virtax_storage::bucket::MemoryObjects::appending(),
                None => virtax_storage::bucket::MemoryObjects::default(),
            };
            objects.set_latency(latency);
            TestBucket::Memory(Arc::new(objects))
        }
        Ok("remote") => TestBucket::remote(latency),
        Ok("zonal") => {
            let zonal = TestBucket::zonal();
            zonal.set_latency(latency);
            zonal
        }
        Ok("real") => {
            let (bucket, prefix) = TestBucket::real();
            let mut settings =
                virtax_storage::bucket::Settings::new(format!("{prefix}pool"), size, segment);
            settings.piece = virtax_storage::bucket::PIECE;
            return Some((bucket, settings));
        }
        _ => return None,
    };
    Some((bucket, settings))
}

/// The settings of the pool volume a place's workers have of its bucket.
fn suite_settings(size: u64, segment: u64) -> virtax_storage::bucket::Settings {
    let mut settings = virtax_storage::bucket::Settings::new("test/pool-a", size, segment);
    settings.piece = (segment / 4).max(4096);
    // A store broken on purpose fails what waits on it soon, as a file pool
    // broken on purpose does at once.
    settings.request = Duration::from_secs(5);
    settings.patience = Duration::from_secs(2);
    // A save flushes as often as on a disk, so that the suite's saves that
    // fail and carry on find what they flushed (a bucket's own 256 MiB is
    // the pool's tests' and the bench's).
    settings.writes_in_flight = 64 << 20;
    settings
}

/// The bucket of a place's workers: held in memory, or with
/// `VIRTAX_TEST_POOL=remote` the client's `Remote` over a local S3 server
/// behind the fault proxy, its standing faults from `VIRTAX_TEST_FAULTS`
/// (`slow=50,reset=20`: thousandths answered SlowDown, and reset).
enum TestBucket {
    Memory(Arc<virtax_storage::bucket::MemoryObjects>),
    Remote(Box<RemoteBucket>),
    /// With `VIRTAX_TEST_POOL=real`: the store `VIRTAX_REAL_POOL_*` names,
    /// for the bench only; it is not slowed or broken on purpose.
    Real(Arc<virtax_storage::bucket::Remote>),
    /// With `VIRTAX_TEST_POOL=zonal`: the zonal client over the zonal
    /// stand-in, its limits as measured on the store (ten mutations of a
    /// name in ten seconds; moves onto a key ten at once, then two and a half
    /// a second).
    Zonal(Box<ZonalBucket>),
}

struct ZonalBucket {
    stand_in: virtax_bucket_store::zonal::Zonal,
    objects: Arc<virtax_storage::bucket::zonal::Zonal>,
    _runtime: tokio::runtime::Runtime,
}

impl ZonalBucket {
    fn traffic(&self) -> virtax_storage::bucket::Traffic {
        virtax_storage::bucket::Objects::traffic(self.objects.as_ref())
            .expect("the zonal client counts its traffic")
    }
}

/// `bytes` written at `at` straight into the zonal stand-in's objects, piece
/// by piece: each piece's bytes as they are with `bytes` laid over them, kept
/// as a new writing of its key.
fn forge_on_zonal(
    stand_in: &virtax_bucket_store::zonal::Zonal,
    settings: &virtax_storage::bucket::Settings,
    at: u64,
    bytes: &[u8],
) {
    let pieces = settings.segment / settings.piece;
    let mut done = 0;
    while done < bytes.len() {
        let place = at + done as u64;
        let id = place / settings.piece;
        let within = (place % settings.piece) as usize;
        let len = (bytes.len() - done).min(settings.piece as usize - within);
        let key = format!(
            "{}/{:08x}/{:02x}",
            settings.prefix,
            id / pieces,
            id % pieces
        );
        let mut piece = stand_in
            .object(&key)
            .map(|kept| kept.data[virtax_storage::bucket::HEADER..].to_vec())
            .unwrap_or_default();
        if piece.len() < within + len {
            piece.resize(within + len, 0);
        }
        piece[within..within + len].copy_from_slice(&bytes[done..done + len]);
        stand_in.put(&key, &virtax_storage::bucket::object_of(&piece));
        done += len;
    }
}

struct RemoteBucket {
    store: virtax_bucket_store::Store,
    proxy: virtax_bucket_harness::Proxy,
    objects: Arc<virtax_storage::bucket::Remote>,
    faults: virtax_bucket_harness::Faults,
    _runtime: tokio::runtime::Runtime,
}

fn standing_faults() -> virtax_bucket_harness::Faults {
    let mut faults = virtax_bucket_harness::Faults::default();
    let asked = std::env::var("VIRTAX_TEST_FAULTS").unwrap_or_default();
    for part in asked.split(',').filter(|part| !part.is_empty()) {
        let (name, thousandths) = part.split_once('=').expect("a fault is name=thousandths");
        let share = virtax_bucket_harness::Share::per_mille(thousandths.parse().expect("a number"))
            .expect("at most 1000");
        match name {
            "slow" => faults.slow_down = share,
            "reset" => faults.reset = share,
            other => panic!("no fault is called {other}"),
        }
    }
    faults
}

impl TestBucket {
    fn remote(latency: Duration) -> Self {
        use virtax_storage::bucket as client;
        let runtime = tokio::runtime::Runtime::new().expect("a runtime");
        let store = virtax_bucket_store::Store::new();
        let faults = standing_faults();
        let proxy = runtime.block_on(async {
            let (upstream, task) = store.serve().await.expect("the store serves");
            std::mem::forget(task);
            virtax_bucket_harness::Proxy::start(
                upstream,
                virtax_bucket_harness::Front::Plain,
                virtax_bucket_harness::Faults {
                    first_byte: virtax_bucket_harness::Latency::Fixed(latency),
                    ..faults
                },
                17,
            )
            .await
            .expect("the proxy starts")
        });
        let objects = client::Remote::start(
            client::Config {
                endpoint: client::Endpoint {
                    host: proxy.at().ip().to_string(),
                    port: proxy.at().port(),
                    address: None,
                },
                bucket: virtax_bucket_store::BUCKET.to_owned(),
                region: "us-east-1".to_owned(),
                addressing: client::Addressing::Path,
                service: client::Service::S3,
                credentials: client::Provider::fixed(client::Credentials {
                    access_key: virtax_bucket_store::ACCESS_KEY.to_owned(),
                    secret: client::Secret::new(virtax_bucket_store::SECRET_KEY.to_owned()),
                    token: None,
                }),
                wire: client::Wire::Plain,
                deadlines: client::Deadlines {
                    connect: Duration::from_secs(1),
                    first_byte: Duration::from_secs(2),
                    stall: Duration::from_secs(2),
                    ..client::Deadlines::default()
                },
            },
            client::FetchSettings::default(),
            std::num::NonZeroUsize::new(4).expect("not 0"),
        )
        .expect("the client starts");
        Self::Remote(Box::new(RemoteBucket {
            store,
            proxy,
            objects: Arc::new(objects),
            faults,
            _runtime: runtime,
        }))
    }

    fn zonal() -> Self {
        use virtax_storage::bucket::zonal as client;
        let runtime = tokio::runtime::Runtime::new().expect("a runtime");
        let stand_in = virtax_bucket_store::zonal::Zonal::new();
        // As from outside the bucket's zone, every new stream is redirected
        // once; with VIRTAX_TEST_ZONAL_LIMITS=off, a name's mutations and a
        // key's moves are not limited (the store's limits are the default).
        stand_in.switch(|switches| {
            switches.redirect = true;
            if std::env::var("VIRTAX_TEST_ZONAL_LIMITS").is_ok_and(|limits| limits == "off") {
                switches.mutations = None;
            }
        });
        let at = runtime.block_on(async {
            let (at, task) = stand_in.serve().await.expect("the stand-in serves");
            std::mem::forget(task);
            at
        });
        let objects = client::Zonal::start(
            client::Config {
                bucket: virtax_bucket_store::zonal::BUCKET
                    .trim_start_matches("projects/_/buckets/")
                    .to_owned(),
                host: String::from("127.0.0.1"),
                port: at.port(),
                address: Some(at),
                wire: virtax_storage::bucket::Wire::Plain,
                bearer: Arc::new(client::NoToken),
                settings: client::Settings::default(),
            },
            std::num::NonZeroUsize::new(4).expect("not 0"),
        )
        .expect("the client starts");
        Self::Zonal(Box::new(ZonalBucket {
            stand_in,
            objects: Arc::new(objects),
            _runtime: runtime,
        }))
    }

    fn real() -> (Self, String) {
        let (config, prefix) =
            virtax_bucket_harness::real::store_from_env("pool").expect("the real store's settings");
        let mut settings = virtax_storage::bucket::FetchSettings::default();
        if std::env::var("VIRTAX_TEST_HEDGE").is_ok_and(|hedge| hedge == "off") {
            settings.hedge = virtax_storage::bucket::Hedge::Off;
        }
        let remote = virtax_storage::bucket::Remote::start(
            config,
            settings,
            std::env::var("VIRTAX_TEST_BUCKET_THREADS")
                .ok()
                .and_then(|threads| threads.parse().ok())
                .and_then(std::num::NonZeroUsize::new)
                .unwrap_or(std::num::NonZeroUsize::new(8).expect("not 0")),
        )
        .expect("the client starts");
        (Self::Real(Arc::new(remote)), prefix)
    }

    fn objects(&self) -> Arc<dyn virtax_storage::bucket::Objects> {
        match self {
            Self::Real(remote) => Arc::clone(remote) as Arc<dyn virtax_storage::bucket::Objects>,
            Self::Memory(objects) => Arc::new(Arc::clone(objects)),
            Self::Remote(remote) => {
                Arc::clone(&remote.objects) as Arc<dyn virtax_storage::bucket::Objects>
            }
            Self::Zonal(zonal) => {
                Arc::clone(&zonal.objects) as Arc<dyn virtax_storage::bucket::Objects>
            }
        }
    }

    fn set_latency(&self, latency: Duration) {
        match self {
            Self::Real(_) => panic!("a real store is not slowed on purpose"),
            Self::Memory(objects) => objects.set_latency(latency),
            Self::Remote(remote) => remote.proxy.set(virtax_bucket_harness::Faults {
                first_byte: virtax_bucket_harness::Latency::Fixed(latency),
                ..remote.faults
            }),
            Self::Zonal(zonal) => zonal
                .stand_in
                .switch(|switches| switches.latency = (!latency.is_zero()).then_some(latency)),
        }
    }

    fn set_broken(&self, broken: bool) {
        match self {
            Self::Real(_) => panic!("a real store is not broken on purpose"),
            Self::Memory(objects) => objects.set_broken(broken),
            Self::Remote(remote) => remote.proxy.set(match broken {
                true => virtax_bucket_harness::Faults {
                    reset: virtax_bucket_harness::Share::ALL,
                    ..remote.faults
                },
                false => remote.faults,
            }),
            // Every stream's first message answered UNAVAILABLE: the client
            // asks again until it gives up, as on a store that is down.
            Self::Zonal(zonal) => zonal
                .stand_in
                .switch(|switches| switches.unavailable = if broken { 1000 } else { 0 }),
        }
    }

    fn read_bytes(&self) -> u64 {
        match self {
            Self::Real(remote) => remote.client().traffic().received,
            Self::Memory(objects) => objects.read_bytes(),
            Self::Remote(remote) => remote.store.read_bytes(),
            Self::Zonal(zonal) => zonal.traffic().received,
        }
    }

    fn snapshot(&self) -> Vec<(String, bytes::Bytes)> {
        match self {
            Self::Real(_) => panic!("a real store is not listed whole"),
            Self::Memory(objects) => objects.snapshot(),
            Self::Remote(remote) => remote.store.snapshot(),
            Self::Zonal(zonal) => zonal
                .stand_in
                .keys()
                .into_iter()
                .filter_map(|key| {
                    let kept = zonal.stand_in.object(&key)?;
                    Some((key, bytes::Bytes::from(kept.data)))
                })
                .collect(),
        }
    }

    fn requests(&self) -> u64 {
        match self {
            Self::Real(remote) => remote.client().traffic().requests,
            Self::Memory(objects) => objects.requests(),
            Self::Remote(remote) => remote.store.requests(),
            Self::Zonal(zonal) => zonal.traffic().requests,
        }
    }
}

impl Place {
    fn new(pool_size: u64, segment: u64, chunk: u64) -> Self {
        Self::new_of_blocks(pool_size, segment, chunk, 512)
    }

    /// As [`Place::new`], its file pool's blocks `block` bytes long, as a
    /// pool whose volumes take nothing smaller.
    fn new_of_blocks(pool_size: u64, segment: u64, chunk: u64, block: u32) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        // With VIRTAX_TEST_POOL_FILE, the file pool is that file, on a disk of
        // its own: for a bench run alone, never for tests run together.
        let pool_file = std::env::var_os("VIRTAX_TEST_POOL_FILE")
            .map_or_else(|| dir.path().join("pool"), std::path::PathBuf::from);
        let pool = Arc::new(FilePool::create(&pool_file, pool_size, block).expect("a file pool"));
        let bucket = bucket_for(pool_size, segment);
        let tally = bucket
            .as_ref()
            .filter(|_| std::env::var_os("VIRTAX_TEST_TALLY").is_some())
            .map(|(objects, _)| Arc::new(tally::Tally::new(objects.objects())));
        Self {
            record: Record::new("pool-a", pool_size, segment),
            dir,
            pool,
            bucket,
            tally,
            segment,
            chunk,
        }
    }

    fn small() -> Self {
        Self::new(512 * MIB, 4 * MIB, 2 * MIB)
    }

    /// As [`Place::small`], its file pool's blocks `block` bytes long.
    fn small_of_blocks(block: u32) -> Self {
        Self::new_of_blocks(512 * MIB, 4 * MIB, 2 * MIB, block)
    }

    /// As [`Place::small`], its pool on a bucket held in memory whatever
    /// `VIRTAX_TEST_POOL` says, appending or not, and the bucket itself: for
    /// the tests of what a bucket pool alone does.
    fn small_on_memory(appending: bool) -> (Self, Arc<virtax_storage::bucket::MemoryObjects>) {
        let mut place = Self::small();
        let objects = Arc::new(match appending {
            true => virtax_storage::bucket::MemoryObjects::appending(),
            false => virtax_storage::bucket::MemoryObjects::default(),
        });
        let settings = suite_settings(512 * MIB, place.segment);
        place.bucket = Some((TestBucket::Memory(Arc::clone(&objects)), settings));
        place.tally = None;
        (place, objects)
    }

    /// As [`Place::small_on_memory`], its segments `segment` bytes long,
    /// and so its pieces a quarter of that.
    fn on_memory_of(
        segment: u64,
        appending: bool,
    ) -> (Self, Arc<virtax_storage::bucket::MemoryObjects>) {
        let mut place = Self::new(512 * MIB, segment, segment / 2);
        let objects = Arc::new(match appending {
            true => virtax_storage::bucket::MemoryObjects::appending(),
            false => virtax_storage::bucket::MemoryObjects::default(),
        });
        let settings = suite_settings(512 * MIB, place.segment);
        place.bucket = Some((TestBucket::Memory(Arc::clone(&objects)), settings));
        place.tally = None;
        (place, objects)
    }

    /// As [`Place::small`], its pool on the zonal client over the zonal
    /// stand-in whatever `VIRTAX_TEST_POOL` says: for the tests of what the
    /// zonal store itself does.
    fn small_on_zonal() -> Self {
        let mut place = Self::small();
        let mut settings = suite_settings(512 * MIB, place.segment);
        // A request's own deadline and the volume's patience as in
        // production: the store's tests wait out its limits as a worker
        // would, past the suite's shorter ones, which a machine loaded with
        // other tests can outrun while the stand-in paces its moves.
        let production = virtax_storage::bucket::Settings::new("", 0, 1);
        settings.request = production.request;
        settings.patience = production.patience;
        place.bucket = Some((TestBucket::zonal(), settings));
        place.tally = None;
        place
    }

    fn worker(&self, node: &str) -> Arc<Engine> {
        match &self.bucket {
            Some((bucket @ TestBucket::Remote(_), settings))
                if std::env::var_os("VIRTAX_TEST_RECORD").is_some() =>
            {
                self.worker_on(
                    node,
                    Arc::new(sent::PoolRecorded {
                        inner: Arc::new(virtax_storage::bucket::BucketPool::new(
                            Arc::new(sent::Recorded {
                                inner: bucket.objects(),
                                node: node.to_owned(),
                            }),
                            settings.clone(),
                        )),
                        node: node.to_owned(),
                    }),
                )
            }
            _ => self.worker_on(node, self.base()),
        }
    }

    /// A pool volume of the place's pool for one worker, to give it as it is
    /// or wrapped: the file, or a pool volume of its own over the bucket.
    fn base(&self) -> Arc<dyn PoolIo> {
        match &self.bucket {
            Some((objects, settings)) => Arc::new(virtax_storage::bucket::BucketPool::new(
                match &self.tally {
                    Some(tally) => Arc::clone(tally) as Arc<dyn virtax_storage::bucket::Objects>,
                    None => objects.objects(),
                },
                settings.clone(),
            )),
            None => Arc::clone(&self.pool) as Arc<dyn PoolIo>,
        }
    }

    /// Whether the place's pool is the file, which a test may look at itself.
    #[allow(dead_code)]
    fn on_the_file(&self) -> bool {
        self.bucket.is_none()
    }

    /// Reads the pool's bytes at `at`, as the pool has them, past any worker.
    fn pool_read(&self, at: u64, into: &mut [u8]) {
        match &self.bucket {
            None => {
                use std::os::unix::fs::FileExt;
                std::fs::File::open(self.dir.path().join("pool"))
                    .expect("the pool's file")
                    .read_exact_at(into, at)
                    .expect("a read of the pool's file");
            }
            Some(_) => self.base().read(at, into).expect("a read of the bucket"),
        }
    }

    /// Writes `bytes` into the pool at `at`, past any worker: a test making
    /// a state, which the tally does not hold to the shapes' rules.
    fn pool_write(&self, at: u64, bytes: &[u8]) {
        tally::FORGING.with(|forging| forging.set(true));
        let _done = Forged;
        match &self.bucket {
            None => {
                use std::os::unix::fs::FileExt;
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(self.dir.path().join("pool"))
                    .expect("the pool's file")
                    .write_all_at(bytes, at)
                    .expect("a write to the pool's file");
            }
            // The zonal client writes over a piece only as the store allows
            // (a piece that grows on the record's word): what a test forges,
            // the stand-in keeps at once, as another writer's whole write.
            Some((TestBucket::Zonal(zonal), settings)) => {
                forge_on_zonal(&zonal.stand_in, settings, at, bytes);
            }
            Some(_) => {
                let pool = self.base();
                pool.write(at, bytes).expect("a write to the bucket");
                pool.flush().expect("the bucket takes it");
            }
        }
    }

    /// Everything the pool holds, to compare before and after.
    fn pool_snapshot(&self) -> Vec<u8> {
        match &self.bucket {
            None => std::fs::read(self.dir.path().join("pool")).expect("the pool"),
            Some((objects, _)) => objects
                .snapshot()
                .into_iter()
                .flat_map(|(key, data)| {
                    let mut entry = key.into_bytes();
                    entry.push(0);
                    entry.extend_from_slice(&(data.len() as u64).to_le_bytes());
                    entry.extend_from_slice(&data);
                    entry
                })
                .collect(),
        }
    }

    fn set_delay(&self, delay: Duration) {
        match &self.bucket {
            None => self.pool.set_delay(delay),
            Some((objects, _)) => objects.set_latency(delay),
        }
    }

    fn set_broken(&self, broken: bool) {
        match &self.bucket {
            None => self.pool.set_broken(broken),
            Some((objects, _)) => objects.set_broken(broken),
        }
    }

    fn read_bytes(&self) -> u64 {
        match &self.bucket {
            None => self.pool.read_bytes(),
            Some((objects, _)) => objects.read_bytes(),
        }
    }

    fn commands(&self) -> u64 {
        match &self.bucket {
            None => self.pool.commands(),
            Some((objects, _)) => objects.requests(),
        }
    }

    fn worker_on(&self, node: &str, pool: Arc<dyn PoolIo>) -> Arc<Engine> {
        self.worker_with(node, pool, virtax_storage::engine::PIECES)
    }

    fn worker_with(&self, node: &str, pool: Arc<dyn PoolIo>, pieces: usize) -> Arc<Engine> {
        let pools: HashMap<PoolName, Arc<dyn PoolIo>> =
            HashMap::from([(PoolName::from("pool-a"), pool)]);
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: self.dir.path().join(node),
            pools,
            chunk: self.chunk,
            segment: self.segment,
            cluster: self.record.view(node),
            pieces,
        })
        .expect("an engine")
    }
}

type Held = Box<dyn FnOnce() + Send>;

struct Gated {
    pool: Arc<dyn PoolIo>,
    gate: Mutex<Option<(bool, Vec<Held>)>>,
}

impl Gated {
    fn new(pool: Arc<dyn PoolIo>) -> Self {
        Self {
            pool,
            gate: Mutex::new(None),
        }
    }

    fn hold_all_but_the_next(&self) {
        *self.gate.lock().expect("gate") = Some((false, Vec::new()));
    }

    fn held(&self) -> usize {
        self.gate
            .lock()
            .expect("gate")
            .as_ref()
            .map_or(0, |(_, held)| held.len())
    }

    fn release(&self) {
        let held = self.gate.lock().expect("gate").take();
        for command in held.into_iter().flat_map(|(_, held)| held) {
            command();
        }
    }
}

impl Through for Gated {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        let mut gate = self.gate.lock().expect("gate");
        match gate.as_mut() {
            Some((passed, held)) if *passed => {
                let pool = Arc::clone(&self.pool);
                held.push(Box::new(move || pool.read_then(at, len, done)));
            }
            Some((passed, _)) => {
                *passed = true;
                drop(gate);
                self.pool.read_then(at, len, done);
            }
            None => {
                drop(gate);
                self.pool.read_then(at, len, done);
            }
        }
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        self.pool.give_back(at, len)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(Gated);

/// A write the pool holds: where, what, and whom to answer.
type HeldWrite = (u64, Arc<[u8]>, WriteDone);

/// A pool whose queued writes, those the push makes, are held until they
/// are let go, or failed: nothing written reaches it, though it has room.
struct WritesHeld {
    pool: Arc<dyn PoolIo>,
    held: Mutex<Option<Vec<HeldWrite>>>,
    failing: AtomicBool,
    /// Writes refused while failing: how often the push tried again.
    refused: AtomicU64,
    /// Writes at the start of a segment this large pass, held never: a
    /// segment's header, written as it is granted. 0: none pass.
    passes_headers_of: AtomicU64,
    /// While set, a place given back is answered not let go of yet, as a
    /// bucket does while a put of it is on its way, and kept among
    /// `held_give_backs`.
    give_backs_held: AtomicBool,
    /// Places answered not let go of yet, and still so until let go of
    /// (`let_held_give_backs_go`), whether or not new ones are held.
    held_give_backs: Mutex<std::collections::BTreeSet<u64>>,
    /// While set, a flush waits before it reaches the pool, and is counted
    /// among `flushes_waiting`: what was written before it is in the pool,
    /// not yet put.
    flushes_held: AtomicBool,
    flushes_waiting: AtomicU64,
    /// Once set, the next give-back let go of in a life (a kept one tried
    /// again) waits before it reaches the pool, said by `give_back_paused`,
    /// until `give_back_resumed`: the window between a retry's copy of what
    /// is kept and its try.
    give_back_pause: AtomicBool,
    give_back_paused: AtomicBool,
    give_back_resumed: AtomicBool,
}

impl WritesHeld {
    fn new(pool: Arc<dyn PoolIo>) -> Self {
        Self {
            give_backs_held: AtomicBool::new(false),
            flushes_held: AtomicBool::new(false),
            flushes_waiting: AtomicU64::new(0),
            give_back_pause: AtomicBool::new(false),
            give_back_paused: AtomicBool::new(false),
            give_back_resumed: AtomicBool::new(false),
            held_give_backs: Mutex::new(std::collections::BTreeSet::new()),
            pool,
            held: Mutex::new(Some(Vec::new())),
            failing: AtomicBool::new(false),
            refused: AtomicU64::new(0),
            passes_headers_of: AtomicU64::new(0),
        }
    }

    fn hold(&self) {
        let mut held = self.held.lock().expect("held");
        if held.is_none() {
            *held = Some(Vec::new());
        }
    }

    /// How many writes it holds now.
    /// Answers every place given back from now on not let go of yet, as a
    /// put of it were on its way; or no longer any new one (those already
    /// answered so stay so until `let_held_give_backs_go`).
    fn hold_give_backs(&self, held: bool) {
        self.give_backs_held.store(held, Ordering::SeqCst);
    }

    /// The puts of the places answered not let go of yet have landed.
    fn let_held_give_backs_go(&self) {
        self.give_backs_held.store(false, Ordering::SeqCst);
        self.held_give_backs
            .lock()
            .expect("held give-backs")
            .clear();
    }

    fn holds(&self) -> usize {
        self.held.lock().expect("held").as_ref().map_or(0, Vec::len)
    }

    /// Fails the first write it holds, holding the others still.
    fn fail_one(&self) {
        let first = self
            .held
            .lock()
            .expect("held")
            .as_mut()
            .filter(|held| !held.is_empty())
            .map(|held| held.remove(0));
        if let Some((_, _, done)) = first {
            done(Err(PoolFailure(String::from("the pool fails this write"))));
        }
    }

    /// Lets the first write it holds land, holding the others still.
    fn let_one_go(&self) {
        let first = self
            .held
            .lock()
            .expect("held")
            .as_mut()
            .filter(|held| !held.is_empty())
            .map(|held| held.remove(0));
        if let Some((at, data, done)) = first {
            self.pool.write_then(at, data, done);
        }
    }

    fn let_go(&self) {
        let held = self.held.lock().expect("held").take();
        for (at, data, done) in held.into_iter().flatten() {
            self.pool.write_then(at, data, done);
        }
    }

    /// Fails every write held and every write from now on, as a pool gone
    /// silent and then refusing does: a push waiting on one gives up, and
    /// waits, as it does on any failed write, until the engine stops.
    fn fail(&self) {
        self.failing.store(true, Ordering::SeqCst);
        let held = self
            .held
            .lock()
            .expect("held")
            .replace(Vec::new())
            .unwrap_or_default();
        for (_, _, done) in held {
            done(Err(PoolFailure(String::from("the pool fails every write"))));
        }
    }
}

impl Through for WritesHeld {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }
    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.pool.refresh()
    }
    fn block(&self) -> u32 {
        self.pool.block()
    }
    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if self.failing.load(Ordering::SeqCst) {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Err(PoolFailure(String::from("the pool fails every write")));
        }
        self.pool.write(at, data)
    }
    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        if self.failing.load(Ordering::SeqCst) {
            return Err(PoolFailure(String::from("the pool fails every write")));
        }
        self.pool.write_zeroes(at, len)
    }
    fn flush(&self) -> Result<(), PoolFailure> {
        if self.flushes_held.load(Ordering::SeqCst) {
            self.flushes_waiting.fetch_add(1, Ordering::SeqCst);
            while self.flushes_held.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(5));
            }
            self.flushes_waiting.fetch_sub(1, Ordering::SeqCst);
        }
        self.pool.flush()
    }
    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.pool.read_then(at, len, done);
    }
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if self.failing.load(Ordering::SeqCst) {
            self.refused.fetch_add(1, Ordering::SeqCst);
            done(Err(PoolFailure(String::from("the pool fails every write"))));
            return;
        }
        let segment = self.passes_headers_of.load(Ordering::SeqCst);
        if segment > 0 && at.is_multiple_of(segment) {
            self.pool.write_then(at, data, done);
            return;
        }
        let mut held = self.held.lock().expect("held");
        match held.as_mut() {
            Some(held) => {
                held.push((at, data, done));
            }
            None => {
                drop(held);
                self.pool.write_then(at, data, done);
            }
        }
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        let mut held = self.held_give_backs.lock().expect("held give-backs");
        if held.contains(&at) || self.give_backs_held.load(Ordering::SeqCst) {
            held.insert(at);
            return Ok(virtax_storage::engine::LetGo::NotYet);
        }
        drop(held);
        self.pool.give_back(at, len)
    }

    fn life(&self, at: u64) -> u64 {
        self.pool.life(at)
    }

    fn new_life(&self, at: u64, len: u64) {
        self.pool.new_life(at, len);
    }

    fn give_back_in(
        &self,
        at: u64,
        len: u64,
        life: u64,
    ) -> Result<Option<virtax_storage::engine::LetGo>, virtax_storage::engine::PoolFailure> {
        // Only the test's own retry, never a layer's idle look: those hand
        // kept give-backs back too, and pausing one would hold its layer.
        // It pauses before the hold is looked at, so that it may be paused
        // while the put is on its way and go on once it has landed.
        if thread::current().name() == Some("the-retry")
            && self.give_back_pause.swap(false, Ordering::SeqCst)
        {
            self.give_back_paused.store(true, Ordering::SeqCst);
            while !self.give_back_resumed.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(5));
            }
        }
        {
            let mut held = self.held_give_backs.lock().expect("held give-backs");
            if held.contains(&at) || self.give_backs_held.load(Ordering::SeqCst) {
                held.insert(at);
                return Ok(Some(virtax_storage::engine::LetGo::NotYet));
            }
        }
        self.pool.give_back_in(at, len, life)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(WritesHeld);

/// The pool as a worker's host reaches it, for a test of a power loss: once
/// its power is cut ([`Powered::cut`]) nothing more of the host's engine
/// reaches the pool, as nothing more runs on a host without power. The
/// worker's own disk is cut after it ([`PowerLoss::cut`]): what the engine
/// made safe there before the cut is kept, as it would be had the power gone
/// a moment later, and nothing written to the pool after the cut stays.
struct Powered {
    pool: Arc<dyn PoolIo>,
    off: AtomicBool,
}

impl Powered {
    fn new(pool: Arc<dyn PoolIo>) -> Arc<Self> {
        Arc::new(Self {
            pool,
            off: AtomicBool::new(false),
        })
    }

    /// The host's power goes: from now on nothing of its engine reaches the
    /// pool, then the worker's disk at `root` loses what was not made safe.
    fn cut(&self, root: &std::path::Path) -> virtax_storage::durable::PowerLoss {
        self.off.store(true, Ordering::SeqCst);
        virtax_storage::durable::PowerLoss::cut(root)
    }

    fn off(&self) -> bool {
        self.off.load(Ordering::SeqCst)
    }

    fn unpowered() -> PoolFailure {
        PoolFailure(String::from("the host has no power"))
    }
}

impl Through for Powered {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }
    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if self.off() {
            return Err(Self::unpowered());
        }
        self.pool.write(at, data)
    }
    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        if self.off() {
            return Err(Self::unpowered());
        }
        self.pool.write_zeroes(at, len)
    }
    fn flush(&self) -> Result<(), PoolFailure> {
        if self.off() {
            return Err(Self::unpowered());
        }
        self.pool.flush()
    }
    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        if self.off() {
            done(Err(Self::unpowered()));
            return;
        }
        self.pool.write_then(at, data, done);
    }
    fn give_back(&self, at: u64, len: u64) -> Result<virtax_storage::engine::LetGo, PoolFailure> {
        if self.off() {
            return Err(Self::unpowered());
        }
        self.pool.give_back(at, len)
    }
    fn give_back_in(
        &self,
        at: u64,
        len: u64,
        life: u64,
    ) -> Result<Option<virtax_storage::engine::LetGo>, PoolFailure> {
        if self.off() {
            return Err(Self::unpowered());
        }
        self.pool.give_back_in(at, len, life)
    }
    fn delete(&self, at: u64, len: u64, freed: Option<&str>) -> Result<bool, PoolFailure> {
        if self.off() {
            return Err(Self::unpowered());
        }
        self.pool.delete(at, len, freed)
    }
    fn forget(&self, at: u64, len: u64) {
        if !self.off() {
            self.pool.forget(at, len);
        }
    }
    fn fresh(&self, at: u64, len: u64) {
        if !self.off() {
            self.pool.fresh(at, len);
        }
    }
    fn unwritten(&self, at: u64, len: u64) {
        if !self.off() {
            self.pool.unwritten(at, len);
        }
    }
    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        if !self.off() {
            self.pool.shaped(at, len, shape);
        }
    }
    fn new_life(&self, at: u64, len: u64) {
        if !self.off() {
            self.pool.new_life(at, len);
        }
    }
    fn owned_by(&self, at: u64, len: u64, owner: &str) {
        if !self.off() {
            self.pool.owned_by(at, len, owner);
        }
    }
    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        if !self.off() {
            self.pool.held_by(holds);
        }
    }
}

through!(Powered);

/// Fails the run, with every watched layer's state and the pool's, when a
/// test has not ended by its limit: a stall shows what waits on what.
struct Watch {
    done: Arc<AtomicBool>,
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.done.store(true, Ordering::SeqCst);
    }
}

fn watch(what: &str, limit: Duration, place: &Place, layers: &[(&Arc<Engine>, &str)]) -> Watch {
    let done = Arc::new(AtomicBool::new(false));
    let watched: Vec<(Arc<Engine>, String)> = layers
        .iter()
        .map(|(engine, layer)| (Arc::clone(engine), (*layer).to_owned()))
        .collect();
    let record = Arc::clone(&place.record.state);
    let (what, ended) = (what.to_owned(), Arc::clone(&done));
    thread::spawn(move || {
        let since = Instant::now();
        while since.elapsed() < limit {
            if ended.load(Ordering::SeqCst) {
                return;
            }
            thread::sleep(Duration::from_millis(100));
        }
        let (free, kept) = {
            let state = record
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (state.free(), state.kept)
        };
        // Past the harness's capture of what a test says: it exits next.
        use std::io::Write;
        let mut err = std::io::stderr();
        let _ = writeln!(
            err,
            "WATCH {what}: not ended within {limit:?}; the pool: {free} free, {kept} kept"
        );
        for (engine, layer) in &watched {
            let name = LayerName::from(layer.as_str());
            let _ = writeln!(
                err,
                "WATCH {what}: {layer}: room seen {:?}; {:?}\nWATCH {what}: {layer}: its last decisions about room:\n{}",
                engine.last_room(),
                engine.log_stats(&name),
                engine.traced(&name).join("\n")
            );
        }
        std::process::exit(101);
    });
    Watch { done }
}

struct Model {
    bytes: Vec<u8>,
}

impl Model {
    fn new(size: u64) -> Self {
        Self {
            bytes: vec![0; size as usize],
        }
    }

    fn write(&mut self, disk: &Disk, at: u64, data: &[u8]) {
        disk.write(at, data).expect("a write");
        self.bytes[at as usize..at as usize + data.len()].copy_from_slice(data);
    }

    /// Records `data` written at `at` by another, straight to the disk.
    fn wrote(&mut self, at: u64, data: &[u8]) {
        self.bytes[at as usize..at as usize + data.len()].copy_from_slice(data);
    }

    fn zero(&mut self, disk: &Disk, at: u64, len: u64) {
        disk.write_zeroes(at, len).expect("write zeroes");
        self.bytes[at as usize..(at + len) as usize].fill(0);
    }

    fn check(&self, disk: &Disk) {
        let mut seed = 99;
        let size = self.bytes.len() as u64;
        let mut whole = vec![0; size as usize];
        disk.read(0, &mut whole).expect("a read of the whole disk");
        assert!(whole == self.bytes, "the whole disk differs from the model");
        for _ in 0..200 {
            seed = next(seed);
            let at = (seed >> 11) % (size / 512) * 512;
            let len = ((seed >> 40) % 64 + 1) * 512;
            let len = len.min(size - at);
            let mut read = vec![0; len as usize];
            disk.read(at, &mut read).expect("a read");
            assert!(
                read[..] == self.bytes[at as usize..(at + len) as usize],
                "{len} bytes at {at} differ"
            );
        }
    }
}

fn next(seed: u64) -> u64 {
    seed.wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407)
}

fn pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state = next(state);
            (state >> 56) as u8
        })
        .collect()
}

fn scribble(model: &mut Model, disk: &Disk, seed: u64, writes: usize) {
    let size = model.bytes.len() as u64;
    let mut state = seed;
    for index in 0..writes {
        state = next(state);
        let sectors = match index % 4 {
            0 => 1,
            1 => 8,
            2 => 8 * ((state >> 50) % 64 + 1),
            _ => (state >> 30) % 4000 + 1,
        };
        let len = (sectors * 512).min(size);
        let at = (state >> 9) % ((size - len) / 512 + 1) * 512;
        if index % 17 == 16 {
            model.zero(disk, at, len);
        } else {
            model.write(disk, at, &pattern(state, len as usize));
        }
    }
}

fn settle(engine: &Engine) {
    assert!(
        engine.settle(Duration::from_secs(60)),
        "the engine did not settle"
    );
}

#[test]
fn writes_read_back_from_the_live_layer() {
    let place = Place::small();
    place.record.put("v", 64 * MIB, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    assert!(Arc::ptr_eq(
        &disk,
        &engine.warm(&VolumeName::from("v")).expect("warm again")
    ));
    let mut model = Model::new(64 * MIB);
    scribble(&mut model, &disk, 1, 600);
    model.check(&disk);
    disk.flush().expect("a flush");
    settle(&engine);
    let told = place.record.told();
    assert!(told.iter().any(|told| matches!(told, Told::Pushed { .. })));
    let mut buffer = [0; 100];
    assert!(matches!(
        disk.read(1, &mut buffer),
        Err(DiskError::Unaligned { .. })
    ));
    let mut buffer = [0; 1024];
    assert!(matches!(
        disk.read(64 * MIB - 512, &mut buffer),
        Err(DiskError::OutOfRange { .. })
    ));
}

#[test]
fn a_chain_four_deep_reads_the_same_on_another_worker() {
    let place = Place::small();
    let size = 48 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    let disk = first.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(size);
    let mut layers = Vec::new();
    for round in 0..4u64 {
        scribble(&mut model, &disk, 100 + round, 300);
        model.write(
            &disk,
            round * 7 * MIB + 3 * 512,
            &pattern(round, (5 * MIB) as usize),
        );
        let next = format!("v-{}", round + 1);
        first
            .freeze(&VolumeName::from("v"), LayerName::from(next.as_str()))
            .expect("freeze");
        layers.push(format!("v-{round}"));
        model.check(&disk);
    }
    settle(&first);
    for layer in &layers {
        assert!(
            place
                .record
                .whole(&AnyLayer::Disk(LayerName::from(layer.as_str())))
        );
        assert!(
            place
                .record
                .sealed(&AnyLayer::Disk(LayerName::from(layer.as_str())))
                >= 2
        );
    }
    let frozen: Vec<&str> = layers.iter().map(String::as_str).collect();
    place
        .record
        .put("copy", size, &frozen, Some("copy-0"), Some("worker-1"));
    let second = place.worker("worker-1");
    let copy = second
        .warm(&VolumeName::from("copy"))
        .expect("warm the copy");
    let read_before = place.read_bytes();
    model.check(&copy);
    assert!(
        place.read_bytes() > read_before,
        "the copy read nothing from the pool"
    );
    // The pool's reads are counted for the whole place, where the first
    // worker's volume goes on with its own work: the copy's own counts say
    // what it fetched.
    let fetched_once: u64 = copy.chunks().iter().map(|chunks| chunks.fetched).sum();
    model.check(&copy);
    assert_eq!(
        copy.chunks()
            .iter()
            .map(|chunks| chunks.fetched)
            .sum::<u64>(),
        fetched_once,
        "kept chunks were read from the pool again"
    );
    let mut copy_model = Model {
        bytes: model.bytes.clone(),
    };
    scribble(&mut copy_model, &copy, 555, 200);
    copy_model.check(&copy);
    model.check(&disk);
    place
        .record
        .put("same", size, &frozen, Some("same-0"), None);
    let same = second
        .warm(&VolumeName::from("same"))
        .expect("warm a second copy");
    model.check(&same);
    let fetched: u64 = copy.chunks().iter().map(|chunks| chunks.fetched).sum();
    let pool_bytes: u64 = copy.chunks().iter().map(|chunks| chunks.pool_bytes).sum();
    assert!(fetched > 0 && pool_bytes == fetched * place.chunk);
    let shared = same.chunks();
    assert!(
        shared
            .iter()
            .all(|chunks| chunks.fetched == 0 && chunks.pool_bytes == 0),
        "a second volume did not share kept chunks: {shared:?}"
    );
    assert_eq!(
        shared.iter().map(|chunks| chunks.found).sum::<u64>(),
        fetched,
        "the second volume found every chunk the first fetched"
    );
    same.log_chunks();
}

#[test]
fn a_freeze_while_writing_splits_the_writes_at_the_order() {
    let place = Place::small();
    let blocks = 2048u64;
    let size = blocks * 4096;
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let started = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let threads = 4u64;
    let mut handles = Vec::new();
    for thread_index in 0..threads {
        let disk = Arc::clone(&disk);
        let (started, done, stop) = (Arc::clone(&started), Arc::clone(&done), Arc::clone(&stop));
        let written = Arc::clone(&written);
        handles.push(thread::spawn(move || {
            let mut log = Vec::new();
            let mut stamp = 0u64;
            while !stop.load(Ordering::SeqCst) {
                let block = thread_index + (stamp % (blocks / threads)) * threads;
                let after_done = done.load(Ordering::SeqCst);
                let mut data = vec![0u8; 4096];
                data[..8].copy_from_slice(&(stamp + 1).to_le_bytes());
                data[8..16].copy_from_slice(&block.to_le_bytes());
                disk.write(block * 4096, &data).expect("a write");
                let before_start = !started.load(Ordering::SeqCst);
                log.push((block, stamp, before_start, after_done));
                written.fetch_add(1, Ordering::SeqCst);
                stamp += 1;
            }
            log
        }));
    }
    let more_writes = |than: u64| {
        while written.load(Ordering::SeqCst) < than + 2 * blocks {
            thread::yield_now();
        }
    };
    more_writes(0);
    started.store(true, Ordering::SeqCst);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    done.store(true, Ordering::SeqCst);
    more_writes(written.load(Ordering::SeqCst));
    stop.store(true, Ordering::SeqCst);
    let logs: Vec<_> = handles
        .into_iter()
        .flat_map(|handle| handle.join().expect("a writer"))
        .collect();
    settle(&engine);
    place.record.put("frozen", size, &["v-0"], None, None);
    let other = place.worker("worker-1");
    let frozen = other
        .warm(&VolumeName::from("frozen"))
        .expect("warm the frozen volume");
    assert!(matches!(
        frozen.write(0, &[0; 512]),
        Err(DiskError::ReadOnly(_))
    ));
    let mut seen_before = 0;
    let mut seen_after = 0;
    for block in 0..blocks {
        let mine: Vec<_> = logs.iter().filter(|entry| entry.0 == block).collect();
        let floor = mine
            .iter()
            .filter(|entry| entry.2)
            .map(|entry| entry.1)
            .max();
        let ceiling = mine
            .iter()
            .filter(|entry| entry.3)
            .map(|entry| entry.1)
            .min();
        let mut data = vec![0; 4096];
        frozen.read(block * 4096, &mut data).expect("a read");
        let stamp = u64::from_le_bytes(data[..8].try_into().expect("8 bytes")).wrapping_sub(1);
        if data.iter().all(|byte| *byte == 0) {
            assert!(
                floor.is_none(),
                "block {block} lost a write made before the freeze"
            );
            continue;
        }
        assert_eq!(
            u64::from_le_bytes(data[8..16].try_into().expect("8 bytes")),
            block
        );
        if let Some(floor) = floor {
            assert!(
                stamp >= floor,
                "block {block}: {stamp} is older than {floor}"
            );
            seen_before += 1;
        }
        if let Some(ceiling) = ceiling {
            assert!(
                stamp < ceiling,
                "block {block}: {stamp} was written after the freeze"
            );
            seen_after += 1;
        }
    }
    assert!(seen_before > 0 && seen_after > 0);
    assert!(place.record.told().iter().any(|told| matches!(
        told,
        Told::Frozen { volume, live, .. } if volume.as_str() == "v" && live.as_str() == "v-1"
    )));
}

#[test]
fn readers_of_one_chunk_share_one_fetch_and_the_first_bytes_come_first() {
    let place = Place::new(512 * MIB, 64 * MIB, 16 * MIB);
    let size = 64 * MIB;
    place.record.put("v", size, &[], Some("v-0"), None);
    let writer = place.worker("worker-0");
    let disk = writer.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(size);
    model.write(&disk, 0, &pattern(5, (40 * MIB) as usize));
    writer
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&writer);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let gate = Arc::new(Gated::new(place.base()));
    let reader = place.worker_on("worker-1", Arc::clone(&gate) as Arc<dyn PoolIo>);
    let copy = reader.warm(&VolumeName::from("copy")).expect("warm");
    place.set_delay(Duration::from_millis(25));
    let mut readers = Vec::new();
    for index in 0..12u64 {
        let copy = Arc::clone(&copy);
        let expected = model.bytes[(index * 1_300_000 / 4096 * 4096) as usize..][..4096].to_vec();
        readers.push(thread::spawn(move || {
            let at = index * 1_300_000 / 4096 * 4096;
            let mut data = vec![0; 4096];
            copy.read(at, &mut data).expect("a read");
            assert!(data == expected, "4 KiB at {at} differ");
        }));
    }
    for reader in readers {
        reader.join().expect("a reader");
    }
    let chunks = copy.chunks();
    assert_eq!(
        chunks.iter().map(|chunks| chunks.fetched).sum::<u64>(),
        1,
        "the readers of one chunk did not share one fetch"
    );
    place.set_delay(Duration::ZERO);

    gate.hold_all_but_the_next();
    let at = 16 * MIB + 9 * MIB;
    let expected = model.bytes[at as usize..][..4096].to_vec();
    let (answered, answer) = std::sync::mpsc::channel();
    thread::spawn({
        let copy = Arc::clone(&copy);
        move || {
            let mut data = vec![0; 4096];
            copy.read(at, &mut data).expect("a read");
            let _ = answered.send(data);
        }
    });
    let first = answer
        .recv_timeout(Duration::from_secs(60))
        .expect("the first 4 KiB are answered while the rest of their chunk is held back");
    assert!(first == expected, "the first 4 KiB differ");
    assert!(
        gate.held() > 0,
        "the rest of the chunk was not left to follow"
    );
    gate.release();
    let mut chunk = vec![0; (16 * MIB) as usize];
    copy.read(32 * MIB, &mut chunk).expect("a whole chunk");
    assert!(chunk[..] == model.bytes[(32 * MIB) as usize..(48 * MIB) as usize]);
    model.check(&copy);
}

#[test]
fn a_live_log_comes_back_after_the_storage_server_stops() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 7, 300);
        disk.flush().expect("a flush");
        settle(&engine);
        place.set_delay(Duration::from_millis(200));
        scribble(&mut model, &disk, 8, 300);
        disk.flush().expect("a flush");
        let _ = engine.stop();
        place.set_delay(Duration::ZERO);
    }
    let local = place.dir.path().join("worker-0/layers/v-0");
    let last = std::fs::read_dir(&local)
        .expect("the layer's files")
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
        .max()
        .expect("a log file");
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(local.join(last.to_string()))
        .expect("the last log file");
    let torn = pattern(1, 4096);
    use std::os::unix::fs::FileExt;
    let mut probe = vec![0; 4096];
    let mut at = 4096;
    while at + 4096 <= place.segment {
        std::fs::File::open(local.join(last.to_string()))
            .expect("the log")
            .read_exact_at(&mut probe, at)
            .expect("a probe");
        if probe.iter().all(|byte| *byte == 0) {
            break;
        }
        at += 4096;
    }
    file.write_all_at(&torn, at).expect("a torn tail");
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    scribble(&mut model, &disk, 9, 200);
    model.check(&disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&engine);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    model.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

fn stats(engine: &Engine, layer: &str) -> virtax_storage::engine::LogStats {
    engine
        .log_stats(&LayerName::from(layer))
        .expect("the engine has the layer")
}

fn overwrite(model: &mut Model, disk: &Disk, rounds: u64, region: u64) {
    for round in 0..rounds {
        let data = pattern(round + 1, region as usize);
        model.write(disk, 0, &data);
    }
}

#[test]
fn a_segment_counts_only_the_bytes_a_read_can_still_reach() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    overwrite(&mut model, &disk, 60, MIB);
    model.write(&disk, 4 * MIB, &pattern(99, (2 * MIB) as usize));
    model.zero(&disk, 5 * MIB, MIB);
    let found = stats(&engine, "v-0");
    let live: u64 = found.live.values().sum();
    assert_eq!(live, 2 * MIB, "{found:?}");
    assert!(found.end > 60 * MIB, "{found:?}");
    model.check(&disk);
}

#[test]
fn a_live_log_is_read_back_from_its_newest_checkpoint_after_a_restart() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let checkpoint = {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 41, 600);
        disk.flush().expect("a flush");
        settle(&engine);
        scribble(&mut model, &disk, 42, 50);
        disk.flush().expect("a flush");
        settle(&engine);
        let _ = engine.stop();
        let found = stats(&engine, "v-0");
        assert!(
            found.checkpoint > 4096,
            "no checkpoint was written: {found:?}"
        );
        found.checkpoint
    };
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    let found = stats(&engine, "v-0");
    assert_eq!(found.replayed_from, checkpoint, "{found:?}");
    model.check(&disk);
    scribble(&mut model, &disk, 43, 200);
    model.check(&disk);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&engine);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    model.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

/// A worker started again under a running machine orders its volume warm
/// again; the storage server, which has it open, answers at once and asks the
/// worker nothing about it: only an open asks, and only an open waits for
/// the worker's view.
#[test]
fn a_volume_warmed_again_while_it_is_open_is_not_asked_for_again() {
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    engine.warm(&VolumeName::from("v")).expect("warm");
    let asks = place.record.state.lock().expect("record").volume_asks;
    assert_eq!(asks, 1, "the open asked once");
    for _ in 0..3 {
        engine.warm(&VolumeName::from("v")).expect("warm again");
    }
    assert_eq!(
        place.record.state.lock().expect("record").volume_asks,
        asks,
        "warming an open volume again asks nothing"
    );
}

#[test]
fn a_live_layer_opens_on_another_worker_from_its_checkpoint_in_the_pool() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 51, 700);
        disk.flush().expect("a flush");
        settle(&engine);
        assert!(stats(&engine, "v-0").checkpoint > 4096);
        let _ = engine.stop();
    }
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on another worker");
    let found = stats(&other, "v-0");
    assert!(found.replayed_from > 4096, "{found:?}");
    model.check(&disk);
    scribble(&mut model, &disk, 52, 700);
    disk.flush().expect("a flush");
    settle(&other);
    model.check(&disk);
    let _ = other.stop();
    let later = stats(&other, "v-0");
    assert!(later.checkpoint > found.replayed_from, "{later:?}");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    let disk = third
        .warm(&VolumeName::from("v"))
        .expect("warm on a third worker");
    assert_eq!(stats(&third, "v-0").replayed_from, later.checkpoint);
    model.check(&disk);
}

#[test]
fn a_live_log_without_a_checkpoint_is_read_back_from_its_start() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 61, 20);
        disk.flush().expect("a flush");
        settle(&engine);
        assert_eq!(stats(&engine, "v-0").checkpoint, 0);
        let _ = engine.stop();
    }
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    assert_eq!(stats(&engine, "v-0").replayed_from, 4096);
    model.check(&disk);
    drop(engine);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("warm elsewhere");
    assert_eq!(stats(&other, "v-0").replayed_from, 4096);
    model.check(&disk);
}

fn held(record: &Record, layer: &str) -> usize {
    segments_of(record, &AnyLayer::Disk(LayerName::from(layer)))
}

fn local_files(place: &Place, node: &str, layer: &str) -> usize {
    std::fs::read_dir(place.dir.path().join(node).join("layers").join(layer))
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse::<u32>().ok())
                .count()
        })
        .unwrap_or(0)
}

#[test]
fn a_region_written_over_and_over_keeps_the_log_near_what_its_map_reaches() {
    let place = Place::small();
    let size = 64 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.write(&disk, 16 * MIB, &pattern(3, (8 * MIB) as usize));
    let mut most = 0;
    for round in 0..300u64 {
        let at = (round * 37 % 16) * 256 * 1024;
        model.write(&disk, at, &pattern(round + 10, 256 * 1024));
        if round % 50 == 49 {
            disk.flush().expect("a flush");
            settle(&engine);
            most = most.max(held(&place.record, "v-0"));
        }
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let found = stats(&engine, "v-0");
    let reached: u64 = found.live.values().sum();
    assert!(!found.given_back.is_empty(), "{found:?}");
    let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
    assert!(
        in_the_pool <= reached / 100 * LOG_BOUND_PERCENT + 12 * 4 * MIB,
        "the pool holds {in_the_pool} bytes of the log for {reached} a read reaches; {found:?}"
    );
    assert!(
        (most as u64) * 4 * MIB < 160 * MIB,
        "the log reached {most} segments, for 75 MiB written"
    );
    assert!(local_files(&place, "worker-0", "v-0") <= held(&place.record, "v-0"));
    model.check(&disk);
    let _ = engine.stop();
    drop(disk);
    drop(engine);
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    let _ = engine.stop();
    drop(disk);
    drop(engine);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on another worker");
    model.check(&disk);
    for round in 0..100u64 {
        model.write(
            &disk,
            (round % 8) * MIB,
            &pattern(round + 500, MIB as usize),
        );
    }
    model.check(&disk);
    other
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&other);
    model.check(&disk);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

#[test]
fn a_full_disk_written_over_at_random_keeps_its_log_within_its_bound_over_what_it_holds() {
    let place = Place::new(1024 * MIB, 4 * MIB, 2 * MIB);
    let size = 64 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at + 1, MIB as usize));
    }
    let mut state = 77u64;
    let mut most = 0;
    for round in 0..4000u64 {
        state = next(state);
        let len = [65536u64, 262_144, 16384][(round % 3) as usize];
        let at = (state >> 11) % (size / len) * len;
        model.write(&disk, at, &pattern(state, len as usize));
        if round % 500 == 499 {
            disk.flush().expect("a flush");
            settle(&engine);
            let found = stats(&engine, "v-0");
            let reached: u64 = found.live.values().sum();
            let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
            most = most.max(in_the_pool);
            let holding = found.live.len() as u64 * 4 * MIB;
            assert!(
                holding <= reached / 100 * LOG_BOUND_PERCENT + 5 * 4 * MIB,
                "after {round} writes the log's segments that a read reaches come to {} MiB for {} MiB it reaches",
                holding / MIB,
                reached / MIB
            );
            assert!(
                in_the_pool <= holding + 12 * 4 * MIB,
                "after {round} writes the pool holds {} MiB of the log, {} MiB of it in segments not given back yet",
                in_the_pool / MIB,
                (in_the_pool - holding) / MIB
            );
        }
    }
    model.check(&disk);
    eprintln!(
        "the pool held at most {} MiB of the log of a 64 MiB disk",
        most / MIB
    );
}

/// The most the pool holds of a live layer's log whose map reaches `reached`
/// bytes, as the engine bounds it: segments holding what a read reaches, at
/// most its bound over it and 4 more; dead ones waiting out two checkpoints of
/// at least 4 segments each before they are given back; two checkpoints of a
/// segment each; the segment being written and the one being pushed.
fn most_a_log_holds(reached: u64, segment: u64) -> u64 {
    reached / 100 * LOG_BOUND_PERCENT + (4 + 2 * 4 + 2 + 2) * segment
}

#[test]
fn a_log_cleaned_while_it_is_written_and_stopped_in_the_middle_reads_the_same_everywhere() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let mut given_back = false;
    for cycle in 0..8u64 {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        model.check(&disk);
        scribble(&mut model, &disk, 700 + cycle, 400);
        disk.flush().expect("a flush");
        if cycle % 2 == 1 {
            settle(&engine);
            given_back |= !stats(&engine, "v-0").given_back.is_empty();
        } else {
            thread::sleep(Duration::from_millis(30 * cycle));
        }
        model.check(&disk);
        let _ = engine.stop();
    }
    assert!(given_back, "no segment was ever given back");
    let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
    assert!(
        in_the_pool <= most_a_log_holds(size, 4 * MIB),
        "the pool holds {in_the_pool} bytes of the log of a {size}-byte disk"
    );
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    scribble(&mut model, &disk, 990, 200);
    let mut at_freeze = Model::new(size);
    at_freeze.bytes.clone_from(&model.bytes);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    scribble(&mut model, &disk, 991, 100);
    settle(&engine);
    model.check(&disk);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    at_freeze.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

/// Opens volume "v" on `node`, checks it against `model`, writes `region`
/// MiB at `at` MiB and flushes it while the pool takes no writes, so that
/// the write is on this worker's disk alone, and stops.
fn write_kept_locally(place: &Place, node: &str, model: &mut Model, at: u64, seed: u64) {
    let engine = place.worker(node);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    place.set_broken(true);
    model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
    disk.flush().expect("a flush, kept on this worker's disk");
    let _ = engine.stop();
    place.set_broken(false);
}

fn open_on(place: &Place, node: &str) {
    place.record.put("v", 8 * MIB, &[], Some("v-0"), Some(node));
}

fn pushed_on(place: &Place, node: &str, model: &mut Model, at: u64, seed: u64) {
    let engine = place.worker(node);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    model.check(&disk);
    model.write(&disk, at * MIB, &pattern(seed, MIB as usize));
    disk.flush().expect("a flush");
    settle(&engine);
    let _ = engine.stop();
}

#[test]
fn a_flushed_write_survives_a_restart_on_the_worker_a_live_layer_moved_to() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 1);
    open_on(&place, "worker-1");
    write_kept_locally(&place, "worker-1", &mut model, 2, 2);
    let engine = place.worker("worker-1");
    model.check(
        &engine
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-1 after a restart"),
    );
}

#[test]
fn a_live_layer_that_comes_back_to_a_worker_is_not_read_from_what_that_worker_kept_before() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 11);
    open_on(&place, "worker-1");
    pushed_on(&place, "worker-1", &mut model, 1, 12);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 3, 13);
    write_kept_locally(&place, "worker-0", &mut model, 4, 14);
    let engine = place.worker("worker-0");
    model.check(
        &engine
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-0 after a restart"),
    );
    settle(&engine);
    let _ = engine.stop();
    open_on(&place, "worker-2");
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-2"),
    );
}

#[test]
fn a_worker_that_restarts_before_it_writes_to_a_layer_it_took_over_goes_on_in_its_own_segments() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 21);
    open_on(&place, "worker-1");
    {
        let engine = place.worker("worker-1");
        model.check(&engine.warm(&VolumeName::from("v")).expect("warm"));
        let _ = engine.stop();
    }
    pushed_on(&place, "worker-1", &mut model, 5, 22);
    write_kept_locally(&place, "worker-1", &mut model, 6, 23);
    pushed_on(&place, "worker-1", &mut model, 7, 24);
    open_on(&place, "worker-2");
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-2"),
    );
}

#[test]
fn a_drop_on_a_worker_the_volume_is_no_longer_open_on_touches_none_of_its_layers() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 31);
    open_on(&place, "worker-1");
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on worker-1");
    model.check(&disk);
    model.write(&disk, 2 * MIB, &pattern(32, MIB as usize));
    disk.flush().expect("a flush");
    let told_before = place.record.told().len();
    place.record.put("v", 8 * MIB, &[], Some("v-0"), None);
    let first = place.worker("worker-0");
    first
        .drop_volume(&VolumeName::from("v"))
        .expect("a drop where the volume is not open");
    open_on(&place, "worker-1");
    let told: Vec<Told> = {
        let state = place.record.state.lock().expect("record");
        state.told[told_before..]
            .iter()
            .filter(|(node, _)| node.as_str() == "worker-0")
            .map(|(_, told)| told.clone())
            .collect()
    };
    assert_eq!(
        told,
        vec![Told::Dropped(VolumeName::from("v"))],
        "the worker the volume is not open on only says it let the volume go"
    );
    assert!(
        first.log_stats(&LayerName::from("v-0")).is_none(),
        "it opened nothing"
    );
    model.write(&disk, 3 * MIB, &pattern(33, MIB as usize));
    disk.flush().expect("a flush");
    settle(&other);
    model.check(&disk);
    other
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&other);
    place
        .record
        .put("copy", 8 * MIB, &["v-0"], Some("copy-0"), None);
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

/// As above, with nothing worker-1 wrote after its take-over in the pool at
/// worker-0's drop (its pool fails every write): worker-0, whose own log is
/// all the pool shows of the layer, still only says it let the volume go.
#[test]
fn a_drop_on_a_worker_the_volume_is_no_longer_open_on_tells_nothing_of_a_take_over_not_yet_pushed()
{
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    pushed_on(&place, "worker-0", &mut model, 0, 34);
    open_on(&place, "worker-1");
    let gated = Arc::new(WritesHeld::new(place.base()));
    let other = place.worker_on("worker-1", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on worker-1");
    gated.fail();
    model.write(&disk, 2 * MIB, &pattern(35, MIB as usize));
    disk.flush().expect("a flush");
    let told_before = place.record.told().len();
    place.record.put("v", 8 * MIB, &[], Some("v-0"), None);
    let first = place.worker("worker-0");
    first
        .drop_volume(&VolumeName::from("v"))
        .expect("a drop where the volume is not open");
    let told: Vec<Told> = {
        let state = place.record.state.lock().expect("record");
        state.told[told_before..]
            .iter()
            .filter(|(node, _)| node.as_str() == "worker-0")
            .map(|(_, told)| told.clone())
            .collect()
    };
    assert_eq!(
        told,
        vec![Told::Dropped(VolumeName::from("v"))],
        "the worker the volume is not open on only says it let the volume go"
    );
    assert!(
        first.log_stats(&LayerName::from("v-0")).is_none(),
        "it opened nothing"
    );
    let _ = first.stop();
    drop(disk);
    let _ = other.stop_within(Duration::ZERO);
    gated.let_go();
    assert!(other.stop(), "worker-1's threads have ended");
}

#[test]
fn a_warm_right_behind_a_drop_on_one_storage_server_opens_the_volume_whole_again() {
    let place = Place::small();
    let size = 8 * MIB;
    let mut model = Model::new(size);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(&mut model, &disk, 41, 200);
    disk.flush().expect("a flush");
    place.set_delay(Duration::from_millis(100));
    let told_before = place.record.told().len();
    let started = std::time::Instant::now();
    engine
        .drop_volume(&VolumeName::from("v"))
        .expect("the drop");
    let held = started.elapsed();
    place.set_delay(Duration::ZERO);
    let live = place.record.told()[told_before..]
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the drop froze the live layer under a new one");
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "the frozen layer is whole in the pool once the drop is done"
    );
    place
        .record
        .put("v", size, &["v-0"], Some(live.as_str()), Some("worker-0"));
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm right after the drop");
    model.check(&disk);
    scribble(&mut model, &disk, 42, 50);
    model.check(&disk);
    assert!(held > Duration::from_millis(300), "the drop took {held:?}");
}

#[test]
fn a_storage_server_told_to_stop_pushes_what_was_written_first() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        place.set_delay(Duration::from_millis(50));
        scribble(&mut model, &disk, 51, 300);
        disk.flush().expect("a flush");
        assert!(
            stats(&engine, "v-0").pushed < stats(&engine, "v-0").end,
            "something is still to be pushed when the stop comes"
        );
        assert!(
            engine.push_then_stop(Duration::from_secs(60)),
            "everything is pushed before it stops"
        );
        place.set_delay(Duration::ZERO);
    }
    std::fs::remove_dir_all(place.dir.path().join("worker-0")).expect("worker-0's disk is gone");
    open_on(&place, "worker-1");
    let other = place.worker("worker-1");
    model.check(
        &other
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-1"),
    );
}

/// The kind a segment's header gives a layer's map, at byte 6.
const MAP_KIND: u8 = 2;

#[test]
fn a_sealed_segment_that_holds_another_layer_is_said_given_twice_naming_both() {
    let place = Place::small();
    let size = 8 * MIB;
    for (volume, live, next) in [("v", "v-0", "v-1"), ("w", "w-0", "w-1")] {
        place
            .record
            .put(volume, size, &[], Some(live), Some("worker-0"));
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from(volume)).expect("warm");
        let mut model = Model::new(size);
        scribble(&mut model, &disk, 61, 100);
        engine
            .freeze(&VolumeName::from(volume), LayerName::from(next))
            .expect("freeze");
        settle(&engine);
        let _ = engine.stop();
    }
    let map_at = |layer: &str| {
        let sealed: Vec<u64> = {
            let state = place.record.state.lock().expect("record");
            state
                .segments
                .iter()
                .filter(|segment| {
                    matches!(&segment.usage, Use::Sealed { layer: held } if *held == AnyLayer::Disk(LayerName::from(layer)))
                })
                .map(|segment| segment.at)
                .collect()
        };
        sealed
            .into_iter()
            .find(|at| {
                let mut header = vec![0; 4096];
                place.pool_read(*at, &mut header);
                header[..4] == *b"VXSG" && header[6] == MAP_KIND
            })
            .expect("the sealed segment of the layer's map")
    };
    let (ours, theirs) = (map_at("v-0"), map_at("w-0"));
    let mut header = vec![0; 4096];
    place.pool_read(theirs, &mut header);
    place.pool_write(ours, &header);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let other = place.worker("worker-1");
    let refused = other
        .warm(&VolumeName::from("copy"))
        .err()
        .expect("a layer overwritten in the pool is not opened")
        .to_string();
    assert!(
        refused.contains("v-0") && refused.contains("w-0") && refused.contains("given twice"),
        "{refused}"
    );
}

#[test]
fn a_frozen_layer_left_unfinished_is_finished_after_a_restart() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 21, 400);
        // All pushed before the pool breaks, the log within its bound (what
        // it holds given back as far as its checkpoints reach): a broken pool takes no checkpoint and
        // gives nothing back, so a log over its bound at the break stays
        // over it, and each write after waits that bound's longest (10 s)
        // before it goes on. Through a slower pool the log was at times
        // still over it here, and the test took 100 writes of 10 s each. The
        // layer is still left unfinished by what the broken pool cannot take.
        settle(&engine);
        let until = Instant::now() + Duration::from_secs(60);
        loop {
            let now = stats(&engine, "v-0");
            if !now.throttled && now.pushed == now.end {
                break;
            }
            assert!(
                Instant::now() < until,
                "the log within its bound, all pushed: {now:?}"
            );
            thread::sleep(Duration::from_millis(10));
        }
        place.set_broken(true);
        // A few writes the broken pool cannot take: enough to leave the
        // layer unfinished, too few to bring its log over its bound.
        scribble(&mut model, &disk, 22, 5);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        thread::sleep(Duration::from_millis(100));
        let _ = engine.stop();
        place.set_broken(false);
    }
    assert!(!place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    assert!(matches!(
        other.warm(&VolumeName::from("copy")),
        Err(EngineError::NotWhole(_))
    ));
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    settle(&engine);
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "{:?}",
        place.record.told()
    );
    assert_eq!(
        place
            .record
            .wholes_of(&AnyLayer::Disk(LayerName::from("v-0"))),
        [None],
        "a layer finished by a storage server started again after its writing names no place: it does not know them all"
    );
    place
        .record
        .put("copy-2", size, &["v-0"], Some("copy-2-0"), Some("worker-1"));
    model.check(
        &other
            .warm(&VolumeName::from("copy-2"))
            .expect("warm the copy"),
    );
}

#[test]
fn a_live_layer_opens_on_another_worker_from_the_pool() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 31, 500);
        disk.flush().expect("a flush");
        settle(&engine);
    }
    let elsewhere = place.worker("worker-2");
    assert!(matches!(
        elsewhere.warm(&VolumeName::from("v")),
        Err(EngineError::OpenElsewhere { .. })
    ));
    drop(elsewhere);
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("warm on another worker");
    model.check(&disk);
    scribble(&mut model, &disk, 32, 300);
    model.check(&disk);
    other
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    settle(&other);
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), None);
    let third = place.worker("worker-3");
    model.check(
        &third
            .warm(&VolumeName::from("copy"))
            .expect("warm the copy"),
    );
}

#[test]
fn a_flush_is_answered_while_nothing_has_reached_the_pool() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let pool = Arc::new(FilePool::create(&dir.path().join("pool"), 64 * MIB, 512).expect("a pool"));
    // The pool has room and holds what is written to it: nothing reaches it
    // while the flush is answered.
    let gated = Arc::new(WritesHeld::new(Arc::clone(&pool) as Arc<dyn PoolIo>));
    let record = Record::range("pool-a", 0, 64 * MIB, 4 * MIB);
    record.put("v", 8 * MIB, &[], Some("v-0"), None);
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: dir.path().join("worker-0"),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::clone(&gated) as Arc<dyn PoolIo>,
        )]),
        chunk: 2 * MIB,
        segment: 4 * MIB,
        cluster: record.view("worker-0"),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(8 * MIB);
    scribble(&mut model, &disk, 41, 12);
    disk.flush().expect("a flush");
    model.check(&disk);
    assert!(
        !record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Pushed { .. }))
    );
    assert_eq!(engine.left_to_push(), vec![LayerName::from("v-0")]);
    gated.let_go();
}

#[test]
fn a_dropped_volume_is_pushed_and_given_up_and_warms_again_from_the_pool() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    place.record.put("w", size, &[], Some("w-0"), None);
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    engine.warm(&VolumeName::from("w")).expect("warm another");
    scribble(&mut model, &disk, 51, 300);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", size, &["v-0"], Some("v-1"), None);
    scribble(&mut model, &disk, 52, 300);
    let layers = place.dir.path().join("worker-0").join("layers");
    assert!(layers.join("v-0").exists() && layers.join("v-1").exists());

    engine.drop_volume(&volume).expect("drop");
    assert_eq!(
        place.record.told().last(),
        Some(&Told::Dropped(volume.clone()))
    );
    let fresh = place
        .record
        .told()
        .iter()
        .find_map(|told| match told {
            Told::Frozen {
                volume: frozen,
                live,
                ..
            } if *frozen == volume && live.as_str() != "v-1" => Some(live.clone()),
            _ => None,
        })
        .expect("the written live layer is frozen when the volume is dropped");
    assert!(place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-1"))),
        "what was written to the live layer is whole in the pool once the volume is dropped"
    );
    assert!(engine.disk(&volume).is_none());
    assert!(!layers.join("v-0").exists() && !layers.join("v-1").exists());
    place
        .record
        .put("v", size, &["v-0", "v-1"], Some(fresh.as_str()), None);
    assert!(layers.join("w-0").exists());
    assert!(engine.settle(Duration::from_secs(1)));

    engine.drop_volume(&volume).expect("drop again");
    assert_eq!(
        place.record.told().last(),
        Some(&Told::Dropped(volume.clone()))
    );
    engine
        .drop_volume(&VolumeName::from("nothing"))
        .expect("drop what is not there");

    model.check(&engine.warm(&volume).expect("warm again on this worker"));
    let frozen_before = place.record.told().len();
    engine.drop_volume(&volume).expect("drop");
    assert!(
        !place.record.told()[frozen_before..]
            .iter()
            .any(|told| matches!(told, Told::Frozen { .. })),
        "a live layer nothing was written to is left as it is"
    );
    place.record.put(
        "v",
        size,
        &["v-0", "v-1"],
        Some(fresh.as_str()),
        Some("worker-1"),
    );
    let other = place.worker("worker-1");
    model.check(&other.warm(&volume).expect("warm on another worker"));
}

#[test]
fn a_kept_state_is_fetched_whole_on_another_worker_and_kept_only_once() {
    let place = Place::small();
    let point = PointId::from("p1");
    let state = pattern(61, 9 * MIB as usize + 77);
    let engine = place.worker("worker-0");
    engine.keep_state(&point, &state).expect("keep");
    assert!(
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Kept { point: kept, .. } if *kept == point))
    );
    assert_eq!(place.record.sealed(&AnyLayer::State(point.clone())), 3);
    engine
        .keep_state(&point, &state)
        .expect("keep the same again");
    assert_eq!(place.record.sealed(&AnyLayer::State(point.clone())), 3);
    assert!(matches!(
        engine.keep_state(&point, b"another"),
        Err(EngineError::Invalid(_))
    ));

    let other = place.worker("worker-1");
    assert_eq!(other.fetch_state(&point).expect("fetch"), state);
    assert!(place.record.told().contains(&Told::Fetched {
        point: point.clone(),
        state: state.clone(),
        seen: None,
    }));
    assert!(matches!(
        other.fetch_state(&PointId::from("p2")),
        Err(EngineError::NotWhole(_))
    ));
}

struct Source {
    pages: Vec<Pages>,
    memory: Vec<u8>,
    fail_after: Option<u64>,
    reads: AtomicU64,
}

impl PageSource for Source {
    fn pages(&self) -> Vec<Pages> {
        self.pages.clone()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> std::io::Result<()> {
        let count = self.reads.fetch_add(into.len() as u64, Ordering::SeqCst);
        if self.fail_after.is_some_and(|limit| count >= limit) {
            return Err(std::io::Error::other("the module went away"));
        }
        into.copy_from_slice(&self.memory[from as usize..from as usize + into.len()]);
        Ok(())
    }
}

struct Sink {
    memory: Mutex<Vec<u8>>,
    written: Mutex<Vec<(u64, u64)>>,
    finished: AtomicBool,
}

impl PageSink for Sink {
    fn write(&self, from: u64, data: &[u8]) -> std::io::Result<()> {
        self.memory.lock().expect("sink")[from as usize..from as usize + data.len()]
            .copy_from_slice(data);
        self.written
            .lock()
            .expect("sink")
            .push((from, data.len() as u64));
        Ok(())
    }

    fn finish(&self) -> std::io::Result<()> {
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn layers_of_memory_saved_one_after_another_through_the_same_pieces_come_back_whole() {
    let place = Place::small();
    let size = 32 * MIB;
    let memory = pattern(53, size as usize);
    let pieces = 4;
    let saver = place.worker_with("worker-0", place.base() as Arc<dyn PoolIo>, pieces);
    let bringer = place.worker_with("worker-1", place.base() as Arc<dyn PoolIo>, pieces);
    for (round, length) in [(1, 3 * MIB + 7 * 4096), (2, 9 * MIB + 4096), (3, 6 * MIB)] {
        let pages = vec![Pages {
            from: Bytes(round * MIB),
            size: Bytes(length),
        }];
        let layer = MemoryLayerName::try_from(format!("point-{round}").as_str()).expect("a name");
        let source = Source {
            pages: pages.clone(),
            memory: memory.clone(),
            fail_after: None,
            reads: AtomicU64::new(0),
        };
        saver
            .save_memory(&layer, &source)
            .unwrap_or_else(|error| panic!("save {round}: {error}"));
        let sink = Sink {
            memory: Mutex::new(vec![0; size as usize]),
            written: Mutex::new(Vec::new()),
            finished: AtomicBool::new(false),
        };
        bringer
            .bring_memory(&layer, &sink)
            .unwrap_or_else(|error| panic!("bring {round}: {error}"));
        let brought = sink.memory.lock().expect("sink");
        let (from, to) = ((round * MIB) as usize, (round * MIB + length) as usize);
        assert!(
            brought[from..to] == memory[from..to],
            "layer {round} came back whole"
        );
    }
    let (made, most_out) = saver.pieces();
    assert!(made <= pieces && most_out <= pieces);
}

#[test]
fn memory_far_larger_than_the_pieces_an_engine_holds_is_saved_and_brought_back_whole_through_them()
{
    let place = Place::small();
    let size = 96 * MIB;
    let memory = pattern(31, size as usize);
    let pages = vec![
        Pages {
            from: Bytes(0),
            size: Bytes(3 * 4096),
        },
        Pages {
            from: Bytes(MIB + 4096),
            size: Bytes(90 * MIB),
        },
    ];
    let layer = MemoryLayerName::try_from("point-burst").expect("a name");
    let pieces = 4;
    let saver = place.worker_with("worker-0", place.base() as Arc<dyn PoolIo>, pieces);
    let source = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    saver.save_memory(&layer, &source).expect("save");
    let (made, most_out) = saver.pieces();
    assert!(
        made <= pieces && most_out <= pieces,
        "saving 90 MiB made {made} pieces, {most_out} out at once, for a pool of {pieces}"
    );
    let bringer = place.worker_with("worker-1", place.base() as Arc<dyn PoolIo>, pieces);
    let sink = Sink {
        memory: Mutex::new(vec![0; size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    bringer.bring_memory(&layer, &sink).expect("bring");
    assert!(sink.finished.load(Ordering::SeqCst));
    let (made, most_out) = bringer.pieces();
    assert!(
        made <= pieces && most_out <= pieces,
        "bringing 90 MiB made {made} pieces, {most_out} out at once, for a pool of {pieces}"
    );
    let brought = sink.memory.lock().expect("sink");
    for run in &pages {
        let (from, to) = (run.from.0 as usize, (run.from.0 + run.size.0) as usize);
        assert!(
            brought[from..to] == memory[from..to],
            "the run at {from} came back whole"
        );
    }
}

/// A sink that refuses the write covering byte `refused`, as a module write
/// that cannot lay its pages does, and hands every other to `inner`.
struct Refusing {
    inner: Sink,
    refused: u64,
    /// Whether the write was refused, and how many writes came after.
    refusing: AtomicBool,
    after: AtomicU64,
}

impl PageSink for Refusing {
    fn write(&self, from: u64, data: &[u8]) -> std::io::Result<()> {
        if (from..from + data.len() as u64).contains(&self.refused) {
            self.refusing.store(true, Ordering::SeqCst);
            return Err(std::io::Error::other("the module refuses the write"));
        }
        if self.refusing.load(Ordering::SeqCst) {
            self.after.fetch_add(1, Ordering::SeqCst);
            // Held long enough that the refusing writer has set the bring's
            // stop flag before this writer can start another write.
            std::thread::sleep(Duration::from_millis(100));
        }
        self.inner.write(from, data)
    }

    fn finish(&self) -> std::io::Result<()> {
        self.inner.finish()
    }
}

/// One write of a bring failing, whichever of its writers makes it, fails
/// the bring whole: it says so, the other writers write nothing more, and
/// the layer is never finished, so no region is made over it.
#[test]
fn a_bring_one_of_whose_writes_fails_fails_whole_and_never_finishes_its_layer() {
    let place = Place::small();
    let size = 96 * MIB;
    let memory = pattern(41, size as usize);
    let layer = MemoryLayerName::try_from("point-refused").expect("a name");
    let saver = place.worker_with("worker-0", place.base() as Arc<dyn PoolIo>, 4);
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory,
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    saver.save_memory(&layer, &source).expect("save");
    let bringer = place.worker_with("worker-1", place.base() as Arc<dyn PoolIo>, 4);
    let sink = Refusing {
        inner: Sink {
            memory: Mutex::new(vec![0; size as usize]),
            written: Mutex::new(Vec::new()),
            finished: AtomicBool::new(false),
        },
        refused: 5,
        refusing: AtomicBool::new(false),
        after: AtomicU64::new(0),
    };
    assert!(
        bringer.bring_memory(&layer, &sink).is_err(),
        "a bring one of whose writes failed fails"
    );
    assert!(
        !sink.inner.finished.load(Ordering::SeqCst),
        "and never finishes its layer"
    );
    // A write that starts after the refusal passed the stop flag before the
    // refusing writer set it, a few instructions after its write returned;
    // each such write is held 100 ms, so each of the seven other writers can
    // start at most one, unless that writer is kept off the processor for
    // 100 ms between two adjacent statements.
    assert!(
        sink.after.load(Ordering::SeqCst) <= 7,
        "the other writers write nothing more once one write failed, but for one each that passed the flag before it was set: {} writes came after",
        sink.after.load(Ordering::SeqCst)
    );
}

fn segments_of(record: &Record, layer: &AnyLayer) -> usize {
    let state = record.state.lock().expect("record");
    state
        .segments
        .iter()
        .filter(|segment| segment.layer() == Some(layer))
        .count()
}

fn brought_whole(engine: &Engine, layer: &MemoryLayerName, memory: &[u8]) {
    let sink = Sink {
        memory: Mutex::new(vec![0; memory.len()]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    engine.bring_memory(layer, &sink).expect("bring");
    assert!(sink.finished.load(Ordering::SeqCst));
    assert!(
        *sink.memory.lock().expect("sink") == memory,
        "{layer} differs"
    );
}

#[test]
fn a_layer_of_memory_saved_twice_one_after_the_other_or_at_once_is_in_the_pool_once() {
    let place = Place::small();
    let size = 24 * MIB;
    let memory = pattern(5, size as usize);
    let pages = vec![Pages {
        from: Bytes(0),
        size: Bytes(size),
    }];
    let source = || Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let engine = place.worker("worker-0");
    let once = MemoryLayerName::try_from("once").expect("a name");
    engine.save_memory(&once, &source()).expect("save once");
    let segments = segments_of(&place.record, &AnyLayer::Memory(once.clone()));
    assert!(segments > 1);

    let after = MemoryLayerName::try_from("one-after-the-other").expect("a name");
    engine
        .save_memory(&after, &source())
        .expect("the first save");
    let again = source();
    engine.save_memory(&after, &again).expect("the second save");
    assert_eq!(
        again.reads.load(Ordering::SeqCst),
        0,
        "the second save read the memory again"
    );
    assert_eq!(
        segments_of(&place.record, &AnyLayer::Memory(after.clone())),
        segments
    );

    let together = MemoryLayerName::try_from("at-once").expect("a name");
    let (first, second) = (source(), source());
    thread::scope(|scope| {
        let one = scope.spawn(|| engine.save_memory(&together, &first));
        let two = scope.spawn(|| engine.save_memory(&together, &second));
        one.join().expect("a save").expect("one save");
        two.join().expect("a save").expect("the other save");
    });
    assert_eq!(
        segments_of(&place.record, &AnyLayer::Memory(together.clone())),
        segments
    );

    let other = place.worker("worker-1");
    for layer in [&once, &after, &together] {
        brought_whole(&other, layer, &memory);
    }
}

#[test]
fn a_layer_of_memory_goes_into_the_pool_and_comes_back_whole() {
    let place = Place::small();
    let size = 160 * MIB;
    let memory = pattern(77, size as usize);
    let pages = vec![
        Pages {
            from: Bytes(0),
            size: Bytes(4096),
        },
        Pages {
            from: Bytes(3 * 4096),
            size: Bytes(5 * MIB + 8192),
        },
        Pages {
            from: Bytes(20 * MIB),
            size: Bytes(100 * MIB),
        },
        Pages {
            from: Bytes(size - 4096),
            size: Bytes(4096),
        },
    ];
    let layer = MemoryLayerName::try_from("point-1").expect("a name");
    let engine = place.worker("worker-0");
    let failing = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: Some(80 * MIB),
        reads: AtomicU64::new(0),
    };
    assert!(engine.save_memory(&layer, &failing).is_err());
    assert!(!place.record.whole(&AnyLayer::Memory(layer.clone())));
    let source = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    engine.save_memory(&layer, &source).expect("save");
    let total: u64 = pages.iter().map(|run| run.size.0).sum();
    let read = source.reads.load(Ordering::SeqCst);
    assert!(
        read < total,
        "the second save read {read} of {total} bytes: it did not carry on"
    );
    assert!(place.record.whole(&AnyLayer::Memory(layer.clone())));
    let other = place.worker("worker-1");
    let sink = Sink {
        memory: Mutex::new(vec![0; size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    other.bring_memory(&layer, &sink).expect("bring");
    assert!(sink.finished.load(Ordering::SeqCst));
    let brought = sink.memory.lock().expect("sink");
    for run in &pages {
        let range = run.from.0 as usize..(run.from.0 + run.size.0) as usize;
        assert!(brought[range.clone()] == memory[range], "a run differs");
    }
    let written: u64 = sink
        .written
        .lock()
        .expect("sink")
        .iter()
        .map(|(_, len)| len)
        .sum();
    assert_eq!(written, total);
    assert!(brought[4096..3 * 4096].iter().all(|byte| *byte == 0));
    let missing = MemoryLayerName::try_from("nothing").expect("a name");
    assert!(matches!(
        other.bring_memory(&missing, &sink),
        Err(EngineError::NoSuchLayer(_))
    ));
}

/// A save of a layer of memory cut short and asked again carries on from
/// its record only in places the cluster still holds for the layer: where
/// the record's places are another layer's by then, nothing is written in
/// them, and the layer is saved again from the start in places of its own.
#[test]
fn a_save_carries_on_only_in_places_the_cluster_holds_for_its_layer() {
    let place = Place::small();
    let size = 32 * MIB;
    let memory = pattern(41, size as usize);
    let pages = vec![Pages {
        from: Bytes(0),
        size: Bytes(size),
    }];
    let layer = MemoryLayerName::try_from("point-1").expect("a name");
    let any = AnyLayer::Memory(layer.clone());
    let engine = place.worker("worker-0");
    let failing = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: Some(16 * MIB),
        reads: AtomicU64::new(0),
    };
    assert!(engine.save_memory(&layer, &failing).is_err());
    let other = AnyLayer::Memory(MemoryLayerName::try_from("other").expect("a name"));
    let taken: Vec<u64> = {
        let mut state = place.record.state.lock().expect("record");
        state
            .segments
            .iter_mut()
            .filter(|segment| segment.layer() == Some(&any))
            .map(|segment| {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: other.clone(),
                };
                segment.at
            })
            .collect()
    };
    assert!(!taken.is_empty(), "the cut save held places");
    let marker = vec![0x5a; 4096];
    for at in &taken {
        place.pool_write(at + 4096, &marker);
    }
    let source = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    engine.save_memory(&layer, &source).expect("save");
    for at in &taken {
        let mut there = vec![0; marker.len()];
        place.pool_read(at + 4096, &mut there);
        assert!(
            there == marker,
            "nothing is written in another layer's place at {at}"
        );
    }
    brought_whole(&place.worker("worker-1"), &layer, &memory);
}

#[test]
fn an_imported_file_is_a_base_layer() {
    let place = Place::small();
    let size = 24 * MIB;
    let image = place.dir.path().join("image.ext4");
    let mut content = vec![0u8; size as usize];
    for (at, len) in [
        (0u64, 8192usize),
        (MIB + 512, 3 * 4096),
        (10 * MIB, 2 * MIB as usize),
    ] {
        content[at as usize..at as usize + len].copy_from_slice(&pattern(at, len));
    }
    std::fs::write(&image, &content).expect("an image");
    let engine = place.worker("worker-0");
    let imported = engine
        .import(&LayerName::from("image"), Path::new(&image))
        .expect("import");
    assert_eq!(imported.size, size);
    assert!(imported.data < 3 * MIB);
    assert!(
        place
            .record
            .whole(&AnyLayer::Disk(LayerName::from("image")))
    );
    place.record.put("v", size, &["image"], Some("v-0"), None);
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model { bytes: content };
    model.check(&disk);
    scribble(&mut model, &disk, 3, 100);
    model.check(&disk);
    // The pool's reads are counted for the whole place: the other worker is
    // stopped first, so that only the importing worker's are counted.
    drop(disk);
    let _ = other.stop();
    place.record.put("w", size, &["image"], Some("w-0"), None);
    let local = engine
        .warm(&VolumeName::from("w"))
        .expect("warm where it was imported");
    let read_before = place.read_bytes();
    let mut whole = vec![0; size as usize];
    local.read(0, &mut whole).expect("a read");
    assert_eq!(
        place.read_bytes(),
        read_before,
        "the importing worker read the pool"
    );
}

/// A file whose look for its next data fails part way (EIO, as a failing
/// device answers) is not imported: the import fails with its words, and no
/// layer of it is whole. A look that says no data is left (ENXIO) is the
/// file's end, as before.
#[test]
fn an_import_reads_the_whole_of_its_file_or_fails() {
    let place = Place::small();
    let size = 16 * MIB;
    let image = place.dir.path().join("image.ext4");
    let mut content = vec![0u8; size as usize];
    for at in [0u64, 8 * MIB] {
        content[at as usize..at as usize + 4096].copy_from_slice(&pattern(at, 4096));
    }
    std::fs::write(&image, &content).expect("an image");
    let engine = place.worker("worker-0");
    virtax_storage::engine::look_for_data_fails(Some((4 * MIB, libc::EIO)));
    let failed = engine.import(&LayerName::from("failing"), Path::new(&image));
    virtax_storage::engine::look_for_data_fails(None);
    let said = failed
        .err()
        .expect("an import whose look for data failed fails")
        .to_string();
    assert!(said.contains("looking for data"), "{said}");
    assert!(
        !place
            .record
            .whole(&AnyLayer::Disk(LayerName::from("failing")))
    );
    virtax_storage::engine::look_for_data_fails(Some((12 * MIB, libc::ENXIO)));
    let imported = engine.import(&LayerName::from("ended"), Path::new(&image));
    virtax_storage::engine::look_for_data_fails(None);
    let imported = imported.expect("no data left is the file's end");
    assert_eq!(imported.data, 2 * 4096);
}

#[test]
fn a_layer_imported_twice_is_unreadable_for_good_and_once_is_readable() {
    let place = Place::small();
    let size = 8 * MIB;
    let image = place.dir.path().join("image.ext4");
    std::fs::write(&image, pattern(1, size as usize)).expect("an image");
    let layer = AnyLayer::Disk(LayerName::from("image"));
    let readability = |of: &AnyLayer| {
        let segments = place.record.state.lock().expect("record").segments.clone();
        readability(
            NodeName::from("worker-2"),
            place.segment,
            HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
            of,
            &segments,
        )
        .expect("the headers are read")
    };
    place
        .worker("worker-0")
        .import(&LayerName::from("image"), &image)
        .expect("the first import");
    assert_eq!(readability(&layer), Readability::Readable);

    place
        .worker("worker-1")
        .import(&LayerName::from("image"), &image)
        .expect("the second import");

    let twice = readability(&layer);
    assert!(
        matches!(&twice, Readability::Unreadable { why } if why.starts_with("two segments are its")),
        "{twice:?}"
    );
    place.record.put("v", size, &["image"], Some("v-0"), None);
    assert!(matches!(
        place.worker("worker-2").warm(&VolumeName::from("v")),
        Err(EngineError::Corrupt(unreadable, _)) if unreadable == layer
    ));
    assert_eq!(
        readability(&AnyLayer::Disk(LayerName::from("other"))),
        Readability::Readable
    );
}

fn counted(seed: u64, len: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(len);
    let mut value = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    while data.len() < len {
        value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
        data.extend_from_slice(&value.to_le_bytes());
    }
    data.truncate(len);
    data
}

fn uuid(text: &str) -> [u8; 16] {
    let hex: String = text.chars().filter(|c| *c != '-').collect();
    let mut out = [0; 16];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).expect("a uuid");
    }
    out
}

fn spread(mut times: Vec<Duration>) -> String {
    times.sort();
    format!(
        "min {:?} median {:?} max {:?} of {}",
        times[0],
        times[times.len() / 2],
        times[times.len() - 1],
        times.len()
    )
}

const LIMIT_BYTES: u64 = 16 << 30;
const LIMIT_TIME: Duration = Duration::from_secs(10);

struct Limited {
    pool: virtax_pool::PoolVolume,
    over_the_limit: bool,
    moved: AtomicU64,
    first: std::sync::OnceLock<Instant>,
    passed: AtomicBool,
}

impl Limited {
    fn admit(&self, bytes: u64) -> Result<(), virtax_storage::engine::PoolFailure> {
        let first = *self.first.get_or_init(Instant::now);
        let moved = self.moved.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let within = moved <= LIMIT_BYTES && first.elapsed() <= LIMIT_TIME;
        if within || self.over_the_limit {
            return Ok(());
        }
        self.passed.store(true, Ordering::Relaxed);
        Err(virtax_storage::engine::PoolFailure(format!(
            "the run passed its limit of {LIMIT_BYTES} bytes and {LIMIT_TIME:?} on the pool"
        )))
    }
}

impl Through for Limited {
    fn inner(&self) -> &dyn PoolIo {
        &self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        PoolIo::held_by(&self.pool, holds);
    }

    fn size(&self) -> u64 {
        PoolIo::size(&self.pool)
    }

    fn block(&self) -> u32 {
        PoolIo::block(&self.pool)
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(into.len() as u64)?;
        PoolIo::read(&self.pool, at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(data.len() as u64)?;
        PoolIo::write(&self.pool, at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(len)?;
        PoolIo::write_zeroes(&self.pool, at, len)
    }

    fn flush(&self) -> Result<(), virtax_storage::engine::PoolFailure> {
        self.admit(0)?;
        PoolIo::flush(&self.pool)
    }

    fn read_then(&self, at: u64, len: usize, done: virtax_storage::engine::ReadDone) {
        match self.admit(len as u64) {
            Ok(()) => PoolIo::read_then(&self.pool, at, len, done),
            Err(failure) => done(Err(failure)),
        }
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: virtax_storage::engine::WriteDone) {
        match self.admit(data.len() as u64) {
            Ok(()) => PoolIo::write_then(&self.pool, at, data, done),
            Err(failure) => done(Err(failure)),
        }
    }
}

through!(Limited);

/// The pool the environment names, from this host: sixteen paths from its
/// first address. A variable not set fails the test in words naming it.
fn pool_target(host_id: &str) -> virtax_pool::Target {
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let first: std::net::Ipv4Addr = var("VIRTAX_TRY_POOL_ADDR")
        .parse()
        .expect("VIRTAX_TRY_POOL_ADDR is an IPv4 address");
    virtax_pool::Target {
        paths: (0..16)
            .map(|i| {
                std::net::SocketAddr::from((std::net::Ipv4Addr::from(u32::from(first) + i), 4420))
            })
            .collect(),
        subsystem: var("VIRTAX_TRY_POOL_SUBSYSTEM"),
        host_nqn: var("VIRTAX_TRY_POOL_HOST_NQN"),
        host_id: uuid(host_id),
    }
}

#[test]
#[ignore = "needs the pool: run by worker/storage/try/engine-on-worker"]
fn on_the_pool() {
    let host_id = std::env::var("VIRTAX_ENGINE_HOST_ID").expect("VIRTAX_ENGINE_HOST_ID");
    let local = std::path::PathBuf::from(
        std::env::var("VIRTAX_ENGINE_LOCAL")
            .unwrap_or_else(|_| "/var/tmp/virtax-engine".to_owned()),
    );
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock")
        .as_secs();
    let gib = 1u64 << 30;
    let target = pool_target(&host_id);
    let volume = virtax_pool::PoolVolume::connect(&virtax_pool::Config {
        target,
        nguid: uuid(&std::env::var("VIRTAX_TRY_POOL_NGUID").expect("VIRTAX_TRY_POOL_NGUID")),
        connections: 8,
        timeout: Duration::from_secs(10),
    })
    .expect("storage-2");
    assert!(
        volume.size() >= 192 * gib,
        "storage-2 is {} bytes",
        volume.size()
    );
    println!(
        "storage-2: {} bytes in blocks of {}",
        volume.size(),
        volume.block()
    );
    let limited = Arc::new(Limited {
        pool: volume,
        over_the_limit: std::env::var("VIRTAX_ENGINE_OVER_THE_LIMIT")
            .is_ok_and(|over| over == "yes"),
        moved: AtomicU64::new(0),
        first: std::sync::OnceLock::new(),
        passed: AtomicBool::new(false),
    });
    let pool: Arc<dyn PoolIo> = Arc::clone(&limited) as Arc<dyn PoolIo>;
    let record = Record::range("storage-2", 64 * gib, 192 * gib, 64 * MIB);
    let worker = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: local.join(node),
            pools: HashMap::from([(PoolName::from("storage-2"), Arc::clone(&pool))]),
            chunk: 16 * MIB,
            segment: 64 * MIB,
            cluster: record.view(node),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let name = |what: &str| format!("try-{run}-{what}");
    let size = 8 * gib;
    let written = 1536 * MIB;
    record.put(&name("v"), size, &[], Some(&name("v-0")), None);
    let first = worker("worker-0");
    let disk = first.warm(&VolumeName::from(name("v"))).expect("warm");
    let started = Instant::now();
    for index in 0..written / MIB {
        disk.write(index * MIB, &counted(index, MIB as usize))
            .expect("a write");
    }
    let wrote = started.elapsed();
    disk.flush().expect("a flush");
    settle(&first);
    let pushed = started.elapsed();
    println!(
        "push: {} MiB written locally in {wrote:?}, all in the pool after {pushed:?}: {:.0} MiB/s",
        written / MIB,
        (written / MIB) as f64 / pushed.as_secs_f64()
    );
    let mut seed = run;
    let mut small = HashMap::new();
    let started = Instant::now();
    for _ in 0..20_000 {
        seed = next(seed);
        let at = (seed >> 20) % (written / 4096) * 4096;
        let data = counted(seed, 4096);
        disk.write(at, &data).expect("a write");
        small.insert(at, data);
    }
    settle(&first);
    println!(
        "push: 20000 writes of 4 KiB in the pool after {:?}",
        started.elapsed()
    );
    let started = Instant::now();
    first
        .freeze(&VolumeName::from(name("v")), LayerName::from(name("v-1")))
        .expect("freeze");
    let froze = started.elapsed();
    settle(&first);
    println!(
        "freeze: {froze:?}; the frozen layer whole in the pool after {:?}",
        started.elapsed()
    );
    record.put(&name("c"), size, &[&name("v-0")], Some(&name("c-0")), None);
    let second = worker("worker-1");
    let started = Instant::now();
    let copy = second
        .warm(&VolumeName::from(name("c")))
        .expect("warm the copy");
    println!("warm: the copy's whole map in {:?}", started.elapsed());
    let expect = |at: u64, len: usize| -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        let mut mib = at / MIB;
        while (out.len() as u64) < (at % MIB) + len as u64 {
            let mut data = counted(mib, MIB as usize);
            for block in (0..MIB).step_by(4096) {
                if let Some(small) = small.get(&(mib * MIB + block)) {
                    data[block as usize..block as usize + 4096].copy_from_slice(small);
                }
            }
            out.extend_from_slice(&data);
            mib += 1;
        }
        out.drain(..(at % MIB) as usize);
        out.truncate(len);
        out
    };
    let chunks = written / (16 * MIB);
    let mut firsts = Vec::new();
    let mut wholes = Vec::new();
    assert!(chunks >= 62, "the samples need 62 chunks written");
    for sample in 0..20u64 {
        seed = next(seed);
        let chunk = 2 + sample * 3;
        if sample % 2 == 0 {
            let at = chunk * 16 * MIB + (seed >> 24) % (16 * MIB / 4096) * 4096;
            let mut data = vec![0; 4096];
            let started = Instant::now();
            copy.read(at, &mut data).expect("a read");
            firsts.push(started.elapsed());
            assert!(data == expect(at, 4096), "4 KiB at {at} differ");
        } else {
            let at = chunk * 16 * MIB;
            let mut data = vec![0; (16 * MIB) as usize];
            let started = Instant::now();
            copy.read(at, &mut data).expect("a read");
            wholes.push(started.elapsed());
            assert!(data == expect(at, data.len()), "the chunk at {at} differs");
        }
    }
    println!(
        "read: the first 4 KiB of an unfetched chunk: {}",
        spread(firsts)
    );
    println!("read: a whole chunk of 16 MiB: {}", spread(wholes));
    let started = Instant::now();
    let mut data = vec![0; (256 * MIB) as usize];
    copy.read(gib, &mut data).expect("a read");
    let took = started.elapsed();
    assert!(data == expect(gib, data.len()));
    println!(
        "read: 256 MiB in order in {took:?}: {:.0} MiB/s",
        256.0 / took.as_secs_f64()
    );
    let memory_size = 256 * MIB;
    let memory = counted(run, memory_size as usize);
    let pages = vec![
        Pages {
            from: Bytes(0),
            size: Bytes(64 * MIB),
        },
        Pages {
            from: Bytes(100 * MIB),
            size: Bytes(memory_size - 100 * MIB),
        },
    ];
    let layer = MemoryLayerName::try_from(name("m").as_str()).expect("a name");
    let source = Source {
        pages: pages.clone(),
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let started = Instant::now();
    first.save_memory(&layer, &source).expect("save");
    let saved = started.elapsed();
    let sink = Sink {
        memory: Mutex::new(vec![0; memory_size as usize]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    let started = Instant::now();
    second.bring_memory(&layer, &sink).expect("bring");
    let brought = started.elapsed();
    let total = memory_size - 36 * MIB;
    assert!(
        !limited.passed.load(Ordering::Relaxed),
        "the run passed its limit on the pool"
    );
    println!(
        "memory: {} MiB saved in {saved:?} ({:.0} MiB/s), brought in {brought:?} ({:.0} MiB/s)",
        total / MIB,
        (total / MIB) as f64 / saved.as_secs_f64(),
        (total / MIB) as f64 / brought.as_secs_f64()
    );
    let held = sink.memory.lock().expect("sink");
    for run in &pages {
        let range = run.from.0 as usize..(run.from.0 + run.size.0) as usize;
        assert!(held[range.clone()] == memory[range]);
    }
    drop(held);
    let _ = first.stop();
    let _ = second.stop();
    drop((first, second));
    std::fs::remove_dir_all(&local).expect("the local directory removed");
    println!(
        "on the pool: done, {} MiB moved in {:?}",
        limited.moved.load(Ordering::Relaxed) / MIB,
        limited
            .first
            .get()
            .map(Instant::elapsed)
            .unwrap_or_default()
    );
}

fn word(seed: u64, index: u64) -> u64 {
    let mut value = seed ^ index.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn fill(seed: u64, from: u64, into: &mut [u8]) {
    for (index, bytes) in into.chunks_mut(8).enumerate() {
        let value = word(seed, from / 8 + index as u64).to_le_bytes();
        bytes.copy_from_slice(&value[..bytes.len()]);
    }
}

struct Made {
    seed: u64,
    pages: Vec<Pages>,
}

impl PageSource for Made {
    fn pages(&self) -> Vec<Pages> {
        self.pages.clone()
    }

    fn read(&self, from: u64, into: &mut [u8]) -> std::io::Result<()> {
        fill(self.seed, from, into);
        Ok(())
    }
}

struct Nowhere;

impl PageSink for Nowhere {
    fn write(&self, _: u64, data: &[u8]) -> std::io::Result<()> {
        std::hint::black_box(data);
        Ok(())
    }

    fn finish(&self) -> std::io::Result<()> {
        Ok(())
    }
}

fn every(extent: u64, run: u64, stride: u64) -> Vec<Pages> {
    (0..extent / stride)
        .map(|index| Pages {
            from: Bytes(index * stride),
            size: Bytes(run),
        })
        .collect()
}

fn rate(bytes: u64, took: Duration) -> String {
    format!("{:.2} GB/s", bytes as f64 / took.as_secs_f64() / 1e9)
}

#[test]
#[ignore = "needs the pool and the host module: run by worker/storage/try/bring-on-worker"]
fn bring_on_the_pool() {
    let host_id = std::env::var("VIRTAX_ENGINE_HOST_ID").expect("VIRTAX_ENGINE_HOST_ID");
    let local = std::path::PathBuf::from(
        std::env::var("VIRTAX_ENGINE_LOCAL")
            .unwrap_or_else(|_| "/var/tmp/virtax-engine".to_owned()),
    );
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock")
        .as_secs();
    let gib = 1u64 << 30;
    let connections = std::env::var("VIRTAX_ENGINE_CONNECTIONS")
        .ok()
        .and_then(|count| count.parse().ok())
        .unwrap_or(8);
    let volume = virtax_pool::PoolVolume::connect(&virtax_pool::Config {
        target: pool_target(&host_id),
        nguid: uuid(&std::env::var("VIRTAX_TRY_POOL_NGUID").expect("VIRTAX_TRY_POOL_NGUID")),
        connections,
        timeout: Duration::from_secs(10),
    })
    .expect("storage-2");
    let limited = Arc::new(Limited {
        pool: volume.clone(),
        over_the_limit: std::env::var("VIRTAX_ENGINE_OVER_THE_LIMIT")
            .is_ok_and(|over| over == "yes"),
        moved: AtomicU64::new(0),
        first: std::sync::OnceLock::new(),
        passed: AtomicBool::new(false),
    });
    let pool: Arc<dyn PoolIo> = Arc::clone(&limited) as Arc<dyn PoolIo>;
    let record = Record::range("storage-2", 64 * gib, 192 * gib, 64 * MIB);
    let worker = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: local.join(node),
            pools: HashMap::from([(PoolName::from("storage-2"), Arc::clone(&pool))]),
            chunk: 16 * MIB,
            segment: 64 * MIB,
            cluster: record.view(node),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let extent = 2 * gib;
    let chain = [
        ("base", every(extent, MIB, MIB + 256 * 1024)),
        ("one", every(extent, 64 * 1024, 320 * 1024)),
        ("two", every(extent, 16 * 1024, 128 * 1024)),
        ("three", every(extent, 4096, 64 * 1024)),
    ];
    let layers: Vec<(MemoryLayerName, Made, u64)> = chain
        .iter()
        .enumerate()
        .map(|(index, (what, pages))| {
            let name =
                MemoryLayerName::try_from(format!("try-{run}-{what}").as_str()).expect("a name");
            let bytes = pages.iter().map(|run| run.size.0).sum();
            let made = Made {
                seed: run + index as u64,
                pages: pages.clone(),
            };
            (name, made, bytes)
        })
        .collect();
    let total: u64 = layers.iter().map(|layer| layer.2).sum();
    for (name, made, bytes) in &layers {
        println!(
            "layer {name}: {} runs, {} MiB",
            made.pages.len(),
            bytes / MIB
        );
    }
    let saver = worker("saver");
    let started = Instant::now();
    thread::scope(|scope| {
        for (name, made, _) in &layers {
            let saver = &saver;
            scope.spawn(move || saver.save_memory(name, made).expect("save"));
        }
    });
    println!(
        "save: {} MiB of 4 layers at once in {:?}: {}",
        total / MIB,
        started.elapsed(),
        rate(total, started.elapsed())
    );
    let bringer = worker("bringer");
    let control = virtax_host_module::Control::open().expect("the module's control device");
    let module = virtax_storage::memory::module();
    let into_module = |suffix: &str| -> Duration {
        let names: Vec<MemoryLayerName> = layers
            .iter()
            .map(|(name, _, _)| {
                let received =
                    MemoryLayerName::try_from(format!("{name}{suffix}").as_str()).expect("a name");
                control
                    .receive(&received, Bytes(extent))
                    .expect("receive")
                    .expect("a new layer");
                received
            })
            .collect();
        let started = Instant::now();
        thread::scope(|scope| {
            for ((name, _, _), received) in layers.iter().zip(&names) {
                let (bringer, module) = (&bringer, &module);
                scope.spawn(move || {
                    let sink = module.incoming(received).expect("incoming");
                    bringer.bring_memory(name, sink.as_ref()).expect("bring");
                });
            }
        });
        let took = started.elapsed();
        let storage = virtax_host_module::Storage::open().expect("the module's storage device");
        for ((_, made, _), received) in layers.iter().zip(&names) {
            let outgoing = storage
                .outgoing(received)
                .expect("outgoing")
                .expect("a layer");
            let mut seed = made.seed;
            for _ in 0..32 {
                seed = next(seed);
                let run = made.pages[(seed >> 20) as usize % made.pages.len()];
                let mut held = vec![0; run.size.0.min(256 * 1024) as usize];
                outgoing.read(run.from.0, &mut held).expect("a read out");
                let mut expected = vec![0; held.len()];
                fill(made.seed, run.from.0, &mut expected);
                assert!(held == expected, "{received} differs at {}", run.from.0);
            }
        }
        for received in &names {
            control
                .forget(received)
                .expect("forget")
                .expect("forgotten");
        }
        took
    };
    let took = into_module("-a");
    println!(
        "bring: 4 layers into the module, {} MiB in {took:?}: {}",
        total / MIB,
        rate(total, took)
    );
    let started = Instant::now();
    thread::scope(|scope| {
        for (name, _, _) in &layers {
            let bringer = &bringer;
            scope.spawn(move || bringer.bring_memory(name, &Nowhere).expect("bring"));
        }
    });
    let took = started.elapsed();
    println!(
        "bring: 4 layers into nothing (no copy), {} MiB in {took:?}: {}",
        total / MIB,
        rate(total, took)
    );
    for (name, _, bytes) in &layers {
        let started = Instant::now();
        bringer.bring_memory(name, &Nowhere).expect("bring");
        let took = started.elapsed();
        println!(
            "bring: {name} alone into nothing, {} MiB in {took:?}: {}",
            bytes / MIB,
            rate(*bytes, took)
        );
    }
    let segments: Vec<(u64, u64)> = {
        let state = record.state.lock().expect("record");
        state
            .segments
            .iter()
            .filter(|segment| matches!(segment.layer(), Some(AnyLayer::Memory(_))))
            .map(|segment| (segment.at + 4096, 64 * MIB - 4096))
            .collect()
    };
    let read_bytes: u64 = segments.iter().map(|(_, len)| len).sum();
    let started = Instant::now();
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut commands = segments.iter().flat_map(|&(at, len)| {
        (0..len)
            .step_by(MIB as usize)
            .map(move |offset| (at + offset, (len - offset).min(MIB)))
    });
    let mut in_flight = 0;
    loop {
        while in_flight < 1024 {
            let Some((at, len)) = commands.next() else {
                break;
            };
            let sender = sender.clone();
            volume.read_then(at, len as usize, move |read| {
                let _ = sender.send(read.map(|data| data.len()));
            });
            in_flight += 1;
        }
        if in_flight == 0 {
            break;
        }
        receiver.recv().expect("a read").expect("read");
        in_flight -= 1;
    }
    let took = started.elapsed();
    println!(
        "pool: the layers' {} segments read whole with virtax-pool, 1024 MiB in flight, {} MiB in {took:?}: {}",
        segments.len(),
        read_bytes / MIB,
        rate(read_bytes, took)
    );
    for writers in [1usize, 8] {
        let names: Vec<MemoryLayerName> = layers
            .iter()
            .map(|(name, _, _)| {
                let received = MemoryLayerName::try_from(format!("{name}-w{writers}").as_str())
                    .expect("a name");
                control
                    .receive(&received, Bytes(extent))
                    .expect("receive")
                    .expect("a new layer");
                received
            })
            .collect();
        let piece = vec![0x5au8; MIB as usize];
        let sinks: Vec<Box<dyn PageSink>> = names
            .iter()
            .map(|received| module.incoming(received).expect("incoming"))
            .collect();
        let started = Instant::now();
        thread::scope(|scope| {
            for ((_, made, _), sink) in layers.iter().zip(&sinks) {
                let next_run = Arc::new(AtomicU64::new(0));
                for _ in 0..writers {
                    let (sink, next_run, piece, made) =
                        (sink.as_ref(), Arc::clone(&next_run), &piece, made);
                    scope.spawn(move || {
                        loop {
                            let index = next_run.fetch_add(64, Ordering::Relaxed) as usize;
                            if index >= made.pages.len() {
                                return;
                            }
                            for run in &made.pages[index..(index + 64).min(made.pages.len())] {
                                let mut done = 0;
                                while done < run.size.0 {
                                    let len = (run.size.0 - done).min(MIB);
                                    sink.write(run.from.0 + done, &piece[..len as usize])
                                        .expect("a write");
                                    done += len;
                                }
                            }
                        }
                    });
                }
            }
        });
        let took = started.elapsed();
        println!(
            "copy: the same pages written into the module alone, {writers} writer(s) a layer, {} MiB in {took:?}: {}",
            total / MIB,
            rate(total, took)
        );
        drop(sinks);
        for received in &names {
            control
                .forget(received)
                .expect("forget")
                .expect("forgotten");
        }
    }
    let took = into_module("-b");
    println!(
        "bring: 4 layers into the module again, {} MiB in {took:?}: {}",
        total / MIB,
        rate(total, took)
    );
    assert!(
        !limited.passed.load(Ordering::Relaxed),
        "the run passed its limit on the pool"
    );
    let _ = saver.stop();
    let _ = bringer.stop();
    drop((saver, bringer));
    std::fs::remove_dir_all(&local).expect("the local directory removed");
    println!(
        "bring on the pool: done, {} MiB moved",
        limited.moved.load(Ordering::Relaxed) / MIB
    );
}

#[test]
fn the_layers_kept_here_are_listed_and_forgotten_unless_a_warm_volume_uses_them() {
    let place = Place::small();
    let size = 16 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    place
        .record
        .put("w", size, &[], Some("w-0"), Some("worker-0"));
    let memory = MemoryLayerName::try_from("m-1").expect("a name");
    {
        let engine = place.worker("worker-0");
        assert_eq!(engine.local_layers().expect("the local layers"), vec![]);
        for volume in ["v", "w"] {
            let disk = engine.warm(&VolumeName::from(volume)).expect("warm");
            disk.write(0, &pattern(3, 8192)).expect("a write");
            disk.flush().expect("a flush");
        }
        let failing = Source {
            pages: vec![Pages {
                from: Bytes(0),
                size: Bytes(8 * MIB),
            }],
            memory: vec![0; 8 * MIB as usize],
            fail_after: Some(0),
            reads: AtomicU64::new(0),
        };
        assert!(engine.save_memory(&memory, &failing).is_err());
        settle(&engine);
        let _ = engine.stop();
    }
    let engine = place.worker("worker-0");
    let (v, w) = (LayerName::from("v-0"), LayerName::from("w-0"));
    let all = vec![
        LocalLayer::Disk(v.clone()),
        LocalLayer::Disk(w.clone()),
        LocalLayer::Memory(memory.clone()),
    ];
    assert_eq!(engine.local_layers().expect("the local layers"), all);

    engine.warm(&VolumeName::from("v")).expect("warm");
    assert_eq!(
        engine.forget(&all).expect("forget"),
        vec![Refused {
            layer: LocalLayer::Disk(v.clone()),
            by: InUse::Served,
        }]
    );
    let local = place.dir.path().join("worker-0");
    assert!(local.join("layers/v-0").exists());
    assert!(!local.join("layers/w-0").exists());
    assert!(!local.join("memory/m-1").exists());
    assert_eq!(
        engine.local_layers().expect("the local layers"),
        vec![LocalLayer::Disk(v)]
    );
    assert_eq!(
        engine.forget(&all[1..]).expect("forget what is gone"),
        vec![]
    );
}

#[test]
fn a_pool_volume_made_larger_while_in_use_takes_segments_in_its_new_room() {
    let place = Place::small();
    let path = place.dir.path().join("growing");
    let pool = Arc::new(FilePool::create(&path, 8 * MIB, 512).expect("a small pool"));
    assert_eq!(pool.size(), 8 * MIB);
    place.record.put("v", 64 * MIB, &[], Some("v-0"), None);
    let engine = place.worker_on("worker-0", Arc::clone(&pool) as Arc<dyn PoolIo>);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("the pool's file")
        .set_len(512 * MIB)
        .expect("made larger");
    assert_eq!(pool.size(), 8 * MIB, "not known until it is read again");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(64 * MIB);
    scribble(&mut model, &disk, 7, 600);
    disk.flush().expect("a flush");
    settle(&engine);
    assert_eq!(
        pool.size(),
        512 * MIB,
        "read again once a segment lay past it"
    );
    model.check(&disk);

    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("the pool's file")
        .set_len(256 * MIB)
        .expect("made smaller");
    assert_eq!(
        pool.refresh().expect("read again"),
        512 * MIB,
        "never smaller"
    );
}

struct Counted {
    pool: Arc<dyn PoolIo>,
    refreshed: std::sync::atomic::AtomicUsize,
}

impl Through for Counted {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn refresh(&self) -> Result<u64, PoolFailure> {
        self.refreshed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.pool.refresh()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        self.pool.write(at, data)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        self.pool.flush()
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.pool.read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        self.pool.write_then(at, data, done);
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        self.pool.give_back(at, len)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(Counted);

#[test]
fn a_place_past_a_pool_volume_that_did_not_grow_asks_its_size_once_however_often_it_is_tried() {
    let place = Place::small();
    let counted = Arc::new(Counted {
        pool: Arc::new(
            FilePool::create(&place.dir.path().join("short"), 8 * MIB, 512).expect("a small pool"),
        ),
        refreshed: std::sync::atomic::AtomicUsize::new(0),
    });
    place.record.put("v", 64 * MIB, &[], Some("v-0"), None);
    let engine = place.worker_on("worker-0", Arc::clone(&counted) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(64 * MIB);
    scribble(&mut model, &disk, 11, 600);
    disk.flush().expect("a flush");
    assert!(
        !engine.settle(Duration::from_secs(3)),
        "the pushes cannot all reach a pool that is too short"
    );
    assert_eq!(
        counted.refreshed.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the size is asked once, not on every try"
    );
    model.check(&disk);
}

#[test]
fn a_worker_s_disk_counts_what_is_not_in_the_pool_yet_and_what_is_kept_only_to_be_read_fast() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let pool =
        Arc::new(FilePool::create(&dir.path().join("pool"), 512 * MIB, 512).expect("a pool"));
    let record = Record::range("pool-a", 0, 512 * MIB, 4 * MIB);
    record.put("v", 16 * MIB, &[], Some("v-0"), None);
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: dir.path().join("worker-0"),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::clone(&pool) as Arc<dyn PoolIo>,
        )]),
        chunk: 2 * MIB,
        segment: 4 * MIB,
        cluster: record.view("worker-0"),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let volume = VolumeName::from("v");
    let disk = engine.warm(&volume).expect("warm");
    let empty = engine.disk_usage();
    assert!(
        empty.size > 0 && empty.used > 0 && empty.used <= empty.size,
        "{empty:?}"
    );
    assert_eq!(empty.unpushed, 0, "{empty:?}");

    let mut model = Model::new(16 * MIB);
    // The pool answers late: what is written waits on this worker's disk.
    pool.set_delay(Duration::from_secs(1));
    scribble(&mut model, &disk, 71, 100);
    disk.flush().expect("a flush");
    let written = engine.disk_usage();
    assert!(
        written.unpushed >= 4 * MIB,
        "what was written and is not in the pool yet is unpushed: {written:?}"
    );

    pool.set_delay(Duration::ZERO);
    let pushed = usage_once_pushed(&engine);
    assert_eq!(pushed.unpushed, 0, "{pushed:?}");
    let reached: u64 = stats(&engine, "v-0").live.values().sum();
    assert!(
        reached > 0 && pushed.cached * 4 >= reached * 3,
        "once in the pool what the volume reads is kept only to be read fast, though what was written over may be given back: {written:?} then {pushed:?}, {reached} bytes reached"
    );

    engine.drop_volume(&volume).expect("drop");
    let gone = engine.disk_usage();
    assert_eq!(gone.unpushed, 0, "{gone:?}");
    assert!(
        gone.cached + 4 * MIB <= pushed.cached,
        "a volume given up leaves nothing to keep: {pushed:?} then {gone:?}"
    );
}

/// The engine's use of its disk once nothing waits to be pushed. The cleaner
/// may append what it moves right after the engine settled, so a reading
/// that finds some of that unpushed is taken again after settling again.
fn usage_once_pushed(engine: &Engine) -> virtax_storage::engine::DiskUsage {
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        settle(engine);
        let usage = engine.disk_usage();
        if usage.unpushed == 0 || Instant::now() >= until {
            return usage;
        }
    }
}

fn on_disk(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .map(|entry| on_disk(&entry.path()))
                    .sum()
            })
            .unwrap_or(0),
        Ok(metadata) => metadata.blocks() * 512,
        Err(_) => 0,
    }
}

#[test]
fn local_copies_of_what_is_in_the_pool_are_dropped_while_reads_go_on_and_read_back_from_the_pool() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(size);
    scribble(&mut model, &disk, 81, 200);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", size, &["v-0"], Some("v-1"), None);
    scribble(&mut model, &disk, 82, 200);
    disk.flush().expect("a flush");
    settle(&engine);
    let layers = place.dir.path().join("worker-0").join("layers");
    let before = on_disk(&layers);
    let total = 64 << 30;
    engine.room_seen(3 << 29, 0, total);

    let stop = AtomicBool::new(false);
    let freed = thread::scope(|scope| {
        let readers: Vec<_> = (0..3)
            .map(|_| {
                scope.spawn(|| {
                    let mut rounds = 0;
                    while !stop.load(Ordering::Acquire) || rounds == 0 {
                        model.check(&disk);
                        rounds += 1;
                    }
                })
            })
            .collect();
        let freed = engine.make_room(u64::MAX);
        stop.store(true, Ordering::Release);
        for reader in readers {
            reader.join().expect("every read in flight reads right");
        }
        freed
    });
    let after = on_disk(&layers);
    engine.room_seen(total, 0, total);
    assert!(freed > 0, "something was dropped");
    assert!(
        after + freed / 2 <= before,
        "the local copies are gone from the disk: {before} bytes before, {after} after, {freed} said freed"
    );
    model.check(&disk);
    settle(&engine);
    model.check(&disk);
    scribble(&mut model, &disk, 83, 50);
    disk.flush().expect("a flush");
    settle(&engine);
    model.check(&disk);

    place
        .record
        .put("v", size, &["v-0", "v-1"], None, Some("worker-1"));
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let other = place.worker("worker-1");
    let read = other.warm(&volume).expect("warm on another worker");
    model.check(&read);
    drop(read);
    let _ = other.stop();
    drop(other);
    let theirs = place.dir.path().join("worker-1").join("layers");
    let cached = on_disk(&theirs);
    assert!(cached > 0, "what another worker read is kept there");
    let again = place.worker("worker-1");
    let freed = again.make_room(u64::MAX);
    assert!(
        freed > 0 && on_disk(&theirs) < cached,
        "layers nothing uses are dropped whole"
    );
    model.check(&again.warm(&volume).expect("warm again from the pool"));
}

#[test]
fn a_disk_short_of_room_has_its_cache_dropped_and_what_reads_fetch_is_not_kept_until_there_is_room()
{
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(size);
    scribble(&mut model, &disk, 91, 200);
    disk.flush().expect("a flush");
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let frozen = place
        .record
        .told()
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the written layer is frozen when the volume is dropped");
    place
        .record
        .put("v", size, &["v-0"], Some(frozen.as_str()), Some("worker-1"));

    let other = place.worker("worker-1");
    let theirs = place.dir.path().join("worker-1").join("layers");
    let read = other.warm(&volume).expect("warm on another worker");
    model.check(&read);
    let cached = on_disk(&theirs);
    assert!(cached >= 4 * MIB, "what was read is kept: {cached}");

    let total = 1 << 40;
    other.room_seen(0, 0, total);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while on_disk(&theirs) * 2 > cached {
        assert!(std::time::Instant::now() < deadline, "room is made");
        thread::sleep(Duration::from_millis(20));
    }
    let short = on_disk(&theirs);
    for _ in 0..3 {
        model.check(&read);
    }
    assert!(
        on_disk(&theirs) <= short + MIB,
        "while the disk is short what reads fetch is not kept: {short} then {}",
        on_disk(&theirs)
    );

    other.room_seen(total, 0, total);
    model.check(&read);
    other.settle(Duration::from_secs(1));
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while on_disk(&theirs) < cached / 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "with room again what is read is kept"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_live_layer_whose_local_copies_are_dropped_while_reads_go_on_reads_back_whole_after_a_restart()
{
    let place = Place::small();
    let size = 64 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        for round in 0..6 {
            scribble(&mut model, &disk, 90 + round, 300);
            disk.flush().expect("a flush");
            settle(&engine);
            let stop = AtomicBool::new(false);
            thread::scope(|scope| {
                let readers: Vec<_> = (0..3)
                    .map(|reader| {
                        let (stop, model, disk) = (&stop, &model, &disk);
                        scope.spawn(move || {
                            let mut seed = reader + 7;
                            let mut rounds = 0;
                            while !stop.load(Ordering::Acquire) || rounds < 20 {
                                seed = next(seed);
                                let at = (seed >> 11) % (size / MIB) * MIB;
                                let mut read = vec![0; MIB as usize];
                                disk.read(at, &mut read).expect("a read");
                                assert!(
                                    read[..] == model.bytes[at as usize..(at + MIB) as usize],
                                    "a read while local copies are dropped differs at {at}"
                                );
                                rounds += 1;
                            }
                        })
                    })
                    .collect();
                for _ in 0..4 {
                    engine.make_room(8 * MIB);
                    thread::sleep(Duration::from_millis(2));
                }
                stop.store(true, Ordering::Release);
                for reader in readers {
                    reader.join().expect("every read in flight reads right");
                }
            });
        }
        model.check(&disk);
        let _ = engine.stop();
    }
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm after a restart");
    model.check(&disk);
}

/// With VIRTAX_TEST_RECORD set, through Remote: what each worker sent its
/// store and how it was answered, what its pool was told of segments, and
/// when each worker let a volume go; a failing test prints it beside what
/// the store applied, in order.
mod sent {
    use crate::through::Through;
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::Instant;
    use virtax_storage::bucket::{
        Condition, DeleteAnswer, ETag, Objects, ReadAnswer, Tried, WriteAnswer,
    };

    /// A worker letting a volume go: who, what, when.
    pub type Move = (String, &'static str, Instant);
    /// A pool told of a segment: who, what, where, how long, when.
    pub type Told = (String, &'static str, u64, u64, Instant);

    pub struct Sent {
        pub node: String,
        pub key: String,
        pub what: String,
        pub sent: Instant,
        pub answered: Option<(Instant, String)>,
    }

    fn t0() -> Instant {
        static T0: OnceLock<Instant> = OnceLock::new();
        *T0.get_or_init(Instant::now)
    }

    pub fn ms(at: Instant) -> f64 {
        at.saturating_duration_since(t0()).as_secs_f64() * 1000.0
    }

    pub fn log() -> &'static Mutex<Vec<Sent>> {
        static LOG: OnceLock<Mutex<Vec<Sent>>> = OnceLock::new();
        LOG.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn moves() -> &'static Mutex<Vec<Move>> {
        static MOVES: OnceLock<Mutex<Vec<Move>>> = OnceLock::new();
        MOVES.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn moved(node: &str, what: &'static str) {
        let _ = t0();
        moves()
            .lock()
            .expect("moves")
            .push((node.to_owned(), what, Instant::now()));
    }

    pub struct Recorded {
        pub inner: Arc<dyn Objects>,
        pub node: String,
    }

    impl Recorded {
        fn sent(&self, key: &str, what: String) -> usize {
            let _ = t0();
            let mut log = log().lock().expect("log");
            log.push(Sent {
                node: self.node.clone(),
                key: key.to_owned(),
                what,
                sent: Instant::now(),
                answered: None,
            });
            log.len() - 1
        }

        fn answered(at: usize, how: String) {
            if let Some(sent) = log().lock().expect("log").get_mut(at) {
                sent.answered = Some((Instant::now(), how));
            }
        }
    }

    /// A worker's pool, recorded where it is told a segment is new to it,
    /// forgotten, given back or deleted.
    pub struct PoolRecorded {
        pub inner: Arc<dyn virtax_storage::engine::PoolIo>,
        pub node: String,
    }

    pub fn told(node: &str, what: &'static str, at: u64, len: u64) {
        let _ = t0();
        pool_log()
            .lock()
            .expect("pool log")
            .push((node.to_owned(), what, at, len, Instant::now()));
    }

    pub fn pool_log() -> &'static Mutex<Vec<Told>> {
        static LOG: OnceLock<Mutex<Vec<Told>>> = OnceLock::new();
        LOG.get_or_init(|| Mutex::new(Vec::new()))
    }

    use virtax_storage::engine::{LetGo, PoolFailure, PoolIo, ReadDone, WriteDone};

    impl Through for PoolRecorded {
        fn inner(&self) -> &dyn PoolIo {
            &*self.inner
        }

        fn size(&self) -> u64 {
            self.inner.size()
        }
        fn refresh(&self) -> Result<u64, PoolFailure> {
            self.inner.refresh()
        }
        fn block(&self) -> u32 {
            self.inner.block()
        }
        fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
            self.inner.read(at, into)
        }
        fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
            self.inner.write(at, data)
        }
        fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
            self.inner.write_zeroes(at, len)
        }
        fn flush(&self) -> Result<(), PoolFailure> {
            self.inner.flush()
        }
        fn writes_in_flight(&self) -> u64 {
            self.inner.writes_in_flight()
        }
        fn reads_given_back_empty(&self) -> bool {
            self.inner.reads_given_back_empty()
        }
        fn forget(&self, at: u64, len: u64) {
            told(&self.node, "forget", at, len);
            self.inner.forget(at, len)
        }
        fn fresh(&self, at: u64, len: u64) {
            told(&self.node, "fresh", at, len);
            self.inner.fresh(at, len)
        }

        fn unwritten(&self, at: u64, len: u64) {
            told(&self.node, "unwritten", at, len);
            self.inner.unwritten(at, len);
        }

        fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
            self.inner.shaped(at, len, shape);
        }

        fn checkpoints_apart(&self) -> Option<std::time::Duration> {
            self.inner.checkpoints_apart()
        }
        fn give_back(&self, at: u64, len: u64) -> Result<LetGo, PoolFailure> {
            told(&self.node, "give back", at, len);
            self.inner.give_back(at, len)
        }
        fn deletes_given_back(&self) -> bool {
            self.inner.deletes_given_back()
        }
        fn held_by(&self, holds: virtax_storage::bucket::Holds) {
            self.inner.held_by(holds);
        }
        fn delete(&self, at: u64, len: u64, freed: Option<&str>) -> Result<bool, PoolFailure> {
            told(&self.node, "delete", at, len);
            self.inner.delete(at, len, freed)
        }
        fn owned_by(&self, at: u64, len: u64, owner: &str) {
            self.inner.owned_by(at, len, owner);
        }
        fn read_then(&self, at: u64, len: usize, done: ReadDone) {
            self.inner.read_then(at, len, done)
        }
        fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
            self.inner.write_then(at, data, done)
        }
        fn read_into_then(&self, at: u64, into: Vec<u8>, done: ReadDone) {
            self.inner.read_into_then(at, into, done)
        }
        fn write_bytes_then(&self, at: u64, data: bytes::Bytes, done: WriteDone) {
            self.inner.write_bytes_then(at, data, done)
        }
    }

    through!(PoolRecorded);

    fn tag(written: &Result<ETag, virtax_storage::bucket::Failure>) -> String {
        match written {
            Ok(tag) => format!("ok {}", tag.0),
            Err(failure) => format!("err {failure}"),
        }
    }

    impl Objects for Recorded {
        fn read(
            &self,
            key: &str,
            from: u64,
            into: Vec<u8>,
            by: std::time::Instant,
            done: ReadAnswer,
        ) {
            self.inner.read(key, from, into, by, done);
        }

        fn read_if(
            &self,
            key: &str,
            from: u64,
            into: Vec<u8>,
            tag: ETag,
            by: std::time::Instant,
            done: ReadAnswer,
        ) {
            self.inner.read_if(key, from, into, tag, by, done);
        }

        fn write(
            &self,
            key: &str,
            data: bytes::Bytes,
            condition: Condition,
            tried: Tried,
            shape: virtax_storage::bucket::Shape,
            by: std::time::Instant,
            done: WriteAnswer,
        ) {
            let at = self.sent(
                key,
                format!("put {condition:?} {tried:?} {shape:?} {} bytes", data.len()),
            );
            self.inner.write(
                key,
                data,
                condition,
                tried,
                shape,
                by,
                Box::new(move |written| {
                    Self::answered(at, tag(&written));
                    done(written);
                }),
            );
        }

        fn delete(&self, key: &str, tag: Option<ETag>, by: std::time::Instant, done: DeleteAnswer) {
            let at = self.sent(key, String::from("delete"));
            self.inner.delete(
                key,
                tag,
                by,
                Box::new(move |deleted| {
                    Self::answered(at, format!("{deleted:?}"));
                    done(deleted);
                }),
            );
        }

        fn appends(&self) -> bool {
            self.inner.appends()
        }

        fn whole_over_grows_needs_held(&self) -> bool {
            self.inner.whole_over_grows_needs_held()
        }

        fn rewrites_apart(&self) -> Option<std::time::Duration> {
            self.inner.rewrites_apart()
        }

        fn traffic(&self) -> Option<virtax_storage::bucket::Traffic> {
            self.inner.traffic()
        }

        fn retried(&self) -> Option<virtax_storage::bucket::Retried> {
            self.inner.retried()
        }

        fn settled_by(&self, key: &str) -> Option<std::time::Instant> {
            self.inner.settled_by(key)
        }
        fn list(
            &self,
            prefix: &str,
            by: std::time::Instant,
            done: Box<dyn FnOnce(Result<Vec<String>, virtax_storage::bucket::Failure>) + Send>,
        ) {
            self.inner.list(prefix, by, done);
        }

        fn append(
            &self,
            key: &str,
            offset: u64,
            data: bytes::Bytes,
            condition: Condition,
            tried: Tried,
            by: std::time::Instant,
            done: WriteAnswer,
        ) {
            let at = self.sent(key, format!("append@{offset} {condition:?} {tried:?}"));
            self.inner.append(
                key,
                offset,
                data,
                condition,
                tried,
                by,
                Box::new(move |written| {
                    Self::answered(at, tag(&written));
                    done(written);
                }),
            );
        }

        fn head(
            &self,
            key: &str,
            by: std::time::Instant,
            done: Box<
                dyn FnOnce(Result<Option<(u64, Option<ETag>)>, virtax_storage::bucket::Failure>)
                    + Send,
            >,
        ) {
            self.inner.head(key, by, done);
        }
    }
}

/// On a failure through Remote with VIRTAX_TEST_RECORD set: the moves, what
/// the pools were told, every landing on a segment's first piece, and every
/// landing after its sender first let the volume go (it may have taken it
/// back since: read the moves).
#[allow(dead_code)]
fn proof_print(place: &Place) {
    let Some((TestBucket::Remote(remote), _)) = &place.bucket else {
        return;
    };
    let landings = remote.store.landings();
    let log = sent::log().lock().expect("log");
    let moves = sent::moves().lock().expect("moves");
    for (node, what, at) in moves.iter() {
        eprintln!("PROOF move {node} {what} at {:.1} ms", sent::ms(*at));
    }
    for (n, segment) in place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .enumerate()
        .take(8)
    {
        eprintln!("PROOF record segment {n}: {:?}", segment.usage);
    }
    let segment = place.segment;
    for (node, what, at, len, when) in sent::pool_log().lock().expect("pool log").iter() {
        eprintln!(
            "PROOF pool {node} {what} segment {} (+{} bytes, len {len}) at {:.1} ms",
            at / segment,
            at % segment,
            sent::ms(*when)
        );
    }
    let let_go = |node: &str| {
        moves
            .iter()
            .filter(|(by, ..)| by == node)
            .map(|(_, _, at)| *at)
            .min()
    };
    for landing in &landings {
        // Its sender: the put answered with its tag, or else every one sent to
        // that key before it landed and not answered before it.
        let senders: Vec<&sent::Sent> = log
            .iter()
            .filter(|sent| sent.key == landing.key && sent.sent <= landing.at)
            .filter(|sent| match (&sent.answered, landing.tag.is_empty()) {
                (Some((_, how)), false) if how.starts_with("ok") => {
                    how == &format!("ok \"{}\"", landing.tag) || how.ends_with(&landing.tag)
                }
                (Some((at, _)), _) => *at >= landing.at,
                (None, _) => true,
            })
            .collect();
        let first_piece = landing.key.ends_with("/00");
        let late: Vec<&&sent::Sent> = senders
            .iter()
            .filter(|sent| let_go(&sent.node).is_some_and(|gone| landing.at > gone))
            .collect();
        if first_piece || !late.is_empty() {
            eprintln!(
                "PROOF landed {:.1} ms {} {} [{}] tag {}{}",
                sent::ms(landing.at),
                landing.what,
                landing.key,
                landing.condition,
                landing.tag,
                if late.is_empty() {
                    ""
                } else {
                    "  <-- AFTER ITS SENDER LET GO"
                }
            );
            for sent in &senders {
                eprintln!(
                    "PROOF    by {} sent {:.1} ms {} answered {:?}",
                    sent.node,
                    sent::ms(sent.sent),
                    sent.what,
                    sent.answered
                        .as_ref()
                        .map(|(at, how)| (format!("{:.1} ms", sent::ms(*at)), how.clone()))
                );
            }
        }
    }
}

#[path = "engine/stress.rs"]
mod stress;

#[path = "engine/priority.rs"]
mod priority;

#[path = "engine/grouped.rs"]
mod grouped;

#[path = "engine/starved.rs"]
mod starved;

#[path = "engine/bucket_bench.rs"]
mod bucket_bench;

#[path = "engine/shared_layer.rs"]
mod shared_layer;

#[path = "engine/pin.rs"]
mod pin;

#[path = "engine/follow.rs"]
mod follow;

#[path = "engine/zonal_store.rs"]
mod zonal_store;

#[path = "engine/warm_ahead.rs"]
mod warm_ahead;

#[path = "engine/short_pool.rs"]
mod short_pool;

struct LosingGivenBack {
    inner: Arc<View>,
    losing: Arc<AtomicBool>,
    lost: Arc<AtomicU64>,
}

impl Cluster for LosingGivenBack {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn lend(&self, layer: AnyLayer, count: u32, returns: u32) -> Vec<Segment> {
        self.inner.lend(layer, count, returns)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        if matches!(told, Told::GivenBack { .. }) && self.losing.load(Ordering::Acquire) {
            self.lost.fetch_add(1, Ordering::AcqRel);
            return;
        }
        self.inner.tell(told);
    }
}

#[test]
fn a_segment_given_back_whose_tell_was_lost_is_given_back_again_after_a_restart() {
    let place = Place::new(2048 * MIB, 4 * MIB, 2 * MIB);
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let losing = Arc::new(AtomicBool::new(true));
    let lost = Arc::new(AtomicU64::new(0));
    let engine_with = |losing: &Arc<AtomicBool>| {
        Engine::new(EngineConfig {
            node: NodeName::from("worker-0"),
            local: place.dir.path().join("worker-0"),
            pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(LosingGivenBack {
                inner: place.record.view("worker-0"),
                losing: Arc::clone(losing),
                lost: Arc::clone(&lost),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    let held_before = {
        let engine = engine_with(&losing);
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        for round in 0..240u64 {
            model.write(&disk, (round % 4) * MIB, &pattern(round + 1, MIB as usize));
            if round % 50 == 49 {
                disk.flush().expect("a flush");
                settle(&engine);
            }
        }
        disk.flush().expect("a flush");
        settle(&engine);
        assert!(
            lost.load(Ordering::Acquire) > 0,
            "segments were given back and their tells lost"
        );
        let _ = engine.stop();
        held(&place.record, "v-0")
    };
    losing.store(false, Ordering::Release);
    let engine = engine_with(&losing);
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after a restart");
    model.check(&disk);
    for round in 0..120u64 {
        model.write(
            &disk,
            8 * MIB + (round % 2) * MIB,
            &pattern(round + 900, MIB as usize),
        );
        if round % 30 == 29 {
            disk.flush().expect("a flush");
            settle(&engine);
        }
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let found = stats(&engine, "v-0");
    let reached: u64 = found.live.values().sum();
    let in_the_pool = held(&place.record, "v-0") as u64 * 4 * MIB;
    assert!(
        in_the_pool <= reached / 100 * LOG_BOUND_PERCENT + 16 * 4 * MIB,
        "the pool holds {} MiB of the log after the restart (it held {} MiB before) for {} MiB the map reaches",
        in_the_pool / MIB,
        held_before as u64 * 4,
        reached / MIB
    );
    model.check(&disk);
}

#[path = "engine/bound.rs"]
mod bound;

#[path = "engine/reused.rs"]
mod reused;

#[path = "engine/set_aside.rs"]
mod set_aside;

#[path = "engine/seen_bench.rs"]
mod seen_bench;

#[path = "engine/pool_reads.rs"]
mod pool_reads;

#[path = "engine/restarted.rs"]
mod restarted;

#[path = "engine/power_loss.rs"]
mod power_loss;

#[path = "engine/warm_bench.rs"]
mod warm_bench;

#[path = "engine/claims.rs"]
mod claims;

#[path = "engine/not_whole.rs"]
mod not_whole;

#[path = "engine/zero_batch_at_the_end.rs"]
mod zero_batch_at_the_end;

#[path = "engine/given_up.rs"]
mod given_up;
#[path = "engine/warm_overtaken.rs"]
mod warm_overtaken;

#[path = "engine/seen_named.rs"]
mod seen_named;

#[path = "engine/saved_again.rs"]
mod saved_again;

struct CrashingAtFrozen {
    inner: Arc<View>,
    armed: Arc<AtomicBool>,
    crashed: Arc<AtomicBool>,
    record: Record,
    node: NodeName,
}

impl Cluster for CrashingAtFrozen {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        if matches!(told, Told::Frozen { .. }) && self.armed.swap(false, Ordering::AcqRel) {
            self.crashed.store(true, Ordering::Release);
        }
        if self.crashed.load(Ordering::Acquire) {
            return;
        }
        {
            let mut state = self.record.state.lock().expect("record");
            match &told {
                Told::Frozen { volume, live, .. } => {
                    if let Some(found) = state.volumes.get_mut(volume)
                        && let Some(top) = found.chain.live.clone()
                        && top != *live
                    {
                        found.chain.frozen.push(top);
                        found.chain.live = Some(live.clone());
                    }
                }
                Told::Dropped(volume) => {
                    if let Some(found) = state.volumes.get_mut(volume)
                        && found.open.as_ref() == Some(&self.node)
                    {
                        found.open = None;
                    }
                }
                _ => {}
            }
        }
        self.inner.tell(told);
    }
}

#[test]
fn a_live_layer_frozen_by_a_drop_whose_frozen_tell_was_lost_is_never_written_live_again_and_the_dropping_worker_tells_it_again()
 {
    let place = Place::small();
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let armed = Arc::new(AtomicBool::new(false));
    let crashed = Arc::new(AtomicBool::new(false));
    let engine_on = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: place.dir.path().join(node),
            pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(CrashingAtFrozen {
                inner: place.record.view(node),
                armed: Arc::clone(&armed),
                crashed: Arc::clone(&crashed),
                record: place.record.clone(),
                node: NodeName::from(node),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    {
        let engine = engine_on("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 140, 300);
        disk.flush().expect("a flush");
        armed.store(true, Ordering::Release);
        drop(disk);
        engine
            .drop_volume(&volume)
            .expect("the drop goes on though nothing it tells arrives");
        let _ = engine.stop();
    }
    assert!(crashed.load(Ordering::Acquire), "the drop told Frozen");
    crashed.store(false, Ordering::Release);
    let record = |place: &Place| {
        place
            .record
            .state
            .lock()
            .expect("record")
            .volumes
            .get(&volume)
            .cloned()
            .expect("the volume")
    };
    assert_eq!(
        record(&place).chain.live,
        Some(LayerName::from("v-0")),
        "the cluster did not hear that the live layer was frozen"
    );
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = engine_on("worker-1");
    match other.warm(&volume) {
        Err(error @ EngineError::FrozenInPool { .. }) => {
            let said = error.to_string();
            assert!(
                said.contains("v-0") && said.contains("worker-0"),
                "the refusal names the layer and the worker that froze it: {said}"
            );
        }
        Err(error) => panic!("the warm is refused for another reason: {error}"),
        Ok(_) => panic!("a layer whole in the pool is opened live on another worker"),
    }
    let again = engine_on("worker-0");
    again
        .drop_volume(&volume)
        .expect("the dropping worker, back, tells what the cluster missed");
    let _ = again.stop();
    let after = record(&place);
    assert_eq!(after.chain.frozen, vec![LayerName::from("v-0")]);
    assert_ne!(after.chain.live, Some(LayerName::from("v-0")));
    let disk = other.warm(&volume).expect("the warm tried again goes on");
    model.check(&disk);
    scribble(&mut model, &disk, 141, 100);
    disk.flush().expect("a flush");
    settle(&other);
    model.check(&disk);
    let _ = other.stop();
    drop(disk);
    drop(other);
    place.record.put(
        "v",
        size,
        &after
            .chain
            .frozen
            .iter()
            .map(LayerName::as_str)
            .collect::<Vec<_>>(),
        after.chain.live.as_ref().map(LayerName::as_str),
        Some("worker-2"),
    );
    let third = engine_on("worker-2");
    model.check(&third.warm(&volume).expect("warm on a third worker"));
}

#[test]
fn a_volume_whose_frozen_tell_was_lost_warms_again_on_the_worker_that_froze_it_and_says_it_again() {
    let place = Place::small();
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let armed = Arc::new(AtomicBool::new(false));
    let crashed = Arc::new(AtomicBool::new(false));
    let engine = || {
        Engine::new(EngineConfig {
            node: NodeName::from("worker-0"),
            local: place.dir.path().join("worker-0"),
            pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(CrashingAtFrozen {
                inner: place.record.view("worker-0"),
                armed: Arc::clone(&armed),
                crashed: Arc::clone(&crashed),
                record: place.record.clone(),
                node: NodeName::from("worker-0"),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    {
        let first = engine();
        let disk = first.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 142, 300);
        disk.flush().expect("a flush");
        armed.store(true, Ordering::Release);
        drop(disk);
        first.drop_volume(&volume).expect("the drop");
        let _ = first.stop();
    }
    crashed.store(false, Ordering::Release);
    let again = engine();
    let disk = again
        .warm(&volume)
        .expect("the worker that froze the layer warms the volume again");
    model.check(&disk);
    let chain = place
        .record
        .state
        .lock()
        .expect("record")
        .volumes
        .get(&volume)
        .expect("the volume")
        .chain
        .clone();
    assert_eq!(
        chain.frozen,
        vec![LayerName::from("v-0")],
        "Frozen is told again"
    );
    scribble(&mut model, &disk, 143, 100);
    disk.flush().expect("a flush");
    settle(&again);
    model.check(&disk);
}

struct HeaderCrash {
    pool: Arc<dyn PoolIo>,
    segment: u64,
    armed: Arc<AtomicBool>,
    crashed: Arc<AtomicBool>,
}

impl Through for HeaderCrash {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn held_by(&self, holds: virtax_storage::bucket::Holds) {
        self.pool.held_by(holds);
    }
    fn size(&self) -> u64 {
        self.pool.size()
    }

    fn block(&self) -> u32 {
        self.pool.block()
    }

    fn read(&self, at: u64, into: &mut [u8]) -> Result<(), PoolFailure> {
        self.pool.read(at, into)
    }

    fn write(&self, at: u64, data: &[u8]) -> Result<(), PoolFailure> {
        if at.is_multiple_of(self.segment) && self.armed.swap(false, Ordering::AcqRel) {
            self.crashed.store(true, Ordering::Release);
        }
        match self.crashed.load(Ordering::Acquire) {
            true => Err(PoolFailure("the worker crashed".to_owned())),
            false => self.pool.write(at, data),
        }
    }

    fn write_zeroes(&self, at: u64, len: u64) -> Result<(), PoolFailure> {
        self.pool.write_zeroes(at, len)
    }

    fn flush(&self) -> Result<(), PoolFailure> {
        match self.crashed.load(Ordering::Acquire) {
            true => Err(PoolFailure("the worker crashed".to_owned())),
            false => self.pool.flush(),
        }
    }

    fn read_then(&self, at: u64, len: usize, done: ReadDone) {
        self.pool.read_then(at, len, done);
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        match self.crashed.load(Ordering::Acquire) {
            true => done(Err(PoolFailure("the worker crashed".to_owned()))),
            false => self.pool.write_then(at, data, done),
        }
    }

    fn writes_in_flight(&self) -> u64 {
        self.pool.writes_in_flight()
    }

    fn reads_given_back_empty(&self) -> bool {
        self.pool.reads_given_back_empty()
    }

    fn fresh(&self, at: u64, len: u64) {
        self.pool.fresh(at, len);
    }

    fn unwritten(&self, at: u64, len: u64) {
        self.pool.unwritten(at, len);
    }

    fn shaped(&self, at: u64, len: u64, shape: virtax_storage::bucket::Shape) {
        self.pool.shaped(at, len, shape);
    }

    fn checkpoints_apart(&self) -> Option<std::time::Duration> {
        self.pool.checkpoints_apart()
    }

    fn give_back(
        &self,
        at: u64,
        len: u64,
    ) -> Result<virtax_storage::engine::LetGo, virtax_storage::engine::PoolFailure> {
        self.pool.give_back(at, len)
    }

    fn forget(&self, at: u64, len: u64) {
        self.pool.forget(at, len);
    }
}

through!(HeaderCrash);

struct SilentAfterCrash {
    inner: Arc<View>,
    crashed: Arc<AtomicBool>,
}

impl Cluster for SilentAfterCrash {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        if !self.crashed.load(Ordering::Acquire) {
            self.inner.tell(told);
        }
    }
}

#[test]
fn a_place_granted_to_a_layer_whose_header_was_never_written_is_given_back_and_never_sealed_for_it()
{
    let place = Place::small();
    let size = 16 * MIB;
    let image = place.dir.path().join("old.img");
    std::fs::write(&image, pattern(5, (96 * MIB) as usize)).expect("an image");
    place
        .worker("worker-9")
        .import(&LayerName::from("old"), &image)
        .expect("an old layer fills places with its headers");
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            segment.usage = Use::Free;
        }
    }
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let armed = Arc::new(AtomicBool::new(false));
    let crashed = Arc::new(AtomicBool::new(false));
    let engine_on = |node: &str| {
        Engine::new(EngineConfig {
            node: NodeName::from(node),
            local: place.dir.path().join(node),
            pools: HashMap::from([(
                PoolName::from("pool-a"),
                Arc::new(HeaderCrash {
                    pool: place.base(),
                    segment: place.segment,
                    armed: Arc::clone(&armed),
                    crashed: Arc::clone(&crashed),
                }) as Arc<dyn PoolIo>,
            )]),
            chunk: place.chunk,
            segment: place.segment,
            cluster: Arc::new(SilentAfterCrash {
                inner: place.record.view(node),
                crashed: Arc::clone(&crashed),
            }),
            pieces: virtax_storage::engine::PIECES,
        })
        .expect("an engine")
    };
    let mut model = Model::new(size);
    {
        let engine = engine_on("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 15, 100);
        disk.flush().expect("a flush");
        settle(&engine);
        armed.store(true, Ordering::Release);
        scribble(&mut model, &disk, 16, 100);
        disk.flush().expect("a flush");
        let started = Instant::now();
        while !crashed.load(Ordering::Acquire) && started.elapsed() < Duration::from_secs(10) {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            crashed.load(Ordering::Acquire),
            "a header write met the crash"
        );
        drop(disk);
        let _ = engine.stop();
    }
    crashed.store(false, Ordering::Release);
    let engine = engine_on("worker-0");
    let disk = engine.warm(&volume).expect("warm after the crash");
    model.check(&disk);
    let at_freeze = Model {
        bytes: model.bytes.clone(),
    };
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    settle(&engine);
    assert!(place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    at_freeze.check(
        &other
            .warm(&VolumeName::from("copy"))
            .expect("the frozen layer reads on another worker"),
    );
}

fn old_headers_everywhere(place: &Place) {
    let image = place.dir.path().join("old.img");
    std::fs::write(&image, pattern(5, (96 * MIB) as usize)).expect("an image");
    place
        .worker("worker-9")
        .import(&LayerName::from("old"), &image)
        .expect("an old layer fills places with its headers");
    let mut state = place.record.state.lock().expect("record");
    for segment in &mut state.segments {
        segment.usage = Use::Free;
    }
}

fn crashing_engine(
    place: &Place,
    node: &str,
    armed: &Arc<AtomicBool>,
    crashed: &Arc<AtomicBool>,
) -> Arc<Engine> {
    Engine::new(EngineConfig {
        node: NodeName::from(node),
        local: place.dir.path().join(node),
        pools: HashMap::from([(
            PoolName::from("pool-a"),
            Arc::new(HeaderCrash {
                pool: place.base(),
                segment: place.segment,
                armed: Arc::clone(armed),
                crashed: Arc::clone(crashed),
            }) as Arc<dyn PoolIo>,
        )]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(SilentAfterCrash {
            inner: place.record.view(node),
            crashed: Arc::clone(crashed),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine")
}

fn held_unsealed(place: &Place, layer: &AnyLayer) -> usize {
    let state = place.record.state.lock().expect("record");
    state
        .segments
        .iter()
        .filter(|segment| matches!(&segment.usage, Use::Held { layer: held, .. } if held == layer))
        .count()
}

#[test]
fn a_layer_of_memory_whose_save_crashed_at_a_header_writes_the_place_as_its_own_and_wakes_elsewhere()
 {
    let place = Place::small();
    old_headers_everywhere(&place);
    let size = 40 * MIB;
    let memory = pattern(57, size as usize);
    let pages = vec![Pages {
        from: Bytes(0),
        size: Bytes(size),
    }];
    let layer = MemoryLayerName::try_from("point-crash").expect("a name");
    let any = AnyLayer::Memory(layer.clone());
    let armed = Arc::new(AtomicBool::new(true));
    let crashed = Arc::new(AtomicBool::new(false));
    {
        let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
        let source = Source {
            pages: pages.clone(),
            memory: memory.clone(),
            fail_after: None,
            reads: AtomicU64::new(0),
        };
        assert!(engine.save_memory(&layer, &source).is_err());
        assert!(
            crashed.load(Ordering::Acquire),
            "a header write met the crash"
        );
        let _ = engine.stop();
    }
    crashed.store(false, Ordering::Release);
    assert!(
        held_unsealed(&place, &any) > 0,
        "the crash left a place held for the layer"
    );
    let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
    let source = Source {
        pages,
        memory: memory.clone(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    engine
        .save_memory(&layer, &source)
        .expect("the save carries on");
    assert!(place.record.whole(&any));
    assert_eq!(
        held_unsealed(&place, &any),
        0,
        "nothing stays held for the layer"
    );
    brought_whole(&place.worker("worker-1"), &layer, &memory);
}

#[test]
fn a_state_whose_keeping_crashed_at_a_header_writes_the_place_as_its_own_and_is_fetched_elsewhere()
{
    let place = Place::small();
    old_headers_everywhere(&place);
    let point = PointId::from("p-crash");
    let any = AnyLayer::State(point.clone());
    let state = pattern(58, 9 * MIB as usize + 77);
    let armed = Arc::new(AtomicBool::new(true));
    let crashed = Arc::new(AtomicBool::new(false));
    {
        let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
        assert!(engine.keep_state(&point, &state).is_err());
        assert!(
            crashed.load(Ordering::Acquire),
            "a header write met the crash"
        );
        let _ = engine.stop();
    }
    crashed.store(false, Ordering::Release);
    assert!(
        held_unsealed(&place, &any) > 0,
        "the crash left a place held for the state"
    );
    let engine = crashing_engine(&place, "worker-0", &armed, &crashed);
    engine
        .keep_state(&point, &state)
        .expect("the keeping carries on");
    assert!(
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Kept { point: kept, .. } if *kept == point))
    );
    assert_eq!(
        held_unsealed(&place, &any),
        0,
        "nothing stays held for the state"
    );
    assert_eq!(
        place.worker("worker-1").fetch_state(&point).expect("fetch"),
        state
    );
}

fn warm_on(place: &Place, node: &str, size: u64) -> (Arc<Engine>, Arc<Disk>) {
    place.record.put("v", size, &[], Some("v-0"), Some(node));
    let engine = place.worker(node);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    (engine, disk)
}

fn read_frozen_on(place: &Place, node: &str, size: u64) -> Model {
    place
        .record
        .put("copy", size, &["v-0"], Some("copy-0"), Some(node));
    let engine = place.worker(node);
    let disk = engine
        .warm(&VolumeName::from("copy"))
        .expect("warm the frozen layer");
    let mut bytes = vec![0; size as usize];
    disk.read(0, &mut bytes).expect("a read");
    Model { bytes }
}

#[test]
fn a_worker_that_took_a_live_layer_over_never_reads_a_cached_chunk_its_writer_wrote_on_since() {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 0, &pattern(1, 9 * MIB as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        let _ = engine.stop();
    }
    {
        let (engine, disk) = warm_on(&place, "worker-1", size);
        let mut whole = vec![0; size as usize];
        disk.read(0, &mut whole)
            .expect("the taking over reads the layer");
        assert!(whole == model.bytes);
        let _ = engine.stop();
    }
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 4 * MIB + 512 * 1024, &pattern(2, 256 * 1024));
        disk.flush().expect("a flush");
        settle(&engine);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        let _ = engine.stop();
    }
    let read = read_frozen_on(&place, "worker-1", size);
    assert!(
        read.bytes == model.bytes,
        "the frozen layer read where it was once taken over reads what its writer wrote since"
    );
}

#[test]
fn a_worker_that_took_a_live_layer_over_never_reads_a_cached_chunk_its_writer_pushed_into_since() {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 0, &pattern(3, 9 * MIB as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        place.set_broken(true);
        model.write(&disk, 4 * MIB + 512 * 1024, &pattern(4, 256 * 1024));
        disk.flush().expect("a flush");
        thread::sleep(Duration::from_millis(100));
        let _ = engine.stop();
        place.set_broken(false);
    }
    {
        let (engine, disk) = warm_on(&place, "worker-1", size);
        let mut whole = vec![0; size as usize];
        disk.read(0, &mut whole)
            .expect("the taking over reads what the pool has");
        let _ = engine.stop();
    }
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.check(&disk);
        settle(&engine);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        let _ = engine.stop();
    }
    let read = read_frozen_on(&place, "worker-1", size);
    assert!(
        read.bytes == model.bytes,
        "the frozen layer read where it was once taken over reads the tail its writer pushed later"
    );
}

#[test]
fn a_live_layer_whose_push_mark_was_lost_behind_a_checkpoint_pushes_on_from_that_checkpoint() {
    let place = Place::small();
    let size = 32 * MIB;
    let mut model = Model::new(size);
    let mark = place.dir.path().join("worker-0/layers/v-0/pushed");
    let lost = {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.write(&disk, 0, &pattern(5, 9 * MIB as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        let _ = engine.stop();
        std::fs::read(&mark).expect("the push mark")
    };
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        for round in 0..4 {
            model.write(
                &disk,
                round * 6 * MIB,
                &pattern(6 + round, 6 * MIB as usize),
            );
            disk.flush().expect("a flush");
            settle(&engine);
        }
        let _ = engine.stop();
    }
    std::fs::write(&mark, lost).expect("an old push mark");
    {
        let (engine, disk) = warm_on(&place, "worker-0", size);
        model.check(&disk);
        model.write(&disk, MIB, &pattern(11, 64 * 1024));
        disk.flush().expect("a flush");
        settle(&engine);
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        let _ = engine.stop();
    }
    let read = read_frozen_on(&place, "worker-1", size);
    assert!(
        read.bytes == model.bytes,
        "the frozen layer reads what was written before and after the lost push mark"
    );
}

fn sealed_for(place: &Place, layer: &AnyLayer) -> usize {
    let state = place.record.state.lock().expect("record");
    state
        .segments
        .iter()
        .filter(
            |segment| matches!(&segment.usage, Use::Sealed { layer: sealed } if sealed == layer),
        )
        .count()
}

fn source_of(seed: u64, size: u64) -> Source {
    Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory: pattern(seed, size as usize),
        fail_after: None,
        reads: AtomicU64::new(0),
    }
}

#[test]
fn places_granted_to_a_layer_of_memory_or_a_state_that_their_writing_did_not_use_are_given_back() {
    let place = Place::small();
    let size = 10 * MIB;
    let engine = place.worker("worker-0");
    let alone = MemoryLayerName::try_from("alone").expect("a name");
    engine
        .save_memory(&alone, &source_of(61, size))
        .expect("saved alone");
    let takes = sealed_for(&place, &AnyLayer::Memory(alone));
    let layer = MemoryLayerName::try_from("granted-more").expect("a name");
    let any = AnyLayer::Memory(layer.clone());
    let view = place.record.view("worker-0");
    for _ in 0..takes + 2 {
        view.segment(any.clone()).expect("a grant");
    }
    engine
        .save_memory(&layer, &source_of(62, size))
        .expect("saved");
    assert_eq!(
        held_unsealed(&place, &any),
        0,
        "no place stays held for the layer"
    );
    assert_eq!(
        sealed_for(&place, &any),
        takes,
        "the layer is sealed in as many places as alone"
    );
    let point = PointId::from("p-granted-more");
    let state = AnyLayer::State(point.clone());
    for _ in 0..3 {
        view.segment(state.clone()).expect("a grant");
    }
    engine
        .keep_state(&point, &pattern(63, 64 * 1024))
        .expect("kept");
    assert_eq!(
        held_unsealed(&place, &state),
        0,
        "no place stays held for the state"
    );
    assert_eq!(
        sealed_for(&place, &state),
        1,
        "the state is sealed in one place"
    );
    let given: Vec<AnyLayer> = place
        .record
        .told()
        .into_iter()
        .filter_map(|told| match told {
            Told::GivenBack { layer, .. } => Some(layer),
            _ => None,
        })
        .collect();
    assert!(given.contains(&any) && given.contains(&state));
    let _ = engine.stop();
}

struct Watching {
    inner: Arc<View>,
    engine: std::sync::OnceLock<std::sync::Weak<Engine>>,
    asked: Mutex<Vec<(AnyLayer, bool)>>,
}

impl Cluster for Watching {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        if let Some(engine) = self.engine.get().and_then(std::sync::Weak::upgrade) {
            let named = engine
                .in_hand()
                .expect("the layers in hand")
                .contains(&layer);
            self.asked
                .lock()
                .expect("asked")
                .push((layer.clone(), named));
        }
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        self.inner.tell(told);
    }
}

#[test]
fn a_layer_of_memory_or_a_state_is_named_among_the_layers_in_hand_whenever_a_place_is_asked_for_it()
{
    let place = Place::small();
    let watching = Arc::new(Watching {
        inner: place.record.view("worker-0"),
        engine: std::sync::OnceLock::new(),
        asked: Mutex::new(Vec::new()),
    });
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::clone(&watching) as Arc<dyn Cluster>,
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let _ = watching.engine.set(Arc::downgrade(&engine));
    let layer = MemoryLayerName::try_from("in-hand").expect("a name");
    engine
        .save_memory(&layer, &source_of(64, 10 * MIB))
        .expect("saved");
    let point = PointId::from("p-in-hand");
    engine
        .keep_state(&point, &pattern(65, 64 * 1024))
        .expect("kept");
    let asked = watching.asked.lock().expect("asked").clone();
    for kind in [AnyLayer::Memory(layer), AnyLayer::State(point)] {
        assert!(
            asked.iter().any(|(layer, _)| *layer == kind),
            "places were asked for {kind}"
        );
    }
    let unnamed: Vec<&AnyLayer> = asked
        .iter()
        .filter(|(_, named)| !named)
        .map(|(layer, _)| layer)
        .collect();
    assert!(
        unnamed.is_empty(),
        "places were asked for layers not among those in hand: {unnamed:?}"
    );
    let _ = engine.stop();
}

struct Noting {
    inner: Arc<View>,
    events: Arc<Mutex<Vec<String>>>,
}

impl Cluster for Noting {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.events
            .lock()
            .expect("events")
            .push(format!("asked for {layer}"));
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        self.inner.tell(told);
    }
}

#[test]
fn a_keep_that_begins_while_the_layers_in_hand_are_told_asks_for_its_first_place_after_the_tell() {
    let place = Place::small();
    let events = Arc::new(Mutex::new(Vec::new()));
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(Noting {
            inner: place.record.view("worker-0"),
            events: Arc::clone(&events),
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let point = PointId::from("p-told");
    thread::scope(|scope| {
        let keeping = engine
            .tell_in_hand(|layers| {
                let keeping = scope.spawn(|| engine.keep_state(&point, &pattern(66, 64 * 1024)));
                thread::sleep(Duration::from_millis(200));
                events
                    .lock()
                    .expect("events")
                    .push(format!("told {} layers", layers.len()));
                keeping
            })
            .expect("told");
        keeping.join().expect("the keep").expect("kept");
    });
    let events = events.lock().expect("events").clone();
    assert!(
        events
            .first()
            .is_some_and(|first| first.starts_with("told")),
        "the tell comes before the keep's first ask: {events:?}"
    );
    assert!(events.iter().any(|event| event.starts_with("asked")));
    let _ = engine.stop();
}

#[test]
fn a_layer_whole_in_the_pool_whose_whole_was_never_agreed_is_told_whole_again_when_it_is_opened_after_a_restart()
 {
    let place = Place::small();
    let size = 8 * MIB;
    let mut model = Model::new(size);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(&mut model, &disk, 43, 200);
    disk.flush().expect("a flush");
    let told_before = place.record.told().len();
    engine
        .drop_volume(&VolumeName::from("v"))
        .expect("the drop");
    let live = place.record.told()[told_before..]
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the drop froze the live layer under a new one");
    let frozen = AnyLayer::Disk(LayerName::from("v-0"));
    let wholes = |place: &Place| {
        place
            .record
            .told()
            .iter()
            .filter(|told| matches!(told, Told::Whole { layer, .. } if *layer == frozen))
            .count()
    };
    assert_eq!(wholes(&place), 1, "the drop made the frozen layer whole");
    let every = place.record.places_of(&frozen);
    assert_eq!(
        place.record.wholes_of(&frozen),
        [None],
        "a live layer an open found nothing of names no place: the view that answered the open may have lagged"
    );
    let _ = engine.stop();
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.layer() == Some(&frozen) {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-0"),
                    layer: frozen.clone(),
                };
            }
        }
    }
    place
        .record
        .put("v", size, &["v-0"], Some(live.as_str()), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("warm after the restart");
    model.check(&disk);
    assert_eq!(
        wholes(&place),
        2,
        "the layer is told whole again while its places are held"
    );
    assert_eq!(
        place.record.wholes_of(&frozen)[1],
        Some(every),
        "opened again from the pool, it names every place whose header is the layer's"
    );
    let held = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .filter(|segment| matches!(&segment.usage, Use::Held { layer, .. } if *layer == frozen))
        .count();
    assert_eq!(held, 0, "no place stays held for a whole layer");
    let _ = engine.stop();
}

/// A layer is told whole with its places only when this storage server began
/// it at a freeze: a live layer opened while the view had no place of it
/// names none when it is whole, and the live layer the freeze began names
/// every place of it, its log, its checkpoints and its map.
#[test]
fn only_a_layer_begun_at_a_freeze_names_its_places_when_it_is_whole() {
    let place = Place::small();
    let size = 8 * MIB;
    let mut model = Model::new(size);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    scribble(&mut model, &disk, 51, 200);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("the first freeze");
    scribble(&mut model, &disk, 52, 200);
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-2"))
        .expect("the second freeze");
    settle(&engine);
    model.check(&disk);
    let opened = AnyLayer::Disk(LayerName::from("v-0"));
    let begun = AnyLayer::Disk(LayerName::from("v-1"));
    assert!(place.record.whole(&opened) && place.record.whole(&begun));
    assert_eq!(
        place.record.wholes_of(&opened),
        [None],
        "opened with no place in the view: no place named"
    );
    assert_eq!(
        place.record.wholes_of(&begun),
        [Some(place.record.places_of(&begun))],
        "begun at the freeze: every place named"
    );
    let _ = engine.stop();
}

/// Whether the segment of the pool at `at` holds a segment of a layer's log,
/// as its header says.
fn holds_log(place: &Place, at: u64) -> bool {
    let mut kind = [0u8; 1];
    place.pool_read(at + 6, &mut kind);
    kind[0] == 1
}

/// A whole layer reopened from the pool names its places only when every
/// segment of its log that its map reaches is among the places the view
/// names for it: from a view that lacks them, as one behind would, it names
/// none, so its whole frees nothing; from one that has them, it names every
/// place found.
#[test]
fn a_reopened_layer_names_its_places_only_when_the_view_has_every_segment_its_map_reaches() {
    for lacking in [true, false] {
        let place = Place::small();
        let size = 8 * MIB;
        let mut model = Model::new(size);
        open_on(&place, "worker-0");
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 61, 200);
        disk.flush().expect("a flush");
        let told_before = place.record.told().len();
        engine
            .drop_volume(&VolumeName::from("v"))
            .expect("the drop");
        let live = place.record.told()[told_before..]
            .iter()
            .find_map(|told| match told {
                Told::Frozen { live, .. } => Some(live.clone()),
                _ => None,
            })
            .expect("the drop froze the live layer under a new one");
        let _ = engine.stop();
        let frozen = AnyLayer::Disk(LayerName::from("v-0"));
        {
            let mut state = place.record.state.lock().expect("record");
            for segment in &mut state.segments {
                if segment.layer() == Some(&frozen) {
                    let hidden = lacking && holds_log(&place, segment.at);
                    segment.usage = Use::Held {
                        by: NodeName::from("worker-0"),
                        layer: match hidden {
                            true => AnyLayer::Disk(LayerName::from("not-in-the-view")),
                            false => frozen.clone(),
                        },
                    };
                }
            }
        }
        let named = place.record.places_of(&frozen);
        place
            .record
            .put("v", size, &["v-0"], Some(live.as_str()), Some("worker-0"));
        let engine = place.worker("worker-0");
        let warmed = engine.warm(&VolumeName::from("v"));
        if !lacking {
            model.check(&warmed.expect("warm after the restart"));
        }
        let wholes = place.record.wholes_of(&frozen);
        assert_eq!(wholes.len(), 2, "told whole again as it is reopened");
        match lacking {
            true => assert_eq!(
                wholes[1], None,
                "a view without the log segments the map reaches: no place named, nothing freed"
            ),
            false => assert_eq!(wholes[1], Some(named), "every place found is named"),
        }
        let _ = engine.stop();
    }
}

/// A capture agreed while the worker was behind froze, in the cluster's record,
/// a live layer nothing was written to; the volume is then let go here before
/// the worker froze it. The layer is frozen and made whole in the pool, empty
/// as it is, before it is given up, so the volume opens again from the record,
/// here or on another worker. Given up as it was, the record would name a
/// frozen layer that is nowhere whole, and the volume could never be opened.
#[test]
fn a_live_layer_the_record_froze_is_made_whole_before_its_volume_is_let_go_written_or_not() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    first.warm(&VolumeName::from("v")).expect("warm");
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    first
        .drop_volume(&VolumeName::from("v"))
        .expect("the volume is let go");
    assert!(
        place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))),
        "the layer the record froze is told whole: {:?}",
        place.record.told()
    );
    let _ = first.stop();
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("the volume opens again from the record");
    let mut back = vec![1u8; 4096];
    disk.read(0, &mut back).expect("a read");
    assert!(
        back.iter().all(|byte| *byte == 0),
        "nothing was written to it"
    );
}

/// A second capture agreed in the cluster's record while the first freeze of
/// a drop is under way froze, in the record, the very live layer that freeze
/// began: the drop asks the record again, freezes that layer too and makes it
/// whole, so the volume opens again from the record.
#[test]
fn a_second_freeze_the_record_agrees_while_a_volume_is_let_go_is_followed() {
    let place = Place::small();
    let size = 8 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let first = place.worker("worker-0");
    first.warm(&VolumeName::from("v")).expect("warm");
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    place
        .record
        .state
        .lock()
        .expect("record")
        .agreed_at_freeze
        .push_back(Volume {
            name: VolumeName::from("v"),
            size,
            chain: Chain {
                frozen: vec![LayerName::from("v-0"), LayerName::from("v-1")],
                live: Some(LayerName::from("v-2")),
            },
            open: Some(NodeName::from("worker-0")),
            left: None,
        });
    first
        .drop_volume(&VolumeName::from("v"))
        .expect("the volume is let go");
    for layer in ["v-0", "v-1"] {
        assert!(
            place.record.whole(&AnyLayer::Disk(LayerName::from(layer))),
            "{layer}, frozen in the record, is told whole: {:?}",
            place.record.told()
        );
    }
    let _ = first.stop();
    place
        .record
        .put("v", size, &["v-0", "v-1"], Some("v-2"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("the volume opens again from the record");
    let mut back = vec![1u8; 4096];
    disk.read(0, &mut back).expect("a read");
    assert!(
        back.iter().all(|byte| *byte == 0),
        "nothing was written to it"
    );
    let _ = other.stop();
}

const WATCHED_TOTAL: u64 = 64 << 30;
const WATCHED_RESERVE: u64 = 1 << 30;
/// Room enough that nothing is wanted of the disk.
const PLENTY: u64 = 32 << 30;

/// The worker's disk as the storage server's watcher tells `engine` of it,
/// every 100 ms: what is free, as set, of 64 GiB, with a reserve of 1 GiB
/// (and a margin of 1 GiB, 1/64 of the disk), until dropped.
struct Watched {
    free: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watched {
    fn new(engine: &Arc<Engine>, free: u64) -> Self {
        Self::watching(engine, free, WATCHED_RESERVE, WATCHED_TOTAL, false)
    }

    /// As `new`, of a disk of `total` with `reserve`, on which what the
    /// room keeper frees is free from the next look on, as on a real disk,
    /// looked at every millisecond.
    fn tracking(engine: &Arc<Engine>, free: u64, reserve: u64, total: u64) -> Self {
        Self::watching(engine, free, reserve, total, true)
    }

    fn watching(engine: &Arc<Engine>, free: u64, reserve: u64, total: u64, tracks: bool) -> Self {
        let free = Arc::new(AtomicU64::new(free));
        let stop = Arc::new(AtomicBool::new(false));
        let (engine, seen, stopping) = (Arc::clone(engine), Arc::clone(&free), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            while !stopping.load(Ordering::SeqCst) {
                let freed = if tracks { engine.room_kept().freed } else { 0 };
                engine.room_seen(seen.load(Ordering::SeqCst) + freed, reserve, total);
                // Tracking, it looks often, so that looks fall inside a turn.
                std::thread::sleep(Duration::from_millis(if tracks { 1 } else { 100 }));
            }
        });
        Self {
            free,
            stop,
            thread: Some(thread),
        }
    }

    fn set(&self, free: u64) {
        self.free.store(free, Ordering::SeqCst);
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Waits until `done` holds of what the room keeper did, or panics with what
/// it did.
/// Until the engine has seen the watcher's look of a disk tight or not: a
/// figure the watcher set is the engine's only from its next look.
fn until_seen(engine: &Engine, tight: bool) {
    let started = std::time::Instant::now();
    while engine.is_tight() != tight {
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "the watcher's look did not come"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn until_kept(engine: &Engine, within: Duration, done: impl Fn(RoomKept) -> bool) -> RoomKept {
    let started = std::time::Instant::now();
    loop {
        let kept = engine.room_kept();
        if done(kept) {
            return kept;
        }
        assert!(
            started.elapsed() < within,
            "the room keeper did not get there: {kept:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A disk whose writes wait with nothing here to let go of is not scanned
/// again and again: the keeper's turns back off, a second, then two, then
/// four; it says once that the disk is short, and once, when the disk has
/// room again, that its writes go on.
#[test]
fn with_nothing_to_let_go_of_the_room_keeper_backs_off_and_says_so_once() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    std::thread::sleep(Duration::from_millis(7600));
    let kept = engine.room_kept();
    assert!(
        (3..=4).contains(&kept.turns),
        "in 7.6 s its turns came at 0, 1, 3 and 7 s, each wait twice the last: {kept:?}"
    );
    assert_eq!(kept.short_said, 1, "it said once that the disk is short");
    assert_eq!(kept.back_said, 0);
    watched.set(PLENTY);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.back_said == 1);
    std::thread::sleep(Duration::from_millis(2000));
    let kept = engine.room_kept();
    assert_eq!(kept.back_said, 1, "and once that its writes go on");
    assert_eq!(kept.short_said, 1);
    drop(watched);
    let _ = engine.stop();
}

/// A keeper backing off for long stops at once when the engine stops.
#[test]
fn a_room_keeper_backing_off_stops_with_the_engine() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(12), |kept| kept.turns >= 4);
    let stopping = std::time::Instant::now();
    let _ = engine.stop();
    assert!(
        stopping.elapsed() < Duration::from_millis(400),
        "the engine stopped in {:?} while its keeper waited 8 s",
        stopping.elapsed()
    );
    drop(watched);
}

/// What a turn wants is what the disk lacks when it runs: asked while the
/// disk was short, and with room again by the end of the wait, the keeper
/// takes no other turn.
#[test]
fn a_room_keeper_wants_what_the_disk_lacks_when_its_turn_comes() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 1);
    std::thread::sleep(Duration::from_millis(250));
    watched.set(PLENTY);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        engine.room_kept().turns,
        1,
        "no turn once the disk has room again, however it was asked before"
    );
    drop(watched);
    let _ = engine.stop();
}

/// Under the reserve's margin but over the reserve, the keeper makes room,
/// but no write waits, and it does not say that the disk is short.
#[test]
fn a_room_keeper_says_the_disk_is_short_only_when_its_writes_wait() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, WATCHED_RESERVE + WATCHED_TOTAL / 128);
    std::thread::sleep(Duration::from_secs(3));
    let kept = engine.room_kept();
    assert!(kept.turns >= 1, "it made room: {kept:?}");
    assert_eq!(kept.short_said, 0, "and said nothing of writes waiting");
    drop(watched);
    let _ = engine.stop();
}

/// A turn that freed what was wanted is not followed by another on a look
/// of the disk taken before it ended: the next look sees what it freed, and
/// nothing more is let go of while there is room.
#[test]
fn a_room_keeper_turns_again_only_on_a_look_taken_after_its_last_turn() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let (reserve, total) = (100 * MIB, 640 * MIB);
    let watched = Watched::tracking(&engine, reserve + 5 * MIB, reserve, total);
    let first = until_kept(&engine, Duration::from_secs(5), |kept| kept.turns == 1);
    assert!(
        first.freed >= 15 * MIB,
        "the first turn freed what was wanted: {first:?}"
    );
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(
        engine.room_kept(),
        first,
        "no second turn on a look from before the first ended"
    );
    drop(watched);
    model.check(&disk);
    let _ = engine.stop();
}

/// Writes that begin to wait while the keeper backs off end its wait: it
/// tries at once, and says that the disk is short.
#[test]
fn writes_that_begin_to_wait_end_the_room_keepers_back_off() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, WATCHED_RESERVE + WATCHED_TOTAL / 128);
    until_kept(&engine, Duration::from_secs(12), |kept| kept.turns >= 4);
    assert_eq!(engine.room_kept().short_said, 0);
    let waiting = std::time::Instant::now();
    watched.set(0);
    until_kept(&engine, Duration::from_secs(10), |kept| {
        kept.short_said == 1
    });
    assert!(
        waiting.elapsed() < Duration::from_millis(2000),
        "said {:?} after the writes began to wait, in a back-off of 8 s",
        waiting.elapsed()
    );
    drop(watched);
    let _ = engine.stop();
}

/// A watcher that cannot see the disk tells the engine nothing: the keeper
/// lets nothing more go on the strength of its last reading, however much
/// becomes droppable.
#[test]
fn a_room_keeper_lets_nothing_go_on_a_reading_the_watcher_did_not_renew() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let (reserve, total) = (100 * MIB, 640 * MIB);
    let watched = Watched::tracking(&engine, reserve - 2 * MIB, reserve, total);
    until_kept(&engine, Duration::from_secs(5), |kept| kept.turns >= 1);
    drop(watched);
    std::thread::sleep(Duration::from_millis(600));
    let before = engine.room_kept();
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&engine);
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(
        engine.room_kept().freed,
        before.freed,
        "nothing let go of on an old reading"
    );
    model.check(&disk);
    let _ = engine.stop();
}

/// Writes still waiting after a turn that let go of what it could: said
/// once, though something was let go of.
#[test]
fn a_room_keeper_says_writes_wait_after_a_turn_that_let_go_of_too_little() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    for at in (0..size).step_by(MIB as usize) {
        model.write(&disk, at, &pattern(at, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let (reserve, total) = (100 * MIB, 640 * MIB);
    let watched = Watched::tracking(&engine, reserve - 64 * MIB, reserve, total);
    let kept = until_kept(&engine, Duration::from_secs(5), |kept| kept.short_said == 1);
    assert!(kept.freed > 0, "a turn let go of something first: {kept:?}");
    std::thread::sleep(Duration::from_secs(2));
    assert_eq!(engine.room_kept().short_said, 1, "and it is said once");
    drop(watched);
    model.check(&disk);
    let _ = engine.stop();
}

/// Waits shorter than the keeper's half second are not said, nor their end,
/// and with nothing here to let go of they buy no turns.
#[test]
fn short_waits_are_not_said_and_buy_no_turns() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, PLENTY);
    for _ in 0..5 {
        watched.set(0);
        std::thread::sleep(Duration::from_millis(300));
        watched.set(PLENTY);
        std::thread::sleep(Duration::from_millis(700));
    }
    let kept = engine.room_kept();
    assert_eq!(
        (kept.short_said, kept.back_said),
        (0, 0),
        "no wait of 300 ms is said, nor its end: {kept:?}"
    );
    assert!(
        kept.turns <= 3,
        "five waits in 5 s with nothing to let go of took {} turns",
        kept.turns
    );
    drop(watched);
    let _ = engine.stop();
}

/// A disk hovering at its reserve, its writes waiting and going on in turn:
/// each wait is said once, and once that it ended.
#[test]
fn a_disk_hovering_at_its_reserve_says_each_wait_once() {
    const LOOK_AGAIN: Duration = Duration::from_secs(1);
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, PLENTY);
    // Each wait lasts until it is said, and each room until its end is said:
    // how soon the keeper looks is the host's pace, not what is told here.
    for waits in 1..=3u64 {
        watched.set(0);
        let said = until_kept(&engine, Duration::from_secs(10), |kept| {
            kept.short_said >= waits
        });
        assert_eq!(said.short_said, waits, "the wait said once: {said:?}");
        watched.set(PLENTY);
        let back = until_kept(&engine, Duration::from_secs(10), |kept| {
            kept.back_said >= waits
        });
        assert_eq!(back.back_said, waits, "and its end once: {back:?}");
    }
    // A look and more after the last: nothing is said twice.
    std::thread::sleep(LOOK_AGAIN + Duration::from_millis(1500));
    let kept = engine.room_kept();
    assert_eq!(
        kept.short_said, 3,
        "each of three waits said once: {kept:?}"
    );
    assert_eq!(kept.back_said, 3, "and each end of them: {kept:?}");
    drop(watched);
    let _ = engine.stop();
}

/// Writes waiting are said only once they have gone on waiting half a second
/// after a turn: not at the first look that finds them waiting.
#[test]
fn writes_waiting_are_said_half_a_second_after_a_turn() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 1);
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(engine.room_kept().short_said, 0, "not said yet");
    until_kept(&engine, Duration::from_secs(2), |kept| kept.short_said == 1);
    drop(watched);
    let _ = engine.stop();
}

/// While the keeper backs off, a local copy that becomes droppable (here what
/// was written to a live layer, once pushed through whole segments) is let go
/// of at once, not after the wait.
#[test]
fn what_becomes_droppable_is_let_go_of_without_waiting_out_the_back_off() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    let backing_off = std::time::Instant::now();
    // Whole-disk writes, few and large: the log fills whole segments soon,
    // whatever else the host runs, so the push ends well inside the keeper's
    // back-off. What is timed is from there: the push's end, when the copy
    // becomes droppable, to its being let go.
    for round in 0..2u64 {
        model.write(&disk, 0, &pattern(71 + round, (8 * MIB) as usize));
    }
    settle(&engine);
    let droppable = std::time::Instant::now();
    assert!(
        backing_off.elapsed() < Duration::from_secs(3),
        "the writes and their push took {:?} of a back-off of 4 s: too slow to tell",
        backing_off.elapsed()
    );
    until_kept(&engine, Duration::from_secs(10), |kept| {
        kept.freed > before.freed
    });
    assert!(
        droppable.elapsed() < Duration::from_secs(1),
        "what was pushed was let go of {:?} after its push, into a back-off of 4 s",
        droppable.elapsed()
    );
    drop(watched);
    model.check(&disk);
    let _ = engine.stop();
}

/// A layer frozen whole before the worker restarted: while the next run's
/// keeper backs off, the volume is warmed and the layer opens with its local
/// copy, which the keeper lets go of at once. Nothing is written or pushed,
/// so only the layer's opening can wake it.
#[test]
fn a_layer_opened_after_a_restart_is_let_go_of_without_waiting_out_the_back_off() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    open_on(&place, "worker-0");
    let mut model = Model::new(size);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        model.write(&disk, 0, &pattern(81, MIB as usize));
        disk.flush().expect("a flush");
        engine
            .freeze(&volume, LayerName::from("v-1"))
            .expect("freeze");
        place
            .record
            .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
        settle(&engine);
        let _ = engine.stop();
    }
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    let warming = std::time::Instant::now();
    let disk = engine.warm(&volume).expect("warm");
    until_kept(&engine, Duration::from_secs(10), |kept| {
        kept.freed > before.freed
    });
    assert!(
        warming.elapsed() < Duration::from_millis(1500),
        "the warmed layer's copy was let go of {:?} into a back-off of 4 s",
        warming.elapsed()
    );
    drop(watched);
    model.check(&disk);
    let _ = engine.stop();
}

/// Steady writes whose pushes reach no further segment make nothing more
/// droppable, and do not wake the keeper into turns.
#[test]
fn pushes_within_a_segment_do_not_wake_the_room_keeper() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    for round in 0..30u64 {
        model.write(&disk, round * 4096, &pattern(round, 4096));
        disk.flush().expect("a flush");
        std::thread::sleep(Duration::from_millis(100));
    }
    let after = engine.room_kept();
    assert!(
        after.turns <= before.turns + 1,
        "30 pushes within a segment over 3 s woke {} turns",
        after.turns - before.turns
    );
    drop(watched);
    model.check(&disk);
    let _ = engine.stop();
}

/// A cluster that hears that a disk layer is whole only after `delay`, as
/// one that answers slowly does.
struct SlowWhole {
    inner: Arc<View>,
    delay: Duration,
}

impl Cluster for SlowWhole {
    fn volume(&self, volume: &VolumeName) -> Result<(Volume, Vec<Segment>), Asking<NoSuchVolume>> {
        self.inner.volume(volume)
    }

    fn segment(&self, layer: AnyLayer) -> Result<Segment, Asking<PoolFull>> {
        self.inner.segment(layer)
    }

    fn layer(&self, layer: &MemoryLayerName) -> Result<Vec<Segment>, Asking<NoSuchLayer>> {
        self.inner.layer(layer)
    }

    fn state(&self, point: &PointId) -> Result<Vec<Segment>, Asking<NoSuchPoint>> {
        self.inner.state(point)
    }

    fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
        self.inner.place(on, at)
    }

    fn tell(&self, told: Told) {
        if matches!(
            told,
            Told::Whole {
                layer: AnyLayer::Disk(_),
                ..
            }
        ) {
            std::thread::sleep(self.delay);
        }
        self.inner.tell(told);
    }
}

/// A layer frozen while the keeper backs off, on a worker whose cluster hears
/// slowly that it is whole: its local copy is let go of as soon as the layer
/// is whole here, not after the wait. Less than a segment is written, so no
/// push of it wakes the keeper.
#[test]
fn a_layer_frozen_whole_is_let_go_of_without_waiting_out_the_back_off() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    open_on(&place, "worker-0");
    let delay = Duration::from_millis(1500);
    let engine = Engine::new(EngineConfig {
        node: NodeName::from("worker-0"),
        local: place.dir.path().join("worker-0"),
        pools: HashMap::from([(PoolName::from("pool-a"), place.base() as Arc<dyn PoolIo>)]),
        chunk: place.chunk,
        segment: place.segment,
        cluster: Arc::new(SlowWhole {
            inner: place.record.view("worker-0"),
            delay,
        }),
        pieces: virtax_storage::engine::PIECES,
    })
    .expect("an engine");
    let mut model = Model::new(8 * MIB);
    let disk = engine.warm(&volume).expect("warm");
    model.write(&disk, 0, &pattern(83, MIB as usize));
    disk.flush().expect("a flush");
    let watched = Watched::new(&engine, 0);
    let before = until_kept(&engine, Duration::from_secs(6), |kept| kept.turns >= 3);
    let since = std::time::Instant::now();
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    until_kept(&engine, Duration::from_secs(20), |kept| {
        kept.freed > before.freed
    });
    assert!(
        since.elapsed() < delay + Duration::from_millis(1500),
        "what was frozen whole was let go of {:?} after the freeze, the cluster hearing of it {delay:?} late, in a back-off of 8 s",
        since.elapsed()
    );
    drop(watched);
    model.check(&disk);
    let _ = engine.stop();
}

/// Chunks a read fetched and kept while the disk had room, with the keeper
/// backing off from turns that freed nothing: when writes wait again they
/// are let go of at once, not at the end of the back-off, and the keeper
/// never says that nothing here can be let go of meanwhile.
#[test]
fn chunks_kept_while_the_disk_had_room_are_let_go_of_at_once_when_writes_wait_again() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(size);
    scribble(&mut model, &disk, 93, 200);
    disk.flush().expect("a flush");
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let frozen = place
        .record
        .told()
        .iter()
        .find_map(|told| match told {
            Told::Frozen { live, .. } => Some(live.clone()),
            _ => None,
        })
        .expect("the written layer is frozen when the volume is dropped");
    place
        .record
        .put("v", size, &["v-0"], Some(frozen.as_str()), Some("worker-1"));
    let other = place.worker("worker-1");
    let theirs = place.dir.path().join("worker-1").join("layers");
    // Opened before the back-off: only the chunks a read keeps are new.
    let read = other.warm(&volume).expect("warm on another worker");
    let watched = Watched::new(&other, 0);
    let backing_off = until_kept(&other, Duration::from_secs(8), |kept| kept.turns >= 3);
    watched.set(PLENTY);
    until_kept(&other, Duration::from_secs(3), |kept| kept.back_said == 1);
    let cached = on_disk(&theirs);
    model.check(&read);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while on_disk(&theirs) < cached + 8 * MIB {
        assert!(
            std::time::Instant::now() < deadline,
            "what the read fetched is kept"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let before = other.room_kept();
    assert_eq!(
        before.turns, backing_off.turns,
        "no turn while there was room"
    );
    let waiting = std::time::Instant::now();
    watched.set(0);
    until_kept(&other, Duration::from_secs(10), |kept| {
        kept.freed > before.freed
    });
    // At once, not at the end of the back-off: after three turns that freed
    // nothing the keeper waits 4 s and more, so 3 s tells the two apart,
    // and leaves a loaded host the time a look and a turn take.
    assert!(
        waiting.elapsed() < Duration::from_secs(3),
        "what was kept was let go of {:?} after the writes began to wait",
        waiting.elapsed()
    );
    thread::sleep(Duration::from_millis(1500));
    let kept = other.room_kept();
    assert_eq!(
        (kept.short_said, kept.nothing_said),
        (before.short_said + 1, before.nothing_said),
        "the wait is said once, with what was let go of: {kept:?}"
    );
    drop(watched);
    model.check(&read);
    let _ = other.stop();
}

/// Writes that go on waiting while turns keep letting go of what is pushed,
/// a turn every few hundred milliseconds: the wait is said once, half a
/// second after the keeper's first chance at it, not put off by each turn.
#[test]
fn a_wait_is_said_half_a_second_in_however_often_turns_let_go_of_something() {
    let place = Place::small();
    let mut model = Model::new(8 * MIB);
    open_on(&place, "worker-0");
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let writing = AtomicBool::new(true);
    thread::scope(|scope| {
        let (writing, disk, model) = (&writing, &disk, &mut model);
        scope.spawn(move || {
            let mut seed = 500;
            while writing.load(Ordering::Acquire) {
                seed += 1;
                scribble(model, disk, seed, 40);
                disk.flush().expect("a flush");
                thread::sleep(Duration::from_millis(300));
            }
        });
        // The writer stops however the checks below end.
        struct Stops<'a>(&'a AtomicBool);
        impl Drop for Stops<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _stops = Stops(writing);
        thread::sleep(Duration::from_millis(600));
        let watched = Watched::new(&engine, 0);
        let first = until_kept(&engine, Duration::from_secs(3), |kept| kept.turns >= 1);
        let chance = std::time::Instant::now();
        let said = until_kept(&engine, Duration::from_secs(3), |kept| kept.short_said == 1);
        assert!(
            chance.elapsed() < Duration::from_millis(1000),
            "said {:?} after the keeper's first chance: {said:?}",
            chance.elapsed()
        );
        thread::sleep(Duration::from_secs(3));
        let kept = engine.room_kept();
        assert!(
            kept.turns >= first.turns + 4 && kept.freed > said.freed,
            "turns went on letting go of what was pushed: {said:?} then {kept:?}"
        );
        assert_eq!(kept.short_said, 1, "and the wait is said once: {kept:?}");
        drop(watched);
    });
    settle(&engine);
    model.check(&disk);
    let _ = engine.stop();
}

/// Writes that begin to wait again soon after a turn that let go of
/// something, if not of all it wanted: the keeper takes a turn at once, not
/// at the end of its back-off.
///
/// Timed from the first turn, which the back-off runs from: a keeper that
/// waits its back-off out takes the next turn a second after it, whatever
/// the load, while one that ends it takes it a look or two after the writes
/// begin to wait. A try whose own steps up to the new wait took long enough
/// to leave the two apart by less than the margin tells nothing, and is
/// taken again.
#[test]
fn a_new_wait_after_a_turn_that_let_go_of_something_ends_the_back_off() {
    // The keeper's first back-off after a turn that let go of something.
    const BACK_OFF: Duration = Duration::from_secs(1);
    const SETUP_MOST: Duration = Duration::from_millis(300);
    let mut tries = Vec::new();
    for _ in 0..5 {
        let place = Place::small();
        let mut model = Model::new(8 * MIB);
        open_on(&place, "worker-0");
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 71, 200);
        disk.flush().expect("a flush");
        settle(&engine);
        // Its pushes quiet first: a push that lands ends a back-off too, and
        // would hide the end the test is for.
        let mut said = engine.droppable_said();
        let mut quiet = std::time::Instant::now();
        while quiet.elapsed() < Duration::from_millis(300) {
            std::thread::sleep(Duration::from_millis(10));
            let now = engine.droppable_said();
            if now != said {
                said = now;
                quiet = std::time::Instant::now();
            }
        }
        let watched = Watched::new(&engine, 0);
        // Seen as soon as it is counted: the back-off runs from its end.
        let since = std::time::Instant::now();
        let first = loop {
            let kept = engine.room_kept();
            if kept.turns == 1 {
                break kept;
            }
            assert!(
                since.elapsed() < Duration::from_secs(3),
                "the room keeper did not get there: {kept:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        let turned = std::time::Instant::now();
        assert!(first.freed > 0, "the turn let go of something: {first:?}");
        watched.set(PLENTY);
        until_seen(&engine, false);
        watched.set(0);
        until_seen(&engine, true);
        let setup = turned.elapsed();
        until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 2);
        let next = turned.elapsed();
        // Anything said droppable from before the first turn on.
        let moved = engine.droppable_said() != said;
        drop(watched);
        model.check(&disk);
        let _ = engine.stop();
        tries.push((setup, next));
        // A copy made droppable between the turns ends the back-off by
        // itself: such a try tells nothing of the end the test is for.
        if setup > SETUP_MOST || moved {
            continue;
        }
        // A keeper that waited its back-off out reads a second or more.
        assert!(
            next < BACK_OFF - Duration::from_millis(50),
            "the next turn came {next:?} after the first, {:?} after the writes began to wait again, in a back-off of {BACK_OFF:?}; tries {tries:?}",
            next - setup
        );
        return;
    }
    panic!("no try came to the new wait within {SETUP_MOST:?} of the first turn: {tries:?}");
}

/// Something made droppable by another during a turn that let go of
/// nothing (a push landing, a layer made whole) ends the back-off that
/// follows the turn: the keeper's next turn comes within a look, not at the
/// end of its back-off.
#[test]
fn a_copy_made_droppable_by_another_during_a_turn_ends_the_back_off() {
    const BACK_OFF: Duration = Duration::from_secs(1);
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    let first = until_kept(&engine, Duration::from_secs(3), |kept| kept.turns == 1);
    assert_eq!(first.freed, 0, "nothing here to let go of: {first:?}");
    // The second turn lets go of nothing too (its back-off a second, then
    // two); another says, during it, that a copy may be droppable.
    let saying = Arc::clone(&engine);
    let said = Arc::new(std::sync::Mutex::new(None));
    let at = Arc::clone(&said);
    engine.during_next_turn(move || {
        saying.say_droppable();
        *at.lock().expect("said") = Some(std::time::Instant::now());
    });
    let second = until_kept(&engine, Duration::from_secs(3), |kept| kept.turns >= 2);
    assert_eq!(second.freed, 0, "{second:?}");
    until_kept(&engine, Duration::from_secs(5), |kept| kept.turns >= 3);
    let next = said
        .lock()
        .expect("said")
        .expect("said during the second turn")
        .elapsed();
    drop(watched);
    let _ = engine.stop();
    // Waited out, the third turn comes two seconds after the second.
    assert!(
        next < BACK_OFF,
        "the next turn came {next:?} after the one during which a copy became droppable elsewhere"
    );
}

/// The disk's writes go on and wait again between two of the keeper's
/// looks: two waits, each said, and the end of the first said too.
#[test]
fn a_wait_that_ends_and_begins_again_between_two_looks_is_two_waits() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let watched = Watched::new(&engine, 0);
    until_kept(&engine, Duration::from_secs(3), |kept| kept.short_said == 1);
    // Two looks at once, while the keeper rests in its back-off.
    engine.room_seen(PLENTY, WATCHED_RESERVE, WATCHED_TOTAL);
    engine.room_seen(0, WATCHED_RESERVE, WATCHED_TOTAL);
    until_kept(&engine, Duration::from_secs(1), |kept| kept.back_said == 1);
    let kept = until_kept(&engine, Duration::from_secs(2), |kept| kept.short_said == 2);
    assert_eq!(kept.back_said, 1, "{kept:?}");
    drop(watched);
    let _ = engine.stop();
}

/// Writes that reached only the worker's local store, and the store emptied:
/// an engine that knows nothing of its store (as a build before this one)
/// opens the live layer empty and reads what the disk held before them; one
/// with a store new to it refuses the live layer open on this worker, and
/// keeps refusing it.
#[test]
fn a_live_layer_open_here_with_writes_only_in_an_emptied_store_is_refused_never_read_older() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let written = pattern(7, 64 * 1024);
    let gated = Arc::new(WritesHeld::new(place.base()));
    {
        let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
        let disk = engine.warm(&volume).expect("warm");
        disk.write(0, &written).expect("a write");
        disk.flush().expect("a flush");
        drop(disk);
        // Nothing of the writes reaches the pool: a push of them waiting on
        // the held pool fails and gives up, so the stop does not wait on it.
        gated.fail();
        let _ = engine.stop();
    }
    let local = place.dir.path().join("worker-0");
    std::fs::remove_dir_all(&local).unwrap();

    {
        let engine = place.worker("worker-0");
        let disk = engine
            .warm(&volume)
            .expect("a build that knows no store opens it");
        let mut read = vec![0; written.len()];
        disk.read(0, &mut read).expect("a read");
        assert_ne!(
            read, written,
            "it reads what the disk held before the writes"
        );
        drop(disk);
        let _ = engine.stop();
    }
    std::fs::remove_dir_all(&local).unwrap();

    std::fs::create_dir_all(&local).unwrap();
    let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
    assert_eq!(came, virtax_storage::identity::Came::New);
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    for _ in 0..2 {
        match engine.warm(&volume) {
            Err(EngineError::Behind {
                volume: refused,
                layer,
            }) => {
                assert_eq!((refused, layer), (volume.clone(), LayerName::from("v-0")));
            }
            Err(other) => panic!("refused for another reason: {other}"),
            Ok(_) => panic!("a live layer open here not in a new store is served"),
        }
    }
    assert!(
        place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Behind { volume: behind, .. } if *behind == volume)),
        "the worker is told the volume is not served"
    );
}

/// As above with the live layer partly in the pool: its first writes pushed,
/// its newest only in the store that is emptied. A build that knows no store
/// replays the layer from the pool and reads the first writes where the
/// newest were; with a store new to it the layer is refused, whatever the
/// pool has of it.
#[test]
fn a_live_layer_open_here_partly_pushed_with_an_emptied_store_is_refused_never_read_older() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let (first, newest) = (pattern(11, 64 * 1024), pattern(12, 64 * 1024));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    {
        let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
        let disk = engine.warm(&volume).expect("warm");
        disk.write(0, &first).expect("a write");
        disk.flush().expect("a flush");
        settle(&engine);
        assert!(
            place
                .record
                .told()
                .iter()
                .any(|told| matches!(told, Told::Pushed { .. })),
            "the first writes are pushed"
        );
        gated.hold();
        disk.write(0, &newest).expect("a write");
        disk.flush().expect("a flush");
        drop(disk);
        // A push of the newest writes may be waiting on the held pool: it
        // fails and gives up, so the stop does not wait on it.
        gated.fail();
        let _ = engine.stop();
    }
    let local = place.dir.path().join("worker-0");
    std::fs::remove_dir_all(&local).unwrap();

    {
        let engine = place.worker("worker-0");
        let disk = engine
            .warm(&volume)
            .expect("a build that knows no store opens it");
        let mut read = vec![0; first.len()];
        disk.read(0, &mut read).expect("a read");
        assert_eq!(
            read, first,
            "it reads the first writes where the newest were"
        );
        drop(disk);
        let _ = engine.stop();
    }
    std::fs::remove_dir_all(&local).unwrap();

    std::fs::create_dir_all(&local).unwrap();
    let (identity, _) = virtax_storage::identity::Identity::open(&local).unwrap();
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    match engine.warm(&volume) {
        Err(EngineError::Behind {
            volume: refused, ..
        }) => assert_eq!(refused, volume),
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("a live layer open here and not in a new store is served from the pool"),
    }
}

/// The store that comes back: store A holds writes the pool has not; the
/// server starts on an empty directory in its place (a disk not mounted
/// where A is), and refuses the live layer open here; then A is there again
/// and the server starts on it: nothing is refused, no mark of the empty
/// store follows, and the newest writes read back.
#[test]
fn a_store_that_comes_back_after_an_empty_one_serves_its_newest_writes() {
    let place = Place::small();
    let size = 8 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let newest = pattern(21, 64 * 1024);
    let local = place.dir.path().join("worker-0");
    let aside = place.dir.path().join("store-a");
    std::fs::create_dir_all(&local).unwrap();
    let gated = Arc::new(WritesHeld::new(place.base()));
    {
        let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
        assert_eq!(came, virtax_storage::identity::Came::New);
        identity.known(&identity.id()).unwrap();
        let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
        engine.keep_identity(Arc::new(identity));
        let disk = engine.warm(&volume).expect("warm");
        disk.write(0, &newest).expect("a write");
        disk.flush().expect("a flush");
        drop(disk);
        // A push of the newest writes may be waiting on the held pool: it
        // fails and gives up, so the stop does not wait on it, and the
        // newest writes stay only in store A.
        gated.fail();
        let _ = engine.stop();
    }
    std::fs::rename(&local, &aside).unwrap();
    std::fs::create_dir_all(&local).unwrap();
    {
        let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
        assert_eq!(came, virtax_storage::identity::Came::New);
        let engine = place.worker("worker-0");
        engine.keep_identity(Arc::new(identity));
        assert!(
            matches!(engine.warm(&volume), Err(EngineError::Behind { .. })),
            "refused on the empty store"
        );
        let _ = engine.stop();
    }
    std::fs::remove_dir_all(&local).unwrap();
    std::fs::rename(&aside, &local).unwrap();
    let (identity, came) = virtax_storage::identity::Identity::open(&local).unwrap();
    assert_eq!(came, virtax_storage::identity::Came::Had);
    assert!(!identity.fresh() && identity.behind().is_empty());
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    let disk = engine.warm(&volume).expect("store A serves the volume");
    let mut read = vec![0; newest.len()];
    disk.read(0, &mut read).expect("a read");
    assert_eq!(read, newest, "the newest writes read back");
}

/// A worker on a store new to it, the volume's live layer `v-0` open here
/// and nowhere in the store or the pool, and a KnownStore that comes
/// between an order's two looks at the store: it marks the layer, then
/// makes the store no longer new, as KnownStore does.
fn known_store_between_the_looks() -> (Place, Arc<Engine>, VolumeName) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let local = place.dir.path().join("worker-0");
    std::fs::create_dir_all(&local).expect("the store's place is made");
    let (identity, came) =
        virtax_storage::identity::Identity::open(&local).expect("the store opens");
    assert_eq!(came, virtax_storage::identity::Came::New);
    let engine = place.worker("worker-0");
    engine.keep_identity(Arc::new(identity));
    engine.between_store_reads(|identity| {
        identity
            .refuse(&VolumeName::from("v"), &LayerName::from("v-0"))
            .expect("the mark is kept");
        identity.known(&identity.id()).expect("the store is known");
    });
    (place, engine, volume)
}

fn told_dropped(place: &Place, volume: &VolumeName) -> bool {
    place
        .record
        .told()
        .iter()
        .any(|told| matches!(told, Told::Dropped(dropped) if dropped == volume))
}

/// An open that a KnownStore overtakes between its look at the marks and
/// its look at whether the store is new (with the pool asked between) is
/// refused: never opened from what the pool has.
#[test]
fn an_open_a_known_store_overtakes_between_its_looks_is_refused() {
    let (_place, engine, volume) = known_store_between_the_looks();
    match engine.warm(&volume) {
        Err(EngineError::Behind {
            volume: refused,
            layer,
        }) => {
            assert_eq!((refused, layer), (volume, LayerName::from("v-0")));
        }
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("opened from the pool after KnownStore marked it"),
    }
}

/// A Drop for a stop that a KnownStore overtakes between its two looks is
/// refused, never told dropped; one for a removal lets the volume go.
#[test]
fn a_drop_a_known_store_overtakes_between_its_looks_is_refused_unless_for_a_removal() {
    let (place, engine, volume) = known_store_between_the_looks();
    match engine.drop_volume_for(&volume, DropFor::Stop) {
        Err(EngineError::Behind {
            volume: refused, ..
        }) => assert_eq!(refused, volume),
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(()) => panic!("a Drop for a stop let go a volume KnownStore marked"),
    }
    assert!(!told_dropped(&place, &volume), "never told dropped");

    let (place, engine, volume) = known_store_between_the_looks();
    engine
        .drop_volume_for(&volume, DropFor::Removal)
        .expect("a Drop for a removal lets it go");
    assert!(told_dropped(&place, &volume));
}

/// A pool that stops answering while a push waits on it: the engine's stop
/// waits its bound for its threads and returns, leaving the push held in the
/// pool's answer to end with the program. What it had not pushed stays on
/// this worker's disk.
#[test]
fn a_stop_with_a_push_held_by_a_silent_pool_returns_within_its_bound() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume).expect("warm");
    disk.write(0, &pattern(31, 64 * 1024)).expect("a write");
    disk.flush().expect("a flush");
    drop(disk);
    let waited = Instant::now();
    while gated.holds() == 0 {
        assert!(
            waited.elapsed() < Duration::from_secs(30),
            "a push reaches the pool"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let started = Instant::now();
    let _ = engine.stop_within(Duration::from_millis(500));
    let took = started.elapsed();
    assert!(
        took < Duration::from_secs(5),
        "the stop returns within its bound, not when the pool answers: {took:?}"
    );
    assert!(gated.holds() > 0, "the push is still held");
    // The push left behind ends here, as the program's end would end it.
    gated.fail();
}

/// A stop told while a machine writes on, on a pool slower than the
/// machine: what was written when it was told is pushed and the push ends,
/// though the machine's later writes keep the log from ever being all in
/// the pool. Waiting for that, as a stop did before, would wait for good.
#[test]
fn a_push_settles_at_what_was_written_when_it_was_told_whatever_comes_after() {
    let place = Place::small();
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    disk.write(0, &pattern(1, (2 * MIB) as usize))
        .expect("a write");
    disk.flush().expect("a flush");
    place.set_delay(Duration::from_millis(50));
    let marks = engine.mark();
    let writing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let writer = std::thread::spawn({
        let (disk, writing) = (disk.clone(), Arc::clone(&writing));
        move || {
            let mut at = 0u64;
            while writing.load(std::sync::atomic::Ordering::SeqCst) {
                disk.write(at % (32 * MIB), &pattern(at / MIB, (256 << 10) as usize))
                    .expect("a write");
                at += 256 << 10;
            }
        }
    });
    let started = Instant::now();
    assert!(
        engine.settle_to(&marks, Duration::from_secs(30)),
        "what was written when the stop was told reaches the pool"
    );
    let took = started.elapsed();
    // From here the pool takes none of the machine's later writes, as a pool
    // slower than the machine never catches up with them: whatever pool it
    // is, and however loaded the machine, the log is never all in it.
    // Held only once a write of the machine's lies past what the pool has:
    // a hold that came as the push had caught up, with the machine's next
    // write waiting to place a segment whose header the hold holds too,
    // would leave nothing unpushed, rightly settled.
    let since = Instant::now();
    loop {
        gated.hold();
        let held = Instant::now();
        while held.elapsed() < Duration::from_millis(500) {
            let now = stats(&engine, "v-0");
            if now.end > now.pushed {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let now = stats(&engine, "v-0");
        if now.end > now.pushed {
            break;
        }
        assert!(
            since.elapsed() < Duration::from_secs(20),
            "a write of the machine's lies past the pool's within 20 s: {now:?}"
        );
        gated.let_go();
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !engine.settle(Duration::from_secs(2)),
        "the machine's later writes keep the log from being all in the pool"
    );
    gated.let_go();
    writing.store(false, std::sync::atomic::Ordering::SeqCst);
    writer.join().expect("the writer ran");
    eprintln!("settled at the mark in {took:?}");
    assert!(took < Duration::from_secs(10), "{took:?}");
    place.set_delay(Duration::ZERO);
}

/// A layer dropped after a stop's mark, given up for a switch, has its log
/// in the next holder's hands: the stop does not wait for it to reach a
/// mark it never will.
#[test]
fn a_layer_given_up_after_the_mark_counts_as_settled() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    disk.write(0, &pattern(1, MIB as usize)).expect("a write");
    disk.flush().expect("a flush");
    let past = engine.mark_past_the_end();
    assert!(
        !engine.settle_to(&past, Duration::from_millis(200)),
        "a live layer never reaches a mark past its end"
    );
    drop(disk);
    engine
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    engine.give_up_volume(&volume).expect("given up");
    let started = Instant::now();
    assert!(
        engine.settle_to(&past, Duration::from_secs(10)),
        "the layer given up counts as settled"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}

/// A layer of memory saved into segments just granted for it reads nothing
/// of them from a bucket before writing, though none of its writes covers a
/// piece whole (each starts past its segment's header): 18 objects asked for
/// without it, here. The one read left is the index, written last into the
/// first piece, which this worker put already and reads back to write into.
#[test]
fn a_save_into_segments_just_granted_reads_nothing_from_the_bucket() {
    let place = Place::small();
    let Some((TestBucket::Memory(objects), _)) = &place.bucket else {
        return;
    };
    let size = 16 * MIB;
    let memory = pattern(91, size as usize);
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory,
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let engine = place.worker("worker-0");
    let layer = MemoryLayerName::try_from("point-fresh").expect("a name");
    let asked = objects.gets();
    engine.save_memory(&layer, &source).expect("save");
    assert!(
        objects.gets() - asked <= 1,
        "the save asked the bucket for {} objects",
        objects.gets() - asked
    );
    assert!(place.record.whole(&AnyLayer::Memory(layer)));
}

/// A segment given back that no worker reads any more is deleted from a
/// bucket pool when the worker orders it, and reads as nothing after; on
/// the file, which keeps its bytes in place, nothing is told or changed. A
/// segment this worker has written to since it was given back is never
/// deleted: it is someone's again.
#[test]
fn a_segment_ordered_deleted_leaves_a_bucket_and_one_written_since_stays() {
    let place = Place::small();
    let segment = place.segment;
    let engine = place.worker("worker-0");
    let (gone, again) = (8 * segment, 9 * segment);
    place.pool_write(gone, &pattern(71, segment as usize));
    let pool = place.base();
    pool.write(again, &pattern(72, segment as usize))
        .expect("written");
    pool.flush().expect("flushed");
    let before = place.pool_snapshot();
    assert_eq!(
        pool.delete(again, segment, None),
        Ok(false),
        "written to since: never deleted"
    );
    engine.delete_given_back(&[(PoolName::from("pool-a"), gone, None)]);
    let mut read = vec![1; 4096];
    match &place.bucket {
        None => {
            assert!(!pool.deletes_given_back(), "the file is never told");
            assert!(
                place.pool_snapshot() == before,
                "the file keeps its bytes in place"
            );
        }
        Some((objects, _)) => {
            assert!(pool.deletes_given_back(), "a bucket says it deletes");
            let keys: Vec<String> = objects.snapshot().into_iter().map(|(key, _)| key).collect();
            let of = |at: u64| format!("test/pool-a/{:08x}/", at / segment);
            assert!(
                !keys.iter().any(|key| key.starts_with(&of(gone))),
                "the segment ordered deleted has no piece left: {keys:?}"
            );
            assert_eq!(
                keys.iter()
                    .filter(|key| key.starts_with(&of(again)))
                    .count(),
                4,
                "the one written since keeps its four pieces: {keys:?}"
            );
            place.pool_read(gone, &mut read);
            assert!(read.iter().all(|byte| *byte == 0), "reads as nothing");
        }
    }
    let mut kept = vec![0; segment as usize];
    place.pool_read(again, &mut kept);
    assert!(
        kept == pattern(72, segment as usize),
        "the one written since reads as written"
    );
    let _ = engine.stop();
}

/// Segments given back whose pieces are still in the bucket (no delete
/// landed) are granted to a disk layer: nothing of their life before is
/// left in any piece the layer writes, and another worker opens
/// the volume and reads it as written. On the file, whose bytes stay until
/// written over, there is nothing to look at.
#[test]
fn a_disk_layers_segments_granted_again_keep_nothing_of_their_life_before() {
    let place = Place::small();
    if place.on_the_file() {
        return;
    }
    let segment = place.segment;
    let before = |at: u64| pattern(900 + at / segment, segment as usize);
    for index in 0..8 {
        place.pool_write(index * segment, &before(index * segment));
    }
    open_on(&place, "worker-0");
    let mut model = Model::new(8 * MIB);
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        scribble(&mut model, &disk, 91, 60);
        disk.flush().expect("a flush");
        settle(&engine);
        let _ = engine.stop();
    }
    let held: Vec<u64> = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .filter(|placed| matches!(&placed.usage, Use::Held { layer, .. } if *layer == AnyLayer::Disk(LayerName::from("v-0"))))
        .map(|placed| placed.at)
        .filter(|at| *at < 8 * segment)
        .collect();
    assert!(
        !held.is_empty(),
        "the layer was granted segments of their life before"
    );
    for at in held {
        let mut read = vec![0; segment as usize];
        place.pool_read(at, &mut read);
        let old = before(at);
        // A piece the layer wrote is written from nothing: none of its blocks
        // is its life before's. One it never wrote stays as it was, as a pool
        // volume's bytes do until written over, and nothing reads it.
        for (index, (now, then)) in read
            .chunks(MIB as usize)
            .zip(old.chunks(MIB as usize))
            .enumerate()
        {
            let blocks = || now.chunks(4096).zip(then.chunks(4096));
            let written = blocks().any(|(now, then)| now != then);
            let left = blocks().filter(|(now, then)| now == then).count();
            assert!(
                !written || left == 0,
                "{left} blocks of the life before left in piece {index} of the segment at {at}, which the layer wrote"
            );
        }
    }
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker("worker-1");
    let disk = other.warm(&VolumeName::from("v")).expect("warm elsewhere");
    model.check(&disk);
    let _ = other.stop();
}

/// A bucket pool volume says what it asked of its store, for the storage
/// server's metrics: the client's requests and bytes where the store has a
/// client (Remote), none held in memory; the file says nothing.
#[test]
fn a_bucket_pool_says_what_it_asked_of_its_store() {
    let place = Place::small();
    let pool = place.base();
    pool.write(0, &pattern(81, 4096)).expect("written");
    pool.flush().expect("flushed");
    let counts = pool.bucket_counts();
    match &place.bucket {
        None => assert_eq!(counts, None, "the file says nothing"),
        Some((TestBucket::Remote(_) | TestBucket::Zonal(_), _)) => {
            let traffic = counts
                .and_then(|counts| counts.traffic)
                .expect("the client's traffic");
            assert!(traffic.requests >= 1 && traffic.sent >= 4096, "{traffic:?}");
        }
        Some(_) => {
            let counts = counts.expect("a bucket says");
            assert_eq!(counts.traffic, None, "no client of its own");
        }
    }
}

/// Writes `disk` until its live layer `v-0` has written `count` checkpoints
/// more.
fn written_through_checkpoints(
    engine: &Engine,
    model: &mut Model,
    disk: &Disk,
    count: usize,
    seed: u64,
) {
    let mut seen = BTreeSet::from([stats(engine, "v-0").checkpoint]);
    for round in 0..60u64 {
        scribble(model, disk, seed + round, 150);
        overwrite(model, disk, 4, MIB);
        disk.flush().expect("a flush");
        settle(engine);
        seen.insert(stats(engine, "v-0").checkpoint);
        if seen.len() > count {
            return;
        }
    }
    panic!("{count} checkpoints written");
}

/// Every place told given back for layer v-0 since the `since`th telling.
fn given_back_since(place: &Place, since: usize) -> Vec<(PoolName, u64)> {
    place
        .record
        .told()
        .into_iter()
        .skip(since)
        .filter_map(|told| match told {
            Told::GivenBack { layer, segments }
                if layer == AnyLayer::Disk(LayerName::from("v-0")) =>
            {
                Some(segments)
            }
            _ => None,
        })
        .flatten()
        .collect()
}

/// A live layer a released build left with two places for its checkpoint
/// slot's first segment, the newer checkpoint in the second: a follower
/// refuses it, naming both, and gives nothing back; its writer, opening it,
/// takes the place whose checkpoint reads whole with the higher sequence,
/// reads the disk as written byte for byte, and gives the other back once
/// it is open; another worker then opens it from the pool, one place a
/// segment.
#[test]
fn a_checkpoint_slot_with_two_places_is_settled_by_its_writer_from_the_newer() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    open_on(&place, "worker-0");
    let mut model = Model::new(8 * MIB);
    let (had, second) = {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        written_through_checkpoints(&engine, &mut model, &disk, 2, 10);
        let places = engine
            .checkpoint_slot_twice(&volume, virtax_storage::engine::Twice::Newer)
            .expect("a second place");
        written_through_checkpoints(&engine, &mut model, &disk, 1, 40);
        settle(&engine);
        let _ = engine.stop();
        places
    };
    let told = place.record.told().len();
    let follower = place.worker("worker-1");
    let refused = follower
        .follow(&volume, None)
        .expect_err("a follower refuses a slot of two places");
    assert!(
        refused
            .to_string()
            .contains("two segments are its Checkpoint segment"),
        "{refused}"
    );
    assert_eq!(
        given_back_since(&place, told),
        Vec::new(),
        "a follower gives nothing back"
    );
    let _ = follower.stop();
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("its writer opens it");
    model.check(&disk);
    let given = given_back_since(&place, told);
    assert!(
        given.contains(&had),
        "the older checkpoint's place is given back: {given:?}"
    );
    assert!(
        !given.contains(&second),
        "the newer checkpoint's place is kept: {given:?}"
    );
    settle(&engine);
    let _ = engine.stop();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-2"));
    let third = place.worker("worker-2");
    model.check(
        &third
            .warm(&volume)
            .expect("opened elsewhere, one place a segment"),
    );
    let _ = third.stop();
}

/// The second place holds only its header, no checkpoint (a take-over that
/// stopped before it wrote there): a header alone is no checkpoint, so the
/// writer takes the place that reads whole, reads the disk as written, and
/// gives the header-only place back.
#[test]
fn a_checkpoint_slot_whose_second_place_holds_only_a_header_keeps_the_one_that_reads_whole() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    open_on(&place, "worker-0");
    let mut model = Model::new(8 * MIB);
    let (had, second) = {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        written_through_checkpoints(&engine, &mut model, &disk, 2, 10);
        let places = engine
            .checkpoint_slot_twice(&volume, virtax_storage::engine::Twice::HeaderOnly)
            .expect("a second place");
        settle(&engine);
        let _ = engine.stop();
        places
    };
    let told = place.record.told().len();
    let engine = place.worker("worker-0");
    model.check(&engine.warm(&volume).expect("its writer opens it"));
    let given = given_back_since(&place, told);
    assert!(
        given.contains(&second),
        "the place with a header alone is given back: {given:?}"
    );
    assert!(
        !given.contains(&had),
        "the one that reads whole is kept: {given:?}"
    );
    let _ = engine.stop();
}

/// The same checkpoint whole in both places: nothing shows which the layer
/// wrote last, so even its writer refuses the layer, naming both places,
/// and gives nothing back.
#[test]
fn a_checkpoint_slot_read_whole_twice_with_one_sequence_is_refused_naming_both() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    open_on(&place, "worker-0");
    let mut model = Model::new(8 * MIB);
    {
        let engine = place.worker("worker-0");
        // Only this test's own second place is in play: a copy of the newest
        // checkpoint into the other slot, landing as it settles, would bring
        // a newer one into this slot after it, which then reads whole with
        // the higher sequence and is rightly taken.
        engine.hold_copies(true);
        let disk = engine.warm(&volume).expect("warm");
        written_through_checkpoints(&engine, &mut model, &disk, 2, 10);
        engine
            .checkpoint_slot_twice(&volume, virtax_storage::engine::Twice::SameStream)
            .expect("a second place");
        settle(&engine);
        let _ = engine.stop();
    }
    let told = place.record.told().len();
    let engine = place.worker("worker-0");
    let Err(refused) = engine.warm(&volume) else {
        panic!("a slot read whole twice with one sequence is refused");
    };
    assert!(
        refused.to_string().contains("the same sequence"),
        "{refused}"
    );
    assert_eq!(
        given_back_since(&place, told),
        Vec::new(),
        "nothing given back"
    );
    let _ = engine.stop();
}

/// Volume `v`'s live layer v-0 written on worker-0 in distinct MiBs (every
/// segment stays reached), settled with a checkpoint, worker-0 stopped and
/// its local copy removed: the model, and segment 0's place with what the
/// record had at it.
fn written_then_left(place: &Place) -> (Model, (PoolName, u64), Use) {
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    for at in 0..12u64 {
        model.write(&disk, at * MIB, &pattern(at + 1, MIB as usize));
    }
    disk.flush().expect("a flush");
    settle(&engine);
    let deadline = Instant::now() + Duration::from_secs(30);
    while engine
        .log_stats(&LayerName::from("v-0"))
        .is_none_or(|stats| stats.checkpoint == 0)
    {
        assert!(Instant::now() < deadline, "a checkpoint is written");
        thread::sleep(Duration::from_millis(20));
    }
    let (_, on, at) = engine
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .find(|(ordinal, _, _)| *ordinal == 0)
        .expect("segment 0 of the log has a place");
    drop(disk);
    let _ = engine.stop();
    std::fs::remove_dir_all(place.dir.path().join("worker-0").join("layers"))
        .expect("the local copy removed");
    let usage = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .find(|segment| segment.on == on && segment.at == at)
        .map(|segment| segment.usage.clone())
        .expect("the place in the record");
    (model, (on, at), usage)
}

/// Sets what the record has at `place`.
fn record_at(place: &Place, at: &(PoolName, u64), usage: Use) {
    let mut state = place.record.state.lock().expect("record");
    for segment in &mut state.segments {
        if segment.on == at.0 && segment.at == at.1 {
            segment.usage = usage.clone();
        }
    }
}

/// A live layer whose newest checkpoint's map reaches a segment of its log
/// that no place the cluster names for it holds, however often it is asked
/// (a place given back from under it, as a take-over before #1731 could):
/// its open is refused after asking again for a while, naming the segment,
/// and does not leave a guest's read to find it gone.
#[test]
fn a_live_layer_whose_map_reaches_a_segment_with_no_place_is_refused_at_its_open() {
    let place = Place::small();
    let (_, lost, _) = written_then_left(&place);
    record_at(&place, &lost, Use::Free);
    let engine = place.worker("worker-0");
    engine.asking_again_at_most(Duration::from_secs(2));
    let asked = place.record.state.lock().expect("record").volume_asks;
    match engine.warm(&VolumeName::from("v")) {
        Err(EngineError::Unplaced { layer, segments }) => {
            assert_eq!(layer, LayerName::from("v-0"));
            assert_eq!(segments, vec![0], "the segment is named");
        }
        Ok(disk) => {
            let mut whole = vec![0; MIB as usize];
            panic!(
                "the layer was opened, and a read finds what is gone only then: {:?}",
                disk.read(0, &mut whole)
            );
        }
        Err(other) => panic!("refused, but not for what it lacks: {other}"),
    }
    assert!(
        place.record.state.lock().expect("record").volume_asks > asked + 1,
        "the volume is asked again before the layer is refused"
    );
}

/// The same refusal over a disk slow to keep what is fetched, so that what
/// the open fetched is still landing when it is refused, and this worker holding a
/// copy of the layer that does not fit (no record): the open is refused for
/// what it lacks, the copy is back where it was, and nothing the open
/// fetched is left beside it.
fn an_open_refused_for_a_segment_with_no_place_leaves_the_disk_as_it_was(place: &Place) {
    let (_, lost, _) = written_then_left(place);
    record_at(place, &lost, Use::Free);
    let layers = place.dir.path().join("worker-0").join("layers");
    let copy = layers.join("v-0");
    std::fs::create_dir_all(&copy).expect("a copy made");
    std::fs::write(copy.join("mine"), b"this worker's").expect("the copy's file");
    virtax_storage::engine::keeps_slowly(&layers, Some(Duration::from_millis(300)));
    let engine = place.worker("worker-0");
    engine.asking_again_at_most(Duration::from_secs(1));
    let warmed = engine.warm(&VolumeName::from("v"));
    thread::sleep(Duration::from_millis(600));
    virtax_storage::engine::keeps_slowly(&layers, None);
    match warmed {
        Err(EngineError::Unplaced { layer, segments }) => {
            assert_eq!(layer, LayerName::from("v-0"));
            assert_eq!(segments, vec![0], "the segment is named");
        }
        Ok(_) => panic!("the layer was opened"),
        Err(other) => panic!("refused, but not for what it lacks: {other}"),
    }
    let mut left: Vec<String> = std::fs::read_dir(&copy)
        .expect("the copy is back")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    left.sort();
    assert_eq!(
        left,
        vec!["mine".to_owned()],
        "the copy as it was, and nothing fetched beside it"
    );
    assert!(
        !layers.join("%held").join("v-0").exists(),
        "the copy is not left aside"
    );
    let _ = engine.stop();
}

/// The same refused open whose removal of what it made fails, as one that
/// something writes into while it is removed fails: the open is refused for
/// what it lacks all the same, this worker's copy is back where it was, and
/// the next open is refused for the same, never for a copy left aside.
#[test]
fn an_open_refused_whose_removal_fails_puts_the_copy_back() {
    let place = Place::small();
    let (_, lost, _) = written_then_left(&place);
    record_at(&place, &lost, Use::Free);
    let layers = place.dir.path().join("worker-0").join("layers");
    let copy = layers.join("v-0");
    std::fs::create_dir_all(&copy).expect("a copy made");
    std::fs::write(copy.join("mine"), b"this worker's").expect("the copy's file");
    virtax_storage::engine::removals_fail_under(&layers, true);
    let engine = place.worker("worker-0");
    engine.asking_again_at_most(Duration::from_secs(1));
    for open in ["the first open", "the next open"] {
        match engine.warm(&VolumeName::from("v")) {
            Err(EngineError::Unplaced { layer, segments }) => {
                assert_eq!(layer, LayerName::from("v-0"));
                assert_eq!(segments, vec![0], "the segment is named ({open})");
            }
            Ok(_) => panic!("the layer was opened ({open})"),
            Err(other) => panic!("refused, but not for what it lacks ({open}): {other}"),
        }
        assert_eq!(
            held_in(&copy),
            vec![("mine".to_owned(), 13)],
            "the copy as it was ({open})"
        );
        assert!(
            !layers.join("%held").join("v-0").exists(),
            "the copy is not left aside ({open})"
        );
    }
    virtax_storage::engine::removals_fail_under(&layers, false);
    let _ = engine.stop();
}

/// The same refused open over a disk slow to keep what is fetched, its
/// removal of what it made failing too: nothing the open fetched lands in
/// this worker's copy once it is put back.
#[test]
fn an_open_refused_whose_removal_fails_keeps_nothing_in_the_copy_put_back() {
    let place = Place::small();
    let (_, lost, _) = written_then_left(&place);
    record_at(&place, &lost, Use::Free);
    let layers = place.dir.path().join("worker-0").join("layers");
    let copy = layers.join("v-0");
    std::fs::create_dir_all(&copy).expect("a copy made");
    std::fs::write(copy.join("mine"), b"this worker's").expect("the copy's file");
    virtax_storage::engine::keeps_slowly(&layers, Some(Duration::from_millis(300)));
    virtax_storage::engine::removals_fail_under(&layers, true);
    let engine = place.worker("worker-0");
    engine.asking_again_at_most(Duration::from_secs(1));
    let warmed = engine.warm(&VolumeName::from("v"));
    thread::sleep(Duration::from_millis(900));
    virtax_storage::engine::keeps_slowly(&layers, None);
    virtax_storage::engine::removals_fail_under(&layers, false);
    match warmed {
        Err(EngineError::Unplaced { layer, .. }) => assert_eq!(layer, LayerName::from("v-0")),
        Ok(_) => panic!("the layer was opened"),
        Err(other) => panic!("refused, but not for what it lacks: {other}"),
    }
    assert_eq!(
        held_in(&copy),
        vec![("mine".to_owned(), 13)],
        "the copy as it was, nothing the open fetched kept in it"
    );
    let _ = engine.stop();
}

/// What a layer's dir on this worker holds: each file's name and length.
fn held_in(dir: &std::path::Path) -> Vec<(String, u64)> {
    let mut held: Vec<(String, u64)> = std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| {
                    let len = entry.metadata().map_or(0, |metadata| metadata.len());
                    (entry.file_name().to_string_lossy().into_owned(), len)
                })
                .collect()
        })
        .unwrap_or_default();
    held.sort();
    held
}

/// A stop answers that its threads ended only once nothing of the engine
/// still writes: chunks fetched from the pool and still to be kept when it
/// is told are kept or let go first, and nothing is written in a layer's dir
/// after the stop has answered.
#[test]
fn nothing_of_an_engine_writes_after_its_stop_answers() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let writer = place.worker("worker-0");
    let disk = writer.warm(&volume).expect("warm");
    let mut model = Model::new(64 * MIB);
    scribble(&mut model, &disk, 81, 40);
    disk.flush().expect("a flush");
    drop(disk);
    writer
        .freeze(&volume, LayerName::from("v-1"))
        .expect("a freeze");
    place
        .record
        .put("v", 64 * MIB, &["v-0"], Some("v-1"), Some("worker-0"));
    let since = Instant::now();
    while !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))) {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "v-0 is told whole"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let _ = writer.stop();
    drop(writer);
    // Read on another worker, from the pool: its keeper holds each batch a
    // while before it writes and records it.
    place
        .record
        .put("here", 64 * MIB, &["v-0"], None, Some("worker-1"));
    let layers = place.dir.path().join("worker-1").join("layers");
    virtax_storage::engine::keeps_slowly(&layers, Some(Duration::from_millis(800)));
    let reader = place.worker("worker-1");
    let here = reader.warm(&VolumeName::from("here")).expect("warm");
    model.check(&here);
    drop(here);
    let ended = reader.stop();
    let at_stop = held_in(&layers.join("v-0"));
    thread::sleep(Duration::from_millis(1500));
    virtax_storage::engine::keeps_slowly(&layers, None);
    let after = held_in(&layers.join("v-0"));
    drop(reader);
    assert!(ended, "the stop says every thread ended");
    assert_eq!(
        after, at_stop,
        "nothing is written in the layer's dir after the stop answered"
    );
}

#[test]
fn an_open_refused_for_a_segment_with_no_place_leaves_the_disk_as_it_was_over_a_file_pool() {
    an_open_refused_for_a_segment_with_no_place_leaves_the_disk_as_it_was(&Place::small());
}

#[test]
fn an_open_refused_for_a_segment_with_no_place_leaves_the_disk_as_it_was_over_a_bucket() {
    let (place, _) = Place::small_on_memory(false);
    an_open_refused_for_a_segment_with_no_place_leaves_the_disk_as_it_was(&place);
}

/// The same layer when the place is only missing from the worker's first
/// answer, as a view behind leaves it out: the open is tried again, the
/// volume asked again, and the second answer names it: the layer opens and
/// reads as written.
#[test]
fn a_live_layer_whose_segment_has_no_place_in_the_first_answer_opens_once_a_later_one_names_it() {
    let place = Place::small();
    let (model, lost, usage) = written_then_left(&place);
    record_at(&place, &lost, Use::Free);
    let engine = place.worker("worker-0");
    engine.asking_again_at_most(Duration::from_secs(20));
    let asked = place.record.state.lock().expect("record").volume_asks;
    let giving = {
        let state = Arc::clone(&place.record.state);
        let lost = lost.clone();
        thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            while state.lock().expect("record").volume_asks == asked {
                assert!(Instant::now() < deadline, "the volume is asked");
                thread::sleep(Duration::from_millis(5));
            }
            let mut state = state.lock().expect("record");
            for segment in &mut state.segments {
                if segment.on == lost.0 && segment.at == lost.1 {
                    segment.usage = usage.clone();
                }
            }
        })
    };
    let disk = engine
        .warm(&VolumeName::from("v"))
        .expect("opened once the place is named");
    giving.join().expect("the place given in a later answer");
    assert!(
        place.record.state.lock().expect("record").volume_asks > asked + 1,
        "asked again"
    );
    model.check(&disk);
}

/// v-0 written on worker-0 in distinct MiBs (every segment stays reached),
/// frozen whole in the pool into v-1, the volume dropped there: the model,
/// and segment 0's place with what the record has there.
fn frozen_then_left(place: &Place) -> (Model, (PoolName, u64), Use) {
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    for at in 0..12u64 {
        model.write(&disk, at * MIB, &pattern(at + 1, MIB as usize));
    }
    disk.flush().expect("a flush");
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place
        .record
        .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
    settle(&engine);
    assert!(place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))));
    let (_, on, at) = engine
        .log_places(&LayerName::from("v-0"))
        .into_iter()
        .find(|(ordinal, _, _)| *ordinal == 0)
        .expect("segment 0 of the log has a place");
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let _ = engine.stop();
    let usage = place
        .record
        .state
        .lock()
        .expect("record")
        .segments
        .iter()
        .find(|segment| segment.on == on && segment.at == at)
        .map(|segment| segment.usage.clone())
        .expect("the place in the record");
    (model, (on, at), usage)
}

/// A whole frozen layer whose map reaches a segment of its log that no place
/// the cluster names for it holds, however often it is asked: the chain is
/// asked again until the bound, then opens with the layer warned, and a read
/// of what that segment holds fails at once. It never answers zeros for it.
#[test]
fn a_frozen_layer_whose_map_reaches_a_segment_with_no_place_fails_a_read_of_it_and_never_answers_zeros()
 {
    let place = Place::small();
    let (model, lost, _) = frozen_then_left(&place);
    record_at(&place, &lost, Use::Free);
    place
        .record
        .put("v", 32 * MIB, &["v-0"], Some("v-2"), Some("worker-1"));
    let other = place.worker("worker-1");
    other.asking_again_at_most(Duration::from_millis(500));
    let asked = place.record.state.lock().expect("record").volume_asks;
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("the frozen layer opens, warned, at the bound");
    assert!(
        place.record.state.lock().expect("record").volume_asks > asked + 1,
        "asked again before it opens warned"
    );
    let mut read = vec![0; MIB as usize];
    let reading = Instant::now();
    assert!(
        disk.read(0, &mut read).is_err(),
        "a read of what the segment with no place holds fails, and answers no zeros"
    );
    assert!(
        reading.elapsed() < Duration::from_secs(1),
        "and at once: {:?}",
        reading.elapsed()
    );
    let mut further = vec![0; MIB as usize];
    disk.read(8 * MIB, &mut further)
        .expect("a read of what other segments hold");
    assert!(further[..] == model.bytes[(8 * MIB) as usize..(9 * MIB) as usize]);
}

/// The same frozen layer when its place is only missing from the worker's
/// first answer, as a view behind leaves it out: the chain's open is tried
/// again, and opens once a later answer names it, the layer whole: what it
/// holds reads as written.
#[test]
fn a_frozen_layer_whose_place_a_later_answer_names_opens_whole_and_reads_as_written() {
    let place = Place::small();
    let (model, lost, usage) = frozen_then_left(&place);
    record_at(&place, &lost, Use::Free);
    place
        .record
        .put("v", 32 * MIB, &["v-0"], Some("v-2"), Some("worker-1"));
    let other = place.worker("worker-1");
    other.asking_again_at_most(Duration::from_secs(20));
    let asked = place.record.state.lock().expect("record").volume_asks;
    let giving = {
        let state = Arc::clone(&place.record.state);
        let lost = lost.clone();
        thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            while state.lock().expect("record").volume_asks == asked {
                assert!(Instant::now() < deadline, "the volume is asked");
                thread::sleep(Duration::from_millis(5));
            }
            let mut state = state.lock().expect("record");
            for segment in &mut state.segments {
                if segment.on == lost.0 && segment.at == lost.1 {
                    segment.usage = usage.clone();
                }
            }
        })
    };
    let disk = other
        .warm(&VolumeName::from("v"))
        .expect("opened once the place is named");
    giving.join().expect("the place given in a later answer");
    assert!(
        place.record.state.lock().expect("record").volume_asks > asked + 1,
        "asked again"
    );
    model.check(&disk);
}

/// The same frozen layer on a pool so slow that one try of the open takes
/// longer than the whole bound: the try that began before the bound and ended
/// after it is not the last, so the chain is tried once more, as the last,
/// and opens with the layer warned rather than refused.
#[test]
fn a_frozen_layer_lacking_a_place_opens_warned_when_one_try_outlasts_the_bound() {
    let place = Place::small();
    let (model, lost, _) = frozen_then_left(&place);
    record_at(&place, &lost, Use::Free);
    place
        .record
        .put("v", 32 * MIB, &["v-0"], Some("v-2"), Some("worker-1"));
    let other = place.worker("worker-1");
    other.asking_again_at_most(Duration::from_millis(20));
    place.set_delay(Duration::from_millis(100));
    let opened = other.warm(&VolumeName::from("v"));
    place.set_delay(Duration::ZERO);
    let disk = opened.expect("the frozen layer opens, warned, on the last try");
    let mut read = vec![0; MIB as usize];
    assert!(
        disk.read(0, &mut read).is_err(),
        "a read of what the segment with no place holds fails"
    );
    disk.read(8 * MIB, &mut read)
        .expect("a read of what other segments hold");
    assert!(read[..] == model.bytes[(8 * MIB) as usize..(9 * MIB) as usize]);
}

/// A frozen layer opened warned, then named by a second chain whose answer
/// gives it back its place and also seals for it a place that holds another
/// layer, which its map does not reach: the layer learns its place, passing
/// the other over as its first open does, and both volumes read as written.
#[test]
fn a_frozen_layer_learns_its_place_past_a_place_sealed_for_it_that_holds_another_layer() {
    let place = Place::small();
    let (model, lost, usage) = frozen_then_left(&place);
    let size = 32 * MIB;
    place
        .record
        .put("w", size, &[], Some("w-0"), Some("worker-0"));
    let engine = place.worker("worker-0");
    let disk = engine.warm(&VolumeName::from("w")).expect("warm");
    disk.write(0, &pattern(99, MIB as usize)).expect("a write");
    disk.flush().expect("a flush");
    drop(disk);
    engine
        .freeze(&VolumeName::from("w"), LayerName::from("w-1"))
        .expect("freeze");
    settle(&engine);
    let _ = engine.stop();
    let (theirs, free) = {
        let state = place.record.state.lock().expect("record");
        let theirs = state
            .segments
            .iter()
            .find(|segment| {
                matches!(&segment.usage, Use::Sealed { layer } if *layer == AnyLayer::Disk(LayerName::from("w-0")))
            })
            .map(|segment| segment.at)
            .expect("a sealed segment of w-0");
        let free = state
            .segments
            .iter()
            .rev()
            .find(|segment| segment.usage == Use::Free && segment.on == lost.0)
            .map(|segment| (segment.on.clone(), segment.at))
            .expect("a free place");
        (theirs, free)
    };
    record_at(&place, &lost, Use::Free);
    place
        .record
        .put("v", size, &["v-0"], Some("v-2"), Some("worker-1"));
    let other = place.worker("worker-1");
    other.asking_again_at_most(Duration::from_millis(500));
    let first = other
        .warm(&VolumeName::from("v"))
        .expect("opened warned at the bound");
    let mut header = vec![0; 4096];
    place.pool_read(theirs, &mut header);
    place.pool_write(free.1, &header);
    record_at(
        &place,
        &free,
        Use::Sealed {
            layer: AnyLayer::Disk(LayerName::from("v-0")),
        },
    );
    record_at(&place, &lost, usage);
    place
        .record
        .put("x", size, &["v-0"], Some("x-1"), Some("worker-1"));
    let second = other
        .warm(&VolumeName::from("x"))
        .expect("the second chain opens, the other layer's place passed over");
    model.check(&second);
    model.check(&first);
}

/// A frozen layer opened warned by one volume's chain, its place named only
/// later: a second volume's chain that names the layer, opened once the
/// place is named, learns it on the layer's one store, and both volumes read
/// what it holds as written.
#[test]
fn a_frozen_layer_opened_warned_learns_its_place_when_a_second_chain_names_it() {
    let place = Place::small();
    let (model, lost, usage) = frozen_then_left(&place);
    record_at(&place, &lost, Use::Free);
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &["v-0"], Some("v-2"), Some("worker-1"));
    let other = place.worker("worker-1");
    other.asking_again_at_most(Duration::from_millis(500));
    let first = other
        .warm(&VolumeName::from("v"))
        .expect("opened warned at the bound");
    let mut read = vec![0; MIB as usize];
    assert!(first.read(0, &mut read).is_err(), "warned: the read fails");
    record_at(&place, &lost, usage);
    place
        .record
        .put("w", size, &["v-0"], Some("w-1"), Some("worker-1"));
    let second = other
        .warm(&VolumeName::from("w"))
        .expect("the second chain opens");
    model.check(&second);
    model.check(&first);
}

/// What a busy disk asks of a bucket that appends, object by object: its
/// puts whole on there being none, its puts whole over a writing there, its
/// appends and deletes, and the most of them one name takes in ten seconds.
/// A disk written as a guest writes, in rounds each flushed, at
/// `VIRTAX_TEST_BUSY_MIBS` a second (5 by default), is frozen once and moved
/// once to another worker. With `VIRTAX_TEST_BUSY_SHORT` set, the pool is
/// short: the record keeps 8 segments and another layer holds all but that
/// many and `VIRTAX_TEST_BUSY_LEAVE` more (24 by default), and gives one
/// back every `VIRTAX_TEST_BUSY_ROOM_EVERY_MS` if set; `VIRTAX_TEST_BUSY_POOL_MIB` is the pool's size (4096 by
/// default). With `VIRTAX_TEST_BUSY_BUDGET` set, the store takes at
/// most 10 whole writes and deletes of one name in 10 s, as a zonal bucket
/// of Google Cloud Storage takes mutations, and answers the rest Throttled.
/// It prints what the store was asked, what the guest's rounds took, and the
/// layer's checkpoints and loans; it holds the counts to nothing.
#[test]
#[ignore = "a measure: run by hand, VIRTAX_TEST_BUSY_SECONDS long (20 by default)"]
fn what_a_busy_disk_asks_of_each_object() {
    let number = |name: &str, default: u64| -> u64 {
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let seconds = number("VIRTAX_TEST_BUSY_SECONDS", 20);
    let rate = number("VIRTAX_TEST_BUSY_MIBS", 5).max(1) * MIB;
    let short = std::env::var_os("VIRTAX_TEST_BUSY_SHORT").is_some();
    let budget = std::env::var_os("VIRTAX_TEST_BUSY_BUDGET").is_some();
    let frozen = !short || std::env::var_os("VIRTAX_TEST_BUSY_FREEZE").is_some();
    let pool_size = number("VIRTAX_TEST_BUSY_POOL_MIB", 4096) * MIB;
    let (segment, chunk) = (64 * MIB, 16 * MIB);
    let size = if short { 512 * MIB } else { 1024 * MIB };
    let place = Place::new(pool_size, segment, chunk);
    if short {
        let mut state = place.record.state.lock().expect("record");
        state.kept = 8;
        let leave = state.kept + number("VIRTAX_TEST_BUSY_LEAVE", 24) as usize;
        let mut free = state.free();
        for held in &mut state.segments {
            if free <= leave {
                break;
            }
            if held.usage == Use::Free {
                held.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: AnyLayer::Disk(LayerName::from("other-0")),
                };
                free -= 1;
            }
        }
    }
    // With VIRTAX_TEST_BUSY_ROOM_EVERY_MS, the other layer gives back one
    // of its segments that often: room that comes from outside, slowly.
    let room_every = number("VIRTAX_TEST_BUSY_ROOM_EVERY_MS", 0);
    if short && room_every > 0 {
        let record = place.record.clone();
        thread::spawn(move || {
            loop {
                thread::sleep(Duration::from_millis(room_every));
                let other = AnyLayer::Disk(LayerName::from("other-0"));
                let mut state = record.state.lock().expect("record");
                match state
                    .segments
                    .iter_mut()
                    .find(|segment| segment.layer() == Some(&other))
                {
                    Some(segment) => segment.usage = Use::Free,
                    None => return,
                }
            }
        });
    }
    let objects = Arc::new(virtax_storage::bucket::MemoryObjects::appending());
    // With VIRTAX_TEST_BUSY_FLOOR_MS, the store asks a name's writings be
    // that far apart, as a zonal bucket would: the engine's checkpoints are.
    let floor = number("VIRTAX_TEST_BUSY_FLOOR_MS", 0);
    if floor > 0 {
        objects.set_rewrites_apart(Some(Duration::from_millis(floor)));
    }
    let tally = Arc::new(tally::Tally::new(Arc::new(objects)));
    if budget {
        tally.hold_to(10, Duration::from_secs(10));
    }
    let pool = || -> Arc<dyn PoolIo> {
        let mut settings = virtax_storage::bucket::Settings::new("test/pool-a", pool_size, segment);
        settings.piece = virtax_storage::bucket::PIECE;
        Arc::new(virtax_storage::bucket::BucketPool::new(
            Arc::clone(&tally) as Arc<dyn virtax_storage::bucket::Objects>,
            settings,
        ))
    };
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut written: HashMap<u64, u64> = HashMap::new();
    let mut seed = 7u64;
    let mut rounds: Vec<Duration> = Vec::new();
    let sequential = if rate > 16 * MIB { MIB } else { 64 << 10 };
    let started = Instant::now();
    let mut bytes = 0u64;
    let mut busy = |disk: &Disk, until: Instant, written: &mut HashMap<u64, u64>| {
        let mut along = 0u64;
        while Instant::now() < until {
            let round = Instant::now();
            for _ in 0..8 {
                seed = next(seed);
                let at = (seed >> 16) % (size / 4096) * 4096;
                disk.write(at, &counted(seed, 4096)).expect("a write");
                written.insert(at, seed);
            }
            let at = along % size;
            seed = next(seed);
            for block in 0..sequential / 4096 {
                written.remove(&(at + block * 4096));
            }
            disk.write(at, &counted(seed, sequential as usize))
                .expect("a write");
            along += sequential;
            disk.flush().expect("a flush");
            rounds.push(round.elapsed());
            bytes += 8 * 4096 + sequential;
            let due = Duration::from_secs_f64(bytes as f64 / rate as f64);
            if let Some(ahead) = due.checked_sub(started.elapsed()) {
                thread::sleep(ahead);
            }
        }
    };
    // The layer as it goes, a second apart: where its checkpoint is, what
    // it owes and borrowed, whether a guest's write waits for room.
    let watched = Arc::new(Mutex::new(Vec::<(
        Duration,
        String,
        virtax_storage::engine::LogStats,
    )>::new()));
    let watching = Arc::new(AtomicBool::new(true));
    let watch = |engine: &Arc<Engine>, layer: &'static str| {
        let (engine, watched, watching) = (
            Arc::clone(engine),
            Arc::clone(&watched),
            Arc::clone(&watching),
        );
        thread::spawn(move || {
            while watching.load(Ordering::SeqCst) {
                if let Some(now) = engine.log_stats(&LayerName::from(layer)) {
                    watched.lock().expect("the watch").push((
                        started.elapsed(),
                        layer.to_owned(),
                        now,
                    ));
                }
                thread::sleep(Duration::from_millis(100));
            }
        })
    };
    let half = Duration::from_secs(seconds) / 2;
    // A run that stops (a guest's write waiting for room that never comes)
    // says what it saw and ends, rather than hang.
    let finished = Arc::new(AtomicBool::new(false));
    {
        let (finished, watched, tally) = (
            Arc::clone(&finished),
            Arc::clone(&watched),
            Arc::clone(&tally),
        );
        thread::spawn(move || {
            let until = started + 2 * half + Duration::from_secs(180);
            while Instant::now() < until {
                if finished.load(Ordering::SeqCst) {
                    return;
                }
                thread::sleep(Duration::from_millis(500));
            }
            println!("STALLED: the run did not end within 180 s of its time");
            if let Some((at, layer, now)) = watched.lock().expect("the watch").last() {
                println!(
                    "at {at:?}, {layer}: pool short {}, owed {}, borrowed {}, waiting since {}, starved {}, room wanted {}",
                    now.pool_short,
                    now.owed,
                    now.borrowed,
                    now.waiting_since,
                    now.starved,
                    now.room_wanted
                );
            }
            tally.print();
            std::process::exit(3);
        });
    }
    {
        let first = place.worker_on("worker-0", pool());
        let disk = first.warm(&VolumeName::from("v")).expect("warm");
        watching.store(true, Ordering::SeqCst);
        let watcher = watch(&first, "v-0");
        busy(&disk, started + half / 2, &mut written);
        // At a short pool a frozen layer would hold places the guest then
        // lacks: there it is frozen only when asked.
        if frozen {
            first
                .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
                .expect("freeze");
            watching.store(false, Ordering::SeqCst);
            watcher.join().expect("the watch");
            watching.store(true, Ordering::SeqCst);
            let watcher = watch(&first, "v-1");
            busy(&disk, started + half, &mut written);
            disk.flush().expect("a flush");
            settle(&first);
            watching.store(false, Ordering::SeqCst);
            watcher.join().expect("the watch");
        } else {
            busy(&disk, started + half, &mut written);
            disk.flush().expect("a flush");
            settle(&first);
            watching.store(false, Ordering::SeqCst);
            watcher.join().expect("the watch");
        }
        let _ = first.stop();
    }
    let moved = started.elapsed();
    let live = if frozen { "v-1" } else { "v-0" };
    let below: &[&str] = if frozen { &["v-0"] } else { &[] };
    place
        .record
        .put("v", size, below, Some(live), Some("worker-1"));
    let second = place.worker_on("worker-1", pool());
    let disk = second
        .warm(&VolumeName::from("v"))
        .expect("warm on another worker");
    watching.store(true, Ordering::SeqCst);
    let watcher = watch(&second, live);
    busy(&disk, started + 2 * half, &mut written);
    disk.flush().expect("a flush");
    settle(&second);
    watching.store(false, Ordering::SeqCst);
    watcher.join().expect("the watch");
    finished.store(true, Ordering::SeqCst);
    let mut checked = 0;
    for (at, seed) in written.iter().take(500) {
        let mut read = vec![0; 4096];
        disk.read(*at, &mut read).expect("a read");
        assert!(read == counted(*seed, 4096), "the block at {at} reads back");
        checked += 1;
    }
    println!(
        "a busy disk of {} MiB for {seconds} s at {} MiB/s asked, {} pool, store {}: frozen {frozen} at {:?}, moved at {moved:?}; {} MiB written in {:?} ({:.1} MiB/s); {checked} blocks read back",
        size / MIB,
        rate / MIB,
        if short { "a short" } else { "a roomy" },
        match (budget, floor) {
            (true, 0) => String::from("holding one name to 10 whole writes or deletes in 10 s"),
            (true, floor) => format!(
                "holding one name to 10 whole writes or deletes in 10 s, checkpoints {floor} ms apart"
            ),
            (false, 0) => String::from("unlimited"),
            (false, floor) => format!("unlimited, checkpoints {floor} ms apart"),
        },
        half / 2,
        bytes / MIB,
        started.elapsed(),
        bytes as f64 / MIB as f64 / started.elapsed().as_secs_f64(),
    );
    rounds.sort();
    let at = |share: f64| rounds[((rounds.len() as f64 * share) as usize).min(rounds.len() - 1)];
    println!(
        "the guest's rounds (writes and a flush): {}; median {:?}, p99 {:?}, slowest {:?}",
        rounds.len(),
        at(0.5),
        at(0.99),
        rounds.last().copied().unwrap_or_default()
    );
    let watched = watched.lock().expect("the watch");
    for layer in ["v-0", "v-1"] {
        let seen: Vec<&(Duration, String, virtax_storage::engine::LogStats)> = watched
            .iter()
            .filter(|(_, name, _)| name == layer)
            .collect();
        let moves = seen
            .windows(2)
            .filter(|pair| pair[0].2.checkpoint != pair[1].2.checkpoint)
            .count();
        let waiting = seen
            .iter()
            .filter(|(_, _, now)| now.waiting_since != 0)
            .count();
        let short_seen = seen.iter().filter(|(_, _, now)| now.pool_short).count();
        let owed_most = seen.iter().map(|(_, _, now)| now.owed).max().unwrap_or(0);
        if let Some((_, _, last)) = seen.last() {
            println!(
                "{layer}: {} looks 100 ms apart; its checkpoint moved at {moves} of them; the pool short at {short_seen}, a guest's write waiting for room at {waiting}; owed at most {owed_most}, borrowed {} ({} for checkpoints), short spells {}, escapes {}; the push spent {:?} pushing, {:?} on checkpoints, {:?} giving back, {:?} cleaning",
                seen.len(),
                last.borrowed,
                last.borrowed_for_checkpoints,
                last.short_spells,
                last.escapes,
                last.spent[0],
                last.spent[1],
                last.spent[2],
                last.spent[3],
            );
        }
    }
    tally.print();
}

/// Where the pool's store asks a name's writings be far apart, a layer's
/// checkpoints are begun no sooner than that after the last, and a
/// checkpoint so held back is taken once the time has passed, not dropped:
/// a layer written fast, then left, ends checkpointed within a segment of
/// its end.
#[test]
fn checkpoints_are_held_apart_as_the_store_asks_and_none_is_dropped() {
    const APART: Duration = Duration::from_millis(500);
    let place = Place::small();
    let objects = Arc::new(virtax_storage::bucket::MemoryObjects::appending());
    objects.set_rewrites_apart(Some(APART));
    let tally = Arc::new(tally::Tally::new(Arc::new(objects)));
    let mut settings =
        virtax_storage::bucket::Settings::new("test/pool-a", 512 * MIB, place.segment);
    settings.piece = place.segment / 4;
    let pool: Arc<dyn PoolIo> = Arc::new(virtax_storage::bucket::BucketPool::new(
        Arc::clone(&tally) as Arc<dyn virtax_storage::bucket::Objects>,
        settings,
    ));
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker_on("worker-0", pool);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(size);
    for round in 0..8 {
        model.write(&disk, 0, &pattern(round + 1, (6 * MIB) as usize));
        disk.flush().expect("a flush");
    }
    for (key, at) in tally.slot_writes() {
        // A slot piece's first writing is its header at the grant, its next
        // the checkpoint's own: the ones after are a checkpoint each.
        for pair in at.windows(2).skip(1) {
            assert!(
                pair[1] - pair[0] >= APART - Duration::from_millis(50),
                "{key} written again {:?} after its last",
                pair[1] - pair[0]
            );
        }
    }
    let left = Instant::now();
    loop {
        let now = stats(&engine, "v-0");
        if now.end.saturating_sub(now.checkpoint) < place.segment {
            break;
        }
        assert!(
            left.elapsed() < APART * 4 + Duration::from_secs(5),
            "a checkpoint held back was never taken: {} short of the end",
            now.end - now.checkpoint
        );
        thread::sleep(Duration::from_millis(20));
    }
    model.check(&disk);
}

/// A pool whose push writes fail once told, as a worker's that crashes
/// with its push behind: a grant's header, written by itself, still lands.
struct PushesFail {
    pool: Arc<dyn PoolIo>,
    failing: Arc<AtomicBool>,
}

impl Through for PushesFail {
    fn inner(&self) -> &dyn PoolIo {
        &*self.pool
    }

    fn write_then(&self, at: u64, data: Arc<[u8]>, done: WriteDone) {
        match self.failing.load(Ordering::Acquire) {
            true => done(Err(PoolFailure(String::from("the worker crashed")))),
            false => self.pool.write_then(at, data, done),
        }
    }
}

through!(PushesFail);

/// A live layer whose worker went with its push behind, its log already in
/// a place granted past what was pushed (that place's header in the pool,
/// nothing of the log after it), opened for writing again: what lies past
/// what its push had pushed is no one's, so a bucket whose pieces all hold
/// an earlier life never takes one as this life's. The push writes there
/// as on a fresh place, no piece that grows put whole without Held, and the
/// place's header stands: the layer opens again, on another worker, as it
/// was written.
#[test]
fn a_layer_opened_again_writes_past_what_it_pushed_as_on_a_fresh_place() {
    let place = Place::small();
    let objects = Arc::new(virtax_storage::bucket::MemoryObjects::appending_held());
    let piece = place.segment / 4;
    for segment in 0..512 * MIB / place.segment {
        for at in 0..4 {
            objects.put_piece(
                &format!("test/pool-a/{segment:08x}/{at:02x}"),
                pattern(9, usize::try_from(piece).expect("fits")),
            );
        }
    }
    let tally = Arc::new(tally::Tally::new(Arc::new(objects)));
    let bucket = || -> Arc<dyn PoolIo> {
        let mut settings =
            virtax_storage::bucket::Settings::new("test/pool-a", 512 * MIB, place.segment);
        settings.piece = piece;
        settings.patience = Duration::from_secs(1);
        Arc::new(virtax_storage::bucket::BucketPool::new(
            Arc::clone(&tally) as Arc<dyn virtax_storage::bucket::Objects>,
            settings,
        ))
    };
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let mut model = Model::new(size);
    let failing = Arc::new(AtomicBool::new(false));
    {
        let engine = place.worker_on(
            "worker-0",
            Arc::new(PushesFail {
                pool: bucket(),
                failing: Arc::clone(&failing),
            }),
        );
        let disk = engine.warm(&volume).expect("warm");
        model.write(&disk, 0, &pattern(1, (3 * MIB) as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        failing.store(true, Ordering::Release);
        // Past the first segment: the next is granted, its header written.
        model.write(&disk, 3 * MIB, &pattern(2, (3 * MIB) as usize));
        let _ = engine.stop_within(Duration::from_secs(2));
    }
    {
        let engine = place.worker_on("worker-0", bucket());
        let disk = engine.warm(&volume).expect("warm again");
        model.check(&disk);
        model.write(&disk, 6 * MIB, &pattern(3, (3 * MIB) as usize));
        disk.flush().expect("a flush");
        settle(&engine);
        model.check(&disk);
        let _ = engine.stop();
    }
    let (_, rewritten) = tally.shapes_broken();
    assert!(
        rewritten.is_empty(),
        "a piece that grows put whole over a writing there: {rewritten:?}"
    );
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let other = place.worker_on("worker-1", bucket());
    model.check(&other.warm(&volume).expect("opened again as the layer's"));
}

/// A released volume taken back by the worker it came from: what lies past
/// its log's end in its places is no one's, so a bucket that let go of its
/// copies at the release does not take an earlier life left there as this
/// one's. Every piece of the bucket holds such a life (never deleted); the
/// disk is written to the middle of a segment, released, taken back, and
/// written on. No piece that grows is put whole over a writing there on the
/// tag the pool kept, and the disk reads back as written.
#[test]
fn a_volume_taken_back_writes_past_its_end_as_on_a_fresh_place() {
    let place = Place::small();
    let objects = Arc::new(virtax_storage::bucket::MemoryObjects::appending_held());
    let piece = place.segment / 4;
    for segment in 0..512 * MIB / place.segment {
        for at in 0..4 {
            objects.put_piece(
                &format!("test/pool-a/{segment:08x}/{at:02x}"),
                pattern(9, usize::try_from(piece).expect("fits")),
            );
        }
    }
    let tally = Arc::new(tally::Tally::new(Arc::new(objects)));
    let mut settings =
        virtax_storage::bucket::Settings::new("test/pool-a", 512 * MIB, place.segment);
    settings.piece = piece;
    let pool: Arc<dyn PoolIo> = Arc::new(virtax_storage::bucket::BucketPool::new(
        Arc::clone(&tally) as Arc<dyn virtax_storage::bucket::Objects>,
        settings,
    ));
    let size = 32 * MIB;
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker_on("worker-0", pool);
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(size);
    model.write(&disk, 0, &pattern(1, (512 << 10) as usize));
    disk.flush().expect("a flush");
    engine
        .release(&volume, Duration::from_secs(30))
        .expect("a release");
    engine.resume(&volume).expect("taken back");
    for round in 0..4 {
        model.write(
            &disk,
            round * 3 * MIB,
            &pattern(round + 2, (3 * MIB) as usize),
        );
        disk.flush().expect("a flush");
    }
    settle(&engine);
    model.check(&disk);
    let (_, rewritten) = tally.shapes_broken();
    assert!(
        rewritten.is_empty(),
        "a piece that grows put whole over a writing there: {rewritten:?}"
    );
    // Every place keeps its header: the layer opens again, on another
    // worker, as it was written.
    let _ = engine.stop();
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-1"));
    let mut settings =
        virtax_storage::bucket::Settings::new("test/pool-a", 512 * MIB, place.segment);
    settings.piece = piece;
    let other = place.worker_on(
        "worker-1",
        Arc::new(virtax_storage::bucket::BucketPool::new(
            Arc::clone(&tally) as Arc<dyn virtax_storage::bucket::Objects>,
            settings,
        )),
    );
    model.check(&other.warm(&volume).expect("opened again as the layer's"));
}

/// On a bucket that appends, each place's objects go in the shape the engine
/// said: a log's grow, a freeze's map is written whole, a checkpoint's slot
/// is written whole in place and never appended to; no place that grows (a
/// log's) is put whole over a writing there on the tag the pool kept. A disk
/// is written, checkpointed and frozen, and read back.
#[test]
fn each_place_s_objects_go_in_the_shape_the_engine_said() {
    let place = Place::small();
    let objects = Arc::new(virtax_storage::bucket::MemoryObjects::appending());
    let tally = Arc::new(tally::Tally::new(Arc::new(objects)));
    let mut settings =
        virtax_storage::bucket::Settings::new("test/pool-a", 512 * MIB, place.segment);
    settings.piece = place.segment / 4;
    let pool: Arc<dyn PoolIo> = Arc::new(virtax_storage::bucket::BucketPool::new(
        Arc::clone(&tally) as Arc<dyn virtax_storage::bucket::Objects>,
        settings,
    ));
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let engine = place.worker_on("worker-0", pool);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(size);
    for round in 0..6 {
        scribble(&mut model, &disk, 40 + round, 300);
        disk.flush().expect("a flush");
    }
    engine
        .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
        .expect("freeze");
    for round in 0..3 {
        scribble(&mut model, &disk, 60 + round, 300);
        disk.flush().expect("a flush");
    }
    settle(&engine);
    model.check(&disk);
    let (appended, rewritten) = tally.shapes_broken();
    assert!(
        appended.is_empty(),
        "a checkpoint slot appended to: {appended:?}"
    );
    assert!(
        rewritten.is_empty(),
        "a piece that grows put whole over a writing there: {rewritten:?}"
    );
    let shaped = tally.shaped();
    assert!(
        ["Grows", "Slot", "Whole"]
            .iter()
            .all(|shape| shaped.get(*shape).is_some_and(|count| *count > 0)),
        "a log's, a checkpoint's and a freeze's map's shapes are all put: {shaped:?}"
    );
}

/// Ends a test's forging of the pool's state when it goes.
struct Forged;

impl Drop for Forged {
    fn drop(&mut self) {
        tally::FORGING.with(|forging| forging.set(false));
    }
}

/// Every write, append and delete a pool asks of its store, by key, as the
/// store answered it.
mod tally {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use virtax_storage::bucket::{
        Condition, DeleteAnswer, ETag, Failure, HEADER, Objects, ReadAnswer, Shape, Tried,
        WriteAnswer,
    };

    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    pub enum Asked {
        /// Whole, on there being none.
        First,
        /// Whole, over a writing there, its piece's bytes those there and
        /// more (or the same): a put an append could have made.
        OverGrown,
        /// Whole, over a writing there, some of the bytes there changed, on
        /// the tag the pool kept: a piece written again below its end.
        OverChanged,
        /// Whole, over a writing there, on the tag a HEAD just gave: a life
        /// before written over, or a piece taken over.
        OverHeaded,
        /// Whole, on no condition.
        Always,
        Append,
        Delete,
    }

    thread_local! {
        /// Set while a test writes into the pool past any worker.
        pub static FORGING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// What each key took, and when.
    type Taken = BTreeMap<String, Vec<(Instant, Asked)>>;

    pub struct Tally {
        inner: Arc<dyn Objects>,
        taken: Arc<Mutex<Taken>>,
        refused: Arc<Mutex<u64>>,
        /// The length and crc32c of the piece's bytes of each object's last
        /// writing taken: enough to tell a writing that only grew.
        held: Arc<Mutex<BTreeMap<String, (usize, u32)>>>,
        /// The tag a HEAD last gave each key.
        headed: Arc<Mutex<BTreeMap<String, ETag>>>,
        /// The shape each key's last whole writing was put in.
        shapes: Arc<Mutex<BTreeMap<String, Shape>>>,
        /// When each checkpoint slot's piece was written whole, by key.
        slots: Arc<Mutex<BTreeMap<String, Vec<Instant>>>>,
        /// Keys appended to after a checkpoint slot's writing.
        appended_whole: Mutex<Vec<String>>,
        /// Keys of pieces that grow, written whole over a writing there
        /// without Held, and taken.
        grown_rewritten: Arc<Mutex<Vec<String>>>,
        /// The most whole writes and deletes of one name a window, as a
        /// zonal bucket holds a name's mutations; none, no limit.
        budget: Mutex<Option<(u32, Duration)>>,
        /// Each name's window and its mutations in it.
        windows: Mutex<BTreeMap<String, (u128, u32)>>,
        /// The whole writes and deletes answered Throttled, by key.
        throttled: Mutex<BTreeMap<String, u64>>,
        epoch: Instant,
    }

    impl Tally {
        pub fn new(inner: Arc<dyn Objects>) -> Self {
            Self {
                inner,
                taken: Arc::default(),
                refused: Arc::default(),
                held: Arc::default(),
                headed: Arc::default(),
                shapes: Arc::default(),
                slots: Arc::default(),
                appended_whole: Mutex::new(Vec::new()),
                grown_rewritten: Arc::default(),
                budget: Mutex::new(None),
                windows: Mutex::new(BTreeMap::new()),
                throttled: Mutex::new(BTreeMap::new()),
                epoch: Instant::now(),
            }
        }

        /// From now on, at most `most` whole writes and deletes of one name
        /// a `window`; the rest are answered Throttled.
        pub fn hold_to(&self, most: u32, window: Duration) {
            *self.budget.lock().expect("the tally") = Some((most, window));
        }

        /// Whether one more whole write or delete of `key` is within its
        /// window's budget: counted if it is.
        fn within(&self, key: &str) -> bool {
            let Some((most, window)) = *self.budget.lock().expect("the tally") else {
                return true;
            };
            let at = self.epoch.elapsed().as_nanos() / window.as_nanos().max(1);
            let mut windows = self.windows.lock().expect("the tally");
            let entry = windows.entry(key.to_owned()).or_insert((at, 0));
            if entry.0 != at {
                *entry = (at, 0);
            }
            if entry.1 >= most {
                *self
                    .throttled
                    .lock()
                    .expect("the tally")
                    .entry(key.to_owned())
                    .or_default() += 1;
                return false;
            }
            entry.1 += 1;
            true
        }

        fn note<T: Send + 'static>(
            &self,
            key: &str,
            asked: Asked,
            done: Box<dyn FnOnce(Result<T, Failure>) + Send>,
        ) -> Box<dyn FnOnce(Result<T, Failure>) + Send> {
            let (taken, refused, key) = (
                Arc::clone(&self.taken),
                Arc::clone(&self.refused),
                key.to_owned(),
            );
            Box::new(move |answer| {
                match &answer {
                    Ok(_) => taken
                        .lock()
                        .expect("the tally")
                        .entry(key)
                        .or_default()
                        .push((Instant::now(), asked)),
                    Err(_) => *refused.lock().expect("the tally") += 1,
                }
                done(answer);
            })
        }

        /// The most of `counted` one name took within any ten seconds.
        fn most_in_ten(times: &[(Instant, Asked)], counted: &dyn Fn(Asked) -> bool) -> usize {
            let times: Vec<Instant> = times
                .iter()
                .filter(|(_, asked)| counted(*asked))
                .map(|(at, _)| *at)
                .collect();
            let mut most = 0;
            let mut from = 0;
            for to in 0..times.len() {
                while times[to] - times[from] >= Duration::from_secs(10) {
                    from += 1;
                }
                most = most.max(to + 1 - from);
            }
            most
        }

        /// The keys appended to though a slot's, and the keys of pieces that
        /// grow written whole over a writing there on a kept tag.
        pub fn shapes_broken(&self) -> (Vec<String>, Vec<String>) {
            (
                self.appended_whole.lock().expect("the tally").clone(),
                self.grown_rewritten.lock().expect("the tally").clone(),
            )
        }

        /// How many whole writings were taken in each shape.
        /// When each checkpoint slot's piece was written whole, by key.
        pub fn slot_writes(&self) -> BTreeMap<String, Vec<Instant>> {
            self.slots.lock().expect("the tally").clone()
        }

        pub fn shaped(&self) -> BTreeMap<String, usize> {
            let mut shaped = BTreeMap::new();
            for shape in self.shapes.lock().expect("the tally").values() {
                *shaped.entry(format!("{shape:?}")).or_default() += 1;
            }
            shaped
        }

        pub fn print(&self) {
            let taken = self.taken.lock().expect("the tally");
            let mut totals: BTreeMap<Asked, u64> = BTreeMap::new();
            for asked in taken.values().flatten().map(|(_, asked)| *asked) {
                *totals.entry(asked).or_default() += 1;
            }
            println!(
                "objects {}; taken by kind {totals:?}; refused or failed {}",
                taken.len(),
                *self.refused.lock().expect("the tally")
            );
            let throttled = self.throttled.lock().expect("the tally");
            if !throttled.is_empty() {
                println!(
                    "answered Throttled for the budget: {} times, on {} names: {:?}",
                    throttled.values().sum::<u64>(),
                    throttled.len(),
                    throttled.iter().take(8).collect::<Vec<_>>()
                );
            }
            let whole = |asked: Asked| !matches!(asked, Asked::Append);
            let over = |asked: Asked| {
                matches!(
                    asked,
                    Asked::OverGrown | Asked::OverChanged | Asked::OverHeaded
                )
            };
            let any = |_: Asked| true;
            let mut by_name: Vec<(&String, usize, usize, usize, usize)> = taken
                .iter()
                .map(|(key, times)| {
                    (
                        key,
                        times.iter().filter(|(_, asked)| over(*asked)).count(),
                        Self::most_in_ten(times, &over),
                        Self::most_in_ten(times, &whole),
                        Self::most_in_ten(times, &any),
                    )
                })
                .collect();
            let worst = |pick: fn(&(&String, usize, usize, usize, usize)) -> usize| {
                by_name.iter().map(pick).max().unwrap_or(0)
            };
            let most_of = |kind: Asked| {
                taken
                    .values()
                    .map(|times| Self::most_in_ten(times, &|asked| asked == kind))
                    .max()
                    .unwrap_or(0)
            };
            println!(
                "one name's most in ten seconds: whole over a writing {} (grown {}, changed on a kept tag {}, on a HEAD's tag {}), whole or delete (a zonal store's opens) {}, any put {}",
                worst(|row| row.2),
                most_of(Asked::OverGrown),
                most_of(Asked::OverChanged),
                most_of(Asked::OverHeaded),
                worst(|row| row.3),
                worst(|row| row.4)
            );
            let names_over = by_name.iter().filter(|row| row.1 > 0).count();
            println!("names written whole over a writing at least once: {names_over}");
            by_name.sort_by_key(|row| std::cmp::Reverse((row.1, row.4)));
            for (key, over, over_ten, whole_ten, any_ten) in by_name.iter().take(12) {
                let kinds: BTreeMap<Asked, usize> =
                    taken[*key]
                        .iter()
                        .fold(BTreeMap::new(), |mut kinds, (_, asked)| {
                            *kinds.entry(*asked).or_default() += 1;
                            kinds
                        });
                println!(
                    "  {key}: over a writing {over} (most in 10 s {over_ten}), whole or delete most in 10 s {whole_ten}, any put most in 10 s {any_ten}; {kinds:?}"
                );
            }
        }
    }

    impl Objects for Tally {
        fn read(&self, key: &str, from: u64, into: Vec<u8>, by: Instant, done: ReadAnswer) {
            self.inner.read(key, from, into, by, done);
        }

        fn read_if(
            &self,
            key: &str,
            from: u64,
            into: Vec<u8>,
            tag: ETag,
            by: Instant,
            done: ReadAnswer,
        ) {
            self.inner.read_if(key, from, into, tag, by, done);
        }

        fn write(
            &self,
            key: &str,
            data: bytes::Bytes,
            condition: Condition,
            tried: Tried,
            shape: Shape,
            by: Instant,
            done: WriteAnswer,
        ) {
            if !self.within(key) {
                return done(Err(Failure::Throttled));
            }
            let piece = data.get(HEADER..).unwrap_or_default();
            let asked = match &condition {
                Condition::IfAbsent => Asked::First,
                Condition::Always => Asked::Always,
                Condition::IfMatch(tag)
                    if self.headed.lock().expect("the tally").remove(key).as_ref() == Some(tag) =>
                {
                    Asked::OverHeaded
                }
                Condition::IfMatch(_) => match self.held.lock().expect("the tally").get(key) {
                    Some(&(len, crc))
                        if piece.len() >= len && crc32c::crc32c(&piece[..len]) == crc =>
                    {
                        Asked::OverGrown
                    }
                    _ => Asked::OverChanged,
                },
            };
            let held = Arc::clone(&self.held);
            let (kept, owned) = ((piece.len(), crc32c::crc32c(piece)), key.to_owned());
            let done: WriteAnswer = Box::new(move |answer| {
                if answer.is_ok() {
                    held.lock().expect("the tally").insert(owned, kept);
                }
                done(answer);
            });
            // A piece that grows, written whole over a writing there (on any
            // tag, kept or a HEAD's) without the record's Holds behind it, and
            // taken: what a zonal store's client refuses to do.
            let grown_rewritten = (matches!(condition, Condition::IfMatch(_))
                && shape == Shape::Grows
                && tried != Tried::Held
                && !FORGING.with(std::cell::Cell::get))
            .then(|| {
                let there = self
                    .held
                    .lock()
                    .expect("the tally")
                    .get(key)
                    .map_or(0, |(len, _)| *len);
                // What the store holds now, read back, to say where it
                // and the put differ.
                let (sent, came) = std::sync::mpsc::channel();
                self.inner.read(
                    key,
                    HEADER as u64,
                    vec![0; piece.len()],
                    Instant::now() + Duration::from_secs(5),
                    Box::new(move |read| {
                        let _ = sent.send(read);
                    }),
                );
                let first = match came.recv() {
                    Ok(Ok((bytes, _))) => bytes
                        .iter()
                        .zip(piece)
                        .position(|(was, now)| was != now)
                        .map_or(String::from("none"), |at| at.to_string()),
                    _ => String::from("unread"),
                };
                let from = std::backtrace::Backtrace::force_capture().to_string();
                let from: Vec<&str> = from
                    .lines()
                    .filter(|line| line.contains("virtax_storage::engine::"))
                    .map(str::trim)
                    .take(6)
                    .collect();
                format!(
                    "{key}: {there} bytes there, {} put, first differing at {first}, from {from:?}",
                    piece.len()
                )
            });
            let rewritten = Arc::clone(&self.grown_rewritten);
            let done: WriteAnswer = Box::new(move |answer| {
                if answer.is_ok()
                    && let Some(grown) = grown_rewritten
                {
                    rewritten.lock().expect("the tally").push(grown);
                }
                done(answer);
            });
            let (shapes, slots) = (Arc::clone(&self.shapes), Arc::clone(&self.slots));
            let shaped = key.to_owned();
            let done: WriteAnswer = Box::new(move |answer| {
                if answer.is_ok() {
                    if shape == Shape::Slot {
                        slots
                            .lock()
                            .expect("the tally")
                            .entry(shaped.clone())
                            .or_default()
                            .push(Instant::now());
                    }
                    shapes.lock().expect("the tally").insert(shaped, shape);
                }
                done(answer);
            });
            let done = self.note(key, asked, done);
            self.inner
                .write(key, data, condition, tried, shape, by, done);
        }

        fn delete(&self, key: &str, tag: Option<ETag>, by: Instant, done: DeleteAnswer) {
            if !self.within(key) {
                return done(Err(Failure::Throttled));
            }
            self.held.lock().expect("the tally").remove(key);
            let done = self.note(key, Asked::Delete, done);
            self.inner.delete(key, tag, by, done);
        }

        fn settled_by(&self, key: &str) -> Option<Instant> {
            self.inner.settled_by(key)
        }

        fn appends(&self) -> bool {
            self.inner.appends()
        }

        fn whole_over_grows_needs_held(&self) -> bool {
            self.inner.whole_over_grows_needs_held()
        }

        fn rewrites_apart(&self) -> Option<std::time::Duration> {
            self.inner.rewrites_apart()
        }

        fn traffic(&self) -> Option<virtax_storage::bucket::Traffic> {
            self.inner.traffic()
        }

        fn retried(&self) -> Option<virtax_storage::bucket::Retried> {
            self.inner.retried()
        }

        fn append(
            &self,
            key: &str,
            offset: u64,
            data: bytes::Bytes,
            condition: Condition,
            tried: Tried,
            by: Instant,
            done: WriteAnswer,
        ) {
            let held = Arc::clone(&self.held);
            let (added, owned, at) = (
                (data.len(), crc32c::crc32c(&data)),
                key.to_owned(),
                offset as usize - HEADER,
            );
            let done: WriteAnswer = Box::new(move |answer| {
                if answer.is_ok() {
                    let mut held = held.lock().expect("the tally");
                    // An append at the end grows what is known; anywhere else
                    // what is there is no longer known.
                    match held.get(&owned).copied() {
                        Some((len, crc)) if len == at => {
                            let grown = crc32c::crc32c_combine(crc, added.1, added.0);
                            held.insert(owned, (len + added.0, grown));
                        }
                        _ => {
                            held.remove(&owned);
                        }
                    }
                }
                done(answer);
            });
            if self
                .shapes
                .lock()
                .expect("the tally")
                .get(key)
                .is_some_and(|shape| *shape == Shape::Slot)
            {
                self.appended_whole
                    .lock()
                    .expect("the tally")
                    .push(key.to_owned());
            }
            let done = self.note(key, Asked::Append, done);
            self.inner
                .append(key, offset, data, condition, tried, by, done);
        }

        fn head(
            &self,
            key: &str,
            by: Instant,
            done: Box<dyn FnOnce(Result<Option<(u64, Option<ETag>)>, Failure>) + Send>,
        ) {
            let (headed, owned) = (Arc::clone(&self.headed), key.to_owned());
            self.inner.head(
                key,
                by,
                Box::new(move |answer| {
                    if let Ok(Some((_, Some(tag)))) = &answer {
                        headed.lock().expect("the tally").insert(owned, tag.clone());
                    }
                    done(answer);
                }),
            );
        }

        fn list(
            &self,
            prefix: &str,
            by: Instant,
            done: Box<dyn FnOnce(Result<Vec<String>, Failure>) + Send>,
        ) {
            self.inner.list(prefix, by, done);
        }
    }
}

/// A volume whose record is gone is let go with nothing of it frozen or
/// pushed after, and told let go only once no write of its live layer is on
/// its way to the pool: while a push's writes are held by the pool, the
/// let-go fails within its bound, and nothing is let go of.
#[test]
fn a_volume_whose_record_is_gone_is_let_go_only_once_no_write_of_it_is_on_its_way() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume).expect("warm");
    disk.write(0, &pattern(3, 256 * 1024)).expect("a write");
    disk.flush().expect("a flush");
    let until = Instant::now() + Duration::from_secs(10);
    while gated.holds() == 0 {
        assert!(Instant::now() < until, "the push writes to the pool");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(disk);
    let layers = [LayerName::from("v-0")];
    let let_go = |told: &Told| matches!(told, Told::LetGo(of) if *of == volume);

    engine.mark_removed(&layers);
    assert!(
        engine
            .let_go_removed(&volume, &layers, Duration::from_millis(300))
            .is_err(),
        "let go while a write of its layer is on its way"
    );
    assert!(!place.record.told().iter().any(let_go));

    gated.let_go();
    engine
        .let_go_removed(&volume, &layers, Duration::from_secs(10))
        .expect("let go once the writes on their way have landed");
    assert!(place.record.told().iter().any(let_go));
    assert!(engine.disk(&volume).is_none(), "it is not served any more");

    gated.hold();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(gated.holds(), 0, "nothing of it is written after");
    assert!(
        !place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Frozen { volume: of, .. } if *of == volume)),
        "nothing of it is frozen"
    );
    gated.let_go();
}

/// A save of a layer of memory one of whose writes to the pool fails ends
/// that try only once every other write of it has answered: nothing of the
/// failed try is left on its way while the save tries again (or, out of
/// tries, gives its places up). Its next try writes nothing before then.
#[test]
fn a_save_whose_write_fails_writes_nothing_again_until_every_write_of_its_try_has_answered() {
    let place = Place::small();
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated
        .passes_headers_of
        .store(place.segment, Ordering::SeqCst);
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let size = 8 * MIB;
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory: pattern(93, size as usize),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let layer = MemoryLayerName::try_from("point-failing").expect("a name");
    let saving = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || engine.save_memory(&layer, &source))
    };
    let until = Instant::now() + Duration::from_secs(10);
    let mut held = 0;
    loop {
        std::thread::sleep(Duration::from_millis(100));
        let now = gated.holds();
        if now >= 2 && now == held {
            break;
        }
        held = now;
        assert!(Instant::now() < until, "the save has writes on their way");
    }
    gated.fail_one();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        gated.holds(),
        held - 1,
        "the save wrote again while writes of its failed try were on their way"
    );
    assert!(!saving.is_finished());
    gated.let_go();
    saving
        .join()
        .expect("the save ran")
        .expect("the next try saves the layer");
}

/// A save stopped with writes of it on their way returns only once every one
/// has answered. The save is twice what the pool lets be on its way at once
/// (16 MiB on a file or memory pool, 64 MiB on a bucket through Remote), so
/// the stop comes with pieces still to issue and the save fails: on a pool
/// that took the whole save at once, nothing would be left to stop, and the
/// save, every write answered, would rightly have saved.
#[test]
fn a_stopped_save_returns_only_once_every_write_it_issued_has_answered() {
    let place = Place::small();
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated
        .passes_headers_of
        .store(place.segment, Ordering::SeqCst);
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let size = (2 * PoolIo::writes_in_flight(gated.as_ref())).max(32 * MIB);
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }],
        memory: pattern(94, size as usize),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    let layer = MemoryLayerName::try_from("point-stopped").expect("a name");
    let saving = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || engine.save_memory(&layer, &source))
    };
    let until = Instant::now() + Duration::from_secs(10);
    let mut held = 0;
    loop {
        std::thread::sleep(Duration::from_millis(100));
        let now = gated.holds();
        if now >= 2 && now == held {
            break;
        }
        held = now;
        assert!(Instant::now() < until, "the save has writes on their way");
    }
    let _ = engine.stop_within(Duration::from_millis(100));
    gated.let_one_go();
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !saving.is_finished(),
        "the stopped save returned with writes of it on their way"
    );
    gated.let_go();
    assert!(saving.join().expect("the save ran").is_err());
}

/// A live layer with a segment given back while the pool answers that a put
/// of it is still on its way: the engine keeps it from the cluster. A volume
/// holding such a place is let go only once its put has landed and it is
/// handed back: within its bound the let-go fails and nothing is told;
/// after, it is told.
#[test]
fn a_volume_is_let_go_only_once_its_give_backs_kept_for_a_put_have_gone_back() {
    let (place, engine, gated, volume) = with_a_give_back_kept();
    let layers = [LayerName::from("v-0")];
    let let_go = |told: &Told| matches!(told, Told::LetGo(of) if *of == volume);
    engine.mark_removed(&layers);
    assert!(
        engine
            .let_go_removed(&volume, &layers, Duration::from_millis(300))
            .is_err(),
        "let go while a give-back of its layer is kept for a put on its way"
    );
    assert!(
        !place.record.told().iter().any(let_go),
        "nothing told let go"
    );
    assert!(engine.kept_back() > 0, "the give-back is still kept");
    gated.let_held_give_backs_go();
    engine
        .let_go_removed(&volume, &layers, Duration::from_secs(10))
        .expect("let go once the put has landed");
    assert!(place.record.told().iter().any(let_go));
    assert_eq!(engine.kept_back(), 0, "the give-back went back first");
}

/// The same for a drop: the volume is told dropped only once its layers'
/// give-backs kept for a put on their way have gone back. The drop makes its
/// live layer whole first, which waits for them too: while the put is on its
/// way nothing is told, whole or dropped; once it lands, the drop ends.
#[test]
fn a_volume_is_told_dropped_only_once_its_give_backs_kept_for_a_put_have_gone_back() {
    let (place, engine, gated, volume) = with_a_give_back_kept();
    engine.kept_waits_most(Duration::from_millis(300));
    let dropping = {
        let (engine, volume) = (Arc::clone(&engine), volume.clone());
        thread::spawn(move || engine.drop_volume(&volume))
    };
    thread::sleep(Duration::from_secs(1));
    assert!(!told_dropped(&place, &volume), "nothing told dropped");
    assert!(engine.kept_back() > 0, "the give-back is still kept");
    gated.let_held_give_backs_go();
    engine.kept_waits_most(Duration::from_secs(10));
    dropping
        .join()
        .expect("the drop ran")
        .expect("dropped once the put has landed");
    assert!(told_dropped(&place, &volume));
    assert_eq!(engine.kept_back(), 0, "the give-back went back first");
}

/// A volume `v` on worker-0 whose live layer has given back a segment the
/// pool answered not let go of yet: kept by the engine. Its disk is let go
/// of here; the pool's give-backs are still held.
fn with_a_give_back_kept() -> (Place, Arc<Engine>, Arc<WritesHeld>, VolumeName) {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume).expect("warm");
    for at in 0..4u64 {
        disk.write(at * 2 * MIB, &pattern(at + 1, (2 * MIB) as usize))
            .expect("a write");
    }
    disk.flush().expect("a flush");
    settle(&engine);
    gated.hold_give_backs(true);
    // The first segment written over, again and again, until a checkpoint
    // gives it back: kept, its put answered not landed.
    let until = Instant::now() + Duration::from_secs(60);
    let mut round = 0u64;
    while engine.kept_back() == 0 {
        assert!(Instant::now() < until, "a segment given back is kept");
        round += 1;
        disk.write(0, &pattern(round + 100, (4 * MIB) as usize))
            .expect("a write");
        disk.flush().expect("a flush");
        std::thread::sleep(Duration::from_millis(50));
    }
    // That place stays held; others go back as they come.
    gated.hold_give_backs(false);
    drop(disk);
    (place, engine, gated, volume)
}

/// A live layer that writes nothing more once a segment it gave back is kept
/// for a put on its way: once the put lands (the double lets the pool's
/// give-back go), the segment goes back to the cluster by itself, told and
/// free again, with nothing else told by the layer and no write of the
/// guest's waiting. A store's latency cannot hold such a put past the
/// give-back (the checkpoint before it lands after every put issued before
/// it): only a put asked again later can, so the double holds it.
#[test]
fn a_quiet_layers_give_back_kept_for_a_put_goes_back_once_the_put_lands() {
    let (place, engine, gated, _volume) = with_a_give_back_kept();
    let free = || place.record.state.lock().expect("record").free();
    let kept = engine.kept_back();
    assert!(kept > 0, "a give-back is kept");
    let before = free();
    let told = place.record.told().len();
    // Quiet: nothing more is written, so nothing more is told.
    thread::sleep(Duration::from_millis(1500));
    assert_eq!(engine.kept_back(), kept, "kept while its put is on its way");
    gated.let_held_give_backs_go();
    let until = Instant::now() + Duration::from_secs(5);
    while engine.kept_back() > 0 {
        assert!(
            Instant::now() < until,
            "a quiet layer's kept give-back goes back once its put has landed: {} still kept, {} told since",
            engine.kept_back(),
            place.record.told().len() - told
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert!(free() >= before + kept, "the segments are free again");
}

/// A bucket pool place for the tests of places kept for a put: a memory
/// bucket, whatever `VIRTAX_TEST_POOL` says, so that the bucket pool's own
/// pieces are what is let go of.
fn on_a_memory_bucket() -> Place {
    let mut place = Place::small();
    let mut settings =
        virtax_storage::bucket::Settings::new("test/pool-a", 512 * MIB, place.segment);
    settings.piece = place.segment / 4;
    settings.request = Duration::from_secs(5);
    settings.patience = Duration::from_secs(2);
    place.bucket = Some((
        TestBucket::Memory(Arc::new(virtax_storage::bucket::MemoryObjects::default())),
        settings,
    ));
    // The tally was made of the bucket the suite runs on: these tests' own
    // bucket is not that one.
    place.tally = None;
    place
}

/// Writes `disk` over its first segment until a checkpoint gives a segment
/// of `layer` back while the double answers that a put of it is on its way:
/// kept by the engine. Answers the place kept.
fn a_give_back_kept_of(engine: &Engine, gated: &WritesHeld, disk: &Disk, model: &mut Model) -> u64 {
    for at in 0..4u64 {
        model.write(disk, at * 2 * MIB, &pattern(at + 1, (2 * MIB) as usize));
    }
    disk.flush().expect("a flush");
    settle(engine);
    gated.hold_give_backs(true);
    let until = Instant::now() + Duration::from_secs(60);
    let mut round = 0u64;
    while engine.kept_back() == 0 {
        assert!(Instant::now() < until, "a segment given back is kept");
        round += 1;
        model.write(disk, 0, &pattern(round + 100, (4 * MIB) as usize));
        disk.flush().expect("a flush");
        thread::sleep(Duration::from_millis(50));
    }
    gated.hold_give_backs(false);
    *gated
        .held_give_backs
        .lock()
        .expect("held give-backs")
        .iter()
        .next()
        .expect("a place held")
}

/// Waits until `layer` is told whole, and answers what it named.
fn told_whole(place: &Place, layer: &AnyLayer, within: Duration) -> Option<Vec<(PoolName, u64)>> {
    let until = Instant::now() + within;
    loop {
        let found = place.record.told().iter().find_map(|told| match told {
            Told::Whole { layer: whole, of } if whole == layer => Some(of.clone()),
            _ => None,
        });
        if let Some(of) = found {
            return of;
        }
        assert!(Instant::now() < until, "{layer:?} told whole");
        thread::sleep(Duration::from_millis(20));
    }
}

/// A live layer begun here (as every one after a volume's first), frozen
/// while a segment it gave back is kept for a put on its way, is told whole
/// only once that segment has gone back to the cluster: whole frees every
/// place this worker holds for it that it does not name, and would free that
/// one under its put.
#[test]
fn a_frozen_layer_is_told_whole_only_once_its_give_backs_kept_for_a_put_have_gone_back() {
    let place = on_a_memory_bucket();
    let volume = VolumeName::from("v");
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(64 * MIB);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("v-1 begun here");
    let a = AnyLayer::Disk(LayerName::from("v-1"));
    let s = a_give_back_kept_of(&engine, &gated, &disk, &mut model);
    engine
        .freeze(&volume, LayerName::from("v-2"))
        .expect("v-1 frozen");
    thread::sleep(Duration::from_millis(1500));
    assert!(
        !place
            .record
            .told()
            .iter()
            .any(|told| matches!(told, Told::Whole { layer, .. } if *layer == a)),
        "told whole while a give-back of it is kept for a put on its way"
    );
    assert!(engine.kept_back() > 0, "the give-back is still kept");
    gated.let_held_give_backs_go();
    let named = told_whole(&place, &a, Duration::from_secs(30)).expect("naming its places");
    assert!(!named.iter().any(|(_, at)| *at == s), "S is not named");
    let told = place.record.told();
    let whole_at = told
        .iter()
        .position(|told| matches!(told, Told::Whole { layer, .. } if *layer == a))
        .expect("told whole");
    let given_at = told
        .iter()
        .position(|told| {
            matches!(told, Told::GivenBack { layer, segments } if *layer == a && segments.iter().any(|(_, at)| *at == s))
        })
        .expect("S told given back");
    assert!(given_at < whole_at, "S is told given back before whole");
    assert_eq!(engine.kept_back(), 0);
    model.check(&disk);
}

/// A segment a live layer gave back while a put of it was on its way, kept
/// by the engine, that the record frees all the same (by any way it frees a
/// place: as a restart's would, never told it given back), granted again on
/// this worker to another volume's layer B. B writes there, its write in the
/// pool and not yet put when the put of the place's life before lands and a
/// tell of another layer's follows: what B wrote, answered and flushed,
/// reads back as written on another worker.
#[test]
fn a_place_kept_for_a_put_and_granted_again_here_keeps_what_its_new_holder_wrote() {
    let place = on_a_memory_bucket();
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(64 * MIB);
    let s = a_give_back_kept_of(&engine, &gated, &disk, &mut model);
    // v-0 pushes all it has first: a push still on its way when S is freed
    // could ask for its next segment and be granted S, as is its right, and
    // B would never be.
    settle(&engine);
    // The record frees S, held here for v-0 and kept by the engine; what is
    // free below S is taken, so that the next grant is S.
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.at == s {
                segment.usage = Use::Free;
            } else if segment.usage == Use::Free && segment.at < s {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: AnyLayer::Disk(LayerName::from("other-0")),
                };
            }
        }
    }
    // B, of another volume here: granted S at its first write, which is
    // pushed and put, its header with it.
    let size = 16 * MIB;
    place
        .record
        .put("w", size, &[], Some("w-0"), Some("worker-0"));
    let b_disk = engine.warm(&VolumeName::from("w")).expect("warm w");
    let mut b_model = Model::new(size);
    let b = AnyLayer::Disk(LayerName::from("w-0"));
    b_model.write(&b_disk, 0, &pattern(200, 4096));
    let pushed_into_s = |place: &Place| {
        let granted = place
            .record
            .state
            .lock()
            .expect("record")
            .segments
            .iter()
            .any(|segment| segment.at == s && segment.layer() == Some(&b));
        let now = stats(&engine, "w-0");
        granted && now.pushed >= now.end
    };
    let until = Instant::now() + Duration::from_secs(30);
    while !pushed_into_s(&place) {
        if Instant::now() >= until {
            let state = place.record.state.lock().expect("record");
            let held = state
                .segments
                .iter()
                .find(|segment| segment.at == s)
                .map(|segment| format!("{:?}", segment.usage));
            let of_b: Vec<u64> = state
                .segments
                .iter()
                .filter(|segment| segment.layer() == Some(&b))
                .map(|segment| segment.at)
                .collect();
            panic!("S granted to B, its write pushed: S at {s} is {held:?}, B holds {of_b:?}");
        }
        thread::sleep(Duration::from_millis(5));
    }
    // B writes again into S's first piece, not yet full; its flush is held,
    // so the piece is in the pool, written and not yet put.
    gated.flushes_held.store(true, Ordering::SeqCst);
    let written = pattern(201, 256 * 1024);
    b_model.write(&b_disk, 4096, &written);
    let until = Instant::now() + Duration::from_secs(30);
    while gated.flushes_waiting.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < until, "B's push at its flush");
        thread::sleep(Duration::from_millis(5));
    }
    // The put of S's life before lands, and a tell that needs no flush
    // follows (another volume frozen).
    gated.let_held_give_backs_go();
    place
        .record
        .put("u", size, &[], Some("u-0"), Some("worker-0"));
    let _u = engine.warm(&VolumeName::from("u")).expect("warm u");
    engine
        .freeze(&VolumeName::from("u"), LayerName::from("u-1"))
        .expect("u frozen");
    thread::sleep(Duration::from_millis(200));
    gated.flushes_held.store(false, Ordering::SeqCst);
    b_disk.flush().expect("B's flush");
    settle(&engine);
    engine
        .freeze(&VolumeName::from("w"), LayerName::from("w-1"))
        .expect("B frozen");
    let _ = told_whole(&place, &b, Duration::from_secs(30));
    place
        .record
        .put("copy", size, &["w-0"], Some("copy-0"), Some("worker-1"));
    let reader = place.worker("worker-1");
    let copy = reader
        .warm(&VolumeName::from("copy"))
        .expect("warm the copy");
    let mut read = vec![0; written.len()];
    copy.read(4096, &mut read).expect("a read");
    assert!(
        read == written,
        "what B wrote into the place granted again reads back as written"
    );
    b_model.check(&copy);
}

/// A drop of a volume whose live layer has a give-back kept for a put on its
/// way, while another thread hands kept give-backs back on end, as the tells
/// of other layers do: the segment stays kept while it is tried, so neither
/// wait (the frozen layer's before whole, the drop's before dropped) finds
/// it gone while its put is still on its way. Nothing is told whole or
/// dropped until it lands; then the give-back, whole and dropped, in order.
#[test]
fn a_drop_waiting_for_a_kept_give_back_is_not_told_while_another_hand_back_tries_it() {
    let (place, engine, gated, volume) = with_a_give_back_kept();
    let v0 = AnyLayer::Disk(LayerName::from("v-0"));
    let stop = Arc::new(AtomicBool::new(false));
    let looping = {
        let (engine, stop) = (Arc::clone(&engine), Arc::clone(&stop));
        thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let _ = engine.give_back_kept();
            }
        })
    };
    let dropping = {
        let (engine, volume) = (Arc::clone(&engine), volume.clone());
        thread::spawn(move || engine.drop_volume(&volume))
    };
    thread::sleep(Duration::from_secs(2));
    let whole = |told: &Told| matches!(told, Told::Whole { layer, .. } if *layer == v0);
    assert!(
        !place.record.told().iter().any(whole),
        "told whole while a give-back of it is kept for a put on its way"
    );
    assert!(!told_dropped(&place, &volume), "nothing told dropped");
    assert!(engine.kept_back() > 0, "the give-back is still kept");
    gated.let_held_give_backs_go();
    dropping
        .join()
        .expect("the drop ran")
        .expect("dropped once the put has landed");
    stop.store(true, Ordering::Release);
    looping.join().expect("the loop ends");
    let told = place.record.told();
    let given = told
        .iter()
        .position(|told| matches!(told, Told::GivenBack { layer, .. } if *layer == v0))
        .expect("the kept give-back told");
    let whole_at = told.iter().position(whole).expect("told whole");
    let dropped_at = told
        .iter()
        .position(|told| matches!(told, Told::Dropped(of) if *of == volume))
        .expect("told dropped");
    assert!(
        given < whole_at && whole_at < dropped_at,
        "given back, whole, dropped"
    );
    assert_eq!(engine.kept_back(), 0);
}

/// A retry of kept give-backs that copied what is kept, its try still to
/// come, while the record frees the place and grants it here to another
/// volume's layer B, which writes there: the try lets go of nothing of B's
/// life, its writes in the pool and not yet put, and tells nothing; what B
/// wrote reads back as written on another worker.
#[test]
fn a_kept_give_back_tried_after_its_place_was_granted_again_lets_go_of_nothing_of_the_new_life() {
    let place = on_a_memory_bucket();
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(64 * MIB);
    let s = a_give_back_kept_of(&engine, &gated, &disk, &mut model);
    let size = 16 * MIB;
    place
        .record
        .put("w", size, &[], Some("w-0"), Some("worker-0"));
    let b_disk = engine.warm(&VolumeName::from("w")).expect("warm w");
    settle(&engine);
    // A retry copies what is kept and waits before its try, the put of S's
    // life before still on its way.
    gated.give_back_pause.store(true, Ordering::SeqCst);
    let retry = {
        let engine = Arc::clone(&engine);
        thread::Builder::new()
            .name(String::from("the-retry"))
            .spawn(move || engine.give_back_kept())
            .expect("the retry's thread")
    };
    let until = Instant::now() + Duration::from_secs(10);
    while !gated.give_back_paused.load(Ordering::SeqCst) {
        assert!(Instant::now() < until, "the retry at its try");
        thread::sleep(Duration::from_millis(5));
    }
    // Meanwhile the record frees S, and grants it here to B.
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.at == s {
                segment.usage = Use::Free;
            } else if segment.usage == Use::Free && segment.at < s {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: AnyLayer::Disk(LayerName::from("other-0")),
                };
            }
        }
    }
    let b = AnyLayer::Disk(LayerName::from("w-0"));
    let mut b_model = Model::new(size);
    b_model.write(&b_disk, 0, &pattern(200, 4096));
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let granted = place
            .record
            .state
            .lock()
            .expect("record")
            .segments
            .iter()
            .any(|segment| segment.at == s && segment.layer() == Some(&b));
        let now = stats(&engine, "w-0");
        if granted && now.pushed >= now.end {
            break;
        }
        assert!(Instant::now() < until, "S granted to B, its write pushed");
        thread::sleep(Duration::from_millis(5));
    }
    // Before the grant, the life before was S's: a tell meanwhile may have
    // told it given back. From the grant on, nothing is told of it.
    let told_at_grant = place.record.told().len();
    gated.flushes_held.store(true, Ordering::SeqCst);
    let written = pattern(201, 256 * 1024);
    b_model.write(&b_disk, 4096, &written);
    let until = Instant::now() + Duration::from_secs(30);
    while gated.flushes_waiting.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < until, "B's push at its flush");
        thread::sleep(Duration::from_millis(5));
    }
    // The put of S's life before lands, and the retry tries its copy now,
    // B's piece written and not yet put.
    gated.let_held_give_backs_go();
    gated.give_back_resumed.store(true, Ordering::SeqCst);
    // It may hand back another kept segment of v-0's, whose put landed
    // too: of S, nothing (below).
    let _ = retry.join().expect("the retry ran");
    assert!(
        !place.record.told()[told_at_grant..].iter().any(|told| {
            matches!(told, Told::GivenBack { layer, segments } if *layer == AnyLayer::Disk(LayerName::from("v-0")) && segments.iter().any(|(_, at)| *at == s))
        }),
        "the place is not told given back for the life before"
    );
    gated.flushes_held.store(false, Ordering::SeqCst);
    b_disk.flush().expect("B's flush");
    settle(&engine);
    engine
        .freeze(&VolumeName::from("w"), LayerName::from("w-1"))
        .expect("B frozen");
    let _ = told_whole(&place, &b, Duration::from_secs(30));
    place
        .record
        .put("copy", size, &["w-0"], Some("copy-0"), Some("worker-1"));
    let reader = place.worker("worker-1");
    let copy = reader
        .warm(&VolumeName::from("copy"))
        .expect("warm the copy");
    let mut read = vec![0; written.len()];
    copy.read(4096, &mut read).expect("a read");
    assert!(
        read == written,
        "what B wrote into the place granted again reads back as written"
    );
    b_model.check(&copy);
}

/// A place kept here for a put of its life before, freed by the record and
/// granted on another worker to a layer C, which then comes here: its open
/// finds the place as C's, with no grant made here. What was kept of it is
/// let go of then, so that the kept give-back, once its put lands, lets go
/// of nothing of C's writes there, in the pool and not yet put.
#[test]
fn a_place_kept_for_a_put_and_found_here_as_another_layers_keeps_what_that_layer_writes() {
    let place = on_a_memory_bucket();
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    gated.let_go();
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(64 * MIB);
    let s = a_give_back_kept_of(&engine, &gated, &disk, &mut model);
    // Nothing of worker-0's asks the record for room while C is granted S:
    // the record grants the lowest free segment to whoever asks first, and
    // a checkpoint or a cleaning of v-0 here would take S before C.
    engine.hold_checkpoints(true);
    engine.hold_cleaning(true);
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if segment.at == s {
                segment.usage = Use::Free;
            } else if segment.usage == Use::Free && segment.at < s {
                segment.usage = Use::Held {
                    by: NodeName::from("worker-9"),
                    layer: AnyLayer::Disk(LayerName::from("other-0")),
                };
            }
        }
    }
    // C, on worker-1, is granted S and writes there, all of it pushed.
    let size = 16 * MIB;
    let c = AnyLayer::Disk(LayerName::from("c-0"));
    place
        .record
        .put("c", size, &[], Some("c-0"), Some("worker-1"));
    let mut c_model = Model::new(size);
    {
        let other = place.worker("worker-1");
        let c_disk = other.warm(&VolumeName::from("c")).expect("warm c there");
        c_model.write(&c_disk, 0, &pattern(200, 4096));
        c_disk.flush().expect("a flush there");
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            let (granted, usage) = {
                let state = place.record.state.lock().expect("record");
                let at_s: Vec<&Segment> = state
                    .segments
                    .iter()
                    .filter(|segment| segment.at == s)
                    .collect();
                (
                    at_s.iter().any(|segment| segment.layer() == Some(&c)),
                    at_s.iter()
                        .map(|segment| (segment.on.clone(), segment.usage.clone()))
                        .collect::<Vec<_>>(),
                )
            };
            let now = stats(&other, "c-0");
            if granted && now.pushed >= now.end {
                break;
            }
            assert!(
                Instant::now() < until,
                "S granted to C there, its write pushed: S is {usage:?}, C's log {now:?}"
            );
            thread::sleep(Duration::from_millis(5));
        }
        settle(&other);
        let _ = other.stop();
    }
    engine.hold_checkpoints(false);
    engine.hold_cleaning(false);
    // C comes here: what worker-1 held for it, worker-0 holds.
    {
        let mut state = place.record.state.lock().expect("record");
        for segment in &mut state.segments {
            if let Use::Held { by, layer } = &mut segment.usage
                && by.as_str() == "worker-1"
                && *layer == c
            {
                *by = NodeName::from("worker-0");
            }
        }
        if let Some(volume) = state.volumes.get_mut(&VolumeName::from("c")) {
            volume.open = Some(NodeName::from("worker-0"));
        }
    }
    let kept_before = engine.kept_back();
    let c_disk = engine.warm(&VolumeName::from("c")).expect("warm c here");
    assert_eq!(
        engine.kept_back(),
        kept_before - 1,
        "what was kept of the place found as C's, and that alone, is let go of"
    );
    // C writes into S here, its flush held; the put of S's life before
    // lands, and a retry runs.
    gated.flushes_held.store(true, Ordering::SeqCst);
    let written = pattern(201, 256 * 1024);
    c_model.write(&c_disk, 4096, &written);
    let until = Instant::now() + Duration::from_secs(30);
    while gated.flushes_waiting.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < until, "C's push at its flush");
        thread::sleep(Duration::from_millis(5));
    }
    gated.let_held_give_backs_go();
    let _ = engine.give_back_kept();
    gated.flushes_held.store(false, Ordering::SeqCst);
    c_disk.flush().expect("C's flush");
    settle(&engine);
    engine
        .freeze(&VolumeName::from("c"), LayerName::from("c-1"))
        .expect("C frozen");
    let _ = told_whole(&place, &c, Duration::from_secs(30));
    place
        .record
        .put("copy", size, &["c-0"], Some("copy-0"), Some("worker-2"));
    let reader = place.worker("worker-2");
    let copy = reader
        .warm(&VolumeName::from("copy"))
        .expect("warm the copy");
    let mut read = vec![0; written.len()];
    copy.read(4096, &mut read).expect("a read");
    assert!(
        read == written,
        "what C wrote into the place found here reads back as written"
    );
    c_model.check(&copy);
}

/// The same for a volume given up once another worker has it: released for
/// a switch, its live layer's give-back still kept for a put on its way, it
/// is told dropped only once that put has landed and it has gone back.
#[test]
fn a_volume_given_up_is_told_dropped_only_once_its_give_backs_kept_for_a_put_have_gone_back() {
    let (place, engine, gated, volume) = with_a_give_back_kept();
    engine
        .release(&volume, Duration::from_secs(30))
        .expect("released");
    engine.kept_waits_most(Duration::from_millis(300));
    assert!(
        engine.give_up_volume(&volume).is_err(),
        "given up while a give-back of its layer is kept for a put on its way"
    );
    assert!(!told_dropped(&place, &volume), "nothing told dropped");
    gated.let_held_give_backs_go();
    engine.kept_waits_most(Duration::from_secs(10));
    engine
        .give_up_volume(&volume)
        .expect("given up once the put has landed");
    assert!(told_dropped(&place, &volume));
    assert_eq!(engine.kept_back(), 0, "the give-back went back first");
}

/// A drop waiting for its layers' give-backs kept for a put on its way does
/// not hold a stop: stopped, it answers so at once and tells nothing.
#[test]
fn a_drop_waiting_for_its_kept_give_backs_ends_at_a_stop() {
    let (place, engine, _gated, volume) = with_a_give_back_kept();
    engine.kept_waits_most(Duration::from_secs(30));
    let dropping = {
        let (engine, volume) = (Arc::clone(&engine), volume.clone());
        std::thread::spawn(move || engine.drop_volume(&volume))
    };
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !dropping.is_finished(),
        "the drop waits for the kept give-back"
    );
    let stopped = Instant::now();
    let _ = engine.stop_within(Duration::from_millis(100));
    let until = Instant::now() + Duration::from_secs(5);
    while !dropping.is_finished() {
        assert!(
            Instant::now() < until,
            "the drop ends at the stop, not at its bound"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let answer = dropping.join().expect("the drop ran");
    assert!(
        matches!(answer, Err(virtax_storage::engine::EngineError::Stopped)),
        "stopped, it says so: {answer:?} after {:?}",
        stopped.elapsed()
    );
    assert!(!told_dropped(&place, &volume), "nothing told dropped");
}

/// Rules 10: a freeze ordered only if written leaves a live layer unwritten
/// since it was made as it is, told so, with a frozen layer under it or none,
/// and freezes it as before when it was written. Said by the layer's own log:
/// the same after the program starts again. A hundred such freezes of an idle
/// disk freeze nothing and grow neither its chain nor its places.
#[test]
fn a_freeze_if_written_leaves_a_live_layer_unwritten_since_it_was_made_as_it_is() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let mut model = Model::new(size);
    let frozen_into = |place: &Place, live: &str| {
        place.record.told().iter().any(|told| {
            matches!(told, Told::Frozen { volume: frozen, live: into, .. } if *frozen == volume && into.as_str() == live)
        })
    };
    let unwritten = |place: &Place| {
        place
            .record
            .told()
            .iter()
            .filter(|told| matches!(told, Told::Unwritten { volume: left, .. } if *left == volume))
            .count()
    };
    // The top frozen layer the last answer to a freeze said the volume has.
    let top = |place: &Place| {
        place
            .record
            .told()
            .iter()
            .rev()
            .find_map(|told| match told {
                Told::Frozen {
                    volume: of, top, ..
                }
                | Told::Unwritten {
                    volume: of, top, ..
                } if *of == volume => Some(top.as_ref().map(LayerName::to_string)),
                _ => None,
            })
            .expect("an answer")
    };
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        // No frozen layer and nothing written: left as it is, named by nothing.
        engine
            .freeze_if_written(&volume, LayerName::from("v-1"))
            .expect("a freeze left undone");
        assert_eq!(unwritten(&place), 1);
        assert_eq!(top(&place), None, "no frozen layer");
        assert!(!frozen_into(&place, "v-1"));
        assert_eq!(disk.layers(), vec!["v-0"], "its live layer alone");
        // Written: frozen.
        scribble(&mut model, &disk, 70, 20);
        disk.flush().expect("a flush");
        engine
            .freeze_if_written(&volume, LayerName::from("v-1"))
            .expect("freeze");
        assert!(frozen_into(&place, "v-1"), "a written live layer is frozen");
        assert_eq!(top(&place).as_deref(), Some("v-0"), "the layer frozen");
        place.record.put("v", size, &["v-0"], Some("v-1"), None);
        // Not written since: left as it is, told so, again and again.
        settle(&engine);
        let told_before = place.record.told().len();
        for _ in 0..100 {
            engine
                .freeze_if_written(&volume, LayerName::from("v-2"))
                .expect("a freeze left undone");
        }
        assert_eq!(unwritten(&place), 101);
        assert_eq!(top(&place).as_deref(), Some("v-0"), "its top frozen layer");
        assert!(!frozen_into(&place, "v-2"));
        assert!(
            place.record.told()[told_before..]
                .iter()
                .all(|told| matches!(told, Told::Unwritten { .. })),
            "nothing but the answers is told: nothing frozen, made whole or granted"
        );
        assert_eq!(disk.layers(), vec!["v-0", "v-1"], "the chain is as it was");
        // Written: frozen as before.
        scribble(&mut model, &disk, 71, 50);
        disk.flush().expect("a flush");
        engine
            .freeze_if_written(&volume, LayerName::from("v-2"))
            .expect("freeze");
        assert!(frozen_into(&place, "v-2"), "a written live layer is frozen");
        assert_eq!(top(&place).as_deref(), Some("v-1"));
        place
            .record
            .put("v", size, &["v-0", "v-1"], Some("v-2"), None);
        settle(&engine);
        model.check(&disk);
        let _ = engine.stop();
    }
    // The program starts again: v-2 was not written, and its log says so.
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm again");
    let before = unwritten(&place);
    engine
        .freeze_if_written(&volume, LayerName::from("v-3"))
        .expect("a freeze left undone");
    assert_eq!(
        unwritten(&place),
        before + 1,
        "an unwritten live layer opened again is still unwritten"
    );
    assert_eq!(top(&place).as_deref(), Some("v-1"));
    scribble(&mut model, &disk, 72, 20);
    disk.flush().expect("a flush");
    engine
        .freeze_if_written(&volume, LayerName::from("v-3"))
        .expect("freeze");
    assert!(frozen_into(&place, "v-3"));
    assert_eq!(top(&place).as_deref(), Some("v-2"));
    model.check(&disk);
    let _ = engine.stop();
}

/// Rules 10: an empty frozen layer the record took out of a volume's chain
/// is taken out of the open disk's chain here, with the disk running and no
/// read changed; ordered again, it is answered as done; a layer that holds
/// something, or the live one, is refused with nothing changed; and once out,
/// the layer is no longer in use here, so a forget lets it go.
#[test]
fn an_empty_frozen_layer_is_taken_out_of_a_running_disks_chain_and_no_read_changes() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 81, 200);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", size, &["v-0"], Some("v-1"), None);
    // v-1 is frozen with nothing written to it.
    engine
        .freeze(&volume, LayerName::from("v-2"))
        .expect("freeze an empty layer");
    place
        .record
        .put("v", size, &["v-0", "v-1"], Some("v-2"), None);
    scribble(&mut model, &disk, 82, 200);
    disk.flush().expect("a flush");
    settle(&engine);
    model.check(&disk);
    assert_eq!(disk.layers(), vec!["v-0", "v-1", "v-2"]);
    // Refused, nothing changed: one that holds something, and the live one.
    assert!(engine.unchain(&volume, &[LayerName::from("v-0")]).is_err());
    assert!(engine.unchain(&volume, &[LayerName::from("v-2")]).is_err());
    assert!(
        engine
            .unchain(&volume, &[LayerName::from("v-1"), LayerName::from("v-0")])
            .is_err(),
        "one refused refuses the order whole"
    );
    assert_eq!(disk.layers(), vec!["v-0", "v-1", "v-2"]);
    // The record takes v-1 out; so does the disk, while it is written.
    place.record.put("v", size, &["v-0"], Some("v-2"), None);
    let out = std::thread::scope(|scope| {
        let writer = scope.spawn(|| scribble(&mut model, &disk, 83, 200));
        let out = engine
            .unchain(&volume, &[LayerName::from("v-1")])
            .expect("unchain");
        writer.join().expect("the writer");
        out
    });
    assert_eq!(out, vec![LayerName::from("v-1")]);
    assert_eq!(disk.layers(), vec!["v-0", "v-2"]);
    model.check(&disk);
    // Ordered again, after a restart of the worker's program say: done.
    assert_eq!(
        engine
            .unchain(&volume, &[LayerName::from("v-1")])
            .expect("unchain again"),
        Vec::<LayerName>::new()
    );
    // No longer in use here: a forget lets it go.
    let refused = engine
        .forget(&[LocalLayer::Disk(LayerName::from("v-1"))])
        .expect("forget");
    assert!(refused.is_empty(), "{refused:?}");
    model.check(&disk);
    let _ = engine.stop();
}

/// A volume whose chain has no layer at all (a point's disk the record's
/// sweep left with none) opens and reads as zeroes; one with its live layer
/// alone (a fresh disk) opens, is written and reads back.
#[test]
fn a_volume_with_no_layer_or_its_live_layer_alone_opens() {
    let place = Place::small();
    let size = 16 * MIB;
    place.record.put("bare", size, &[], None, None);
    place.record.put("fresh", size, &[], Some("fresh-0"), None);
    let engine = place.worker("worker-0");
    let bare = engine
        .warm(&VolumeName::from("bare"))
        .expect("warm a volume with no layer");
    let mut read = vec![1u8; 64 * 1024];
    bare.read(0, &mut read).expect("read");
    assert!(
        read.iter().all(|byte| *byte == 0),
        "no layer reads as zeroes"
    );
    assert!(bare.layers().is_empty());
    let mut model = Model::new(size);
    let fresh = engine
        .warm(&VolumeName::from("fresh"))
        .expect("warm a live layer alone");
    scribble(&mut model, &fresh, 91, 50);
    fresh.flush().expect("a flush");
    model.check(&fresh);
    let _ = engine.stop();
}

/// Rules 10: a frozen layer made whole holding nothing is said to hold
/// nothing, once; one that holds something is not; and the same layer opened
/// whole by another worker's storage server is said so there too.
#[test]
fn a_frozen_layer_whole_and_holding_nothing_is_said_so_where_it_is_made_and_where_it_is_opened() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let mut model = Model::new(size);
    let empties = |place: &Place| -> Vec<LayerName> {
        place
            .record
            .told()
            .iter()
            .filter_map(|told| match told {
                Told::Empty(layers) => Some(layers.clone()),
                _ => None,
            })
            .flatten()
            .collect()
    };
    {
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm");
        scribble(&mut model, &disk, 91, 100);
        engine
            .freeze(&volume, LayerName::from("v-1"))
            .expect("freeze");
        place.record.put("v", size, &["v-0"], Some("v-1"), None);
        engine
            .freeze(&volume, LayerName::from("v-2"))
            .expect("freeze an empty layer");
        place
            .record
            .put("v", size, &["v-0", "v-1"], Some("v-2"), None);
        settle(&engine);
        assert_eq!(
            empties(&place),
            vec![LayerName::from("v-1")],
            "v-1 alone, once"
        );
        model.check(&disk);
        engine.drop_volume(&volume).expect("drop");
        let _ = engine.stop();
    }
    let told = empties(&place).len();
    let other = place.worker("worker-1");
    let disk = other.warm(&volume).expect("warm on another worker");
    model.check(&disk);
    let said: Vec<LayerName> = empties(&place)[told..].to_vec();
    assert!(
        said.contains(&LayerName::from("v-1")) && !said.contains(&LayerName::from("v-0")),
        "opened whole elsewhere, the empty one is said there: {said:?}"
    );
    let _ = other.stop();
}

/// Makes on worker-0 volume v with v-0 written, then v-1 frozen with nothing
/// written, v-2 live; settled, so v-1 is whole; the record has the chain so.
fn a_chain_with_an_empty_layer(place: &Place, model: &mut Model) -> Arc<Engine> {
    let volume = VolumeName::from("v");
    place.record.put("v", 16 * MIB, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    scribble(model, &disk, 95, 100);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", 16 * MIB, &["v-0"], Some("v-1"), None);
    engine
        .freeze(&volume, LayerName::from("v-2"))
        .expect("freeze an empty layer");
    place
        .record
        .put("v", 16 * MIB, &["v-0", "v-1"], Some("v-2"), None);
    disk.flush().expect("a flush");
    settle(&engine);
    engine
}

/// Rules 10: a frozen layer of only zero writes, and one of only discards,
/// holds something (each hides what is under it): neither is said to hold
/// nothing, and an unchain of either is refused with nothing changed.
#[test]
fn a_layer_of_only_zeroes_or_only_discards_is_never_said_to_hold_nothing() {
    let place = Place::small();
    let size = 16 * MIB;
    let volume = VolumeName::from("v");
    place.record.put("v", size, &[], Some("v-0"), None);
    let mut model = Model::new(size);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    scribble(&mut model, &disk, 96, 100);
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", size, &["v-0"], Some("v-1"), None);
    disk.write_zeroes(0, MIB).expect("zeroes");
    model.bytes[..MIB as usize].fill(0);
    engine
        .freeze(&volume, LayerName::from("v-2"))
        .expect("freeze the zeroes");
    place
        .record
        .put("v", size, &["v-0", "v-1"], Some("v-2"), None);
    disk.discard(2 * MIB, MIB).expect("a discard");
    model.bytes[2 * MIB as usize..3 * MIB as usize].fill(0);
    engine
        .freeze(&volume, LayerName::from("v-3"))
        .expect("freeze the discard");
    place
        .record
        .put("v", size, &["v-0", "v-1", "v-2"], Some("v-3"), None);
    disk.flush().expect("a flush");
    settle(&engine);
    model.check(&disk);
    let said: Vec<Told> = place
        .record
        .told()
        .into_iter()
        .filter(|told| matches!(told, Told::Empty(_)))
        .collect();
    assert!(said.is_empty(), "nothing is said to hold nothing: {said:?}");
    for layer in ["v-1", "v-2"] {
        assert!(
            engine.unchain(&volume, &[LayerName::from(layer)]).is_err(),
            "{layer} holds something: its unchain is refused"
        );
    }
    assert_eq!(
        disk.layers(),
        vec!["v-0", "v-1", "v-2", "v-3"],
        "nothing changed"
    );
    model.check(&disk);
    let _ = engine.stop();
}

/// Rules 10: a volume followed here whose record took an empty layer out of
/// its chain: the unchain lets the follow go, the next follow is made again
/// from the record's chain, and the layer is then in no use here.
#[test]
fn an_unchain_lets_a_follow_go_and_the_next_follow_is_made_from_the_record() {
    let place = Place::small();
    let mut model = Model::new(16 * MIB);
    let volume = VolumeName::from("v");
    let source = a_chain_with_an_empty_layer(&place, &mut model);
    let follower = place.worker("worker-1");
    follower.follow(&volume, None).expect("a follow");
    assert!(
        follower
            .followed_volumes()
            .expect("followed")
            .contains(&volume)
    );
    place.record.put("v", 16 * MIB, &["v-0"], Some("v-2"), None);
    follower
        .unchain(&volume, &[LayerName::from("v-1")])
        .expect("unchain");
    assert!(
        !follower
            .followed_volumes()
            .expect("followed")
            .contains(&volume),
        "the follow naming the layer is let go of"
    );
    follower.follow(&volume, None).expect("followed again");
    assert!(
        follower
            .followed_volumes()
            .expect("followed")
            .contains(&volume)
    );
    let refused = follower
        .forget(&[LocalLayer::Disk(LayerName::from("v-1"))])
        .expect("forget");
    assert!(
        refused.is_empty(),
        "the layer is in no use here: {refused:?}"
    );
    let _ = follower.stop();
    let _ = source.stop();
}

/// Rules 10: a pinned copy of an empty layer the record took out of a
/// volume's chain is let go of by the unchain: unpinned, and then forgotten.
#[test]
fn an_unchain_lets_go_of_a_pinned_copy_of_the_empty_layer() {
    let place = Place::small();
    let mut model = Model::new(16 * MIB);
    let volume = VolumeName::from("v");
    let source = a_chain_with_an_empty_layer(&place, &mut model);
    let keeper = place.worker("worker-1");
    let empty = AnyLayer::Disk(LayerName::from("v-1"));
    keeper.pin(std::slice::from_ref(&empty));
    let whole = (0..600).any(|_| {
        let told = place
            .record
            .told()
            .into_iter()
            .any(|told| matches!(told, Told::Pinned { of, whole: true, .. } if of == empty));
        if !told {
            std::thread::sleep(Duration::from_millis(50));
        }
        told
    });
    assert!(whole, "the empty layer is pinned whole");
    assert!(keeper.is_pinned(&LayerName::from("v-1")));
    place.record.put("v", 16 * MIB, &["v-0"], Some("v-2"), None);
    keeper
        .unchain(&volume, &[LayerName::from("v-1")])
        .expect("unchain");
    assert!(!keeper.is_pinned(&LayerName::from("v-1")), "unpinned");
    let refused = keeper
        .forget(&[LocalLayer::Disk(LayerName::from("v-1"))])
        .expect("forget");
    assert!(refused.is_empty(), "the copy is forgotten: {refused:?}");
    let _ = keeper.stop();
    let _ = source.stop();
}

/// A chain naming a frozen layer that was never written and has no place in
/// the pool does not open here: the layer is not whole in the pool, and the
/// warm says which. (From rules 10 the record takes such a layer out of every
/// chain at the raise, so no chain names one after it.)
#[test]
fn a_chain_naming_a_never_written_layer_with_no_place_does_not_open() {
    let place = Place::small();
    place
        .record
        .put("v", 16 * MIB, &["never"], Some("v-0"), None);
    let engine = place.worker("worker-0");
    assert!(matches!(
        engine.warm(&VolumeName::from("v")),
        Err(EngineError::NotWhole(AnyLayer::Disk(layer))) if layer.as_str() == "never"
    ));
    let _ = engine.stop();
}

/// Rules 10: after a restart, with its pins ordered again and nothing of them
/// open yet, an unchain naming a pinned layer that holds something is refused
/// with its pin kept and nothing changed; one naming the pinned empty layer
/// opens it as its pin does, finds it empty and lets its pin go.
#[test]
fn after_a_restart_an_unchain_checks_a_pinned_layer_not_open_here_before_it_unpins() {
    let place = Place::small();
    let mut model = Model::new(16 * MIB);
    let volume = VolumeName::from("v");
    let source = a_chain_with_an_empty_layer(&place, &mut model);
    let written = AnyLayer::Disk(LayerName::from("v-0"));
    let empty = AnyLayer::Disk(LayerName::from("v-1"));
    let pinned_whole = |place: &Place, layer: &AnyLayer| {
        (0..600).any(|_| {
            let told =
                place.record.told().into_iter().any(
                    |told| matches!(told, Told::Pinned { of, whole: true, .. } if of == *layer),
                );
            if !told {
                std::thread::sleep(Duration::from_millis(50));
            }
            told
        })
    };
    {
        let keeper = place.worker("worker-1");
        keeper.pin(&[written.clone(), empty.clone()]);
        assert!(pinned_whole(&place, &written) && pinned_whole(&place, &empty));
        let _ = keeper.stop();
    }
    place.record.put("v", 16 * MIB, &["v-0"], Some("v-2"), None);
    let keeper = place.worker("worker-1");
    keeper.pin(&[written.clone(), empty.clone()]);
    assert!(
        keeper.unchain(&volume, &[LayerName::from("v-0")]).is_err(),
        "a pinned layer that holds something is not unchained"
    );
    assert!(keeper.is_pinned(&LayerName::from("v-0")), "its pin is kept");
    assert!(
        keeper.is_pinned(&LayerName::from("v-1")),
        "nothing else changed"
    );
    keeper
        .unchain(&volume, &[LayerName::from("v-1")])
        .expect("unchain the empty one");
    assert!(
        !keeper.is_pinned(&LayerName::from("v-1")),
        "the empty one is unpinned"
    );
    assert!(
        keeper.is_pinned(&LayerName::from("v-0")),
        "the other keeps its pin"
    );
    let _ = keeper.stop();
    let _ = source.stop();
}

/// A write that waits behind the log's bound in the pool (a pool that holds
/// what is pushed to it, so the log comes over its bound) waits no more once
/// the session it was asked in has ended, and is not appended.
#[test]
fn a_write_waiting_behind_the_bound_whose_session_ends_is_not_written() {
    let place = Place::small();
    let size = 32 * MIB;
    place
        .record
        .put("v", size, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(size);
    let since = Instant::now();
    let mut round = 0u64;
    while !stats(&engine, "v-0").throttled {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the log comes over its bound: {:?}",
            stats(&engine, "v-0")
        );
        model.write(&disk, (round % 16) * MIB, &pattern(round + 1, MIB as usize));
        round += 1;
    }
    let before = stats(&engine, "v-0");
    assert_eq!(before.room_wanted, 0, "no write waits for room");
    let ended = Arc::new(AtomicBool::new(false));
    let (done, written) = std::sync::mpsc::channel();
    let writing = {
        let disk = Arc::clone(&disk);
        let ended = Arc::clone(&ended);
        thread::spawn(move || {
            let _serving = virtax_storage::engine::serving::Serving::begin(ended);
            let _ = done.send(disk.write(16 * MIB, &pattern(99, MIB as usize)));
        })
    };
    assert!(
        written.recv_timeout(Duration::from_millis(500)).is_err(),
        "a write waits behind the bound"
    );
    ended.store(true, Ordering::Release);
    assert!(
        matches!(
            written
                .recv_timeout(Duration::from_secs(1))
                .expect("the write waits no more"),
            Err(DiskError::Ended(_))
        ),
        "the write whose session ended is not written"
    );
    writing.join().expect("the writer");
    assert_eq!(stats(&engine, "v-0").end, before.end, "nothing is appended");
    gated.let_go();
    model.check(&disk);
    drop(disk);
    let _ = engine.stop();
}

/// A stop that waits for less than a thread takes leaves it to a later one:
/// a stop after it waits for that thread too, and says every thread ended
/// only once it has, never while it still writes.
#[test]
fn a_stop_after_one_that_left_a_thread_waits_for_it_and_says_so_only_once_it_ended() {
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(8 * MIB);
    scribble(&mut model, &disk, 81, 12);
    disk.flush().expect("a flush");
    drop(disk);
    let since = Instant::now();
    while gated.holds() == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the push waits on the pool"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !engine.stop_within(Duration::ZERO),
        "the push waits on the pool: it has not ended"
    );
    assert!(
        !engine.stop_within(Duration::from_millis(200)),
        "a stop after it waits for the push too, which has not ended"
    );
    gated.fail();
    assert!(engine.stop(), "the push ended once the pool answered");
}

/// A storage server's engine halted at once and joined, started again over
/// the same disk, written on and frozen: the layer reads as written on its
/// writer and on another worker. A halt leaves its threads to the stop after
/// it, which waits for them, so no two engines ever write the disk at once.
#[test]
fn a_disk_halted_joined_and_started_again_reads_as_written_everywhere() {
    for round in [7u64, 15, 7, 15] {
        let place = Place::small();
        let size = 32 * MIB;
        let volume = VolumeName::from("v");
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-0"));
        let mut model = Model::new(size);
        {
            let engine = place.worker("worker-0");
            let disk = engine.warm(&volume).expect("warm");
            scribble(&mut model, &disk, 1000 + round, 100);
            disk.flush().expect("a flush");
            let _ = engine.stop_within(Duration::ZERO);
            drop(disk);
            assert!(engine.stop(), "every thread of the halted engine ended");
        }
        let engine = place.worker("worker-0");
        let disk = engine.warm(&volume).expect("warm again");
        scribble(&mut model, &disk, 2000 + round, 100);
        disk.flush().expect("a flush");
        engine
            .freeze(&volume, LayerName::from("v-1"))
            .expect("a freeze");
        place
            .record
            .put("v", size, &["v-0"], Some("v-1"), Some("worker-0"));
        let since = Instant::now();
        while !place.record.whole(&AnyLayer::Disk(LayerName::from("v-0"))) {
            assert!(
                since.elapsed() < Duration::from_secs(60),
                "v-0 is told whole"
            );
            thread::sleep(Duration::from_millis(10));
        }
        model.check(&disk);
        drop(disk);
        let _ = engine.stop();
        place
            .record
            .put("elsewhere", size, &["v-0"], Some("e-0"), Some("worker-1"));
        let other = place.worker("worker-1");
        model.check(&other.warm(&VolumeName::from("elsewhere")).expect("warm"));
        let _ = other.stop();
    }
}

/// An engine let go of after a stop that gave up on a thread held in the
/// pool goes at once: its drop joins what has ended and does not wait the
/// stop's bound again.
#[test]
fn an_engine_let_go_of_after_a_stop_that_gave_up_goes_at_once() {
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(8 * MIB);
    scribble(&mut model, &disk, 83, 12);
    disk.flush().expect("a flush");
    drop(disk);
    let since = Instant::now();
    while gated.holds() == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the push waits on the pool"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !engine.stop_within(Duration::from_millis(200)),
        "the push waits on the pool: it has not ended"
    );
    let since = Instant::now();
    drop(engine);
    let took = since.elapsed();
    gated.fail();
    assert!(
        took < Duration::from_secs(1),
        "the engine went at once, not after the stop's bound again: {took:?}"
    );
}

/// Two stops at once: the second waits its turn, and says every thread
/// ended only if the one the first gave up on has, never while it works on.
#[test]
fn a_second_stop_at_once_says_no_thread_ended_while_the_first_waits_for_one() {
    let place = Place::small();
    place
        .record
        .put("v", 8 * MIB, &[], Some("v-0"), Some("worker-0"));
    let gated = Arc::new(WritesHeld::new(place.base()));
    let engine = place.worker_on("worker-0", Arc::clone(&gated) as Arc<dyn PoolIo>);
    let disk = engine.warm(&VolumeName::from("v")).expect("warm");
    let mut model = Model::new(8 * MIB);
    scribble(&mut model, &disk, 85, 12);
    disk.flush().expect("a flush");
    drop(disk);
    let since = Instant::now();
    while gated.holds() == 0 {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "the push waits on the pool"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let first = {
        let engine = Arc::clone(&engine);
        thread::spawn(move || engine.stop_within(Duration::from_millis(500)))
    };
    thread::sleep(Duration::from_millis(100));
    let second = engine.stop_within(Duration::ZERO);
    assert!(
        !first.join().expect("the first stop"),
        "the push has not ended"
    );
    assert!(!second, "the second stop: the push has not ended");
    gated.fail();
    assert!(engine.stop(), "the push ended once the pool answered");
}

/// A bench, by hand: writes that never wait for room, 8 threads of 4 KiB
/// writes for 5 s at a pool with room, appended together as they meet a
/// held log. Says the writes a second and how many met the log held.
#[test]
#[ignore = "a bench, run by hand"]
fn small_writes_that_meet_at_the_log_and_never_wait_for_room() {
    const THREADS: u64 = 8;
    const EACH: usize = 4 << 10;
    let place = Place::new(256 * 4 * MIB, 4 * MIB, 2 * MIB);
    place
        .record
        .put("v", 64 * MIB, &[], Some("v-0"), Some("worker-0"));
    let source = place.worker("worker-0");
    let disk = source.warm(&VolumeName::from("v")).expect("warm");
    let started = Instant::now();
    let writes: u64 = thread::scope(|scope| {
        let all: Vec<_> = (0..THREADS)
            .map(|index| {
                let disk = &disk;
                scope.spawn(move || {
                    let data = vec![index as u8 + 1; EACH];
                    let mut seed = index + 1;
                    let mut done = 0u64;
                    while started.elapsed() < Duration::from_secs(5) {
                        seed = seed
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        let at = (seed >> 20) % (64 * MIB / EACH as u64) * EACH as u64;
                        disk.write(at, &data).expect("a write");
                        done += 1;
                    }
                    done
                })
            })
            .collect();
        all.into_iter()
            .map(|one| one.join().expect("a writer"))
            .sum()
    });
    let took = started.elapsed().as_secs_f64();
    eprintln!(
        "BENCH small writes, {THREADS} threads of {EACH} B: {:.0} writes/s, {:.1} MB/s",
        writes as f64 / took,
        writes as f64 * EACH as f64 / took / 1e6
    );
    let _ = source.stop();
}

/// A piece of a live layer's log pushed before a restart holds its bytes
/// when what the restart left unpushed is pushed into it after, though the
/// bucket reads it missing once then: read from the pool on another worker,
/// the volume is whole. On a bucket held in memory, appending and not.
#[test]
fn a_piece_pushed_before_a_restart_keeps_its_bytes_when_the_push_goes_on_in_it() {
    for appending in [false, true] {
        let (place, objects) = Place::small_on_memory(appending);
        let mut model = Model::new(8 * MIB);
        open_on(&place, "worker-0");
        let first = pattern(1, 64 * 1024);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        model.write(&disk, 0, &first);
        disk.flush().expect("a flush");
        settle(&engine);
        // Kept on this worker's disk alone: the pool is out of reach until
        // the worker stops.
        place.set_broken(true);
        model.write(&disk, 64 * 1024, &pattern(2, 64 * 1024));
        disk.flush().expect("a flush, kept on this worker's disk");
        let _ = engine.stop();
        place.set_broken(false);
        drop(disk);
        drop(engine);
        // The piece of the log the first write went into, by what it holds:
        // its HEAD finds it missing once after the restart.
        let tail = objects
            .keys()
            .into_iter()
            .find(|key| {
                objects
                    .piece(key)
                    .is_some_and(|piece| piece.windows(4096).any(|window| window == &first[..4096]))
            })
            .expect("the log's piece with the first write");
        objects.missing_heads_next_at(&tail, 1);
        let engine = place.worker("worker-0");
        let disk = engine
            .warm(&VolumeName::from("v"))
            .expect("warm after a restart");
        model.check(&disk);
        settle(&engine);
        let _ = engine.stop();
        drop(disk);
        drop(engine);
        open_on(&place, "worker-1");
        let other = place.worker("worker-1");
        model.check(
            &other
                .warm(&VolumeName::from("v"))
                .expect("warm on worker-1, read from the pool"),
        );
    }
}

/// A checkpoint written after a restart into a slot written before it, the
/// slot's first piece found missing once by its HEAD: the slot keeps its
/// header, and an open from the pool on another worker reads the layer from
/// that newest checkpoint, whole. On a bucket held in memory, appending and
/// not.
#[test]
fn a_checkpoint_written_after_a_restart_keeps_its_slot_s_header() {
    for appending in [false, true] {
        let (place, objects) = Place::small_on_memory(appending);
        let size = 32 * MIB;
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-0"));
        let mut model = Model::new(size);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        // Two checkpoints: both slots hold one.
        for seed in [41, 42, 43] {
            scribble(&mut model, &disk, seed, 600);
            disk.flush().expect("a flush");
            settle(&engine);
        }
        let _ = engine.stop();
        // As the stop left it: a stop may write one more.
        let before = stats(&engine, "v-0").checkpoint;
        drop(disk);
        drop(engine);
        // After the restart, every object there finds its next HEAD missing.
        for key in objects.keys() {
            objects.missing_heads_next_at(&key, 1);
        }
        let engine = place.worker("worker-0");
        let disk = engine
            .warm(&VolumeName::from("v"))
            .expect("warm after a restart");
        for seed in [44, 45] {
            scribble(&mut model, &disk, seed, 600);
            disk.flush().expect("a flush");
            settle(&engine);
        }
        let _ = engine.stop();
        let newest = stats(&engine, "v-0").checkpoint;
        assert!(
            newest > before,
            "a checkpoint after the restart: {newest} {before}"
        );
        drop(disk);
        drop(engine);
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-1"));
        let other = place.worker("worker-1");
        let disk = other
            .warm(&VolumeName::from("v"))
            .expect("warm on worker-1, read from the pool");
        assert_eq!(
            stats(&other, "v-0").replayed_from,
            newest,
            "read from the newest checkpoint (appending: {appending})"
        );
        model.check(&disk);
    }
}

/// A segment the record holds for a layer whose header reads absent at the
/// layer's open (the bucket answering no object a while) is read again
/// within the pool's patience, never taken as a stray: the writes left
/// unpushed at a restart reach the pool, and another worker reading the
/// volume from it has them.
#[test]
fn a_held_segment_whose_header_reads_absent_at_an_open_is_read_again() {
    for appending in [false, true] {
        let (place, objects) = Place::small_on_memory(appending);
        let mut model = Model::new(8 * MIB);
        open_on(&place, "worker-0");
        let first = pattern(1, 64 * 1024);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        model.write(&disk, 0, &first);
        disk.flush().expect("a flush");
        settle(&engine);
        place.set_broken(true);
        model.write(&disk, 64 * 1024, &pattern(2, 64 * 1024));
        disk.flush().expect("a flush, kept on this worker's disk");
        let _ = engine.stop();
        place.set_broken(false);
        drop(disk);
        drop(engine);
        // The log's segment with the first write, by what it holds: its first
        // two reads at the reopen find no object.
        let tail = objects
            .keys()
            .into_iter()
            .find(|key| {
                objects
                    .piece(key)
                    .is_some_and(|piece| piece.windows(4096).any(|window| window == &first[..4096]))
            })
            .expect("the log's piece with the first write");
        objects.missing_reads_next_at(&tail, 2);
        let engine = place.worker("worker-0");
        let disk = engine
            .warm(&VolumeName::from("v"))
            .expect("warm after a restart");
        model.check(&disk);
        settle(&engine);
        let _ = engine.stop();
        drop(disk);
        drop(engine);
        open_on(&place, "worker-1");
        let other = place.worker("worker-1");
        model.check(
            &other
                .warm(&VolumeName::from("v"))
                .expect("warm on worker-1, read from the pool"),
        );
    }
}

/// A segment the record has sealed for a layer whose header is not in the
/// pool after the pool's patience fails the layer's open: it was written
/// whole, and is never taken as one with nothing in it.
#[test]
fn a_sealed_segment_with_no_header_in_the_pool_fails_the_open() {
    for appending in [false, true] {
        let (place, objects) = Place::small_on_memory(appending);
        let size = 8 * MIB;
        place.record.put("v", size, &[], Some("v-0"), None);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        let first = pattern(5, 64 * 1024);
        disk.write(0, &first).expect("a write");
        disk.flush().expect("a flush");
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        let _ = engine.stop();
        drop(disk);
        drop(engine);
        let header = objects
            .keys()
            .into_iter()
            .find(|key| {
                objects
                    .piece(key)
                    .is_some_and(|piece| piece.windows(4096).any(|window| window == &first[..4096]))
            })
            .expect("the frozen log's piece with the write");
        objects.delete_now(&header);
        place.record.put("frozen", size, &["v-0"], None, None);
        let other = place.worker("worker-1");
        let Err(refused) = other.warm(&VolumeName::from("frozen")) else {
            panic!("a sealed segment with no header is taken as empty");
        };
        assert!(
            refused.to_string().contains("has no header in the pool"),
            "it says why: {refused}"
        );
    }
}

/// A segment the record holds for a layer here whose header reads as never
/// written while a batch of the layer stands behind it fails the open: it
/// is never taken as one with nothing in it. On a bucket held in memory,
/// appending and not.
#[test]
fn a_held_segment_with_no_header_but_a_batch_behind_it_fails_the_open() {
    for appending in [false, true] {
        let (place, objects) = Place::small_on_memory(appending);
        open_on(&place, "worker-0");
        let data = pattern(9, 64 * 1024);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        disk.write(0, &data).expect("a write");
        disk.flush().expect("a flush");
        settle(&engine);
        let _ = engine.stop();
        drop(disk);
        drop(engine);
        let key = objects
            .keys()
            .into_iter()
            .find(|key| {
                objects.piece(key).is_some_and(|piece| {
                    piece.starts_with(b"VXSG")
                        && piece.windows(4096).any(|window| window == &data[..4096])
                })
            })
            .expect("the log's first piece, its header and the write");
        let mut piece = objects.piece(&key).expect("the piece").to_vec();
        piece[..4096].fill(0);
        objects.put_piece(&key, &piece);
        let engine = place.worker("worker-0");
        let Err(refused) = engine.warm(&VolumeName::from("v")) else {
            panic!("a held segment with a batch behind its missing header is taken as empty");
        };
        assert!(
            refused
                .to_string()
                .contains("though what stands behind it is this layer's"),
            "it says why: {refused}"
        );
    }
}

/// A frozen layer read on a worker that has none of it, a piece of its log
/// found missing once by the read that fetches it: the read gets what the
/// layer holds once the piece is there, never zeros. On a bucket held in
/// memory, appending and not.
#[test]
fn a_read_of_a_frozen_layer_never_takes_a_piece_found_missing_as_zeros() {
    for appending in [false, true] {
        let (place, objects) = Place::small_on_memory(appending);
        let size = 8 * MIB;
        place.record.put("v", size, &[], Some("v-0"), None);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        let data = pattern(7, (3 * MIB) as usize);
        disk.write(0, &data).expect("a write");
        disk.flush().expect("a flush");
        engine
            .freeze(&VolumeName::from("v"), LayerName::from("v-1"))
            .expect("freeze");
        settle(&engine);
        let _ = engine.stop();
        drop(disk);
        drop(engine);
        let at = 2 * MIB as usize;
        let piece = objects
            .keys()
            .into_iter()
            .find(|key| {
                objects.piece(key).is_some_and(|piece| {
                    piece
                        .windows(4096)
                        .any(|window| window == &data[at..at + 4096])
                })
            })
            .expect("the log's piece with those bytes");
        place.record.put("frozen", size, &["v-0"], None, None);
        let other = place.worker("worker-1");
        let frozen = other
            .warm(&VolumeName::from("frozen"))
            .expect("warm the frozen volume");
        objects.missing_reads_next_at(&piece, 1);
        let mut read = vec![0; 4096];
        frozen.read(at as u64, &mut read).expect("a read");
        assert!(
            read == data[at..at + 4096],
            "the layer's bytes, not zeros (appending: {appending})"
        );
    }
}

/// The checkpoint slots in `objects`, by the first piece of each slot's
/// segment: its key and the log's end its head names.
fn checkpoint_heads(objects: &virtax_storage::bucket::MemoryObjects) -> Vec<(String, u64)> {
    objects
        .keys()
        .into_iter()
        .filter_map(|key| {
            let piece = objects.piece(&key)?;
            let head = piece.get(4096..4096 + 24)?;
            (piece.starts_with(b"VXSG") && piece[6] == 5 && head.starts_with(b"VXMP")).then(|| {
                (
                    key,
                    u64::from_le_bytes(head[16..24].try_into().expect("8 bytes")),
                )
            })
        })
        .collect()
}

/// A checkpoint cut before its body's last piece was made safe (its head in
/// the pool, a later piece of its body never put): no checkpoint is taken
/// from that slot, and the layer opens from the other one, whole. On a
/// bucket held in memory, appending and not.
#[test]
fn a_checkpoint_whose_body_was_never_put_whole_gives_way_to_the_other_slot() {
    for appending in [false, true] {
        let (place, objects) = Place::on_memory_of(256 * 1024, appending);
        let size = 32 * MIB;
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-0"));
        let mut model = Model::new(size);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        // Writes apart from each other, each its own extent: a checkpoint's
        // body longer than a piece.
        for round in 0..3u64 {
            for index in 0..3000u64 {
                model.write(
                    &disk,
                    (index * 2 + round % 2) * 4096,
                    &pattern(round * 3000 + index, 4096),
                );
            }
            disk.flush().expect("a flush");
            settle(&engine);
        }
        let _ = engine.stop();
        drop(disk);
        drop(engine);
        let mut heads = checkpoint_heads(&objects);
        heads.sort_by_key(|(_, at)| *at);
        assert!(heads.len() >= 2, "both slots hold a checkpoint: {heads:?}");
        let (newest, newest_at) = heads.last().cloned().expect("the newest");
        let older_at = heads[heads.len() - 2].1;
        let body = format!(
            "{}01",
            newest.strip_suffix("00").expect("a segment's first piece")
        );
        assert!(
            objects.piece(&body).is_some(),
            "its body reaches a second piece: {body}"
        );
        objects.delete_now(&body);
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-1"));
        let other = place.worker("worker-1");
        let disk = other
            .warm(&VolumeName::from("v"))
            .expect("opened from the other slot");
        let found = stats(&other, "v-0");
        assert_eq!(
            found.replayed_from, older_at,
            "replayed from the older checkpoint, not {newest_at} (appending: {appending})"
        );
        model.check(&disk);
    }
}

/// A segment held for a layer here whose first piece the bucket hides (its
/// header and what follows it) while this worker's copy shows it pushed:
/// the open fails and says why, and the place is never taken as a stray. On
/// a bucket held in memory, appending and not.
#[test]
fn a_held_segment_this_worker_pushed_is_never_a_stray_while_hidden() {
    for appending in [false, true] {
        let (place, objects) = Place::small_on_memory(appending);
        open_on(&place, "worker-0");
        let data = pattern(11, 64 * 1024);
        let engine = place.worker("worker-0");
        let disk = engine.warm(&VolumeName::from("v")).expect("warm");
        disk.write(0, &data).expect("a write");
        disk.flush().expect("a flush");
        settle(&engine);
        let _ = engine.stop();
        drop(disk);
        drop(engine);
        let first = objects
            .keys()
            .into_iter()
            .find(|key| {
                objects.piece(key).is_some_and(|piece| {
                    piece.starts_with(b"VXSG")
                        && piece.windows(4096).any(|window| window == &data[..4096])
                })
            })
            .expect("the log's first piece");
        objects.delete_now(&first);
        let engine = place.worker("worker-0");
        let Err(refused) = engine.warm(&VolumeName::from("v")) else {
            panic!("a held segment this worker pushed is taken as a stray while hidden");
        };
        assert!(
            refused.to_string().contains("though this worker pushed it"),
            "it says why: {refused}"
        );
    }
}

/// The checkpoint slots of `v-0` in the record's places: where each lies in
/// the pool and the log's end its head names.
fn slot_heads(place: &Place) -> Vec<(u64, u64)> {
    let segments: Vec<u64> = {
        let state = place.record.state.lock().expect("record");
        let layer = AnyLayer::Disk(LayerName::from("v-0"));
        state
            .segments
            .iter()
            .filter(|segment| segment.layer() == Some(&layer))
            .map(|segment| segment.at)
            .collect()
    };
    segments
        .into_iter()
        .filter_map(|at| {
            let mut block = vec![0; 2 * 4096];
            place.base().read(at, &mut block).ok()?;
            let head = &block[4096..4096 + 24];
            (block.starts_with(b"VXSG") && block[6] == 5 && head.starts_with(b"VXMP")).then(|| {
                (
                    at,
                    u64::from_le_bytes(head[16..24].try_into().expect("8 bytes")),
                )
            })
        })
        .collect()
}

/// Takes checkpoint turns of `volume`'s live layer until its checkpoint has
/// moved: a turn a pool's least time apart holds back is written at a later
/// turn, the checkpoints held otherwise.
fn checkpointed(engine: &Engine, volume: &VolumeName) {
    let before = stats(engine, "v-0").checkpoint;
    let since = Instant::now();
    loop {
        assert!(engine.checkpoint_turn(volume), "a live layer to checkpoint");
        settle(engine);
        if stats(engine, "v-0").checkpoint != before {
            return;
        }
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "a checkpoint is written within a minute"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

/// Both slots holding a checkpoint, the log written past the older one and
/// written over before the newer one, and what the newer one frees given
/// back: the newer slot's body not whole (a write of it cut), the layer is
/// opened from the older slot on another worker and reads as written. The
/// older slot's replay finds every segment it reads. On a bucket held in
/// memory, appending and not, and on the file pool.
#[test]
fn the_older_slot_replays_whole_after_the_newer_one_gave_back_what_it_freed() {
    older_slot_replays_whole(false);
}

/// As above, the newest checkpoint never copied into the other slot (that
/// write refused or failed, as at a full pool), so the older slot stays a
/// checkpoint behind the newer when what it freed is given back: the open
/// from the older slot still finds every segment its replay reads.
#[test]
fn the_older_slot_a_checkpoint_behind_replays_whole_after_a_give_back() {
    older_slot_replays_whole(true);
}

fn older_slot_replays_whole(copies_held: bool) {
    const WRITE: usize = 120 * 1024;
    for pool in ["file", "plain", "appending"] {
        let (place, objects) = match pool {
            // A file pool whatever VIRTAX_TEST_POOL says.
            "file" => {
                let mut place = Place::new(512 * MIB, 256 * 1024, 128 * 1024);
                place.bucket = None;
                place.tally = None;
                (place, None)
            }
            appending => {
                let (place, objects) = Place::on_memory_of(256 * 1024, appending == "appending");
                (place, Some(objects))
            }
        };
        let size = 32 * MIB;
        let volume = VolumeName::from("v");
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-0"));
        let mut model = Model::new(size);
        let engine = place.worker("worker-0");
        engine.hold_copies(copies_held);
        engine.hold_checkpoints(true);
        let disk = engine.warm(&volume).expect("warm");
        // Two writes fill a segment of 256 KiB; four, past a checkpoint's
        // least gap. Each checkpoint is taken here, where the test puts it.
        let mut writes = |at: u64, seed: u64, count: u64| {
            for index in 0..count {
                model.write(
                    &disk,
                    at + index * WRITE as u64,
                    &pattern(seed + index, WRITE),
                );
            }
            disk.flush().expect("a flush");
            settle(&engine);
        };
        writes(0, 1, 4);
        checkpointed(&engine, &volume);
        // Written over: below the older checkpoint, dead by the time of
        // both slots, what the give-back below may take.
        writes(0, 10, 4);
        checkpointed(&engine, &volume);
        settle(&engine);
        let older = stats(&engine, "v-0").checkpoint;
        // Past the older checkpoint: a segment's worth, then written over,
        // then the newer checkpoint, whose map no longer reaches it.
        writes(2 * MIB, 20, 2);
        writes(2 * MIB, 30, 2);
        writes(3 * MIB, 40, 2);
        checkpointed(&engine, &volume);
        settle(&engine);
        let newer = stats(&engine, "v-0").checkpoint;
        assert!(newer > older, "a newer checkpoint ({pool})");
        assert!(engine.give_back_turn(&volume));
        let given_back = stats(&engine, "v-0").given_back;
        assert!(
            !given_back.is_empty(),
            "the give-back gave something back ({pool})"
        );
        drop(disk);
        let _ = engine.stop();
        drop(engine);
        // The newer slot's body not whole, as a write of it cut there.
        let mut heads = slot_heads(&place);
        heads.sort_by_key(|(_, end)| *end);
        assert!(heads.len() >= 2, "both slots hold a checkpoint: {heads:?}");
        let older_end = heads[heads.len() - 2].1;
        // Nothing went back that either slot's replay reads: all of it lies
        // below the older slot's start (both slots' once the newest is
        // copied into the other).
        let below = u32::try_from(older_end / (256 * 1024)).expect("an ordinal");
        assert!(
            given_back.iter().all(|ordinal| *ordinal < below),
            "all it gave back lies below the older slot's start, segment {below} ({pool}): {given_back:?}"
        );
        let (newest_at, _) = *heads.last().expect("the newest");
        // Its body's first block zeroed where the bucket keeps it, or in the
        // file pool's file.
        match &objects {
            Some(objects) => {
                let (key, _) = checkpoint_heads(objects)
                    .into_iter()
                    .max_by_key(|(_, end)| *end)
                    .expect("the newest slot's first piece");
                let mut piece = objects.piece(&key).expect("its piece").to_vec();
                piece[2 * 4096..3 * 4096].fill(0);
                objects.put_piece(&key, piece);
            }
            None => {
                place
                    .base()
                    .write(newest_at + 2 * 4096, &vec![0; 4096])
                    .expect("zeroed");
                place.base().flush().expect("flushed");
            }
        }
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-1"));
        let other = place.worker("worker-1");
        other.asking_again_at_most(Duration::from_secs(1));
        let disk = other
            .warm(&volume)
            .unwrap_or_else(|error| panic!("opened from the other slot ({pool}): {error}"));
        assert_eq!(
            stats(&other, "v-0").replayed_from,
            older_end,
            "replayed from the older checkpoint ({pool})"
        );
        model.check(&disk);
        drop(disk);
        let _ = other.stop();
    }
}

/// The newest checkpoint copied into the other slot (something dead lay
/// between the two): both slots begin where it does, and either one cut
/// (its body zeroed) leaves the other, the same checkpoint, to open from on
/// another worker, reading as written. On a bucket held in memory and on
/// the file pool.
#[test]
fn a_checkpoint_copied_into_the_other_slot_opens_from_either() {
    const WRITE: usize = 120 * 1024;
    for (pool, cut) in [("file", 0usize), ("file", 1), ("plain", 0), ("plain", 1)] {
        let (place, objects) = match pool {
            "file" => {
                let mut place = Place::new(512 * MIB, 256 * 1024, 128 * 1024);
                place.bucket = None;
                place.tally = None;
                (place, None)
            }
            _ => {
                let (place, objects) = Place::on_memory_of(256 * 1024, false);
                (place, Some(objects))
            }
        };
        let size = 32 * MIB;
        let volume = VolumeName::from("v");
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-0"));
        let mut model = Model::new(size);
        let engine = place.worker("worker-0");
        engine.hold_checkpoints(true);
        let disk = engine.warm(&volume).expect("warm");
        let mut writes = |at: u64, seed: u64, count: u64| {
            for index in 0..count {
                model.write(
                    &disk,
                    at + index * WRITE as u64,
                    &pattern(seed + index, WRITE),
                );
            }
            disk.flush().expect("a flush");
            settle(&engine);
        };
        writes(0, 1, 4);
        checkpointed(&engine, &volume);
        // Written over past the first checkpoint, then the second: dead
        // between the slots, so the second is copied into the other slot.
        writes(0, 10, 4);
        writes(MIB, 20, 4);
        checkpointed(&engine, &volume);
        let since = Instant::now();
        while stats(&engine, "v-0").slot_copies == 0 {
            assert!(engine.checkpoint_turn(&volume));
            assert!(
                since.elapsed() < Duration::from_secs(30),
                "the newest is copied ({pool})"
            );
            thread::sleep(Duration::from_millis(50));
        }
        let end = stats(&engine, "v-0").checkpoint;
        drop(disk);
        let _ = engine.stop();
        drop(engine);
        let mut heads = slot_heads(&place);
        heads.sort();
        assert!(
            heads.len() == 2 && heads.iter().all(|(_, at)| *at == end),
            "both slots hold the newest checkpoint ({pool}): {heads:?}"
        );
        let (cut_at, _) = heads[cut];
        match &objects {
            Some(objects) => {
                let segment = 256 * 1024u64;
                let key = format!("test/pool-a/{:08x}/00", cut_at / segment);
                let mut piece = objects.piece(&key).expect("its piece").to_vec();
                piece[2 * 4096..3 * 4096].fill(0);
                objects.put_piece(&key, piece);
            }
            None => {
                place
                    .base()
                    .write(cut_at + 2 * 4096, &vec![0; 4096])
                    .expect("zeroed");
                place.base().flush().expect("flushed");
            }
        }
        place
            .record
            .put("v", size, &[], Some("v-0"), Some("worker-1"));
        let other = place.worker("worker-1");
        other.asking_again_at_most(Duration::from_secs(1));
        let disk = other.warm(&volume).unwrap_or_else(|error| {
            panic!("opened from the other slot ({pool}, cut {cut}): {error}")
        });
        assert_eq!(
            stats(&other, "v-0").replayed_from,
            end,
            "replayed from the same checkpoint ({pool}, cut {cut})"
        );
        model.check(&disk);
        drop(disk);
        let _ = other.stop();
    }
}

/// A save of a layer of memory that fails part way leaves nothing of its
/// own to be put by a later flush: its places, given to another layer that
/// writes there, keep that layer's bytes when the worker's pool flushes for
/// a write of its own, and the flush is not refused. On a bucket held in
/// memory, appending and not.
#[test]
fn a_failed_save_leaves_nothing_a_later_flush_puts_in_its_places() {
    for appending in [false, true] {
        let (place, _objects) = Place::small_on_memory(appending);
        let size = 32 * MIB;
        let memory = pattern(41, size as usize);
        let pages = vec![Pages {
            from: Bytes(0),
            size: Bytes(size),
        }];
        let layer = MemoryLayerName::try_from("point-1").expect("a name");
        let any = AnyLayer::Memory(layer.clone());
        place
            .record
            .put("w", 8 * MIB, &[], Some("w-0"), Some("worker-0"));
        let engine = place.worker("worker-0");
        let failing = Source {
            pages,
            memory,
            fail_after: Some(16 * MIB),
            reads: AtomicU64::new(0),
        };
        assert!(
            engine.save_memory(&layer, &failing).is_err(),
            "the save fails part way"
        );
        // The cut save's places are another layer's now, which writes there.
        let other = AnyLayer::Memory(MemoryLayerName::try_from("other").expect("a name"));
        let taken: Vec<u64> = {
            let mut state = place.record.state.lock().expect("record");
            state
                .segments
                .iter_mut()
                .filter(|segment| segment.layer() == Some(&any))
                .map(|segment| {
                    segment.usage = Use::Held {
                        by: NodeName::from("worker-9"),
                        layer: other.clone(),
                    };
                    segment.at
                })
                .collect()
        };
        assert!(!taken.is_empty(), "the cut save held places");
        let theirs = vec![0x5a; 4096];
        for at in &taken {
            place.pool_write(at + 4096, &theirs);
        }
        // A write of the worker's own, and its flush: the pool puts whatever
        // it holds unflushed.
        let disk = engine.warm(&VolumeName::from("w")).expect("warm");
        disk.write(0, &pattern(5, 64 * 1024)).expect("a write");
        disk.flush().unwrap_or_else(|error| {
            panic!("the flush is not refused (appending: {appending}): {error}")
        });
        settle(&engine);
        for at in &taken {
            let mut there = vec![0; theirs.len()];
            place.pool_read(at + 4096, &mut there);
            assert!(
                there == theirs,
                "the other layer's bytes at {at} (appending: {appending})"
            );
        }
        let _ = engine.stop();
    }
}
