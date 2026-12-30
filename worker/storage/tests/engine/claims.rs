use super::*;

use virtax_storage::engine::{BLOCK, SegmentHeader, SegmentKind};

const SIZE: u64 = 16 * MIB;

/// Where the header of `layer`'s stream of `kind` begins in the pool's file:
/// after the header of its first segment.
fn stream_head(place: &Place, layer: &AnyLayer, kind: SegmentKind) -> u64 {
    place
        .record
        .places_of(layer)
        .into_iter()
        .find_map(|(_, at)| {
            let mut block = vec![0; BLOCK];
            place.pool_read(at, &mut block);
            let header = SegmentHeader::decode(&block).ok()?;
            (header.kind == kind && header.ordinal == 0).then_some(at + BLOCK as u64)
        })
        .expect("the stream's first segment")
}

/// Writes `bytes` at `from` of `layer`'s stream of `kind`, segment by
/// segment as the stream lies in the pool's file.
fn stream_written(place: &Place, layer: &AnyLayer, kind: SegmentKind, from: u64, bytes: &[u8]) {
    let room = place.segment - BLOCK as u64;
    let mut at_of = std::collections::BTreeMap::new();
    for (_, at) in place.record.places_of(layer) {
        let mut block = vec![0; BLOCK];
        place.pool_read(at, &mut block);
        if let Ok(header) = SegmentHeader::decode(&block)
            && header.kind == kind
        {
            at_of.insert(header.ordinal, at);
        }
    }
    let mut done = 0;
    while done < bytes.len() {
        let at = from + done as u64;
        let ordinal = u32::try_from(at / room).expect("an ordinal");
        let step =
            usize::try_from((room - at % room).min((bytes.len() - done) as u64)).expect("a length");
        place.pool_write(
            at_of[&ordinal] + BLOCK as u64 + at % room,
            &bytes[done..done + step],
        );
        done += step;
    }
}

/// Writes the stream's header at `at` over, as `claim` has it, sealed again
/// as a storage server seals it.
fn claimed(place: &Place, at: u64, claim: impl FnOnce(&mut [u8])) {
    let mut head = vec![0; BLOCK];
    place.pool_read(at, &mut head);
    claim(&mut head);
    let sum = crc32c::crc32c(&head[..BLOCK - 4]);
    head[BLOCK - 4..].copy_from_slice(&sum.to_le_bytes());
    place.pool_write(at, &head);
}

/// A map header that says its layer has 2^40 extents (24 TiB of map) is read
/// only as far as its places in the pool hold: its disk is not opened, and
/// the storage server goes on serving every other disk.
#[test]
fn a_frozen_layers_map_is_read_only_as_far_as_its_places_hold() {
    let place = Place::small();
    let volume = VolumeName::from("v");
    place.record.put("v", SIZE, &[], Some("v-0"), None);
    let engine = place.worker("worker-0");
    let disk = engine.warm(&volume).expect("warm");
    let mut model = Model::new(SIZE);
    scribble(&mut model, &disk, 61, 300);
    disk.flush().expect("a flush");
    engine
        .freeze(&volume, LayerName::from("v-1"))
        .expect("freeze");
    place.record.put("v", SIZE, &["v-0"], Some("v-1"), None);
    settle(&engine);
    drop(disk);
    engine.drop_volume(&volume).expect("drop");
    let _ = engine.stop();
    let at = stream_head(
        &place,
        &AnyLayer::Disk(LayerName::from("v-0")),
        SegmentKind::Map,
    );
    claimed(&place, at, |head| {
        head[32..40].copy_from_slice(&(1u64 << 40).to_le_bytes());
    });
    let again = place.worker("worker-1");
    place.record.put("c", SIZE, &["v-0"], Some("c-0"), None);
    let refused = again.warm(&VolumeName::from("c"));
    assert!(
        matches!(refused, Err(EngineError::NotWhole(_))),
        "a disk over a map that claims more than its places hold waits, said not whole: {:?}",
        refused.err()
    );
    place.record.put("n", SIZE, &[], Some("n-0"), None);
    let other = again
        .warm(&VolumeName::from("n"))
        .expect("every other disk is served");
    let mut fresh = Model::new(SIZE);
    scribble(&mut fresh, &other, 7, 20);
    fresh.check(&other);
    drop(other);
    let _ = again.stop();
}

fn saved(engine: &Engine, layer: &MemoryLayerName, memory: &[u8]) {
    let source = Source {
        pages: vec![Pages {
            from: Bytes(0),
            size: Bytes(memory.len() as u64),
        }],
        memory: memory.to_vec(),
        fail_after: None,
        reads: AtomicU64::new(0),
    };
    engine.save_memory(layer, &source).expect("save");
}

/// A memory index whose header claims 2^60 - 256 runs and no data, ending at
/// 0 (a count that, added up unchecked, comes to the length of a block): the
/// layer is said damaged and nothing is allocated for it; every other layer
/// is brought as it was saved.
#[test]
fn a_memory_index_is_read_only_within_what_an_index_holds() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let claiming = MemoryLayerName::try_from("claiming").expect("a name");
    let whole = MemoryLayerName::try_from("whole").expect("a name");
    let memory = pattern(5, (8 * MIB) as usize);
    saved(&engine, &claiming, &memory);
    saved(&engine, &whole, &memory);
    let at = stream_head(
        &place,
        &AnyLayer::Memory(claiming.clone()),
        SegmentKind::Memory,
    );
    claimed(&place, at, |head| {
        head[16..24].copy_from_slice(&((1u64 << 60) - 256).to_le_bytes());
        head[24..32].copy_from_slice(&0u64.to_le_bytes());
        head[40..48].copy_from_slice(&0u64.to_le_bytes());
    });
    let other = place.worker("worker-1");
    let sink = Sink {
        memory: Mutex::new(vec![0; memory.len()]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    let brought = other.bring_memory(&claiming, &sink);
    assert!(
        matches!(brought, Err(EngineError::Corrupt(..))),
        "said damaged: {brought:?}"
    );
    assert!(
        sink.written.lock().expect("sink").is_empty(),
        "nothing is brought of it"
    );
    brought_whole(&other, &whole, &memory);
}

/// A memory index, sealed and whole, whose one run claims 2^40 bytes of
/// data (4 MiB of piece checksums) over places that hold the index and
/// little more: the layer is not whole in the pool, and its claimed data is
/// held against those places before anything is made for it.
#[test]
fn a_memory_index_s_data_is_held_against_the_places_it_has() {
    let place = Place::small();
    let engine = place.worker("worker-0");
    let claiming = MemoryLayerName::try_from("claiming").expect("a name");
    let memory = pattern(9, (8 * MIB) as usize);
    saved(&engine, &claiming, &memory);
    let layer = AnyLayer::Memory(claiming.clone());
    let data: u64 = 1 << 40;
    let pieces = data.div_ceil(MIB);
    let mut body = Vec::new();
    body.extend_from_slice(&0u64.to_le_bytes());
    body.extend_from_slice(&data.to_le_bytes());
    body.resize(16 + usize::try_from(pieces * 4).expect("a length"), 0);
    let block = BLOCK as u64;
    let data_at = block + (body.len() as u64).next_multiple_of(block);
    let at = stream_head(&place, &layer, SegmentKind::Memory);
    claimed(&place, at, |head| {
        head[16..24].copy_from_slice(&1u64.to_le_bytes());
        head[24..32].copy_from_slice(&data.to_le_bytes());
        head[40..48].copy_from_slice(&data_at.to_le_bytes());
        head[48..52].copy_from_slice(&crc32c::crc32c(&body).to_le_bytes());
    });
    stream_written(&place, &layer, SegmentKind::Memory, block, &body);
    let other = place.worker("worker-1");
    let sink = Sink {
        memory: Mutex::new(vec![0; memory.len()]),
        written: Mutex::new(Vec::new()),
        finished: AtomicBool::new(false),
    };
    let brought = other.bring_memory(&claiming, &sink);
    assert!(
        matches!(brought, Err(EngineError::NotWhole(_))),
        "not whole: {brought:?}"
    );
    assert!(
        sink.written.lock().expect("sink").is_empty(),
        "nothing is brought of it"
    );
}
