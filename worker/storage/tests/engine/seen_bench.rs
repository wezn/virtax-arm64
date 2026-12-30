//! What a point's keep costs with the assets it was taken on: the first on a
//! seen file, which packs it, and those after, which reuse its packing.

use super::*;
use virtax_storage::engine::SeenFile;

/// A seen file of `data` MiB of data spread over a file `len` MiB long,
/// holes between, as an erofs image of the assets is.
fn seen_file(dir: &std::path::Path, data: u64, len: u64) -> SeenFile {
    use std::os::unix::fs::FileExt;
    let file = dir.join(format!("{data}.assets"));
    let out = std::fs::File::create(&file).expect("the assets");
    out.set_len(len * MIB).expect("its length");
    let stride = len * MIB / data;
    for index in 0..data {
        out.write_all_at(&pattern(index + 1, MIB as usize), index * stride)
            .expect("written");
    }
    use sha2::Digest as _;
    let assets = sha2::Sha256::digest(std::fs::read(&file).expect("the assets"))
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    SeenFile { assets, file }
}

#[test]
#[ignore = "a bench, run by hand: --ignored seen_bench --nocapture"]
fn keep_state_seeing_bench() {
    let place = Place::new(8 << 30, 64 * MIB, 2 * MIB);
    let engine = place.worker("worker-0");
    let state = pattern(9, 29 * 1024);
    // One library's assets, and nineteen's, as staging's are.
    for (libraries, data, len) in [(1u64, 6u64, 10u64), (19, 117, 183)] {
        let seen = seen_file(place.dir.path(), data, len);
        let mut took = Vec::new();
        for round in 0..5 {
            let point = PointId::from(format!("p-{libraries}-{round}").as_str());
            let started = Instant::now();
            engine
                .keep_state_seeing(&point, &state, Some(&seen))
                .expect("kept");
            took.push(started.elapsed());
        }
        let after: Vec<String> = took[1..].iter().map(|took| format!("{took:.1?}")).collect();
        println!(
            "SEEN {libraries} libraries ({data} MiB of data in {len} MiB): first keep {:.1?} (packed, as every keep before), the next {}",
            took[0],
            after.join(", ")
        );
    }
    let _ = engine.stop();
}
