use super::*;
use serde_json::json;
use std::{fs, io::Cursor};

fn fixture(format: u32) -> Result<(TempDir, Catalog, Network)> {
    let home = tempfile::tempdir()?;
    let store = Catalog {
        home: home.path().into(),
    };
    let dir = store.dir("points", "original")?;
    let net = store.dir("networks", "dest")?;
    fs::create_dir_all(&dir)?;
    fs::create_dir_all(&net)?;
    let network: Network = serde_json::from_value(json!({
        "name":"dest", "serial":"current", "index":3, "created":0, "gpu":false,
        "vgpu":format != 1, "virgl":gpu::has_graphics(format), "display":format == gpu::DISPLAY_FORMAT
    }))?;
    catalog::write(&net, &network)?;
    let point: Point = serde_json::from_value(json!({
        "name":"original", "network_serial":"old", "kernel":points::kernel()?,
        "format":format, "serial":1234, "created":0,
        "machine":{"name":"live","disk":"boot","data":"data","network":"old","host":3,
                   "cpus":2,"memory_mib":256,"command":[],"origin":null,"created":0},
        "disk":{"name":"boot","size_mib":64,"created":0,
            "image":{"reference":"ubuntu","digest":"id","command":[],"env":{}}},
        "data":{"name":"data","size_mib":64,"created":0}
    }))?;
    catalog::write(&dir, &point)?;
    for part in layout(&point)? {
        let file = File::create(dir.join(part.file))?;
        let size = (*part.size.start()).max(1024);
        file.set_len(size)?;
        file.write_all_at(part.file.as_bytes(), 1)?;
        file.write_all_at(&[0x94], size - 1)?;
    }
    Ok((home, store, network))
}

fn export_bytes(store: &Catalog) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    Archive::open(store, "original")?.send(&mut bytes)?;
    Ok(bytes)
}

fn import_bytes(store: &Catalog, network: &Network, bytes: &[u8]) -> Result<Incoming> {
    let temp = catalog::stage(&store.home.join("points"))?;
    let point = Input {
        stream: Cursor::new(bytes),
        hash: Sha256::new(),
    }
    .receive(temp.path(), network)?;
    Ok(Incoming {
        temp,
        point,
        network: network.clone(),
    })
}

#[test]
fn imported_points_are_private_sparse_and_complete() -> Result<()> {
    for format in [1, gpu::FORMAT, gpu::VIRGL_FORMAT, gpu::DISPLAY_FORMAT] {
        let (_home, store, network) = fixture(format)?;
        let mut bytes = Vec::new();
        let transfer = Archive::open(&store, "original")?;
        fs::remove_dir_all(store.dir("points", "original")?)?;
        transfer.send(&mut bytes)?;
        assert!(bytes.len() < 8 * BLOCK);
        let incoming = import_bytes(&store, &network, &bytes)?;
        let dir = store.dir("points", "copy")?;
        assert!(!dir.exists());
        incoming.publish(&store, "copy".into())?;
        let point = store.point("copy")?;
        assert_eq!(point.name, "copy");
        assert_ne!(point.serial, 1234);
        assert_eq!(point.machine.network, network.name);
        assert_eq!(point.network_serial, network.serial);
        assert_eq!(point.format, format);
        assert_eq!(dir.join("virgl.bin").exists(), gpu::has_graphics(format));
        assert_eq!(dir.join("gpu.bin").exists(), format != 1);
        for part in layout(&point)? {
            let file = File::open(dir.join(part.file))?;
            let mut name = vec![0; part.file.len()];
            file.read_exact_at(&mut name, 1)?;
            assert_eq!(name, part.file.as_bytes());
            let size = file.metadata()?.len();
            assert!(part.size.contains(&size));
            let mut last = [0];
            file.read_exact_at(&mut last, size - 1)?;
            assert_eq!(last, [0x94]);
        }
        assert!(catalog::allocated(&dir.join("ram.raw")) < 8 * MIB);
        assert!(
            import_bytes(&store, &network, &bytes)?
                .publish(&store, "copy".into())
                .is_err()
        );
        assert_eq!(store.point("copy")?.serial, point.serial);
    }
    Ok(())
}

#[test]
fn incomplete_damaged_or_misrouted_archives_do_not_publish() -> Result<()> {
    let (_home, store, mut net) = fixture(gpu::VIRGL_FORMAT)?;
    let mut bytes = export_bytes(&store)?;
    for len in [0, 10, bytes.len() / 2, bytes.len() - 1] {
        assert!(import_bytes(&store, &net, &bytes[..len]).is_err());
    }
    bytes.push(1);
    assert!(import_bytes(&store, &net, &bytes).is_err());
    bytes.pop();
    let end = bytes.len() - 32;
    bytes[end] ^= 1;
    assert!(import_bytes(&store, &net, &bytes).is_err());
    bytes[end] ^= 1;
    let incoming = import_bytes(&store, &net, &bytes)?;
    net.serial = "reused".into();
    catalog::write(&store.dir("networks", "dest")?, &net)?;
    assert!(incoming.publish(&store, "copy".into()).is_err());
    assert!(!store.dir("points", "copy")?.exists());
    net.virgl = false;
    assert!(import_bytes(&store, &net, &bytes).is_err());
    fs::remove_file(store.dir("points", "original")?.join("virgl.bin"))?;
    assert!(Archive::open(&store, "original").is_err());
    assert_eq!(fs::read_dir(store.home.join("points"))?.count(), 1);
    Ok(())
}

#[test]
fn bad_extents_are_rejected_before_writes() -> Result<()> {
    let (_home, store, net) = fixture(1)?;
    let bytes = export_bytes(&store)?;
    let first = 16 + u64::from_le_bytes(bytes[8..16].try_into()?) as usize;
    for (at, value) in [
        (8, u64::MAX),
        (first, 0),
        (first + 8, u64::MAX),
        (first + 16, 0),
        (first + 16, BLOCK as u64 + 1),
    ] {
        let mut bad = bytes.clone();
        bad[at..at + 8].copy_from_slice(&value.to_le_bytes());
        let end = bad.len() - 32;
        let digest = Sha256::digest(&bad[..end]);
        bad[end..].copy_from_slice(&digest);
        assert!(import_bytes(&store, &net, &bad).is_err());
    }
    Ok(())
}
