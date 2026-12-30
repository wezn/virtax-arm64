use super::*;

#[test]
fn fence_and_ring_survive_errors_without_leaking_padding() {
    let mut h = [0xff; HEADER];
    h[4..8].copy_from_slice(&(FENCE | RING | 0x80).to_le_bytes());
    h[20] = 42;
    let error = reply(&h, BAD_RESOURCE, &[]);
    assert_eq!(word(&error, 0), BAD_RESOURCE);
    assert_eq!(word(&error, 4), FENCE | RING);
    assert_eq!(&error[8..21], &h[8..21]);
    assert_eq!(&error[21..], &[0; 3]);
    h[4..8].copy_from_slice(&FENCE.to_le_bytes());
    let map = reply(&h, MAPPED, &[2, 0]);
    assert_eq!(&map[20..24], &[0; 4]);
    assert_eq!(long(&map, 24), 2);
    h[4..8].fill(0);
    assert_eq!(&reply(&h, OK, &[])[4..], &[0; 20]);
}

#[test]
fn only_complete_packets_can_change_state() {
    for (cmd, size) in [
        (CREATE, 96),
        (DESTROY, 24),
        (GET_INFO, 32),
        (GET_CAPS, 32),
        (BLOB, 56),
        (UNREF, 32),
        (MAP, 40),
        (UNMAP, 32),
        (ATTACH, 32),
        (DETACH, 32),
    ] {
        for len in 0..=size + 1 {
            assert_eq!(valid_packet(cmd, &vec![0; len]), len == size);
        }
    }
    let mut data = [0; 96];
    data[24] = 65;
    assert!(!valid_packet(CREATE, &data));
    data[24] = 64;
    assert!(valid_packet(CREATE, &data));
    assert!(valid_packet(SUBMIT, &data));
    assert!(!valid_packet(SUBMIT, &data[..92]));
    data[24] = 3;
    assert!(!valid_packet(SUBMIT, &data[..35]));
    data[24] = 0;
    assert!(valid_packet(SUBMIT, &data[..32]), "a fence-only submit");
}

#[test]
fn blobs_use_host_memory_and_have_no_guest_iovecs() {
    let mut packet = [0; 56];
    packet[28..32].copy_from_slice(&VIRTIO_GPU_BLOB_MEM_HOST3D.to_le_bytes());
    packet[32..36].copy_from_slice(&MAPPABLE.to_le_bytes());
    packet[48..56].copy_from_slice(&PAGE.to_le_bytes());
    assert_eq!(blob_args(&packet), Some((MAPPABLE, 0, PAGE)));
    for (index, value) in [
        (28, 0),
        (32, 0),
        (32, 4),
        (32, SHAREABLE),
        (36, 1),
        (48, 0),
        (48, 1),
    ] {
        let mut bad = packet;
        bad[index..index + 4].copy_from_slice(&value.to_le_bytes());
        assert_eq!(blob_args(&bad), None);
    }
    packet[40] = 1;
    packet[32..36].copy_from_slice(&(SHAREABLE | MAPPABLE).to_le_bytes());
    assert_eq!(blob_args(&packet), Some((SHAREABLE | MAPPABLE, 1, PAGE)));
}

#[test]
fn host_visible_window_is_bounded_and_fixed_before_mapping() {
    assert_eq!(window_size(None).unwrap(), GIB);
    for multiple in [1_u64, 2, 4, 8] {
        let mib = (multiple * 1024).to_string();
        let size = window_size(Some(OsStr::new(&mib))).unwrap();
        assert_eq!(size, multiple * GIB);
        let blobs = BTreeMap::new();
        assert_eq!(available(&blobs, 1..2, size, size - PAGE, PAGE), Some(1));
        assert_eq!(available(&blobs, 1..2, size, size - PAGE, PAGE * 2), None);
        assert_eq!(available(&blobs, 1..2, size, 0, size + PAGE), None);
    }
    for bad in ["", "0", "512", "1025", "3072", "16384", "-1", "2048M"] {
        assert!(window_size(Some(OsStr::new(bad))).is_err());
    }
}

#[test]
fn a_new_blob_must_fit_both_the_count_and_byte_limits() {
    for window in [GIB, 2 * GIB, 4 * GIB, 8 * GIB] {
        assert!(fits_blob_budget(0, 0, window, window));
        assert!(fits_blob_budget(MAX_BLOBS - 1, window - PAGE, PAGE, window));
        assert!(!fits_blob_budget(
            MAX_BLOBS,
            PAGE * MAX_BLOBS as u64,
            PAGE,
            window
        ));
        assert!(!fits_blob_budget(1, window, PAGE, window));
        assert!(!fits_blob_budget(1, window - PAGE, PAGE * 2, window));
        assert!(!fits_blob_budget(1, PAGE, u64::MAX - PAGE + 1, window));
    }
}

#[test]
fn mappings_are_page_aligned_disjoint_and_in_the_bar() {
    let mut blobs = BTreeMap::new();
    for (at, size) in [
        (1, PAGE),
        (0, PAGE - 1),
        (0, 0),
        (GIB, PAGE),
        (GIB - PAGE, PAGE * 2),
        (u64::MAX - PAGE + 1, PAGE),
    ] {
        assert_eq!(available(&blobs, 3..5, GIB, at, size), None);
    }
    assert_eq!(available(&blobs, 3..5, GIB, 0, GIB), Some(3));
    assert_eq!(available(&blobs, 3..5, GIB, GIB - PAGE, PAGE), Some(3));
    blobs.insert(
        1,
        Blob {
            owner: 4,
            size: 2 * PAGE,
            flags: MAPPABLE,
            mapping: Some((3, PAGE)),
        },
    );
    for (at, size) in [(0, PAGE * 2), (PAGE, PAGE), (PAGE * 2, PAGE * 2), (0, GIB)] {
        assert_eq!(available(&blobs, 3..5, GIB, at, size), None);
    }
    assert_eq!(available(&blobs, 3..5, GIB, 0, PAGE), Some(4));
    assert_eq!(available(&blobs, 3..5, GIB, 3 * PAGE, PAGE), Some(4));
    assert_eq!(available(&blobs, 3..4, GIB, 0, PAGE), None);
    blobs.get_mut(&1).unwrap().mapping = None;
    assert_eq!(available(&blobs, 3..4, GIB, PAGE, PAGE), Some(3));
}
