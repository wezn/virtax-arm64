use std::fs::{self, File};
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use virtio_queue::mock::MockSplitQueue;
use vm_memory::{FileOffset, GuestAddress};

use super::*;
use crate::vm::virtio::Activated;

// A real subprocess with the renderer's stdin/stdout protocol. It records
// every operation in the machine directory and echoes control bytes so a
// split header, fence and payload can be checked without KVM or a GPU.
const HELPER: &str = r#"#!/usr/bin/python3
import os, struct, sys, time
from pathlib import Path
assert len(sys.argv) == 1
Path('pid').write_text(str(os.getpid()))
while True:
    head = sys.stdin.buffer.read(8)
    if not head:
        break
    op, n = struct.unpack('<II', head)
    data = sys.stdin.buffer.read(n)
    assert len(data) == n
    if op == 0:
        assert data == struct.pack('<I6Q', 2, 0, 65536, 0, 131072, 65536, 65536)
    elif op in (3, 4):
        assert not data
    with open('ops', 'ab') as log:
        log.write(bytes([op]))
    while Path('hold').exists():
        time.sleep(.001)
    if Path('oversize').exists():
        sys.stdout.buffer.write(struct.pack('<II', 0, 33554433))
    elif Path('unexpected').exists():
        sys.stdout.buffer.write(struct.pack('<II', 0, 1) + b'x')
    elif Path('truncated').exists():
        sys.stdout.buffer.write(struct.pack('<I', 0))
        break
    else:
        status = int(Path('fail').exists())
        reply = data if op == 1 else b''
        sys.stdout.buffer.write(struct.pack('<II', status, len(reply)) + reply)
    sys.stdout.buffer.flush()
"#;

fn device() -> (Gpu, GuestMemoryMmap, TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("fake");
    fs::write(&binary, HELPER).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let ram = Arc::new(
        File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.path().join("ram.raw"))
            .unwrap(),
    );
    ram.set_len(131072).unwrap();
    let memory = GuestMemoryMmap::from_ranges_with_files([0, 1].map(|i| {
        (
            GuestAddress(i * 131072),
            65536,
            Some(FileOffset::from_arc(ram.clone(), i * 65536)),
        )
    }))
    .unwrap();
    let renderer = Renderer::start(&binary, dir.path(), &Backing::File(ram), &memory).unwrap();
    let gpu = Gpu {
        renderer: Arc::new(Mutex::new(renderer)),
        endings: tokio::sync::mpsc::unbounded_channel().0,
        worker: None,
        venus_window: None,
    };
    (gpu, memory, dir)
}

#[test]
fn config_and_lifetime_across_restore_pause_resume_and_reset() {
    let (mut gpu, memory, dir) = device();
    assert_eq!(gpu.id(), 16);
    assert_eq!(gpu.queues(), 2);
    assert_eq!(gpu.features(), VERSION_1 | RING_EVENT_IDX | 1);
    let mut bytes = [0xff; 9];
    gpu.read_config(7, &mut bytes);
    assert_eq!(bytes, [0, 1, 0, 0, 0, 2, 0, 0, 0]);
    gpu.read_config(12, &mut bytes);
    assert_eq!(bytes, [2, 0, 0, 0, 0, 0, 0, 0, 0]);
    gpu.read_config(u64::MAX, &mut bytes);
    assert_eq!(bytes, [0; 9]);

    let state = saved::Device {
        device_config: CONFIG.to_vec(),
        ..Default::default()
    };
    gpu.restore_more(&state).unwrap();
    for activated in [Activated::FromState, Activated::AfterPause] {
        gpu.activate(Activation {
            activated,
            memory: memory.clone(),
            features: gpu.features(),
            queues: vec![None, None],
        })
        .unwrap();
        assert_eq!(gpu.quiesce().unwrap(), [None, None]);
    }
    let ending = gpu.reset();
    assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0, 4]);
    ending.end();
    assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0, 4, 3]);
    let pid = fs::read_to_string(dir.path().join("pid")).unwrap();
    drop(gpu);
    assert!(!std::path::Path::new("/proc").join(pid).exists());
}

#[test]
fn restore_and_protocol_errors_are_fatal() {
    for failure in ["oversize", "fail", "unexpected", "truncated"] {
        let (mut gpu, _, dir) = device();
        let mut state = saved::Device::default();
        assert!(gpu.restore_more(&state).is_err());
        state.device_config = CONFIG.to_vec();
        fs::write(dir.path().join(failure), []).unwrap();
        assert!(gpu.restore_more(&state).is_err());
        assert!(gpu.quiesce().is_err());
        assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0, 4]);
    }
}

#[test]
fn split_control_and_cursor_are_completed_with_exact_used_lengths() {
    let (gpu, memory, dir) = device();
    let mut renderer = lock(&gpu.renderer);
    let stop = Stop::new().unwrap();
    let header = std::array::from_fn::<_, 24, _>(|i| i as u8);
    memory
        .write_slice(&header[..5], GuestAddress(4096))
        .unwrap();
    memory
        .write_slice(&header[5..], GuestAddress(8192))
        .unwrap();
    memory
        .write_slice(&[0xee; 32], GuestAddress(16384))
        .unwrap();
    let mock = MockSplitQueue::new(&memory, 16);
    mock.build_desc_chain(&[
        Descriptor::new(4096, 5, 0, 0).into(),
        Descriptor::new(8192, 19, 0, 0).into(),
        Descriptor::new(12288, 7, 2, 0).into(),
        Descriptor::new(16384, 10, 2, 0).into(),
    ])
    .unwrap();
    let mut queue: Queue = mock.create_queue().unwrap();
    queue.set_event_idx(true);
    let notified = std::cell::Cell::new(false);
    serve(
        &mut renderer,
        Op::Control,
        &memory,
        &mut queue,
        &stop,
        || notified.set(true),
    )
    .unwrap();
    assert!(notified.get());
    assert_eq!(Position::of(&queue), Position::settled(1));
    assert_eq!(mock.used().ring().ref_at(0).unwrap().load().len(), 17);
    let mut reply = [0; 18];
    memory
        .read_slice(&mut reply[..7], GuestAddress(12288))
        .unwrap();
    memory
        .read_slice(&mut reply[7..], GuestAddress(16384))
        .unwrap();
    assert_eq!(&reply[..17], &header[..17]);
    assert_eq!(reply[17], 0xee);

    let cursor = MockSplitQueue::create(&memory, GuestAddress(1024), 16);
    cursor
        .build_desc_chain(&[Descriptor::new(4096, 56, 0, 0).into()])
        .unwrap();
    let mut queue = cursor.create_queue().unwrap();
    serve(&mut renderer, Op::Cursor, &memory, &mut queue, &stop, || {}).unwrap();
    assert_eq!(cursor.used().idx().load(), 1);
    assert_eq!(cursor.used().ring().ref_at(0).unwrap().load().len(), 0);
    assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0, 1, 2]);
}

#[test]
fn a_pause_finishes_only_the_request_in_flight() {
    let (mut gpu, memory, dir) = device();
    let mock = MockSplitQueue::new(&memory, 16);
    mock.add_desc_chains(
        &[
            Descriptor::new(4096, 56, 0, 0).into(),
            Descriptor::new(8192, 56, 0, 0).into(),
        ],
        0,
    )
    .unwrap();
    let mut queue = mock.create_queue().unwrap();
    let hold = dir.path().join("hold");
    fs::write(&hold, []).unwrap();
    let renderer = gpu.renderer.clone();
    let stop = Stop::new().unwrap();
    let stopping = stop.clone();
    let guest = memory.clone();
    let thread = std::thread::spawn(move || {
        serve(
            &mut lock(&renderer),
            Op::Cursor,
            &guest,
            &mut queue,
            &stopping,
            || {},
        )?;
        Ok(vec![None, Some(Position::of(&queue))])
    });
    gpu.worker = Some(Worker {
        stop: stop.clone(),
        thread,
    });
    let since = Instant::now();
    while fs::read(dir.path().join("ops")).unwrap() != [0, 2] {
        assert!(since.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
    stop.set();
    fs::remove_file(hold).unwrap();
    assert_eq!(gpu.quiesce().unwrap(), [None, Some(Position::settled(1))]);
    assert_eq!(mock.used().idx().load(), 1);
    let mut queue: Queue = mock.create_queue().unwrap();
    queue.set_next_avail(1);
    queue.set_next_used(1);
    serve(
        &mut lock(&gpu.renderer),
        Op::Cursor,
        &memory,
        &mut queue,
        &Stop::new().unwrap(),
        || {},
    )
    .unwrap();
    assert_eq!(mock.used().idx().load(), 2);
    assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0, 2, 2]);
}

#[test]
fn invalid_descriptors_never_reach_the_renderer() {
    let (gpu, memory, dir) = device();
    let mut renderer = lock(&gpu.renderer);
    for parts in [
        vec![Descriptor::new(0, LIMIT as u32 + 1, 0, 0)],
        vec![Descriptor::new(0, 24, 1, 1)],
        vec![
            Descriptor::new(0, 24, 1, 1),
            Descriptor::new(65532, 8, 2, 0),
        ],
        vec![
            Descriptor::new(0, 24, 1, 1),
            Descriptor::new(4096, 24, 3, 2),
            Descriptor::new(8192, 24, 0, 0),
        ],
    ] {
        assert_eq!(
            answer(&mut renderer, Op::Control, &memory, &parts).unwrap(),
            0
        );
    }
    assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0]);
}

#[test]
fn restore_requires_a_settled_position_matching_the_guest_ring() {
    let memory = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 65536)]).unwrap();
    let mock = MockSplitQueue::new(&memory, 16);
    let queue: Queue = mock.create_queue().unwrap();
    mock.used().idx().store(u16::MAX);
    mock.avail().idx().store(1);
    let position = Some(Position::settled(u16::MAX));
    validate(&memory, Some(&queue), position).unwrap();
    assert!(validate(&memory, Some(&queue), None).is_err());
    assert!(validate(&memory, None, position).is_err());
    assert!(validate(&memory, Some(&queue), Some(Position::settled(0))).is_err());
    assert!(
        validate(
            &memory,
            Some(&queue),
            Some(Position {
                next_avail: 0,
                next_used: u16::MAX
            })
        )
        .is_err()
    );
    mock.avail().idx().store(16);
    assert!(validate(&memory, Some(&queue), position).is_err());
}

#[test]
fn renderer_rejects_the_wrong_file_or_map_before_launch() {
    let (gpu, memory, dir) = device();
    drop(gpu);
    let binary = dir.path().join("fake");
    let start = |backing: &Backing, memory| Renderer::start(&binary, dir.path(), backing, memory);
    assert!(start(&Backing::Plain, &memory).is_err());
    let wrong = Backing::File(Arc::new(tempfile::tempfile().unwrap()));
    assert!(start(&wrong, &memory).is_err());
    let file = File::open(dir.path().join("ram.raw")).unwrap();
    let ram = Backing::File(Arc::new(file));
    let plain = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 65536)]).unwrap();
    assert!(start(&ram, &plain).is_err());
    assert!(Renderer::start(std::path::Path::new("fake"), dir.path(), &ram, &memory).is_err());
    assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0]);
}

#[test]
fn disconnect_while_waiting_for_a_kick_ends_the_machine() {
    let (mut gpu, memory, _dir) = device();
    let (endings, mut events) = tokio::sync::mpsc::unbounded_channel();
    gpu.endings = endings;
    let socket = lock(&gpu.renderer).socket.try_clone().unwrap();
    gpu.activate(Activation {
        activated: Activated::ByDriver,
        memory,
        features: gpu.features(),
        queues: vec![None, None],
    })
    .unwrap();
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    let since = Instant::now();
    loop {
        if let Ok(event) = events.try_recv() {
            assert!(matches!(event, vm::Ending::Crash(_)));
            break;
        }
        assert!(since.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(gpu.quiesce().is_err());
}

#[test]
fn gpu_is_absent_by_default_and_requires_both_host_settings() {
    let memory = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 65536)]).unwrap();
    let configure =
        |binary, directory| Renderer::from_paths(binary, directory, &Backing::Plain, &memory);
    assert!(configure(None, None).unwrap().is_none());
    assert!(configure(Some("/bin/helper".into()), None).is_err());
    assert!(configure(None, Some("/machine".into())).is_err());
}

#[test]
fn venus_requires_a_new_guest_and_advertises_an_extra_capset_only_when_enabled() {
    let (mut gpu, memory, dir) = device();
    assert_eq!(gpu.shared_memory(), None);
    let ordinary = gpu.features();
    assert_eq!(ordinary & venus::FEATURES, 0);
    gpu.venus_window = Some(1 << 30);
    assert_eq!(gpu.features(), ordinary | venus::FEATURES);
    assert_eq!(gpu.shared_memory(), Some((1, 1 << 30)));
    gpu.venus_window = Some(1 << 32);
    assert_eq!(gpu.shared_memory(), Some((1, 1 << 32)));
    let mut count = [0; 4];
    gpu.read_config(12, &mut count);
    assert_eq!(u32::from_le_bytes(count), 3);
    let state = saved::Device {
        device_config: CONFIG.to_vec(),
        ..Default::default()
    };
    assert!(gpu.restore_more(&state).is_err());
    assert!(
        gpu.activate(Activation {
            activated: Activated::AfterPause,
            memory,
            features: ordinary,
            queues: vec![None, None],
        })
        .is_err()
    );
    assert_eq!(fs::read(dir.path().join("ops")).unwrap(), [0]);
}
