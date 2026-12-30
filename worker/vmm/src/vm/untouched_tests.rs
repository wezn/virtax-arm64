use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::time::Duration;

use super::{Backing, Ending, Room, Setup, Shape, Vm, memory, virtio};
use crate::fitting::{self, Fittings, Largest, Tap, TapName};
use crate::storage::Storage;
use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineAddress, MachineId, Most, Net,
    NetName, VolumeName,
};

const SIZE: u64 = 256 << 20;
const PAGE: u64 = 4096;

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

fn page(index: u64) -> Vec<u8> {
    let mut page = Vec::with_capacity(PAGE as usize);
    while page.len() < PAGE as usize {
        page.extend_from_slice(&index.to_le_bytes());
        page.extend_from_slice(&0x5641_5458_5041_5452_u64.to_le_bytes());
    }
    page
}

/// The pages of `file` that do not hold their pattern.
fn differing(file: &std::fs::File) -> Vec<u64> {
    let mut read = vec![0u8; PAGE as usize];
    (0..SIZE / PAGE)
        .filter(|index| {
            file.read_exact_at(&mut read, index * PAGE)
                .expect("the memory is readable");
            read != page(*index)
        })
        .collect()
}

fn counted(tap: &str, what: &str) -> u64 {
    std::fs::read_to_string(format!("/sys/class/net/{tap}/statistics/{what}"))
        .expect("the tap's counters are readable")
        .trim()
        .parse()
        .expect("a counter is a number")
}

/// Sends 20 broadcast frames out of `tap` to the subnet `broadcast` is the
/// broadcast address of.
fn knock(tap: &str, broadcast: &str) {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").expect("a socket");
    socket.set_broadcast(true).expect("broadcast");
    let name = std::ffi::CString::new(tap).expect("a name");
    // SAFETY: the option value is the device's name and outlives the call.
    let bound = unsafe {
        libc::setsockopt(
            std::os::fd::AsRawFd::as_raw_fd(&socket),
            libc::SOL_SOCKET,
            libc::SO_BINDTODEVICE,
            name.as_ptr().cast(),
            libc::socklen_t::try_from(name.as_bytes_with_nul().len()).expect("a length"),
        )
    };
    assert_eq!(bound, 0, "the socket is bound to {tap}");
    for _ in 0..20 {
        socket
            .send_to(&[0x5a; 100], (broadcast, 9))
            .expect("a frame is sent");
    }
}

/// A vmm built ahead for a machine writes nothing into the machine's memory
/// before its state comes: not while it is made, not while frames arrive on
/// its tap, and not when it is stopped. So a restore that fails can give the
/// state to a vmm built anew over the very same memory.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "builds a machine ahead with KVM and a tap of the host: needs root, KVM, the tap VIRTAX_TRY_TAP and its subnet's broadcast address VIRTAX_TRY_TAP_BROADCAST"]
async fn a_vmm_built_ahead_writes_nothing_into_the_machine_s_memory() {
    if !crate::lacking::vhost_net() {
        return;
    }
    let Some(tap) = crate::lacking::given("VIRTAX_TRY_TAP") else {
        return;
    };
    virtax_program::logs();
    let directory = tempfile::tempdir().expect("a directory is made");
    let disk = directory.path().join("boot.img");
    std::fs::write(&disk, vec![0u8; 16 << 20]).expect("the disk is made");
    let file = Arc::new(memory::plain(SIZE).expect("memory is made"));
    for index in 0..SIZE / PAGE {
        file.write_all_at(&page(index), index * PAGE)
            .expect("the pattern is written");
    }
    virtio::tap::hold(&tap).expect("the tap is held, as it is for a machine on its way");
    let boot = BlockName::from("boot");
    let net = NetName::from("eth0");
    let machine = Machine {
        id: MachineId::from("virtax-try-untouched"),
        cpus: 2,
        memory: Bytes(SIZE),
        most: Most {
            cpus: 2,
            memory: Bytes(SIZE),
        },
        blocks: Blocks {
            first: Block {
                name: boot.clone(),
                volume: VolumeName::from("virtax-try-untouched"),
            },
            rest: Vec::new(),
        },
        boot: Boot {
            by: By::Kernel,
            block: boot.clone(),
        },
        nets: vec![Net {
            name: net.clone(),
            address: MachineAddress::from("10.99.0.2"),
        }],
    };
    let fittings = Fittings {
        boot: fitting::Boot::Kernel {
            kernel: std::path::PathBuf::from("/nowhere/bzImage").into(),
            command_line: String::new(),
            initramfs: None,
        },
        taps: [(
            net,
            Tap {
                tap: TapName::from(tap.clone()),
                largest: Largest::USUAL,
            },
        )]
        .into(),
        memory: None,
        files: [(boot, disk.display().to_string().into())].into(),
        state: None,
        seen: None,
        assets: None,
        interrupt_controller: fitting::InterruptController::GicV3,
    };
    let storage = Storage::new(
        &directory.path().join("no-storage.sock"),
        tokio::runtime::Handle::current(),
    );
    let shape = Shape {
        size: SIZE,
        queues: 2,
        room: Room { cpus: 2, memory: 0 },
        present: vec![true, true],
        reporting: true,
        blocks: vec![("boot".into(), 1)],
    };
    let backing = Backing::File(file.clone());
    let prepared = tokio::task::spawn_blocking(move || {
        let (out, _) = crate::vm::serial::output();
        let (endings, _ended) = mpsc::unbounded_channel::<Ending>();
        Vm::prepare(
            Setup {
                machine: &machine,
                fittings: &fittings,
                memory: &backing,
                storage: &storage,
                assets: None,
                out,
                endings,
            },
            shape,
        )
    })
    .await
    .expect("the preparing is not cancelled")
    .expect("the machine is built ahead");
    assert_eq!(
        differing(&file),
        Vec::<u64>::new(),
        "building ahead wrote into the machine's memory"
    );
    for _ in 0..50 {
        let state =
            std::fs::read_to_string(format!("/sys/class/net/{tap}/operstate")).unwrap_or_default();
        if state.trim() == "up" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!(
        "virtax-try: {tap} is {} with carrier {}",
        std::fs::read_to_string(format!("/sys/class/net/{tap}/operstate"))
            .unwrap_or_default()
            .trim(),
        std::fs::read_to_string(format!("/sys/class/net/{tap}/carrier"))
            .unwrap_or_default()
            .trim()
    );
    let (read, dropped) = (counted(&tap, "tx_packets"), counted(&tap, "tx_dropped"));
    let knocked = tap.clone();
    tokio::task::spawn_blocking(move || knock(&knocked, &wanted("VIRTAX_TRY_TAP_BROADCAST")))
        .await
        .expect("the knocking is not cancelled");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (read, dropped) = (
        counted(&tap, "tx_packets") - read,
        counted(&tap, "tx_dropped") - dropped,
    );
    println!("virtax-try: of 20 frames sent to {tap}, {read} were read and {dropped} dropped");
    assert_eq!(
        (read, dropped),
        (0, 0),
        "the frames sent to a machine on its way wait in its tap, unread and not dropped"
    );
    assert_eq!(
        differing(&file),
        Vec::<u64>::new(),
        "frames arriving on its tap were written into the machine's memory"
    );
    drop(prepared);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        differing(&file),
        Vec::<u64>::new(),
        "stopping the vmm built ahead wrote into the machine's memory"
    );
}
