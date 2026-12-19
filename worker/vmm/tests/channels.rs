use tonic::Code;
use virtax_machine::proto as machine;
use virtax_program::failure_detail;
use virtax_program::testing::{Running, unix};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

fn a_machine() -> machine::Machine {
    machine::Machine {
        id: "one".into(),
        cpus: 1,
        memory: 256 << 20,
        most: Some(machine::Most {
            cpus: 1,
            memory: 256 << 20,
        }),
        blocks: vec![machine::Block {
            name: "root".into(),
            volume: "root".into(),
        }],
        boot: Some(machine::Boot {
            by: machine::boot::By::Kernel.into(),
            block: "root".into(),
        }),
        nets: vec![machine::Net {
            name: "eth0".into(),
            address: "10.0.0.2".into(),
        }],
    }
}

fn its_fittings() -> Fittings {
    Fittings {
        interrupt_controller: virtax_vmm::proto::saved::InterruptController::GicV3.into(),
        seen: None,
        boot: Some(fittings::Boot::Kernel(KernelBoot {
            kernel: "/nowhere/kernel".into(),
            command_line: "console=ttyS0".into(),
            initramfs: None,
        })),
        taps: vec![Tap {
            net: "eth0".into(),
            tap: "virtax-tap0".into(),
            largest: None,
        }],
        memory: None,
        assets: None,
        files: vec![File {
            block: "root".into(),
            file: "/nowhere/root".into(),
        }],
        state: None,
    }
}

fn failed<T: std::fmt::Debug>(answer: Result<T, tonic::Status>, code: Code) -> tonic::Status {
    match answer {
        Err(status) => {
            assert_eq!(status.code(), code, "{status:?}");
            status
        }
        Ok(answer) => panic!("expected {code:?}, got {answer:?}"),
    }
}

#[tokio::test]
async fn answers_orders_by_what_it_holds_and_stops() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let blocks = directory.path().join("blocks.sock");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-vmm"),
        &[
            "--orders",
            orders.to_str().unwrap(),
            "--storage",
            blocks.to_str().unwrap(),
        ],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);

    let holding = vmm
        .holding(HoldingRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        holding.holding,
        Some(holding_answer::Holding::Spare(spare()))
    );
    let mut changes = vmm
        .changes(ChangesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        changes.message().await.unwrap().unwrap().holding,
        Some(changes_answer::Holding::Spare(spare()))
    );
    let unoccupied = failed(
        vmm.start(StartRequest::default()).await,
        Code::FailedPrecondition,
    );
    assert!(failure_detail::<Unoccupied>(&unoccupied, "virtax.vmm.Unoccupied").is_some());
    failed(
        vmm.stop(StopRequest::default()).await,
        Code::FailedPrecondition,
    );
    failed(
        vmm.pause(PauseRequest::default()).await,
        Code::FailedPrecondition,
    );
    failed(
        vmm.resume(ResumeRequest::default()).await,
        Code::FailedPrecondition,
    );
    failed(
        vmm.save(SaveRequest::default()).await,
        Code::FailedPrecondition,
    );
    let unoccupied = failed(
        vmm.gain(GainRequest {
            file: "/nowhere/library".into(),
            at: "init/library".into(),
        })
        .await,
        Code::FailedPrecondition,
    );
    assert!(failure_detail::<Unoccupied>(&unoccupied, "virtax.vmm.Unoccupied").is_some());
    let unoccupied = failed(
        vmm.resize(ResizeRequest::default()).await,
        Code::FailedPrecondition,
    );
    assert!(failure_detail::<Unoccupied>(&unoccupied, "virtax.vmm.Unoccupied").is_some());
    failed(
        vmm.plug(PlugRequest::default()).await,
        Code::InvalidArgument,
    );
    failed(
        vmm.unplug(UnplugRequest::default()).await,
        Code::InvalidArgument,
    );
    let unoccupied = failed(
        vmm.unplug(UnplugRequest {
            unplug: Some(unplug_request::Unplug::Net("eth0".into())),
        })
        .await,
        Code::FailedPrecondition,
    );
    assert!(failure_detail::<Unoccupied>(&unoccupied, "virtax.vmm.Unoccupied").is_some());

    let mut no_boot_block = a_machine();
    no_boot_block.boot.as_mut().unwrap().block = "other".into();
    let status = failed(
        vmm.take(TakeRequest {
            machine: Some(no_boot_block),
            fittings: Some(its_fittings()),
        })
        .await,
        Code::InvalidArgument,
    );
    let detail: machine::NoBootBlock =
        failure_detail(&status, "virtax.machine.NoBootBlock").unwrap();
    assert_eq!(detail.block, "other");

    let mut tapless = its_fittings();
    tapless.taps.clear();
    let status = failed(
        vmm.take(TakeRequest {
            machine: Some(a_machine()),
            fittings: Some(tapless),
        })
        .await,
        Code::InvalidArgument,
    );
    let detail: machine::NoTap = failure_detail(&status, "virtax.machine.NoTap").unwrap();
    assert_eq!(detail.net, "eth0");

    let mut firmware = its_fittings();
    firmware.boot = Some(fittings::Boot::Firmware(FirmwareBoot {
        firmware: "/nowhere/firmware".into(),
    }));
    let status = failed(
        vmm.take(TakeRequest {
            machine: Some(a_machine()),
            fittings: Some(firmware),
        })
        .await,
        Code::InvalidArgument,
    );
    assert!(
        failure_detail::<machine::WrongFittings>(&status, "virtax.machine.WrongFittings").is_some()
    );

    let mut fileless = its_fittings();
    fileless.files.clear();
    let busy = vmm
        .take(TakeRequest {
            machine: Some(a_machine()),
            fittings: Some(fileless),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(busy.phase(), machine::Phase::Stopped);
    assert_eq!(busy.holding, Some(a_machine()));
    match changes.message().await.unwrap().unwrap().holding {
        Some(changes_answer::Holding::Busy(changed)) => assert_eq!(*changed, busy),
        other => panic!("expected the machine, got {other:?}"),
    }
    let status = failed(
        vmm.take(TakeRequest {
            machine: Some(a_machine()),
            fittings: Some(its_fittings()),
        })
        .await,
        Code::FailedPrecondition,
    );
    assert!(failure_detail::<Occupied>(&status, "virtax.vmm.Occupied").is_some());
    let status = failed(
        vmm.pause(PauseRequest::default()).await,
        Code::FailedPrecondition,
    );
    let detail: machine::WrongPhase = failure_detail(&status, "virtax.machine.WrongPhase").unwrap();
    assert_eq!(detail.phase(), machine::Phase::Stopped);
    failed(
        vmm.stop(StopRequest::default()).await,
        Code::FailedPrecondition,
    );
    failed(
        vmm.save(SaveRequest::default()).await,
        Code::FailedPrecondition,
    );
    let status = failed(
        vmm.gain(GainRequest {
            file: "/nowhere/library".into(),
            at: "init/library".into(),
        })
        .await,
        Code::FailedPrecondition,
    );
    assert!(failure_detail::<NoAssets>(&status, "virtax.vmm.NoAssets").is_some());
    let status = failed(vmm.start(StartRequest::default()).await, Code::Unavailable);
    let detail: machine::CannotStart =
        failure_detail(&status, "virtax.machine.CannotStart").unwrap();
    assert!(!detail.why.is_empty());
    let holding = vmm
        .holding(HoldingRequest::default())
        .await
        .unwrap()
        .into_inner();
    match holding.holding {
        Some(holding_answer::Holding::Busy(busy)) => {
            assert_eq!(busy.phase(), machine::Phase::Stopped);
        }
        other => panic!("expected the machine, got {other:?}"),
    }

    drop(changes);
    drop(vmm);
    assert!(running.stop().await.success());
    assert!(!orders.exists());
}

#[tokio::test]
async fn gains_files_into_the_assets_of_a_machine_not_yet_started() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let blocks = directory.path().join("blocks.sock");
    let cache = directory.path().join("cache");
    let from = directory.path().join("assets");
    std::fs::create_dir_all(from.join("init")).unwrap();
    std::fs::write(from.join("init/root"), b"the root").unwrap();
    let library = directory.path().join("library");
    std::fs::write(&library, b"a library").unwrap();
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-vmm"),
        &[
            "--orders",
            orders.to_str().unwrap(),
            "--storage",
            blocks.to_str().unwrap(),
            "--assets",
            cache.to_str().unwrap(),
        ],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    let mut fittings = its_fittings();
    fittings.assets = Some(Assets {
        from: vec![from.to_str().unwrap().into()],
    });
    vmm.take(TakeRequest {
        machine: Some(a_machine()),
        fittings: Some(fittings),
    })
    .await
    .unwrap();
    let gain = |file: &std::path::Path, at: &str| GainRequest {
        file: file.to_str().unwrap().into(),
        at: at.into(),
    };
    for outside in ["", "/init/x", "init/../x", "init//x", "./init/x"] {
        let bad = failed(
            vmm.gain(gain(&library, outside)).await,
            Code::InvalidArgument,
        );
        let detail: BadPlace = failure_detail(&bad, "virtax.vmm.BadPlace").unwrap();
        assert_eq!(detail.at, outside);
    }
    let unreadable = failed(
        vmm.gain(gain(&directory.path().join("missing"), "init/x"))
            .await,
        Code::InvalidArgument,
    );
    let detail: BadPlace = failure_detail(&unreadable, "virtax.vmm.BadPlace").unwrap();
    assert_eq!(detail.at, "init/x");
    let busy = vmm
        .gain(gain(&library, "init/0123abcd"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(busy.phase(), machine::Phase::Stopped);
    assert_eq!(busy.holding, Some(a_machine()));
    for taken in ["init/0123abcd", "init/root", "init/root/below"] {
        let status = failed(
            vmm.gain(gain(&library, taken)).await,
            Code::FailedPrecondition,
        );
        let detail: AlreadyThere = failure_detail(&status, "virtax.vmm.AlreadyThere").unwrap();
        assert_eq!(detail.at, taken);
    }
    let mut images: Vec<_> = std::fs::read_dir(cache.join("seen"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    images.sort();
    let pointers: Vec<_> = std::fs::read_dir(&cache)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "seen")
        })
        .collect();
    let [pointer] = pointers.as_slice() else {
        panic!("one library is made into assets: {pointers:?}");
    };
    let shared = cache.join("seen").join(format!(
        "{}.assets",
        std::fs::read_to_string(pointer).unwrap().trim()
    ));
    let gained = images.iter().filter(|image| **image != shared).count();
    assert!(
        images.contains(&shared) && gained == 1,
        "the library's own assets stay for every machine that takes them, and the machine's assets with what it gained are kept beside them at once: {images:?}"
    );

    drop(vmm);
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn plugs_and_unplugs_the_devices_of_a_machine_not_yet_started() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let blocks = directory.path().join("blocks.sock");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-vmm"),
        &[
            "--orders",
            orders.to_str().unwrap(),
            "--storage",
            blocks.to_str().unwrap(),
        ],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    vmm.take(TakeRequest {
        machine: Some(a_machine()),
        fittings: Some(its_fittings()),
    })
    .await
    .unwrap();
    let plug = |name: &str| PlugRequest {
        plug: Some(plug_request::Plug::Net(PlugNet {
            net: Some(machine::Net {
                name: name.into(),
                address: "10.64.0.9".into(),
            }),
            tap: "virtax-tap1".into(),
        })),
    };
    let held = vmm.holding(HoldingRequest {}).await.unwrap().into_inner();
    let Some(holding_answer::Holding::Busy(taken)) = held.holding else {
        panic!("the vmm holds the machine")
    };
    assert_eq!(
        taken.boots, 0,
        "a machine taken and not started has not booted"
    );
    let busy = vmm.plug(plug("eth1")).await.unwrap().into_inner();
    let nets: Vec<String> = busy
        .holding
        .unwrap()
        .nets
        .into_iter()
        .map(|net| net.name)
        .collect();
    assert_eq!(nets, ["eth0", "eth1"]);
    let in_use = failed(vmm.plug(plug("eth1")).await, Code::FailedPrecondition);
    let detail: machine::NameInUse = failure_detail(&in_use, "virtax.machine.NameInUse").unwrap();
    assert_eq!(detail.name, "eth1");
    let stays = failed(
        vmm.unplug(UnplugRequest {
            unplug: Some(unplug_request::Unplug::Block("root".into())),
        })
        .await,
        Code::FailedPrecondition,
    );
    assert!(
        failure_detail::<machine::BootBlockStays>(&stays, "virtax.machine.BootBlockStays")
            .is_some()
    );
    let missing = failed(
        vmm.unplug(UnplugRequest {
            unplug: Some(unplug_request::Unplug::Net("eth9".into())),
        })
        .await,
        Code::NotFound,
    );
    assert!(
        failure_detail::<machine::NoSuchDevice>(&missing, "virtax.machine.NoSuchDevice").is_some()
    );
    let busy = vmm
        .unplug(UnplugRequest {
            unplug: Some(unplug_request::Unplug::Net("eth1".into())),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(busy.holding.unwrap().nets.len(), 1);
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn resizes_a_machine_not_yet_started_up_to_its_most() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let blocks = directory.path().join("blocks.sock");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-vmm"),
        &[
            "--orders",
            orders.to_str().unwrap(),
            "--storage",
            blocks.to_str().unwrap(),
        ],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    let mut machine = a_machine();
    machine.most = Some(machine::Most {
        cpus: 4,
        memory: 1 << 30,
    });
    vmm.take(TakeRequest {
        machine: Some(machine),
        fittings: Some(its_fittings()),
    })
    .await
    .unwrap();
    let over = failed(
        vmm.resize(ResizeRequest {
            cpus: Some(5),
            memory: None,
        })
        .await,
        Code::InvalidArgument,
    );
    let detail: machine::OverMost = failure_detail(&over, "virtax.machine.OverMost").unwrap();
    assert_eq!(
        detail.most,
        Some(machine::Most {
            cpus: 4,
            memory: 1 << 30
        })
    );
    failed(
        vmm.resize(ResizeRequest {
            cpus: None,
            memory: Some((1 << 30) + 1),
        })
        .await,
        Code::InvalidArgument,
    );
    let busy = vmm
        .resize(ResizeRequest {
            cpus: Some(3),
            memory: Some(512 << 20),
        })
        .await
        .unwrap()
        .into_inner();
    let holding = busy.holding.unwrap();
    assert_eq!((holding.cpus, holding.memory), (3, 512 << 20));
}

#[tokio::test]
async fn holds_taps_only_while_it_has_no_machine() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let blocks = directory.path().join("blocks.sock");
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-vmm"),
        &[
            "--orders",
            orders.to_str().unwrap(),
            "--storage",
            blocks.to_str().unwrap(),
        ],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    vmm.hold(HoldRequest { taps: Vec::new() }).await.unwrap();
    let no_tap = failed(
        vmm.hold(HoldRequest {
            taps: vec!["virtax-none-0".into()],
        })
        .await,
        Code::InvalidArgument,
    );
    let detail: machine::NoTap = failure_detail(&no_tap, "virtax.machine.NoTap").unwrap();
    assert_eq!(detail.net, "virtax-none-0");
    vmm.take(TakeRequest {
        machine: Some(a_machine()),
        fittings: Some(its_fittings()),
    })
    .await
    .unwrap();
    let occupied = failed(
        vmm.hold(HoldRequest { taps: Vec::new() }).await,
        Code::FailedPrecondition,
    );
    assert!(failure_detail::<Occupied>(&occupied, "virtax.vmm.Occupied").is_some());
    assert!(running.stop().await.success());
}

/// A vmm whose last telemetry is still being closed when it stops serving exits all the same: the close is waited
/// for while the runtime still runs the flush it needs, never left behind a runtime that ends without it.
#[tokio::test]
async fn stops_while_its_last_telemetry_is_still_being_closed() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("vmm.sock");
    let blocks = directory.path().join("blocks.sock");
    let mut running = Running::start_with(
        env!("CARGO_BIN_EXE_virtax-vmm"),
        &[
            "--orders",
            orders.to_str().unwrap(),
            "--storage",
            blocks.to_str().unwrap(),
        ],
        &[("VIRTAX_VMM_TEST_CLOSE_DELAY_MS", "60000")],
    );
    let mut vmm = VmmClient::new(unix(&mut running, &orders).await);
    let holding = vmm
        .holding(HoldingRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        holding.holding,
        Some(holding_answer::Holding::Spare(spare()))
    );
    drop(vmm);
    assert!(running.stop().await.success());
    assert!(!orders.exists());
}

fn spare() -> Spare {
    Spare {
        interrupt_controllers: virtax_vmm::vm::arch::controllers()
            .into_iter()
            .map(i32::from)
            .collect(),
    }
}
