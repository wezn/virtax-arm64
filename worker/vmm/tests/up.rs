use std::io::Write;
use std::time::Duration;

use tokio_stream::wrappers::ReceiverStream;
use virtax_machine::proto as machine;
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

fn wanted(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

#[tokio::test]
#[ignore = "brings a machine up on a vmm that runs already, and follows its console until stopped"]
async fn brings_a_machine_up_and_follows_its_console() {
    let orders = wanted("VIRTAX_TRY_ORDERS");
    let address = wanted("VIRTAX_TRY_ADDRESS");
    let cpus: u32 = wanted("VIRTAX_TRY_CPUS").parse().unwrap();
    let memory: u64 = wanted("VIRTAX_TRY_MEMORY_MIB").parse::<u64>().unwrap() << 20;
    let mut command_line =
        format!("console=ttyS0 root=/dev/vda rw init=/init panic=-1 virtax_address={address}");
    for (variable, parameter) in [
        ("VIRTAX_TRY_GATEWAY", "virtax_gateway"),
        ("VIRTAX_TRY_DNS", "virtax_dns"),
    ] {
        if let Ok(value) = std::env::var(variable) {
            command_line.push_str(&format!(" {parameter}={value}"));
        }
    }
    let mut vmm = VmmClient::new(virtax_program::unix_channel(orders));
    let (typing, typed) = tokio::sync::mpsc::channel(16);
    if let Ok(fifo) = std::env::var("VIRTAX_TRY_TYPED") {
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            loop {
                let Ok(mut file) = std::fs::File::open(&fifo) else {
                    return;
                };
                let mut bytes = Vec::new();
                if std::io::Read::read_to_end(&mut file, &mut bytes).is_err() {
                    return;
                }
                let typing = typing.clone();
                runtime.block_on(async move {
                    let _ = typing
                        .send(ConsoleRequest {
                            typed: Some(Characters { bytes }),
                        })
                        .await;
                });
            }
        });
    }
    let mut console = vmm
        .console(ReceiverStream::new(typed))
        .await
        .unwrap()
        .into_inner();
    vmm.take(TakeRequest {
        machine: Some(machine::Machine {
            id: "virtax-ssh".into(),
            cpus,
            memory,
            most: Some(machine::Most { cpus, memory }),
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
                address: address.clone(),
            }],
        }),
        fittings: Some(Fittings {
            interrupt_controller: virtax_vmm::proto::saved::InterruptController::GicV3.into(),
            seen: None,
            boot: Some(fittings::Boot::Kernel(KernelBoot {
                kernel: wanted("VIRTAX_TRY_KERNEL"),
                command_line,
                initramfs: None,
            })),
            taps: vec![Tap {
                net: "eth0".into(),
                tap: wanted("VIRTAX_TRY_TAP"),
                largest: None,
            }],
            memory: None,
            assets: None,
            files: vec![File {
                block: "root".into(),
                file: wanted("VIRTAX_TRY_ROOT"),
            }],
            state: None,
        }),
    })
    .await
    .unwrap();
    vmm.start(StartRequest::default()).await.unwrap();
    let mut out = std::io::stdout();
    loop {
        match tokio::time::timeout(Duration::from_secs(3600), console.message()).await {
            Ok(Ok(Some(characters))) => {
                out.write_all(&characters.bytes).unwrap();
                out.flush().unwrap();
            }
            Ok(_) => break,
            Err(_) => {}
        }
    }
}
