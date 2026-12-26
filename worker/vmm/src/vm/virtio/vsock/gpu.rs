//! Optional connection to one local vGPU. The hypervisor supplies the Unix
//! socket. A guest can neither choose a host path nor address another VM.
//! Keep the existing host-initiated ports (>= 1024) disjoint from this port.
use super::Stream;
use std::{io, path::PathBuf};
use tokio::{net::UnixStream, sync::mpsc};

pub(super) const PORT: u32 = 994;
pub(super) const MAX: usize = 32;

pub(super) fn bridge(path: PathBuf) -> io::Result<mpsc::Sender<Stream>> {
    let (send, mut receive) = mpsc::channel(MAX);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;
    std::thread::Builder::new()
        .name("virtax-vgpu".into())
        .spawn(move || {
            runtime.block_on(async move {
                while let Some(mut guest) = receive.recv().await {
                    let path = path.clone();
                    tokio::spawn(async move {
                        if let Ok(mut host) = UnixStream::connect(path).await {
                            let _ = tokio::io::copy_bidirectional_with_sizes(
                                &mut guest, &mut host, 65536, 65536,
                            )
                            .await;
                        }
                    });
                }
            });
        })?;
    Ok(send)
}
