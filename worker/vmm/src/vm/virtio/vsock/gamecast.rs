//! Opt-in local video path for a Venus machine. The host makes the connection
//! to a fixed guest service. There is no routable address, guest-selected
//! destination or forwarding of ports from the machine.
use super::Connector;
use std::fs::{self, Permissions};
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::thread::JoinHandle;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::oneshot;

const PORT: u32 = 4731;

pub(super) struct Bridge {
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
    _socket: Socket,
}

struct Socket {
    path: PathBuf,
    identity: (u64, u64),
}

impl Drop for Socket {
    fn drop(&mut self) {
        if let Ok(file) = self.path.symlink_metadata()
            && (file.dev(), file.ino()) == self.identity
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

impl Bridge {
    pub(super) fn configured(connector: Connector) -> io::Result<Option<Self>> {
        if std::env::var_os("VIRTAX_GAMECAST").is_none_or(|v| v != "1") {
            return Ok(None);
        }
        let dir = std::env::var_os("VIRTAX_VIRGL_DIR")
            .map(PathBuf::from)
            .ok_or_else(|| io::Error::other("gamecast needs a private graphics directory"))?;
        Self::start(dir, connector).map(Some)
    }

    fn start(dir: PathBuf, connector: Connector) -> io::Result<Self> {
        let meta = dir.symlink_metadata()?;
        if !dir.is_absolute() || !meta.is_dir() || meta.mode() & 0o077 != 0 {
            return Err(io::Error::other("expected a private graphics directory"));
        }
        let path = dir.join("gamecast.sock");
        let listener = UnixListener::bind(&path)?;
        let file = path.symlink_metadata()?;
        let socket = Socket {
            path,
            identity: (file.dev(), file.ino()),
        };
        fs::set_permissions(&socket.path, Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        let (stop, stopped) = oneshot::channel();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let listener = {
            let _enter = runtime.enter();
            tokio::net::UnixListener::from_std(listener)?
        };
        let thread = std::thread::Builder::new()
            .name("virtax-video".into())
            .spawn(move || {
                runtime.block_on(async {
                    tokio::select! {
                        _ = stopped => {}
                        _ = serve(listener, connector) => {}
                    }
                });
            })?;
        Ok(Self {
            stop: Some(stop),
            thread: Some(thread),
            _socket: socket,
        })
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

async fn serve(listener: tokio::net::UnixListener, connector: Connector) {
    // Only one relay ever reads the VM. While it is live, a single waiting
    // encoder can initialize from a host-generated black frame. Its real
    // connection cannot open until the previous guest stream has closed.
    let mut next = accept(&listener).await;
    while let Ok((host, fps)) = next {
        let playing = async {
            if let Ok(mut guest) = connector.connect(PORT).await
                && guest.write_all(&[b'v', fps]).await.is_ok()
            {
                let _ = relay(host, guest).await;
            }
        };
        ((), next) = tokio::join!(playing, accept(&listener));
    }
}

async fn accept(listener: &tokio::net::UnixListener) -> io::Result<(UnixStream, u8)> {
    loop {
        let (mut host, _) = listener.accept().await?;
        if let Ok(fps) = video_request(&mut host).await {
            return Ok((host, fps));
        }
    }
}

async fn video_request(host: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> io::Result<u8> {
    let mut role = host.read_u8().await?;
    if role == b'p' {
        // A host encoder may request one black 1080p NV12 frame for a
        // resume or video change. Wait for the real request before even
        // opening vsock. No guest pixels or old references are retained.
        const PIXELS: usize = 1920 * 1080;
        let mut frame = vec![128u8; PIXELS * 3 / 2];
        frame[..PIXELS].fill(16);
        host.write_all(&frame).await?;
        drop(frame);
        role = host.read_u8().await?;
    }
    if role == b'v' {
        let fps = host.read_u8().await?;
        if matches!(fps, 30 | 60 | 90 | 120) {
            return Ok(fps);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "expected a video request",
    ))
}

async fn copy(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    size: usize,
) -> io::Result<()> {
    let mut buf = vec![0; size];
    loop {
        let len = reader.read(&mut buf).await?;
        if len == 0 {
            return Ok(());
        }
        writer.write_all(&buf[..len]).await?;
    }
}

async fn relay(
    host: impl AsyncRead + AsyncWrite + Unpin,
    guest: impl AsyncRead + AsyncWrite + Unpin,
) -> io::Result<()> {
    let (commands, encoder) = tokio::io::split(host);
    let (frames, capture) = tokio::io::split(guest);
    tokio::select! {
        result = copy(commands, capture, 1024) => result,
        result = copy(frames, encoder, 128 * 1024) => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vm::virtio::vsock::Vsock;
    use std::os::unix::fs::symlink;
    use std::time::Duration;
    use tokio::io::duplex;

    #[tokio::test]
    async fn primer_only_touches_the_host_and_leaves_credits_for_the_guest() -> io::Result<()> {
        let (mut client, mut server) = duplex(4096);
        let request = tokio::spawn(async move {
            let fps = video_request(&mut server).await?;
            let credit = server.read_u8().await?;
            Ok::<_, io::Error>((fps, credit))
        });
        client.write_all(b"p").await?;
        let mut frame = vec![0u8; 1920 * 1080 * 3 / 2];
        client.read_exact(&mut frame).await?;
        assert!(frame[..1920 * 1080].iter().all(|&v| v == 16));
        assert!(frame[1920 * 1080..].iter().all(|&v| v == 128));
        assert!(!request.is_finished());
        client.write_all(b"vxf").await?;
        assert_eq!(request.await.unwrap()?, (120, b'f'));
        Ok(())
    }

    #[tokio::test]
    async fn a_cancelled_primer_does_not_take_the_next_video_slot() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("video.sock");
        let listener = tokio::net::UnixListener::bind(&path)?;
        let next = tokio::spawn(async move { accept(&listener).await });
        let mut abandoned = UnixStream::connect(&path).await?;
        abandoned.write_all(b"p").await?;
        let mut frame = vec![0; 1920 * 1080 * 3 / 2];
        abandoned.read_exact(&mut frame).await?;
        assert!(!next.is_finished());
        drop(abandoned);
        let mut client = UnixStream::connect(&path).await?;
        client.write_all(b"vZf").await?;
        let (mut host, fps) = tokio::time::timeout(Duration::from_secs(2), next).await???;
        assert_eq!(fps, 90);
        assert_eq!(host.read_u8().await?, b'f');
        Ok(())
    }

    #[tokio::test]
    async fn only_video_can_open_the_guest() -> io::Result<()> {
        for (command, fps) in [(b"v<", Some(60)), (b"ax", None), (b"v!", None)] {
            let (mut client, mut server) = duplex(16);
            client.write_all(command).await?;
            drop(client);
            assert_eq!(video_request(&mut server).await.ok(), fps);
        }
        Ok(())
    }

    #[tokio::test]
    async fn one_raw_frame_crosses_in_order_and_host_eof_releases_guest() {
        let (mut host, local) = duplex(4096);
        let (remote, mut guest) = duplex(4096);
        let bridge = tokio::spawn(relay(local, remote));
        let frame = (0..1920 * 1080 * 3 / 2)
            .map(|n| (n % 241) as u8)
            .collect::<Vec<_>>();
        tokio::time::timeout(Duration::from_secs(3), async {
            host.write_all(b"vxf").await.unwrap();
            let mut command = [0; 3];
            guest.read_exact(&mut command).await.unwrap();
            assert_eq!(&command, b"vxf");
            let mut result = vec![0; frame.len()];
            tokio::try_join!(guest.write_all(&frame), host.read_exact(&mut result)).unwrap();
            assert_eq!(frame, result);
            drop(host);
            bridge.await.unwrap().unwrap();
            assert_eq!(guest.read(&mut command).await.unwrap(), 0);
        })
        .await
        .expect("waiting for the guest after the client disconnected");
    }

    #[tokio::test]
    async fn guest_eof_stops_the_encoder_even_with_the_command_side_open() {
        let (mut host, local) = duplex(4096);
        let (remote, guest) = duplex(4096);
        drop(guest);
        tokio::time::timeout(Duration::from_secs(1), relay(local, remote))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(host.read(&mut [0]).await.unwrap(), 0);
    }

    #[test]
    fn private_socket_lasts_only_for_this_machine() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_owned();
        fs::set_permissions(&dir, Permissions::from_mode(0o700))?;
        let path = dir.join("gamecast.sock");
        let device = Vsock::new()?;
        let bridge = Bridge::start(dir.clone(), device.connector())?;
        assert_eq!(path.metadata()?.mode() & 0o777, 0o600);
        assert!(Bridge::start(dir.clone(), device.connector()).is_err());
        let _client = std::os::unix::net::UnixStream::connect(&path)?;
        drop(bridge);
        assert!(!path.exists());
        let bridge = Bridge::start(dir, device.connector())?;
        fs::remove_file(&path)?;
        fs::write(&path, b"replacement")?;
        drop(bridge);
        assert_eq!(fs::read(path)?, b"replacement");
        Ok(())
    }

    #[test]
    fn no_shared_or_redirected_directory() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_owned();
        let device = Vsock::new()?;
        fs::set_permissions(&dir, Permissions::from_mode(0o777))?;
        assert!(Bridge::start(dir.clone(), device.connector()).is_err());
        fs::set_permissions(&dir, Permissions::from_mode(0o700))?;
        let link = dir.join("other");
        symlink(&dir, &link)?;
        assert!(Bridge::start(link, device.connector()).is_err());
        assert!(!dir.join("gamecast.sock").exists());
        Ok(())
    }
}
