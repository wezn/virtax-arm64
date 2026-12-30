use std::io;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub struct Borrowed(pub RawFd);

impl AsRawFd for Borrowed {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

pub fn watch(fd: RawFd) -> io::Result<AsyncFd<Borrowed>> {
    // SAFETY: the descriptors watched this way are the root's, which stay open while the library runs.
    unsafe { AsyncFd::register(Borrowed(fd)) }.map_err(io::Error::from)
}

pub fn nonblocking(fd: RawFd) -> io::Result<()> {
    // SAFETY: F_GETFL and F_SETFL only read and set the status flags of an open descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    // SAFETY: as above.
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Whether a peer of the vsock channel at `cid` is served: the host's end
/// alone. A connection made from inside the machine to its own end comes
/// from the loopback (`VMADDR_CID_LOCAL`) or from the machine's own CID,
/// and the vmm's device never puts any source but the host's on what it
/// brings in, so nothing inside the machine can pass for the host.
pub fn served(cid: u32) -> bool {
    cid == libc::VMADDR_CID_HOST
}

/// How many connections from inside the machine were closed unserved.
static REFUSED: AtomicU64 = AtomicU64::new(0);

/// Whether `listener` is a vsock socket, whose peers are looked at.
fn on_vsock(listener: RawFd) -> io::Result<bool> {
    let mut domain: libc::c_int = 0;
    let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: SO_DOMAIN writes one c_int into `domain`, whose size `length` says.
    let got = unsafe {
        libc::getsockopt(
            listener,
            libc::SOL_SOCKET,
            libc::SO_DOMAIN,
            std::ptr::from_mut(&mut domain).cast(),
            &raw mut length,
        )
    };
    if got < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(domain == libc::AF_VSOCK)
}

/// Takes the next connection off `listener`. On the vsock channel a peer
/// that is not the host is closed at once, before a byte of it is read,
/// and `None` is answered; the first such connection is told, the rest
/// only counted, so that a loop inside the machine floods no log.
fn accepted(listener: RawFd, vsock: bool) -> io::Result<Option<RawFd>> {
    #[cfg(test)]
    ACCEPTS.fetch_add(1, Ordering::Relaxed);
    if !vsock {
        // SAFETY: accept4 on the open listening socket, with no address wanted.
        let accepted = unsafe {
            libc::accept4(
                listener,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            )
        };
        return match accepted {
            accepted if accepted < 0 => Err(io::Error::last_os_error()),
            accepted => Ok(Some(accepted)),
        };
    }
    // SAFETY: sockaddr_vm is plain data, for which all zeroes is a value.
    let mut peer: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
    let mut length = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
    // SAFETY: accept4 on the open listening socket writes at most `length` bytes of the peer's address into `peer`.
    let accepted = unsafe {
        libc::accept4(
            listener,
            std::ptr::from_mut(&mut peer).cast(),
            &raw mut length,
            libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
        )
    };
    if accepted < 0 {
        return Err(io::Error::last_os_error());
    }
    let whole = length as usize >= std::mem::size_of::<libc::sockaddr_vm>();
    if whole && peer.svm_family == libc::AF_VSOCK as libc::sa_family_t && served(peer.svm_cid) {
        return Ok(Some(accepted));
    }
    // SAFETY: `accepted` is the connection just taken, which nothing else holds.
    unsafe { libc::close(accepted) };
    if REFUSED.fetch_add(1, Ordering::Relaxed) == 0 {
        tracing::info!(
            cid = peer.svm_cid,
            "a connection to init from inside the machine is closed unserved, as every one after it"
        );
    }
    Ok(None)
}

/// How long init waits before it takes the next connection when it is out
/// of files.
const OUT_OF_FILES_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// How often init says it is out of files, at most.
const OUT_OF_FILES_SAID_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

fn out_of_files(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

/// Whether it is time to say again that init is out of files.
fn said_out_of_files() -> bool {
    static LAST: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let mut last = LAST
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = std::time::Instant::now();
    let due = last.is_none_or(|last| now.duration_since(last) >= OUT_OF_FILES_SAID_EVERY);
    if due {
        *last = Some(now);
    }
    due
}

/// How often the loop has asked for a connection, for a test.
#[cfg(test)]
pub(crate) static ACCEPTS: AtomicU64 = AtomicU64::new(0);

pub fn incoming(listener: RawFd) -> io::Result<ReceiverStream<io::Result<UnixStream>>> {
    let vsock = on_vsock(listener)?;
    nonblocking(listener)?;
    let listener = watch(listener)?;
    let (send, receive) = mpsc::channel(16);
    tokio::spawn(async move {
        loop {
            let mut ready = match listener.readable().await {
                Ok(ready) => ready,
                Err(error) => {
                    tracing::error!(%error, "cannot wait for connections");
                    return;
                }
            };
            let accepted = match accepted(listener.get_ref().0, vsock) {
                Ok(Some(accepted)) => accepted,
                Ok(None) => continue,
                Err(error) => {
                    match error.kind() {
                        io::ErrorKind::WouldBlock => ready.clear_ready(),
                        _ if out_of_files(&error) => {
                            // Out of files: what frees one comes later, so
                            // init waits a moment, and says so at intervals.
                            if said_out_of_files() {
                                tracing::warn!(%error, "init is out of files: it takes no connection for now and tries again");
                            }
                            tokio::time::sleep(OUT_OF_FILES_WAIT).await;
                        }
                        _ => tracing::warn!(%error, "cannot accept a connection"),
                    }
                    continue;
                }
            };
            // SAFETY: accept4 returned a new connected stream socket that nothing else owns.
            let stream = unsafe { std::os::unix::net::UnixStream::from_raw_fd(accepted) };
            if send.send(UnixStream::from_std(stream)).await.is_err() {
                return;
            }
        }
    });
    Ok(ReceiverStream::new(receive))
}

#[cfg(test)]
mod tests;

pub fn own<T: AsRawFd>(owned: T) -> io::Result<AsyncFd<T>> {
    nonblocking(owned.as_raw_fd())?;
    // SAFETY: `owned` owns its descriptor, which stays open for as long as the `AsyncFd` holds it.
    unsafe { AsyncFd::register(owned) }.map_err(io::Error::from)
}

pub async fn read<T: AsRawFd>(from: &AsyncFd<T>, buffer: &mut [u8]) -> io::Result<usize> {
    from.async_io(Interest::READABLE, |inner| {
        // SAFETY: reading into a buffer that lives across the call.
        let read =
            unsafe { libc::read(inner.as_raw_fd(), buffer.as_mut_ptr().cast(), buffer.len()) };
        match usize::try_from(read) {
            Ok(read) => Ok(read),
            Err(_) => match io::Error::last_os_error() {
                error if error.raw_os_error() == Some(libc::EIO) => Ok(0),
                error => Err(error),
            },
        }
    })
    .await
}

pub async fn read_exact<T: AsRawFd>(from: &AsyncFd<T>, buffer: &mut [u8]) -> io::Result<()> {
    let mut got = 0;
    while let Some(rest) = buffer.get_mut(got..).filter(|rest| !rest.is_empty()) {
        match read(from, rest).await? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            read => got += read,
        }
    }
    Ok(())
}

pub async fn write_all<T: AsRawFd>(to: &AsyncFd<T>, bytes: &[u8]) -> io::Result<()> {
    write_counting(to, bytes, &std::sync::atomic::AtomicU64::new(0)).await
}

/// Writes all of `bytes`, adding to `counted` what each write took, so that
/// a write cut half way has counted what reached `to`, and no more.
pub async fn write_counting<T: AsRawFd>(
    to: &AsyncFd<T>,
    bytes: &[u8],
    counted: &std::sync::atomic::AtomicU64,
) -> io::Result<()> {
    let mut sent = 0;
    while let Some(rest) = bytes.get(sent..).filter(|rest| !rest.is_empty()) {
        let written = to
            .async_io(Interest::WRITABLE, |inner| {
                // SAFETY: writing from a buffer that lives across the call.
                let written =
                    unsafe { libc::write(inner.as_raw_fd(), rest.as_ptr().cast(), rest.len()) };
                usize::try_from(written).map_err(|_| io::Error::last_os_error())
            })
            .await?;
        sent += written;
        counted.fetch_add(written as u64, std::sync::atomic::Ordering::Relaxed);
    }
    Ok(())
}
