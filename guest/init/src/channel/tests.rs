use super::*;

#[test]
fn only_the_hosts_end_of_the_vsock_channel_is_served() {
    assert!(served(libc::VMADDR_CID_HOST));
    assert_eq!(libc::VMADDR_CID_HOST, 2);
}

#[test]
fn a_call_from_inside_the_machine_is_not_served() {
    assert!(!served(libc::VMADDR_CID_LOCAL), "the loopback, CID 1");
    assert!(!served(3), "the machine's own CID, as the vmm gives it");
    assert!(!served(libc::VMADDR_CID_HYPERVISOR));
    assert!(!served(libc::VMADDR_CID_ANY));
    assert!(!served(42));
}

#[test]
fn a_unix_listener_is_not_taken_for_the_vsock_channel() {
    let dir = tempfile::tempdir().expect("a directory");
    let listener =
        std::os::unix::net::UnixListener::bind(dir.path().join("init")).expect("a listener");
    assert!(!on_vsock(listener.as_raw_fd()).expect("its domain"));
}

#[tokio::test]
async fn a_unix_listener_serves_every_connection_as_before() {
    use tokio_stream::StreamExt;
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join("init");
    let listener = std::os::unix::net::UnixListener::bind(&path).expect("a listener");
    let mut incoming = incoming(listener.as_raw_fd()).expect("taking connections");
    let _client = std::os::unix::net::UnixStream::connect(&path).expect("a connection");
    let served = tokio::time::timeout(std::time::Duration::from_secs(5), incoming.next())
        .await
        .expect("served in time");
    assert!(matches!(served, Some(Ok(_))), "{served:?}");
}

const ALONE: &str = "VIRTAX_INIT_TEST_OUT_OF_FILES";

/// Init out of files waits a moment before it takes the next connection, and
/// does not spin: run in a process of its own, as it lowers its limit.
#[test]
fn init_out_of_files_waits_before_it_takes_the_next_connection() {
    let child =
        std::process::Command::new(std::env::current_exe().expect("the test's own program"))
            .args([
                "--exact",
                "channel::tests::inside_out_of_files_the_loop_waits",
                "--ignored",
            ])
            .env(ALONE, "1")
            .output()
            .expect("the test's own program runs");
    let said = String::from_utf8_lossy(&child.stdout);
    assert!(said.contains("test result: ok. 1 passed"), "{said}");
}

#[test]
#[ignore = "run in a process of its own by init_out_of_files_waits_before_it_takes_the_next_connection"]
fn inside_out_of_files_the_loop_waits() {
    if std::env::var_os(ALONE).is_none() {
        return;
    }
    // Two threads: a loop that spins holds one, and the test's own timer
    // runs on the other, so it ends and says so instead of hanging.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let dir = tempfile::tempdir().expect("a directory");
        let at = dir.path().join("listening");
        let listener = std::os::unix::net::UnixListener::bind(&at).expect("a listener");
        let _waiting = std::os::unix::net::UnixStream::connect(&at).expect("a caller waits");
        let fd = std::os::fd::IntoRawFd::into_raw_fd(listener);
        // Every file this process may open is taken before the loop starts,
        // so that its first accept already finds none free.
        let mut held = Vec::new();
        while let Ok(file) = std::fs::File::open("/dev/null") {
            held.push(file);
        }
        ACCEPTS.store(0, Ordering::Relaxed);
        let mut stream = incoming(fd).expect("the loop starts");
        let taken = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio_stream::StreamExt::next(&mut stream),
        )
        .await;
        let asked = ACCEPTS.load(Ordering::Relaxed);
        assert!(taken.is_err(), "out of files, nothing is taken: {taken:?}");
        assert!(
            asked <= 20,
            "the loop asked {asked} times in a second: it spins"
        );
        drop(held);
    });
}
