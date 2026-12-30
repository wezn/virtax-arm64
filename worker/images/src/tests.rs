use std::fs::File;
use std::path::Path;
use std::process::Command;

use super::*;

fn sbin(program: &str, arguments: &[&str], path: &Path) -> (i32, String) {
    let output = Command::new(Path::new("/usr/sbin").join(program))
        .args(arguments)
        .arg(path)
        .env("LC_ALL", "C")
        .output()
        .expect("e2fsprogs are installed");
    let mut said = String::from_utf8_lossy(&output.stdout).into_owned();
    said.push_str(&String::from_utf8_lossy(&output.stderr));
    (output.status.code().unwrap_or(-1), said)
}

fn clean(path: &Path) {
    let (code, said) = sbin("e2fsck", &["-f", "-n"], path);
    assert_eq!(code, 0, "{said}");
}

fn header(path: &Path, field: &str) -> String {
    let (code, said) = sbin("dumpe2fs", &["-h"], path);
    assert_eq!(code, 0, "{said}");
    said.lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .unwrap_or_else(|| panic!("no {field} in {said}"))
        .trim()
        .to_owned()
}

const GIB: u64 = 1 << 30;

fn public() -> Reach {
    Reach::Public(Public::default())
}

/// Public reach, with the loopback address the tests serve on taken for a
/// public one.
pub(crate) fn here() -> Public {
    Public::default().treating_as_public(std::net::Ipv4Addr::LOCALHOST.into())
}

#[test]
fn the_go_library_is_linked_in_and_answers() {
    assert!(go_version().starts_with("go"));
}

#[test]
fn an_empty_disk_is_a_clean_writable_file_system_of_its_size() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("disk");
    let mut file = File::create_new(&path).expect("a new file");
    let written = empty(&mut file).expect("an empty file system");
    assert!(written.bytes > 0 && written.bytes < 64 << 20, "{written:?}");
    drop(file);

    finish(&path, GIB).expect("finished");

    clean(&path);
    assert_eq!(
        header(&path, "Block count").parse::<u64>().ok(),
        Some(GIB / 4096)
    );
    let features = header(&path, "Filesystem features");
    for feature in ["has_journal", "dir_index", "metadata_csum"] {
        assert!(features.contains(feature), "{features}");
    }
    assert!(!features.contains("read-only"), "{features}");
    let (code, said) = sbin("debugfs", &["-R", "ls -l /"], &path);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("lost+found"), "{said}");
}

fn alpine(size: u64) -> (tempfile::TempDir, std::path::PathBuf, Converted) {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("disk");
    let mut file = File::create_new(&path).expect("a new file");
    let image = ImageName::new("docker.io/library/alpine:3.20");
    let digest = resolve(&image, None, &public()).expect("alpine resolves");
    let converted = convert(
        &image,
        &digest,
        None,
        &public(),
        &std::env::temp_dir(),
        &mut file,
    )
    .expect("alpine converts");
    drop(file);
    finish(&path, size).expect("finished");
    (directory, path, converted)
}

#[test]
#[ignore = "fetches alpine from Docker Hub"]
fn alpine_becomes_a_clean_file_system_with_its_files_and_what_it_says_to_run() {
    let (_directory, path, converted) = alpine(GIB);

    clean(&path);
    let (code, said) = sbin("debugfs", &["-R", "ls -l /etc"], &path);
    assert_eq!(code, 0, "{said}");
    for file in ["alpine-release", "passwd", "os-release"] {
        assert!(said.contains(file), "no /etc/{file} in {said}");
    }
    let (code, said) = sbin("debugfs", &["-R", "cat /etc/alpine-release"], &path);
    assert_eq!(code, 0, "{said}");
    assert!(said.starts_with("3.20."), "{said}");

    let says = converted.says;
    assert_eq!(says.image, ImageName::new("docker.io/library/alpine:3.20"));
    assert!(says.command.is_empty(), "{says:?}");
    assert_eq!(says.args, ["/bin/sh"]);
    assert!(
        says.env
            .get("PATH")
            .is_some_and(|path| path.contains("/usr/bin")),
        "{says:?}"
    );
    assert_eq!(says.workdir.as_deref(), Some("/"));
    assert_eq!(says.user, None);
}

#[test]
#[ignore = "fetches alpine from Docker Hub"]
fn alpine_grown_to_twenty_gib_has_as_many_inodes_as_mke2fs_gives() {
    let (_directory, path, _converted) = alpine(20 * GIB);

    clean(&path);
    assert_eq!(header(&path, "Inode count"), "1310720");
}

#[test]
#[ignore = "asks Docker Hub"]
fn an_image_that_does_not_exist_is_no_such_image() {
    let image = ImageName::new("docker.io/library/virtax-no-such-image:never");
    let failed = resolve(&image, None, &public());
    assert!(
        matches!(&failed, Err(ImageError::NoSuchImage { image: named, .. }) if *named == image),
        "{failed:?}"
    );
}

const SOME_DIGEST: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";

#[test]
fn a_name_that_is_not_an_image_name_is_no_such_image() {
    let mut file = tempfile::tempfile().expect("a temporary file");
    let image = ImageName::new("Not An Image!");
    let failed = convert(
        &image,
        &ImageDigest::new(SOME_DIGEST),
        None,
        &public(),
        &std::env::temp_dir(),
        &mut file,
    );
    assert!(
        matches!(failed, Err(ImageError::NoSuchImage { .. })),
        "{failed:?}"
    );
    let failed = resolve(&image, None, &public());
    assert!(
        matches!(failed, Err(ImageError::NoSuchImage { .. })),
        "{failed:?}"
    );
}

#[test]
fn a_digest_that_is_not_a_digest_is_no_such_image_and_nothing_is_fetched() {
    let mut file = tempfile::tempfile().expect("a temporary file");
    let image = ImageName::new("registry.invalid/library/alpine:3.20");
    for digest in ["latest", "sha256:abc", "md5:0000"] {
        let failed = convert(
            &image,
            &ImageDigest::new(digest),
            None,
            &public(),
            &std::env::temp_dir(),
            &mut file,
        );
        assert!(
            matches!(&failed, Err(ImageError::NoSuchImage { reason, .. }) if !reason.contains("registry.invalid")),
            "{digest}: {failed:?}"
        );
    }
}

#[test]
#[ignore = "asks Docker Hub"]
fn alpine_resolves_to_the_digest_of_its_manifest_for_this_architecture() {
    let digest = resolve(
        &ImageName::new("docker.io/library/alpine:3.20"),
        None,
        &public(),
    )
    .expect("alpine resolves");
    let hex = digest
        .as_str()
        .strip_prefix("sha256:")
        .unwrap_or_else(|| panic!("{digest}"));
    assert!(
        hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "{digest}"
    );
    let again = resolve(&ImageName::new(format!("alpine@{digest}")), None, &public())
        .expect("alpine resolves by its digest");
    assert_eq!(again, digest);
}

#[test]
#[ignore = "asks Docker Hub"]
fn a_digest_from_another_image_is_not_fetched_under_this_name() {
    let mut file = tempfile::tempfile().expect("a temporary file");
    let failed = convert(
        &ImageName::new("docker.io/library/alpine:3.20"),
        &ImageDigest::new(SOME_DIGEST),
        None,
        &public(),
        &std::env::temp_dir(),
        &mut file,
    );
    assert!(
        matches!(failed, Err(ImageError::NoSuchImage { .. })),
        "{failed:?}"
    );
}

struct Refusing;

impl Sink for Refusing {
    fn write_at(&mut self, _offset: u64, _bytes: &[u8]) -> io::Result<()> {
        Err(io::Error::other("full"))
    }
}

#[test]
fn a_sink_that_refuses_a_write_ends_the_writing_with_its_own_error() {
    let failed = empty(&mut Refusing);
    assert!(
        matches!(&failed, Err(EmptyError::Sink(error)) if error.to_string() == "full"),
        "{failed:?}"
    );
}

struct Panicking;

impl Sink for Panicking {
    fn write_at(&mut self, _offset: u64, _bytes: &[u8]) -> io::Result<()> {
        panic!("the sink panicked");
    }
}

#[test]
#[should_panic(expected = "the sink panicked")]
fn a_sink_that_panics_panics_the_caller() {
    let _ = empty(&mut Panicking);
}

pub(crate) struct Memory(pub(crate) Vec<u8>);

impl Sink for Memory {
    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let start = usize::try_from(offset).map_err(io::Error::other)?;
        let end = start + bytes.len();
        if self.0.len() < end {
            self.0.resize(end, 0);
        }
        self.0[start..end].copy_from_slice(bytes);
        Ok(())
    }
}

fn serve(status: &'static str, body: Vec<u8>) -> String {
    serve_each(vec![(status, body)])
}

/// Serves on 127.0.0.1 one answer to each request, in order: the URL.
fn serve_each(answers: Vec<(&'static str, Vec<u8>)>) -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("an address");
    std::thread::spawn(move || {
        for (status, body) in answers {
            let (mut stream, _) = listener.accept().expect("a connection");
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).expect("a head");
            stream.write_all(&body).expect("a body");
        }
    });
    format!("http://{address}/disk.raw")
}

#[test]
fn a_url_whose_server_answers_too_many_requests_or_unavailable_is_busy_not_unreadable() {
    for status in ["429 Too Many Requests", "503 Service Unavailable"] {
        let url = serve(status, Vec::new());
        let failed = from_url(&url, &here(), &mut Memory(Vec::new()));
        assert!(
            matches!(&failed, Err(UrlError::Busy { reason, .. }) if reason.contains(status)),
            "{status}: {failed:?}"
        );
    }
}

#[test]
fn a_disk_from_a_url_holds_what_it_serves_byte_for_byte() {
    let served: Vec<u8> = (0..3 << 20).map(|at: u32| (at % 251) as u8).collect();
    let url = serve("200 OK", served.clone());
    let mut sink = Memory(Vec::new());
    let bytes = from_url(&url, &here(), &mut sink).expect("the disk arrives");
    assert_eq!(bytes, served.len() as u64);
    assert!(sink.0 == served);
}

fn stall_after_the_head() -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("an address");
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("a connection");
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\n\r\nsome")
            .expect("a head");
        std::thread::sleep(std::time::Duration::from_secs(30));
    });
    format!("http://{address}/disk.raw")
}

#[test]
fn a_url_that_stops_sending_fails_once_nothing_came_for_the_stall() {
    let url = stall_after_the_head();
    let started = std::time::Instant::now();
    let outcome = crate::go::from_url_stalling(
        &url,
        &here().told(),
        std::time::Duration::from_secs(1),
        &mut Memory(Vec::new()),
    );
    assert!(
        matches!(&outcome, crate::go::Outcome::Busy(reason) if reason.contains("nothing came from the address for 1s")),
        "a stalled download fails with the reason"
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

#[test]
fn a_url_that_answers_with_a_failure_is_unreadable() {
    let url = serve("404 Not Found", Vec::new());
    let failed = from_url(&url, &here(), &mut Memory(Vec::new()));
    assert!(
        matches!(&failed, Err(UrlError::Unreadable { reason, .. }) if reason.contains("404")),
        "{failed:?}"
    );
}

#[test]
fn a_file_system_larger_than_the_size_asked_for_is_too_small() {
    let mut file = tempfile::NamedTempFile::new().expect("a temporary file");
    let written = empty(file.as_file_mut()).expect("an empty file system");
    let failed = finish(file.path(), written.bytes / 2);
    assert!(
        matches!(failed, Err(FinishError::TooSmall { .. })),
        "{failed:?}"
    );
}

#[test]
fn a_wait_says_how_often_it_was_asked_since_when_and_when_next() {
    let since = std::time::UNIX_EPOCH
        + std::time::Duration::from_secs(2 * 86_400 + 14 * 3600 + 2 * 60 + 30);
    assert_eq!(
        crate::asked_again(3, since, std::time::Duration::from_secs(60)),
        "asked 3 times since 14:02 UTC, again in 1m"
    );
    assert_eq!(
        crate::asked_again(1, since, std::time::Duration::from_secs(4)),
        "asked once since 14:02 UTC, again in 4s"
    );
}

#[test]
fn a_url_is_shown_by_its_scheme_host_and_path_alone() {
    assert_eq!(
        crate::shown_url(
            "https://user:pw@bucket.s3.example:443/disks/a.raw?X-Amz-Signature=SECRET#part"
        ),
        "https://bucket.s3.example/disks/a.raw"
    );
    assert_eq!(crate::shown_url("not a url?SECRET"), "the URL");
}

#[test]
fn a_url_s_password_is_not_shown_whatever_it_holds() {
    for url in [
        "https://user:pa/SECRET@host.example/p?sig=SIG",
        "https://user:pa?SECRET@host.example/p",
        "https://user:pa#SECRET@host.example/p",
        "https://user:pa SECRET@host.example/p",
    ] {
        assert_eq!(crate::shown_url(url), "https://host.example/p", "{url}");
    }
    for url in [
        "https://[SECRET/p",
        "https://user:123/SECRET@host.example/p",
        "https://host.example/x?email=a@b.example",
        "https://host.example/npm/@scope/x",
    ] {
        assert_eq!(crate::shown_url(url), "the URL", "{url}");
    }
}

/// A query in a URL, as a presigned URL carries its signature.
const SIGNED: &str = "?X-Amz-Credential=KEY&X-Amz-Signature=SECRET";

#[test]
fn a_url_s_query_is_in_no_reason_however_it_fails() {
    let refused = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let closed = format!(
        "http://{}/disk.raw{SIGNED}",
        refused.local_addr().expect("an address")
    );
    drop(refused);
    let failures = [
        from_url(
            &format!("{}{SIGNED}", serve("404 Not Found", Vec::new())),
            &here(),
            &mut Memory(Vec::new()),
        ),
        from_url(
            &format!("{}{SIGNED}", serve("503 Service Unavailable", Vec::new())),
            &here(),
            &mut Memory(Vec::new()),
        ),
        from_url(&closed, &here(), &mut Memory(Vec::new())),
        from_url(
            &format!("{}{SIGNED}", serve_cut()),
            &here(),
            &mut Memory(Vec::new()),
        ),
    ];
    for failed in failures {
        let said = format!(
            "{:?} {}",
            failed,
            failed
                .as_ref()
                .map_or_else(ToString::to_string, |_| String::new())
        );
        assert!(failed.is_err(), "{said}");
        assert!(!said.contains("SECRET") && !said.contains("KEY"), "{said}");
        assert!(said.contains("/disk.raw"), "{said}");
    }
}

/// Serves on 127.0.0.1 a body cut short of the length its head says: the URL.
fn serve_cut() -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("an address");
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("a connection");
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\nConnection: close\r\n\r\nsome",
            )
            .expect("a head");
    });
    format!("http://{address}/disk.raw")
}

#[test]
fn a_url_whose_body_is_cut_short_of_its_length_is_busy() {
    let failed = from_url(&serve_cut(), &here(), &mut Memory(Vec::new()));
    assert!(
        matches!(&failed, Err(UrlError::Busy { reason, .. }) if reason.contains("the body ended before its length")),
        "{failed:?}"
    );
}

#[test]
fn a_source_from_a_url_is_logged_without_its_query() {
    let source = Source::Url {
        url: format!("https://bucket.example/a.raw{SIGNED}"),
    };
    let logged = format!("{source:?}");
    assert!(
        !logged.contains("SECRET") && logged.contains("https://bucket.example/a.raw"),
        "{logged}"
    );
}

/// Whether `why` ends as a disk that waits says it: "; asked {times} since
/// HH:MM UTC, again in {next}".
fn says_asked(why: &str, times: &str, next: &str) -> bool {
    let Some((_, after)) = why.rsplit_once(&format!("; asked {times} since ")) else {
        return false;
    };
    let Some(clock) = after.strip_suffix(&format!(" UTC, again in {next}")) else {
        return false;
    };
    let bytes = clock.as_bytes();
    bytes.len() == 5
        && bytes[2] == b':'
        && [0, 1, 3, 4].iter().all(|at| bytes[*at].is_ascii_digit())
}

/// The first pause of a make asked again, in milliseconds, in tests.
const FIRST_PAUSE_IN_TESTS: u64 = 50;

mod made {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use virtax_storage::engine::{self, Asking, LayerName, NodeName, PoolName, Segment};

    use super::*;

    const NODE: &str = "worker-1";
    const POOL: &str = "storage-1";
    const MIB: u64 = 1 << 20;

    #[derive(Default)]
    struct Cluster {
        next: AtomicU64,
        granted: Mutex<Vec<Granted>>,
        whole: Mutex<Vec<LayerName>>,
        waits: Mutex<Vec<Option<String>>>,
    }

    impl ClusterHooks for Cluster {
        fn grant(&self, _layer: &LayerName) -> Result<Granted, NotGranted> {
            let granted = Granted {
                on: PoolName::from(POOL),
                at: self.next.fetch_add(1, Ordering::Relaxed) * engine::SEGMENT,
            };
            self.granted
                .lock()
                .expect("not poisoned")
                .push(granted.clone());
            Ok(granted)
        }

        fn whole(&self, layer: &LayerName) {
            self.whole.lock().expect("not poisoned").push(layer.clone());
        }

        fn waiting(&self, why: Option<&str>) {
            self.waits
                .lock()
                .expect("not poisoned")
                .push(why.map(str::to_owned));
        }

        fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
            Ok(self
                .granted
                .lock()
                .expect("not poisoned")
                .iter()
                .filter(|granted| granted.on == *on && granted.at == at)
                .map(|granted| Segment {
                    on: granted.on.clone(),
                    at: granted.at,
                    usage: engine::Use::Held {
                        by: NodeName::from(NODE),
                        layer: engine::AnyLayer::Disk(LayerName::from("made")),
                    },
                })
                .collect())
        }
    }

    struct Over {
        layer: LayerName,
        size: u64,
        segments: Vec<Granted>,
    }

    impl engine::Cluster for Over {
        fn volume(
            &self,
            volume: &engine::VolumeName,
        ) -> Result<(engine::Volume, Vec<Segment>), Asking<engine::NoSuchVolume>> {
            let segments = self
                .segments
                .iter()
                .map(|granted| Segment {
                    on: granted.on.clone(),
                    at: granted.at,
                    usage: engine::Use::Sealed {
                        layer: engine::AnyLayer::Disk(self.layer.clone()),
                    },
                })
                .collect();
            let volume = engine::Volume {
                name: volume.clone(),
                size: self.size,
                chain: engine::Chain {
                    frozen: vec![self.layer.clone()],
                    live: None,
                },
                open: Some(NodeName::from(NODE)),
                left: None,
            };
            Ok((volume, segments))
        }

        fn segment(&self, _layer: engine::AnyLayer) -> Result<Segment, Asking<engine::PoolFull>> {
            Err(Asking::Unanswered(
                "a frozen volume takes no writes".to_owned(),
            ))
        }

        fn layer(
            &self,
            layer: &engine::MemoryLayerName,
        ) -> Result<Vec<Segment>, Asking<engine::NoSuchLayer>> {
            Err(Asking::No(engine::NoSuchLayer {
                layer: layer.clone(),
            }))
        }

        fn state(
            &self,
            point: &engine::PointId,
        ) -> Result<Vec<Segment>, Asking<engine::NoSuchPoint>> {
            Err(Asking::No(engine::NoSuchPoint {
                point: point.clone(),
            }))
        }

        fn place(&self, _on: &PoolName, _at: u64) -> Result<Vec<Segment>, String> {
            Err(String::from("a frozen volume takes no writes"))
        }

        fn tell(&self, _told: engine::Told) {}
    }

    /// A cluster whose disk is removed as soon as its first segment is
    /// granted: the layer is wanted no more.
    #[derive(Default)]
    struct RemovedAtFirst {
        next: AtomicU64,
        granted: Mutex<Vec<Granted>>,
        whole: Mutex<Vec<LayerName>>,
        removed: std::sync::atomic::AtomicBool,
    }

    impl ClusterHooks for RemovedAtFirst {
        fn grant(&self, _layer: &LayerName) -> Result<Granted, NotGranted> {
            let granted = Granted {
                on: PoolName::from(POOL),
                at: self.next.fetch_add(1, Ordering::Relaxed) * engine::SEGMENT,
            };
            self.granted
                .lock()
                .expect("not poisoned")
                .push(granted.clone());
            self.removed.store(true, Ordering::Release);
            Ok(granted)
        }

        fn whole(&self, layer: &LayerName) {
            self.whole.lock().expect("not poisoned").push(layer.clone());
        }

        fn wanted(&self) -> bool {
            !self.removed.load(Ordering::Acquire)
        }

        fn place(&self, on: &PoolName, at: u64) -> Result<Vec<Segment>, String> {
            Ok(self
                .granted
                .lock()
                .expect("not poisoned")
                .iter()
                .filter(|granted| granted.on == *on && granted.at == at)
                .map(|granted| Segment {
                    on: granted.on.clone(),
                    at: granted.at,
                    usage: engine::Use::Held {
                        by: NodeName::from(NODE),
                        layer: engine::AnyLayer::Disk(LayerName::from("made")),
                    },
                })
                .collect())
        }
    }

    /// A disk removed while its layer is made: the make ends, settled (no
    /// write of it still on its way to the pool), never tells the layer
    /// whole, and the bytes another layer then writes in the places it was
    /// granted stand: nothing of the make lands over them afterwards.
    #[test]
    fn a_make_whose_disk_is_removed_ends_settled_and_writes_nothing_after() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let scratch = directory.path().join("scratch");
        std::fs::create_dir(&scratch).expect("a scratch directory");
        let pool = directory.path().join(POOL);
        let pools = open_pools(
            &[(
                POOL.to_owned(),
                virtax_storage::config::PoolSource::File {
                    path: pool.clone(),
                    size: GIB,
                },
            )]
            .into(),
        )
        .expect("the pool volume opens");
        let cluster = Arc::new(RemovedAtFirst::default());
        let ended = make(
            &Source::Empty { size: 256 * MIB },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: &scratch,
                public: &here(),
                room: &Plenty,
            },
            cluster.clone(),
        );
        assert!(
            matches!(ended, Err(MakeError::NotWanted { settled: true })),
            "{ended:?}"
        );
        assert!(
            cluster.whole.lock().expect("not poisoned").is_empty(),
            "the layer is never told whole"
        );
        let granted = cluster.granted.lock().expect("not poisoned").clone();
        let file = std::fs::OpenOptions::new()
            .write(true)
            .read(true)
            .open(&pool)
            .expect("the pool file opens");
        let other = vec![0x5a_u8; 64 * 1024];
        for place in &granted {
            std::os::unix::fs::FileExt::write_all_at(&file, &other, place.at)
                .expect("another layer writes there");
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
        for place in &granted {
            let mut read = vec![0; other.len()];
            std::os::unix::fs::FileExt::read_exact_at(&file, &mut read, place.at)
                .expect("the place reads");
            assert!(
                read == other,
                "the other layer's bytes stand at {}",
                place.at
            );
        }
    }

    struct Back {
        _directory: tempfile::TempDir,
        made: crate::Made,
        read: std::path::PathBuf,
        scratch: std::path::PathBuf,
        waits: Vec<Option<String>>,
    }

    fn made(source: &Source) -> Back {
        made_reaching(source, &here())
    }

    /// As [`made`], with `public` the reach of what the disk is made from.
    fn made_reaching(source: &Source, public: &Public) -> Back {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let scratch = directory.path().join("scratch");
        std::fs::create_dir(&scratch).expect("a scratch directory");
        let pools = open_pools(
            &[(
                POOL.to_owned(),
                virtax_storage::config::PoolSource::File {
                    path: directory.path().join(POOL),
                    size: GIB,
                },
            )]
            .into(),
        )
        .expect("the pool volume opens");
        let cluster = Arc::new(Cluster::default());
        let layer = LayerName::from("base");
        let made = make(
            source,
            &layer,
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: &scratch,
                public,
                room: &Plenty,
            },
            cluster.clone(),
        )
        .expect("the layer is made");
        assert_eq!(made.layer, layer);
        assert_eq!(
            *cluster.whole.lock().expect("not poisoned"),
            std::slice::from_ref(&layer)
        );
        let segments = cluster.granted.lock().expect("not poisoned").clone();
        assert!(!segments.is_empty());

        let engine = engine::Engine::new(engine::EngineConfig {
            node: NodeName::from(NODE),
            local: directory.path().join("reader"),
            pools,
            chunk: engine::CHUNK,
            segment: engine::SEGMENT,
            cluster: Arc::new(Over {
                layer,
                size: made.size,
                segments,
            }),
            pieces: engine::PIECES,
        })
        .expect("an engine");
        let disk = engine.warm(&"root".into()).expect("the volume is warm");
        assert_eq!(disk.size(), made.size);
        let read = directory.path().join("read");
        let file = File::create_new(&read).expect("a new file");
        let mut buffer = vec![0; 4 * MIB as usize];
        let mut at = 0;
        while at < made.size {
            let len = (made.size - at).min(buffer.len() as u64) as usize;
            disk.read(at, &mut buffer[..len]).expect("the disk reads");
            std::os::unix::fs::FileExt::write_all_at(&file, &buffer[..len], at)
                .expect("the copy is written");
            at += len as u64;
        }
        let _ = engine.stop();
        let waits = cluster.waits.lock().expect("not poisoned").clone();
        Back {
            _directory: directory,
            made,
            read,
            scratch,
            waits,
        }
    }

    #[test]
    fn an_empty_disk_is_a_whole_frozen_layer_that_reads_back_as_a_clean_file_system() {
        let made = made(&Source::Empty { size: 256 * MIB });

        assert_eq!(made.made.size, 256 * MIB);
        assert_eq!(made.made.says, None);
        assert!(made.made.data > 0 && made.made.data < 64 * MIB);
        clean(&made.read);
        assert!(
            header(&made.read, "Filesystem features").contains("has_journal"),
            "a journal"
        );
        assert_eq!(
            std::fs::read_dir(&made.scratch)
                .expect("the scratch directory")
                .count(),
            0
        );
    }

    #[test]
    fn a_disk_from_a_url_reads_back_byte_for_byte_up_to_a_whole_sector() {
        let served: Vec<u8> = (0..(5 << 20) + 100)
            .map(|at: u32| (at % 251) as u8)
            .collect();
        let url = serve("200 OK", served.clone());

        let made = made(&Source::Url { url });

        assert_eq!(made.made.size, served.len().next_multiple_of(512) as u64);
        let read = std::fs::read(&made.read).expect("the copy reads");
        assert!(read[..served.len()] == served[..]);
        assert!(read[served.len()..].iter().all(|byte| *byte == 0));
    }

    /// Says what each wait was for, and that the last, once made, said none.
    /// The registry's library asks again itself once or twice before an
    /// answer reaches the make, so a make may wait fewer times than it was
    /// refused.
    fn waited_for(waits: &[Option<String>], words: &str) {
        let [whys @ .., last] = waits else {
            panic!("no waits: {waits:?}");
        };
        assert!(!whys.is_empty(), "the make waited: {waits:?}");
        let mut next = super::FIRST_PAUSE_IN_TESTS;
        for (times, why) in whys.iter().enumerate() {
            let why = why.as_deref().expect("a reason");
            let times = match times {
                0 => String::from("once"),
                more => format!("{} times", more + 1),
            };
            assert!(
                why.contains(words) && says_asked(why, &times, &format!("{}ms", next)),
                "{why}"
            );
            next *= 2;
        }
        assert_eq!(*last, None, "{waits:?}");
    }

    #[test]
    fn a_disk_from_an_image_whose_registry_answers_too_many_requests_twice_is_made_and_said_why_it_waited()
     {
        let (image, digest) = crate::served_tests::served_busy(
            vec![crate::served_tests::Layer::tar(crate::served_tests::a_tar())],
            2,
            ("429 Too Many Requests", Vec::new()),
        );
        let Reach::Public(public) = crate::served_tests::known(&image) else {
            unreachable!("the registry is reached as public");
        };
        let made = made_reaching(
            &Source::Image {
                image,
                digest,
                credentials: None,
                size: 256 * MIB,
                architecture: Architecture::of_this_host(),
            },
            &public,
        );

        assert!(made.made.says.is_some_and(|says| says.args == ["/hello"]));
        clean(&made.read);
        waited_for(&made.waits, "429 Too Many Requests");
    }

    #[test]
    fn a_disk_from_a_url_whose_server_answers_unavailable_twice_is_made_and_said_why_it_waited() {
        let served: Vec<u8> = (0..1 << 20).map(|at: u32| (at % 251) as u8).collect();
        let url = serve_each(vec![
            ("503 Service Unavailable", Vec::new()),
            ("429 Too Many Requests", Vec::new()),
            ("200 OK", served.clone()),
        ]);

        let made = made(&Source::Url { url });

        let read = std::fs::read(&made.read).expect("the copy reads");
        assert!(read[..served.len()] == served[..]);
        let [first, second, last] = &made.waits[..] else {
            panic!("two waits and their end: {:?}", made.waits);
        };
        assert!(
            first
                .as_deref()
                .is_some_and(|why| why.contains("503 Service Unavailable")
                    && says_asked(why, "once", "50ms")),
            "{first:?}"
        );
        assert!(
            second
                .as_deref()
                .is_some_and(|why| why.contains("429 Too Many Requests")
                    && says_asked(why, "2 times", "100ms")),
            "{second:?}"
        );
        assert_eq!(*last, None);
    }

    #[derive(Clone, Default)]
    struct Kept(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Kept {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("not poisoned")
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Kept {
        type Writer = Kept;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    fn a_url_s_query_reaches_neither_the_disk_s_waiting_nor_the_log() {
        let kept = Kept::default();
        let _logs = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(kept.clone())
                .finish(),
        );
        let _not_alone = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let url = serve_each(vec![
            ("503 Service Unavailable", Vec::new()),
            ("200 OK", vec![7; 4096]),
        ]);

        let made = made(&Source::Url {
            url: format!("{url}{SIGNED}"),
        });

        let logged = String::from_utf8(kept.0.lock().expect("not poisoned").clone()).expect("text");
        assert!(logged.contains("it is asked again"), "{logged}");
        assert!(
            !logged.contains("SECRET") && !logged.contains("KEY"),
            "{logged}"
        );
        let said = format!("{:?}", made.waits);
        assert!(
            said.contains("/disk.raw") && !said.contains("SECRET"),
            "{said}"
        );
    }

    /// A scratch file system with room for anything.
    struct Plenty;

    impl virtax_storage::vhost::Room for Plenty {
        fn free(&self) -> io::Result<virtax_storage::vhost::Free> {
            Ok(virtax_storage::vhost::Free {
                free: 1 << 50,
                total: 1 << 50,
            })
        }
    }

    /// A scratch file system of 100 GiB with 1 GiB free, under the 20 GiB
    /// a worker keeps, for its first `short` looks, and 100 GiB free after.
    struct ShortAtFirst {
        short: u64,
        looks: AtomicU64,
    }

    impl virtax_storage::vhost::Room for ShortAtFirst {
        fn free(&self) -> io::Result<virtax_storage::vhost::Free> {
            let look = self.looks.fetch_add(1, Ordering::Relaxed);
            Ok(virtax_storage::vhost::Free {
                free: if look < self.short { GIB } else { 100 * GIB },
                total: 100 * GIB,
            })
        }
    }

    /// A scratch file system of 100 GiB that has free what the worker keeps
    /// (20 GiB) and `over` more, less what is in `scratch` now.
    struct Measured {
        scratch: std::path::PathBuf,
        over: u64,
    }

    fn used(path: &Path) -> u64 {
        std::fs::read_dir(path).map_or(0, |entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| match entry.file_type() {
                    Ok(kind) if kind.is_dir() => used(&entry.path()),
                    _ => entry.metadata().map_or(0, |metadata| metadata.len()),
                })
                .sum()
        })
    }

    impl virtax_storage::vhost::Room for Measured {
        fn free(&self) -> io::Result<virtax_storage::vhost::Free> {
            Ok(virtax_storage::vhost::Free {
                free: (20 * GIB + self.over).saturating_sub(used(&self.scratch)),
                total: 100 * GIB,
            })
        }
    }

    /// A make keeps room for what it writes twice, once in scratch and once in
    /// the engine's log as it imports it: what fits once and not twice waits,
    /// and what fits twice is made.
    #[test]
    fn a_make_whose_bytes_fit_once_and_not_twice_over_what_is_kept_waits() {
        let body = vec![7u8; 8 * MIB as usize];
        for (over, waits) in [(12 * MIB, true), (40 * MIB, false)] {
            let directory = tempfile::tempdir().expect("a temporary directory");
            let scratch = directory.path().join("scratch");
            std::fs::create_dir(&scratch).expect("a scratch directory");
            let pools = file_pool(directory.path());
            let room = Measured {
                scratch: scratch.clone(),
                over,
            };
            let source = Source::Url {
                url: serve("200 OK", body.clone()),
            };
            let making = Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: &scratch,
                public: &here(),
                room: &room,
            };
            match waits {
                true => {
                    let cluster = Arc::new(RemovedWhileWaiting::default());
                    let ended = make(&source, &LayerName::from("base"), &making, cluster.clone());
                    assert!(
                        matches!(ended, Err(MakeError::NotWanted { settled: true })),
                        "{ended:?}"
                    );
                    let waits = cluster.waits.lock().expect("not poisoned").clone();
                    assert!(
                        matches!(&waits[..], [Some(why), None] if why.starts_with(
                            "its disk waits for room on the worker worker-1's own disk, which has 20.0 GiB free, under the 20 GiB it keeps for itself; asked "
                        )),
                        "{waits:?}"
                    );
                }
                false => {
                    let cluster = Arc::new(Cluster::default());
                    let made = make(&source, &LayerName::from("base"), &making, cluster.clone())
                        .expect("made, with room for it twice");
                    assert_eq!(made.size, 8 * MIB);
                }
            }
        }
    }

    /// A pool volume that keeps every holder put on it, over a file pool.
    struct Holders {
        inner: Arc<dyn engine::PoolIo>,
        put: Mutex<Vec<virtax_storage::bucket::Holds>>,
    }

    impl engine::PoolIo for Holders {
        fn size(&self) -> u64 {
            self.inner.size()
        }

        fn refresh(&self) -> Result<u64, engine::PoolFailure> {
            self.inner.refresh()
        }

        fn block(&self) -> u32 {
            self.inner.block()
        }

        fn read(&self, at: u64, into: &mut [u8]) -> Result<(), engine::PoolFailure> {
            self.inner.read(at, into)
        }

        fn write(&self, at: u64, data: &[u8]) -> Result<(), engine::PoolFailure> {
            self.inner.write(at, data)
        }

        fn write_zeroes(&self, at: u64, len: u64) -> Result<(), engine::PoolFailure> {
            self.inner.write_zeroes(at, len)
        }

        fn flush(&self) -> Result<(), engine::PoolFailure> {
            self.inner.flush()
        }

        fn read_then(&self, at: u64, len: usize, done: engine::ReadDone) {
            self.inner.read_then(at, len, done);
        }

        fn write_then(&self, at: u64, data: Arc<[u8]>, done: engine::WriteDone) {
            self.inner.write_then(at, data, done);
        }

        fn held_by(&self, holds: virtax_storage::bucket::Holds) {
            self.put.lock().expect("not poisoned").push(holds);
        }
    }

    /// The pools a node's makes share answer, at every moment of a make,
    /// for each layer being made on the node: a holder put on them answers
    /// a place another make holds as held, never as one this writer does
    /// not write.
    #[test]
    fn every_holder_a_make_puts_on_the_shared_pools_answers_for_each_layer_made_on_the_node() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let scratch = directory.path().join("scratch");
        std::fs::create_dir(&scratch).expect("a scratch directory");
        let holders = Arc::new(Holders {
            inner: file_pool(directory.path())
                .remove(&PoolName::from(POOL))
                .expect("the pool"),
            put: Mutex::default(),
        });
        let pools: Pools = [(
            PoolName::from(POOL),
            Arc::clone(&holders) as Arc<dyn engine::PoolIo>,
        )]
        .into();
        // Another make, of the layer the cluster says each place is held for,
        // goes on on this node all the while.
        let other = crate::disk::MadeHere::begin(&LayerName::from("made"));
        let cluster = Arc::new(Cluster::default());
        make(
            &Source::Url {
                url: serve("200 OK", vec![7u8; 4 * MIB as usize]),
            },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: &scratch,
                public: &here(),
                room: &Plenty,
            },
            cluster.clone(),
        )
        .expect("the layer is made");
        let at = cluster.granted.lock().expect("not poisoned")[0].at;
        let answers: Vec<String> = holders
            .put
            .lock()
            .expect("not poisoned")
            .iter()
            .map(|holds| format!("{:?}", holds(at)))
            .collect();
        drop(other);
        assert!(!answers.is_empty(), "a make puts a holder");
        assert!(
            answers.iter().all(|answer| answer == "Holds"),
            "each holder put answers the other make's place as held: {answers:?}"
        );
    }

    const SHORT_SAID: &str = "its disk waits for room on the worker worker-1's own disk, which has 1 GiB free, under the 20 GiB it keeps for itself; asked ";

    fn file_pool(directory: &Path) -> Pools {
        open_pools(
            &[(
                POOL.to_owned(),
                virtax_storage::config::PoolSource::File {
                    path: directory.join(POOL),
                    size: GIB,
                },
            )]
            .into(),
        )
        .expect("the pool volume opens")
    }

    /// What a disk is made of is written to scratch only while the file
    /// system keeps the room the worker keeps for itself: short of it, the
    /// make waits, its disk says so in figures, what it wrote is taken away,
    /// and it is made once there is room.
    #[test]
    fn a_make_short_of_room_on_the_workers_own_disk_waits_says_so_and_goes_on_once_there_is() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let scratch = directory.path().join("scratch");
        std::fs::create_dir(&scratch).expect("a scratch directory");
        let pools = file_pool(directory.path());
        let cluster = Arc::new(Cluster::default());
        let room = ShortAtFirst {
            short: 2,
            looks: AtomicU64::new(0),
        };
        let made = make(
            &Source::Empty { size: 256 * MIB },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: &scratch,
                public: &here(),
                room: &room,
            },
            cluster.clone(),
        )
        .expect("made once there is room");
        assert_eq!(made.size, 256 * MIB);
        let waits = cluster.waits.lock().expect("not poisoned").clone();
        assert!(
            matches!(&waits[..], [Some(first), Some(second), None]
                if first.starts_with(SHORT_SAID) && second.starts_with(SHORT_SAID)),
            "{waits:?}"
        );
        assert_eq!(
            std::fs::read_dir(&scratch).expect("scratch reads").count(),
            0,
            "nothing is left in scratch"
        );
    }

    /// A make that can never have room, as an image larger than the worker's
    /// own disk, waits until its disk is removed, and ends at once then.
    #[test]
    fn a_make_short_of_room_ends_at_once_when_its_disk_is_removed() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let scratch = directory.path().join("scratch");
        std::fs::create_dir(&scratch).expect("a scratch directory");
        let pools = file_pool(directory.path());
        let cluster = Arc::new(RemovedWhileWaiting::default());
        let room = ShortAtFirst {
            short: u64::MAX,
            looks: AtomicU64::new(0),
        };
        let began = std::time::Instant::now();
        let ended = make(
            &Source::Empty { size: 256 * MIB },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: &scratch,
                public: &here(),
                room: &room,
            },
            cluster.clone(),
        );
        assert!(
            matches!(ended, Err(MakeError::NotWanted { settled: true })),
            "{ended:?}"
        );
        assert!(
            began.elapsed() < std::time::Duration::from_secs(2),
            "ended in {:?}",
            began.elapsed()
        );
        let waits = cluster.waits.lock().expect("not poisoned").clone();
        assert!(
            matches!(&waits[..], [Some(why), None] if why.starts_with(SHORT_SAID)),
            "{waits:?}"
        );
        assert_eq!(
            std::fs::read_dir(&scratch).expect("scratch reads").count(),
            0
        );
    }

    /// A cluster whose disk is removed once the make says it waits.
    #[derive(Default)]
    struct RemovedWhileWaiting {
        removed: std::sync::atomic::AtomicBool,
        waits: Mutex<Vec<Option<String>>>,
    }

    impl ClusterHooks for RemovedWhileWaiting {
        fn grant(&self, _layer: &LayerName) -> Result<Granted, NotGranted> {
            unreachable!("nothing is granted to a make that never wrote")
        }

        fn whole(&self, _layer: &LayerName) {}

        fn wanted(&self) -> bool {
            !self.removed.load(Ordering::Acquire)
        }

        fn waiting(&self, why: Option<&str>) {
            self.removed.store(true, Ordering::Release);
            self.waits
                .lock()
                .expect("not poisoned")
                .push(why.map(str::to_owned));
        }

        fn place(&self, _on: &PoolName, _at: u64) -> Result<Vec<Segment>, String> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn a_make_whose_disk_is_removed_while_it_waits_ends_and_takes_its_reason_away() {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let pools = open_pools(
            &[(
                POOL.to_owned(),
                virtax_storage::config::PoolSource::File {
                    path: directory.path().join(POOL),
                    size: GIB,
                },
            )]
            .into(),
        )
        .expect("the pool volume opens");
        let cluster = Arc::new(RemovedWhileWaiting::default());
        let ended = make(
            &Source::Url {
                url: serve("503 Service Unavailable", Vec::new()),
            },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: directory.path(),
                public: &here(),
                room: &Plenty,
            },
            cluster.clone(),
        );
        assert!(
            matches!(ended, Err(MakeError::NotWanted { settled: true })),
            "{ended:?}"
        );
        let waits = cluster.waits.lock().expect("not poisoned").clone();
        assert!(matches!(&waits[..], [Some(_), None]), "{waits:?}");
    }

    #[test]
    fn a_disk_from_an_image_the_registry_does_not_have_fails_at_once() {
        let (image, _) = crate::served_tests::served(serde_json::json!({}), vec![]);
        let Reach::Public(public) = crate::served_tests::known(&image) else {
            unreachable!("the registry is reached as public");
        };
        let directory = tempfile::tempdir().expect("a temporary directory");
        let pools = open_pools(
            &[(
                POOL.to_owned(),
                virtax_storage::config::PoolSource::File {
                    path: directory.path().join(POOL),
                    size: GIB,
                },
            )]
            .into(),
        )
        .expect("the pool volume opens");
        let cluster = Arc::new(Cluster::default());
        let failed = make(
            &Source::Image {
                image,
                digest: ImageDigest::new(format!("sha256:{}", "0".repeat(64))),
                credentials: None,
                size: 256 * MIB,
                architecture: Architecture::of_this_host(),
            },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: directory.path(),
                public: &public,
                room: &Plenty,
            },
            cluster.clone(),
        );
        assert!(
            matches!(&failed, Err(MakeError::Image(ImageError::NoSuchImage { reason, .. })) if reason.contains("MANIFEST_UNKNOWN")),
            "{failed:?}"
        );
        assert!(cluster.waits.lock().expect("not poisoned").is_empty());
    }

    /// What an image's layers unpack to in all, read, decompressed and held
    /// to their diff ids, whether written or not (what lies past a tar's
    /// end, files whited out after), is bounded by times its disk's size:
    /// past it the disk fails, saying so.
    #[test]
    fn a_disk_from_an_image_whose_layers_unpack_past_times_its_size_fails_saying_so() {
        let size = 4 * MIB;
        let mut layer = crate::served_tests::a_tar();
        layer.resize(layer.len() + 80 * MIB as usize, 0);
        let (image, digest) = crate::served_tests::served(
            serde_json::json!({}),
            vec![crate::served_tests::Layer::tar(layer)],
        );
        let Reach::Public(public) = crate::served_tests::known(&image) else {
            unreachable!("the registry is reached as public");
        };
        let directory = tempfile::tempdir().expect("a temporary directory");
        let pools = file_pool(directory.path());
        let cluster = Arc::new(Cluster::default());
        let failed = make(
            &Source::Image {
                image,
                digest,
                credentials: None,
                size,
                architecture: Architecture::of_this_host(),
            },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: directory.path(),
                public: &public,
                room: &Plenty,
            },
            cluster.clone(),
        );
        assert!(
            matches!(&failed, Err(MakeError::Image(ImageError::NoSuchImage { reason, .. }))
                if reason.contains("unpack to more than") && reason.contains(&format!("{}", crate::disk::UNPACKED_MOST_TIMES * size))),
            "{failed:?}"
        );
    }

    /// A disk whose size is still being found from its image (0) unpacks its
    /// layers in full, and says the size it needs.
    #[test]
    fn a_disk_from_an_image_still_being_sized_is_unpacked_and_says_what_it_needs() {
        let (image, digest) = crate::served_tests::served(
            serde_json::json!({ "config": { "Cmd": ["/hello"] } }),
            vec![crate::served_tests::Layer::tar(crate::served_tests::a_tar())],
        );
        let Reach::Public(public) = crate::served_tests::known(&image) else {
            unreachable!("the registry is reached as public");
        };
        let directory = tempfile::tempdir().expect("a temporary directory");
        let pools = file_pool(directory.path());
        let made = make(
            &Source::Image {
                image,
                digest,
                credentials: None,
                size: 0,
                architecture: Architecture::of_this_host(),
            },
            &LayerName::from("base"),
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: directory.path(),
                public: &public,
                room: &Plenty,
            },
            Arc::new(Cluster::default()),
        );
        assert!(
            matches!(
                made,
                Err(MakeError::Finish(FinishError::TooSmall { size: 0, needs })) if needs > 0
            ),
            "{made:?}"
        );
    }

    /// While a disk's size is still being found, its image's layers unpack to
    /// at most sixteen times the least disk's size, and past it the disk
    /// fails, saying so: here with a least of 4 MiB standing in for 10 GiB.
    #[test]
    fn a_disk_still_being_sized_whose_layers_unpack_past_times_the_least_size_fails_saying_so() {
        let least = 4 * MIB;
        let mut layer = crate::served_tests::a_tar();
        layer.resize(layer.len() + 80 * MIB as usize, 0);
        let (image, digest) = crate::served_tests::served(
            serde_json::json!({}),
            vec![crate::served_tests::Layer::tar(layer)],
        );
        let Reach::Public(public) = crate::served_tests::known(&image) else {
            unreachable!("the registry is reached as public");
        };
        let directory = tempfile::tempdir().expect("a temporary directory");
        let pools = file_pool(directory.path());
        let failed = crate::disk::write(
            &Source::Image {
                image,
                digest,
                credentials: None,
                size: 0,
                architecture: Architecture::of_this_host(),
            },
            &Making {
                node: NodeName::from(NODE),
                pools: &pools,
                scratch: directory.path(),
                public: &public,
                room: &Plenty,
            },
            &directory.path().join("disk"),
            least,
        );
        assert!(
            matches!(&failed, Err(MakeError::Image(ImageError::NoSuchImage { reason, .. }))
                if reason.contains("unpack to more than") && reason.contains(&format!("{} bytes", crate::disk::UNPACKED_MOST_TIMES * least))),
            "{failed:?}"
        );
    }

    #[test]
    #[ignore = "fetches alpine from Docker Hub"]
    fn alpine_is_a_whole_frozen_layer_with_its_files_and_what_it_says_to_run() {
        let image = ImageName::new("docker.io/library/alpine:3.20");
        let made = made(&Source::Image {
            digest: resolve(&image, None, &public()).expect("alpine resolves"),
            image,
            credentials: None,
            size: GIB,
            architecture: Architecture::of_this_host(),
        });

        assert_eq!(made.made.size, GIB);
        assert!(made.made.says.is_some_and(|says| says.args == ["/bin/sh"]));
        clean(&made.read);
        let (code, said) = sbin("debugfs", &["-R", "cat /etc/alpine-release"], &made.read);
        assert_eq!(code, 0, "{said}");
        assert!(said.starts_with("3.20."), "{said}");
    }
}

#[test]
#[ignore = "fetches alpine from Docker Hub"]
fn alpine_unpacks_into_a_directory_with_its_files_and_what_it_says_to_run() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let into = directory.path().join("files");
    let image = ImageName::new("docker.io/library/alpine:3.20");
    let digest = resolve(&image, None, &public()).expect("alpine resolves");
    let unpacked = unpack(&image, &digest, None, &public(), &into).expect("alpine unpacks");
    assert_eq!(unpacked.says.args, ["/bin/sh"]);
    assert!(unpacked.entries > 100, "{}", unpacked.entries);
    let release = std::fs::read_to_string(into.join("etc/alpine-release")).expect("the release");
    assert!(release.starts_with("3.20"), "{release}");
    assert_eq!(
        std::fs::read_link(into.join("bin/sh")).expect("a symlink"),
        Path::new("/bin/busybox")
    );
    assert!(!into.join("dev/null").exists());
}

#[test]
fn an_image_s_stop_signal_is_said_in_the_api_s_form_when_its_config_names_one() {
    let said = |json: &str| {
        serde_json::from_str::<Said>(json)
            .unwrap()
            .of(ImageName::new("docker.io/library/debian:12"))
    };
    let with = |signal: &str| {
        said(&format!(
            r#"{{"command":[],"args":["/sbin/init"],"env":{{}},"workdir":"","user":"","stop_signal":"{signal}"}}"#
        ))
        .stop_signal
    };
    assert_eq!(with("SIGRTMIN+3").as_deref(), Some("RTMIN+3"));
    assert_eq!(with("sigterm").as_deref(), Some("TERM"));
    assert_eq!(with("15").as_deref(), Some("TERM"));
    assert_eq!(with("9").as_deref(), Some("KILL"));
    assert_eq!(with("37").as_deref(), Some("RTMIN+3"));
    assert_eq!(with("64").as_deref(), Some("RTMAX"));
    assert_eq!(with("SIGNOTAREAL").as_deref(), Some("NOTAREAL"));
    assert_eq!(with("99").as_deref(), Some("99"));
    assert_eq!(with(""), None);
    let before = said(r#"{"command":[],"args":[],"env":{},"workdir":"","user":""}"#);
    assert_eq!(before.stop_signal, None);
}

/// The module that reads an image's compressed layers is at v1.21.0 or later,
/// which the archive this crate links is built with.
#[test]
fn compressed_layers_are_read_by_klauspost_compress_v1_21_or_later() {
    let modules = include_str!("../go.mod");
    let version = modules
        .lines()
        .find_map(|line| line.trim().strip_prefix("github.com/klauspost/compress v"))
        .and_then(|rest| rest.split_whitespace().next())
        .expect("go.mod names klauspost/compress");
    let numbers: Vec<u64> = version
        .split('.')
        .map(|number| number.parse().expect("a version of numbers"))
        .collect();
    assert!(numbers >= vec![1, 21, 0], "klauspost/compress v{version}");
}

/// What a fetch's reach tells the image code of where a registry's token
/// endpoint may be: "own-domain" unless the cluster says "any".
#[test]
fn a_reach_tells_where_a_registry_s_token_endpoint_may_be() {
    let told = |public: Public| -> serde_json::Value {
        serde_json::from_str(&Reach::Public(public).told()).expect("json")
    };
    assert_eq!(told(Public::new([], []))["token_hosts"], "own-domain");
    assert_eq!(
        told(Public::new([], []).with_any_token_host(true))["token_hosts"],
        "any"
    );
}

/// A registry password or a URL that cannot be handed on, as it holds a NUL
/// byte, is refused in words that name what it is and never what it holds.
#[test]
fn a_word_that_holds_a_nul_byte_is_named_by_what_it_is_never_by_its_value() {
    let password = "hunter2\0secret-of-the-registry";
    let credentials = Credentials {
        username: String::from("someone"),
        password: String::from(password),
    };
    let resolved = resolve_for(
        &ImageName::new("registry.example/app:1"),
        Some(&credentials),
        &public(),
        Architecture::X86_64,
    );
    let said = format!("{:?}", resolved.err());
    assert!(
        said.contains("the registry's password holds a NUL byte"),
        "{said}"
    );
    assert!(
        !said.contains("secret-of-the-registry") && !said.contains("hunter2"),
        "{said}"
    );
    let url = "https://bucket.example/disk.raw?X-Amz-Signature=signature-of-the-url\0";
    let failed = from_url(url, &here(), &mut Memory(Vec::new()));
    match failed {
        Err(UrlError::Unreadable { reason, url: shown }) => {
            assert!(reason.contains("the URL holds a NUL byte"), "{reason}");
            assert!(!reason.contains("signature-of-the-url"), "{reason}");
            assert!(!shown.contains("signature-of-the-url"), "{shown}");
        }
        other => panic!("{other:?}"),
    }
}
