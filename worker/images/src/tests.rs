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
    let converted = convert(&image, &digest, None, &public(), &mut file).expect("alpine converts");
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
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("an address");
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("a connection");
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).expect("a head");
        stream.write_all(&body).expect("a body");
    });
    format!("http://{address}/disk.raw")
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
        matches!(&outcome, crate::go::Outcome::Unusable(reason) if reason.contains("nothing came from the address for 1s")),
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

        fn tell(&self, _told: engine::Told) {}
    }

    struct Back {
        _directory: tempfile::TempDir,
        made: crate::Made,
        read: std::path::PathBuf,
        scratch: std::path::PathBuf,
    }

    fn made(source: &Source) -> Back {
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
                public: &here(),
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
        engine.stop();
        Back {
            _directory: directory,
            made,
            read,
            scratch,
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
