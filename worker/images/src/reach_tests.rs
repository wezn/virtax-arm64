//! A disk is fetched from public addresses only, and an image from a public
//! address or a registry the cluster keeps a credential for: judged on each
//! address dialed, so nothing else is ever connected to.

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::served_tests::{Layer, a_tar, host_address, served};
use super::tests::{Memory, here};
use super::*;

const REFUSED: &str = "is not a public address";

/// A server on `at` that answers every request with `head` and counts the
/// connections it was given.
fn counting(
    at: Ipv4Addr,
    head: impl Fn(u16) -> String + Send + 'static,
) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((at, 0)).expect("a port");
    let port = listener.local_addr().expect("an address").port();
    let connected = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&connected);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            counted.fetch_add(1, Ordering::SeqCst);
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(head(port).as_bytes());
        }
    });
    (port, connected)
}

fn serving(body: &'static str) -> impl Fn(u16) -> String + Send + 'static {
    move |_| {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }
}

const PUBLIC_HERE: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 2);

fn public_here() -> Public {
    Public::default().treating_as_public(IpAddr::V4(PUBLIC_HERE))
}

fn refused(failed: &Result<u64, UrlError>) -> bool {
    matches!(failed, Err(UrlError::Unreadable { reason, .. }) if reason.contains(REFUSED))
}

#[test]
fn a_url_to_the_host_s_loopback_fails_and_nothing_is_connected_to() {
    let (port, connected) = counting(Ipv4Addr::LOCALHOST, serving("secret"));
    let failed = from_url(
        &format!("http://127.0.0.1:{port}/v2/_catalog"),
        &Public::default(),
        &mut Memory(Vec::new()),
    );
    assert!(refused(&failed), "{failed:?}");
    assert_eq!(connected.load(Ordering::SeqCst), 0);
}

#[test]
fn a_name_that_resolves_to_a_private_address_fails_and_nothing_is_connected_to() {
    let (port, connected) = counting(Ipv4Addr::LOCALHOST, serving("secret"));
    let failed = from_url(
        &format!("http://localhost:{port}/"),
        &Public::default(),
        &mut Memory(Vec::new()),
    );
    assert!(refused(&failed), "{failed:?}");
    assert_eq!(connected.load(Ordering::SeqCst), 0);
}

#[test]
fn a_url_to_any_address_that_is_not_public_fails_before_it_is_dialed() {
    for address in [
        "10.20.63.10:5000",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "0.0.0.0",
        "224.0.0.1",
        "[::1]",
        "[fd00::1]",
        "[fe80::1]",
        "[::ffff:10.0.0.1]",
        "[::ffff:127.0.0.1]",
        "[::]",
        "[2001::1]",
        "[fec0::1]",
        "[::ffff:0:a00:1]",
    ] {
        let started = std::time::Instant::now();
        let failed = from_url(
            &format!("http://{address}/latest/meta-data/"),
            &Public::default(),
            &mut Memory(Vec::new()),
        );
        assert!(refused(&failed), "{address}: {failed:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{address} is refused before anything is dialed"
        );
    }
}

#[test]
fn a_redirect_from_a_public_address_to_a_private_one_fails_and_the_private_one_is_never_connected_to()
 {
    let (private, reached) = counting(Ipv4Addr::LOCALHOST, serving("secret"));
    let (public, asked) = counting(PUBLIC_HERE, move |_| {
        format!(
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{private}/v2/_catalog\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
    });
    let failed = from_url(
        &format!("http://{PUBLIC_HERE}:{public}/disk.raw"),
        &public_here(),
        &mut Memory(Vec::new()),
    );
    assert!(refused(&failed), "{failed:?}");
    assert_eq!(
        asked.load(Ordering::SeqCst),
        1,
        "the public address was asked"
    );
    assert_eq!(reached.load(Ordering::SeqCst), 0);
}

#[test]
fn a_url_at_a_public_address_is_fetched() {
    let (port, _) = counting(PUBLIC_HERE, serving("a disk"));
    let mut sink = Memory(Vec::new());
    let bytes = from_url(
        &format!("http://{PUBLIC_HERE}:{port}/disk.raw"),
        &public_here(),
        &mut sink,
    )
    .expect("the disk arrives");
    assert_eq!(bytes, 6);
    assert_eq!(sink.0, b"a disk");
}

#[test]
fn an_address_of_the_cluster_is_never_asked_even_where_it_is_public() {
    let (port, connected) = counting(PUBLIC_HERE, serving("a node"));
    let failed = from_url(
        &format!("http://{PUBLIC_HERE}:{port}/"),
        &Public::new([], [String::from("127.0.0.2:4000")])
            .treating_as_public(IpAddr::V4(PUBLIC_HERE)),
        &mut Memory(Vec::new()),
    );
    assert!(refused(&failed), "{failed:?}");
    let failed = from_url(
        &format!("http://{PUBLIC_HERE}:{port}/"),
        &Public::new([], [String::from("127.0.0.0/30")])
            .treating_as_public(IpAddr::V4(PUBLIC_HERE)),
        &mut Memory(Vec::new()),
    );
    assert!(refused(&failed), "{failed:?}");
    assert_eq!(connected.load(Ordering::SeqCst), 0);
}

#[test]
fn a_file_url_is_refused() {
    let failed = from_url("file:///etc/passwd", &here(), &mut Memory(Vec::new()));
    assert!(
        matches!(failed, Err(UrlError::Unreadable { .. })),
        "{failed:?}"
    );
}

fn an_image() -> (ImageName, ImageDigest) {
    served(
        serde_json::json!({ "config": { "Cmd": ["/hello"] } }),
        vec![Layer::tar(a_tar())],
    )
}

fn converted(
    image: &ImageName,
    digest: &ImageDigest,
    reach: &Reach,
) -> Result<Converted, ImageError> {
    convert(
        image,
        digest,
        None,
        reach,
        &std::env::temp_dir(),
        &mut Memory(Vec::new()),
    )
}

#[test]
fn an_image_on_a_private_registry_the_cluster_keeps_no_credential_for_fails_with_why() {
    let (image, digest) = an_image();
    for reach in [
        Reach::Public(Public::default()),
        Reach::Public(Public::new([String::from("127.0.0.1:1")], [])),
    ] {
        let failed = converted(&image, &digest, &reach);
        assert!(
            matches!(&failed, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains(REFUSED)),
            "{failed:?}"
        );
        let resolved = resolve(&image, None, &reach);
        assert!(
            matches!(&resolved, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains(REFUSED)),
            "{resolved:?}"
        );
    }
}

#[test]
fn an_image_on_a_private_registry_the_cluster_keeps_a_credential_for_is_fetched() {
    let (image, digest) = an_image();
    let reach = super::served_tests::known(&image);
    assert_eq!(resolve(&image, None, &reach).expect("it resolves"), digest);
    let converted = converted(&image, &digest, &reach).expect("it converts");
    assert_eq!(converted.says.args, ["/hello"]);
}

#[test]
fn the_operator_s_own_images_are_fetched_wherever_they_are() {
    let (image, digest) = an_image();
    let converted = converted(&image, &digest, &Reach::Operator).expect("it converts");
    assert_eq!(converted.says.args, ["/hello"]);
}

fn counting_on(at: IpAddr) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((at, 0)).expect("a port");
    let port = listener.local_addr().expect("an address").port();
    let connected = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&connected);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            counted.fetch_add(1, Ordering::SeqCst);
            let _ = stream.read(&mut [0u8; 4096]);
            let _ = stream.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nsecret",
            );
        }
    });
    (port, connected)
}

#[test]
fn a_url_never_gets_the_registries_the_cluster_keeps_a_credential_for() {
    let host = host_address();
    let (port, connected) = counting_on(host);
    let (loopback, looped) = counting_on(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let public = Public::new(
        [
            format!("{host}:{port}"),
            format!("127.0.0.1:{loopback}"),
            String::from("169.254.169.254"),
        ],
        [],
    );
    for url in [
        format!("http://{host}:{port}/"),
        format!("http://127.0.0.1:{loopback}/"),
        String::from("http://169.254.169.254/latest/meta-data/"),
    ] {
        let failed = from_url(&url, &public, &mut Memory(Vec::new()));
        assert!(refused(&failed), "{url}: {failed:?}");
    }
    assert_eq!(connected.load(Ordering::SeqCst), 0);
    assert_eq!(looped.load(Ordering::SeqCst), 0);
}

#[test]
fn a_known_registry_never_reaches_loopback_link_local_unspecified_or_multicast() {
    let (port, connected) = counting_on(IpAddr::V4(Ipv4Addr::LOCALHOST));
    for registry in [
        format!("127.0.0.1:{port}"),
        String::from("169.254.169.254"),
        String::from("[fe80::1]:5000"),
        String::from("0.0.0.0:5000"),
        String::from("224.0.0.1:5000"),
    ] {
        let image = ImageName::new(format!("{registry}/test/image:latest"));
        let reach = Reach::Public(Public::new([registry.clone()], []));
        let failed = resolve(&image, None, &reach);
        assert!(
            matches!(&failed, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains(REFUSED)),
            "{registry}: {failed:?}"
        );
    }
    assert_eq!(connected.load(Ordering::SeqCst), 0);
}

#[test]
fn a_known_registry_on_an_address_of_the_cluster_s_own_is_fetched() {
    let (image, digest) = an_image();
    let (registry, _) = image.as_str().split_once('/').expect("a registry");
    let host = host_address().to_string();
    let reach = Reach::Public(Public::new(
        [registry.to_owned()],
        [host.clone(), format!("{host}/32")],
    ));
    let converted = converted(&image, &digest, &reach).expect("it converts");
    assert_eq!(converted.says.args, ["/hello"]);
    let failed = converted_without(&image, &digest, &host);
    assert!(
        matches!(&failed, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains(REFUSED)),
        "without its credential: {failed:?}"
    );
}

fn converted_without(
    image: &ImageName,
    digest: &ImageDigest,
    cluster: &str,
) -> Result<Converted, ImageError> {
    converted(
        image,
        digest,
        &Reach::Public(Public::new([], [cluster.to_owned()])),
    )
}

#[test]
fn an_address_with_a_zone_is_judged_as_the_address() {
    let failed = from_url(
        "http://[2606:4700:4700::1111%25lo]:80/",
        &Public::new([], [String::from("2606:4700:4700::1111")]),
        &mut Memory(Vec::new()),
    );
    assert!(refused(&failed), "{failed:?}");
}

#[test]
fn a_node_whose_name_does_not_resolve_fails_the_fetch_and_nothing_is_connected_to() {
    let (port, connected) = counting(PUBLIC_HERE, serving("a disk"));
    let failed = from_url(
        &format!("http://{PUBLIC_HERE}:{port}/"),
        &Public::new([], [String::from("no-such-node.invalid:7000")])
            .treating_as_public(IpAddr::V4(PUBLIC_HERE)),
        &mut Memory(Vec::new()),
    );
    assert!(
        matches!(&failed, Err(UrlError::Unreadable { reason, .. }) if reason.contains("no-such-node.invalid does not resolve")),
        "{failed:?}"
    );
    assert_eq!(connected.load(Ordering::SeqCst), 0);
}

#[test]
fn a_known_registry_never_reaches_such_an_address_embedded_in_an_ipv6_form() {
    for registry in [
        "[64:ff9b::7f00:1]:5000",
        "[64:ff9b::a9fe:a9fe]:5000",
        "[64:ff9b::]:5000",
        "[64:ff9b::e000:1]:5000",
        "[2002:7f00:1::]:5000",
        "[2002:a9fe:a9fe::1]:5000",
        "[2002:e000:1::]:5000",
        "[::7f00:1]:5000",
        "[::a9fe:a9fe]:5000",
        "[::ffff:0:7f00:1]:5000",
        "[::ffff:0:a9fe:a9fe]:5000",
        "[::ffff:0:e000:1]:5000",
    ] {
        let image = ImageName::new(format!("{registry}/test/image:latest"));
        let reach = Reach::Public(Public::new([String::from(registry)], []));
        let started = std::time::Instant::now();
        let failed = resolve(&image, None, &reach);
        assert!(
            matches!(&failed, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains(REFUSED)),
            "{registry}: {failed:?}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{registry} is refused before anything is dialed"
        );
    }
}
