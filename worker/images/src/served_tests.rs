//! Images served by a registry of the test's own on 127.0.0.1, so that an
//! image can be made as bad as a registry may serve it.

use std::io::{Read, Write};
use std::net::TcpListener;

use sha2::{Digest, Sha256};

use super::*;

/// An address of this host's own that is not loopback: where a registry the
/// cluster keeps a credential for may be, as staging's is on a node.
pub(crate) fn host_address() -> std::net::IpAddr {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").expect("a socket");
    socket.connect("192.0.2.1:9").expect("a route");
    let address = socket.local_addr().expect("an address").ip();
    assert!(!address.is_loopback(), "{address}");
    address
}

fn sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("sha256:{hex}")
}

fn architecture() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        _ => "amd64",
    }
}

/// A tar of one file, `hello`, holding `content`.
fn a_tar_of(content: &[u8]) -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_size(content.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    tar.append_data(&mut header, "hello", content)
        .expect("a file");
    tar.into_inner().expect("a tar")
}

pub(crate) fn a_tar() -> Vec<u8> {
    a_tar_of(b"hi")
}

/// One layer as the manifest names it: its bytes, their media type, and the
/// diff id the config gives it.
pub(crate) struct Layer {
    bytes: Vec<u8>,
    media_type: &'static str,
    diff_id: String,
}

impl Layer {
    pub(crate) fn tar(bytes: Vec<u8>) -> Self {
        let diff_id = sha256(&bytes);
        Self {
            bytes,
            media_type: "application/vnd.oci.image.layer.v1.tar",
            diff_id,
        }
    }
}

/// An image manifest of `layers` and the config `config` for `architecture`
/// (its `rootfs` is added to it): the manifest, its digest, and the blobs it
/// names.
fn manifest_of(
    config: serde_json::Value,
    layers: Vec<Layer>,
    architecture: &str,
) -> (Vec<u8>, String, Vec<Blob>) {
    let mut config = config;
    config["architecture"] = architecture.into();
    config["os"] = "linux".into();
    config["rootfs"] = serde_json::json!({
        "type": "layers",
        "diff_ids": layers.iter().map(|layer| layer.diff_id.clone()).collect::<Vec<_>>(),
    });
    let config = serde_json::to_vec(&config).expect("a config");
    let manifest = serde_json::to_vec(&serde_json::json!({
        "schemaVersion": 2,
        "mediaType": MANIFEST,
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": sha256(&config),
            "size": config.len(),
        },
        "layers": layers.iter().map(|layer| serde_json::json!({
            "mediaType": layer.media_type,
            "digest": sha256(&layer.bytes),
            "size": layer.bytes.len(),
        })).collect::<Vec<_>>(),
    }))
    .expect("a manifest");
    let digest = sha256(&manifest);
    let mut blobs: Vec<Blob> = vec![(sha256(&config), config)];
    blobs.extend(
        layers
            .into_iter()
            .map(|layer| (sha256(&layer.bytes), layer.bytes)),
    );
    (manifest, digest, blobs)
}

/// A blob a registry serves: its digest and its bytes.
type Blob = (String, Vec<u8>);

const MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const INDEX: &str = "application/vnd.oci.image.index.v1+json";

/// Serves on a registry of the test's own, as `test/image`, the manifests
/// `manifests` (each with its media type) by their digests and the first of
/// them as the tag `latest`, and the blobs `blobs`: the image's name.
fn serve(
    manifests: Vec<(String, &'static str, Vec<u8>)>,
    blobs: Vec<(String, Vec<u8>)>,
) -> ImageName {
    let listener = TcpListener::bind((host_address(), 0)).expect("a port");
    let address = listener.local_addr().expect("an address");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut request = Vec::new();
            let mut byte = [0u8; 1];
            while !request.ends_with(b"\r\n\r\n") {
                match stream.read(&mut byte) {
                    Ok(1) => request.push(byte[0]),
                    _ => break,
                }
            }
            let request = String::from_utf8_lossy(&request);
            let mut words = request.split_whitespace();
            let (method, path) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
            let not_found = (
                "404 Not Found",
                "application/json",
                b"{}".to_vec(),
                String::new(),
            );
            let (status, kind, body, digest): (&str, &str, Vec<u8>, String) = if path == "/v2/" {
                ("200 OK", "application/json", b"{}".to_vec(), String::new())
            } else if let Some(asked) = path.strip_prefix("/v2/test/image/manifests/") {
                let found = if asked.starts_with("sha256:") {
                    manifests.iter().find(|(digest, _, _)| digest == asked)
                } else {
                    manifests.first()
                };
                match found {
                    Some((digest, kind, bytes)) => ("200 OK", *kind, bytes.clone(), digest.clone()),
                    None => not_found,
                }
            } else if let Some(asked) = path.strip_prefix("/v2/test/image/blobs/") {
                match blobs.iter().find(|(digest, _)| digest == asked) {
                    Some((digest, bytes)) => (
                        "200 OK",
                        "application/octet-stream",
                        bytes.clone(),
                        digest.clone(),
                    ),
                    None => not_found,
                }
            } else {
                not_found
            };
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nDocker-Content-Digest: {digest}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes());
            if method != "HEAD" {
                let _ = stream.write_all(&body);
            }
        }
    });
    ImageName::new(format!("{address}/test/image:latest"))
}

/// Serves an image of one manifest, of `layers` and the config `config`
/// (which its `rootfs` is added to), for this host's architecture: the
/// image's name and its manifest's digest.
pub(crate) fn served(config: serde_json::Value, layers: Vec<Layer>) -> (ImageName, ImageDigest) {
    served_for(config, layers, architecture())
}

/// As [`served`], for `architecture` as OCI names it.
fn served_for(
    config: serde_json::Value,
    layers: Vec<Layer>,
    architecture: &str,
) -> (ImageName, ImageDigest) {
    let (manifest, digest, blobs) = manifest_of(config, layers, architecture);
    let image = serve(vec![(digest.clone(), MANIFEST, manifest)], blobs);
    (image, ImageDigest::new(digest))
}

/// Serves an index of one variant for each of `architectures`, each of one
/// file `hello` that holds the variant's architecture: the image's name and
/// each variant's manifest digest, in the order given.
fn served_index(architectures: &[&str]) -> (ImageName, Vec<ImageDigest>) {
    let mut manifests = Vec::new();
    let mut blobs = Vec::new();
    let mut children = Vec::new();
    for architecture in architectures {
        let (manifest, digest, more) = manifest_of(
            a_config(),
            vec![Layer::tar(a_tar_of(architecture.as_bytes()))],
            architecture,
        );
        children.push(serde_json::json!({
            "mediaType": MANIFEST,
            "digest": digest,
            "size": manifest.len(),
            "platform": { "os": "linux", "architecture": architecture },
        }));
        manifests.push((digest, MANIFEST, manifest));
        blobs.extend(more);
    }
    let index = serde_json::to_vec(&serde_json::json!({
        "schemaVersion": 2,
        "mediaType": INDEX,
        "manifests": children,
    }))
    .expect("an index");
    let digests = manifests
        .iter()
        .map(|(digest, _, _)| ImageDigest::new(digest.clone()))
        .collect();
    manifests.insert(0, (sha256(&index), INDEX, index));
    (serve(manifests, blobs), digests)
}

/// The registry of `image`, served here, as one the cluster keeps a
/// credential for.
pub(crate) fn known(image: &ImageName) -> Reach {
    let (registry, _) = image.as_str().split_once('/').expect("a registry");
    Reach::Public(Public::new([registry.to_owned()], []))
}

fn a_config() -> serde_json::Value {
    serde_json::json!({ "config": { "Cmd": ["/hello"] } })
}

fn converted(image: &ImageName, digest: &ImageDigest) -> Result<Converted, ImageError> {
    let mut disk = super::tests::Memory(Vec::new());
    convert(image, digest, None, &known(image), &mut disk)
}

#[test]
fn an_image_served_whole_is_converted_with_what_it_says_to_run() {
    let (image, digest) = served(a_config(), vec![Layer::tar(a_tar())]);
    let converted = converted(&image, &digest).expect("the image converts");
    assert_eq!(converted.says.args, ["/hello"]);
}

#[test]
fn a_layer_that_claims_gzip_and_is_not_gzip_is_no_such_image_even_with_its_right_digest() {
    let mut bytes = vec![0x1f, 0x8b];
    bytes.extend(std::iter::repeat_n(0xa5, 4096));
    let layer = Layer {
        diff_id: sha256(&a_tar()),
        bytes,
        media_type: "application/vnd.oci.image.layer.v1.tar+gzip",
    };
    let (image, digest) = served(a_config(), vec![layer]);
    let failed = converted(&image, &digest);
    assert!(
        matches!(&failed, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains("layer 0 is not the tar it claims to be")),
        "{failed:?}"
    );
}

#[test]
fn a_layer_that_unpacks_to_other_files_than_its_diff_id_names_is_no_such_image() {
    let mut layer = Layer::tar(a_tar());
    layer.diff_id = sha256(b"another tar");
    let (image, digest) = served(a_config(), vec![layer]);
    let failed = converted(&image, &digest);
    assert!(
        matches!(&failed, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains("not to the diff id its config names")),
        "{failed:?}"
    );
}

#[test]
fn a_layer_whose_tar_stops_inside_a_file_is_no_such_image_even_with_its_right_digests() {
    let mut tar = a_tar_of(&[7; 4096]);
    tar.truncate(512 + 1000);
    let (image, digest) = served(a_config(), vec![Layer::tar(tar)]);
    let failed = converted(&image, &digest);
    assert!(
        matches!(&failed, Err(ImageError::NoSuchImage { .. })),
        "{failed:?}"
    );
}

#[test]
fn a_layer_that_claims_gzip_and_is_not_gzip_is_not_unpacked_either() {
    let mut bytes = vec![0x1f, 0x8b];
    bytes.extend(std::iter::repeat_n(0xa5, 4096));
    let layer = Layer {
        diff_id: sha256(&a_tar()),
        bytes,
        media_type: "application/vnd.oci.image.layer.v1.tar+gzip",
    };
    let (image, digest) = served(a_config(), vec![layer]);
    let directory = tempfile::tempdir().expect("a temporary directory");
    let failed = unpack(
        &image,
        &digest,
        None,
        &known(&image),
        &directory.path().join("files"),
    );
    assert!(failed.is_err(), "{failed:?}");
}

#[test]
fn an_image_s_stop_signal_comes_as_its_config_names_it_for_the_api_to_judge() {
    let config =
        |signal: &str| serde_json::json!({ "config": { "Cmd": ["/hello"], "StopSignal": signal } });
    let stops = |signal: &str| {
        let (image, digest) = served(config(signal), vec![Layer::tar(a_tar())]);
        converted(&image, &digest)
            .expect("the image converts")
            .says
            .stop_signal
    };
    assert_eq!(stops("SIGNOTAREAL").as_deref(), Some("NOTAREAL"));
    assert_eq!(stops("15").as_deref(), Some("TERM"));
}

fn hello_of(image: &ImageName, digest: &ImageDigest, architecture: Architecture) -> String {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let into = directory.path().join("files");
    unpack_for(image, digest, None, &known(image), architecture, &into)
        .expect("the variant unpacks");
    std::fs::read_to_string(into.join("hello")).expect("its file")
}

#[test]
fn an_index_gives_each_architecture_its_own_variant_and_either_is_made_on_any_host() {
    let (image, digests) = served_index(&["amd64", "arm64"]);
    let reach = known(&image);
    for (architecture, digest, word) in [
        (Architecture::X86_64, &digests[0], "amd64"),
        (Architecture::Arm64, &digests[1], "arm64"),
    ] {
        assert_eq!(
            &resolve_for(&image, None, &reach, architecture).expect("the variant resolves"),
            digest
        );
        assert_eq!(hello_of(&image, digest, architecture), word);
    }
    let mut disk = super::tests::Memory(Vec::new());
    convert_for(
        &image,
        &digests[1],
        None,
        &reach,
        Architecture::Arm64,
        &mut disk,
    )
    .expect("a disk of arm64's variant is made, whatever this host is");
}

#[test]
fn an_image_of_one_manifest_for_another_architecture_is_refused_in_the_specs_words() {
    for (built, asked, other) in [
        ("arm64", Architecture::X86_64, "amd64"),
        ("amd64", Architecture::Arm64, "arm64"),
    ] {
        let (image, digest) = served_for(a_config(), vec![Layer::tar(a_tar())], built);
        let words = format!("is for linux/{built}, and the disk was asked for linux/{other}");
        // Found when it is fetched for the disk, as for its files.
        let refused = match asked {
            Architecture::X86_64 => {
                let directory = tempfile::tempdir().expect("a temporary directory");
                unpack_for(
                    &image,
                    &digest,
                    None,
                    &known(&image),
                    asked,
                    &directory.path().join("f"),
                )
                .map(|_| ())
                .map_err(|error| match error {
                    UnpackError::NoSuchImage { image, reason } => {
                        ImageError::NoSuchImage { image, reason }
                    }
                    other => panic!("{other:?}"),
                })
            }
            Architecture::Arm64 => {
                let mut disk = super::tests::Memory(Vec::new());
                convert_for(&image, &digest, None, &known(&image), asked, &mut disk).map(|_| ())
            }
        };
        assert!(
            matches!(&refused, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains(&words)),
            "{refused:?}"
        );
    }
}

#[test]
fn an_index_without_the_variant_asked_says_the_variants_it_has() {
    let (image, _) = served_index(&["amd64"]);
    let resolved = resolve_for(&image, None, &known(&image), Architecture::Arm64);
    assert!(
        matches!(&resolved, Err(ImageError::NoSuchImage { reason, .. }) if reason.contains("has no variant for linux/arm64; it has linux/amd64")),
        "{resolved:?}"
    );
}
