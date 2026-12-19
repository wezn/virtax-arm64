mod disk;
mod e2fsprogs;
mod files;
mod go;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

use serde::Deserialize;

pub use disk::{
    ClusterHooks, Granted, Made, MakeError, Making, NotGranted, Pools, PoolsError, Source, make,
    open_pools,
};
pub use e2fsprogs::{FinishError, Tool, finish};
pub use files::{UnpackError, Unpacked, unpack, unpack_for, unpack_tar};

/// Takes the bytes of a disk at the places they belong. A place never written
/// must read as zero.
pub trait Sink {
    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()>;
}

impl Sink for File {
    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.write_all_at(bytes, offset)
    }
}

impl<S: Sink + ?Sized> Sink for &mut S {
    fn write_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        (**self).write_at(offset, bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ImageName(String);

impl ImageName {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ImageName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a registry names one image manifest by, as `sha256:<hex>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ImageDigest(String);

impl ImageDigest {
    pub fn new(digest: impl Into<String>) -> Self {
        Self(digest.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ImageDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    pub username: String,
    pub password: String,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageSays {
    pub image: ImageName,
    pub command: Vec<String>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub workdir: Option<String>,
    pub user: Option<String>,
    /// The signal the image asks its command to be stopped by, as the API
    /// writes it: `TERM`, `RTMIN+3`, `15`.
    pub stop_signal: Option<String>,
}

#[derive(Deserialize)]
struct Said {
    command: Vec<String>,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    workdir: String,
    user: String,
    #[serde(default)]
    stop_signal: String,
}

/// Linux's signals by number, 1 to 31, as the API names them.
const BY_NUMBER: [&str; 31] = [
    "HUP", "INT", "QUIT", "ILL", "TRAP", "ABRT", "BUS", "FPE", "KILL", "USR1", "SEGV", "USR2",
    "PIPE", "ALRM", "TERM", "STKFLT", "CHLD", "CONT", "STOP", "TSTP", "TTIN", "TTOU", "URG",
    "XCPU", "XFSZ", "VTALRM", "PROF", "WINCH", "IO", "PWR", "SYS",
];

/// A signal as an image's config may write it (`SIGRTMIN+3`, `sigterm`, `15`)
/// in the API's form: upper case, without `SIG`, and a number as Linux names
/// it (`15` is `TERM`, `37` is `RTMIN+3`). Anything else is kept as written,
/// for the API to refuse.
fn signal(written: &str) -> String {
    let upper = written.trim().to_ascii_uppercase();
    let name = upper.strip_prefix("SIG").unwrap_or(&upper);
    match name.parse::<usize>() {
        Ok(number @ 1..=31) => BY_NUMBER[number - 1].to_owned(),
        Ok(34) => String::from("RTMIN"),
        Ok(number @ 35..=63) => format!("RTMIN+{}", number - 34),
        Ok(64) => String::from("RTMAX"),
        _ => name.to_owned(),
    }
}

impl Said {
    fn of(self, image: ImageName) -> ImageSays {
        let given = |text: String| Some(text).filter(|text| !text.is_empty());
        ImageSays {
            image,
            command: self.command,
            args: self.args,
            env: self.env,
            workdir: given(self.workdir),
            user: given(self.user),
            stop_signal: given(signal(&self.stop_signal)),
        }
    }
}

/// A file system as the writer leaves it: read-only, as large as its files and
/// without a journal, until [`finish`] makes it a machine's root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written {
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Converted {
    pub file_system: Written,
    pub says: ImageSays,
}

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("no such image: {image}: {reason}")]
    NoSuchImage { image: ImageName, reason: String },
    #[error("the sink refused a write")]
    Sink(#[source] io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum UrlError {
    #[error("{url} could not be read: {reason}")]
    Unreadable { url: String, reason: String },
    #[error("the sink refused a write")]
    Sink(#[source] io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum EmptyError {
    #[error("the file system could not be written: {reason}")]
    Unwritten { reason: String },
    #[error("the sink refused a write")]
    Sink(#[source] io::Error),
}

/// Where a fetch may connect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reach {
    /// The images of the host and guest services the configuration names:
    /// the operator's own, fetched wherever they are.
    Operator,
    /// What someone asked the cluster for.
    Public(Public),
}

/// Judged on each address dialed, after its name is resolved: public
/// addresses only, never the host's own nor one of `cluster`. For an image,
/// a registry the cluster keeps a credential for is also dialed at its own
/// host and port where it is not public, on the cluster's or the host's own
/// addresses too, but never on loopback, link-local, unspecified or
/// multicast. A URL never gets the registries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Public {
    registries: BTreeSet<String>,
    cluster: BTreeSet<String>,
    #[cfg(any(test, feature = "testing"))]
    treated_as_public: BTreeSet<std::net::IpAddr>,
}

impl Public {
    /// `registries` as credentials name them (`host` or `host:port`);
    /// `cluster` the addresses, blocks and node addresses of the cluster.
    pub fn new(
        registries: impl IntoIterator<Item = String>,
        cluster: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            registries: registries.into_iter().collect(),
            cluster: cluster.into_iter().collect(),
            #[cfg(any(test, feature = "testing"))]
            treated_as_public: BTreeSet::new(),
        }
    }

    /// `address` taken for a public one: for tests that serve on loopback,
    /// in no build but a test's.
    #[cfg(any(test, feature = "testing"))]
    pub fn treating_as_public(mut self, address: std::net::IpAddr) -> Self {
        self.treated_as_public.insert(address);
        self
    }

    fn told(&self) -> String {
        self.told_with(&self.registries)
    }

    fn told_for_a_url(&self) -> String {
        self.told_with(&BTreeSet::new())
    }

    fn told_with(&self, registries: &BTreeSet<String>) -> String {
        #[cfg(any(test, feature = "testing"))]
        let public: Vec<String> = self
            .treated_as_public
            .iter()
            .map(ToString::to_string)
            .collect();
        #[cfg(not(any(test, feature = "testing")))]
        let public: Vec<String> = Vec::new();
        serde_json::json!({
            "anywhere": false,
            "registries": registries,
            "denied": self.cluster,
            "public": public,
        })
        .to_string()
    }
}

impl Reach {
    fn told(&self) -> String {
        match self {
            Self::Operator => serde_json::json!({ "anywhere": true }).to_string(),
            Self::Public(public) => public.told(),
        }
    }
}

/// The architecture an image's variant is taken for: of an index, the
/// manifest for it; an image of one manifest built for another is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Architecture {
    X86_64,
    Arm64,
}

impl Architecture {
    /// The architecture this program was built for.
    #[cfg(not(target_arch = "aarch64"))]
    pub const fn of_this_host() -> Self {
        Self::X86_64
    }

    /// The architecture this program was built for.
    #[cfg(target_arch = "aarch64")]
    pub const fn of_this_host() -> Self {
        Self::Arm64
    }

    /// The architecture as OCI names it in a platform and a config.
    pub const fn oci(self) -> &'static str {
        match self {
            Self::X86_64 => "amd64",
            Self::Arm64 => "arm64",
        }
    }
}

/// The digest of the manifest `image` stands for on this host's
/// architecture, asked of the registry without fetching any of the image's
/// layers.
pub fn resolve(
    image: &ImageName,
    credentials: Option<&Credentials>,
    reach: &Reach,
) -> Result<ImageDigest, ImageError> {
    resolve_for(image, credentials, reach, Architecture::of_this_host())
}

/// The digest of the manifest `image` stands for on `architecture`, asked of
/// the registry without fetching any of the image's layers.
pub fn resolve_for(
    image: &ImageName,
    credentials: Option<&Credentials>,
    reach: &Reach,
    architecture: Architecture,
) -> Result<ImageDigest, ImageError> {
    match go::resolve(image.as_str(), credentials, &reach.told(), architecture) {
        go::Resolved::Digest(digest) => Ok(ImageDigest(digest)),
        go::Resolved::Unusable(reason) => Err(ImageError::NoSuchImage {
            image: image.clone(),
            reason,
        }),
    }
}

/// Fetches the manifest `digest` from the repository of `image`, without
/// credentials unless they are given, and writes its files into `sink` as one
/// ext4 file system. What it says to run names `image`. The image is taken
/// for this host's architecture.
pub fn convert(
    image: &ImageName,
    digest: &ImageDigest,
    credentials: Option<&Credentials>,
    reach: &Reach,
    sink: &mut dyn Sink,
) -> Result<Converted, ImageError> {
    convert_for(
        image,
        digest,
        credentials,
        reach,
        Architecture::of_this_host(),
        sink,
    )
}

/// As [`convert`], for `architecture`: unpacking runs nothing of the image,
/// so a worker of one architecture makes a disk of the other.
pub fn convert_for(
    image: &ImageName,
    digest: &ImageDigest,
    credentials: Option<&Credentials>,
    reach: &Reach,
    architecture: Architecture,
    sink: &mut dyn Sink,
) -> Result<Converted, ImageError> {
    let no_such = |reason: String| ImageError::NoSuchImage {
        image: image.clone(),
        reason,
    };
    match go::from_image(
        image.as_str(),
        digest.as_str(),
        credentials,
        &reach.told(),
        architecture,
        sink,
    ) {
        go::Outcome::Done { bytes, text } => {
            let said: Said =
                serde_json::from_str(&text).map_err(|error| no_such(error.to_string()))?;
            Ok(Converted {
                file_system: Written { bytes },
                says: said.of(image.clone()),
            })
        }
        go::Outcome::Unusable(reason) => Err(no_such(reason)),
        go::Outcome::Refused(error) => Err(ImageError::Sink(error)),
    }
}

/// Writes an ext4 file system that holds nothing but lost+found.
pub fn empty(sink: &mut dyn Sink) -> Result<Written, EmptyError> {
    match go::empty(sink) {
        go::Outcome::Done { bytes, .. } => Ok(Written { bytes }),
        go::Outcome::Unusable(reason) => Err(EmptyError::Unwritten { reason }),
        go::Outcome::Refused(error) => Err(EmptyError::Sink(error)),
    }
}

/// Writes, byte for byte, what `url` serves with status 200, and returns how
/// many bytes there were: a URL is fetched from a public address only.
pub fn from_url(url: &str, public: &Public, sink: &mut dyn Sink) -> Result<u64, UrlError> {
    match go::from_url(url, &public.told_for_a_url(), sink) {
        go::Outcome::Done { bytes, .. } => Ok(bytes),
        go::Outcome::Unusable(reason) => Err(UrlError::Unreadable {
            url: url.to_owned(),
            reason,
        }),
        go::Outcome::Refused(error) => Err(UrlError::Sink(error)),
    }
}

pub fn go_version() -> String {
    go::version()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod served_tests;

#[cfg(test)]
mod reach_tests;

#[cfg(test)]
mod reuse_tests;
