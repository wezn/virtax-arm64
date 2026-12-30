use std::path::PathBuf;
use std::sync::Arc;

use virtax_images::{Granted, NotGranted};
use virtax_storage::engine;

use tokio::runtime::Handle;

use crate::cluster::Cluster;
use crate::names::{ImageDigest, LayerName, NodeName, VolumeName};
use crate::state::{AnyLayer, Change, Image, Placed, Refused, Source};

pub trait Hooks: Send + Sync {
    fn grant(&self, layer: &LayerName) -> Result<Placed, Refused>;

    fn whole(&self, layer: &LayerName);

    /// Whether the disk being made is still wanted: once it is not, the make
    /// ends at its next step and writes nothing more.
    fn wanted(&self) -> bool {
        true
    }

    /// Why the disk waits while what it is made of is asked again (`why`),
    /// or that it no longer does.
    fn waiting_for(&self, _why: Option<String>) {}

    /// Who holds `on:at` by the record, with this worker's grants still on
    /// their way, as the storage server reads a segment: asked where a put
    /// of the layer being made there was refused.
    ///
    /// # Errors
    ///
    /// Why it could not be known.
    fn place(
        &self,
        on: &crate::names::PoolVolumeName,
        at: u64,
    ) -> Result<Vec<virtax_storage::Segment>, String>;
}

pub struct Made {
    pub size: u64,
    pub says: Option<virtax_machine::proto::ImageSays>,
    /// Whether every write of the make ended: nothing of it is still on its
    /// way to the pool.
    pub settled: bool,
}

/// A make that ended because its disk is no longer wanted: whether every
/// write of it ended (`settled`), so that its layer's places may be given
/// back, or one may still reach the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the disk is no longer wanted: its make ended")]
pub struct NotWanted {
    pub settled: bool,
}

/// A make that failed with a write of its layer that may still reach the
/// pool: its places are not given back, nor taken as written by no one,
/// until this worker's program starts again.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{why}")]
pub struct Unsettled {
    pub why: String,
}

pub use engine::Readability;

pub trait Maker: Send + Sync + 'static {
    fn resolve(&self, image: &Image) -> anyhow::Result<ImageDigest>;

    fn make(
        &self,
        source: &Source,
        layer: &LayerName,
        hooks: Arc<dyn Hooks>,
    ) -> anyhow::Result<Made>;

    fn readability(&self, layer: &LayerName, segments: &[Placed]) -> anyhow::Result<Readability>;
}

pub struct ClusterHooks<C> {
    pub cluster: Arc<C>,
    /// Cleared once the disk is no longer wanted here.
    pub wanted: Arc<std::sync::atomic::AtomicBool>,
    pub runtime: Handle,
    /// The disk being made, and why it waits while nothing else holds it up:
    /// its image being fetched, or nothing.
    pub disk: VolumeName,
    pub meanwhile: Option<String>,
    pub short: std::sync::atomic::AtomicBool,
    /// Whether the disk was said to wait on its registry or its URL's
    /// server, which asked again later.
    pub asked_again: std::sync::atomic::AtomicBool,
    /// Every place this make was granted: what it gives back, and nothing
    /// another make of the layer was granted.
    pub granted: std::sync::Mutex<Vec<(crate::names::PoolVolumeName, u64)>>,
}

impl<C: Cluster> ClusterHooks<C> {
    /// Takes away what was said of the disk's waiting, once it is made or
    /// cannot be.
    pub fn done(&self) {
        if self.meanwhile.is_some()
            || self.short.load(std::sync::atomic::Ordering::Acquire)
            || self.asked_again.load(std::sync::atomic::Ordering::Acquire)
        {
            self.waiting(None);
        }
    }

    /// Says why the disk waits, or that it no longer does.
    pub fn waiting(&self, why: Option<String>) {
        self.cluster.register(Change::DiskWaiting {
            disk: self.disk.clone(),
            why,
        });
    }
}

/// Why a disk made from `source` waits while it is made: the image is
/// fetched from its registry as it is written.
pub fn meanwhile(source: &Source) -> Option<String> {
    match source {
        Source::Image { image, .. } => Some(format!(
            "fetching its image from {}",
            registry(&image.image)
        )),
        Source::Empty { .. } | Source::Url { .. } => None,
    }
}

/// The registry an image reference names, as a container runtime reads it:
/// the first part of the name when it has a dot or a port or is
/// `localhost`, Docker Hub otherwise.
pub fn registry(image: &str) -> &str {
    match image.split_once('/') {
        Some((first, _)) if first.contains('.') || first.contains(':') || first == "localhost" => {
            first
        }
        Some(_) | None => "docker.io",
    }
}

impl<C: Cluster> Hooks for ClusterHooks<C> {
    fn waiting_for(&self, why: Option<String>) {
        if why.is_some() {
            self.asked_again
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.waiting(why.or_else(|| self.meanwhile.clone()));
    }

    fn grant(&self, layer: &LayerName) -> Result<Placed, Refused> {
        use std::sync::atomic::Ordering;
        let granted = self
            .runtime
            .block_on(self.cluster.grant(&AnyLayer::Disk(layer.clone())));
        match &granted {
            Err(Refused::PoolFull) if !self.short.swap(true, Ordering::AcqRel) => {
                let why = self
                    .cluster
                    .no_piece()
                    .unwrap_or_else(|| String::from("the pool has no room for it"));
                self.waiting(Some(why));
            }
            Ok(_) if self.short.swap(false, Ordering::AcqRel) => {
                self.waiting(self.meanwhile.clone());
            }
            _ => {}
        }
        if let Ok(placed) = &granted {
            self.granted
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((placed.on.clone(), placed.at));
        }
        granted
    }

    fn whole(&self, layer: &LayerName) {
        self.cluster.register(Change::Whole {
            layer: AnyLayer::Disk(layer.clone()),
            of: None,
        });
    }

    fn wanted(&self) -> bool {
        self.wanted.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Answered as the storage server's question of a place is: from a
    /// view that has applied a report of this program, waited for at most
    /// as long as that question waits, so a grant an earlier run of this
    /// worker made is known.
    fn place(
        &self,
        on: &crate::names::PoolVolumeName,
        at: u64,
    ) -> Result<Vec<virtax_storage::Segment>, String> {
        // Made inside the runtime: this is called from the image maker's
        // engine threads, which are no runtime's, and a timer made outside
        // one panics.
        let caught_up = self.runtime.block_on(async {
            tokio::time::timeout(crate::link::KNOWING, self.cluster.caught_up()).await
        });
        if caught_up.is_err() {
            tracing::warn!(%on, at, "this worker's view has not applied a report of its own: who holds a place is answered as the view has it");
        }
        Ok(crate::link::at_place(self.cluster.as_ref(), on, at))
    }
}

const ROOM: u64 = 1 << 30;
const LEAST: u64 = virtax_images::LEAST_IMAGE_DISK;
const MIB: u64 = 1 << 20;

pub struct Images {
    pub node: NodeName,
    pub pools: virtax_images::Pools,
    pub scratch: PathBuf,
    pub reach: Arc<dyn Fn() -> virtax_images::Public + Send + Sync>,
    /// The room of the file system `scratch` is on.
    pub room: Arc<dyn virtax_storage::vhost::Room>,
}

/// Takes away what makes left in `scratch`, each in a directory of its own
/// (`virtax-layer-*`): a make that ended with its process, by a kill, a power
/// loss or a stop, leaves its bytes there, which nothing else removes, and a
/// make waits for that room. Run once before the maker is made, while no make
/// runs and only this process uses `scratch`; what else is there is left.
pub fn scratch_emptied(scratch: &std::path::Path) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(scratch) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        if !entry
            .file_name()
            .to_string_lossy()
            .starts_with(virtax_images::SCRATCH_PREFIX)
        {
            continue;
        }
        let path = entry.path();
        match entry.file_type()?.is_dir() {
            true => std::fs::remove_dir_all(&path)?,
            false => std::fs::remove_file(&path)?,
        }
        tracing::info!(path = %path.display(), "what a make left in scratch was taken away");
    }
    Ok(())
}

/// A scratch file system with room for anything: for tests, whose scratch is
/// on a file system smaller than what a worker keeps for itself.
#[cfg(test)]
pub struct Plenty;

#[cfg(test)]
mod scratch_tests;

#[cfg(test)]
impl virtax_storage::vhost::Room for Plenty {
    fn free(&self) -> std::io::Result<virtax_storage::vhost::Free> {
        Ok(virtax_storage::vhost::Free {
            free: 1 << 50,
            total: 1 << 50,
        })
    }
}

/// What a disk someone asked for may be fetched from, as the agreed state
/// and the configuration have the cluster: public addresses, and the
/// registries the cluster keeps a credential for; never the addresses of its
/// nodes, of its ranges or of its machines.
pub fn public_reach(
    agreed: &virtax_cluster::state::State,
    common: &virtax_cluster::configuration::Common,
) -> virtax_images::Public {
    use virtax_cluster::proto::learner::Kind;
    let registries = agreed
        .table::<virtax_cluster::state::Credentials>()
        .in_order()
        .filter_map(|kept| kept.credential.as_ref())
        .map(|credential| credential.registry.clone());
    let members = agreed
        .table::<virtax_cluster::state::Members>()
        .in_order()
        .filter_map(|member| match member.node.as_ref()?.kind.as_ref()? {
            Kind::Worker(worker) => Some(worker.at.clone()),
            Kind::Ingress(ingress) => Some(ingress.at.clone()),
        });
    let networks = agreed
        .table::<virtax_cluster::state::Networks>()
        .in_order()
        .filter_map(|network| network.range.clone());
    let controls = common.controls.iter().map(|control| control.at.to_string());
    let ranges = common
        .ranges
        .iter()
        .flat_map(|range| &range.blocks)
        .chain(std::iter::once(&common.addresses))
        .map(ToString::to_string);
    virtax_images::Public::new(
        registries,
        members.chain(networks).chain(controls).chain(ranges),
    )
    .with_any_token_host(
        common.registry_token_hosts == virtax_cluster::configuration::RegistryTokenHosts::Any,
    )
}

pub(crate) struct Bridge(pub(crate) Arc<dyn Hooks>);

impl virtax_images::ClusterHooks for Bridge {
    fn grant(&self, layer: &engine::LayerName) -> Result<Granted, NotGranted> {
        self.0
            .grant(&LayerName::from(layer.as_str()))
            .map(|placed| Granted {
                on: engine::PoolName::from(placed.on.0.as_str()),
                at: placed.at,
            })
            .map_err(|refused| match refused {
                Refused::PoolFull => NotGranted::PoolFull,
                other => NotGranted::Unanswered(other.to_string()),
            })
    }

    fn place(&self, on: &engine::PoolName, at: u64) -> Result<Vec<engine::Segment>, String> {
        let segments = self
            .0
            .place(&crate::names::PoolVolumeName::from(on.as_str()), at)?;
        let to = virtax_storage::answered::To::Place(virtax_storage::PlaceAnswer { segments });
        match virtax_storage::place_answer(to) {
            Ok(Some(segments)) => Ok(segments),
            Ok(None) => Err(String::from("no answer of who holds the place")),
            Err(unreadable) => Err(unreadable.to_string()),
        }
    }

    fn whole(&self, layer: &engine::LayerName) {
        self.0.whole(&LayerName::from(layer.as_str()));
    }

    fn wanted(&self) -> bool {
        self.0.wanted()
    }

    fn waiting(&self, why: Option<&str>) {
        self.0.waiting_for(why.map(str::to_owned));
    }
}

fn says(says: virtax_images::ImageSays) -> virtax_machine::proto::ImageSays {
    virtax_machine::proto::ImageSays {
        image: says.image.as_str().to_owned(),
        command: says.command,
        args: says.args,
        env: says.env.into_iter().collect(),
        workdir: says.workdir,
        user: says.user,
        stop_signal: says.stop_signal,
    }
}

/// What the image says to run, unless it says what no machine could run
/// by: then the disk fails, with why, rather than be ready for a machine
/// that never begins its command.
fn checked(made: virtax_images::ImageSays) -> anyhow::Result<virtax_machine::proto::ImageSays> {
    let said = says(made);
    match virtax_cluster::image_says::what_cannot_run(&said) {
        None => Ok(said),
        Some(why) => Err(anyhow::anyhow!(
            "the image {}'s config says what no machine can run by: {why}",
            said.image
        )),
    }
}

fn credentials(image: &Image) -> Option<virtax_images::Credentials> {
    image
        .credentials
        .as_ref()
        .map(|credentials| virtax_images::Credentials {
            username: credentials.username.clone(),
            password: credentials.password.clone(),
        })
}

impl Maker for Images {
    fn resolve(&self, image: &Image) -> anyhow::Result<ImageDigest> {
        let digest = virtax_images::resolve_for(
            &virtax_images::ImageName::new(image.image.as_str()),
            credentials(image).as_ref(),
            &virtax_images::Reach::Public((self.reach)()),
            image.architecture(),
        )?;
        Ok(ImageDigest::from(digest.as_str()))
    }

    fn make(
        &self,
        source: &Source,
        layer: &LayerName,
        hooks: Arc<dyn Hooks>,
    ) -> anyhow::Result<Made> {
        let source = match source {
            Source::Empty { size } => virtax_images::Source::Empty { size: *size },
            Source::Image { image, digest } => virtax_images::Source::Image {
                image: virtax_images::ImageName::new(image.image.as_str()),
                digest: virtax_images::ImageDigest::new(digest.0.as_str()),
                credentials: credentials(image),
                size: image.size,
                // The architecture the disk is asked for, x86-64 when none is
                // said: any worker makes the disk of any machine.
                architecture: image.architecture(),
            },
            Source::Url { url } => virtax_images::Source::Url { url: url.clone() },
        };
        std::fs::create_dir_all(&self.scratch)?;
        let layer = engine::LayerName::from(layer.0.as_str());
        let public = (self.reach)();
        let making = virtax_images::Making {
            node: engine::NodeName::from(self.node.0.as_str()),
            pools: &self.pools,
            scratch: &self.scratch,
            public: &public,
            room: self.room.as_ref(),
        };
        let made =
            match virtax_images::make(&source, &layer, &making, Arc::new(Bridge(hooks.clone()))) {
                Err(virtax_images::MakeError::NotWanted { settled }) => {
                    return Err(NotWanted { settled }.into());
                }
                Err(virtax_images::MakeError::Unsettled(error)) => {
                    return Err(Unsettled {
                        why: error.to_string(),
                    }
                    .into());
                }
                Err(virtax_images::MakeError::Finish(virtax_images::FinishError::TooSmall {
                    size: 0,
                    needs,
                })) => {
                    let source = match source {
                        virtax_images::Source::Image {
                            image,
                            digest,
                            credentials,
                            size: _,
                            architecture,
                        } => virtax_images::Source::Image {
                            image,
                            digest,
                            credentials,
                            size: (needs + ROOM).max(LEAST).next_multiple_of(MIB),
                            architecture,
                        },
                        other => other,
                    };
                    match virtax_images::make(&source, &layer, &making, Arc::new(Bridge(hooks))) {
                        Err(virtax_images::MakeError::NotWanted { settled }) => {
                            return Err(NotWanted { settled }.into());
                        }
                        Err(virtax_images::MakeError::Unsettled(error)) => {
                            return Err(Unsettled {
                                why: error.to_string(),
                            }
                            .into());
                        }
                        made => made?,
                    }
                }
                made => made?,
            };
        Ok(Made {
            size: made.size,
            says: made.says.map(checked).transpose()?,
            settled: made.settled,
        })
    }

    fn readability(&self, layer: &LayerName, segments: &[Placed]) -> anyhow::Result<Readability> {
        let any = engine::AnyLayer::Disk(engine::LayerName::from(layer.0.as_str()));
        let segments: Vec<engine::Segment> = segments
            .iter()
            .map(|placed| engine::Segment {
                on: engine::PoolName::from(placed.on.0.as_str()),
                at: placed.at,
                usage: engine::Use::Sealed { layer: any.clone() },
            })
            .collect();
        Ok(engine::readability(
            engine::NodeName::from(self.node.0.as_str()),
            engine::SEGMENT,
            self.pools.clone(),
            &any,
            &segments,
        )?)
    }
}

#[cfg(test)]
mod checked_tests {
    use super::*;

    fn image_says(stop_signal: Option<&str>) -> virtax_images::ImageSays {
        virtax_images::ImageSays {
            image: virtax_images::ImageName::new("registry.example/app:1"),
            command: vec![String::from("/app")],
            args: Vec::new(),
            env: Default::default(),
            workdir: None,
            user: None,
            stop_signal: stop_signal.map(String::from),
        }
    }

    #[test]
    fn a_disk_from_an_image_whose_stop_signal_is_not_a_signal_fails_with_why() {
        let failed = checked(image_says(Some("NOTAREAL"))).expect_err("the disk fails");
        let why = format!("{failed:#}");
        assert!(
            why.contains("registry.example/app:1") && why.contains("NOTAREAL"),
            "{why}"
        );
    }

    #[test]
    fn a_disk_from_an_image_with_an_empty_env_key_fails_with_why() {
        let mut said = image_says(None);
        said.env.insert(String::new(), String::from("x"));
        assert!(checked(said).is_err());
    }

    #[test]
    fn a_disk_from_an_image_that_says_what_can_run_is_ready_with_it() {
        let said = checked(image_says(Some("TERM"))).expect("the disk is ready");
        assert_eq!(said.stop_signal.as_deref(), Some("TERM"));
        assert_eq!(said.command, ["/app"]);
    }
}

#[cfg(test)]
mod reach_tests;
