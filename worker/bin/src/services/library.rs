use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use prost::Message;
use virtax_init_proto::init;
use virtax_vmm as vmm;

use crate::names::MachineId;
use crate::vmm::Orders;

const WHICH: &str = "/virtax.init.Root/Which";
const REPLACE: &str = "/virtax.init.Root/Replace";
const ALREADY_THERE: &str = "virtax.vmm.AlreadyThere";

/// The longest a machine's library is checked, and replaced, while calls
/// into it wait and it is not said to run: past it, they go on as if it
/// were checked.
const CHECKING: Duration = Duration::from_secs(10);

/// How long the next library is asked which it is, again and again, after a
/// replace, and the pause between two asks.
const NEXT: Duration = Duration::from_secs(10);
const AGAIN: Duration = Duration::from_millis(20);

/// How often a call waiting for a check asks the vmm whether it holds the
/// machine running, so that a call into a machine paused or held still is
/// refused by the vmm as soon as before.
const STILL_RUNNING: Duration = Duration::from_millis(100);

/// The vmms, by socket, whose machine's library is being checked, each with
/// the check's number and when it stops holding calls back.
static CHECKED: LazyLock<Mutex<BTreeMap<PathBuf, (u64, Instant)>>> = LazyLock::new(Mutex::default);

static NUMBERED: AtomicU64 = AtomicU64::new(0);

fn checked() -> std::sync::MutexGuard<'static, BTreeMap<PathBuf, (u64, Instant)>> {
    CHECKED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A check of the library of the machine at a vmm's socket, from its start
/// until it is dropped or [`CHECKING`] has passed: calls into the machine
/// wait meanwhile ([`passed`]), and the machine is not said to run. A check
/// begun later for the same socket takes its place.
#[must_use]
pub struct Checking {
    socket: PathBuf,
    number: u64,
}

impl Checking {
    pub fn begin(socket: &Path) -> Self {
        let number = NUMBERED.fetch_add(1, Ordering::Relaxed);
        checked().insert(socket.to_owned(), (number, Instant::now() + CHECKING));
        Self {
            socket: socket.to_owned(),
            number,
        }
    }
}

impl Drop for Checking {
    fn drop(&mut self) {
        let mut checked = checked();
        if checked
            .get(&self.socket)
            .is_some_and(|(number, _)| *number == self.number)
        {
            checked.remove(&self.socket);
        }
    }
}

/// Whether the library of the machine at `socket` is being checked, within
/// [`CHECKING`].
pub fn checking(socket: &Path) -> bool {
    checked()
        .get(socket)
        .is_some_and(|(_, until)| Instant::now() < *until)
}

/// Waits while the library of the machine at `socket` is being checked,
/// [`CHECKING`] at most and only while its vmm holds it running.
pub async fn passed(socket: &Path) {
    let mut asked = None::<Instant>;
    while checking(socket) {
        if asked.is_none_or(|at| at.elapsed() >= STILL_RUNNING) {
            if !held_running(socket).await {
                return;
            }
            asked = Some(Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn held_running(socket: &Path) -> bool {
    let mut orders = crate::vmm::orders(socket);
    let asked = tokio::time::timeout(
        STILL_RUNNING,
        orders.holding(vmm::HoldingRequest::default()),
    )
    .await;
    let Ok(Ok(answer)) = asked else {
        return false;
    };
    match answer.into_inner().holding {
        Some(vmm::holding_answer::Holding::Busy(busy)) => {
            busy.phase == i32::from(virtax_machine::proto::Phase::Running)
        }
        Some(vmm::holding_answer::Holding::Spare(_)) | None => false,
    }
}

/// This worker's version of init's library: its name and its file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Library {
    pub name: String,
    pub file: PathBuf,
}

impl Library {
    /// The library `name` in the assets directory `assets`, at `init/<name>`.
    pub fn in_assets(assets: &std::path::Path, name: &str) -> Self {
        Self {
            name: name.to_owned(),
            file: assets.join("init").join(name),
        }
    }

    fn at(&self) -> String {
        format!("init/{}", self.name)
    }
}

async fn root<A: Message + Default>(
    orders: &mut Orders,
    method: &str,
    asked: impl Message,
) -> anyhow::Result<A> {
    let said = tokio_stream::iter([vmm::CallRequest {
        method: method.to_owned(),
        said: Some(vmm::Characters {
            bytes: asked.encode_to_vec(),
        }),
    }]);
    let mut req = tonic::Request::new(said);
    {
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        let cx = tracing::Span::current().context();
        virtax_program::telemetry::propagate::inject_grpc(&cx, req.metadata_mut());
    }
    let asked = async {
        let answer = orders.call(req).await?.into_inner();
        crate::inside::gathered(answer, || {
            format!("the root answered {method} with something else")
        })
        .await
    };
    let bytes = tokio::time::timeout(crate::inside::TRY, asked)
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "the root did not answer {method} within {:?}",
                crate::inside::TRY
            )
        })??;
    A::decode(bytes.as_slice())
        .with_context(|| format!("the root answered {method} with something else"))
}

/// Sees that the machine of `orders` runs `library`: when its root uses
/// another, the machine's assets gain this one, under its name, the root is
/// told to use it, and the next library is asked which it is until it
/// answers. The machine runs on and nothing in it is ended. Calls into it
/// wait from `checking` on, until the library was found the same or the
/// next has answered. Says whether the library was replaced.
pub async fn ensure(
    machine: &MachineId,
    orders: &mut Orders,
    library: &Library,
    checking: Checking,
) -> anyhow::Result<bool> {
    let which: init::WhichAnswer = root(orders, WHICH, init::WhichRequest {}).await?;
    if which.library == library.name {
        drop(checking);
        return Ok(false);
    }
    let gained = orders
        .gain(vmm::GainRequest {
            file: library.file.display().to_string(),
            at: library.at(),
        })
        .await;
    match gained {
        Ok(_) => {}
        Err(status)
            if virtax_program::failure_detail::<vmm::AlreadyThere>(&status, ALREADY_THERE)
                .is_some() => {}
        Err(status) => anyhow::bail!(
            "{} could not be added to the assets: {}",
            library.at(),
            status.message()
        ),
    }
    let replaced: init::ReplaceAnswer = root(
        orders,
        REPLACE,
        init::ReplaceRequest {
            library: library.name.clone(),
        },
    )
    .await?;
    answered_by(orders, &replaced.library).await?;
    tracing::info!(%machine, from = which.library, to = replaced.library, "the machine's init uses this worker's library now");
    drop(checking);
    Ok(true)
}

/// Asks init which library it uses until it answers `name`, [`NEXT`] at
/// most: the old library's connection is closed under the first call made
/// after the replace, and the old library may still answer in its grace.
async fn answered_by(orders: &mut Orders, name: &str) -> anyhow::Result<()> {
    let since = Instant::now();
    loop {
        let left = NEXT.saturating_sub(since.elapsed());
        let asked = tokio::time::timeout(
            left,
            root::<init::WhichAnswer>(orders, WHICH, init::WhichRequest {}),
        )
        .await;
        let last = match asked {
            Ok(Ok(which)) if which.library == name => return Ok(()),
            Ok(Ok(which)) => anyhow::anyhow!("it answers with library {}", which.library),
            Ok(Err(error)) => error,
            Err(_) => anyhow::anyhow!("it did not answer"),
        };
        if since.elapsed() >= NEXT {
            return Err(last.context(format!(
                "the next library {name} did not answer within {NEXT:?}"
            )));
        }
        tracing::debug!("the next library is asked again which it is: {last:#}");
        tokio::time::sleep(AGAIN).await;
    }
}
