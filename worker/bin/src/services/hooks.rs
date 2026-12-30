use std::time::Duration;

use anyhow::Context;
use prost::Message;
use virtax_init_proto::init;
use virtax_vmm as vmm;

use crate::names::{MachineId, PointId};
use crate::state::{Kept, State};
use crate::vmm::Orders;

const TOLD: &str = "/virtax.init.Init/Told";

/// How long a capture waits for the guest services' answers to before-capture.
pub const WAIT: Duration = Duration::from_secs(10);

/// The moment a machine that starts from `from` tells its guest services of
/// once init has begun: a wake when the point is the machine's own
/// hibernation, a start from a point for any other, and none without a point.
pub fn after_start(
    state: &State,
    machine: &MachineId,
    from: Option<&PointId>,
) -> Option<init::Hook> {
    let point = state.points.get(from?)?;
    Some(
        if point.of == *machine && point.kept == Kept::ForTheMachineAlone {
            init::Hook::AfterWake
        } else {
            init::Hook::AfterStartFromPoint
        },
    )
}

async fn asked(orders: &mut Orders, moment: init::Hook) -> anyhow::Result<init::ToldAnswer> {
    let said = tokio_stream::iter([vmm::CallRequest {
        method: TOLD.to_owned(),
        said: Some(vmm::Characters {
            bytes: init::ToldRequest {
                moment: moment.into(),
            }
            .encode_to_vec(),
        }),
    }]);
    let mut req = tonic::Request::new(said);
    {
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        let cx = tracing::Span::current().context();
        virtax_program::telemetry::propagate::inject_grpc(&cx, req.metadata_mut());
    }
    let answer = orders.call(req).await?.into_inner();
    let bytes = crate::inside::gathered(answer, || {
        String::from("init answered something that is no ToldAnswer")
    })
    .await?;
    init::ToldAnswer::decode(bytes.as_slice())
        .context("init answered something that is no ToldAnswer")
}

/// Whether a call never reached init: the vmm could not reach it, or the
/// connection it was put on had closed (as the old library's does once its
/// replacement is asked for).
fn not_carried(error: &anyhow::Error) -> bool {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tonic::Status>())
        .is_some_and(|status| {
            matches!(
                status.code(),
                tonic::Code::Cancelled | tonic::Code::Unavailable
            )
        })
}

const AGAIN: Duration = Duration::from_millis(50);

/// How many times a moment is asked, within [`WAIT`], while its calls do not
/// reach init: enough for a connection closed under the first, few enough
/// that an init that does not answer holds a capture up a tenth of a second
/// more than one try would.
const TRIES: usize = 3;

/// Has init tell the machine's guest services of `moment`, and waits for their
/// answers [`WAIT`] at most, asking again within it, [`TRIES`] times in all,
/// when a call did not reach init; what does not answer in time holds
/// nothing up.
pub async fn tell(machine: &MachineId, orders: &mut Orders, moment: init::Hook) {
    let moment_name = moment.as_str_name();
    let told = async {
        let mut tries = 1;
        loop {
            match asked(orders, moment).await {
                Err(error) if not_carried(&error) && tries < TRIES => {
                    tries += 1;
                    tracing::debug!(%machine, moment = moment_name, "the guest services are told again: {error:#}");
                    tokio::time::sleep(AGAIN).await;
                }
                answered => return answered,
            }
        }
    };
    match tokio::time::timeout(WAIT, told).await {
        Ok(Ok(told)) => {
            tracing::info!(%machine, moment = moment_name, answered = ?told.answered, "the guest services were told");
        }
        Ok(Err(error)) => {
            tracing::warn!(%machine, moment = moment_name, "the guest services could not be told: {error:#}");
        }
        Err(_) => {
            tracing::warn!(%machine, moment = moment_name, "the guest services did not all answer within {WAIT:?}; this goes on without them");
        }
    }
}
