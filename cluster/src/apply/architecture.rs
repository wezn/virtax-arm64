//! The eighth rules: what a node's host has, what a machine needs of a
//! worker, and whether a worker covers a machine.

use virtax_machine::proto::{Architecture, Has, InterruptController, Lacking, Needs, lacking};

use super::{Applied, Refusal, malformed, model, noted, proto};
use crate::state::{ControlBuilds, State};

/// The architecture of a disk made from an image, or of an efi machine,
/// when the caller says none: the one place the owner's answer to the
/// spec's `architectureNotSaid` drops into. Until it is answered, x86-64,
/// as everything made before the eighth rules is.
pub fn not_said() -> Architecture {
    Architecture::X8664
}

/// What `placed` needs of a worker: x86-64 for a machine made before the
/// eighth rules, which says none.
pub fn needs_of(placed: &proto::Placed) -> Needs {
    placed.needs.unwrap_or(said_none())
}

/// What a machine made from `point` needs of a worker: x86-64 for a point
/// captured before the eighth rules, which says none.
pub fn point_needs_of(point: &model::Point) -> Needs {
    point.needs.unwrap_or(said_none())
}

fn said_none() -> Needs {
    Needs {
        architecture: not_said() as i32,
        interrupt_controller: None,
    }
}

/// What `member` has: x86-64 for a node that has not said.
pub fn has_of(member: &proto::Member) -> Has {
    member.has.clone().unwrap_or(Has {
        architecture: Architecture::X8664 as i32,
        interrupt_controllers: Vec::new(),
    })
}

/// The interrupt controllers `has` gives a machine: none on x86-64; on
/// arm64 what it said, or a GICv3 alone when it said none, as a worker that
/// gives a GICv3 alone and every worker of a build before the key do.
pub fn gives(has: &Has) -> Vec<InterruptController> {
    match of(has.architecture) {
        Architecture::X8664 => Vec::new(),
        Architecture::Arm64 if has.interrupt_controllers.is_empty() => {
            vec![InterruptController::GicV3]
        }
        Architecture::Arm64 => has
            .interrupt_controllers
            .iter()
            .map(|number| interrupt_controller_of(*number))
            .collect(),
    }
}

/// The interrupt controller `needs` needs: none for an x86-64 machine; for
/// an arm64 one what it says, or a GICv3 when it says none.
pub fn needed(needs: Needs) -> Option<InterruptController> {
    match of(needs.architecture) {
        Architecture::X8664 => None,
        Architecture::Arm64 => Some(
            needs
                .interrupt_controller
                .map_or(InterruptController::GicV3, interrupt_controller_of),
        ),
    }
}

/// The interrupt controller an i32 of the wire names; a GICv3 for a number
/// no build knows.
pub fn interrupt_controller_of(number: i32) -> InterruptController {
    InterruptController::try_from(number).unwrap_or(InterruptController::GicV3)
}

/// An interrupt controller as the spec writes it.
pub fn controller_word(controller: InterruptController) -> &'static str {
    match controller {
        InterruptController::GicV3 => "gic-v3",
        InterruptController::GicV2 => "gic-v2",
    }
}

/// The spec's `interruptControllerNotSaid`: a new arm64 machine whose
/// caller says none has a GICv3 where any arm64 worker of the cluster gives
/// one, whatever its membership, and a GICv2 where arm64 workers are members
/// and none of them does.
pub fn controller_not_said(state: &State) -> InterruptController {
    let mut arm64 = state
        .taken_order::<crate::state::Members>()
        .filter(|member| crate::state::is_worker(member))
        .map(has_of)
        .filter(|has| of(has.architecture) == Architecture::Arm64)
        .peekable();
    if arm64.peek().is_none() {
        return InterruptController::GicV3;
    }
    match arm64.any(|has| gives(&has).contains(&InterruptController::GicV3)) {
        true => InterruptController::GicV3,
        false => InterruptController::GicV2,
    }
}

/// The most processors a machine with a GICv2 may have.
pub const GIC_V2_MOST: u32 = 8;

/// The needs of a new machine with its interrupt controller, judged as it
/// is made: one said for a machine not of arm64 is refused; an arm64 one
/// made from an image or a disk has what was said or else
/// [`controller_not_said`]; one made from a point has the point's. A machine
/// with a GICv2 of more than [`GIC_V2_MOST`] processors, to start with or as
/// its most, is refused. A GICv3 is kept as nothing, as every arm64 machine
/// had before the key.
pub fn with_controller(
    state: &State,
    needs: Needs,
    said: Option<i32>,
    from_point: bool,
    cpus: u32,
    most: Option<u32>,
) -> Result<Needs, Refusal> {
    let architecture = of(needs.architecture);
    if said.is_some() && architecture != Architecture::Arm64 {
        return Err(model::NoInterruptControllerThere {
            architecture: architecture as i32,
        }
        .into());
    }
    let controller = match (architecture, from_point) {
        (Architecture::X8664, _) => return Ok(needs),
        (Architecture::Arm64, true) => needed(needs).unwrap_or(InterruptController::GicV3),
        (Architecture::Arm64, false) => {
            said.map_or_else(|| controller_not_said(state), interrupt_controller_of)
        }
    };
    if controller == InterruptController::GicV2 {
        let asked = cpus.max(most.unwrap_or(0));
        if asked > GIC_V2_MOST {
            return Err(model::GicV2Processors { cpus: asked }.into());
        }
    }
    Ok(Needs {
        interrupt_controller: (controller == InterruptController::GicV2)
            .then_some(controller as i32),
        ..needs
    })
}

/// Every key of `needs` that `has` does not cover, in the order the keys
/// are named: none when the worker covers the machine. An architecture this
/// build does not know, on either side, is covered by nothing.
pub fn covers(has: &Has, needs: Needs) -> Vec<Lacking> {
    let known = |number: i32| Architecture::try_from(number).is_ok();
    if has.architecture != needs.architecture
        || !known(has.architecture)
        || !known(needs.architecture)
    {
        return vec![Lacking {
            key: Some(lacking::Key::Architecture(model::ArchitectureLacking {
                has: has.architecture,
                needs: needs.architecture,
            })),
        }];
    }
    let given = gives(has);
    match needed(needs) {
        Some(controller) if !given.contains(&controller) => vec![Lacking {
            key: Some(lacking::Key::InterruptController(
                model::InterruptControllerLacking {
                    has: given.iter().map(|given| *given as i32).collect(),
                    needs: controller as i32,
                },
            )),
        }],
        _ => Vec::new(),
    }
}

/// An architecture as the spec writes it.
pub fn word(architecture: Architecture) -> &'static str {
    match architecture {
        Architecture::X8664 => "x86-64",
        Architecture::Arm64 => "arm64",
    }
}

/// The architecture an i32 of the wire names; x86-64 for a number no build
/// knows, as a node of an older build would read it.
pub fn of(number: i32) -> Architecture {
    Architecture::try_from(number).unwrap_or(Architecture::X8664)
}

/// What a machine made from `disk` with `said` needs, judged before it is
/// made: an efi machine of arm64 is refused while virtax has no firmware
/// for it, and a boot disk of another architecture than the machine is
/// refused. `said` is what the change said outright, for an efi machine;
/// `point` the needs of the point it carries on from.
pub fn machine_needs(
    disk: Option<&model::Disk>,
    efi: bool,
    said: Option<i32>,
    point: Option<Needs>,
) -> Result<Needs, Refusal> {
    let of_disk = disk.and_then(|disk| disk.architecture).map(of);
    let architecture = match (point, efi) {
        (Some(needs), _) => of(needs.architecture),
        (None, true) => said.map_or_else(not_said, of),
        (None, false) => match disk {
            Some(disk) if disk.says.is_some() => of_disk.unwrap_or(Architecture::X8664),
            _ => of_disk.unwrap_or_else(not_said),
        },
    };
    if efi && point.is_none() && architecture == Architecture::Arm64 {
        return Err(model::NoFirmwareThere {
            architecture: architecture as i32,
        }
        .into());
    }
    if let (Some(disk), Some(disk_architecture)) = (disk, of_disk)
        && disk_architecture != architecture
    {
        return Err(model::OtherArchitecture {
            disk: disk.id.clone(),
            disk_architecture: disk_architecture as i32,
            machine: architecture as i32,
        }
        .into());
    }
    Ok(Needs {
        architecture: architecture as i32,
        interrupt_controller: point.and_then(|needs| needs.interrupt_controller),
    })
}

/// What a node said its host has: a member's, a worker's or an ingress
/// node's, or a control node's. From the eighth rules; a node the cluster
/// does not know is refused.
pub fn has_said(state: &mut State, said: proto::HasSaid) -> Applied {
    let Some(has) = said.has else {
        return Err(malformed("what the node's host has"));
    };
    if let Ok(member) = super::member_at(state, &said.node) {
        let unsaid = member.held.as_deref() == Some(crate::HAS_UNSAID);
        if member.has.as_ref() != Some(&has) || unsaid {
            super::in_place(state, &said.node, |member| {
                member.has = Some(has);
                if unsaid {
                    member.held = None;
                }
            });
        }
        return noted();
    }
    let known = state.table::<ControlBuilds>().get(&said.node).cloned();
    let Some(mut row) = known else {
        return Err(proto::NoSuchNode { node: said.node }.into());
    };
    if row.has.as_ref() != Some(&has) {
        row.has = Some(has);
        let Ok(_) = state.put::<ControlBuilds>(row);
    }
    noted()
}

#[cfg(test)]
mod tests;
