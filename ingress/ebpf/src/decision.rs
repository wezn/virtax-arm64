use aya_ebpf::bindings::tcx_action_base::TCX_NEXT;
use aya_ebpf::bindings::{TC_ACT_OK, TC_ACT_SHOT};
use aya_ebpf::helpers::{bpf_redirect, bpf_redirect_neigh};
use aya_ebpf::programs::TcContext;
use virtax_network_maps::{Address, Config, Trace, reason};

use crate::{maps, wrap};

#[derive(Clone, Copy)]
#[repr(u32)]
pub enum Reason {
    Blocked = reason::BLOCKED,
    NoRoute = reason::NO_ROUTE,
    UnknownSource = reason::UNKNOWN_SOURCE,
    Rewriting = reason::REWRITING,
    Wrapping = reason::WRAPPING,
    MachinesAddressFromOutside = reason::MACHINES_ADDRESS_FROM_OUTSIDE,
}

pub struct Outcome {
    action: i32,
    trace: Trace,
}

impl Outcome {
    pub fn pass() -> Self {
        Self {
            action: TC_ACT_OK,
            trace: Trace::default(),
        }
    }

    pub fn next() -> Self {
        Self {
            action: TCX_NEXT,
            trace: Trace::default(),
        }
    }

    pub fn drop(reason: Reason) -> Self {
        Self {
            action: TC_ACT_SHOT,
            trace: Trace {
                reason: reason as u32,
                ..Trace::default()
            },
        }
    }

    pub fn redirect(ifindex: u32, next_hop: Address) -> Self {
        Self {
            action: redirect(ifindex),
            trace: Trace {
                ifindex,
                remote: next_hop,
                ..Trace::default()
            },
        }
    }

    pub fn resolve(ifindex: u32) -> Self {
        Self {
            action: resolve(ifindex),
            trace: Trace {
                ifindex,
                ..Trace::default()
            },
        }
    }

    pub fn wrap(
        ctx: &TcContext,
        config: &Config,
        remote: Address,
        wrapped: u32,
        public: Option<virtax_network_maps::Back>,
    ) -> Self {
        match wrap::wrap(ctx, config, remote, wrapped, public) {
            Ok(()) => Self {
                action: redirect(config.tunnel),
                trace: Trace {
                    ifindex: config.tunnel,
                    remote,
                    wrapped,
                    ..Trace::default()
                },
            },
            Err(()) => Self::drop(Reason::Wrapping),
        }
    }

    pub fn conclude(self, config: &Config) -> i32 {
        maps::trace(
            config,
            Trace {
                action: self.action.cast_unsigned(),
                ..self.trace
            },
        );
        self.action
    }
}

fn redirect(ifindex: u32) -> i32 {
    // SAFETY: bpf_redirect only records where the packet goes once the program returns.
    unsafe { bpf_redirect(ifindex, 0) as i32 }
}

fn resolve(ifindex: u32) -> i32 {
    // SAFETY: with no parameters bpf_redirect_neigh looks up the next hop itself; it only records where the packet goes.
    unsafe { bpf_redirect_neigh(ifindex, core::ptr::null_mut(), 0, 0) as i32 }
}
