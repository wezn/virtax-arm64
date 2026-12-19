//! A machine or a point as the control API answers it: with what it needs
//! said, x86-64 for one made before the eighth rules, and a gic-v3 for an
//! arm64 one that keeps no interrupt controller, as the cluster keeps them
//! without either so that the state stays as older builds keep it.

use tonic::Response;
use virtax_cluster::apply::architecture::{needed, needs_of, point_needs_of};
use virtax_cluster::proto::Placed;
use virtax_machine::proto::{Needs, Point};

/// `needs` with its interrupt controller said, when it is an arm64
/// machine's.
fn said(needs: Needs) -> Needs {
    Needs {
        interrupt_controller: needed(needs).map(|controller| controller as i32),
        ..needs
    }
}

pub trait Answered {
    fn answered(self) -> Self;
}

impl Answered for Placed {
    fn answered(mut self) -> Self {
        self.needs = Some(said(needs_of(&self)));
        self
    }
}

impl Answered for Point {
    fn answered(mut self) -> Self {
        self.needs = Some(said(point_needs_of(&self)));
        self
    }
}

/// The answer to a call for one machine or one point.
pub fn answer<T: Answered>(one: T) -> Response<T> {
    Response::new(one.answered())
}

#[cfg(test)]
#[path = "answered_tests.rs"]
mod tests;
