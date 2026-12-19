use virtax_cluster::proto::{Usage, UsageRequest};
use virtax_machine::proto::{Architecture, Has};

/// The first report a worker of the name `from` sends before it is joined, as
/// a real worker's goes at once: it says what the worker's host has, so that
/// the join carries it and the worker takes machines from the moment it is a
/// member. x86-64, as the machines these tests make need, on any host.
pub fn first_report(from: &str) -> UsageRequest {
    UsageRequest {
        from: from.to_owned(),
        usage: Some(Usage {
            has: Some(Has {
                architecture: Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
            ..Default::default()
        }),
        applies: Some(virtax_cluster::APPLIES),
        ..Default::default()
    }
}
