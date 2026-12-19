//! The views through forgets, registers between reads, new versions, refused
//! changes and the two views read out of step (from #1048's independent
//! reading).
use std::sync::Arc;

use super::{Change, Repository, of_the_pool};
use crate::apply;
use crate::proto;
use crate::raft::Shared;
use crate::state::{Accounts, Carried, Machines, Points, PointsOn, PoolSizes, Pools, State, Taken};

fn account(issuer: &str, credential: u8) -> Change {
    Change {
        change: Some(proto::change::Change::AcmeAccount(proto::AcmeAccount {
            issuer: issuer.into(),
            directory: "https://x.example/d".into(),
            credentials: vec![credential],
        })),
    }
}

fn refused_account(issuer: &str) -> Change {
    Change {
        change: Some(proto::change::Change::AcmeAccount(proto::AcmeAccount {
            issuer: issuer.into(),
            directory: String::new(),
            credentials: vec![1],
        })),
    }
}

fn join(name: &str) -> Change {
    Change {
        change: Some(proto::change::Change::Join(proto::JoinNode {
            name: name.into(),
            at: "10.0.0.9".into(),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    }
}

fn drain(name: &str) -> Change {
    Change {
        change: Some(proto::change::Change::Drain(proto::DrainNode {
            node: name.into(),
        })),
    }
}

fn granted(at: u64) -> Change {
    Change {
        change: Some(proto::change::Change::Reported(proto::Reported {
            reported: Some(proto::reported::Reported::Granted(
                proto::reported::Granted {
                    runs: Vec::new(),
                    granted: Some(proto::Segment {
                        on: "pool".into(),
                        at,
                        r#use: None,
                    }),
                    to: Some(proto::StoredLayerName {
                        name: Some(proto::stored_layer_name::Name::Disk("lyr_live".into())),
                    }),
                    by: "worker-0".into(),
                    also: Vec::new(),
                },
            )),
            ..Default::default()
        })),
    }
}

/// What a view must be, and write: the changes applied in order to a deep
/// copy of the version, as this node's own.
fn expected(agreed: &State, changes: &[Change]) -> State {
    let mut state = State::decode(&agreed.encode()).expect("a deep copy");
    for change in changes {
        let _ = apply::apply_own(&mut state, change.clone(), "worker-0");
    }
    state
}

fn light(pending: &[Change]) -> Vec<Change> {
    pending
        .iter()
        .filter(|change| !of_the_pool(change))
        .cloned()
        .collect()
}

fn hold(repository: &Repository, shared: &Shared, pending: &[Change], what: &str) {
    let agreed = shared.current().state;
    let want = expected(&agreed, pending);
    let view = repository.merged();
    assert_eq!(*view, want, "{what}: the view of every own change");
    assert_eq!(view.encode(), want.encode(), "{what}: the view, written");
    let want = expected(&agreed, &light(pending));
    let view = repository.merged_light();
    assert_eq!(*view, want, "{what}: the light view");
    assert_eq!(
        view.encode(),
        want.encode(),
        "{what}: the light view, written"
    );
}

/// Says how a view differs from what it must be, and fails if it does.
#[allow(deprecated)]
fn differs(view: &State, want: &State, what: &str) {
    if *view == *want {
        if view.encode() != want.encode() {
            println!("rv: {what}: the same state, written with its maps in another order");
        }
        return;
    }
    if view.table::<Accounts>() != want.table::<Accounts>() {
        println!("rv: {what}: differs in accounts");
    }
    if view.table::<crate::state::Members>() != want.table::<crate::state::Members>() {
        println!("rv: {what}: differs in members");
    }
    if view.table::<crate::state::Networks>() != want.table::<crate::state::Networks>() {
        println!("rv: {what}: differs in networks");
    }
    if view.table::<Points>() != want.table::<Points>() {
        println!("rv: {what}: differs in points");
    }
    if view.table::<Taken>() != want.table::<Taken>() {
        println!("rv: {what}: differs in taken");
    }
    if view.table::<crate::state::Volumes>() != want.table::<crate::state::Volumes>() {
        println!("rv: {what}: differs in volumes");
    }
    if view.table::<crate::state::Layers>() != want.table::<crate::state::Layers>() {
        println!("rv: {what}: differs in layers");
    }
    if view.table::<crate::state::Disks>() != want.table::<crate::state::Disks>() {
        println!("rv: {what}: differs in disks");
    }
    if view.table::<Machines>() != want.table::<Machines>() {
        println!("rv: {what}: differs in machines");
    }
    if view.table::<crate::state::Regions>() != want.table::<crate::state::Regions>() {
        println!("rv: {what}: differs in regions");
    }
    macro_rules! table {
        ($($kind:ident),*) => { $( if view.table::<$kind>() != want.table::<$kind>() { println!("rv: {what}: differs in {}", stringify!($kind)); } )* };
    }
    table!(Carried, PointsOn, Pools, PoolSizes);
    if view.table::<crate::state::ReportedUpTo>() != want.table::<crate::state::ReportedUpTo>() {
        println!("rv: {what}: differs in reported");
    }
    let (have, must): (Vec<proto::Segment>, Vec<proto::Segment>) = (
        view.segments().iter().cloned().collect(),
        want.segments().iter().cloned().collect(),
    );
    if have != must {
        println!(
            "rv: {what}: differs in segments: view has {}, must have {}",
            have.len(),
            must.len()
        );
    }
    let mut have_sorted = have.clone();
    let mut must_sorted = must.clone();
    have_sorted.sort_by_key(|s| (s.on.clone(), s.at));
    must_sorted.sort_by_key(|s| (s.on.clone(), s.at));
    println!(
        "rv: {what}: the segments are the same but for their order: {}",
        have_sorted == must_sorted
    );
    if let Some(at) = have.iter().zip(&must).position(|(a, b)| a != b) {
        println!(
            "rv: first differing place at {at} of {}: view {:?}, must be {:?}",
            have.len(),
            have[at],
            must[at]
        );
    }
    panic!("{what}: the view is not its changes applied to the version");
}

fn start() -> (Arc<Shared>, Repository) {
    let shared = Arc::new(Shared::holding(proto::State {
        rules: 5,
        ..Default::default()
    }));
    let repository = Repository::new(Some(Arc::clone(&shared)), "worker-0");
    (shared, repository)
}

#[test]
fn a_forget_in_the_middle() {
    let (shared, repository) = start();
    let mut pending = vec![
        account("i1", 1),
        account("i2", 1),
        granted(4096),
        account("i1", 2),
        account("i3", 1),
    ];
    for change in &pending {
        repository.register(change.clone());
    }
    hold(&repository, &shared, &pending, "four on their way");
    let gone = pending.remove(1);
    repository.forget(&gone);
    hold(&repository, &shared, &pending, "the second forgotten");
    let gone = pending.remove(1);
    repository.forget(&gone);
    hold(&repository, &shared, &pending, "the pool's forgotten");
    let gone = pending.remove(0);
    repository.forget(&gone);
    hold(&repository, &shared, &pending, "the first forgotten");
}

/// A forget and a register between two reads: the count of changes is what
/// it was, and only the count of forgets tells the view it is stale.
#[test]
fn a_forget_and_a_register_between_two_reads() {
    let (shared, repository) = start();
    let mut pending = vec![account("a", 1)];
    repository.register(pending[0].clone());
    hold(&repository, &shared, &pending, "one");
    repository.forget(&pending.remove(0));
    pending.push(account("b", 1));
    repository.register(pending[0].clone());
    hold(
        &repository,
        &shared,
        &pending,
        "one forgotten, one registered",
    );
    repository.forget(&pending.remove(0));
    pending.push(account("c", 1));
    pending.push(account("d", 1));
    for change in &pending {
        repository.register(change.clone());
    }
    hold(
        &repository,
        &shared,
        &pending,
        "one forgotten, two registered",
    );
}

#[test]
fn a_new_version_while_changes_are_on_their_way() {
    let (shared, repository) = start();
    let mut pending = vec![account("a", 1), drain("w9"), account("b", 1)];
    for change in &pending {
        repository.register(change.clone());
    }
    hold(
        &repository,
        &shared,
        &pending,
        "the first version: the drain is refused, w9 is not a member",
    );
    let mut next = State::decode(&shared.current().state.encode()).expect("a deep copy");
    let _ = apply::apply_to(&mut next, join("w9"));
    let _ = apply::apply_to(&mut next, account("a", 9));
    let _ = apply::apply_to(&mut next, account("z", 9));
    shared.hand(7, next);
    hold(
        &repository,
        &shared,
        &pending,
        "a new version: the drain now applies",
    );
    pending.push(account("z", 2));
    repository.register(pending[3].clone());
    hold(
        &repository,
        &shared,
        &pending,
        "one more on the new version",
    );
    repository.forget(&pending.remove(0));
    let mut next = State::decode(&shared.current().state.encode()).expect("a deep copy");
    let _ = apply::apply_to(&mut next, account("q", 1));
    shared.hand(8, next);
    hold(
        &repository,
        &shared,
        &pending,
        "a forget and a version together",
    );
}

#[test]
fn refused_changes_on_their_way() {
    let (shared, repository) = start();
    let mut pending = vec![
        refused_account("a"),
        account("a", 1),
        refused_account("a"),
        drain("nobody"),
    ];
    for change in &pending {
        repository.register(change.clone());
        // read after each, so each is appended alone
        let so_far: Vec<Change> = pending
            .iter()
            .take_while(|c| *c != change)
            .cloned()
            .chain([change.clone()])
            .collect();
        let _ = so_far;
        let _ = repository.merged();
        let _ = repository.merged_light();
    }
    hold(&repository, &shared, &pending, "refused ones among them");
    pending.push(account("b", 1));
    repository.register(pending[4].clone());
    hold(&repository, &shared, &pending, "one after the refused");
}

/// The two views read at their own pace, each only now and then, through
/// registers, forgets (alone, or with registers before the next read) and
/// new versions.
#[test]
fn the_two_views_read_out_of_step() {
    const STEPS: u64 = 800;
    let (shared, repository) = start();
    let mut pending: Vec<Change> = Vec::new();
    let mut dice = 0x9e3779b97f4a7c15u64;
    let mut roll = |sides: u64| {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        dice % sides
    };
    let (mut whole_reads, mut light_reads) = (0, 0);
    let (mut forgets, mut twins, mut versions) = (0, 0, 0);
    for step in 0..STEPS {
        match roll(10) {
            0 | 1 if !pending.is_empty() => {
                // forget() takes out the first change equal to the one named:
                // the model does the same (equal changes do come up twice).
                let gone = pending[roll(pending.len() as u64) as usize].clone();
                let first = pending
                    .iter()
                    .position(|change| *change == gone)
                    .expect("there");
                pending.remove(first);
                forgets += 1;
                twins += usize::from(pending.contains(&gone));
                repository.forget(&gone);
            }
            2 => {
                versions += 1;
                let mut next =
                    State::decode(&shared.current().state.encode()).expect("a deep copy");
                let _ = apply::apply_to(
                    &mut next,
                    account(&format!("agreed{}", roll(4)), step as u8),
                );
                shared.hand(step + 2, next);
            }
            3 | 4 => {
                let change = granted(step * 4096);
                repository.register(change.clone());
                pending.push(change);
            }
            5 => {
                let change = refused_account(&format!("i{}", roll(6)));
                repository.register(change.clone());
                pending.push(change);
            }
            _ => {
                let change = account(&format!("i{}", roll(6)), step as u8);
                repository.register(change.clone());
                pending.push(change);
            }
        }
        let agreed = shared.current().state;
        if roll(3) == 0 {
            whole_reads += 1;
            let want = expected(&agreed, &pending);
            let view = repository.merged();
            differs(
                &view,
                &want,
                &format!(
                    "step {step}: the view of every own change ({} on their way)",
                    pending.len()
                ),
            );
        }
        if roll(4) == 0 {
            light_reads += 1;
            let want = expected(&agreed, &light(&pending));
            let view = repository.merged_light();
            differs(&view, &want, &format!("step {step}: the light view"));
        }
    }
    println!(
        "rv: {STEPS} steps, {whole_reads} reads of the view, {light_reads} of the light view, {forgets} forgets ({twins} of a change with a twin still on its way), {versions} versions"
    );
    assert!(
        whole_reads > 100 && light_reads > 100,
        "the views are read often"
    );
    assert!(
        forgets > 50 && twins > 10,
        "changes are forgotten, twins among them"
    );
    assert!(versions > 30, "the agreed state moves on under the views");
}
