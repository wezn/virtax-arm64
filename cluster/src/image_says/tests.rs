use super::*;
use crate::apply::{Outcome, apply_to};
use crate::proto;
use crate::state::State;

fn says() -> model::ImageSays {
    model::ImageSays {
        image: String::from("registry.example/app:1"),
        command: vec![String::from("/app")],
        args: vec![String::from("--serve")],
        env: [(String::from("PATH"), String::from("/usr/bin:/bin"))].into(),
        workdir: Some(String::from("/srv")),
        user: Some(String::from("1000:1000")),
        stop_signal: Some(String::from("RTMIN+3")),
    }
}

fn with(change: impl FnOnce(&mut model::ImageSays)) -> Option<String> {
    let mut says = says();
    change(&mut says);
    what_cannot_run(&says)
}

#[test]
fn an_image_that_says_what_a_machine_can_run_by_is_taken_whole() {
    assert_eq!(what_cannot_run(&says()), None);
    assert_eq!(what_cannot_run(&model::ImageSays::default()), None);
    assert_eq!(
        with(|says| {
            says.env
                .insert(String::from("MOTD"), String::from("one\ntwo"));
        }),
        None,
        "a line break in an env value is a value"
    );
}

#[test]
fn a_stop_signal_from_an_image_that_is_not_a_signal_cannot_run() {
    let why = with(|says| says.stop_signal = Some(String::from("NOTAREAL")));
    assert!(
        why.as_deref().is_some_and(|why| why.contains("NOTAREAL")),
        "{why:?}"
    );
}

#[test]
fn an_env_key_from_an_image_that_is_empty_or_holds_a_line_break_or_nul_cannot_run() {
    for key in ["", "A\nB", "A\0B", "A=B", "A\rB"] {
        let why = with(|says| {
            says.env.insert(String::from(key), String::from("x"));
        });
        assert!(why.is_some(), "{key:?}");
    }
    let why = with(|says| {
        says.env.insert(String::from("A"), String::from("x\0y"));
    });
    assert!(why.is_some());
}

#[test]
fn a_nul_in_an_image_s_entrypoint_cmd_user_or_directory_cannot_run() {
    assert!(with(|says| says.command.push(String::from("a\0b"))).is_some());
    assert!(with(|says| says.args.push(String::from("a\0b"))).is_some());
    assert!(with(|says| says.user = Some(String::from("root\0"))).is_some());
    assert!(with(|says| says.user = Some(String::from("root\n"))).is_some());
    assert!(with(|says| says.workdir = Some(String::from("/srv\0"))).is_some());
    assert!(with(|says| says.workdir = Some(String::from("/srv\n"))).is_some());
}

fn change(change: proto::change::Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

/// A cluster of one worker and one disk made from an image whose config
/// names `stop_signal`.
fn a_disk_whose_image_stops_by(stop_signal: &str) -> State {
    use proto::change::Change;
    use proto::reported::Reported;
    let mut state = State::default();
    let applied = |state: &mut State, made: proto::Change| match apply_to(state, made) {
        Outcome::Done(_) => {}
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    };
    applied(
        &mut state,
        change(Change::Join(proto::JoinNode {
            name: String::from("w1"),
            at: String::from("10.0.0.1"),
            kind: proto::NodeKind::Worker as i32,
            applies: None,
            has: Some(virtax_machine::proto::Has {
                architecture: virtax_machine::proto::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })),
    );
    applied(
        &mut state,
        change(Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("l1"),
            base: String::from("base"),
        })),
    );
    applied(
        &mut state,
        change(Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d1"),
                size: 0,
                says: Some(model::ImageSays {
                    command: vec![String::from("/app")],
                    stop_signal: Some(String::from(stop_signal)),
                    ..Default::default()
                }),
            })),
            ..Default::default()
        })),
    );
    state
}

fn a_machine_of_the_disk(state: &mut State) -> Outcome {
    apply_to(
        state,
        change(proto::change::Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Oci(Box::new(model::FromOci {
                    interrupt_controller: None,
                    disk: String::from("d1"),
                    size: Some(model::Size {
                        cpus: 1,
                        memory: 1 << 30,
                        most: None,
                    }),
                    inside: None,
                }))),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        })),
    )
}

/// Apply makes the machine as main 535667b5 did, at the fourth rules and
/// at the fifth: a node of this build and one of the build before apply the
/// same change to the same state, byte for byte.
#[test]
fn apply_makes_a_machine_of_a_disk_whose_image_names_no_signal_as_it_did() {
    for raised in [false, true] {
        let mut state = a_disk_whose_image_stops_by("NOTAREAL");
        if raised {
            crate::rules::fifth::raised(&mut state);
        }
        assert_eq!(crate::rules::fifth(&state), raised);
        assert!(
            matches!(a_machine_of_the_disk(&mut state), Outcome::Done(_)),
            "made, at the fifth rules: {raised}"
        );
    }
}

#[test]
fn a_stop_signal_in_force_from_an_image_that_is_not_a_signal_is_told() {
    let says = |signal: &str| model::ImageSays {
        stop_signal: Some(String::from(signal)),
        ..Default::default()
    };
    let run = |signal: Option<&str>| model::Run {
        stop_signal: signal.map(String::from),
        ..Default::default()
    };
    assert_eq!(
        stop_signal_not_a_signal(None, Some(&says("NOTAREAL"))).as_deref(),
        Some("NOTAREAL")
    );
    assert_eq!(
        stop_signal_not_a_signal(Some(&run(None)), Some(&says("NOTAREAL"))).as_deref(),
        Some("NOTAREAL")
    );
    assert_eq!(
        stop_signal_not_a_signal(Some(&run(Some("TERM"))), Some(&says("NOTAREAL"))),
        None,
        "the caller's own signal is in force"
    );
    assert_eq!(stop_signal_not_a_signal(None, Some(&says("RTMIN+3"))), None);
    assert_eq!(stop_signal_not_a_signal(None, None), None);
}
