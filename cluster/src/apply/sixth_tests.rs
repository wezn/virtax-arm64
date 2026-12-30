use super::*;

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn at(rules: u32) -> State {
    State::default().with_rules(rules)
}

fn sized(node: &str, cpus: u32, memory_total: u64) -> proto::Change {
    change(Change::Built(proto::Built {
        node: String::from(node),
        build: String::from("b"),
        applies: None,
        size: Some(proto::Sized { cpus, memory_total }),
        of_itself: false,
    }))
}

fn ingress(state: &mut State, name: &str) {
    let Ok(_) = state.put::<Members>(proto::Member {
        node: Some(proto::Learner {
            kind: Some(proto::learner::Kind::Ingress(proto::Ingress {
                name: String::from(name),
                at: String::from("10.0.0.9"),
            })),
        }),
        ..Default::default()
    });
}

#[test]
fn the_first_id_agreed_is_the_cluster_s_for_good() {
    let mut state = at(6);
    assert_eq!(state.id(), None);
    let first: Vec<u8> = (0..16).collect();
    let Outcome::Done(_) = apply_to(
        &mut state,
        change(Change::Identify(proto::Identify { id: first.clone() })),
    ) else {
        panic!("taken");
    };
    let Outcome::Done(_) = apply_to(
        &mut state,
        change(Change::Identify(proto::Identify { id: vec![9; 16] })),
    ) else {
        panic!("taken, changing nothing");
    };
    assert_eq!(state.id().map(|id| id.to_vec()), Some(first));
}

#[test]
fn an_id_that_is_not_16_bytes_is_refused() {
    let mut state = at(6);
    let Outcome::Refused(_) = apply_to(
        &mut state,
        change(Change::Identify(proto::Identify { id: vec![1; 15] })),
    ) else {
        panic!("refused");
    };
    assert_eq!(state.id(), None);
}

#[test]
fn a_license_is_kept_as_its_text_and_removed_with_none() {
    let mut state = at(6);
    let text = "virtax-lic1_whatever-it-says";
    let Outcome::Done(_) = apply_to(
        &mut state,
        change(Change::SetLicense(proto::SetLicense {
            text: Some(String::from(text)),
        })),
    ) else {
        panic!("taken");
    };
    assert_eq!(state.license(), Some(text));
    let Outcome::Done(_) = apply_to(
        &mut state,
        change(Change::SetLicense(proto::SetLicense { text: None })),
    ) else {
        panic!("taken");
    };
    assert_eq!(state.license(), None);
}

#[test]
fn below_the_sixth_rules_neither_is_known() {
    let mut state = at(5);
    let Outcome::Refused(_) = apply_to(
        &mut state,
        change(Change::Identify(proto::Identify { id: vec![1; 16] })),
    ) else {
        panic!("refused");
    };
    let Outcome::Refused(_) = apply_to(
        &mut state,
        change(Change::SetLicense(proto::SetLicense {
            text: Some(String::from("t")),
        })),
    ) else {
        panic!("refused");
    };
    assert_eq!((state.id(), state.license()), (None, None));
}

#[test]
fn a_control_node_and_an_ingress_node_keep_the_size_they_say_from_the_sixth_rules() {
    for rules in [5, 6] {
        let mut state = at(rules);
        ingress(&mut state, "in-1");
        let Outcome::Done(_) = apply_to(&mut state, sized("ctl-0", 16, 64 << 30)) else {
            panic!("taken");
        };
        let Outcome::Done(_) = apply_to(&mut state, sized("in-1", 4, 8 << 30)) else {
            panic!("taken");
        };
        let control = state
            .table::<ControlBuilds>()
            .get(&String::from("ctl-0"))
            .map(|row| (row.cpus, row.memory_total));
        let ingress = crate::state::members::member_at(&state, 0);
        let said = (rules == 6).then_some(());
        assert_eq!(
            control,
            Some((said.map(|()| 16), said.map(|()| 64 << 30))),
            "rules {rules}"
        );
        assert_eq!(
            (ingress.cpus, ingress.memory_total),
            (said.map(|()| 4), said.map(|()| 8 << 30)),
            "rules {rules}"
        );
    }
}

#[test]
fn a_build_told_again_without_a_size_keeps_the_size_said() {
    let mut state = at(6);
    let Outcome::Done(_) = apply_to(&mut state, sized("ctl-0", 16, 64 << 30)) else {
        panic!("taken");
    };
    let Outcome::Done(_) = apply_to(
        &mut state,
        change(Change::Built(proto::Built {
            node: String::from("ctl-0"),
            build: String::from("c"),
            applies: None,
            size: None,
            of_itself: false,
        })),
    ) else {
        panic!("taken");
    };
    let row = state
        .table::<ControlBuilds>()
        .get(&String::from("ctl-0"))
        .cloned();
    assert_eq!(
        row.map(|row| (row.build, row.cpus)),
        Some((String::from("c"), Some(16)))
    );
}
