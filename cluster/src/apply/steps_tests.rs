use super::*;

fn apply(state: &mut State, change: proto::Change) -> Outcome {
    apply_to(state, change)
}

const MIB: u64 = 1 << 20;

fn not_a_step(now: u64, asked: u64, most: u64) -> model::NotAStep {
    a_step(now, asked, most)
        .unwrap_err()
        .decode::<model::NotAStep>()
        .unwrap()
}

#[test]
fn the_most_is_kept_as_whole_steps_of_128_mib_from_what_the_machine_starts_with() {
    assert_eq!(stepped(1024 * MIB, 1088 * MIB), 1024 * MIB);
    assert_eq!(stepped(1024 * MIB, 1152 * MIB), 1152 * MIB);
    assert_eq!(stepped(1024 * MIB, 2047 * MIB), 1920 * MIB);
    assert_eq!(stepped(1000 * MIB, 2000 * MIB), 1896 * MIB);
    assert_eq!(stepped(1024 * MIB, 1024 * MIB), 1024 * MIB);
}

#[test]
fn a_resize_between_steps_is_refused_with_the_nearest_steps() {
    let most = 1536 * MIB;
    assert!(a_step(1024 * MIB, 1152 * MIB, most).is_ok());
    assert!(a_step(1152 * MIB, 1024 * MIB, most).is_ok());
    assert!(a_step(1024 * MIB, 1024 * MIB, most).is_ok());
    let between = not_a_step(1024 * MIB, 1088 * MIB, most);
    assert_eq!(between.below, 1024 * MIB);
    assert_eq!(between.above, Some(1152 * MIB));
    let at_the_top = not_a_step(1024 * MIB, 1500 * MIB, most);
    assert_eq!(at_the_top.below, 1408 * MIB);
    assert_eq!(at_the_top.above, Some(1536 * MIB));
    let over = not_a_step(1024 * MIB, 1450 * MIB, 1408 * MIB);
    assert_eq!(over.below, 1408 * MIB);
    assert_eq!(
        over.above, None,
        "none above when that would be more than its most"
    );
    let shrinking = not_a_step(1152 * MIB, 1100 * MIB, most);
    assert_eq!(shrinking.below, 1024 * MIB);
    assert_eq!(shrinking.above, Some(1152 * MIB));
}

#[derive(Clone, PartialEq, prost::Message)]
struct MostAsOlderBuildsWroteIt {
    #[prost(uint32, tag = "1")]
    cpus: u32,
    #[prost(uint64, tag = "2")]
    memory: u64,
}

fn most_from_an_older_build(cpus: u32, memory: u64) -> model::MostGiven {
    use prost::Message;
    model::MostGiven::decode(
        MostAsOlderBuildsWroteIt { cpus, memory }
            .encode_to_vec()
            .as_slice(),
    )
    .unwrap()
}

fn shaped_from(most: model::MostGiven) -> Option<model::Most> {
    let mut state = State::default();
    let joined = apply(
        &mut state,
        proto::Change {
            change: Some(Change::Join(proto::JoinNode {
                name: String::from("w1"),
                at: String::from("10.0.0.1"),
                kind: proto::NodeKind::Worker as i32,
                applies: None,
                has: Some(virtax_machine::proto::Has {
                    architecture: virtax_machine::proto::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            })),
        },
    );
    assert!(matches!(joined, Outcome::Done(_)), "{joined:?}");
    for change in [
        Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("d1-live"),
            base: String::from("d1-base"),
        }),
        Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d1"),
                size: 0,
                says: None,
            })),
            ..Default::default()
        }),
        Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from("d1"),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1024 * MIB,
                        most: Some(most),
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        }),
    ] {
        let outcome = apply(
            &mut state,
            proto::Change {
                change: Some(change),
            },
        );
        assert!(matches!(outcome, Outcome::Done(_)), "{outcome:?}");
    }
    held::machine(&state, 0)
        .shape
        .as_ref()
        .and_then(|shape| shape.most)
}

#[test]
fn a_most_an_older_build_wrote_with_one_half_zero_applies_to_the_state_it_gave_then() {
    assert_eq!(
        shaped_from(most_from_an_older_build(4, 0)),
        Some(model::Most { cpus: 4, memory: 0 }),
        "memory 0 on the wire is a limit of 0, as older builds stored it"
    );
    assert_eq!(
        shaped_from(most_from_an_older_build(0, 4096 * MIB)),
        Some(model::Most {
            cpus: 0,
            memory: 4096 * MIB
        }),
        "cpus 0 on the wire is a limit of 0, as older builds stored it"
    );
    assert_eq!(
        shaped_from(most_from_an_older_build(4, 4096 * MIB)),
        Some(model::Most {
            cpus: 4,
            memory: 4096 * MIB
        })
    );
}
