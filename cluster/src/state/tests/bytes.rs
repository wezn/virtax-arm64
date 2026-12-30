use prost::Message;

use super::{Accounts, State, account, around, issuers, prost_whole_of, prost_whole_with, written};
use crate::proto;
use crate::state::{
    AskOn, CallOff, CarriedPoint, ControlApplied, ControlBuild, PointOn, Pool, PoolSize,
};
use virtax_machine::proto as model;

/// `whole` with `places` as its pool's places, as prost writes the agreed
/// state with every field, through the protocol's own descriptors.
fn with_places(whole: Vec<u8>, places: &[proto::Segment]) -> Vec<u8> {
    use prost_reflect::{DescriptorPool, DynamicMessage, Value};
    let here = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let files = protox::compile(
        ["virtax/cluster/cluster.proto"],
        [here.join("proto"), here.join("../machine/proto")],
    )
    .expect("the protocol compiles");
    let pool = DescriptorPool::from_file_descriptor_set(files).expect("its descriptors");
    let state = pool
        .get_message_by_name("virtax.cluster.State")
        .expect("the state");
    let segment = pool
        .get_message_by_name("virtax.cluster.Segment")
        .expect("a place");
    let mut message = DynamicMessage::decode(state.clone(), whole.as_slice()).expect("read");
    let field = state
        .get_field_by_name("segments")
        .expect("the places' field");
    message.set_field(
        &field,
        Value::List(
            places
                .iter()
                .map(|row| {
                    Value::Message(
                        DynamicMessage::decode(segment.clone(), row.encode_to_vec().as_slice())
                            .expect("read"),
                    )
                })
                .collect(),
        ),
    );
    message.encode_to_vec()
}

fn read(rest: proto::State, accounts: Vec<proto::AcmeAccount>) -> State {
    State::decode(&written(rest, accounts)).expect("read")
}

#[test]
fn two_states_are_the_same_only_with_the_same_rest_and_the_same_rows_in_the_same_order() {
    let (a, b) = (account("a", "x", 1), account("b", "x", 2));
    let both = read(around(), vec![a.clone(), b.clone()]);
    let turned = read(around(), vec![b.clone(), a.clone()]);
    let fewer = read(around(), vec![a.clone()]);
    let other = read(around(), vec![a.clone(), account("b", "x", 3)]);
    let rest = read(proto::State::default(), vec![a.clone(), b.clone()]);
    assert!(
        both == turned,
        "the same rows, by key whatever order they came in"
    );
    for (name, differs) in [
        ("a row fewer", &fewer),
        ("another row of one key", &other),
        ("another rest", &rest),
    ] {
        assert!(both != *differs, "{name}");
        assert!(*differs != both, "{name}, the other way");
    }
    let mut renumbered = read(around(), vec![account("gone", "x", 9), a, b]);
    renumbered.delete::<Accounts>(&"gone".into());
    assert!(
        renumbered == both,
        "the same rows in the same order, whatever numbers their places have"
    );
    assert!(both != both.rest(), "a state with rows is not its rest");
    let alone = State::from(around());
    assert!(alone == around(), "a state without rows is its rest");
}

/// Rows that write as nothing (an account all defaults), alone and among
/// others; many rows; a row of hundreds of kilobytes; a state of nothing but
/// accounts; an empty one.
#[test]
fn every_shape_of_rows_is_written_as_prost_writes_it() {
    let shapes: Vec<Vec<proto::AcmeAccount>> = vec![
        vec![],
        vec![proto::AcmeAccount::default()],
        vec![
            account("a", "x", 1),
            proto::AcmeAccount::default(),
            account("b", "x", 2),
        ],
        (0..300)
            .map(|n| account(&format!("i{n}"), "x", n as u8))
            .collect(),
        vec![proto::AcmeAccount {
            issuer: "big".into(),
            directory: "d".repeat(70_000),
            credentials: vec![7; 200_000],
        }],
    ];
    for (shape, mut accounts) in shapes.into_iter().enumerate() {
        accounts.sort_by(|one, other| one.issuer.cmp(&other.issuer));
        for (named, rest) in [("no rest", proto::State::default()), ("around", around())] {
            let machines = vec![proto::Placed::default().encode_to_vec()];
            let reference = prost_whole_with(&rest, &accounts, &[("machines", machines)]);
            let state = State::decode(&reference).expect("read");
            assert_eq!(state.encode(), reference, "shape {shape}, {named}");
            assert_eq!(
                state.encoded_len(),
                reference.len(),
                "shape {shape}, {named}"
            );
            assert_eq!(state.rest(), rest, "shape {shape}, {named}: the rest");
            assert_eq!(
                issuers(state.table::<Accounts>()),
                accounts
                    .iter()
                    .map(|row| row.issuer.clone())
                    .collect::<Vec<_>>(),
                "shape {shape}, {named}: the rows, in order"
            );
        }
    }
}

/// Every field of the agreed state filled, so that the accounts stand among
/// every lower and every higher number, the maps, and the fields declared
/// out of number order. No map value is empty: the reference writes an
/// empty message value where prost leaves it out, both of which read the
/// same.
#[test]
fn with_every_field_filled_each_is_written_once_in_number_order() {
    let rest = proto::State {
        image_names: 3,
        rules: 5,
        id: vec![7; 16],
        license: String::from("virtax-lic1_text"),
    };
    let entries = [
        (
            "control_builds",
            ControlBuild::new("c".into(), "b".into()).encode_to_vec(),
        ),
        (
            "carried",
            CarriedPoint::new("k".into(), "v".into()).encode_to_vec(),
        ),
        (
            "point_on",
            PointOn::new("p".into(), "w".into()).encode_to_vec(),
        ),
        (
            "pools",
            Pool::new(
                "pool".into(),
                proto::WorkerPool {
                    segment: 1,
                    ..Default::default()
                },
            )
            .encode_to_vec(),
        ),
        (
            "pool_sizes",
            PoolSize::new("pool".into(), 1 << 30).encode_to_vec(),
        ),
        (
            "called_off",
            CallOff::new(
                "m".into(),
                proto::CalledOff {
                    times: 1,
                    ..Default::default()
                },
            )
            .encode_to_vec(),
        ),
        (
            "asked_on",
            AskOn::new("m".into(), "w".into()).encode_to_vec(),
        ),
        (
            "control_applies",
            ControlApplied::new("c".into(), crate::APPLIES).encode_to_vec(),
        ),
    ];
    let accounts = vec![
        account("a", "x", 2),
        account("b", "x", 1),
        account("c", "x", 3),
    ];
    let others = [
        (
            "members",
            vec![super::members::worker("w1").encode_to_vec()],
        ),
        (
            "networks",
            vec![virtax_machine::proto::Network::default().encode_to_vec()],
        ),
        ("ranges", vec![proto::Range::default().encode_to_vec()]),
        ("ports", vec![proto::PublicPort::default().encode_to_vec()]),
        (
            "gateways",
            vec![
                proto::KeptGateway {
                    gateway: Some(proto::Gateway::default()),
                    ..Default::default()
                }
                .encode_to_vec(),
            ],
        ),
        (
            "sessions",
            vec![proto::KeptSession::default().encode_to_vec()],
        ),
        ("people", vec![proto::Person::default().encode_to_vec()]),
        (
            "attempts",
            vec![proto::SignInAttempt::default().encode_to_vec()],
        ),
        (
            "pairings",
            vec![proto::WaitingPairing::default().encode_to_vec()],
        ),
        ("challenges", vec![proto::Http01::default().encode_to_vec()]),
        ("own_names", vec![proto::OwnName::default().encode_to_vec()]),
        ("hosts", vec![proto::Host::default().encode_to_vec()]),
        ("zones", vec![proto::Zone::default().encode_to_vec()]),
        (
            "certificates",
            vec![
                proto::KeptCertificate {
                    certificate: Some(proto::Certificate::default()),
                    ..Default::default()
                }
                .encode_to_vec(),
            ],
        ),
        (
            "stores",
            vec![
                proto::KeptStore {
                    store: Some(virtax_machine::proto::SecretStore::default()),
                    ..Default::default()
                }
                .encode_to_vec(),
            ],
        ),
        (
            "keys",
            vec![
                proto::KeptKey {
                    key: Some(proto::ApiKey::default()),
                    ..Default::default()
                }
                .encode_to_vec(),
            ],
        ),
        (
            "points",
            vec![virtax_machine::proto::Point::default().encode_to_vec()],
        ),
        ("taken", vec![proto::PointTaken::default().encode_to_vec()]),
        ("volumes", vec![proto::Volume::default().encode_to_vec()]),
        (
            "layers",
            vec![proto::StoredLayer::default().encode_to_vec()],
        ),
        ("disks", vec![model::Disk::default().encode_to_vec()]),
        ("machines", vec![proto::Placed::default().encode_to_vec()]),
        ("making", vec![proto::Making::default().encode_to_vec()]),
        ("images", vec![proto::ImageLayer::default().encode_to_vec()]),
        (
            "listeners",
            vec![proto::Listener::default().encode_to_vec()],
        ),
        (
            "reported",
            vec![proto::ReportsUpTo::default().encode_to_vec()],
        ),
        (
            "pins_held",
            vec![proto::PinnedSaid::default().encode_to_vec()],
        ),
        (
            "waiting_said",
            vec![proto::WaitingSaid::default().encode_to_vec()],
        ),
        (
            "regions",
            vec![proto::MachineRegion::default().encode_to_vec()],
        ),
        (
            "credentials",
            vec![
                proto::KeptCredential {
                    credential: Some(virtax_machine::proto::RegistryCredential::default()),
                    ..Default::default()
                }
                .encode_to_vec(),
            ],
        ),
        (
            "members_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("w1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "counted",
            vec![
                proto::Counter {
                    kind: String::from("members"),
                    given: 1,
                }
                .encode_to_vec(),
            ],
        ),
        (
            "points_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "networks_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "ports_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "gateways_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "disks_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "hosts_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "zones_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "certificates_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "stores_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "keys_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "credentials_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("t1"),
                }
                .encode_to_vec(),
            ],
        ),
        (
            "machines_taken",
            vec![
                proto::TakenIn {
                    number: 1,
                    thing: String::from("m1"),
                }
                .encode_to_vec(),
            ],
        ),
    ];
    let held = proto::Segment {
        on: String::from("storage-1"),
        r#use: Some(proto::segment::Use::Held(proto::segment::Held {
            by: String::from("w1"),
            ..Default::default()
        })),
        ..Default::default()
    };
    let reference = with_places(prost_whole_of(&rest, &accounts, &others, &entries), &[held]);
    let state = State::decode(&reference).expect("read");
    let bytes = state.encode();
    assert_eq!(bytes, reference, "exactly prost's bytes");
    assert_eq!(state.encoded_len(), bytes.len());
    let mut numbers = Vec::new();
    let mut left = bytes.as_slice();
    while !left.is_empty() {
        let (number, wire) = prost::encoding::decode_key(&mut left).expect("a key");
        prost::encoding::skip_field(
            wire,
            number,
            &mut left,
            prost::encoding::DecodeContext::default(),
        )
        .expect("a field");
        numbers.push(number);
    }
    assert!(numbers.is_sorted(), "in number order: {numbers:?}");
    numbers.dedup();
    assert_eq!(
        numbers.len(),
        proto::STATE_FIELDS.len(),
        "every field of the state is there: {numbers:?}"
    );
    assert_eq!(
        <proto::State as Message>::decode(bytes.as_slice()).expect("prost reads it"),
        rest,
        "prost's own type reads the rest and skips the accounts, the maps and the places"
    );
}

#[test]
fn a_held_field_written_as_a_number_is_refused_not_read_as_no_rows() {
    let mut whole = State::from(around()).encode();
    prost::encoding::encode_key(24, prost::encoding::WireType::Varint, &mut whole);
    prost::encoding::encode_varint(7, &mut whole);
    assert!(
        matches!(
            State::decode(&whole),
            Err(crate::state::Unreadable::Wire {
                field: "accounts",
                ..
            })
        ),
        "field 24 as a varint"
    );
}
