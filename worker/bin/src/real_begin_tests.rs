use prost::Message;
use virtax_cluster::proto as cluster;
use virtax_init_proto::init;
use virtax_machine::proto::{self as model, device};

use super::{Stores, begin};

fn block(name: &str, at: Option<&str>) -> model::Device {
    model::Device {
        kind: Some(device::Kind::Block(model::BlockDevice {
            name: name.to_owned(),
            disk: format!("dsk_{name}"),
            mount_at: at.map(str::to_owned),
        })),
    }
}

/// A machine carried on from a point, as the cluster records it once control
/// has put each block given without a place where the point's block had it,
/// is begun with init told to keep every block that has a place mounted
/// there, and no other.
#[test]
fn a_machine_from_a_point_is_begun_with_its_blocks_at_the_places_the_cluster_records() {
    let placed = cluster::Placed {
        id: "mch_copy".to_owned(),
        from: Some("pnt_1".to_owned()),
        shape: Some(model::Shape {
            kind: model::Kind::Oci as i32,
            devices: vec![
                block("boot", None),
                block("data", Some("/data")),
                block("logs", None),
                block("other", Some("/srv")),
            ],
            ..Default::default()
        }),
        inside: Some(model::Inside {
            run: Some(model::Run {
                command: vec!["sleep".to_owned(), "infinity".to_owned()],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let state = virtax_cluster::state::State::default();
    let secrets = Stores {
        kek: None,
        stores: state.table::<virtax_cluster::state::Stores>(),
    };
    let begun = begin(&placed, &secrets).expect("an oci machine is begun");
    let told = init::BeginRequest::decode(begun.bytes.as_slice()).unwrap();
    assert_eq!(
        told.mounts,
        [
            init::Mount {
                block: "data".to_owned(),
                at: "/data".to_owned(),
            },
            init::Mount {
                block: "other".to_owned(),
                at: "/srv".to_owned(),
            },
        ]
    );
}
