use virtax_cluster::state::{Disks, State};
use virtax_machine::proto::{Disk, FromOci, ImageSays, Inside, NotASignal, Run, Start, start};

use super::stops_by_a_signal;

fn with_a_disk_whose_image_stops_by(signal: &str) -> State {
    let mut state = State::default();
    let Ok(_) = state.put::<Disks>(Disk {
        id: String::from("dsk_a"),
        ready: true,
        says: Some(ImageSays {
            image: String::from("registry.example/app:1"),
            command: vec![String::from("/app")],
            stop_signal: Some(String::from(signal)),
            ..Default::default()
        }),
        ..Default::default()
    });
    state
}

fn from_the_disk(stop_signal: Option<&str>) -> Start {
    Start {
        from: Some(start::From::Oci(Box::new(FromOci {
            interrupt_controller: None,
            disk: String::from("dsk_a"),
            size: None,
            inside: Some(Inside {
                run: Some(Run {
                    stop_signal: stop_signal.map(String::from),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }))),
    }
}

#[test]
fn a_machine_of_a_disk_whose_image_says_no_signal_is_refused_as_it_comes_in() {
    let state = with_a_disk_whose_image_stops_by("NOTAREAL");
    let refused = stops_by_a_signal(&state, Some(&from_the_disk(None))).expect_err("refused");
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused:?}");
    let told = crate::failure::detail_of::<NotASignal>(&refused).expect("a NotASignal");
    assert_eq!(told.signal, "NOTAREAL");
}

#[test]
fn the_caller_s_own_signal_is_in_force_over_the_image_s() {
    let state = with_a_disk_whose_image_stops_by("NOTAREAL");
    assert!(stops_by_a_signal(&state, Some(&from_the_disk(Some("TERM")))).is_ok());
}

#[test]
fn a_machine_of_a_disk_whose_image_says_a_signal_comes_in() {
    let state = with_a_disk_whose_image_stops_by("RTMIN+3");
    assert!(stops_by_a_signal(&state, Some(&from_the_disk(None))).is_ok());
    assert!(stops_by_a_signal(&state, None).is_ok());
}
