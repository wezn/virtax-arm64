use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};

use super::*;

const CALLER: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7));

/// An upgraded connection under way: the caller's end, the machine's, the
/// node's count it holds its one place in, and the carrying.
struct Upgraded {
    caller: DuplexStream,
    machine: DuplexStream,
    bounds: crate::proxy::bounds::Bounds,
    carrying: tokio::task::JoinHandle<()>,
}

fn upgraded() -> Upgraded {
    let bounds = crate::proxy::bounds::Bounds::new(1, 1);
    let admitted = bounds.admit(CALLER).unwrap();
    let (outside, caller) = tokio::io::duplex(1024);
    let (inside, machine) = tokio::io::duplex(1024);
    let carrying = tokio::spawn(carried(outside, inside, None, admitted));
    Upgraded {
        caller,
        machine,
        bounds,
        carrying,
    }
}

/// The machine sends for good.
fn sending(mut machine: DuplexStream) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let chunk = vec![7u8; 4096];
        while machine.write_all(&chunk).await.is_ok() {}
    })
}

#[tokio::test(start_paused = true)]
async fn an_upgraded_connection_whose_caller_takes_nothing_for_a_minute_is_closed_and_its_place_given_back()
 {
    let Upgraded {
        caller: _caller,
        machine,
        bounds,
        carrying,
    } = upgraded();
    let _sending = sending(machine);
    let started = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert!(!carrying.is_finished(), "closed before the minute");
    assert!(
        bounds.admit(CALLER).is_none(),
        "its place is held meanwhile"
    );
    tokio::time::timeout(Duration::from_secs(10), carrying)
        .await
        .expect("closed once the minute is gone by")
        .unwrap();
    assert!(
        started.elapsed() <= Duration::from_secs(61),
        "closed after {:?}",
        started.elapsed()
    );
    assert!(bounds.admit(CALLER).is_some(), "its place is given back");
}

#[tokio::test(start_paused = true)]
async fn a_quiet_upgraded_connection_is_kept_for_an_hour() {
    let Upgraded {
        caller: _caller,
        machine: _machine,
        bounds,
        carrying,
    } = upgraded();
    tokio::time::sleep(Duration::from_secs(3600)).await;
    assert!(!carrying.is_finished(), "a quiet one is closed");
    assert!(bounds.admit(CALLER).is_none(), "its place is held");
}

#[tokio::test(start_paused = true)]
async fn an_upgraded_connection_whose_caller_takes_a_little_each_50_s_is_kept() {
    let Upgraded {
        mut caller,
        machine,
        bounds: _bounds,
        carrying,
    } = upgraded();
    let _sending = sending(machine);
    let mut taken = vec![0u8; 1024];
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_secs(50)).await;
        caller.read_exact(&mut taken).await.unwrap();
        tokio::task::yield_now().await;
    }
    assert!(
        !carrying.is_finished(),
        "a caller that takes 1 KiB each 50 s is let go"
    );
}
