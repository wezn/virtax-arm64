#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use fake::{Fake, lock, placed};
use virtax_cluster_proto as cluster;
use virtax_machine::proto as model;

/// A list of every machine is one answer: a cluster of a few thousand machines answers more than tonic's default
/// 4 MiB, and the list is read whole all the same.
#[tokio::test]
async fn a_list_past_four_mebibytes_is_read_whole() {
    const MACHINES: usize = 3_000;
    let (fake, client) = Fake::start().await;
    {
        let mut machines = lock(&fake.state.machines);
        for at in 0..MACHINES {
            let id = format!("mch_{at:020}");
            let mut machine: cluster::Placed = placed(&id, model::Phase::Running);
            machine.labels.insert("note".to_owned(), "x".repeat(2048));
            machines.insert(id, machine);
        }
    }
    let listed = client.machines().list().await.expect("the whole list");
    assert_eq!(listed.len(), MACHINES);
}

/// An answer past what a client reads is exhausted, as in every client (rules/grpc `tooLong`): tonic gives it as
/// OutOfRange, in its own words, which this stands for, a list past a gibibyte being too large to make here.
#[tokio::test]
async fn an_answer_past_what_a_client_reads_is_exhausted() {
    let (fake, client) = Fake::start().await;
    fake.fail(
        "Machine.List",
        tonic::Status::out_of_range(
            "Error, decoded message length too large: found 1073741825 bytes, the limit is: 1073741824 bytes",
        ),
    );
    let refused = client.machines().list().await.expect_err("past the limit");
    assert!(
        matches!(refused, virtax::Error::Exhausted(_)),
        "{refused:?}"
    );
}

/// A request past what control reads is exhausted too: control's tonic refuses it with OutOfRange, as the fake's
/// does here for a name of 5 MiB (a server reads 4 MiB of a request).
#[tokio::test]
async fn a_request_past_what_control_reads_is_exhausted() {
    let (_fake, client) = Fake::start().await;
    let refused = client
        .machines()
        .list()
        .name("x".repeat(5 << 20))
        .await
        .expect_err("a request past what the server reads");
    assert!(
        matches!(refused, virtax::Error::Exhausted(_)),
        "{refused:?}"
    );
}
