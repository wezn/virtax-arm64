use super::*;

fn waits(cluster: &Recorded, disk: &VolumeName) -> Vec<Option<String>> {
    cluster
        .registered
        .lock()
        .unwrap()
        .iter()
        .filter_map(|change| match change {
            Change::DiskWaiting { disk: of, why } if of == disk => Some(why.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_disk_made_from_an_image_says_it_fetches_it_and_that_the_pool_has_no_room_while_it_waits_for_a_segment()
 {
    let directory = tempfile::tempdir().unwrap();
    let cluster = recorded(directory.path());
    let maker = Arc::new(CountingMaker {
        patient: true,
        ..CountingMaker::default()
    });
    let mut worker = maker_worker(directory.path(), cluster.clone(), maker.clone());
    let disk = VolumeName::from("dsk_waits");
    cluster
        .local
        .change(|state| {
            state.make(
                disk.clone(),
                Wanted::Image(Image {
                    image: "ghcr.io/boxd-sh/hello:1".into(),
                    size: 0,
                    credentials: None,
                    architecture: None,
                }),
                "worker-0".into(),
            )
        })
        .unwrap()
        .unwrap();
    worker.make_disks(&cluster.state());
    until_state(&cluster, |state| {
        matches!(&state.making[&disk].step, Step::Make { .. })
    })
    .await;
    cluster
        .full
        .store(true, std::sync::atomic::Ordering::SeqCst);
    worker.make_disks(&cluster.state());
    until_state(&cluster, |state| {
        state.disks_waiting.get(&disk).map(String::as_str) == Some("the pool has no room for it")
    })
    .await;
    cluster
        .full
        .store(false, std::sync::atomic::Ordering::SeqCst);
    until_state(&cluster, |state| state.volumes.contains_key(&disk)).await;
    assert_eq!(
        waits(&cluster, &disk),
        [
            Some("fetching its image from ghcr.io".to_owned()),
            Some("the pool has no room for it".to_owned()),
            Some("fetching its image from ghcr.io".to_owned()),
            None,
        ],
        "the reason follows the making, and is taken away once the disk is made"
    );
    assert!(!cluster.state().disks_waiting.contains_key(&disk));
}

#[test]
fn an_images_registry_is_read_as_a_container_runtime_reads_it() {
    use crate::maker::registry;
    assert_eq!(registry("alpine"), "docker.io");
    assert_eq!(registry("library/alpine:3.20"), "docker.io");
    assert_eq!(registry("docker.io/library/alpine:3.20"), "docker.io");
    assert_eq!(registry("ghcr.io/boxd-sh/hello:1"), "ghcr.io");
    assert_eq!(registry("localhost/hello"), "localhost");
    assert_eq!(registry("registry:5000/hello"), "registry:5000");
}
