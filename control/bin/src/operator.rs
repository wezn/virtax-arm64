use std::path::Path;

use anyhow::{Context, bail};
use virtax_cluster::apply::Outcome;
use virtax_cluster::proof::NodeProof;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    ApiKey, Change, CreateKey, KeysRequest, ProposeRequest, Reported, RevokeKey, VolumeLook,
    VolumesRequest, change, reported, volumes_request,
};
use virtax_cluster::{Configuration, ports};
use virtax_machine::proto::Described;

use crate::api::{Kind, new_id, now, random_hex};
use crate::gate::{self, OPERATOR};

type Nodes = NodesClient<
    tonic::service::interceptor::InterceptedService<
        tonic::transport::Channel,
        virtax_cluster::proof::Carry,
    >,
>;

fn nodes(config: &Path) -> anyhow::Result<Nodes> {
    let Configuration { common, own } = Configuration::load(config)?;
    let proof = NodeProof::new(Some(&common.node_key))?;
    let channel = virtax_program::node_channel(own.at.as_str(), ports::NODES)?;
    Ok(NodesClient::with_interceptor(channel, proof.carry()))
}

async fn propose(config: &Path, change: change::Change) -> anyhow::Result<Outcome> {
    let Configuration { common, own } = Configuration::load(config)?;
    let proof = NodeProof::new(Some(&common.node_key))?;
    let mut ats = vec![own.at.to_string()];
    ats.extend(
        common
            .controls
            .iter()
            .map(|control| control.at.to_string())
            .filter(|at| *at != own.at.to_string()),
    );
    let mut last = None;
    for at in ats {
        // A node that is not reached is never asked, and the next is: its
        // connection is not made within the bound (the call never left).
        let channel = virtax_program::node_channel(&at, ports::NODES)?;
        let answer = NodesClient::with_interceptor(channel, proof.carry())
            .propose(ProposeRequest {
                from: own.name.to_string(),
                change: Some(Change {
                    change: Some(change.clone()),
                }),
                trace: None,
            })
            .await;
        match answer {
            Ok(answer) => {
                return serde_json::from_slice(&answer.into_inner().outcome)
                    .context("the control node's answer cannot be read");
            }
            Err(status) if virtax_cluster::never_proposed(&status) => last = Some(status),
            Err(status) => {
                return Err(status)
                    .context("the control node may or may not have taken the change; look before trying again");
            }
        }
    }
    match last {
        Some(status) => Err(status).context("no control node took the change"),
        None => bail!("the configuration names no control node"),
    }
}

pub async fn keys(config: &Path) -> anyhow::Result<()> {
    let mut nodes = nodes(config)?;
    let keys = nodes
        .keys(KeysRequest {
            of: OPERATOR.to_owned(),
        })
        .await
        .context("the control node did not list the keys")?
        .into_inner()
        .keys;
    println!("ID\tNAME\tMADE\tUSED");
    let time = |at: Option<&prost_types::Timestamp>| {
        at.map_or_else(
            || String::from("-"),
            |at| {
                prost_types::Timestamp {
                    seconds: at.seconds,
                    nanos: 0,
                }
                .to_string()
            },
        )
    };
    for key in keys {
        println!(
            "{}\t{}\t{}\t{}",
            key.id,
            if key.name.is_empty() { "-" } else { &key.name },
            time(key.made.as_ref()),
            time(key.used.as_ref())
        );
    }
    Ok(())
}

pub async fn empty(config: &Path, layer: String) -> anyhow::Result<()> {
    let volumes = nodes(config)?
        .volumes(VolumesRequest {
            of: Some(volumes_request::Of::Layer(layer.clone())),
        })
        .await
        .context("the control node did not say which disks have the layer")?
        .into_inner()
        .volumes;
    emptiable(&layer, &volumes)?;
    let outcome = propose(
        config,
        change::Change::Reported(Reported {
            reported: Some(reported::Reported::Empty(layer.clone())),
            ..Default::default()
        }),
    )
    .await?;
    match outcome {
        Outcome::Done(_) => {
            eprintln!("the layer {layer} is recorded empty and whole");
            Ok(())
        }
        Outcome::Refused(refusal) => bail!("the cluster refused: {}", refusal.reason),
    }
}

pub async fn layers(config: &Path, disk: Option<String>, not_whole: bool) -> anyhow::Result<()> {
    let volumes = nodes(config)?
        .volumes(VolumesRequest {
            of: disk.clone().map(volumes_request::Of::Disk),
        })
        .await
        .context("the control node did not say what the disks' layers are")?
        .into_inner()
        .volumes;
    if let Some(disk) = &disk
        && volumes.is_empty()
    {
        bail!("no disk {disk}");
    }
    if not_whole {
        print!("{}", not_whole_shown(&volumes));
        return Ok(());
    }
    let shown: Vec<String> = volumes.iter().map(shown).collect();
    print!("{}", shown.join("\n"));
    Ok(())
}

/// The frozen layers of `volumes` that are not whole and have nothing in
/// the pool, one line each with its disk and who has or holds the disk.
fn not_whole_shown(volumes: &[VolumeLook]) -> String {
    let worker = |of: &Option<String>| of.clone().unwrap_or_else(|| String::from("-"));
    let mut lines = String::from("DISK\tLAYER\tOPEN\tHELD\n");
    for volume in volumes {
        for layer in volume
            .chain
            .iter()
            .filter(|layer| !layer.live && !layer.whole && layer.segments == 0)
        {
            lines.push_str(&format!(
                "{}\t{}\t{}\t{}\n",
                volume.name,
                layer.layer,
                worker(&volume.open),
                worker(&volume.held)
            ));
        }
    }
    lines
}

/// A disk's layers as an operator reads them: who has the disk, then one
/// line a layer from the bottom up.
fn shown(volume: &VolumeLook) -> String {
    let worker = |of: &Option<String>| of.clone().unwrap_or_else(|| String::from("-"));
    let mut lines = format!(
        "DISK\t{}\nOPEN\t{}\nHELD\t{}\nLAYER\tIS\tWHOLE\tSEGMENTS\n",
        volume.name,
        worker(&volume.open),
        worker(&volume.held)
    );
    for layer in &volume.chain {
        lines.push_str(&format!(
            "{}\t{}\t{}\t{}\n",
            layer.layer,
            if layer.live { "live" } else { "frozen" },
            if layer.live {
                "-"
            } else if layer.whole {
                "yes"
            } else {
                "no"
            },
            layer.segments
        ));
    }
    lines
}

/// Whether `layer` may be recorded empty and whole, as the disks whose chain
/// has it stand: frozen in each, with nothing of it in the pool, and in no
/// disk a worker has open or still holds, since such a worker may have
/// writes for it that are not in the pool yet.
fn emptiable(layer: &str, volumes: &[VolumeLook]) -> anyhow::Result<()> {
    if volumes.is_empty() {
        bail!("no disk has the layer {layer} in its chain: nothing is recorded");
    }
    for volume in volumes {
        let disk = &volume.name;
        if let Some(worker) = &volume.open {
            bail!(
                "the layer {layer} is in disk {disk}, which worker {worker} has open and may still write: nothing is recorded"
            );
        }
        if let Some(worker) = &volume.held {
            bail!(
                "the layer {layer} is in disk {disk}, which worker {worker} still holds and may have writes for that are not in the pool yet: nothing is recorded; ask again once that worker has let the disk go"
            );
        }
        for known in volume.chain.iter().filter(|known| known.layer == layer) {
            if known.live {
                bail!(
                    "the layer {layer} is disk {disk}'s live layer, not a frozen one: nothing is recorded"
                );
            }
            if known.segments > 0 {
                bail!(
                    "the layer {layer} has {} segments in the pool: it was written, and is not empty: nothing is recorded",
                    known.segments
                );
            }
        }
    }
    Ok(())
}

pub async fn compact(config: &Path) -> anyhow::Result<()> {
    let mut nodes = nodes(config)?;
    let answer = nodes
        .compact(virtax_cluster::proto::CompactRequest {})
        .await
        .context("the control node did not compact its log")?
        .into_inner();
    println!(
        "the state is kept as a snapshot at {} and the log is purged up to {}",
        answer.snapshot, answer.purged
    );
    Ok(())
}

pub async fn revoke(config: &Path, key: String) -> anyhow::Result<()> {
    let outcome = propose(
        config,
        change::Change::RevokeKey(RevokeKey {
            key: key.clone(),
            of: OPERATOR.to_owned(),
        }),
    )
    .await?;
    match outcome {
        Outcome::Done(_) => {
            eprintln!("revoked the API key {key} of {OPERATOR}");
            Ok(())
        }
        Outcome::Refused(refusal) => bail!("the cluster refused: {}", refusal.reason),
    }
}

pub async fn key(config: &Path, name: Option<String>) -> anyhow::Result<()> {
    let secret = format!(
        "vxk_{}",
        random_hex(32).map_err(|status| anyhow::anyhow!("{}", status.message()))?
    );
    let outcome = propose(
        config,
        change::Change::CreateKey(CreateKey {
            id: new_id(Kind::Key).map_err(|status| anyhow::anyhow!("{}", status.message()))?,
            of: OPERATOR.to_owned(),
            made: Some(now()),
            expires: None,
            described: name.map(|name| Described {
                name: Some(name),
                labels: None,
                tags: None,
            }),
            hash: gate::hash(&secret),
        }),
    )
    .await?;
    match outcome {
        Outcome::Done(answer) => {
            let key: ApiKey = answer.decode()?;
            eprintln!("made the API key {} of {OPERATOR}", key.id);
            println!("{secret}");
            Ok(())
        }
        Outcome::Refused(refusal) => bail!("the cluster refused the key: {}", refusal.reason),
    }
}

#[cfg(test)]
mod emptiable_tests {
    use virtax_cluster::proto::LayerLook;

    use super::*;

    fn volume(open: Option<&str>, held: Option<&str>, live: bool, segments: u32) -> VolumeLook {
        VolumeLook {
            name: String::from("dsk_1"),
            open: open.map(String::from),
            held: held.map(String::from),
            chain: vec![LayerLook {
                layer: String::from("lyr_1"),
                live,
                whole: false,
                segments,
            }],
        }
    }

    fn refusal(volumes: &[VolumeLook]) -> String {
        emptiable("lyr_1", volumes)
            .expect_err("refused")
            .to_string()
    }

    #[test]
    fn a_disks_layers_are_shown_with_who_has_it_and_each_layer_frozen_or_live_whole_or_not() {
        let mut looked = volume(None, Some("worker-0"), false, 0);
        looked.chain.push(LayerLook {
            layer: String::from("lyr_2"),
            live: true,
            whole: false,
            segments: 3,
        });
        assert_eq!(
            shown(&looked),
            "DISK\tdsk_1\nOPEN\t-\nHELD\tworker-0\nLAYER\tIS\tWHOLE\tSEGMENTS\nlyr_1\tfrozen\tno\t0\nlyr_2\tlive\t-\t3\n"
        );
    }

    #[test]
    fn the_layers_left_behind_are_listed_across_disks_and_no_others() {
        let mut stuck = volume(None, None, false, 0);
        stuck.chain.push(LayerLook {
            layer: String::from("lyr_written"),
            live: false,
            whole: false,
            segments: 4,
        });
        stuck.chain.push(LayerLook {
            layer: String::from("lyr_whole"),
            live: false,
            whole: true,
            segments: 0,
        });
        stuck.chain.push(LayerLook {
            layer: String::from("lyr_live"),
            live: true,
            whole: false,
            segments: 0,
        });
        let mut other = volume(None, Some("worker-1"), false, 0);
        other.name = String::from("dsk_2");
        assert_eq!(
            not_whole_shown(&[stuck, other]),
            "DISK\tLAYER\tOPEN\tHELD\ndsk_1\tlyr_1\t-\t-\ndsk_2\tlyr_1\t-\tworker-1\n"
        );
    }

    #[test]
    fn a_layer_is_recorded_empty_only_where_no_worker_has_or_holds_its_disk_and_nothing_of_it_is_in_the_pool()
     {
        emptiable("lyr_1", &[volume(None, None, false, 0)]).expect("a frozen layer nobody holds");
        assert!(refusal(&[]).contains("no disk has the layer"));
        assert!(
            refusal(&[volume(Some("worker-0"), Some("worker-0"), false, 0)]).contains("has open")
        );
        let held = refusal(&[volume(None, Some("worker-0"), false, 0)]);
        assert!(
            held.contains("still holds") && held.contains("worker-0"),
            "{held}"
        );
        assert!(refusal(&[volume(None, None, true, 0)]).contains("live layer"));
        assert!(refusal(&[volume(None, None, false, 2)]).contains("2 segments"));
    }
}

#[cfg(test)]
mod gone {
    use std::time::{Duration, Instant};

    use virtax_cluster::proto::nodes_server::{Nodes, NodesServer};
    use virtax_cluster::proto::{ProposeAnswer, ProposeRequest, RaiseRules, change};
    use virtax_program::testing::Relay;

    /// A control node that takes a proposal and never answers it.
    struct Holding;

    #[tonic::async_trait]
    impl Nodes for Holding {
        async fn propose(
            &self,
            _: tonic::Request<ProposeRequest>,
        ) -> Result<tonic::Response<ProposeAnswer>, tonic::Status> {
            std::future::pending().await
        }
    }

    /// An operator's command to a control node that goes silent while it has
    /// the command, as one whose host lost power does, ends within seconds,
    /// saying the change may or may not have been taken.
    #[tokio::test]
    async fn a_command_to_a_control_node_gone_silent_ends_within_seconds() {
        let listener = tokio::net::TcpListener::bind((virtax_program::testing::loopback(), 0))
            .await
            .expect("a port");
        let serving = listener.local_addr().expect("its address");
        tokio::spawn(async move {
            virtax_program::server()
                .add_service(NodesServer::new(Holding))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
        });
        let own = virtax_program::testing::loopback();
        let relay = Relay::listening((own, virtax_cluster::ports::NODES).into(), serving).await;
        let directory = tempfile::tempdir().expect("a directory");
        let config = directory.path().join("control.toml");
        std::fs::write(
            &config,
            format!(
                "[common]\ncontrols = [{{ name = \"ctl-0\", at = \"{own}\" }}]\nkek = \"kek\"\nnode_key = \"node\"\n\n[own]\nname = \"ctl-0\"\nat = \"{own}\"\n"
            ),
        )
        .expect("the configuration is written");
        let proposing = tokio::spawn(async move {
            super::propose(
                &config,
                change::Change::RaiseRules(RaiseRules {
                    controls: Vec::new(),
                    to: 99,
                    judged: Vec::new(),
                }),
            )
            .await
        });
        let since = Instant::now();
        while relay.connections() == 0 {
            assert!(
                since.elapsed() < Duration::from_secs(5),
                "the command reaches the node"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        relay.silence();
        let silenced = Instant::now();
        let ended = tokio::time::timeout(Duration::from_secs(20), proposing)
            .await
            .expect("the command ends within seconds of the node going silent")
            .expect("the command ran");
        let error = ended.expect_err("the command fails");
        assert!(
            format!("{error:#}").contains("may or may not have taken the change"),
            "{error:#}"
        );
        assert!(
            silenced.elapsed() < Duration::from_secs(12),
            "it ended after {:?}",
            silenced.elapsed()
        );
    }
}
