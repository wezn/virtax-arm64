use std::net::SocketAddr;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};
use virtax_cluster::ports;
use virtax_cluster::proto::nodes_server::{Nodes, NodesServer};
use virtax_cluster::proto::{Dns, HereAnswer, HereRequest, IngressConfig};
use virtax_program::testing::{Running, loopback};

struct Control(mpsc::Sender<HereRequest>);

#[tonic::async_trait]
impl Nodes for Control {
    async fn here(&self, request: Request<HereRequest>) -> Result<Response<HereAnswer>, Status> {
        if request
            .metadata()
            .get("authorization")
            .is_none_or(|proof| proof.to_str().ok() != Some("Bearer node key"))
        {
            return Err(Status::permission_denied("no node key"));
        }
        self.0
            .send(request.into_inner())
            .await
            .map_err(|_| Status::internal("nobody listens"))?;
        Ok(Response::new(HereAnswer {}))
    }
}

#[tokio::test]
async fn tells_the_control_nodes_what_its_configuration_says() {
    let directory = tempfile::tempdir().unwrap();
    let control = loopback();
    let address = loopback();
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(control.into(), ports::NODES))
        .await
        .unwrap();
    let (heard, mut reports) = mpsc::channel(4);
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(NodesServer::new(Control(heard)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );

    let config = directory.path().join("ingress.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{control}" }}]
            kek = "kek"
            node_key = "node key"
            ranges = [{{ name = "web", use = "hosts", blocks = ["198.51.100.0/28"] }}]

            [own]
            name = "ingress-0"
            at = "{address}"
            listen = "{address}"
            addresses = ["198.51.100.0/28"]
            dns = {{ address = "198.51.100.1", name = "ns1.example.test" }}
            keep = "{keep}"
            "#,
            keep = directory.path().join("keep").display()
        ),
    )
    .unwrap();
    let running = Running::start(
        env!("CARGO_BIN_EXE_virtax-ingress"),
        &["--config", config.to_str().unwrap(), "--without-network"],
    );

    let report = tokio::time::timeout(Duration::from_secs(5), reports.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        report,
        HereRequest {
            from: "ingress-0".to_owned(),
            config: Some(IngressConfig {
                addresses: vec!["198.51.100.0/28".to_owned()],
                dns: Some(Dns {
                    address: "198.51.100.1".to_owned(),
                    name: "ns1.example.test".to_owned(),
                }),
            }),
            build: virtax_cluster::BUILD.to_owned(),
            applies: Some(virtax_cluster::APPLIES),
            size: virtax_cluster::host_size(),
            has: Some(virtax_cluster::host_has()),
            ..Default::default()
        }
    );
    assert!(
        report
            .size
            .is_some_and(|size| size.cpus > 0 && size.memory_total > 0)
    );
    assert!(running.stop().await.success());
}

#[tokio::test]
async fn does_not_start_when_it_holds_an_address_in_no_range() {
    let directory = tempfile::tempdir().unwrap();
    let address = loopback();
    let config = directory.path().join("ingress.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = []
            kek = "kek"
            node_key = "node key"
            ranges = [{{ name = "web", use = "hosts", blocks = ["198.51.100.0/28"] }}]

            [own]
            name = "ingress-0"
            at = "{address}"
            listen = "{address}"
            addresses = ["198.51.100.16/28"]
            keep = "{keep}"
            "#,
            keep = directory.path().join("keep").display()
        ),
    )
    .unwrap();
    let mut running = Running::start(
        env!("CARGO_BIN_EXE_virtax-ingress"),
        &["--config", config.to_str().unwrap(), "--without-network"],
    );
    let exited = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = running.exited() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(!exited.success());
}

mod among_control_nodes {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::Path;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use tokio_util::sync::CancellationToken;
    use virtax_cluster::proof::NodeProof;
    use virtax_cluster::{Cluster, Common, Node, NodeName, ports};
    use virtax_ingress::configuration::IngressConfig;

    const PATIENCE: Duration = Duration::from_secs(20);

    /// This test process's own addresses on loopback, one prefix for all of them.
    static PREFIX: std::sync::LazyLock<Ipv4Addr> =
        std::sync::LazyLock::new(virtax_program::testing::loopback);

    fn at(d: u8) -> Ipv4Addr {
        let [_, b, c, _] = PREFIX.octets();
        Ipv4Addr::new(127, b, c, d)
    }

    /// Three control nodes at `first` and the two addresses after it.
    fn common(first: u8) -> Common {
        let controls = (0..3)
            .map(|n| {
                let at = at(first + n);
                format!("{{ name = \"ctl-{n}\", at = \"{at}\" }}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        toml::from_str(&format!(
            "controls = [{controls}]\nkek = \"kek\"\nnode_key = \"node key\""
        ))
        .expect("the configuration reads")
    }

    struct Up {
        cluster: Arc<Cluster>,
        stop: CancellationToken,
    }

    async fn up(common: &Common, n: usize, keep: &Path) -> Up {
        let control = common.controls[n].clone();
        let address: IpAddr = control.at.as_str().parse().expect("an IP address");
        let cluster = Arc::new(
            Cluster::start(
                Node::Control(control.clone()),
                common.clone(),
                &keep.join(control.name.as_str()),
            )
            .await
            .expect("the control node starts"),
        );
        let stop = CancellationToken::new();
        tokio::spawn(virtax_program::serve_tcp(
            tonic::transport::Server::builder().add_service(cluster.replica()),
            SocketAddr::new(address, ports::REPLICA),
            stop.clone(),
        ));
        tokio::spawn(virtax_program::serve_tcp(
            tonic::transport::Server::builder().add_service(cluster.nodes()),
            SocketAddr::new(address, ports::NODES),
            stop.clone(),
        ));
        Up { cluster, stop }
    }

    async fn down(control: &Up) {
        control.stop.cancel();
        control.cluster.stop().await;
    }

    fn report(common: &Common, stop: &CancellationToken) {
        tokio::spawn(virtax_ingress::report::report(
            NodeName::from("ingress-0".to_owned()),
            IngressConfig {
                addresses: Vec::new(),
                dns: None,
            },
            common.controls.clone(),
            NodeProof::new(Some(&common.node_key)).expect("a key a call can carry"),
            || None,
            virtax_ingress::report::Rounds {
                every: Duration::from_millis(200),
                learned: tokio::sync::watch::channel(std::sync::Arc::new(
                    virtax_ingress::state::View::default(),
                ))
                .1,
            },
            stop.clone(),
        ));
    }

    fn seen(control: &Up) -> Option<Instant> {
        control
            .cluster
            .seen()
            .lock()
            .expect("the seen nodes are not poisoned")
            .get("ingress-0")
            .copied()
    }

    /// The control node of `controls` that leads and has heard the ingress
    /// node after `after`.
    async fn heard_by_leader<'a>(controls: &[&'a Up], after: Instant) -> &'a Up {
        tokio::time::timeout(PATIENCE, async {
            loop {
                if let Some(leader) = controls.iter().find(|up| up.cluster.is_leader())
                    && seen(leader).is_some_and(|seen| seen > after)
                {
                    return *leader;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the leader hears the ingress node")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_leader_hears_the_ingress_node_while_the_first_control_node_is_down_and_after_the_leader_changes()
     {
        let keep = tempfile::tempdir().unwrap();
        let common = common(230);
        let (second, third) = (
            up(&common, 1, keep.path()).await,
            up(&common, 2, keep.path()).await,
        );
        let stop = CancellationToken::new();
        let started = Instant::now();
        report(&common, &stop);
        let leader = heard_by_leader(&[&second, &third], started).await;

        let first = up(&common, 0, keep.path()).await;
        let (gone, left) = if std::ptr::eq(leader, &second) {
            (&second, [&first, &third])
        } else {
            (&third, [&first, &second])
        };
        down(gone).await;
        let changed = Instant::now();
        let allowed = Duration::from_secs(common.dead_after.0);
        heard_by_leader(&left, changed).await;
        assert!(
            changed.elapsed() < allowed / 3,
            "the new leader hears the ingress node within a few seconds of the change, not after {:?}",
            changed.elapsed()
        );

        stop.cancel();
        for control in left {
            down(control).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_silent_control_node_never_keeps_the_leader_from_hearing_the_ingress_node() {
        let keep = tempfile::tempdir().unwrap();
        let common = common(235);
        let silent = std::net::TcpListener::bind(SocketAddr::new(at(235).into(), ports::NODES))
            .expect("the silent control node listens");
        let (second, third) = (
            up(&common, 1, keep.path()).await,
            up(&common, 2, keep.path()).await,
        );
        let stop = CancellationToken::new();
        let started = Instant::now();
        report(&common, &stop);
        let leader = heard_by_leader(&[&second, &third], started).await;

        let watched = Instant::now();
        let mut longest = Duration::ZERO;
        while watched.elapsed() < 2 * virtax_ingress::report::PATIENCE {
            let last = seen(leader).expect("the leader has heard the ingress node");
            longest = longest.max(last.elapsed());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            longest < virtax_ingress::report::PATIENCE / 2,
            "a control node that takes the connection and never answers keeps the leader from \
             hearing the ingress node for {longest:?} at a time"
        );
        assert!(
            longest < Duration::from_secs(common.dead_after.0),
            "the leader never finds the ingress node dead"
        );

        stop.cancel();
        drop(silent);
        down(&second).await;
        down(&third).await;
    }
}
