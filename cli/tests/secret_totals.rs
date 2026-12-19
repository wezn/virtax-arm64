use std::net::{Ipv4Addr, SocketAddr};
use std::process::{Output, Stdio};

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, async_trait};
use virtax_cluster_proto::Control;
use virtax_control_api::cluster as c;
use virtax_control_api::secret as s;

#[derive(Clone)]
struct Fake {
    at: Ipv4Addr,
}

#[async_trait]
impl c::cluster_server::Cluster for Fake {
    async fn leadership(
        &self,
        _: Request<c::LeadershipRequest>,
    ) -> Result<Response<BoxStream<c::LeadershipAnswer>>, Status> {
        let answer = c::LeadershipAnswer {
            leader: Some(Control {
                name: "ctl-0".to_owned(),
                at: self.at.to_string(),
                ..Default::default()
            }),
        };
        Ok(Response::new(Box::pin(tokio_stream::StreamExt::chain(
            tokio_stream::iter([Ok(answer)]),
            tokio_stream::pending(),
        ))))
    }

    async fn totals(&self, _: Request<c::TotalsRequest>) -> Result<Response<c::Totals>, Status> {
        let each =
            |architecture: virtax_machine::proto::Architecture, machines| c::ArchitectureTotals {
                architecture: architecture.into(),
                workers: 1,
                machines,
                cpus: 32,
                memory: 128 << 30,
                memory_used: 20 << 30,
            };
        Ok(Response::new(c::Totals {
            by_architecture: if self.at.octets()[3] == 4 {
                vec![
                    each(virtax_machine::proto::Architecture::X8664, 5),
                    each(virtax_machine::proto::Architecture::Arm64, 2),
                ]
            } else {
                Vec::new()
            },
            workers: 2,
            machines: 7,
            cpus: 64,
            memory: 256 << 30,
            memory_used: 40 << 30,
            pool: 4 << 40,
            pool_used: 1 << 40,
        }))
    }
}

fn seen(name: &str, set: Option<i64>, used_by: &[&str]) -> s::SecretSeen {
    s::SecretSeen {
        store: "sto-1".to_owned(),
        name: name.to_owned(),
        set: set.map(|seconds| prost_types::Timestamp { seconds, nanos: 0 }),
        used_by: used_by.iter().map(|one| (*one).to_owned()).collect(),
    }
}

#[async_trait]
impl s::secret_server::Secret for Fake {
    async fn get(
        &self,
        request: Request<s::GetRequest>,
    ) -> Result<Response<s::SecretSeen>, Status> {
        let secret = request.into_inner().secret.unwrap_or_default();
        assert_eq!(
            (secret.store.as_str(), secret.name.as_str()),
            ("sto-1", "STRIPE_KEY")
        );
        Ok(Response::new(seen(
            "STRIPE_KEY",
            Some(1_798_761_600),
            &["mch-1", "crt-2"],
        )))
    }

    async fn list(
        &self,
        request: Request<s::ListRequest>,
    ) -> Result<Response<s::ListAnswer>, Status> {
        let secrets = match request.into_inner().store.as_str() {
            "sto-1" => vec![
                seen("DATABASE_URL", None, &[]),
                seen("STRIPE_KEY", Some(1_798_761_600), &["mch-1", "crt-2"]),
            ],
            _ => Vec::new(),
        };
        Ok(Response::new(s::ListAnswer { secrets }))
    }
}

async fn serve(last: u8) -> Ipv4Addr {
    let at = Ipv4Addr::new(127, 82, 0, last);
    let listener = TcpListener::bind(SocketAddr::from((at, 7400)))
        .await
        .expect("a loopback address to listen on");
    let fake = Fake { at };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(c::cluster_server::ClusterServer::new(fake.clone()))
            .add_service(s::secret_server::SecretServer::new(fake))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    at
}

async fn vx(api: Ipv4Addr, words: &[&str]) -> Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_vx"))
        .args(words)
        .env("VIRTAX_API", api.to_string())
        .env("VIRTAX_API_KEY", "secret")
        .env("HOME", std::env::temp_dir().join("vx-secret-totals"))
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .expect("vx runs")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_secret_says_when_it_was_set_and_what_refers_to_it_never_its_value() {
    let api = serve(1).await;
    let output = vx(api, &["secret", "get", "sto-1/STRIPE_KEY"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "  Store: sto-1\n   Name: STRIPE_KEY\n    Set: 2027-01-01 00:00:00Z\nUsed by: mch-1\n         crt-2\n\n"
    );
    let output = vx(api, &["--json", "secret", "get", "sto-1/STRIPE_KEY"]).await;
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(
        json,
        serde_json::json!({"store": "sto-1", "name": "STRIPE_KEY", "set": "2027-01-01T00:00:00Z", "usedBy": ["mch-1", "crt-2"]})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stores_secrets_are_listed_with_how_many_things_refer_to_each() {
    let api = serve(2).await;
    let output = vx(api, &["secret", "list", "sto-1"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "NAME          SET                   USED BY\nDATABASE_URL                        0\nSTRIPE_KEY    2027-01-01 00:00:00Z  2\n"
    );
    let output = vx(api, &["secret", "list", "sto-9"]).await;
    assert_eq!(text(&output.stdout), "The store holds no secrets.\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_clusters_totals_are_shown() {
    let api = serve(3).await;
    let output = vx(api, &["cluster", "totals"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "   Workers: 2\n  Machines: 7\nProcessors: 64\n    Memory: 40 GiB of 256 GiB in use\n      Pool: 1 TiB of 4 TiB in use\n\n"
    );
    let output = vx(api, &["--json", "cluster", "totals"]).await;
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(json["memoryUsed"], 40_u64 << 30);
    assert_eq!(json["poolUsed"], 1_u64 << 40);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_totals_say_each_architecture_when_the_cluster_does() {
    let api = serve(4).await;
    let output = vx(api, &["cluster", "totals"]).await;
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(
        text(&output.stdout),
        "        Workers: 2\n       Machines: 7\n     Processors: 64\n         Memory: 40 GiB of 256 GiB in use\n           Pool: 1 TiB of 4 TiB in use\nBy architecture: x86-64: workers 1, machines 5, processors 32, memory 20 GiB of 128 GiB in use; arm64: workers 1, machines 2, processors 32, memory 20 GiB of 128 GiB in use\n\n"
    );
    let output = vx(api, &["--json", "cluster", "totals"]).await;
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(
        json["byArchitecture"][1],
        serde_json::json!({ "architecture": "arm64", "workers": 1, "machines": 2, "cpus": 32, "memory": 128_u64 << 30, "memoryUsed": 20_u64 << 30 })
    );
}
