mod common;

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use hickory_proto::op::{Message, MessageType, Metadata};
use hickory_proto::rr::rdata::TXT;
use hickory_proto::rr::{RData, Record, RecordType};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UdpSocket;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use virtax_cluster::proto::certificate::State;
use virtax_cluster::proto::nodes_client::NodesClient;
use virtax_cluster::proto::{
    Certificate, Dns, HereRequest, Ingress, IngressConfig, Learner, RecordKind, learner,
};
use virtax_cluster::{configuration::NodeKey, ports, proof::NodeProof};
use virtax_control_api::certificate::certificate_client::CertificateClient;
use virtax_control_api::cluster::cluster_client::ClusterClient;
use virtax_control_api::proof::Proof;
use virtax_control_api::zone::zone_client::ZoneClient;
use virtax_control_api::{PORT, certificate, cluster, zone};
use virtax_program::testing::{Running, loopback, tcp};

type Certificates = CertificateClient<InterceptedService<Channel, Proof>>;

const PATIENCE: Duration = Duration::from_secs(120);
const KEY_ID: &str = "kid-1";
const MAC: &str = "zWNDZM6eQGHWpSRTPal5eIUYFTu7EajVIoguysqZ9wG44nMEtx3MUAsUDkMTQ12W";

/// `N` ports free on 127.0.0.1, each another: every one is held until all
/// are picked, so the kernel cannot give one just let go again.
fn free_ports<const N: usize>() -> [u16; N] {
    let held = [(); N].map(|()| TcpListener::bind("127.0.0.1:0").expect("a free port"));
    held.map(|listener| listener.local_addr().expect("a free port").port())
}

/// The test's DNS server: a UDP socket and a TCP listener on one port of an
/// address of this test's own, each bound before it is used. A number the
/// kernel gives for one protocol is not known free for the other, so a
/// port taken for TCP is tried again on another.
async fn dns_server() -> (Arc<UdpSocket>, tokio::net::TcpListener) {
    let address = loopback();
    for _ in 0..100 {
        let listener = tokio::net::TcpListener::bind((address, 0))
            .await
            .expect("the test is set up");
        let port = listener.local_addr().expect("the test is set up").port();
        if let Ok(socket) = UdpSocket::bind((address, port)).await {
            return (Arc::new(socket), listener);
        }
    }
    panic!("no port on {address} is free for both UDP and TCP");
}

fn pebble() -> String {
    let program = std::env::var("PEBBLE").unwrap_or_else(|_| String::from("pebble"));
    let found = std::process::Command::new(&program)
        .arg("-version")
        .output()
        .is_ok();
    assert!(found, "{program} is missing: ./setup installs pebble");
    program
}

fn authority(directory: &Path) -> std::path::PathBuf {
    let ca_key = KeyPair::generate().expect("the test is set up");
    let mut ca = CertificateParams::new(Vec::<String>::new()).expect("the test is set up");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_certificate = ca.self_signed(&ca_key).expect("the test is set up");
    let issuer = Issuer::new(ca, ca_key);
    let key = KeyPair::generate().expect("the test is set up");
    let leaf = CertificateParams::new(vec![String::from("localhost"), String::from("127.0.0.1")])
        .expect("the test is set up")
        .signed_by(&key, &issuer)
        .expect("the test is set up");
    std::fs::write(directory.join("root.pem"), ca_certificate.pem()).expect("the test is set up");
    std::fs::write(directory.join("tls.pem"), leaf.pem()).expect("the test is set up");
    std::fs::write(directory.join("tls-key.pem"), key.serialize_pem()).expect("the test is set up");
    directory.join("root.pem")
}

fn configure(directory: &Path, address: Ipv4Addr, acme: u16) -> std::path::PathBuf {
    let config = directory.join("control.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [common]
            controls = [{{ name = "ctl-0", at = "{address}" }}]
            kek = "kek"
            node_key = "node-key"
            default_issuer = "pebble"

            [[common.issuers]]
            kind = "acme"
            name = "pebble"
            directory = "https://127.0.0.1:{acme}/dir"
            email = "operator@example.test"
            challenge = "dns-01"
            account = {{ key_id = "{KEY_ID}", key = "{MAC}" }}

            [own]
            name = "ctl-0"
            at = "{address}"
            listen = "{address}"
            keep = "{keep}"
            "#,
            keep = directory.join("keep").display()
        ),
    )
    .expect("the test is set up");
    config
}

/// Pebble, listening, with the port it answers ACME on. Its ports are
/// picked free and let go for it to take: one that another test took
/// meanwhile ends it at once, and it is started again on others.
async fn pebble_up(directory: &Path, dns: SocketAddr) -> (Running, u16) {
    for _ in 0..10 {
        let [acme, management, http, tls] = free_ports();
        let mut pebble = start_pebble(directory, [acme, management, http, tls], dns);
        let until = std::time::Instant::now() + Duration::from_secs(30);
        while pebble.exited().is_none() && std::time::Instant::now() < until {
            if tokio::net::TcpStream::connect(("127.0.0.1", acme))
                .await
                .is_ok()
            {
                // A listener there may be another's: pebble, had it not
                // bound its own, ends within this.
                tokio::time::sleep(Duration::from_millis(300)).await;
                if pebble.exited().is_none() {
                    return (pebble, acme);
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    panic!("pebble does not come up on free ports");
}

fn start_pebble(
    directory: &Path,
    [acme, management, http, tls]: [u16; 4],
    dns: SocketAddr,
) -> Running {
    let config = directory.join("pebble.json");
    let json = serde_json::json!({
        "pebble": {
            "listenAddress": format!("127.0.0.1:{acme}"),
            "managementListenAddress": format!("127.0.0.1:{management}"),
            "certificate": directory.join("tls.pem"),
            "privateKey": directory.join("tls-key.pem"),
            "httpPort": http,
            "tlsPort": tls,
            "ocspResponderURL": "",
            "externalAccountBindingRequired": true,
            "externalAccountMACKeys": { KEY_ID: MAC },
        }
    });
    std::fs::write(&config, json.to_string()).expect("the test is set up");
    Running::start_with(
        &pebble(),
        &[
            "-config",
            config.to_str().expect("the test is set up"),
            "-dnsserver",
            &dns.to_string(),
        ],
        &[
            ("PEBBLE_VA_NOSLEEP", "1"),
            ("PEBBLE_WFE_NONCEREJECT", "0"),
            ("PEBBLE_AUTHZREUSE", "0"),
        ],
    )
}

type Zones = ZoneClient<InterceptedService<Channel, Proof>>;

async fn reply(zones: &mut Zones, question: &[u8]) -> Option<Vec<u8>> {
    let request = Message::from_vec(question).ok()?;
    let mut response = Message::response(request.metadata.id, request.metadata.op_code);
    response.metadata = Metadata::response_from_request(&request.metadata);
    response.metadata.message_type = MessageType::Response;
    response.metadata.authoritative = true;
    response.add_queries(request.queries.iter().cloned());
    if let [query] = request.queries.as_slice()
        && query.query_type() == RecordType::TXT
    {
        let asked = query.name().to_string();
        let name = asked.trim_end_matches('.');
        let listed = zones
            .list(zone::ListRequest { matching: None })
            .await
            .map(|answer| answer.into_inner().zones)
            .unwrap_or_default();
        for record in listed.iter().flat_map(|zone| &zone.records) {
            if record.name != name || record.kind() != RecordKind::Txt {
                continue;
            }
            for value in &record.values {
                let value = match name.contains("refused") {
                    true => String::from("not what the authority asked for"),
                    false => value.clone(),
                };
                response.add_answer(Record::from_rdata(
                    query.name().clone(),
                    60,
                    RData::TXT(TXT::new(vec![value])),
                ));
            }
        }
    }
    response.to_vec().ok()
}

async fn answer_udp(socket: Arc<UdpSocket>, mut zones: Zones) {
    let mut buffer = vec![0; 4096];
    while let Ok((length, from)) = socket.recv_from(&mut buffer).await {
        if let Some(bytes) = reply(&mut zones, &buffer[..length]).await {
            let _ = socket.send_to(&bytes, from).await;
        }
    }
}

async fn answer_tcp(listener: tokio::net::TcpListener, zones: Zones) {
    while let Ok((mut stream, _)) = listener.accept().await {
        let mut zones = zones.clone();
        tokio::spawn(async move {
            while let Ok(length) = stream.read_u16().await {
                let mut question = vec![0; usize::from(length)];
                if stream.read_exact(&mut question).await.is_err() {
                    return;
                }
                let Some(bytes) = reply(&mut zones, &question).await else {
                    return;
                };
                let Ok(length) = u16::try_from(bytes.len()) else {
                    return;
                };
                if stream.write_all(&length.to_be_bytes()).await.is_err()
                    || stream.write_all(&bytes).await.is_err()
                {
                    return;
                }
            }
        });
    }
}

async fn settled(certificates: &mut Certificates, id: &str, after: Option<i64>) -> Certificate {
    tokio::time::timeout(PATIENCE, async {
        loop {
            let found = certificates
                .get(certificate::GetRequest {
                    certificate: id.to_owned(),
                })
                .await
                .expect("the test is set up")
                .into_inner();
            let expires = found.expires.as_ref().map(|expires| expires.seconds);
            let moved = match after {
                None => found.state() != State::Pending,
                Some(before) => expires.is_some_and(|expires| expires > before),
            };
            if moved {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the authority answers in time")
}

#[tokio::test]
async fn an_acme_issuer_proves_names_over_dns_and_gets_and_renews_certificates() {
    let directory = tempfile::tempdir().unwrap();
    let root = authority(directory.path());
    let (socket, listener) = dns_server().await;
    let (_pebble, acme) = pebble_up(directory.path(), socket.local_addr().unwrap()).await;
    let address = loopback();
    let config = configure(directory.path(), address, acme);
    let mut running = Running::start_with(
        env!("CARGO_BIN_EXE_virtax-control"),
        &["--config", config.to_str().unwrap()],
        &[("VIRTAX_CONTROL_ACME_ROOT", root.to_str().unwrap())],
    );
    let api = tcp(&mut running, SocketAddr::new(address.into(), PORT)).await;
    let proof = common::operator(&config).await;
    tokio::time::timeout(PATIENCE, async {
        let mut nodes = ClusterClient::with_interceptor(api.clone(), proof.clone());
        while !nodes
            .nodes(cluster::NodesRequest {})
            .await
            .is_ok_and(|answer| answer.into_inner().leader.is_some())
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a leader is elected in time");
    ClusterClient::with_interceptor(api.clone(), proof.clone())
        .join(cluster::JoinRequest {
            node: Some(Learner {
                kind: Some(learner::Kind::Ingress(Ingress {
                    name: "ingress-0".to_owned(),
                    at: "127.0.0.1".to_owned(),
                })),
            }),
            applies: Some(virtax_cluster::APPLIES),
        })
        .await
        .unwrap();
    let key: NodeKey = toml::Value::String("node-key".to_owned())
        .try_into()
        .unwrap();
    let nodes_at = tcp(&mut running, SocketAddr::new(address.into(), ports::NODES)).await;
    let mut up = NodesClient::with_interceptor(
        nodes_at,
        NodeProof::new(Some(&key))
            .expect("a key a call can carry")
            .carry(),
    );
    let dns = socket.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let _ = up
                .here(HereRequest {
                    from: "ingress-0".to_owned(),
                    config: Some(IngressConfig {
                        addresses: Vec::new(),
                        dns: Some(Dns {
                            address: dns.ip().to_string(),
                            name: String::from("ns.example.test"),
                        }),
                    }),
                    build: virtax_cluster::BUILD.to_owned(),
                    ..Default::default()
                })
                .await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    let zones = ZoneClient::with_interceptor(api.clone(), proof.clone());
    tokio::spawn(answer_udp(socket, zones.clone()));
    tokio::spawn(answer_tcp(listener, zones));

    ZoneClient::with_interceptor(api.clone(), proof.clone())
        .create(zone::CreateRequest {
            domain: String::from("example.test"),
            described: None,
        })
        .await
        .unwrap();
    let mut certificates = CertificateClient::with_interceptor(api.clone(), proof.clone());
    let asked = certificates
        .issue(certificate::IssueRequest {
            hostnames: vec![String::from("example.test"), String::from("*.example.test")],
            issuer: String::from("pebble"),
            described: None,
        })
        .await
        .unwrap()
        .into_inner();
    let issued = settled(&mut certificates, &asked.id, None).await;
    assert_eq!(issued.state(), State::Issued, "{:?}", issued.why);
    let first = issued
        .expires
        .map(|expires| expires.seconds)
        .unwrap_or_default();
    assert!(first > 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let zone = ZoneClient::with_interceptor(api.clone(), proof.clone())
        .list(zone::ListRequest { matching: None })
        .await
        .unwrap()
        .into_inner()
        .zones
        .remove(0);
    assert!(
        zone.records
            .iter()
            .all(|record| !record.name.starts_with("_acme-challenge.")),
        "the proof is taken away once the certificate is issued"
    );

    certificates
        .renew(certificate::RenewRequest {
            certificate: asked.id.clone(),
        })
        .await
        .unwrap();
    let renewed = settled(&mut certificates, &asked.id, Some(first)).await;
    assert_eq!(renewed.state(), State::Issued);

    let refused = certificates
        .issue(certificate::IssueRequest {
            hostnames: vec![String::from("refused.example.test")],
            issuer: String::from("pebble"),
            described: None,
        })
        .await
        .unwrap()
        .into_inner();
    let failed = settled(&mut certificates, &refused.id, None).await;
    assert_eq!(failed.state(), State::Failed);
    let why = failed.why.unwrap_or_default();
    assert!(
        !why.is_empty() && !why.contains("could not be reached"),
        "the authority's words are kept: {why}"
    );
    running.stop().await;
}
