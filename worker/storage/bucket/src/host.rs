use std::net::SocketAddr;
use std::sync::{Arc, PoisonError, RwLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use jiff::Timestamp;
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::sign::{Credentials, Secret, Token};

/// Where an EC2 instance's metadata service answers.
pub const METADATA: SocketAddr = SocketAddr::new(
    std::net::IpAddr::V4(std::net::Ipv4Addr::new(169, 254, 169, 254)),
    80,
);
/// How long a metadata token lasts: the most IMDSv2 gives.
const TOKEN_SECONDS: &str = "21600";
/// The longest a question to the metadata service may take.
const ASKED: Duration = Duration::from_secs(2);
/// The longest answer of a metadata service read: its tokens and
/// credentials are a few KiB.
pub(crate) const METADATA_MOST: usize = 64 << 10;

/// Why a metadata answer was not read.
pub(crate) enum Bounded {
    /// It is longer than [`METADATA_MOST`]: not read on.
    Past,
    Read(String),
}

/// A metadata service's answer, read up to [`METADATA_MOST`] bytes and no
/// further.
pub(crate) async fn bounded(body: hyper::body::Incoming) -> Result<Bytes, Bounded> {
    match http_body_util::Limited::new(body, METADATA_MOST)
        .collect()
        .await
    {
        Ok(read) => Ok(read.to_bytes()),
        Err(error) if error.is::<http_body_util::LengthLimitError>() => Err(Bounded::Past),
        Err(error) => Err(Bounded::Read(error.to_string())),
    }
}
/// New credentials are there at least five minutes before the old end
/// (EC2's "Retrieve security credentials from instance metadata"): asked for
/// four minutes before.
const EARLY: Duration = Duration::from_secs(4 * 60);
const AGAIN: Duration = Duration::from_secs(10);

/// A host's own credentials, from its instance role through IMDSv2, kept
/// fresh while a client uses them.
pub struct HostCredentials {
    metadata: SocketAddr,
    held: RwLock<Option<Credentials>>,
    /// Woken when a store refused the held credentials as ended.
    ended: Arc<tokio::sync::Notify>,
}

#[derive(Debug, thiserror::Error)]
pub enum NoHostKey {
    #[error("the metadata service is out of reach: {0}")]
    Reach(String),
    #[error("the metadata service answered {status} to {asked}")]
    Status { asked: &'static str, status: u16 },
    #[error("the metadata service's answer cannot be read: {0}")]
    Unreadable(String),
    #[error("the host has no role")]
    NoRole,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Document {
    code: String,
    access_key_id: String,
    secret_access_key: String,
    token: String,
    expiration: String,
}

impl HostCredentials {
    #[must_use]
    pub fn new(metadata: SocketAddr) -> Arc<Self> {
        Arc::new(Self {
            metadata,
            held: RwLock::new(None),
            ended: Arc::new(tokio::sync::Notify::new()),
        })
    }

    /// A store refused the held credentials as ended: they are asked for
    /// again now, not at their end by this host's clock.
    pub(crate) fn ended(&self) {
        self.ended.notify_one();
    }

    pub(crate) fn get(&self) -> Result<Credentials, String> {
        self.held
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| "the host's credentials have not come yet".to_owned())
    }

    /// Asks the metadata service now; answers when the credentials end.
    pub(crate) async fn refresh(&self) -> Result<Timestamp, NoHostKey> {
        let token = ask(self.metadata, http::Method::PUT, "/latest/api/token", None).await?;
        let token = String::from_utf8(token.to_vec())
            .map_err(|error| NoHostKey::Unreadable(error.to_string()))?;
        let roles = ask(
            self.metadata,
            http::Method::GET,
            "/latest/meta-data/iam/security-credentials/",
            Some(&token),
        )
        .await?;
        let role = std::str::from_utf8(&roles)
            .map_err(|error| NoHostKey::Unreadable(error.to_string()))?
            .lines()
            .next()
            .map(str::trim)
            .filter(|role| !role.is_empty())
            .ok_or(NoHostKey::NoRole)?
            .to_owned();
        let document = ask(
            self.metadata,
            http::Method::GET,
            &format!("/latest/meta-data/iam/security-credentials/{role}"),
            Some(&token),
        )
        .await?;
        let document: Document = serde_json::from_slice(&document)
            .map_err(|error| NoHostKey::Unreadable(error.to_string()))?;
        if document.code != "Success" {
            return Err(NoHostKey::Unreadable(format!(
                "its code is {:?}",
                document.code
            )));
        }
        let expires: Timestamp = document
            .expiration
            .parse()
            .map_err(|_| NoHostKey::Unreadable("its expiration is not a time".to_owned()))?;
        *self.held.write().unwrap_or_else(PoisonError::into_inner) = Some(Credentials {
            access_key: document.access_key_id,
            secret: Secret::new(document.secret_access_key),
            token: Some(Token::Security(Secret::new(document.token))),
        });
        Ok(expires)
    }
}

/// Keeps `host`'s credentials fresh until no client holds them: asked for
/// before their end, and again when a store refuses them as ended; either
/// way at most once each [`AGAIN`].
pub(crate) async fn refreshing(host: Weak<HostCredentials>, mut expires: Timestamp) {
    let Some(ended) = host.upgrade().map(|host| Arc::clone(&host.ended)) else {
        return;
    };
    let mut asked = tokio::time::Instant::now();
    loop {
        let left = Timestamp::now().duration_until(expires);
        let left = match left.is_negative() {
            true => Duration::ZERO,
            false => left.unsigned_abs(),
        };
        // Never sooner than AGAIN after the last ask, by either way: a
        // refresh that gives an end already past by this host's clock is
        // not asked again at once.
        let soonest = asked + AGAIN;
        let timer = tokio::time::Instant::now() + left.saturating_sub(EARLY);
        tokio::select! {
            () = tokio::time::sleep_until(timer.max(soonest)) => {}
            () = ended.notified() => tokio::time::sleep_until(soonest).await,
        }
        let Some(host) = host.upgrade() else {
            return;
        };
        asked = tokio::time::Instant::now();
        match host.refresh().await {
            Ok(until) => expires = until,
            Err(error) => {
                tracing::warn!(%error, "the host's credentials were not renewed; the last are used while they last");
                tokio::time::sleep(AGAIN).await;
            }
        }
    }
}

async fn ask(
    at: SocketAddr,
    method: http::Method,
    path: &str,
    token: Option<&str>,
) -> Result<Bytes, NoHostKey> {
    let asked: &'static str = match token {
        None => "the token",
        Some(_) => "the role's credentials",
    };
    timeout(ASKED, async {
        let stream = TcpStream::connect(at)
            .await
            .map_err(|error| NoHostKey::Reach(error.to_string()))?;
        let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|error| NoHostKey::Reach(error.to_string()))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut request = http::Request::builder()
            .method(method)
            .uri(path)
            .header(http::header::HOST, at.ip().to_string());
        request = match token {
            None => request.header("x-aws-ec2-metadata-token-ttl-seconds", TOKEN_SECONDS),
            Some(token) => request.header("x-aws-ec2-metadata-token", token),
        };
        let request = request
            .body(Full::new(Bytes::new()))
            .map_err(|error| NoHostKey::Unreadable(error.to_string()))?;
        let response = send
            .send_request(request)
            .await
            .map_err(|error| NoHostKey::Reach(error.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(NoHostKey::Status {
                asked,
                status: status.as_u16(),
            });
        }
        bounded(response.into_body())
            .await
            .map_err(|error| match error {
                Bounded::Past => {
                    NoHostKey::Unreadable(format!("it is longer than {} KiB", METADATA_MOST >> 10))
                }
                Bounded::Read(why) => NoHostKey::Reach(why),
            })
    })
    .await
    .map_err(|_| NoHostKey::Reach("no answer in time".to_owned()))?
}

#[cfg(test)]
pub(crate) mod answer_tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    /// A metadata service on this host that answers each request with a
    /// body `len` bytes long.
    pub(crate) async fn answering(len: usize, google: bool) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bound");
        let at = listener.local_addr().expect("an address");
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut asked = vec![0; 4096];
                    let _ = stream.read(&mut asked).await;
                    let flavor = match google {
                        true => "Metadata-Flavor: Google\r\n",
                        false => "",
                    };
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\n{flavor}Connection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&vec![b'a'; len]).await;
                });
            }
        });
        at
    }

    /// The metadata service's answer is read up to [`METADATA_MOST`] bytes;
    /// a longer one is not read on, and is said unreadable.
    #[tokio::test]
    async fn a_metadata_answer_is_read_up_to_its_most_and_no_further() {
        let at = answering(METADATA_MOST, false).await;
        let read = ask(at, http::Method::PUT, "/latest/api/token", None)
            .await
            .expect("an answer of the most");
        assert_eq!(read.len(), METADATA_MOST);
        let at = answering(METADATA_MOST + 1, false).await;
        let refused = ask(at, http::Method::PUT, "/latest/api/token", None)
            .await
            .expect_err("an answer past the most");
        assert!(matches!(refused, NoHostKey::Unreadable(_)), "{refused}");
    }
}
