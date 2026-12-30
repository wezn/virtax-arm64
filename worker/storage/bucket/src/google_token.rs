//! A Google Cloud VM's own token, from its metadata server, for the zonal
//! client's calls: asked at start, kept fresh off the calls' way (at half
//! its life, or five minutes before its end, whichever comes first), and
//! asked again when the store refuses the one it was given.
//!
//! - Start waits out a slow metadata server: three tries, a second apart and
//!   then two, each within two seconds. Its asks are made on the token's own
//!   thread, so start may be called from inside a runtime: it blocks its
//!   caller up to that bound, and nothing else.
//! - The VM's access scopes must let it write to storage: a VM whose scopes
//!   do not is refused at start, in words, before any call is made.
//! - A refusal never blocks: it wakes the renewer, and a call refused waits
//!   for the renewal on its own runtime ([`Bearer::renewals`]). The renewer
//!   asks no sooner than a second after its last ask, longer while the
//!   server keeps giving the token back unchanged; a token given back
//!   unchanged wakes no one.
//! - Past its end with no new one, the token is none: each call fails at
//!   once saying so, and it is said once at error.
//! - The token is held as a secret: never in a log line or an error.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak, mpsc};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::Full;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::{Notify, watch};

use crate::sign::Secret;
use crate::zonal::Bearer;

/// Where a Google Cloud VM's metadata server answers
/// (`metadata.google.internal`).
pub const GOOGLE_METADATA: SocketAddr = SocketAddr::new(
    std::net::IpAddr::V4(std::net::Ipv4Addr::new(169, 254, 169, 254)),
    80,
);
const TOKEN_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/token";
const SCOPES_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/scopes";
/// Scopes any of which lets the VM read and write objects.
const WRITING_SCOPES: [&str; 3] = [
    "https://www.googleapis.com/auth/devstorage.read_write",
    "https://www.googleapis.com/auth/devstorage.full_control",
    "https://www.googleapis.com/auth/cloud-platform",
];
/// The longest a question to the metadata server may take.
const ASKED: Duration = Duration::from_secs(2);
/// How many times start asks, and how long it waits between.
const BOOT_TRIES: u32 = 3;
const BOOT_AGAIN: Duration = Duration::from_secs(1);
/// A token is asked for again no later than this before its end.
const EARLY: Duration = Duration::from_secs(5 * 60);
/// After a failed ask, the next one.
const AGAIN: Duration = Duration::from_secs(10);
/// The least time between two asks, and the most it grows to while the
/// server gives the refused token back unchanged.
const FLOOR: Duration = Duration::from_secs(1);
const MOST_FLOOR: Duration = Duration::from_secs(60);

#[derive(Debug, thiserror::Error)]
pub enum NoGoogleToken {
    #[error("the metadata server is out of reach: {0}")]
    Reach(String),
    #[error("the metadata server answered {status} to {asked}")]
    Status { asked: &'static str, status: u16 },
    #[error("the metadata server's answer is not {0}")]
    Unreadable(&'static str),
    #[error(
        "the VM's access scopes do not let it write to storage: it has {has}; it needs one of devstorage.read_write, devstorage.full_control or cloud-platform"
    )]
    Scopes { has: String },
}

/// A token and when it ends.
struct Held {
    token: Secret,
    ends: Instant,
    asked: Instant,
}

impl Held {
    /// When to ask for the next: at half its life, or `EARLY` before its
    /// end, whichever comes first; a token lasting less than `EARLY` at half
    /// its life; and never within `FLOOR` of the last ask, so that a token
    /// that lasts nothing is not asked for over and over.
    fn renew_at(&self) -> Instant {
        let life = self.ends.saturating_duration_since(self.asked);
        let half = self.asked + life / 2;
        let early = self
            .ends
            .checked_sub(EARLY)
            .filter(|early| *early > self.asked)
            .unwrap_or(half);
        half.min(early).max(self.asked + FLOOR)
    }
}

struct Shared {
    metadata: SocketAddr,
    held: Mutex<Option<Held>>,
    /// Counts the new tokens: a call refused waits on it.
    renewed: watch::Sender<u64>,
    /// Wakes the renewer at once.
    now: Notify,
    /// The token's end was said at error, and not since renewed.
    lapse_said: AtomicBool,
}

impl Shared {
    fn held(&self) -> MutexGuard<'_, Option<Held>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The VM's token, kept fresh while a client holds it.
pub struct MetadataToken {
    shared: Arc<Shared>,
}

#[derive(serde::Deserialize)]
struct Answer {
    access_token: String,
    expires_in: u64,
}

impl MetadataToken {
    /// Asks the metadata server at `metadata` for the VM's scopes and its
    /// first token, on a thread of its own that then keeps it fresh until
    /// the token is dropped. Blocks its caller until the first token comes,
    /// or start gives up: three tries, each two asks of at most two seconds,
    /// a second and then two apart, so at most 15 s. It may be called from
    /// inside a runtime.
    ///
    /// # Errors
    ///
    /// When the metadata server cannot be reached or read after the tries,
    /// or the VM's scopes do not let it write to storage.
    pub fn start(metadata: SocketAddr) -> Result<Arc<Self>, NoGoogleToken> {
        let shared = Arc::new(Shared {
            metadata,
            held: Mutex::new(None),
            renewed: watch::Sender::new(0),
            now: Notify::new(),
            lapse_said: AtomicBool::new(false),
        });
        let (booted, boot) = mpsc::channel();
        let renewing = Arc::downgrade(&shared);
        std::thread::Builder::new()
            .name(String::from("google-token"))
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = booted.send(Err(NoGoogleToken::Reach(error.to_string())));
                        return;
                    }
                };
                runtime.block_on(async move {
                    match start_asks(metadata).await {
                        Ok(held) => {
                            if let Some(shared) = renewing.upgrade() {
                                *shared.held() = Some(held);
                            }
                            let _ = booted.send(Ok(()));
                            renew(renewing).await;
                        }
                        Err(error) => {
                            let _ = booted.send(Err(error));
                        }
                    }
                });
            })
            .map_err(|error| NoGoogleToken::Reach(error.to_string()))?;
        boot.recv()
            .map_err(|_| NoGoogleToken::Reach(String::from("the token's thread ended")))??;
        Ok(Arc::new(Self { shared }))
    }
}

impl Drop for MetadataToken {
    fn drop(&mut self) {
        self.shared.now.notify_one();
    }
}

impl Bearer for MetadataToken {
    /// The token, while it lasts; past its end with no new one, none, said
    /// once at error.
    fn token(&self) -> Result<Option<String>, String> {
        let held = self.shared.held();
        let Some(held) = held.as_ref() else {
            return Err(String::from("the VM has no token yet"));
        };
        if Instant::now() < held.ends {
            return Ok(Some(held.token.expose().to_owned()));
        }
        if !self.shared.lapse_said.swap(true, Ordering::Relaxed) {
            tracing::error!(
                "the VM's token has ended and the metadata server gave no new one: every call fails until it does"
            );
        }
        Err(String::from(
            "the VM's token has ended and the metadata server gave no new one",
        ))
    }

    /// Wakes the renewer, at once; never waits.
    fn refused(&self, token: &str) {
        let held = self.shared.held();
        if held
            .as_ref()
            .is_some_and(|held| held.token.expose() == token)
        {
            self.shared.now.notify_one();
        }
    }

    fn renewals(&self) -> Option<watch::Receiver<u64>> {
        Some(self.shared.renewed.subscribe())
    }
}

/// Start's asks: the scopes, then the first token, each tried three times
/// unless refused outright.
async fn start_asks(metadata: SocketAddr) -> Result<Held, NoGoogleToken> {
    let mut wait = BOOT_AGAIN;
    let mut tries = 0;
    loop {
        tries += 1;
        let asked = async {
            scopes(metadata).await?;
            ask_token(metadata).await
        }
        .await;
        match asked {
            Ok(held) => return Ok(held),
            Err(refused @ NoGoogleToken::Scopes { .. }) => return Err(refused),
            Err(error) if tries >= BOOT_TRIES => return Err(error),
            Err(error) => {
                tracing::warn!(%error, "the metadata server did not give the VM's token; asked again");
                tokio::time::sleep(wait).await;
                wait *= 2;
            }
        }
    }
}

/// Keeps the token fresh until no one holds it: the token's drop wakes it to
/// end.
async fn renew(shared: Weak<Shared>) {
    let mut floor = FLOOR;
    loop {
        let Some(strong) = shared.upgrade() else {
            return;
        };
        let (at, last) = match strong.held().as_ref() {
            Some(held) => (held.renew_at(), held.asked),
            None => return,
        };
        let woken = tokio::select! {
            () = tokio::time::sleep_until(tokio::time::Instant::from_std(at)) => false,
            () = strong.now.notified() => true,
        };
        if Arc::strong_count(&strong) == 1 {
            return;
        }
        // A refusal's wake asks no sooner than the floor after the last ask.
        if woken {
            tokio::time::sleep_until(tokio::time::Instant::from_std(last + floor)).await;
        }
        let asked = ask_token(strong.metadata).await;
        // Dropped while it asked: nothing more to keep.
        if Arc::strong_count(&strong) == 1 {
            return;
        }
        match asked {
            Ok(held) => {
                let same = strong
                    .held()
                    .as_ref()
                    .is_some_and(|old| old.token.expose() == held.token.expose());
                *strong.held() = Some(held);
                match same {
                    // Given back unchanged: no one is woken, and a refusal's
                    // next ask waits longer.
                    true if woken => floor = (floor * 2).min(MOST_FLOOR),
                    true => {}
                    false => {
                        floor = FLOOR;
                        strong.lapse_said.store(false, Ordering::Relaxed);
                        strong.renewed.send_modify(|count| *count += 1);
                    }
                }
            }
            Err(error) => {
                tracing::warn!(%error, "the VM's token was not renewed; the last is used while it lasts");
                drop(strong);
                tokio::time::sleep(AGAIN).await;
            }
        }
    }
}

async fn ask_token(metadata: SocketAddr) -> Result<Held, NoGoogleToken> {
    let asked = Instant::now();
    let body = ask(metadata, TOKEN_PATH, "the token").await?;
    // Never serde's words: they quote what they could not read.
    let answer: Answer =
        serde_json::from_slice(&body).map_err(|_| NoGoogleToken::Unreadable("the token's JSON"))?;
    Ok(Held {
        token: Secret::new(answer.access_token),
        ends: asked + Duration::from_secs(answer.expires_in),
        asked,
    })
}

/// The VM's scopes, refused where none lets it write to storage.
async fn scopes(metadata: SocketAddr) -> Result<(), NoGoogleToken> {
    let body = ask(metadata, SCOPES_PATH, "the scopes").await?;
    let has = String::from_utf8_lossy(&body);
    match has
        .lines()
        .map(str::trim)
        .any(|scope| WRITING_SCOPES.contains(&scope))
    {
        true => Ok(()),
        false => Err(NoGoogleToken::Scopes {
            has: has.lines().map(str::trim).collect::<Vec<_>>().join(", "),
        }),
    }
}

/// A GET of the metadata server, with the header it asks of every request,
/// answered only by one that says it is Google's.
async fn ask(at: SocketAddr, path: &str, asked: &'static str) -> Result<Bytes, NoGoogleToken> {
    tokio::time::timeout(ASKED, async {
        let stream = TcpStream::connect(at)
            .await
            .map_err(|error| NoGoogleToken::Reach(error.to_string()))?;
        let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|error| NoGoogleToken::Reach(error.to_string()))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let request = http::Request::builder()
            .method(http::Method::GET)
            .uri(path)
            .header(http::header::HOST, "metadata.google.internal")
            .header("Metadata-Flavor", "Google")
            .body(Full::new(Bytes::new()))
            .map_err(|_| NoGoogleToken::Unreadable("a request it takes"))?;
        let response = send
            .send_request(request)
            .await
            .map_err(|error| NoGoogleToken::Reach(error.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(NoGoogleToken::Status {
                asked,
                status: status.as_u16(),
            });
        }
        if response
            .headers()
            .get("Metadata-Flavor")
            .is_none_or(|flavor| flavor != "Google")
        {
            return Err(NoGoogleToken::Unreadable("Google's metadata server's"));
        }
        crate::host::bounded(response.into_body())
            .await
            .map_err(|error| match error {
                crate::host::Bounded::Past => {
                    NoGoogleToken::Unreadable("an answer of 64 KiB at most")
                }
                crate::host::Bounded::Read(why) => NoGoogleToken::Reach(why),
            })
    })
    .await
    .map_err(|_| NoGoogleToken::Reach(String::from("no answer in time")))?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(life: Duration) -> Held {
        let asked = Instant::now();
        Held {
            token: Secret::new(String::new()),
            ends: asked + life,
            asked,
        }
    }

    /// An hour's or a quarter hour's token at half its life; eight minutes'
    /// five minutes before its end, which comes first; one shorter than five
    /// minutes at half its life; one that lasts nothing a second after it
    /// was asked.
    #[test]
    fn a_token_is_renewed_at_half_its_life_or_five_minutes_before_its_end() {
        for (life, after) in [
            (3600, 1800),
            (900, 450),
            (480, 180),
            (240, 120),
            (4, 2),
            (0, 1),
        ] {
            let held = held(Duration::from_secs(life));
            assert_eq!(
                held.renew_at() - held.asked,
                Duration::from_secs(after),
                "{life}"
            );
        }
    }

    /// Google's metadata server's answer is read up to
    /// [`crate::host::METADATA_MOST`] bytes; a longer one is not read on.
    #[tokio::test]
    async fn a_metadata_answer_is_read_up_to_its_most_and_no_further() {
        let most = crate::host::METADATA_MOST;
        let at = crate::host::answer_tests::answering(most, true).await;
        let read = ask(at, TOKEN_PATH, "the token")
            .await
            .expect("an answer of the most");
        assert_eq!(read.len(), most);
        let at = crate::host::answer_tests::answering(most + 1, true).await;
        let refused = ask(at, TOKEN_PATH, "the token")
            .await
            .expect_err("an answer past the most");
        assert!(matches!(refused, NoGoogleToken::Unreadable(_)), "{refused}");
    }
}
