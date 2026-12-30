use std::time::{Duration, SystemTime};

use axum::http::header::{COOKIE, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use virtax_cluster::configuration::SecretKey;
use virtax_cluster::kek;

use crate::api::Token;
use crate::failure::{Class, Failure};
use crate::outside::Scheme;

const SESSION: &str = "virtax-console";
const ATTEMPT: &str = "virtax-console-attempt";
/// How long a sign-in under way lasts in the browser: as long as control
/// keeps it, from the one number of the cluster.
const ATTEMPT_LIFE: Duration = virtax_cluster::apply::ATTEMPT_LASTS;
/// What the attempt's key is derived for, from the key sessions are sealed
/// with: every console of the cluster derives the same, and nothing else
/// opens what it seals.
const ATTEMPT_PURPOSE: &str = "console sign-in under way";

fn random<const N: usize>() -> Result<[u8; N], getrandom::Error> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes)?;
    Ok(bytes)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn fresh_key() -> SecretKey {
    #[expect(
        clippy::expect_used,
        reason = "the key is made at start, and a weak key is worse than no start"
    )]
    let bytes = random::<32>().expect(
        "a console that cannot draw random numbers cannot make the key it keeps sign-ins with",
    );
    #[expect(
        clippy::expect_used,
        reason = "a key deserializes from any text, and hex digits are text"
    )]
    serde_json::from_value(Value::String(hex(&bytes))).expect("a key is made of text")
}

fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|cookies| cookies.split(';'))
        .filter_map(|cookie| cookie.trim().split_once('='))
        .find(|(named, _)| *named == name)
        .map(|(_, value)| value)
}

#[derive(Serialize, Deserialize)]
pub struct Session {
    token: String,
    until: u64,
    person: Value,
}

impl Session {
    pub fn new(token: String, until: SystemTime, person: Value) -> Self {
        Self {
            token,
            until: until
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            person,
        }
    }

    fn lasts(&self) -> Duration {
        (SystemTime::UNIX_EPOCH + Duration::from_secs(self.until))
            .duration_since(SystemTime::now())
            .unwrap_or_default()
    }
}

/// A sign-in under way, as the browser carries it, sealed: control's
/// attempt, and when it ends.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Attempt {
    attempt: String,
    until: u64,
}

pub struct Sessions {
    key: SecretKey,
    attempts: SecretKey,
}

#[derive(Default)]
pub struct Cookies(Vec<HeaderValue>);

impl Cookies {
    pub fn headers(self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in self.0 {
            headers.append(SET_COOKIE, value);
        }
        headers
    }
}

fn set(name: &str, value: &str, lasts: Duration, scheme: Scheme) -> HeaderValue {
    let mut cookie = format!(
        "{name}={value}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}",
        lasts.as_secs()
    );
    if scheme == Scheme::Https {
        cookie.push_str("; Secure");
    }
    #[expect(
        clippy::expect_used,
        reason = "a cookie is made of a fixed name, hex digits, base64url and digits"
    )]
    HeaderValue::try_from(cookie).expect("a cookie is a header value")
}

impl Sessions {
    pub fn new(key: SecretKey) -> Self {
        Self {
            attempts: kek::derive(&key, ATTEMPT_PURPOSE),
            key,
        }
    }

    pub fn carried(headers: &HeaderMap) -> bool {
        cookie(headers, SESSION).is_some_and(|value| !value.is_empty())
    }

    pub fn token(&self, headers: &HeaderMap) -> Option<Token> {
        let sealed = URL_SAFE_NO_PAD.decode(cookie(headers, SESSION)?).ok()?;
        let plain = kek::open(&self.key, &sealed).ok()?;
        let session: Session = serde_json::from_slice(&plain).ok()?;
        (session.lasts() > Duration::ZERO).then(|| Token::new(session.token))
    }

    /// The cookie that carries control's `attempt` in this browser, sealed:
    /// any console of the cluster opens it, nobody can change it, and the
    /// console keeps nothing of it.
    pub fn attempting(&self, attempt: String, scheme: Scheme) -> Result<Cookies, Failure> {
        let until = (SystemTime::now() + ATTEMPT_LIFE)
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let plain = serde_json::to_vec(&Attempt { attempt, until })
            .map_err(|_| Failure::new(Class::Unavailable, "the console cannot seal the sign-in"))?;
        let sealed = kek::seal(&self.attempts, &plain)
            .map_err(|_| Failure::new(Class::Unavailable, "the console cannot seal the sign-in"))?;
        Ok(Cookies(vec![set(
            ATTEMPT,
            &URL_SAFE_NO_PAD.encode(sealed),
            ATTEMPT_LIFE,
            scheme,
        )]))
    }

    /// Control's attempt this browser carries, when a console of this cluster
    /// sealed it and it has not ended.
    pub fn attempt(&self, headers: &HeaderMap) -> Option<String> {
        let sealed = URL_SAFE_NO_PAD.decode(cookie(headers, ATTEMPT)?).ok()?;
        let plain = kek::open(&self.attempts, &sealed).ok()?;
        let carried: Attempt = serde_json::from_slice(&plain).ok()?;
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        (carried.until > now).then_some(carried.attempt)
    }

    pub fn signed_in(&self, session: &Session, scheme: Scheme) -> Result<Cookies, kek::Unsealed> {
        let plain = serde_json::to_vec(session).map_err(|_| kek::Unsealed)?;
        let sealed = URL_SAFE_NO_PAD.encode(kek::seal(&self.key, &plain)?);
        Ok(Cookies(vec![
            set(SESSION, &sealed, session.lasts(), scheme),
            set(ATTEMPT, "", Duration::ZERO, scheme),
        ]))
    }

    /// What lets go of the sign-in under way in the browser: once its
    /// finish has been asked, whatever the answer.
    pub fn let_go(scheme: Scheme) -> Cookies {
        Cookies(vec![set(ATTEMPT, "", Duration::ZERO, scheme)])
    }

    pub fn forget(scheme: Scheme) -> Cookies {
        Cookies(vec![set(SESSION, "", Duration::ZERO, scheme)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn carried(sessions: &Sessions, attempt: &str) -> HeaderMap {
        sent(
            &sessions
                .attempting(attempt.to_owned(), Scheme::Https)
                .expect("an attempt seals"),
            ATTEMPT,
        )
    }

    fn cookie_of(name: &str, value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            COOKIE,
            HeaderValue::from_str(&format!("{name}={value}")).expect("a cookie"),
        );
        headers
    }

    #[test]
    fn a_sign_in_begun_at_one_console_is_finished_at_any_of_the_cluster_and_none_other() {
        let kek = fresh_key();
        let one = Sessions::new(kek::derive(&kek, kek::CONSOLE_COOKIE));
        let other = Sessions::new(kek::derive(&kek, kek::CONSOLE_COOKIE));
        let elsewhere = Sessions::new(kek::derive(&fresh_key(), kek::CONSOLE_COOKIE));
        let browser = carried(&one, "a-1");
        assert_eq!(other.attempt(&browser), Some("a-1".to_owned()));
        assert_eq!(one.attempt(&browser), Some("a-1".to_owned()));
        assert_eq!(elsewhere.attempt(&browser), None);
        let text = browser
            .get(COOKIE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        assert!(!text.contains("a-1"), "{text}");
    }

    #[test]
    fn a_sign_in_changed_ended_or_of_another_kind_is_no_sign_in() {
        let sessions = Sessions::new(fresh_key());
        let browser = carried(&sessions, "a-1");
        let value = browser
            .get(COOKIE)
            .and_then(|value| value.to_str().ok())
            .and_then(|pair| pair.split_once('='))
            .map(|(_, value)| value.to_owned())
            .expect("the attempt's cookie");
        let mut changed = value.clone().into_bytes();
        let last = changed.len() - 1;
        changed[last] = if changed[last] == b'A' { b'B' } else { b'A' };
        let changed = String::from_utf8(changed).expect("base64url");
        assert_eq!(sessions.attempt(&cookie_of(ATTEMPT, &changed)), None);

        let ended = serde_json::to_vec(&Attempt {
            attempt: "a-1".to_owned(),
            until: 1,
        })
        .expect("an attempt");
        let ended = URL_SAFE_NO_PAD.encode(kek::seal(&sessions.attempts, &ended).expect("sealed"));
        assert_eq!(sessions.attempt(&cookie_of(ATTEMPT, &ended)), None);

        let an_earlier_builds = "9f3c".repeat(16);
        assert_eq!(
            sessions.attempt(&cookie_of(ATTEMPT, &an_earlier_builds)),
            None
        );

        let signed = signed(
            &sessions,
            SystemTime::now() + Duration::from_secs(3600),
            Scheme::Https,
        );
        let session = sent(&signed, SESSION)
            .get(COOKIE)
            .and_then(|value| value.to_str().ok())
            .and_then(|pair| pair.split_once('='))
            .map(|(_, value)| value.to_owned())
            .expect("the session's cookie");
        assert_eq!(sessions.attempt(&cookie_of(ATTEMPT, &session)), None);
        assert_eq!(sessions.token(&cookie_of(SESSION, &value)), None);
    }

    fn texts(cookies: &Cookies) -> Vec<String> {
        cookies
            .0
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(str::to_owned)
            .collect()
    }

    fn sent(cookies: &Cookies, name: &str) -> HeaderMap {
        texts(cookies)
            .iter()
            .filter_map(|cookie| cookie.split(';').next())
            .filter(|pair| pair.starts_with(&format!("{name}=")))
            .filter_map(|pair| HeaderValue::from_str(pair).ok())
            .map(|value| (COOKIE, value))
            .collect()
    }

    fn signed(sessions: &Sessions, until: SystemTime, scheme: Scheme) -> Cookies {
        let attempt = sessions
            .attempting("a-1".to_owned(), scheme)
            .expect("an attempt seals");
        let id = sessions
            .attempt(&sent(&attempt, ATTEMPT))
            .expect("the attempt is carried");
        assert_eq!(id, "a-1");
        let session = Session::new(
            "tok-1".to_owned(),
            until,
            serde_json::json!({ "id": "p-1" }),
        );
        sessions
            .signed_in(&session, scheme)
            .expect("a session seals")
    }

    #[test]
    fn a_session_sealed_at_one_console_is_known_at_another_of_the_same_cluster() {
        let kek = fresh_key();
        let one = Sessions::new(kek::derive(&kek, kek::CONSOLE_COOKIE));
        let cookies = signed(
            &one,
            SystemTime::now() + Duration::from_secs(3600),
            Scheme::Https,
        );
        let browser = sent(&cookies, SESSION);
        let other = Sessions::new(kek::derive(&kek, kek::CONSOLE_COOKIE));
        assert_eq!(other.token(&browser), Some(Token::new("tok-1".to_owned())));
        let elsewhere = Sessions::new(kek::derive(&fresh_key(), kek::CONSOLE_COOKIE));
        assert_eq!(elsewhere.token(&browser), None);
        let all = texts(&cookies);
        assert!(all[0].starts_with("virtax-console="), "{all:?}");
        assert!(
            all[0].contains("; HttpOnly; SameSite=Lax; Max-Age=3"),
            "{all:?}"
        );
        assert!(all[0].ends_with("; Secure"), "{all:?}");
        assert!(!all[0].contains("tok-1"), "{all:?}");
        assert_eq!(
            all[1],
            "virtax-console-attempt=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0; Secure"
        );
    }

    #[test]
    fn a_changed_or_ended_session_is_no_session() {
        let sessions = Sessions::new(fresh_key());
        let cookies = signed(
            &sessions,
            SystemTime::now() + Duration::from_secs(3600),
            Scheme::Http,
        );
        assert!(!texts(&cookies)[0].contains("Secure"));
        let pair = texts(&cookies)[0]
            .split(';')
            .next()
            .unwrap_or_default()
            .to_owned();
        let flipped = if pair.ends_with('A') { 'B' } else { 'A' };
        let changed = format!("{}{flipped}", &pair[..pair.len() - 1]);
        let headers: HeaderMap = HeaderValue::from_str(&changed)
            .into_iter()
            .map(|value| (COOKIE, value))
            .collect();
        assert!(Sessions::carried(&headers));
        assert_eq!(sessions.token(&headers), None);
        let ended = signed(
            &sessions,
            SystemTime::now() - Duration::from_secs(1),
            Scheme::Http,
        );
        assert_eq!(sessions.token(&sent(&ended, SESSION)), None);
        assert_eq!(
            texts(&Sessions::forget(Scheme::Https)),
            vec!["virtax-console=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0; Secure".to_owned()]
        );
    }
}
