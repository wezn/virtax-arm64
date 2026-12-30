use std::time::{Duration, SystemTime};

use axum::Json;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use prost_reflect::{DynamicMessage, Value as Field};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::{Console, Proving};
use virtax_client::shape;

use crate::api::{Asked, Call, Caller, Own};
use crate::failure::{Class, Failure};
use crate::outside::Scheme;
use crate::sessions::{Session, Sessions};

#[derive(Deserialize)]
struct SignedIn {
    answer: String,
}

/// The browser asking, as the ingress node that carried its request names
/// it, with what it says of it: handed on as it came, with this console's
/// own peer (`via`), for control to judge whether an ingress node carried
/// it. None when no node named one, or this console's peer is not known.
fn browser(headers: &HeaderMap, via: Option<std::net::IpAddr>) -> Option<crate::api::Browser> {
    let header = |name: &str| {
        headers
            .get(name)?
            .to_str()
            .ok()?
            .parse::<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>()
            .ok()
    };
    Some(crate::api::Browser {
        named: header(crate::api::BROWSER)?,
        said: header(crate::api::BROWSER_VOUCH)?,
        via: via?,
    })
}

pub async fn sign_in(
    State(console): State<Console>,
    peer: Option<axum::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>>,
    headers: HeaderMap,
) -> Response {
    let via = peer.map(|axum::Extension(axum::extract::ConnectInfo(peer))| peer.ip());
    let begun = match console
        .api
        .call_for(
            Asked::own(Own::Begin, json!({})),
            None,
            browser(&headers, via),
        )
        .await
    {
        Ok(begun) => begun,
        Err(failure) => return failure.into_response(),
    };
    let (attempt, at) = match (text(&begun, "attempt"), text(&begun, "at")) {
        (Ok(attempt), Ok(at)) => (attempt, at),
        (Err(failure), _) | (_, Err(failure)) => return failure.into_response(),
    };
    let cookie = match console.sessions.attempting(attempt, Scheme::of(&headers)) {
        Ok(cookie) => cookie,
        Err(failure) => return failure.into_response(),
    };
    (cookie.headers(), Json(json!({ "at": at }))).into_response()
}

pub async fn signed_in(
    State(console): State<Console>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request: SignedIn = match parse(&body) {
        Ok(request) => request,
        Err(failure) => return failure.into_response(),
    };
    let scheme = Scheme::of(&headers);
    let let_go = || Sessions::let_go(scheme).headers();
    let Some(attempt) = console.sessions.attempt(&headers) else {
        return (let_go(), Failure::no_such_attempt().into_response()).into_response();
    };
    let finishing = Asked::own(
        Own::Finish,
        json!({ "attempt": attempt, "answer": request.answer }),
    );
    let session = match console.api.call(finishing, None).await {
        Ok(session) => session,
        Err(failure) => return (let_go(), failure.into_response()).into_response(),
    };
    let (token, until) = match kept(&session) {
        Ok(kept) => kept,
        Err(failure) => return (let_go(), failure.into_response()).into_response(),
    };
    let answer = match shape::to_json(&session) {
        Value::Object(mut fields) => {
            let mut answer = Map::new();
            for name in ["person", "until"] {
                if let Some(value) = fields.remove(name) {
                    answer.insert(name.to_owned(), value);
                }
            }
            answer
        }
        _ => return (let_go(), unexpected("finish").into_response()).into_response(),
    };
    let person = answer.get("person").cloned().unwrap_or(Value::Null);
    let cookies = match console
        .sessions
        .signed_in(&Session::new(token, until, person), scheme)
    {
        Ok(cookies) => cookies,
        Err(_) => {
            return (
                let_go(),
                Failure::new(Class::Unavailable, "the console cannot seal the session")
                    .into_response(),
            )
                .into_response();
        }
    };
    (cookies.headers(), Json(Value::Object(answer))).into_response()
}

pub async fn sign_out(State(console): State<Console>, headers: HeaderMap) -> Response {
    let scheme = Scheme::of(&headers);
    let Some(token) = console.sessions.token(&headers) else {
        return signed_out(Failure::unproven().into_response(), &headers, scheme);
    };
    match console
        .api
        .ask(Asked::own(Own::SignOut, json!({})), Some(&token))
        .await
    {
        Ok(answer) => (Sessions::forget(scheme).headers(), Json(answer)).into_response(),
        Err(failure) if unproven(&failure) => signed_out(failure.into_response(), &headers, scheme),
        Err(failure) => failure.into_response(),
    }
}

fn unproven(failure: &Failure) -> bool {
    let known = Failure::unproven();
    failure.class == known.class && failure.reason == known.reason
}

fn signed_out(mut response: Response, headers: &HeaderMap, scheme: Scheme) -> Response {
    if Sessions::carried(headers) {
        response
            .headers_mut()
            .extend(Sessions::forget(scheme).headers());
    }
    response
}

pub async fn ask(State(console): State<Console>, headers: HeaderMap, body: Bytes) -> Response {
    let asked = match parse::<Call>(&body).and_then(Asked::parse) {
        Ok(asked) => asked,
        Err(failure) => return failure.into_response(),
    };
    let token = console.proof(&headers);
    let proof = match (asked.caller(), &token) {
        (Caller::Needed, None) => {
            return signed_out(
                Failure::unproven().into_response(),
                &headers,
                Scheme::of(&headers),
            );
        }
        (Caller::Needed, Some(token)) => Some(token),
        (Caller::NotNeeded, _) => None,
    };
    match console.api.ask(asked, proof).await {
        Ok(answer) => Json(answer).into_response(),
        Err(failure) if unproven(&failure) && matches!(console.proving, Proving::Sessions(_)) => {
            signed_out(failure.into_response(), &headers, Scheme::of(&headers))
        }
        Err(failure) => failure.into_response(),
    }
}

fn parse<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, Failure> {
    serde_json::from_slice(body).map_err(|error| {
        Failure::new(
            Class::Invalid,
            "the request is not what the operation takes",
        )
        .with("error", error.to_string())
    })
}

fn text(message: &DynamicMessage, name: &str) -> Result<String, Failure> {
    match message.get_field_by_name(name).as_deref() {
        Some(Field::String(text)) => Ok(text.clone()),
        _ => Err(unexpected(name)),
    }
}

fn kept(session: &DynamicMessage) -> Result<(String, SystemTime), Failure> {
    let token = text(session, "token")?;
    let until = match session.get_field_by_name("until").as_deref() {
        Some(Field::Message(until)) => match until.get_field_by_name("seconds").as_deref() {
            Some(Field::I64(seconds)) => u64::try_from(*seconds)
                .ok()
                .map(|seconds| SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)),
            _ => None,
        },
        _ => None,
    }
    .ok_or_else(|| unexpected("until"))?;
    Ok((token, until))
}

fn unexpected(field: &str) -> Failure {
    Failure::new(
        Class::Unavailable,
        "the control API answered a sign-in without what the console needs",
    )
    .with("field", field)
}

pub async fn proving(State(console): State<Console>) -> Json<Value> {
    Json(json!({ "proving": match console.proving {
        Proving::Sessions(_) => "sessions",
        Proving::Tried(_) => "key",
    } }))
}
