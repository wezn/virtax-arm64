mod api;
mod failure;
mod live;
mod outside;
mod page;
mod questions;
mod sessions;

use std::sync::Arc;

use axum::Router;
use axum::http::HeaderMap;
use axum::routing::{get, post};

pub use api::{Answers, Api, Area, Asked, Call, Caller, Following, Input, Opening, Token};
pub use failure::{Class, Failure};
pub use virtax_cluster::configuration::SecretKey;
use virtax_cluster::kek;

#[derive(Clone, Debug)]
pub enum Proving {
    Sessions(SecretKey),
    Tried(Token),
}

#[derive(Clone)]
struct Console {
    api: Api,
    sessions: Arc<sessions::Sessions>,
    proving: Proving,
}

impl Console {
    fn proof(&self, headers: &HeaderMap) -> Option<Token> {
        match &self.proving {
            Proving::Sessions(_) => self.sessions.token(headers),
            Proving::Tried(key) => Some(key.clone()),
        }
    }

    fn authenticated(&self, headers: &HeaderMap) -> bool {
        match &self.proving {
            Proving::Sessions(_) => self.sessions.token(headers).is_some(),
            Proving::Tried(_) => false,
        }
    }
}

pub fn console(api: Api, proving: Proving) -> Router {
    let key = match &proving {
        Proving::Sessions(kek) => kek::derive(kek, kek::CONSOLE_COOKIE),
        Proving::Tried(_) => sessions::fresh_key(),
    };
    let console = Console {
        api,
        sessions: Arc::new(sessions::Sessions::new(key)),
        proving,
    };
    Router::new()
        .route(
            "/console/signIn",
            post(questions::sign_in).fallback(page::page),
        )
        .route(
            "/console/signedIn",
            post(questions::signed_in).fallback(page::page),
        )
        .route(
            "/console/signOut",
            post(questions::sign_out).fallback(page::page),
        )
        .route("/console/ask", post(questions::ask).fallback(page::page))
        .route(
            "/console/proving",
            post(questions::proving).fallback(page::page),
        )
        .route("/live/follow", get(live::follow).fallback(page::page))
        .fallback(page::page)
        .layer(axum::middleware::from_fn_with_state(
            console.clone(),
            trace_http,
        ))
        .layer(axum::middleware::from_fn(outside::same_origin))
        .layer(axum::middleware::from_fn(measure_http))
        .layer(axum::middleware::map_response(outside::shielded))
        .with_state(console)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConsoleRoute {
    Question(&'static str),
    Live,
    Spa,
}

impl ConsoleRoute {
    fn of(method: &axum::http::Method, path: &str) -> Self {
        match (method, path) {
            (&axum::http::Method::POST, "/console/signIn") => Self::Question("/console/signIn"),
            (&axum::http::Method::POST, "/console/signedIn") => Self::Question("/console/signedIn"),
            (&axum::http::Method::POST, "/console/signOut") => Self::Question("/console/signOut"),
            (&axum::http::Method::POST, "/console/ask") => Self::Question("/console/ask"),
            (&axum::http::Method::POST, "/console/proving") => Self::Question("/console/proving"),
            (&axum::http::Method::GET, "/live/follow") => Self::Live,
            _ => Self::Spa,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Question(route) => route,
            Self::Live => "/live/follow",
            Self::Spa => "spa",
        }
    }
}

async fn measure_http(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let started = std::time::Instant::now();
    let method = virtax_program::telemetry::http::method_name(request.method());
    let route = ConsoleRoute::of(request.method(), request.uri().path());
    let response = next.run(request).await;
    virtax_program::telemetry::http::record_http_server_metrics(
        method,
        route.label(),
        response.status().as_u16(),
        started.elapsed().as_secs_f64(),
    );
    response
}

async fn trace_http(
    axum::extract::State(console): axum::extract::State<Console>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use tracing::Instrument;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    let ConsoleRoute::Question(matched) = ConsoleRoute::of(request.method(), request.uri().path())
    else {
        return next.run(request).await;
    };
    let span = tracing::info_span!(
        parent: None,
        "http.server",
        otel.name = format_args!("POST {matched}"),
        otel.kind = "server",
        http.request.method = "POST",
        http.route = matched,
    );
    if console.authenticated(request.headers()) {
        let parent = virtax_program::telemetry::propagate::extract_http(request.headers());
        let _ = span.set_parent(parent);
    }
    let response = next.run(request).instrument(span.clone()).await;
    let reason = response
        .extensions()
        .get::<failure::FailureReason>()
        .map(|r| r.0.as_str());
    virtax_program::telemetry::http::finish_http_server_span(
        &span,
        response.status().as_u16(),
        reason,
    );
    response
}

#[cfg(test)]
mod route_tests {
    use axum::http::Method;

    use super::ConsoleRoute;

    #[test]
    fn a_route_label_is_the_matched_pattern_or_spa() {
        for (method, path, label) in [
            (Method::POST, "/console/signIn", "/console/signIn"),
            (Method::POST, "/console/signedIn", "/console/signedIn"),
            (Method::POST, "/console/signOut", "/console/signOut"),
            (Method::POST, "/console/ask", "/console/ask"),
            (Method::POST, "/console/proving", "/console/proving"),
            (Method::GET, "/live/follow", "/live/follow"),
            (Method::GET, "/console/ask", "spa"),
            (Method::GET, "/machines/mch_123?x=1", "spa"),
            (Method::POST, "/anything/else", "spa"),
            (Method::GET, "/", "spa"),
        ] {
            assert_eq!(
                ConsoleRoute::of(&method, path).label(),
                label,
                "{method} {path}"
            );
        }
    }

    #[test]
    fn only_question_routes_open_a_span() {
        assert!(matches!(
            ConsoleRoute::of(&Method::POST, "/console/ask"),
            ConsoleRoute::Question(_)
        ));
        assert!(!matches!(
            ConsoleRoute::of(&Method::GET, "/live/follow"),
            ConsoleRoute::Question(_)
        ));
        assert!(!matches!(
            ConsoleRoute::of(&Method::GET, "/"),
            ConsoleRoute::Question(_)
        ));
    }

    #[test]
    fn an_unknown_method_is_one_label() {
        let minted = Method::from_bytes(b"MINTED123").unwrap();
        assert_eq!(
            virtax_program::telemetry::http::method_name(&minted),
            virtax_program::telemetry::grpc::OTHER
        );
        assert_eq!(
            virtax_program::telemetry::http::method_name(&Method::POST),
            "POST"
        );
    }
}
