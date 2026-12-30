use std::convert::Infallible;
use std::net::IpAddr;

use bytes::Bytes;
use http::header::{self, HeaderValue};
use http::uri::Authority;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;

use super::preface::Ends;
use crate::addresses;
use crate::state::{DnsName, Learned, Mode, Served, View};

const CHALLENGES: &str = "/.well-known/acme-challenge/";

#[derive(Debug, PartialEq, Eq)]
enum Answer {
    Proof(String),
    Redirect(String),
    Refused,
}

pub async fn connection(stream: TcpStream, ends: Ends, learned: Learned) {
    let caller = ends.caller.ip();
    let service = hyper::service::service_fn(move |request: Request<Incoming>| {
        let view = learned.borrow().clone();
        async move { Ok::<_, Infallible>(respond(answer(&view, caller, &request))) }
    });
    // A request's whole head within the bound, the first and each after:
    // hyper times a head from when it waits for one, so a connection with
    // no request is closed after that while too.
    if let Err(error) = hyper::server::conn::http1::Builder::new()
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(super::bounds::SHOW_WITHIN)
        .serve_connection(TokioIo::new(stream), service)
        .await
    {
        tracing::debug!(caller = %ends.caller, %error, "a connection to port 80 ended");
    }
}

fn answer<B>(view: &View, caller: IpAddr, request: &Request<B>) -> Answer {
    if request.method() == Method::GET
        && let Some(token) = request.uri().path().strip_prefix(CHALLENGES)
    {
        return view.challenge(token).map_or(Answer::Refused, |challenge| {
            Answer::Proof(challenge.answer.clone())
        });
    }
    let Some(name) = asked_for(request) else {
        return Answer::Refused;
    };
    let from = match view.served_for(&name) {
        Some(Served::Own(own)) => own.from.as_deref(),
        Some(Served::Host(host)) => match host.mode {
            Mode::Http { .. } => host.from.as_deref(),
            Mode::Tls { .. } | Mode::Pass => return Answer::Refused,
        },
        None => return Answer::Refused,
    };
    match addresses::allowed(from, caller) {
        true => redirect(&name, request),
        false => Answer::Refused,
    }
}

fn redirect<B>(name: &DnsName, request: &Request<B>) -> Answer {
    let path = request
        .uri()
        .path_and_query()
        .map_or("/", http::uri::PathAndQuery::as_str);
    Answer::Redirect(format!("https://{name}{path}"))
}

fn asked_for<B>(request: &Request<B>) -> Option<DnsName> {
    let authority = match request.headers().get(header::HOST) {
        Some(host) => host.to_str().ok()?.parse::<Authority>().ok()?,
        None => request.uri().authority()?.clone(),
    };
    authority.host().parse().ok()
}

fn respond(answer: Answer) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::new()));
    match answer {
        Answer::Proof(proof) => {
            *response.body_mut() = Full::new(Bytes::from(proof));
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        }
        Answer::Redirect(to) => {
            *response.status_mut() = StatusCode::PERMANENT_REDIRECT;
            if let Ok(location) = HeaderValue::from_str(&to) {
                response.headers_mut().insert(header::LOCATION, location);
            }
        }
        Answer::Refused => *response.status_mut() = StatusCode::NOT_FOUND,
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    const VIEW: &str = r#"
        [[hosts]]
        id = "web"
        hostname = "*.example.com"
        mode = "http"
        certificate = "c1"
        to = { machine = "m1", port = 8080 }

        [[hosts]]
        id = "through"
        hostname = "pass.example.com"
        mode = "pass"
        to = { machine = "m1", port = 8443 }

        [[challenges]]
        token = "abc"
        answer = "abc.key"
    "#;

    fn ask(view: &View, host: &str, path: &str) -> Answer {
        let request = Request::get(path).header("host", host).body(()).unwrap();
        answer(view, IpAddr::from([192, 0, 2, 7]), &request)
    }

    #[test]
    fn port_80_proves_redirects_and_refuses() {
        let view: View = toml::from_str(VIEW).unwrap();
        assert_eq!(
            ask(&view, "x", "/.well-known/acme-challenge/abc"),
            Answer::Proof("abc.key".to_owned())
        );
        assert_eq!(
            ask(&view, "a.example.com", "/.well-known/acme-challenge/nope"),
            Answer::Refused
        );
        assert_eq!(
            ask(&view, "A.example.com:80", "/p?q=1"),
            Answer::Redirect("https://a.example.com/p?q=1".to_owned())
        );
        assert_eq!(ask(&view, "pass.example.com", "/"), Answer::Refused);
        assert_eq!(ask(&view, "other.org", "/"), Answer::Refused);
    }

    /// The cluster's own names on port 80 answer only the callers their
    /// `from` lets in, as a host's do: one it doesn't is refused, not sent on
    /// to 443.
    #[test]
    fn the_clusters_own_names_on_port_80_answer_only_the_callers_they_let_in() {
        let view: View = toml::from_str(
            r#"
            [[own-names]]
            program = "api"
            hostname = "api.example.com"
            certificate = "c2"
            from = ["198.51.100.0/24"]

            [[own-names]]
            program = "console"
            hostname = "console.example.com"
            certificate = "c3"
            "#,
        )
        .unwrap();
        let asked = |caller: [u8; 4], host: &str| {
            let request = Request::get("/p").header("host", host).body(()).unwrap();
            answer(&view, IpAddr::from(caller), &request)
        };
        assert_eq!(asked([192, 0, 2, 7], "api.example.com"), Answer::Refused);
        assert_eq!(
            asked([198, 51, 100, 9], "api.example.com"),
            Answer::Redirect("https://api.example.com/p".to_owned())
        );
        assert_eq!(
            asked([192, 0, 2, 7], "console.example.com"),
            Answer::Redirect("https://console.example.com/p".to_owned()),
            "a name with no from lets every caller in"
        );
    }
}
