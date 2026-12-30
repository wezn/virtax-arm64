use std::sync::LazyLock;
use std::time::Instant;

use hickory_proto::op::ResponseCode;
use hickory_proto::rr::RecordType;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, UpDownCounter};
use virtax_program::telemetry::grpc::OTHER;
use virtax_program::telemetry::metrics::ingress;

struct Instruments {
    connections: UpDownCounter<i64>,
    connections_total: Counter<u64>,
    http_requests: Counter<u64>,
    http_duration: Histogram<f64>,
    queries: Counter<u64>,
    duration: Histogram<f64>,
}

static INSTRUMENTS: LazyLock<Instruments> = LazyLock::new(|| {
    let meter = opentelemetry::global::meter("virtax-ingress");
    Instruments {
        connections: meter
            .i64_up_down_counter(ingress::CONNECTIONS_ACTIVE)
            .with_unit("{connection}")
            .build(),
        connections_total: meter
            .u64_counter(ingress::CONNECTIONS)
            .with_unit("{connection}")
            .build(),
        http_requests: meter
            .u64_counter(ingress::HTTP_REQUESTS)
            .with_unit("{request}")
            .build(),
        http_duration: meter
            .f64_histogram(ingress::HTTP_DURATION)
            .with_unit("s")
            .build(),
        queries: meter
            .u64_counter(ingress::DNS_QUERIES)
            .with_unit("{query}")
            .build(),
        duration: meter
            .f64_histogram(ingress::DNS_DURATION)
            .with_unit("s")
            .build(),
    }
});

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Host,
    Gateway,
}

impl Kind {
    fn attribute(self) -> [KeyValue; 1] {
        [KeyValue::new(
            "virtax.ingress.kind",
            match self {
                Self::Host => "host",
                Self::Gateway => "gateway",
            },
        )]
    }
}

pub struct Active(Kind);

impl Active {
    pub fn enter(kind: Kind) -> Self {
        INSTRUMENTS.connections.add(1, &kind.attribute());
        Self(kind)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        INSTRUMENTS.connections.add(-1, &self.0.attribute());
    }
}

pub fn connected(kind: Kind, ok: bool) {
    let outcome = if ok { "ok" } else { "error" };
    INSTRUMENTS.connections_total.add(
        1,
        &[
            kind.attribute()[0].clone(),
            KeyValue::new("virtax.outcome", outcome),
        ],
    );
}

/// A connection to a host's ports closed at once, beyond what the node
/// holds or what its caller's address may have.
pub fn connection_refused_at_bounds() {
    INSTRUMENTS.connections_total.add(
        1,
        &[
            Kind::Host.attribute()[0].clone(),
            KeyValue::new("virtax.outcome", "at_bounds"),
        ],
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamKind {
    Machine,
    Console,
}

impl UpstreamKind {
    fn name(self) -> &'static str {
        match self {
            Self::Machine => "machine",
            Self::Console => "console",
        }
    }
}

fn status_class(code: u16) -> &'static str {
    match code {
        100..=199 => "1xx",
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => OTHER,
    }
}

pub fn http_forwarded(upstream: UpstreamKind, status: u16, since: Instant) {
    let up = KeyValue::new("virtax.ingress.upstream", upstream.name());
    INSTRUMENTS.http_requests.add(
        1,
        &[
            up.clone(),
            KeyValue::new("http.response.status_class", status_class(status)),
        ],
    );
    INSTRUMENTS
        .http_duration
        .record(since.elapsed().as_secs_f64(), &[up]);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    Nothing,
    Type(RecordType),
}

impl Asked {
    fn name(self) -> String {
        match self {
            Self::Nothing => "NONE".to_owned(),
            Self::Type(RecordType::Unknown(_)) => OTHER.to_owned(),
            Self::Type(kind) => kind.to_string(),
        }
    }
}

pub fn mnemonic(code: ResponseCode) -> &'static str {
    match code {
        ResponseCode::NoError => "NOERROR",
        ResponseCode::FormErr => "FORMERR",
        ResponseCode::ServFail => "SERVFAIL",
        ResponseCode::NXDomain => "NXDOMAIN",
        ResponseCode::NotImp => "NOTIMP",
        ResponseCode::Refused => "REFUSED",
        ResponseCode::YXDomain => "YXDOMAIN",
        ResponseCode::YXRRSet => "YXRRSET",
        ResponseCode::NXRRSet => "NXRRSET",
        ResponseCode::NotAuth => "NOTAUTH",
        ResponseCode::NotZone => "NOTZONE",
        ResponseCode::BADVERS => "BADVERS",
        ResponseCode::BADSIG => "BADSIG",
        ResponseCode::BADKEY => "BADKEY",
        ResponseCode::BADTIME => "BADTIME",
        ResponseCode::BADMODE => "BADMODE",
        ResponseCode::BADNAME => "BADNAME",
        ResponseCode::BADALG => "BADALG",
        ResponseCode::BADTRUNC => "BADTRUNC",
        ResponseCode::BADCOOKIE => "BADCOOKIE",
        ResponseCode::Unknown(_) => OTHER,
    }
}

pub fn answered(asked: Asked, code: ResponseCode, since: Instant) {
    let code = KeyValue::new("dns.response.code", mnemonic(code));
    INSTRUMENTS.queries.add(
        1,
        &[
            KeyValue::new("dns.question.type", asked.name()),
            code.clone(),
        ],
    );
    INSTRUMENTS
        .duration
        .record(since.elapsed().as_secs_f64(), &[code]);
}
