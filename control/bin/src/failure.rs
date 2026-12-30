use prost::Message;
use tonic::{Code, Status};

#[derive(Clone, PartialEq, Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

pub fn encoded(code: Code, reason: &str, name: &str, detail: Vec<u8>) -> Status {
    let details = RpcStatus {
        code: code as i32,
        message: reason.to_owned(),
        details: vec![Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: detail,
        }],
    }
    .encode_to_vec();
    Status::with_details(code, reason, details.into())
}

pub fn failure(code: Code, reason: &str, name: &str, detail: &impl Message) -> Status {
    encoded(code, reason, name, detail.encode_to_vec())
}

/// The refusal of a request that leaves out `field`, a field its operation
/// does not mark optional: it is never read as its default.
pub fn not_given(field: &Field) -> Status {
    let name = named(field);
    failure(
        Code::InvalidArgument,
        &format!("the request leaves out {name}"),
        "virtax.NotGiven",
        &virtax_machine::refused::NotGiven { field: name },
    )
}

/// `value`, or the refusal of a request that leaves out `field`.
pub fn given<T>(value: Option<T>, field: &Field) -> Result<T, Status> {
    value.ok_or_else(|| not_given(field))
}

/// A field of a request: the way to it from the top of the request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field(Vec<Step>);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Step {
    Name(String),
    At(usize),
    Key(String),
}

impl Field {
    /// The field `name` at the top of the request.
    pub fn of(name: &str) -> Self {
        Self(vec![Step::Name(name.to_owned())])
    }

    /// The field `name` of this one.
    #[must_use]
    pub fn then(&self, name: &str) -> Self {
        self.with(Step::Name(name.to_owned()))
    }

    /// The element at `index` of this repeated field.
    #[must_use]
    pub fn at(&self, index: usize) -> Self {
        self.with(Step::At(index))
    }

    /// The entry under `key` of this map.
    #[must_use]
    pub fn key(&self, key: &str) -> Self {
        self.with(Step::Key(key.to_owned()))
    }

    fn with(&self, step: Step) -> Self {
        let mut steps = self.0.clone();
        steps.push(step);
        Self(steps)
    }
}

/// The one place a field's name is written: its path from the top of the
/// request in the protocol's spelling, such as `to.machine`,
/// `devices[2].kind` or `env["A"]`.
fn named(field: &Field) -> String {
    let mut name = String::new();
    for step in &field.0 {
        match step {
            Step::Name(part) if name.is_empty() => name.push_str(part),
            Step::Name(part) => {
                name.push('.');
                name.push_str(part);
            }
            Step::At(index) => name.push_str(&format!("[{index}]")),
            Step::Key(key) => name.push_str(&format!("[{key:?}]")),
        }
    }
    name
}

pub fn no_leader() -> Status {
    failure(
        Code::Unavailable,
        "no control node is leading right now",
        "virtax.cluster.NoLeader",
        &virtax_cluster::proto::NoLeader {},
    )
}

pub fn outcome_unknown(why: &str) -> Status {
    failure(
        Code::Unavailable,
        "the change may or may not have been made: ask again before trying again",
        "virtax.cluster.OutcomeUnknown",
        &virtax_cluster::proto::OutcomeUnknown {
            why: why.to_owned(),
        },
    )
}

pub fn not_proposed(error: &virtax_cluster::NotProposed) -> Status {
    match error {
        virtax_cluster::NotProposed::NoLeader => no_leader(),
        virtax_cluster::NotProposed::Unknown(why) => outcome_unknown(why),
        virtax_cluster::NotProposed::TooLarge { size, most } => failure(
            Code::InvalidArgument,
            "the change is larger than the cluster takes in one change",
            "virtax.cluster.ChangeTooLarge",
            &virtax_cluster::proto::ChangeTooLarge {
                size: u64::try_from(*size).unwrap_or(u64::MAX),
                most: u64::try_from(*most).unwrap_or(u64::MAX),
            },
        ),
        virtax_cluster::NotProposed::KeyTooLong { kind, length, most } => failure(
            Code::InvalidArgument,
            "the change makes something whose key is longer than a node can keep",
            "virtax.cluster.KeyTooLong",
            &virtax_cluster::proto::KeyTooLong {
                kind: kind.clone(),
                length: u64::try_from(*length).unwrap_or(u64::MAX),
                most: u64::try_from(*most).unwrap_or(u64::MAX),
            },
        ),
    }
}

/// The longest name a node joins under, in bytes, as a name in DNS is.
pub const LONGEST_NODE_NAME: usize = 253;

/// The refusal of a join under a name longer than [`LONGEST_NODE_NAME`].
pub fn node_name_too_long(length: usize) -> Status {
    failure(
        Code::InvalidArgument,
        "a node's name is at most 253 bytes",
        "virtax.cluster.NodeNameTooLong",
        &virtax_cluster::proto::NodeNameTooLong {
            length: u64::try_from(length).unwrap_or(u64::MAX),
            most: LONGEST_NODE_NAME as u64,
        },
    )
}

/// What a join of a worker at another address than an IPv4 one is told.
pub const WORKER_AT_AN_IPV4_ADDRESS: &str = "a worker joins at an IPv4 address, as the packet path to its machines is IPv4: neither a host name nor an IPv6 address will do (a control node's may be either)";

/// The refusal of a join of a worker at `at`, which is no IPv4 address.
pub fn worker_not_at_an_ipv4_address(at: &str) -> Status {
    failure(
        Code::InvalidArgument,
        WORKER_AT_AN_IPV4_ADDRESS,
        "virtax.cluster.WorkerNotAtAnIpv4Address",
        &virtax_cluster::proto::WorkerNotAtAnIpv4Address { at: at.to_owned() },
    )
}

pub fn refused<F: virtax_cluster::apply::Failure>(failure: &F) -> Status {
    self::failure(F::CLASS.code(), F::REASON, F::NAME, failure)
}

fn decoded(status: &Status) -> Option<RpcStatus> {
    RpcStatus::decode(status.details()).ok()
}

/// The cluster's refusal as the caller is answered it, the same whether it
/// was found before proposing or by applying the change.
pub fn of_refusal(refusal: virtax_cluster::apply::Refusal) -> Status {
    encoded(
        Code::from_i32(refusal.code),
        &refusal.reason,
        &refusal.detail_type,
        refusal.detail,
    )
}

pub fn detail_name(status: &Status) -> Option<String> {
    let decoded = decoded(status)?;
    let detail = decoded.details.first()?;
    detail
        .type_url
        .strip_prefix("type.googleapis.com/")
        .map(str::to_owned)
}

/// The detail `status` carries, when it is a `T`.
pub fn detail_of<T: virtax_cluster::apply::Named + Default>(status: &Status) -> Option<T> {
    let detail = decoded(status)?.details.into_iter().next()?;
    (detail.type_url.strip_prefix("type.googleapis.com/") == Some(T::NAME))
        .then(|| T::decode(detail.value.as_slice()).ok())
        .flatten()
}

pub fn renamed(status: &Status, name: &str) -> Status {
    let detail = decoded(status)
        .and_then(|decoded| decoded.details.into_iter().next())
        .map(|detail| detail.value)
        .unwrap_or_default();
    encoded(status.code(), status.message(), name, detail)
}

#[cfg(test)]
mod field_tests {
    use super::{Field, named};

    #[test]
    fn a_field_is_named_by_its_path_from_the_top_of_the_request() {
        assert_eq!(named(&Field::of("egress")), "egress");
        assert_eq!(named(&Field::of("to").then("machine")), "to.machine");
        assert_eq!(
            named(&Field::of("devices").at(2).then("kind")),
            "devices[2].kind"
        );
        assert_eq!(named(&Field::of("env").key("A")), r#"env["A"]"#);
        assert_eq!(named(&Field::of("secrets").key("")), r#"secrets[""]"#);
        assert_eq!(named(&Field::of("env").key("a\"b")), r#"env["a\"b"]"#);
    }
}
