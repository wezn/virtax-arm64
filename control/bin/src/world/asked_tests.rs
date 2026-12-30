use std::net::SocketAddr;

use hickory_proto::op::{Message, MessageType, Query};
use hickory_proto::rr::{Name, RecordType};
use tokio::net::UdpSocket;

use super::{asked, query_for, resolvers_in};

/// An answer to `query`, named by `id`, truncated or not.
fn answer_to(query: &Message, id: u16, truncated: bool) -> Vec<u8> {
    let mut answer = Message::response(id, query.metadata.op_code);
    answer.metadata.message_type = MessageType::Response;
    answer.metadata.truncation = truncated;
    for question in &query.queries {
        answer.add_query(question.clone());
    }
    answer.to_vec().unwrap()
}

/// A resolver at 127.0.0.1 and another socket beside it, which answers
/// first in the resolver's place: what the probe takes is the resolver's
/// own answer to its own query.
#[tokio::test]
async fn the_probe_takes_only_its_resolver_s_answer_to_its_own_query() {
    let resolver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let at: SocketAddr = resolver.local_addr().unwrap();
    let forger = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let query = query_for("app.example.com.", RecordType::A).unwrap();
    let asking = tokio::spawn({
        let query = query.clone();
        async move { asked(at, &query).await }
    });
    let mut buffer = vec![0; 4096];
    let (length, from) = resolver.recv_from(&mut buffer).await.unwrap();
    let heard = Message::from_vec(&buffer[..length]).unwrap();
    assert_eq!(heard.queries, query.queries);
    forger
        .send_to(&answer_to(&heard, heard.metadata.id, false), from)
        .await
        .unwrap();
    resolver
        .send_to(
            &answer_to(&heard, heard.metadata.id.wrapping_add(1), false),
            from,
        )
        .await
        .unwrap();
    let mut other = heard.clone();
    other.queries = vec![Query::query(
        Name::from_ascii("other.example.com.").unwrap(),
        RecordType::A,
    )];
    resolver
        .send_to(&answer_to(&other, heard.metadata.id, false), from)
        .await
        .unwrap();
    resolver
        .send_to(&heard.to_vec().unwrap(), from)
        .await
        .unwrap();
    let mut right = answer_to(&heard, heard.metadata.id, false);
    let mut marked = Message::from_vec(&right).unwrap();
    marked.metadata.authoritative = true;
    right = marked.to_vec().unwrap();
    resolver.send_to(&right, from).await.unwrap();
    let taken = asking
        .await
        .unwrap()
        .expect("the resolver's answer is taken");
    assert!(
        taken.metadata.authoritative,
        "the answer taken is the right one: {taken:?}"
    );
}

#[tokio::test]
async fn a_truncated_answer_is_no_answer() {
    let resolver = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let at: SocketAddr = resolver.local_addr().unwrap();
    let query = query_for("app.example.com.", RecordType::NS).unwrap();
    let asking = tokio::spawn({
        let query = query.clone();
        async move { asked(at, &query).await }
    });
    let mut buffer = vec![0; 4096];
    let (length, from) = resolver.recv_from(&mut buffer).await.unwrap();
    let heard = Message::from_vec(&buffer[..length]).unwrap();
    resolver
        .send_to(&answer_to(&heard, heard.metadata.id, true), from)
        .await
        .unwrap();
    assert!(asking.await.unwrap().is_none());
}

#[test]
fn a_nameserver_line_with_a_comment_names_its_resolver() {
    let found = resolvers_in(
        "# the host's\nnameserver 192.0.2.1 # primary\nnameserver 2001:db8::53;second\n  nameserver\t192.0.2.3\nsearch example.com\nnameservers 192.0.2.9\n",
    );
    assert_eq!(
        found,
        [
            "192.0.2.1:53".parse::<SocketAddr>().unwrap(),
            "[2001:db8::53]:53".parse().unwrap(),
            "192.0.2.3:53".parse().unwrap(),
        ]
    );
}

#[test]
fn at_most_three_resolvers_are_asked_as_the_c_library_asks_them() {
    let found = resolvers_in(
        "nameserver not-an-address\nnameserver 192.0.2.1\nnameserver 192.0.2.2\nnameserver 192.0.2.3\nnameserver 192.0.2.4\n",
    );
    assert_eq!(
        found,
        [
            "192.0.2.1:53".parse::<SocketAddr>().unwrap(),
            "192.0.2.2:53".parse().unwrap(),
            "192.0.2.3:53".parse().unwrap(),
        ]
    );
}

#[test]
fn a_link_local_resolver_is_asked_on_the_interface_its_scope_names() {
    // SAFETY: if_nametoindex reads a name that ends in a zero byte.
    let lo = unsafe { libc::if_nametoindex(c"lo".as_ptr()) };
    assert_ne!(lo, 0, "the loopback has an index");
    let found = resolvers_in(
        "nameserver fe80::1%lo\nnameserver fe80::2%7\nnameserver fe80::3%no-such-interface\n",
    );
    assert_eq!(
        found,
        [
            SocketAddr::V6(std::net::SocketAddrV6::new(
                "fe80::1".parse().unwrap(),
                53,
                0,
                lo
            )),
            SocketAddr::V6(std::net::SocketAddrV6::new(
                "fe80::2".parse().unwrap(),
                53,
                0,
                7
            )),
        ]
    );
}
