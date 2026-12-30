use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use bytes::Bytes;
use virtax_bucket::{
    Addressing, Client, Condition, Config, Credentials, Deadlines, Endpoint, Error, Key, Piece,
    Provider, Range, Secret, Service, Wire,
};
use virtax_bucket_store::{ACCESS_KEY, BUCKET, SECRET_KEY, Store, Wrong};

async fn client_of(store: &Store, service: Service) -> Client {
    Client::connect(config_of(store, service).await)
        .await
        .expect("connected")
}

/// The configuration of a client of `store`, served from now on.
async fn config_of(store: &Store, service: Service) -> Config {
    let (at, _task) = store.serve().await.expect("served");
    std::mem::forget(_task);
    Config {
        endpoint: Endpoint {
            host: at.ip().to_string(),
            port: at.port(),
            address: None,
        },
        bucket: BUCKET.to_owned(),
        region: "us-east-1".to_owned(),
        addressing: Addressing::Path,
        service,
        credentials: Provider::fixed(Credentials {
            access_key: ACCESS_KEY.to_owned(),
            secret: Secret::new(SECRET_KEY.to_owned()),
            token: None,
        }),
        wire: Wire::Plain,
        deadlines: Deadlines {
            connect: Duration::from_secs(2),
            first_byte: Duration::from_secs(2),
            stall: Duration::from_secs(2),
            ..Deadlines::default()
        },
    }
}

fn key(text: &str) -> Key {
    Key::new(text).expect("a key")
}

fn range(start: u64, len: u64) -> Range {
    Range::new(start, NonZeroU64::new(len).expect("not empty"))
}

fn pattern(len: usize) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|n| u8::try_from(n % 251).unwrap_or(0))
            .collect::<Vec<_>>(),
    )
}

#[tokio::test]
async fn a_ranged_get_fills_the_buffer_with_exactly_those_bytes() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    let piece = pattern(4 << 20);
    client
        .put(&key("pool/0/0"), piece.clone(), &Condition::Always)
        .await
        .expect("put");
    assert_eq!(store.object("pool/0/0").as_deref(), Some(&piece[..]));
    let mut into = vec![0u8; 65_536];
    client
        .get(&key("pool/0/0"), range(1_000_000, 65_536), &mut into)
        .await
        .expect("got");
    assert_eq!(&into[..], &piece[1_000_000..1_065_536]);
    let mut too_long = vec![0u8; 16];
    assert!(matches!(
        client
            .get(&key("pool/0/0"), range(8, 8), &mut too_long)
            .await,
        Err(Error::Request(_))
    ));
    assert!(matches!(
        client
            .get(&key("pool/none"), range(0, 8), &mut into[..8])
            .await,
        Err(Error::NotFound)
    ));
    assert!(
        client.idle() >= 1,
        "the connection is kept warm after a read to its end"
    );
}

#[tokio::test]
async fn a_conditional_put_writes_only_when_its_condition_holds() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    let first = client
        .put(&key("k"), Bytes::from_static(b"one"), &Condition::IfAbsent)
        .await
        .expect("created");
    assert!(matches!(
        client
            .put(&key("k"), Bytes::from_static(b"two"), &Condition::IfAbsent)
            .await,
        Err(Error::PreconditionFailed)
    ));
    let second = client
        .put(
            &key("k"),
            Bytes::from_static(b"two"),
            &Condition::IfMatch(first.clone()),
        )
        .await
        .expect("replaced by its tag");
    assert!(matches!(
        client
            .put(
                &key("k"),
                Bytes::from_static(b"three"),
                &Condition::IfMatch(first)
            )
            .await,
        Err(Error::PreconditionFailed)
    ));
    assert_eq!(store.object("k").as_deref(), Some(&b"two"[..]));
    assert_ne!(second.as_str(), "");
}

#[tokio::test]
async fn of_writers_racing_to_create_one_key_exactly_one_wins() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    let mut racing = tokio::task::JoinSet::new();
    for n in 0..32u8 {
        let client = client.clone();
        racing.spawn(async move {
            client
                .put(
                    &key("raced"),
                    Bytes::from(vec![n; 1024]),
                    &Condition::IfAbsent,
                )
                .await
        });
    }
    let (mut won, mut lost) = (0, 0);
    while let Some(done) = racing.join_next().await {
        match done.expect("joined") {
            Ok(_) => won += 1,
            Err(Error::PreconditionFailed | Error::Conflict) => lost += 1,
            Err(other) => panic!("{other}"),
        }
    }
    assert_eq!((won, lost), (1, 31));
}

#[tokio::test]
async fn deletes_go_in_batches_and_one_at_a_time_where_a_store_refuses_the_batch() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    for n in 0..1500 {
        store.insert(&format!("seg/{n:05}"), Bytes::from_static(b"x"));
    }
    let keys: Vec<Key> = (0..1200).map(|n| key(&format!("seg/{n:05}"))).collect();
    let before = store.requests();
    assert!(client.delete_many(&keys).await.expect("deleted").is_empty());
    assert_eq!(store.requests() - before, 2, "1,000 keys a request");
    assert_eq!(store.keys().len(), 300);
    store.refuse_batch_deletes(true);
    let rest: Vec<Key> = (1200..1500).map(|n| key(&format!("seg/{n:05}"))).collect();
    assert!(
        client
            .delete_many(&rest)
            .await
            .expect("deleted one at a time")
            .is_empty()
    );
    assert!(store.keys().is_empty());
    client
        .delete(&key("seg/never"))
        .await
        .expect("a key not there is deleted already");
}

#[tokio::test]
async fn a_head_and_a_listing_say_what_is_there() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    for n in 0..1205 {
        store.insert(&format!("p/{n:05}"), Bytes::from_static(b"12345"));
    }
    store.insert("q/other", Bytes::from_static(b"1"));
    let head = client
        .head(&key("p/00007"))
        .await
        .expect("head")
        .expect("there");
    assert_eq!(head.size, 5);
    assert!(head.etag.is_some());
    assert_eq!(client.head(&key("p/none")).await.expect("head"), None);
    let first = client.list("p/", None).await.expect("listed");
    assert_eq!(first.objects.len(), 1000);
    let second = client
        .list("p/", first.next.as_deref())
        .await
        .expect("listed again");
    assert_eq!(second.objects.len(), 205);
    assert_eq!(second.next, None);
    assert_eq!(second.objects[204].key.as_str(), "p/01204");
}

#[tokio::test]
async fn pieces_of_one_read_take_their_bytes_and_the_gaps_are_dropped() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    let object = pattern(1 << 20);
    store.insert("p/a", object.clone());
    let (mut first, mut second, mut third) = (vec![0; 100], vec![0; 70_000], vec![0; 1]);
    client
        .get_pieces(
            &key("p/a"),
            &mut [
                Piece {
                    at: 5,
                    into: &mut first,
                },
                Piece {
                    at: 105,
                    into: &mut second,
                },
                Piece {
                    at: 300_000,
                    into: &mut third,
                },
            ],
        )
        .await
        .expect("read");
    assert_eq!(first, object[5..105]);
    assert_eq!(second, object[105..70_105]);
    assert_eq!(third, object[300_000..300_001]);
    assert_eq!(store.requests(), 1);
    let (mut one, mut two) = (vec![0; 10], vec![0; 10]);
    let overlapping = client
        .get_pieces(
            &key("p/a"),
            &mut [
                Piece {
                    at: 0,
                    into: &mut one,
                },
                Piece {
                    at: 5,
                    into: &mut two,
                },
            ],
        )
        .await;
    assert!(
        matches!(overlapping, Err(Error::Request(_))),
        "{overlapping:?}"
    );
}

#[tokio::test]
async fn a_store_that_ignores_ranges_is_refused_unless_the_range_is_the_object() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    store.insert("p/a", pattern(4096));
    store.answer_wrongly(Wrong::Ranges, true);
    let mut into = vec![0; 16];
    let read = client.get(&key("p/a"), range(16, 16), &mut into).await;
    assert!(matches!(read, Err(Error::Unsupported(_))), "{read:?}");
    let read = client.get(&key("p/a"), range(0, 16), &mut into).await;
    assert!(matches!(read, Err(Error::LongBody { .. })), "{read:?}");
    let mut whole = vec![0; 4096];
    client
        .get(&key("p/a"), range(0, 4096), &mut whole)
        .await
        .expect("read");
    assert_eq!(whole, pattern(4096));
}

#[test]
fn the_wait_for_an_answer_s_head_grows_with_the_body_sent() {
    let deadlines = Deadlines::default();
    assert_eq!(deadlines.first_byte_after(0), deadlines.first_byte);
    assert_eq!(
        deadlines.first_byte_after(4 << 20),
        deadlines.first_byte + Duration::from_secs(4),
        "4 MiB at the floor of 1 MiB a second"
    );
}

/// A pool's listing through the store's client gives every key under its
/// prefix, page after page: 1,500 keys come back in two pages of the
/// store's, and all of them are answered, in order.
#[test]
fn a_pool_s_listing_gives_every_key_past_the_store_s_first_page() {
    use virtax_bucket::{FetchSettings, Objects, Remote};
    let serving = tokio::runtime::Runtime::new().expect("a runtime");
    let store = Store::new();
    for n in 0..1500 {
        store.insert(&format!("p/{n:05}"), Bytes::from_static(b"1"));
    }
    store.insert("q/other", Bytes::from_static(b"1"));
    let config = serving.block_on(config_of(&store, Service::S3));
    let remote =
        Remote::start(config, FetchSettings::default(), NonZeroUsize::MIN).expect("started");
    let (sent, came) = std::sync::mpsc::channel();
    remote.list(
        "p/",
        std::time::Instant::now() + Duration::from_secs(10),
        Box::new(move |listed| {
            let _ = sent.send(listed);
        }),
    );
    let listed = came
        .recv_timeout(Duration::from_secs(20))
        .expect("answered")
        .expect("listed");
    let wanted: Vec<String> = (0..1500).map(|n| format!("p/{n:05}")).collect();
    assert_eq!(listed, wanted);
}

/// A HEAD the store refuses (SlowDown) gives its connection back, as every
/// other answer does: it is kept warm for the next call.
#[tokio::test]
async fn a_refused_head_gives_its_connection_back() {
    let store = Store::new();
    let client = client_of(&store, Service::S3).await;
    store.insert("p/a", pattern(16));
    client.head(&key("p/a")).await.expect("a head");
    let warm = client.idle();
    assert!(warm >= 1, "kept after an answered head");
    store.slow_next_heads(1);
    let refused = client.head(&key("p/a")).await;
    assert!(
        matches!(refused, Err(Error::SlowDown { .. })),
        "{refused:?}"
    );
    assert_eq!(client.idle(), warm, "the refused head's connection is kept");
}
