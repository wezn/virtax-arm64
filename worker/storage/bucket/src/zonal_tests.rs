use std::sync::Mutex;
use std::sync::mpsc;

use tokio::sync::mpsc as channel;
use tokio_stream::wrappers::ReceiverStream;
use virtax_bucket_store::zonal::{BUCKET, Cut, Misread, ROUTE, Zonal as StandIn};

use super::streams::MESSAGE;
use super::*;
use crate::google::storage::v2::storage_client::StorageClient;
use crate::google::storage::v2::{
    AppendObjectSpec, BidiWriteObjectRequest, ChecksummedData, ObjectChecksums, WriteObjectSpec,
    bidi_write_object_request::{Data, FirstMessage},
    bidi_write_object_response::WriteStatus,
};
use tonic::transport::Channel;

/// A stand-in served on a runtime of the test's, and what the test writes
/// into it by the store's own protocol.
struct Rig {
    stand_in: StandIn,
    runtime: Runtime,
    at: SocketAddr,
    raw: StorageClient<Channel>,
}

fn rig() -> Rig {
    rig_with(|_| {})
}

/// A stand-in switched as `switch` asks before it is served.
fn rig_with(switch: impl FnOnce(&mut virtax_bucket_store::zonal::Switches)) -> Rig {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let stand_in = StandIn::new();
    // From outside a bucket's zone every new stream is redirected once: so
    // is every stream of these tests, unless one says otherwise.
    stand_in.switch(|switches| switches.redirect = true);
    stand_in.switch(switch);
    let (at, raw) = runtime.block_on(async {
        let (at, task) = stand_in.serve().await.expect("served");
        std::mem::forget(task);
        let channel = Channel::from_shared(format!("http://{at}"))
            .expect("an address")
            .connect()
            .await
            .expect("connected");
        (at, StorageClient::new(channel))
    });
    Rig {
        stand_in,
        runtime,
        at,
        raw,
    }
}

/// A request of the test's own, on the route a redirect gives.
fn routed<T>(message: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request.metadata_mut().insert(
        "x-goog-request-params",
        format!("bucket={BUCKET}&routing_token={ROUTE}")
            .parse()
            .expect("a header"),
    );
    request
}

fn config(rig: &Rig, bearer: Arc<dyn Bearer>) -> Config {
    Config {
        bucket: BUCKET.trim_start_matches("projects/_/buckets/").to_owned(),
        host: String::from("127.0.0.1"),
        port: rig.at.port(),
        address: Some(rig.at),
        wire: Wire::Plain,
        bearer,
        settings: Settings {
            try_for: Duration::from_secs(2),
            ..Settings::default()
        },
    }
}

fn client(rig: &Rig) -> Zonal {
    Zonal::start(config(rig, Arc::new(NoToken)), NonZeroUsize::MIN).expect("started")
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

/// What a call answers, waited for on this thread.
fn wait<T: Send + 'static>(ask: impl FnOnce(Box<dyn FnOnce(T) + Send>)) -> T {
    let (sent, came) = mpsc::channel();
    ask(Box::new(move |answer| {
        let _ = sent.send(answer);
    }));
    came.recv_timeout(Duration::from_secs(30))
        .expect("answered")
}

fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|at| seed.wrapping_add((at / 7) as u8))
        .collect()
}

impl Rig {
    /// Writes `key` anew by a write stream, `content` flushed, finalized if
    /// `finish`: the object as the store has it.
    fn put(&self, key: &str, content: &[u8], finish: bool) -> storage::Object {
        self.runtime.block_on(async {
            let (sent, asked) = channel::channel(4);
            let first = BidiWriteObjectRequest {
                first_message: Some(FirstMessage::WriteObjectSpec(WriteObjectSpec {
                    resource: Some(storage::Object {
                        name: key.to_owned(),
                        bucket: BUCKET.to_owned(),
                        ..storage::Object::default()
                    }),
                    appendable: Some(true),
                    ..WriteObjectSpec::default()
                })),
                ..BidiWriteObjectRequest::default()
            };
            sent.send(first).await.expect("taken");
            sent.send(written(0, content, finish)).await.expect("taken");
            let mut answers = self
                .raw
                .clone()
                .bidi_write_object(routed(ReceiverStream::new(asked)))
                .await
                .expect("opened")
                .into_inner();
            let mut object = None;
            while let Some(answer) = answers.message().await.expect("answered") {
                match answer.write_status {
                    Some(WriteStatus::Resource(made)) => object = Some(made),
                    Some(WriteStatus::PersistedSize(size)) if !finish => {
                        assert_eq!(size as usize, content.len(), "flushed");
                        break;
                    }
                    Some(WriteStatus::PersistedSize(_)) => {}
                    None => {}
                }
                if finish
                    && object
                        .as_ref()
                        .is_some_and(|made| made.finalize_time.is_some())
                {
                    break;
                }
            }
            drop(sent);
            let object = object.expect("its object");
            match finish {
                true => object,
                false => storage::Object {
                    size: content.len() as i64,
                    checksums: Some(ObjectChecksums {
                        crc32c: Some(crc32c::crc32c(content)),
                        ..ObjectChecksums::default()
                    }),
                    ..object
                },
            }
        })
    }

    /// Appends `content` to `key`'s generation at `offset`, flushed.
    fn append(&self, key: &str, generation: i64, offset: u64, content: &[u8]) {
        self.runtime.block_on(async {
            let (sent, asked) = channel::channel(4);
            let first = BidiWriteObjectRequest {
                first_message: Some(FirstMessage::AppendObjectSpec(AppendObjectSpec {
                    bucket: BUCKET.to_owned(),
                    object: key.to_owned(),
                    generation,
                    ..AppendObjectSpec::default()
                })),
                ..BidiWriteObjectRequest::default()
            };
            sent.send(first).await.expect("taken");
            sent.send(written(offset, content, false))
                .await
                .expect("taken");
            let mut answers = self
                .raw
                .clone()
                .bidi_write_object(routed(ReceiverStream::new(asked)))
                .await
                .expect("opened")
                .into_inner();
            while let Some(answer) = answers.message().await.expect("answered") {
                if let Some(WriteStatus::PersistedSize(_)) = answer.write_status {
                    break;
                }
            }
        });
    }
}

fn written(offset: u64, content: &[u8], finish: bool) -> BidiWriteObjectRequest {
    BidiWriteObjectRequest {
        write_offset: offset as i64,
        data: Some(Data::ChecksummedData(ChecksummedData {
            content: content.to_vec(),
            crc32c: Some(crc32c::crc32c(content)),
        })),
        flush: true,
        state_lookup: true,
        finish_write: finish,
        object_checksums: finish.then(|| ObjectChecksums {
            crc32c: Some(crc32c::crc32c(content)),
            ..ObjectChecksums::default()
        }),
        ..BidiWriteObjectRequest::default()
    }
}

fn tag_of(object: &storage::Object) -> ETag {
    Tag::described(object).expect("a crc32c").etag()
}

/// A tag says the writing's generation, length and crc32c, and whether it
/// is finalized; it is read back as it was written, and nothing else is
/// taken for one.
#[test]
fn a_tag_says_its_writing_and_is_read_back_as_written() {
    let tag = Tag {
        generation: 1_797_776_800_000_001,
        size: 8192,
        crc32c: 0x0a0b_0c0d,
        finalized: false,
    };
    assert_eq!(tag.etag().as_str(), "1797776800000001.8192.0a0b0c0d");
    assert_eq!(Tag::of(&tag.etag()), Some(tag));
    let finalized = Tag {
        finalized: true,
        ..tag
    };
    assert_eq!(
        finalized.etag().as_str(),
        "1797776800000001.8192.0a0b0c0d.f"
    );
    assert_eq!(Tag::of(&finalized.etag()), Some(finalized));
    for other in [
        "\"d41d8cd98f00b204e9800998ecf8427e\"",
        "1.2",
        "1.2.abc",
        "1.2.0a0b0c0d.g",
        "1.2.0a0b0c0d.f.f",
        "x.2.0a0b0c0d",
    ] {
        assert_eq!(Tag::of(&ETag::new(other)), None, "{other}");
    }
}

/// Asked from a plain thread: a range of an object being written reads as
/// flushed; past its end, nothing; longer than it, what there is; an absent
/// key and one created with no bytes yet are absent.
#[test]
fn reads_of_an_object_being_written_give_what_was_flushed() {
    let rig = rig();
    let zonal = client(&rig);
    let content = pattern(1, 12288);
    rig.put("p/a", &content, false);
    let (read, found) =
        wait(|done| zonal.read("p/a", 4096, vec![0; 4096], soon(), done)).expect("read");
    assert_eq!(found, Read::Bytes(4096));
    assert!(read == content[4096..8192]);
    let (read, found) =
        wait(|done| zonal.read("p/a", 8192, vec![9; 8192], soon(), done)).expect("read");
    assert_eq!(found, Read::Bytes(4096), "what there is");
    assert!(read[..4096] == content[8192..]);
    let (_, found) =
        wait(|done| zonal.read("p/a", 20_000, vec![0; 16], soon(), done)).expect("read");
    assert_eq!(found, Read::Bytes(0), "past the end");
    let (_, found) = wait(|done| zonal.read("p/none", 0, vec![0; 16], soon(), done)).expect("read");
    assert_eq!(found, Read::Absent);
    rig.put("p/empty", &[], false);
    let (_, found) =
        wait(|done| zonal.read("p/empty", 0, vec![0; 16], soon(), done)).expect("read");
    assert_eq!(found, Read::Absent, "made, no bytes yet");
}

/// A HEAD gives the length and tag of the writing by a read stream, as its
/// writer left it; a finalized one says so; an absent key, none.
#[test]
fn a_head_gives_the_writing_as_its_writer_left_it() {
    let rig = rig();
    let zonal = client(&rig);
    let made = rig.put("p/a", &pattern(1, 8192), false);
    let head = wait(|done| zonal.head("p/a", soon(), done)).expect("a head");
    assert_eq!(head, Some((8192, Some(tag_of(&made)))));
    let done_writing = rig.put("p/b", &pattern(2, 4096), true);
    let head = wait(|done| zonal.head("p/b", soon(), done)).expect("a head");
    let tag = head.and_then(|(_, tag)| tag).expect("a tag");
    assert_eq!(tag, tag_of(&done_writing));
    assert!(Tag::of(&tag).is_some_and(|tag| tag.finalized));
    assert_eq!(wait(|done| zonal.head("p/none", soon(), done)), Ok(None));
}

/// A read on a tag reads that writing; once it has grown, or another
/// generation is there, it is refused, so that bytes read and the tag a write
/// goes on are of one writing. Past the tag's end it reads nothing.
#[test]
fn a_read_on_a_tag_is_refused_once_the_writing_is_another() {
    let rig = rig();
    let zonal = client(&rig);
    let content = pattern(1, 8192);
    let made = rig.put("p/a", &content, false);
    let tag = tag_of(&made);
    let (read, found) =
        wait(|done| zonal.read_if("p/a", 0, vec![0; 8192], tag.clone(), soon(), done))
            .expect("read");
    assert_eq!(found, Read::Bytes(8192));
    assert!(read == content);
    let (_, found) =
        wait(|done| zonal.read_if("p/a", 8192, vec![0; 4096], tag.clone(), soon(), done))
            .expect("read");
    assert_eq!(found, Read::Bytes(0), "past the tag's end");
    rig.append("p/a", made.generation, 8192, &pattern(2, 4096));
    assert_eq!(
        wait(|done| zonal.read_if("p/a", 0, vec![0; 4096], tag.clone(), soon(), done))
            .map(|(_, found)| found),
        Err(Failure::Refused),
        "grown since"
    );
    let again = rig.put("p/b", &content, true);
    let other = tag_of(&again);
    let stale = ETag::new(other.as_str().replace(
        &again.generation.to_string(),
        &(again.generation - 1).to_string(),
    ));
    assert_eq!(
        wait(|done| zonal.read_if("p/b", 0, vec![0; 4096], stale, soon(), done))
            .map(|(_, found)| found),
        Err(Failure::Refused),
        "another generation"
    );
    assert_eq!(
        wait(|done| zonal.read_if("p/b", 0, vec![0; 16], ETag::new("\"s3\""), soon(), done))
            .map(|(_, found)| found),
        Err(Failure::Refused),
        "no tag of this client's"
    );
}

/// A delete on a finalized tag deletes that generation alone; on another,
/// refused; an absent key counts as deleted; on none, whatever is there.
#[test]
fn a_delete_goes_on_a_finalized_generation_alone() {
    let rig = rig();
    let zonal = client(&rig);
    let first = rig.put("p/a", &pattern(1, 4096), true);
    let stale = tag_of(&first);
    rig.put("p/a", &pattern(2, 4096), true);
    assert_eq!(
        wait(|done| zonal.delete("p/a", Some(stale), soon(), done)),
        Err(Failure::Refused)
    );
    let now = wait(|done| zonal.head("p/a", soon(), done))
        .expect("a head")
        .and_then(|(_, tag)| tag)
        .expect("a tag");
    assert_eq!(
        wait(|done| zonal.delete("p/a", Some(now.clone()), soon(), done)),
        Ok(())
    );
    assert_eq!(rig.stand_in.object("p/a"), None);
    assert_eq!(
        wait(|done| zonal.delete("p/a", Some(now), soon(), done)),
        Ok(()),
        "absent"
    );
    let open = rig.put("p/b", &pattern(3, 4096), false);
    assert_eq!(wait(|done| zonal.delete("p/b", None, soon(), done)), Ok(()));
    assert_eq!(rig.stand_in.object("p/b"), None);
    assert!(open.finalize_time.is_none());
}

/// A listing gives the names under the prefix, objects being written among
/// them.
#[test]
fn a_listing_gives_the_names_under_its_prefix() {
    let rig = rig();
    let zonal = client(&rig);
    rig.put("p/00000000/00", &pattern(1, 4096), true);
    rig.put("p/00000000/01", &pattern(1, 4096), false);
    rig.put("q/00000000/00", &pattern(1, 4096), true);
    assert_eq!(
        wait(|done| zonal.list("p/", soon(), done)),
        Ok(vec![
            String::from("p/00000000/00"),
            String::from("p/00000000/01")
        ])
    );
}

/// The token the store asks for goes with every call; one it refuses is
/// renewed once and the call asked again; one it keeps refusing is a
/// refusal of the key, not tried again until the deadline.
#[test]
fn a_refused_token_is_renewed_once_then_the_call_is_denied() {
    struct Renewing {
        given: Mutex<Vec<String>>,
    }
    impl Bearer for Renewing {
        fn token(&self) -> Result<Option<String>, String> {
            Ok(self.given.lock().expect("tokens").last().cloned())
        }
        fn refused(&self, token: &str) {
            let mut given = self.given.lock().expect("tokens");
            if given.last().map(String::as_str) == Some(token) {
                given.push(String::from("fresh"));
            }
        }
    }
    let rig = rig();
    rig.stand_in
        .switch(|switches| switches.token = Some(String::from("fresh")));
    rig.put_with_token("fresh");
    let renewing = Arc::new(Renewing {
        given: Mutex::new(vec![String::from("expired")]),
    });
    let zonal = Zonal::start(
        config(&rig, Arc::clone(&renewing) as Arc<dyn Bearer>),
        NonZeroUsize::MIN,
    )
    .expect("started");
    assert!(
        wait(|done| zonal.head("p/a", soon(), done))
            .expect("a head")
            .is_some()
    );
    assert_eq!(
        renewing.given.lock().expect("tokens").len(),
        2,
        "renewed once"
    );
    let wrong = Zonal::start(
        config(&rig, Arc::new(FixedToken(String::from("wrong")))),
        NonZeroUsize::MIN,
    )
    .expect("started");
    let asked = Instant::now();
    assert!(matches!(
        wait(|done| wrong.head("p/a", asked + Duration::from_secs(20), done)),
        Err(Failure::Denied(_))
    ));
    assert!(
        asked.elapsed() < Duration::from_secs(5),
        "not tried until the deadline"
    );
}

/// A store that keeps asking to slow down is Throttled by the deadline; one
/// that refuses a share of calls as unavailable answers all the same.
#[test]
fn a_call_is_asked_again_within_its_deadline_and_says_why_it_failed() {
    let rig = rig();
    let zonal = client(&rig);
    rig.put("p/a", &pattern(1, 4096), false);
    rig.stand_in.switch(|switches| switches.unavailable = 500);
    for _ in 0..8 {
        assert!(
            wait(|done| zonal.head("p/a", soon(), done))
                .expect("answered")
                .is_some()
        );
    }
    rig.stand_in.switch(|switches| {
        switches.unavailable = 0;
        switches.exhausted = 1000;
    });
    let asked = Instant::now();
    assert_eq!(
        wait(|done| zonal.head("p/a", asked + Duration::from_millis(600), done)),
        Err(Failure::Throttled)
    );
    assert!(asked.elapsed() < Duration::from_secs(2), "by the deadline");
}

impl Rig {
    /// Writes `p/a` with `token`, as the store asks.
    fn put_with_token(&self, token: &str) {
        let zonal = StandIn::clone(&self.stand_in);
        zonal.switch(|switches| switches.token = None);
        self.put("p/a", &pattern(1, 4096), false);
        let token = token.to_owned();
        zonal.switch(move |switches| switches.token = Some(token));
    }
}

fn client_with(rig: &Rig, settings: Settings) -> Zonal {
    Zonal::start(
        Config {
            settings,
            ..config(rig, Arc::new(NoToken))
        },
        NonZeroUsize::MIN,
    )
    .expect("started")
}

fn first(
    zonal: &Zonal,
    key: &str,
    data: &[u8],
    shape: Shape,
    tried: Tried,
) -> Result<ETag, Failure> {
    let data = bytes::Bytes::copy_from_slice(data);
    wait(|done| zonal.write(key, data, Condition::IfAbsent, tried, shape, soon(), done))
}

fn grow(zonal: &Zonal, key: &str, tag: &ETag, data: &[u8], tried: Tried) -> Result<ETag, Failure> {
    grow_by(zonal, key, tag, data, tried, soon())
}

fn grow_by(
    zonal: &Zonal,
    key: &str,
    tag: &ETag,
    data: &[u8],
    tried: Tried,
    by: Instant,
) -> Result<ETag, Failure> {
    let offset = Tag::of(tag).map_or(0, |tag| tag.size);
    let data = bytes::Bytes::copy_from_slice(data);
    let condition = Condition::IfMatch(tag.clone());
    wait(|done| zonal.append(key, offset, data, condition, tried, by, done))
}

impl Rig {
    fn count(&self, key: &str, what: &str) -> usize {
        self.stand_in
            .landings()
            .iter()
            .filter(|landing| landing.key == key && landing.what == what)
            .count()
    }

    fn data(&self, key: &str) -> Vec<u8> {
        self.stand_in.object(key).expect("the object").data
    }

    fn clean(&self) {
        assert_eq!(self.stand_in.violations(), Vec::<String>::new());
    }
}

/// A first writing is a create on there being none: a Slot finalized with
/// its crc32c in its last message; a Grows and a Whole left open, as a Whole
/// may grow by appends while it is written; refused where an object is.
#[test]
fn a_first_writing_is_created_and_a_slot_alone_finalized() {
    let rig = rig();
    let zonal = client(&rig);
    for (key, shape) in [
        ("p/g", Shape::Grows),
        ("p/s", Shape::Slot),
        ("p/w", Shape::Whole),
    ] {
        let data = pattern(1, 3 * MESSAGE / 2);
        let tag = first(&zonal, key, &data, shape, Tried::First).expect("created");
        let tag = Tag::of(&tag).expect("a tag");
        let kept = rig.stand_in.object(key).expect("there");
        assert_eq!(kept.data, data);
        assert_eq!(
            (tag.size, tag.crc32c),
            (data.len() as u64, crc32c::crc32c(&data))
        );
        assert_eq!(tag.generation, kept.generation);
        assert_eq!(tag.finalized, shape == Shape::Slot, "{shape:?}");
        assert_eq!(kept.finalized, shape == Shape::Slot, "{shape:?}");
    }
    assert_eq!(
        first(&zonal, "p/g", &pattern(2, 16), Shape::Grows, Tried::First),
        Err(Failure::Refused)
    );
    assert_eq!(rig.count("p/g", "create"), 1);
    rig.clean();
}

/// Appends go on the stream the create left open, each answered once the
/// store holds it, with no open; a long one in messages each flushed.
#[test]
fn appends_go_on_the_kept_stream_and_are_answered_at_their_flush() {
    let rig = rig();
    let zonal = client(&rig);
    let mut whole = pattern(1, 8192);
    let mut tag = first(&zonal, "p/a", &whole, Shape::Grows, Tried::First).expect("created");
    for (seed, len) in [(2, 4096), (3, 3 * MESSAGE), (4, 1)] {
        let more = pattern(seed, len);
        tag = grow(&zonal, "p/a", &tag, &more, Tried::First).expect("appended");
        whole.extend_from_slice(&more);
        assert!(rig.data("p/a") == whole);
        let read = Tag::of(&tag).expect("a tag");
        assert_eq!(
            (read.size, read.crc32c),
            (whole.len() as u64, crc32c::crc32c(&whole))
        );
    }
    assert_eq!(rig.count("p/a", "open"), 0, "no open: the kept stream");
    let head = wait(|done| zonal.head("p/a", soon(), done)).expect("a head");
    assert_eq!(head, Some((whole.len() as u64, Some(tag))));
    rig.clean();
}

/// Another client appends on the tag by reading it first, then opening the
/// generation: the stream it takes is refused to the one before, whose
/// writing is lost to it from then on, unless held; a holder held reopens
/// on the tag there and goes on.
#[test]
fn a_take_over_refuses_the_writer_before_once_and_a_holder_goes_on() {
    let rig = rig();
    let before = client(&rig);
    let after = client(&rig);
    let tag = first(
        &before,
        "p/a",
        &pattern(1, 4096),
        Shape::Grows,
        Tried::First,
    )
    .expect("created");
    let taken = grow(&after, "p/a", &tag, &pattern(2, 4096), Tried::First).expect("taken over");
    assert_eq!(rig.count("p/a", "open"), 1);
    assert_eq!(
        grow(&before, "p/a", &tag, &pattern(3, 4096), Tried::First),
        Err(Failure::Refused),
        "its own stream, refused"
    );
    assert_eq!(
        grow(&before, "p/a", &taken, &pattern(3, 4096), Tried::Again),
        Err(Failure::Refused),
        "lost: refused without an open"
    );
    assert_eq!(rig.count("p/a", "open"), 1);
    let held = grow(&before, "p/a", &taken, &pattern(3, 4096), Tried::Held).expect("held");
    assert_eq!(rig.count("p/a", "open"), 2);
    assert!(rig.data("p/a") == [pattern(1, 4096), pattern(2, 4096), pattern(3, 4096)].concat());
    assert_eq!(Tag::of(&held).map(|tag| tag.size), Some(12288));
    rig.clean();
}

/// A tag no longer the writing's costs a read, not the holder's stream: no
/// open is asked, and the holder goes on. A first try never takes another's
/// bytes for its own, even the same ones.
#[test]
fn a_stale_tag_costs_a_read_not_the_holders_stream() {
    let rig = rig();
    let holder = client(&rig);
    let stale_one = client(&rig);
    let stale = first(
        &holder,
        "p/a",
        &pattern(1, 4096),
        Shape::Grows,
        Tried::First,
    )
    .expect("created");
    let now = grow(&holder, "p/a", &stale, &pattern(2, 4096), Tried::First).expect("appended");
    assert_eq!(
        grow(&stale_one, "p/a", &stale, &pattern(9, 4096), Tried::First),
        Err(Failure::Refused)
    );
    let other = client(&rig);
    assert_eq!(
        grow(&other, "p/a", &stale, &pattern(2, 4096), Tried::First),
        Err(Failure::Refused),
        "the same bytes another wrote are not this first try's"
    );
    assert_eq!(rig.count("p/a", "open"), 0, "no open");
    grow(&holder, "p/a", &now, &pattern(3, 4096), Tried::First).expect("the holder goes on");
    assert_eq!(rig.count("p/a", "open"), 0);
    rig.clean();
}

/// A stream cut after a flush: what landed is read back and found to be the
/// start of the bytes; the rest is written on a stream opened again, or
/// nothing more is asked where all of it landed.
#[test]
fn a_cut_stream_is_settled_by_reading_back_and_written_once() {
    for flush_lands in [false, true] {
        let rig = rig();
        let zonal = client(&rig);
        rig.stand_in.switch(|switches| {
            switches.cut = Some(Cut {
                after: 2,
                flush_lands,
            });
        });
        let data = pattern(1, MESSAGE + 4096);
        let tag = first(&zonal, "p/a", &data, Shape::Grows, Tried::First).expect("written");
        assert!(rig.data("p/a") == data, "once");
        assert_eq!(Tag::of(&tag).map(|tag| tag.size), Some(data.len() as u64));
        assert_eq!(
            rig.count("p/a", "open"),
            usize::from(!flush_lands),
            "{flush_lands}"
        );
        assert_eq!(rig.count("p/a", "create"), 1);
        assert_eq!(
            wait(|done| zonal.head("p/a", soon(), done)).expect("a head"),
            Some((data.len() as u64, Some(tag)))
        );
        rig.clean();
    }
}

/// Asked again after a try that may have landed: an object holding these
/// bytes is taken as this write's, answered with its tag; one holding others
/// is refused.
#[test]
fn a_try_asked_again_is_settled_as_ours_only_on_its_bytes() {
    let rig = rig();
    let zonal = client(&rig);
    let created = rig.put("p/a", &pattern(1, 4096), false);
    let tag = first(&zonal, "p/a", &pattern(1, 4096), Shape::Grows, Tried::Again).expect("ours");
    assert_eq!(tag, tag_of(&created));
    rig.put("p/b", &pattern(1, 4096), false);
    assert_eq!(
        first(&zonal, "p/b", &pattern(2, 4096), Shape::Grows, Tried::Again),
        Err(Failure::Refused)
    );
    rig.append("p/a", created.generation, 4096, &pattern(2, 4096));
    let grown = grow(&zonal, "p/a", &tag, &pattern(2, 4096), Tried::Again).expect("landed: ours");
    assert_eq!(Tag::of(&grown).map(|tag| tag.size), Some(8192));
    assert!(rig.data("p/a") == [pattern(1, 4096), pattern(2, 4096)].concat());
    rig.append("p/a", created.generation, 8192, &pattern(3, 4096));
    assert_eq!(
        grow(&zonal, "p/a", &grown, &pattern(4, 4096), Tried::Again),
        Err(Failure::Refused),
        "another's bytes"
    );
    rig.clean();
}

/// Opens of a writing spent for the window: the open is asked again until
/// the deadline, Throttled, and nothing lands.
#[test]
fn an_open_past_the_window_s_count_is_throttled_and_lands_nothing() {
    let rig = rig();
    let holder = client(&rig);
    let tag = first(
        &holder,
        "p/a",
        &pattern(1, 4096),
        Shape::Grows,
        Tried::First,
    )
    .expect("created");
    rig.stand_in
        .switch(|switches| switches.mutations = Some((1, Duration::from_secs(60))));
    let other = client(&rig);
    let taken = grow(&other, "p/a", &tag, &pattern(2, 4096), Tried::First).expect("one open");
    let third = client(&rig);
    let asked = Instant::now();
    assert_eq!(
        grow_by(
            &third,
            "p/a",
            &taken,
            &pattern(3, 4096),
            Tried::First,
            asked + Duration::from_millis(800)
        ),
        Err(Failure::Throttled)
    );
    assert!(asked.elapsed() < Duration::from_secs(3));
    assert_eq!(rig.data("p/a").len(), 8192, "nothing landed");
    rig.clean();
}

/// A stream the store dropped idle: the append on it is cut, settled by
/// reading back, and written on a stream opened again.
#[test]
fn an_append_on_a_stream_dropped_idle_goes_on_a_new_one() {
    let rig = rig();
    let zonal = client(&rig);
    rig.stand_in
        .switch(|switches| switches.idle = Some(Duration::from_millis(100)));
    let tag = first(&zonal, "p/a", &pattern(1, 4096), Shape::Grows, Tried::First).expect("created");
    std::thread::sleep(Duration::from_millis(300));
    grow(&zonal, "p/a", &tag, &pattern(2, 4096), Tried::First).expect("appended");
    assert!(rig.data("p/a") == [pattern(1, 4096), pattern(2, 4096)].concat());
    assert_eq!(rig.count("p/a", "open"), 1);
    rig.clean();
}

/// A client closes its own streams idle past `stream_idle`: the next append
/// opens the writing again.
#[test]
fn a_stream_idle_past_its_time_is_closed_by_the_client() {
    let rig = rig();
    let zonal = client_with(
        &rig,
        Settings {
            stream_idle: Duration::from_millis(200),
            ..Settings::default()
        },
    );
    let tag = first(&zonal, "p/a", &pattern(1, 4096), Shape::Grows, Tried::First).expect("created");
    std::thread::sleep(Duration::from_millis(500));
    grow(&zonal, "p/a", &tag, &pattern(2, 4096), Tried::First).expect("appended");
    assert_eq!(rig.count("p/a", "open"), 1, "opened again");
    rig.clean();
}

/// A store that redirects a first open: asked again once with its routing
/// token, kept for every open after.
#[test]
fn a_redirected_open_is_asked_again_with_its_routing_token() {
    let rig = rig();
    rig.stand_in.switch(|switches| switches.redirect = true);
    let zonal = client(&rig);
    let tag = first(&zonal, "p/a", &pattern(1, 4096), Shape::Grows, Tried::First).expect("created");
    let other = client(&rig);
    grow(&other, "p/a", &tag, &pattern(2, 4096), Tried::First).expect("appended");
    assert!(rig.data("p/a") == [pattern(1, 4096), pattern(2, 4096)].concat());
    rig.clean();
}

/// A write cut on every try until its deadline fails, and its key is not
/// settled until what it sent can no longer land; one that is answered
/// settles it.
#[test]
fn a_write_cut_to_its_deadline_leaves_its_key_unsettled_a_while() {
    let rig = rig();
    let zonal = client(&rig);
    rig.stand_in.switch(|switches| {
        switches.cut = Some(Cut {
            after: 1,
            flush_lands: false,
        });
    });
    let data = bytes::Bytes::from(pattern(1, 4096));
    let failed = wait(|done| {
        zonal.write(
            "p/a",
            data,
            Condition::IfAbsent,
            Tried::First,
            Shape::Grows,
            Instant::now() + Duration::from_millis(600),
            done,
        )
    });
    assert!(
        matches!(failed, Err(Failure::Gone(_) | Failure::Late)),
        "{failed:?}"
    );
    let settled = zonal.settled_by("p/a").expect("not settled yet");
    assert!(settled > Instant::now() + Duration::from_secs(4));
    rig.stand_in.switch(|switches| switches.cut = None);
    first(&zonal, "p/a", &pattern(1, 4096), Shape::Grows, Tried::Again).expect("settled as ours");
    assert_eq!(zonal.settled_by("p/a"), None);
    rig.clean();
}

/// A connection carries about 100 streams and makes the rest wait without a
/// word: kept write streams past that go on connections opened beside it,
/// and reads on connections of their own, so that none waits.
#[test]
fn streams_past_a_connection_s_share_go_on_another_and_reads_apart() {
    // Its subject is connections: no redirect doubling its 200 opens.
    let rig = rig_with(|switches| {
        switches.streams = Some(100);
        switches.redirect = false;
    });
    let zonal = client(&rig);
    let kept = 2 * lanes::STREAMS + 20;
    for at in 0..kept {
        let key = format!("p/{at:04}");
        let by = Instant::now() + Duration::from_secs(3);
        let data = bytes::Bytes::from(pattern(1, 16));
        let written = wait(|done| {
            zonal.write(
                &key,
                data,
                Condition::IfAbsent,
                Tried::First,
                Shape::Grows,
                by,
                done,
            )
        });
        assert!(written.is_ok(), "{key}: {written:?}");
    }
    assert_eq!(zonal.inner.write_lanes.count(), 3, "90 streams each");
    for at in 0..50 {
        let key = format!("p/{at:04}");
        let head = wait(|done| zonal.head(&key, soon(), done)).expect("a head");
        assert!(head.is_some());
    }
    assert_eq!(zonal.inner.reads.count(), 1, "reads apart, none kept");
    let traffic = zonal.traffic().expect("counted");
    assert_eq!(traffic.opened, 4);
    assert_eq!(traffic.sent, 16 * kept as u64);
    assert!(traffic.requests >= (kept + 50) as u64);
    rig.clean();
}

/// A routing parameter's value is sent percent-encoded, as Google's own
/// clients send it.
#[test]
fn a_routing_parameter_is_percent_encoded() {
    assert_eq!(
        encoded("projects/_/buckets/pool-a.b~c"),
        "projects%2F_%2Fbuckets%2Fpool-a.b~c"
    );
    assert_eq!(encoded("a b&c=d"), "a%20b%26c%3Dd");
}

/// A writing finalized since at the same length and crc32c is the same
/// bytes: a read on its tag before the finish reads it.
#[test]
fn a_read_on_a_tag_takes_the_same_bytes_finalized_since() {
    let rig = rig();
    let zonal = client(&rig);
    let content = pattern(1, 4096);
    let tag = first(&zonal, "p/a", &content, Shape::Grows, Tried::First).expect("created");
    let finished = Tag::of(&tag).expect("a tag");
    rig.runtime.block_on(async {
        let (sent, asked) = channel::channel(4);
        sent.send(BidiWriteObjectRequest {
            first_message: Some(FirstMessage::AppendObjectSpec(AppendObjectSpec {
                bucket: BUCKET.to_owned(),
                object: String::from("p/a"),
                generation: finished.generation,
                ..AppendObjectSpec::default()
            })),
            ..BidiWriteObjectRequest::default()
        })
        .await
        .expect("taken");
        sent.send(BidiWriteObjectRequest {
            write_offset: 4096,
            finish_write: true,
            ..BidiWriteObjectRequest::default()
        })
        .await
        .expect("taken");
        let mut answers = rig
            .raw
            .clone()
            .bidi_write_object(routed(ReceiverStream::new(asked)))
            .await
            .expect("opened")
            .into_inner();
        while answers.message().await.ok().flatten().is_some() {}
    });
    assert!(
        rig.stand_in
            .object("p/a")
            .is_some_and(|kept| kept.finalized)
    );
    let (read, found) = wait(|done| zonal.read_if("p/a", 0, vec![0; 4096], tag, soon(), done))
        .expect("the same bytes");
    assert_eq!(found, Read::Bytes(4096));
    assert!(read == content);
}

/// The tries asked again are counted by why.
#[test]
fn tries_asked_again_are_counted_by_why() {
    let rig = rig();
    let zonal = client(&rig);
    rig.stand_in.switch(|switches| switches.exhausted = 1000);
    let _ = wait(|done| zonal.head("p/a", Instant::now() + Duration::from_millis(300), done));
    let retried = zonal.retried().expect("counted");
    assert!(retried.slowed >= 2, "{retried:?}");
    assert_eq!(retried.connection, 0);
}

fn whole(
    zonal: &Zonal,
    key: &str,
    tag: &ETag,
    data: &[u8],
    shape: Shape,
    tried: Tried,
) -> Result<ETag, Failure> {
    let data = bytes::Bytes::copy_from_slice(data);
    let condition = Condition::IfMatch(tag.clone());
    wait(|done| zonal.write(key, data, condition, tried, shape, soon(), done))
}

/// A checkpoint slot is written again in place, created on its generation
/// and finalized with its crc32c: no open, no move. On a tag no longer the
/// slot's it is refused.
#[test]
fn a_slot_is_written_again_in_place_on_its_generation() {
    let rig = rig();
    let zonal = client(&rig);
    let first = super::Tag::of(&first_written(&zonal, "p/s", 1, Shape::Slot)).expect("a tag");
    let again = whole(
        &zonal,
        "p/s",
        &first.etag(),
        &pattern(2, 8192),
        Shape::Slot,
        Tried::First,
    )
    .expect("written again");
    let again = Tag::of(&again).expect("a tag");
    assert!(again.finalized && again.generation != first.generation);
    assert!(rig.data("p/s") == pattern(2, 8192));
    assert_eq!(
        (
            rig.count("p/s", "create"),
            rig.count("p/s", "open"),
            rig.count("p/s", "move")
        ),
        (2, 0, 0)
    );
    assert_eq!(
        whole(
            &zonal,
            "p/s",
            &first.etag(),
            &pattern(3, 8192),
            Shape::Slot,
            Tried::First
        ),
        Err(Failure::Refused)
    );
    assert!(rig.data("p/s") == pattern(2, 8192));
    rig.clean();
}

fn first_written(zonal: &Zonal, key: &str, seed: u8, shape: Shape) -> ETag {
    first(zonal, key, &pattern(seed, 8192), shape, Tried::First).expect("created")
}

/// A Whole over a writing with bytes is written to a scratch object and
/// moved onto the key on its generation, the writing (a Whole is never
/// finalized) first opened and finished on its crc32c. No scratch is left.
#[test]
fn a_whole_over_a_writing_goes_by_scratch_and_move() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first_written(&zonal, "p/w", 1, Shape::Whole);
    let moved = whole(
        &zonal,
        "p/w",
        &tag,
        &pattern(2, 8192),
        Shape::Whole,
        Tried::First,
    )
    .expect("moved");
    assert!(
        Tag::of(&moved).is_some_and(|tag| !tag.finalized),
        "a Whole stays open"
    );
    assert!(rig.data("p/w") == pattern(2, 8192));
    assert_eq!(
        (
            rig.count("p/w", "open"),
            rig.count("p/w", "finalize"),
            rig.count("p/w", "move")
        ),
        (1, 1, 1),
        "an open Whole is settled before its move"
    );
    let open = rig.put("p/o", &pattern(3, 8192), false);
    whole(
        &zonal,
        "p/o",
        &tag_of(&open),
        &pattern(4, 4096),
        Shape::Whole,
        Tried::First,
    )
    .expect("settled and moved");
    assert!(rig.data("p/o") == pattern(4, 4096));
    assert_eq!(
        (
            rig.count("p/o", "open"),
            rig.count("p/o", "finalize"),
            rig.count("p/o", "move")
        ),
        (1, 1, 1)
    );
    assert_eq!(
        rig.stand_in.keys(),
        vec![String::from("p/o"), String::from("p/w")]
    );
    rig.clean();
}

/// A piece that grows written whole over its bytes is the engine's bug
/// unless the record said this worker holds it: refused then, nothing done;
/// asked as held, it is settled, moved from a scratch and left open for its
/// appends.
#[test]
fn a_piece_that_grows_is_written_whole_only_when_held() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first_written(&zonal, "p/g", 1, Shape::Grows);
    let tag = grow(&zonal, "p/g", &tag, &pattern(2, 4096), Tried::First).expect("appended");
    assert!(matches!(
        whole(
            &zonal,
            "p/g",
            &tag,
            &pattern(3, 4096),
            Shape::Grows,
            Tried::First
        ),
        Err(Failure::Denied(_))
    ));
    assert_eq!(rig.data("p/g").len(), 12288, "nothing done");
    let held = whole(
        &zonal,
        "p/g",
        &tag,
        &pattern(3, 4096),
        Shape::Grows,
        Tried::Held,
    )
    .expect("held");
    assert!(Tag::of(&held).is_some_and(|tag| !tag.finalized));
    let grown = grow(&zonal, "p/g", &held, &pattern(4, 4096), Tried::First).expect("appended");
    assert!(rig.data("p/g") == [pattern(3, 4096), pattern(4, 4096)].concat());
    assert_eq!(Tag::of(&grown).map(|tag| tag.size), Some(8192));
    rig.clean();
}

/// A whole write or a delete on a tag no longer the writing's costs a read,
/// not the holder's stream: refused, no open.
#[test]
fn a_whole_write_on_a_stale_tag_costs_a_read() {
    let rig = rig();
    let holder = client(&rig);
    let other = client(&rig);
    let stale = first_written(&holder, "p/a", 1, Shape::Grows);
    let now = grow(&holder, "p/a", &stale, &pattern(2, 4096), Tried::First).expect("appended");
    assert_eq!(
        whole(
            &other,
            "p/a",
            &stale,
            &pattern(9, 4096),
            Shape::Grows,
            Tried::Held
        ),
        Err(Failure::Refused)
    );
    assert_eq!(
        wait(|done| other.delete("p/a", Some(stale.clone()), soon(), done)),
        Err(Failure::Refused)
    );
    assert_eq!(rig.count("p/a", "open"), 0);
    grow(&holder, "p/a", &now, &pattern(3, 4096), Tried::First).expect("the holder goes on");
    rig.clean();
}

/// A delete of a writing not finalized finishes it on its crc32c first,
/// then deletes its generation.
#[test]
fn a_delete_of_a_writing_not_finalized_settles_it_first() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first_written(&zonal, "p/a", 1, Shape::Grows);
    assert_eq!(
        wait(|done| zonal.delete("p/a", Some(tag.clone()), soon(), done)),
        Ok(())
    );
    assert_eq!(rig.stand_in.object("p/a"), None);
    assert_eq!(
        (rig.count("p/a", "finalize"), rig.count("p/a", "delete")),
        (1, 1)
    );
    assert_eq!(
        wait(|done| zonal.delete("p/a", Some(tag), soon(), done)),
        Ok(()),
        "absent"
    );
    rig.clean();
}

/// A move whose answer is cut, done or not: asked again, the key holding
/// these bytes under a new generation is this write's; still the tag's
/// writing, it is done again. One move lands, no scratch is left.
#[test]
fn a_cut_move_is_settled_by_reading_the_key_back() {
    for lands in [true, false] {
        let rig = rig();
        let zonal = client(&rig);
        let tag = first_written(&zonal, "p/m", 1, Shape::Whole);
        rig.stand_in
            .switch(|switches| switches.move_cut = Some(lands));
        let moved = whole(
            &zonal,
            "p/m",
            &tag,
            &pattern(2, 8192),
            Shape::Whole,
            Tried::First,
        )
        .expect("settled");
        assert!(rig.data("p/m") == pattern(2, 8192), "{lands}");
        assert_eq!(Tag::of(&moved).map(|tag| tag.size), Some(8192));
        assert_eq!(rig.count("p/m", "move"), 1, "{lands}");
        assert_eq!(rig.stand_in.keys(), vec![String::from("p/m")], "{lands}");
        rig.clean();
    }
}

/// Over a writing with no bytes, any shape is created on its generation in
/// place: no scratch, no move.
#[test]
fn a_writing_with_no_bytes_is_created_on_in_place() {
    let rig = rig();
    let zonal = client(&rig);
    let empty = rig.put("p/e", &[], false);
    let tag = whole(
        &zonal,
        "p/e",
        &tag_of(&empty),
        &pattern(1, 4096),
        Shape::Whole,
        Tried::First,
    )
    .expect("created");
    assert!(
        Tag::of(&tag).is_some_and(|tag| !tag.finalized),
        "a Whole stays open"
    );
    assert!(rig.data("p/e") == pattern(1, 4096));
    assert_eq!(
        (rig.count("p/e", "move"), rig.count("p/e", "create")),
        (0, 2)
    );
    rig.clean();
}

/// A read stream that describes its object with no crc32c, as no trial has
/// seen: a HEAD has no tag to give and fails Gone, saying why; a read
/// needs none and reads.
#[test]
fn a_description_with_no_crc32c_fails_a_head_and_not_a_read() {
    let rig = rig();
    let zonal = client(&rig);
    rig.put("p/a", &pattern(1, 4096), false);
    rig.stand_in
        .switch(|switches| switches.bare_descriptions = true);
    let head = wait(|done| zonal.head("p/a", soon(), done));
    assert!(
        matches!(&head, Err(Failure::Gone(why)) if why.contains("no crc32c")),
        "{head:?}"
    );
    let (read, found) =
        wait(|done| zonal.read("p/a", 0, vec![0; 4096], soon(), done)).expect("read");
    assert_eq!(found, Read::Bytes(4096));
    assert!(read == pattern(1, 4096));
}

/// A store that answers every flush with what it holds, and a finish with
/// its size before its object: a write over many messages is answered at
/// its end, with no failure, settle or open; a finish only by its finalized
/// object, tagged so.
#[test]
fn a_store_that_answers_each_flush_is_answered_at_the_end_and_a_finish_by_its_object() {
    let rig = rig_with(|switches| switches.answers_flushes = true);
    let zonal = client(&rig);
    let big = pattern(1, 4 * MESSAGE);
    for (key, shape) in [
        ("p/s", Shape::Slot),
        ("p/w", Shape::Whole),
        ("p/g", Shape::Grows),
    ] {
        let tag = first(&zonal, key, &big, shape, Tried::First).expect("written");
        let tag = Tag::of(&tag).expect("a tag");
        assert_eq!(tag.finalized, shape == Shape::Slot, "{shape:?}");
        assert_eq!(tag.size, big.len() as u64);
        assert!(rig.data(key) == big);
    }
    let tag = Tag::of(
        &first(
            &zonal,
            "p/g2",
            &pattern(2, 8192),
            Shape::Grows,
            Tried::First,
        )
        .expect("created"),
    )
    .expect("a tag")
    .etag();
    let grown = grow(&zonal, "p/g2", &tag, &big, Tried::First).expect("appended");
    assert_eq!(
        Tag::of(&grown).map(|tag| tag.size),
        Some(8192 + big.len() as u64)
    );
    let slot = Tag::of(
        &first(&zonal, "p/s2", &pattern(3, 8192), Shape::Slot, Tried::First).expect("created"),
    )
    .expect("a tag");
    assert!(slot.finalized);
    whole(
        &zonal,
        "p/s2",
        &slot.etag(),
        &big,
        Shape::Slot,
        Tried::First,
    )
    .expect("in place");
    assert_eq!(
        (
            rig.count("p/g", "open"),
            rig.count("p/g2", "open"),
            rig.count("p/s2", "open")
        ),
        (0, 0, 0),
        "no settle, no reopen"
    );
    assert_eq!(zonal.retried().map(|retried| retried.connection), Some(0));
    rig.clean();
}

/// What was lost to this client of a key is forgotten once it writes a new
/// writing of it.
#[test]
fn a_new_writing_of_a_key_forgets_what_was_lost_of_it() {
    let rig = rig();
    let before = client(&rig);
    let after = client(&rig);
    let tag = first_written(&before, "p/a", 1, Shape::Grows);
    let taken = grow(&after, "p/a", &tag, &pattern(2, 4096), Tried::First).expect("taken over");
    assert_eq!(
        grow(&before, "p/a", &tag, &pattern(3, 4096), Tried::First),
        Err(Failure::Refused)
    );
    assert_eq!(before.inner.writes.lost_count(), 1);
    whole(
        &before,
        "p/a",
        &taken,
        &pattern(4, 4096),
        Shape::Grows,
        Tried::Held,
    )
    .expect("held");
    assert_eq!(before.inner.writes.lost_count(), 0);
    rig.clean();
}

/// A store that asks to slow down with a delay in its RetryInfo: the try is
/// asked again only after that delay, and every other try of the client
/// waits it out too, though the store no longer refuses them.
#[test]
fn a_slow_down_the_store_asks_for_is_waited_by_every_try() {
    let rig = rig();
    rig.put("p/a", &pattern(1, 4096), false);
    let zonal = Arc::new(client(&rig));
    rig.stand_in.switch(|switches| {
        switches.exhausted = 1000;
        switches.retry_delay = Some(Duration::from_millis(600));
    });
    let asked = Instant::now();
    let first = {
        let zonal = Arc::clone(&zonal);
        std::thread::spawn(move || {
            wait(|done| zonal.head("p/a", asked + Duration::from_secs(5), done))
        })
    };
    std::thread::sleep(Duration::from_millis(150));
    rig.stand_in.switch(|switches| switches.exhausted = 0);
    let second_asked = Instant::now();
    let second = wait(|done| zonal.head("p/a", soon(), done));
    let second_took = second_asked.elapsed();
    assert!(second.expect("answered").is_some());
    assert!(
        first
            .join()
            .expect("the first")
            .expect("answered")
            .is_some()
    );
    assert!(
        asked.elapsed() >= Duration::from_millis(600),
        "the delay asked for"
    );
    assert!(
        second_took >= Duration::from_millis(300),
        "held by the slow-down: {second_took:?}"
    );
}

/// No more tries on their way at once than the client's limit.
#[test]
fn no_more_tries_are_on_their_way_than_the_limit() {
    let rig = rig();
    rig.put("p/a", &pattern(1, 4096), false);
    let zonal = Arc::new(client_with(
        &rig,
        Settings {
            in_flight: 2,
            ..Settings::default()
        },
    ));
    rig.stand_in
        .switch(|switches| switches.slow_reads = Some((6, Duration::from_millis(300))));
    let asked = Instant::now();
    let heads: Vec<_> = (0..6)
        .map(|_| {
            let zonal = Arc::clone(&zonal);
            std::thread::spawn(move || wait(|done| zonal.head("p/a", soon(), done)))
        })
        .collect();
    for head in heads {
        assert!(head.join().expect("a head").expect("answered").is_some());
    }
    assert!(
        asked.elapsed() >= Duration::from_millis(850),
        "three rounds of two: {:?}",
        asked.elapsed()
    );
}

/// A read stream that gives no first answer in time is asked again at once,
/// not after the whole try's time.
#[test]
fn a_read_stream_with_no_first_answer_in_time_is_asked_again() {
    let rig = rig();
    rig.put("p/a", &pattern(1, 4096), false);
    let zonal = client_with(
        &rig,
        Settings {
            first_byte: Duration::from_millis(200),
            ..Settings::default()
        },
    );
    rig.stand_in
        .switch(|switches| switches.slow_reads = Some((1, Duration::from_secs(3))));
    let asked = Instant::now();
    let (read, found) =
        wait(|done| zonal.read("p/a", 0, vec![0; 4096], soon(), done)).expect("read");
    assert_eq!(found, Read::Bytes(4096));
    assert!(read == pattern(1, 4096));
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(zonal.retried().map(|retried| retried.timeout), Some(1));
}

/// A Whole grows by appends while it is written, as a memory save puts a
/// piece partial at one flush and bigger at the next: no refusal, no open,
/// no move. Written whole over, it is moved from an open scratch and grows
/// again by appends.
#[test]
fn a_whole_grows_by_appends_while_written_and_after_its_move() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first(&zonal, "p/m", &pattern(1, 4096), Shape::Whole, Tried::First).expect("created");
    let tag = grow(&zonal, "p/m", &tag, &pattern(2, 4096), Tried::First).expect("grown");
    assert_eq!(
        (rig.count("p/m", "open"), rig.count("p/m", "move")),
        (0, 0),
        "on the create's stream"
    );
    let moved = whole(
        &zonal,
        "p/m",
        &tag,
        &pattern(3, 4096),
        Shape::Whole,
        Tried::First,
    )
    .expect("moved");
    let grown = grow(&zonal, "p/m", &moved, &pattern(4, 4096), Tried::First).expect("grown again");
    assert!(rig.data("p/m") == [pattern(3, 4096), pattern(4, 4096)].concat());
    assert_eq!(
        Tag::of(&grown).map(|tag| (tag.size, tag.finalized)),
        Some((8192, false))
    );
    assert_eq!(rig.count("p/m", "move"), 1);
    assert!(!rig.stand_in.object("p/m").expect("there").finalized);
    rig.clean();
}

/// A key's moves go ten at once, then two a second, whatever asks them
/// sooner: under the store's ten, then two and a half, none refused.
#[test]
fn a_key_s_moves_go_ten_at_once_then_two_a_second() {
    let rig = rig_with(|switches| switches.mutations = Some((1000, Duration::from_secs(60))));
    let zonal = client(&rig);
    let mut tag = first_written(&zonal, "p/m", 1, Shape::Whole);
    for seed in 2..15 {
        tag = whole(
            &zonal,
            "p/m",
            &tag,
            &pattern(seed, 8192),
            Shape::Whole,
            Tried::First,
        )
        .expect("moved");
    }
    let moves: Vec<Instant> = rig
        .stand_in
        .landings()
        .iter()
        .filter(|landing| landing.key == "p/m" && landing.what == "move")
        .map(|landing| landing.at)
        .collect();
    assert_eq!(moves.len(), 13);
    // Over any stretch of them, no more than ten and two a second.
    for (i, first) in moves.iter().enumerate() {
        for (j, last) in moves.iter().enumerate().skip(i) {
            let most = 10.0 + 2.0 * (*last - *first).as_secs_f64() + 0.1;
            assert!(
                ((j - i + 1) as f64) <= most,
                "moves {i} to {j}: {:?}",
                *last - *first
            );
        }
    }
    assert_eq!(
        zonal.retried().map(|retried| retried.slowed),
        Some(0),
        "none refused by the store's limit"
    );
    rig.clean();
}

/// Moves of one key asked at once each take a move of their own, the later
/// ones later: never two at one instant. A move that cannot go by its try's
/// end is not taken; one taken and dropped unsent is given back.
#[test]
fn moves_asked_at_once_take_a_move_each() {
    let rig = rig();
    let zonal = client(&rig);
    let writes = &zonal.inner.writes;
    let asked = Instant::now();
    let far = asked + Duration::from_secs(60);
    let at: Vec<Option<Instant>> = (0..12)
        .map(|_| {
            let (at, taken) = writes.reserve_move("p/m", far).expect("taken");
            taken.sent();
            at
        })
        .collect();
    assert!(at[..10].iter().all(Option::is_none), "ten at once");
    let later = |n: usize| at[n].expect("later") - asked;
    assert!(later(10) >= Duration::from_millis(450) && later(10) < Duration::from_millis(600));
    assert!(later(11) >= Duration::from_millis(950) && later(11) < Duration::from_millis(1100));
    assert!(
        writes
            .reserve_move("p/m", asked + Duration::from_millis(500))
            .is_err(),
        "spent past the try's end: not taken"
    );
    let (at, dropped) = writes.reserve_move("p/m", far).expect("taken");
    drop(dropped);
    let (again, kept) = writes.reserve_move("p/m", far).expect("taken");
    kept.sent();
    let gap = again.expect("later") - at.expect("later");
    assert!(
        gap < Duration::from_millis(50),
        "the dropped one given back: {gap:?}"
    );
    assert!(
        writes
            .reserve_move("p/other", far)
            .is_ok_and(|(at, _)| at.is_none()),
        "another key's own"
    );
}

/// A whole write on a key whose moves are spent well past its try's end:
/// no move is taken that cannot go before the try ends, none is asked of
/// the store, and the key's moves are no further spent than before it; the
/// write ends Throttled by its deadline (or Late where the deadline cut a
/// try that had asked something).
#[test]
fn a_move_that_cannot_go_before_its_try_ends_is_not_taken() {
    let rig = rig();
    let zonal = client_with(
        &rig,
        Settings {
            try_for: Duration::from_secs(2),
            ..Settings::default()
        },
    );
    let tag = first_written(&zonal, "p/m", 1, Shape::Whole);
    let writes = &zonal.inner.writes;
    let far = Instant::now() + Duration::from_secs(60);
    for _ in 0..30 {
        writes.reserve_move("p/m", far).expect("taken").1.sent();
    }
    let next = || {
        writes
            .reserve_move("p/m", far)
            .expect("taken")
            .0
            .expect("later")
    };
    let before = next();
    let by = Instant::now() + Duration::from_secs(5);
    let data = bytes::Bytes::from(pattern(2, 8192));
    let written = wait(|done| {
        zonal.write(
            "p/m",
            data,
            Condition::IfMatch(tag),
            Tried::First,
            Shape::Whole,
            by,
            done,
        )
    });
    // Throttled; or Late where its last try was cut by the deadline after
    // it had asked something of the store, which may have landed.
    assert!(
        matches!(written, Err(Failure::Throttled | Failure::Late)),
        "{written:?}"
    );
    assert_eq!(rig.count("p/m", "move"), 0, "no move taken");
    let after = next();
    assert!(
        after <= before + Duration::from_millis(200),
        "spent further: {:?}",
        after - before
    );
}

/// Calls held on a key the store keeps refusing come back apart, not all at
/// the key's one instant.
#[test]
fn calls_held_on_a_key_come_back_apart() {
    let rig = rig();
    rig.put("p/a", &pattern(1, 4096), true);
    rig.stand_in
        .switch(|switches| switches.mutations = Some((0, Duration::from_secs(60))));
    let zonal = Arc::new(client(&rig));
    let deletes: Vec<_> = (0..5)
        .map(|_| {
            let zonal = Arc::clone(&zonal);
            std::thread::spawn(move || {
                wait(|done| {
                    zonal.delete(
                        "p/a",
                        None,
                        Instant::now() + Duration::from_millis(2000),
                        done,
                    )
                })
            })
        })
        .collect();
    // Each is refused by its deadline: Throttled, or Late where its last try
    // was still on its way at the deadline (a try sent and not answered may
    // have landed, so the call does not say the store refused it whole).
    // Either way the store took no delete of the key, and it is still there.
    for delete in deletes {
        let ended = delete.join().expect("a delete");
        assert!(
            matches!(ended, Err(Failure::Throttled | Failure::Late)),
            "{ended:?}"
        );
    }
    assert_eq!(rig.count("p/a", "delete"), 0, "no delete taken");
    assert!(rig.stand_in.object("p/a").is_some(), "the key is there");
    let refused: Vec<Instant> = rig
        .stand_in
        .landings()
        .iter()
        .filter(|landing| landing.key == "p/a" && landing.what == "refused")
        .map(|landing| landing.at)
        .collect();
    // Past the first five, asked together: how many come back within a
    // millisecond of another. Held to the key's one instant, nearly all do
    // (24 to 25 of 25 measured); each its own part, fewer (0 to 9 of 22 to
    // 24, the stand-in answering without Nagle's wait).
    let later = &refused[5.min(refused.len())..];
    assert!(later.len() >= 8, "{}", later.len());
    let close = later
        .iter()
        .filter(|at| {
            later.iter().any(|other| {
                other != *at && (*other).max(**at) - (*other).min(**at) < Duration::from_millis(1)
            })
        })
        .count();
    assert!(
        close * 10 <= later.len() * 6,
        "calls come back together: {close} of {}",
        later.len()
    );
}

/// A key the store says is over its moves' limit slows alone: its whole
/// write is Throttled by its deadline, while another key's calls go on at
/// once.
#[test]
fn a_key_over_its_limit_slows_that_key_alone() {
    let rig = rig_with(|switches| {
        switches.mutations = Some((1000, Duration::from_secs(60)));
        switches.moves = (1, 0.001);
    });
    rig.put("p/b", &pattern(9, 4096), false);
    // A back-off long enough that a slow-down held by every call would show.
    let zonal = Arc::new(client_with(
        &rig,
        Settings {
            first_back_off: Duration::from_millis(400),
            most_back_off: Duration::from_secs(2),
            ..Settings::default()
        },
    ));
    let tag = first_written(&zonal, "p/m", 1, Shape::Whole);
    let tag = whole(
        &zonal,
        "p/m",
        &tag,
        &pattern(2, 8192),
        Shape::Whole,
        Tried::First,
    )
    .expect("the one move it has");
    let held = {
        let zonal = Arc::clone(&zonal);
        std::thread::spawn(move || {
            let data = bytes::Bytes::from(pattern(3, 8192));
            let by = Instant::now() + Duration::from_secs(4);
            wait(|done| {
                zonal.write(
                    "p/m",
                    data,
                    Condition::IfMatch(tag),
                    Tried::First,
                    Shape::Whole,
                    by,
                    done,
                )
            })
        })
    };
    // Another key's calls, one after another while the first is held back:
    // none waits on its slow-down.
    let began = Instant::now();
    let mut slowest = Duration::ZERO;
    while began.elapsed() < Duration::from_millis(3500) {
        let asked = Instant::now();
        let head = wait(|done| zonal.head("p/b", soon(), done));
        assert!(head.expect("answered").is_some());
        slowest = slowest.max(asked.elapsed());
    }
    assert!(slowest < Duration::from_millis(150), "{slowest:?}");
    assert_eq!(held.join().expect("the write"), Err(Failure::Throttled));
}

/// A whole write asked again after its move was cut keeps the scratch it
/// made, its bytes there: the scratch's name is created once.
#[test]
fn a_rewrite_asked_again_after_its_move_keeps_its_scratch() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first_written(&zonal, "p/m", 1, Shape::Whole);
    rig.stand_in
        .switch(|switches| switches.move_cut = Some(false));
    whole(
        &zonal,
        "p/m",
        &tag,
        &pattern(2, 8192),
        Shape::Whole,
        Tried::First,
    )
    .expect("moved");
    assert!(rig.data("p/m") == pattern(2, 8192));
    assert_eq!(rig.count("p/m.scratch", "create"), 1, "created once");
    assert_eq!(rig.count("p/m", "move"), 1);
    rig.clean();
}

/// A call whose first try was sent and cut (the store may have taken it),
/// whose next try finds no token, ends as its sent try did, never Unsent:
/// the pool asks what may have landed again, and its key is unsettled.
#[test]
fn a_call_that_sent_a_try_is_never_answered_unsent() {
    struct Lapsing(std::sync::atomic::AtomicU32);
    impl Bearer for Lapsing {
        fn token(&self) -> Result<Option<String>, String> {
            match self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => Ok(Some(String::from("once"))),
                _ => Err(String::from("the token has ended")),
            }
        }
    }
    let rig = rig();
    rig.stand_in.switch(|switches| {
        switches.cut = Some(Cut {
            after: 1,
            flush_lands: true,
        });
    });
    let zonal = Zonal::start(
        config(
            &rig,
            Arc::new(Lapsing(std::sync::atomic::AtomicU32::new(0))),
        ),
        NonZeroUsize::MIN,
    )
    .expect("started");
    let written = first(&zonal, "p/a", &pattern(1, 4096), Shape::Grows, Tried::First);
    assert!(
        matches!(written, Err(Failure::Gone(_) | Failure::Late)),
        "{written:?}"
    );
    assert!(zonal.settled_by("p/a").is_some(), "unsettled a while");
    let lapsed = Zonal::start(
        config(
            &rig,
            Arc::new(Lapsing(std::sync::atomic::AtomicU32::new(1))),
        ),
        NonZeroUsize::MIN,
    )
    .expect("started");
    assert!(
        matches!(
            first(
                &lapsed,
                "p/b",
                &pattern(1, 4096),
                Shape::Grows,
                Tried::First
            ),
            Err(Failure::Unsent(_))
        ),
        "nothing sent: Unsent"
    );
}

/// How a call ends whose tries answer as `answer` says, try by try.
fn ended_after(
    zonal: &Zonal,
    by: Instant,
    held: Option<Instant>,
    answer: impl Fn(usize) -> Option<Status>,
) -> Failure {
    ended_after_with(zonal, by, None, held, answer)
}

/// As [`ended_after`], the call's deadline set `after_first` past the end of
/// its first try where one is given: whatever that try's answer made the
/// key's slow-down, it was made before, so the deadline is past it however
/// late the try is answered.
fn ended_after_with(
    zonal: &Zonal,
    by: Instant,
    after_first: Option<Duration>,
    held: Option<Instant>,
    answer: impl Fn(usize) -> Option<Status>,
) -> Failure {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let mut tries = Tries::of_key(&zonal.inner, by, "p/a");
        let mut n = 0;
        loop {
            if n == 1
                && let Some(after_first) = after_first
            {
                tries.by = Instant::now() + after_first;
            }
            if n == 1
                && let Some(held) = held
            {
                *zonal.inner.slowed.lock().expect("slowed") = Some(held);
            }
            if let Err(Ended::Failed(failure)) = tries.token() {
                return failure;
            }
            let said = answer(n);
            n += 1;
            let asked = async move {
                match said {
                    Some(status) => Err::<(), Status>(status),
                    None => std::future::pending().await,
                }
            };
            match tries.ask(asked).await {
                Some(Err(Ended::Failed(failure))) => return failure,
                Some(other) => panic!("{:?}", other.map(drop).err().map(|_| ())),
                None => {}
            }
        }
    })
}

/// A call whose sent tries the store answered RESOURCE_EXHAUSTED, each, ends
/// Throttled; one with a sent try cut (by its time, or a status other than
/// RESOURCE_EXHAUSTED) ends Late, whichever door it leaves by: a try out of
/// time after a slow-down, or a slow-down reaching past its deadline. The
/// pool then takes what it asked as one that may have landed.
#[test]
fn a_call_with_a_sent_try_cut_never_ends_throttled() {
    let rig = rig();
    let zonal = client_with(
        &rig,
        Settings {
            try_for: Duration::from_millis(200),
            first_back_off: Duration::from_millis(50),
            ..Settings::default()
        },
    );
    let exhausted = || Some(Status::resource_exhausted("over its limit"));
    let soon = || Instant::now() + Duration::from_millis(800);
    assert_eq!(
        ended_after(&zonal, soon(), None, |_| exhausted()),
        Failure::Throttled,
        "every try answered RESOURCE_EXHAUSTED"
    );
    // The deadline is set past the slow-down the first answer made, so the
    // next try is sent and cut however late that answer was handled; after a
    // cut, every way the call ends is Late.
    assert_eq!(
        ended_after_with(
            &zonal,
            Instant::now() + Duration::from_secs(60),
            Some(Duration::from_millis(400)),
            None,
            |n| match n {
                0 => exhausted(),
                _ => None,
            }
        ),
        Failure::Late,
        "a slow-down, then tries cut by their time"
    );
    assert_eq!(
        ended_after(
            &zonal,
            soon(),
            Some(Instant::now() + Duration::from_secs(60)),
            |_| Some(Status::unavailable("cut")),
        ),
        Failure::Late,
        "a cut try, then a slow-down past the deadline"
    );
}

/// The store's Internal says some 3 KB of opaque base64: a call it fails
/// says no more than the first 200 characters of it.
#[test]
fn a_failure_says_at_most_the_start_of_a_long_message() {
    let rig = rig();
    rig.put("p/a", &pattern(1, 4096), false);
    let zonal = client(&rig);
    rig.stand_in
        .switch(|switches| switches.internal_reads = 1000);
    let failed = wait(|done| zonal.head("p/a", Instant::now() + Duration::from_millis(400), done));
    let Err(Failure::Gone(words)) = failed else {
        panic!("{failed:?}");
    };
    assert!(
        words.starts_with("Internal: We encountered an internal error."),
        "{words}"
    );
    assert!(
        words.chars().count() <= 220,
        "{} characters",
        words.chars().count()
    );
}

/// A move this client did not take (its key's moves spent) sets no gate on
/// its key and counts no slow-down: the call ends Throttled at once where
/// the move could not go before its deadline, or its next try waits to the
/// move's own time; an append of the same key meanwhile goes at once.
#[test]
fn a_move_not_taken_holds_back_no_other_call_of_its_key() {
    let rig = rig();
    let zonal = client_with(
        &rig,
        Settings {
            first_back_off: Duration::from_secs(1),
            ..Settings::default()
        },
    );
    let tag = first_written(&zonal, "p/a", 1, Shape::Grows);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let spent = |at| async move { Err::<(), super::TryError>(super::TryError::MovesSpent(at)) };
    runtime.block_on(async {
        let asked = Instant::now();
        let mut tries = Tries::of_key(&zonal.inner, asked + Duration::from_millis(300), "p/a");
        assert!(tries.token().is_ok());
        let ended = tries.ask(spent(asked + Duration::from_secs(1))).await;
        assert!(matches!(
            ended,
            Some(Err(Ended::Failed(Failure::Throttled)))
        ));
        assert!(asked.elapsed() < Duration::from_millis(100), "at once");
        let asked = Instant::now();
        let mut tries = Tries::of_key(&zonal.inner, asked + Duration::from_secs(2), "p/a");
        assert!(tries.token().is_ok());
        let again = tries.ask(spent(asked + Duration::from_millis(300))).await;
        assert!(again.is_none(), "asked again");
        let waited = asked.elapsed();
        assert!(
            waited >= Duration::from_millis(280) && waited < Duration::from_millis(500),
            "{waited:?}"
        );
    });
    assert!(
        zonal
            .inner
            .slowed_keys
            .lock()
            .expect("keys")
            .get("p/a")
            .is_none(),
        "no gate"
    );
    assert_eq!(zonal.retried().map(|retried| retried.slowed), Some(0));
    let asked = Instant::now();
    grow(&zonal, "p/a", &tag, &pattern(2, 4096), Tried::First).expect("appended");
    assert!(
        asked.elapsed() < Duration::from_millis(300),
        "{:?}",
        asked.elapsed()
    );
}

/// A slow-down asked of a stream after it sent its bytes (none seen yet,
/// but the store might) may follow some that landed: the call ends Late,
/// its key unsettled, never Throttled. One asked of a call's first message
/// refused it whole: Throttled, as before.
#[test]
fn a_slow_down_after_bytes_were_sent_is_a_cut_and_one_at_the_first_message_is_not() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first_written(&zonal, "p/a", 1, Shape::Grows);
    rig.stand_in
        .switch(|switches| switches.exhausted_at = Some(1));
    let appended = grow_by(
        &zonal,
        "p/a",
        &tag,
        &pattern(2, 4096),
        Tried::First,
        Instant::now() + Duration::from_millis(800),
    );
    assert_eq!(appended, Err(Failure::Late), "after its bytes: a cut");
    assert!(zonal.settled_by("p/a").is_some(), "unsettled a while");
    rig.stand_in.switch(|switches| {
        switches.exhausted_at = None;
        switches.mutations = Some((0, Duration::from_secs(60)));
    });
    let data = bytes::Bytes::from(pattern(3, 4096));
    let created = wait(|done| {
        zonal.write(
            "p/b",
            data,
            Condition::IfAbsent,
            Tried::First,
            Shape::Grows,
            Instant::now() + Duration::from_millis(800),
            done,
        )
    });
    assert_eq!(
        created,
        Err(Failure::Throttled),
        "its first message refused"
    );
}

/// A read is answered once it has what it asked, not once its stream ends:
/// the stream is read to its end off the call's way. Four reads of a store
/// that ends each stream two seconds after its last answer take nothing
/// like four times the wait.
#[test]
fn a_read_is_answered_before_its_stream_ends() {
    let rig = rig_with(|switches| switches.read_ends_after = Some(Duration::from_secs(2)));
    rig.put("p/a", &pattern(1, 4096), false);
    let zonal = client_with(
        &rig,
        Settings {
            stall: Duration::from_secs(3),
            ..Settings::default()
        },
    );
    let asked = Instant::now();
    for _ in 0..4 {
        let (read, found) =
            wait(|done| zonal.read("p/a", 0, vec![0; 4096], soon(), done)).expect("read");
        assert_eq!(found, Read::Bytes(4096));
        assert!(read == pattern(1, 4096));
    }
    assert!(
        asked.elapsed() < Duration::from_millis(500),
        "{:?}",
        asked.elapsed()
    );
}

/// A failure's words are held to the cap as a whole: a transport error's
/// sources (a GOAWAY's debug data, the server's to choose) included.
#[test]
fn a_status_said_is_capped_with_its_sources() {
    let mut status = Status::unavailable("h2 protocol error: http2 error");
    status.set_source(std::sync::Arc::new(std::io::Error::other("d".repeat(5000))));
    let words = said(&status);
    assert_eq!(words.chars().count(), SAID_AT_MOST + 1, "{words}");
    assert!(
        words.starts_with("Unavailable: h2 protocol error"),
        "{words}"
    );
    assert!(words.ends_with('…'), "{words}");
    let short = said(&Status::not_found("no such object"));
    assert_eq!(short, "NotFound: no such object");
}

/// The stand-in's hooks for tests: an object set behind the client's back
/// reads as set, a writing the client held is gone from under its tag, and
/// one deleted at once is absent.
#[test]
fn the_stand_ins_put_and_delete_now_go_behind_the_clients_back() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first(&zonal, "p/a", &pattern(1, 4096), Shape::Grows, Tried::First).expect("written");
    rig.stand_in.put("p/a", &pattern(9, 4096));
    let (bytes, found) =
        wait(|done| zonal.read("p/a", 0, vec![0; 8192], soon(), done)).expect("read");
    assert_eq!(found, Read::Bytes(4096));
    assert_eq!(bytes[..4096], pattern(9, 4096)[..]);
    let appended = wait(|done| {
        zonal.append(
            "p/a",
            4096,
            bytes::Bytes::from(pattern(2, 4096)),
            Condition::IfMatch(tag),
            Tried::First,
            soon(),
            done,
        )
    });
    assert_eq!(appended, Err(Failure::Refused), "not the writing it held");
    rig.stand_in.delete_now("p/a");
    assert_eq!(wait(|done| zonal.head("p/a", soon(), done)), Ok(None));
}

/// A whole write's first try looks for no scratch a try before it left: no
/// read stream asks for the scratch before it is made.
#[test]
fn a_whole_writes_first_try_reads_no_scratch() {
    let rig = rig();
    let zonal = client(&rig);
    let tag = first(&zonal, "p/a", &pattern(1, 4096), Shape::Whole, Tried::First).expect("written");
    let data = bytes::Bytes::from(pattern(2, 4096));
    wait(|done| {
        zonal.write(
            "p/a",
            data,
            Condition::IfMatch(tag),
            Tried::First,
            Shape::Whole,
            soon(),
            done,
        )
    })
    .expect("written over");
    assert_eq!(rig.stand_in.read_streams("p/a.scratch"), 0);
}

/// The stand-in's latency switch, set while a test runs: each answer (a
/// write, a read, a HEAD, a delete) comes that late, its effect landed at
/// once; switched off, answers are quick again.
#[test]
fn the_stand_ins_latency_holds_back_every_answer_not_its_effect() {
    let rig = rig();
    let zonal = client(&rig);
    let latency = Duration::from_millis(300);
    rig.stand_in
        .switch(|switches| switches.latency = Some(latency));
    let asked = Instant::now();
    let tag = first(&zonal, "p/a", &pattern(1, 4096), Shape::Whole, Tried::First).expect("written");
    let answered = asked.elapsed();
    assert!(answered >= latency, "written in {answered:?}");
    // The write's last landing (its bytes in the object) came a whole
    // latency before its answer.
    let landed = rig
        .stand_in
        .landings()
        .iter()
        .filter(|landing| landing.key == "p/a")
        .map(|landing| landing.at)
        .max()
        .expect("landed");
    assert!(
        landed + latency <= asked + answered,
        "landed {:?} after the ask, answered {answered:?}",
        landed - asked
    );
    let asked = Instant::now();
    let (_, found) = wait(|done| zonal.read("p/a", 0, vec![0; 8192], soon(), done)).expect("read");
    assert_eq!(found, Read::Bytes(4096));
    assert!(asked.elapsed() >= latency, "read in {:?}", asked.elapsed());
    let asked = Instant::now();
    wait(|done| zonal.delete("p/a", Some(tag), soon(), done)).expect("deleted");
    assert!(
        asked.elapsed() >= latency,
        "deleted in {:?}",
        asked.elapsed()
    );
    rig.stand_in.switch(|switches| switches.latency = None);
    let asked = Instant::now();
    assert_eq!(wait(|done| zonal.head("p/a", soon(), done)), Ok(None));
    assert!(
        asked.elapsed() < latency,
        "quick again: {:?}",
        asked.elapsed()
    );
}

/// The stand-in answers without Nagle's wait on its accepted sockets: ten
/// first writes and ten reads, one after another, take nothing like the
/// delayed ACKs (some 40 ms each) they waited on before: about 1.2 s then,
/// some 40 ms now.
#[test]
fn the_stand_in_answers_without_nagles_wait() {
    let rig = rig();
    let zonal = client(&rig);
    let asked = Instant::now();
    for round in 0..10u8 {
        first(
            &zonal,
            &format!("p/{round}"),
            &pattern(round, 4096),
            Shape::Slot,
            Tried::First,
        )
        .expect("written");
    }
    for round in 0..10u8 {
        wait(|done| zonal.read(&format!("p/{round}"), 0, vec![0; 4096], soon(), done))
            .expect("read");
    }
    assert!(
        asked.elapsed() < Duration::from_millis(400),
        "ten writes and ten reads in {:?}",
        asked.elapsed()
    );
}

/// A listing gives every key under its prefix, page after page: 1,500 keys
/// come back in more than one page of the store's, and all of them are
/// answered, in order.
#[test]
fn a_listing_gives_every_key_past_the_store_s_first_page() {
    let rig = rig();
    let zonal = client(&rig);
    for n in 0..1500 {
        rig.put(&format!("p/{n:05}"), &[], true);
    }
    rig.put("q/other", &[], true);
    let listed = wait(|done| zonal.list("p/", soon(), done)).expect("listed");
    let wanted: Vec<String> = (0..1500).map(|n| format!("p/{n:05}")).collect();
    assert_eq!(listed, wanted);
}

/// An earlier build's piece that a listing reaches only past the store's
/// first page (a thousand keys sort before it) still keeps the pool from
/// being marked as this layout's.
#[test]
fn a_piece_past_the_first_page_of_a_listing_keeps_the_pool_unmarked() {
    let rig = rig();
    let zonal = client(&rig);
    for n in 0..1000 {
        rig.put(&format!("c/pool/.kept-{n:04}"), &[], true);
    }
    rig.put("c/pool/00000000/00", &pattern(1, 4096), true);
    let refused = crate::layout(&zonal, "c/pool").expect_err("an earlier build's pool");
    assert!(
        refused.to_string().contains("c/pool/00000000/00"),
        "{refused}"
    );
    assert_eq!(
        wait(|done| zonal.head("c/pool/layout", soon(), done)),
        Ok(None),
        "not marked"
    );
}

/// A read takes the store's ranges only end to end from where it asked:
/// bytes that begin before it or after it, or a range left out between two,
/// fail the read as DATA_LOSS, never filling it; asked again, a whole answer
/// is taken.
#[test]
fn a_read_takes_the_store_s_ranges_only_end_to_end_from_where_it_asked() {
    let content = pattern(1, 12288);
    for misread in [
        Misread::Before(16),
        Misread::Before(8192),
        Misread::After(16),
        Misread::Hole,
    ] {
        let rig = rig_with(|switches| switches.misreads = Some((u32::MAX, misread)));
        let zonal = client(&rig);
        rig.put("p/a", &content, false);
        let by = Instant::now() + Duration::from_secs(1);
        let read = wait(|done| zonal.read("p/a", 4096, vec![0; 4096], by, done));
        assert!(
            matches!(&read, Err(Failure::Gone(why)) if why.starts_with("DataLoss")),
            "{misread:?}: {:?}",
            read.map(|(bytes, found)| (bytes == content[4096..8192], found))
        );
        rig.stand_in
            .switch(|switches| switches.misreads = Some((1, misread)));
        let (read, found) = wait(|done| zonal.read("p/a", 4096, vec![0; 4096], soon(), done))
            .unwrap_or_else(|failed| panic!("{misread:?} once: {failed}"));
        assert_eq!(found, Read::Bytes(4096), "{misread:?} once");
        assert!(read == content[4096..8192], "{misread:?} once");
        rig.clean();
    }
}

/// A read answered in several ranges, the last an empty one that says the
/// offset asked, takes them all: the empty one places nothing.
#[test]
fn a_read_answered_in_ranges_and_an_empty_last_is_read_whole() {
    let rig = rig_with(|switches| switches.split_reads = true);
    let zonal = client(&rig);
    let content = pattern(1, 12288);
    rig.put("p/a", &content, false);
    for (from, len, came) in [(4096, 4096, 4096), (0, 12288, 12288), (8192, 8192, 4096)] {
        let (read, found) = wait(|done| zonal.read("p/a", from, vec![0; len], soon(), done))
            .unwrap_or_else(|failed| panic!("{from}: {failed}"));
        assert_eq!(found, Read::Bytes(came), "{from}");
        assert!(
            read[..came] == content[from as usize..from as usize + came],
            "{from}"
        );
    }
    rig.clean();
}

/// A writing read back to go on after a cut is judged on the bytes that came:
/// a description that says more than came fails its read as DATA_LOSS, is
/// not taken as the start of these bytes, nor read past, and the try is
/// asked again: once, the next try writes it whole.
#[test]
fn a_writing_read_back_after_a_cut_is_judged_on_the_bytes_that_came() {
    let data = pattern(1, MESSAGE + 4096);
    for (times, writes) in [(u32::MAX, false), (1, true)] {
        let rig = rig();
        let zonal = client(&rig);
        rig.stand_in.switch(|switches| {
            switches.cut = Some(Cut {
                after: 2,
                flush_lands: false,
            });
            switches.misreads = Some((times, Misread::Overstated(16)));
        });
        let written = first(&zonal, "p/a", &data, Shape::Grows, Tried::First);
        match writes {
            true => {
                let tag = written.unwrap_or_else(|failed| panic!("the next try: {failed}"));
                assert!(rig.data("p/a") == data, "once");
                assert_eq!(Tag::of(&tag).map(|tag| tag.size), Some(data.len() as u64));
            }
            false => assert!(
                matches!(&written, Err(Failure::Gone(why)) if why.starts_with("DataLoss")),
                "{written:?}"
            ),
        }
        rig.clean();
    }
}

/// A read gives every byte it asked that the object holds by its
/// description, or fails as DATA_LOSS: a read ended short of them never
/// gives fewer, whose rest would be taken as zeros; asked again, a whole
/// answer is taken. Past the object's end, what it holds is all.
#[test]
fn a_read_gives_every_byte_asked_that_the_object_holds() {
    let content = pattern(1, 12288);
    for (from, len) in [(4096, 4096), (8192, 8192)] {
        let rig = rig_with(|switches| switches.misreads = Some((u32::MAX, Misread::Short(16))));
        let zonal = client(&rig);
        rig.put("p/a", &content, false);
        let by = Instant::now() + Duration::from_secs(1);
        let read = wait(|done| zonal.read("p/a", from, vec![0; len], by, done));
        assert!(
            matches!(&read, Err(Failure::Gone(why)) if why.starts_with("DataLoss")),
            "{from}: {:?}",
            read.map(|(_, found)| found)
        );
        rig.stand_in
            .switch(|switches| switches.misreads = Some((1, Misread::Short(16))));
        let (read, found) = wait(|done| zonal.read("p/a", from, vec![0; len], soon(), done))
            .unwrap_or_else(|failed| panic!("{from}, short once: {failed}"));
        let came = (content.len() - from as usize).min(len);
        assert_eq!(found, Read::Bytes(came), "{from}");
        assert!(
            read[..came] == content[from as usize..from as usize + came],
            "{from}"
        );
        rig.clean();
    }
}

/// A piece that grows, its writing found finalized by a life after the one
/// that wrote it (settled for a whole write that never came, or finalized
/// by another), is never appended to: where the record says this worker
/// holds the place, the piece is put whole on that tag, and grows by
/// appends again after.
#[test]
fn a_finalized_writing_of_a_growing_piece_is_put_whole_on_its_tag_where_held() {
    const MIB: u64 = 1 << 20;
    let rig = rig();
    let pool_of = |zonal: Zonal| {
        let mut settings = crate::pool::Settings::new("cluster/pool-z", 4 * 64 * MIB, 64 * MIB);
        settings.patience = Duration::from_secs(4);
        let pool = crate::pool::BucketPool::new(Arc::new(zonal), settings);
        pool.held_by(Arc::new(|_| crate::Holding::Holds));
        pool
    };
    let first = pattern(1, 64 * 1024);
    let before = pool_of(client(&rig));
    before.write(0, &first).expect("written");
    before.flush().expect("flushed");
    let key = before.key(0);
    drop(before);
    // The earlier life's writing, finalized as it is.
    let kept = rig.data(&key);
    rig.stand_in.put(&key, &kept);
    assert!(
        rig.stand_in
            .object(&key)
            .is_some_and(|object| object.finalized)
    );

    let after = pool_of(client(&rig));
    let more = pattern(2, 64 * 1024);
    after.write(first.len() as u64, &more).expect("written");
    after
        .flush()
        .expect("put whole on the finalized writing's tag, not appended to");
    let mut read = vec![0; first.len() + more.len()];
    after.read(0, &mut read).expect("read");
    assert_eq!(&read[..first.len()], first.as_slice());
    assert_eq!(&read[first.len()..], more.as_slice());
    assert!(
        rig.stand_in
            .object(&key)
            .is_some_and(|object| !object.finalized),
        "the piece grows by appends again"
    );
    let grown = pattern(3, 64 * 1024);
    after
        .write((first.len() + more.len()) as u64, &grown)
        .expect("written");
    after.flush().expect("appended");
    drop(after);
    let fresh = pool_of(client(&rig));
    let mut read = vec![0; grown.len()];
    fresh
        .read((first.len() + more.len()) as u64, &mut read)
        .expect("read by a new life");
    assert_eq!(read, grown);
    rig.clean();
}
