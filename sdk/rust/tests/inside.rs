#![allow(clippy::unwrap_used, clippy::expect_used)]

mod fake;

use std::time::Duration;

use fake::{Fake, failure};
use prost::Message;
use tokio_stream::StreamExt;
use tonic::Code;
use virtax::{
    Conflict, Ended, Error, Exec, Invalid, LineStream, Missing, Signal, Terminal, TunnelTo, Typed,
    Written,
};
use virtax_client::api::inside as api;

#[tokio::test]
async fn exec_sends_the_command_first_then_what_is_typed_and_gives_back_what_it_writes() {
    let (fake, client) = Fake::start().await;
    fake.stream(
        "Inside.Exec",
        &[
            api::Written {
                written: Some(api::written::Written::Output(b"hi\n".to_vec())),
            },
            api::Written {
                written: Some(api::written::Written::Errors(b"oops\n".to_vec())),
            },
            api::Written {
                written: Some(api::written::Written::Exited(api::Exited {
                    exited: Some(api::exited::Exited::Code(3)),
                })),
            },
        ],
    );
    let exec = Exec::new(["sh", "-c", "cat"])
        .cwd("/srv")
        .env("A", "1")
        .user("deploy")
        .terminal(Terminal::new(80, 24))
        .timeout(Duration::from_secs(30))
        .name("shell")
        .keep();
    let written: Vec<Written> = client
        .machine("mch_1")
        .exec(
            exec,
            tokio_stream::iter([
                Typed::Chunk(b"hi\n".to_vec()),
                Typed::Resize(Terminal::new(100, 30)),
                Typed::Signal(Signal::Term),
                Typed::End,
            ]),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(
        written,
        [
            Written::Output(b"hi\n".to_vec()),
            Written::Errors(b"oops\n".to_vec()),
            Written::Exited(Ended::Code(3))
        ]
    );
    let asked: Vec<Option<api::exec_request::Request>> = fake
        .asked::<api::ExecRequest>("Inside.Exec")
        .into_iter()
        .map(|message| message.request)
        .collect();
    use api::exec_request::Request;
    use api::typed::Typed as Wire;
    assert_eq!(
        asked,
        [
            Some(Request::Start(api::ExecStart {
                machine: "mch_1".into(),
                exec: Some(api::Exec {
                    command: vec!["sh".into(), "-c".into(), "cat".into()],
                    cwd: Some("/srv".into()),
                    env: [("A".to_owned(), "1".to_owned())].into(),
                    user: Some("deploy".into()),
                    terminal: Some(api::Terminal {
                        columns: 80,
                        rows: 24
                    }),
                    timeout: Some(30),
                    r#as: Some("shell".into()),
                    keep: Some(true),
                }),
            })),
            Some(Request::Typed(api::Typed {
                typed: Some(Wire::Bytes(b"hi\n".to_vec()))
            })),
            Some(Request::Typed(api::Typed {
                typed: Some(Wire::Resize(api::Resize {
                    columns: 100,
                    rows: 30
                }))
            })),
            Some(Request::Typed(api::Typed {
                typed: Some(Wire::Signal(api::Signal::Term.into()))
            })),
            Some(Request::Typed(api::Typed {
                typed: Some(Wire::End(true))
            })),
        ]
    );

    let _ran = client
        .machine("mch_1")
        .exec(Exec::new(["true"]), tokio_stream::empty())
        .await
        .unwrap();
    let last = fake.asked::<api::ExecRequest>("Inside.Exec").pop().unwrap();
    assert_eq!(
        last.request,
        Some(Request::Start(api::ExecStart {
            machine: "mch_1".into(),
            exec: Some(api::Exec {
                command: vec!["true".into()],
                ..Default::default()
            }),
        })),
        "what is not given is left out"
    );
}

#[tokio::test]
async fn a_timeout_finer_than_a_second_is_refused_before_anything_is_sent() {
    let (fake, client) = Fake::start().await;
    let error = client
        .machine("mch_1")
        .exec(
            Exec::new(["true"]).timeout(Duration::from_millis(1500)),
            tokio_stream::empty(),
        )
        .await
        .err()
        .unwrap();
    assert!(
        matches!(error, Error::Invalid(Invalid::NotAsGiven { ref field, .. }) if field == "timeout"),
        "{error:?}"
    );
    assert!(fake.methods().iter().all(|method| method != "Inside.Exec"));
}

#[tokio::test]
async fn a_tunnel_a_call_and_the_logs_send_what_they_are_given_and_give_back_what_comes() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    fake.stream(
        "Inside.Tunnel",
        &[api::Chunk {
            bytes: b"HTTP/1.1 200".to_vec(),
            ended: false,
            cut: false,
        }],
    );
    let back: Vec<Vec<u8>> = machine
        .tunnel(
            TunnelTo::Port {
                port: 8080,
                address: Some("127.0.0.1".into()),
            },
            tokio_stream::iter([b"GET /".to_vec()]),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(back, [b"HTTP/1.1 200".to_vec()]);
    let _tunnel = machine
        .tunnel(
            TunnelTo::Socket("/run/app.sock".into()),
            tokio_stream::empty(),
        )
        .await
        .unwrap();
    use api::tunnel_request::Request as Tunnel;
    let tunnels: Vec<Option<Tunnel>> = fake
        .asked::<api::TunnelRequest>("Inside.Tunnel")
        .into_iter()
        .map(|message| message.request)
        .collect();
    assert_eq!(
        tunnels,
        [
            Some(Tunnel::Start(api::TunnelStart {
                machine: "mch_1".into(),
                to: Some(api::tunnel_start::To::Port(api::Port {
                    port: 8080,
                    address: Some("127.0.0.1".into())
                })),
                halves: Some(true),
            })),
            Some(Tunnel::Chunk(api::Chunk {
                bytes: b"GET /".to_vec(),
                ended: false,
                cut: false
            })),
            Some(Tunnel::Chunk(api::Chunk {
                bytes: Vec::new(),
                ended: true,
                cut: false
            })),
            Some(Tunnel::Start(api::TunnelStart {
                machine: "mch_1".into(),
                to: Some(api::tunnel_start::To::Socket("/run/app.sock".into())),
                halves: Some(true),
            })),
            Some(Tunnel::Chunk(api::Chunk {
                bytes: Vec::new(),
                ended: true,
                cut: false
            })),
        ]
    );

    fake.stream(
        "Inside.Call",
        &[api::Chunk {
            bytes: vec![1, 2],
            ended: false,
            cut: false,
        }],
    );
    let answered: Vec<Vec<u8>> = machine
        .call(
            "metrics",
            "/metrics.Metrics/Get",
            tokio_stream::iter([vec![9]]),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(answered, [vec![1, 2]]);
    use api::call_request::Request as Call;
    let calls: Vec<Option<Call>> = fake
        .asked::<api::CallRequest>("Inside.Call")
        .into_iter()
        .map(|message| message.request)
        .collect();
    assert_eq!(
        calls,
        [
            Some(Call::Start(api::CallStart {
                machine: "mch_1".into(),
                service: "metrics".into(),
                method: "/metrics.Metrics/Get".into(),
            })),
            Some(Call::Chunk(api::Chunk {
                bytes: vec![9],
                ended: false,
                cut: false
            })),
        ]
    );

    fake.stream(
        "Inside.Logs",
        &[
            api::Line {
                at: Some(prost_types::Timestamp {
                    seconds: 1_796_000_592,
                    nanos: 0,
                }),
                stream: api::line::Stream::Errors.into(),
                line: "boom".into(),
            },
            api::Line {
                at: None,
                stream: api::line::Stream::Output.into(),
                line: "ok".into(),
            },
        ],
    );
    let lines: Vec<(LineStream, String, bool)> = machine
        .logs(true, Some(10))
        .await
        .unwrap()
        .map(Result::unwrap)
        .map(|line| (line.stream, line.line, line.at.is_some()))
        .collect()
        .await;
    assert_eq!(
        lines,
        [
            (LineStream::Errors, "boom".to_owned(), true),
            (LineStream::Output, "ok".to_owned(), false)
        ]
    );
    let _lines = machine.logs(false, None).await.unwrap();
    let [follow, once] = fake
        .asked::<api::LogsRequest>("Inside.Logs")
        .try_into()
        .unwrap();
    assert_eq!((follow.follow, follow.tail), (Some(true), Some(10)));
    assert_eq!((once.follow, once.tail), (Some(false), None));
}

/// A tunnel says halves: its answer ends where the machine's end ends what it sends, and what is still sent after
/// that reaches the machine's end, all of 1 MiB of it, until what is sent ends, which is said as its end.
#[tokio::test]
async fn a_tunnel_sends_on_after_the_machine_s_end_ended_its_own() {
    const AFTER: usize = 1 << 20;
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    let (send, sent) = tokio::sync::mpsc::channel(4);
    let back: Vec<Vec<u8>> = machine
        .tunnel(
            TunnelTo::Port {
                port: 9000,
                address: None,
            },
            tokio_stream::wrappers::ReceiverStream::new(sent),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(
        back,
        [b"hi".to_vec()],
        "the answer ends at the machine's end"
    );
    for piece in vec![7u8; AFTER].chunks(64 * 1024) {
        send.send(piece.to_vec())
            .await
            .expect("the tunnel goes on taking what is sent");
    }
    drop(send);
    use api::tunnel_request::Request as Tunnel;
    let started = std::time::Instant::now();
    loop {
        let pieces: Vec<api::Chunk> = fake
            .asked::<api::TunnelRequest>("Inside.Tunnel")
            .into_iter()
            .filter_map(|message| match message.request {
                Some(Tunnel::Chunk(piece)) => Some(piece),
                _ => None,
            })
            .collect();
        if pieces.last().is_some_and(|piece| piece.ended) {
            let heard: usize = pieces.iter().map(|piece| piece.bytes.len()).sum();
            assert_eq!(
                heard, AFTER,
                "all that was sent after reached the machine's end"
            );
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "the end of what is sent is said"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn the_machines_own_refusals_come_typed() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    fake.fail(
        "Inside.Tunnel",
        failure(
            Code::NotFound,
            "nothing listens there inside the machine",
            "virtax.init.NothingListens",
            api::NothingListens {}.encode_to_vec(),
        ),
    );
    let error = machine
        .tunnel(
            TunnelTo::Port {
                port: 1,
                address: None,
            },
            tokio_stream::empty(),
        )
        .await
        .err()
        .unwrap();
    assert!(
        matches!(error, Error::Missing(Missing::NothingListens)),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "nothing listens there inside the machine"
    );

    fake.fail(
        "Inside.Call",
        failure(
            Code::NotFound,
            "the machine has no such guest service",
            "virtax.init.NoSuchService",
            api::NoSuchService {
                service: "nope".into(),
            }
            .encode_to_vec(),
        ),
    );
    let error = machine
        .call("nope", "/x/Y", tokio_stream::empty())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::Missing(Missing::NoSuchService { service }) if service == "nope"),
        "{error:?}"
    );

    fake.fail(
        "Inside.Exec",
        failure(
            Code::InvalidArgument,
            "the machine has no such user",
            "virtax.init.NoSuchUser",
            api::NoSuchUser { user: "bob".into() }.encode_to_vec(),
        ),
    );
    let error = machine
        .exec(Exec::new(["id"]).user("bob"), tokio_stream::empty())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::Invalid(Invalid::NoSuchUser { user }) if user == "bob"),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_kept_command_is_joined_by_its_name_and_the_caller_that_had_it_is_told_it_was_taken() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    fake.stream(
        "Inside.Exec",
        &[api::Written {
            written: Some(api::written::Written::Taken(api::Taken {})),
        }],
    );
    let had: Vec<Written> = machine
        .exec(
            Exec::new(["sh"]).name("shell").keep(),
            tokio_stream::empty(),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(had, [Written::Taken]);

    fake.stream(
        "Inside.Join",
        &[api::Written {
            written: Some(api::written::Written::Output(b"$ ".to_vec())),
        }],
    );
    let joined: Vec<Written> = machine
        .join(
            "shell",
            tokio_stream::iter([Typed::Chunk(b"ls\n".to_vec())]),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(joined, [Written::Output(b"$ ".to_vec())]);
    use api::join_request::Request;
    let asked: Vec<Option<Request>> = fake
        .asked::<api::JoinRequest>("Inside.Join")
        .into_iter()
        .map(|message| message.request)
        .collect();
    assert_eq!(
        asked,
        [
            Some(Request::Start(api::JoinStart {
                machine: "mch_1".into(),
                exec: "shell".into(),
                had: None,
            })),
            Some(Request::Typed(api::Typed {
                typed: Some(api::typed::Typed::Bytes(b"ls\n".to_vec())),
            })),
        ]
    );

    fake.fail(
        "Inside.Join",
        failure(
            Code::NotFound,
            "no command of that name is kept in the machine",
            "virtax.init.NoSuchExec",
            api::NoSuchExec {
                exec: "gone".into(),
            }
            .encode_to_vec(),
        ),
    );
    let error = machine
        .join("gone", tokio_stream::empty())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::Missing(Missing::NoSuchExec { exec }) if exec == "gone"),
        "{error:?}"
    );

    fake.fail(
        "Inside.Exec",
        failure(
            Code::FailedPrecondition,
            "a command of that name runs in the machine already",
            "virtax.init.ExecNameTaken",
            api::ExecNameTaken {
                exec: "shell".into(),
            }
            .encode_to_vec(),
        ),
    );
    let error = machine
        .exec(
            Exec::new(["sh"]).name("shell").keep(),
            tokio_stream::empty(),
        )
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&error, Error::Conflict(Conflict::ExecNameTaken { exec }) if exec == "shell"),
        "{error:?}"
    );
}

fn said_last(last: api::written::Written) -> [api::Written; 3] {
    [
        api::Written {
            written: Some(api::written::Written::Output(b"hi\n".to_vec())),
        },
        api::Written {
            written: Some(api::written::Written::Errors(b"err\n".to_vec())),
        },
        api::Written {
            written: Some(last),
        },
    ]
}

async fn all_within(
    written: impl tokio_stream::Stream<Item = Result<Written, Error>>,
) -> Vec<Written> {
    tokio::time::timeout(
        Duration::from_secs(3),
        written.map(Result::unwrap).collect::<Vec<_>>(),
    )
    .await
    .expect("what a command writes ends at its last word, though control holds its answers open")
}

#[tokio::test]
async fn an_exec_ends_at_exited_and_ending_its_input_ends_the_callers_side() {
    let (fake, client) = Fake::start().await;
    fake.hold_open("Inside.Exec");
    fake.stream(
        "Inside.Exec",
        &said_last(api::written::Written::Exited(api::Exited {
            exited: Some(api::exited::Exited::Code(0)),
        })),
    );
    let typed = tokio_stream::iter([Typed::End]).chain(tokio_stream::pending());
    let written = client
        .machine("mch_1")
        .exec(Exec::new(["sh", "-c", "echo hi; echo err >&2"]), typed)
        .await
        .unwrap();
    assert_eq!(
        all_within(written).await,
        [
            Written::Output(b"hi\n".to_vec()),
            Written::Errors(b"err\n".to_vec()),
            Written::Exited(Ended::Code(0))
        ]
    );
    tokio::time::timeout(
        Duration::from_secs(3),
        fake.seen(|fake| fake.closed("Inside.Exec")),
    )
    .await
    .expect("the caller's side ends once it has said the end of its input");
}

#[tokio::test]
async fn an_exec_whose_caller_types_on_ends_at_exited_and_a_join_at_taken() {
    let (fake, client) = Fake::start().await;
    fake.hold_open("Inside.Exec");
    fake.hold_open("Inside.Join");
    fake.stream(
        "Inside.Exec",
        &said_last(api::written::Written::Exited(api::Exited {
            exited: Some(api::exited::Exited::Code(3)),
        })),
    );
    fake.stream(
        "Inside.Join",
        &said_last(api::written::Written::Taken(api::Taken {})),
    );
    let machine = client.machine("mch_1");
    let written = machine
        .exec(Exec::new(["cat"]), tokio_stream::pending())
        .await
        .unwrap();
    assert_eq!(
        all_within(written).await.last(),
        Some(&Written::Exited(Ended::Code(3)))
    );
    let written = machine
        .join("shell", tokio_stream::pending())
        .await
        .unwrap();
    assert_eq!(all_within(written).await.last(), Some(&Written::Taken));
}

/// What a program types to a command that is already over, more input, a signal, a resize, the end of its input, is
/// let fall: what the command wrote and how it ended are read whole. The fake ends the call as control does, the
/// moment the command is over, whatever is still being sent.
#[tokio::test]
async fn what_is_typed_to_a_command_that_is_over_is_let_fall() {
    let (fake, client) = Fake::start().await;
    fake.stream(
        "Inside.Exec",
        &[
            api::Written {
                written: Some(api::written::Written::Output(b"over\n".to_vec())),
            },
            api::Written {
                written: Some(api::written::Written::Exited(api::Exited {
                    exited: Some(api::exited::Exited::Code(0)),
                })),
            },
        ],
    );
    let late = tokio_stream::iter([
        Typed::Chunk(b"more".to_vec()),
        Typed::Signal(Signal::Term),
        Typed::Resize(Terminal::new(80, 24)),
        Typed::End,
        Typed::End,
    ])
    .throttle(Duration::from_millis(50));
    // Nothing until the command is surely over, then each of them.
    let over = tokio_stream::once(())
        .then(|()| tokio::time::sleep(Duration::from_millis(200)))
        .filter_map(|()| None::<Typed>);
    let typed = over.chain(late);
    let written = client
        .machine("mch_1")
        .exec(Exec::new(["uname"]), typed)
        .await
        .unwrap();
    assert_eq!(
        all_within(written).await,
        [
            Written::Output(b"over\n".to_vec()),
            Written::Exited(Ended::Code(0))
        ]
    );
}

#[tokio::test]
async fn a_write_racing_the_end_never_loses_what_came() {
    let (fake, client) = Fake::start().await;
    let whole: Vec<u8> = (0..(1u32 << 20)).map(|at| (at % 251) as u8).collect();
    let mut said: Vec<api::Written> = whole
        .chunks(1 << 16)
        .map(|piece| api::Written {
            written: Some(api::written::Written::Output(piece.to_vec())),
        })
        .collect();
    said.push(api::Written {
        written: Some(api::written::Written::Exited(api::Exited {
            exited: Some(api::exited::Exited::Code(0)),
        })),
    });
    fake.stream("Inside.Exec", &said);
    for _ in 0..20 {
        let typed = tokio_stream::iter((0..200).map(|_| Typed::Chunk(b"y\n".to_vec())))
            .chain(tokio_stream::iter([Typed::End]));
        let written = client
            .machine("mch_1")
            .exec(Exec::new(["head", "-c", "1048576"]), typed)
            .await
            .unwrap();
        let got = all_within(written).await;
        let output: Vec<u8> = got
            .iter()
            .filter_map(|one| match one {
                Written::Output(bytes) => Some(bytes.clone()),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(output.len(), whole.len());
        assert!(output == whole);
        assert_eq!(got.last(), Some(&Written::Exited(Ended::Code(0))));
    }
}

/// A command's input larger than one message may be arrives whole and in order, cut by the SDK.
#[tokio::test]
async fn a_commands_input_larger_than_a_message_arrives_whole() {
    const MIB: usize = 1 << 20;
    let (fake, client) = Fake::start().await;
    fake.stream(
        "Inside.Exec",
        &[api::Written {
            written: Some(api::written::Written::Exited(api::Exited {
                exited: Some(api::exited::Exited::Code(0)),
            })),
        }],
    );
    let whole: Vec<u8> = [vec![b'a'; MIB], vec![b'b'; 5 * MIB], vec![b'c'; MIB]].concat();
    let written: Vec<Written> = client
        .machine("mch_1")
        .exec(
            Exec::new(["wc", "-c"]),
            tokio_stream::iter([Typed::Chunk(whole.clone()), Typed::End]),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(written, [Written::Exited(Ended::Code(0))]);
    let typed: Vec<Vec<u8>> = fake
        .asked::<api::ExecRequest>("Inside.Exec")
        .into_iter()
        .filter_map(|message| match message.request {
            Some(api::exec_request::Request::Typed(api::Typed {
                typed: Some(api::typed::Typed::Bytes(bytes)),
            })) => Some(bytes),
            _ => None,
        })
        .collect();
    assert!(
        typed
            .iter()
            .all(|piece| !piece.is_empty() && piece.len() <= MIB)
    );
    assert!(typed.concat() == whole);
}

#[tokio::test]
async fn join_again_goes_on_after_what_was_had_and_types_again_what_the_command_had_not_read() {
    use virtax::KeptInput;
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    let kept = KeptInput::new();
    fake.stream(
        "Inside.Exec",
        &[api::Written {
            written: Some(api::written::Written::Output(b"kept:one\n".to_vec())),
        }],
    );
    let had: u64 = machine
        .exec(
            Exec::new(["sh"]).name("again").keep(),
            kept.keep(tokio_stream::iter([
                Typed::Chunk(b"one\n".to_vec()),
                Typed::Chunk(b"two\n".to_vec()),
            ])),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .filter_map(|written| match written {
            Written::Output(bytes) => Some(bytes.len() as u64),
            _ => None,
        })
        .fold(0, |all, one| all + one)
        .await;
    fake.stream(
        "Inside.Join",
        &[
            api::Written {
                written: Some(api::written::Written::Joined(api::Joined { read: 4 })),
            },
            api::Written {
                written: Some(api::written::Written::Missed(3)),
            },
            api::Written {
                written: Some(api::written::Written::Output(b"kept:two\n".to_vec())),
            },
        ],
    );
    // As control: the join's answer opens at once, before anything is typed.
    fake.hold_open("Inside.Join");
    let joined: Vec<Written> = machine
        .join_again(
            "again",
            had,
            &kept,
            tokio_stream::iter([Typed::Chunk(b"three\n".to_vec())]),
        )
        .await
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(
        joined,
        [
            Written::Joined { read: 4 },
            Written::Missed(3),
            Written::Output(b"kept:two\n".to_vec()),
        ]
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    use api::join_request::Request;
    let asked: Vec<Option<Request>> = fake
        .asked::<api::JoinRequest>("Inside.Join")
        .into_iter()
        .map(|message| message.request)
        .collect();
    assert_eq!(
        asked.first(),
        Some(&Some(Request::Start(api::JoinStart {
            machine: "mch_1".into(),
            exec: "again".into(),
            had: Some(had),
        }))),
        "{asked:?}"
    );
    let typed: Vec<u8> = asked
        .iter()
        .skip(1)
        .filter_map(|request| match request {
            Some(Request::Typed(api::Typed {
                typed: Some(api::typed::Typed::Bytes(bytes)),
            })) => Some(bytes.clone()),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(
        String::from_utf8_lossy(&typed),
        "two\nthree\n",
        "what the command had not read, then what is typed now"
    );
}

/// A tunnel whose answer is dropped before its end is cut: the machine's end
/// is told a cut, never an end, though what is sent has not ended.
#[tokio::test]
async fn a_tunnel_given_up_before_its_end_says_a_cut() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    let (send, sent) = tokio::sync::mpsc::channel(4);
    let back = machine
        .tunnel(
            TunnelTo::Port {
                port: 9001,
                address: None,
            },
            tokio_stream::wrappers::ReceiverStream::new(sent),
        )
        .await
        .unwrap();
    send.send(b"some".to_vec()).await.unwrap();
    use api::tunnel_request::Request as Tunnel;
    let pieces = |fake: &Fake| -> Vec<api::Chunk> {
        fake.asked::<api::TunnelRequest>("Inside.Tunnel")
            .into_iter()
            .filter_map(|message| match message.request {
                Some(Tunnel::Chunk(piece)) => Some(piece),
                _ => None,
            })
            .collect()
    };
    fake.seen(|fake| !pieces(fake).is_empty()).await;
    drop(back);
    let started = std::time::Instant::now();
    while !pieces(&fake).iter().any(|piece| piece.cut) {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "a cut is said: {:?}",
            pieces(&fake)
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let told = pieces(&fake);
    assert_eq!(
        told.first().map(|piece| piece.bytes.as_slice()),
        Some(b"some".as_slice())
    );
    assert!(
        !told.iter().any(|piece| piece.ended),
        "no end is said: {told:?}"
    );
    drop(send);
}

/// A tunnel whose answer is dropped while pieces wait unread to be taken is
/// cut as well: the machine's end is told a cut, never an end.
#[tokio::test]
async fn a_tunnel_given_up_with_pieces_unread_says_a_cut() {
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    let (send, sent) = tokio::sync::mpsc::channel(4);
    let back = machine
        .tunnel(
            TunnelTo::Port {
                port: 9002,
                address: None,
            },
            tokio_stream::wrappers::ReceiverStream::new(sent),
        )
        .await
        .unwrap();
    send.send(b"some".to_vec()).await.unwrap();
    use api::tunnel_request::Request as Tunnel;
    let pieces = |fake: &Fake| -> Vec<api::Chunk> {
        fake.asked::<api::TunnelRequest>("Inside.Tunnel")
            .into_iter()
            .filter_map(|message| match message.request {
                Some(Tunnel::Chunk(piece)) => Some(piece),
                _ => None,
            })
            .collect()
    };
    fake.seen(|fake| !pieces(fake).is_empty()).await;
    // The answer's 64 pieces are more than are taken in unread: the SDK's
    // task waits to hand over the next when the answer is dropped.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    drop(back);
    let started = std::time::Instant::now();
    while !pieces(&fake).iter().any(|piece| piece.cut) {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "a cut is said: {:?}",
            pieces(&fake)
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !pieces(&fake).iter().any(|piece| piece.ended),
        "no end is said"
    );
    drop(send);
}

/// What is typed to a join again after an exec whose input `typed` ended, when the join says the command read `read`
/// bytes: each piece a byte string, or "<end>".
async fn typed_again(kept: virtax::KeptInput, typed: &[u8], read: u64) -> Vec<String> {
    use api::join_request::Request;
    let (fake, client) = Fake::start().await;
    let machine = client.machine("mch_1");
    let _ = machine
        .exec(
            Exec::new(["wc", "-c"]).name("count").keep(),
            kept.keep(tokio_stream::iter([
                Typed::Chunk(typed.to_vec()),
                Typed::End,
            ])),
        )
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    fake.stream(
        "Inside.Join",
        &[api::Written {
            written: Some(api::written::Written::Joined(api::Joined { read })),
        }],
    );
    fake.hold_open("Inside.Join");
    let joined = machine
        .join_again("count", 0, &kept, tokio_stream::pending())
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    drop(joined);
    fake.asked::<api::JoinRequest>("Inside.Join")
        .into_iter()
        .skip(1)
        .filter_map(|message| match message.request {
            Some(Request::Typed(api::Typed {
                typed: Some(api::typed::Typed::Bytes(bytes)),
            })) => Some(String::from_utf8_lossy(&bytes).into_owned()),
            Some(Request::Typed(api::Typed {
                typed: Some(api::typed::Typed::End(true)),
            })) => Some("<end>".to_owned()),
            _ => None,
        })
        .collect()
}

/// An end still on its way when the call broke is lost, and the command would wait for it: a join again types it again
/// after what the command had not read. A keeper made for an exec without a terminal does so always, for an end the
/// command already has is let fall.
#[tokio::test]
async fn join_again_types_the_end_of_the_input_again_when_it_was_typed() {
    use virtax::KeptInput;
    let pipe = || KeptInput::for_exec(&Exec::new(["wc", "-c"]));
    assert_eq!(typed_again(pipe(), b"12345678", 8).await, ["<end>"]);
    assert_eq!(typed_again(pipe(), b"12345678", 5).await, ["678", "<end>"]);
}

/// On a terminal an end is a key a shell takes for exit: a keeper made for an exec with a terminal, or one made not
/// knowing (new), types it again only when the command had not read all that was typed, so that the end cannot have
/// reached it; never a second end when it read all.
#[tokio::test]
async fn on_a_terminal_join_again_types_the_end_again_only_when_something_was_not_read() {
    use virtax::KeptInput;
    let terminal = || KeptInput::for_exec(&Exec::new(["sh"]).terminal(Terminal::new(80, 24)));
    assert_eq!(typed_again(terminal(), b"ls\n", 1).await, ["s\n", "<end>"]);
    assert!(typed_again(terminal(), b"ls\n", 3).await.is_empty());
    assert_eq!(
        typed_again(KeptInput::new(), b"ls\n", 1).await,
        ["s\n", "<end>"]
    );
    assert!(typed_again(KeptInput::new(), b"ls\n", 3).await.is_empty());
    assert!(
        typed_again(KeptInput::default(), b"ls\n", 3)
            .await
            .is_empty()
    );
}
