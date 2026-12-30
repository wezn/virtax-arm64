use virtax_init_proto::init::{BeginRequest, Line, Mount, NetSettings, Written};

#[derive(Clone, PartialEq, prost::Message)]
pub struct Handoff {
    #[prost(message, optional, tag = "1")]
    pub begun: Option<BeginRequest>,
    #[prost(bool, tag = "2")]
    pub dropped: bool,
    #[prost(message, optional, tag = "3")]
    pub command: Option<Command>,
    #[prost(message, repeated, tag = "4")]
    pub lines: Vec<Line>,
    #[prost(message, repeated, tag = "5")]
    pub mounted: Vec<Mount>,
    #[prost(bool, tag = "6")]
    pub stopping: bool,
    #[prost(uint32, tag = "7")]
    pub runs: u32,
    #[prost(message, repeated, tag = "8")]
    pub services: Vec<Service>,
    #[prost(int32, optional, tag = "9")]
    pub unanswered: Option<i32>,
    #[prost(message, repeated, tag = "10")]
    pub marks: Vec<Mark>,
    /// The number of the command's last end, counted since the machine was
    /// started; 0 when it has not ended, or from a library before ends were
    /// counted.
    #[prost(uint64, tag = "11")]
    pub ends: u64,
    /// How the last end went, as a wait status, when there was one.
    #[prost(int32, optional, tag = "12")]
    pub last_end: Option<i32>,
    /// Whether a worker asks how the command ends (initService.ended).
    #[prost(bool, tag = "13")]
    pub asked: bool,
    /// Whether `unanswered` is counted among the ends already: a library
    /// before ends were counted hands one over that is not.
    #[prost(bool, tag = "14")]
    pub unanswered_counted: bool,
    /// The highest end a worker has asked past, so heard.
    #[prost(uint64, tag = "15")]
    pub heard: u64,
    /// Whether the machine goes off after the last end.
    #[prost(bool, tag = "16")]
    pub last_end_goes_off: bool,
    /// What the library knew of the machine's nets: none from a library
    /// before it was handed.
    #[prost(message, optional, tag = "17")]
    pub nets: Option<Nets>,
    /// The kept commands that have a name, running or ended and not yet
    /// forgotten: none from a library before they were handed.
    #[prost(message, repeated, tag = "18")]
    pub execs: Vec<Exec>,
}

/// What init knows of the machine's nets (nets::Known).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Nets {
    /// Which of the machine's interfaces each net is, by its index.
    #[prost(message, repeated, tag = "1")]
    pub interfaces: Vec<NetIndex>,
    /// What each net was last set to.
    #[prost(message, repeated, tag = "2")]
    pub set: Vec<NetSettings>,
    /// The machine's first net.
    #[prost(string, optional, tag = "3")]
    pub first: Option<String>,
    /// The master of each net whose interface the machine made a port of
    /// its own.
    #[prost(message, repeated, tag = "4")]
    pub masters: Vec<NetIndex>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct NetIndex {
    #[prost(string, tag = "1")]
    pub net: String,
    #[prost(uint32, tag = "2")]
    pub index: u32,
}

/// A kept command (exec), as the library that handed off had it.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Exec {
    #[prost(string, tag = "1")]
    pub name: String,
    /// The command's pid, for the signals a join sends it.
    #[prost(int32, tag = "2")]
    pub pid: i32,
    /// The process between init and the command, which writes how it ended
    /// to `report`: init's child, adopted by the next library.
    #[prost(int32, tag = "3")]
    pub reporter: i32,
    /// The descriptors of a command that still runs: its input, output and
    /// errors, or its terminal, and how it ends. None for one that ended.
    #[prost(int32, optional, tag = "4")]
    pub input: Option<i32>,
    #[prost(int32, optional, tag = "5")]
    pub output: Option<i32>,
    #[prost(int32, optional, tag = "6")]
    pub errors: Option<i32>,
    #[prost(int32, optional, tag = "7")]
    pub terminal: Option<i32>,
    #[prost(int32, optional, tag = "8")]
    pub report: Option<i32>,
    /// The last of what it wrote, from byte `tail_from` of all it wrote.
    #[prost(message, repeated, tag = "9")]
    pub tail: Vec<Written>,
    #[prost(uint64, tag = "10")]
    pub tail_from: u64,
    /// How many bytes it wrote, and how many of what was typed it read.
    #[prost(uint64, tag = "11")]
    pub wrote: u64,
    #[prost(uint64, tag = "12")]
    pub read: u64,
    /// From which byte on nobody had what it wrote.
    #[prost(uint64, optional, tag = "13")]
    pub unheld_from: Option<u64>,
    /// How it ended, when it has and nobody was told.
    #[prost(message, optional, tag = "14")]
    pub ended: Option<Written>,
    /// What was left of its timeout, in seconds, when it had one.
    #[prost(double, optional, tag = "15")]
    pub timeout_left: Option<f64>,
}

/// What init knows of a disk it mounted (disks::Mark), by its path.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Mark {
    #[prost(string, tag = "1")]
    pub at: String,
    #[prost(uint64, tag = "2")]
    pub id: u64,
    #[prost(uint64, tag = "3")]
    pub disk: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Service {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub config: String,
    #[prost(int32, optional, tag = "3")]
    pub pid: Option<i32>,
    #[prost(int32, optional, tag = "4")]
    pub ended: Option<i32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Command {
    #[prost(int32, tag = "1")]
    pub pid: i32,
    #[prost(int32, tag = "2")]
    pub pidfd: i32,
    #[prost(int32, tag = "3")]
    pub output: i32,
    #[prost(int32, tag = "4")]
    pub errors: i32,
    #[prost(int32, optional, tag = "5")]
    pub ended: Option<i32>,
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use virtax_init_proto::init::{Run, Stream};

    use super::*;

    #[test]
    fn a_handoff_reads_back_as_it_was_written() {
        let handoff = Handoff {
            begun: Some(BeginRequest {
                run: Some(Run {
                    command: vec!["/bin/sh".into()],
                    args: vec!["-c".into(), "sleep 1".into()],
                    ..Run::default()
                }),
                machine: "m".into(),
                ..BeginRequest::default()
            }),
            dropped: true,
            command: Some(Command {
                pid: 42,
                pidfd: 7,
                output: 8,
                errors: 9,
                ended: Some(256),
            }),
            lines: vec![Line {
                at: None,
                stream: Stream::Errors.into(),
                line: "hello".into(),
            }],
            mounted: vec![Mount {
                block: "data".into(),
                at: "/data".into(),
            }],
            stopping: false,
            runs: 1,
            services: vec![Service {
                name: "agent".into(),
                config: "{}".into(),
                pid: Some(43),
                ended: None,
            }],
            unanswered: Some(127 << 8),
            marks: vec![Mark {
                at: "/data".into(),
                id: 40,
                disk: (254 << 8) | 16,
            }],
            ends: 3,
            last_end: Some(127 << 8),
            asked: true,
            unanswered_counted: true,
            heard: 2,
            last_end_goes_off: true,
            nets: Some(Nets {
                interfaces: vec![NetIndex {
                    net: "eth0".into(),
                    index: 2,
                }],
                set: vec![NetSettings {
                    net: "eth0".into(),
                    address: "10.64.0.3".into(),
                    gateway: "10.64.0.1".into(),
                    largest: 1500,
                    name_servers: vec!["10.64.0.1".into()],
                    routes: vec!["10.80.0.0/16".into()],
                    former: "10.64.0.2".into(),
                }],
                first: Some("eth0".into()),
                masters: Vec::new(),
            }),
            execs: vec![Exec {
                name: "build".into(),
                pid: 50,
                reporter: 49,
                input: Some(10),
                output: Some(11),
                errors: Some(12),
                terminal: None,
                report: Some(13),
                tail: vec![Written {
                    written: Some(virtax_init_proto::init::written::Written::Output(
                        b"made".to_vec(),
                    )),
                }],
                tail_from: 4,
                wrote: 8,
                read: 3,
                unheld_from: Some(6),
                ended: None,
                timeout_left: Some(1.5),
            }],
        };
        let bytes = handoff.encode_to_vec();
        assert_eq!(Handoff::decode(bytes.as_slice()).unwrap(), handoff);
    }

    /// The handoff of a library from before ends were counted (fields 1 to
    /// 10 alone).
    #[derive(Clone, PartialEq, prost::Message)]
    struct Before {
        #[prost(bool, tag = "2")]
        dropped: bool,
        #[prost(uint32, tag = "7")]
        runs: u32,
        #[prost(int32, optional, tag = "9")]
        unanswered: Option<i32>,
    }

    /// An older library's handoff is read with no end counted, its
    /// unanswered end not counted yet, and no worker asking; a newer one's
    /// is read by an older library with what it knows and the rest left.
    #[test]
    fn a_handoff_reads_across_the_libraries_before_and_after_ends_were_counted() {
        let before = Before {
            dropped: true,
            runs: 2,
            unanswered: Some(3 << 8),
        };
        let read = Handoff::decode(before.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            (read.dropped, read.runs, read.unanswered),
            (true, 2, Some(3 << 8))
        );
        assert_eq!(
            (
                read.ends,
                read.last_end,
                read.asked,
                read.unanswered_counted,
                read.heard
            ),
            (0, None, false, false, 0)
        );
        assert!(!read.last_end_goes_off);
        let after = Handoff {
            dropped: true,
            runs: 2,
            unanswered: Some(3 << 8),
            ends: 2,
            last_end: Some(3 << 8),
            asked: true,
            unanswered_counted: true,
            heard: 1,
            last_end_goes_off: true,
            ..Handoff::default()
        };
        assert_eq!(
            Before::decode(after.encode_to_vec().as_slice()).unwrap(),
            before
        );
    }

    #[test]
    fn no_handoff_is_a_fresh_start() {
        assert_eq!(Handoff::decode(&[][..]).unwrap(), Handoff::default());
    }
}
