use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use crate::Target;
use crate::error::{Fault, Step};
use crate::pdu::{
    self, ANA_DESCRIPTOR, ANA_HEADER, ANY_CONTROLLER, AnaLog, Cns, ControllerIdentity,
    IDENTIFY_DATA, NamespaceIdentity, Property, Protocol, Sqe,
};
use crate::wire::Wire;

const ADMIN_SQSIZE: u16 = 31;
const ENABLE: u64 = (6 << 16) | (4 << 20) | 1;
const SHUTDOWN: u64 = ENABLE | (1 << 14);
const READY: u64 = 1;
const FATAL: u64 = 1 << 1;
const AUTHENTICATION: u64 = 0x3 << 16;
/// The most one command reads of the asymmetric access log.
const ANA_LARGEST: usize = 64 << 10;
/// How many descriptors a read of the log's header asks for, past the header
/// itself. Some targets (LightOS among them) say how many descriptors the
/// answer holds rather than how many the log has: a header alone, fitting no
/// descriptor, would then say none, and the log would never be read.
const ANA_HEADER_READ: usize = ANA_HEADER + 128 * ANA_DESCRIPTOR;
/// The most of the asymmetric access log read in all: a target that counts
/// the descriptors of its answer is read again, asking for more, only while
/// every descriptor asked for is there and the log is no longer than this.
const ANA_LOG_LARGEST: usize = 1 << 20;

pub(crate) struct Controller {
    wire: Wire,
    pub cntlid: u16,
    pub cap: u64,
    pub identity: ControllerIdentity,
    pub queues: u16,
    pub zeroes_limit: u8,
}

impl Controller {
    pub fn connect(
        target: &Target,
        path: SocketAddr,
        kato: Duration,
        timeout: Duration,
        queues: u16,
    ) -> Result<Self, Fault> {
        let mut wire = Wire::open(path, timeout)?;
        let data = pdu::connect_data(
            &target.host_id,
            ANY_CONTROLLER,
            &target.subsystem,
            &target.host_nqn,
        );
        let kato_ms = u32::try_from(kato.as_millis()).unwrap_or(u32::MAX);
        let result = wire.command(
            Step::Connect,
            Sqe::connect(0, ADMIN_SQSIZE, kato_ms),
            &data,
            None,
        )?;
        if result & AUTHENTICATION != 0 {
            return Err(Fault::Authentication);
        }
        let cntlid = (result & 0xffff) as u16;
        let cap = wire.command(
            Step::Property,
            Sqe::property_get(Property::Capabilities),
            &[],
            None,
        )?;
        wire.command(
            Step::Property,
            Sqe::property_set(Property::Configuration, ENABLE),
            &[],
            None,
        )?;
        let ready_within = Duration::from_millis(500 * ((cap >> 24) & 0xff).max(1));
        let start = Instant::now();
        loop {
            let status = wire.command(
                Step::Property,
                Sqe::property_get(Property::Status),
                &[],
                None,
            )?;
            if status & FATAL != 0 {
                return Err(Fault::ControllerFatal);
            }
            if status & READY != 0 {
                break;
            }
            if start.elapsed() > ready_within {
                return Err(Fault::TimedOut(Step::Enable));
            }
            thread::sleep(Duration::from_millis(5));
        }
        let mut id = vec![0u8; IDENTIFY_DATA];
        wire.command(
            Step::Identify,
            Sqe::identify(Cns::Controller, 0),
            &[],
            Some(&mut id),
        )?;
        let identity = ControllerIdentity::parse(&id);
        let granted = wire.command(Step::SetQueues, Sqe::set_queues(queues), &[], None)?;
        // Each count is 0-based: 0xffff grants 65,536 queues.
        let submission = (granted & 0xffff) + 1;
        let completion = ((granted >> 16) & 0xffff) + 1;
        let queues = u16::try_from(u64::from(queues).min(submission).min(completion))
            .expect("no more than asked, which is a u16");
        if queues == 0 {
            return Err(Fault::NoQueues);
        }
        let mut nvm = vec![0u8; IDENTIFY_DATA];
        let zeroes_limit = match wire.command(
            Step::Identify,
            Sqe::identify(Cns::NvmController, 0),
            &[],
            Some(&mut nvm),
        ) {
            Ok(_) => pdu::write_zeroes_limit(&nvm),
            Err(Fault::Refused { .. }) => 0,
            Err(other) => return Err(other),
        };
        Ok(Self {
            wire,
            cntlid,
            cap,
            identity,
            queues,
            zeroes_limit,
        })
    }

    pub fn path(&self) -> SocketAddr {
        self.wire.path
    }

    pub fn ic(&self) -> pdu::IcResp {
        self.wire.ic
    }

    pub fn namespace(&mut self, nsid: u32) -> Result<NamespaceIdentity, Fault> {
        let mut b = vec![0u8; IDENTIFY_DATA];
        self.wire.command(
            Step::Identify,
            Sqe::identify(Cns::Namespace, nsid),
            &[],
            Some(&mut b),
        )?;
        let identity = NamespaceIdentity::parse(nsid, &b);
        identity.checked_bytes().ok_or(Protocol::NamespaceSize {
            blocks: identity.blocks,
            block_shift: identity.block_shift,
        })?;
        Ok(identity)
    }

    pub fn namespaces(&mut self) -> Result<Vec<NamespaceIdentity>, Fault> {
        self.active()?
            .into_iter()
            .map(|nsid| self.namespace(nsid))
            .collect()
    }

    /// Every active NSID the controller shows, list after list: each list
    /// holds the NSIDs above the one it is asked from, at most a list's
    /// worth, and a list that ends short is the last.
    fn active(&mut self) -> Result<Vec<u32>, Fault> {
        const LISTED: usize = IDENTIFY_DATA / 4;
        let mut active = Vec::new();
        let mut from = 0u32;
        loop {
            let mut list = vec![0u8; IDENTIFY_DATA];
            self.wire.command(
                Step::Identify,
                Sqe::identify(Cns::ActiveNamespaces, from),
                &[],
                Some(&mut list),
            )?;
            let listed = pdu::namespace_list(&list);
            let full = listed.len() == LISTED;
            let mut last = from;
            for nsid in listed {
                if nsid <= last {
                    return Err(Fault::Protocol(Protocol::NamespaceList {
                        after: last,
                        nsid,
                    }));
                }
                active.push(nsid);
                last = nsid;
            }
            // NSIDs FFFFFFFEh and FFFFFFFFh may not begin a list.
            if !full || last >= u32::MAX - 1 {
                return Ok(active);
            }
            from = last;
        }
    }

    /// The namespace whose NGUID is `nguid`, among every active one. One
    /// whose Identify the target refuses (or answers with no size a
    /// namespace can have) is passed over, as one removed meanwhile; if the
    /// one sought is not found among the rest, that refusal is the answer,
    /// as it may have been it.
    pub fn find(&mut self, nguid: &[u8; 16]) -> Result<Option<NamespaceIdentity>, Fault> {
        let mut passed = None;
        for nsid in self.active()? {
            match self.namespace(nsid) {
                Ok(found) if found.nguid == *nguid => return Ok(Some(found)),
                Ok(_) => {}
                Err(
                    fault @ (Fault::Refused { .. }
                    | Fault::Protocol(Protocol::NamespaceSize { .. })),
                ) => {
                    passed.get_or_insert(fault);
                }
                Err(fault) => return Err(fault),
            }
        }
        match passed {
            Some(fault) => Err(fault),
            None => Ok(None),
        }
    }

    /// The asymmetric access log's change count and how many groups it
    /// describes, from its header alone.
    ///
    /// The header is read with room for [`ANA_HEADER_READ`]'s descriptors
    /// (never more than one command takes): from a target that counts the
    /// descriptors of its answer, the count is then at most that many.
    pub fn ana_change(&mut self) -> Result<(u64, usize), Fault> {
        let mut b = vec![0u8; ANA_HEADER_READ.min(self.ana_largest())];
        self.read_ana(&mut b, 0)?;
        Ok((AnaLog::change_of(&b), AnaLog::described(&b)))
    }

    /// The most one command reads of the asymmetric access log: what the
    /// controller takes, at most [`ANA_LARGEST`], never less than the
    /// header, in whole dwords.
    fn ana_largest(&self) -> usize {
        self.largest_transfer()
            .map_or(ANA_LARGEST, |t| (t as usize).min(ANA_LARGEST))
            .max(ANA_HEADER)
            / 4
            * 4
    }

    fn read_ana(&mut self, into: &mut [u8], offset: u64) -> Result<(), Fault> {
        self.wire
            .command(
                Step::AnaLog,
                Sqe::ana_log(into.len(), true, offset),
                &[],
                Some(into),
            )
            .map(|_| ())
    }

    /// The asymmetric access log's groups and their states, without their
    /// namespaces: as many commands as the log needs, none larger than the
    /// controller takes, read again whole when its header changed meanwhile
    /// (at most three times; the last read is taken).
    ///
    /// Each read asks for one descriptor more than the log is known to have.
    /// A target may count the descriptors of its answer, and of only the
    /// first command's answer when the log takes several, rather than those
    /// of the log. A count below what the first answer holds, or above it
    /// (only a count of the whole log can be), says where the log ends, and
    /// is taken. A count equal to it may be capped by the answer: the
    /// descriptors there are counted instead, up to the first that names no
    /// group (a read past the log's end gives zeroes, and no group is
    /// numbered 0), and when every descriptor asked for is there the log may
    /// hold more: it is read again asking for twice as many, up to
    /// [`ANA_LOG_LARGEST`].
    ///
    /// No command starts at or past the log's end, which a controller
    /// refuses: none past the end a count says, and, the end unknown, none
    /// after a command whose answer showed a descriptor naming no group.
    /// Commands end at multiples of 32 bytes and descriptors begin 16 bytes
    /// past one, so the descriptor a command's end cuts shows its group in
    /// that answer: one that names a group ends past the next command's
    /// start.
    pub fn ana_groups(&mut self, described: usize) -> Result<AnaLog, Fault> {
        let largest = self.ana_largest();
        let most = (ANA_LOG_LARGEST - ANA_HEADER) / ANA_DESCRIPTOR;
        let mut described = described.min(most - 1);
        let mut changes = 0;
        let (read, held) = loop {
            let slots = described + 1;
            let total = ANA_HEADER + slots * ANA_DESCRIPTOR;
            let first_holds = (total.min(largest) - ANA_HEADER) / ANA_DESCRIPTOR;
            let mut read = vec![0u8; total];
            let mut end = total;
            let mut at = 0;
            while at < end {
                let len = (end - at).min(largest);
                self.read_ana(&mut read[at..at + len], at as u64)?;
                at += len;
                let now = AnaLog::described(&read);
                if now != first_holds {
                    end = end.min(ANA_HEADER + now * ANA_DESCRIPTOR);
                } else if AnaLog::unnamed_within(&read, at) {
                    break;
                }
            }
            let now = AnaLog::described(&read);
            let first = AnaLog::change_of(&read);
            let held = match now == first_holds {
                true => AnaLog::named(&read),
                false => now.min(slots),
            };
            if held == slots && slots < most {
                described = (described * 2).max(now).max(1).min(most - 1);
                continue;
            }
            let whole = now <= slots && (total <= largest || self.ana_change()?.0 == first);
            changes += 1;
            if whole || changes == 3 {
                break (read, held);
            }
            described = now.max(described).min(most - 1);
        };
        Ok(AnaLog::parse_groups(&read, held))
    }

    pub fn keep_alive(&mut self) -> Result<(), Fault> {
        self.wire
            .command(Step::KeepAlive, Sqe::keep_alive(), &[], None)
            .map(|_| ())
    }

    pub fn shut_down(&mut self) {
        let _ = self.wire.command(
            Step::Property,
            Sqe::property_set(Property::Configuration, SHUTDOWN),
            &[],
            None,
        );
    }

    pub fn depth(&self) -> u16 {
        u16::try_from((self.cap & 0xffff) + 1).unwrap_or(u16::MAX)
    }

    pub fn page(&self) -> u64 {
        4096 << ((self.cap >> 48) & 0xf)
    }

    pub fn largest_transfer(&self) -> Option<u64> {
        match self.identity.mdts {
            0 => None,
            m => shifted(self.page(), m),
        }
    }

    pub fn largest_zeroes(&self) -> Option<u64> {
        match self.zeroes_limit {
            0 => None,
            m => shifted(self.page(), m),
        }
    }

    pub fn io_queue(
        &self,
        target: &Target,
        qid: u16,
        depth: u16,
        timeout: Duration,
    ) -> Result<Wire, Fault> {
        let mut wire = Wire::open(self.wire.path, timeout)?;
        let data = pdu::connect_data(
            &target.host_id,
            self.cntlid,
            &target.subsystem,
            &target.host_nqn,
        );
        wire.command(
            Step::QueueConnect,
            Sqe::connect(qid, depth - 1, 0),
            &data,
            None,
        )?;
        Ok(wire)
    }
}

/// `page` times 2^`exponent`, a limit a controller says; none (no limit this
/// side can say) where it is more than 64 bits hold.
fn shifted(page: u64, exponent: u8) -> Option<u64> {
    page.checked_mul(1u64.checked_shl(u32::from(exponent))?)
}
