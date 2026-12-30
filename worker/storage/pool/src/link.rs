use std::io::{BufReader, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use std::thread;
use std::time::{Duration, Instant};

use crate::command::{Command, Session, Work, lock};
use crate::error::Fault;
use crate::pdu::{
    self, COMMON_HEADER, Cqe, DataHeader, H2cData, Header, IcResp, MAX_HEADER, PduKind, Protocol,
    Status,
};
use crate::volume::Shared;
use crate::wire::{Wire, skip};

const READ_BUFFER: usize = 256 << 10;

pub(crate) enum Outcome {
    Done,
    Refused(Status),
    Broken(Fault),
}

struct Held {
    command: Command,
    deadline: Instant,
    /// The bytes of a read received so far, each piece from where the one
    /// before ended: settled as done only once all of them are.
    received: usize,
}

struct Slots {
    free: Vec<u16>,
    held: Vec<Option<Held>>,
}

struct Transfer {
    cid: u16,
    ttag: u16,
    offset: u32,
    len: u32,
    data: Bytes,
    start: usize,
}

pub(crate) struct Link {
    pub session: Arc<Session>,
    pub lane: usize,
    writer: Mutex<TcpStream>,
    control: TcpStream,
    slots: Mutex<Slots>,
    broken: AtomicBool,
    reason: Mutex<Option<Fault>>,
    ic: IcResp,
    in_capsule: usize,
    nsid: u32,
    timeout: Duration,
    #[cfg(test)]
    after_a_failed_send: AfterAFailedSend,
}

impl Link {
    pub fn start(
        wire: Wire,
        session: Arc<Session>,
        lane: usize,
        depth: u16,
        in_capsule: usize,
        shared: &Arc<Shared>,
    ) -> Result<Arc<Self>, Fault> {
        let (stream, ic) = wire.into_parts(shared.timeout)?;
        let link = Arc::new(Self {
            session,
            lane,
            writer: Mutex::new(stream.try_clone()?),
            control: stream.try_clone()?,
            slots: Mutex::new(Slots {
                free: (0..depth).rev().collect(),
                held: (0..depth).map(|_| None).collect(),
            }),
            broken: AtomicBool::new(false),
            reason: Mutex::new(None),
            ic,
            in_capsule,
            nsid: shared.namespace.nsid,
            timeout: shared.timeout,
            #[cfg(test)]
            after_a_failed_send: Arc::clone(&shared.after_a_failed_send),
        });
        let (transfers, jobs) = mpsc::channel();
        {
            let link = link.clone();
            thread::Builder::new()
                .name(format!("virtax-pool-tx{lane}"))
                .spawn(move || link.send_data(&jobs))?;
        }
        {
            let link = link.clone();
            let shared = shared.clone();
            thread::Builder::new()
                .name(format!("virtax-pool-rx{lane}"))
                .spawn(move || link.receive(stream, &shared, &transfers))?;
        }
        Ok(link)
    }

    #[cfg(test)]
    fn after_a_failed_send(&self) {
        let pause = lock(&self.after_a_failed_send).take();
        if let Some(pause) = pause {
            pause();
        }
    }

    pub fn is_broken(&self) -> bool {
        self.broken.load(Ordering::SeqCst)
    }

    pub fn kill(&self, why: Fault) {
        lock(&self.reason).get_or_insert(why);
        let _ = self.control.shutdown(Shutdown::Both);
    }

    pub fn overdue(&self, now: Instant) -> bool {
        lock(&self.slots)
            .held
            .iter()
            .flatten()
            .any(|h| h.deadline <= now)
    }

    pub fn try_send(&self, command: Command) -> Result<(), Command> {
        if self.is_broken() {
            return Err(command);
        }
        let sqe = command.work.sqe(self.nsid, self.in_capsule);
        let mut capsule = pdu::capsule(&sqe, command.work.inline(self.in_capsule), &self.ic);
        {
            let mut slots = lock(&self.slots);
            if self.is_broken() {
                return Err(command);
            }
            let Some(cid) = slots.free.pop() else {
                return Err(command);
            };
            capsule[COMMON_HEADER + 2..COMMON_HEADER + 4].copy_from_slice(&cid.to_le_bytes());
            slots.held[usize::from(cid)] = Some(Held {
                command,
                deadline: Instant::now() + self.timeout,
                received: 0,
            });
        }
        // A send cut short leaves part of a PDU on the stream: the socket is
        // shut with the writer still held, so that no other PDU is ever sent
        // after it, to be read by the target as its rest.
        let mut writer = lock(&self.writer);
        if let Err(e) = writer.write_all(&capsule) {
            #[cfg(test)]
            self.after_a_failed_send();
            self.kill(Fault::from(e));
        }
        drop(writer);
        Ok(())
    }

    /// Takes command `cid` to settle it as done: a read only once every byte
    /// it reads was received.
    fn take(&self, cid: u16) -> Result<Command, Protocol> {
        let mut slots = lock(&self.slots);
        let held = slots
            .held
            .get(usize::from(cid))
            .and_then(Option::as_ref)
            .ok_or(Protocol::UnknownCommand(cid))?;
        if let Work::Read { into, .. } = &held.command.work
            && held.received != into.len()
        {
            return Err(Protocol::ShortRead {
                cid,
                received: held.received,
                size: into.len(),
            });
        }
        let held = slots.held[usize::from(cid)]
            .take()
            .ok_or(Protocol::UnknownCommand(cid))?;
        slots.free.push(cid);
        Ok(held.command)
    }

    /// Takes command `cid` to settle it as refused: whatever it received.
    fn take_refused(&self, cid: u16) -> Result<Command, Protocol> {
        let mut slots = lock(&self.slots);
        let held = slots
            .held
            .get_mut(usize::from(cid))
            .and_then(Option::take)
            .ok_or(Protocol::UnknownCommand(cid))?;
        slots.free.push(cid);
        Ok(held.command)
    }

    fn receive(self: Arc<Self>, stream: TcpStream, shared: &Arc<Shared>, h2c: &Sender<Transfer>) {
        let mut reader = BufReader::with_capacity(READ_BUFFER, stream);
        let fault = loop {
            if let Err(fault) = self.step(&mut reader, shared, h2c) {
                break fault;
            }
        };
        let fault = lock(&self.reason).take().unwrap_or(fault);
        let _ = self.control.shutdown(Shutdown::Both);
        let held: Vec<Command> = {
            let mut slots = lock(&self.slots);
            self.broken.store(true, Ordering::SeqCst);
            slots
                .held
                .iter_mut()
                .filter_map(Option::take)
                .map(|h| h.command)
                .collect()
        };
        match fault {
            Fault::Closing => {
                tracing::debug!(lane = self.lane, "pool connection closed");
            }
            Fault::NotServed(_) => {
                tracing::debug!(lane = self.lane, path = %self.session.path, outstanding = held.len(), "pool connection closed, its path no longer serves the volume");
            }
            ref other => tracing::warn!(
                lane = self.lane,
                path = %self.session.path,
                controller = self.session.cntlid,
                outstanding = held.len(),
                fault = %other,
                "pool connection lost"
            ),
        }
        for command in held {
            shared.settle(command, Outcome::Broken(fault.clone()), &self.session);
        }
        shared.wake(self.session.controller);
        shared.drain();
    }

    fn step(
        &self,
        r: &mut impl Read,
        shared: &Arc<Shared>,
        h2c: &Sender<Transfer>,
    ) -> Result<(), Fault> {
        let mut head = [0u8; MAX_HEADER];
        r.read_exact(&mut head[..COMMON_HEADER])?;
        let mut common = [0u8; COMMON_HEADER];
        common.copy_from_slice(&head[..COMMON_HEADER]);
        let header = Header::parse(&common)?;
        r.read_exact(&mut head[COMMON_HEADER..usize::from(header.hlen)])?;
        match header.kind {
            PduKind::CapsuleResp => {
                let cqe = Cqe::parse(&head[COMMON_HEADER..]);
                let (command, outcome) = match cqe.outcome() {
                    Ok(_) => (self.take(cqe.cid)?, Outcome::Done),
                    Err(status) => (self.take_refused(cqe.cid)?, Outcome::Refused(status)),
                };
                shared.settle(command, outcome, &self.session);
            }
            PduKind::C2hData => {
                let data = DataHeader::parse(&head);
                skip(r, header.padding())?;
                self.receive_data(r, &header, &data)?;
                if header.is_success() {
                    header.is_last().ok_or(Protocol::SuccessNotLast(data.cid))?;
                    let command = self.take(data.cid)?;
                    shared.settle(command, Outcome::Done, &self.session);
                }
            }
            PduKind::R2t => {
                let data = DataHeader::parse(&head);
                let transfer = self.transfer(&data)?;
                let _ = h2c.send(transfer);
            }
            PduKind::C2hTermReq => return Err(Fault::Terminated(pdu::le16(&head, 8))),
            other => return Err(Protocol::Unexpected(other).into()),
        }
        Ok(())
    }

    fn receive_data(
        &self,
        r: &mut impl Read,
        header: &Header,
        data: &DataHeader,
    ) -> Result<(), Fault> {
        let mut buf = {
            let mut slots = lock(&self.slots);
            let held = slots
                .held
                .get_mut(usize::from(data.cid))
                .and_then(Option::as_mut)
                .ok_or(Protocol::UnknownCommand(data.cid))?;
            let Work::Read { into, .. } = &mut held.command.work else {
                return Err(Protocol::DataForNoRead(data.cid).into());
            };
            if data.offset as usize != held.received {
                return Err(Protocol::OutOfOrder {
                    cid: data.cid,
                    offset: data.offset,
                    received: held.received,
                }
                .into());
            }
            let size = into.len();
            let fits = (data.offset as usize)
                .checked_add(data.len as usize)
                .is_some_and(|end| end <= size)
                && data.len as usize == header.data_len();
            fits.ok_or(Protocol::PastEnd {
                cid: data.cid,
                offset: data.offset,
                len: data.len,
                size,
            })?;
            std::mem::take(into)
        };
        let at = data.offset as usize;
        let got = r.read_exact(&mut buf[at..at + data.len as usize]);
        if let Some(Held {
            command:
                Command {
                    work: Work::Read { into, .. },
                    ..
                },
            received,
            ..
        }) = lock(&self.slots)
            .held
            .get_mut(usize::from(data.cid))
            .and_then(Option::as_mut)
        {
            *into = buf;
            if got.is_ok() {
                *received += data.len as usize;
            }
        }
        got.map_err(Fault::from)
    }

    fn transfer(&self, data: &DataHeader) -> Result<Transfer, Protocol> {
        let slots = lock(&self.slots);
        let held = slots
            .held
            .get(usize::from(data.cid))
            .and_then(Option::as_ref)
            .ok_or(Protocol::UnknownCommand(data.cid))?;
        let Work::Write {
            data: bytes,
            start,
            len,
            ..
        } = &held.command.work
        else {
            return Err(Protocol::R2tForNoWrite(data.cid));
        };
        if data.len == 0 {
            return Err(Protocol::EmptyR2t(data.cid));
        }
        let fits = (data.offset as usize)
            .checked_add(data.len as usize)
            .is_some_and(|end| end <= *len)
            && *len > self.in_capsule;
        fits.ok_or(Protocol::PastEnd {
            cid: data.cid,
            offset: data.offset,
            len: data.len,
            size: *len,
        })?;
        Ok(Transfer {
            cid: data.cid,
            ttag: data.ttag,
            offset: data.offset,
            len: data.len,
            data: bytes.clone(),
            start: *start,
        })
    }

    fn send_data(self: Arc<Self>, jobs: &Receiver<Transfer>) {
        while let Ok(job) = jobs.recv() {
            let mut writer = lock(&self.writer);
            let mut sent = 0u32;
            while sent < job.len {
                let n = (job.len - sent).min(self.ic.max_h2c_data);
                let head = H2cData {
                    cid: job.cid,
                    ttag: job.ttag,
                    offset: job.offset + sent,
                    len: n,
                    last: sent + n == job.len,
                }
                .header(&self.ic);
                let at = job.start + (job.offset + sent) as usize;
                let written = writer
                    .write_all(&head)
                    .and_then(|()| writer.write_all(&job.data[at..at + n as usize]));
                if let Err(e) = written {
                    // Shut with the writer held, as in try_send.
                    #[cfg(test)]
                    self.after_a_failed_send();
                    self.kill(Fault::from(e));
                    drop(writer);
                    return;
                }
                sent += n;
            }
        }
    }
}

/// Run once, by a test, between a send that failed and the shutting of its
/// socket: one for each volume.
#[cfg(test)]
pub(crate) type AfterAFailedSend = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;
