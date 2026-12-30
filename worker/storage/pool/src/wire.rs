use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use crate::error::{Fault, Step};
use crate::pdu::{
    self, COMMON_HEADER, Cqe, DataHeader, Header, IC_LEN, IcResp, MAX_HEADER, PduKind, Protocol,
    Sgl, Sqe,
};

pub(crate) struct Wire {
    pub stream: TcpStream,
    pub ic: IcResp,
    pub path: SocketAddr,
    next: u16,
    /// Set once a send failed: part of a PDU may be on the stream, which
    /// the target would read on into whatever came next, so nothing more is
    /// sent on it, and it is only let go.
    cut: bool,
}

pub(crate) fn fault(step: Step) -> impl Fn(io::Error) -> Fault {
    move |e| match e.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => Fault::TimedOut(step),
        _ => Fault::from(e),
    }
}

impl Wire {
    pub fn open(path: SocketAddr, timeout: Duration) -> Result<Self, Fault> {
        let initialize = fault(Step::Initialize);
        let mut stream = TcpStream::connect_timeout(&path, timeout).map_err(&initialize)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        stream.write_all(&pdu::ic_req()).map_err(&initialize)?;
        let mut answer = [0u8; IC_LEN];
        stream.read_exact(&mut answer).map_err(&initialize)?;
        let ic = IcResp::parse(&answer)?;
        Ok(Self {
            stream,
            ic,
            path,
            next: 0,
            cut: false,
        })
    }

    pub fn command(
        &mut self,
        step: Step,
        sqe: Sqe,
        inline: &[u8],
        mut into: Option<&mut [u8]>,
    ) -> Result<u64, Fault> {
        let on = fault(step);
        if self.cut {
            return Err(Fault::SendCut);
        }
        let cid = self.next;
        self.next = self.next.wrapping_add(1);
        let incoming = into.as_ref().map_or(0, |b| b.len());
        let sqe = match inline.len() {
            0 => sqe.with_sgl(Sgl::Transport, incoming as u32),
            n => sqe.with_sgl(Sgl::InCapsule, n as u32),
        }
        .with_cid(cid);
        if let Err(e) = self.stream.write_all(&pdu::capsule(&sqe, inline, &self.ic)) {
            self.cut = true;
            return Err(on(e));
        }
        let mut received = 0usize;
        loop {
            let mut head = [0u8; MAX_HEADER];
            self.stream
                .read_exact(&mut head[..COMMON_HEADER])
                .map_err(&on)?;
            let mut common = [0u8; COMMON_HEADER];
            common.copy_from_slice(&head[..COMMON_HEADER]);
            let header = Header::parse(&common)?;
            let hlen = usize::from(header.hlen);
            self.stream
                .read_exact(&mut head[COMMON_HEADER..hlen])
                .map_err(&on)?;
            match header.kind {
                PduKind::CapsuleResp => {
                    let cqe = Cqe::parse(&head[COMMON_HEADER..]);
                    check(cid, cqe.cid)?;
                    let answer = cqe
                        .outcome()
                        .map_err(|status| Fault::Refused { step, status })?;
                    whole(cid, received, incoming)?;
                    return Ok(answer);
                }
                PduKind::C2hData => {
                    let data = DataHeader::parse(&head);
                    check(cid, data.cid)?;
                    skip(&mut self.stream, header.padding()).map_err(&on)?;
                    let buf = into
                        .as_deref_mut()
                        .ok_or(Protocol::DataForNoRead(data.cid))?;
                    let (at, len) = (data.offset as usize, data.len as usize);
                    (at == received).ok_or(Protocol::OutOfOrder {
                        cid: data.cid,
                        offset: data.offset,
                        received,
                    })?;
                    let end = at
                        .checked_add(len)
                        .filter(|&end| end <= buf.len() && len == header.data_len())
                        .ok_or(Protocol::PastEnd {
                            cid: data.cid,
                            offset: data.offset,
                            len: data.len,
                            size: buf.len(),
                        })?;
                    self.stream.read_exact(&mut buf[at..end]).map_err(&on)?;
                    received = end;
                    if header.is_success() {
                        header.is_last().ok_or(Protocol::SuccessNotLast(data.cid))?;
                        whole(cid, received, incoming)?;
                        return Ok(0);
                    }
                }
                PduKind::C2hTermReq => return Err(Fault::Terminated(pdu::le16(&head, 8))),
                other => return Err(Protocol::Unexpected(other).into()),
            }
        }
    }

    /// The stream and what the target said, for an I/O queue: its reads
    /// wait as long as the target takes to answer, as the queue's reader
    /// waits on answers. A send keeps `send` as its bound: a target that
    /// stops taking what is sent ends the connection within the time the
    /// volume allows an answer, as one that stops answering does.
    pub fn into_parts(self, send: Duration) -> Result<(TcpStream, IcResp), Fault> {
        self.stream.set_read_timeout(None)?;
        self.stream
            .set_write_timeout(Some(send).filter(|send| !send.is_zero()))?;
        Ok((self.stream, self.ic))
    }
}

/// Whether command `cid`, which reads `size` bytes, received all of them.
fn whole(cid: u16, received: usize, size: usize) -> Result<(), Protocol> {
    (received == size).ok_or(Protocol::ShortRead {
        cid,
        received,
        size,
    })
}

fn check(want: u16, got: u16) -> Result<(), Protocol> {
    (want == got).ok_or(Protocol::WrongCommand { want, got })
}

pub(crate) fn skip(r: &mut impl Read, n: usize) -> io::Result<()> {
    let mut pad = [0u8; MAX_HEADER];
    let mut left = n;
    while left > 0 {
        let k = left.min(pad.len());
        r.read_exact(&mut pad[..k])?;
        left -= k;
    }
    Ok(())
}
