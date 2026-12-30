use std::fmt;

pub(crate) const COMMON_HEADER: usize = 8;
pub(crate) const SQE_LEN: usize = 64;
pub(crate) const CAPSULE_HEADER: usize = COMMON_HEADER + SQE_LEN;
pub(crate) const DATA_HEADER: usize = 24;
pub(crate) const IC_LEN: usize = 128;
pub(crate) const MAX_HEADER: usize = 128;
pub(crate) const CONNECT_DATA: usize = 1024;
pub(crate) const IDENTIFY_DATA: usize = 4096;
pub(crate) const ANY_CONTROLLER: u16 = 0xffff;

const FLAG_HEADER_DIGEST: u8 = 0x01;
const FLAG_DATA_DIGEST: u8 = 0x02;
const FLAG_LAST: u8 = 0x04;
const FLAG_SUCCESS: u8 = 0x08;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PduKind {
    IcReq,
    IcResp,
    H2cTermReq,
    C2hTermReq,
    CapsuleCmd,
    CapsuleResp,
    H2cData,
    C2hData,
    R2t,
}

impl PduKind {
    /// The header length NVMe/TCP fixes for the kind, with no digests: what
    /// a PDU of it must say, as its header's fields lie in those bytes.
    const fn header_len(self) -> usize {
        match self {
            Self::IcReq | Self::IcResp => IC_LEN,
            Self::CapsuleCmd => CAPSULE_HEADER,
            Self::H2cTermReq
            | Self::C2hTermReq
            | Self::CapsuleResp
            | Self::H2cData
            | Self::C2hData
            | Self::R2t => DATA_HEADER,
        }
    }

    /// Whether a PDU of the kind may carry anything after its header: a
    /// capsule its data, a data PDU its data, a termination request the
    /// header that caused it. The others are their header alone.
    const fn carries_data(self) -> bool {
        matches!(
            self,
            Self::CapsuleCmd | Self::H2cData | Self::C2hData | Self::H2cTermReq | Self::C2hTermReq
        )
    }

    const fn code(self) -> u8 {
        match self {
            Self::IcReq => 0x00,
            Self::IcResp => 0x01,
            Self::H2cTermReq => 0x02,
            Self::C2hTermReq => 0x03,
            Self::CapsuleCmd => 0x04,
            Self::CapsuleResp => 0x05,
            Self::H2cData => 0x06,
            Self::C2hData => 0x07,
            Self::R2t => 0x09,
        }
    }

    const fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            0x00 => Self::IcReq,
            0x01 => Self::IcResp,
            0x02 => Self::H2cTermReq,
            0x03 => Self::C2hTermReq,
            0x04 => Self::CapsuleCmd,
            0x05 => Self::CapsuleResp,
            0x06 => Self::H2cData,
            0x07 => Self::C2hData,
            0x09 => Self::R2t,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Protocol {
    #[error("unknown PDU type {0:#04x}")]
    UnknownPdu(u8),
    #[error("a {kind:?} PDU with header length {hlen}, data offset {pdo} and length {plen}")]
    BadHeader {
        kind: PduKind,
        hlen: u8,
        pdo: u8,
        plen: u32,
    },
    #[error("a digest that was not negotiated")]
    Digest,
    #[error("a {0:?} PDU where none was expected")]
    Unexpected(PduKind),
    #[error("protocol version {0} where 0 was expected")]
    Version(u16),
    #[error("digests {0:#x} where none were asked for")]
    Digests(u8),
    #[error("a data alignment of {0} where the protocol allows at most 31")]
    Cpda(u8),
    #[error("a transfer request of no bytes for command {0}")]
    EmptyR2t(u16),
    #[error("at most {0} bytes of data per PDU, below the least the protocol allows")]
    SmallH2cData(u32),
    #[error("a PDU for command {0}, which is not outstanding")]
    UnknownCommand(u16),
    #[error("{len} bytes at {offset} for command {cid}, past its {size} bytes")]
    PastEnd {
        cid: u16,
        offset: u32,
        len: u32,
        size: usize,
    },
    #[error("data for command {0}, which reads nothing")]
    DataForNoRead(u16),
    #[error("a transfer request for command {0}, which writes nothing in this way")]
    R2tForNoWrite(u16),
    #[error("success without the last data of command {0}")]
    SuccessNotLast(u16),
    #[error("an answer to command {got} where command {want} was waited for")]
    WrongCommand { want: u16, got: u16 },
    #[error("data for command {cid} from {offset} where {received} bytes of it were received")]
    OutOfOrder {
        cid: u16,
        offset: u32,
        received: usize,
    },
    #[error("command {cid} answered as done with {received} of the {size} bytes it reads")]
    ShortRead {
        cid: u16,
        received: usize,
        size: usize,
    },
    #[error("a namespace of {blocks} blocks of 2^{block_shift} bytes, more than can be said")]
    NamespaceSize { blocks: u64, block_shift: u8 },
    #[error("an active namespace list gave NSID {nsid} after {after}: the list is not ascending")]
    NamespaceList { after: u32, nsid: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Header {
    pub kind: PduKind,
    pub flags: u8,
    pub hlen: u8,
    pub pdo: u8,
    pub plen: u32,
}

impl Header {
    pub fn parse(b: &[u8; COMMON_HEADER]) -> Result<Self, Protocol> {
        let kind = PduKind::from_code(b[0]).ok_or(Protocol::UnknownPdu(b[0]))?;
        let header = Self {
            kind,
            flags: b[1],
            hlen: b[2],
            pdo: b[3],
            plen: u32::from_le_bytes([b[4], b[5], b[6], b[7]]),
        };
        let hlen = usize::from(header.hlen);
        let fits = hlen == kind.header_len()
            && header.plen >= u32::from(header.hlen)
            && (header.pdo == 0 || header.pdo >= header.hlen)
            && u32::from(header.pdo) <= header.plen
            && (kind.carries_data() || (header.plen == u32::from(header.hlen) && header.pdo == 0));
        fits.ok_or(Protocol::BadHeader {
            kind,
            hlen: header.hlen,
            pdo: header.pdo,
            plen: header.plen,
        })?;
        if header.flags & (FLAG_HEADER_DIGEST | FLAG_DATA_DIGEST) != 0 {
            return Err(Protocol::Digest);
        }
        Ok(header)
    }

    pub fn encode(&self, out: &mut [u8]) {
        out[0] = self.kind.code();
        out[1] = self.flags;
        out[2] = self.hlen;
        out[3] = self.pdo;
        out[4..8].copy_from_slice(&self.plen.to_le_bytes());
    }

    pub const fn is_last(&self) -> bool {
        self.flags & FLAG_LAST != 0
    }

    pub const fn is_success(&self) -> bool {
        self.flags & FLAG_SUCCESS != 0
    }

    pub fn data_len(&self) -> usize {
        let start = match self.pdo {
            0 => u32::from(self.hlen),
            pdo => u32::from(pdo),
        };
        (self.plen - start) as usize
    }

    pub fn padding(&self) -> usize {
        usize::from(self.pdo).saturating_sub(usize::from(self.hlen))
    }
}

pub(crate) fn ic_req() -> [u8; IC_LEN] {
    let mut b = [0u8; IC_LEN];
    Header {
        kind: PduKind::IcReq,
        flags: 0,
        hlen: IC_LEN as u8,
        pdo: 0,
        plen: IC_LEN as u32,
    }
    .encode(&mut b);
    b
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IcResp {
    pub cpda: u8,
    pub max_h2c_data: u32,
}

impl IcResp {
    pub fn parse(b: &[u8; IC_LEN]) -> Result<Self, Protocol> {
        let mut head = [0u8; COMMON_HEADER];
        head.copy_from_slice(&b[..COMMON_HEADER]);
        let header = Header::parse(&head)?;
        if header.kind != PduKind::IcResp {
            return Err(Protocol::Unexpected(header.kind));
        }
        let pfv = le16(b, 8);
        if pfv != 0 {
            return Err(Protocol::Version(pfv));
        }
        if b[11] != 0 {
            return Err(Protocol::Digests(b[11]));
        }
        if b[10] > 31 {
            return Err(Protocol::Cpda(b[10]));
        }
        let max_h2c_data = le32(b, 12);
        if max_h2c_data < 4096 {
            return Err(Protocol::SmallH2cData(max_h2c_data));
        }
        Ok(Self {
            cpda: b[10],
            max_h2c_data,
        })
    }

    pub fn data_offset(&self, header: usize) -> u8 {
        let unit = (usize::from(self.cpda) + 1) * 4;
        u8::try_from(header.div_ceil(unit) * unit).unwrap_or(u8::MAX)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Opcode {
    Flush,
    Write,
    Read,
    WriteZeroes,
    Identify,
    GetLogPage,
    SetFeatures,
    KeepAlive,
    Fabrics,
}

impl Opcode {
    const fn code(self) -> u8 {
        match self {
            Self::Flush => 0x00,
            Self::Write => 0x01,
            Self::Read => 0x02,
            Self::GetLogPage => 0x02,
            Self::Identify => 0x06,
            Self::WriteZeroes => 0x08,
            Self::SetFeatures => 0x09,
            Self::KeepAlive => 0x18,
            Self::Fabrics => 0x7f,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Sgl {
    InCapsule,
    Transport,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Property {
    Capabilities,
    Configuration,
    Status,
}

impl Property {
    const fn offset(self) -> u32 {
        match self {
            Self::Capabilities => 0x00,
            Self::Configuration => 0x14,
            Self::Status => 0x1c,
        }
    }

    const fn wide(self) -> bool {
        matches!(self, Self::Capabilities)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cns {
    Namespace,
    Controller,
    ActiveNamespaces,
    NvmController,
}

impl Cns {
    const fn code(self) -> u32 {
        match self {
            Self::Namespace => 0x00,
            Self::Controller => 0x01,
            Self::ActiveNamespaces => 0x02,
            Self::NvmController => 0x06,
        }
    }
}

const FEATURE_QUEUES: u32 = 0x07;
const LOG_ANA: u32 = 0x0c;
const LOG_ANA_GROUPS_ONLY: u32 = 1 << 8;
const EVERY_NAMESPACE: u32 = 0xffff_ffff;
pub(crate) const ANA_HEADER: usize = 16;
pub(crate) const ANA_DESCRIPTOR: usize = 32;
const FABRICS_CONNECT: u8 = 0x01;
const FABRICS_PROPERTY_SET: u8 = 0x00;
const FABRICS_PROPERTY_GET: u8 = 0x04;
const PSDT_SGL: u8 = 1 << 6;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sqe(pub [u8; SQE_LEN]);

impl fmt::Debug for Sqe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sqe(opcode {:#04x}, cid {})", self.0[0], self.cid())
    }
}

impl Sqe {
    fn new(opcode: Opcode) -> Self {
        let mut b = [0u8; SQE_LEN];
        b[0] = opcode.code();
        b[1] = PSDT_SGL;
        Self(b)
    }

    fn fabrics(kind: u8) -> Self {
        let mut sqe = Self::new(Opcode::Fabrics);
        sqe.0[4] = kind;
        sqe
    }

    fn put16(mut self, at: usize, v: u16) -> Self {
        self.0[at..at + 2].copy_from_slice(&v.to_le_bytes());
        self
    }

    fn put32(mut self, at: usize, v: u32) -> Self {
        self.0[at..at + 4].copy_from_slice(&v.to_le_bytes());
        self
    }

    fn put64(mut self, at: usize, v: u64) -> Self {
        self.0[at..at + 8].copy_from_slice(&v.to_le_bytes());
        self
    }

    fn dword(self, n: usize, v: u32) -> Self {
        self.put32(n * 4, v)
    }

    fn nsid(self, nsid: u32) -> Self {
        self.put32(4, nsid)
    }

    fn lba(self, lba: u64) -> Self {
        self.put64(40, lba)
    }

    pub fn connect(qid: u16, sqsize: u16, kato_ms: u32) -> Self {
        Self::fabrics(FABRICS_CONNECT)
            .put16(42, qid)
            .put16(44, sqsize)
            .put32(48, kato_ms)
    }

    pub fn property_get(property: Property) -> Self {
        let mut sqe = Self::fabrics(FABRICS_PROPERTY_GET).put32(44, property.offset());
        sqe.0[40] = u8::from(property.wide());
        sqe
    }

    pub fn property_set(property: Property, value: u64) -> Self {
        let mut sqe = Self::fabrics(FABRICS_PROPERTY_SET)
            .put32(44, property.offset())
            .put64(48, value);
        sqe.0[40] = u8::from(property.wide());
        sqe
    }

    pub fn identify(cns: Cns, nsid: u32) -> Self {
        Self::new(Opcode::Identify).nsid(nsid).dword(10, cns.code())
    }

    pub fn set_queues(wanted: u16) -> Self {
        let n = u32::from(wanted.saturating_sub(1));
        Self::new(Opcode::SetFeatures)
            .dword(10, FEATURE_QUEUES)
            .dword(11, (n << 16) | n)
    }

    pub fn keep_alive() -> Self {
        Self::new(Opcode::KeepAlive)
    }

    /// The asymmetric namespace access log, `len` bytes of it, its groups
    /// alone (without their namespaces) when `groups_only`.
    pub fn ana_log(len: usize, groups_only: bool, offset: u64) -> Self {
        let dwords = u32::try_from(len / 4).unwrap_or(u32::MAX).max(1) - 1;
        let rgo = if groups_only { LOG_ANA_GROUPS_ONLY } else { 0 };
        Self::new(Opcode::GetLogPage)
            .nsid(EVERY_NAMESPACE)
            .dword(10, LOG_ANA | rgo | ((dwords & 0xffff) << 16))
            .dword(11, dwords >> 16)
            .dword(12, offset as u32)
            .dword(13, (offset >> 32) as u32)
    }

    pub fn read(nsid: u32, lba: u64, blocks: u32) -> Self {
        Self::new(Opcode::Read)
            .nsid(nsid)
            .lba(lba)
            .dword(12, blocks - 1)
    }

    pub fn write(nsid: u32, lba: u64, blocks: u32) -> Self {
        Self::new(Opcode::Write)
            .nsid(nsid)
            .lba(lba)
            .dword(12, blocks - 1)
    }

    pub fn write_zeroes(nsid: u32, lba: u64, blocks: u32) -> Self {
        Self::new(Opcode::WriteZeroes)
            .nsid(nsid)
            .lba(lba)
            .dword(12, blocks - 1)
    }

    pub fn flush(nsid: u32) -> Self {
        Self::new(Opcode::Flush).nsid(nsid)
    }

    pub fn with_cid(self, cid: u16) -> Self {
        self.put16(2, cid)
    }

    pub fn cid(&self) -> u16 {
        le16(&self.0, 2)
    }

    pub fn with_sgl(mut self, sgl: Sgl, len: u32) -> Self {
        let d = &mut self.0[24..40];
        d.fill(0);
        d[8..12].copy_from_slice(&len.to_le_bytes());
        d[15] = match sgl {
            Sgl::InCapsule => 0x01,
            Sgl::Transport => 0x5a,
        };
        self
    }
}

pub(crate) fn capsule(sqe: &Sqe, inline: &[u8], ic: &IcResp) -> Vec<u8> {
    let (pdo, start) = match inline.len() {
        0 => (0, CAPSULE_HEADER),
        _ => {
            let pdo = ic.data_offset(CAPSULE_HEADER);
            (pdo, usize::from(pdo))
        }
    };
    let mut b = vec![0u8; start + inline.len()];
    Header {
        kind: PduKind::CapsuleCmd,
        flags: 0,
        hlen: CAPSULE_HEADER as u8,
        pdo,
        plen: (start + inline.len()) as u32,
    }
    .encode(&mut b);
    b[COMMON_HEADER..CAPSULE_HEADER].copy_from_slice(&sqe.0);
    b[start..].copy_from_slice(inline);
    b
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct H2cData {
    pub cid: u16,
    pub ttag: u16,
    pub offset: u32,
    pub len: u32,
    pub last: bool,
}

impl H2cData {
    pub fn header(&self, ic: &IcResp) -> Vec<u8> {
        let pdo = ic.data_offset(DATA_HEADER);
        let mut b = vec![0u8; usize::from(pdo)];
        Header {
            kind: PduKind::H2cData,
            flags: if self.last { FLAG_LAST } else { 0 },
            hlen: DATA_HEADER as u8,
            pdo,
            plen: u32::from(pdo) + self.len,
        }
        .encode(&mut b);
        b[8..10].copy_from_slice(&self.cid.to_le_bytes());
        b[10..12].copy_from_slice(&self.ttag.to_le_bytes());
        b[12..16].copy_from_slice(&self.offset.to_le_bytes());
        b[16..20].copy_from_slice(&self.len.to_le_bytes());
        b
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DataHeader {
    pub cid: u16,
    pub ttag: u16,
    pub offset: u32,
    pub len: u32,
}

impl DataHeader {
    pub fn parse(b: &[u8]) -> Self {
        Self {
            cid: le16(b, 8),
            ttag: le16(b, 10),
            offset: le32(b, 12),
            len: le32(b, 16),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Cqe {
    pub result: u64,
    pub cid: u16,
    pub status: Status,
}

impl Cqe {
    pub fn parse(b: &[u8]) -> Self {
        Self {
            result: le64(b, 0),
            cid: le16(b, 12),
            status: Status(le16(b, 14) >> 1),
        }
    }

    pub fn outcome(&self) -> Result<u64, Status> {
        match self.status.is_success() {
            true => Ok(self.result),
            false => Err(self.status),
        }
    }
}

/// The status field of a completion: status code, type, and the do-not-retry bit.
#[derive(Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("status type {:#x} code {:#04x}{}", self.kind(), self.code(), if self.do_not_retry() { " (do not retry)" } else { "" })]
pub struct Status(pub(crate) u16);

impl Status {
    const PATH_RELATED: u8 = 0x3;

    pub const fn code(self) -> u8 {
        (self.0 & 0xff) as u8
    }

    pub const fn kind(self) -> u8 {
        ((self.0 >> 8) & 0x7) as u8
    }

    pub const fn do_not_retry(self) -> bool {
        self.0 & (1 << 14) != 0
    }

    pub const fn is_success(self) -> bool {
        self.0 & 0x7ff == 0
    }

    pub const fn is_path_related(self) -> bool {
        self.kind() == Self::PATH_RELATED
    }

    /// The state a refusal for the asymmetric access of its path says that
    /// path is in, for the three path related codes that say so.
    /// Whether the command was refused because its namespace is not there:
    /// Invalid Namespace or Format, a generic status.
    pub const fn is_invalid_namespace(self) -> bool {
        self.kind() == 0 && self.code() == 0x0b
    }

    pub const fn ana(self) -> Option<AnaState> {
        if !self.is_path_related() {
            return None;
        }
        match self.code() {
            0x01 => Some(AnaState::PersistentLoss),
            0x02 => Some(AnaState::Inaccessible),
            0x03 => Some(AnaState::Change),
            _ => None,
        }
    }
}

impl fmt::Debug for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

pub(crate) fn connect_data(
    host_id: &[u8; 16],
    cntlid: u16,
    subsystem: &str,
    host: &str,
) -> Vec<u8> {
    let mut d = vec![0u8; CONNECT_DATA];
    d[0..16].copy_from_slice(host_id);
    d[16..18].copy_from_slice(&cntlid.to_le_bytes());
    let s = subsystem.as_bytes();
    d[256..256 + s.len()].copy_from_slice(s);
    let h = host.as_bytes();
    d[512..512 + h.len()].copy_from_slice(h);
    d
}

pub(crate) const NQN_MAX: usize = 223;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControllerIdentity {
    pub vendor: u16,
    pub serial: String,
    pub model: String,
    pub firmware: String,
    pub mdts: u8,
    pub cntlid: u16,
    pub version: u32,
    pub oncs: u16,
    pub volatile_cache: bool,
    pub sgls: u32,
    pub subsystem: String,
    pub ioccsz: u32,
    pub maxcmd: u16,
    pub reports_ana: bool,
    pub anatt: u8,
    pub ana_groups: u32,
}

impl ControllerIdentity {
    const ONCS_WRITE_ZEROES: u16 = 1 << 3;
    const CMIC_ANA: u8 = 1 << 3;

    pub fn parse(b: &[u8]) -> Self {
        Self {
            vendor: le16(b, 0),
            serial: text(&b[4..24]),
            model: text(&b[24..64]),
            firmware: text(&b[64..72]),
            mdts: b[77],
            cntlid: le16(b, 78),
            version: le32(b, 80),
            maxcmd: le16(b, 514),
            oncs: le16(b, 520),
            volatile_cache: b[525] & 1 != 0,
            sgls: le32(b, 536),
            subsystem: text(&b[768..1024]),
            ioccsz: le32(b, 1792),
            reports_ana: b[76] & Self::CMIC_ANA != 0,
            anatt: b[342],
            ana_groups: le32(b, 348),
        }
    }

    pub const fn writes_zeroes(&self) -> bool {
        self.oncs & Self::ONCS_WRITE_ZEROES != 0
    }

    pub fn in_capsule(&self) -> usize {
        (self.ioccsz as usize * 16).saturating_sub(SQE_LEN)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespaceIdentity {
    pub nsid: u32,
    pub nguid: [u8; 16],
    pub blocks: u64,
    pub block_shift: u8,
    pub ana_group: u32,
}

impl NamespaceIdentity {
    pub fn parse(nsid: u32, b: &[u8]) -> Self {
        let format = usize::from(b[26] & 0xf);
        let at = 128 + format * 4;
        let mut nguid = [0u8; 16];
        nguid.copy_from_slice(&b[104..120]);
        Self {
            nsid,
            nguid,
            blocks: le64(b, 0),
            block_shift: b[at + 2],
            ana_group: le32(b, 92),
        }
    }

    pub fn bytes(&self) -> u64 {
        self.checked_bytes().unwrap_or(0)
    }

    /// The namespace's size in bytes, none where its blocks and their size
    /// say more than 64 bits hold.
    pub fn checked_bytes(&self) -> Option<u64> {
        let size = 1u64.checked_shl(u32::from(self.block_shift))?;
        self.blocks.checked_mul(size)
    }
}

/// A state of asymmetric namespace access, as the log and the path related
/// refusals give it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AnaState {
    Optimized,
    NonOptimized,
    Inaccessible,
    PersistentLoss,
    Change,
}

impl AnaState {
    pub const fn from_code(code: u8) -> Self {
        match code & 0xf {
            0x1 => Self::Optimized,
            0x2 => Self::NonOptimized,
            0x4 => Self::PersistentLoss,
            0xf => Self::Change,
            _ => Self::Inaccessible,
        }
    }

    pub const fn code(self) -> u8 {
        match self {
            Self::Optimized => 0x1,
            Self::NonOptimized => 0x2,
            Self::Inaccessible => 0x3,
            Self::PersistentLoss => 0x4,
            Self::Change => 0xf,
        }
    }
}

/// The asymmetric namespace access log, read with its groups alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AnaLog {
    pub change: u64,
    pub groups: Vec<AnaGroup>,
}

/// One group of the asymmetric access log: its id, its own change count (0
/// when the target keeps none) and its state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AnaGroup {
    pub id: u32,
    pub change: u64,
    pub state: AnaState,
}

impl AnaLog {
    pub fn change_of(b: &[u8]) -> u64 {
        le64(b, 0)
    }

    pub fn described(b: &[u8]) -> usize {
        usize::from(le16(b, 8))
    }

    /// How many descriptors follow the header in `b`, up to the first that
    /// names no group: a log asked for with its groups alone, read past its
    /// end, gives zeroes there, and no group is numbered 0.
    pub fn named(b: &[u8]) -> usize {
        (0..)
            .map(|i| ANA_HEADER + i * ANA_DESCRIPTOR)
            .take_while(|at| at + ANA_DESCRIPTOR <= b.len() && le32(b, *at) != 0)
            .count()
    }

    /// Whether a descriptor whose group id lies within `b`'s first `upto`
    /// bytes names no group: the log, asked for with its groups alone, ended
    /// before it.
    pub fn unnamed_within(b: &[u8], upto: usize) -> bool {
        (0..)
            .map(|i| ANA_HEADER + i * ANA_DESCRIPTOR)
            .take_while(|at| at + 4 <= upto.min(b.len()))
            .any(|at| le32(b, at) == 0)
    }

    /// Reads a log asked for with its groups alone: its first `held`
    /// groups, as many as `b` holds.
    pub fn parse_groups(b: &[u8], held: usize) -> Self {
        let groups = (0..held)
            .map(|i| ANA_HEADER + i * ANA_DESCRIPTOR)
            .take_while(|at| at + ANA_DESCRIPTOR <= b.len())
            .map(|at| AnaGroup {
                id: le32(b, at),
                change: le64(b, at + 8),
                state: AnaState::from_code(b[at + 16]),
            })
            .collect();
        Self {
            change: Self::change_of(b),
            groups,
        }
    }

    pub fn group(&self, id: u32) -> Option<AnaGroup> {
        self.groups.iter().find(|g| g.id == id).copied()
    }
}

pub(crate) fn namespace_list(b: &[u8]) -> Vec<u32> {
    b.as_chunks::<4>()
        .0
        .iter()
        .map(|c| u32::from_le_bytes(*c))
        .take_while(|&n| n != 0)
        .collect()
}

pub(crate) fn write_zeroes_limit(nvm: &[u8]) -> u8 {
    nvm[1]
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b)
        .trim_end_matches(['\0', ' '])
        .to_owned()
}

pub(crate) fn le16(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}

pub(crate) fn le32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

pub(crate) fn le64(b: &[u8], at: usize) -> u64 {
    u64::from(le32(b, at)) | (u64::from(le32(b, at + 4)) << 32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ic(cpda: u8) -> IcResp {
        IcResp {
            cpda,
            max_h2c_data: 131_072,
        }
    }

    fn header(kind: PduKind, hlen: u8, pdo: u8, plen: u32) -> Result<Header, Protocol> {
        let mut b = [0u8; COMMON_HEADER];
        Header {
            kind,
            flags: 0,
            hlen,
            pdo,
            plen,
        }
        .encode(&mut b);
        Header::parse(&b)
    }

    /// A PDU of a kind that carries nothing after its header is that header
    /// alone: a longer one, or one that says where data would begin, is
    /// refused, so that nothing after the header is read as the next PDU.
    #[test]
    fn a_pdu_that_carries_no_data_is_its_header_alone() {
        for kind in [PduKind::CapsuleResp, PduKind::R2t] {
            assert!(header(kind, 24, 0, 24).is_ok(), "{kind:?} alone");
            assert!(
                header(kind, 24, 0, 28).is_err(),
                "{kind:?} with more after it"
            );
            assert!(
                header(kind, 24, 24, 24).is_err(),
                "{kind:?} saying where data begins"
            );
            assert!(
                header(kind, 24, 24, 28).is_err(),
                "{kind:?} with data after it"
            );
        }
        assert!(header(PduKind::IcResp, 128, 0, 128).is_ok());
        assert!(header(PduKind::IcResp, 128, 0, 132).is_err());
        assert!(header(PduKind::IcResp, 128, 128, 128).is_err());
        assert!(
            header(PduKind::C2hData, 24, 0, 24 + 512).is_ok(),
            "data after a data header"
        );
        assert!(
            header(PduKind::C2hData, 24, 32, 32 + 512).is_ok(),
            "data from its offset"
        );
        assert!(
            header(PduKind::C2hTermReq, 24, 0, 24 + 128).is_ok(),
            "a termination request with the header that caused it"
        );
    }

    /// The data alignment a target asks for at ICResp is at most 31, as
    /// NVMe/TCP allows: more is refused, before any PDU is laid out by it.
    #[test]
    fn a_data_alignment_past_31_is_refused() {
        let of = |cpda: u8| {
            let mut b = [0u8; IC_LEN];
            Header {
                kind: PduKind::IcResp,
                flags: 0,
                hlen: IC_LEN as u8,
                pdo: 0,
                plen: IC_LEN as u32,
            }
            .encode(&mut b);
            b[10] = cpda;
            b[12..16].copy_from_slice(&131_072u32.to_le_bytes());
            IcResp::parse(&b)
        };
        assert_eq!(of(0).map(|ic| ic.cpda), Ok(0));
        assert_eq!(of(31).map(|ic| ic.cpda), Ok(31));
        assert_eq!(of(32), Err(Protocol::Cpda(32)));
        assert_eq!(of(255), Err(Protocol::Cpda(255)));
    }

    /// Each kind's header is as long as NVMe/TCP fixes: a shorter one, whose
    /// fields would be read from bytes never sent, is refused.
    #[test]
    fn a_header_is_as_long_as_its_kind_s() {
        let of = |kind: PduKind, hlen: u8| {
            let mut b = [0u8; COMMON_HEADER];
            Header {
                kind,
                flags: 0,
                hlen,
                pdo: 0,
                plen: u32::from(hlen),
            }
            .encode(&mut b);
            Header::parse(&b)
        };
        for kind in [
            PduKind::CapsuleResp,
            PduKind::C2hData,
            PduKind::R2t,
            PduKind::C2hTermReq,
        ] {
            assert!(of(kind, 8).is_err(), "{kind:?} of 8 bytes");
            assert!(of(kind, 16).is_err(), "{kind:?} of 16 bytes");
            assert!(of(kind, 24).is_ok(), "{kind:?} of 24 bytes");
        }
        assert!(of(PduKind::IcResp, 24).is_err(), "an IcResp of 24 bytes");
        assert!(of(PduKind::IcResp, 128).is_ok(), "an IcResp of 128 bytes");
    }

    /// A namespace whose blocks and their size say more than 64 bits hold has
    /// no size this side can keep to: it is said as none, never as a wrapped
    /// number.
    #[test]
    fn a_namespace_too_large_to_say_has_no_size() {
        let of = |blocks: u64, block_shift: u8| NamespaceIdentity {
            nsid: 1,
            nguid: [0; 16],
            blocks,
            block_shift,
            ana_group: 0,
        };
        assert_eq!(of(1 << 20, 9).checked_bytes(), Some(1 << 29));
        assert_eq!(of(1 << 40, 30).checked_bytes(), None);
        assert_eq!(of(1, 64).checked_bytes(), None);
        assert_eq!(of(1, 64).bytes(), 0);
    }

    #[test]
    fn a_header_survives_encoding() {
        let header = Header {
            kind: PduKind::C2hData,
            flags: FLAG_LAST | FLAG_SUCCESS,
            hlen: 24,
            pdo: 24,
            plen: 24 + 4096,
        };
        let mut b = [0u8; COMMON_HEADER];
        header.encode(&mut b);
        assert_eq!(b, [0x07, 0x0c, 24, 24, 0x18, 0x10, 0, 0]);
        let parsed = Header::parse(&b).expect("parses");
        assert_eq!(parsed, header);
        assert!(parsed.is_last() && parsed.is_success());
        assert_eq!(parsed.data_len(), 4096);
        assert_eq!(parsed.padding(), 0);
    }

    #[test]
    fn a_header_that_cannot_be_is_refused() {
        assert_eq!(
            Header::parse(&[0x08, 0, 8, 0, 8, 0, 0, 0]),
            Err(Protocol::UnknownPdu(0x08))
        );
        assert!(matches!(
            Header::parse(&[0x05, 0, 200, 0, 200, 0, 0, 0]),
            Err(Protocol::BadHeader { .. })
        ));
        assert!(matches!(
            Header::parse(&[0x05, 0, 24, 0, 16, 0, 0, 0]),
            Err(Protocol::BadHeader { .. })
        ));
        assert_eq!(
            Header::parse(&[0x05, FLAG_HEADER_DIGEST, 24, 0, 24, 0, 0, 0]),
            Err(Protocol::Digest)
        );
    }

    #[test]
    fn the_connection_starts_with_an_ic_req_of_128_bytes() {
        let b = ic_req();
        assert_eq!(&b[..8], &[0x00, 0, 128, 0, 128, 0, 0, 0]);
        assert!(b[8..].iter().all(|&x| x == 0));
    }

    #[test]
    fn an_ic_resp_gives_alignment_and_the_largest_data_pdu() {
        let mut b = [0u8; IC_LEN];
        Header {
            kind: PduKind::IcResp,
            flags: 0,
            hlen: 128,
            pdo: 0,
            plen: 128,
        }
        .encode(&mut b);
        b[10] = 3;
        b[12..16].copy_from_slice(&65_536u32.to_le_bytes());
        let parsed = IcResp::parse(&b).expect("parses");
        assert_eq!(parsed.cpda, 3);
        assert_eq!(parsed.max_h2c_data, 65_536);
        assert_eq!(parsed.data_offset(CAPSULE_HEADER), 80);
        assert_eq!(parsed.data_offset(DATA_HEADER), 32);
        b[11] = 1;
        assert_eq!(IcResp::parse(&b), Err(Protocol::Digests(1)));
        b[11] = 0;
        b[12..16].copy_from_slice(&1024u32.to_le_bytes());
        assert_eq!(IcResp::parse(&b), Err(Protocol::SmallH2cData(1024)));
    }

    #[test]
    fn a_read_names_its_namespace_blocks_and_transport_data() {
        let sqe = Sqe::read(7, 0x1_0000_0002, 256)
            .with_cid(5)
            .with_sgl(Sgl::Transport, 1 << 20);
        let b = capsule(&sqe, &[], &ic(0));
        assert_eq!(b.len(), CAPSULE_HEADER);
        assert_eq!(&b[..8], &[0x04, 0, 72, 0, 72, 0, 0, 0]);
        let s = &b[8..];
        assert_eq!(s[0], 0x02);
        assert_eq!(s[1], 0x40);
        assert_eq!(le16(s, 2), 5);
        assert_eq!(le32(s, 4), 7);
        assert_eq!(le32(s, 32), 1 << 20);
        assert_eq!(s[39], 0x5a);
        assert_eq!(le32(s, 40), 2);
        assert_eq!(le32(s, 44), 1);
        assert_eq!(le32(s, 48), 255);
    }

    #[test]
    fn a_small_write_carries_its_data_in_the_capsule_at_the_aligned_offset() {
        let data = [0xabu8; 512];
        let sqe = Sqe::write(1, 8, 1)
            .with_cid(9)
            .with_sgl(Sgl::InCapsule, 512);
        let b = capsule(&sqe, &data, &ic(1));
        assert_eq!(b[3], 72);
        assert_eq!(le32(&b, 4), 72 + 512);
        assert_eq!(b[8 + 39], 0x01);
        assert_eq!(&b[72..], &data[..]);
        let b = capsule(&sqe, &data, &ic(7));
        assert_eq!(b[3], 96);
        assert_eq!(b.len(), 96 + 512);
    }

    #[test]
    fn write_zeroes_and_flush_carry_no_data() {
        let sqe = Sqe::write_zeroes(2, 100, 2048);
        assert_eq!(sqe.0[0], 0x08);
        assert_eq!(le32(&sqe.0, 48), 2047);
        let sqe = Sqe::flush(2);
        assert_eq!(sqe.0[0], 0x00);
        assert_eq!(le32(&sqe.0, 4), 2);
    }

    #[test]
    fn fabrics_commands_put_their_fields_where_the_specification_says() {
        let sqe = Sqe::connect(2, 31, 0);
        assert_eq!(sqe.0[0], 0x7f);
        assert_eq!(sqe.0[4], 0x01);
        assert_eq!(le16(&sqe.0, 42), 2);
        assert_eq!(le16(&sqe.0, 44), 31);
        let sqe = Sqe::property_get(Property::Capabilities);
        assert_eq!((sqe.0[4], sqe.0[40], le32(&sqe.0, 44)), (0x04, 1, 0));
        let sqe = Sqe::property_set(Property::Configuration, 0x46_0001);
        assert_eq!((sqe.0[4], sqe.0[40], le32(&sqe.0, 44)), (0x00, 0, 0x14));
        assert_eq!(le64(&sqe.0, 48), 0x46_0001);
        let sqe = Sqe::set_queues(2);
        assert_eq!(le32(&sqe.0, 44), 0x0001_0001);
    }

    #[test]
    fn connect_data_holds_the_host_and_the_subsystem() {
        let id = [7u8; 16];
        let d = connect_data(&id, 0x1234, "nqn.sub", "nqn.host");
        assert_eq!(d.len(), CONNECT_DATA);
        assert_eq!(&d[..16], &id);
        assert_eq!(le16(&d, 16), 0x1234);
        assert_eq!(&d[256..263], b"nqn.sub");
        assert_eq!(d[263], 0);
        assert_eq!(&d[512..520], b"nqn.host");
    }

    #[test]
    fn an_h2c_data_header_is_padded_to_the_controller_alignment() {
        let header = H2cData {
            cid: 3,
            ttag: 4,
            offset: 8192,
            len: 4096,
            last: true,
        }
        .header(&ic(7));
        assert_eq!(header.len(), 32);
        assert_eq!(&header[..4], &[0x06, FLAG_LAST, 24, 32]);
        assert_eq!(le32(&header, 4), 32 + 4096);
        let parsed = DataHeader::parse(&header);
        assert_eq!(
            parsed,
            DataHeader {
                cid: 3,
                ttag: 4,
                offset: 8192,
                len: 4096
            }
        );
    }

    #[test]
    fn a_completion_says_its_command_and_status() {
        let mut b = [0u8; 16];
        b[0..8].copy_from_slice(&0x55u64.to_le_bytes());
        b[12..14].copy_from_slice(&17u16.to_le_bytes());
        let cqe = Cqe::parse(&b);
        assert_eq!((cqe.cid, cqe.outcome()), (17, Ok(0x55)));
        let field: u16 = (1 << 14) | 0x80;
        b[14..16].copy_from_slice(&((field << 1) | 1).to_le_bytes());
        let status = Cqe::parse(&b).outcome().expect_err("fails");
        assert_eq!((status.kind(), status.code()), (0, 0x80));
        assert!(status.do_not_retry());
        assert!(!status.is_path_related());
        assert_eq!(
            status.to_string(),
            "status type 0x0 code 0x80 (do not retry)"
        );
        let path = Status((0x3 << 8) | 0x02);
        assert!(path.is_path_related() && !path.do_not_retry());
    }

    #[test]
    fn identify_data_is_read_at_its_offsets() {
        let mut b = vec![0u8; IDENTIFY_DATA];
        b[77] = 5;
        b[78..80].copy_from_slice(&9u16.to_le_bytes());
        b[520..522].copy_from_slice(&(1u16 << 3).to_le_bytes());
        b[1792..1796].copy_from_slice(&260u32.to_le_bytes());
        b[24..30].copy_from_slice(b"VASTv ");
        let c = ControllerIdentity::parse(&b);
        assert_eq!((c.mdts, c.cntlid, c.model.as_str()), (5, 9, "VASTv"));
        assert!(c.writes_zeroes());
        assert_eq!(c.in_capsule(), 4096);

        let mut n = vec![0u8; IDENTIFY_DATA];
        n[0..8].copy_from_slice(&1000u64.to_le_bytes());
        n[26] = 1;
        n[128 + 4 + 2] = 12;
        n[104..120].copy_from_slice(&[1u8; 16]);
        let ns = NamespaceIdentity::parse(3, &n);
        assert_eq!(
            (ns.blocks, ns.block_shift, ns.bytes()),
            (1000, 12, 4_096_000)
        );
        assert_eq!(ns.nguid, [1u8; 16]);

        let mut list = vec![0u8; IDENTIFY_DATA];
        list[0..4].copy_from_slice(&1u32.to_le_bytes());
        list[4..8].copy_from_slice(&4u32.to_le_bytes());
        assert_eq!(namespace_list(&list), vec![1, 4]);
    }

    #[test]
    fn the_asymmetric_access_log_is_asked_for_as_the_standard_lays_it_out() {
        let header = Sqe::ana_log(16, true, 0);
        let mut want = [0u8; SQE_LEN];
        want[0] = 0x02;
        want[1] = 0x40;
        want[4..8].copy_from_slice(&[0xff, 0xff, 0xff, 0xff]);
        want[40..44].copy_from_slice(&[0x0c, 0x01, 0x03, 0x00]);
        assert_eq!(header.0, want);
        let later = Sqe::ana_log(8192, true, 0x1_0000_0010);
        want[40..44].copy_from_slice(&[0x0c, 0x01, 0xff, 0x07]);
        want[48..52].copy_from_slice(&[0x10, 0x00, 0x00, 0x00]);
        want[52..56].copy_from_slice(&[0x01, 0x00, 0x00, 0x00]);
        assert_eq!(later.0, want);
    }

    #[test]
    fn a_log_with_two_groups_reads_as_the_standard_lays_it_out() {
        let mut b = vec![0u8; 16 + 2 * 32];
        b[0] = 5;
        b[8] = 2;
        b[16] = 1;
        b[24] = 3;
        b[32] = 0x01;
        b[48] = 9;
        b[64] = 0x0f;
        let log = AnaLog::parse_groups(&b, AnaLog::described(&b));
        assert_eq!(log.change, 5);
        assert_eq!(
            log.groups,
            vec![
                AnaGroup {
                    id: 1,
                    change: 3,
                    state: AnaState::Optimized
                },
                AnaGroup {
                    id: 9,
                    change: 0,
                    state: AnaState::Change
                },
            ]
        );
        assert_eq!(log.group(9).map(|g| g.state), Some(AnaState::Change));
        assert_eq!(AnaLog::parse_groups(&b[..16 + 32], 2).groups.len(), 1);
        assert_eq!(AnaLog::named(&b), 2, "both descriptors name a group");
        let mut longer = b.clone();
        longer.resize(16 + 3 * 32, 0);
        assert_eq!(
            AnaLog::named(&longer),
            2,
            "the zeroes read past the log's end name no group"
        );
        assert!(!AnaLog::unnamed_within(&longer, 16 + 2 * 32));
        assert!(
            !AnaLog::unnamed_within(&longer, 16 + 2 * 32 + 3),
            "a group id not wholly read yet is not taken"
        );
        assert!(
            AnaLog::unnamed_within(&longer, 16 + 2 * 32 + 4),
            "the third descriptor's group id, read, names no group"
        );
        assert!(Status(0x0b | (1 << 14)).is_invalid_namespace());
        assert_eq!(Status(0x0302).ana(), Some(AnaState::Inaccessible));
        assert_eq!(Status(0x0300).ana(), None);
    }
}
