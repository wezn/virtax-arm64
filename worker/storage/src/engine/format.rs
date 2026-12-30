use virtax_host_module::Pages;
use virtax_machine::Bytes;

pub const BLOCK: usize = 4096;
pub const BLOCK_U64: u64 = 4096;
const VERSION: u16 = 1;
const CRC_AT: usize = BLOCK - 4;
pub const NO_PLACE: u64 = u64::MAX;
pub const MAX_LAYER_NAME: usize = 1024;
pub const MAX_NODE_NAME: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    #[error("too short")]
    Truncated,
    #[error("the checksum does not match")]
    Checksum,
    #[error("not the expected kind of record")]
    Magic,
    #[error("format version {0} is not known")]
    Version(u16),
    #[error("{0}")]
    Invalid(&'static str),
}

pub fn tag(name: &str) -> u64 {
    name.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn crc(bytes: &[u8]) -> u32 {
    crc32c::crc32c(bytes)
}

struct Put<'a> {
    bytes: &'a mut [u8],
}

impl Put<'_> {
    fn bytes(&mut self, at: usize, value: &[u8]) {
        self.bytes[at..at + value.len()].copy_from_slice(value);
    }

    fn u16(&mut self, at: usize, value: u16) {
        self.bytes(at, &value.to_le_bytes());
    }

    fn u32(&mut self, at: usize, value: u32) {
        self.bytes(at, &value.to_le_bytes());
    }

    fn u64(&mut self, at: usize, value: u64) {
        self.bytes(at, &value.to_le_bytes());
    }
}

struct Get<'a> {
    bytes: &'a [u8],
}

impl Get<'_> {
    fn array<const N: usize>(&self, at: usize) -> Result<[u8; N], FormatError> {
        self.bytes
            .get(at..at + N)
            .and_then(|slice| slice.try_into().ok())
            .ok_or(FormatError::Truncated)
    }

    fn u16(&self, at: usize) -> Result<u16, FormatError> {
        self.array(at).map(u16::from_le_bytes)
    }

    fn u32(&self, at: usize) -> Result<u32, FormatError> {
        self.array(at).map(u32::from_le_bytes)
    }

    fn u64(&self, at: usize) -> Result<u64, FormatError> {
        self.array(at).map(u64::from_le_bytes)
    }

    fn text(&self, at: usize, len: usize) -> Result<String, FormatError> {
        let bytes = self.bytes.get(at..at + len).ok_or(FormatError::Truncated)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| FormatError::Invalid("a name is not UTF-8"))
    }
}

fn sealed_block(block: &mut [u8]) {
    let sum = crc(&block[..CRC_AT]);
    Put { bytes: block }.u32(CRC_AT, sum);
}

fn opened_block(block: &[u8], magic: &[u8; 4]) -> Result<(), FormatError> {
    if block.len() < BLOCK {
        return Err(FormatError::Truncated);
    }
    let get = Get { bytes: block };
    if crc(&block[..CRC_AT]) != get.u32(CRC_AT)? {
        return Err(FormatError::Checksum);
    }
    if &block[..4] != magic {
        return Err(FormatError::Magic);
    }
    match get.u16(4)? {
        VERSION => Ok(()),
        other => Err(FormatError::Version(other)),
    }
}

fn opened_record(record: &[u8], magic: &[u8; 4]) -> Result<(), FormatError> {
    let Some(body_len) = record.len().checked_sub(4) else {
        return Err(FormatError::Truncated);
    };
    let get = Get { bytes: record };
    if body_len < 8 {
        return Err(FormatError::Truncated);
    }
    if crc(&record[..body_len]) != get.u32(body_len)? {
        return Err(FormatError::Checksum);
    }
    if &record[..4] != magic {
        return Err(FormatError::Magic);
    }
    match get.u16(4)? {
        VERSION => Ok(()),
        other => Err(FormatError::Version(other)),
    }
}

fn sealed_record(mut body: Vec<u8>) -> Vec<u8> {
    let sum = crc(&body);
    body.extend_from_slice(&sum.to_le_bytes());
    body
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentKind {
    Log,
    Map,
    Memory,
    State,
    /// A live layer's checkpoint: a map of its log as far as an address, in
    /// one of two slots. Its ordinal is twice the segment's index in the
    /// slot's stream, plus the slot.
    Checkpoint,
}

impl SegmentKind {
    fn byte(self) -> u8 {
        match self {
            SegmentKind::Log => 1,
            SegmentKind::Map => 2,
            SegmentKind::Memory => 3,
            SegmentKind::State => 4,
            SegmentKind::Checkpoint => 5,
        }
    }

    fn parse(byte: u8) -> Result<Self, FormatError> {
        match byte {
            1 => Ok(SegmentKind::Log),
            2 => Ok(SegmentKind::Map),
            3 => Ok(SegmentKind::Memory),
            4 => Ok(SegmentKind::State),
            5 => Ok(SegmentKind::Checkpoint),
            _ => Err(FormatError::Invalid("unknown kind of segment")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentHeader {
    pub kind: SegmentKind,
    pub ordinal: u32,
    pub segment: u64,
    pub at: u64,
    pub layer: String,
    pub node: String,
}

impl SegmentHeader {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        if self.layer.len() > MAX_LAYER_NAME {
            return Err(FormatError::Invalid(
                "a layer name is longer than 1024 bytes",
            ));
        }
        if self.node.len() > MAX_NODE_NAME {
            return Err(FormatError::Invalid("a node name is longer than 256 bytes"));
        }
        let mut block = vec![0; BLOCK];
        let mut put = Put { bytes: &mut block };
        put.bytes(0, b"VXSG");
        put.u16(4, VERSION);
        put.bytes[6] = self.kind.byte();
        put.u32(8, self.ordinal);
        put.u64(16, self.segment);
        put.u64(24, self.at);
        put.u64(32, tag(&self.layer));
        put.u16(40, self.layer.len() as u16);
        put.u16(42, self.node.len() as u16);
        put.bytes(48, self.layer.as_bytes());
        put.bytes(48 + self.layer.len(), self.node.as_bytes());
        sealed_block(&mut block);
        Ok(block)
    }

    pub fn decode(block: &[u8]) -> Result<Self, FormatError> {
        opened_block(block, b"VXSG")?;
        let get = Get { bytes: block };
        let layer_len = usize::from(get.u16(40)?);
        let node_len = usize::from(get.u16(42)?);
        if layer_len > MAX_LAYER_NAME || node_len > MAX_NODE_NAME {
            return Err(FormatError::Invalid(
                "a name in a segment header is too long",
            ));
        }
        let layer = get.text(48, layer_len)?;
        if tag(&layer) != get.u64(32)? {
            return Err(FormatError::Invalid(
                "the layer's tag does not match its name",
            ));
        }
        Ok(Self {
            kind: SegmentKind::parse(block[6])?,
            ordinal: get.u32(8)?,
            segment: get.u64(16)?,
            at: get.u64(24)?,
            layer,
            node: get.text(48 + layer_len, node_len)?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    Data { crc: u32 },
    Zero,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    pub sector: u64,
    pub sectors: u32,
    pub kind: EntryKind,
}

pub const ENTRY_BYTES: usize = 24;
const ENTRIES_AT: usize = 32;
pub const MAX_ENTRIES: usize = (CRC_AT - ENTRIES_AT) / ENTRY_BYTES;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Descriptor {
    pub tag: u64,
    pub seq: u64,
    pub payload_blocks: u32,
    pub entries: Vec<Entry>,
}

impl Descriptor {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        if self.entries.len() > MAX_ENTRIES {
            return Err(FormatError::Invalid("too many entries in a batch"));
        }
        let mut block = vec![0; BLOCK];
        let mut put = Put { bytes: &mut block };
        put.bytes(0, b"VXLB");
        put.u16(4, VERSION);
        put.u16(6, self.entries.len() as u16);
        put.u64(8, self.tag);
        put.u64(16, self.seq);
        put.u32(24, self.payload_blocks);
        for (index, entry) in self.entries.iter().enumerate() {
            let at = ENTRIES_AT + index * ENTRY_BYTES;
            put.u64(at, entry.sector);
            put.u32(at + 8, entry.sectors);
            match entry.kind {
                EntryKind::Data { crc } => {
                    put.bytes[at + 12] = 1;
                    put.u32(at + 16, crc);
                }
                EntryKind::Zero => put.bytes[at + 12] = 2,
            }
        }
        sealed_block(&mut block);
        Ok(block)
    }

    pub fn decode(block: &[u8]) -> Result<Self, FormatError> {
        opened_block(block, b"VXLB")?;
        let get = Get { bytes: block };
        let count = usize::from(get.u16(6)?);
        if count > MAX_ENTRIES {
            return Err(FormatError::Invalid("too many entries in a batch"));
        }
        let mut entries = Vec::with_capacity(count);
        for index in 0..count {
            let at = ENTRIES_AT + index * ENTRY_BYTES;
            let kind = match block[at + 12] {
                1 => EntryKind::Data {
                    crc: get.u32(at + 16)?,
                },
                2 => EntryKind::Zero,
                _ => return Err(FormatError::Invalid("unknown kind of entry")),
            };
            entries.push(Entry {
                sector: get.u64(at)?,
                sectors: get.u32(at + 8)?,
                kind,
            });
        }
        let descriptor = Self {
            tag: get.u64(8)?,
            seq: get.u64(16)?,
            payload_blocks: get.u32(24)?,
            entries,
        };
        let data: u64 = descriptor.data_sectors() * 512;
        if data.div_ceil(BLOCK_U64) != u64::from(descriptor.payload_blocks) {
            return Err(FormatError::Invalid(
                "the payload does not match the entries",
            ));
        }
        Ok(descriptor)
    }

    pub fn data_sectors(&self) -> u64 {
        self.entries
            .iter()
            .filter(|entry| matches!(entry.kind, EntryKind::Data { .. }))
            .map(|entry| u64::from(entry.sectors))
            .sum()
    }

    pub fn bytes(&self) -> u64 {
        BLOCK_U64 * (1 + u64::from(self.payload_blocks))
    }
}

pub fn data_crc(data: &[u8]) -> u32 {
    crc(data)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateHeader {
    pub tag: u64,
    pub len: u64,
    pub crc: u32,
    pub assets: Option<AssetsPart>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AssetsPart {
    pub name: [u8; 64],
    pub len: u64,
    pub crc: u32,
}

impl StateHeader {
    pub fn encode(&self) -> Vec<u8> {
        let mut block = vec![0; BLOCK];
        let mut put = Put { bytes: &mut block };
        put.bytes(0, b"VXSV");
        put.u16(4, VERSION);
        put.u64(8, self.tag);
        put.u64(16, self.len);
        put.u32(24, self.crc);
        if let Some(assets) = &self.assets {
            put.u64(32, assets.len);
            put.u32(40, assets.crc);
            put.bytes(48, &assets.name);
        }
        sealed_block(&mut block);
        block
    }

    pub fn decode(block: &[u8]) -> Result<Self, FormatError> {
        opened_block(block, b"VXSV")?;
        let get = Get { bytes: block };
        let len = get.u64(32)?;
        let assets = if len == 0 {
            None
        } else {
            Some(AssetsPart {
                name: block[48..112].try_into().expect("64 bytes"),
                len,
                crc: get.u32(40)?,
            })
        };
        Ok(Self {
            tag: get.u64(8)?,
            len: get.u64(16)?,
            crc: get.u32(24)?,
            assets,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    pub sector: u64,
    pub sectors: u64,
    pub place: Option<u64>,
}

pub const EXTENT_BYTES: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapHeader {
    pub tag: u64,
    pub log_end: u64,
    pub next_seq: u64,
    pub extents: u64,
    pub crc: u32,
}

impl MapHeader {
    pub fn encode(&self) -> Vec<u8> {
        let mut block = vec![0; BLOCK];
        let mut put = Put { bytes: &mut block };
        put.bytes(0, b"VXMP");
        put.u16(4, VERSION);
        put.u64(8, self.tag);
        put.u64(16, self.log_end);
        put.u64(24, self.next_seq);
        put.u64(32, self.extents);
        put.u32(40, self.crc);
        sealed_block(&mut block);
        block
    }

    pub fn decode(block: &[u8]) -> Result<Self, FormatError> {
        opened_block(block, b"VXMP")?;
        let get = Get { bytes: block };
        Ok(Self {
            tag: get.u64(8)?,
            log_end: get.u64(16)?,
            next_seq: get.u64(24)?,
            extents: get.u64(32)?,
            crc: get.u32(40)?,
        })
    }

    /// The bytes after the header that the extents it claims take, as a
    /// stream holds them: none where no count of extents can be that many.
    pub fn body_bytes(&self) -> Option<u64> {
        self.extents
            .checked_mul(EXTENT_BYTES as u64)?
            .checked_next_multiple_of(BLOCK_U64)
    }

    /// The length of the body to read after the header, when a stream of
    /// `held` bytes can hold it whole: the count of extents is a claim,
    /// never allocated for past what is there.
    pub fn body_within(&self, held: u64) -> Option<usize> {
        let body = self.body_bytes()?;
        (body <= held.checked_sub(BLOCK_U64)?)
            .then(|| usize::try_from(body).ok())
            .flatten()
    }
}

pub fn encode_map(tag: u64, log_end: u64, next_seq: u64, extents: &[Extent]) -> Vec<u8> {
    let mut body = Vec::with_capacity(extents.len() * EXTENT_BYTES);
    for extent in extents {
        body.extend_from_slice(&extent.sector.to_le_bytes());
        body.extend_from_slice(&extent.sectors.to_le_bytes());
        body.extend_from_slice(&extent.place.unwrap_or(NO_PLACE).to_le_bytes());
    }
    let header = MapHeader {
        tag,
        log_end,
        next_seq,
        extents: extents.len() as u64,
        crc: crc(&body),
    };
    let mut stream = header.encode();
    stream.extend_from_slice(&body);
    stream.resize(BLOCK + body.len().next_multiple_of(BLOCK), 0);
    stream
}

pub fn decode_extents(header: &MapHeader, body: &[u8]) -> Result<Vec<Extent>, FormatError> {
    let len = usize::try_from(header.extents)
        .ok()
        .and_then(|count| count.checked_mul(EXTENT_BYTES))
        .ok_or(FormatError::Invalid("a map too large"))?;
    let body = body.get(..len).ok_or(FormatError::Truncated)?;
    if crc(body) != header.crc {
        return Err(FormatError::Checksum);
    }
    let get = Get { bytes: body };
    let mut extents = Vec::with_capacity(len / EXTENT_BYTES);
    let mut end = 0;
    for at in (0..len).step_by(EXTENT_BYTES) {
        let place = get.u64(at + 16)?;
        let extent = Extent {
            sector: get.u64(at)?,
            sectors: get.u64(at + 8)?,
            place: (place != NO_PLACE).then_some(place),
        };
        if extent.sectors == 0 || extent.sector < end {
            return Err(FormatError::Invalid(
                "the map's extents overlap or are out of order",
            ));
        }
        end = extent
            .sector
            .checked_add(extent.sectors)
            .ok_or(FormatError::Invalid("an extent past the end"))?;
        extents.push(extent);
    }
    Ok(extents)
}

pub const PIECE: u64 = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryIndex {
    pub tag: u64,
    pub pages: Vec<Pages>,
    pub crcs: Vec<u32>,
}

impl MemoryIndex {
    /// The bytes the runs of `pages` hold: none where they add up to more
    /// than a count of bytes can be.
    pub fn data_bytes(pages: &[Pages]) -> Option<u64> {
        pages
            .iter()
            .try_fold(0u64, |sum, run| sum.checked_add(run.size.0))
    }

    pub fn pieces(pages: &[Pages]) -> Option<u64> {
        Some(Self::data_bytes(pages)?.div_ceil(PIECE))
    }

    pub fn data_at(pages: &[Pages]) -> Option<u64> {
        let runs = u64::try_from(pages.len()).ok()?.checked_mul(16)?;
        let index = runs.checked_add(Self::pieces(pages)?.checked_mul(4)?)?;
        BLOCK_U64.checked_add(index.checked_next_multiple_of(BLOCK_U64)?)
    }

    /// The index as the pool holds it: none where its runs add up to more
    /// than a count of bytes can be.
    pub fn encode(&self) -> Option<Vec<u8>> {
        let data_bytes = Self::data_bytes(&self.pages)?;
        let data_at = Self::data_at(&self.pages)?;
        let mut body = Vec::new();
        for run in &self.pages {
            body.extend_from_slice(&run.from.0.to_le_bytes());
            body.extend_from_slice(&run.size.0.to_le_bytes());
        }
        for sum in &self.crcs {
            body.extend_from_slice(&sum.to_le_bytes());
        }
        let mut block = vec![0; BLOCK];
        let mut put = Put { bytes: &mut block };
        put.bytes(0, b"VXMM");
        put.u16(4, VERSION);
        put.u64(8, self.tag);
        put.u64(16, self.pages.len() as u64);
        put.u64(24, data_bytes);
        put.u64(32, PIECE);
        put.u64(40, data_at);
        put.u32(48, crc(&body));
        sealed_block(&mut block);
        block.extend_from_slice(&body);
        block.resize(usize::try_from(data_at).ok()?, 0);
        Some(block)
    }

    pub fn decode_header(block: &[u8]) -> Result<MemoryHeader, FormatError> {
        opened_block(block, b"VXMM")?;
        let get = Get { bytes: block };
        let header = MemoryHeader {
            tag: get.u64(8)?,
            runs: get.u64(16)?,
            data_bytes: get.u64(24)?,
            data_at: get.u64(40)?,
            crc: get.u32(48)?,
        };
        if get.u64(32)? != PIECE {
            return Err(FormatError::Invalid(
                "a memory layer's pieces are not 1 MiB",
            ));
        }
        Ok(header)
    }

    pub fn decode(header: &MemoryHeader, body: &[u8]) -> Result<Self, FormatError> {
        let runs =
            usize::try_from(header.runs).map_err(|_| FormatError::Invalid("too many runs"))?;
        let pieces = usize::try_from(header.data_bytes.div_ceil(PIECE))
            .map_err(|_| FormatError::Invalid("too many pieces"))?;
        let len = runs
            .checked_mul(16)
            .and_then(|runs| runs.checked_add(pieces.checked_mul(4)?))
            .ok_or(FormatError::Invalid("a memory index too large"))?;
        let body = body.get(..len).ok_or(FormatError::Truncated)?;
        if crc(body) != header.crc {
            return Err(FormatError::Checksum);
        }
        let get = Get { bytes: body };
        let mut pages = Vec::with_capacity(runs);
        for index in 0..runs {
            pages.push(Pages {
                from: Bytes(get.u64(index * 16)?),
                size: Bytes(get.u64(index * 16 + 8)?),
            });
        }
        let mut crcs = Vec::with_capacity(pieces);
        for index in 0..pieces {
            crcs.push(get.u32(runs * 16 + index * 4)?);
        }
        if Self::data_bytes(&pages) != Some(header.data_bytes)
            || Self::data_at(&pages) != Some(header.data_at)
        {
            return Err(FormatError::Invalid("a memory index does not add up"));
        }
        Ok(Self {
            tag: header.tag,
            pages,
            crcs,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryHeader {
    pub tag: u64,
    pub runs: u64,
    pub data_bytes: u64,
    pub data_at: u64,
    pub crc: u32,
}

impl MemoryHeader {
    /// The bytes of the index the header claims: none where no index can be
    /// that long.
    pub fn index_bytes(&self) -> Option<u64> {
        self.runs
            .checked_mul(16)?
            .checked_add(self.data_bytes.div_ceil(PIECE).checked_mul(4)?)
    }
}

pub const HAVE_BYTES: usize = 16;

pub fn encode_have(chunk: u64) -> [u8; HAVE_BYTES] {
    let mut record = [0; HAVE_BYTES];
    record[..8].copy_from_slice(&chunk.to_le_bytes());
    record[8..12].copy_from_slice(b"VXHV");
    let sum = crc(&record[..12]);
    record[12..].copy_from_slice(&sum.to_le_bytes());
    record
}

pub fn decode_have(record: &[u8]) -> Option<u64> {
    let get = Get { bytes: record };
    let chunk = get.u64(0).ok()?;
    (record.get(8..12)? == b"VXHV" && crc(&record[..12]) == get.u32(12).ok()?).then_some(chunk)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerState {
    pub layer: String,
    pub segment: u64,
    pub chunk: u64,
    pub local_from: u64,
    /// The layer this one follows, made by a freeze here: read from a record
    /// that carries it, never written into one by this build (a build one
    /// release older reads only the record without it).
    pub follows: Option<String>,
}

impl LayerState {
    /// The record without its link, which every build reads.
    pub fn encode(&self) -> Vec<u8> {
        self.encoded(false)
    }

    /// The record with its link, if it has one: the form a later build
    /// writes, read by this one.
    #[cfg(any(test, feature = "testing"))]
    pub fn encode_with_link(&self) -> Vec<u8> {
        self.encoded(true)
    }

    fn encoded(&self, link: bool) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(b"VXLL");
        body.extend_from_slice(&VERSION.to_le_bytes());
        body.extend_from_slice(&(self.layer.len() as u16).to_le_bytes());
        body.extend_from_slice(&self.segment.to_le_bytes());
        body.extend_from_slice(&self.chunk.to_le_bytes());
        body.extend_from_slice(&self.local_from.to_le_bytes());
        body.extend_from_slice(self.layer.as_bytes());
        if link && let Some(follows) = &self.follows {
            body.extend_from_slice(&(follows.len() as u16).to_le_bytes());
            body.extend_from_slice(follows.as_bytes());
        }
        sealed_record(body)
    }

    /// A record without a link, or with one after the layer's name.
    pub fn decode(record: &[u8]) -> Result<Self, FormatError> {
        opened_record(record, b"VXLL")?;
        let get = Get { bytes: record };
        let len = usize::from(get.u16(6)?);
        let follows = match record.len().checked_sub(32 + len + 4) {
            Some(0) => None,
            Some(rest) if rest >= 2 => {
                let link = usize::from(get.u16(32 + len)?);
                if rest != 2 + link || link == 0 {
                    return Err(FormatError::Invalid(
                        "a layer's local state has the wrong length",
                    ));
                }
                Some(get.text(32 + len + 2, link)?)
            }
            _ => {
                return Err(FormatError::Invalid(
                    "a layer's local state has the wrong length",
                ));
            }
        };
        Ok(Self {
            segment: get.u64(8)?,
            chunk: get.u64(16)?,
            local_from: get.u64(24)?,
            layer: get.text(32, len)?,
            follows,
        })
    }
}

/// What the open of a whole disk layer pinned here read from the pool: the
/// places of its log, map and checkpoint by ordinal, as their headers named
/// them, the node that wrote each segment of its log, and its map's head and
/// body. Kept in the layer's dir once the pin has it
/// whole, so that a later open reads nothing from the pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedOpen {
    pub layer: String,
    pub segment: u64,
    pub chunk: u64,
    pub log: Vec<(u32, String, u64)>,
    pub map: Vec<(u32, String, u64)>,
    pub checkpoint: Vec<(u32, String, u64)>,
    pub log_writers: Vec<(u32, String)>,
    pub head: Vec<u8>,
    pub body: Vec<u8>,
}

impl PinnedOpen {
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(b"VXPO");
        body.extend_from_slice(&VERSION.to_le_bytes());
        body.extend_from_slice(&(self.layer.len() as u16).to_le_bytes());
        body.extend_from_slice(&self.segment.to_le_bytes());
        body.extend_from_slice(&self.chunk.to_le_bytes());
        body.extend_from_slice(self.layer.as_bytes());
        for places in [&self.log, &self.map, &self.checkpoint] {
            body.extend_from_slice(&(places.len() as u32).to_le_bytes());
            for (ordinal, pool, at) in places {
                body.extend_from_slice(&ordinal.to_le_bytes());
                body.extend_from_slice(&at.to_le_bytes());
                body.extend_from_slice(&(pool.len() as u16).to_le_bytes());
                body.extend_from_slice(pool.as_bytes());
            }
        }
        body.extend_from_slice(&(self.log_writers.len() as u32).to_le_bytes());
        for (ordinal, writer) in &self.log_writers {
            body.extend_from_slice(&ordinal.to_le_bytes());
            body.extend_from_slice(&(writer.len() as u16).to_le_bytes());
            body.extend_from_slice(writer.as_bytes());
        }
        for bytes in [&self.head, &self.body] {
            body.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            body.extend_from_slice(bytes);
        }
        sealed_record(body)
    }

    pub fn decode(record: &[u8]) -> Result<Self, FormatError> {
        opened_record(record, b"VXPO")?;
        let end = record.len() - 4;
        let get = Get {
            bytes: &record[..end],
        };
        let len = usize::from(get.u16(6)?);
        if len > MAX_LAYER_NAME {
            return Err(FormatError::Invalid("a pinned layer's name is too long"));
        }
        let segment = get.u64(8)?;
        let chunk = get.u64(16)?;
        let layer = get.text(24, len)?;
        let mut at = 24 + len;
        let log = pinned_places(&get, &mut at)?;
        let map = pinned_places(&get, &mut at)?;
        let checkpoint = pinned_places(&get, &mut at)?;
        let log_writers = pinned_writers(&get, &mut at)?;
        let head = pinned_bytes(&get, &mut at)?;
        let body = pinned_bytes(&get, &mut at)?;
        if at != end {
            return Err(FormatError::Invalid(
                "a pinned layer's record has the wrong length",
            ));
        }
        Ok(Self {
            layer,
            segment,
            chunk,
            log,
            map,
            checkpoint,
            log_writers,
            head,
            body,
        })
    }
}

fn pinned_places(get: &Get<'_>, at: &mut usize) -> Result<Vec<(u32, String, u64)>, FormatError> {
    let count = get.u32(*at)? as usize;
    *at += 4;
    let mut places = Vec::with_capacity(count.min(1 << 16));
    for _ in 0..count {
        let ordinal = get.u32(*at)?;
        let place = get.u64(*at + 4)?;
        let name = usize::from(get.u16(*at + 12)?);
        if name > MAX_NODE_NAME {
            return Err(FormatError::Invalid("a pool's name is too long"));
        }
        places.push((ordinal, get.text(*at + 14, name)?, place));
        *at += 14 + name;
    }
    Ok(places)
}

fn pinned_writers(get: &Get<'_>, at: &mut usize) -> Result<Vec<(u32, String)>, FormatError> {
    let count = get.u32(*at)? as usize;
    *at += 4;
    let mut writers = Vec::with_capacity(count.min(1 << 16));
    for _ in 0..count {
        let ordinal = get.u32(*at)?;
        let name = usize::from(get.u16(*at + 4)?);
        if name > MAX_NODE_NAME {
            return Err(FormatError::Invalid("a node's name is too long"));
        }
        writers.push((ordinal, get.text(*at + 6, name)?));
        *at += 6 + name;
    }
    Ok(writers)
}

fn pinned_bytes(get: &Get<'_>, at: &mut usize) -> Result<Vec<u8>, FormatError> {
    let count = usize::try_from(get.u64(*at)?)
        .map_err(|_| FormatError::Invalid("a pinned layer's map is too long"))?;
    *at += 8;
    let end = at.checked_add(count).ok_or(FormatError::Truncated)?;
    let read = get
        .bytes
        .get(*at..end)
        .ok_or(FormatError::Truncated)?
        .to_vec();
    *at = end;
    Ok(read)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pushed {
    pub tag: u64,
    pub through: u64,
}

impl Pushed {
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(b"VXPU");
        body.extend_from_slice(&VERSION.to_le_bytes());
        body.extend_from_slice(&[0; 2]);
        body.extend_from_slice(&self.tag.to_le_bytes());
        body.extend_from_slice(&self.through.to_le_bytes());
        sealed_record(body)
    }

    pub fn decode(record: &[u8]) -> Result<Self, FormatError> {
        opened_record(record, b"VXPU")?;
        if record.len() != 28 {
            return Err(FormatError::Invalid("a push marker has the wrong length"));
        }
        let get = Get { bytes: record };
        Ok(Self {
            tag: get.u64(8)?,
            through: get.u64(16)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavingPlace {
    pub ordinal: u32,
    pub pool: String,
    pub at: u64,
}

/// The flag, in a saving record's spare bytes, that each place holds its
/// ordinal; a record without it, of a build before, holds them from 0 in
/// order.
const SAVING_ORDINALS: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Saving {
    pub tag: u64,
    pub pages: u32,
    pub done: u64,
    pub places: Vec<SavingPlace>,
}

impl Saving {
    pub fn pages_sum(pages: &[Pages]) -> u32 {
        let mut bytes = Vec::with_capacity(pages.len() * 16);
        for run in pages {
            bytes.extend_from_slice(&run.from.0.to_le_bytes());
            bytes.extend_from_slice(&run.size.0.to_le_bytes());
        }
        crc(&bytes)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(b"VXMS");
        body.extend_from_slice(&VERSION.to_le_bytes());
        body.extend_from_slice(&SAVING_ORDINALS.to_le_bytes());
        body.extend_from_slice(&self.tag.to_le_bytes());
        body.extend_from_slice(&self.pages.to_le_bytes());
        body.extend_from_slice(&(self.places.len() as u32).to_le_bytes());
        body.extend_from_slice(&self.done.to_le_bytes());
        for place in &self.places {
            body.extend_from_slice(&(place.pool.len() as u16).to_le_bytes());
            body.extend_from_slice(place.pool.as_bytes());
            body.extend_from_slice(&place.at.to_le_bytes());
            body.extend_from_slice(&place.ordinal.to_le_bytes());
        }
        sealed_record(body)
    }

    pub fn decode(record: &[u8]) -> Result<Self, FormatError> {
        opened_record(record, b"VXMS")?;
        let get = Get { bytes: record };
        let ordinals = match get.u16(6)? {
            0 => false,
            SAVING_ORDINALS => true,
            _ => return Err(FormatError::Invalid("a saving record of an unknown kind")),
        };
        let count = get.u32(20)?;
        let mut at = 32;
        let mut places = Vec::new();
        for index in 0..count {
            let len = usize::from(get.u16(at)?);
            let pool = get.text(at + 2, len)?;
            let place_at = get.u64(at + 2 + len)?;
            at += 2 + len + 8;
            let ordinal = match ordinals {
                true => {
                    let ordinal = get.u32(at)?;
                    at += 4;
                    ordinal
                }
                false => index,
            };
            places.push(SavingPlace {
                ordinal,
                pool,
                at: place_at,
            });
        }
        if at + 4 != record.len() {
            return Err(FormatError::Invalid("a saving record has the wrong length"));
        }
        Ok(Self {
            tag: get.u64(8)?,
            pages: get.u32(16)?,
            done: get.u64(24)?,
            places,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flips_are_caught(bytes: &[u8], up_to: usize, decode: impl Fn(&[u8]) -> bool) {
        for at in 0..up_to {
            let mut bad = bytes.to_vec();
            bad[at] ^= 0x10;
            assert!(!decode(&bad), "a flip at byte {at} went unnoticed");
        }
    }

    #[test]
    fn a_segment_header_round_trips_and_every_flip_is_caught() {
        let header = SegmentHeader {
            kind: SegmentKind::Map,
            ordinal: 7,
            segment: 64 << 20,
            at: 3 << 26,
            layer: "volume-1/layer-3".to_owned(),
            node: "worker-0".to_owned(),
        };
        let block = header.encode().expect("encodes");
        assert_eq!(&block[..8], b"VXSG\x01\x00\x02\x00");
        assert_eq!(SegmentHeader::decode(&block), Ok(header));
        flips_are_caught(&block, BLOCK, |bad| SegmentHeader::decode(bad).is_ok());
    }

    #[test]
    fn a_descriptor_round_trips_and_checks_its_payload_size() {
        let descriptor = Descriptor {
            tag: tag("layer"),
            seq: 41,
            payload_blocks: 2,
            entries: vec![
                Entry {
                    sector: 9,
                    sectors: 9,
                    kind: EntryKind::Data { crc: 77 },
                },
                Entry {
                    sector: 100,
                    sectors: 1 << 20,
                    kind: EntryKind::Zero,
                },
                Entry {
                    sector: 30,
                    sectors: 1,
                    kind: EntryKind::Data { crc: 5 },
                },
            ],
        };
        let block = descriptor.encode().expect("encodes");
        assert_eq!(Descriptor::decode(&block), Ok(descriptor.clone()));
        assert_eq!(descriptor.bytes(), 3 * BLOCK_U64);
        flips_are_caught(&block, BLOCK, |bad| Descriptor::decode(bad).is_ok());
        let mut wrong = descriptor;
        wrong.payload_blocks = 3;
        let block = wrong.encode().expect("encodes");
        assert!(Descriptor::decode(&block).is_err());
        assert_eq!(MAX_ENTRIES, 169);
    }

    #[test]
    fn a_map_round_trips_and_refuses_overlaps() {
        let extents = vec![
            Extent {
                sector: 0,
                sectors: 8,
                place: Some(8192),
            },
            Extent {
                sector: 8,
                sectors: 100,
                place: None,
            },
            Extent {
                sector: 1000,
                sectors: 1,
                place: Some(1 << 40),
            },
        ];
        let stream = encode_map(tag("l"), 12288, 3, &extents);
        assert_eq!(stream.len(), 2 * BLOCK);
        let header = MapHeader::decode(&stream[..BLOCK]).expect("decodes");
        assert_eq!(
            header.body_bytes().map(|body| body + BLOCK_U64),
            Some(stream.len() as u64)
        );
        assert_eq!(
            decode_extents(&header, &stream[BLOCK..]),
            Ok(extents.clone())
        );
        let mut overlapping = extents;
        overlapping[1].sector = 7;
        let stream = encode_map(tag("l"), 12288, 3, &overlapping);
        let header = MapHeader::decode(&stream[..BLOCK]).expect("decodes");
        assert!(decode_extents(&header, &stream[BLOCK..]).is_err());
        let mut bad = stream.clone();
        bad[BLOCK + 3] ^= 1;
        assert_eq!(
            decode_extents(&header, &bad[BLOCK..]),
            Err(FormatError::Checksum)
        );
    }

    #[test]
    fn a_memory_index_round_trips() {
        let pages = vec![
            Pages {
                from: Bytes(0),
                size: Bytes(4096),
            },
            Pages {
                from: Bytes(1 << 30),
                size: Bytes(3 << 20),
            },
        ];
        let index = MemoryIndex {
            tag: tag("m"),
            crcs: vec![1, 2, 3, 4],
            pages: pages.clone(),
        };
        let stream = index.encode().expect("an index");
        assert_eq!(Some(stream.len() as u64), MemoryIndex::data_at(&pages));
        let header = MemoryIndex::decode_header(&stream[..BLOCK]).expect("decodes");
        assert_eq!(header.index_bytes(), Some(2 * 16 + 4 * 4));
        assert_eq!(MemoryIndex::decode(&header, &stream[BLOCK..]), Ok(index));
        flips_are_caught(&stream, BLOCK, |bad| {
            MemoryIndex::decode_header(bad).is_ok()
        });
    }

    #[test]
    fn small_records_round_trip_and_catch_flips() {
        assert_eq!(decode_have(&encode_have(12)), Some(12));
        flips_are_caught(&encode_have(12), HAVE_BYTES, |bad| {
            decode_have(bad).is_some()
        });
        let state = LayerState {
            layer: "a".to_owned(),
            segment: 1 << 26,
            chunk: 1 << 24,
            local_from: 5,
            follows: None,
        };
        assert_eq!(LayerState::decode(&state.encode()), Ok(state.clone()));
        let encoded = state.encode();
        flips_are_caught(&encoded, encoded.len(), |bad| {
            LayerState::decode(bad).is_ok()
        });
        // A record with its link, as a later build writes it, is read with
        // it; this build writes it without.
        let linked = LayerState {
            follows: Some("v-0".to_owned()),
            ..state.clone()
        };
        assert_eq!(
            LayerState::decode(&linked.encode_with_link()),
            Ok(linked.clone())
        );
        assert_eq!(linked.encode(), state.encode());
        let encoded = linked.encode_with_link();
        flips_are_caught(&encoded, encoded.len(), |bad| {
            LayerState::decode(bad).is_ok()
        });
        // No prefix of a linked record past the unlinked length is read.
        for cut in state.encode().len()..encoded.len() {
            assert!(LayerState::decode(&encoded[..cut]).is_err(), "{cut}");
        }
        let pinned = PinnedOpen {
            layer: "v-0".to_owned(),
            segment: 1 << 26,
            chunk: 1 << 24,
            log: vec![
                (0, "pool-a".to_owned(), 1 << 26),
                (3, "pool-b".to_owned(), 0),
            ],
            map: vec![(0, "pool-a".to_owned(), 2 << 26)],
            checkpoint: vec![(1, "pool-b".to_owned(), 1 << 26)],
            log_writers: vec![(0, "worker-0".to_owned()), (3, "worker-1".to_owned())],
            head: vec![7; 4096],
            body: vec![9; 100],
        };
        assert_eq!(PinnedOpen::decode(&pinned.encode()), Ok(pinned.clone()));
        let encoded = pinned.encode();
        flips_are_caught(&encoded, encoded.len(), |bad| {
            PinnedOpen::decode(bad).is_ok()
        });
        let pushed = Pushed {
            tag: 3,
            through: 1 << 33,
        };
        assert_eq!(Pushed::decode(&pushed.encode()), Ok(pushed));
        let saving = Saving {
            tag: 9,
            pages: 4,
            done: 1 << 20,
            places: vec![SavingPlace {
                ordinal: 0,
                pool: "storage-2".to_owned(),
                at: 1 << 36,
            }],
        };
        assert_eq!(Saving::decode(&saving.encode()), Ok(saving));
    }
    /// An index whose runs, 2^63 bytes and 2^63 + 4096, add up unchecked to
    /// the 4096 bytes its header says: it does not decode.
    #[test]
    fn an_index_whose_runs_add_up_past_any_count_of_bytes_does_not_decode() {
        let pages = [(0u64, 1u64 << 63), (1 << 63, (1 << 63) + 4096)];
        let mut body = Vec::new();
        for (from, size) in pages {
            body.extend_from_slice(&from.to_le_bytes());
            body.extend_from_slice(&size.to_le_bytes());
        }
        body.extend_from_slice(&0u32.to_le_bytes());
        let mut block = vec![0; BLOCK];
        let mut put = Put { bytes: &mut block };
        put.bytes(0, b"VXMM");
        put.u16(4, VERSION);
        put.u64(8, 1);
        put.u64(16, 2);
        put.u64(24, 4096);
        put.u64(32, PIECE);
        put.u64(40, 2 * BLOCK_U64);
        put.u32(48, crc(&body));
        sealed_block(&mut block);
        let header = MemoryIndex::decode_header(&block).expect("a header");
        assert!(
            matches!(
                MemoryIndex::decode(&header, &body),
                Err(FormatError::Invalid(_))
            ),
            "an index whose runs cannot be added up does not decode"
        );
    }

    /// A saving record keeps each place's ordinal, so places of ordinals not
    /// from 0 in order come back at their own; one written by a build before
    /// (no flag, no ordinals) is read as places from 0 in order.
    #[test]
    fn a_saving_record_keeps_each_place_at_its_own_ordinal() {
        let place = |ordinal, at| SavingPlace {
            ordinal,
            pool: "storage-2".to_owned(),
            at,
        };
        let saving = Saving {
            tag: 9,
            pages: 4,
            done: 1 << 20,
            places: vec![place(0, 1 << 26), place(2, 3 << 26), place(5, 7 << 26)],
        };
        assert_eq!(Saving::decode(&saving.encode()), Ok(saving.clone()));
        let mut before = Vec::new();
        before.extend_from_slice(b"VXMS");
        before.extend_from_slice(&VERSION.to_le_bytes());
        before.extend_from_slice(&[0; 2]);
        before.extend_from_slice(&saving.tag.to_le_bytes());
        before.extend_from_slice(&saving.pages.to_le_bytes());
        before.extend_from_slice(&2u32.to_le_bytes());
        before.extend_from_slice(&saving.done.to_le_bytes());
        for at in [1u64 << 26, 3 << 26] {
            before.extend_from_slice(&9u16.to_le_bytes());
            before.extend_from_slice(b"storage-2");
            before.extend_from_slice(&at.to_le_bytes());
        }
        let decoded = Saving::decode(&sealed_record(before)).expect("a record of a build before");
        assert_eq!(decoded.places, vec![place(0, 1 << 26), place(1, 3 << 26)]);
    }
}
