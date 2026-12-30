pub const name_size = 64;
pub const path_size = 4096;
pub const most_layers = 64;
/// The number of this ABI, as abi.h and src/abi.rs say it.
pub const version: u32 = 2;

pub const Name = [name_size]u8;
pub const Path = [path_size]u8;

pub const Failure = enum(u32) {
    none = 0,
    no_such_layer = 1,
    no_such_region = 2,
    layer_exists = 3,
    not_shared = 4,
    no_such_memory = 5,
    layer_in_use = 6,
    region_in_use = 7,
    layer_incomplete = 8,
    not_together = 9,
    no_room = 10,
    in_memory = 11,
    keep_too_small = 12,
};

pub const Is = enum(u32) {
    provided = 0,
    shared = 1,
    own = 2,
};

pub const Layer = extern struct {
    name: Name,
    is: Is,
    reserved: u32,
};

pub const Region = extern struct {
    name: Name,
    /// The region's size, in bytes: a whole number of pages.
    size: u64,
    /// How many entries of `chain` are the region's layers, its own the last.
    depth: u32,
    reserved: u32,
    chain: [most_layers]Layer,
};

pub const Pages = extern struct {
    /// Where the run begins, in bytes from the start of the region or layer: a whole number of pages.
    from: u64,
    /// The run's length, in bytes: a whole number of pages.
    size: u64,
};

pub const Import = extern struct {
    layer: Name,
    from: Path,
    failure: Failure,
    reserved: u32,
};

pub const Create = extern struct {
    /// The region's size, in bytes: a whole number of pages.
    size: u64,
    /// How many entries of `over` are the layers it lies on, lowest first.
    depth: u32,
    failure: Failure,
    over: [most_layers]Name,
    own: Name,
    missing: Name,
    region: Region,
};

pub const Export = extern struct {
    layer: Name,
    to: Path,
    failure: Failure,
    reserved: u32,
};

pub const Map = extern struct {
    region: Name,
    into: Name,
    /// Where the region lies in the memory, in bytes from its start: a whole number of pages.
    at: u64,
    failure: Failure,
    reserved: u32,
};

pub const Freeze = extern struct {
    failure: Failure,
    reserved: u32,
    own: Name,
    region: Region,
};

pub const Merge = extern struct {
    failure: Failure,
    /// How many entries of `layers` are merged.
    count: u32,
    layers: [most_layers]Name,
    as: Name,
    missing: Name,
    region: Region,
};

pub const Read = extern struct {
    region: Name,
    /// Where the read begins, in bytes from the start of the region: a whole number of pages.
    from: u64,
    /// How much is read, in bytes: a whole number of pages.
    size: u64,
    /// The address of the caller's buffer of `size` bytes the pages are copied to.
    buffer: u64,
    /// The address of the caller's array of `capacity` Pages, where the runs read as zeros are named.
    zeros: u64,
    /// How many Pages `zeros` has room for (a count of entries, not bytes).
    capacity: u64,
    /// How many Pages the module wrote to `zeros` (a count of entries).
    count: u64,
    failure: Failure,
    reserved: u32,
};

pub const Write = extern struct {
    region: Name,
    /// Where the write begins, in bytes from the start of the region: a whole number of pages.
    from: u64,
    /// How much is laid, in bytes: a whole number of pages.
    size: u64,
    /// The address of the caller's `size` bytes to lay; 0 lays the zero page.
    buffer: u64,
    /// How much was laid, in bytes.
    written: u64,
    failure: Failure,
    reserved: u32,
};

pub const Written = extern struct {
    region: Name,
    /// The address of the caller's array of `capacity` Pages the runs written are told in.
    runs: u64,
    /// How many Pages `runs` has room for (a count of entries).
    capacity: u64,
    /// How many Pages the module wrote to `runs` (a count of entries).
    count: u64,
    /// The first page to look at, as a page's index in the region (in pages, not bytes), taken down to a multiple of 64.
    from: u64,
    /// Where to ask from next, as a page's index in the region (in pages, not bytes); all ones when every page was told.
    next: u64,
    failure: Failure,
    reserved: u32,
};

pub const Receive = extern struct {
    layer: Name,
    /// The layer's size, in bytes: a whole number of pages.
    size: u64,
    failure: Failure,
    reserved: u32,
};

pub const Holds = extern struct {
    layer: Name,
    /// The address of the caller's array of `capacity` Pages the layer's runs are told in.
    runs: u64,
    /// How many Pages `runs` has room for (a count of entries).
    capacity: u64,
    /// How many Pages the module wrote to `runs` (a count of entries).
    count: u64,
    failure: Failure,
    reserved: u32,
};

pub const Remove = extern struct {
    region: Name,
    failure: Failure,
    reserved: u32,
};

pub const Forget = extern struct {
    layer: Name,
    failure: Failure,
    reserved: u32,
};

pub const PutAway = extern struct {
    into: Path,
    /// The most of machines' memory held in memory, in bytes; all ones for no bound. A keep under two pages is refused.
    keep: u64,
    /// What is kept now, in bytes; all ones for no bound.
    keeping: u64,
    /// The room left in the file, in bytes.
    room: u64,
    failure: Failure,
    reserved: u32,
};

pub const Held = extern struct {
    /// Machines' memory held in memory, in bytes.
    in_memory: u64,
    /// Machines' memory put away in the file, in bytes.
    put_away: u64,
    /// The room left in the file, in bytes.
    room: u64,
    /// How many layers the module holds (a count).
    layers: u64,
    /// How many regions the module holds (a count).
    regions: u64,
};

/// One region, as the regions listing tells it: its own layer's pages in
/// memory and put away, whether its memory is taken (by a vmm or the
/// worker) and whether any mapping of that memory exists.
pub const Listed = extern struct {
    region: Name,
    own: Name,
    memory: Name,
    /// The region's size, in bytes.
    size: u64,
    /// Its own layer's pages in memory, in PAGES (not bytes): times the page size for bytes.
    held: u64,
    /// Its own layer's pages put away, in PAGES (not bytes): times the page size for bytes.
    away: u64,
    /// 1 when the region's memory is taken (by a vmm or the worker), else 0.
    taken: u32,
    /// 1 when any mapping of the region's memory exists, else 0.
    mapped: u32,
};

pub const Regions = extern struct {
    /// The address of the caller's array of `capacity` Listed.
    entries: u64,
    /// How many Listed `entries` has room for (a count of entries).
    capacity: u64,
    /// The index of the first region to tell, counted from 0 among all the module holds.
    from: u64,
    /// How many Listed the module wrote to `entries` (a count of entries).
    count: u64,
    /// How many regions the module holds in all (a count).
    total: u64,
};

pub const Open = extern struct {
    layer: Name,
    /// The layer's size, in bytes: a whole number of pages.
    size: u64,
    failure: Failure,
    reserved: u32,
};

pub const Runs = extern struct {
    /// The address of the caller's array of `capacity` Pages.
    runs: u64,
    /// How many Pages `runs` has room for (a count of entries).
    capacity: u64,
    /// How many Pages the module wrote to `runs` (a count of entries).
    count: u64,
};

pub const Take = extern struct {
    memory: Name,
    /// The memory's size, in bytes, as the module answers it.
    size: u64,
    failure: Failure,
    mode: u32,
};

const kind = 'x';

fn readWrite(comptime number: u8, comptime T: type) u32 {
    return (3 << 30) | (@as(u32, @sizeOf(T)) << 16) | (@as(u32, kind) << 8) | number;
}

fn plain(comptime number: u8) u32 {
    return (@as(u32, kind) << 8) | number;
}

pub const control = struct {
    pub const import = readWrite(1, Import);
    pub const create = readWrite(2, Create);
    pub const @"export" = readWrite(3, Export);
    pub const map = readWrite(4, Map);
    pub const freeze = readWrite(5, Freeze);
    pub const written = readWrite(6, Written);
    pub const receive = readWrite(7, Receive);
    pub const holds = readWrite(8, Holds);
    pub const remove = readWrite(9, Remove);
    pub const forget = readWrite(10, Forget);
    pub const put_away = readWrite(11, PutAway);
    pub const held = readWrite(12, Held);
    pub const merge = readWrite(13, Merge);
    pub const read = readWrite(14, Read);
    pub const write = readWrite(15, Write);
    pub const regions = readWrite(16, Regions);
};

pub const memory = struct {
    pub const take = readWrite(1, Take);
};

pub const storage = struct {
    pub const outgoing = readWrite(1, Open);
    pub const incoming = readWrite(2, Open);
    pub const pages = readWrite(3, Runs);
    pub const finish = plain(4);
};

comptime {
    for (.{ Import, Create, Export, Map, Freeze, Merge, Read, Write, Written, Receive, Holds, Remove, Forget, PutAway, Held, Open, Runs, Take }) |T| {
        if (@sizeOf(T) >= 1 << 14) @compileError("an ioctl argument must stay under 16 KiB");
    }
}
