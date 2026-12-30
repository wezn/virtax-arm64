pub const NAME_SIZE: usize = 64;
pub const PATH_SIZE: usize = 4096;
pub const MOST_LAYERS: usize = 64;
/// The number of this ABI, as abi.h and abi.zig say it.
pub const VERSION: u32 = 2;

pub type Name = [u8; NAME_SIZE];
pub type Path = [u8; PATH_SIZE];

pub const NONE: u32 = 0;
pub const NO_SUCH_LAYER: u32 = 1;
pub const NO_SUCH_REGION: u32 = 2;
pub const LAYER_EXISTS: u32 = 3;
pub const NOT_SHARED: u32 = 4;
pub const NO_SUCH_MEMORY: u32 = 5;
pub const LAYER_IN_USE: u32 = 6;
pub const REGION_IN_USE: u32 = 7;
pub const LAYER_INCOMPLETE: u32 = 8;
pub const NOT_TOGETHER: u32 = 9;
pub const NO_ROOM: u32 = 10;
pub const IN_MEMORY: u32 = 11;
pub const KEEP_TOO_SMALL: u32 = 12;

pub const PROVIDED: u32 = 0;
pub const SHARED: u32 = 1;
pub const OWN: u32 = 2;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Layer {
    pub name: Name,
    pub is: u32,
    pub reserved: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Region {
    pub name: Name,
    /// The region's size, in bytes: a whole number of pages.
    pub size: u64,
    /// How many entries of `chain` are the region's layers, its own the last.
    pub depth: u32,
    pub reserved: u32,
    pub chain: [Layer; MOST_LAYERS],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct Pages {
    /// Where the run begins, in bytes from the start of the region or layer: a whole number of pages.
    pub from: u64,
    /// The run's length, in bytes: a whole number of pages.
    pub size: u64,
}

#[repr(C)]
pub struct Import {
    pub layer: Name,
    pub from: Path,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Create {
    /// The region's size, in bytes: a whole number of pages.
    pub size: u64,
    /// How many entries of `over` are the layers it lies on, lowest first.
    pub depth: u32,
    pub failure: u32,
    pub over: [Name; MOST_LAYERS],
    pub own: Name,
    pub missing: Name,
    pub region: Region,
}

#[repr(C)]
pub struct Export {
    pub layer: Name,
    pub to: Path,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Map {
    pub region: Name,
    pub into: Name,
    /// Where the region lies in the memory, in bytes from its start: a whole number of pages.
    pub at: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Freeze {
    pub failure: u32,
    pub reserved: u32,
    pub own: Name,
    pub region: Region,
}

#[repr(C)]
pub struct Merge {
    pub failure: u32,
    /// How many entries of `layers` are merged.
    pub count: u32,
    pub layers: [Name; MOST_LAYERS],
    pub as_: Name,
    pub missing: Name,
    pub region: Region,
}

#[repr(C)]
pub struct Written {
    pub region: Name,
    /// The address of the caller's array of `capacity` Pages the runs written are told in.
    pub runs: u64,
    /// How many Pages `runs` has room for (a count of entries).
    pub capacity: u64,
    /// How many Pages the module wrote to `runs` (a count of entries).
    pub count: u64,
    /// The first page to look at, as a page's index in the region (in pages, not bytes), taken down to a multiple of 64.
    pub from: u64,
    /// Where to ask from next, as a page's index in the region (in pages, not bytes); all ones when every page was told.
    pub next: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Read {
    pub region: Name,
    /// Where the read begins, in bytes from the start of the region: a whole number of pages.
    pub from: u64,
    /// How much is read, in bytes: a whole number of pages.
    pub size: u64,
    /// The address of the caller's buffer of `size` bytes the pages are copied to.
    pub buffer: u64,
    /// The address of the caller's array of `capacity` Pages, where the runs read as zeros are named.
    pub zeros: u64,
    /// How many Pages `zeros` has room for (a count of entries, not bytes).
    pub capacity: u64,
    /// How many Pages the module wrote to `zeros` (a count of entries).
    pub count: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Write {
    pub region: Name,
    /// Where the write begins, in bytes from the start of the region: a whole number of pages.
    pub from: u64,
    /// How much is laid, in bytes: a whole number of pages.
    pub size: u64,
    /// The address of the caller's `size` bytes to lay; 0 lays the zero page.
    pub buffer: u64,
    /// How much was laid, in bytes.
    pub written: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Receive {
    pub layer: Name,
    /// The layer's size, in bytes: a whole number of pages.
    pub size: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Holds {
    pub layer: Name,
    /// The address of the caller's array of `capacity` Pages the layer's runs are told in.
    pub runs: u64,
    /// How many Pages `runs` has room for (a count of entries).
    pub capacity: u64,
    /// How many Pages the module wrote to `runs` (a count of entries).
    pub count: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Remove {
    pub region: Name,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Forget {
    pub layer: Name,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Open {
    pub layer: Name,
    /// The layer's size, in bytes: a whole number of pages.
    pub size: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Runs {
    /// The address of the caller's array of `capacity` Pages.
    pub runs: u64,
    /// How many Pages `runs` has room for (a count of entries).
    pub capacity: u64,
    /// How many Pages the module wrote to `runs` (a count of entries).
    pub count: u64,
}

#[repr(C)]
pub struct Release {
    /// The first page to give back, as a page's index in the memory (in pages, not bytes).
    pub first: u64,
    /// How many pages to give back (in pages, not bytes).
    pub count: u64,
    /// How many pages were given back (in pages, not bytes).
    pub released: u64,
}

#[repr(C)]
pub struct PutAway {
    pub into: Path,
    /// The most of machines' memory held in memory, in bytes; all ones for no bound. A keep under two pages is refused.
    pub keep: u64,
    /// What is kept now, in bytes; all ones for no bound.
    pub keeping: u64,
    /// The room left in the file, in bytes.
    pub room: u64,
    pub failure: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct Held {
    /// Machines' memory held in memory, in bytes.
    pub in_memory: u64,
    /// Machines' memory put away in the file, in bytes.
    pub put_away: u64,
    /// The room left in the file, in bytes.
    pub room: u64,
    /// How many layers the module holds (a count).
    pub layers: u64,
    /// How many regions the module holds (a count).
    pub regions: u64,
}

#[repr(C)]
pub struct Listed {
    pub region: Name,
    pub own: Name,
    pub memory: Name,
    /// The region's size, in bytes.
    pub size: u64,
    /// Its own layer's pages in memory, in PAGES (not bytes): times the page size for bytes.
    pub held: u64,
    /// Its own layer's pages put away, in PAGES (not bytes): times the page size for bytes.
    pub away: u64,
    /// 1 when the region's memory is taken (by a vmm or the worker), else 0.
    pub taken: u32,
    /// 1 when any mapping of the region's memory exists, else 0.
    pub mapped: u32,
}

#[repr(C)]
pub struct Regions {
    /// The address of the caller's array of `capacity` Listed.
    pub entries: u64,
    /// How many Listed `entries` has room for (a count of entries).
    pub capacity: u64,
    /// The index of the first region to tell, counted from 0 among all the module holds.
    pub from: u64,
    /// How many Listed the module wrote to `entries` (a count of entries).
    pub count: u64,
    /// How many regions the module holds in all (a count).
    pub total: u64,
}

#[repr(C)]
pub struct Take {
    pub memory: Name,
    /// The memory's size, in bytes, as the module answers it.
    pub size: u64,
    pub failure: u32,
    pub mode: u32,
}

/// Takes a memory open: write() may lay into it until the taker seals it.
pub const TAKE_OPEN: u32 = 1;

nix::ioctl_readwrite!(import, b'x', 1, Import);
nix::ioctl_readwrite!(create, b'x', 2, Create);
nix::ioctl_readwrite!(export, b'x', 3, Export);
nix::ioctl_readwrite!(map, b'x', 4, Map);
nix::ioctl_readwrite!(freeze, b'x', 5, Freeze);
nix::ioctl_readwrite!(written, b'x', 6, Written);
nix::ioctl_readwrite!(receive, b'x', 7, Receive);
nix::ioctl_readwrite!(holds, b'x', 8, Holds);
nix::ioctl_readwrite!(remove, b'x', 9, Remove);
nix::ioctl_readwrite!(forget, b'x', 10, Forget);
nix::ioctl_readwrite!(put_away, b'x', 11, PutAway);
nix::ioctl_readwrite!(held, b'x', 12, Held);
nix::ioctl_readwrite!(merge, b'x', 13, Merge);
nix::ioctl_readwrite!(read, b'x', 14, Read);
nix::ioctl_readwrite!(write, b'x', 15, Write);
nix::ioctl_readwrite!(regions, b'x', 16, Regions);
nix::ioctl_readwrite!(take, b'x', 1, Take);
nix::ioctl_readwrite!(release, b'x', 2, Release);
nix::ioctl_none!(seal, b'x', 3);
nix::ioctl_readwrite!(outgoing, b'x', 1, Open);
nix::ioctl_readwrite!(incoming, b'x', 2, Open);
nix::ioctl_readwrite!(pages, b'x', 3, Runs);
nix::ioctl_none!(finish, b'x', 4);

/// # Safety
/// The type is made only of integers and arrays of them, so that all zeroes is a valid value.
pub unsafe trait Plain: Sized {
    fn zeroed() -> Box<Self> {
        // SAFETY: the trait's contract says all zeroes is a valid value of Self.
        unsafe { Box::<Self>::new_zeroed().assume_init() }
    }
}

macro_rules! plain {
    ($($t:ty),*) => {$(
        // SAFETY: the struct holds only integers and arrays of them.
        unsafe impl Plain for $t {}
    )*};
}

plain!(
    Import, Create, Export, Map, Freeze, Merge, Read, Write, Written, Receive, Holds, Remove,
    Forget, PutAway, Held, Open, Runs, Take, Listed, Regions
);
