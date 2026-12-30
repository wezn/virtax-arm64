const std = @import("std");
const abi = @import("abi.zig");
const kernel = @import("kernel.zig");
const list = @import("list.zig");
const names = @import("names.zig");
const Chain = @import("Chain.zig");
const Layer = @import("Layer.zig");
const Memory = @import("Memory.zig");

const Region = @This();

name: abi.Name,
pages: u64,
chain: *Chain,
written: [*]u64,
writable: [*]u64,
/// The pages the region may map read-only from a layer below its own: set
/// by a read fault that maps one, cleared by the copy-up that gives the page
/// to the own layer, and set for every page at a freeze, whose own pages are
/// then below and may still be mapped. A copy-up zaps the page only where it
/// is set or the fault's own mapping has it: a page only other regions map
/// (machines started from the same point) is mapped nowhere in this one.
below: [*]u64,
words: u64,
table: *kernel.Buckets,
memory: ?*Memory,
pins: u32,
/// 1 while a written() call tells the region's pages: one at a time, since
/// one call clears a page's writable bit only for marks no other call took
/// meanwhile, and a second call taking them in between left a writable PTE
/// unmarked, for a freeze to pass over.
listing: u32,
/// 1 from just before a freeze marks every page mapped below until no fault
/// that loaded the chain before it can still run: a copy-up then keeps the
/// bit it would clear (see clearMappedBelow).
freezing: u32,
/// The write() calls laying into the region now: counted under the module's
/// lock, so that a map, under that lock too, never makes the region part of a
/// memory while one of them lays.
writing: u32,
at: u64,
next: ?*Region,
sibling: ?*Region,

pub var all: ?*Region = null;

const bucket_bits = 8;
pub const buckets = 1 << bucket_bits;

pub fn bucketOfWord(word: u64) u32 {
    return @intCast((word *% 0x9e3779b97f4a7c15) >> (64 - bucket_bits));
}

pub fn bucketOf(index: u64) u32 {
    return bucketOfWord(index / 64);
}

pub fn find(wanted: *const abi.Name) ?*Region {
    return list.find(Region, all, wanted);
}

pub fn create(under: []const *Layer, name: abi.Name, pages: u64) error{OutOfMemory}!*Region {
    const words = (pages + 63) / 64;
    const chain = kernel.heap.make(Chain) orelse return error.OutOfMemory;
    errdefer kernel.heap.free(chain);
    const written = kernel.heap.words(3 * words) orelse return error.OutOfMemory;
    errdefer kernel.heap.free(written);
    const table = kernel.lock.newBuckets(buckets) orelse return error.OutOfMemory;
    errdefer kernel.lock.freeBuckets(table);
    const region = kernel.heap.make(Region) orelse return error.OutOfMemory;
    errdefer kernel.heap.free(region);
    const own = Layer.create(name, .own, .kept, pages) orelse return error.OutOfMemory;
    chain.depth = @intCast(under.len + 1);
    @memcpy(chain.layers[0..under.len], under);
    chain.layers[under.len] = own;
    for (chain.layers[0..chain.depth]) |layer| {
        layer.under += 1;
        layer.hold();
    }
    region.* = .{
        .name = names.freshRegion(),
        .pages = pages,
        .chain = chain,
        .written = written,
        .writable = written + words,
        .below = written + 2 * words,
        .words = words,
        .table = table,
        .memory = null,
        .pins = 0,
        .listing = 0,
        .freezing = 0,
        .writing = 0,
        .at = 0,
        .next = all,
        .sibling = null,
    };
    all = region;
    return region;
}

pub fn destroy(region: *Region) void {
    const chain = region.chain;
    const own = chain.top();
    for (chain.layers[0..chain.depth]) |layer| {
        layer.under -= 1;
        layer.putLater();
    }
    own.unlistLater();
    kernel.heap.free(chain);
    kernel.lock.freeBuckets(region.table);
    kernel.heap.free(region.written);
    kernel.heap.free(region);
}

pub fn unlist(region: *Region) void {
    list.unlink(Region, "next", &all, region);
}

pub fn firstPage(region: *const Region) u64 {
    return region.at / kernel.page_size;
}

pub fn describe(region: *const Region, into: *abi.Region) void {
    const chain = region.chain;
    @memset(std.mem.asBytes(into), 0);
    into.name = region.name;
    into.size = region.pages * kernel.page_size;
    into.depth = chain.depth;
    for (chain.layers[0..chain.depth], 0..) |layer, index| {
        into.chain[index] = .{ .name = layer.name, .is = layer.is, .reserved = 0 };
    }
}

/// Unmaps pages of the region everywhere. Called with the bucket of every
/// page it unmaps held: a fault that copies a page up asks, under that bucket,
/// whether the page below is still mapped, and the kernel counts a page
/// unmapped before the processors are told to let go of it.
pub fn zap(region: *const Region, first: u64, count: u64) void {
    if (region.memory) |memory| kernel.inode.zap(memory.inode, region.firstPage() + first, count);
}

/// Held while pages are laid into the region without the module's lock: a
/// pinned region is not removed.
pub fn pin(region: *Region) void {
    _ = @atomicRmw(u32, &region.pins, .Add, 1, .acq_rel);
}

pub fn unpin(region: *Region) void {
    _ = @atomicRmw(u32, &region.pins, .Sub, 1, .acq_rel);
}

/// Waits until no other written() call tells the region's pages, with no
/// lock held: a fault never waits for it.
pub fn beginListing(region: *Region) void {
    while (@cmpxchgWeak(u32, &region.listing, 0, 1, .acquire, .monotonic) != null) kernel.nap();
}

pub fn endListing(region: *Region) void {
    @atomicStore(u32, &region.listing, 0, .release);
}

pub fn beginWriting(region: *Region) void {
    _ = @atomicRmw(u32, &region.writing, .Add, 1, .acq_rel);
}

pub fn endWriting(region: *Region) void {
    _ = @atomicRmw(u32, &region.writing, .Sub, 1, .acq_rel);
}

pub fn isWritten(region: *Region) bool {
    return @atomicLoad(u32, &region.writing, .acquire) != 0;
}

pub fn isPinned(region: *Region) bool {
    return @atomicLoad(u32, &region.pins, .acquire) != 0;
}

/// Write-protects and cleans pages of the region, with no bucket held.
/// Without memory to clean them with, it unmaps them instead, a group of 64
/// at a time under its bucket, as every unmap is.
pub fn protect(region: *const Region, first: u64, count: u64) void {
    const memory = region.memory orelse return;
    if (kernel.inode.protect(memory.inode, region.firstPage() + first, count)) return;
    var at = first;
    while (at < first + count) {
        const end = @min(first + count, (at | 63) + 1);
        const bucket = bucketOf(at);
        kernel.lock.holdBucket(region.table, bucket);
        region.zap(at, end - at);
        kernel.lock.releaseBucket(region.table, bucket);
        at = end;
    }
}

pub fn markMappedBelow(region: *Region, index: u64) void {
    const bit = @as(u64, 1) << @intCast(index % 64);
    if (@atomicLoad(u64, &region.below[index / 64], .monotonic) & bit != 0) return;
    _ = @atomicRmw(u64, &region.below[index / 64], .Or, bit, .monotonic);
}

/// Called under the page's bucket, by a copy-up into the own layer of the
/// chain the fault loaded. While a freeze is under way that chain may be the
/// one before it, whose own layer is below from the freeze on, with the page
/// mapped where this fault maps it: the bit is then set again. The freeze
/// raises `freezing` and makes it seen (a full barrier) before it marks the
/// words, and this clears the bit and makes that seen (a full barrier)
/// before it reads `freezing`: either it reads 1 and sets the bit again, or
/// the freeze's marking of the word comes after its clear. Bits only ever
/// err toward a zap more, and that only for a page copied up during the
/// freeze into the new own layer, which no copy-up displaces before the
/// next freeze marks every page again.
pub fn clearMappedBelow(region: *Region, index: u64) void {
    const bit = @as(u64, 1) << @intCast(index % 64);
    if (@atomicLoad(u64, &region.below[index / 64], .monotonic) & bit == 0) return;
    _ = @atomicRmw(u64, &region.below[index / 64], .And, ~bit, .monotonic);
    kernel.fullBarrier();
    if (@atomicLoad(u32, &region.freezing, .monotonic) != 0)
        _ = @atomicRmw(u64, &region.below[index / 64], .Or, bit, .monotonic);
}

pub fn mayMapBelow(region: *const Region, index: u64) bool {
    const bit = @as(u64, 1) << @intCast(index % 64);
    return @atomicLoad(u64, &region.below[index / 64], .monotonic) & bit != 0;
}

/// At a freeze: the own layer's pages are below from now on, and may be
/// mapped anywhere the region is, writable too until the protect reaches
/// them. Faults in flight set and clear bits of the same words as this
/// marks them, so each word is stored atomically: an or or an and of a
/// fault lands wholly before or wholly after the store, never inside it.
pub fn markAllMappedBelow(region: *Region) void {
    for (region.below[0..region.words]) |*word| @atomicStore(u64, word, ~@as(u64, 0), .monotonic);
}

/// Marks a page given back as written, so that `written` tells it: what the
/// machine sees there changed to what the layers below have, or zeros, and
/// whoever reads the region in rounds must read it again. It is mapped
/// nowhere afterwards, so it is not writable.
pub fn markReleased(region: *Region, index: u64) void {
    const bit = @as(u64, 1) << @intCast(index % 64);
    _ = @atomicRmw(u64, &region.written[index / 64], .Or, bit, .monotonic);
    _ = @atomicRmw(u64, &region.writable[index / 64], .And, ~bit, .monotonic);
}

pub fn markWritten(region: *Region, index: u64) void {
    const bit = @as(u64, 1) << @intCast(index % 64);
    _ = @atomicRmw(u64, &region.written[index / 64], .Or, bit, .monotonic);
    _ = @atomicRmw(u64, &region.writable[index / 64], .Or, bit, .monotonic);
}
