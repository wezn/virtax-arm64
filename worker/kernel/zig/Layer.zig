const abi = @import("abi.zig");
const kernel = @import("kernel.zig");
const list = @import("list.zig");
const Away = @import("Away.zig");

const Layer = @This();

pub const Origin = enum { file, received, kept };
pub const Error = error{ OutOfMemory, Unreadable };

name: abi.Name,
is: abi.Is,
origin: Origin,
store: *kernel.Store,
file: ?*kernel.File,
pages: u64,
whole: bool,
filling: bool,
/// How many merges are bringing back this layer's pages and will make them
/// one layer: eviction leaves its pages for them meanwhile.
merging: u32,
listed: bool,
touched: [*]u64,
under: u32,
refs: u32,
next: ?*Layer,
/// The next layer to be freed once the module's lock is released, while
/// this one waits for it in `gone` ([`putLater`]).
after: ?*Layer,

pub var all: ?*Layer = null;

/// The layers whose last reference was dropped under the module's lock,
/// to be freed once it is released: freeing a layer frees every page it
/// holds, which takes as long as the layer is large, and no other machine's
/// work waits on the module's lock for that. Only touched under the lock.
var gone: ?*Layer = null;

pub fn find(wanted: *const abi.Name) ?*Layer {
    return list.find(Layer, all, wanted);
}

pub fn create(name: abi.Name, is: abi.Is, origin: Origin, pages: u64) ?*Layer {
    const layer = make(name, is, origin, pages) orelse return null;
    layer.enlist();
    return layer;
}

/// A layer no one else can find until it is listed ([`enlist`]), for a merge
/// to fill with the module's lock not held. Freed by its one reference's
/// [`put`] if it never is.
pub fn make(name: abi.Name, is: abi.Is, origin: Origin, pages: u64) ?*Layer {
    const layer = kernel.heap.make(Layer) orelse return null;
    const touched = kernel.heap.words(@max(1, (pages + 63) / 64)) orelse {
        kernel.heap.free(layer);
        return null;
    };
    layer.* = .{
        .name = name,
        .is = is,
        .origin = origin,
        .store = kernel.store.new() orelse {
            kernel.heap.free(touched);
            kernel.heap.free(layer);
            return null;
        },
        .file = null,
        .pages = pages,
        .whole = origin != .received,
        .filling = false,
        .merging = 0,
        .listed = false,
        .touched = touched,
        .under = 0,
        .refs = 1,
        .next = null,
        .after = null,
    };
    return layer;
}

/// Under the module's lock: the layer found by its name from here on.
pub fn enlist(layer: *Layer) void {
    layer.next = all;
    all = layer;
    @atomicStore(bool, &layer.listed, true, .release);
}

pub fn hold(layer: *Layer) void {
    _ = @atomicRmw(u32, &layer.refs, .Add, 1, .monotonic);
}

pub fn put(layer: *Layer) void {
    if (@atomicRmw(u32, &layer.refs, .Sub, 1, .acq_rel) != 1) return;
    layer.free();
}

fn free(layer: *Layer) void {
    kernel.store.free(layer.store);
    if (layer.file) |file| kernel.file.close(file);
    kernel.heap.free(layer.touched);
    kernel.heap.free(layer);
}

pub fn unlist(layer: *Layer) void {
    list.unlink(Layer, "next", &all, layer);
    @atomicStore(bool, &layer.listed, false, .release);
    Away.unlisted(layer);
    layer.put();
}

/// As [`unlist`], under the module's lock, its last reference dropped only
/// once the lock is released.
pub fn unlistLater(layer: *Layer) void {
    list.unlink(Layer, "next", &all, layer);
    @atomicStore(bool, &layer.listed, false, .release);
    Away.unlisted(layer);
    layer.putLater();
}

/// Drops a reference to `layer` under the module's lock: the last one
/// leaves it in `gone`, to be freed by [`freeGone`] once the lock is
/// released ([`takeGone`]).
pub fn putLater(layer: *Layer) void {
    if (@atomicRmw(u32, &layer.refs, .Sub, 1, .acq_rel) != 1) return;
    layer.after = gone;
    gone = layer;
}

/// The layers left to be freed, taken under the lock.
pub fn takeGone() ?*Layer {
    const taken = gone;
    gone = null;
    return taken;
}

/// Frees the layers taken, with the module's lock not held.
pub fn freeGone(first: ?*Layer) void {
    var at = first;
    while (at) |layer| {
        at = layer.after;
        layer.free();
    }
}

pub fn isListed(layer: *const Layer) bool {
    return @atomicLoad(bool, &layer.listed, .acquire);
}

pub fn touch(layer: *Layer, index: u64) void {
    if (index >= layer.pages) return;
    const bit = @as(u64, 1) << @intCast(index % 64);
    if (@atomicLoad(u64, &layer.touched[index / 64], .monotonic) & bit != 0) return;
    _ = @atomicRmw(u64, &layer.touched[index / 64], .Or, bit, .monotonic);
}

pub fn isTouched(layer: *const Layer, index: u64) bool {
    if (index >= layer.pages) return false;
    const bit = @as(u64, 1) << @intCast(index % 64);
    return @atomicLoad(u64, &layer.touched[index / 64], .monotonic) & bit != 0;
}

pub fn untouch(layer: *Layer, index: u64) bool {
    if (index >= layer.pages) return false;
    const bit = @as(u64, 1) << @intCast(index % 64);
    return @atomicRmw(u64, &layer.touched[index / 64], .And, ~bit, .monotonic) & bit != 0;
}

pub fn isWhole(layer: *const Layer) bool {
    return @atomicLoad(bool, &layer.whole, .acquire);
}

pub fn markWhole(layer: *Layer) void {
    @atomicStore(bool, &layer.whole, true, .release);
}

pub fn keep(layer: *Layer, index: u64, page: *kernel.Page) Error!?*kernel.Page {
    var failed: c_int = 0;
    const found = kernel.store.offer(layer.store, index, page, &failed);
    if (found != page) kernel.page.put(page);
    if (failed != 0) return error.OutOfMemory;
    layer.touch(index);
    return found;
}

pub fn lookup(layer: *Layer, index: u64) Error!?*kernel.Page {
    const found = switch (layer.origin) {
        .file => try layer.fromFile(index),
        .received, .kept => try layer.fromStore(index),
    };
    if (found != null) layer.touch(index);
    return found;
}

fn fromStore(layer: *Layer, index: u64) Error!?*kernel.Page {
    if (index >= layer.pages) return null;
    return layer.storePage(index);
}

/// The page the layer's store has at `index`, brought back if it is put
/// away; null when it has none. A page brought back or put away again while
/// it was being read is looked for again: an entry that changed is no proof
/// that the layer has no page there.
pub fn storePage(layer: *Layer, index: u64) Error!?*kernel.Page {
    while (true) {
        var entry: u64 = 0;
        if (kernel.store.look(layer.store, index, &entry)) |page| return page;
        if (layer.is != .own) kernel.hooks.holdLooked();
        if (Away.slotOf(entry) == 0) return null;
        if (try Away.bring(layer, index, entry)) |page| return page;
    }
}

fn fromFile(layer: *Layer, index: u64) Error!?*kernel.Page {
    if (index >= layer.pages) return null;
    if (kernel.store.get(layer.store, index)) |page| return page;
    if (kernel.store.isAbsent(layer.store, index)) return null;
    const page = kernel.page.new() orelse return error.OutOfMemory;
    const read = kernel.file.readPage(layer.file.?, index, page);
    if (read <= 0) {
        kernel.page.put(page);
        if (read < 0) return error.Unreadable;
        kernel.store.markAbsent(layer.store, index);
        return null;
    }
    return layer.keep(index, page);
}
