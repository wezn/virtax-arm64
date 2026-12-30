const abi = @import("abi.zig");
const kernel = @import("kernel.zig");
const names = @import("names.zig");
const runs = @import("runs.zig");
const Away = @import("Away.zig");
const Layer = @import("Layer.zig");

const E = kernel.E;

export fn virtax_storage_open(name: *const abi.Name, incoming: bool, layer: **Layer, size: *u64) callconv(.c) c_int {
    kernel.lock.hold();
    defer kernel.lock.release();
    if (!names.isValid(name)) return -E.INVAL;
    const found = Layer.find(name) orelse return @backingInt(abi.Failure.no_such_layer);
    if (incoming) {
        if (found.origin != .received or found.isWhole()) return -E.PERM;
        if (@cmpxchgStrong(bool, &found.filling, false, true, .acq_rel, .monotonic) != null) return -E.BUSY;
    } else {
        if (found.is == .own) return @backingInt(abi.Failure.not_shared);
        if (!found.isWhole()) return -E.BUSY;
    }
    found.hold();
    layer.* = found;
    size.* = found.pages * kernel.page_size;
    return 0;
}

export fn virtax_storage_close(layer: *Layer, incoming: bool) callconv(.c) void {
    if (incoming) @atomicStore(bool, &layer.filling, false, .release);
    layer.put();
}

export fn virtax_storage_runs(layer: *Layer, to: u64, capacity: u64, count: *u64) callconv(.c) c_int {
    return runs.ofLayer(layer, to, capacity, count);
}

export fn virtax_storage_page(layer: *Layer, index: u64, bounce: *kernel.Page) callconv(.c) ?*kernel.Page {
    if (index >= layer.pages) return null;
    if (kernel.store.read(layer.store, index, bounce)) |page| return page;
    const file = layer.file orelse return null;
    if (kernel.store.isAbsent(layer.store, index)) return null;
    return if (kernel.file.readPage(file, index, bounce) > 0) bounce else null;
}

/// The pages `first` to `first + count` of the layer (at most a run's), each
/// in `pages[i]`: a page put away is read by runs of consecutive slots in
/// one read where it can (Away.readAway), into its bounce; any other as
/// `virtax_storage_page` reads it, NULL where the layer has none.
/// What reading a run keeps while it reads (about 2 KiB): on the heap, as the
/// read goes on through the file system and the block layer on this stack.
const Listed = struct {
    indices: [Away.run_pages]u64,
    /// Each page's entry, as the store says it (kernel.store.entry).
    slots: [Away.run_pages]u64,
    into: [Away.run_pages]*kernel.Page,
    done: [Away.run_pages]bool,
    at: [Away.run_pages]usize,
    read: [Away.run_pages]bool,
};

export fn virtax_storage_pages(layer: *Layer, first: u64, count: u64, bounces: [*]*kernel.Page, pages: [*]?*kernel.Page) callconv(.c) void {
    const many: usize = @intCast(@min(count, Away.run_pages));
    const scratch = kernel.heap.make(Listed) orelse {
        for (0..many) |offset| pages[offset] = virtax_storage_page(layer, first + offset, bounces[offset]);
        return;
    };
    defer kernel.heap.free(scratch);
    const indices = &scratch.indices;
    const slots = &scratch.slots;
    const into = &scratch.into;
    const done = &scratch.done;
    const at = &scratch.at;
    const read = &scratch.read;
    read.* = @splat(false);
    var listed: usize = 0;
    for (0..many) |offset| {
        const index = first + offset;
        if (index >= layer.pages) continue;
        var entry: u64 = 0;
        if (kernel.store.look(layer.store, index, &entry) != null) continue;
        if (Away.slotOf(entry) == 0) continue;
        indices[listed] = index;
        slots[listed] = entry;
        into[listed] = bounces[offset];
        done[listed] = false;
        at[listed] = offset;
        listed += 1;
    }
    if (listed >= 2) kernel.away.holdListed();
    if (listed >= 2) Away.readAway(layer.store, indices[0..listed], slots[0..listed], into[0..listed], done[0..listed]);
    for (done[0..listed], at[0..listed]) |was, offset| read[offset] = was;
    for (0..many) |offset| {
        pages[offset] = if (read[offset]) bounces[offset] else virtax_storage_page(layer, first + offset, bounces[offset]);
    }
}

/// The pages `first` on of a layer being handed in, at most `count` and
/// none past its end (`ready` says how many), for a write to copy its bytes
/// into: the page the layer has there already (`fresh[i]` false), or a new
/// page of zeros not yet in the layer (`fresh[i]` true), with room made for
/// all the new ones at once. Nothing is laid into the layer yet.
/// Fresh pages for the next run of a write, each to be filled with the
/// caller's bytes and then laid in place of whatever the layer has there
/// (`virtax_storage_lay`): a page of a layer being handed in is never
/// written in place, since the away thread may put it away meanwhile, as it
/// puts away any page. Room is made first for the pages the layer does not
/// hold now, as a fault makes it, waiting as long as the away thread can
/// make it: -ENOSPC only when keep is reached and the put-away file is full
/// as well. -EFBIG for a write past the end of the layer.
export fn virtax_storage_ready(layer: *Layer, first: u64, count: u64, pages: [*]*kernel.Page, fresh: [*]bool, ready: *u64) callconv(.c) c_int {
    if (first >= layer.pages) return -E.FBIG;
    const many = @min(count, layer.pages - first);
    var need: u64 = 0;
    for (0..many) |at| {
        if (kernel.store.get(layer.store, first + at) == null) need += 1;
    }
    if (need != 0 and Away.limited()) {
        const room = Away.handInRoom(need);
        if (room != 0) return room;
    }
    for (0..many) |at| {
        pages[at] = kernel.page.new() orelse {
            for (0..at) |made| kernel.page.put(pages[made]);
            return -E.NOMEM;
        };
        fresh[at] = true;
    }
    ready.* = many;
    return 0;
}

/// Lays the new pages of a write, its bytes copied in, into the layer in
/// one pass (`kernel.store.lay`): those laid become the layer's and are
/// marked touched; the rest stay the caller's to free.
export fn virtax_storage_lay(layer: *Layer, first: u64, count: u64, pages: [*]*kernel.Page, fresh: [*]bool, offset: u64, bytes: u64, laid: *u64) callconv(.c) c_int {
    const answer = kernel.store.lay(layer.store, first, count, pages, fresh, offset, bytes, laid);
    for (0..laid.*) |at| layer.touch(first + at);
    return answer;
}

export fn virtax_storage_finish(layer: *Layer) callconv(.c) void {
    layer.markWhole();
}
