const std = @import("std");
const abi = @import("abi.zig");
const kernel = @import("kernel.zig");
const Chain = @import("Chain.zig");
const Layer = @import("Layer.zig");
const Region = @import("Region.zig");

const E = kernel.E;
const page_size = kernel.page_size;
const no_limit = std.math.maxInt(u64);

var file: ?*kernel.File = null;
var reader: ?*kernel.File = null;
var path: abi.Path = std.mem.zeroes(abi.Path);
var slots: u64 = 0;
var states: ?[*]u64 = null;
/// The reads of the file and its slots' states on their way with the
/// module's lock not held (readAway, a bring, virtax_away_read): `close` lets go of the files
/// and the states only once none is left. A reader counts itself before it
/// looks at them, and `close` clears them before it looks at the count, both
/// in one order every processor sees, so that one of them sees the other.
var reading: u64 = 0;
var used: u64 = 0;
var flushing: u64 = 0;
/// A slot of a batch not yet written back: the store and index its page
/// came from, holding the store's memory (not its layer), when the page was
/// put away in it; the page itself is kept by slot until the batch is
/// written back. A layer removed meanwhile empties its store at once.
const Entry = struct {
    slot: u64,
    store: ?*kernel.Store = null,
    index: u64 = 0,
};

var pending: [batch]Entry = undefined;
var pending_len: u64 = 0;
var draining: [batch]Entry = undefined;
var sorted: [batch]u64 = undefined;
/// When a batch's write-back last failed: eviction rests a second after it.
var failed_at: u64 = 0;
const rest_ms = 1000;
var draining_len: u64 = 0;
var first_slots: [batch]u64 = undefined;
var last_slots: [batch]u64 = undefined;
var ranges: u64 = 0;
var drain_active = false;
var hint: u64 = 0;
var begun: u64 = 0;
var last_evicted: u64 = 0;
var ended: u64 = 0;
var keep: u64 = no_limit;
/// The first failure the draining batch's write-back was started with
/// (kernel.file.start), 0 when none: it fails the batch as a failed
/// write-back does.
var started: c_int = 0;
/// Whether the next batch to finish is failed with the one before it: that
/// batch's failure was told while this one's pages were already written to
/// the file, where the host's own write-back may have taken them, so that
/// the failure may be theirs. Told once, with the batch that learned of it.
var failed_with_last = false;

var cursor: ?*Layer = null;
var hand: u64 = 0;
var pass_began: u64 = 0;

const settle_ms = 500;

/// What one try to put pages away came to: some put away; none to put away
/// now; none until the lap settles; the batch or the page-cache bound full,
/// so it must drain first; or no slot left in the file at all.
const Evicted = enum { one, none, later, full, no_room };

const most_sharing = 256;
/// The regions that share the layer being put away, and the pages of the run
/// being put away: evictOne's, and only ever used under the module's lock,
/// which every caller of evictOne holds (makeRoom, virtax_away_work). They
/// are not on the stack, since a fault may reach them deep in a system
/// call's own stack.
var shared_by: [most_sharing]*Region = undefined;
var run: [run_pages]*kernel.Page = undefined;
const bound = 2048;
const batch = bound / 2;

/// A page put away is an entry of its store (kernel.store.entry): its slot
/// plus one in the low bits, and above them the writing it was put away in,
/// one more for each page put away, so that an entry seen before a read and
/// seen again after it says whether what was read is that very writing.
const slot_bits = 32;
const slot_mask: u64 = (@as(u64, 1) << slot_bits) - 1;
/// The writing takes every bit an entry has left: an xarray value holds 63.
const writing_mask: u64 = (@as(u64, 1) << (63 - slot_bits)) - 1;
/// The most slots a file has: a slot plus one must fit its bits (16 TiB of
/// pages); a larger file has its first so many used.
const most_slots: u64 = slot_mask;

/// The slot plus one an entry is put away in.
pub fn slotOf(entry: u64) u64 {
    return entry & slot_mask;
}

fn beginReading() void {
    _ = @atomicRmw(u64, &reading, .Add, 1, .seq_cst);
}

fn endReading() void {
    _ = @atomicRmw(u64, &reading, .Sub, 1, .seq_cst);
}

/// The file to read written-back slots from: its O_DIRECT opening when it
/// has one. Read only between beginReading and endReading.
fn readingFrom() ?*kernel.File {
    return @atomicLoad(?*kernel.File, &reader, .seq_cst) orelse @atomicLoad(?*kernel.File, &file, .seq_cst);
}

fn keeping() u64 {
    return @atomicLoad(u64, &keep, .acquire);
}

pub fn limited() bool {
    return keeping() != no_limit;
}

fn margin(limit: u64) u64 {
    return @max(limit / 64, 2048);
}

pub fn usedPages() u64 {
    return @atomicLoad(u64, &used, .acquire);
}

fn flushingPages() u64 {
    return @atomicLoad(u64, &flushing, .acquire);
}

pub fn roomPages() u64 {
    return slots -| (usedPages() + flushingPages());
}

fn inMemory() u64 {
    return kernel.away.held() + flushingPages();
}

const State = enum(u2) {
    free = 0,
    used = 1,
    unflushed = 2,
    abandoned = 3,
};

const per_word = 32;
const evens: u64 = 0x5555_5555_5555_5555;

fn stateWords(count: u64) u64 {
    return @max(1, (count + per_word - 1) / per_word);
}

fn shiftOf(slot: u64) u6 {
    return @intCast((slot % per_word) * 2);
}

/// Reads the pages of `store` at `indices`, put away as `from_entries` say
/// (the store's entries for them, kernel.store.entry), each run of
/// consecutive slots in one read into `into`, where every slot of the run is
/// written back; `done[i]` says which pages were read so. A slot not yet
/// written back is left for the caller (its page may be kept, or in the page
/// cache), as is a run of one, and a page whose entry is not the same
/// writing after the read: brought back meanwhile, or put away again, maybe
/// in the same slot, whose bytes the read may then not have.
pub fn readAway(store: *kernel.Store, indices: []const u64, from_entries: []const u64, into: []*kernel.Page, done: []bool) void {
    beginReading();
    defer endReading();
    const from = readingFrom() orelse return;
    var at: usize = 0;
    while (at < indices.len) {
        const first = slotOf(from_entries[at]);
        var length: usize = 1;
        while (at + length < indices.len and length < run_pages and slotOf(from_entries[at + length]) == first + length) length += 1;
        if (length >= 2 and writtenBack(first - 1, length) and slowed() and kernel.file.readRun(from, first - 1, into[at..].ptr, @intCast(length)) == 0) {
            kernel.away.holdJudged();
            for (at..at + length) |k| done[k] = kernel.store.entry(store, indices[k]) == from_entries[k];
        }
        at += length;
    }
}

/// The module's tests' hold of an unlocked read (hold_reads); true.
fn slowed() bool {
    kernel.away.holdRead();
    return true;
}

fn writtenBack(first: u64, count: usize) bool {
    for (0..count) |offset| {
        if (stateOf(first + offset) != .used) return false;
    }
    return true;
}

/// The state of `slot`, free past the file's slots. A read that loaded its
/// entry before `order` put another file in place may ask with the old
/// file's slot, past the end of the new, smaller map: `order` stores the
/// new count before the new map, and this loads the map before the count,
/// so a read that finds the new map bounds by the new count.
fn stateOf(slot: u64) State {
    const map = @atomicLoad(?[*]u64, &states, .seq_cst) orelse return .free;
    if (slot >= @atomicLoad(u64, &slots, .seq_cst)) return .free;
    return @fromBackingInt(@intCast(@as(u2, @truncate(@atomicLoad(u64, &map[slot / per_word], .acquire) >> shiftOf(slot)))));
}

fn change(slot: u64, from: State, to: State) bool {
    const map = @atomicLoad(?[*]u64, &states, .seq_cst) orelse return false;
    if (slot >= @atomicLoad(u64, &slots, .seq_cst)) return false;
    const shift = shiftOf(slot);
    const field = @as(u64, 3) << shift;
    var word = @atomicLoad(u64, &map[slot / per_word], .acquire);
    while (true) {
        if ((word & field) >> shift != @backingInt(from)) return false;
        const changed = (word & ~field) | (@as(u64, @backingInt(to)) << shift);
        word = @cmpxchgWeak(u64, &map[slot / per_word], word, changed, .acq_rel, .acquire) orelse return true;
    }
}

fn takeSlot() ?u64 {
    const words = (slots + per_word - 1) / per_word;
    const map = states orelse return null;
    if (words == 0) return null;
    const steered: u64 = kernel.away.steered();
    if (steered != 0 and steered - 1 < slots and change(steered - 1, .free, .unflushed)) {
        _ = @atomicRmw(u64, &flushing, .Add, 1, .acq_rel);
        return steered - 1;
    }
    var visited: u64 = 0;
    var word = @atomicLoad(u64, &hint, .monotonic) % words;
    while (visited < words) : (visited += 1) {
        var fields = @atomicLoad(u64, &map[word], .monotonic);
        while (true) {
            const empty = ~(fields | (fields >> 1)) & evens;
            if (empty == 0) break;
            const shift: u6 = @intCast(@ctz(empty));
            const taken = fields | (@as(u64, @backingInt(State.unflushed)) << shift);
            if (@cmpxchgWeak(u64, &map[word], fields, taken, .acq_rel, .monotonic)) |now| {
                fields = now;
                continue;
            }
            _ = @atomicRmw(u64, &flushing, .Add, 1, .acq_rel);
            @atomicStore(u64, &hint, word, .monotonic);
            return word * per_word + shift / 2;
        }
        word = (word + 1) % words;
    }
    return null;
}

export fn virtax_away_free_slot(slot: u64) callconv(.c) void {
    if (slot >= slots) return;
    // A batch's drain may turn the slot from unflushed into used between the
    // two tries: then neither takes, and the slot would stay used for good,
    // counted as put away with nothing in it. Try again until one does.
    while (true) {
        if (change(slot, .used, .free)) {
            _ = @atomicRmw(u64, &used, .Sub, 1, .acq_rel);
            kernel.away.freed();
            return;
        }
        if (change(slot, .unflushed, .abandoned)) return;
        switch (stateOf(slot)) {
            .used, .unflushed => continue,
            .free, .abandoned => return,
        }
    }
}

fn drained(slot: u64) bool {
    if (change(slot, .unflushed, .used)) {
        _ = @atomicRmw(u64, &used, .Add, 1, .acq_rel);
        _ = @atomicRmw(u64, &flushing, .Sub, 1, .acq_rel);
        return false;
    }
    if (change(slot, .abandoned, .free)) {
        _ = @atomicRmw(u64, &flushing, .Sub, 1, .acq_rel);
        return true;
    }
    return false;
}

fn lessSlot(_: void, a: u64, b: u64) bool {
    return a < b;
}

fn launch() void {
    kernel.lock.hold();
    // Under the lock: `order` changes the file only under it, and only once
    // no batch is on its way, as this one is from here (drain_active).
    const target = file orelse {
        kernel.lock.release();
        return;
    };
    const count = pending_len;
    @memcpy(draining[0..count], pending[0..count]);
    for (draining[0..count], sorted[0..count]) |entry, *slot| slot.* = entry.slot;
    pending_len = 0;
    draining_len = count;
    drain_active = count != 0;
    kernel.lock.release();
    ranges = 0;
    if (count == 0) return;
    const launched = sorted[0..count];
    // A heap sort, in place: it holds no cache on the stack, and the slots
    // are plain numbers, so whether equal ones keep their order is no matter.
    std.sort.heap(u64, launched, {}, lessSlot);
    var first = launched[0];
    var last = first;
    for (launched[1..]) |slot| {
        if (slot <= last + 1) {
            last = @max(last, slot);
            continue;
        }
        first_slots[ranges] = first;
        last_slots[ranges] = last;
        ranges += 1;
        first = slot;
        last = slot;
    }
    first_slots[ranges] = first;
    last_slots[ranges] = last;
    ranges += 1;
    started = 0;
    for (first_slots[0..ranges], last_slots[0..ranges]) |from, to| {
        const answer = kernel.file.start(target, from, to);
        if (answer < 0 and started == 0) started = answer;
    }
}

/// Lets go of what a batch's entry keeps: its page and its layer.
fn release(entry: Entry) void {
    if (kernel.away.keptTake(entry.slot)) |page| kernel.page.put(page);
    if (entry.store) |store| kernel.store.put(store);
}

/// A slot of a batch whose write-back failed is free again, used by nothing.
fn undone(slot: u64) void {
    if (change(slot, .unflushed, .free) or change(slot, .abandoned, .free)) {
        _ = @atomicRmw(u64, &flushing, .Sub, 1, .acq_rel);
    }
}

/// Waits for the draining batch's write-back. Written: its kept pages are
/// dropped and its slots are used. Failed: each kept page goes back into
/// its layer in place of its slot, while it is still kept (so that a slot
/// read meanwhile is copied from it, never from the file), and the slots are
/// free again: nothing is lost, the module says so, and eviction rests. A
/// slot whose page was not put back is given back by whoever changed its
/// entry, never by the batch as well.
///
/// Whether it failed is the writing file's own cursor's to say, asked once
/// every run is waited for: whatever else reads the file meanwhile (the
/// direct reader of a bring, which clears the mapping's flags) cannot take
/// the failure from it. The cursor says that some write-back failed since it
/// was last asked, not whose: one of the next batch, written to the file
/// already, may have been written back by the host and failed before this
/// one asks, so that batch is failed too, told with this one.
fn finish() void {
    const target = file orelse return;
    if (draining_len == 0) return;
    kernel.away.holdWriteback();
    for (first_slots[0..ranges], last_slots[0..ranges]) |from, to| kernel.file.finish(target, from, to);
    const own = kernel.file.writtenBack(target);
    var failure: c_int = if (started < 0) started else own;
    if (failure == 0 and kernel.away.failWriteback()) failure = -E.IO;
    const told_before = failure == 0 and failed_with_last;
    if (told_before) failure = -E.IO;
    kernel.lock.hold();
    // Under the lock, as `evict` adds to the next batch under it: a page
    // written to the file once the failure was learned of cannot be its.
    const with_next = own < 0 and pending_len != 0;
    failed_with_last = with_next;
    if (failure != 0) {
        var restored: u64 = 0;
        for (draining[0..draining_len]) |entry| {
            // The batch gives a slot back itself only where it put the page
            // back, or where no layer ever named the slot. Anywhere else
            // whoever changed the entry since gives it back (a bring, a
            // take, a write, or the walk of a layer being emptied, which
            // may not have reached it yet), and the slot is left to them as
            // a slot written back is.
            var put_back = entry.store == null;
            if (entry.store) |store| {
                if (kernel.away.keptGet(entry.slot)) |page| {
                    if (kernel.store.restore(store, entry.index, entry.slot, page)) {
                        restored += 1;
                        put_back = true;
                    } else {
                        kernel.page.put(page);
                    }
                }
            }
            if (kernel.away.keptTake(entry.slot)) |page| kernel.page.put(page);
            if (put_back) {
                undone(entry.slot);
            } else {
                _ = drained(entry.slot);
            }
        }
        if (!told_before) kernel.away.reportFailed(failure, draining_len, restored, with_next);
        failed_at = kernel.away.now();
    } else {
        for (draining[0..draining_len]) |entry| {
            if (kernel.away.keptTake(entry.slot)) |page| kernel.page.put(page);
            _ = drained(entry.slot);
        }
    }
    for (draining[0..draining_len]) |entry| {
        if (entry.store) |store| kernel.store.put(store);
    }
    draining_len = 0;
    kernel.file.tidy(target, pending_len);
    ranges = 0;
    drain_active = false;
    kernel.lock.release();
    kernel.away.freed();
}

fn drain() void {
    finish();
    launch();
    finish();
}

export fn virtax_away_flush() callconv(.c) void {
    drain();
}

export fn virtax_away_listed() callconv(.c) bool {
    return @atomicLoad(u64, &pending_len, .acquire) != 0 or @atomicLoad(u64, &draining_len, .acquire) != 0;
}

export fn virtax_away_read(slot: u64, into: *kernel.Page) callconv(.c) c_int {
    if (kernel.away.failRead()) return -E.IO;
    if (kernel.away.keptCopy(slot, into)) return 0;
    beginReading();
    defer endReading();
    const cached = switch (stateOf(slot)) {
        .unflushed, .abandoned => true,
        .free, .used => false,
    };
    const from = (if (cached) @atomicLoad(?*kernel.File, &file, .seq_cst) else readingFrom()) orelse return -E.IO;
    kernel.away.holdRead();
    return kernel.file.readAt(from, slot, into);
}

/// Brings back one page put away as `entry` says. Null when the entry is
/// no longer that writing (brought back or put away again meanwhile), for
/// the caller to look again.
fn bringOne(layer: *Layer, index: u64, entry: u64) Layer.Error!?*kernel.Page {
    const slot = slotOf(entry) - 1;
    const page = kernel.page.new() orelse return error.OutOfMemory;
    if (virtax_away_read(slot, page) != 0) {
        kernel.page.put(page);
        if (kernel.store.entry(layer.store, index) != entry) return null;
        return error.Unreadable;
    }
    kernel.away.holdJudged();
    var brought = false;
    beginBringing();
    const found = kernel.store.bring(layer.store, index, entry, page, &brought);
    if (brought) virtax_away_free_slot(slot);
    endBringing();
    if (found != page) kernel.page.put(page);
    return found;
}

pub const run_pages = kernel.file.run_pages;

fn headroom() u64 {
    const limit = keeping();
    if (limit == no_limit) return run_pages;
    return limit -| inMemory();
}

fn slotFor(slot: u64, index: u64, at: u64) ?u64 {
    if (at >= index) return slot + (at - index);
    if (slot < index - at) return null;
    return slot - (index - at);
}

/// The entry page `at` has if it was put away in the same run as page
/// `index`, put away as `entry`: one run is put away under the module's
/// lock, page after page, each the next slot and the next writing.
fn entryFor(entry: u64, index: u64, at: u64) ?u64 {
    const wanted = slotFor(slotOf(entry) - 1, index, at) orelse return null;
    if (wanted >= @atomicLoad(u64, &slots, .seq_cst)) return null;
    const writing = ((entry >> slot_bits) +% at -% index) & writing_mask;
    return (writing << slot_bits) | (wanted + 1);
}

fn inRun(layer: *Layer, index: u64, entry: u64, at: u64) bool {
    const wanted = entryFor(entry, index, at) orelse return false;
    return kernel.store.entry(layer.store, at) == wanted and stateOf(slotOf(wanted) - 1) == .used;
}

/// Brings back page `index`, put away as `entry` says (kernel.store.entry),
/// with the neighbours put away in the same run as it where they are written
/// back and there is room. Null when the entry is no longer that writing,
/// for the caller to look again (Layer.storePage).
pub fn bring(layer: *Layer, index: u64, entry: u64) Layer.Error!?*kernel.Page {
    return bringUpTo(layer, index, entry, @min(run_pages, 1 + headroom()), 0, std.math.maxInt(u64));
}

/// As `bring`, whatever room keep leaves, with only the neighbours from
/// `index` up to `index + span - 1`: for a merge, which holds every page it
/// brings back whatever keep is, and wants no page it would not take.
pub fn bringRun(layer: *Layer, index: u64, entry: u64, span: u64) Layer.Error!?*kernel.Page {
    return bringUpTo(layer, index, entry, run_pages, index, index + span - 1);
}

fn bringUpTo(layer: *Layer, index: u64, entry: u64, most: u64, low: u64, high: u64) Layer.Error!?*kernel.Page {
    // The slots' states are looked at, and slots freed, all with no lock
    // held: the whole bring is a read `close` waits for.
    beginReading();
    defer endReading();
    const slot = slotOf(entry) - 1;
    if (stateOf(slot) != .used) return bringOne(layer, index, entry);
    const group = index & ~@as(u64, run_pages - 1);
    var first = index;
    var last = index;
    while (last + 1 < group + run_pages and last + 1 <= high and last - first + 1 < most and inRun(layer, index, entry, last + 1)) last += 1;
    while (first > group and first > low and last - first + 1 < most and inRun(layer, index, entry, first - 1)) first -= 1;
    if (first == last) return bringOne(layer, index, entry);
    const count: u32 = @intCast(last - first + 1);
    var pages: [run_pages]*kernel.Page = undefined;
    var made: u32 = 0;
    while (made < count) : (made += 1) {
        pages[made] = kernel.page.new() orelse break;
    }
    if (made < count) {
        for (pages[0..made]) |page| kernel.page.put(page);
        return bringOne(layer, index, entry);
    }
    kernel.away.holdRead();
    const read = if (readingFrom()) |from| kernel.file.readRun(from, slotFor(slot, index, first).?, &pages, count) == 0 else false;
    if (!read) {
        for (pages[0..count]) |page| kernel.page.put(page);
        return bringOne(layer, index, entry);
    }
    kernel.away.holdJudged();
    var result: ?*kernel.Page = null;
    for (pages[0..count], 0..) |page, offset| {
        const at = first + offset;
        const at_slot = slotFor(slot, index, at).?;
        var brought = false;
        beginBringing();
        const found = kernel.store.bring(layer.store, at, entryFor(entry, index, at).?, page, &brought);
        if (brought) virtax_away_free_slot(at_slot);
        endBringing();
        if (at == index) result = found;
        if (found != page) kernel.page.put(page);
    }
    return result;
}

fn over(need: u64) bool {
    const limit = keeping();
    return limit != no_limit and inMemory() + need > limit;
}

pub fn nudge() void {
    const limit = keeping();
    if (limit == no_limit) return;
    if (inMemory() + margin(limit) / 2 > limit) kernel.away.kick();
}

fn heldOver(need: u64) bool {
    const limit = keeping();
    return limit != no_limit and kernel.away.held() + need > limit;
}

fn makeRoom(need: u64) bool {
    nudge();
    if (!over(need)) return true;
    kernel.lock.hold();
    defer kernel.lock.release();
    var evicted: u64 = 0;
    while (over(need) and (evicted < need or heldOver(need))) {
        switch (evictOne(false, need - @min(evicted, need - 1))) {
            .one => evicted += last_evicted,
            .full => {
                kernel.away.flush();
                return false;
            },
            .none, .later => {
                kernel.away.kick();
                return false;
            },
            .no_room => return false,
        }
    }
    return true;
}

/// How long a caller that cannot fail softly (not a fault) waits for room
/// before it is told there is none.
pub const room_bound_ms = 2000;

/// Room for NEED more pages within `bound_ms`, waiting for it, or false:
/// for the module's calls, which may answer that there is no room, where a
/// fault may not.
pub fn roomWithin(need: u64, bound_ms: u64) bool {
    nudge();
    if (!over(need)) return true;
    // The away thread makes the room, its write-backs one batch ahead of the
    // next: made here, each batch would be written back and waited for in
    // turn before a page more is laid.
    const began = kernel.away.now();
    kernel.away.writerWaits();
    defer kernel.away.writerDone();
    while (true) {
        if (kernel.away.dying()) return false;
        const seen = kernel.away.seen();
        if (!over(need)) return true;
        if (kernel.away.now() -% began >= bound_ms) return false;
        kernel.away.kick();
        if (kernel.away.wait(seen) != 0) return false;
    }
}

/// Room for NEED more pages for a layer being handed in, made as a fault
/// makes it and waited for as long as the away thread can make it: 0, or
/// -ENOSPC once keep is reached and the put-away file is full as well (no
/// slot free and none being written), which waiting does not change while
/// nothing else does; -EINTR when the module goes or the caller is killed.
pub fn handInRoom(need: u64) c_int {
    while (true) {
        if (kernel.away.dying()) return -E.INTR;
        const seen = kernel.away.seen();
        if (makeRoom(need)) return 0;
        if (over(need) and roomPages() == 0 and flushingPages() == 0) return -E.NOSPC;
        if (kernel.away.wait(seen) != 0) return -E.INTR;
    }
}

/// Room for NEED more pages now, evicting what it needs, or false with no
/// wait.
pub fn roomNow(need: u64) bool {
    return makeRoom(need);
}

pub fn room(need: u64) c_int {
    while (true) {
        if (kernel.away.dying()) return -E.INTR;
        const seen = kernel.away.seen();
        if (makeRoom(need)) return 0;
        if (kernel.away.wait(seen) != 0) return -E.INTR;
    }
}

export fn virtax_away_work() callconv(.c) u64 {
    while (true) {
        const limit = keeping();
        const low = limit -| margin(limit);
        if (limit == no_limit or inMemory() <= low) {
            drain();
            return 0;
        }
        var last: Evicted = .one;
        while (inMemory() > low) {
            kernel.lock.hold();
            last = evictOne(!kernel.away.hurried(), inMemory() -| low);
            kernel.lock.release();
            if (last != .one) break;
        }
        finish();
        launch();
        switch (last) {
            .later => {
                finish();
                return settle_ms;
            },
            .none => {
                finish();
                return 0;
            },
            .no_room => {
                kernel.away.foundFull();
                finish();
                return settle_ms;
            },
            .one => {},
            .full => if (pending_len == 0 and draining_len == 0 and cacheLeft() == 0) {
                if (file) |target| kernel.file.tidy(target, 0);
                if (cacheLeft() == 0) return settle_ms;
            },
        }
    }
}

pub fn unlisted(layer: *Layer) void {
    if (cursor != layer) return;
    cursor = null;
    hand = 0;
    layer.put();
}

fn advance() ?*Layer {
    const previous = cursor;
    const next = if (previous) |was| (if (was.isListed()) was.next else Layer.all) else Layer.all;
    if (next == null) pass_began = kernel.away.now();
    if (next) |layer| layer.hold();
    if (previous) |was| was.put();
    cursor = next;
    hand = 0;
    return next;
}

fn cacheLeft() u64 {
    const target = file orelse return bound;
    return bound -| @max(kernel.file.cached(target), pending_len + draining_len);
}

fn evictOne(patient: bool, want: u64) Evicted {
    if (pending_len >= batch or cacheLeft() == 0) return .full;
    if (failed_at != 0 and kernel.away.now() -% failed_at < rest_ms) return .later;
    // With the file full, every page tried would scan the whole slot map
    // for nothing, all under the module's lock: say so at once.
    if (roomPages() == 0) return .no_room;
    var visits: u64 = 0;
    const limit = 2 * (kernel.away.held() + 1) + 64;
    var wrapped: u32 = 0;
    while (visits < limit) : (visits += 1) {
        const layer = blk: {
            if (cursor) |current| {
                if (current.isListed()) break :blk current;
            }
            break :blk advance() orelse return .none;
        };
        var index = hand;
        if (@atomicLoad(u32, &layer.merging, .acquire) != 0 or !kernel.store.nextPage(layer.store, &index)) {
            if (advance() == null) {
                wrapped += 1;
                if (wrapped > 2) return .none;
            }
            continue;
        }
        if (layer.isTouched(index)) {
            hand = index + spare(layer, index);
            continue;
        }
        if (patient and kernel.away.now() -% pass_began < settle_ms) return .later;
        const most = @min(@max(want, 1), batch - pending_len, groupEnd(index) - index, cacheLeft());
        if (most == 0) return .full;
        const evicted = evict(layer, index, most) catch {
            hand = index + 1;
            return .none;
        };
        hand = index + @max(evicted, 1);
        last_evicted = evicted;
        if (evicted != 0) return .one;
        if (roomPages() == 0) return .no_room;
    }
    return .none;
}

fn groupEnd(index: u64) u64 {
    return (index | (run_pages - 1)) + 1;
}

fn spare(layer: *Layer, index: u64) u64 {
    const end = groupEnd(index);
    var last = index;
    _ = layer.untouch(index);
    while (last + 1 < end and kernel.store.get(layer.store, last + 1) != null and layer.untouch(last + 1)) last += 1;
    unmap(layer, index, last - index + 1);
    return last - index + 1;
}

fn sharing(layer: *Layer, into: *[most_sharing]*Region) u32 {
    var count: u32 = 0;
    var region = Region.all;
    while (region) |found| : (region = found.next) {
        const chain = @atomicLoad(*Chain, &found.chain, .acquire);
        for (chain.layers[0..chain.depth]) |under| {
            if (under != layer) continue;
            if (count < most_sharing) into[count] = found;
            count += 1;
            break;
        }
    }
    // A heap sort, in place: it holds no cache on the stack, and a region is
    // listed once, so no two are equal.
    std.sort.heap(*Region, into[0..@min(count, most_sharing)], {}, struct {
        fn less(_: void, a: *Region, b: *Region) bool {
            return @intFromPtr(a) < @intFromPtr(b);
        }
    }.less);
    return count;
}

/// Unmaps pages of one group of a layer in every region over it, holding the
/// group's bucket in each, as `evict` does: a fault that copies one of them
/// up looks whether it is mapped anywhere only under that bucket, so it sees
/// it unmapped only once every processor has let go of it. A layer under more
/// regions than can be held is never put away, so its pages are not unmapped.
fn unmap(layer: *Layer, index: u64, pages: u64) void {
    const count = sharing(layer, &shared_by);
    if (count > most_sharing) return;
    const bucket = Region.bucketOf(index);
    for (shared_by[0..count]) |region| kernel.lock.holdBucket(region.table, bucket);
    defer for (shared_by[0..count]) |region| kernel.lock.releaseBucket(region.table, bucket);
    for (shared_by[0..count]) |region| region.zap(index, pages);
}

fn takeRun(most: u64, got: *u64) ?u64 {
    const first = takeSlot() orelse return null;
    var count: u64 = 1;
    while (count < most and first + count < slots and change(first + count, .free, .unflushed)) : (count += 1) {
        _ = @atomicRmw(u64, &flushing, .Add, 1, .acq_rel);
    }
    got.* = count;
    return first;
}

fn evict(layer: *Layer, index: u64, most: u64) error{Unwritten}!u64 {
    const regions = &shared_by;
    const count = sharing(layer, regions);
    if (count > most_sharing) return 0;
    const bucket = Region.bucketOf(index);
    for (regions[0..count]) |region| kernel.lock.holdBucket(region.table, bucket);
    defer for (regions[0..count]) |region| kernel.lock.releaseBucket(region.table, bucket);
    const pages = &run;
    // A layer being handed in has its pages replaced by the hand-in with no
    // lock this holds (no region is over it): each page is held here while
    // it is written out, and a page replaced meanwhile is not put away, its
    // entry changed (kernel.store.putAway). It cannot begin to be handed in
    // while this runs: the hand-in's open takes the module's lock, as this
    // holds it.
    const filling = @atomicLoad(bool, &layer.filling, .acquire);
    var found: u64 = 0;
    while (found < most) : (found += 1) {
        const at = index + found;
        if (found != 0 and layer.isTouched(at)) break;
        const page = (if (filling) kernel.store.getRef(layer.store, at) else kernel.store.get(layer.store, at)) orelse break;
        if (page == kernel.page.zero()) {
            if (filling) kernel.page.put(page);
            break;
        }
        pages[found] = page;
    }
    if (found == 0) return 0;
    defer if (filling) for (pages[0..found]) |page| kernel.page.put(page);
    if (layer.origin == .file) {
        for (regions[0..count]) |region| region.zap(index, found);
        var dropped: u64 = 0;
        for (pages[0..found], 0..) |page, offset| {
            if (kernel.store.drop(layer.store, index + offset, page)) dropped += 1;
        }
        return dropped;
    }
    const target = file orelse return 0;
    var taken: u64 = 0;
    const first = takeRun(found, &taken) orelse return 0;
    const listed = pending_len;
    for (0..taken) |offset| {
        pending[pending_len] = .{ .slot = first + offset };
        pending_len += 1;
    }
    for (regions[0..count]) |region| region.zap(index, taken);
    if (kernel.file.writeRun(target, first, pages, @intCast(taken)) != 0) {
        for (0..taken) |offset| _ = change(first + offset, .unflushed, .abandoned);
        return error.Unwritten;
    }
    var evicted: u64 = 0;
    for (pages[0..taken], 0..) |page, offset| {
        if (kernel.store.putAway(layer.store, index + offset, page, first + offset)) {
            kernel.store.hold(layer.store);
            pending[listed + offset] = .{ .slot = first + offset, .store = layer.store, .index = index + offset };
            kernel.away.keptAdd(first + offset, page);
            evicted += 1;
        } else {
            _ = change(first + offset, .unflushed, .abandoned);
        }
    }
    return evicted;
}

/// The least a keep may be, in pages: one touch may take two (a page brought
/// back and the copy a write makes of it, `fault.needed`), and under two no
/// putting away ever makes room for it, so that every fault would wait for
/// ever.
const least_keep = 2;

pub fn order(argument: *abi.PutAway) c_int {
    // Refused before anything of the put-away under way changes.
    if (argument.keep != no_limit and argument.keep / page_size < least_keep) {
        argument.failure = .keep_too_small;
        return 0;
    }
    const limit = if (argument.keep == no_limit) no_limit else argument.keep / page_size;
    const empty = argument.into[0] == 0;
    const same = !empty and file != null and std.mem.eql(u8, std.mem.sliceTo(&argument.into, 0), std.mem.sliceTo(&path, 0));
    if (!same) {
        if (flushingPages() != 0 or drain_active) {
            kernel.away.flush();
            return -E.BUSY;
        }
        if (usedPages() != 0) return -E.BUSY;
        pending_len = 0;
        if (!empty) {
            var size: u64 = 0;
            const opened = kernel.file.openAway(@ptrCast(&argument.into), &size) orelse return -E.NOENT;
            // Refused before anything of the put-away under way changes: a
            // file kept in memory would hold every page put away into it,
            // and its pages in the page cache would stop putting away for
            // good once they reach the bound, leaving machines waiting for
            // room that never comes.
            if (kernel.file.inMemory(opened)) {
                kernel.file.close(opened);
                argument.failure = .in_memory;
                return 0;
            }
            const count = @min(size / page_size, most_slots);
            const map = kernel.heap.words(stateWords(count)) orelse {
                kernel.file.close(opened);
                return -E.NOMEM;
            };
            var beyond = count;
            while (beyond < stateWords(count) * per_word) : (beyond += 1) {
                map[beyond / per_word] |= @as(u64, @backingInt(State.used)) << shiftOf(beyond);
            }
            // No machine is held to a keep while close waits for the reads on
            // their way, under the module's lock: no fault then waits on that
            // lock to make room (makeRoom takes it only over keep). The keep
            // asked is stored below.
            @atomicStore(u64, &keep, no_limit, .release);
            close();
            // The count before the map: see stateOf.
            @atomicStore(u64, &slots, count, .seq_cst);
            // A new file's slots are looked for from its first on.
            @atomicStore(u64, &hint, 0, .monotonic);
            @atomicStore(?*kernel.File, &file, opened, .seq_cst);
            @atomicStore(?*kernel.File, &reader, kernel.file.openDirect(@ptrCast(&argument.into)), .seq_cst);
            @atomicStore(?[*]u64, &states, map, .seq_cst);
            @memcpy(&path, &argument.into);
        } else {
            // No machine is held to a keep while close waits for the reads on
            // their way, under the module's lock: no fault then waits on that
            // lock to make room (makeRoom takes it only over keep). The keep
            // asked is stored below.
            @atomicStore(u64, &keep, no_limit, .release);
            close();
        }
    }
    @atomicStore(u64, &keep, limit, .release);
    kernel.away.kick();
    argument.keeping = if (limit == no_limit) no_limit else limit * page_size;
    argument.room = roomPages() * page_size;
    return 0;
}

fn beginBringing() void {
    _ = @atomicRmw(u64, &begun, .Add, 1, .acq_rel);
}

fn endBringing() void {
    _ = @atomicRmw(u64, &ended, .Add, 1, .acq_rel);
}

pub fn held(argument: *abi.Held) c_int {
    var tries: u32 = 0;
    while (true) : (tries += 1) {
        const before = @atomicLoad(u64, &ended, .acquire);
        // Each count read once, and the three said from those readings: a
        // layer's pages and slots are given back outside the module's lock
        // while this runs, and what is put away and the room left never add
        // up to more than the file.
        const used_now = usedPages();
        const flushing_now = flushingPages();
        argument.in_memory = (kernel.away.held() + flushing_now) * page_size;
        argument.put_away = used_now * page_size;
        argument.room = (slots -| (used_now + flushing_now)) * page_size;
        if (@atomicLoad(u64, &begun, .acquire) == before and @atomicLoad(u64, &ended, .acquire) == before) break;
        if (tries == 100_000) break;
        kernel.away.pause();
    }
    argument.layers = 0;
    var layer = Layer.all;
    while (layer) |found| : (layer = found.next) argument.layers += 1;
    argument.regions = 0;
    var region = Region.all;
    while (region) |found| : (region = found.next) argument.regions += 1;
    return 0;
}

pub fn close() void {
    if (cursor) |layer| layer.put();
    cursor = null;
    hand = 0;
    // Cleared first, then let go of once no read that may have seen them is
    // on its way: a read begun after finds them gone.
    const was_reader = reader;
    const was_file = file;
    const was_states = states;
    @atomicStore(?*kernel.File, &reader, null, .seq_cst);
    @atomicStore(?*kernel.File, &file, null, .seq_cst);
    @atomicStore(?[*]u64, &states, null, .seq_cst);
    while (@atomicLoad(u64, &reading, .seq_cst) != 0) kernel.away.rest();
    if (was_reader) |opened| kernel.file.close(opened);
    if (was_file) |opened| kernel.file.close(opened);
    if (was_states) |map| kernel.heap.free(map);
    for (pending[0..pending_len]) |entry| release(entry);
    for (draining[0..draining_len]) |entry| release(entry);
    pending_len = 0;
    draining_len = 0;
    failed_with_last = false;
    started = 0;
    @atomicStore(u64, &slots, 0, .seq_cst);
    @atomicStore(u64, &used, 0, .release);
    @atomicStore(u64, &flushing, 0, .release);
    @memset(&path, 0);
}
