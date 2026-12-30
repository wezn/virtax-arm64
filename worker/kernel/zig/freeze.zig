const abi = @import("abi.zig");
const kernel = @import("kernel.zig");
const Chain = @import("Chain.zig");
const Layer = @import("Layer.zig");
const Region = @import("Region.zig");

pub const Error = error{ TooDeep, OutOfMemory };

pub fn region(frozen: *Region, name: abi.Name) Error!void {
    const old = frozen.chain;
    if (old.depth >= abi.most_layers) return error.TooDeep;
    const chain = kernel.heap.make(Chain) orelse return error.OutOfMemory;
    errdefer kernel.heap.free(chain);
    const own = Layer.create(name, .own, .kept, frozen.pages) orelse return error.OutOfMemory;
    own.under += 1;
    own.hold();
    chain.* = old.*;
    chain.layers[chain.depth] = own;
    chain.depth += 1;
    old.top().is = .shared;
    // A copy-up of a fault on the old chain, held across what follows, would
    // clear the bit of a page that is then below and mapped: it sees
    // `freezing` and sets the bit again (Region.clearMappedBelow).
    @atomicStore(u32, &frozen.freezing, 1, .monotonic);
    kernel.fullBarrier();
    frozen.markAllMappedBelow();
    @atomicStore(*Chain, &frozen.chain, chain, .release);
    kernel.hooks.holdFreezeFaults();
    waitForFaults(frozen);
    // Every fault from here on takes its bucket after waitForFaults let it
    // go, so loads the new chain: its copy-ups clear bits rightly.
    @atomicStore(u32, &frozen.freezing, 0, .release);
    retire(old);
    kernel.hooks.holdFreezeProtect();
    protectAll(frozen);
}

pub fn retire(chain: *Chain) void {
    chain.depth = abi.most_layers;
    for (&chain.layers) |*layer| layer.* = @ptrFromInt(0xdead_0000_0000_0000);
    kernel.heap.free(chain);
}

pub fn waitForFaults(frozen: *Region) void {
    var bucket: u32 = 0;
    while (bucket < Region.buckets) : (bucket += 1) {
        kernel.lock.holdBucket(frozen.table, bucket);
        kernel.lock.releaseBucket(frozen.table, bucket);
    }
}

const slice_words = 64;
const most_parts = 16;

fn protectAll(frozen: *Region) void {
    const parts: u32 = @intCast(@max(1, @min(most_parts, frozen.words / slice_words)));
    if (parts > 1) {
        kernel.parallel.run(&protectPart, frozen, parts);
    } else {
        protect(frozen, 0, frozen.words);
    }
}

fn protectPart(context: *anyopaque, part: u32, parts: u32) callconv(.c) void {
    const frozen: *Region = @ptrCast(@alignCast(context));
    const first = frozen.words * part / parts;
    const last = frozen.words * (part + 1) / parts;
    protect(frozen, first, last);
}

/// Pages between two writable runs that are protected with them rather than
/// apart: one walk over a stretch costs less than one call per run.
const bridged_pages = 64;

/// Takes the `writable` bits of the words from `from` to `to` and
/// write-protects and cleans those pages, a stretch at a time: a write then
/// faults and copies up into the new own layer, while a read keeps its PTE
/// on the page now frozen. Pages between runs of a stretch are read only and
/// clean already, so protecting them changes nothing but the walk.
fn protect(frozen: *Region, from: u64, to: u64) void {
    var start: u64 = 0;
    var end: u64 = 0;
    var word: u64 = from;
    while (word < to) : (word += 1) {
        if (@atomicLoad(u64, &frozen.writable[word], .monotonic) == 0) continue;
        const bucket = Region.bucketOfWord(word);
        kernel.lock.holdBucket(frozen.table, bucket);
        const bits = @atomicRmw(u64, &frozen.writable[word], .Xchg, 0, .monotonic);
        kernel.lock.releaseBucket(frozen.table, bucket);
        if (bits == 0) continue;
        const first = word * 64 + @ctz(bits);
        const last = word * 64 + 64 - @clz(bits);
        if (end != start and first <= end + bridged_pages) {
            end = last;
            continue;
        }
        if (end != start) frozen.protect(start, end - start);
        start = first;
        end = last;
    }
    if (end != start) frozen.protect(start, end - start);
}
