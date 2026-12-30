const abi = @import("abi.zig");
const kernel = @import("kernel.zig");
const Layer = @import("Layer.zig");

const Chain = @This();

depth: u32,
layers: [abi.most_layers]*Layer,

pub fn top(chain: *const Chain) *Layer {
    return chain.layers[chain.depth - 1];
}

pub fn below(chain: *const Chain, index: u64, depth: u32) Layer.Error!?*kernel.Page {
    var level = depth;
    while (level > 0) {
        level -= 1;
        if (try chain.layers[level].lookup(index)) |page| return page;
    }
    return null;
}

/// The own layer's page for a write, and the page it takes the place of in
/// the machine's sight: the page copied up from below, or the zero page.
/// `held` tells the two zero pages apart: the own layer held the page as
/// zeros (a read maps it straight from the own layer, marking nothing), or
/// no layer has it at all (a read maps the zero page from below, marking
/// that the region may map it there: `Region.markMappedBelow`).
pub const Owned = struct { page: *kernel.Page, displaced: ?*kernel.Page, held: bool = false };

/// The own layer's page at `index`, copied up from the layers below when it
/// has none: `copying.before()` is called just before the page below
/// is copied, so that what may still write it lets go of it first.
pub fn owned(chain: *const Chain, index: u64, copying: anytype) Layer.Error!Owned {
    const top_layer = chain.top();
    if (try top_layer.lookup(index)) |page| {
        if (page != kernel.page.zero()) return .{ .page = page, .displaced = null };
        const fresh = kernel.page.new() orelse return error.OutOfMemory;
        const found = kernel.store.unzero(top_layer.store, index, fresh);
        if (found != fresh) kernel.page.put(fresh);
        return .{ .page = found orelse return error.OutOfMemory, .displaced = page, .held = true };
    }
    const page = kernel.page.new() orelse return error.OutOfMemory;
    const from = chain.below(index, chain.depth - 1) catch |failure| {
        kernel.page.put(page);
        return failure;
    };
    if (from) |original| {
        copying.before();
        kernel.page.copy(page, original);
    }
    const found = (try top_layer.keep(index, page)) orelse return error.OutOfMemory;
    return .{ .page = found, .displaced = if (found == page) from orelse kernel.page.zero() else null };
}
