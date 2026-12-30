const std = @import("std");
const abi = @import("abi.zig");
const Region = @import("Region.zig");
const kernel = @import("kernel.zig");

pub fn isValid(name: *const abi.Name) bool {
    return name[0] != 0 and name[abi.name_size - 1] == 0;
}

pub fn isValidPath(path: *const abi.Path) bool {
    return path[0] != 0 and path[abi.path_size - 1] == 0;
}

pub fn same(a: *const abi.Name, b: *const abi.Name) bool {
    return std.mem.eql(u8, a, b);
}

/// The regions made since this load: the count in a region's name.
var made: u64 = 0;
/// What names this load of the module, drawn at its first region and part of
/// every region's name: a name the worker kept from a load before, or from
/// before the host started again, is never given to another region, as the
/// count starts over at each load. 0 until drawn.
var load: u64 = 0;

/// A region's name: `region-<load>-<count>`, the load in 16 hexadecimal
/// digits, at most 44 bytes. Called under the module's lock.
pub fn freshRegion() abi.Name {
    const anew = kernel.hooks.asLoadedAnew();
    if (anew != 0) {
        made = anew - 1;
        load = 0;
    }
    while (load == 0) load = kernel.random();
    const prefix = "region-";
    var name = std.mem.zeroes(abi.Name);
    @memcpy(name[0..prefix.len], prefix);
    const loaded = prefix.len + 16;
    hexadecimal(load, name[prefix.len..loaded]);
    name[loaded] = '-';
    while (true) {
        made += 1;
        const digits = decimal(made, name[loaded + 1 ..]);
        @memset(name[loaded + 1 + digits ..], 0);
        if (Region.find(&name) == null) return name;
    }
}

fn hexadecimal(value: u64, into: *[16]u8) void {
    const digits = "0123456789abcdef";
    for (into, 0..) |*digit, index| digit.* = digits[@intCast((value >> @intCast(60 - 4 * index)) & 0xf)];
}

fn decimal(value: u64, into: []u8) usize {
    var digits: [20]u8 = undefined;
    var count: usize = 0;
    var left = value;
    while (true) {
        digits[count] = @intCast('0' + left % 10);
        count += 1;
        left /= 10;
        if (left == 0) break;
    }
    for (0..count) |index| into[index] = digits[count - 1 - index];
    return count;
}
