const magic = "virtaxcb".*;
const version: u32 = 1;
const random_length = 64;

const Page = extern struct {
    magic: [8]u8,
    version: u32,
    why: u32,
    sequence: u64,
    time: u64,
    random: [random_length]u8,
    knows: u32,
    reserved: u32,
    resumes: u64,
    resumed: u64,
};

const knows_resumes: u32 = 1;
// The module takes slots' notices and lets their devices go (arm64's
// "virtax,slots"): the vmm plugs into or unplugs from a running machine only
// while this is set (its comeback.rs, KNOWS_SLOTS).
const knows_slots: u32 = 2;
// The module takes a carry's new randomness on the processor it is told on,
// before that processor runs anything else of the machine, and then says so:
// the vmm holds the machine's other processors until it has (its
// comeback.rs, KNOWS_RESEEDS).
const knows_reseeds: u32 = 4;

const Taken = extern struct {
    sequence: u64,
    time: u64,
    why: u32,
    random: [random_length]u8,
    resumes: u64,
    resumed: u64,
};

const Why = enum(u32) {
    booted = 0,
    carried = 1,
    _,
};

export fn virtax_guest_ready(page: *const volatile Page) callconv(.c) c_int {
    for (magic, 0..) |byte, at| {
        if (page.magic[at] != byte) return 0;
    }
    return @intFromBool(page.version == version);
}

export fn virtax_guest_sequence(page: *const volatile Page) callconv(.c) u64 {
    return page.sequence;
}

export fn virtax_guest_resumes(page: *const volatile Page) callconv(.c) u64 {
    return page.resumes;
}

export fn virtax_guest_know_resumes(page: *volatile Page) callconv(.c) void {
    page.knows |= knows_resumes;
}

export fn virtax_guest_know_reseeds(page: *volatile Page) callconv(.c) void {
    page.knows |= knows_reseeds;
}

export fn virtax_guest_forget_reseeds(page: *volatile Page) callconv(.c) void {
    page.knows &= ~knows_reseeds;
}

// The new randomness of a carry, read and left in the page: the restore that
// follows takes it as before.
export fn virtax_guest_random(page: *const volatile Page, random: *[random_length]u8) callconv(.c) void {
    for (random, 0..) |*byte, at| byte.* = page.random[at];
}

export fn virtax_guest_take(page: *volatile Page, taken: *Taken) callconv(.c) void {
    taken.sequence = page.sequence;
    taken.time = page.time;
    taken.why = page.why;
    taken.resumes = page.resumes;
    taken.resumed = page.resumed;
    for (&taken.random, 0..) |*byte, at| {
        byte.* = page.random[at];
        page.random[at] = 0;
    }
}

export fn virtax_guest_why(why: u32) callconv(.c) [*:0]const u8 {
    return switch (@as(Why, @fromBackingInt(@intCast(why)))) {
        .booted => "booted",
        .carried => "carried",
        _ => "unknown",
    };
}

export fn virtax_guest_forget(taken: *volatile Taken) callconv(.c) void {
    for (&taken.random) |*byte| byte.* = 0;
}

// The processors the machine is to run, one bit each (the device tree's cpu n
// is bit n), as the vmm keeps them right after the page (its arm64 psci.rs,
// PROCESSORS_AT): read on arm64 alone, where no ACPI tells the guest of them.
fn virtax_guest_processors(page: *const volatile Page, set: *[4]u64) callconv(.c) void {
    const after: *const volatile [4]u64 = @ptrFromInt(@intFromPtr(page) + @sizeOf(Page));
    for (set, 0..) |*word, at| word.* = after[at];
}

// Whether a set names no processor: a vmm that keeps none, whose bits are all
// zero, says nothing of them, and every processor stays as it is.
fn virtax_guest_none_given(set: *const [4]u64) callconv(.c) bool {
    for (set) |word| {
        if (word != 0) return false;
    }
    return true;
}

// Whether processor `cpu` is to run: processor 0 always, whatever the set
// says; any other when its bit is set.
fn virtax_guest_given(set: *const [4]u64, cpu: u32) callconv(.c) bool {
    if (cpu == 0) return true;
    if (cpu >= 256) return false;
    return set[cpu / 64] >> @intCast(cpu % 64) & 1 == 1;
}

// The hardware id the vmm's processor `cpu` has, and the device tree names it
// by: the affinity KVM gives a processor it makes (reset_mpidr), 16 to a
// cluster.
fn virtax_guest_affinity(cpu: u32) callconv(.c) u64 {
    return (@as(u64, cpu >> 4) << 8) | (cpu & 0x0f);
}

// Said on arm64 alone, where slots' notices come to the module.
fn virtax_guest_know_slots(page: *volatile Page) callconv(.c) void {
    page.knows |= knows_slots;
}

fn virtax_guest_forget_slots(page: *volatile Page) callconv(.c) void {
    page.knows &= ~knows_slots;
}

comptime {
    if (@sizeOf(Page) != 120) @compileError("the page is 120 bytes, and the vmm keeps the processors right after it");
    if (@import("builtin").cpu.arch == .aarch64) {
        @export(&virtax_guest_processors, .{ .name = "virtax_guest_processors" });
        @export(&virtax_guest_none_given, .{ .name = "virtax_guest_none_given" });
        @export(&virtax_guest_given, .{ .name = "virtax_guest_given" });
        @export(&virtax_guest_affinity, .{ .name = "virtax_guest_affinity" });
        @export(&virtax_guest_know_slots, .{ .name = "virtax_guest_know_slots" });
        @export(&virtax_guest_forget_slots, .{ .name = "virtax_guest_forget_slots" });
    }
}

test "slots are known and forgotten beside resumes, which stay known" {
    const std = @import("std");
    var page = std.mem.zeroes(Page);
    page.knows = knows_resumes;
    virtax_guest_know_slots(&page);
    try std.testing.expectEqual(knows_resumes | knows_slots, page.knows);
    try std.testing.expectEqual(@as(u32, 2), knows_slots);
    virtax_guest_forget_slots(&page);
    try std.testing.expectEqual(knows_resumes, page.knows);
}

test "processor 0 runs whatever the set says" {
    const std = @import("std");
    try std.testing.expect(virtax_guest_given(&.{ 0, 0, 0, 0 }, 0));
    try std.testing.expect(virtax_guest_given(&.{ 0b10, 0, 0, 0 }, 0));
}

test "a processor runs when its bit is set, in any of the four words" {
    const std = @import("std");
    const set = [4]u64{ 0b1011, 1 << 1, 0, 1 << 63 };
    try std.testing.expect(virtax_guest_given(&set, 1));
    try std.testing.expect(!virtax_guest_given(&set, 2));
    try std.testing.expect(virtax_guest_given(&set, 3));
    try std.testing.expect(!virtax_guest_given(&set, 4));
    try std.testing.expect(virtax_guest_given(&set, 65));
    try std.testing.expect(!virtax_guest_given(&set, 64));
    try std.testing.expect(virtax_guest_given(&set, 255));
    try std.testing.expect(!virtax_guest_given(&set, 256));
}

test "a set of no processor says nothing" {
    const std = @import("std");
    try std.testing.expect(virtax_guest_none_given(&.{ 0, 0, 0, 0 }));
    try std.testing.expect(!virtax_guest_none_given(&.{ 0, 0, 1, 0 }));
}

test "the processors are read right after the page" {
    const std = @import("std");
    var bytes: [160]u8 align(8) = @splat(0);
    std.mem.writeInt(u64, bytes[120..128], 0b101, .little);
    std.mem.writeInt(u64, bytes[144..152], 1 << 63, .little);
    var set: [4]u64 = undefined;
    virtax_guest_processors(@ptrCast(&bytes), &set);
    try std.testing.expectEqual([4]u64{ 0b101, 0, 0, 1 << 63 }, set);
    try std.testing.expectEqual(@as(usize, 120), @sizeOf(Page));
}

test "a processor's hardware id is the affinity KVM gives it" {
    const std = @import("std");
    try std.testing.expectEqual(@as(u64, 0x0), virtax_guest_affinity(0));
    try std.testing.expectEqual(@as(u64, 0xf), virtax_guest_affinity(15));
    try std.testing.expectEqual(@as(u64, 0x100), virtax_guest_affinity(16));
    try std.testing.expectEqual(@as(u64, 0x101), virtax_guest_affinity(17));
    try std.testing.expectEqual(@as(u64, 0xf0f), virtax_guest_affinity(255));
}
