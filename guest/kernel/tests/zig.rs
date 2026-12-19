//! The module's Zig carries tests of its own (zig/guest.zig): which processors
//! are to run by the set the vmm gives, and where the page holds that set.

#[test]
fn the_modules_zig_passes_its_own_tests() {
    let status = std::process::Command::new("zig")
        .args(["test", "zig/guest.zig"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .expect("zig runs");
    assert!(status.success(), "zig test zig/guest.zig: {status}");
}
