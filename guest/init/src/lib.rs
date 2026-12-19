#[allow(dead_code)]
mod abi;
mod afresh;
mod channel;
mod children;
mod comeback;
mod disks;
mod environment;
mod exec;
pub mod files;
mod handoff;
mod hostname;
mod kmsg;
mod library;
mod locale;
mod log;
mod machine;
#[allow(dead_code)]
mod mount;
mod nets;
#[cfg(not(target_arch = "aarch64"))]
mod processors;
#[cfg(target_arch = "aarch64")]
#[path = "processors_arm64.rs"]
mod processors;
mod services;
mod signals;
mod spawn;
mod tunnel;
mod users;
mod way;

use std::ffi::c_uint;
use std::panic::AssertUnwindSafe;

/// # Safety
///
/// `root` points to a `Root` whose descriptors, bytes and context stay valid until this returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn virtax_init_run(root: *const abi::Root) -> c_uint {
    // SAFETY: the root passes a valid `Root` that outlives the call.
    let root = unsafe { library::Root::from_abi(&*root) };
    match std::panic::catch_unwind(AssertUnwindSafe(|| library::run(root))) {
        Ok(ended) => ended.code(),
        Err(_) => abi::Ended::Ended.code(),
    }
}
