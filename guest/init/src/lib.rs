/// What this library was built from (a digest of the guest's crates'
/// sources, see build.rs), kept in it for init's tests to know it by;
/// nothing reads it at run time.
#[used]
static BUILT: &str = include_str!(concat!(env!("OUT_DIR"), "/built"));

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
#[cfg(test)]
pub(crate) mod off_the_host;
mod passed;
#[cfg(not(target_arch = "aarch64"))]
mod processors;
#[cfg(target_arch = "aarch64")]
#[path = "processors_arm64.rs"]
mod processors;
mod services;
mod signals;
mod spawn;
mod told;
mod tunnel;
mod users;
mod way;

use std::ffi::c_uint;
use std::panic::AssertUnwindSafe;

/// The mark [`abi::TAKES_KEPT_EXECS`] names: this library takes the kept
/// commands handed to it.
#[unsafe(no_mangle)]
#[allow(non_upper_case_globals)]
pub static virtax_init_takes_kept_execs: u8 = 1;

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
