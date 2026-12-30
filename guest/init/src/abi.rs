use std::ffi::{c_int, c_uint, c_void};

pub const ENTRY: &[u8] = b"virtax_init_run\0";

/// What a library exports when it takes the kept commands the one before
/// it hands over: a library handing to one without it hands none, and their
/// descriptors close as the library ends.
pub const TAKES_KEPT_EXECS: &[u8] = b"virtax_init_takes_kept_execs\0";

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Bytes {
    pub at: *const u8,
    pub length: usize,
}

impl Bytes {
    pub fn of(bytes: &[u8]) -> Self {
        Self {
            at: bytes.as_ptr(),
            length: bytes.len(),
        }
    }

    /// # Safety
    ///
    /// `at` points to `length` readable bytes that outlive the returned slice.
    pub unsafe fn read<'a>(self) -> &'a [u8] {
        match self.length {
            0 => &[],
            // SAFETY: the caller promises `at` holds `length` readable bytes.
            length => unsafe { std::slice::from_raw_parts(self.at, length) },
        }
    }
}

#[repr(C)]
pub struct Root {
    pub listener: c_int,
    pub stop: c_int,
    pub library: Bytes,
    pub handoff: Bytes,
    pub context: *mut c_void,
    pub replace: unsafe extern "C" fn(*mut c_void, Bytes) -> c_uint,
    pub hand_off: unsafe extern "C" fn(*mut c_void, Bytes),
}

pub type Run = unsafe extern "C" fn(*const Root) -> c_uint;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Loading {
    Loaded,
    NoSuchLibrary,
    NotALibrary,
}

impl Loading {
    pub fn code(self) -> c_uint {
        match self {
            Self::Loaded => 0,
            Self::NoSuchLibrary => 1,
            Self::NotALibrary => 2,
        }
    }

    pub fn from_code(code: c_uint) -> Self {
        match code {
            0 => Self::Loaded,
            1 => Self::NoSuchLibrary,
            _ => Self::NotALibrary,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    Ended,
    Replace,
}

impl Ended {
    pub fn code(self) -> c_uint {
        match self {
            Self::Ended => 0,
            Self::Replace => 1,
        }
    }

    pub fn from_code(code: c_uint) -> Self {
        match code {
            1 => Self::Replace,
            _ => Self::Ended,
        }
    }
}
