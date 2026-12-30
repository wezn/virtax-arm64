use std::any::Any;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::ptr;

use crate::{Architecture, Credentials, Sink};

type Write = unsafe extern "C" fn(
    context: *mut c_void,
    offset: u64,
    bytes: *const u8,
    length: usize,
) -> c_int;

unsafe extern "C" {
    fn virtax_images_resolve(
        image: *const c_char,
        username: *const c_char,
        password: *const c_char,
        reach: *const c_char,
        architecture: *const c_char,
        stall_millis: u64,
        digest: *mut *mut c_char,
        reason: *mut *mut c_char,
    ) -> c_int;
    fn virtax_images_from_image(
        image: *const c_char,
        digest: *const c_char,
        username: *const c_char,
        password: *const c_char,
        reach: *const c_char,
        architecture: *const c_char,
        scratch: *const c_char,
        stall_millis: u64,
        most_unpacked: u64,
        write: Write,
        context: *mut c_void,
        size: *mut u64,
        says: *mut *mut c_char,
        reason: *mut *mut c_char,
    ) -> c_int;
    fn virtax_images_files(
        image: *const c_char,
        digest: *const c_char,
        username: *const c_char,
        password: *const c_char,
        reach: *const c_char,
        architecture: *const c_char,
        scratch: *const c_char,
        stall_millis: u64,
        write: Write,
        context: *mut c_void,
        size: *mut u64,
        says: *mut *mut c_char,
        reason: *mut *mut c_char,
    ) -> c_int;
    fn virtax_images_empty(
        write: Write,
        context: *mut c_void,
        size: *mut u64,
        reason: *mut *mut c_char,
    ) -> c_int;
    fn virtax_images_from_url(
        url: *const c_char,
        reach: *const c_char,
        stall_millis: u64,
        write: Write,
        context: *mut c_void,
        size: *mut u64,
        reason: *mut *mut c_char,
    ) -> c_int;
    fn virtax_images_free(text: *mut c_char);
    fn virtax_images_go_version(buffer: *mut c_char, size: usize) -> usize;
}

const DONE: c_int = 0;

pub(crate) const STALL: std::time::Duration = std::time::Duration::from_secs(120);

fn millis(stall: std::time::Duration) -> u64 {
    u64::try_from(stall.as_millis()).unwrap_or(u64::MAX)
}
const UNUSABLE: c_int = 1;
/// What failed may go another way when asked again: the registry or the
/// server is busy, timed out, or the connection was cut.
const BUSY: c_int = 3;

pub(crate) enum Outcome {
    Done {
        bytes: u64,
        text: String,
    },
    Unusable(String),
    /// It may go another way when asked again, in the registry's or the
    /// server's words.
    Busy(String),
    Refused(io::Error),
}

enum Failure {
    Refused(io::Error),
    Panicked(Box<dyn Any + Send>),
}

struct Call<'a> {
    sink: &'a mut dyn Sink,
    failure: Option<Failure>,
}

unsafe extern "C" fn write(
    context: *mut c_void,
    offset: u64,
    bytes: *const u8,
    length: usize,
) -> c_int {
    // SAFETY: `context` is the `Call` that `run` lends to Go for the length of one
    // call, and Go calls back on the thread that called it, one write at a time.
    let call = unsafe { &mut *context.cast::<Call<'_>>() };
    // SAFETY: Go hands over a slice of its own that stays alive until this returns.
    let bytes = unsafe { std::slice::from_raw_parts(bytes, length) };
    match panic::catch_unwind(AssertUnwindSafe(|| call.sink.write_at(offset, bytes))) {
        Ok(Ok(())) => 0,
        Ok(Err(error)) => {
            call.failure = Some(Failure::Refused(error));
            1
        }
        Err(panicked) => {
            call.failure = Some(Failure::Panicked(panicked));
            1
        }
    }
}

struct GoText(*mut c_char);

impl GoText {
    fn read(&self) -> String {
        if self.0.is_null() {
            return String::new();
        }
        // SAFETY: Go gives a NUL-terminated string that it allocated with malloc.
        unsafe { CStr::from_ptr(self.0) }
            .to_string_lossy()
            .into_owned()
    }
}

impl Drop for GoText {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: the string came from Go's C.CString and is freed once, here.
            unsafe { virtax_images_free(self.0) };
        }
    }
}

struct Out {
    bytes: u64,
    text: GoText,
    reason: GoText,
}

fn run(sink: &mut dyn Sink, go: impl FnOnce(*mut c_void, &mut Out) -> c_int) -> Outcome {
    let mut call = Call {
        sink,
        failure: None,
    };
    let mut out = Out {
        bytes: 0,
        text: GoText(ptr::null_mut()),
        reason: GoText(ptr::null_mut()),
    };
    let code = go((&raw mut call).cast(), &mut out);
    match (code, call.failure) {
        (_, Some(Failure::Panicked(panicked))) => panic::resume_unwind(panicked),
        (DONE, None) => Outcome::Done {
            bytes: out.bytes,
            text: out.text.read(),
        },
        (UNUSABLE, None) => Outcome::Unusable(out.reason.read()),
        (BUSY, None) => Outcome::Busy(out.reason.read()),
        (_, Some(Failure::Refused(error))) => Outcome::Refused(error),
        (_, None) => Outcome::Refused(io::Error::other(out.reason.read())),
    }
}

/// Each word as the C string Go is given, or why not: a word that holds a
/// NUL byte is named by what it is, never by its value, which may be a
/// password or a URL's signature.
fn words<const N: usize>(words: [(&str, &str); N]) -> Result<[CString; N], String> {
    if let Some((what, _)) = words.iter().find(|(_, word)| word.contains('\0')) {
        return Err(format!("{what} holds a NUL byte"));
    }
    Ok(words.map(|(_, word)| CString::new(word).expect("a word without a NUL byte")))
}

fn secret(credentials: Option<&Credentials>) -> (&str, &str) {
    credentials.map_or(("", ""), |given| {
        (given.username.as_str(), given.password.as_str())
    })
}

pub(crate) enum Resolved {
    Digest(String),
    Unusable(String),
    Busy(String),
}

pub(crate) fn resolve(
    image: &str,
    credentials: Option<&Credentials>,
    reach: &str,
    architecture: Architecture,
) -> Resolved {
    let (username, password) = secret(credentials);
    let [image, username, password, reach, architecture] = match words([
        ("the image's name", image),
        ("the registry's user name", username),
        ("the registry's password", password),
        ("the reach", reach),
        ("the architecture", architecture.oci()),
    ]) {
        Ok(words) => words,
        Err(reason) => return Resolved::Unusable(reason),
    };
    let mut digest = GoText(ptr::null_mut());
    let mut reason = GoText(ptr::null_mut());
    // SAFETY: every pointer is alive for the call; Go reads the strings and writes
    // the outputs before it returns.
    let code = unsafe {
        virtax_images_resolve(
            image.as_ptr(),
            username.as_ptr(),
            password.as_ptr(),
            reach.as_ptr(),
            architecture.as_ptr(),
            millis(STALL),
            &raw mut digest.0,
            &raw mut reason.0,
        )
    };
    match code {
        DONE => Resolved::Digest(digest.read()),
        BUSY => Resolved::Busy(reason.read()),
        _ => Resolved::Unusable(reason.read()),
    }
}

/// How long [`from_image`] waits for the registry when nothing comes, and
/// what the image's layers may unpack to in all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Bounds {
    pub(crate) stall: std::time::Duration,
    pub(crate) unpacked: Unpacked,
}

/// What an image's layers may unpack to in all, for [`from_image`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unpacked {
    /// As much as they hold.
    Whole,
    /// At most so many bytes: past them the call fails, saying so.
    AtMost(u64),
}

#[expect(
    clippy::too_many_arguments,
    reason = "the parts of one call into the Go library"
)]
pub(crate) fn from_image(
    image: &str,
    digest: &str,
    credentials: Option<&Credentials>,
    reach: &str,
    architecture: Architecture,
    scratch: &std::path::Path,
    bounds: Bounds,
    sink: &mut dyn Sink,
) -> Outcome {
    let Bounds { stall, unpacked } = bounds;
    // Go takes 0 for no bound: a bound of 0 bytes is one byte.
    let most = match unpacked {
        Unpacked::Whole => 0,
        Unpacked::AtMost(most) => most.max(1),
    };
    let (username, password) = secret(credentials);
    let scratch = scratch.to_string_lossy();
    let [
        image,
        digest,
        username,
        password,
        reach,
        architecture,
        scratch,
    ] = match words([
        ("the image's name", image),
        ("the image's digest", digest),
        ("the registry's user name", username),
        ("the registry's password", password),
        ("the reach", reach),
        ("the architecture", architecture.oci()),
        ("the scratch directory", &scratch),
    ]) {
        Ok(words) => words,
        Err(reason) => return Outcome::Unusable(reason),
    };
    run(sink, |context, out| {
        // SAFETY: every pointer is alive for the call; Go reads the strings, writes
        // the outputs and calls `write` only before it returns.
        unsafe {
            virtax_images_from_image(
                image.as_ptr(),
                digest.as_ptr(),
                username.as_ptr(),
                password.as_ptr(),
                reach.as_ptr(),
                architecture.as_ptr(),
                scratch.as_ptr(),
                millis(stall),
                most,
                write,
                context,
                &raw mut out.bytes,
                &raw mut out.text.0,
                &raw mut out.reason.0,
            )
        }
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "the parts of one call into the Go library"
)]
pub(crate) fn files(
    image: &str,
    digest: &str,
    credentials: Option<&Credentials>,
    reach: &str,
    architecture: Architecture,
    scratch: &std::path::Path,
    stall: std::time::Duration,
    sink: &mut dyn Sink,
) -> Outcome {
    let (username, password) = secret(credentials);
    let scratch = scratch.to_string_lossy();
    let [
        image,
        digest,
        username,
        password,
        reach,
        architecture,
        scratch,
    ] = match words([
        ("the image's name", image),
        ("the image's digest", digest),
        ("the registry's user name", username),
        ("the registry's password", password),
        ("the reach", reach),
        ("the architecture", architecture.oci()),
        ("the scratch directory", &scratch),
    ]) {
        Ok(words) => words,
        Err(reason) => return Outcome::Unusable(reason),
    };
    run(sink, |context, out| {
        // SAFETY: every pointer is alive for the call; Go reads the strings, writes
        // the outputs and calls `write` only before it returns.
        unsafe {
            virtax_images_files(
                image.as_ptr(),
                digest.as_ptr(),
                username.as_ptr(),
                password.as_ptr(),
                reach.as_ptr(),
                architecture.as_ptr(),
                scratch.as_ptr(),
                millis(stall),
                write,
                context,
                &raw mut out.bytes,
                &raw mut out.text.0,
                &raw mut out.reason.0,
            )
        }
    })
}

pub(crate) fn empty(sink: &mut dyn Sink) -> Outcome {
    run(sink, |context, out| {
        // SAFETY: every pointer is alive for the call; Go writes the outputs and
        // calls `write` only before it returns.
        unsafe { virtax_images_empty(write, context, &raw mut out.bytes, &raw mut out.reason.0) }
    })
}

pub(crate) fn from_url(url: &str, reach: &str, sink: &mut dyn Sink) -> Outcome {
    from_url_stalling(url, reach, STALL, sink)
}

pub(crate) fn from_url_stalling(
    url: &str,
    reach: &str,
    stall: std::time::Duration,
    sink: &mut dyn Sink,
) -> Outcome {
    let [url, reach] = match words([("the URL", url), ("the reach", reach)]) {
        Ok(words) => words,
        Err(reason) => return Outcome::Unusable(reason),
    };
    run(sink, |context, out| {
        // SAFETY: every pointer is alive for the call; Go reads the string, writes
        // the outputs and calls `write` only before it returns.
        unsafe {
            virtax_images_from_url(
                url.as_ptr(),
                reach.as_ptr(),
                millis(stall),
                write,
                context,
                &raw mut out.bytes,
                &raw mut out.reason.0,
            )
        }
    })
}

pub(crate) fn version() -> String {
    let mut buffer = [0u8; 64];
    // SAFETY: the Go side writes at most `size` bytes into `buffer` and returns how many it wrote.
    let written = unsafe { virtax_images_go_version(buffer.as_mut_ptr().cast(), buffer.len()) };
    String::from_utf8_lossy(&buffer[..written.min(buffer.len())]).into_owned()
}
