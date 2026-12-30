use std::ffi::{CStr, CString, c_void};
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd};

pub struct Context(OwnedFd);

fn descriptor(returned: libc::c_long) -> io::Result<OwnedFd> {
    match i32::try_from(returned) {
        Ok(fd) if fd >= 0 => {
            // SAFETY: the system call returned a new descriptor that nothing else owns.
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        }
        _ => Err(io::Error::last_os_error()),
    }
}

fn done(returned: libc::c_long) -> io::Result<()> {
    match returned {
        0.. => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

fn text(value: &str) -> io::Result<CString> {
    CString::new(value).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

impl Context {
    pub fn open(kind: &str) -> io::Result<Self> {
        let kind = text(kind)?;
        // SAFETY: fsopen takes a C string and flags.
        let context =
            unsafe { libc::syscall(libc::SYS_fsopen, kind.as_ptr(), libc::FSOPEN_CLOEXEC) };
        descriptor(context).map(Self)
    }

    pub fn set(&self, key: &str, value: &str) -> io::Result<&Self> {
        let (key, value) = (text(key)?, text(value)?);
        // SAFETY: FSCONFIG_SET_STRING takes a C string key and a C string value.
        done(unsafe {
            libc::syscall(
                libc::SYS_fsconfig,
                self.0.as_raw_fd(),
                libc::FSCONFIG_SET_STRING,
                key.as_ptr(),
                value.as_ptr().cast::<c_void>(),
                0,
            )
        })?;
        Ok(self)
    }

    pub fn flag(&self, key: &str) -> io::Result<&Self> {
        let key = text(key)?;
        // SAFETY: FSCONFIG_SET_FLAG takes a C string key and no value.
        done(unsafe {
            libc::syscall(
                libc::SYS_fsconfig,
                self.0.as_raw_fd(),
                libc::FSCONFIG_SET_FLAG,
                key.as_ptr(),
                std::ptr::null::<c_void>(),
                0,
            )
        })?;
        Ok(self)
    }

    /// The context of the file system that the mount `mounted` is of, to be
    /// configured again through that very descriptor.
    pub fn pick(mounted: BorrowedFd<'_>) -> io::Result<Self> {
        // SAFETY: fspick takes an open descriptor, an empty C string and flags.
        let context = unsafe {
            libc::syscall(
                libc::SYS_fspick,
                mounted.as_raw_fd(),
                c"".as_ptr(),
                libc::FSPICK_EMPTY_PATH | libc::FSPICK_CLOEXEC,
            )
        };
        descriptor(context).map(Self)
    }

    /// Applies to the file system what was set since [`Self::pick`].
    pub fn reconfigure(&self) -> io::Result<()> {
        // SAFETY: FSCONFIG_CMD_RECONFIGURE takes no key or value.
        done(unsafe {
            libc::syscall(
                libc::SYS_fsconfig,
                self.0.as_raw_fd(),
                libc::FSCONFIG_CMD_RECONFIGURE,
                std::ptr::null::<libc::c_char>(),
                std::ptr::null::<c_void>(),
                0,
            )
        })
    }

    pub fn mount(&self, attributes: u64) -> io::Result<OwnedFd> {
        // SAFETY: FSCONFIG_CMD_CREATE takes no key or value.
        done(unsafe {
            libc::syscall(
                libc::SYS_fsconfig,
                self.0.as_raw_fd(),
                libc::FSCONFIG_CMD_CREATE,
                std::ptr::null::<libc::c_char>(),
                std::ptr::null::<c_void>(),
                0,
            )
        })?;
        // SAFETY: fsmount takes the created context, flags and mount attributes.
        descriptor(unsafe {
            libc::syscall(
                libc::SYS_fsmount,
                self.0.as_raw_fd(),
                libc::FSMOUNT_CLOEXEC,
                attributes,
            )
        })
    }
}

pub fn detached(kind: &str) -> io::Result<OwnedFd> {
    Context::open(kind)?.mount(0)
}

pub fn attach(mount: BorrowedFd<'_>, at: &CStr) -> io::Result<()> {
    // SAFETY: move_mount takes the detached mount by descriptor and a C string path.
    done(unsafe {
        libc::syscall(
            libc::SYS_move_mount,
            mount.as_raw_fd(),
            c"".as_ptr(),
            libc::AT_FDCWD,
            at.as_ptr(),
            libc::MOVE_MOUNT_F_EMPTY_PATH,
        )
    })
}

/// Attaches the detached mount at `name` in the open directory `holding`, a
/// link at the name not followed.
pub fn attach_at(mount: BorrowedFd<'_>, holding: BorrowedFd<'_>, name: &CStr) -> io::Result<()> {
    // SAFETY: move_mount takes the detached mount by descriptor, an open directory and a C
    // string name in it.
    done(unsafe {
        libc::syscall(
            libc::SYS_move_mount,
            mount.as_raw_fd(),
            c"".as_ptr(),
            holding.as_raw_fd(),
            name.as_ptr(),
            libc::MOVE_MOUNT_F_EMPTY_PATH,
        )
    })
}

pub fn clone_tree(at: &CStr) -> io::Result<OwnedFd> {
    // SAFETY: open_tree takes a C string path and flags.
    descriptor(unsafe {
        libc::syscall(
            libc::SYS_open_tree,
            libc::AT_FDCWD,
            at.as_ptr(),
            libc::OPEN_TREE_CLONE | libc::OPEN_TREE_CLOEXEC | libc::AT_RECURSIVE as libc::c_uint,
        )
    })
}

pub fn open_at(directory: BorrowedFd<'_>, name: &CStr, flags: libc::c_int) -> io::Result<OwnedFd> {
    // SAFETY: openat takes an open directory and a C string name.
    descriptor(libc::c_long::from(unsafe {
        libc::openat(
            directory.as_raw_fd(),
            name.as_ptr(),
            flags | libc::O_CLOEXEC,
        )
    }))
}
