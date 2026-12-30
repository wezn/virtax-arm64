//! What vx does its own way on each system: where it keeps what vx login leaves, and who may read it; a terminal set
//! raw or set not to echo; the signals that stop it, and the window's size as it changes; a file's name in bytes.
//! Everything else of vx is the same on every system.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::failure::Failure;

fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The directory vx keeps its own files in for the person running it: `$XDG_CONFIG_HOME/virtax` or
/// `~/.config/virtax` on Unix, `%LOCALAPPDATA%\virtax` on Windows (the person's own files, which stay on this
/// computer).
pub fn own_directory() -> Option<PathBuf> {
    #[cfg(unix)]
    let base = variable("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| variable("HOME").map(|home| PathBuf::from(home).join(".config")));
    #[cfg(windows)]
    let base = variable("LOCALAPPDATA").map(PathBuf::from);
    Some(base?.join("virtax"))
}

/// Ends standard output, so that what reads it sees its end (a ProxyCommand's ssh, a pipe): what vx writes there
/// after goes nowhere. Best-effort.
pub fn end_stdout() {
    if let Err(error) = io::Write::flush(&mut io::stdout()) {
        crate::out::unwritten(&error);
    }
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        if let Ok(nothing) = fs::OpenOptions::new().write(true).open("/dev/null") {
            // SAFETY: both are the process's own descriptors; dup2 puts /dev/null where standard output was, which
            // closes standard output's own and leaves descriptor 1 a sink, never another file opened later.
            unsafe { nix::libc::dup2(nothing.as_raw_fd(), 1) };
        }
    }
    #[cfg(windows)]
    windows::end_stdout();
}

/// DIRECTORY made, if it is not there, and readable by the person running vx alone, best-effort.
pub fn own_directory_made(directory: &Path) -> io::Result<()> {
    fs::create_dir_all(directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(directory, fs::Permissions::from_mode(0o700));
    }
    #[cfg(windows)]
    let _ = windows::own_alone(directory);
    Ok(())
}

/// A new file at PATH, empty, that the person running vx alone can read or write: mode 0600 on Unix; on Windows an
/// access list of its own that grants that person alone, inheriting nothing.
pub fn own_file(path: &Path) -> io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let file = options.mode(0o600).open(path)?;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        Ok(file)
    }
    #[cfg(windows)]
    {
        let file = options.open(path)?;
        windows::own_alone(path)?;
        Ok(file)
    }
}

/// Whatever the program's own terminal needs before vx writes to it: on Windows, the console told to read the
/// colours and moves vx writes (virtual terminal processing), on each of standard output and error that is one.
pub fn prepare() {
    #[cfg(windows)]
    windows::virtual_terminal();
}

/// The terminal on standard input set raw for as long as this lives: every key as it is typed, Ctrl-C among them,
/// to be sent on; set back as it was when dropped.
pub struct Raw {
    #[cfg(unix)]
    saved: nix::sys::termios::Termios,
    #[cfg(windows)]
    saved: windows::Saved,
}

impl Raw {
    pub fn enter() -> Result<Self, Failure> {
        #[cfg(unix)]
        {
            use nix::sys::termios::{self, SetArg};
            let stdin = io::stdin();
            let unset = |error: nix::Error| {
                Failure::unavailable(format!("the terminal cannot be set: {error}"))
            };
            let saved = termios::tcgetattr(&stdin).map_err(unset)?;
            let mut raw = saved.clone();
            termios::cfmakeraw(&mut raw);
            termios::tcsetattr(&stdin, SetArg::TCSANOW, &raw).map_err(unset)?;
            Ok(Self { saved })
        }
        #[cfg(windows)]
        {
            let saved = windows::raw().map_err(|error| {
                Failure::unavailable(format!("the terminal cannot be set: {error}"))
            })?;
            Ok(Self { saved })
        }
    }
}

impl Drop for Raw {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let _ = nix::sys::termios::tcsetattr(
                io::stdin(),
                nix::sys::termios::SetArg::TCSANOW,
                &self.saved,
            );
        }
        #[cfg(windows)]
        self.saved.restore();
    }
}

/// The terminal on standard input set not to show what is typed, a line at a time, for as long as this lives.
pub struct Hidden {
    #[cfg(unix)]
    saved: nix::sys::termios::Termios,
    #[cfg(windows)]
    saved: windows::Saved,
}

impl Hidden {
    pub fn enter() -> Result<Self, Failure> {
        let unread = |error: String| {
            Failure::invalid("standard input cannot be read").detail("error", error)
        };
        #[cfg(unix)]
        {
            use nix::sys::termios::{self, LocalFlags, SetArg};
            let stdin = io::stdin();
            let saved = termios::tcgetattr(&stdin).map_err(|error| unread(error.to_string()))?;
            let mut hidden = saved.clone();
            hidden.local_flags.remove(LocalFlags::ECHO);
            hidden.local_flags.insert(LocalFlags::ECHONL);
            termios::tcsetattr(&stdin, SetArg::TCSANOW, &hidden)
                .map_err(|error| unread(error.to_string()))?;
            Ok(Self { saved })
        }
        #[cfg(windows)]
        {
            let saved = windows::hidden().map_err(|error| unread(error.to_string()))?;
            Ok(Self { saved })
        }
    }
}

impl Drop for Hidden {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            let _ = nix::sys::termios::tcsetattr(
                io::stdin(),
                nix::sys::termios::SetArg::TCSANOW,
                &self.saved,
            );
        }
        #[cfg(windows)]
        {
            self.saved.restore();
            // The line's end, which Unix's terminal shows of a hidden line (ECHONL) and Windows' console does not.
            use std::io::Write as _;
            let _ = io::stderr().write_all(b"\r\n");
        }
    }
}

/// What asks vx to stop, or tells it the window changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    /// Ctrl-C: SIGINT on Unix, CTRL_C_EVENT on Windows.
    Interrupt,
    /// SIGTERM on Unix; on Windows Ctrl-Break, or the computer shutting down.
    Terminate,
    /// SIGHUP on Unix; on Windows the console closed.
    Hangup,
    /// The window's size changed: SIGWINCH on Unix; on Windows the size, read four times a second, is another.
    Resized,
}

fn cannot_listen(_: io::Error) -> Failure {
    Failure::unavailable("vx cannot listen for signals")
}

/// Ctrl-C alone, for a command that stops on it.
pub struct Interrupt {
    #[cfg(unix)]
    signal: tokio::signal::unix::Signal,
    #[cfg(windows)]
    signal: tokio::signal::windows::CtrlC,
}

impl Interrupt {
    pub fn listen() -> Result<Self, Failure> {
        #[cfg(unix)]
        let signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt());
        #[cfg(windows)]
        let signal = tokio::signal::windows::ctrl_c();
        Ok(Self {
            signal: signal.map_err(cannot_listen)?,
        })
    }

    pub async fn recv(&mut self) -> Option<()> {
        self.signal.recv().await
    }

    /// What WORK gives, or None when Ctrl-C comes first: a call the machine
    /// never begins to answer still ends on an interrupt.
    pub async fn before<T>(
        &mut self,
        work: impl Future<Output = Result<T, Failure>>,
    ) -> Result<Option<T>, Failure> {
        tokio::select! {
            done = work => done.map(Some),
            _ = self.recv() => Ok(None),
        }
    }
}

/// Every signal of [`Signal`], for a command with a terminal or a stream it passes on.
pub struct Signals {
    #[cfg(unix)]
    kinds: [(Signal, tokio::signal::unix::Signal); 4],
    #[cfg(windows)]
    windows: windows::Signals,
}

impl Signals {
    /// The signals, the window's size among them when WINDOW is the size it has now.
    pub fn listen(window: Option<crate::inside::Window>) -> Result<Self, Failure> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let _ = window;
            let kind = |which: SignalKind| signal(which).map_err(cannot_listen);
            Ok(Self {
                kinds: [
                    (Signal::Interrupt, kind(SignalKind::interrupt())?),
                    (Signal::Terminate, kind(SignalKind::terminate())?),
                    (Signal::Hangup, kind(SignalKind::hangup())?),
                    (Signal::Resized, kind(SignalKind::window_change())?),
                ],
            })
        }
        #[cfg(windows)]
        Ok(Self {
            windows: windows::Signals::listen(window).map_err(cannot_listen)?,
        })
    }

    pub async fn next(&mut self) -> Signal {
        #[cfg(unix)]
        {
            let [(a, one), (b, two), (c, three), (d, four)] = &mut self.kinds;
            tokio::select! {
                _ = one.recv() => *a,
                _ = two.recv() => *b,
                _ = three.recv() => *c,
                _ = four.recv() => *d,
            }
        }
        #[cfg(windows)]
        self.windows.next().await
    }
}

#[cfg(windows)]
mod windows {
    use std::io;
    use std::path::Path;
    use std::time::Duration;

    use windows_sys::Win32::Foundation::{CloseHandle, GENERIC_ALL, HANDLE, LocalFree};
    use windows_sys::Win32::Security::Authorization::{
        EXPLICIT_ACCESS_W, NO_MULTIPLE_TRUSTEE, SE_FILE_OBJECT, SET_ACCESS, SetEntriesInAclW,
        SetNamedSecurityInfoW, TRUSTEE_IS_SID, TRUSTEE_IS_USER, TRUSTEE_W,
    };
    use windows_sys::Win32::Security::{
        ACL, DACL_SECURITY_INFORMATION, GetTokenInformation, NO_INHERITANCE,
        PROTECTED_DACL_SECURITY_INFORMATION, SUB_CONTAINERS_AND_OBJECTS_INHERIT, TOKEN_QUERY,
        TOKEN_USER, TokenUser,
    };
    use windows_sys::Win32::System::Console::{
        CONSOLE_MODE, DISABLE_NEWLINE_AUTO_RETURN, ENABLE_ECHO_INPUT, ENABLE_LINE_INPUT,
        ENABLE_PROCESSED_INPUT, ENABLE_VIRTUAL_TERMINAL_INPUT, ENABLE_VIRTUAL_TERMINAL_PROCESSING,
        GetConsoleMode, GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE,
        SetConsoleMode, SetStdHandle,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    use super::Signal;
    use crate::inside::Window;

    fn mode_of(handle: HANDLE) -> io::Result<CONSOLE_MODE> {
        let mut mode: CONSOLE_MODE = 0;
        // SAFETY: the handle is one of the process's own standard handles, and the mode lives through the call.
        if unsafe { GetConsoleMode(handle, &raw mut mode) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(mode)
    }

    fn set_mode(handle: HANDLE, mode: CONSOLE_MODE) -> io::Result<()> {
        // SAFETY: as above.
        if unsafe { SetConsoleMode(handle, mode) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Closes standard output's handle and leaves none in its place: the standard library writes to no handle as
    /// to a sink.
    pub fn end_stdout() {
        let handle = standard(STD_OUTPUT_HANDLE);
        // Where standard error is the same handle (a parent may give one for both), it is left open: closing it
        // would end standard error too, and the handle's value could be given to another.
        let shared = handle == standard(STD_ERROR_HANDLE);
        // SAFETY: the process's own standard output handle, replaced with none first so that nothing writes to it
        // after it is closed.
        unsafe {
            SetStdHandle(STD_OUTPUT_HANDLE, std::ptr::null_mut());
            if !handle.is_null() && !shared {
                CloseHandle(handle);
            }
        }
    }

    fn standard(which: u32) -> HANDLE {
        // SAFETY: GetStdHandle takes a constant and returns the process's own handle, or none.
        unsafe { GetStdHandle(which) }
    }

    /// Standard input's and standard output's console modes, as they were before vx changed them.
    pub struct Saved {
        input: CONSOLE_MODE,
        output: Option<CONSOLE_MODE>,
    }

    impl Saved {
        pub fn restore(&self) {
            let _ = set_mode(standard(STD_INPUT_HANDLE), self.input);
            if let Some(output) = self.output {
                let _ = set_mode(standard(STD_OUTPUT_HANDLE), output);
            }
        }
    }

    /// Raw: no line editing, no echo, Ctrl-C a key like any other, keys as the escape sequences a terminal sends;
    /// and the output reading the machine's own escape sequences.
    pub fn raw() -> io::Result<Saved> {
        let input = standard(STD_INPUT_HANDLE);
        let before = mode_of(input)?;
        let output = standard(STD_OUTPUT_HANDLE);
        let shown = mode_of(output).ok();
        set_mode(
            input,
            (before & !(ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT | ENABLE_PROCESSED_INPUT))
                | ENABLE_VIRTUAL_TERMINAL_INPUT,
        )?;
        if let Some(shown) = shown {
            let _ = set_mode(
                output,
                shown | ENABLE_VIRTUAL_TERMINAL_PROCESSING | DISABLE_NEWLINE_AUTO_RETURN,
            );
        }
        Ok(Saved {
            input: before,
            output: shown,
        })
    }

    /// A line at a time, not shown as it is typed.
    pub fn hidden() -> io::Result<Saved> {
        let input = standard(STD_INPUT_HANDLE);
        let before = mode_of(input)?;
        set_mode(input, before & !ENABLE_ECHO_INPUT)?;
        Ok(Saved {
            input: before,
            output: None,
        })
    }

    /// Virtual terminal processing on standard output and error, each where it is a console.
    pub fn virtual_terminal() {
        for which in [STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
            let handle = standard(which);
            if let Ok(mode) = mode_of(handle) {
                let _ = set_mode(handle, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING);
            }
        }
    }

    /// PATH's access list replaced by one that grants the person running vx alone everything, protected from what
    /// its directory would give it, and given on to what a directory holds.
    pub fn own_alone(path: &Path) -> io::Result<()> {
        use std::os::windows::ffi::OsStrExt;
        let mut token: HANDLE = std::ptr::null_mut();
        // SAFETY: the process's own pseudo-handle, asked for its token to read; the token lives until closed below.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &raw mut token) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut length = 0u32;
        // SAFETY: a first call with no buffer, which says how long the answer is.
        unsafe { GetTokenInformation(token, TokenUser, std::ptr::null_mut(), 0, &raw mut length) };
        let mut buffer = vec![0u8; length as usize];
        // SAFETY: the buffer is as long as the first call said, and lives through the call.
        let read = unsafe {
            GetTokenInformation(
                token,
                TokenUser,
                buffer.as_mut_ptr().cast(),
                length,
                &raw mut length,
            )
        };
        // SAFETY: the token is ours, opened above.
        unsafe { CloseHandle(token) };
        if read == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the buffer holds a TOKEN_USER, as GetTokenInformation wrote it; its SID points into the buffer.
        let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
        let access = EXPLICIT_ACCESS_W {
            grfAccessPermissions: GENERIC_ALL,
            grfAccessMode: SET_ACCESS,
            grfInheritance: if path.is_dir() {
                SUB_CONTAINERS_AND_OBJECTS_INHERIT
            } else {
                NO_INHERITANCE
            },
            Trustee: TRUSTEE_W {
                pMultipleTrustee: std::ptr::null_mut(),
                MultipleTrusteeOperation: NO_MULTIPLE_TRUSTEE,
                TrusteeForm: TRUSTEE_IS_SID,
                TrusteeType: TRUSTEE_IS_USER,
                ptstrName: user.User.Sid.cast(),
            },
        };
        let mut acl: *mut ACL = std::ptr::null_mut();
        // SAFETY: one entry, and a new list made from it alone; the list is freed below.
        let made =
            unsafe { SetEntriesInAclW(1, &raw const access, std::ptr::null(), &raw mut acl) };
        if made != 0 {
            return Err(io::Error::from_raw_os_error(made as i32));
        }
        let mut wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
        // SAFETY: the path is a NUL-ended wide string, and the list is the one made above.
        let set = unsafe {
            SetNamedSecurityInfoW(
                wide.as_mut_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                acl,
                std::ptr::null(),
            )
        };
        // SAFETY: the list was allocated by SetEntriesInAclW, which LocalFree frees.
        unsafe { LocalFree(acl.cast()) };
        match set {
            0 => Ok(()),
            error => Err(io::Error::from_raw_os_error(error as i32)),
        }
    }

    pub struct Signals {
        interrupt: tokio::signal::windows::CtrlC,
        broken: tokio::signal::windows::CtrlBreak,
        closed: tokio::signal::windows::CtrlClose,
        shutdown: tokio::signal::windows::CtrlShutdown,
        window: Option<Window>,
        every: tokio::time::Interval,
    }

    impl Signals {
        pub fn listen(window: Option<Window>) -> io::Result<Self> {
            Ok(Self {
                interrupt: tokio::signal::windows::ctrl_c()?,
                broken: tokio::signal::windows::ctrl_break()?,
                closed: tokio::signal::windows::ctrl_close()?,
                shutdown: tokio::signal::windows::ctrl_shutdown()?,
                window,
                every: tokio::time::interval(Duration::from_millis(250)),
            })
        }

        pub async fn next(&mut self) -> Signal {
            loop {
                tokio::select! {
                    _ = self.interrupt.recv() => return Signal::Interrupt,
                    _ = self.broken.recv() => return Signal::Terminate,
                    _ = self.shutdown.recv() => return Signal::Terminate,
                    _ = self.closed.recv() => return Signal::Hangup,
                    _ = self.every.tick(), if self.window.is_some() => {
                        let now = crate::inside::window();
                        if now.is_some() && now != self.window {
                            self.window = now;
                            return Signal::Resized;
                        }
                    }
                }
            }
        }
    }
}
