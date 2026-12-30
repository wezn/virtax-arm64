//! A single libvirglrenderer proxy per VMM. Vulkan commands run in the
//! external render server. The proxy can also load the host Vulkan driver
//! to import opaque device memory. Use only on a trusted local machine.
use std::cell::Cell;
use std::ffi::{c_char, c_int, c_void};
use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use libloading::Library;
use virtio_bindings::virtio_gpu::{VIRTIO_GPU_BLOB_MEM_HOST3D, VIRTIO_GPU_CAPSET_VENUS};

// virglrenderer 1.3.0, virglrenderer.h. Keep the callbacks and cookie
// at fixed addresses until cleanup. The proxy is polled synchronously.
#[repr(C)]
#[derive(Default)]
struct Callbacks {
    version: c_int,
    write_fence: Option<extern "C" fn(*mut c_void, u32)>,
    create_gl_context: Option<extern "C" fn(*mut c_void, c_int, *mut c_void) -> *mut c_void>,
    destroy_gl_context: Option<extern "C" fn(*mut c_void, *mut c_void)>,
    make_current: Option<extern "C" fn(*mut c_void, c_int, *mut c_void) -> c_int>,
    get_drm_fd: Option<extern "C" fn(*mut c_void) -> c_int>,
    write_context_fence: Option<extern "C" fn(*mut c_void, u32, u32, u64)>,
    get_server_fd: Option<extern "C" fn(*mut c_void, u32) -> c_int>,
    get_egl_display: Option<extern "C" fn(*mut c_void) -> *mut c_void>,
}

#[repr(C)]
struct Blob {
    resource: u32,
    context: u32,
    memory: u32,
    flags: u32,
    id: u64,
    size: u64,
    iovecs: *const libc::iovec,
    count: u32,
}

#[derive(Default)]
struct Cookie {
    socket: Cell<Option<OwnedFd>>,
    completed: Cell<Option<(u32, u32, u64)>>,
}

extern "C" fn server_fd(cookie: *mut c_void, version: u32) -> c_int {
    // SAFETY: init synchronously calls back with the live boxed cookie.
    let state = unsafe { &*cookie.cast::<Cookie>() };
    if version == 0
        && let Some(socket) = state.socket.take()
    {
        socket.into_raw_fd()
    } else {
        -1
    }
}

extern "C" fn retire(cookie: *mut c_void, context: u32, ring: u32, id: u64) {
    // SAFETY: no ASYNC_FENCE_CB. Only the polling thread accesses this box.
    let state = unsafe { &*cookie.cast::<Cookie>() };
    state.completed.set(Some((context, ring, id)));
}

macro_rules! api {
    ($($name:ident: ($($arg:ty),*) $(-> $result:ty)?),* $(,)?) => {
        struct Api {
            $($name: unsafe extern "C" fn($($arg),*) $(-> $result)?,)*
            _library: Library,
        }
        impl Api {
            fn load(path: &Path) -> Result<Self> {
                // SAFETY: the trusted worker selects its own libvirglrenderer.so.1,
                // never a guest path. The ABI below matches its public header.
                unsafe {
                    let lib = Library::new(path)?;
                    Ok(Self {
                        $($name: *lib.get(concat!("virgl_renderer_", stringify!($name)))?,)*
                        _library: lib,
                    })
                }
            }
        }
    };
}

api! {
    init: (*mut c_void, c_int, *mut Callbacks) -> c_int,
    cleanup: (*mut c_void),
    get_cap_set: (u32, *mut u32, *mut u32),
    fill_caps: (u32, u32, *mut c_void),
    context_create_with_flags: (u32, u32, u32, *const c_char) -> c_int,
    context_destroy: (u32),
    context_create_fence: (u32, u32, u32, u64) -> c_int,
    context_get_poll_fd: (u32) -> c_int,
    context_poll: (u32),
    submit_cmd: (*mut c_void, c_int, c_int) -> c_int,
    resource_create_blob: (*const Blob) -> c_int,
    resource_get_map_info: (u32, *mut u32) -> c_int,
    resource_map: (u32, *mut *mut c_void, *mut u64) -> c_int,
    resource_unmap: (u32) -> c_int,
    resource_unref: (u32),
}

static TAKEN: AtomicBool = AtomicBool::new(false);

struct Claim;
impl Drop for Claim {
    fn drop(&mut self) {
        TAKEN.store(false, Ordering::Release);
    }
}

pub(super) struct Proxy {
    api: Api,
    child: Child,
    cookie: Box<Cookie>,
    _callbacks: Box<Callbacks>,
    _claim: Claim,
}

fn pair() -> Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1; 2];
    // SAFETY: two slots are available for the newly owned descriptors.
    let rc = unsafe {
        libc::socketpair(
            libc::AF_UNIX,
            libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC,
            0,
            fds.as_mut_ptr(),
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: socketpair returned two distinct owned file descriptors.
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

impl Proxy {
    pub fn start(server: &Path) -> Result<Self> {
        ensure!(
            server.is_absolute(),
            "Venus needs an absolute render server path"
        );
        ensure!(
            !TAKEN.swap(true, Ordering::Acquire),
            "a Venus proxy is already active"
        );
        let claim = Claim;
        let api = Api::load(&server.with_file_name("libvirglrenderer.so.1"))?;
        let (client, remote) = pair()?;
        let mut child = Command::new(server)
            .args(["--socket-fd", "0"])
            .stdin(Stdio::from(remote))
            .stdout(Stdio::null())
            .spawn()
            .context("starting Venus render server")?;
        let cookie = Box::new(Cookie {
            socket: Cell::new(Some(client)),
            completed: Cell::new(None),
        });
        let mut callbacks = Box::new(Callbacks {
            version: 3,
            write_context_fence: Some(retire),
            get_server_fd: Some(server_fd),
            ..Default::default()
        });
        const THREAD_SYNC: i32 = 1 << 1;
        const EXTERNAL_BLOB: i32 = 1 << 5;
        const VENUS: i32 = 1 << 6;
        const NO_VIRGL: i32 = 1 << 7;
        const RENDER_SERVER: i32 = 1 << 9;
        let flags = THREAD_SYNC | EXTERNAL_BLOB | VENUS | NO_VIRGL | RENDER_SERVER;
        // SAFETY: the two boxes outlive the initialized library and it has
        // exclusive access to its process-global tables through this proxy.
        let rc = unsafe {
            (api.init)(
                (&raw const *cookie).cast_mut().cast(),
                flags,
                &mut *callbacks,
            )
        };
        if rc != 0 {
            let _ = child.kill();
            let _ = child.wait();
            anyhow::bail!("initializing the Venus renderer failed ({rc})");
        }
        let mut proxy = Self {
            api,
            child,
            cookie,
            _callbacks: callbacks,
            _claim: claim,
        };
        ensure!(
            proxy.cookie.socket.take().is_none(),
            "renderer did not take the private socket"
        );
        proxy.check()?;
        Ok(proxy)
    }

    pub fn check(&mut self) -> Result<()> {
        if let Some(status) = self.child.try_wait()? {
            anyhow::bail!("the Venus render server exited with {status}");
        }
        Ok(())
    }

    pub fn caps(&self) -> Result<Vec<u32>> {
        let (mut version, mut bytes) = (0, 0);
        // SAFETY: valid output pointers, followed by an aligned buffer sized
        // by the same library for the same capset and version.
        unsafe {
            (self.api.get_cap_set)(VIRTIO_GPU_CAPSET_VENUS, &mut version, &mut bytes);
            ensure!(
                version == 0 && (4..=65536).contains(&bytes) && bytes % 4 == 0,
                "invalid Venus capabilities"
            );
            let mut data = vec![0u32; bytes as usize / 4];
            (self.api.fill_caps)(VIRTIO_GPU_CAPSET_VENUS, version, data.as_mut_ptr().cast());
            ensure!(data[0] != 0, "empty Venus capability set");
            Ok(data)
        }
    }

    pub fn create(&mut self, ctx: u32) -> bool {
        // SAFETY: valid constant name with explicit byte length.
        unsafe {
            (self.api.context_create_with_flags)(
                ctx,
                VIRTIO_GPU_CAPSET_VENUS,
                6,
                c"virtax".as_ptr(),
            ) == 0
        }
    }

    pub fn destroy(&mut self, ctx: u32) {
        // SAFETY: the caller tracks live context IDs.
        unsafe { (self.api.context_destroy)(ctx) }
    }

    pub fn blob(&mut self, resource: u32, context: u32, flags: u32, id: u64, size: u64) -> bool {
        let args = Blob {
            resource,
            context,
            memory: VIRTIO_GPU_BLOB_MEM_HOST3D,
            flags,
            id,
            size,
            iovecs: std::ptr::null(),
            count: 0,
        };
        // SAFETY: this call copies the arguments. HOST3D takes no guest iovecs.
        unsafe { (self.api.resource_create_blob)(&args) == 0 }
    }

    pub fn map(&mut self, resource: u32) -> Option<(u64, u64, u32)> {
        let mut ptr = std::ptr::null_mut();
        let (mut len, mut info) = (0, 0);
        // SAFETY: valid out pointers. Only the KVM slot registration uses
        // this address. The caller removes the slot before unmap or unref.
        unsafe {
            if (self.api.resource_get_map_info)(resource, &mut info) != 0
                || (self.api.resource_map)(resource, &mut ptr, &mut len) != 0
            {
                return None;
            }
        }
        Some((ptr.addr() as u64, len, info))
    }

    pub fn unmap(&mut self, resource: u32) -> Result<()> {
        // SAFETY: all KVM references to the mapping have been removed.
        let rc = unsafe { (self.api.resource_unmap)(resource) };
        ensure!(rc == 0, "Venus unmap failed");
        Ok(())
    }

    pub fn unref(&mut self, resource: u32) {
        // SAFETY: the caller owns this live, unmapped resource.
        unsafe { (self.api.resource_unref)(resource) }
    }

    pub fn submit(&mut self, ctx: u32, commands: &[u8]) -> Result<()> {
        // The C interface requires a word-aligned, writable command buffer.
        let mut commands: Vec<u32> = commands
            .as_chunks::<4>()
            .0
            .iter()
            .copied()
            .map(u32::from_ne_bytes)
            .collect();
        let words = c_int::try_from(commands.len())?;
        // SAFETY: the proxy copies the packet to its socket during this call.
        let rc =
            unsafe { (self.api.submit_cmd)(commands.as_mut_ptr().cast(), ctx as c_int, words) };
        ensure!(rc == 0, "Venus command submission failed ({rc})");
        Ok(())
    }

    pub fn fence(&mut self, ctx: u32, ring: u32, id: u64) -> Result<()> {
        self.cookie.completed.set(None);
        // SAFETY: one live context and at most one outstanding fence.
        let rc = unsafe { (self.api.context_create_fence)(ctx, 0, ring, id) };
        ensure!(rc == 0, "could not submit Venus fence ({rc})");
        // THREAD_SYNC supplies a borrowed eventfd per context. Reading the
        // timeline first also handles completions that raced the submission.
        // SAFETY: no other thread can destroy this context while we wait.
        let fd = unsafe { (self.api.context_get_poll_fd)(ctx) };
        ensure!(fd >= 0, "Venus context has no fence eventfd");
        let mut event = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            // SAFETY: synchronous polling invokes retire on this thread.
            unsafe { (self.api.context_poll)(ctx) };
            if let Some(done) = self.cookie.completed.take() {
                ensure!(done == (ctx, ring, id), "unexpected Venus fence completion");
                return Ok(());
            }
            let left = deadline.saturating_duration_since(Instant::now());
            ensure!(!left.is_zero(), "Venus fence timed out");
            // SAFETY: one live pollfd. The proxy drains it in context_poll.
            let rc = unsafe { libc::poll(&mut event, 1, left.as_millis().clamp(1, 1000) as c_int) };
            if rc < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted {
                    return Err(error.into());
                }
            } else if rc == 0 {
                self.check()?;
            } else {
                ensure!(event.revents == libc::POLLIN, "Venus fence eventfd failed");
            }
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        // SAFETY: exclusive owner, callbacks still live, all KVM slots removed.
        unsafe { (self.api.cleanup)((&raw const *self.cookie).cast_mut().cast()) };
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
