//! Experimental, local-only Vulkan contexts on the existing virtio GPU.
//! The guest cannot select the renderer executable or a guest physical
//! address. The PCI transport chooses a window and MAP_BLOB gives an offset.
mod proxy;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::mem::ManuallyDrop;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use kvm_bindings::kvm_userspace_memory_region;
use kvm_ioctls::VmFd;
use proxy::Proxy;
use virtio_bindings::virtio_gpu::{
    VIRTIO_GPU_BLOB_FLAG_USE_MAPPABLE as MAPPABLE, VIRTIO_GPU_BLOB_FLAG_USE_SHAREABLE as SHAREABLE,
    VIRTIO_GPU_BLOB_MEM_HOST3D, VIRTIO_GPU_CAPSET_VENUS as VENUS, VIRTIO_GPU_CAPSET_VIRGL2,
    VIRTIO_GPU_F_CONTEXT_INIT, VIRTIO_GPU_F_RESOURCE_BLOB, VIRTIO_GPU_FLAG_FENCE as FENCE,
    VIRTIO_GPU_FLAG_INFO_RING_IDX as RING,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_CTX_ATTACH_RESOURCE as ATTACH,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_CTX_CREATE as CREATE,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_CTX_DESTROY as DESTROY,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_CTX_DETACH_RESOURCE as DETACH,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_GET_CAPSET as GET_CAPS,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_GET_CAPSET_INFO as GET_INFO,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_RESOURCE_CREATE_2D as CREATE_2D,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_RESOURCE_CREATE_3D as CREATE_3D,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_RESOURCE_CREATE_BLOB as BLOB,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_RESOURCE_MAP_BLOB as MAP,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_RESOURCE_UNMAP_BLOB as UNMAP,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_RESOURCE_UNREF as UNREF,
    virtio_gpu_ctrl_type_VIRTIO_GPU_CMD_SUBMIT_3D as SUBMIT,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_ERR_INVALID_CONTEXT_ID as BAD_CONTEXT,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_ERR_INVALID_PARAMETER as BAD_PARAM,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_ERR_INVALID_RESOURCE_ID as BAD_RESOURCE,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_ERR_OUT_OF_MEMORY as NO_MEMORY,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_ERR_UNSPEC as ERROR,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_OK_CAPSET as CAPS,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_OK_CAPSET_INFO as INFO,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_OK_MAP_INFO as MAPPED,
    virtio_gpu_ctrl_type_VIRTIO_GPU_RESP_OK_NODATA as OK,
};

pub(super) const FEATURES: u64 =
    (1 << VIRTIO_GPU_F_RESOURCE_BLOB) | (1 << VIRTIO_GPU_F_CONTEXT_INIT);
const GIB: u64 = 1 << 30;
const PAGE: u64 = 4096;
const MAX_CONTEXTS: usize = 16;
const MAX_BLOBS: usize = 4096;
const HEADER: usize = 24;

// Selected by the trusted host before PCI enumeration. This is an address
// window and an aggregate blob limit, not a reservation of physical VRAM.
fn window_size(value: Option<&OsStr>) -> Result<u64> {
    let Some(value) = value else {
        return Ok(GIB);
    };
    match value.to_str() {
        Some("1024") => Ok(GIB),
        Some("2048") => Ok(2 * GIB),
        Some("4096") => Ok(4 * GIB),
        Some("8192") => Ok(8 * GIB),
        _ => anyhow::bail!("VIRTAX_VENUS_HOSTMEM_MIB must be 1024, 2048, 4096 or 8192"),
    }
}

struct Blob {
    owner: u32,
    size: u64,
    flags: u32,
    mapping: Option<(u32, u64)>, // KVM slot, offset in BAR2
}

pub(super) struct Venus {
    proxy: ManuallyDrop<Proxy>,
    caps: Vec<u32>,
    vm: Arc<VmFd>,
    slots: Range<u32>,
    pub(super) window_size: u64,
    base: Option<u64>,
    contexts: BTreeSet<u32>,
    blobs: BTreeMap<u32, Blob>,
    gl_contexts: BTreeSet<u32>,
    gl_resources: BTreeSet<u32>,
    bytes: u64,
    reported_limit: bool,
}

fn word(data: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        data[offset..offset + 4]
            .try_into()
            .expect("validated command word"),
    )
}

fn long(data: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        data[offset..offset + 8]
            .try_into()
            .expect("validated command field"),
    )
}

// Validate the entire packet before accessing any command-specific fields
// or changing resource ownership. Other VirGL requests go to its own decoder.
fn valid_packet(cmd: u32, data: &[u8]) -> bool {
    match cmd {
        GET_INFO | GET_CAPS | ATTACH | DETACH | UNREF | UNMAP => data.len() == 32,
        CREATE => data.len() == 96 && word(data, 24) <= 64,
        DESTROY => data.len() == HEADER,
        MAP => data.len() == 40,
        BLOB => data.len() == 56,
        SUBMIT => {
            data.len() >= 32
                && data.len().is_multiple_of(4)
                && word(data, 24) as usize == data.len() - 32
        }
        _ => true,
    }
}

fn blob_args(data: &[u8]) -> Option<(u32, u64, u64)> {
    if word(data, 28) != VIRTIO_GPU_BLOB_MEM_HOST3D || word(data, 36) != 0 {
        return None;
    }
    let flags = word(data, 32);
    let memory = long(data, 40);
    let size = long(data, 48);
    if flags & !(MAPPABLE | SHAREABLE) != 0
        || (memory == 0 && flags != MAPPABLE)
        || size == 0
        || !size.is_multiple_of(PAGE)
    {
        return None;
    }
    Some((flags, memory, size))
}

// Linux needs the original fence even on a rejected request.
fn reply(header: &[u8], code: u32, extra: &[u32]) -> Vec<u8> {
    let mut response = vec![0; HEADER];
    response[..4].copy_from_slice(&code.to_le_bytes());
    let flags = word(header, 4);
    if flags & FENCE != 0 {
        response[4..8].copy_from_slice(&(flags & (FENCE | RING)).to_le_bytes());
        response[8..20].copy_from_slice(&header[8..20]);
        if flags & RING != 0 {
            response[20] = header[20];
        }
    }
    for value in extra {
        response.extend_from_slice(&value.to_le_bytes());
    }
    response
}

fn available(
    blobs: &BTreeMap<u32, Blob>,
    slots: Range<u32>,
    window_size: u64,
    offset: u64,
    size: u64,
) -> Option<u32> {
    let end = offset.checked_add(size)?;
    if !offset.is_multiple_of(PAGE) || size == 0 || !size.is_multiple_of(PAGE) || end > window_size
    {
        return None;
    }
    let mut used = BTreeSet::new();
    for blob in blobs.values() {
        if let Some((slot, start)) = blob.mapping {
            if offset < start.checked_add(blob.size)? && start < end {
                return None;
            }
            used.insert(slot);
        }
    }
    slots.into_iter().find(|slot| !used.contains(slot))
}

fn fits_blob_budget(count: usize, bytes: u64, size: u64, window: u64) -> bool {
    count < MAX_BLOBS && bytes.checked_add(size).is_some_and(|total| total <= window)
}

impl Venus {
    pub fn new(server: &Path, vm: Arc<VmFd>, slots: Range<u32>) -> Result<Self> {
        ensure!(!slots.is_empty(), "no available KVM slots for Venus");
        let window_size = window_size(std::env::var_os("VIRTAX_VENUS_HOSTMEM_MIB").as_deref())?;
        // SAFETY: sysconf takes only a constant selector.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        ensure!(
            page_size == PAGE as libc::c_long,
            "Venus requires 4 KiB pages"
        );
        let proxy = Proxy::start(server)?;
        let caps = proxy.caps()?;
        tracing::info!(?slots, window_size, "Venus enabled, VM snapshots disabled");
        Ok(Self {
            proxy: ManuallyDrop::new(proxy),
            caps,
            vm,
            slots,
            window_size,
            base: None,
            contexts: BTreeSet::new(),
            blobs: BTreeMap::new(),
            gl_contexts: BTreeSet::new(),
            gl_resources: BTreeSet::new(),
            bytes: 0,
            reported_limit: false,
        })
    }

    pub fn locate(&mut self, base: u64) -> Result<()> {
        ensure!(
            base.is_multiple_of(self.window_size) && base.checked_add(self.window_size).is_some(),
            "invalid Venus BAR"
        );
        ensure!(
            self.base.is_none_or(|old| old == base),
            "Venus BAR moved while in use"
        );
        self.base = Some(base);
        Ok(())
    }

    pub fn check(&mut self) -> Result<()> {
        self.proxy.check()
    }

    fn map(&mut self, id: u32, offset: u64) -> Result<Option<u32>> {
        let Some(blob) = self.blobs.get(&id) else {
            return Ok(None);
        };
        if blob.mapping.is_some() || blob.flags & MAPPABLE == 0 {
            tracing::debug!(
                id,
                flags = blob.flags,
                "Venus blob is already mapped or not mappable"
            );
            return Ok(None);
        }
        let Some(slot) = available(
            &self.blobs,
            self.slots.clone(),
            self.window_size,
            offset,
            blob.size,
        ) else {
            tracing::warn!(
                id,
                offset,
                size = blob.size,
                "no available slot for Venus blob"
            );
            return Ok(None);
        };
        let base = self.base.context("missing Venus BAR")?;
        let Some((address, actual, info)) = self.proxy.map(id) else {
            tracing::warn!(id, "Venus renderer could not map blob");
            return Ok(None);
        };
        let entry = kvm_userspace_memory_region {
            slot,
            flags: 0,
            guest_phys_addr: base + offset,
            memory_size: blob.size,
            userspace_addr: address,
        };
        let valid = actual >= blob.size
            && address != 0
            && address.is_multiple_of(PAGE)
            && address.checked_add(blob.size).is_some();
        // SAFETY: only expose a validated, page-aligned prefix of a live
        // renderer mapping. The slot stays reserved until unmap removes it.
        if valid && let Err(error) = unsafe { self.vm.set_user_memory_region(entry) } {
            tracing::warn!(id, slot, %error, "KVM rejected Venus mapping");
        } else if valid {
            self.blobs.get_mut(&id).expect("live mapped blob").mapping = Some((slot, offset));
            return Ok(Some(info));
        } else {
            tracing::warn!(
                id,
                actual,
                size = blob.size,
                alignment = address % PAGE,
                "invalid Venus backing memory"
            );
        }
        self.proxy.unmap(id)?;
        Ok(None)
    }

    fn unmap(&mut self, id: u32) -> Result<()> {
        let blob = self.blobs.get_mut(&id).context("unknown Venus mapping")?;
        if let Some((slot, _)) = blob.mapping {
            let entry = kvm_userspace_memory_region {
                slot,
                ..Default::default()
            };
            // SAFETY: size zero deletes only the slot reserved by map above.
            // Never release the backing allocation if KVM still references it.
            unsafe { self.vm.set_user_memory_region(entry) }
                .context("removing a Venus KVM slot")?;
            blob.mapping = None;
            self.proxy.unmap(id)?;
        }
        Ok(())
    }

    fn release(&mut self, id: u32) -> Result<()> {
        self.unmap(id)?;
        self.proxy.unref(id);
        self.bytes -= self.blobs.remove(&id).expect("live released blob").size;
        Ok(())
    }

    pub fn reset(&mut self) -> Result<()> {
        while let Some(&id) = self.blobs.keys().next() {
            self.release(id)?;
        }
        for ctx in std::mem::take(&mut self.contexts) {
            self.proxy.destroy(ctx);
        }
        self.gl_contexts.clear();
        self.gl_resources.clear();
        self.base = None;
        self.reported_limit = false;
        Ok(())
    }

    fn create_blob(&mut self, ctx: u32, id: u32, data: &[u8]) -> u32 {
        if !self.contexts.contains(&ctx) {
            return BAD_CONTEXT;
        }
        if id == 0 || self.blobs.contains_key(&id) || self.gl_resources.contains(&id) {
            return BAD_RESOURCE;
        }
        let Some((flags, memory, size)) = blob_args(data) else {
            return BAD_PARAM;
        };
        if !fits_blob_budget(self.blobs.len(), self.bytes, size, self.window_size) {
            // The guest sees a generic out-of-device-memory error. Record the
            // actual limit once per device reset, even if the client retries.
            if !self.reported_limit {
                tracing::warn!(
                    ctx,
                    id,
                    requested_bytes = size,
                    live_bytes = self.bytes,
                    window_bytes = self.window_size,
                    live_blobs = self.blobs.len(),
                    max_blobs = MAX_BLOBS,
                    "Venus host blob limit reached"
                );
                self.reported_limit = true;
            }
            return NO_MEMORY;
        }
        if !self.proxy.blob(id, ctx, flags, memory, size) {
            return ERROR;
        }
        self.bytes += size;
        self.blobs.insert(
            id,
            Blob {
                owner: ctx,
                size,
                flags,
                mapping: None,
            },
        );
        OK
    }

    pub fn control(
        &mut self,
        data: &[u8],
        gl: impl FnOnce(&[u8]) -> Result<Vec<u8>>,
    ) -> Result<Vec<u8>> {
        ensure!(data.len() >= HEADER, "short GPU command");
        let cmd = word(data, 0);
        let flags = word(data, 4);
        let ctx = word(data, 16);
        let ring = if flags & RING != 0 {
            u32::from(data[20])
        } else {
            0
        };
        let answer = |code| Ok(reply(data, code, &[]));
        if flags & !(FENCE | RING) != 0 || ring >= 64 || !valid_packet(cmd, data) {
            return answer(BAD_PARAM);
        }
        let venus = self.contexts.contains(&ctx);
        let id = if data.len() >= 32 { word(data, 24) } else { 0 };
        if matches!(cmd, MAP | UNMAP | UNREF)
            && ctx != 0
            && self.blobs.get(&id).is_some_and(|blob| blob.owner != ctx)
        {
            return answer(BAD_RESOURCE);
        }
        match cmd {
            GET_INFO if id == 2 => {
                return Ok(reply(
                    data,
                    INFO,
                    &[VENUS, 0, (self.caps.len() * 4) as u32, 0],
                ));
            }
            GET_CAPS if id == VENUS => {
                if word(data, 28) != 0 {
                    return answer(BAD_PARAM);
                }
                return Ok(reply(data, CAPS, &self.caps));
            }
            CREATE => {
                if ctx == 0 || venus || self.gl_contexts.contains(&ctx) {
                    return answer(BAD_CONTEXT);
                }
                let cap = word(data, 28);
                if cap == VENUS {
                    if self.contexts.len() >= MAX_CONTEXTS {
                        return answer(NO_MEMORY);
                    }
                    if !self.proxy.create(ctx) {
                        return answer(ERROR);
                    }
                    self.contexts.insert(ctx);
                    return answer(OK);
                }
                if cap > VIRTIO_GPU_CAPSET_VIRGL2 {
                    return answer(BAD_PARAM);
                }
                // The standard helper has its own VirGL1/2 context selection.
                let mut request = data.to_vec();
                request[28..32].fill(0);
                let response = gl(&request)?;
                if word(&response, 0) == OK {
                    self.gl_contexts.insert(ctx);
                }
                return Ok(response);
            }
            DESTROY if venus => {
                self.proxy.destroy(ctx);
                self.contexts.remove(&ctx);
                for blob in self.blobs.values_mut().filter(|b| b.owner == ctx) {
                    blob.owner = 0;
                }
                return answer(OK);
            }
            BLOB => return answer(self.create_blob(ctx, id, data)),
            MAP => {
                if let Some(info) = self.map(id, long(data, 32))? {
                    return Ok(reply(data, MAPPED, &[info, 0]));
                }
                return answer(BAD_PARAM);
            }
            UNMAP if self.blobs.contains_key(&id) => {
                self.unmap(id)?;
                return answer(OK);
            }
            UNMAP => return answer(BAD_PARAM),
            UNREF if self.blobs.contains_key(&id) => {
                self.release(id)?;
                return answer(OK);
            }
            // Linux releases a framebuffer GEM handle even when it never
            // created a 3D context on that file. Nothing was attached.
            DETACH
                if ctx != 0
                    && !venus
                    && !self.gl_contexts.contains(&ctx)
                    && self.gl_resources.contains(&id) =>
            {
                return answer(OK);
            }
            ATTACH | DETACH if venus || self.blobs.contains_key(&id) => {
                // CREATE_BLOB already attached it. Keep only owner-local
                // resources, with final detachment on UNREF or CTX_DESTROY.
                if !venus || !self.blobs.get(&id).is_some_and(|b| b.owner == ctx) {
                    return answer(BAD_RESOURCE);
                }
                return answer(OK);
            }
            SUBMIT if venus => {
                // Linux also sends an empty submission just to place a fence.
                if id != 0 {
                    self.proxy.submit(ctx, &data[32..])?;
                }
                if flags & FENCE != 0 {
                    self.proxy.fence(ctx, ring, long(data, 8))?;
                }
                return answer(OK);
            }
            CREATE_2D | CREATE_3D if self.blobs.contains_key(&id) => return answer(BAD_RESOURCE),
            _ if venus => return answer(BAD_PARAM),
            _ => {}
        }
        let response = gl(data)?;
        if word(&response, 0) == OK {
            match cmd {
                DESTROY => {
                    self.gl_contexts.remove(&ctx);
                }
                CREATE_2D | CREATE_3D => {
                    self.gl_resources.insert(id);
                }
                UNREF => {
                    self.gl_resources.remove(&id);
                }
                _ => {}
            }
        }
        Ok(response)
    }
}

impl Drop for Venus {
    fn drop(&mut self) {
        if let Err(error) = self.reset() {
            // KVM might still reference a live mapping. Keep its owner (and
            // the process-wide renderer claim) until this VMM exits.
            tracing::error!(%error, "retaining Venus mappings after cleanup failure");
            return;
        }
        // SAFETY: all mapped slots are gone, and this is the only drop.
        unsafe { ManuallyDrop::drop(&mut self.proxy) };
    }
}
