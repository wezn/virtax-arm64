use anyhow::Context;
use virtax_machine::HostFile;
use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::image::{HEADER, Header};
use super::{layout, tree};
use crate::fitting::InterruptController;

pub struct Kernel<'a> {
    pub kernel: &'a HostFile,
    pub command_line: &'a str,
    pub initramfs: Option<&'a HostFile>,
}

pub struct Loaded {
    pub entry: u64,
    pub tree: u64,
}

const PAGE: u64 = 0x1000;

pub fn load(
    memory: &GuestMemoryMmap,
    size: u64,
    made: u8,
    windows: &[(u64, u64)],
    kernel: &Kernel<'_>,
    controller: InterruptController,
) -> anyhow::Result<Loaded> {
    let image = std::fs::read(kernel.kernel.as_path())
        .with_context(|| format!("cannot read the kernel {}", kernel.kernel))?;
    let header = Header::read(&image[..image.len().min(HEADER)])
        .with_context(|| format!("cannot start the kernel {}", kernel.kernel))?;
    anyhow::ensure!(
        layout::GIC_REDISTRIBUTORS + layout::redistributors(made) <= layout::GIC_REDISTRIBUTORS_END,
        "a machine has at most {} processors on arm64",
        (layout::GIC_REDISTRIBUTORS_END - layout::GIC_REDISTRIBUTORS)
            / layout::GIC_REDISTRIBUTOR_SIZE
    );
    let entry = layout::KERNEL + header.text_offset;
    let end = entry + header.span(u64::try_from(image.len())?);
    let tree_at = layout::device_tree(size);
    anyhow::ensure!(
        end <= tree_at,
        "the kernel {} does not fit the machine's memory",
        kernel.kernel
    );
    memory
        .write_slice(&image, GuestAddress(entry))
        .context("cannot put the kernel in the machine's memory")?;
    let initramfs = match kernel.initramfs {
        None => None,
        Some(file) => {
            let bytes = std::fs::read(file.as_path())
                .with_context(|| format!("cannot read the initramfs {file}"))?;
            let length = u64::try_from(bytes.len())?;
            let start = tree_at
                .checked_sub(length)
                .map(|at| at & !(PAGE - 1))
                .filter(|at| *at >= end.next_multiple_of(PAGE))
                .with_context(|| {
                    format!("the initramfs {file} does not fit the machine's memory")
                })?;
            memory
                .write_slice(&bytes, GuestAddress(start))
                .context("cannot put the initramfs in the machine's memory")?;
            Some((start, start + length))
        }
    };
    let bytes = tree::write(&tree::Machine {
        cpus: made,
        made,
        size,
        command_line: kernel.command_line,
        initramfs,
        windows,
        controller,
    })?;
    anyhow::ensure!(
        u64::try_from(bytes.len())? <= layout::DEVICE_TREE_MAX,
        "the machine's device tree is larger than 2 MiB"
    );
    memory
        .write_slice(&bytes, GuestAddress(tree_at))
        .context("cannot put the device tree in the machine's memory")?;
    Ok(Loaded {
        entry,
        tree: tree_at,
    })
}
