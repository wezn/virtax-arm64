use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tool {
    E2fsck,
    Tune2fs,
    Resize2fs,
}

impl Tool {
    fn program(self) -> &'static str {
        match self {
            Self::E2fsck => "e2fsck",
            Self::Tune2fs => "tune2fs",
            Self::Resize2fs => "resize2fs",
        }
    }

    fn command(self) -> Command {
        let program = self.program();
        let found = std::env::var_os("PATH")
            .into_iter()
            .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
            .chain(["/usr/sbin", "/sbin"].map(PathBuf::from))
            .map(|directory| directory.join(program))
            .find(|candidate| candidate.is_file());
        let mut command = Command::new(found.unwrap_or_else(|| PathBuf::from(program)));
        command.env("LC_ALL", "C");
        as_a_tool(&mut command);
        command
    }
}

/// Runs `command` as a tool a disk is made with, which the kernel ends as any
/// program of the host when the host runs out of memory, never kept from it
/// as the worker that starts it is: its memory grows with the file system.
fn as_a_tool(command: &mut Command) {
    // SAFETY: virtax_program::oom::set_own is async-signal-safe and touches
    // nothing of the parent's memory.
    unsafe {
        std::os::unix::process::CommandExt::pre_exec(command, || {
            virtax_program::oom::set_own(virtax_program::oom::TOOL);
            Ok(())
        });
    }
}

impl fmt::Display for Tool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.program())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FinishError {
    #[error("{} cannot be read: {source}", path.display())]
    Unreadable { path: PathBuf, source: io::Error },
    #[error("{} holds no ext4 file system", path.display())]
    NotExt4 { path: PathBuf },
    #[error("the file system needs {needs} bytes, more than {size}")]
    TooSmall { size: u64, needs: u64 },
    #[error("{tool} could not be started: {source}")]
    Unstarted { tool: Tool, source: io::Error },
    #[error("{tool} failed with {status}: {output}")]
    Failed {
        tool: Tool,
        status: ExitStatus,
        output: String,
    },
}

const SUPERBLOCK_AT: u64 = 1024;
const EXT4_MAGIC: u16 = 0xEF53;

struct Superblock {
    bytes: u64,
    block_size: u64,
}

fn superblock(file: &File, path: &Path) -> Result<Superblock, FinishError> {
    let mut block = [0u8; 1024];
    file.read_exact_at(&mut block, SUPERBLOCK_AT)
        .map_err(|source| FinishError::Unreadable {
            path: path.to_owned(),
            source,
        })?;
    let word =
        |at: usize| u32::from_le_bytes([block[at], block[at + 1], block[at + 2], block[at + 3]]);
    if u16::from_le_bytes([block[56], block[57]]) != EXT4_MAGIC {
        return Err(FinishError::NotExt4 {
            path: path.to_owned(),
        });
    }
    let block_size = 1024u64 << word(24).min(6);
    let blocks = u64::from(word(4)) | u64::from(word(0x150)) << 32;
    let bytes = blocks
        .checked_mul(block_size)
        .ok_or_else(|| FinishError::NotExt4 {
            path: path.to_owned(),
        })?;
    Ok(Superblock { bytes, block_size })
}

fn run(
    tool: Tool,
    options: &[&str],
    path: &Path,
    after: &[&str],
    fine: &[i32],
) -> Result<(), FinishError> {
    let output = tool
        .command()
        .args(options)
        .arg(path)
        .args(after)
        .output()
        .map_err(|source| FinishError::Unstarted { tool, source })?;
    if output
        .status
        .code()
        .is_some_and(|code| fine.contains(&code))
    {
        return Ok(());
    }
    let mut said = String::from_utf8_lossy(&output.stdout).into_owned();
    said.push_str(&String::from_utf8_lossy(&output.stderr));
    Err(FinishError::Failed {
        tool,
        status: output.status,
        output: said.trim().to_owned(),
    })
}

/// Makes the file system the writer left at `path` a machine's root: writable,
/// grown to `size` bytes, with a journal, directory indexes and metadata
/// checksums. A regular file shorter than `size` is lengthened first; a device
/// must already be that large.
pub fn finish(path: &Path, size: u64) -> Result<(), FinishError> {
    let unreadable = |source| FinishError::Unreadable {
        path: path.to_owned(),
        source,
    };
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(unreadable)?;
    let found = superblock(&file, path)?;
    let size = size - size % found.block_size;
    if size < found.bytes {
        return Err(FinishError::TooSmall {
            size,
            needs: found.bytes,
        });
    }
    let metadata = file.metadata().map_err(unreadable)?;
    if metadata.is_file() && metadata.len() < size {
        file.set_len(size).map_err(unreadable)?;
    }
    drop(file);

    let corrected = [0, 1];
    let blocks = (size / found.block_size).to_string();
    run(Tool::E2fsck, &["-f", "-y"], path, &[], &corrected)?;
    run(
        Tool::Tune2fs,
        &["-O", "^read-only,metadata_csum,dir_index"],
        path,
        &[],
        &[0],
    )?;
    run(Tool::E2fsck, &["-f", "-y", "-D"], path, &[], &corrected)?;
    run(Tool::Resize2fs, &[], path, &[&blocks], &[0])?;
    run(Tool::Tune2fs, &["-O", "has_journal"], path, &[], &[0])?;
    run(Tool::E2fsck, &["-f", "-y"], path, &[], &corrected)
}

#[cfg(test)]
mod superblock_tests {
    use std::os::unix::fs::FileExt;

    use super::*;

    /// A superblock of `blocks` blocks of 64 KiB.
    fn with_blocks(blocks: u64) -> (tempfile::NamedTempFile, Result<Superblock, FinishError>) {
        let file = tempfile::NamedTempFile::new().expect("a temporary file");
        let mut block = [0u8; 1024];
        block[4..8].copy_from_slice(&(blocks as u32).to_le_bytes());
        block[24..28].copy_from_slice(&6u32.to_le_bytes());
        block[56..58].copy_from_slice(&EXT4_MAGIC.to_le_bytes());
        block[0x150..0x154].copy_from_slice(&((blocks >> 32) as u32).to_le_bytes());
        file.as_file()
            .write_all_at(&block, SUPERBLOCK_AT)
            .expect("the superblock is written");
        let found = superblock(file.as_file(), file.path());
        (file, found)
    }

    /// A file system whose size in bytes is more than a u64 holds is no ext4
    /// file system this takes, never one of a size wrapped around.
    #[test]
    fn a_size_past_what_a_u64_holds_is_not_ext4() {
        let (_file, found) = with_blocks(1 << 48);
        assert!(matches!(found, Err(FinishError::NotExt4 { .. })));
        let (_file, found) = with_blocks((1 << 48) - 1);
        assert_eq!(
            found.expect("a size that fits").bytes,
            ((1 << 48) - 1) << 16
        );
    }
}

#[cfg(test)]
mod as_a_tool_tests {
    /// A tool a disk is made with runs at 0, whatever the worker that starts it
    /// runs at: this test's own process is raised first, so that the tool's 0
    /// is the setting's doing and not what it inherited.
    #[test]
    fn a_tool_a_disk_is_made_with_is_ended_as_any_program_of_the_host() {
        std::fs::write("/proc/self/oom_score_adj", "100").expect("a process may raise its own");
        let mut command = std::process::Command::new("cat");
        command.arg("/proc/self/oom_score_adj");
        super::as_a_tool(&mut command);
        let output = command.output().expect("cat runs");
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "0");
    }
}
