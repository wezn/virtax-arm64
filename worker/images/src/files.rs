use std::fs::{self, Permissions};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use tar::{Archive, EntryType};

use crate::{Credentials, ImageDigest, ImageName, ImageSays, Reach, Said, go};

const OWNER_MAY_WRITE: u32 = 0o700;

#[derive(Debug, thiserror::Error)]
pub enum UnpackError {
    #[error("no such image: {image}: {reason}")]
    NoSuchImage { image: ImageName, reason: String },
    #[error("the image's files could not be put in {into}")]
    Unwritten {
        into: String,
        #[source]
        error: io::Error,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unpacked {
    pub says: ImageSays,
    pub entries: u64,
}

/// Fetches the manifest `digest` from the repository of `image` and puts its
/// files, every layer applied, into the directory `into`, which it makes when
/// it is not there. Only directories, regular files, symlinks and hard links
/// are made; nothing is made outside `into`, and no file keeps a setuid or
/// setgid bit or its owner.
pub fn unpack(
    image: &ImageName,
    digest: &ImageDigest,
    credentials: Option<&Credentials>,
    reach: &Reach,
    into: &Path,
) -> Result<Unpacked, UnpackError> {
    unpack_for(
        image,
        digest,
        credentials,
        reach,
        crate::Architecture::of_this_host(),
        into,
    )
}

/// As [`unpack`], for `architecture`.
pub fn unpack_for(
    image: &ImageName,
    digest: &ImageDigest,
    credentials: Option<&Credentials>,
    reach: &Reach,
    architecture: crate::Architecture,
    into: &Path,
) -> Result<Unpacked, UnpackError> {
    let unwritten = |error| UnpackError::Unwritten {
        into: into.display().to_string(),
        error,
    };
    fs::create_dir_all(into).map_err(unwritten)?;
    let mut tar = tempfile::tempfile_in(into).map_err(unwritten)?;
    let text = match go::files(
        image.as_str(),
        digest.as_str(),
        credentials,
        &reach.told(),
        architecture,
        into,
        crate::go::STALL,
        &mut tar,
    ) {
        go::Outcome::Done { text, .. } => text,
        go::Outcome::Unusable(reason) | go::Outcome::Busy(reason) => {
            return Err(UnpackError::NoSuchImage {
                image: image.clone(),
                reason,
            });
        }
        go::Outcome::Refused(error) => return Err(unwritten(error)),
    };
    let said: Said = serde_json::from_str(&text).map_err(|error| UnpackError::NoSuchImage {
        image: image.clone(),
        reason: error.to_string(),
    })?;
    tar.seek(SeekFrom::Start(0)).map_err(unwritten)?;
    let entries = unpack_tar(tar, into).map_err(unwritten)?;
    Ok(Unpacked {
        says: said.of(image.clone()),
        entries,
    })
}

/// Puts the entries of the tar archive `tar` into `into`, as [`unpack`] says.
/// A failure is said by the number of the entry it came at (the first is 1)
/// and its kind, never by an entry's name, which the image chose.
pub fn unpack_tar(tar: impl Read, into: &Path) -> io::Result<u64> {
    let mut at = 0;
    unpack_entries(tar, into, &mut at).map_err(|error| {
        let kind = error.kind();
        io::Error::new(
            kind,
            format!("the image's entry {at} cannot be unpacked: {kind}"),
        )
    })
}

fn unpack_entries(tar: impl Read, into: &Path, at: &mut u64) -> io::Result<u64> {
    let mut archive = Archive::new(tar);
    archive.set_preserve_permissions(false);
    archive.set_preserve_ownerships(false);
    archive.set_unpack_xattrs(false);
    archive.set_overwrite(true);
    let mut entries = 0;
    for entry in archive.entries()? {
        *at += 1;
        let mut entry = entry?;
        let kind = entry.header().entry_type();
        match kind {
            EntryType::Regular
            | EntryType::Continuous
            | EntryType::Directory
            | EntryType::Symlink
            | EntryType::Link => {}
            _ => continue,
        }
        let path = entry.path()?.into_owned();
        if !entry.unpack_in(into)? {
            continue;
        }
        entries += 1;
        if kind == EntryType::Directory {
            let made = into.join(inside(&path));
            let made_as = fs::symlink_metadata(&made)?;
            if made_as.is_dir() {
                let mode = made_as.permissions().mode();
                fs::set_permissions(&made, Permissions::from_mode(mode | OWNER_MAY_WRITE))?;
            }
        }
    }
    Ok(entries)
}

/// Where under the directory an entry's `path` is put: its names alone, as
/// the archive puts them, without its root or its prefix.
fn inside(path: &Path) -> PathBuf {
    path.components()
        .filter_map(|component| match component {
            Component::Normal(name) => Some(name),
            Component::Prefix(_)
            | Component::RootDir
            | Component::CurDir
            | Component::ParentDir => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use tar::{Builder, Header};

    use super::*;

    fn entry(kind: EntryType, path: &str, mode: u32, bytes: &[u8]) -> (Header, Vec<u8>) {
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_path(path).unwrap();
        header.set_mode(mode);
        header.set_size(bytes.len() as u64);
        header.set_cksum();
        (header, bytes.to_vec())
    }

    fn link(kind: EntryType, path: &str, target: &str) -> (Header, Vec<u8>) {
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_path(path).unwrap();
        header.set_link_name(target).unwrap();
        header.set_mode(0o777);
        header.set_size(0);
        header.set_cksum();
        (header, Vec::new())
    }

    fn archive(entries: Vec<(Header, Vec<u8>)>) -> Vec<u8> {
        let mut builder = Builder::new(Vec::new());
        for (header, bytes) in entries {
            builder.append(&header, bytes.as_slice()).unwrap();
        }
        builder.into_inner().unwrap()
    }

    fn raw(path: &str) -> (Header, Vec<u8>) {
        let mut header = Header::new_old();
        header.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
        header.set_entry_type(EntryType::Regular);
        header.set_mode(0o644);
        header.set_size(4);
        header.set_cksum();
        (header, b"evil".to_vec())
    }

    #[test]
    fn an_entry_that_cannot_be_unpacked_is_said_by_its_number_never_by_its_name() {
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![
            entry(EntryType::Regular, "a", 0o644, b"a file"),
            entry(EntryType::Regular, "a/SECRET-NAME", 0o644, b"under a file"),
        ]);
        let error = unpack_tar(tar.as_slice(), into.path()).expect_err("no file goes under a file");
        let said = format!("{error} {error:?}");
        assert!(!said.contains("SECRET"), "{said}");
        assert!(
            said.contains("the image's entry 2 cannot be unpacked"),
            "{said}"
        );
    }

    #[test]
    fn files_directories_and_links_are_made_with_their_modes_but_never_setuid() {
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![
            entry(EntryType::Directory, "bin", 0o555, b""),
            entry(EntryType::Regular, "bin/service", 0o4755, b"#!/bin/sh\n"),
            entry(EntryType::Regular, "etc/config", 0o644, b"config"),
            link(EntryType::Symlink, "bin/alias", "service"),
            link(EntryType::Link, "etc/same", "etc/config"),
        ]);
        let entries = unpack_tar(tar.as_slice(), into.path()).unwrap();
        assert_eq!(entries, 5);
        let program = fs::metadata(into.path().join("bin/service")).unwrap();
        assert_eq!(program.mode() & 0o7777, 0o755);
        assert_eq!(
            fs::read_link(into.path().join("bin/alias")).unwrap(),
            Path::new("service")
        );
        assert_eq!(
            fs::read_to_string(into.path().join("etc/same")).unwrap(),
            "config"
        );
        let directory = fs::metadata(into.path().join("bin")).unwrap();
        assert_eq!(directory.mode() & 0o777, 0o755);
    }

    #[test]
    fn devices_and_fifos_are_left_out() {
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![
            entry(EntryType::Char, "dev/null", 0o666, b""),
            entry(EntryType::Block, "dev/sda", 0o660, b""),
            entry(EntryType::Fifo, "run/pipe", 0o600, b""),
            entry(EntryType::Regular, "kept", 0o644, b"kept"),
        ]);
        assert_eq!(unpack_tar(tar.as_slice(), into.path()).unwrap(), 1);
        assert!(!into.path().join("dev/null").exists());
        assert!(!into.path().join("run/pipe").exists());
    }

    #[test]
    fn nothing_is_written_outside_the_directory() {
        let outside = tempfile::tempdir().unwrap();
        let into = tempfile::tempdir().unwrap();
        let escape = format!(
            "../{}/escaped",
            outside.path().file_name().unwrap().to_str().unwrap()
        );
        let climbing = archive(vec![raw(&escape)]);
        let _ = unpack_tar(climbing.as_slice(), into.path());
        assert!(!outside.path().join("escaped").exists());

        let through = archive(vec![
            link(EntryType::Symlink, "away", outside.path().to_str().unwrap()),
            entry(EntryType::Regular, "away/escaped", 0o644, b"evil"),
        ]);
        let _ = unpack_tar(through.as_slice(), into.path());
        assert!(!outside.path().join("escaped").exists());
    }

    fn raw_directory(path: &str) -> (Header, Vec<u8>) {
        let mut header = Header::new_old();
        header.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
        header.set_entry_type(EntryType::Directory);
        header.set_mode(0o755);
        header.set_size(0);
        header.set_cksum();
        (header, Vec::new())
    }

    /// A directory outside `into`, of a mode its owner cannot write.
    fn kept_outside() -> (tempfile::TempDir, std::path::PathBuf) {
        let outside = tempfile::tempdir().unwrap();
        let kept = outside.path().join("kept");
        fs::create_dir(&kept).unwrap();
        fs::set_permissions(&kept, Permissions::from_mode(0o500)).unwrap();
        (outside, kept)
    }

    fn mode_of(path: &Path) -> u32 {
        fs::metadata(path).unwrap().mode() & 0o7777
    }

    #[test]
    fn a_directory_named_from_the_root_is_made_inside_and_nothing_outside_changes() {
        let (_outside, kept) = kept_outside();
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![raw_directory(kept.to_str().unwrap())]);
        assert_eq!(unpack_tar(tar.as_slice(), into.path()).unwrap(), 1);
        assert_eq!(mode_of(&kept), 0o500);
        let inside = into.path().join(kept.strip_prefix("/").unwrap());
        assert!(inside.is_dir());
        assert_eq!(mode_of(&inside) & 0o700, 0o700);
        let missing = archive(vec![raw_directory("/no/such/place/here")]);
        let into = tempfile::tempdir().unwrap();
        assert_eq!(unpack_tar(missing.as_slice(), into.path()).unwrap(), 1);
        assert!(into.path().join("no/such/place/here").is_dir());
    }

    #[test]
    fn a_directory_over_a_link_out_changes_nothing_outside() {
        let (_outside, kept) = kept_outside();
        let into = tempfile::tempdir().unwrap();
        let tar = archive(vec![
            link(EntryType::Symlink, "away", kept.to_str().unwrap()),
            entry(EntryType::Directory, "away", 0o755, b""),
        ]);
        assert!(unpack_tar(tar.as_slice(), into.path()).is_err());
        assert_eq!(mode_of(&kept), 0o500);
    }
}
