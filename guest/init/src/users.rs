use std::ffi::OsString;
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};

use crate::files;
use crate::spawn::Identity;

pub struct User {
    pub name: String,
    pub identity: Identity,
    pub home: PathBuf,
}

#[derive(Debug, PartialEq, Eq)]
pub struct NoSuchUser(pub String);

/// The user `user` names in the machine at `root`, by its tables read as
/// bytes: a line that is no UTF-8 (a full name in Latin-1) hides no other
/// user. The tables are read in `root` as the files service reads them: no
/// link leads out of it, only a regular file is a table, and none waits. A
/// table that cannot be read is taken as empty.
pub fn find(root: &Path, user: Option<&str>) -> Result<User, NoSuchUser> {
    let (passwd, group) = match std::fs::File::open(root) {
        Ok(opened) => files::tables(opened.as_fd()),
        Err(_) => (Vec::new(), Vec::new()),
    };
    resolve(&passwd, &group, user)
}

pub fn resolve(passwd: &[u8], group: &[u8], user: Option<&str>) -> Result<User, NoSuchUser> {
    let written = user.unwrap_or("0");
    let user = files::from_tables(passwd, group, written).map_err(NoSuchUser)?;
    Ok(User {
        name: user.name,
        identity: Identity {
            uid: user.uid,
            gid: user.gid,
            groups: user.groups,
        },
        home: PathBuf::from(OsString::from_vec(user.home)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const PASSWD: &str = "root:x:0:0:root:/root:/bin/bash\nada:x:1000:1000::/home/ada:/bin/sh\n";
    const GROUP: &str = "root:x:0:\nada:x:1000:\ndocker:x:998:ada\n";

    #[test]
    fn no_user_is_root() {
        let user = resolve(PASSWD.as_bytes(), GROUP.as_bytes(), None).unwrap();
        assert_eq!((user.identity.uid, user.identity.gid), (0, 0));
        assert_eq!(user.home, PathBuf::from("/root"));
    }

    #[test]
    fn a_name_takes_its_ids_home_and_groups() {
        let user = resolve(PASSWD.as_bytes(), GROUP.as_bytes(), Some("ada")).unwrap();
        assert_eq!((user.identity.uid, user.identity.gid), (1000, 1000));
        assert_eq!(user.identity.groups, vec![998, 1000]);
        assert_eq!(user.home, PathBuf::from("/home/ada"));
    }

    #[test]
    fn a_number_and_a_group_are_taken_as_given() {
        let user = resolve(PASSWD.as_bytes(), GROUP.as_bytes(), Some("4242:docker")).unwrap();
        assert_eq!((user.identity.uid, user.identity.gid), (4242, 998));
    }

    #[test]
    fn a_number_the_machine_lacks_is_its_own_group_with_home_at_the_root() {
        let user = resolve(PASSWD.as_bytes(), GROUP.as_bytes(), Some("4242")).unwrap();
        assert_eq!((user.identity.uid, user.identity.gid), (4242, 4242));
        assert_eq!(user.identity.groups, vec![4242]);
        assert_eq!(user.home, PathBuf::from("/"));
        assert_eq!(user.name, "4242");
        let user = resolve(b"", b"", None).unwrap();
        assert_eq!((user.identity.uid, user.home), (0, PathBuf::from("/")));
    }

    #[test]
    fn an_unknown_name_is_no_such_user() {
        assert_eq!(
            resolve(PASSWD.as_bytes(), GROUP.as_bytes(), Some("bob")).err(),
            Some(NoSuchUser("bob".into()))
        );
        assert_eq!(
            resolve(PASSWD.as_bytes(), GROUP.as_bytes(), Some("ada:nobody")).err(),
            Some(NoSuchUser("ada:nobody".into()))
        );
    }
}

#[cfg(test)]
mod not_utf8 {
    use std::path::PathBuf;

    use super::find;

    /// A table with a line that is no UTF-8 (a full name in Latin-1) is read
    /// all the same: its other users are found by name, and root keeps its
    /// home; the user of that line too, by number.
    #[test]
    fn a_line_that_is_no_utf8_hides_no_user() {
        let root = tempfile::tempdir().expect("a directory");
        std::fs::create_dir_all(root.path().join("etc")).expect("etc");
        std::fs::write(
            root.path().join("etc/passwd"),
            b"root:x:0:0:root:/root:/bin/sh\njose:x:1001:1001:Jos\xe9:/home/jose:/bin/sh\nada:x:1000:1000::/home/ada:/bin/sh\n",
        )
        .expect("passwd");
        std::fs::write(
            root.path().join("etc/group"),
            b"root:x:0:\nada:x:1000:\nl\xe9gion:x:998:ada\n",
        )
        .expect("group");
        let ada = find(root.path(), Some("ada")).expect("ada is there");
        assert_eq!((ada.identity.uid, ada.identity.gid), (1000, 1000));
        assert_eq!(ada.home, PathBuf::from("/home/ada"));
        assert_eq!(ada.identity.groups, vec![998, 1000]);
        let root_user = find(root.path(), None).expect("root");
        assert_eq!(root_user.home, PathBuf::from("/root"));
        let jose = find(root.path(), Some("1001")).expect("by number");
        assert_eq!(jose.home, PathBuf::from("/home/jose"));
    }
}

#[cfg(test)]
mod in_root {
    use std::path::PathBuf;
    use std::time::Duration;

    use super::find;

    fn machine() -> tempfile::TempDir {
        let root = tempfile::tempdir().expect("a directory");
        std::fs::create_dir_all(root.path().join("etc")).expect("etc");
        root
    }

    /// A machine's /etc/passwd that is a link out of its root is read in
    /// the root, as the machine itself would: the host's file is not.
    #[test]
    fn a_table_linked_out_of_the_root_is_not_followed_out() {
        let outside = tempfile::tempdir().expect("a directory");
        let theirs = outside.path().join("passwd");
        std::fs::write(&theirs, b"outsider:x:4000:4000::/home/outsider:/bin/sh\n").expect("theirs");
        let root = machine();
        std::os::unix::fs::symlink(&theirs, root.path().join("etc/passwd")).expect("a link");
        assert!(
            find(root.path(), Some("outsider")).is_err(),
            "a user of a file outside the machine's root was found"
        );
    }

    /// A machine's /etc/passwd that is a FIFO is no table: the lookup does
    /// not wait for a writer.
    #[test]
    fn a_table_that_is_a_fifo_does_not_block() {
        let root = machine();
        nix::unistd::mkfifo(
            &root.path().join("etc/passwd"),
            nix::sys::stat::Mode::S_IRWXU,
        )
        .expect("a fifo");
        let path: PathBuf = root.path().to_owned();
        let (told, heard) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = told.send(find(&path, None).map(|user| user.identity.uid));
        });
        let found = heard
            .recv_timeout(Duration::from_secs(5))
            .expect("the lookup waited on a FIFO");
        assert_eq!(found, Ok(0), "root, with no table");
    }

    /// An id field with a sign is no id: the line is passed over.
    #[test]
    fn an_id_with_a_sign_is_no_id() {
        let root = machine();
        std::fs::write(
            root.path().join("etc/passwd"),
            b"signed:x:+1001:1001::/home/signed:/bin/sh\n",
        )
        .expect("passwd");
        assert!(find(root.path(), Some("signed")).is_err());
    }
}
