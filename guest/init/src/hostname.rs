use std::io;
use std::path::Path;

const LONGEST: usize = 63;

fn can_be(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= LONGEST
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

pub fn chosen<'a>(name: Option<&'a str>, id: &'a str) -> &'a str {
    name.filter(|name| can_be(name)).unwrap_or(id)
}

pub fn set(name: &str) -> io::Result<()> {
    // SAFETY: the pointer and the length describe the bytes of the name.
    match unsafe { libc::sethostname(name.as_ptr().cast(), name.len()) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

fn whole(name: &str) -> String {
    format!("127.0.0.1 localhost\n::1 localhost\n127.0.0.1 {name}\n")
}

/// Whether `address`, as a hosts line gives it, is one of the machine's own
/// loopback: any of 127.0.0.0/8, or ::1.
fn own_loopback(address: &str) -> bool {
    address
        .parse::<std::net::IpAddr>()
        .is_ok_and(|address| address.is_loopback())
}

/// `hosts` with the machine's name `before` made `name`: on every line that
/// gives `before`, in whatever case, an address of the machine's own
/// loopback, that name alone is changed, the line's other names, comment and
/// end kept. Every other line is left byte for byte, its end too. A line
/// "127.0.0.1 <name>" is added when no line of the loopback names `name`.
fn renamed(hosts: &str, before: &str, name: &str) -> String {
    let mut out = String::with_capacity(hosts.len() + name.len() + 16);
    let mut named = false;
    for line in hosts.split_inclusive('\n') {
        let (body, end) = match line.strip_suffix("\r\n") {
            Some(body) => (body, "\r\n"),
            None => line
                .strip_suffix('\n')
                .map_or((line, ""), |body| (body, "\n")),
        };
        let (entry, comment) = body
            .split_once('#')
            .map_or((body, None), |(entry, comment)| (entry, Some(comment)));
        let mut fields = entry.split_whitespace();
        let address = fields.next().filter(|address| own_loopback(address));
        let names: Vec<&str> = fields.collect();
        let Some(address) = address else {
            out.push_str(line);
            continue;
        };
        if !names.iter().any(|field| field.eq_ignore_ascii_case(before)) {
            named |= names.iter().any(|field| field.eq_ignore_ascii_case(name));
            out.push_str(line);
            continue;
        }
        let names: Vec<&str> = names
            .into_iter()
            .map(|field| {
                if field.eq_ignore_ascii_case(before) {
                    name
                } else {
                    field
                }
            })
            .collect();
        out.push_str(address);
        out.push(' ');
        out.push_str(&names.join(" "));
        if let Some(comment) = comment {
            out.push_str(" #");
            out.push_str(comment);
        }
        out.push_str(end);
        named = true;
    }
    if !named {
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str(&format!("127.0.0.1 {name}\n"));
    }
    out
}

fn replace(path: &Path, text: &str) -> io::Result<()> {
    let mut staged = path.as_os_str().to_owned();
    staged.push(".virtax");
    std::fs::write(&staged, text)?;
    std::fs::rename(&staged, path)
}

pub fn write(root: &Path, name: &str, before: Option<&str>) -> io::Result<()> {
    let etc = root.join("etc");
    let hosts = etc.join("hosts");
    let text = match before {
        None => Some(whole(name)),
        Some(before) if before == name => return Ok(()),
        Some(before) => match std::fs::read_to_string(&hosts) {
            Ok(read) => Some(renamed(&read, before, name)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                Some(renamed("", before, name))
            }
            // A file that cannot be read as lines of text is left as it is.
            Err(error) => {
                tracing::warn!(%error, path = %hosts.display(), "the machine's hosts cannot be read as text: it is left as it is, without its new name");
                None
            }
        },
    };
    std::fs::create_dir_all(&etc)?;
    replace(&etc.join("hostname"), &format!("{name}\n"))?;
    match text {
        Some(text) => replace(&hosts, &text),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_machine_that_boots_gets_takeoffs_hosts_and_its_name() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("etc")).unwrap();
        std::fs::write(root.path().join("etc/hosts"), "10.0.0.9 elsewhere\n").unwrap();
        write(root.path(), "web-1", None).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.path().join("etc/hosts")).unwrap(),
            "127.0.0.1 localhost\n::1 localhost\n127.0.0.1 web-1\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.path().join("etc/hostname")).unwrap(),
            "web-1\n"
        );
    }

    #[test]
    fn a_machine_renamed_while_it_runs_keeps_its_hosts_but_the_name() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("etc")).unwrap();
        std::fs::write(
            root.path().join("etc/hosts"),
            "127.0.0.1 localhost\n127.0.0.1 web-1\n10.0.0.9 db\n",
        )
        .unwrap();
        write(root.path(), "web-2", Some("web-1")).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.path().join("etc/hosts")).unwrap(),
            "127.0.0.1 localhost\n127.0.0.1 web-2\n10.0.0.9 db\n"
        );
        assert_eq!(
            std::fs::read_to_string(root.path().join("etc/hostname")).unwrap(),
            "web-2\n"
        );
    }

    #[test]
    fn a_begin_with_the_same_name_leaves_the_files_alone() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("etc")).unwrap();
        std::fs::write(root.path().join("etc/hosts"), "127.0.0.1 mine\n").unwrap();
        write(root.path(), "web-1", Some("web-1")).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.path().join("etc/hosts")).unwrap(),
            "127.0.0.1 mine\n"
        );
        assert!(!root.path().join("etc/hostname").exists());
    }

    /// Lines a machine's user wrote are theirs: a rename changes the old
    /// name on its own line, and nothing else.
    #[test]
    fn a_machine_renamed_keeps_the_lines_its_user_wrote() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("etc")).unwrap();
        std::fs::write(
            root.path().join("etc/hosts"),
            "127.0.0.1 localhost\n127.0.0.1 web-1 web-1.local\n127.0.0.1 app.test api.app.test\n127.0.0.1 db.internal  # mine\n",
        )
        .unwrap();
        write(root.path(), "copy-1", Some("web-1")).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.path().join("etc/hosts")).unwrap(),
            "127.0.0.1 localhost\n127.0.0.1 copy-1 web-1.local\n127.0.0.1 app.test api.app.test\n127.0.0.1 db.internal  # mine\n"
        );
    }

    fn renamed_in(hosts: &[u8], before: &str, name: &str) -> Vec<u8> {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("etc")).unwrap();
        std::fs::write(root.path().join("etc/hosts"), hosts).unwrap();
        write(root.path(), name, Some(before)).unwrap();
        std::fs::read(root.path().join("etc/hosts")).unwrap()
    }

    #[test]
    fn the_old_name_goes_on_every_line_of_the_machine_s_own_loopback() {
        assert_eq!(
            renamed_in(
                b"127.0.0.1 localhost\n127.0.1.1 web-1\n::1 localhost web-1\n10.0.0.9 web-1\n",
                "web-1",
                "copy-1"
            ),
            b"127.0.0.1 localhost\n127.0.1.1 copy-1\n::1 localhost copy-1\n10.0.0.9 web-1\n"
        );
    }

    #[test]
    fn the_old_name_is_found_whatever_its_case() {
        assert_eq!(
            renamed_in(b"127.0.0.1 localhost\n127.0.0.1 WEB-1\n", "web-1", "copy-1"),
            b"127.0.0.1 localhost\n127.0.0.1 copy-1\n"
        );
    }

    #[test]
    fn every_line_end_is_kept_as_it_was_written() {
        assert_eq!(
            renamed_in(
                b"127.0.0.1 localhost\r\n127.0.0.1 web-1\r\n10.0.0.9 db",
                "web-1",
                "copy-1"
            ),
            b"127.0.0.1 localhost\r\n127.0.0.1 copy-1\r\n10.0.0.9 db"
        );
    }

    #[test]
    fn a_hosts_that_is_not_text_is_left_as_it_is() {
        let hosts = b"127.0.0.1 localhost\n127.0.0.1 caf\xe9\n127.0.0.1 web-1\n";
        assert_eq!(renamed_in(hosts, "web-1", "copy-1"), hosts);
    }

    #[test]
    fn a_hosts_that_cannot_be_read_is_left_as_it_is() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("etc/hosts/inside")).unwrap();
        write(root.path(), "copy-1", Some("web-1")).unwrap();
        assert!(root.path().join("etc/hosts/inside").is_dir());
        assert_eq!(
            std::fs::read_to_string(root.path().join("etc/hostname")).unwrap(),
            "copy-1\n"
        );
    }

    #[test]
    fn a_hosts_without_a_name_gets_one() {
        assert_eq!(
            renamed("127.0.0.1 localhost\n", "web-0", "web-1"),
            "127.0.0.1 localhost\n127.0.0.1 web-1\n"
        );
    }

    #[test]
    fn a_name_that_can_be_a_host_name_is_the_host_name() {
        assert_eq!(chosen(Some("web-1"), "m-123"), "web-1");
        assert_eq!(chosen(Some(&"a".repeat(63)), "m-123"), "a".repeat(63));
    }

    #[test]
    fn otherwise_the_id_is() {
        assert_eq!(chosen(None, "m-123"), "m-123");
        assert_eq!(chosen(Some(""), "m-123"), "m-123");
        assert_eq!(chosen(Some("my web"), "m-123"), "m-123");
        assert_eq!(chosen(Some("web.example"), "m-123"), "m-123");
        assert_eq!(chosen(Some("café"), "m-123"), "m-123");
        assert_eq!(chosen(Some(&"a".repeat(64)), "m-123"), "m-123");
    }
}
