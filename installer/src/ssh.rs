use std::net::TcpListener;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};

/// What every call's ssh is given, beside where its shared connection's
/// socket is ([`base_args`]).
#[cfg(unix)]
const SSH_COMMON_ARGS: &[&str] = &[
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=15",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=3",
    "-o",
    "ControlMaster=auto",
    "-o",
    "ControlPersist=60",
];

/// What every call's ssh is given: one connection to each host, shared by
/// the installer's commands, its socket in a directory of the installer's
/// user's own ([`sockets`]), never in one another user can write.
#[cfg(unix)]
pub(crate) fn base_args() -> Result<Vec<String>> {
    Ok(args_with(&sockets()?))
}

/// [`base_args`] with its sockets in `sockets`.
#[cfg(unix)]
fn args_with(sockets: &std::path::Path) -> Vec<String> {
    let mut args: Vec<String> = SSH_COMMON_ARGS
        .iter()
        .map(|arg| (*arg).to_owned())
        .collect();
    args.push(String::from("-o"));
    args.push(format!(
        "ControlPath={}/%C",
        sockets.display().to_string().replace('%', "%%")
    ));
    args
}

#[cfg(windows)]
pub(crate) fn base_args() -> Result<Vec<String>> {
    Ok(SSH_BASE_ARGS.iter().map(|arg| (*arg).to_owned()).collect())
}

/// Where the sockets the installer's ssh connections share are kept: a
/// directory of the installer's user's own, which only that user can enter.
#[cfg(unix)]
#[derive(Debug)]
pub(crate) enum Sockets {
    /// `$XDG_RUNTIME_DIR/virtax-ssh`, kept from run to run.
    Kept(std::path::PathBuf),
    /// One made for the run, removed when it ends.
    Run(tempfile::TempDir),
}

#[cfg(unix)]
impl Sockets {
    pub(crate) fn path(&self) -> &std::path::Path {
        match self {
            Self::Kept(path) => path,
            Self::Run(made) => made.path(),
        }
    }
}

#[cfg(unix)]
static SOCKETS: std::sync::Mutex<Option<Sockets>> = std::sync::Mutex::new(None);

/// The directory of the installer's sockets, made and checked at its first
/// ask ([`made_sockets`]), the same for the rest of the run.
#[cfg(unix)]
fn sockets() -> Result<std::path::PathBuf> {
    let mut sockets = SOCKETS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if sockets.is_none() {
        *sockets = Some(made_sockets(
            std::env::var_os("XDG_RUNTIME_DIR").map(std::path::PathBuf::from),
            std::path::Path::new("/tmp"),
        )?);
    }
    Ok(sockets
        .as_ref()
        .map(|sockets| sockets.path().to_owned())
        .unwrap_or_default())
}

/// Ends the run's own directory of sockets, if one was made for it.
#[cfg(unix)]
pub(crate) fn ended() {
    drop(
        SOCKETS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take(),
    );
}

#[cfg(windows)]
pub(crate) fn ended() {}

/// The directory the installer's ssh keeps its sockets in: `virtax-ssh` in
/// `runtime` (the user's XDG_RUNTIME_DIR, as its links lead) when there is
/// one of the user's own, made 0700; else one made for the run under
/// `run_in`, 0700 and of a name no one can know. A runtime directory of
/// another user's is none of the user's (root's under `sudo -E` keeps the
/// person's own): the run makes its own. Either is checked before any ssh
/// starts ([`holding`], [`private`]): what is not the user's alone is
/// refused, never used.
#[cfg(unix)]
pub(crate) fn made_sockets(
    runtime: Option<std::path::PathBuf>,
    run_in: &std::path::Path,
) -> Result<Sockets> {
    use std::os::unix::fs::DirBuilderExt;
    use std::os::unix::fs::MetadataExt;
    let runtime = match runtime.filter(|runtime| runtime.is_absolute()) {
        Some(runtime) => Some(std::fs::canonicalize(&runtime).with_context(|| {
            format!(
                "XDG_RUNTIME_DIR, {}, cannot be looked at",
                runtime.display()
            )
        })?),
        None => None,
    };
    let own = |runtime: &std::path::PathBuf| {
        std::fs::symlink_metadata(runtime)
            .is_ok_and(|found| found.uid() == own_uid() || found.uid() == 0)
    };
    let Some(runtime) = runtime.filter(own) else {
        let made = tempfile::Builder::new()
            .prefix("virtax-ssh-")
            .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .tempdir_in(run_in)
            .with_context(|| {
                format!(
                    "a directory for the installer's ssh connections cannot be made in {}",
                    run_in.display()
                )
            })?;
        private(made.path())?;
        return Ok(Sockets::Run(made));
    };
    holding(&runtime)?;
    let sockets = runtime.join("virtax-ssh");
    match std::fs::DirBuilder::new().mode(0o700).create(&sockets) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "the directory for the installer's ssh connections, {}, cannot be made",
                    sockets.display()
                )
            });
        }
    }
    private(&sockets)?;
    Ok(Sockets::Kept(sockets))
}

/// Refuses `directory`, in words, unless it is a directory of the user's own
/// (not a link to one) that only the user can enter, holding nothing that is
/// another's: what its connections share is then the user's alone.
#[cfg(unix)]
pub(crate) fn private(directory: &std::path::Path) -> Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let refused = |why: String| {
        anyhow::anyhow!(
            "virtax-install keeps what its ssh connections share in {}, which {why}: it must be a directory of the user's own that only the user can enter (mode 0700); remove it, or set XDG_RUNTIME_DIR to a directory of the user's own",
            directory.display()
        )
    };
    let own = own_uid();
    let found = std::fs::symlink_metadata(directory)
        .with_context(|| format!("{} cannot be looked at", directory.display()))?;
    if found.file_type().is_symlink() {
        return Err(refused(String::from("is a link")));
    }
    if !found.is_dir() {
        return Err(refused(String::from("is not a directory")));
    }
    if found.uid() != own {
        return Err(refused(format!("is uid {}'s", found.uid())));
    }
    if found.permissions().mode() & 0o777 != 0o700 {
        return Err(refused(format!(
            "has mode {:04o}",
            found.permissions().mode() & 0o777
        )));
    }
    for entry in std::fs::read_dir(directory)
        .with_context(|| format!("{} cannot be read", directory.display()))?
    {
        let entry = entry?;
        let held = std::fs::symlink_metadata(entry.path())?;
        if held.uid() != own {
            return Err(refused(format!(
                "holds {}, which is uid {}'s",
                entry.file_name().to_string_lossy(),
                held.uid()
            )));
        }
    }
    Ok(())
}

/// Refuses a runtime directory (its real path) that someone other than the
/// user (or root) could change, or that lies in a directory another could
/// change: what is made in it could be put aside and replaced. A directory
/// above it that all may write in is let be only when it is sticky, as
/// /tmp is: no one there can move what is another's.
#[cfg(unix)]
fn holding(runtime: &std::path::Path) -> Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    for (at, directory) in runtime.ancestors().enumerate() {
        let found = std::fs::symlink_metadata(directory)
            .with_context(|| format!("{} cannot be looked at", directory.display()))?;
        let owner = found.uid();
        let mode = found.permissions().mode();
        let sticky = at > 0 && mode & 0o1000 != 0;
        if !found.is_dir() || (owner != own_uid() && owner != 0) || (mode & 0o022 != 0 && !sticky) {
            if at == 0 {
                bail!(
                    "XDG_RUNTIME_DIR, {}, is not a directory of the user's own that only the user can change, where virtax-install keeps what its ssh connections share: set it to one, or unset it for a directory made for the run",
                    runtime.display()
                );
            }
            bail!(
                "XDG_RUNTIME_DIR, {}, lies in {}, which another user could change, where virtax-install keeps what its ssh connections share: set it to a directory only the user and root can change all the way down, or unset it for a directory made for the run",
                runtime.display(),
                directory.display()
            );
        }
    }
    Ok(())
}

#[cfg(unix)]
fn own_uid() -> u32 {
    // SAFETY: geteuid cannot fail and touches no memory.
    unsafe { libc::geteuid() }
}

/// Windows' OpenSSH client cannot share one connection between calls (it has
/// no ControlMaster): each call makes its own, whatever the person's ssh
/// configuration says of a master.
#[cfg(windows)]
const SSH_BASE_ARGS: &[&str] = &[
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=15",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=3",
    "-o",
    "ControlMaster=no",
    "-o",
    "ControlPath=none",
];

/// A tunnel's ssh: its own connection, never one shared. An ssh given a
/// master, the person's (their configuration's ControlMaster) or the
/// installer's own, hands the forward to it and ends at once, leaving the
/// forward with the master after the run.
pub(crate) fn tunnel_args<'a>(forward: &'a str, ssh_target: &'a str) -> Vec<&'a str> {
    vec![
        "-N",
        "-o",
        "BatchMode=yes",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "ConnectTimeout=15",
        "-o",
        "ServerAliveInterval=15",
        "-o",
        "ServerAliveCountMax=3",
        "-o",
        "ControlMaster=no",
        "-o",
        "ControlPath=none",
        "-L",
        forward,
        "--",
        ssh_target,
    ]
}

/// The computer's own ssh client. On Unix, `ssh` as PATH finds it.
#[cfg(unix)]
pub(crate) fn client() -> std::path::PathBuf {
    std::path::PathBuf::from("ssh")
}

/// The computer's own ssh client. On Windows a program named bare is looked
/// for in the installer's own directory and in System32 before PATH, and the
/// installer is kept in a cluster's directory: so ssh.exe is found through
/// PATH alone, leaving out any directory that is relative, the installer's own
/// or the current one, and called by its path; else Windows' own OpenSSH.
#[cfg(windows)]
pub(crate) fn client() -> std::path::PathBuf {
    let own = |path: Option<std::path::PathBuf>| path.and_then(|path| path.canonicalize().ok());
    let left_out = [
        own(std::env::current_exe()
            .ok()
            .and_then(|exe| exe.parent().map(std::path::Path::to_path_buf))),
        own(std::env::current_dir().ok()),
    ];
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
        .filter(|dir| dir.is_absolute())
        .filter(|dir| {
            let dir = dir.canonicalize().ok();
            dir.is_some() && !left_out.contains(&dir)
        })
        .map(|dir| dir.join("ssh.exe"))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| {
            std::path::PathBuf::from(
                std::env::var_os("SystemRoot").unwrap_or_else(|| "C:\\Windows".into()),
            )
            .join("System32")
            .join("OpenSSH")
            .join("ssh.exe")
        })
}

pub struct CommandOutput {
    pub stdout: String,
}

pub async fn run(target: &str, remote_cmd: &str) -> Result<CommandOutput> {
    let output = Command::new(client())
        .args(base_args()?)
        .arg("--")
        .arg(target)
        .arg(remote_cmd)
        .output()
        .await
        .with_context(|| format!("failed to spawn ssh for {target}"))?;

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    if !output.status.success() {
        bail!(
            "ssh command on {target} failed ({}):\nstdout: {}\nstderr: {}",
            output.status,
            stdout.trim(),
            stderr.trim()
        );
    }
    Ok(CommandOutput { stdout })
}

pub async fn run_stdin(target: &str, remote_cmd: &str, stdin_data: &[u8]) -> Result<CommandOutput> {
    let child = Command::new(client())
        .args(base_args()?)
        .arg("--")
        .arg(target)
        .arg(remote_cmd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("failed to spawn ssh for {target}"))?;
    sent(child, target, stdin_data).await
}

/// What `child`, an ssh to `target` whose input and outputs are pipes, did
/// with `stdin_data`: its output when it ended well, else its own words.
async fn sent(
    mut child: tokio::process::Child,
    target: &str,
    stdin_data: &[u8],
) -> Result<CommandOutput> {
    // The input is written while ssh's output is read: a command that says
    // more than a pipe holds before it has read all of its input would else
    // wait on the installer, and the installer on it, for ever. The input's
    // end is sent once it is written.
    let stdin = child.stdin.take();
    let written = async move {
        match stdin {
            Some(mut stdin) => stdin.write_all(stdin_data).await,
            None => Ok(()),
        }
    };
    let (written, output) = tokio::join!(written, child.wait_with_output());
    let output = output.with_context(|| format!("failed waiting on ssh command for {target}"))?;

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    // An ssh that ended badly says why in its own words: its input breaking
    // off then is what followed from it, never the reason.
    if !output.status.success() {
        bail!(
            "ssh command on {target} failed ({}):\nstdout: {}\nstderr: {}",
            output.status,
            stdout.trim(),
            stderr.trim()
        );
    }
    written.with_context(|| format!("failed to stream stdin over ssh to {target}"))?;
    Ok(CommandOutput { stdout })
}

pub async fn write_root_file(
    target: &str,
    remote_path: &str,
    contents: &str,
    mode: &str,
) -> Result<bool> {
    let cmd = write_root_file_command(remote_path, mode);
    let output = run_stdin(target, &cmd, contents.as_bytes())
        .await
        .with_context(|| format!("failed to write {remote_path} on {target}"))?;
    Ok(output.stdout.trim() == "changed")
}

/// The node writer: what comes on its input is written aside, made whole on
/// disk, put in place, and the directory's entry made whole; a file that is
/// already so is left alone.
pub(crate) fn write_root_file_command(remote_path: &str, mode: &str) -> String {
    let expected_mode = mode.trim_start_matches('0');
    format!(
        "sudo sh -eu -c 'dest=$1; mode=$2; want_mode=$3; dir=$(dirname \"$dest\"); mkdir -p \"$dir\"; tmp=$(mktemp \"$dest.XXXXXX\"); trap \"rm -f \\\"$tmp\\\"\" EXIT; cat >\"$tmp\"; if [ -f \"$dest\" ] && cmp -s \"$tmp\" \"$dest\"; then cur_mode=$(stat -c \"%a\" \"$dest\" 2>/dev/null || echo \"\"); if [ \"$cur_mode\" = \"$want_mode\" ]; then echo unchanged; exit 0; fi; fi; chmod \"$mode\" \"$tmp\"; sync \"$tmp\"; mv -f \"$tmp\" \"$dest\"; trap - EXIT; sync \"$dir\"; echo changed' _ {} {} {}",
        shell_quote(remote_path),
        shell_quote(mode),
        shell_quote(expected_mode),
    )
}

pub struct Tunnel {
    local_port: u16,
    child: Child,
}

impl Tunnel {
    pub async fn open(ssh_target: &str, remote_host: &str, remote_port: u16) -> Result<Self> {
        let local_port = free_local_port()?;
        let forward = format!("127.0.0.1:{local_port}:{remote_host}:{remote_port}");

        let mut child = Command::new(client())
            .args(tunnel_args(&forward, ssh_target))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("failed to open ssh tunnel to {ssh_target}"))?;

        for _ in 0..100 {
            if let Some(status) = child.try_wait()? {
                let output = child.wait_with_output().await?;
                let stderr = String::from_utf8_lossy(&output.stderr);
                bail!(
                    "ssh tunnel to {ssh_target} ({remote_host}:{remote_port}) exited early ({status}): {}",
                    stderr.trim()
                );
            }
            if tokio::net::TcpStream::connect(("127.0.0.1", local_port))
                .await
                .is_ok()
            {
                return Ok(Self { local_port, child });
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let _ = child.kill().await;
        bail!("timed out waiting for ssh tunnel to {ssh_target} ({remote_host}:{remote_port})");
    }

    pub fn local_port(&self) -> u16 {
        self.local_port
    }

    pub async fn close(mut self) {
        let _ = self.child.kill().await;
    }
}

fn free_local_port() -> Result<u16> {
    let listener =
        TcpListener::bind(("127.0.0.1", 0)).context("failed to reserve a local TCP port")?;
    Ok(listener.local_addr()?.port())
}

pub fn shell_quote(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('\'');
    for ch in text.chars() {
        if ch == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');
    quoted
}

#[cfg(test)]
mod tests {
    /// What `run_stdin` says of a host the computer's own ssh cannot connect
    /// to, a port of this computer where nothing listens, sent `input`.
    fn refused_with(input: &[u8]) -> String {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a port")
            .port();
        let target = format!("ssh://127.0.0.1:{port}");
        let said = tokio::runtime::Runtime::new()
            .expect("a runtime")
            .block_on(super::run_stdin(&target, "sh -s", input));
        match said {
            Ok(_) => panic!("nothing listens there"),
            Err(said) => format!("{said:#}"),
        }
    }

    #[cfg_attr(windows, ignore = "a stand-in for ssh run by sh")]
    #[test]
    fn a_command_that_says_more_than_a_pipe_holds_before_it_reads_its_input_ends() {
        let said = tokio::runtime::Runtime::new()
            .expect("a runtime")
            .block_on(async {
                let child = tokio::process::Command::new("sh")
                    .arg("-c")
                    .arg("head -c 200000 /dev/zero; cat >/dev/null")
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .kill_on_drop(true)
                    .spawn()
                    .expect("sh runs");
                tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    super::sent(child, "a stand-in", &vec![b'#'; 1 << 20]),
                )
                .await
            });
        let said = said.expect(
            "the input is written while the output is read: neither waits on the other for ever",
        );
        assert_eq!(said.expect("the stand-in ends well").stdout.len(), 200_000);
    }

    #[cfg_attr(windows, ignore = "the computer's own ssh, as Linux and macOS have it")]
    #[test]
    fn a_host_ssh_cannot_connect_to_is_said_in_ssh_s_words_whatever_is_sent() {
        for (input, what) in [
            (b"true\n".to_vec(), "a small input"),
            (vec![b'#'; 1 << 20], "one larger than a pipe holds"),
        ] {
            let said = refused_with(&input);
            assert!(
                said.contains("Connection refused") && !said.contains("Broken pipe"),
                "{what}: {said}"
            );
        }
    }

    #[cfg(windows)]
    use super::base_args;
    use super::{client, tunnel_args};

    /// What the computer's own ssh would use for `host`, with `args` given
    /// and the configuration a person may have, where a master is opened
    /// and shared for every host: ssh -G says it without connecting.
    fn used(args: &[&str]) -> Vec<String> {
        let dir = tempfile::tempdir().expect("a directory");
        let config = dir.path().join("config");
        std::fs::write(
            &config,
            format!(
                "Host *\n  ControlMaster auto\n  ControlPath {}\n  ControlPersist yes\n",
                dir.path().join("%C.sock").display()
            ),
        )
        .expect("a configuration");
        let output = std::process::Command::new(client())
            .arg("-G")
            .arg("-F")
            .arg(&config)
            .args(args)
            .stdin(std::process::Stdio::null())
            .output()
            .expect("the computer's ssh runs");
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter(|line| line.starts_with("controlmaster ") || line.starts_with("controlpath "))
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn a_tunnel_takes_no_part_in_a_master_the_person_s_configuration_opens() {
        assert_eq!(
            used(&tunnel_args("127.0.0.1:7400:10.0.0.1:7400", "host")),
            ["controlmaster false"],
            "no master is opened or used, and no path to one is known"
        );
    }

    #[test]
    fn every_other_call_shares_the_installer_s_own_master_or_none() {
        #[cfg(unix)]
        let own = tempfile::tempdir().expect("a directory");
        #[cfg(unix)]
        let sockets = super::made_sockets(None, own.path()).expect("the sockets' directory");
        #[cfg(unix)]
        let mut args = super::args_with(sockets.path());
        #[cfg(windows)]
        let mut args = base_args().expect("the arguments");
        args.extend(["--".to_owned(), "host".to_owned()]);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let used = used(&args);
        #[cfg(unix)]
        {
            let sockets = sockets.path().to_owned();
            assert!(
                used.iter().any(|line| line == "controlmaster auto")
                    && used
                        .iter()
                        .any(|line| line
                            .strip_prefix("controlpath ")
                            .is_some_and(|path| std::path::Path::new(path).parent()
                                == Some(sockets.as_path()))),
                "the installer's own master, its socket in its own directory: {used:?}"
            );
        }
        #[cfg(windows)]
        assert_eq!(used, ["controlmaster false"], "Windows' ssh shares none");
    }

    #[cfg(unix)]
    mod sockets {
        use std::os::unix::fs::PermissionsExt;
        use std::path::Path;

        use super::super::{Sockets, made_sockets, private};

        fn mode(path: &Path) -> u32 {
            std::fs::symlink_metadata(path)
                .expect("it is there")
                .permissions()
                .mode()
                & 0o777
        }

        fn runtime() -> tempfile::TempDir {
            let runtime = tempfile::tempdir().expect("a runtime directory");
            std::fs::set_permissions(runtime.path(), std::fs::Permissions::from_mode(0o700))
                .expect("its mode");
            runtime
        }

        /// The sockets are kept in XDG_RUNTIME_DIR/virtax-ssh, made 0700 and
        /// found so again at the next run.
        #[test]
        fn the_sockets_are_kept_in_a_directory_of_the_users_own_only_the_user_can_enter() {
            let runtime = runtime();
            for _ in 0..2 {
                let sockets = made_sockets(Some(runtime.path().to_owned()), Path::new("/nowhere"))
                    .expect("made and checked");
                assert!(matches!(sockets, Sockets::Kept(_)));
                assert_eq!(
                    sockets.path(),
                    std::fs::canonicalize(runtime.path())
                        .unwrap()
                        .join("virtax-ssh")
                );
                assert_eq!(mode(sockets.path()), 0o700);
            }
        }

        /// Without XDG_RUNTIME_DIR the run makes a directory of its own, 0700
        /// and of a name no one knows, and removes it at its end.
        #[test]
        fn without_a_runtime_directory_the_run_makes_one_and_removes_it() {
            let under = tempfile::tempdir().expect("a place");
            let sockets = made_sockets(None, under.path()).expect("made for the run");
            let path = sockets.path().to_owned();
            assert!(matches!(sockets, Sockets::Run(_)));
            assert_eq!(path.parent(), Some(under.path()));
            assert_eq!(mode(&path), 0o700);
            drop(sockets);
            assert!(!path.exists(), "removed at the run's end");
        }

        /// A directory another can enter or that is a link is refused in
        /// words, never used.
        #[test]
        fn a_directory_another_user_could_reach_is_refused() {
            let runtime = runtime();
            let sockets = runtime.path().join("virtax-ssh");
            std::fs::create_dir(&sockets).unwrap();
            std::fs::set_permissions(&sockets, std::fs::Permissions::from_mode(0o755)).unwrap();
            let said = made_sockets(Some(runtime.path().to_owned()), Path::new("/nowhere"))
                .expect_err("refused")
                .to_string();
            assert!(
                said.contains("has mode 0755") && said.contains("mode 0700"),
                "{said}"
            );

            std::fs::remove_dir(&sockets).unwrap();
            let elsewhere = tempfile::tempdir().unwrap();
            std::os::unix::fs::symlink(elsewhere.path(), &sockets).unwrap();
            let said = made_sockets(Some(runtime.path().to_owned()), Path::new("/nowhere"))
                .expect_err("refused")
                .to_string();
            assert!(said.contains("is a link"), "{said}");

            let open = tempfile::tempdir().unwrap();
            std::fs::set_permissions(open.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
            let said = made_sockets(Some(open.path().to_owned()), Path::new("/nowhere"))
                .expect_err("refused")
                .to_string();
            assert!(said.contains("XDG_RUNTIME_DIR"), "{said}");
        }

        /// A runtime directory in a directory others may write in is
        /// refused in words that name it, unless that one is sticky; a link
        /// to the runtime directory is followed, and it is its real path
        /// that is checked and used.
        #[test]
        fn a_runtime_directory_below_one_others_may_change_is_refused_unless_that_is_sticky() {
            let base = runtime();
            let open = base.path().join("open");
            let within = open.join("run");
            std::fs::create_dir_all(&within).unwrap();
            std::fs::set_permissions(&within, std::fs::Permissions::from_mode(0o700)).unwrap();
            std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).unwrap();
            let said = made_sockets(Some(within.clone()), Path::new("/nowhere"))
                .expect_err("refused")
                .to_string();
            let real = std::fs::canonicalize(&open).unwrap();
            assert!(
                said.contains(&format!(
                    "lies in {}, which another user could change",
                    real.display()
                )),
                "{said}"
            );
            let linked = base.path().join("linked");
            std::os::unix::fs::symlink(&within, &linked).unwrap();
            assert!(
                made_sockets(Some(linked.clone()), Path::new("/nowhere")).is_err(),
                "a link is judged by where it leads"
            );

            std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o1777)).unwrap();
            let sockets = made_sockets(Some(linked), Path::new("/nowhere")).expect("sticky");
            assert!(matches!(sockets, Sockets::Kept(_)));
            assert_eq!(
                sockets.path(),
                std::fs::canonicalize(&within).unwrap().join("virtax-ssh")
            );
        }

        /// A runtime directory of another user's, as root's XDG_RUNTIME_DIR
        /// is under `sudo -E`, is none of the user's: the run makes its own
        /// and removes it at its end. One of the user's own that lies in a
        /// directory of another's is refused.
        #[test]
        #[ignore = "needs root: ./check runs it with sudo"]
        fn as_root_a_runtime_directory_of_another_user_gives_a_directory_made_for_the_run() {
            let persons = runtime();
            std::os::unix::fs::chown(persons.path(), Some(65534), Some(65534)).unwrap();
            let under = tempfile::tempdir().expect("a place");
            let sockets = made_sockets(Some(persons.path().to_owned()), under.path())
                .expect("made for the run");
            assert!(matches!(sockets, Sockets::Run(_)));
            assert_eq!(sockets.path().parent(), Some(under.path()));
            assert!(
                std::fs::read_dir(persons.path()).unwrap().next().is_none(),
                "nothing is made in the person's own"
            );
            let path = sockets.path().to_owned();
            drop(sockets);
            assert!(!path.exists(), "removed at the run's end");

            let theirs = runtime();
            std::os::unix::fs::chown(theirs.path(), Some(65534), Some(65534)).unwrap();
            let mine = theirs.path().join("run");
            std::fs::create_dir(&mine).unwrap();
            std::fs::set_permissions(&mine, std::fs::Permissions::from_mode(0o700)).unwrap();
            let said = made_sockets(Some(mine), Path::new("/nowhere"))
                .expect_err("refused")
                .to_string();
            assert!(said.contains("which another user could change"), "{said}");
        }

        /// A directory another user owns, or one holding another user's
        /// socket, is refused.
        #[test]
        #[ignore = "needs root: ./check runs it with sudo"]
        fn as_root_a_directory_or_a_socket_of_another_user_is_refused() {
            let runtime = runtime();
            let sockets = runtime.path().join("virtax-ssh");
            std::fs::create_dir(&sockets).unwrap();
            std::fs::set_permissions(&sockets, std::fs::Permissions::from_mode(0o700)).unwrap();
            std::os::unix::fs::chown(&sockets, Some(65534), Some(65534)).unwrap();
            let said = private(&sockets).expect_err("refused").to_string();
            assert!(said.contains("is uid 65534's"), "{said}");

            std::os::unix::fs::chown(&sockets, Some(0), Some(0)).unwrap();
            let socket = sockets.join("0123456789abcdef");
            let _listening = std::os::unix::net::UnixListener::bind(&socket).unwrap();
            std::os::unix::fs::lchown(&socket, Some(65534), Some(65534)).unwrap();
            let said = private(&sockets).expect_err("refused").to_string();
            assert!(
                said.contains("holds 0123456789abcdef, which is uid 65534's"),
                "{said}"
            );
        }

        /// A listener at the shared path an earlier installer used is never
        /// spoken to: the installer's ssh shares only through its own
        /// directory.
        #[test]
        fn a_listener_at_a_shared_path_is_never_spoken_to() {
            let expanded = std::process::Command::new("ssh")
                .args([
                    "-G",
                    "-o",
                    "ControlPath=/tmp/virtax-ssh-%C",
                    "-p",
                    "1",
                    "127.0.0.1",
                ])
                .stdin(std::process::Stdio::null())
                .output()
                .expect("ssh -G");
            let old = String::from_utf8_lossy(&expanded.stdout)
                .lines()
                .find_map(|line| line.strip_prefix("controlpath ").map(str::to_owned))
                .expect("the shared path ssh would use");
            if Path::new(&old).exists() {
                return;
            }
            let listening = std::os::unix::net::UnixListener::bind(&old).expect("a listener there");
            listening.set_nonblocking(true).unwrap();
            let own = tempfile::tempdir().expect("a directory");
            let sockets = made_sockets(None, own.path()).expect("the sockets' directory");
            let mut args = super::super::args_with(sockets.path());
            args.extend(
                ["-p", "1", "-o", "ConnectTimeout=2", "127.0.0.1", "true"].map(str::to_owned),
            );
            let ran = std::process::Command::new("ssh")
                .args(&args)
                .stdin(std::process::Stdio::null())
                .output()
                .expect("ssh runs");
            let spoken = listening.accept().is_ok();
            let _ = std::fs::remove_file(&old);
            assert!(!ran.status.success(), "no ssh answers on port 1");
            assert!(!spoken, "the listener at {old} was spoken to");
        }
    }
}
