use std::os::unix::ffi::OsStrExt;
use std::sync::Mutex;

use super::*;

const SERVE: &str = r#"#!/bin/sh
if [ -n "$STUBBORN" ]; then trap '' TERM; fi
env > "$OUT/env.$$"
pwd > "$OUT/pwd.$$"
cat /proc/self/oom_score_adj > "$OUT/oom.$$"
id -u > "$OUT/uid.$$"
id -G > "$OUT/groups.$$"
echo "$(ulimit -Sl) $(ulimit -Hl)" > "$OUT/memlock.$$"
if [ -n "$KEEP" ]; then echo "$$" >> "$VIRTAX_DATA/kept"; fi
if [ -n "$SETUID" ]; then "$SETUID" -u > "$OUT/setuid.$$" 2>&1; fi
if [ -n "$FUSE" ]; then mkdir "$OUT/m.$$"; python3 "$FUSE" "$OUT/m.$$" > "$OUT/fuse.$$" 2>&1; fi
printf '%s\n' "$@" > "$OUT/.args.$$"
mv "$OUT/.args.$$" "$OUT/args.$$"
if [ -n "$END" ]; then exit 3; fi
exec sleep 600
"#;

/// What is done with where an image's files go, just before they go there.
type Before = Arc<Mutex<Option<Box<dyn Fn(&Path) + Send>>>>;

/// A registry whose tag can move and whose pulls can fail, counting them.
#[derive(Clone)]
struct Fake {
    digest: Arc<Mutex<String>>,
    pull_fails: Arc<std::sync::atomic::AtomicBool>,
    /// The registry does not answer at all, not even what a tag names.
    down: Arc<std::sync::atomic::AtomicBool>,
    /// The registry answers, and refuses the image.
    refused: Arc<std::sync::atomic::AtomicBool>,
    /// The registry holds what is asked of it until this is let go.
    held: Arc<std::sync::atomic::AtomicBool>,
    resolves: Arc<std::sync::atomic::AtomicUsize>,
    pulls: Arc<std::sync::atomic::AtomicUsize>,
    /// Run with where the files go, just before they are unpacked there.
    before: Before,
}

impl Default for Fake {
    fn default() -> Self {
        Self {
            digest: Arc::new(Mutex::new("sha256:abc1".to_owned())),
            pull_fails: Arc::default(),
            down: Arc::default(),
            refused: Arc::default(),
            held: Arc::default(),
            resolves: Arc::default(),
            pulls: Arc::default(),
            before: Arc::default(),
        }
    }
}

impl Fetch for Fake {
    fn resolve(&self, image: &str) -> anyhow::Result<String> {
        self.resolves
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        while self.held.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(20));
        }
        if self.down.load(std::sync::atomic::Ordering::SeqCst) {
            bail!("the registry does not answer");
        }
        if self.refused.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(virtax_images::ImageError::NoSuchImage {
                image: virtax_images::ImageName::new(image),
                reason: "401 Unauthorized".to_owned(),
            }
            .into());
        }
        Ok(self.digest.lock().unwrap().clone())
    }

    fn unpack(&self, _: &str, _: &str, into: &Path) -> anyhow::Result<Says> {
        if self.pull_fails.load(std::sync::atomic::Ordering::SeqCst) {
            bail!("the registry is down");
        }
        self.pulls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(before) = self.before.lock().unwrap().as_ref() {
            before(into);
        }
        fs::create_dir_all(into.join("bin"))?;
        fs::write(into.join("bin/serve"), SERVE)?;
        fs::set_permissions(into.join("bin/serve"), fs::Permissions::from_mode(0o755))?;
        Ok(Says {
            command: vec!["/bin/serve".to_owned()],
            args: vec!["--from-the-image".to_owned()],
        })
    }
}

type Secrets = Arc<Mutex<BTreeMap<(String, String), Vec<u8>>>>;

struct Trial {
    place: tempfile::TempDir,
    out: PathBuf,
    secrets: Secrets,
    fake: Fake,
}

impl Trial {
    fn new() -> Self {
        let place = tempfile::tempdir().unwrap();
        let out = place.path().join("out");
        fs::create_dir_all(&out).unwrap();
        Self {
            place,
            out,
            secrets: Secrets::default(),
            fake: Fake::default(),
        }
    }

    fn hosts(&self) -> Arc<Hosts> {
        self.hosts_as(Arc::new(Unchanged))
    }

    fn hosts_as(&self, users: Arc<dyn Users>) -> Arc<Hosts> {
        let secrets = Arc::clone(&self.secrets);
        Arc::new(Hosts {
            node: "worker-7".to_owned(),
            root: self.place.path().join("host"),
            pids: self.place.path().join("pids"),
            fetch: Arc::new(self.fake.clone()),
            users,
            secret: Arc::new(move |store, name| {
                secrets
                    .lock()
                    .unwrap()
                    .get(&(store.to_owned(), name.to_owned()))
                    .cloned()
            }),
            answering: None,
        })
    }

    fn service(&self, more: &str) -> HostService {
        self.service_at("127.0.0.1", more)
    }

    fn service_at(&self, at: &str, more: &str) -> HostService {
        toml::from_str(&format!(
            r#"
            name = "echo"
            at = "{at}"
            image = "registry.test/echo:1"
            args = ["--own"]
            config = {{ greeting = "hi" }}
            variables = {{ OUT = "{}", TOKEN = {{ store = "st", name = "tok" }} {more} }}
            "#,
            self.out.display()
        ))
        .unwrap()
    }

    fn started(&self, what: &str) -> Vec<String> {
        let mut found: Vec<String> = fs::read_dir(&self.out)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(&format!("{what}.")))
            .collect();
        found.sort();
        found
            .iter()
            .map(|name| fs::read_to_string(self.out.join(name)).unwrap())
            .collect()
    }

    /// The arguments of each copy started, once `times` have started and the
    /// worker has written the pid of the newest: a copy runs, and says it was
    /// started, a moment before the worker writes its pid.
    async fn until_started(&self, times: usize) -> Vec<String> {
        self.until(times, true).await
    }

    /// The arguments of each copy started, once `times` have started, the
    /// newest's pid written or not: for a copy that ends as it starts.
    async fn until_ran(&self, times: usize) -> Vec<String> {
        self.until(times, false).await
    }

    async fn until(&self, times: usize, recorded: bool) -> Vec<String> {
        for _ in 0..1000 {
            let started = self.started("args");
            let written = self
                .pid()
                .is_some_and(|pid| self.out.join(format!("args.{pid}")).exists());
            if started.len() >= times && (written || !recorded) {
                return started;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the host service is never started {times} times");
    }

    fn pid(&self) -> Option<u32> {
        found(&self.place.path().join("pids/echo")).map(|(pid, _)| pid)
    }
}

impl Drop for Trial {
    fn drop(&mut self) {
        if let Some(pid) = self.pid() {
            let _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap()),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
}

/// A host service, the user's program, is ended by the kernel as any program
/// of the host is, never kept from it as the worker that starts it is: this
/// test's own process is raised first, so that the service's 0 is the
/// worker's doing and not what it inherited.
#[tokio::test]
async fn a_host_service_is_ended_as_any_program_of_the_host() {
    std::fs::write("/proc/self/oom_score_adj", "100").expect("a process may raise its own");
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s3cret".to_vec());
    let stop = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    assert_eq!(trial.started("oom")[0].trim(), "0");
}

#[tokio::test]
async fn a_host_service_starts_with_its_arguments_then_the_workers_and_its_variables() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s3cret".to_vec());
    let stop = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &stop);
    let started = trial.until_started(1).await;
    let directory = trial.place.path().join("host/echo");
    assert_eq!(
        started[0].lines().collect::<Vec<_>>(),
        [
            "--own".to_owned(),
            "--listen=127.0.0.1".to_owned(),
            format!("--config={}", directory.join("config.json").display()),
            format!(
                "--worker={}",
                directory.join("hosted/worker.sock").display()
            ),
        ]
    );
    let env = &trial.started("env")[0];
    assert!(env.lines().any(|line| line == "TOKEN=s3cret"), "{env}");
    assert!(
        env.lines().any(|line| line == "VIRTAX_NODE=worker-7"),
        "the worker's name, beside the configuration's variables: {env}"
    );
    assert!(env.lines().any(|line| line.starts_with("PATH=")), "{env}");
    assert_eq!(
        trial.started("pwd")[0].trim(),
        directory.join("files").display().to_string()
    );
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.join("config.json")).unwrap()).unwrap();
    assert_eq!(config, serde_json::json!({ "greeting": "hi" }));
    stop.cancel();
}

#[tokio::test]
async fn a_host_service_whose_secret_does_not_exist_starts_once_it_does() {
    let trial = Trial::new();
    let stop = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &stop);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(trial.started("args").is_empty());
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"late".to_vec());
    trial.until_started(1).await;
    stop.cancel();
}

#[tokio::test]
async fn a_host_service_that_ends_is_started_again() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let stop = CancellationToken::new();
    trial
        .hosts()
        .keep(&[trial.service(r#", END = "yes""#)], &stop);
    trial.until_ran(2).await;
    stop.cancel();
}

#[tokio::test]
async fn a_restarted_worker_finds_its_host_service_running_and_starts_no_other() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let first = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &first);
    trial.until_started(1).await;
    let pid = trial.pid().unwrap();
    first.cancel();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(trial.started("args").len(), 1);
    assert_eq!(trial.pid(), Some(pid));
    again.cancel();
}

impl Trial {
    fn secret(&self, value: &[u8]) {
        self.secrets
            .lock()
            .unwrap()
            .insert(("st".to_owned(), "tok".to_owned()), value.to_vec());
    }

    /// A copy started by one worker, which then stops as a worker restarting
    /// does: its copy runs on.
    async fn started_by_a_worker_before(&self, service: &HostService) -> u32 {
        let first = CancellationToken::new();
        self.hosts().keep(std::slice::from_ref(service), &first);
        self.until_started(1).await;
        let pid = self.pid().unwrap();
        first.cancel();
        pid
    }

    fn directory(&self) -> PathBuf {
        self.place.path().join("host/echo")
    }
}

/// Whether `pid` still runs, a zombie of the test's own not counted.
fn runs(pid: u32) -> bool {
    stat(pid).is_some_and(|stat| !matches!(stat.state, 'Z' | 'X'))
}

async fn until_ended(pid: u32) {
    for _ in 0..500 {
        if !runs(pid) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the copy {pid} never ends");
}

#[tokio::test]
async fn a_restarted_worker_replaces_a_copy_whose_config_changed() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;

    let mut changed = trial.service("");
    changed.config = Some(serde_json::json!({ "greeting": "hello" }));
    let again = CancellationToken::new();
    trial.hosts().keep(&[changed], &again);
    trial.until_started(2).await;
    until_ended(old).await;
    let new = trial.pid().unwrap();
    assert_ne!(new, old);
    let config: serde_json::Value =
        serde_json::from_slice(&fs::read(trial.directory().join("config.json")).unwrap()).unwrap();
    assert_eq!(config, serde_json::json!({ "greeting": "hello" }));
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_replaces_a_copy_whose_secret_changed_and_keeps_no_value() {
    let trial = Trial::new();
    trial.secret(b"first-value");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    let record = fs::read_to_string(trial.place.path().join("pids/.started/echo")).unwrap();
    assert!(!record.contains("first-value"), "{record}");
    assert!(record.contains(r#""store":"st","name":"tok""#), "{record}");

    trial.secret(b"second-value");
    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    trial.until_started(2).await;
    until_ended(old).await;
    assert!(
        trial.started("env")[1]
            .lines()
            .any(|line| line == "TOKEN=second-value")
    );
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_that_cannot_read_a_secret_yet_keeps_the_copy_until_it_can() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial.secrets.lock().unwrap().clear();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(trial.pid(), Some(old));
    trial.secret(b"s");
    tokio::time::sleep(RECHECK + Duration::from_secs(2)).await;
    assert_eq!(trial.pid(), Some(old));
    assert_eq!(trial.started("args").len(), 1);
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_ends_a_service_no_longer_listed_and_removes_its_directory() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    assert!(trial.directory().is_dir());

    let again = CancellationToken::new();
    trial.hosts().keep(&[], &again);
    until_ended(old).await;
    for _ in 0..100 {
        if !trial.directory().exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!trial.directory().exists());
    assert!(!trial.place.path().join("pids/echo").exists());
    assert!(!trial.place.path().join("pids/.started/echo").exists());
    assert_eq!(trial.started("args").len(), 1);
    again.cancel();
}

#[tokio::test]
async fn a_copy_that_does_not_end_when_asked_is_killed_after_the_patience() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial
        .started_by_a_worker_before(&trial.service(r#", STUBBORN = "yes""#))
        .await;

    let since = Instant::now();
    let again = CancellationToken::new();
    trial.hosts().keep(&[], &again);
    tokio::time::sleep(PATIENCE / 2).await;
    assert!(
        runs(old),
        "it ignores the signal, so it runs until the patience is over"
    );
    until_ended(old).await;
    assert!(since.elapsed() >= PATIENCE);
    again.cancel();
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[tokio::test]
async fn what_a_copy_was_started_with_is_open_to_the_worker_alone() {
    let trial = Trial::new();
    trial.secret(b"s");
    let pids = trial.place.path().join("pids");
    fs::create_dir_all(pids.join(".started")).unwrap();
    fs::set_permissions(&pids, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(pids.join(".started"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(pids.join(".started/echo"), "{}").unwrap();
    fs::set_permissions(
        pids.join(".started/echo"),
        fs::Permissions::from_mode(0o644),
    )
    .unwrap();

    let stop = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    assert_eq!(mode(&pids), 0o700);
    assert_eq!(mode(&pids.join(".started")), 0o700);
    assert_eq!(mode(&pids.join(".started/echo")), 0o600);
    assert_eq!(mode(&pids.join("echo")), 0o600);
    assert_eq!(mode(&pids.join(".key")), 0o600);
    stop.cancel();
}

#[tokio::test]
async fn a_copy_compared_again_later_and_found_to_differ_is_replaced() {
    let trial = Trial::new();
    trial.secret(b"first");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial.secrets.lock().unwrap().clear();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(trial.pid(), Some(old), "kept while it cannot be compared");
    trial.secret(b"second");
    trial.until_started(2).await;
    until_ended(old).await;
    assert_ne!(trial.pid(), Some(old));
    assert!(
        trial.started("env")[1]
            .lines()
            .any(|line| line == "TOKEN=second")
    );
    again.cancel();
}

#[tokio::test]
async fn a_restarted_worker_replaces_a_copy_whose_tag_moved() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    trial.until_started(2).await;
    until_ended(old).await;
    assert_eq!(
        trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(
        fs::read_to_string(trial.directory().join(DIGEST)).unwrap(),
        "sha256:abc2"
    );
    again.cancel();
}

#[tokio::test]
async fn a_copy_whose_new_image_cannot_be_pulled_runs_on_until_it_can() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();
    trial
        .fake
        .pull_fails
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        runs(old),
        "the old copy is not ended for a new one that cannot start"
    );
    assert_eq!(trial.pid(), Some(old));
    assert_eq!(trial.started("args").len(), 1);

    trial
        .fake
        .pull_fails
        .store(false, std::sync::atomic::Ordering::SeqCst);
    trial.until_started(2).await;
    until_ended(old).await;
    again.cancel();
}

#[test]
fn the_keyed_digest_is_hmac_sha256() {
    assert_eq!(
        hex(&keyed(
            b"key",
            b"The quick brown fox jumps over the lazy dog"
        )),
        "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
    );
}

#[test]
fn a_program_is_always_taken_inside_the_services_files() {
    let files = Path::new("/keep/host/echo/files");
    assert_eq!(inside(files, "/bin/serve"), files.join("bin/serve"));
    assert_eq!(inside(files, "bin/serve"), files.join("bin/serve"));
    assert_eq!(inside(files, "../../etc/evil"), files.join("etc/evil"));
}

const NOBODY: u32 = 65534;

struct Nobody;

impl Users for Nobody {
    fn user(&self, _: &str) -> anyhow::Result<Option<(u32, u32)>> {
        Ok(Some((NOBODY, NOBODY)))
    }
}

#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_host_service_runs_as_its_own_user_and_in_no_other_group() {
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&fs::metadata("/proc/self").unwrap()),
        0,
        "the test starts a process as another user, so it runs as root"
    );
    // As the worker's unit has it: the service, given its user, is still at 0.
    fs::write("/proc/self/oom_score_adj", "-900").expect("root may lower its own");
    let trial = Trial::new();
    fs::set_permissions(trial.place.path(), fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(&trial.out, fs::Permissions::from_mode(0o777)).unwrap();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let stop = CancellationToken::new();
    trial
        .hosts_as(Arc::new(Nobody))
        .keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    assert_eq!(trial.started("uid")[0].trim(), NOBODY.to_string());
    assert_eq!(trial.started("groups")[0].trim(), NOBODY.to_string());
    assert_eq!(trial.started("oom")[0].trim(), "0");
    let directory = trial.place.path().join("host/echo");
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&fs::metadata(directory.join("files")).unwrap()),
        NOBODY
    );
    assert_eq!(capability(&directory.join("files/bin/serve")), low_ports());
    stop.cancel();
}

#[tokio::test]
async fn a_host_service_whose_address_is_not_on_the_worker_waits_and_is_not_started() {
    let trial = Trial::new();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    let stop = CancellationToken::new();
    trial
        .hosts()
        .keep(&[trial.service_at("192.0.2.250", "")], &stop);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(trial.started("args").is_empty());
    assert_eq!(trial.pid(), None);
    let error = on_this_worker(&trial.service_at("192.0.2.250", "")).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("192.0.2.250 is not on this worker"),
        "{error}"
    );
    on_this_worker(&trial.service("")).unwrap();
    stop.cancel();
}

fn capability(program: &Path) -> Vec<u8> {
    let path = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(program.as_os_str()))
        .unwrap();
    let mut value = vec![0u8; 64];
    // SAFETY: the path and the name are NUL-terminated and live across the call,
    // and the buffer is live and as long as the length given.
    let read = unsafe {
        libc::getxattr(
            path.as_ptr(),
            c"security.capability".as_ptr(),
            value.as_mut_ptr().cast(),
            value.len(),
        )
    };
    value.truncate(usize::try_from(read).unwrap_or(0));
    value
}

#[test]
fn a_program_that_leads_outside_the_services_files_gets_no_capability() {
    let place = tempfile::tempdir().unwrap();
    let files = place.path().join("files");
    fs::create_dir_all(files.join("bin")).unwrap();
    std::os::unix::fs::symlink("/usr/bin/true", files.join("bin/away")).unwrap();
    let refused = may_listen_on_low_ports(&Held::open(&files).unwrap(), "/bin/away", held::own().0)
        .unwrap_err();
    assert!(
        format!("{refused:#}").contains("cannot be found inside the service's files"),
        "{refused:#}"
    );
    assert!(capability(Path::new("/usr/bin/true")).is_empty());
}

#[test]
fn the_capability_is_cap_net_bind_service_alone_permitted_and_effective() {
    assert_eq!(
        low_ports(),
        [1, 0, 0, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
    );
}

/// A host service's files are whole only once made safe: after a power loss
/// of either kind once they are kept, they are as unpacked and are not
/// fetched again; files a build before kept under a digest not made safe,
/// which a power loss may have cut, are fetched again.
#[test]
fn a_host_service_s_files_are_kept_only_once_made_safe() {
    use crate::work::durable::power_loss::{Lost, PowerLoss};
    for lost in [Lost::Names, Lost::Bytes] {
        let trial = Trial::new();
        let hosts = trial.hosts();
        let service = trial.service("");
        let place = hosts.place(&service);
        fs::create_dir_all(&place.directory).unwrap();
        let steps = PowerLoss::default();
        steps.written_by_others(&place.directory);
        keep_files(
            &place,
            &service,
            &trial.fake,
            &steps,
            None,
            Fresh::IfChanged,
        )
        .unwrap();
        steps.lose(lost);
        let (digest, says, how, _) = keep_files(
            &place,
            &service,
            &trial.fake,
            &steps,
            None,
            Fresh::IfChanged,
        )
        .unwrap();
        assert_eq!(how, FilesKept::Safe, "{lost:?}");
        assert_eq!(digest, "sha256:abc1", "{lost:?}");
        assert_eq!(says.command, ["/bin/serve"], "{lost:?}");
        assert_eq!(
            trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "{lost:?}: files made safe are kept, not fetched again"
        );
        assert_eq!(
            fs::read_to_string(place.files().join("bin/serve")).unwrap(),
            SERVE,
            "{lost:?}: the files are as unpacked"
        );
    }
    // The first start after an upgrade, its registry down: the files a build
    // before kept, not made safe, are used as they are, and the service is
    // held against its registry until they can be fetched again.
    let trial = Trial::new();
    let hosts = trial.hosts();
    let service = trial.service("");
    let place = hosts.place(&service);
    fs::create_dir_all(place.files().join("bin")).unwrap();
    fs::write(place.files().join("bin/serve"), "from before").unwrap();
    fs::write(
        place.directory.join("says.json"),
        b"{\"command\":[\"/bin/serve\"],\"args\":[]}",
    )
    .unwrap();
    fs::write(place.directory.join("digest"), "sha256:abc1").unwrap();
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (digest, _, how, _) = keep_files(
        &place,
        &service,
        &trial.fake,
        &crate::work::durable::Disk,
        None,
        Fresh::IfChanged,
    )
    .unwrap();
    assert_eq!((digest.as_str(), how), ("sha256:abc1", FilesKept::Before));
    assert_eq!(
        fs::read_to_string(place.files().join("bin/serve")).unwrap(),
        "from before",
        "used as they are while the registry is down"
    );
    assert!(
        matches!(hosts.compare(&service), Compared::Unknown(_)),
        "held against its registry while it is down"
    );
    trial
        .fake
        .down
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(hosts.compare(&service), Compared::Differs(_)),
        "it differs once the registry answers, and is replaced"
    );
    let (_, _, how, _) = keep_files(
        &place,
        &service,
        &trial.fake,
        &crate::work::durable::Disk,
        None,
        Fresh::IfChanged,
    )
    .unwrap();
    assert_eq!(how, FilesKept::Safe);
    assert_eq!(
        trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "fetched again and made safe"
    );
    assert_eq!(
        fs::read_to_string(place.files().join("bin/serve")).unwrap(),
        SERVE
    );
    assert!(
        !place.directory.join("digest").exists(),
        "the digest from before is removed"
    );
}

/// Runs `act` on a thread of its own as the service's user, nobody, as a
/// process of that user would: the credentials are the thread's alone.
fn as_the_services_user<T: Send + 'static>(
    act: impl FnOnce() -> T + Send + 'static,
) -> std::thread::JoinHandle<T> {
    as_user(NOBODY, act)
}

/// Runs `act` on a thread of its own as the user and group `id`, with no
/// other group.
fn as_user<T: Send + 'static>(
    id: u32,
    act: impl FnOnce() -> T + Send + 'static,
) -> std::thread::JoinHandle<T> {
    std::thread::spawn(move || {
        let nobody = libc::c_long::from(id);
        // SAFETY: the raw calls change this thread's credentials alone, which
        // is what is wanted; none touches memory.
        unsafe {
            assert_eq!(
                libc::syscall(libc::SYS_setgroups, 0, std::ptr::null::<libc::gid_t>()),
                0
            );
            assert_eq!(
                libc::syscall(libc::SYS_setresgid, nobody, nobody, nobody),
                0
            );
            assert_eq!(
                libc::syscall(libc::SYS_setresuid, nobody, nobody, nobody),
                0
            );
        }
        act()
    })
}

/// A file of the worker's outside every service's directory, to see that
/// nothing a service does there reaches it.
struct Outside {
    _place: tempfile::TempDir,
    directory: PathBuf,
}

impl Outside {
    fn new() -> Self {
        let place = tempfile::tempdir().unwrap();
        let directory = place.path().join("outside");
        fs::create_dir(&directory).unwrap();
        fs::set_permissions(place.path(), fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o755)).unwrap();
        for name in ["file", "serve", "x"] {
            fs::write(directory.join(name), "the worker's own\n").unwrap();
            fs::set_permissions(directory.join(name), fs::Permissions::from_mode(0o644)).unwrap();
        }
        Self {
            _place: place,
            directory,
        }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }

    /// Every file here as it was made: the worker's, 0644, its own words, no
    /// capability.
    fn untouched(&self) {
        for name in ["file", "serve", "x"] {
            let path = self.directory.join(name);
            let found = fs::symlink_metadata(&path).unwrap();
            assert_eq!(std::os::unix::fs::MetadataExt::uid(&found), 0, "{name}");
            assert_eq!(found.permissions().mode() & 0o7777, 0o644, "{name}");
            assert_eq!(
                fs::read_to_string(&path).unwrap(),
                "the worker's own\n",
                "{name}"
            );
            assert!(capability(&path).is_empty(), "{name}");
        }
        let names: BTreeSet<String> = fs::read_dir(&self.directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            BTreeSet::from(["file", "serve", "x"].map(String::from))
        );
    }
}

fn as_root_trial() -> Trial {
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&fs::metadata("/proc/self").unwrap()),
        0,
        "the test acts as another user, so it runs as root"
    );
    let trial = Trial::new();
    fs::set_permissions(trial.place.path(), fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(&trial.out, fs::Permissions::from_mode(0o777)).unwrap();
    trial
        .secrets
        .lock()
        .unwrap()
        .insert(("st".to_owned(), "tok".to_owned()), b"s".to_vec());
    trial
}

fn kill(pid: u32) {
    let _ = nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap()),
        nix::sys::signal::Signal::SIGKILL,
    );
}

/// Where the descriptor `fd` of the process `pid` leads. The stand-in sends
/// its standard output elsewhere a moment as it starts; its standard error is
/// always what it was handed.
fn handed(pid: u32, fd: u32) -> PathBuf {
    fs::read_link(format!("/proc/{pid}/fd/{fd}")).unwrap()
}

/// What only the worker may change in a service's directory is its own: the
/// directory (of the service's group, entered by its user alone), its config
/// (of the service's group), its log, the directory of its socket (of the
/// service's group); the files alone are the service's.
fn laid_out(directory: &Path) {
    let of = |name: &str| fs::symlink_metadata(directory.join(name)).unwrap();
    let owned = |found: &fs::Metadata| {
        (
            std::os::unix::fs::MetadataExt::uid(found),
            std::os::unix::fs::MetadataExt::gid(found),
            found.permissions().mode() & 0o7777,
        )
    };
    assert_eq!(
        owned(&fs::symlink_metadata(directory).unwrap()),
        (0, NOBODY, 0o750)
    );
    assert!(of("config.json").is_file());
    assert_eq!(owned(&of("config.json")), (0, NOBODY, 0o640));
    assert!(of("log").is_file());
    assert_eq!(owned(&of("log")), (0, 0, 0o600));
    assert!(of("hosted").is_dir());
    assert_eq!(owned(&of("hosted")), (0, NOBODY, 0o750));
    assert_eq!(std::os::unix::fs::MetadataExt::uid(&of("files")), NOBODY);
    assert!(of("data").is_dir());
    assert_eq!(owned(&of("data")), (NOBODY, NOBODY, 0o700));
    assert!(!directory.join("worker.sock").exists());
}

/// What a service keeps in the directory it is told of, `VIRTAX_DATA`, is
/// there after it ends and is started again, after its image changes and
/// after a worker's restart, and is gone with the service.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_what_a_service_keeps_outlives_its_restart_and_its_image_and_goes_with_it() {
    let trial = as_root_trial();
    let service = trial.service(r#", KEEP = "1""#);
    let directory = trial.place.path().join("host/echo");
    let data = directory.join("data");
    let first = CancellationToken::new();
    trial
        .hosts_as(Arc::new(Nobody))
        .keep(std::slice::from_ref(&service), &first);
    trial.until_started(1).await;
    assert!(
        trial.started("env")[0]
            .lines()
            .any(|line| line == format!("VIRTAX_DATA={}", data.display())),
        "the service is told where it keeps things"
    );
    let below = data.clone();
    as_the_services_user(move || {
        fs::create_dir(below.join("db")).unwrap();
        fs::write(below.join("db/state"), "kept").unwrap();
    })
    .join()
    .unwrap();
    kill(trial.pid().unwrap());
    trial.until_started(2).await;
    first.cancel();
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();
    let again = CancellationToken::new();
    trial
        .hosts_as(Arc::new(Nobody))
        .keep(std::slice::from_ref(&service), &again);
    trial.until_started(3).await;
    assert_eq!(
        trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "its image changed"
    );
    let kept: Vec<String> = fs::read_to_string(data.join("kept"))
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(kept.len(), 3, "each start wrote beside the one before");
    assert_eq!(fs::read_to_string(data.join("db/state")).unwrap(), "kept");
    laid_out(&directory);
    again.cancel();
    let without = CancellationToken::new();
    trial.hosts_as(Arc::new(Nobody)).keep(&[], &without);
    for _ in 0..500 {
        if !directory.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!directory.exists(), "it is gone with the service");
    without.cancel();
}

/// Nothing a service puts in the directory it keeps things in leads the
/// worker anywhere: links under every name the worker keeps beside it, and
/// to outside, a set-id file and FIFOs, which would hold up any worker that
/// opened one. Across its restart, a new image and a worker's restart, the
/// worker opens, gives and sets nothing under it, and touches nothing
/// outside.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_nothing_a_service_keeps_leads_the_worker() {
    let trial = as_root_trial();
    let outside = Outside::new();
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let data = directory.join("data");
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let (below, to) = (data.clone(), outside.directory.clone());
    let put = as_the_services_user(move || {
        let link =
            |name: &str, to: &Path| std::os::unix::fs::symlink(to, below.join(name)).unwrap();
        for name in ["config.json", "log", "says.json", "digest", "worker.sock"] {
            link(name, &to.join("file"));
        }
        for name in ["files", "hosted", ".files.making", "outside"] {
            link(name, &to);
        }
        for name in ["fifo", "x"] {
            nix::unistd::mkfifo(
                &below.join(name),
                nix::sys::stat::Mode::from_bits_truncate(0o600),
            )
            .unwrap();
        }
        fs::write(below.join("set-id"), "#!/bin/sh\n").unwrap();
        fs::set_permissions(below.join("set-id"), fs::Permissions::from_mode(0o6755)).unwrap();
        let swapped = fs::rename(&below, below.with_file_name("data.aside")).is_ok();
        let linked = std::os::unix::fs::symlink(&to, below.with_file_name("data.link")).is_ok();
        (swapped, linked)
    })
    .join()
    .unwrap();
    assert_eq!(
        put,
        (false, false),
        "the service's user cannot replace the directory itself"
    );
    let before = shown(&data);
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();
    let (hosts_again, service_again) = (trial.hosts_as(Arc::new(Nobody)), service.clone());
    let started = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::task::spawn_blocking(move || hosts_again.prepare(&service_again)),
    )
    .await
    .expect("the worker is held up by nothing in the service's data")
    .unwrap()
    .unwrap();
    let pid = started.process.pid();
    assert_eq!(handed(pid, 2), directory.join("log"));
    kill(pid);
    assert_eq!(
        trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "its image changed"
    );
    outside.untouched();
    assert_eq!(shown(&data), before, "nothing under it was changed");
    laid_out(&directory);
}

/// Each name in `directory`, itself and never what a link names: its kind,
/// owner and mode, and where a link leads.
fn shown(directory: &Path) -> BTreeMap<String, (u32, u32, Option<PathBuf>)> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let found = fs::symlink_metadata(entry.path()).unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                (
                    std::os::unix::fs::MetadataExt::uid(&found),
                    std::os::unix::fs::MetadataExt::mode(&found),
                    fs::read_link(entry.path()).ok(),
                ),
            )
        })
        .collect()
}

/// The name of the directory a service keeps things in, as a layout before
/// may leave it: one the service made there is its own and kept with what
/// it holds; one of the worker's not yet given, as a power loss leaves it,
/// is given; anything else of the service's, a link above all, is left as
/// it is and never followed.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_data_name_found_at_the_start_is_kept_given_or_left_but_never_followed() {
    let trial = as_root_trial();
    let outside = Outside::new();
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let data = directory.join("data");
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let start = || {
        let started = hosts.prepare(&service).unwrap();
        kill(started.process.pid());
        let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    };
    start();

    fs::write(data.join("state"), "the service's").unwrap();
    std::os::unix::fs::chown(data.join("state"), Some(NOBODY), Some(NOBODY)).unwrap();
    fs::set_permissions(&data, fs::Permissions::from_mode(0o750)).unwrap();
    start();
    assert_eq!(
        fs::read_to_string(data.join("state")).unwrap(),
        "the service's"
    );
    assert_eq!(
        fs::symlink_metadata(&data).unwrap().permissions().mode() & 0o7777,
        0o750,
        "the service's own is left as it is"
    );

    fs::remove_dir_all(&data).unwrap();
    fs::create_dir(&data).unwrap();
    start();
    laid_out(&directory);

    fs::remove_dir_all(&data).unwrap();
    std::os::unix::fs::symlink(&outside.directory, &data).unwrap();
    std::os::unix::fs::lchown(&data, Some(NOBODY), Some(NOBODY)).unwrap();
    start();
    assert_eq!(fs::read_link(&data).unwrap(), outside.directory);
    outside.untouched();
}

/// A service whose user puts links where the worker writes its config and
/// its log, and then ends, moves the worker to touch nothing outside its
/// directory: the copy started again is handed its own log.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_service_moves_the_worker_to_touch_nothing_outside_its_directory_at_its_restart()
{
    let trial = as_root_trial();
    let outside = Outside::new();
    let stop = CancellationToken::new();
    trial
        .hosts_as(Arc::new(Nobody))
        .keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    let directory = trial.place.path().join("host/echo");
    let (config, log) = (outside.file("file"), outside.file("x"));
    let at = directory.clone();
    let planted = as_the_services_user(move || {
        [("config.json", config), ("log", log)].map(|(name, to)| {
            let _ = fs::remove_file(at.join(name));
            std::os::unix::fs::symlink(&to, at.join(name)).is_ok()
        })
    })
    .join()
    .unwrap();
    kill(trial.pid().unwrap());
    trial.until_started(2).await;
    let pid = trial.pid().unwrap();
    outside.untouched();
    // Its standard error: the stand-in sends its standard output elsewhere a
    // moment as it starts.
    assert_eq!(handed(pid, 2), directory.join("log"));
    laid_out(&directory);
    assert_eq!(
        planted,
        [false, false],
        "the service's user cannot replace them"
    );
    stop.cancel();
}

/// Whatever the service's user swaps in its files while the worker starts
/// it, the worker gives nothing outside them to that user and sets no
/// capability outside them.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_what_the_worker_gives_and_sets_in_a_services_files_stays_inside_them() {
    let trial = as_root_trial();
    let outside = Outside::new();
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let service = trial.service("");
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let files = trial.place.path().join("host/echo/files");
    let swapped: Vec<String> = (0..64)
        .map(|at| format!("d{at}"))
        .chain([String::from("bin")])
        .collect();
    for name in &swapped[..64] {
        fs::create_dir(files.join(name)).unwrap();
        fs::write(files.join(name).join("x"), "the service's").unwrap();
        std::os::unix::fs::chown(files.join(name), Some(NOBODY), Some(NOBODY)).unwrap();
        std::os::unix::fs::chown(files.join(name).join("x"), Some(NOBODY), Some(NOBODY)).unwrap();
    }
    let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let racing = {
        let (files, to, stopping) = (
            files.clone(),
            outside.directory.clone(),
            Arc::clone(&stopping),
        );
        as_the_services_user(move || {
            while !stopping.load(std::sync::atomic::Ordering::SeqCst) {
                for name in &swapped {
                    let (real, aside) = (files.join(name), files.join(format!("{name}.aside")));
                    if fs::rename(&real, &aside).is_ok() {
                        let _ = std::os::unix::fs::symlink(&to, &real);
                        std::thread::sleep(Duration::from_micros(20));
                        let _ = fs::remove_file(&real);
                        let _ = fs::rename(&aside, &real);
                    }
                }
            }
        })
    };
    for _ in 0..300 {
        let _ = fs::remove_file(trial.place.path().join("pids/echo"));
        if let Ok(started) = hosts.prepare(&service) {
            kill(started.process.pid());
        }
    }
    stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    racing.join().unwrap();
    outside.untouched();
}

/// A new image's files are unpacked where no one but the worker can reach
/// them, whatever modes the image gives its directories: no one holds a
/// directory of the tree open across its giving, puts a link, a file or a
/// FIFO in it, or links through it.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_new_image_is_unpacked_where_no_one_but_the_worker_can_reach_it() {
    let trial = as_root_trial();
    let outside = Outside::new();
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let service = trial.service("");
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let to = outside.directory.clone();
    let held: Arc<Mutex<Option<i32>>> = Arc::default();
    let tried = Arc::new(Mutex::new(Vec::new()));
    let (keep, said) = (Arc::clone(&held), Arc::clone(&tried));
    *trial.fake.before.lock().unwrap() = Some(Box::new(move |into: &Path| {
        // As an image's /tmp is: a directory every user may write in.
        fs::create_dir_all(into.join("tmp")).unwrap();
        fs::set_permissions(into.join("tmp"), fs::Permissions::from_mode(0o777)).unwrap();
        let (into, to) = (into.to_owned(), to.clone());
        let (fd, planted) = as_the_services_user(move || {
            let at = std::ffi::CString::new(into.join("tmp").as_os_str().as_bytes()).unwrap();
            // SAFETY: the path is NUL-terminated and lives across the call.
            let fd = unsafe { libc::open(at.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY) };
            let planted = [
                std::os::unix::fs::symlink(&to, into.join("link")).is_ok(),
                fs::write(into.join("tmp/planted"), "nobody's").is_ok(),
                nix::unistd::mkfifo(&into.join("tmp/fifo"), nix::sys::stat::Mode::S_IRWXU).is_ok(),
            ];
            ((fd >= 0).then_some(fd), planted)
        })
        .join()
        .unwrap();
        *keep.lock().unwrap() = fd;
        said.lock().unwrap().extend(planted);
    }));
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();
    let second = hosts.prepare(&service);
    // What a descriptor held from before could do once the files are given.
    let through = held.lock().unwrap().map(|fd| {
        let to = outside.file("file");
        as_the_services_user(move || {
            let name = |text: &str| std::ffi::CString::new(text).unwrap();
            let target = std::ffi::CString::new(to.as_os_str().as_bytes()).unwrap();
            // SAFETY: the names are NUL-terminated and live across each call.
            unsafe {
                [
                    libc::symlinkat(target.as_ptr(), fd, name("through").as_ptr()) == 0,
                    libc::mkfifoat(fd, name("fifo-through").as_ptr(), 0o600) == 0,
                    libc::linkat(
                        libc::AT_FDCWD,
                        target.as_ptr(),
                        fd,
                        name("linked").as_ptr(),
                        0,
                    ) == 0,
                ]
            }
        })
        .join()
        .unwrap()
    });
    if let Ok(second) = &second {
        kill(second.process.pid());
    }
    outside.untouched();
    second.unwrap();
    let files = trial.place.path().join("host/echo/files");
    let in_tmp: Vec<_> = fs::read_dir(files.join("tmp"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(
        in_tmp.is_empty(),
        "nothing put in the image's /tmp: {in_tmp:?}"
    );
    assert!(!files.join("link").exists());
    assert_eq!(
        through, None,
        "no directory of the tree was held open from outside"
    );
    assert_eq!(
        *tried.lock().unwrap(),
        [false, false, false],
        "nothing could be put there"
    );
}

/// The capability goes only on a file the service's user owns: a program
/// named inside the files that is a link of a file of the host's own gets
/// none, and the service is not started.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_only_a_file_the_services_user_owns_is_let_listen_on_a_low_port() {
    let trial = as_root_trial();
    let outside = Outside::new();
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let first = hosts.prepare(&trial.service("")).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    // A hard link to a file of the host's, as one is made where the kernel
    // does not keep a user from linking what it does not own.
    let files = trial.place.path().join("host/echo/files");
    fs::hard_link(outside.file("serve"), files.join("bin/linked")).unwrap();
    let mut service = trial.service("");
    service.command = Some(vec!["/bin/linked".to_owned()]);
    let refused = hosts
        .prepare(&service)
        .map(|started| kill(started.process.pid()));
    fs::remove_file(files.join("bin/linked")).unwrap();
    outside.untouched();
    let refused = refused.unwrap_err();
    assert!(
        format!("{refused:#}").contains("is not the service's own file"),
        "{refused:#}"
    );
}

/// A service's directory of a layout before, given whole to its user, with
/// links that user put where the worker writes, and that user's process
/// putting them back as fast as it can: the worker brings it to the layout
/// where only the worker writes, and touches nothing outside it.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_services_directory_of_a_layout_before_is_taken_back_touching_nothing_outside_it()
{
    let trial = as_root_trial();
    let outside = Outside::new();
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let laid_before = trial.hosts().prepare(&service).unwrap();
    kill(laid_before.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    // As a build before left it: everything the service's user's, 0700.
    for name in ["config.json", "log", "hosted"] {
        let path = directory.join(name);
        if path.is_dir() {
            fs::remove_dir_all(&path).unwrap();
        } else {
            let _ = fs::remove_file(&path);
        }
    }
    let mut pending = vec![directory.clone()];
    while let Some(path) = pending.pop() {
        std::os::unix::fs::lchown(&path, Some(NOBODY), Some(NOBODY)).unwrap();
        if fs::symlink_metadata(&path).unwrap().is_dir() {
            pending.extend(
                fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        }
    }
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let links = [
        ("config.json", outside.file("file")),
        ("log", outside.file("x")),
        ("worker.sock", outside.file("serve")),
        (".files.making", outside.directory.clone()),
        ("says.json", outside.file("serve")),
    ];
    let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let putting = {
        let (at, stopping) = (directory.clone(), Arc::clone(&stopping));
        as_the_services_user(move || {
            let mut put = 0_u32;
            loop {
                for (name, to) in &links {
                    let _ = fs::remove_file(at.join(name));
                    if std::os::unix::fs::symlink(to, at.join(name)).is_ok() {
                        put += 1;
                    }
                }
                if stopping.load(std::sync::atomic::Ordering::SeqCst) {
                    return put;
                }
            }
        })
    };
    while fs::symlink_metadata(directory.join("config.json")).is_err() {
        std::thread::sleep(Duration::from_millis(1));
    }
    let started = hosts.prepare(&service);
    stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        putting.join().unwrap() > 0,
        "the links were there before the worker came"
    );
    let log = started
        .as_ref()
        .map(|started| handed(started.process.pid(), 2))
        .ok();
    if let Ok(started) = &started {
        kill(started.process.pid());
    }
    outside.untouched();
    started.unwrap();
    assert_eq!(log, Some(directory.join("log")));
    laid_out(&directory);
}

/// The socket the worker answers a service on is where the service's user
/// cannot put a link: across a worker's restart, its copy running on and
/// putting one back as fast as it can, nothing outside its directory is
/// opened to anyone.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_the_socket_a_service_is_answered_on_is_where_its_user_cannot_lead_the_worker() {
    let trial = as_root_trial();
    let outside = Outside::new();
    let answered = |trial: &Trial| {
        let mut hosts = Arc::into_inner(trial.hosts_as(Arc::new(Nobody))).unwrap();
        hosts.answering = Some(super::super::hosted::Answering {
            who: Arc::new(|_| None),
            sockets: Arc::default(),
        });
        Arc::new(hosts)
    };
    let before = CancellationToken::new();
    answered(&trial).keep(&[trial.service("")], &before);
    trial.until_started(1).await;
    before.cancel();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let directory = trial.place.path().join("host/echo");
    let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let putting = {
        let (at, to, stopping) = (
            directory.clone(),
            outside.file("file"),
            Arc::clone(&stopping),
        );
        as_the_services_user(move || {
            while !stopping.load(std::sync::atomic::Ordering::SeqCst) {
                for socket in [at.join("worker.sock"), at.join("hosted/worker.sock")] {
                    let _ = fs::remove_file(&socket);
                    let _ = std::os::unix::fs::symlink(&to, &socket);
                }
            }
        })
    };
    for _ in 0..8 {
        let restarted = CancellationToken::new();
        answered(&trial).keep(&[trial.service("")], &restarted);
        tokio::time::sleep(Duration::from_millis(700)).await;
        restarted.cancel();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    putting.join().unwrap();
    outside.untouched();
    let hosted = fs::symlink_metadata(directory.join("hosted")).unwrap();
    assert_eq!(hosted.permissions().mode() & 0o7777, 0o750);
    assert_eq!(std::os::unix::fs::MetadataExt::uid(&hosted), 0);
    assert_eq!(std::os::unix::fs::MetadataExt::gid(&hosted), NOBODY);
}

/// Files a service's user was not given yet are given each by what was
/// opened, never by a name: a user that swaps a name for a link of another
/// file as fast as it can, in a directory of the files it may write in, is
/// given nothing outside them.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_files_given_again_give_nothing_a_name_is_swapped_for() {
    let trial = as_root_trial();
    let outside = Outside::new();
    // A file of the worker's that every user may read and write, which the
    // kernel lets anyone link.
    let victim = outside.directory.parent().unwrap().join("shared");
    fs::write(&victim, "the worker's own\n").unwrap();
    fs::set_permissions(&victim, fs::Permissions::from_mode(0o666)).unwrap();
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let service = trial.service("");
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let files = trial.place.path().join("host/echo/files");
    let open = files.join("open");
    fs::create_dir(&open).unwrap();
    fs::set_permissions(&open, fs::Permissions::from_mode(0o777)).unwrap();
    // Files not the user's yet, one link each, as files kept for another
    // user are.
    let names: Vec<String> = (0..200).map(|at| format!("f{at}")).collect();
    for name in &names {
        fs::write(open.join(name), "kept").unwrap();
    }
    let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let racing = {
        let (open, victim, stopping) = (open.clone(), victim.clone(), Arc::clone(&stopping));
        as_the_services_user(move || {
            // Beside each name, a link of the victim, the two exchanged as
            // fast as can be: each name is always there, now the one file,
            // now the other.
            for name in &names {
                fs::hard_link(&victim, open.join(format!("{name}.v"))).unwrap();
            }
            let pairs: Vec<_> = names
                .iter()
                .map(|name| {
                    let at = |text: String| {
                        std::ffi::CString::new(open.join(text).as_os_str().as_bytes()).unwrap()
                    };
                    (at(name.clone()), at(format!("{name}.v")))
                })
                .collect();
            while !stopping.load(std::sync::atomic::Ordering::SeqCst) {
                for (one, other) in &pairs {
                    // SAFETY: both names are NUL-terminated and live across the call.
                    unsafe {
                        libc::renameat2(
                            libc::AT_FDCWD,
                            one.as_ptr(),
                            libc::AT_FDCWD,
                            other.as_ptr(),
                            libc::RENAME_EXCHANGE,
                        );
                    }
                }
            }
        })
    };
    // Files that are not the user's are unpacked anew when the image can be
    // had; given as they are only while it cannot, which this test takes.
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let victim_inode = std::os::unix::fs::MetadataExt::ino(&fs::metadata(&victim).unwrap());
    for _ in 0..2000 {
        // As files left the worker's, or another user's, are found again.
        std::os::unix::fs::chown(&files, Some(0), Some(0)).unwrap();
        for entry in fs::read_dir(&open).unwrap().flatten() {
            if fs::symlink_metadata(entry.path())
                .is_ok_and(|found| std::os::unix::fs::MetadataExt::ino(&found) != victim_inode)
            {
                let _ = std::os::unix::fs::lchown(entry.path(), Some(0), Some(0));
            }
        }
        let _ = fs::remove_file(trial.place.path().join("pids/echo"));
        if let Ok(started) = hosts.prepare(&service) {
            kill(started.process.pid());
        }
    }
    stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    racing.join().unwrap();
    let found = fs::symlink_metadata(&victim).unwrap();
    assert_eq!(
        std::os::unix::fs::MetadataExt::uid(&found),
        0,
        "the file outside is still the worker's"
    );
    outside.untouched();
}

/// A program of the service's own under more than one name starts without
/// the low ports, its capability left as it is: setting it would replace
/// what each of its names is let.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_program_with_more_than_one_link_starts_without_the_low_ports() {
    let trial = as_root_trial();
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let first = hosts.prepare(&trial.service("")).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let files = trial.place.path().join("host/echo/files");
    let _ = fs::remove_file(files.join("bin/serve"));
    fs::write(files.join("bin/serve"), SERVE).unwrap();
    fs::set_permissions(files.join("bin/serve"), fs::Permissions::from_mode(0o755)).unwrap();
    std::os::unix::fs::chown(files.join("bin/serve"), Some(NOBODY), Some(NOBODY)).unwrap();
    fs::hard_link(files.join("bin/serve"), files.join("bin/applet")).unwrap();
    let started = hosts.prepare(&trial.service("")).expect("it starts");
    kill(started.process.pid());
    assert!(
        capability(&files.join("bin/serve")).is_empty(),
        "no capability set on a file of two names"
    );
}

/// Files that are not the service's user's, as after its user was made
/// again with another uid, are unpacked anew: nothing of the other user's
/// is left in them, a file of many links included.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_files_of_another_user_are_unpacked_anew() {
    let trial = as_root_trial();
    let first = trial
        .hosts_as(Arc::new(Other))
        .prepare(&trial.service(""))
        .unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let files = trial.place.path().join("host/echo/files");
    fs::write(files.join("bin/kept"), "the other user's").unwrap();
    fs::hard_link(files.join("bin/kept"), files.join("bin/kept-too")).unwrap();
    std::os::unix::fs::chown(files.join("bin/kept"), Some(OTHER), Some(OTHER)).unwrap();
    let pulls = trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst);
    let started = trial
        .hosts_as(Arc::new(Nobody))
        .prepare(&trial.service(""))
        .unwrap();
    kill(started.process.pid());
    assert_eq!(
        trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst),
        pulls + 1,
        "unpacked anew"
    );
    let mut pending = vec![files.clone()];
    while let Some(path) = pending.pop() {
        let found = fs::symlink_metadata(&path).unwrap();
        assert_eq!(
            std::os::unix::fs::MetadataExt::uid(&found),
            NOBODY,
            "{}",
            path.display()
        );
        if found.is_dir() {
            pending.extend(
                fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        }
    }
    assert!(!files.join("bin/kept").exists());
}

const OTHER: u32 = 65533;

struct Other;

impl Users for Other {
    fn user(&self, _: &str) -> anyhow::Result<Option<(u32, u32)>> {
        Ok(Some((OTHER, OTHER)))
    }
}

/// A chain of directories `depth` deep below `top`, each named `a`, made as
/// the service's user would: by descriptor, so no path is ever too long.
fn chain(top: &Path, depth: usize) {
    let top = std::ffi::CString::new(top.as_os_str().as_bytes()).unwrap();
    // SAFETY: the names are NUL-terminated; each descriptor is closed once
    // the next is open.
    unsafe {
        let mut fd = libc::open(top.as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY);
        assert!(fd >= 0);
        for _ in 0..depth {
            assert_eq!(libc::mkdirat(fd, c"a".as_ptr(), 0o700), 0);
            let next = libc::openat(fd, c"a".as_ptr(), libc::O_RDONLY | libc::O_DIRECTORY);
            assert!(next >= 0);
            libc::close(fd);
            fd = next;
        }
        libc::close(fd);
    }
}

/// The kilobytes of `field` in this process's status, as `VmHWM` or `VmRSS`.
fn status_kib(field: &str) -> u64 {
    fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{field}:")))
        .and_then(|rest| rest.trim().trim_end_matches(" kB").parse().ok())
        .unwrap()
}

/// However deep a tree the service's user makes in what it owns, the worker
/// removes it with the service, on the blocking thread it removes it on, in
/// memory and descriptors that do not grow with its depth, and lives on.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_tree_of_any_depth_is_removed_with_its_service_in_bounded_memory() {
    const DEPTH: usize = 1_000_000;
    let trial = as_root_trial();
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let started = trial.hosts_as(Arc::new(Nobody)).prepare(&service).unwrap();
    kill(started.process.pid());
    let (data, files) = (directory.join("data"), directory.join("files"));
    as_the_services_user(move || {
        chain(&data, DEPTH);
        chain(&files, 1_000);
    })
    .join()
    .unwrap();
    // The peak from here on is the removal's: "5" sets VmHWM to VmRSS.
    fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = status_kib("VmRSS");
    let watching = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let most_open = {
        let watching = Arc::clone(&watching);
        std::thread::spawn(move || {
            let mut most = 0;
            while watching.load(std::sync::atomic::Ordering::SeqCst) {
                most = most.max(fs::read_dir("/proc/self/fd").unwrap().count());
                std::thread::sleep(Duration::from_millis(5));
            }
            most
        })
    };
    let open_before = fs::read_dir("/proc/self/fd").unwrap().count();
    let since = Instant::now();
    let without = CancellationToken::new();
    trial.hosts_as(Arc::new(Nobody)).keep(&[], &without);
    for _ in 0..30_000 {
        if !directory.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let took = since.elapsed();
    watching.store(false, std::sync::atomic::Ordering::SeqCst);
    let most_open = most_open.join().unwrap();
    let grown = status_kib("VmHWM").saturating_sub(before);
    eprintln!(
        "{DEPTH} deep: removed in {took:?}, peak resident {grown} KiB above the start, at most {most_open} descriptors open ({open_before} before)"
    );
    assert!(!directory.exists(), "it is gone with the service");
    assert!(
        grown < 64 * 1024,
        "the removal's memory does not grow with the depth: {grown} KiB"
    );
    assert!(
        most_open < open_before + 256,
        "nor its descriptors: {most_open}, {open_before} before"
    );
    without.cancel();
}

/// A filesystem mounted inside a service's directory is never gone into:
/// what is on it stays, the rest is removed with the service.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_mount_in_a_services_directory_is_never_gone_into() {
    let trial = as_root_trial();
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let started = trial.hosts_as(Arc::new(Nobody)).prepare(&service).unwrap();
    kill(started.process.pid());
    let mounted = directory.join("data/mounted");
    fs::create_dir(&mounted).unwrap();
    fs::write(directory.join("data/beside"), "the service's").unwrap();
    let mount = Command::new("mount")
        .args(["-t", "tmpfs", "tmpfs"])
        .arg(&mounted)
        .status()
        .unwrap();
    assert!(mount.success());
    fs::write(mounted.join("on-it"), "another filesystem's").unwrap();
    // A bind of a directory of the same file system: same device, a mount
    // of its own.
    let outside = Outside::new();
    let bound = directory.join("data/a/bound");
    fs::create_dir_all(&bound).unwrap();
    let bind = Command::new("mount")
        .arg("--bind")
        .arg(&outside.directory)
        .arg(&bound)
        .status()
        .unwrap();
    assert!(bind.success());
    let without = CancellationToken::new();
    trial.hosts_as(Arc::new(Nobody)).keep(&[], &without);
    for _ in 0..500 {
        if !directory.join("data/beside").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let on_it = fs::read_to_string(mounted.join("on-it"));
    let beside = directory.join("data/beside").exists();
    let config = directory.join("config.json").exists();
    let _ = Command::new("umount").arg(&mounted).status();
    let _ = Command::new("umount").arg(&bound).status();
    without.cancel();
    outside.untouched();
    assert_eq!(on_it.unwrap(), "another filesystem's");
    assert!(!beside, "what is beside the mount is removed");
    assert!(!config, "and the rest of the directory");
}

/// An image change replaces the service's files whole or not at all: the
/// files before are set aside first, and what cannot be removed of them, a
/// mount in them here, is left aside; the files in place are the new
/// image's whole, and the service runs on them.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_files_are_replaced_whole_though_those_before_cannot_be_removed() {
    let trial = as_root_trial();
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let mounted = directory.join("files/mounted");
    fs::create_dir(&mounted).unwrap();
    let mount = Command::new("mount")
        .args(["-t", "tmpfs", "tmpfs"])
        .arg(&mounted)
        .status()
        .unwrap();
    assert!(mount.success());
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();
    let again = hosts.prepare(&service);
    // What the change's end cannot remove leaves the name `.files.replaced`
    // at once: the name means only "set aside between the two renames".
    let aside = directory.join(".files.replaced.1/mounted").is_dir();
    let named = directory.join(".files.replaced").exists();
    let new_files = fs::read_to_string(directory.join("files/bin/serve"));
    let digest = fs::read_to_string(directory.join(DIGEST));
    let stray = directory.join("files/mounted").exists();
    if let Ok(again) = &again {
        kill(again.process.pid());
    }
    let again = again.unwrap();
    kill(again.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    // What cannot be removed stops no later image change.
    *trial.fake.digest.lock().unwrap() = "sha256:abc3".to_owned();
    let third = hosts.prepare(&service);
    if let Ok(third) = &third {
        kill(third.process.pid());
    }
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let digest_after = fs::read_to_string(directory.join(DIGEST));
    let still = directory.join(".files.replaced.1/mounted").is_dir();
    // Files removed by hand to have them fetched again, the image the same:
    // fetched anew, and the older image's tree aside is never put back.
    let pulls = trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst);
    fs::remove_dir_all(directory.join("files")).unwrap();
    let fourth = hosts.prepare(&service);
    if let Ok(fourth) = &fourth {
        kill(fourth.process.pid());
    }
    let fetched = trial.fake.pulls.load(std::sync::atomic::Ordering::SeqCst) - pulls;
    let fourth_files = fs::read_to_string(directory.join("files/bin/serve"));
    let put_back = directory.join("files/mounted").exists();
    unmount_below(&directory);
    third.unwrap();
    fourth.unwrap();
    assert!(aside, "what could not be removed is left aside");
    assert!(!named, "and not under the name of a change cut short");
    assert_eq!(new_files.unwrap(), SERVE);
    assert_eq!(digest.unwrap(), "sha256:abc2");
    assert!(!stray, "the files in place are the new image's alone");
    assert_eq!(digest_after.unwrap(), "sha256:abc3");
    assert!(
        still,
        "the aside that cannot be removed stays out of the way"
    );
    assert_eq!(fetched, 1, "the files are fetched anew");
    assert_eq!(fourth_files.unwrap(), SERVE);
    assert!(!put_back, "the older image's tree is not put back");
}

/// Unmounts, lazily, every mount below `directory`, deepest first.
fn unmount_below(directory: &Path) {
    let mut below: Vec<String> = fs::read_to_string("/proc/self/mounts")
        .unwrap()
        .lines()
        .filter_map(|line| line.split(' ').nth(1).map(str::to_owned))
        .filter(|at| Path::new(at).starts_with(directory))
        .collect();
    below.sort_by_key(|at| std::cmp::Reverse(at.len()));
    for at in below {
        let _ = Command::new("umount").args(["-l", &at]).status();
    }
}

/// A bind in the service's files, of a directory or of a file of the same
/// file system, is never given to the service's user.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_bind_in_a_services_files_is_never_given_to_its_user() {
    let trial = as_root_trial();
    let outside = Outside::new();
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let files = directory.join("files");
    let (bound, one) = (files.join("bound"), files.join("one"));
    fs::create_dir(&bound).unwrap();
    fs::write(&one, "").unwrap();
    for (from, to) in [
        (outside.directory.clone(), &bound),
        (outside.file("file"), &one),
    ] {
        let bind = Command::new("mount")
            .arg("--bind")
            .arg(&from)
            .arg(to)
            .status()
            .unwrap();
        assert!(bind.success());
    }
    // Files the worker gives again: their top is not the user's.
    std::os::unix::fs::chown(&files, Some(0), Some(0)).unwrap();
    let again = hosts.prepare(&service);
    if let Ok(again) = &again {
        kill(again.process.pid());
    }
    let given =
        std::os::unix::fs::MetadataExt::uid(&fs::metadata(files.join("bin/serve")).unwrap());
    unmount_below(&directory);
    again.unwrap();
    outside.untouched();
    assert_eq!(given, NOBODY, "the rest of the files are given");
}

/// A removal raced by a process making directories as fast as they go ends
/// in its time, leaving the rest for the next removal.
#[test]
fn a_removal_raced_by_one_making_directories_ends_in_its_time() {
    let place = tempfile::tempdir().unwrap();
    let top = place.path().join("t");
    fs::create_dir(&top).unwrap();
    let stopping = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let making = {
        let (top, stopping) = (top.clone(), Arc::clone(&stopping));
        std::thread::spawn(move || {
            let mut at = 0_u64;
            while !stopping.load(std::sync::atomic::Ordering::SeqCst) {
                at += 1;
                let mut below = top.join(format!("c{at}"));
                for _ in 0..70 {
                    if fs::create_dir(&below).is_err() {
                        break;
                    }
                    below = below.join("d");
                }
            }
        })
    };
    std::thread::sleep(Duration::from_millis(200));
    let since = Instant::now();
    let removed = Held::open(place.path())
        .unwrap()
        .remove_tree_within("t".as_ref(), Duration::from_secs(2));
    let took = since.elapsed();
    stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    making.join().unwrap();
    assert!(removed.is_err(), "the rest is left");
    assert!(
        took < Duration::from_secs(4),
        "it ends in its time: {took:?}"
    );
}

/// A stop between an image change's two renames leaves the files before set
/// aside and none in place: they are put back before anything is fetched,
/// and the service runs on them while its registry does not answer.
#[tokio::test]
async fn files_set_aside_by_an_image_change_cut_short_are_put_back() {
    let trial = Trial::new();
    trial.secret(b"s");
    let service = trial.service("");
    let hosts = trial.hosts();
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let directory = trial.directory();
    fs::rename(directory.join("files"), directory.join(".files.replaced")).unwrap();
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let again = hosts.prepare(&service).unwrap();
    kill(again.process.pid());
    assert_eq!(
        fs::read_to_string(directory.join("files/bin/serve")).unwrap(),
        SERVE
    );
    assert!(!directory.join(".files.replaced").exists());
}

/// A tree both wide and deep, read in many reads and moved up at many
/// depths, is removed whole: 30,000 files beside 200 chains 200 deep with a
/// file at each level.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_tree_wide_and_deep_is_removed_whole() {
    let trial = as_root_trial();
    let service = trial.service("");
    let directory = trial.place.path().join("host/echo");
    let started = trial.hosts_as(Arc::new(Nobody)).prepare(&service).unwrap();
    kill(started.process.pid());
    let data = directory.join("data");
    as_the_services_user(move || {
        for at in 0..30_000 {
            fs::write(data.join(format!("file-{at}")), "x").unwrap();
        }
        for at in 0..200 {
            let mut below = data.join(format!("chain-{at}"));
            for _ in 0..200 {
                fs::create_dir(&below).unwrap();
                fs::write(below.join("f"), "x").unwrap();
                below = below.join("d");
            }
        }
    })
    .join()
    .unwrap();
    let without = CancellationToken::new();
    trial.hosts_as(Arc::new(Nobody)).keep(&[], &without);
    for _ in 0..3000 {
        if !directory.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!directory.exists(), "removed whole");
    without.cancel();
}

/// What a removal cut short moved up into a service's directory, as one
/// dropped and listed again before it was removed whole, goes at the
/// service's next start.
#[tokio::test]
async fn what_a_removal_cut_short_left_goes_at_the_next_start() {
    let trial = Trial::new();
    trial.secret(b"s");
    let service = trial.service("");
    let hosts = trial.hosts();
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let directory = trial.directory();
    fs::create_dir_all(directory.join(".virtax-removing.7/a/b")).unwrap();
    fs::write(directory.join(".virtax-removing.7/a/b/f"), "x").unwrap();
    let again = hosts.prepare(&service).unwrap();
    kill(again.process.pid());
    assert!(!directory.join(".virtax-removing.7").exists());
}

/// What a removal could not remove is counted once a name, however often
/// the top was read again; and a name that is itself a mount is left, in
/// an error that says so.
#[test]
#[ignore = "needs root: ./check runs it with sudo"]
fn as_root_what_is_left_is_counted_once_a_name_and_a_mount_is_said_left() {
    let place = tempfile::tempdir().unwrap();
    let top = place.path().join("t");
    let mounted = top.join("m");
    fs::create_dir_all(&mounted).unwrap();
    // Deep enough to be moved up into the top, so that it is read again.
    chain(&top, 300);
    let mount = Command::new("mount")
        .args(["-t", "tmpfs", "tmpfs"])
        .arg(&mounted)
        .status()
        .unwrap();
    assert!(mount.success());
    let held = Held::open(place.path()).unwrap();
    let whole = held.remove_tree("t".as_ref());
    let itself = Held::open(&top).unwrap().remove_tree("m".as_ref());
    let _ = Command::new("umount").arg(&mounted).status();
    let whole = format!("{:#}", whole.unwrap_err());
    let itself = format!("{:#}", itself.unwrap_err());
    assert!(whole.ends_with(": 2 names are left"), "{whole}");
    assert!(
        itself.ends_with("is a mount: it is left as it is"),
        "{itself}"
    );
    assert!(!top.join("a").exists(), "the rest is removed");
}

/// What a FUSE library does to mount as a user: asks the host's setuid
/// fusermount3 to mount on a directory the user owns, the descriptor of
/// /dev/fuse sent back on a socket. It prints fusermount3's exit and words.
const MOUNTS_AS_THE_USER: &str = r#"
import os, socket, subprocess, sys
ours, theirs = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
env = dict(os.environ, _FUSE_COMMFD=str(theirs.fileno()))
done = subprocess.run(
    ["fusermount3", "-o", "rw,fsname=probe", sys.argv[1]],
    env=env, pass_fds=[theirs.fileno()], capture_output=True, text=True,
)
print(done.returncode, done.stderr.strip())
"#;

/// A host service gains no privileges from a file: a program that runs as
/// its owner (root's, set-user-id) runs as the service's user, and the
/// host's setuid fusermount3 cannot mount for it.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_host_service_gains_no_privileges_from_a_file() {
    let trial = as_root_trial();
    let as_owner = trial.place.path().join("id-as-its-owner");
    fs::copy("/usr/bin/id", &as_owner).unwrap();
    std::os::unix::fs::chown(&as_owner, Some(0), Some(0)).unwrap();
    fs::set_permissions(&as_owner, fs::Permissions::from_mode(0o4755)).unwrap();
    let mounts = trial.place.path().join("mounts.py");
    fs::write(&mounts, MOUNTS_AS_THE_USER).unwrap();
    fs::set_permissions(&mounts, fs::Permissions::from_mode(0o644)).unwrap();
    let service = trial.service(&format!(
        r#", SETUID = "{}", FUSE = "{}""#,
        as_owner.display(),
        mounts.display()
    ));
    let stop = CancellationToken::new();
    trial.hosts_as(Arc::new(Nobody)).keep(&[service], &stop);
    trial.until_started(1).await;
    let mounted: Vec<String> = fs::read_to_string("/proc/self/mounts")
        .unwrap()
        .lines()
        .filter(|line| line.contains(&*trial.out.to_string_lossy()))
        .map(str::to_owned)
        .collect();
    for line in &mounted {
        if let Some(at) = line.split(' ').nth(1) {
            let _ = Command::new("umount").args(["-l", at]).status();
        }
    }
    stop.cancel();
    let fuse = trial.started("fuse");
    assert_eq!(
        trial.started("setuid")[0].trim(),
        NOBODY.to_string(),
        "a program that runs as its owner runs as the service's user"
    );
    assert!(mounted.is_empty(), "nothing is mounted: {mounted:?}");
    assert!(
        !fuse[0].starts_with("0 "),
        "fusermount3 refuses: {}",
        fuse[0]
    );
}

/// A program that writes what it holds (its capabilities, and whether it may
/// gain any) to its standard error, then waits. With CHILD in its
/// environment it first starts another program, sed, that writes what it
/// holds in turn, each line begun with "child ".
const SAYS_WHAT_IT_HOLDS: &str = r#"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>
int main(void) {
    char line[256];
    FILE *status = fopen("/proc/self/status", "r");
    while (status && fgets(line, sizeof line, status)) {
        if (!strncmp(line, "Cap", 3) || !strncmp(line, "NoNewPrivs", 10)) {
            fputs(line, stderr);
        }
    }
    fflush(stderr);
    if (getenv("CHILD")) {
        pid_t child = fork();
        if (child == 0) {
            dup2(2, 1);
            execl("/usr/bin/sed", "sed", "-n", "s/^\\(Cap\\|NoNewPrivs\\)/child \\1/p", "/proc/self/status", (char *)0);
            _exit(127);
        }
        waitpid(child, 0, 0);
    }
    fputs("said\n", stderr);
    fflush(stderr);
    for (;;) pause();
}
"#;

/// What the service's program, made from [`SAYS_WHAT_IT_HOLDS`] and the
/// service's user's own, says it holds once started; given a second link,
/// so that it is not given the low ports, and the low-ports capability set
/// on its file by hand, when `not_given` says so; `more` given to its
/// variables.
async fn what_the_program_holds(not_given: bool, more: &str) -> String {
    let trial = as_root_trial();
    let source = trial.place.path().join("holds.c");
    let made = trial.place.path().join("holds");
    fs::write(&source, SAYS_WHAT_IT_HOLDS).unwrap();
    let compiled = Command::new("cc")
        .arg("-o")
        .arg(&made)
        .arg(&source)
        .status()
        .unwrap();
    assert!(compiled.success(), "the test needs a C compiler");
    let service = trial.service(more);
    let directory = trial.place.path().join("host/echo");
    let hosts = trial.hosts_as(Arc::new(Nobody));
    let first = hosts.prepare(&service).unwrap();
    kill(first.process.pid());
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    let program = directory.join("files/bin/serve");
    fs::remove_file(&program).unwrap();
    fs::copy(&made, &program).unwrap();
    std::os::unix::fs::chown(&program, Some(NOBODY), Some(NOBODY)).unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
    if not_given {
        fs::hard_link(&program, directory.join("files/bin/serve.again")).unwrap();
        let path = std::ffi::CString::new(program.as_os_str().as_bytes()).unwrap();
        let value = low_ports();
        // SAFETY: the path and the name are NUL-terminated, the value a live
        // buffer of its length.
        let set = unsafe {
            libc::setxattr(
                path.as_ptr(),
                c"security.capability".as_ptr(),
                value.as_ptr().cast(),
                value.len(),
                0,
            )
        };
        assert_eq!(set, 0, "the capability is set by hand");
    }
    let log_before = fs::read_to_string(directory.join("log"))
        .unwrap_or_default()
        .len();
    let started = hosts.prepare(&service).unwrap();
    let mut said = String::new();
    for _ in 0..300 {
        said = fs::read_to_string(directory.join("log")).unwrap()[log_before..].to_owned();
        if said.contains("said\n") {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    kill(started.process.pid());
    said
}

/// What `said` says of `what`, as /proc/<pid>/status writes it.
fn held(said: &str, what: &str) -> String {
    said.lines()
        .find_map(|line| line.strip_prefix(&format!("{what}:")))
        .map(|value| value.trim().to_owned())
        .unwrap_or_else(|| panic!("{what} not said in {said:?}"))
}

const NONE: &str = "0000000000000000";

/// A service given the low ports holds that capability, and only it, as
/// its program's own; it may gain no other, and a program it starts holds
/// none.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_service_given_the_low_ports_holds_that_capability_alone() {
    let said = what_the_program_holds(false, r#", CHILD = "1""#).await;
    let low_ports = format!("{:016x}", 1_u64 << CAP_NET_BIND_SERVICE);
    assert_eq!(held(&said, "CapEff"), low_ports, "{said}");
    assert_eq!(held(&said, "CapPrm"), low_ports, "{said}");
    assert_eq!(held(&said, "CapInh"), NONE, "{said}");
    assert_eq!(held(&said, "CapAmb"), NONE, "{said}");
    assert_eq!(held(&said, "NoNewPrivs"), "1", "{said}");
    for what in ["CapEff", "CapPrm", "CapInh", "CapAmb"] {
        assert_eq!(held(&said, &format!("child {what}")), NONE, "{said}");
    }
    assert_eq!(held(&said, "child NoNewPrivs"), "1", "{said}");
}

/// A service not given the low ports (its program has a second link) holds
/// no capability, even with one on its program's file.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_service_not_given_the_low_ports_holds_none_whatever_its_file_carries() {
    let said = what_the_program_holds(true, "").await;
    for what in ["CapEff", "CapPrm", "CapInh", "CapAmb"] {
        assert_eq!(held(&said, what), NONE, "{what}: {said}");
    }
    assert_eq!(held(&said, "NoNewPrivs"), "1", "{said}");
}

/// No descriptor of the worker's reaches a host service but its standard
/// input, output and error, whatever the worker opened without O_CLOEXEC.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_no_descriptor_of_the_workers_reaches_a_service() {
    let trial = as_root_trial();
    let leaked = trial.place.path().join("the-workers-own");
    fs::write(&leaked, "the worker's").unwrap();
    let path = std::ffi::CString::new(leaked.as_os_str().as_bytes()).unwrap();
    // SAFETY: the path is NUL-terminated; the descriptor is closed below.
    let open = unsafe { libc::open(path.as_ptr(), libc::O_RDONLY) };
    assert!(open >= 0);
    let started = trial.hosts_as(Arc::new(Nobody)).prepare(&trial.service(""));
    let reached: Vec<PathBuf> = started
        .as_ref()
        .map(|started| {
            fs::read_dir(format!("/proc/{}/fd", started.process.pid()))
                .unwrap()
                .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
                .collect()
        })
        .unwrap_or_default();
    // SAFETY: the descriptor was opened above and is closed once.
    unsafe { libc::close(open) };
    let started = started.unwrap();
    kill(started.process.pid());
    assert!(!reached.is_empty(), "its descriptors are read");
    assert!(
        !reached.contains(&leaked),
        "a descriptor of the worker's reaches the service: {reached:?}"
    );
}

/// A host service may lock 8 MiB of memory, soft and hard, whatever the
/// worker may lock: this test's own process, as the worker's unit, may lock
/// any amount.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_host_service_locks_at_most_8_mib_whatever_the_worker_may() {
    let any = libc::rlimit {
        rlim_cur: libc::RLIM_INFINITY,
        rlim_max: libc::RLIM_INFINITY,
    };
    // SAFETY: `any` is a live rlimit the call reads.
    let set = unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &raw const any) };
    assert_eq!(set, 0, "root may lock any amount");
    let trial = as_root_trial();
    let stop = CancellationToken::new();
    trial
        .hosts_as(Arc::new(Nobody))
        .keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    stop.cancel();
    assert_eq!(
        trial.started("memlock")[0].trim(),
        "8192 8192",
        "in KiB, soft and hard"
    );
}

/// A copy found running while its registry does not answer runs on, and is
/// held against its registry until it does: its tag moved meanwhile, it is
/// started again once on its new image (#2854).
#[tokio::test]
async fn a_copy_found_while_its_registry_is_away_follows_its_tag_once_it_answers() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        runs(old),
        "it runs on its kept files while the registry is away"
    );
    assert_eq!(trial.started("args").len(), 1);
    trial
        .fake
        .down
        .store(false, std::sync::atomic::Ordering::SeqCst);
    trial.until_started(2).await;
    until_ended(old).await;
    assert_eq!(
        fs::read_to_string(trial.directory().join(DIGEST)).unwrap(),
        "sha256:abc2"
    );
    tokio::time::sleep(Duration::from_millis(6000)).await;
    assert_eq!(trial.started("args").len(), 2, "started again once");
    again.cancel();
}

/// A copy started anew on its kept files because its registry does not
/// answer is held against it in the same way, and follows a tag that moved
/// once it answers (#2854).
#[tokio::test]
async fn a_copy_started_while_its_registry_is_away_follows_its_tag_once_it_answers() {
    let trial = Trial::new();
    trial.secret(b"s");
    let first = trial.started_by_a_worker_before(&trial.service("")).await;
    kill(first);
    until_ended(first).await;
    let _ = fs::remove_file(trial.place.path().join("pids/echo"));
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    *trial.fake.digest.lock().unwrap() = "sha256:abc2".to_owned();

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    trial.until_started(2).await;
    assert_eq!(
        fs::read_to_string(trial.directory().join(DIGEST)).unwrap(),
        "sha256:abc1",
        "started on its kept files"
    );
    trial
        .fake
        .down
        .store(false, std::sync::atomic::Ordering::SeqCst);
    trial.until_started(3).await;
    assert_eq!(
        fs::read_to_string(trial.directory().join(DIGEST)).unwrap(),
        "sha256:abc2"
    );
    again.cancel();
}

/// A copy found while its registry is away, whose tag has not moved, is
/// left running once the registry answers.
#[tokio::test]
async fn a_copy_found_while_its_registry_is_away_is_left_running_when_its_tag_has_not_moved() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    trial
        .fake
        .down
        .store(false, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(7000)).await;
    assert!(runs(old), "left running");
    assert_eq!(trial.started("args").len(), 1, "not started again");
    again.cancel();
}

/// A registry that answers with a refusal is said to have refused, not to
/// have not answered, and the copy found runs on, held against it.
#[tokio::test]
async fn a_copy_found_while_its_registry_refuses_its_image_runs_on_and_is_said_refused() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial
        .fake
        .refused
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        trial.hosts().compare(&trial.service("")),
        Compared::Unknown(why) if why == REFUSED
    ));
    trial
        .fake
        .refused
        .store(false, std::sync::atomic::Ordering::SeqCst);
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(
        trial.hosts().compare(&trial.service("")),
        Compared::Unknown(why) if why == UNANSWERED
    ));
    trial
        .fake
        .down
        .store(false, std::sync::atomic::Ordering::SeqCst);
    trial
        .fake
        .refused
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(runs(old), "it runs on while its registry refuses its image");
    assert_eq!(trial.started("args").len(), 1);
    again.cancel();
}

/// A registry that does not answer is asked again less and less often: 5 s
/// after the first try, then 10 s after that.
#[tokio::test]
async fn a_registry_that_does_not_answer_is_asked_again_less_and_less_often() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let before = trial
        .fake
        .resolves
        .load(std::sync::atomic::Ordering::SeqCst);

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(13_000)).await;
    assert_eq!(
        trial
            .fake
            .resolves
            .load(std::sync::atomic::Ordering::SeqCst)
            - before,
        2,
        "found, then asked again 5 s later, and not again 5 s after that"
    );
    assert!(runs(old));
    again.cancel();
}

/// A registry that holds the try keeps the end of the copy from being seen
/// no longer than a second.
#[tokio::test]
async fn a_copy_that_ends_while_its_registry_holds_the_try_is_seen_to_end_at_once() {
    let trial = Trial::new();
    trial.secret(b"s");
    let old = trial.started_by_a_worker_before(&trial.service("")).await;
    trial
        .fake
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let again = CancellationToken::new();
    trial.hosts().keep(&[trial.service("")], &again);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    trial
        .fake
        .held
        .store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(5500)).await;
    kill(old);
    until_ended(old).await;
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let seen = !trial.place.path().join("pids/echo").exists();
    trial
        .fake
        .held
        .store(false, std::sync::atomic::Ordering::SeqCst);
    trial
        .fake
        .down
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(seen, "its end is seen while the registry holds the try");
    trial.until_started(2).await;
    again.cancel();
}

/// The way to each host service's own directory is passed through by its
/// user and never listed: the directory of them all is 0711 from the
/// worker's start, whatever the worker's own umask, and what holds it is
/// left as it was.
#[tokio::test]
async fn the_way_to_each_host_service_s_directory_is_passed_through_and_never_listed() {
    let trial = Trial::new();
    let before = fs::metadata(trial.place.path())
        .unwrap()
        .permissions()
        .mode();
    let stop = CancellationToken::new();
    trial.hosts().keep(&[], &stop);
    let mode = fs::metadata(trial.place.path().join("host"))
        .map(|found| found.permissions().mode() & 0o7777);
    assert_eq!(mode.ok(), Some(0o711));
    assert_eq!(
        fs::metadata(trial.place.path())
            .unwrap()
            .permissions()
            .mode(),
        before,
        "what holds it is left as it was"
    );
    stop.cancel();
}

/// Another user of the host than a service's own, another service's among
/// them.
const SOMEONE_ELSE: u32 = 65_533;

/// A service run as its own user reaches its files, its directory to keep
/// things in and the socket it is answered on; any other user of the host,
/// another service's, can enter neither its directory nor list the
/// directory of them all.
#[tokio::test]
#[ignore = "needs root: ./check runs it with sudo"]
async fn as_root_a_service_reaches_what_is_its_own_and_no_other_user_enters_its_directory() {
    let trial = as_root_trial();
    let mut hosts = Arc::into_inner(trial.hosts_as(Arc::new(Nobody))).unwrap();
    hosts.answering = Some(super::super::hosted::Answering {
        who: Arc::new(|_| None),
        sockets: Arc::default(),
    });
    let stop = CancellationToken::new();
    Arc::new(hosts).keep(&[trial.service("")], &stop);
    trial.until_started(1).await;
    assert_eq!(trial.started("uid")[0].trim(), NOBODY.to_string());
    let directory = trial.directory();
    let socket = directory.join("hosted/worker.sock");
    for _ in 0..100 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (data, at) = (directory.join("data"), socket.clone());
    let own = as_the_services_user(move || {
        (
            fs::read_dir(&data).is_ok(),
            std::os::unix::net::UnixStream::connect(&at).is_ok(),
        )
    })
    .join()
    .unwrap();
    assert_eq!(
        own,
        (true, true),
        "its directory to keep things in, and its socket"
    );
    let (root, theirs, files) = (
        trial.place.path().join("host"),
        directory.clone(),
        directory.join("files"),
    );
    let other = as_user(SOMEONE_ELSE, move || {
        [&root, &theirs, &files]
            .map(|path| fs::read_dir(path).map(|_| ()).map_err(|error| error.kind()))
    })
    .join()
    .unwrap();
    assert_eq!(
        other,
        [Err(std::io::ErrorKind::PermissionDenied); 3],
        "the directory of them all is not listed, and the service's own is not entered"
    );
    stop.cancel();
}
