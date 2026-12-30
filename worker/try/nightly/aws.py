"""What the nightly's stages on AWS (arm, bucket) share: the runner's file, and installer/try/hosts-proof run on it.

The runner makes a stage's hosts with Terraform before the stage and destroys them after it, and hands the stage one
file, its path given as --aws FILE (JSON, the runner's shape):

    {"stage": "arm", "run": "RUN", "region": "R", "zone_id": "Z",
     "hosts": [{"role": "control" | "worker-0" | "worker-1" | "host", "public": "A", "private": "B",
                "second": "C" (control alone: a secondary private address of its card, not yet on the host),
                "arch": "arm64" | "amd64", "type": "T", "pool_disk": true (the one host with an empty disk for the pool)}],
     "ssh": {"user": "U", "key": "/path/of/the/run's/private/key"},
     "bucket": null | {"name": "N", "endpoint": "https://...", "region": "R", "zone_id": "Z"} (S3 Express One Zone),
     "bucket_standard": null | {"name": "N", "endpoint": "https://...", "region": "R"} (general purpose S3),
     "release": {"version": "V", "url": "https://..."}}

Nothing of it is kept in the repository. A stage writes hosts-proof's FILE from it, runs one of hosts-proof's
stages within its budget, and makes each "ok:" and "FAILED:" line of it a check and its "figure:" lines figures; when
hosts-proof is stopped, `hosts-proof down` takes the hosts down, and --cleanup does the same for a run that stopped.
"""

import json
import os
import re
import shlex
import signal
import subprocess
import threading
from pathlib import Path

import nightly

# The proof tool: the repository's, unless HOSTS_PROOF names another (a test's stand-in).
TOOL = Path(os.environ.get("HOSTS_PROOF") or Path(__file__).resolve().parents[3] / "installer" / "try" / "hosts-proof")
ARCHITECTURES = {"arm64": "arm64", "amd64": "x86-64"}


def given(stage):
    """The runner's file, read and checked for what every AWS stage needs."""
    if not stage.aws:
        raise nightly.Failed("no --aws FILE was given")
    try:
        file = json.loads(Path(stage.aws).read_text())
    except (OSError, ValueError) as error:
        raise nightly.Failed(f"the runner's file {stage.aws} cannot be read: {error}") from error
    for key, inner in (("hosts", None), ("ssh", "user"), ("ssh", "key"), ("release", "version")):
        value = file.get(key)
        if not value or (inner and not value.get(inner)):
            raise nightly.Failed(f"the runner's file says no {key}{'.' + inner if inner else ''}")
    for host in file["hosts"]:
        if host.get("arch") not in ARCHITECTURES or not host.get("public") or not host.get("private"):
            raise nightly.Failed(f"the runner's file says a host without public, private or arch: {host.get('role')}")
    return file


def role(file, name):
    """The host of ROLE, or None."""
    return next((host for host in file["hosts"] if host.get("role") == name), None)


def release(file):
    """hosts-proof's PROOF_RELEASE: the release's address, or its version alone (the official store)."""
    version = file["release"]["version"]
    url = (file["release"].get("url") or "").rstrip("/")
    if not url:
        return version
    return url if url.endswith(f"/releases/{version}") else f"{url}/releases/{version}"


def proof_file(stage, file, hosts, extra):
    """hosts-proof's FILE in DIR: the key, the user, the release, HOSTS (its NAME -> the runner's host) and EXTRA."""
    lines = {"PROOF_KEY": file["ssh"]["key"], "PROOF_USER": file["ssh"]["user"], "PROOF_RELEASE": release(file),
             "PROOF_DIR": str(stage.out / "proof")}
    for name, host in hosts.items():
        fields = [host["public"], host["private"], "-"] + ([host["second"]] if host.get("second") else [])
        lines[f"PROOF_HOST_{name}"] = " ".join(fields)
    lines.update(extra)
    path = stage.out / "proof.env"
    path.write_text("".join(f"{key}={shlex.quote(value)}\n" for key, value in lines.items()))
    return path


def check_name(text):
    """A check's name that stays the same night to night: its words, without its numbers, sums and addresses."""
    return re.sub(r"\s+", " ", re.sub(r"\b[0-9a-f]{12,}\b|(?<![\w#-])[0-9]+(\.[0-9]+)*\b", "#", text)).strip()[:120]


def number(text):
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return int(value) if value.is_integer() else value


def run(stage, arguments, timeout, checks=True):
    """Runs hosts-proof with ARGUMENTS for at most TIMEOUT seconds. With CHECKS its "ok:" and "FAILED:" lines become
    the stage's checks; without, they are logged alone (a step that measures and does not judge). Returns its
    figures, its verdict (None when it was stopped) and what it said a store was refused with (or None)."""
    figures, verdict, refused = {}, None, None
    process = subprocess.Popen([str(TOOL), *arguments], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                               start_new_session=True)
    timer = threading.Timer(timeout, lambda: os.killpg(process.pid, signal.SIGTERM))
    timer.start()
    try:
        for line in process.stdout:
            line = line.rstrip("\n")
            stage.say(f"| {line}")
            said = re.match(r"^\S+ (ok|FAILED|refused): (.*)$", line)
            if said and said.group(1) == "refused":
                refused = said.group(2)
            elif said and checks:
                stage.check(check_name(said.group(2)), said.group(1) == "ok", said.group(2))
            elif line.startswith("figure: "):
                parts = line.split()
                if len(parts) >= 3:
                    figures[parts[1]] = parts[2]
            elif line.startswith(("PASS", "FAIL")):
                verdict = line
        process.wait()
    finally:
        timer.cancel()
    if process.returncode < 0:
        stage.check(f"hosts-proof {arguments[0]} ended within the stage's budget", False, f"stopped after {timeout:.0f} s")
    return figures, verdict, refused
def host_command(file, host, command, timeout):
    """COMMAND on HOST over the run's ssh: (status, its output); 255 when HOST does not answer within TIMEOUT."""
    ssh = ["ssh", "-i", file["ssh"]["key"], "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
           "-o", "UserKnownHostsFile=/dev/null", "-o", "ConnectTimeout=20", f"{file['ssh']['user']}@{host['public']}"]
    try:
        done = subprocess.run(ssh + [command], capture_output=True, text=True, timeout=timeout,
                              stdin=subprocess.DEVNULL)
        return done.returncode, done.stdout + done.stderr
    except subprocess.TimeoutExpired:
        return 255, f"no answer from {host['public']} within {timeout} s"


def copy_to_host(file, host, local, remote, timeout=300):
    """LOCAL copied to REMOTE on HOST over the run's ssh: whether it was."""
    scp = ["scp", "-q", "-i", file["ssh"]["key"], "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
           "-o", "UserKnownHostsFile=/dev/null", "-o", "ConnectTimeout=20", str(local),
           f"{file['ssh']['user']}@{host['public']}:{remote}"]
    try:
        return subprocess.run(scp, capture_output=True, timeout=timeout, stdin=subprocess.DEVNULL).returncode == 0
    except subprocess.TimeoutExpired:
        return False


def keep(stage, figures, kept):
    """The figures of KEPT (hosts-proof's name -> (the stage's name, unit, which way is better)) that hosts-proof gave."""
    for name, (as_named, unit, better) in kept.items():
        stage.figure(as_named, number(figures.get(name)), unit, better)


def down(stage, path, names):
    """hosts-proof down on NAMES; returns those it could not take down."""
    done = subprocess.run([str(TOOL), "down", str(path), *names], capture_output=True, text=True, timeout=900)
    for line in (done.stdout + done.stderr).splitlines():
        stage.say(f"| {line}")
    return [] if done.returncode == 0 else list(names)


def finish(stage, path, names, verdict):
    """The verdict's check, and the take-down when hosts-proof was stopped before its own."""
    stage.check("hosts-proof says PASS", verdict == "PASS", verdict or "it was stopped")
    if verdict is None:
        stage.notes.append("hosts-proof was stopped: its hosts were taken down by hosts-proof down.")
        down(stage, path, names)


def cleanup_out(stage):
    """Where --cleanup writes hosts-proof's FILE: a directory of the run's own."""
    stage.out = Path(os.environ.get("TMPDIR", "/tmp")) / f"nightly-{stage.name}-{stage.run}"
    stage.out.mkdir(parents=True, exist_ok=True)
