# Maintaining the ARM64 GPU fork

[wezn/virtax-arm64](https://github.com/wezn/virtax-arm64) is the working fork. Its `main` carries the GPU work and incorporates [boxd-sh/virtax](https://github.com/boxd-sh/virtax) through merge commits. The existing [mirror workflow](../../.github/workflows/mirror.yml) fast-forwards [wezn/virtax-gpu](https://github.com/wezn/virtax-gpu) after a push to the fork’s `main`. Make changes in the fork so both copies keep the same history.

## Configure a clone once

```sh
git clone --single-branch --branch main git@github.com:wezn/virtax-arm64.git virtax-gpu
cd virtax-gpu
git remote add -t main upstream https://github.com/boxd-sh/virtax.git
git remote set-url --push upstream DISABLED
git config --local remote.pushDefault origin
git config --local push.default simple
git config --local pull.ff only
git remote -v
```

In an existing checkout, inspect `git remote -v` first. Skip the clone and any remote that already has the right URL. `origin` should fetch from and push to your fork. `upstream` should fetch from Boxd with a disabled push URL. These options apply to this clone, including its linked worktrees.

## Bring in upstream changes

Start with a clean working tree. Sync before a release, before major work, or when an upstream change touches the worker. A merge keeps the published commit IDs that users and release manifests depend on.

```sh
git status --short
git fetch --prune origin && git fetch --no-tags upstream main
git switch main && git merge --ff-only origin/main
git rev-list --left-right --count HEAD...upstream/main
git log --oneline HEAD..upstream/main
```

The first count is commits unique to the fork. The second is upstream commits still to integrate. Stop here if the second count is zero. If local `main` has unpublished commits, inspect them before continuing.

```sh
sync_branch="sync/upstream-$(git rev-parse --short upstream/main)"
git switch -c "$sync_branch" && git merge --no-ff --no-commit upstream/main
```

Resolve each conflict, then stage only the files you resolved. Use `git merge --abort` to abandon an in-progress merge. Check these boundaries even when Git merges cleanly.

- [Worker adapters](../bin/src/local/grpc) translate control requests to [guest messages](../../guest/init/proto/virtax). Check file writes, terminal events and tunnel shutdown.
- [VM pause and resume](../vmm/src/vm/mod.rs), [PCI slots](../vmm/src/vm/pci.rs) and [virtio transport](../vmm/src/vm/virtio/mod.rs) must keep GPU state consistent if another device blocks resume.
- Check the [image converter](../images), [network configuration](../bin/src/local/network.rs), [snapshot format](../vmm/proto/virtax/vmm/saved.proto) and any changes to build pins, workflows and licensing.

```sh
git diff --name-only --diff-filter=U
git diff --cached --stat upstream/main
git diff --cached --check && git commit -m "Merge boxd-sh/virtax at $(git rev-parse --short upstream/main) into the ARM64 GPU fork"
```

The first command should print nothing. The diff summary shows the fork’s changes relative to the incoming upstream revision.

## Verify the result

Use the [build prerequisites](../local/README.md#build-from-the-fork). Refresh the tools with `worker/local/prepare-tools` if the pins in `setup` changed. These commands are for the standalone ARM64 worker.

```sh
worker/local/build
export PATH="$PWD/target/arm64-tools/usr/bin:$PWD/target/arm64-tools/usr/lib/go/bin:$PATH"
cargo fmt --check -p virtax-worker -p virtax-vmm
VIRTAX_NO_HOST_MODULE=1 cargo test --locked -p virtax-vmm -p virtax-worker --lib --bins
python3 -m unittest discover -s worker/local/tests
make -C worker/gpu test
(cd console/spa && bun run check)
```

On the [GB10 test host](README.md#run-the-demo), run the hardware checks before shipping changes to VM, graphics or compute code.

```sh
make -C worker/gpu test-backend test-graphics test-mixed test-graphs
make -C worker/gpu/virgl test
worker/local/check-gpu --prebuilt
```

Add `--venus` to the last command for Vulkan changes. For console or guest changes also run [the smoke test](../local/README.md#verify-and-update) against a staged profile. Use a fresh catalog for tests. Back up any valuable points before upgrading an installed worker.

## Publish to the fork

After the checks pass, confirm both parents are present. A failed ancestry check means the fork or upstream has moved, or the merge is incomplete. Inspect the difference and retest any new merge.

```sh
(
  set -e
  test "$(git branch --show-current)" = "$sync_branch"
  test -z "$(git status --porcelain)"
  git fetch origin main
  git fetch --no-tags upstream main
  git merge-base --is-ancestor origin/main HEAD
  git merge-base --is-ancestor upstream/main HEAD
  git switch main
  git merge --ff-only "$sync_branch"
  git push origin main:main
)
```

This updates your fork directly. No upstream pull request is involved. If the push is rejected, fetch and review the new commits. Keep both published branches fast-forward only.

After [Mirror](https://github.com/wezn/virtax-arm64/actions/workflows/mirror.yml) succeeds, compare the two hashes with `git rev-parse HEAD`.

```sh
git ls-remote origin refs/heads/main
git ls-remote https://github.com/wezn/virtax-gpu.git refs/heads/main
```

If they differ, inspect the workflow and any commits unique to the mirror before doing anything else. Update downstream worker pins only after testing the consumer against the new revision.

## Retire completed work

Keep GPU features on short-lived branches made from the fork’s `main`. Inspect `git worktree list`, `git branch -vv` and `git branch -r --merged origin/main` together. Check local and remote tips independently. A published branch can be merged while its local copy contains another commit.

Remove only clean scratch worktrees with `git worktree remove PATH`. Keep active editor checkouts and unpublished work. For an already merged branch, use `git branch -d NAME` locally. Before removing its remote name, fetch that branch, verify its exact tip is reachable from `origin/main` and check for open work. Prune stale tracking references with `git fetch --prune origin`.

Further reading includes [GitHub’s guide to syncing a fork](https://docs.github.com/en/pull-requests/how-tos/work-with-forks/syncing-a-fork) and the [Git merge reference](https://git-scm.com/docs/git-merge).
