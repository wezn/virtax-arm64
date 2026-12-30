#!/bin/bash
# One private socket and render server per run. No guest or live display access.
set -euo pipefail
build=$(realpath "$1")
shift
tmp=$(mktemp -d /tmp/virtax-venus.XXXXXXXX)
export XDG_RUNTIME_DIR=$tmp VTEST_SOCKET_NAME=$tmp/v.sock
export RENDER_SERVER_EXEC_PATH=$build/out/server/virgl_render_server
arch=$(dpkg-architecture -qDEB_HOST_MULTIARCH)
export LD_LIBRARY_PATH=$build/usr/lib/$arch
unset DISPLAY WAYLAND_DISPLAY VK_INSTANCE_LAYERS
icds=/usr/share/vulkan/icd.d
VK_DRIVER_FILES=$icds/nvidia_icd.json "$build/usr/bin/virgl_test_server" \
    --no-fork --no-virgl --venus --socket-path "$VTEST_SOCKET_NAME" &
pid=$!
cleanup() {
    kill "$pid" 2>/dev/null || true
    wait "$pid" || true
    rm -rf "$tmp"
}
trap cleanup EXIT
for _ in {1..100}; do
    [[ -S $VTEST_SOCKET_NAME ]] && break
    kill -0 "$pid"
    sleep .02
done
[[ -S $VTEST_SOCKET_NAME ]]
# Avoid vtest mappings for fence and query feedback on opaque-FD drivers.
export VN_PERF=no_fence_feedback,no_query_feedback
export VN_DEBUG=vtest,result VK_DRIVER_FILES=$icds/virtio_icd.json
timeout -k 2 20 "$@"
