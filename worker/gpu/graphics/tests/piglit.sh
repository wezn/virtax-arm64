#!/bin/sh
# Run stock, unpatched Piglit binaries and shader files from a local extraction.
set -eu
build=${1:-.build}
libs="$build/deps/usr/lib/$(dpkg-architecture -qDEB_HOST_MULTIARCH)"
export LD_LIBRARY_PATH="$libs:$libs/piglit/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PIGLIT_SOURCE_DIR="$libs/piglit" PIGLIT_PLATFORM=surfaceless_egl
bin="$PIGLIT_SOURCE_DIR/bin"
# Force native EGL to use NVIDIA even on machines with Mesa installed.
export __EGL_VENDOR_LIBRARY_FILENAMES=${NVIDIA_EGL_JSON:-/usr/share/glvnd/egl_vendor.d/10_nvidia.json}
test -r "$__EGL_VENDOR_LIBRARY_FILENAMES"
run() {
    mode=$1
    shift
    native=$("$@" -auto -fbo)
    printf '%s\n' "$native" | grep -q '"result": "pass"'
    result=$("$build/run" "$build" "$mode" "$@" -auto -fbo)
    printf '%s\n' "$result"
    printf '%s\n' "$result" | grep -q '"result": "pass"'
}
for test in minmax_gles2 link-no-vsfs_gles2 multiple-shader-objects_gles2; do
    echo "$test"
    run direct "$bin/$test"
done
echo glsl-fs-pointcoord_gles2
run draw "$bin/glsl-fs-pointcoord_gles2"
for test in "$PIGLIT_SOURCE_DIR"/tests/spec/glsl-es-1.00/execution/*.shader_test; do
    echo "${test##*/}"
    run draw "$bin/shader_runner_gles2" "$test"
done
