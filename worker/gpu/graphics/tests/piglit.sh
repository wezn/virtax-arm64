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
spec="$PIGLIT_SOURCE_DIR/tests/spec/glsl-es-1.00"
if [ "${2:-}" = parity ]; then
    # Compare all ES 1.00 compiler and linker results, including cases on
    # which stock NVIDIA disagrees with Piglit. A crash or missing restore
    # must never compare equal to an ordinary Piglit failure.
    total=0
    failures=0
    compare() {
        mode=$1
        file=$2
        shift 2
        native=0
        forwarded=0
        "$@" > "$build/test/native.out" 2>&1 || native=$?
        "$build/run" "$build" "$mode" "$@" > "$build/test/replayed.out" 2>&1 || forwarded=$?
        expected=pass
        if [ "$native" = 1 ]; then expected=fail; fi
        if [ "$native" -gt 1 ] || [ "$forwarded" != "$native" ] ||
           ! grep -q "\"result\": \"$expected\"" "$build/test/native.out" ||
           ! grep -q "\"result\": \"$expected\"" "$build/test/replayed.out"; then
            echo "Unexpected or different result for $file" >&2
            cat "$build/test/native.out" "$build/test/replayed.out" >&2
            exit 1
        fi
        total=$((total+1))
        if [ "$native" = 1 ]; then
            failures=$((failures+1))
            echo "Piglit failure on both paths: ${file#"$spec"/}"
        fi
    }
    find "$spec/compiler" -type f | sort > "$build/test/compiler.list"
    while IFS= read -r file; do
        grep -q 'glsl_version: 1\.00' "$file" || continue
        expected_result=$(sed -n 's/.*expect_result: //p' "$file")
        compare compile "$file" "$bin/glslparsertest_gles2" "$file" "$expected_result" 1.00
    done < "$build/test/compiler.list"
    for file in "$spec"/linker/*.shader_test; do
        compare link "$file" "$bin/shader_runner_gles2" "$file" -auto -fbo
    done
    echo "$total matching compiler/linker outcomes, $failures Piglit failures on both paths"
    exit 0
fi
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
echo built-in-constants_gles2
run direct "$bin/built-in-constants_gles2" "$spec/minimum-maximums.txt"
echo glsl-fs-pointcoord_gles2
run draw "$bin/glsl-fs-pointcoord_gles2"
for test in "$spec"/execution/*.shader_test; do
    echo "${test##*/}"
    run draw "$bin/shader_runner_gles2" "$test"
done
