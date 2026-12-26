#!/bin/sh
# Runs stock Piglit programs on Mesa's virgl driver twice: once plainly, and once
# with the helper saved, killed and restored after every command stream. Both
# must report the same results. Programs that need too long with all those
# restores are listed as SLOW and programs whose results a checkpoint must refuse
# as REFUSED.
#
#   piglit.sh BUILD LIST [JOBS]
#
# LIST has one program per line, with paths relative to Piglit's directory.
set -eu
if [ "$1" = one ]; then
    build=$2 results=$3
    shift 3
    name=$(printf '%s' "$*" | tr '/ ' '__')
    for every in 0 1; do
        work=$(mktemp -d)
        code=0
        timeout 120 "$build/tests/bridge" "$build/virtax-virgl" "$work" $every "$PIGLIT_SOURCE_DIR/$1" \
            $(shift; for a; do case $a in tests/*|generated_tests/*) a=$PIGLIT_SOURCE_DIR/$a;; esac; echo "$a"; done) \
            -auto -fbo > "$results/$name.$every" 2>&1 || code=$?
        rm -rf "$work"
        # The overall result, the results of all parts and the pixels that differ.
        {
            grep -E '^PIGLIT:|^Probe|^  (Expected|Observed)' "$results/$name.$every" || echo "none, exit $code"
        } > "$results/$name.$every.result"
        # A failed session must not pass as a skipped test.
        grep '^bridge: ' "$results/$name.$every" | grep -vE '^bridge: ([0-9]+ streams|the application never)' \
            >> "$results/$name.$every.result" || true
    done
    slow=$code
    verdict=$(sed -n 's/.*"result": "\([a-z]*\)".*/\1/p' "$results/$name.0.result" | head -1)
    if cmp -s "$results/$name.0.result" "$results/$name.1.result"; then
        echo "same ${verdict:-none} $*"
    elif [ "$slow" = 124 ]; then
        echo "SLOW ${verdict:-none} $*"
    elif grep -qE 'a buffer holds (the availability|GPU times)' "$results/$name.1"; then
        echo "REFUSED ${verdict:-none} $*"
    else
        echo "DIFFERENT ${verdict:-none} $*"
    fi
    exit 0
fi
build=$(realpath "$1") list=$(realpath "$2") jobs=${3:-4}
libs=$(echo "$build"/piglit/usr/lib/*-linux-gnu)
export PIGLIT_SOURCE_DIR="$libs/piglit" PIGLIT_PLATFORM=surfaceless_egl
export LD_LIBRARY_PATH="$libs:$libs/piglit/lib"
results="$build/piglit-results"
rm -rf "$results"
mkdir -p "$results"
xargs -a "$list" -P "$jobs" -L 1 sh "$0" one "$build" "$results" > "$results/summary"
cut -d' ' -f1,2 "$results/summary" | sort | uniq -c
! grep '^DIFFERENT' "$results/summary"
