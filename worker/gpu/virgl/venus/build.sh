#!/bin/bash
# Ubuntu 24.04 ARM64. Never install over the worker's OpenGL helper.
set -euo pipefail
mkdir -p "$1"
cd "$1"
arch=$(dpkg-architecture -qDEB_HOST_MULTIARCH)
if [[ ! -f .packages ]]; then
    mkdir -p packages
    (cd packages && apt-get download meson libepoxy-dev libdrm-dev libgbm-dev \
        libvulkan-dev glslang-tools vulkan-tools)
    for deb in packages/*.deb; do dpkg-deb -x "$deb" .; done
    touch .packages
fi
# 1.3.0 includes deferred Vulkan loading and page-sized opaque-FD allocations.
archive=virglrenderer_1.3.0.orig.tar.bz2
if [[ ! -f $archive ]]; then
    curl -fsSL --retry 2 "https://deb.debian.org/debian/pool/main/v/virglrenderer/$archive" -o "$archive.tmp"
    mv "$archive.tmp" "$archive"
fi
echo "088040d130eaa0458a978fe7867fbfb1fcf1fdff52bf3b27a00658828bc4189f  $archive" | sha256sum -c -
tar xf "$archive"
lib=$PWD/usr/lib/$arch
export PYTHONPATH=$PWD/usr/lib/python3/dist-packages
export PKG_CONFIG_PATH=$lib/pkgconfig PKG_CONFIG_SYSROOT_DIR=$PWD
export CPATH=$PWD/usr/include LIBRARY_PATH=$lib
for so in libvulkan.so.1 libepoxy.so.0 libdrm.so.2 libgbm.so.1; do
    ln -sf "/lib/$arch/$so" "$lib/${so%.*}"
done
/usr/bin/python3 usr/bin/meson setup renderer virglrenderer-1.3.0 \
    -Dvenus=true '-Dplatforms=[]' -Dvulkan-preload=false -Dbuildtype=release
nice -n 10 ninja -C renderer -j2 server/virgl_render_server vtest/virgl_test_server
# The opt-in VMM opens only the matching proxy next to this server.
ln -sfn ../src/libvirglrenderer.so.1 renderer/server/libvirglrenderer.so.1
