#!/bin/bash
# Ubuntu 24.04 ARM64. Build only the private test renderer, never the installed worker.
set -euo pipefail
mkdir -p "$1"
cd "$1"
arch=$(dpkg-architecture -qDEB_HOST_MULTIARCH)
if [[ ! -f .packages ]]; then
    mkdir -p packages
    (cd packages && apt-get download meson libepoxy-dev libdrm-dev libgbm-dev \
        libvulkan-dev virgl-server libvirglrenderer1 glslang-tools vulkan-tools)
    for deb in packages/*.deb; do dpkg-deb -x "$deb" .; done
    touch .packages
fi
archive=virglrenderer_1.0.0.orig.tar.bz2
if [[ ! -f $archive ]]; then
    curl -fsSL --retry 2 "https://ports.ubuntu.com/ubuntu-ports/pool/main/v/virglrenderer/$archive" -o "$archive.tmp"
    mv "$archive.tmp" "$archive"
fi
echo "b27b9b84c3a9ab62f87152e624914f150c6e582d0798b06d80d91e4a8aab3705  $archive" | sha256sum -c -
src=virglrenderer-1.0.0
tar xf "$archive"
# With the NVIDIA GB10 driver, initializing the ICD before fork breaks
# vkCreateDevice in the child. Let the worker load it on first use instead.
sed -i '/this makes the Vulkan loader loads ICDs/,+2d' "$src/server/render_client.c"
! grep -q vkEnumerateInstanceExtensionProperties "$src/server/render_client.c" || exit 1

lib=$PWD/usr/lib/$arch
export PYTHONPATH=$PWD/usr/lib/python3/dist-packages
export PKG_CONFIG_PATH=$lib/pkgconfig PKG_CONFIG_SYSROOT_DIR=$PWD
export CPATH=$PWD/usr/include LIBRARY_PATH=$lib
for so in libvulkan.so.1 libepoxy.so.0 libdrm.so.2 libgbm.so.1; do
    ln -sf "/lib/$arch/$so" "$lib/${so%.*}"
done
/usr/bin/python3 usr/bin/meson setup out "$src" -Dvenus=true '-Dplatforms=[]' -Ddrm=disabled -Dbuildtype=release
nice -n 10 ninja -C out -j2 server/virgl_render_server
