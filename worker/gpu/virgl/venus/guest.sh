#!/bin/bash
# Build only the guest Venus ICD. Keep both the toolchain and headers private.
set -euo pipefail
mkdir -p "$1"
cd "$1"
arch=$(dpkg-architecture -qDEB_HOST_MULTIARCH)
fetch() {
    local path=$1 archive=${1##*/} digest=$2
    if [[ ! -f $archive ]]; then
        curl -fsSL --retry 2 "https://deb.debian.org/debian/pool/main/$path" -o "$archive.tmp"
        mv "$archive.tmp" "$archive"
    fi
    echo "$digest  $archive" | sha256sum -c -
}
fetch m/mesa/mesa_26.3.3.orig.tar.xz 36d5dd6f96244ceb3ab27e93cd20da63c8c57800151d032955d4d7adc81df025
fetch v/venus-protocol/venus-protocol_1.1.3.orig.tar.gz 783be597c8442b40577aea9e17ecf144158bcf124b6e10ff65c94254fc51e067
tar xf mesa_26.3.3.orig.tar.xz
protocol=mesa-26.3.3/subprojects/venus-protocol-1.1.3
mkdir -p "$protocol"
tar -C "$protocol" --strip-components=1 -xf venus-protocol_1.1.3.orig.tar.gz

mkdir -p packages
(cd packages && apt-get download libdrm-dev libpciaccess-dev libudev-dev \
    libx11-xcb-dev libxcb-dri3-dev libxcb-present-dev libxcb-shm0-dev \
    libxcb-sync-dev libxcb-randr0-dev libxcb-xfixes0-dev libxcb-render0-dev \
    libxcb-shape0-dev libxcb-keysyms1-dev libxshmfence-dev libxrandr-dev \
    libxext-dev libxfixes-dev libxrender-dev)
for deb in packages/*.deb; do dpkg-deb -x "$deb" .; done
lib=$PWD/usr/lib/$arch
for pc in "$lib"/pkgconfig/*.pc; do
    sed -i "s|^prefix=/usr$|prefix=$PWD/usr|" "$pc"
done
# Development packages include symlinks to libraries from the runtime packages.
for so in "$lib"/*.so; do
    if [[ -L $so && ! -e $so ]]; then
        target=/lib/$arch/$(basename "$(readlink "$so")")
        if [[ -f $target ]]; then ln -sfn "$target" "$so"; fi
    fi
done
if [[ ! -x tools/bin/python ]]; then uv venv --python /usr/bin/python3 tools; fi
uv pip install --python tools/bin/python meson==1.10.2 Mako==1.4.3 MarkupSafe==3.0.4 \
    PyYAML==6.0.5 packaging==26.4 ply==3.11
export PATH=$PWD/tools/bin:$PATH PKG_CONFIG_PATH=$lib/pkgconfig
export CPATH=$PWD/usr/include:/usr/include/xcb LIBRARY_PATH=$lib
meson setup out mesa-26.3.3 --buildtype=release --wrap-mode=nodownload \
    -Dplatforms=x11 -Dgallium-drivers= -Dvulkan-drivers=virtio -Dllvm=disabled \
    -Dglx=disabled -Dgbm=disabled -Degl=disabled -Dopengl=false -Dgles1=disabled \
    -Dgles2=disabled -Dvideo-codecs= -Dbuild-tests=false -Ddisplay-info=disabled
nice -n 10 ninja -C out -j2 src/virtio/vulkan/libvulkan_virtio.so \
    src/virtio/vulkan/virtio_icd.aarch64.json
# Load the library from the private guest directory through LD_LIBRARY_PATH.
sed 's|"[^"]*/libvulkan_virtio.so"|"libvulkan_virtio.so"|' \
    out/src/virtio/vulkan/virtio_icd.aarch64.json > virtio_icd.json
cp out/src/virtio/vulkan/libvulkan_virtio.so .
