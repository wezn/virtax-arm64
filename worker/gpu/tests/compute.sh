#!/bin/bash
# Builds and runs compute.cpp on this machine's GPU. MEMORY is the directory
# with memory.hpp and memory.cpp, if they are not in host/.
set -euo pipefail
cd "$(dirname "$0")"
cuda=${CUDA_HOME:-/usr/local/cuda}
nvcc=$cuda/bin/nvcc
memory=${MEMORY:-../host}
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT

$nvcc --cubin -arch=native compute_kernels.cu -o "$out/kernels.cubin"
$nvcc --ptx -arch=native compute_kernels.cu -o "$out/kernels.ptx"
arch=$(sed -n 's/^\.target sm_\([0-9]*\).*/\1/p' "$out/kernels.ptx")
sibling=${arch%?}0
$nvcc --cubin -arch="sm_$sibling" compute_kernels.cu -o "$out/sibling.cubin"
$nvcc --fatbin --compress-mode=none -arch=native compute_kernels.cu -o "$out/plain.fatbin"
$nvcc --fatbin --compress-mode=size -arch=native compute_kernels.cu -o "$out/zstd.fatbin"
for mode in size:zstd speed:lz4; do
  $nvcc --fatbin --compress-mode=${mode%:*} -gencode "arch=compute_$sibling,code=compute_$sibling" \
    compute_kernels.cu -o "$out/ptx-${mode#*:}.fatbin"
done
$nvcc --fatbin -gencode arch=compute_75,code=sm_75 \
  -gencode "arch=compute_$arch,code=[sm_$arch,compute_$arch]" compute_kernels.cu \
  -o "$out/mixed.fatbin"
$nvcc --fatbin -gencode arch=compute_75,code=sm_75 compute_kernels.cu -o "$out/old.fatbin"
$nvcc --cubin -arch=native -DHEAP compute_reject.cu -o "$out/heap.cubin"
$nvcc --cubin -arch=native -DMANAGED compute_reject.cu -o "$out/managed.cubin"
$nvcc --cubin -arch=native compute_reject.cu -o "$out/constant.cubin"

for name in linked address; do
  define=$([ $name = address ] && echo -DADDRESS || true)
  for part in 1 2; do
    $nvcc -arch=native -rdc=true -DPART=$part $define -c compute_linked.cu -o "$out/$name$part.o"
  done
  $nvcc -arch=native -dlink --cubin "$out/$name"{1,2}.o -o "$out/$name.cubin"
done

g++ -std=c++20 -O2 -g -Wall -Wextra ${CXXFLAGS:-} -I"$cuda/include" -I"$memory" compute.cpp \
  ../host/compute.cpp "$memory/memory.cpp" -L"$cuda/lib64" -Wl,-rpath,"$cuda/lib64" \
  -lcublas -lnvptxcompiler_static -lcuda -lcrypto -lzstd -lpthread -ldl -o "$out/compute"
"$out/compute" "$out"
python3 compute_pool.py "$out/compute" "$out"
