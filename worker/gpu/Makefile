# Build the host GPU backend and the libraries it serves to a guest.
# BUILD.md documents the targets, the bundle layout and the guest commands.
CXX ?= g++
PYTHON ?= python3
BUILD ?= .build
CUDA_HOME ?= /usr/local/cuda
NVCC ?= $(CUDA_HOME)/bin/nvcc
CUDA_ARCH ?= sm_121
CXXFLAGS ?= -O2 -g
KHRONOS = graphics/.build/deps/usr/include

# host/ may gain sources. The first three and the renderer are always needed.
HOST_SOURCES ?= $(sort host/server.cpp host/compute.cpp host/memory.cpp $(wildcard host/*.cpp)) \
	graphics/host.cpp
LIBRARIES = libcuda.so.1 libcudart.so.13 libcublas.so.13 libcublasLt.so.13 libGLESv2.so.2 libEGL.so.1 \
	libvirtax_torch.so.1
PROGRAMS = virtax-gpu-info runtime blas orrery
SCRIPTS = virtax-gpu-run virtax-gpu-test

INCLUDES = -I$(CUDA_HOME)/include -I$(KHRONOS)
WARNINGS = -Wall -Wextra -Wpedantic
VISIBILITY = -fvisibility=hidden -fvisibility-inlines-hidden
COMPILE = $(CXX) -std=c++20 $(CXXFLAGS) $(WARNINGS) $(VISIBILITY) -fPIC -pthread $(INCLUDES) -MMD -MP
# Guests need only glibc. No C++ exception or object crosses a library's C ABI.
STATIC = -static-libstdc++ -static-libgcc
LIB = $(BUILD)/lib
# DT_RPATH outranks LD_LIBRARY_PATH, so these libraries always share the one
# session in the libcuda.so.1 beside them. Programs use an overridable RUNPATH.
SHARED = -shared -pthread $(STATIC) -Wl,-soname,$(@F) -Wl,-z,defs \
	-Wl,--disable-new-dtags -Wl,-rpath,'$$ORIGIN'
PROGRAM = -pthread $(STATIC) -Wl,--enable-new-dtags -Wl,-rpath,'$$ORIGIN/../lib' -L$(LIB)

.PHONY: all host guest bundle install clean
.DELETE_ON_ERROR:
.SECONDARY:
all: host bundle
host: $(BUILD)/virtax-gpud
guest: $(LIBRARIES:%=$(LIB)/%) $(PROGRAMS:%=$(BUILD)/bin/%)

$(BUILD)/obj/%.o: %.cpp
	@mkdir -p $(@D)
	$(COMPILE) -c $< -o $@
$(BUILD)/obj/%.o: %.cu
	@mkdir -p $(@D)
	$(NVCC) -arch=$(CUDA_ARCH) -O2 -I$(CUDA_HOME)/include -MMD -MP -c $< -o $@
# The graphics sources rely on their version scripts instead.
$(BUILD)/obj/graphics/%.o: VISIBILITY =
$(BUILD)/obj/graphics/%.o: graphics/%.cpp | $(BUILD)/khronos
	@mkdir -p $(@D)
	$(COMPILE) -c $< -o $@
# Ubuntu has these in libgles-dev and libegl-dev. If they are missing, extract
# the packages below graphics/.build without installing them.
$(BUILD)/khronos:
	@mkdir -p $(@D)
	printf '#include <EGL/eglext.h>\n#include <GLES2/gl2ext.h>\n' | \
		$(CXX) -E -x c++ -I$(KHRONOS) - >/dev/null 2>&1 || $(MAKE) -C graphics headers
	touch $@

# The keeper launches the backend with a minimal environment, so it must find
# NVIDIA's cuBLAS by itself.
$(BUILD)/virtax-gpud: $(HOST_SOURCES:%.cpp=$(BUILD)/obj/%.o)
	$(CXX) -pthread $^ -o $@ -L$(CUDA_HOME)/lib64 -Wl,-rpath,$(CUDA_HOME)/lib64 \
		-lcrypto -lzstd -lnvptxcompiler_static -lcuda -lcublas -lcublasLt -l:libEGL.so.1 -l:libGLESv2.so.2 -ldl

# NVIDIA versions the runtime and cuBLAS symbols with their SONAMEs.
$(BUILD)/libcuda.so.1.map: EXPORTS = { global: cu*; vxGpuCall; local: *; };
$(BUILD)/libcudart.so.13.map: EXPORTS = libcudart.so.13 { global: cuda*; __cuda*; local: *; };
$(BUILD)/libcublas.so.13.map: EXPORTS = libcublas.so.13 { global: cublas*; local: *; };
$(BUILD)/libcublasLt.so.13.map: EXPORTS = libcublasLt.so.13 { global: cublasLt*; local: *; };
$(BUILD)/%.map: Makefile
	@mkdir -p $(@D)
	echo '$(EXPORTS)' > $@

objects = $(patsubst %,$(BUILD)/obj/guest/%.o,$(1))
$(LIB)/libcuda.so.1: $(call objects,client driver)
$(LIB)/libcudart.so.13: $(call objects,runtime runtime_kernels runtime_memory runtime_optional) $(LIB)/libcuda.so.1
$(LIB)/libcublas.so.13: $(call objects,blas blas_vector blas_gemm blas_optional blas_lt_bridge) $(LIB)/libcudart.so.13
$(LIB)/libcublasLt.so.13: $(call objects,blas_lt) $(LIB)/libcublas.so.13
$(LIB)/libcublasLt.so.13: USES = -l:libcublas.so.13
$(LIB)/libcuda.so.1: USES =
$(LIB)/libcudart.so.13: USES = -l:libcuda.so.1
$(LIB)/libcublas.so.13: USES = -l:libcudart.so.13 -l:libcuda.so.1
$(LIB)/libcuda.so.1 $(LIB)/libcudart.so.13 $(LIB)/libcublas.so.13 $(LIB)/libcublasLt.so.13: $(LIB)/%: $(BUILD)/%.map
	@mkdir -p $(@D)
	$(CXX) $(SHARED) -Wl,--version-script=$< $(filter %.o,$^) -o $@ -L$(LIB) $(USES) -ldl
# Selects ATen's CUDA kernels in place of cuDNN. See guest/torch.cpp.
$(LIB)/libvirtax_torch.so.1: $(call objects,torch)
	@mkdir -p $(@D)
	$(CXX) $(SHARED) $^ -o $@
$(LIB)/libGLESv2.so.2: $(BUILD)/obj/graphics/guest.o graphics/gles.map $(LIB)/libcuda.so.1
	$(CXX) $(SHARED) -Wl,--version-script=graphics/gles.map $< -o $@ -L$(LIB) -l:libcuda.so.1
$(LIB)/libEGL.so.1: $(BUILD)/obj/graphics/egl.o graphics/egl.map $(LIB)/libGLESv2.so.2
	$(CXX) $(SHARED) -Wl,--version-script=graphics/egl.map $< -o $@ -L$(LIB) -l:libGLESv2.so.2

# These are ordinary applications. Only the RUNPATH refers to this bundle.
CUDA_USES = -l:libcublas.so.13 -l:libcudart.so.13 -l:libcuda.so.1
$(BUILD)/bin/virtax-gpu-info: $(BUILD)/obj/examples/info.o
	@mkdir -p $(@D)
	$(CXX) $(PROGRAM) $< -o $@ -ldl
$(BUILD)/bin/runtime $(BUILD)/bin/blas: $(BUILD)/bin/%: $(BUILD)/obj/examples/%.o $(LIB)/libcublas.so.13
	@mkdir -p $(@D)
	$(CXX) $(PROGRAM) $< -o $@ -Wl,--as-needed $(CUDA_USES)
$(BUILD)/bin/orrery: $(BUILD)/obj/graphics/examples/orrery.o $(LIB)/libEGL.so.1
	@mkdir -p $(@D)
	$(CXX) $(PROGRAM) $< -o $@ -l:libEGL.so.1 -l:libGLESv2.so.2

# Stripped files, relative aliases and the digests that the guest checks.
VGPU = $(BUILD)/vgpu
bundle: $(VGPU)/SHA256SUMS
$(VGPU)/SHA256SUMS: $(LIBRARIES:%=$(LIB)/%) $(PROGRAMS:%=$(BUILD)/bin/%) $(SCRIPTS:%=guest-install/%) Makefile
	rm -rf $(VGPU)
	install -d -m755 $(VGPU) $(VGPU)/lib $(VGPU)/bin
	install -m644 -s $(LIBRARIES:%=$(LIB)/%) $(VGPU)/lib
	install -m755 -s $(PROGRAMS:%=$(BUILD)/bin/%) $(VGPU)/bin
	install -m755 $(SCRIPTS:%=guest-install/%) $(VGPU)/bin
	cd $(VGPU)/lib && for name in *.so.*; do ln -s "$$name" "$${name%.so.*}.so"; done
	cd $(VGPU) && find lib bin -type f | LC_ALL=C sort | xargs sha256sum > .sums
	chmod 644 $(VGPU)/.sums
	mv $(VGPU)/.sums $@

install: all
	$(if $(DESTDIR),,$(error Set DESTDIR to an absolute staging directory))
	install -d "$(DESTDIR)"
	install -m755 -s $(BUILD)/virtax-gpud "$(DESTDIR)"
	install -m644 keeper.py guest_install.py "$(DESTDIR)"
	rm -rf "$(DESTDIR)/vgpu"
	cp -a $(VGPU) "$(DESTDIR)/vgpu"

clean:
	rm -rf $(BUILD)

# Checks that need neither a GPU nor a backend.
.PHONY: test test-python test-native test-backend test-graphics
DRIVER_TESTS = driver driver_transport driver_images driver_proc
$(DRIVER_TESTS:%=$(BUILD)/tests/%): $(BUILD)/tests/%: $(BUILD)/obj/tests/%.o $(LIB)/libcuda.so.1
	@mkdir -p $(@D)
	$(CXX) $(PROGRAM) $< -o $@ -l:libcuda.so.1 -ldl
test: $(DRIVER_TESTS:%=$(BUILD)/tests/%) bundle test-python
	set -e; for name in $(DRIVER_TESTS); do $(BUILD)/tests/$$name; echo "Passed $$name"; done
	VIRTAX_GPU_BUNDLE=$(abspath $(VGPU)) $(PYTHON) tests/test_bundle.py
test-python:
	$(PYTHON) tests/test_pool.py
	$(PYTHON) tests/test_guest_install.py

# Checks on the host GPU without a backend. The examples use only NVIDIA's
# libraries. Then the guest runtime and cuBLAS run on NVIDIA's driver.
# Never add the bridge to a bundle.
CUDA_TESTS = runtime blas blas_thrust
NATIVE = $(CUDA_HOME)/lib64:$(dir $(shell $(CXX) -print-file-name=libEGL.so.1))
$(BUILD)/native/%.so.13: $(LIB)/%.so.13
	@mkdir -p $(@D)
	cp $< $@
$(CUDA_TESTS:%=$(BUILD)/native/%): $(BUILD)/native/%: $(BUILD)/obj/tests/%.o $(BUILD)/obj/tests/blas_bridge.o \
		$(BUILD)/native/libcudart.so.13 $(BUILD)/native/libcublas.so.13
	$(CXX) -pthread -Wl,--export-dynamic-symbol=vxGpuCall -Wl,-rpath,'$$ORIGIN' $(filter %.o,$^) -o $@ \
		-L$(BUILD)/native -l:libcublas.so.13 -l:libcudart.so.13 -lcuda -ldl
$(BUILD)/obj/tests/blas_bridge.o: VISIBILITY =
test-native: bundle $(CUDA_TESTS:%=$(BUILD)/native/%)
	set -e; for name in runtime blas; do LD_LIBRARY_PATH=$(NATIVE) $(VGPU)/bin/$$name; done
	LD_LIBRARY_PATH=$(NATIVE) $(VGPU)/bin/orrery $(BUILD)/native.ppm 3
	$(BUILD)/native/runtime --guest
	$(BUILD)/native/blas --guest
	$(BUILD)/native/blas_thrust

# The complete guest path except vsock. Each command gets a private backend.
IMAGES = $(patsubst %,$(BUILD)/tests/kernel.%,ptx cubin fatbin)
$(IMAGES): $(BUILD)/tests/kernel.%: tests/driver_kernel.cu
	@mkdir -p $(@D)
	$(NVCC) -arch=$(CUDA_ARCH) --$* $< -o $@
$(BUILD)/tests/driver_native: $(BUILD)/obj/tests/driver_native.o $(LIB)/libcuda.so.1
	@mkdir -p $(@D)
	$(CXX) $(PROGRAM) $< -o $@ -l:libcuda.so.1
$(CUDA_TESTS:%=$(BUILD)/tests/%) $(BUILD)/tests/torch_abi $(BUILD)/tests/mixed $(BUILD)/tests/graphs: $(BUILD)/tests/%: $(BUILD)/obj/tests/%.o $(LIB)/libcublas.so.13
	@mkdir -p $(@D)
	$(CXX) $(PROGRAM) $< -o $@ $(CUDA_USES)
BACKEND = $(PYTHON) tests/run_backend.py $(BUILD)/virtax-gpud
test-backend: host bundle $(IMAGES) $(BUILD)/tests/driver_native $(CUDA_TESTS:%=$(BUILD)/tests/%) $(BUILD)/tests/torch_abi
	$(PYTHON) tests/server.py $(abspath $(BUILD)/virtax-gpud)
	$(BACKEND) $(VGPU)/bin/virtax-gpu-test
	$(BACKEND) $(BUILD)/tests/driver_native $(IMAGES)
	$(BACKEND) $(BUILD)/tests/runtime --guest
	$(BACKEND) $(BUILD)/tests/blas --guest
	$(BACKEND) $(BUILD)/tests/blas_thrust
	$(BACKEND) $(BUILD)/tests/torch_abi
	LD_LIBRARY_PATH=$(NATIVE) $(VGPU)/bin/orrery $(BUILD)/native.ppm 5
	$(BACKEND) $(VGPU)/bin/orrery $(BUILD)/forwarded.ppm 5
	cmp $(BUILD)/native.ppm $(BUILD)/forwarded.ppm

# Run one binary against both implementations. Its inexact products must
# have the same bits as the host library's, including strided batches.
.PHONY: test-mixed
test-mixed: host $(BUILD)/tests/mixed
	LD_LIBRARY_PATH=$(NATIVE) $(BUILD)/tests/mixed --output $(BUILD)/mixed-native.bin
	$(BACKEND) $(BUILD)/tests/mixed --guest --output $(BUILD)/mixed-guest.bin
	cmp $(BUILD)/mixed-native.bin $(BUILD)/mixed-guest.bin
	$(PYTHON) tests/mixed_wire.py $(abspath $(BUILD)/virtax-gpud)

# Preload only in the guest process. The backend uses the native driver.
.PHONY: test-torch
TORCH_PYTHON ?= $(PYTHON)
test-torch: host bundle
	$(BACKEND) $(VGPU)/bin/virtax-gpu-run --torch "$(TORCH_PYTHON)" -B tests/torch_cuda.py --guest "$(abspath $(VGPU)/lib)"
	$(BACKEND) $(VGPU)/bin/virtax-gpu-run --torch "$(TORCH_PYTHON)" -B tests/mixed_torch.py --guest "$(abspath $(VGPU)/lib)"

.PHONY: test-lt
test-lt: host bundle
	$(PYTHON) tests/lt_wire.py $(abspath $(BUILD)/virtax-gpud)
	$(BACKEND) $(VGPU)/bin/virtax-gpu-run --torch "$(TORCH_PYTHON)" -B tests/lt_torch.py

# Convolutions, a small CNN, and a backend restored between forward and backward.
.PHONY: test-conv
test-conv: host bundle
	$(BACKEND) $(VGPU)/bin/virtax-gpu-run --torch "$(TORCH_PYTHON)" -B tests/conv_torch.py --guest "$(abspath $(VGPU)/lib)"
	$(PYTHON) -B tests/conv_restore.py --gpud $(BUILD)/virtax-gpud --bundle $(VGPU) --python "$(TORCH_PYTHON)"

test-graphics: $(BUILD)/khronos
	$(MAKE) -C graphics test

-include $(shell find $(BUILD)/obj -name '*.d' 2>/dev/null)

# Static initramfs helper, staged only by the local GPU profile.
$(BUILD)/virtax-gpu-owner: $(BUILD)/obj/guest/owner.o
	$(CXX) -static -pthread -s $< -o $@

.PHONY: test-graphs test-torch-graphs
test-graphs: host $(BUILD)/tests/graphs $(BUILD)/tests/torch_abi
	VGPU_TEST_MIB=1024 $(BACKEND) $(BUILD)/tests/graphs
	VGPU_TEST_MIB=1024 $(BACKEND) $(BUILD)/tests/torch_abi

$(BUILD)/bin/virtax-gpu-run: guest-install/virtax-gpu-run
	install -Dm755 $< $@

test-torch-graphs: host $(LIB)/libcublasLt.so.13 $(BUILD)/bin/virtax-gpu-run
	VGPU_TEST_MIB=1024 $(BACKEND) $(BUILD)/bin/virtax-gpu-run --torch "$(TORCH_PYTHON)" -B tests/torch_graphs.py
