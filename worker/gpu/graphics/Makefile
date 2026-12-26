CXX ?= g++
BUILD ?= .build
CPPFLAGS += -I$(BUILD)/deps/usr/include
CXXFLAGS ?= -O2 -g
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -fPIC -pthread
NATIVE_LIBS = -l:libEGL.so.1 -l:libGLESv2.so.2
HOST_LIBS = $(NATIVE_LIBS) -lcrypto -pthread

.PHONY: all headers clean
all: $(BUILD)/host.o guest

# Ubuntu/Debian, only if the Khronos headers are missing. No install or sudo.
headers: | $(BUILD)
	mkdir -p $(BUILD)/deps
	cd $(BUILD)/deps && apt-get download libgles-dev libegl-dev libgl-dev && \
		for p in libgles-dev_*.deb libegl-dev_*.deb libgl-dev_*.deb; do dpkg-deb -x "$$p" .; done

$(BUILD):
	mkdir -p $@
$(BUILD)/host.o: host.cpp host.hpp commands.hpp scalars.inc ../wire.hpp ../host/checkpoint.hpp | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
clean:
	rm -rf $(BUILD)

$(BUILD)/test-host: tests/host.cpp $(BUILD)/host.o
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $^ -o $@ $(HOST_LIBS)
.PHONY: test-host
test-host: $(BUILD)/test-host
	$(BUILD)/test-host $(BUILD)/host.point

# The guest's driver must provide vxGpuCall. The native libcuda SONAME can be
# used at build time when the guest driver is built in a separate tree.
CUDA_LIBS ?= -Wl,--no-as-needed -l:libcuda.so.1 -Wl,--as-needed
GUEST = $(BUILD)/guest
.PHONY: guest
guest: $(GUEST)/libEGL.so.1 $(GUEST)/libGLESv2.so.2
$(GUEST):
	mkdir -p $@
$(GUEST)/libGLESv2.so.2: guest.cpp guest.hpp commands.hpp scalars.inc ../wire.hpp gles.map | $(GUEST)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -shared -Wl,-soname,libGLESv2.so.2 -Wl,--version-script=gles.map \
		$< -o $@ $(CUDA_LIBS)
$(GUEST)/libEGL.so.1: egl.cpp procedures.inc guest.hpp commands.hpp scalars.inc ../wire.hpp egl.map $(GUEST)/libGLESv2.so.2
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -shared -Wl,-soname,libEGL.so.1 -Wl,--version-script=egl.map \
		$< -o $@ -L$(GUEST) -l:libGLESv2.so.2

.PHONY: harness
harness: guest $(BUILD)/run $(BUILD)/test/libcuda.so.1
$(BUILD)/test/libcuda.so.1: tests/transport.cpp ../wire.hpp | $(BUILD)
	mkdir -p $(BUILD)/test
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -shared -Wl,-soname,libcuda.so.1 $< -o $@
$(BUILD)/run: tests/run.cpp $(BUILD)/host.o
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $^ -o $@ $(HOST_LIBS)

.PHONY: piglit-deps test-piglit
piglit-deps: | $(BUILD)
	mkdir -p $(BUILD)/deps
	cd $(BUILD)/deps && apt-get download piglit libwaffle-1-0 && \
		for p in piglit_*.deb libwaffle-1-0_*.deb; do dpkg-deb -x "$$p" .; done
test-piglit: harness
	sh tests/piglit.sh $(BUILD)

DEMO_FRAMES ?= 5
REPLAY_EVERY ?= 1
.PHONY: demo test-demo
demo: $(BUILD)/orrery
$(BUILD)/orrery: examples/orrery.cpp examples/pbuffer.hpp | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $< -o $@ $(NATIVE_LIBS)
test-demo: demo harness
	$(BUILD)/orrery - $(DEMO_FRAMES) > $(BUILD)/native.rgba
	VX_TEST_REPLAY_EVERY=$(REPLAY_EVERY) $(BUILD)/run $(BUILD) replay \
		$(BUILD)/orrery - $(DEMO_FRAMES) > $(BUILD)/guest.rgba
	cmp $(BUILD)/native.rgba $(BUILD)/guest.rgba
	test "$$(wc -c < $(BUILD)/guest.rgba)" -eq $$((960 * 640 * 4 * $(DEMO_FRAMES)))

.PHONY: preview
preview: demo harness
	bash -o pipefail -c 'VX_TEST_REPLAY_EVERY=60 $(BUILD)/run $(BUILD) replay $(BUILD)/orrery - 180 | \
		ffmpeg -v error -y -f rawvideo -pix_fmt rgba -s 960x640 -r 30 -i pipe:0 \
		-vf vflip -c:v libx264 -preset fast -threads 4 -crf 16 -pix_fmt yuv420p \
		-movflags +faststart $(BUILD)/orrery.mp4'

.PHONY: test-state
$(BUILD)/state: tests/state.cpp examples/pbuffer.hpp | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $< -o $@ $(NATIVE_LIBS)
test-state: $(BUILD)/state harness
	$(BUILD)/state > $(BUILD)/native-state.bin
	$(BUILD)/run $(BUILD) replay $(BUILD)/state > $(BUILD)/guest-state.bin
	cmp $(BUILD)/native-state.bin $(BUILD)/guest-state.bin

CUDA_HOME ?= /usr/local/cuda
.PHONY: test-cuda
$(BUILD)/cuda: tests/cuda.cpp $(BUILD)/host.o
	$(CXX) $(CPPFLAGS) -I$(CUDA_HOME)/include $(CXXFLAGS) $^ -o $@ $(HOST_LIBS) -l:libcuda.so.1
test-cuda: $(BUILD)/cuda
	$(BUILD)/cuda $(BUILD)/cuda.point

.PHONY: test-transfers
$(BUILD)/transfers: tests/transfers.cpp examples/pbuffer.hpp | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $< -o $@ $(NATIVE_LIBS)
test-transfers: $(BUILD)/transfers harness
	$(BUILD)/transfers
	$(BUILD)/run $(BUILD) replay $(BUILD)/transfers

.PHONY: test-egl
$(BUILD)/egl: tests/egl.cpp procedures.inc | $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $< -o $@ -ldl
test-egl: $(BUILD)/egl harness
	env -u VX_TEST_FD LD_LIBRARY_PATH=$(GUEST):$(BUILD)/test $(BUILD)/egl offline
	$(BUILD)/run $(BUILD) replay $(BUILD)/egl

.PHONY: test-piglit-parity
test-piglit-parity: harness
	sh tests/piglit.sh $(BUILD) parity

.PHONY: test test-all
test: test-host test-egl test-state test-transfers test-demo
test-all: test test-cuda test-piglit test-piglit-parity
