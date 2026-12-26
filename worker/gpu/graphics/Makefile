CXX ?= g++
BUILD ?= .build
CPPFLAGS += -I$(BUILD)/deps/usr/include
CXXFLAGS ?= -O2 -g
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -fPIC -pthread
HOST_LIBS = -lEGL -l:libGLESv2.so.2 -lcrypto -pthread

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
