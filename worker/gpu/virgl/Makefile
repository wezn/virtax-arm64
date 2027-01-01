CXX ?= g++
BUILD ?= .build
DEPS ?= $(BUILD)/deps
ARCH := $(shell dpkg-architecture -qDEB_HOST_MULTIARCH 2>/dev/null || echo aarch64-linux-gnu)
VIRGL = $(DEPS)/usr/lib/$(ARCH)/libvirglrenderer.so.1
CPPFLAGS += -I$(DEPS)/usr/include
CXXFLAGS ?= -O2 -g
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -pthread
LDLIBS = $(VIRGL) -l:libEGL.so.1 -lcrypto -pthread
SOURCES = main.cpp device.cpp checkpoint.cpp display.cpp layout.cpp scanout.cpp
HEADERS = device.hpp display.hpp journal.hpp layout.hpp memory.hpp picture.hpp scanout.hpp stream.hpp formats.inc \
	../wire.hpp ../host/checkpoint.hpp

.PHONY: all deps install clean
all: $(BUILD)/virtax-virgl $(BUILD)/libvirglrenderer.so.1

# Download and extract Ubuntu packages. No installation and no root.
deps: $(DEPS)/.stamp
# Piglit unpacks to about 2 GiB.
piglit-deps: $(BUILD)/piglit/.stamp
$(BUILD)/piglit/.stamp:
	mkdir -p $(BUILD)/piglit
	cd $(BUILD)/piglit && apt-get download piglit libwaffle-1-0 && \
		for p in *.deb; do dpkg-deb -x "$$p" . && rm "$$p"; done
	touch $@
$(DEPS)/.stamp:
	mkdir -p $(DEPS)
	cd $(DEPS) && apt-get download libvirglrenderer1 libvirglrenderer-dev libegl-dev libgl-dev && \
		for p in *.deb; do dpkg-deb -x "$$p" .; done
	touch $@
$(VIRGL): | $(DEPS)/.stamp

$(BUILD)/%.o: %.cpp $(HEADERS) | $(DEPS)/.stamp
	@mkdir -p $(BUILD)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -c $< -o $@
$(BUILD)/virtax-virgl: $(SOURCES:%.cpp=$(BUILD)/%.o) $(VIRGL)
	$(CXX) $(CXXFLAGS) $(LDFLAGS) $(filter %.o,$^) -o $@ -Wl,-rpath,'$$ORIGIN' $(LDLIBS)
$(BUILD)/libvirglrenderer.so.1: $(VIRGL)
	cp -L $< $@

install: all
	@test -n "$(DESTDIR)" || { echo "Set DESTDIR to the flat bin directory." >&2; exit 2; }
	@! ldd $(BUILD)/virtax-virgl | grep "not found" || \
		{ echo "Install the missing runtime libraries first." >&2; exit 1; }
	mkdir -p $(DESTDIR)
	install -m700 $(BUILD)/virtax-virgl $(DESTDIR)/virtax-virgl
	install -m600 $(BUILD)/libvirglrenderer.so.1 $(DESTDIR)/libvirglrenderer.so.1
	install -m600 $(DEPS)/usr/share/doc/libvirglrenderer1/copyright \
		$(DESTDIR)/libvirglrenderer.copyright

$(BUILD)/tests/%: tests/%.cpp $(BUILD)/layout.o tests/guest.hpp $(HEADERS)
	@mkdir -p $(BUILD)/tests
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $< $(BUILD)/layout.o -o $@ -l:libEGL.so.1 -l:libGL.so.1 -lcrypto

# A Unix socket path must fit in 108 bytes, so the tests work under /tmp.
FRAMES ?= 60
SCENE = $(BUILD)/tests/scene
EVERY ?= 7
.PHONY: test test-protocol test-checkpoint test-display test-scene test-replay test-install
test: test-protocol test-checkpoint test-display test-scene test-replay test-install
test-protocol test-checkpoint test-display: test-%: $(BUILD)/tests/% all
	d=$$(mktemp -d) && trap 'rm -rf "$$d"' EXIT && $< $(BUILD)/virtax-virgl "$$d"
# The same application on NVIDIA's driver and on Mesa's virgl driver. Mesa
# rewrites the shaders, which moves some results by a rounding step.
$(BUILD)/native.rgba: $(SCENE) Makefile
	$(SCENE) $(FRAMES) > $@
test-scene: $(SCENE) $(BUILD)/tests/bridge $(BUILD)/native.rgba all
	d=$$(mktemp -d) && trap 'rm -rf "$$d"' EXIT && \
		$(BUILD)/tests/bridge $(BUILD)/virtax-virgl "$$d" 0 $(SCENE) $(FRAMES) > $(BUILD)/virgl.rgba
	$(SCENE) compare $(BUILD)/native.rgba $(BUILD)/virgl.rgba 8
# Restored after every few frames, not a single bit may change.
test-replay: test-scene
	d=$$(mktemp -d) && trap 'rm -rf "$$d"' EXIT && \
		$(BUILD)/tests/bridge $(BUILD)/virtax-virgl "$$d" $(EVERY) $(SCENE) $(FRAMES) > $(BUILD)/replay.rgba
	cmp $(BUILD)/virgl.rgba $(BUILD)/replay.rgba
test-install: $(BUILD)/tests/protocol
	d=$$(mktemp -d) && trap 'rm -rf "$$d"' EXIT && $(MAKE) --no-print-directory install DESTDIR="$$d/bin" && \
		ldd "$$d/bin/virtax-virgl" | grep "$$d/bin/libvirglrenderer.so.1" && \
		$< "$$d/bin/virtax-virgl" "$$d/vm" 2> /dev/null

# Every PIGLIT_STEP-th shader test, and the programs for two repaired features.
PIGLIT_STEP ?= 60
PIGLIT_JOBS ?= 4
PIGLIT = $(BUILD)/piglit/usr/lib/$(ARCH)/piglit
.PHONY: piglit-deps test-piglit
test-piglit: piglit-deps $(BUILD)/tests/bridge all
	cd $(PIGLIT) && { \
		find tests/spec generated_tests/spec -name '*.shader_test' | sort | \
			awk 'NR % $(PIGLIT_STEP) == 1 { print "bin/shader_runner " $$0 }'; \
		ls -d bin/*prim*restart* bin/arb_separate_shader_object-* | grep -v gles; \
	} > $(abspath $(BUILD))/piglit.list
	sh tests/piglit.sh $(BUILD) $(BUILD)/piglit.list $(PIGLIT_JOBS)

clean:
	rm -rf $(BUILD)

# Private Venus development tools. Never linked into the default OpenGL helper.
VENUS = $(BUILD)/venus-lab
.PHONY: venus-deps venus-info
venus-deps: $(VENUS)/.ready
$(VENUS)/.ready: venus/build.sh
	bash $< $(VENUS)
	touch $@
venus-info: venus-deps
	bash venus/run.sh $(VENUS) $(VENUS)/usr/bin/vulkaninfo --summary

.PHONY: test-venus
$(VENUS)/%.h: venus/triangle.% $(VENUS)/.ready
	$(VENUS)/usr/bin/glslangValidator -V --vn $* -o $@ $<
$(VENUS)/verify.h: venus/verify.frag $(VENUS)/.ready
	$(VENUS)/usr/bin/glslangValidator -V --vn verify -o $@ $<
$(VENUS)/triangle: venus/triangle.c $(VENUS)/vert.h $(VENUS)/frag.h $(VENUS)/verify.h
	$(CC) -std=c11 -Wall -Wextra -Werror -I$(VENUS)/usr/include -I$(VENUS) $< -l:libvulkan.so.1 -o $@
test-venus: $(VENUS)/triangle
	bash venus/run.sh $(VENUS) $<

.PHONY: venus-guest test-venus-vm
VMM ?= ../../../target/debug/virtax-vmm
HOSTMEM_MIB ?= 1024
venus-guest: $(VENUS)/triangle $(VENUS)/guest/libvulkan_virtio.so
$(VENUS)/guest/libvulkan_virtio.so: venus/guest.sh
	bash $< $(VENUS)/guest
test-venus-vm: venus-guest
	python3 -B ../tests/test_venus_vm.py
	python3 ../tests/venus_vm.py --build "$(VENUS)" --vmm "$(VMM)" --hostmem-mib "$(HOSTMEM_MIB)"
