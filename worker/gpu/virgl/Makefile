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
HEADERS = device.hpp display.hpp journal.hpp layout.hpp memory.hpp scanout.hpp stream.hpp formats.inc \
	../wire.hpp ../host/checkpoint.hpp

.PHONY: all deps install clean
all: $(BUILD)/virtax-virgl $(BUILD)/libvirglrenderer.so.1

# Download and extract Ubuntu packages. No installation and no root.
deps: $(DEPS)/.stamp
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

clean:
	rm -rf $(BUILD)
