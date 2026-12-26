CXX ?= g++
BUILD ?= .build
CPPFLAGS += -I$(BUILD)/deps/usr/include
CXXFLAGS ?= -O2 -g
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -fPIC -pthread
HOST_LIBS = -lEGL -l:libGLESv2.so.2 -lcrypto -pthread

.PHONY: all headers clean
all: $(BUILD)/host.o

# Ubuntu/Debian, only if the Khronos headers are missing. No install or sudo.
headers: | $(BUILD)
	mkdir -p $(BUILD)/deps
	cd $(BUILD)/deps && apt-get download libgles-dev libegl-dev libgl-dev && \
		for p in *.deb; do dpkg-deb -x "$$p" .; done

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
