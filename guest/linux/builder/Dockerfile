# The system the guest kernel is configured and built on, so that the same
# source gives the same image on any builder (guest/linux/build, and the sums it
# pins in guest/linux/sums): an Ubuntu image fixed by its digest (that of
# guest/init/builder), and the compilers, the binutils and the tools the
# kernel's build runs taken from the Ubuntu archive as it was at one moment
# (snapshot.ubuntu.com). Its own architecture's: an amd64 builder runs the
# snapshot's gcc for x86-64 and its aarch64 cross compiler for arm64, an arm64
# builder the snapshot's own gcc, the same version, which names itself
# aarch64-linux-gnu-gcc in both. The cross compiler comes with the arm64 C
# library, as a native one does: the kernel's configuration keeps whether its
# compiler can link a program (CONFIG_CC_CAN_LINK). Changing anything here
# changes the guest's kernel.
FROM ubuntu@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391
ARG snapshot=20261201T000000Z
# Its packages from the snapshot alone, by its address, the arm64 variant's too
# (apt's --snapshot would take those from the ports archive's, which is not
# public): what the image's own archive gave to reach it over HTTPS (its
# certificates, and the TLS library under them) is taken back to the snapshot's.
RUN apt-get update -qq \
    && apt-get install -y -qq --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* /etc/apt/sources.list.d/ubuntu.sources \
    && printf 'deb https://snapshot.ubuntu.com/ubuntu/%s %s main universe\n' \
        "$snapshot" noble "$snapshot" noble-updates "$snapshot" noble-security >/etc/apt/sources.list \
    && printf 'Package: *\nPin: origin snapshot.ubuntu.com\nPin-Priority: 1001\n' >/etc/apt/preferences.d/snapshot \
    && apt-get update -qq \
    && apt-get dist-upgrade -y -qq --allow-downgrades \
    && if [ "$(dpkg --print-architecture)" = arm64 ]; then compiler="gcc binutils"; \
        else compiler="gcc gcc-aarch64-linux-gnu binutils-aarch64-linux-gnu libc6-dev-arm64-cross"; fi \
    && apt-get install -y -qq --no-install-recommends $compiler \
        make bc bison flex perl python3 libc6-dev libssl-dev libelf-dev \
    && rm -rf /var/lib/apt/lists/*
