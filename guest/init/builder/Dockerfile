# The system the guest's init is built and linked on, so that the same source
# gives the same bytes on any builder: an Ubuntu image fixed by its digest, and
# the compiler, linker and C library taken from the Ubuntu archive as it was at
# one moment (snapshot.ubuntu.com). The C library's files beside init in the
# guest come from here too. Changing anything here changes the guest's files.
FROM ubuntu@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391
ARG snapshot=20261201T000000Z
# The arm64 variant takes its packages from the same snapshot by its address:
# apt's --snapshot would take them from the ports archive's, which is not public.
RUN apt-get update -qq \
    && apt-get install -y -qq --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && if [ "$(dpkg --print-architecture)" = arm64 ]; then \
        rm -f /etc/apt/sources.list.d/ubuntu.sources \
        && printf 'deb https://snapshot.ubuntu.com/ubuntu/%s %s main universe\n' \
            "$snapshot" noble "$snapshot" noble-updates "$snapshot" noble-security >/etc/apt/sources.list \
        && apt-get update -qq \
        && apt-get install -y -qq --no-install-recommends gcc libc6-dev; \
    else \
        apt-get update -qq --snapshot "$snapshot" \
        && apt-get install -y -qq --no-install-recommends --snapshot "$snapshot" gcc libc6-dev; \
    fi \
    && rm -rf /var/lib/apt/lists/*
