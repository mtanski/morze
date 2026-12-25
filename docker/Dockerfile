# Runtime image for multi-node morze Docker clusters.
# Matches host Ubuntu 26.04 LTS (resolute) / glibc 2.43 so host-built
# release binaries (including lib_native.so for PyO3 morze._native and
# libmorze_ffi.so for C++ FFI) bind-mounted at /usr/local/bin run without
# rebuilding.
FROM ubuntu:26.04

RUN apt-get update && apt-get install -y --no-install-recommends \
        libisal2 \
        libibverbs1 \
        ibverbs-providers \
        rdma-core \
        python3 \
        python3-pytest \
        g++ \
        make \
        iproute2 \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /work
CMD ["/bin/sh"]
