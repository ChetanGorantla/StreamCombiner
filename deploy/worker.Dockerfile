# The StreamCombiner worker, for the compose `app` profile (workers the
# dashboard can kill, freeze and drain). Build from the repository root:
#   docker build -f deploy/worker.Dockerfile -t streamcombiner-worker .
# The dependency layer depends only on joiner/vcpkg.json and the triplets,
# so code changes rebuild just the worker.
FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential cmake ninja-build git curl zip unzip tar pkg-config \
      python3 ca-certificates autoconf automake autoconf-archive libtool \
      linux-libc-dev bison flex \
    && rm -rf /var/lib/apt/lists/*
ENV VCPKG_ROOT=/opt/vcpkg VCPKG_FORCE_SYSTEM_BINARIES=1
COPY joiner/vcpkg.json /src/joiner/vcpkg.json
RUN git clone https://github.com/microsoft/vcpkg "$VCPKG_ROOT" \
    && git -C "$VCPKG_ROOT" checkout "$(sed -n 's/.*"builtin-baseline": *"\([0-9a-f]*\)".*/\1/p' /src/joiner/vcpkg.json)" \
    && "$VCPKG_ROOT/bootstrap-vcpkg.sh" -disableMetrics
COPY joiner/triplets /src/joiner/triplets
RUN triplet="$([ "$(uname -m)" = aarch64 ] && echo arm64-linux-release || echo x64-linux-release)" \
    && "$VCPKG_ROOT/vcpkg" install --x-manifest-root=/src/joiner \
         --x-install-root=/opt/vcpkg_installed --overlay-triplets=/src/joiner/triplets \
         --triplet="$triplet" --host-triplet="$triplet" --x-feature=io \
    && echo "$triplet" > /opt/triplet
COPY proto /src/proto
COPY joiner /src/joiner
RUN cmake -S /src/joiner -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSC_WITH_IO=ON \
      -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
      -DVCPKG_MANIFEST_INSTALL=OFF -DVCPKG_INSTALLED_DIR=/opt/vcpkg_installed \
      -DVCPKG_OVERLAY_TRIPLETS=/src/joiner/triplets -DVCPKG_TARGET_TRIPLET="$(cat /opt/triplet)" \
      -DVCPKG_HOST_TRIPLET="$(cat /opt/triplet)" \
    && cmake --build /build --target streamcombiner-worker

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /build/streamcombiner-worker /usr/local/bin/streamcombiner-worker
ENTRYPOINT ["streamcombiner-worker"]
CMD ["--config", "/etc/streamcombiner/worker.json"]
