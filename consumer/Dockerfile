# consumer/Dockerfile
# Build from the repo root: docker build -f consumer/Dockerfile .

FROM debian:bookworm-slim AS build

RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential \
      cmake \
      pkg-config \
      librdkafka-dev \
      libssl-dev \
      libsasl2-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY CMakeLists.txt ./
COPY include/ include/
COPY producer/ producer/
COPY consumer/ consumer/

# Bench and tests are not part of the runtime image.
RUN cmake -S . -B build \
      -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_INSTALL_PREFIX=/out \
      -DDLP_BUILD_BENCH=OFF \
      -DDLP_BUILD_TESTS=OFF \
    && cmake --build build -j "$(nproc)" --target dlp_consumer \
    && cmake --install build --component Unspecified

FROM debian:bookworm-slim AS runtime

# Runtime needs the shared libs only, not the -dev headers or a toolchain.
RUN apt-get update && apt-get install -y --no-install-recommends \
      librdkafka++1 \
      librdkafka1 \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Fixed uid so a PodSecurityContext runAsUser lines up with the image.
RUN groupadd --system --gid 10001 dlp \
    && useradd --system --uid 10001 --gid dlp --no-create-home --shell /usr/sbin/nologin dlp

COPY --from=build /out/bin/dlp-consumer /usr/local/bin/dlp-consumer

USER 10001:10001
WORKDIR /

# Probes and the metrics scrape.
EXPOSE 8080

# No CMD args carrying brokers or creds: those arrive as env from the Secret.
ENTRYPOINT ["/usr/local/bin/dlp-consumer"]
