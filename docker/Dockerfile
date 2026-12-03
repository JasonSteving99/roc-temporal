# roc-temporal builder image: Roc + roc-temporal, for building Linux worker binaries.
#
#   docker build -f docker/Dockerfile -t roc-temporal .
#   docker run --rm -v "$PWD/my-worker:/project" roc-temporal build /project -o /project/worker
#
# The `test` stage also runs the end-to-end suite against a Temporal dev server in the container:
#   docker build -f docker/Dockerfile --target test .

ARG ROC_VERSION=0.1.0

FROM rust:1.94-bookworm AS builder
ARG ROC_VERSION
ARG TARGETARCH
RUN apt-get update \
 && apt-get install -y --no-install-recommends binutils libprotobuf-dev protobuf-compiler python3 \
 && rm -rf /var/lib/apt/lists/*
RUN case "$TARGETARCH" in arm64) A=arm64 ;; amd64) A=x86_64 ;; *) echo "unsupported arch $TARGETARCH"; exit 1 ;; esac \
 && mkdir -p /opt/roc \
 && curl -fsSL "https://github.com/roc-lang/roc/releases/download/${ROC_VERSION}/roc-linux_${A}-${ROC_VERSION}.tar.gz" \
    | tar xz -C /opt/roc --strip-components=1 \
 && ln -s /opt/roc/roc /usr/local/bin/roc \
 && roc version
WORKDIR /opt/roc-temporal
COPY host host
COPY platform platform
COPY temporal temporal
# The CLI embeds the platforms, the temporal package and the starter project (examples/hello).
COPY examples examples
RUN cd host && cargo build --release \
 && mkdir -p /opt/roc-temporal/bin \
 && cp target/release/roc-temporal target/release/libroc_temporal_worker.a /opt/roc-temporal/bin/ \
 && rm -rf target
ENV PATH="/opt/roc-temporal/bin:${PATH}"
ENTRYPOINT ["roc-temporal"]

FROM builder AS test
ARG TARGETARCH
RUN curl -fsSL "https://temporal.download/cli/archive/latest?platform=linux&arch=${TARGETARCH}" \
    | tar xz -C /usr/local/bin temporal \
 && temporal --version
COPY tests tests
ENV ROC_TEMPORAL=/opt/roc-temporal/bin/roc-temporal
RUN ./tests/e2e.sh
