# ==============================================================================
# SporeFlow — 100% Pure Rust Co-Located Sidecar Accelerator (Fedora 45)
# 標準 Dockerfile（與 Containerfile 同步，讓 docker build . 免加 -f 直接可用）
# ==============================================================================
ARG BASE_IMAGE=registry.fedoraproject.org/fedora-minimal:45

FROM registry.fedoraproject.org/fedora:45 AS builder

RUN dnf install -y --setopt=install_weak_deps=False \
        rust \
        cargo \
        rust-std-static-wasm32-unknown-unknown \
        gcc \
        glibc-devel \
    && dnf clean all

WORKDIR /build
COPY Cargo.toml ./
COPY src ./src

RUN rustc --target wasm32-unknown-unknown -O --crate-type=cdylib src/wasm_frontend.rs -o src/sporeflow_client.wasm
RUN cargo build --release

FROM ${BASE_IMAGE}

LABEL org.opencontainers.image.title="SporeFlow"
LABEL org.opencontainers.image.description="Zero-copy pure-Rust local vector comparison engine (mprotect PROT_READ immutable pool, memory zeroization, :9090 binary TCP socket)"
LABEL org.opencontainers.image.source="https://github.com/exefncs2/sporeflow"
LABEL org.opencontainers.image.licenses="LicenseRef-Proprietary"

COPY --from=builder /build/target/release/sporeflow /usr/local/bin/sporeflow

EXPOSE 8080 9090

ENTRYPOINT ["/usr/local/bin/sporeflow"]

LABEL app.owner="felix"
LABEL app.project="sporeflow"
LABEL app.role="shared-infra"
LABEL app.retention="keep"
