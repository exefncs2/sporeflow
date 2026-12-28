# SporeFlow

**Pure-Rust local vector comparison sidecar engine with zero-copy binary IPC, hardware read-only memory protection (`mprotect`), and deterministic memory zeroization.**

[English](./README.md) | [繁體中文](./README.zh-TW.md) | [Contributing](./CONTRIBUTING.md) | [AI / Agent Index (`llms.txt`)](./llms.txt) | [SporeVault (Storage)](https://github.com/exefncs2/sporevault) | [SporeGuard (Log IDS)](https://github.com/exefncs2/sporeguard) | [SporeDesk (P2P Remote)](https://github.com/exefncs2/sporedesk)

![SporeFlow Web Studio](./docs/sporeflow-preview.png)

---

## 1. Overview & Security Design

When two services run on the **same machine** (or inside the same Docker / Podman Compose network), traditional vector endpoints still burn significant CPU cycles on JSON text parsing, per-request heap allocations, and HTTP header serialization.

**SporeFlow** eliminates that local serialization bottleneck in pure Rust while enforcing strict memory hygiene:

- **Raw Binary TCP Socket (`tcp://127.0.0.1:9090`)**: Accepts fixed-size binary float frames (`3,072 Bytes` for a 6-query micro-batch or `512 Bytes` single query) and returns a `56-byte` binary result frame—bypassing HTTP and JSON overhead entirely.
- **Immutable Read-Only Vector Pool (`mprotect(PROT_READ)`)**: Once vectors are normalized and loaded into the shared HugePage-backed pool (`POST /v1/pool`), pages are locked read-only at the OS hardware level to prevent accidental or malicious in-memory mutation.
- **Deterministic Scratchpad Zeroization (`0x00`)**: Every active working buffer is explicitly wiped with `0x00` immediately after each query pass (`~11–13 µs`), preventing sensitive query vectors from lingering in RAM.
- **Adaptive Multi-Channel Circuit Breaking**: Built-in routing across 1–16 logical channels automatically penalizes and isolates degraded channels.
- **Minimal Supply-Chain Footprint**: Only 4 Rust source files and 3 low-level crates (`libc`, `kvm-ioctls`, `kvm-bindings`), plus an embedded `1.3 KB` `#![no_std]` WebAssembly UI (`:8080`) with zero JavaScript framework dependencies.

---

## 2. Architecture, Benchmarks & Honest Boundaries

### Codebase Map

| File | Responsibility |
| :--- | :--- |
| [src/config.rs](./src/config.rs) | Page-aligned buffer constants, pool capacity (`250,000` vectors), ports (`8080`, `9090`), and execution mode enums. |
| [src/core.rs](./src/core.rs) | `SharedReadOnlyVectorPool` (`MAP_HUGETLB`/`MADV_HUGEPAGE` + `mprotect(PROT_READ)`), FNV-1a N-gram lightweight text chunker, deterministic `0x00` buffer wipe, adaptive routing table, and Parallel / Pipeline / Matrix comparison engines. |
| [src/wasm_frontend.rs](./src/wasm_frontend.rs) | `#![no_std]` `wasm32-unknown-unknown` browser module (`1.3 KB`) packing input text directly into `3,072-byte` binary frames. |
| [src/main.rs](./src/main.rs) | `:8080` HTTP API & two-page Web Studio, `:9090` raw binary TCP server, and `--rust-client` benchmark runner. |
| [Dockerfile](./Dockerfile) / [Containerfile](./Containerfile) | Multi-stage Fedora 45 container build compatible with both `docker build` and `podman build`. |
| [compose.yaml](./compose.yaml) | Localhost-bound (`127.0.0.1`) Docker / Podman Compose configuration. |

### Measured Local Benchmarks (Intel i5-6500, 4C4T, Fedora 45)

| Stage / Workload | Measured Result | Notes |
| :--- | :--- | :--- |
| Deserialization (`6 × 128D f32`) | **JSON**: `35.6 µs` vs **Fixed Binary**: `38.2 ns` (~930× faster) | Pure wire-to-buffer overhead |
| `:9090` Local TCP Roundtrip | `~57 µs` per 6-query micro-batch (`< 2.2%` of scan time) | `TCP_NODELAY` on loopback / Compose bridge |
| End-to-End 6× Micro-Batch Scan (100k vectors) | `~2,500–2,650 µs/query` vs `~10,900–12,800 µs` JSON baseline (**4.1×–4.8× speedup**) | Full cosine scan over ~50 MB read-only pool |
| Scratchpad Memory Zeroization (`0x00`) | `~11–13 µs` (Matrix mode) | Verified `0x00` overwrite after every pass |

### Scope & Platform Compatibility

- **Best fit**: Same-host sidecar (`127.0.0.1:9090` or Docker Compose service network) paired with [SporeVault](https://github.com/exefncs2/sporevault) (persistent storage) and [SporeGuard](https://github.com/exefncs2/sporeguard) (Linux log anomaly detection).
- **Not designed for**: Public WAN API exposure (network RTT dominates microsecond serialization gains) or relational SQL workloads.
- **Cross-OS support**: Runs natively on Linux and seamlessly inside **Docker Desktop on Windows / macOS** (when `/dev/kvm` is absent, SporeFlow automatically uses its standard user-space memory arena).

---

## 3. Quick Start (Windows / macOS / Linux via Docker or Podman)

### 1. Run Prebuilt Container Image

```bash
# Cross-platform (Windows / macOS Docker Desktop or Linux, bound strictly to 127.0.0.1)
docker run --rm -it -p 127.0.0.1:8080:8080 -p 127.0.0.1:9090:9090 ghcr.io/exefncs2/sporeflow:latest --web

# Or start in background via Docker Compose
docker compose up -d
```

Open **`http://localhost:8080`** to inspect the Web Studio and live benchmark comparison.

### 2. Run Built-in Benchmark Client

```bash
docker exec -it sporeflow sporeflow --rust-client
```

### 3. Build Image Locally from Source

```bash
docker build -t sporeflow:local .
```

**All Rights Reserved** — 個人自用與展示專案（未授權商業使用、修改或再散佈，不接受外部 PR 或維護請求）。

## Disclaimer（免責聲明）

本專案依「現況（AS IS）」提供，不附帶任何明示或默示之擔保（包括但不限於適售性、特定用途適用性或無侵權保證）。任何因檢視、編譯、測試或使用本專案所導致之直接、間接、附帶或資料遺失等損害，作者概不承擔任何法律或賠償責任。
