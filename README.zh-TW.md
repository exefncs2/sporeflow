# SporeFlow（繁體中文說明）

**純 Rust 撰寫的本機高速向量比對 Sidecar 引擎（零複製二進位通訊 · 防竄改唯讀記憶體 · 敏感記憶體自動清零）**

[English](./README.md) | [繁體中文](./README.zh-TW.md) | [貢獻指南](./CONTRIBUTING.md) | [AI / Agent 索引 (`llms.txt`)](./llms.txt) | [SporeVault（儲存庫）](https://github.com/exefncs2/sporevault) | [SporeGuard（日誌巡檢）](https://github.com/exefncs2/sporeguard) | [SporeDesk（P2P 遠端中樞）](https://github.com/exefncs2/sporedesk)

![SporeFlow Web Studio](./docs/sporeflow-preview.png)

---

## 一、這是什麼？解決什麼問題？（專案背景與演進）

在同一台機器（或同一個 Docker / Podman Compose 網路）內呼叫向量檢索服務時，傳統架構往往把大量 CPU 時間浪費在 **「JSON 文字解析 ＋ 逐筆記憶體複製 ＋ HTTP 表頭封裝」** 上。

**SporeFlow** 是一個純 Rust 實作的輕量本機向量比對引擎，專注解決兩件事：
1. **省去本機序列化損耗**：提供零 HTTP 負擔的純二進位 TCP 直連埠（`:9090`），直接傳送固定長度的浮點數二進位封包，將微批次向量比對延遲壓進微秒（`µs`）等級。
2. **強化記憶體安全邊界（Memory Safety & Data Hygiene）**：
   - **防竄改唯讀記憶體池（Immutable Memory Pool）**：向量資料寫入共享記憶體後，立即呼叫作業系統 `mprotect(PROT_READ)` 從硬體層鎖死為唯讀，防止執行期間因程式錯誤或溢位遭到竄改。
   - **敏感暫存區即時清零（Memory Zeroization）**：每次檢索運算結束後，立即將工作暫存區覆寫為 `0x00`，避免敏感查詢特徵殘留於記憶體（RAM）中。
   - **異常通道自動降權與熔斷（Adaptive Channel Routing）**：內建多通道動態權重路由，當單一通道延遲異常升高時自動降權隔離。

### 版本演進紀錄
1. **v0.1（固定記憶體槽位與唯讀向量池）**：建立 16 KB 對齊的固定工作槽位與大頁（HugePages）唯讀向量池（`mprotect(PROT_READ)`），並實作 Linux `/dev/kvm` 硬體探測與一般 User-Space 自動降級機制（讓 Windows / macOS Docker 環境也能直接執行）。
2. **v0.2（三種批次比對拓撲與動態路由）**：實作並行廣播（Parallel）、三層門檻剪枝管線（Pipeline）與 `8×8` 微批次矩陣掃描（Matrix，單次攤提 6 筆查詢），並加入多通道動態權重隔離。
3. **v0.3（雙頁面對照介面與二進位直連埠）**：新增 HTTP 管理埠（`:8080`）與純二進位直連埠（`tcp://127.0.0.1:9090`），內建網頁效能對照工作台。
4. **v0.4 ~ v1.0.1（純 Rust Wasm 前端與跨平台 Docker 封裝）**：將瀏覽器端切塊邏輯編譯為 `1.3 KB` 零外部套件的 `#![no_std]` Rust WebAssembly，擴充向量池預設上限至 `250,000` 筆，並提供標準 `Dockerfile` 與 `compose.yaml` 支援 Windows / macOS / Linux 容器化啟動。

---

## 二、實際實作內容、資安設計與適用限制

### 1. 資安與系統機制對照表（白話說明）

| 資安／工程機制 | 實際系統實作方式 | 程式碼對應名稱（內部命名） |
| :--- | :--- | :--- |
| **防竄改唯讀向量池** | 載入向量並完成 L2 正規化後，呼叫 `libc::mprotect(..., PROT_READ)` 將記憶體頁鎖為硬體唯讀。 | `SharedReadOnlyVectorPool` |
| **工作暫存區清零** | 每次請求算完立刻將已使用的暫存區段覆寫為 `0x00`（Matrix 模式實測耗時約 `11–13 µs`）。 | `CellSlotArena`（選擇性清零） |
| **異常通道自動降權** | 追蹤 1～16 條邏輯通道延遲與命中狀態，超時或異常時自動扣減權重並導流至健康通道。 | `PheromoneRoutingTable` |
| **最小化第三方供應鏈** | `Cargo.toml` 僅依賴 `libc`、`kvm-ioctls`、`kvm-bindings` 三個底層套件；預設僅綁定 `127.0.0.1`。 | 無大型 Web / ORM 框架依賴 |

### 2. 檔案結構對照

| 檔案路徑 | 實際職責 |
| :--- | :--- |
| [src/config.rs](./src/config.rs) | 定義記憶體頁對齊常數、向量池容量上限（`250,000` 筆）、`:8080` 與 `:9090` 埠號及執行模式列舉。 |
| [src/core.rs](./src/core.rs) | 實作唯讀大頁向量池（`MAP_HUGETLB` 失敗自動退回 `MADV_HUGEPAGE`）、FNV-1a N-gram 輕量文字特徵切塊、工作槽位 `0x00` 清零、多通道動態權重路由與三種比對引擎。 |
| [src/wasm_frontend.rs](./src/wasm_frontend.rs) | `#![no_std]` Rust WebAssembly 前端模組（`1.3 KB`），在瀏覽器端直接將輸入文字打包為 `3,072 Bytes` 二進位查詢封包。 |
| [src/main.rs](./src/main.rs) | `:8080` HTTP API 與雙頁面監控介面、`:9090` 純二進位 TCP 伺服器，以及 `--rust-client` 本機基準測試工具。 |
| [Dockerfile](./Dockerfile) / [Containerfile](./Containerfile) | Fedora 45 多階段容器建置檔（同時相容 Docker 與 Podman，主機免安裝 Rust）。 |
| [compose.yaml](./compose.yaml) | 本機 `127.0.0.1` 安全綁定的一鍵啟動設定檔。 |

### 3. 本機實測數據（Intel i5-6500 4C4T · Fedora 45 / Podman）

- **反序列化開銷對比（6 筆 128 維 `f32`）**：傳統 JSON 解析 `35.6 µs` vs 固定長度二進位直接讀取 `38.2 ns`（約快 930 倍）。
- **`:9090` 本機二進位 TCP 往返開銷**：單次微批次約 `~57 µs`（佔整體掃描時間 `< 2.2%`）。
- **端對端微批次比對加速**：掃描 10 萬筆 128 維向量池時，微批次矩陣模式均攤約 `2,500–2,650 µs/筆`，對比傳統「JSON 解析＋逐筆堆積記憶體複製」（`10,900–12,800 µs/筆`）實測快 **4.1～4.8 倍**。

### 4. 誠實的適用邊界與目前限制

- **適合場景**：**同機 Sidecar 容器架構**（`127.0.0.1:9090` 或同一個 Docker Compose 內部網路），做為本機日誌比對（如搭配 SporeGuard）或個人知識庫快篩（搭配 SporeVault）。
- **不適合場景**：跨公網遠端 API 呼叫（廣域網路數十毫秒的延遲會抵銷本機零複製省下的微秒級優勢），或需要完整 SQL 關聯查詢的場景。
- **跨作業系統支援**：透過 Docker Desktop（Windows / macOS）或原生 Docker / Podman（Linux）皆可直接運行；在無 `/dev/kvm` 的環境會自動切換為一般 User-Space 記憶體池模式，核心向量比對功能完全一致。

<details>
<summary><b>底層二進位封包與記憶體配置規格（點擊展開）</b></summary>

- **單一工作槽位（16 KB，4KB 頁對齊）**：
  - `0x0000..0x0FFF`（4 KB）：預留執行碼區段
  - `0x1000..0x1FFF`（4 KB）：輸入緩衝區（單次接收 6 筆 × 128 維 `f32` = `3,072 Bytes` Little-Endian）
  - `0x2000..0x2FFF`（4 KB）：輸出緩衝區
  - `0x3000..0x303F`（64 B）：Cache-line 對齊狀態感測區
- **`:9090` TCP 回應封包（固定 `56 Bytes` Little-Endian）**：
  - `0..24`：6 筆最佳命中向量 ID（`6 × u32`）
  - `24..48`：6 筆餘弦相似度分數（`6 × f32`）
  - `48..52`：核心比對耗時（`f32`，單位 `µs`）
  - `52..56`：記憶體清零耗時（`f32`，單位 `µs`）

</details>

---

## 三、正式安裝與使用方式（Docker / Podman 跨平台通用）

### 1. 直接拉取公開映像檔啟動（Windows / macOS / Linux 免裝 Rust）

```bash
# 一般通用啟動（Windows / macOS Docker Desktop 或任何 Linux 主機，僅綁定本機 127.0.0.1）
docker run --rm -it -p 127.0.0.1:8080:8080 -p 127.0.0.1:9090:9090 ghcr.io/exefncs2/sporeflow:latest --web

# Linux 主機（額外掛載 /dev/kvm 啟用硬體探測）
docker run --rm -it --device /dev/kvm -p 127.0.0.1:8080:8080 -p 127.0.0.1:9090:9090 ghcr.io/exefncs2/sporeflow:latest --web
```

或使用 [compose.yaml](./compose.yaml) 背景常駐啟動：

```bash
docker compose up -d
```

啟動後用瀏覽器開啟 **`http://localhost:8080`** 即可操作網頁工作台與效能對照頁。

### 2. 執行內建純 Rust 基準實測

```bash
docker exec -it sporeflow sporeflow --rust-client
```

### 3. 從原始碼建置容器映像檔

```bash
# Docker 與 Podman 皆可直接執行
docker build -t sporeflow:local .
```

授權條款：MIT License（`SPDX-License-Identifier: MIT`）。

---
**All Rights Reserved** — 個人自用與展示專案（未授權商業使用、修改或再散佈，不接受外部 PR 或維護請求）。
