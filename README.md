# waking-agents：讓 AI 在檔案與事件發生時主動醒來接手

[![CI](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml/badge.svg)](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/AcaiHi/waking-agents)](https://github.com/AcaiHi/waking-agents/releases)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](src/go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**繁體中文** | [English](README.en.md)

跟 AI 協作時，很多時候你不是在「等時間到」，而是在「等某件事發生」：實驗目錄寫出新報表、GitHub 有人開 PR 或 CI 炸掉、GCS Bucket 進了新資料、Discord 頻道有人 tag 機器人，或是訓練腳本跑完想主動推一筆事件叫醒剛剛那個對話。

如果只開一個背景 `watch`，電腦或 IDE 重啟就沒了，也不能跨 session 叫醒別人；Antigravity 內建的 `/automation` 雖然常駐，但只管 cron 時間排程，不管事件驅動。

`waking-agents` 把這塊拼圖補齊，並恪守 Unix 哲學「只做好一件事」：**單一零膨脹 Go 核心（`wake`）＋ 常駐 Sidecar（`Agent Wakeup`）**，專注扮演本機「事件喚醒路由器（Event -> Match / Dedupe / Cooldown -> Wake Agent）」。主程式支援 **本機檔案（`fs`）**、**受保護本機與管線推流（`wake emit` / `wake emit --stdin`）** 與 **Loopback Webhook Gateway** 三種平台無關原語；外部平台（GitHub、GCS、Discord 等）的認證與抓取完全交給現成 CLI（`gh`、`gcloud`）或外部腳本 pipe 進來，絕不在主程式內建第三方客戶端或託管帳密。

**目錄**：[它能幫你做什麼](#它能幫你做什麼) · [三種平台無關事件入口](#三種平台無關事件入口) · [外部事件接入食譜（Cookbook）](docs/producers.md) · [它怎麼運作](#它怎麼運作事件匯流排與安全邊界) · [實戰演化與實測數據](#實戰演化與實測數據) · [進階：自己跑 CLI](#進階自己跑-cli) · [常見問題](#常見問題) · [檔案結構](#檔案結構) · [安裝與升級](#安裝與升級) · [版本演進](CHANGELOG.md)

---

## 它能幫你做什麼

| 你想做的事 | 直接這樣跟 Agent 說 |
|---|---|
| 本機資料夾有新檔案就醒來 | 「幫我盯著 `./downloads/papers`，有新的 PDF 進來就叫醒這個 session 幫我做重點摘要」 |
| 用現成 CLI 或腳本串接外部世界 | 「用專案自己的 `gcloud` / `gh` 腳本盯著 bucket 或 PR，透過 `wake emit --stdin` 喚醒這個 session」 |
| 腳本跑完主動推事件叫醒 | 「我設一條 `custom` 規則，訓練腳本跑完透過 `wake emit` 送 `build.done` 就開新對話彙整」 |
| 接收本機驗證過的 Webhook | 「幫這條規則開一個 Loopback Webhook，強制檢查 Bearer Token 與 HMAC-SHA256 簽章，用 `X-Event-Type` 分類」 |
| 建立有期限的臨時規則與上線前空跑驗證 | 「開一條只存活 4 小時的 CI 重複規則，先用 `wake emit --dry-run` 確認 filter 與 Prompt 展開無誤，到期自動停用並讓 `prune` 清理」 |
| 只想臨時等一次、不開常駐 | 「在這個對話背景等 `./outputs` 出現新的 `.csv`，超過 30 分鐘就放棄」 |
| 盤點狀態、看位址與清理舊規則 | 「執行 `wake status` 看目前 IPC 位址，順便把已觸發完的單次規則 `prune` 清掉」 |

不用背參數，照平常講話的方式交代就好。Agent 會檢查服務狀態與位址、把規則寫好（Webhook 僅存環境變數名稱，絕不存明文），並套好防抖、冷卻與去重。

---

## 三種平台無關事件入口

`waking-agents` 維持既有 `v1` 與 `v2.0.0` `rules.json` 100% 向後相容（省略 `source` 自動視為 `fs`），提供三種標準且平台無關的接入路線，全部匯入統一的 `EventBus`：

| 模式 | 適用場景 | 傳輸與進程模型 | 安全與路由邊界 |
|---|---|---|---|
| **1. 本機檔案監聽（`fs`）** | 專案目錄、實驗輸出、單一設定檔異動 | 主程式內建 `fsnotify`（單檔改盯父目錄；遞迴動態掛載子目錄） | 預設防抖 `1s`、忽略 `*.tmp`/`~*`/`.git` |
| **2. 本機 IPC 與 Pipe 推流（`wake emit` / `--stdin`）** | 本機腳本、CI、`gh` / `gcloud` / Python 外部系統管線 | 單筆推流或逐行讀取 NDJSON 串流（單行容錯、2 MiB 緩衝），送往 `POST /v1/emit` | 僅綁定 `127.0.0.1`、`0600` 權限 32-byte `daemon.token` + `daemon.addr` |
| **3. Loopback Webhook Gateway** | 雲端轉發、Cloud Run 或反向代理送入之即時事件 | 共用 IPC HTTP（或 `--webhook-addr`）開放 `POST /v1/webhooks/{rule_id}` | Fail-closed per-rule Bearer + HMAC-SHA256（`X-Hub-Signature-256`），拒收 `daemon.token` 旁路，支援 `X-Event-Type` |

> **外部事件接入食譜（Producers Cookbook）**：想知道怎麼用現成 CLI 或極簡腳本串接 **GCS（`gs://`）**、**GitHub**、**Google Drive**、**Discord**、**瀏覽器事件（Native Messaging 與本機 Caddy CORS/PNA 代理）**、通用 Python 與 HMAC Webhook？完整欄位規格、除錯工作流與可直接套用的食譜都在 **[docs/producers.md](docs/producers.md)**（[English](docs/producers.en.md)）。

---

## 它怎麼運作（事件匯流排與安全邊界）

檔案與外部事件在實戰中都有各自的暗坑：編輯器存檔連發事件、Windows `agentapi.bat` 經 `cmd.exe` 截斷多行 Prompt、外部 Webhook 偽造請求、重複事件連環轟炸、或長 Payload 直接把對話上下文灌爆。

`waking-agents` 把一切收斂在單一零重量級依賴的 Go 原生執行檔內：

![waking-agents 純 Unix 事件喚醒路由器架構圖](docs/diagrams/architecture-zh.png)

> 本架構流程圖由原生 Go 繪圖工具 `actflow` 依宣告式 YAML 編譯產生（[查看純向量 SVG](docs/diagrams/architecture-zh.svg) · [YAML 流程定義](docs/diagrams/architecture-zh.yaml)）。

### 關鍵治理與安全防線

- **100% 向後相容既有 `rules.json`**：舊版 `v1` 與 `v2.0.0` 規則檔無須遷移即可載入；缺 `source` 視為 `fs`，保留防抖（`1s`）、冷卻暫存不遺失事件（`3s`）、單檔防 atomic-save、Windows `.bat` 直呼 `language_server.exe` 解包與 `agentapi --as-user`/`--title` 互斥契約。
- **`--on` ＋ `--filter` 與滑動 `dedupe_key` 去重**：`--on` 支援精確比對與字尾萬用字元（如 `order.*`）；`--filter key=val` 採通用 AND 邏輯並支援 `payload.*` / `meta.*` 點分路徑與 JSON 陣列匹配；每條規則擁有獨立滑動去重窗（預設 `60s`、上限 10,000 筆），不同規則互不誤殺。
- **Rule TTL（`--expires-in` / `--until`）與零副作用空跑診斷（`wake emit --dry-run`）**：支援替 `fs` 與非 `fs` 規則設定到期時間，到期後由 Daemon 自動停用（標記 `[EXPIRED]`、即時釋放 `fsnotify` watcher 並同步心跳 `active_rules`），過期 Webhook 直接回傳 `404`，並可由 `wake prune` 離線或線上安全回收；接入外部 Producer 前可透過 `wake emit --dry-run`（支援 `--stdin`）驗證規則匹配、skip 原因、去重／冷卻狀態與 `{{event.*}}` 展開，嚴格略過 `fs` 規則且不寫快取、不記日誌、不觸發喚醒。
- **廣播 vs 單規則隔離與失敗回滾**：`wake emit` / `--stdin` 走 `EventBus.Ingest` 廣播匹配規則，而 `/v1/webhooks/{rule_id}` 走 `EventBus.IngestRule` 嚴格僅投遞給目標規則；`--once` 規則若派送失敗會回滾 `inFlightOnce` 並等待 `10s` 後允許重試。
- **嚴格憑證隔離與 Loopback 預設**：`--webhook-token-env` 與 `--webhook-hmac-env` **只儲存環境變數名稱**，CLI 主動拒絕明文 Token 前綴（如 `ghp_`、`github_pat_`、`sk-`、`xoxb-`）或含 `=`／空白之字串；`rules.json`、`events.jsonl` 與 `daemon.json` 永不落地任何秘密；IPC 與 Webhook 預設僅綁定 `127.0.0.1`，Webhook 採 fail-closed 驗證（環境變數空值直接拒絕 `403`/`503`）。常駐 Sidecar 獨立於終端機 shell，請透過 `sidecar.json` 的 `env` 欄位或作業系統環境變數注入 Webhook 金鑰並重啟 Sidecar。
- **UTF-8 安全截斷與 Zero Bloat 依賴紀律**：`{{event.*}}` 變數與最終 Prompt 依 Unicode rune 安全截斷（標題/meta 256、摘要 1,000、payload 2,000、總長上限 8,000 runes）。`src/go.mod` 僅直接依賴 `github.com/fsnotify/fsnotify` 與 `golang.org/x/sys`，HTTP 伺服器、HMAC 與 CLI 全以 Go stdlib 實作。

---

## 實戰演化與實測數據

`waking-agents` 從 `v0.1.0` 檔案監聽原型起跑，經 `v1.0.0` / `v1.0.1` 完成開源工程化與契約修復、`v2.0.0` 引入事件匯流排、`v3.0.0` / `v3.0.1` 收斂為純 Unix 核心並接入 CI 衛生閘道，再到 **`v3.1.0` 新增 Rule TTL（`--expires-in` / `--until`）、零副作用 `wake emit --dry-run` 診斷與完整雙語 Producers Cookbook**（將瀏覽器 CORS/PNA 與第三方接入統一留在核心外圍），完整演進與遷移指引見 [CHANGELOG.md](CHANGELOG.md) 與 [evals/eval-record.json](evals/eval-record.json)。

### 競態測試與模組覆蓋率（`go test -race -cover`）

所有測試皆以 `t.TempDir()` 與本機 Mock HTTP 隔離執行，不依賴真實外部帳號即可於本機與 CI 穩定重現：

| 模組 | 測試內容 | 通過狀態（`-race`） | 語句覆蓋率 |
|---|---|---|---|
| `src/`（單一主程式 `wake`） | 50 項頂層測試（v1/v2 相容、Rule TTL 線上／離線回收與 `fsnotify` 釋放、`--dry-run` 全分支零副作用、EventBus、IPC `--stdin` BOM/自癒串流、Webhook fail-closed 與輸入驗證、雙鎖輪轉與併發壓力） | PASS | **82.4%** |

### Go 微基準測試與二進位產物大小

實測環境：Intel Core i7-14700F, Windows amd64, Go 1.24（可於 `src/` 執行 `go test -run=NONE -bench=Benchmark -benchmem -count=3 .` 重現）：

| 基準 / 產物項目 | 測試負載說明 | 實測數值 | 記憶體 / 備註 |
|---|---|---|---|
| `BenchmarkMatchRuleEvent` | 多組 glob ＋ 9 組預設 ignore 比對 | **2.84 us/op**（均值） | `144 B/op`（7 allocs） |
| `BenchmarkRenderPrompt` | 20 筆異動紀錄 ＋ 6 個樣板佔位符展開 | **2.04 us/op**（均值） | `6,192 B/op`（29 allocs） |
| `BenchmarkStoreLoadRules100` | 讀取並反序列化含 100 條規則之 `rules.json` | **0.84 ms/op**（均值） | `385 KB/op`（3,524 allocs） |
| `wake`（`-ldflags "-s -w"`） | 單一跨平台執行檔（Windows / Linux / macOS arm64 / macOS amd64） | **7.10 / 6.81 / 6.58 / 6.99 MB** | 僅依賴 `fsnotify` ＋ `x/sys` |

---

## 進階：自己跑 CLI

所有子命令皆支援將旗標放在位置參數前面或後面（假設 `wake` 已安裝於 `PATH`）：

```bash
# 1. 版本查詢、Sidecar 註冊與狀態（含目前 IPC / Webhook 位址）
wake --version
wake install-sidecar                          # 只寫入 sidecar.json，絕不碰 config.json
wake status

# 2. 本機檔案監聽（fs，預設 --once=true、--as-user=true、--debounce 1s）
wake add --name "新論文 PDF" --path "./downloads/papers" --glob "*.pdf" \
  --prompt "有新論文存進來了，請摘要以下檔案重點：\n{{events}}"

# 3. 註冊帶 TTL 的非 fs 規則，先 --dry-run 驗證再由外部管線推入事件
wake add --source app --on "order.*" --repeat --cooldown 10s --expires-in 6h \
  --prompt "訂單異動：[{{event.type}}] {{event.title}} | {{event.payload}}"

wake emit --source app --type order.created --title "Dry-run test" --dry-run --json

echo '{"passed":true}' | wake emit --source custom --type build.done \
  --title "Pipeline completed" --dedupe-key "eval-42" --payload-file -

# NDJSON 串流管線：省略 source/event_type 時自動套用旗標預設值
my-producer --ndjson | wake emit --stdin --source app --type order.updated

# 4. Loopback Webhook Gateway（per-rule Bearer + HMAC-SHA256，fail-closed）
wake add --source app --on "order.created" --webhook \
  --webhook-token-env WEBHOOK_BEARER_TOKEN --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "Webhook 事件（{{event.type}}）：{{event.title}}"

# 5. 免常駐逃生口與日常管理
wake wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m
wake list --all
wake logs --tail 20
wake prune --dry-run
```

完整的 Prompt `{{event.*}}` 變數與代理工作流程請見 [SKILL.md](SKILL.md)；外部系統與 Unix Pipe 實作範例請見 [docs/producers.md](docs/producers.md)。

---

## 常見問題

**Q：執行 `wake install-sidecar` 會不會偷改我的 `~/.gemini/config/config.json`？**
不會。`install-sidecar` 與 `uninstall-sidecar` 只維護 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json`，絕不建立也不修改 `config.json`。啟用常駐服務必須由你在 Antigravity Automations Dashboard 手動打開一次。

**Q：從 v1 或 v2.0.0 升級，原本設定在 `rules.json` 的規則要重寫嗎？**
不用。既有 `rules.json` 可直接載入；缺少 `source` 自動視為 `fs`，而舊版 v2.0.0 留下的冗餘欄位會在載入時安全忽略。

**Q：為什麼不在 `waking-agents` 裡直接內建 GitHub / GCS / Discord client？**
遵循 Unix 哲學：本機已經登入好的 `gh`、`gcloud` 或專案自己的腳本最懂得如何認證與輪詢外部服務。把平台邏輯留給呼叫端、讓 `wake` 專心當零膨脹的「事件喚醒路由器」，就能徹底避免幫全世界 API 處理 OAuth 換票或依賴膨脹。

**Q：跟 `/automation` 或 `/schedule` 有什麼差別？**
`/automation` 與 `/schedule` 是「時間驅動」（cron）；`waking-agents` 是「事件驅動」（本機檔案異動、`wake emit` / `--stdin` 推流或 Loopback Webhook 抵達時立刻喚醒），兩者互補。

---

## 檔案結構

```text
waking-agents/
├── README.md                  繁體中文使用與設計說明
├── README.en.md               English documentation
├── CHANGELOG.md               v0.1.0 至今完整演進歷程
├── LICENSE                    MIT License
├── SKILL.md                   Agent Skill 指令規格與安全邊界
├── sidecar.example.json       Antigravity Sidecar manifest 範本
├── .github/workflows/         CI（Ubuntu + Windows -race）與 4 平台 Release 管線
├── docs/
│   ├── producers.md           外部事件接入食譜 Cookbook（GCS/GitHub/Drive/Discord/Browser）
│   ├── producers.en.md        External Producers Cookbook（English）
│   └── diagrams/              由 actflow 編譯之中英文純向量架構流程圖（YAML / SVG / 2x PNG）
├── src/                       Go 1.24 單一主程式（僅依賴 fsnotify + golang.org/x/sys）
│   ├── main.go                CLI 子命令、旗標重排、wake emit / --stdin / status / prune
│   ├── event.go               EventEnvelope、EventBus（Ingest vs IngestRule）、去重窗
│   ├── ipc.go                 127.0.0.1 受保護本機 IPC（0600 daemon.token / daemon.addr）
│   ├── webhook.go             Loopback Webhook Gateway（Bearer + HMAC-SHA256 fail-closed）
│   ├── watcher.go             fsnotify 監聽引擎、雙鎖熱重載與 Daemon 生命週期
│   ├── store.go               rules.json / events.jsonl 雙鎖隔離、0600 原子寫入與 5 MB 輪轉
│   ├── matcher.go             --on / --filter 通用匹配與 UTF-8 rune 安全 {{event.*}} 樣板展開
│   ├── dispatcher.go          agentapi 派送與 Windows .bat 安全解包
│   ├── sidecar.go             install-sidecar / uninstall-sidecar manifest 管理
│   ├── pid_{windows,other}.go 跨平台行程存活檢測
│   ├── *_test.go              50 項頂層測試（-race 82.4% 覆蓋率）與 3 項 Go Benchmarks
│   └── go.mod
└── evals/                     評測場景（evals.json）與獨立 Fresh Eval 實測紀錄（eval-record.json）
```

---

## 安裝與升級

### 方式一：從 GitHub Releases 下載四平台執行檔並加入 `PATH`（免安裝 Go）

支援 **Windows (`amd64`)**、**macOS (`arm64` / `amd64`)** 與 **Linux (`amd64`)**：

1. 下載此 skill 到你的 Agent 技能目錄（例如 `~/.claude/skills/waking-agents` 或 `~/.gemini/config/skills/waking-agents`）：
   ```bash
   git clone https://github.com/AcaiHi/waking-agents.git ~/.gemini/config/skills/waking-agents
   ```
2. 前往 [Releases](https://github.com/AcaiHi/waking-agents/releases) 下載對應作業系統的單一執行檔，重新命名為 `wake`（Windows 為 `wake.exe`）並放入系統 `PATH` 目錄（例如 `~/.local/bin`、`/usr/local/bin` 或已加入 `PATH` 的 `bin/` 目錄）。
3. 執行一次註冊 Sidecar manifest，再到 Antigravity Automations Dashboard 啟用 **`Agent Wakeup`**：
   ```bash
   wake install-sidecar
   ```

### 方式二：從原始碼安裝至 `PATH`（需 Go 1.24+）

```bash
git clone https://github.com/AcaiHi/waking-agents.git ~/.gemini/config/skills/waking-agents
cd ~/.gemini/config/skills/waking-agents/src
go install -ldflags "-s -w" .

# 確認 $GOPATH/bin（通常為 ~/go/bin）在 PATH 中，接著註冊 Sidecar manifest（絕不改動 config.json）
wake install-sidecar
```

### 升級並熱更新執行中的 Windows Sidecar

Windows 無法直接覆寫正在執行中的 `.exe`，且 `sidecar.json` 預設 `restart_policy: always`。更新 `wake.exe` 前請依以下順序操作（**無須動到現有的 `rules.json`**）：

```powershell
# 1. 先停掉目前背景的 wake 程序
Stop-Process -Name wake
# 2. 覆寫新版 wake.exe（Sidecar 會自動拉起新版）
# 3. 驗證版本與既有規則狀態
wake --version
wake status
```
