# waking-agents：讓 AI 在檔案與外部事件發生時主動醒來接手

[![CI](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml/badge.svg)](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/AcaiHi/waking-agents)](https://github.com/AcaiHi/waking-agents/releases)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](src/go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**繁體中文** | [English](README.en.md)

跟 AI 協作時，很多時候你不是在「等時間到」，而是在「等某件事發生」：實驗目錄寫出新報表、GitHub 有人開 PR 或 CI 炸掉、GCS Bucket 進了新資料、Discord 頻道有人 tag 機器人，或是訓練腳本跑完想主動推一筆事件叫醒剛剛那個對話。

如果只開一個背景 `watch`，電腦或 IDE 重啟就沒了，也不能跨 session 叫醒別人；Antigravity 內建的 `/automation` 雖然常駐，但只管 cron 時間排程，不管事件驅動。

`waking-agents`（`v2.0.0`）把這塊拼圖補完整：**單一 Go 原生事件匯流排與 CLI（`wake`）＋ 常駐 Sidecar（`Agent Wakeup`）＋ 可插拔 Connector Framework**。主程式維持零重量級框架依賴，支援 **本機檔案（`fs`）**、**受保護本機推流（`wake emit`）**、**Stdio NDJSON Connector（`github`、`gcs`、`discord` 或任何語言腳本）** 與 **Loopback Webhook Gateway** 四種接入方式；條件一成立，就透過 `agentapi` 精準喚醒目前對話、指定 session 或自動開新對話。

**目錄**：[它能幫你做什麼](#它能幫你做什麼) · [四種事件接入模式](#四種事件接入模式) · [它怎麼運作](#它怎麼運作事件匯流排與安全邊界) · [實戰演化與實測數據](#實戰演化與實測數據) · [進階：自己跑 CLI](#進階自己跑-cli) · [常見問題](#常見問題) · [檔案結構](#檔案結構) · [安裝與升級](#安裝與升級) · [版本演進](CHANGELOG.md)

---

## 它能幫你做什麼

| 你想做的事 | 直接這樣跟 Agent 說 |
|---|---|
| 本機資料夾有新檔案就醒來 | 「幫我盯著 `./downloads/papers`，有新的 PDF 進來就叫醒這個 session 幫我做重點摘要」 |
| GitHub PR / CI 失敗通知 | 「盯著 `my-org/my-repo`，有人開 PR 或 CI `check_run` 失敗時叫醒我（token 在 `GITHUB_TOKEN`）」 |
| GCS Bucket 物件異動追蹤 | 「監控 `my-bucket` 底下的 `exports/`，有新物件寫入或更新就通知 session `<id>`」 |
| Discord 頻道提及自動接手 | 「監聽 Discord 指定頻道有人訊息提及時喚醒我，且忽略機器人自己的發言」 |
| 腳本跑完主動推事件叫醒 | 「我設一條 `custom` 規則，訓練腳本跑完透過 `wake emit` 送 `build.done` 就開新對話彙整」 |
| 接收本機驗證過的 Webhook | 「替這條規則開一個 Loopback Webhook，強制檢查 Bearer Token 與 HMAC-SHA256 簽章」 |
| 只想臨時等一次、不開常駐 | 「在這個對話背景等 `./outputs` 出現新的 `.csv`，超過 30 分鐘就放棄」 |
| 盤點、測試與清理舊規則 | 「列一下可用的 Connector、測試 GitHub 連線，順便把已觸發完的單次規則清掉」 |

不用背參數，照平常講話的方式交代就好。Agent 會檢查服務與 Connector 狀態、把憑證環境變數名稱寫進規則（絕不寫明文），並套好防抖、冷卻與去重。

---

## 四種事件接入模式

`waking-agents` v2.0.0 維持既有 `v1` `rules.json` 100% 向後相容（省略 `source` 自動視為 `fs`），同時提供四種標準化接入路線，全部匯入統一的 `EventBus`：

| 模式 | 適用場景 | 傳輸與進程模型 | 安全與路由邊界 |
|---|---|---|---|
| **1. 本機檔案監聽（`fs`）** | 專案目錄、實驗輸出、單一設定檔異動 | 主程式內建 `fsnotify`（單檔改盯父目錄；遞迴動態掛載子目錄） | 預設防抖 `1s`、忽略 `*.tmp`/`~*`/`.git` |
| **2. 本機 IPC 推流（`wake emit`）** | 本機腳本、測試管線、自訂工具主動回報 | CLI 讀 stdin / JSON 送往 `POST /v1/emit`（45s 逾時） | 僅綁定 `127.0.0.1`、`0600` 權限 32-byte `daemon.token` + `daemon.addr` |
| **3. Stdio NDJSON Connector** | 輪詢或長連線外部服務（`github`、`gcs`、`discord`、Python/JS 自訂腳本） | Supervisor 啟動獨立子程序；stdin 傳規則 JSON、stdout 收 NDJSON、stderr 記 log | 缺 `SecretEnv` 不啟動防 crash-loop；指數退避重啟；`IngestRule` 單規則隔離 |
| **4. Loopback Webhook Gateway** | 本地轉發器或反向代理送入之即時 Webhook | 共用 IPC HTTP（或 `--webhook-addr`）開放 `POST /v1/webhooks/{rule_id}` | Fail-closed per-rule Bearer + HMAC-SHA256（`X-Hub-Signature-256`），拒收 `daemon.token` 旁路 |

想用 Python、Node.js 或任何語言寫自己的 Connector？只要從 stdin 讀一行 JSON、往 stdout 寫每行一筆 JSON 事件信封即可，完整規範與約 30 行 Python 可執行範例請見 [docs/connector-protocol.md](docs/connector-protocol.md)。

---

## 它怎麼運作（事件匯流排與安全邊界）

檔案與外部事件在實戰中都有各自的暗坑：編輯器存檔連發事件、Windows `agentapi.bat` 經 `cmd.exe` 截斷多行 Prompt、外部 Webhook 偽造請求、Bot 回覆後又觸發自己形成無限迴圈、或長 Payload 直接把對話上下文灌爆。

`waking-agents` 把核心做成零重量級依賴的 Go 原生事件匯流排，並將外部官方 Connector 拆入獨立的 `connectors/` Go Module：

![waking-agents 事件匯流排與 Connector 架構流程圖](docs/diagrams/architecture-zh.png)

> 本架構流程圖由原生 Go 繪圖工具 `actflow` 依宣告式 YAML 編譯產生（[查看純向量 SVG](docs/diagrams/architecture-zh.svg) · [YAML 流程定義](docs/diagrams/architecture-zh.yaml)）。

### 關鍵治理與安全防線

- **100% 向後相容 v1 `rules.json`**：舊版規則檔無須手動遷移即可直接載入；`fs` 模式的防抖（`1s`）、冷卻暫存不遺失事件（`3s`）、單檔防 atomic-save、Windows `.bat` 直呼 `language_server.exe` 解包與 `agentapi --as-user`/`--title` 互斥契約完整保留。
- **`--on` ＋ `--filter` 與滑動 `dedupe_key` 去重**：`--on` 支援精確比對與字尾萬用字元（如 `pr.*`）；`--filter key=val` 採 AND 邏輯並支援 `payload.*` / `meta.*` 點分路徑與 JSON 陣列匹配；每條規則擁有獨立的滑動去重窗（預設 `60s`、上限 10,000 筆），不同規則互不誤殺。
- **單規則路由隔離與失敗回滾**：`wake emit` 走 `EventBus.Ingest` 廣播匹配規則，而 Connector stdout 與 `/v1/webhooks/{rule_id}` 走 `EventBus.IngestRule` 嚴格僅投遞給目標規則；`--once` 規則若派送失敗會回滾 `inFlightOnce` 並等待 `10s` 後允許重試。
- **嚴格憑證隔離與 Loopback 預設**：`--secret-env`、`--webhook-token-env` 與 `--webhook-hmac-env` **只儲存環境變數名稱**，CLI 直接拒絕明文 Token 前綴（如 `ghp_`、`github_pat_`、`sk-`、`xoxb-`）或含 `=`／空白之字串；`rules.json`、`events.jsonl` 與 `daemon.json` 永不寫入任何秘密；IPC 與 Webhook 預設僅綁定 `127.0.0.1`，Webhook 採 fail-closed 驗證（環境變數空值直接拒絕 `403`/`503`）。
- **防 Bot 自我觸發迴圈 ＋ UTF-8 安全截斷**：`discord` Connector 強制丟棄 `author.bot == true`、自身 `self_bot_id` 發言與 `THREAD_CREATE`（`owner_id == self_bot_id`），並具備 Missed-ACK 殭屍連線偵測與 `Resume (op 6)`；`github` 預設忽略 Bot actor。`{{event.*}}` 變數與最終 Prompt 依 Unicode rune 安全截斷（標題/meta 256、摘要 1,000、payload 2,000、總長上限 8,000 runes）。
- **核心 Zero Bloat 依賴紀律**：主程式 `src/go.mod` 僅直接依賴 `github.com/fsnotify/fsnotify` 與 `golang.org/x/sys`，HTTP 伺服器、HMAC、Supervisor 與 CLI 全以 Go stdlib 實作；官方 `github` 與 `gcs` Connector 為純 stdlib，僅 `discord` 於獨立 `connectors/go.mod` 引入單一輕量 `github.com/coder/websocket`。

---

## 實戰演化與實測數據

`waking-agents` 從 `v0.1.0` 檔案監聽原型起跑，經 `v1.0.0` / `v1.0.1` 完成開源工程化與契約修復，再於 `v2.0.0`（Issue `#13`）拆分為 4 個依序通過 Ubuntu 與 Windows CI 的 PR 升級為事件匯流排與 Connector Framework，完整演進見 [CHANGELOG.md](CHANGELOG.md) 與 [evals/eval-record.json](evals/eval-record.json)。

### 競態測試與模組覆蓋率（`go test -race -cover`）

所有測試皆以 `t.TempDir()` 與 Mock HTTP / WebSocket 伺服器隔離執行，不依賴真實外部帳號即可於本機與 CI 穩定重現：

| 模組 / 套件 | 測試內容 | 通過狀態（`-race`） | 語句覆蓋率 |
|---|---|---|---|
| `src/`（主程式 `wake`） | 43 項頂層測試 ＋ 16 項子測試（v1 相容、EventBus、IPC、Supervisor、Webhook、壓力與併發） | PASS | **69.9%** |
| `connectors/internal/proto` | Stdio NDJSON 設定解析、stdin EOF 監看、事件正規化與併發寫入（5 項） | PASS | **83.0%** |
| `connectors/cmd/wake-source-gcs` | GCS 基線快照、`emit_initial`、prefix 過濾、generation 追蹤（3 項） | PASS | **81.6%** |
| `connectors/cmd/wake-source-github` | PR/Issue/Comment/Check Run 映射、ETag、Bot 過濾、stdin EOF（2 項） | PASS | **76.5%** |
| `connectors/cmd/wake-source-discord` | Gateway v10 生命週期、Missed-ACK 殭屍重連、Resume/op7/op9、防 Bot 自我觸發（5 項） | PASS | **74.0%** |

### Go 微基準測試與二進位產物大小

實測環境：Intel Core i7-14700F, Windows amd64, Go 1.24（可於 `src/` 執行 `go test -run=NONE -bench=Benchmark -benchmem -count=3 .` 重現）：

| 基準 / 產物項目 | 測試負載說明 | 實測數值 | 記憶體 / 備註 |
|---|---|---|---|
| `BenchmarkMatchRuleEvent` | 多組 glob ＋ 9 組預設 ignore 比對 | **2.81 us/op**（均值） | `144 B/op`（7 allocs），與 `v1.0.1` 無退化 |
| `BenchmarkRenderPrompt` | 20 筆異動紀錄 ＋ 6 個樣板佔位符展開 | **2.04 us/op**（均值） | `6,192 B/op`（29 allocs），與 `v1.0.1` 無退化 |
| `BenchmarkStoreLoadRules100` | 讀取並反序列化含 100 條規則之 `rules.json` | **0.88 ms/op**（均值） | `410 KB/op`（3,524 allocs） |
| `wake.exe`（`-ldflags "-s -w"`） | Windows amd64 主程式（含 IPC + Webhook + Supervisor） | **7.21 MB** | 僅依賴 `fsnotify` ＋ `x/sys` |
| 官方 Connectors（`-ldflags "-s -w"`） | `github` / `gcs` / `discord` 三支獨立執行檔 | **5.81 / 5.79 / 5.96 MB** | 置於 `~/.gemini/antigravity/waking-agents/connectors/` |

---

## 進階：自己跑 CLI

所有子命令皆支援將旗標放在位置參數前面或後面：

```bash
# 優先使用 .agents-hub，未安裝時改用 ~/.claude 或 ~/.gemini/config
WAKE="$HOME/.agents-hub/skills/waking-agents/bin/wake"   # Windows 為 wake.exe
# PowerShell 呼叫變數時請加上 `&` 運算子：& $WAKE status

# 1. 版本查詢、Sidecar 註冊與狀態檢查
$WAKE --version
$WAKE install-sidecar                          # 只寫入 sidecar.json，絕不碰 config.json
$WAKE status

# 2. 本機檔案監聽（fs，預設 --once=true、--as-user=true、--debounce 1s）
$WAKE add --name "新論文 PDF" --path "./downloads/papers" --glob "*.pdf" \
  --prompt "有新論文存進來了，請摘要以下檔案重點：\n{{events}}"

# 3. 外部 Stdio NDJSON Connector 規則（僅存環境變數名稱，不存明文）
$WAKE add --source github --on "pr.opened,check_run.failed" --filter repo=my-org/my-repo \
  --secret-env GITHUB_TOKEN --repeat --cooldown 30s \
  --prompt "PR/CI 更新：[{{event.type}}] {{event.title}} ({{event.url}})"

$WAKE add --source gcs --on "object.created,object.updated" --filter bucket=my-bucket,prefix=exports/ \
  --secret-env GCS_ACCESS_TOKEN --prompt "GCS 新物件：{{event.title}}"

$WAKE add --source discord --on "message.mention" --filter channel=1234567890 \
  --secret-env DISCORD_BOT_TOKEN --repeat --prompt "Discord 提及：{{event.actor}}: {{event.summary}}"

# 4. 受保護本機推流（wake emit，支援 stdin payload 與 dedupe_key）
echo '{"step":"eval","passed":true}' | $WAKE emit --source custom --type build.done \
  --title "Pipeline completed" --dedupe-key "eval-42" --payload-file -

# 5. Loopback Webhook Gateway（per-rule Bearer + HMAC-SHA256，fail-closed）
$WAKE add --source github --on "pr.opened" --webhook \
  --webhook-token-env WEBHOOK_BEARER_TOKEN --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "Webhook 事件：{{event.title}}"

# 6. Connector 探索與單規則測試、免常駐逃生口、日常管理
$WAKE connectors list
$WAKE connectors test github --filter repo=my-org/my-repo --secret-env GITHUB_TOKEN --timeout 10s
$WAKE wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m
$WAKE list --all
$WAKE logs --tail 20
$WAKE prune --dry-run
```

完整的 Prompt `{{event.*}}` 變數與代理工作流程請見 [SKILL.md](SKILL.md)；自訂語言 Connector 協議請見 [docs/connector-protocol.md](docs/connector-protocol.md)。

---

## 常見問題

**Q：執行 `wake install-sidecar` 會不會偷改我的 `~/.gemini/config/config.json`？**
不會。`install-sidecar` 與 `uninstall-sidecar` 只維護 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json`，絕不建立也不修改 `config.json`。啟用常駐服務必須由你在 Antigravity Automations Dashboard 手動打開一次。

**Q：從 v1 升級到 v2，原本設定在 `rules.json` 的規則要重寫嗎？**
不用。v2 完全向後相容 v1 `rules.json`，缺少 `source` 欄位的規則會自動視為 `fs` 並維持完全相同的監聽與派送行為。

**Q：如何確定我寫進 `--secret-env` 的憑證不會外洩到磁碟或日誌？**
`rules.json` 只記錄環境變數名稱（例如 `GITHUB_TOKEN`），`events.jsonl` 也只記錄事件 ID、來源與規則結果。CLI 會主動攔截看似明文 Token 的參數，執行期則在記憶體讀取環境變數後僅經由 pipe 傳給對應子程序。

**Q：跟 `/automation` 或 `/schedule` 有什麼差別？**
`/automation` 與 `/schedule` 是「時間驅動」（cron）；`waking-agents` 是「事件驅動」（本機檔案異動、腳本推流、GitHub/GCS/Discord 或 Webhook 抵達時立刻喚醒），兩者互補。

---

## 檔案結構

```text
waking-agents/
├── README.md                  繁體中文使用與設計說明
├── README.en.md               English documentation
├── CHANGELOG.md               v0.1.0 到 v2.0.0 完整演進歷程
├── LICENSE                    MIT License
├── SKILL.md                   Agent Skill 指令規格、v2 工作流與安全邊界
├── sidecar.example.json       Antigravity Sidecar manifest 範本
├── .github/workflows/         CI（Ubuntu + Windows 雙模組 -race）與 4 平台 Release 管線
├── docs/
│   ├── connector-protocol.md     Stdio NDJSON + Webhook 協議規格與 Python ~30 行範例（繁體中文）
│   ├── connector-protocol.en.md  Stdio NDJSON + Webhook 協議規格與 Python ~30 行範例（English）
│   └── diagrams/                 由 actflow 編譯之中英文純向量架構流程圖（YAML / SVG / 2x PNG）
├── src/                       Go 1.24 主程式（僅依賴 fsnotify + golang.org/x/sys）
│   ├── main.go                CLI 子命令、旗標重排、wake emit / connectors / prune
│   ├── event.go               EventEnvelope、EventBus（Ingest vs IngestRule）、去重窗
│   ├── ipc.go                 127.0.0.1 受保護本機 IPC（0600 daemon.token / daemon.addr）
│   ├── webhook.go             Loopback Webhook Gateway（Bearer + HMAC-SHA256 fail-closed）
│   ├── supervisor.go          Out-of-process Stdio NDJSON Connector Supervisor 與退避重啟
│   ├── watcher.go             fsnotify 監聽引擎、雙鎖熱重載與 Daemon 生命週期
│   ├── store.go               rules.json / events.jsonl 雙鎖隔離、0600 原子寫入與 5 MB 輪轉
│   ├── matcher.go             --on / --filter 匹配與 UTF-8 rune 安全 {{event.*}} 樣板展開
│   ├── dispatcher.go          agentapi 派送與 Windows .bat 安全解包
│   ├── sidecar.go             install-sidecar / uninstall-sidecar manifest 管理
│   ├── pid_{windows,other}.go 跨平台行程存活檢測
│   ├── *_test.go              43 項頂層測試（-race 69.9% 覆蓋率）與 3 項 Go Benchmarks
│   └── go.mod
├── connectors/                獨立 Go Module（wake-connectors，不污染主程式）
│   ├── internal/proto/        Stdio NDJSON 讀寫契約與 stdin EOF 監看（83.0% 覆蓋率）
│   ├── cmd/wake-source-github/  GitHub PR / Issue / Comment / Check Run Connector（76.5%）
│   ├── cmd/wake-source-gcs/     GCS 物件建立與 generation 異動追蹤 Connector（81.6%）
│   ├── cmd/wake-source-discord/ Discord Gateway v10 WebSocket + 防 Bot 自我觸發（74.0%）
│   └── go.mod                 僅依賴單一輕量 github.com/coder/websocket
└── evals/                     評測場景（evals.json）與獨立 Fresh Eval 實測紀錄（eval-record.json）
```

---

## 安裝與升級

### 方式一：從 GitHub Releases 直接下載四平台執行檔（免安裝 Go）

支援 **Windows (`amd64`)**、**macOS (`arm64` / `amd64`)** 與 **Linux (`amd64`)**：

1. 下載此 skill 到你的技能目錄（例如 `~/.agents-hub/skills/waking-agents`、`~/.claude/skills/waking-agents` 或 `~/.gemini/config/skills/waking-agents`）：
   ```bash
   git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
   ```
2. 前往 [Releases](https://github.com/AcaiHi/waking-agents/releases) 下載對應作業系統的 `wake` 放入 `<skill-dir>/bin/wake`（Windows 為 `wake.exe`）；若要使用官方外部 Connector，將 `wake-source-github`、`wake-source-gcs`、`wake-source-discord` 放入 `~/.gemini/antigravity/waking-agents/connectors/`（或任一 `PATH` 目錄）。
3. 執行一次註冊 Sidecar manifest，再到 Antigravity Automations Dashboard 啟用 **`Agent Wakeup`**：
   ```bash
   ~/.agents-hub/skills/waking-agents/bin/wake install-sidecar
   ```

### 方式二：從原始碼編譯（需 Go 1.24+）

```bash
git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
cd ~/.agents-hub/skills/waking-agents/src
go build -ldflags "-s -w -X main.version=v2.0.0" -o ../bin/wake .   # Windows 改為 wake.exe

# 選用：編譯官方 Connectors 到預設探索目錄
cd ../connectors
mkdir -p ~/.gemini/antigravity/waking-agents/connectors
go build -ldflags "-s -w" -o ~/.gemini/antigravity/waking-agents/connectors/wake-source-github ./cmd/wake-source-github
go build -ldflags "-s -w" -o ~/.gemini/antigravity/waking-agents/connectors/wake-source-gcs ./cmd/wake-source-gcs
go build -ldflags "-s -w" -o ~/.gemini/antigravity/waking-agents/connectors/wake-source-discord ./cmd/wake-source-discord

# 註冊 Sidecar manifest（絕不改動 config.json）
../bin/wake install-sidecar
```

### 從 v1.x 升級並熱更新執行中的 Windows Sidecar

Windows 無法直接覆寫正在執行中的 `.exe`，且 `sidecar.json` 預設 `restart_policy: always`。更新 `bin\wake.exe` 前請依以下順序操作（**無須動到現有的 `rules.json`**）：

```powershell
# 1. 先停掉目前背景的 wake 程序，或先替換到暫存名後再重啟
Stop-Process -Name wake
# 2. 覆寫新版 bin\wake.exe（Sidecar 會自動拉起新版）
# 3. 驗證版本與既有規則狀態
& "$HOME\.agents-hub\skills\waking-agents\bin\wake.exe" --version
& "$HOME\.agents-hub\skills\waking-agents\bin\wake.exe" status
```
