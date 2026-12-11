# waking-agents：讓 AI 在檔案變動時主動醒來接手

[![CI](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml/badge.svg)](https://github.com/AcaiHi/waking-agents/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/AcaiHi/waking-agents)](https://github.com/AcaiHi/waking-agents/releases)
[![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)](src/go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**繁體中文** | [English](README.en.md)

你平常跟 AI 協作時，常常會遇到這種情境：實驗還在跑、報表還沒匯出、論文 PDF 還在下載，你希望「**等那個資料夾出現新檔案時，自動把剛剛那個對話叫醒接著處理**」——甚至這個提醒條件，最好是由 Agent 自己幫你設好。

如果只是讓 Agent 在終端機開一個背景 `watch`，只要重啟就會斷線，而且它只能通知自己、沒辦法喚醒別的 session 或自動開新對話。Antigravity 官方的 `/automation` 雖然常駐，但只管時間排程（cron），不管檔案系統事件。

`waking-agents` 就是把這塊拼圖補齊的 **Go 原生 CLI（`wake`）＋ 常駐 Sidecar（`Agent Wakeup`）＋ Agent Skill**。你只需要在 Antigravity 啟用一次常駐服務，之後任何對話裡的 Agent 都能自助增刪監聽規則；條件一成立，它就會透過 `agentapi` 精準叫醒指定 session 或開新對話。如果只是臨時等一次變動，也內建了免常駐服務的逃生口 `wake wait`。

**目錄**：[它能幫你做什麼](#它能幫你做什麼) · [它怎麼運作](#它怎麼運作為什麼不怕重啟與洗版) · [實戰演化與實測數據](#實戰演化與實測數據) · [最常用的時機](#最常用的時機) · [下提示的小技巧](#下提示的小技巧) · [進階：自己跑 CLI](#進階自己跑-cli) · [常見問題](#常見問題) · [檔案結構](#檔案結構) · [安裝](#安裝) · [版本演進](CHANGELOG.md)

---

## 它能幫你做什麼

| 你想做的事 | 直接這樣跟 Agent 說 |
|---|---|
| 新檔案進來就自動喚醒自己 | 「幫我盯著 `./downloads/papers`，有新的 PDF 進來就叫醒這個 session 幫我做重點摘要」 |
| 跨 session 接力提醒 | 「監控 `./experiments/outputs`，有新結果產生就去提醒 session `<id>` 檢查指標」 |
| 產出報表自動開新對話處理 | 「只要 `./reports` 出現 `summary_*.json`，就自動開一個新對話幫我整理失敗項目」 |
| 盯著單一設定檔或狀態檔 | 「幫我盯著 `./status.json`，只要它被改寫就通知我確認內容」 |
| 長期重複監控但不洗版 | 「遞迴監聽 `./build/artifacts`，每有更新就通知，但 30 秒內最多喚醒一次」 |
| 只想臨時等一次、不開常駐服務 | 「在這個對話背景等 `./outputs` 出現新的 `.csv`，超過 30 分鐘就放棄」 |
| 檢視與清理歷史觸發規則 | 「幫我看一下目前掛了哪些喚醒規則、最近有沒有觸發紀錄，順便把已觸發完的舊規則清掉」 |

不用背指令或參數，照平常講話的方式交代就好。Agent 會自己檢查服務狀態、組出規則並設定好防抖與暫存檔過濾。

---

## 它怎麼運作（為什麼不怕重啟與洗版）

檔案系統事件在實戰中有很多暗坑：編輯器存檔常會「寫暫存檔再 rename」一次連發四五個事件、瀏覽器下載會產生 `.crdownload` / `.part` 雜訊、單檔監聽在 atomic-save 後會失效、Windows 的 `agentapi.bat` 透過 `cmd.exe` 會直接截斷多行 Prompt 與特殊字元。

所以 `waking-agents` 把底層寫成一個**約 3.13 MB 的單一原生 Go 執行檔（`wake`）**，搭配單一常駐 Sidecar（`Agent Wakeup`），把這整條事件管線做扎實：

![waking-agents 事件驅動喚醒工作流程](docs/diagrams/architecture-zh.png)

> 本架構流程圖由原生 Go 繪圖工具 `actflow` 依宣告式 YAML 編譯產生（[查看純向量 SVG](docs/diagrams/architecture-zh.svg) · [YAML 流程定義](docs/diagrams/architecture-zh.yaml)）。

### 幫你擋掉哪些實戰暗坑

- **單一常駐 Sidecar ＋ 熱重載**：規則存於 `~/.gemini/antigravity/waking-agents/rules.json`（以 `rules.lock` 與原子換檔寫入），任何 session 執行 `wake add` 後，常駐的 `Agent Wakeup` 會在 500 ms 內熱重載，重啟電腦或重開 IDE 後也會自動恢復所有 `ACTIVE` 規則。
- **預設單次觸發（`--once=true`）＋ 防抖與冷卻不丟事件**：預設喚醒成功一次就自動停用，避免忘記關掉一直消耗額度；重複模式（`--repeat`）在冷卻期內收到的新異動會先暫存，冷卻一結束再整批合併送出，不丟事件也不洗版。
- **單檔防 atomic-save ＋ 遞迴動態掛載**：監聽單一檔案時改盯其父目錄並比對檔名，不怕編輯器覆寫換 inode；遞迴監聽目錄時，若中途新建子資料夾會自動補掛 watcher 並掃描空窗期內已寫入的檔案。
- **Windows `.bat` 安全解包**：自動解析 `agentapi.bat` 並直呼底層 `language_server.exe`，避免 `cmd.exe` 吃掉換行與 `%`/`^` 字元；若未來格式變動導致解包失敗，會輸出明確 `warn:` 日誌而非靜默出錯。
- **獨立事件鎖與 5 MB 自動輪轉**：派送日誌（`events.jsonl`）改用獨立 `events.lock` 不阻塞規則更新，檔案超過 5 MB 自動原子輪轉保留最新 1,000 筆合法 JSONL，搭配 `wake prune` 清理已觸發的歷史單次規則。

---

## 實戰演化與實測數據

`waking-agents` 誕生於真實的 Agent 事件觸發需求，最初落地為 `v0.1.0`，隨後透過實機取證盤點出四類開源與長期運行摩擦點，拆分為四個獨立 Issue / PR（#1–#7）逐一以 Red → Green 回歸測試修復並驗證，完整演進紀錄見 [CHANGELOG.md](CHANGELOG.md)。

以下為隔離臨時環境下，對照 `v0.1.0`（Baseline）與 `v1.0.0`（Candidate）執行相同指令與壓力測資的真實結果（詳細證據存於 [evals/eval-record.json](evals/eval-record.json)）：

| 評估指標 | v0.1.0（Baseline） | v1.0.0（Candidate） | 實測改善 |
|---|---|---|---|
| 開源首次註冊 Sidecar 與版本查詢 | `install-sidecar` 與 `--version` 皆未知指令（exit 1）；`go.mod` 含過時 `// indirect` | `wake install-sidecar` 動態寫入 `sidecar.json` 且不碰 `config.json`；`--version` 正常輸出（exit 0） | 零手動編輯 JSON、守住平台安全紅線 |
| 照說明書將 `--home` 放位置參數後 | `disable/remove r-1 --home <dir>` 靜默忽略 `--home` 並報 `rule not found`（exit 1） | 全子命令支援任意旗標順序（含 `--` 與 bool flag），3 步驟皆 exit 0 | 消除與 `--help` 矛盾的 CLI 漏洞 |
| 長期運行日誌與規則治理 | 與 `rules.lock` 共用鎖、`events.jsonl` 無上限膨脹、無 `prune` 子命令 | 獨立 `events.lock`、超過 5 MB 原子輪轉留 1,000 筆、`wake prune` 零誤刪 `ACTIVE` 規則 | 解除鎖爭用與磁碟無上限成長 |
| 自動化測試與覆蓋率（`-race`） | 5 項測試，語句覆蓋率 44.2%，無 Benchmark | 12 組測試全過，語句覆蓋率 **79.4%**，附 3 項 Go Benchmark | 覆蓋率 **+35.2%**（Ubuntu + Windows CI 全綠） |

### 效能基準測試（Go Micro-Benchmarks）

實測環境：Intel Core i7-14700F, Windows amd64, Go 1.24（可於 `src/` 執行 `go test -run='^$' -bench=. -benchmem .` 重現）：

| Benchmark 項目 | 測試負載 | 單次耗時 | 記憶體配置 |
|---|---|---|---|
| `BenchmarkMatchRuleEvent` | 多組 glob（`*.pdf`、`report_*.json`、`metrics_*.csv`）＋ 9 組預設 ignore 比對 | **2.86 us/op** | 144 B/op（7 allocs） |
| `BenchmarkRenderPrompt` | 20 筆異動紀錄 ＋ 6 個樣板佔位符展開 | **2.01 us/op** | 6,192 B/op（29 allocs） |
| `BenchmarkStoreLoadRules100` | 讀取並反序列化含 100 條持久化規則之 `rules.json` | **0.61 ms/op** | 377 KB/op |
| 編譯後二進位大小（`-ldflags "-s -w"`） | Windows amd64 單一執行檔（無外部依賴） | **3.13 MB** | — |

---

## 最常用的時機

### 1. 長任務跑完自動接手（跨重啟也活著）

> 「幫我監聽 `./experiments/run-04`，只要出現 `final_metrics.json` 就叫醒這個對話，幫我跟前一版結果做對照表。」

你關掉視窗或去忙別的事都沒關係，只要檔案落地，`Agent Wakeup` 就會自動把異動明細送回這個 session 接續分析。

### 2. 幫另一個工作階段設鬧鐘

> 「只要 `./incoming/invoices` 出現新的 `.pdf`，就去喚醒 session `a1b2c3d4` 幫我歸檔並寫入紀錄。」

省略 `--session` 預設叫醒目前對話；指定 `--session <id>` 就能跨對話喚醒其他正在追蹤特定主題的 session。

### 3. 不需要常駐服務的單次等待

> 「用逃生口在背景等 `./exports/report.csv` 更新一次就好，等不到 15 分鐘就結束。」

透過 `wake wait` 在目前工作階段內阻塞等待一次防抖事件，不寫入 `rules.json`、也不依賴 Sidecar。

---

## 下提示的小技巧

- **明確說要「叫醒一次」還是「長期反覆監控」**：預設只觸發一次就自動停用（最省額度）；若要長期持續監聽，記得跟 Agent 說「持續監控」並加上冷卻時間（例如 `30s`）。
- **加上檔名模式避免誤觸**：說明「只看 `*.pdf`」或「只看 `summary_*.json`」，能大幅減少編輯器或系統產生其他檔案時的誤觸發。
- **想看詳細變更位置就用樣板變數**：可在提示裡帶入 `{{events}}`、`{{count}}`、`{{path}}`、`{{time}}`；沒寫也沒關係，`wake` 會自動在訊息尾端補上完整的觸發明細區塊。
- **記得定期清理已完成的單次規則**：講一聲「幫我清掉已經觸發完的舊喚醒規則」，Agent 會先用 `wake prune --dry-run` 確認再清理，不會動到還在執行的規則。

---

## 進階：自己跑 CLI

不透過 Agent 也能直接在終端機操作。所有子命令皆支援把旗標放在位置參數前面或後面：

```bash
# 優先使用 .agents-hub，未安裝時改用 ~/.claude 或 ~/.gemini/config
WAKE="$HOME/.agents-hub/skills/waking-agents/bin/wake"   # Windows 為 wake.exe
# PowerShell 呼叫變數時請加上 `&` 運算子：& $WAKE status

# 1. 初次安裝 Sidecar manifest 與查詢狀態 / 版本
$WAKE --version
$WAKE install-sidecar                          # 寫入 sidecar.json（絕不改動 config.json）
$WAKE status

# 2. 新增喚醒規則（預設 --once=true、--as-user=true、--debounce 1s）
$WAKE add \
  --name "新論文 PDF 到達" \
  --path "./downloads/papers" \
  --glob "*.pdf" \
  --session "<conversation-id>" \
  --prompt "有新論文存進來了，請摘要以下檔案重點：\n{{events}}"

# 3. 遞迴長期監控（含冷卻時間）或觸發時開全新對話
$WAKE add --path "./experiments/outputs" --recursive --repeat --cooldown 30s --session "<id>" --prompt "請檢查新實驗輸出。"
$WAKE add --path "./reports" --glob "summary_*.json" --new-conversation --model flash --prompt "請彙整這份報告。"

# 4. 免 Sidecar 逃生口（單次等待，逾時退出碼為 2）
$WAKE wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m

# 5. 管理、查日誌與清理（旗標放位置參數前後皆可）
$WAKE list --all
$WAKE logs --tail 20
$WAKE disable <rule-id> --home ./custom-state
$WAKE enable <rule-id> --home ./custom-state
$WAKE remove <rule-id> --home ./custom-state
$WAKE prune --dry-run
$WAKE prune --days 7
```

完整的 Prompt 樣板變數與跨平台執行指引請見 [SKILL.md](SKILL.md)。

---

## 常見問題

**Q：執行 `wake install-sidecar` 會不會偷改我的 `~/.gemini/config/config.json`？**
絕對不會。這是刻在程式碼與單元測試裡的安全紅線：`install-sidecar` 與 `uninstall-sidecar` 只負責維護 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json`，絕不建立也不改動 `config.json`。啟用常駐服務必須由你自己在 Antigravity Automations Dashboard 手動打開一次。

**Q：跟 `/automation` 或 `/schedule` 有什麼差別？**
`/automation` 與 `/schedule` 是「時間驅動」（例如每天早上 9 點跑一次）；`waking-agents` 是「檔案系統事件驅動」（某個檔案被建立、修改、改名時立刻喚醒），兩者互補。

**Q：規則設下去之後，忘記關會不會把我的 API 額度燒光？**
不會。`wake add` 預設 `--once=true`，成功喚醒一次就會自動把規則轉為 `TRIGGERED` 停用；就算手動開啟 `--repeat`，也會強制套用防抖（預設 `1s`）與冷卻（預設 `3s`），並自動略過 `*.tmp`、`~*`、`.git`、`*.crdownload` 等常見暫存檔。

**Q：支援哪些作業系統？**
Windows（amd64）、macOS（Apple Silicon arm64 / Intel amd64）與 Linux（amd64）皆可從 [GitHub Releases](https://github.com/AcaiHi/waking-agents/releases) 直接下載預編譯執行檔，或使用 Go 1.24+ 從原始碼編譯。

---

## 檔案結構

```text
waking-agents/
├── README.md              繁體中文使用與設計說明
├── README.en.md           English documentation
├── CHANGELOG.md           從 v0.1.0 到 v1.0.1 的完整演進歷程
├── LICENSE                MIT License
├── SKILL.md               給 Agent 載入的核心指令規格與安全邊界
├── sidecar.example.json   Antigravity Sidecar manifest 範本
├── .github/workflows/     自動化 CI（Ubuntu + Windows + 4 平台編譯）與 Release 發佈管線
├── docs/diagrams/         由 actflow 產出的中英文純向量架構流程圖（YAML / SVG / 2x PNG）
├── src/                   Go 1.24 原生核心、回歸測試與微基準測試
│   ├── main.go            CLI 子命令、旗標重排與 wake prune
│   ├── sidecar.go         install-sidecar / uninstall-sidecar manifest 管理
│   ├── watcher.go         fsnotify 規則監聽器、防抖、冷卻與 Daemon 熱重載
│   ├── store.go           雙鎖隔離（rules.lock / events.lock）、原子寫入與 5 MB 日誌輪轉
│   ├── matcher.go         事件過濾、glob/ignore 比對與 Prompt 樣板展開
│   ├── dispatcher.go      agentapi 派送與 Windows .bat 安全解包
│   ├── pid_windows.go     Windows 行程存活檢測
│   ├── pid_other.go       Unix 行程存活檢測
│   ├── *_test.go          單元、回歸、壓力測試（79.4% 覆蓋率）與 Go Benchmarks
│   └── go.mod
└── evals/                 評測場景（evals.json）與 Baseline vs. Candidate 實測紀錄（eval-record.json）
```

---

## 安裝

### 方式一：從 GitHub Releases 直接下載執行檔（免安裝 Go）

1. 下載此 skill 到你的技能目錄（例如 `~/.agents-hub/skills/waking-agents`、`~/.claude/skills/waking-agents` 或 `~/.gemini/config/skills/waking-agents`）：
   ```bash
   git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
   ```
2. 前往 [Releases](https://github.com/AcaiHi/waking-agents/releases) 下載對應作業系統的二進位檔，放入 `<skill-dir>/bin/wake`（Windows 為 `wake.exe`）。
3. 執行一次註冊 Sidecar manifest，接著到 Antigravity Automations Dashboard 啟用 **`Agent Wakeup`**：
   ```bash
   ~/.agents-hub/skills/waking-agents/bin/wake install-sidecar
   ```

### 方式二：從原始碼自行編譯（需 Go 1.24+）

```bash
git clone https://github.com/AcaiHi/waking-agents.git ~/.agents-hub/skills/waking-agents
cd ~/.agents-hub/skills/waking-agents/src
go build -ldflags "-s -w -X main.version=v1.0.1" -o ../bin/wake.exe .   # macOS / Linux 省略 .exe

# 註冊 Sidecar manifest（不改動 config.json）
../bin/wake.exe install-sidecar

# 選用：執行完整競態測試與微基準測試
go test -race -cover -v ./...
go test -run='^$' -bench=. -benchmem .
```

裝好並在 Automations Dashboard 啟用 `Agent Wakeup` 後，開一個新對話直接說「幫我盯著這個資料夾，有新檔案進來就叫醒我」就能開始用了。
