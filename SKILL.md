---
name: waking-agents
description: 讓 Agent 透過原生 Go 工具 wake 搭配常駐 Sidecar（Agent Wakeup）設定事件驅動喚醒規則，專注於三個平台無關的本機原語：本機檔案監聽（fs）、受保護本機與管線推流（wake emit / wake emit --stdin）與 Loopback Webhook Gateway，條件成立時透過 agentapi 喚醒指定對話、自己或開新對話。具備跨重啟熱重載、--on/--filter 匹配、dedupe_key 滑動去重、防抖冷卻、Webhook 憑證環境變數隔離、5 MB 日誌輪轉與 wake prune，並附免常駐逃生口 wake wait。當使用者說「資料夾有變動叫醒我」「盯這個目錄」「有人開 PR 或 CI 失敗通知我」「GCS bucket 有新檔案叫醒我」「Discord 有訊息通知我」「設定 webhook 喚醒」「wake emit」「waking-agents」「wake」「agent wakeup」時使用。邊界：時間排程（cron）請用 /automation 或 /schedule；非互動式呼叫其他 Agent CLI 請用 calling-agents；工具執行前後攔截請用 hooks.json。
---

# 讓 Agent 設定事件喚醒（`waking-agents`）

透過原生編譯的 Go CLI `wake`，讓 Agent 管理本機檔案監聽、Unix pipe 推流與 Loopback Webhook 喚醒規則，並由單一常駐的 **`Agent Wakeup`** Sidecar 跨重啟運行、在條件成立時透過 `agentapi` 喚醒目標對話。直接執行執行檔即可，無需讀取原始碼。

## 執行檔路徑

在呼叫前，先依作業系統取得完整執行檔路徑（避免在專案目錄執行相對路徑 `bin/wake` 失敗）：

```powershell
# PowerShell (Windows)：優先使用 .agents-hub，若未安裝則依序回退 .claude / .gemini
$WAKE = "$HOME\.agents-hub\skills\waking-agents\bin\wake.exe"
# 備援路徑：
# $WAKE = "$env:USERPROFILE\.claude\skills\waking-agents\bin\wake.exe"
# $WAKE = "$env:USERPROFILE\.gemini\config\skills\waking-agents\bin\wake.exe"

# PowerShell 以變數呼叫執行檔時，必須加上呼叫運算子 `&`：
& $WAKE status
```

```bash
# Bash / Zsh (macOS / Linux)：優先使用 .agents-hub，若未安裝則依序回退 .claude / .gemini
WAKE="$HOME/.agents-hub/skills/waking-agents/bin/wake"
# 備援路徑：
# WAKE="$HOME/.claude/skills/waking-agents/bin/wake"
# WAKE="$HOME/.gemini/config/skills/waking-agents/bin/wake"
```

- **旗標順序彈性**：所有子命令皆支援將旗標放在位置參數之前或之後（例如 `wake remove <rule-id> --home <dir>`）。
- **熱更新注意（Windows）**：更新正在執行的 `bin/wake.exe` 前，須先執行 `Stop-Process -Name wake` 讓 Sidecar（`restart_policy: always`）自動拉起新版；**嚴禁改動** `~/.gemini/antigravity/waking-agents/rules.json`。

## 三種平台無關原語與逃生口

`waking-agents` 只做本機「事件喚醒路由器（Event -> Match / Dedupe / Cooldown -> Wake Agent）」，外部平台認證與抓取交給呼叫端（`gh`、`gcloud`、專案腳本或反向代理）負責：

1. **本機檔案監聽（`--source fs`，預設）**：由 `fsnotify` 監聽目錄或單檔（單檔改盯父目錄防 atomic-save；遞迴模式自動掛載新建子目錄），預設防抖 `1s`。
2. **受保護本機推流與 NDJSON Pipe（`wake emit` / `wake emit --stdin`）**：單筆呼叫 `wake emit --source <name> --type <event_type>`，或讓外部程式每行輸出一筆 JSON 並 pipe 進 `wake emit --stdin`，透過僅綁定 `127.0.0.1`、並以 `0600` 權限 `daemon.token`／`daemon.addr` 保護的本機 IPC 送入事件匯流排。外部接入範例見 [docs/producers.md](docs/producers.md)（[English](docs/producers.en.md)）。
3. **Loopback Webhook Gateway（`--webhook`）**：於同一個 Loopback HTTP 伺服器開放 `POST /v1/webhooks/<rule_id>`，強制 per-rule Bearer 與／或 HMAC-SHA256 驗簽（fail-closed，絕不接受 `daemon.token` 旁路），支援完整 `EventEnvelope` JSON 或任意 JSON ＋ `X-Event-Type` / `X-Delivery-ID` 標頭，並僅投遞給目標規則。
- **逃生口（僅在目前對話內短暫等一次本機檔案變動）**：執行 `wake wait --path <dir>` 丟背景跑，不寫入 `rules.json` 也不依賴 Sidecar（逾時退出碼為 `2`）。

## 工作流程

複製此清單並逐項完成：

```text
- [ ] 1. 檢查喚醒服務狀態與 IPC 位址：$WAKE status
- [ ] 2. 若尚未註冊 Sidecar manifest，執行 $WAKE install-sidecar（絕不修改 config.json）
- [ ] 3. 新增喚醒規則：$WAKE add [options] --prompt <text>
- [ ] 4. 若是外部事件，讓專案自己的腳本 pipe 給 $WAKE emit --stdin 或推向 Webhook
- [ ] 5. 確認規則已啟用：$WAKE list
- [ ] 6. 若 Daemon running 為 false，引導使用者到 Automations Dashboard 啟用 Agent Wakeup
```

1. **檢查狀態與註冊 Sidecar**：
   - 先執行 `$WAKE status` 確認 `Daemon running: true`（需要對接 Webhook 或 IPC 時可讀 `ipc_addr` / `webhook_addr`）。
   - 若尚未建立 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json`，執行 `$WAKE install-sidecar`（嚴格不建立也不修改 `~/.gemini/config/config.json`）。
   - **禁止自行修改 `~/.gemini/config/config.json` 啟用 Sidecar**。若 `Daemon running: false`，仍可先寫入規則，再請使用者到 Automations Dashboard 手動啟用 **`Agent Wakeup`** 一次。
2. **設定規則與安全性紅線**：
   - 省略 `--session` 預設讀取 `ANTIGRAVITY_CONVERSATION_ID`；跨對話改用 `--session <id>`；開新對話用 `--new-conversation`。
   - 預設 `--once=true`（喚醒成功一次即停用；派送失敗會自動回滾並退避 `10s` 重試）；長期監聽才加 `--repeat`。
   - `fs` 規則必填 `--path`，可用 `--events` / `--glob` / `--ignore`（禁止 `--on`）；非 `fs` 規則以 `--source` 搭配 `--on`（如 `order.created,order.*`）與 `--filter key=val`（AND 邏輯，支援 `payload.*` / `meta.*` 點分路徑），預設防抖 `0s`、滑動去重窗 `--dedupe-window 60s`。
   - **憑證隔離與 Sidecar 環境注入紅線**：`--webhook-token-env` 與 `--webhook-hmac-env` **只能傳入環境變數名稱**（如 `WEBHOOK_HMAC_SECRET`），CLI 會拒絕明文 Token 前綴或含 `=`／空白的字串，`rules.json` 與 `events.jsonl` 絕不落地任何機密。另請注意常駐 `wake daemon` Sidecar 獨立於使用者終端機 shell，必須於 `sidecar.json` 的 `env` 欄位或作業系統使用者／系統級環境變數注入 `WEBHOOK_HMAC_SECRET` / `WEBHOOK_BEARER_TOKEN`（並重啟 Sidecar），否則 Webhook 會 fail-closed 回傳 `503`。
3. **檢視與清理**：
   - `$WAKE list --all`、`logs --tail 20`（5 MB 自動輪轉留最新 1,000 筆）。
   - `$WAKE disable <id>`、`enable <id>`、`remove <id>`、`prune --dry-run` / `prune --days 7`（絕不誤刪 `ACTIVE` 規則）。

## 常用指令速查

```bash
# 1. 狀態檢查（含 IPC / Webhook 位址）與初次註冊 Sidecar（不碰 config.json）
$WAKE --version
$WAKE status
$WAKE install-sidecar

# 2. 本機檔案監聽（fs，預設 --once=true、--as-user=true、--debounce 1s）
$WAKE add --name "新論文 PDF" --path "./downloads/papers" --glob "*.pdf" \
  --prompt "有新論文存進來了，請摘要重點：\n{{events}}"

# 3. 註冊非 fs 規則並由外部腳本透過 wake emit / --stdin 推入事件
$WAKE add --source gcs --on "object.updated" --filter bucket=my-bucket --repeat \
  --prompt "GCS 新物件：{{event.title}} (gen={{event.meta.generation}})"

echo '{"status":"ok"}' | $WAKE emit --source custom --type build.done \
  --title "Nightly build finished" --dedupe-key "build-42" --payload-file -

# 串流 NDJSON：每行一筆 EventEnvelope（省略 source/event_type 時套用旗標預設值）
my-watcher --ndjson | $WAKE emit --stdin --source gcs --type object.updated

# 4. Loopback Webhook Gateway 規則（Bearer + HMAC-SHA256，fail-closed）
$WAKE add --source app --on "order.created" --webhook \
  --webhook-token-env WEBHOOK_BEARER_TOKEN --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "收到 Webhook 事件（{{event.type}}）：{{event.title}}"

# 5. 免常駐逃生口與日常管理
$WAKE wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m
$WAKE list --all
$WAKE logs --tail 20
$WAKE prune --dry-run
```

## Prompt 樣板變數與截斷上限

未寫任何佔位符時，`wake` 會自動在訊息尾端附加事件摘要區塊。所有非 `fs` 事件變數皆受 UTF-8 rune 安全截斷保護（超出時附加 `...[truncated]`，總 Prompt 上限 **8,000 runes**）：

| 變數 | 說明與適用來源 | 字元上限（Runes） |
|---|---|---|
| `{{path}}` / `{{events}}` / `{{count}}` | 監聽路徑、異動或批次事件清單、聚合筆數（`fs` 與全來源） | 依總長上限 |
| `{{time}}` / `{{rule_id}}` / `{{rule_name}}` | 觸發時間（RFC3339）、規則 ID 與規則名稱（全來源） | 依總長上限 |
| `{{event.id}}` / `{{event.source}}` / `{{event.type}}` | 事件 ID、來源名稱、事件類型 | 依總長上限 |
| `{{event.actor}}` / `{{event.url}}` | 觸發者帳號、事件關聯 URL | 依總長上限 |
| `{{event.title}}` / `{{event.meta.<key>}}` | 事件標題、`Meta` 指定鍵值（支援點分路徑） | **256** |
| `{{event.summary}}` | 事件摘要 | **1,000** |
| `{{event.payload}}` | 壓縮後單行 JSON Payload | **2,000** |
