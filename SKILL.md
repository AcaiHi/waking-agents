---
name: waking-agents
description: 讓 Agent 透過原生 Go 工具 wake 搭配常駐 Sidecar（Agent Wakeup）設定事件驅動喚醒規則，支援本機檔案監聽（fs）、受保護本機推流（wake emit）、Stdio NDJSON Connector（github、gcs、discord 或自訂腳本）與 Loopback Webhook Gateway，條件成立時透過 agentapi 喚醒指定對話、自己或開新對話。具備跨重啟熱重載、--on/--filter 匹配、dedupe_key 滑動去重、防抖冷卻、--secret-env 憑證隔離、5 MB 日誌輪轉與 wake prune，並附免常駐逃生口 wake wait。當使用者說「資料夾有變動叫醒我」「盯這個目錄」「有人開 PR 或 CI 失敗通知我」「GCS bucket 有新檔案叫醒我」「Discord 有訊息通知我」「設定 webhook 喚醒」「wake emit」「waking-agents」「wake」「agent wakeup」時使用。邊界：時間排程（cron）請用 /automation 或 /schedule；非互動式呼叫其他 Agent CLI 請用 calling-agents；工具執行前後攔截請用 hooks.json。
---

# 讓 Agent 設定事件喚醒（`waking-agents`）

透過原生編譯的 Go CLI `wake`，讓 Agent 自主管理本機檔案與外部來源（GitHub、GCS、Discord、Webhook、自訂腳本）的喚醒規則，並由單一常駐的 **`Agent Wakeup`** Sidecar 跨重啟運行、在條件成立時透過 `agentapi` 喚醒目標對話。直接執行執行檔即可，無需讀取原始碼。

## 執行檔與 Connector 路徑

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

## 四種接入路線與逃生口

1. **本機檔案監聽（`--source fs`，預設）**：由 `fsnotify` 監聽目錄或單檔（單檔改盯父目錄防 atomic-save；遞迴模式自動掛載新建子目錄），預設防抖 `1s`。
2. **受保護本機推流（`wake emit`）**：腳本或測試任務完成後直接執行 `wake emit --source <name> --type <event_type>`，透過僅綁定 `127.0.0.1`、並以 `0600` 權限 `daemon.token`／`daemon.addr` 保護的本機 IPC 送入事件匯流排。
3. **Stdio NDJSON Connector（`github`、`gcs`、`discord` 或自訂語言）**：由 Supervisor 依啟用規則自動啟動 `~/.gemini/antigravity/waking-agents/connectors/wake-source-<name>`（或 `connectors.json` 登錄檔／`PATH`），異常退出採 `1s -> 60s` 指數退避重啟；協議細節與 Python 範例見 [docs/connector-protocol.md](docs/connector-protocol.md)（[English](docs/connector-protocol.en.md)）。
4. **Loopback Webhook Gateway（`--webhook`）**：於同一個 Loopback HTTP 伺服器開放 `POST /v1/webhooks/<rule_id>`，強制 per-rule Bearer 與／或 HMAC-SHA256 驗簽（fail-closed，絕不接受 `daemon.token` 旁路），並僅投遞給目標規則。
- **逃生口（僅在目前對話內短暫等一次本機檔案變動）**：執行 `wake wait --path <dir>` 丟背景跑，不寫入 `rules.json` 也不依賴 Sidecar（逾時退出碼為 `2`）。

## 工作流程

複製此清單並逐項完成：

```text
- [ ] 1. 檢查喚醒服務狀態：$WAKE status
- [ ] 2. 若尚未註冊 Sidecar manifest，執行 $WAKE install-sidecar（絕不修改 config.json）
- [ ] 3. 若使用外部來源，先確認 Connector 或憑證環境變數：$WAKE connectors list
- [ ] 4. 新增喚醒規則：$WAKE add [options] --prompt <text>
- [ ] 5. 確認規則已啟用（必要時測試 Connector）：$WAKE list
- [ ] 6. 若 Daemon running 為 false，引導使用者到 Automations Dashboard 啟用 Agent Wakeup
```

1. **檢查狀態與註冊 Sidecar**：
   - 先執行 `$WAKE status` 確認 `Daemon running: true`。
   - 若尚未建立 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json`，執行 `$WAKE install-sidecar`（嚴格不建立也不修改 `~/.gemini/config/config.json`）。
   - **禁止自行修改 `~/.gemini/config/config.json` 啟用 Sidecar**。若 `Daemon running: false`，仍可先寫入規則，再請使用者到 Automations Dashboard 手動啟用 **`Agent Wakeup`** 一次。
2. **設定規則與安全性紅線**：
   - 省略 `--session` 預設讀取 `ANTIGRAVITY_CONVERSATION_ID`；跨對話改用 `--session <id>`；開新對話用 `--new-conversation`。
   - 預設 `--once=true`（喚醒成功一次即停用；派送失敗會自動回滾並退避 `10s` 重試）；長期監聽才加 `--repeat`。
   - `fs` 規則必填 `--path`，可用 `--events` / `--glob` / `--ignore`（禁止 `--on`）；非 `fs` 規則以 `--source` 搭配 `--on`（如 `pr.opened,pr.*`）與 `--filter key=val`（AND 邏輯，支援 `payload.*` / `meta.*` 點分路徑），預設防抖 `0s`、滑動去重窗 `--dedupe-window 60s`。
   - **憑證隔離紅線**：`--secret-env`、`--webhook-token-env`、`--webhook-hmac-env` **只能傳入環境變數名稱**（如 `GITHUB_TOKEN`），CLI 會拒絕明文 Token 前綴或含 `=`／空白的字串，`rules.json` 與 `events.jsonl` 絕不落地任何機密。
   - **防自我觸發**：`discord` Connector 強制丟棄 `author.bot == true` 與自身 `self_bot_id` 發出的訊息及執行緒；`github` Connector 預設忽略 Bot actor。
3. **檢視、測試與清理**：
   - `$WAKE list --all`、`logs --tail 20`（5 MB 自動輪轉留最新 1,000 筆）。
   - `$WAKE connectors list`、`connectors test <name> --on ... --filter ... --timeout 10s`。
   - `$WAKE disable <id>`、`enable <id>`、`remove <id>`、`prune --dry-run` / `prune --days 7`（絕不誤刪 `ACTIVE` 規則）。

## 常用指令速查

```bash
# 1. 狀態檢查與初次註冊 Sidecar（不碰 config.json）
$WAKE --version
$WAKE status
$WAKE install-sidecar

# 2. 本機檔案監聽（fs，預設 --once=true、--as-user=true、--debounce 1s）
$WAKE add --name "新論文 PDF" --path "./downloads/papers" --glob "*.pdf" \
  --prompt "有新論文存進來了，請摘要重點：\n{{events}}"

# 3. 外部 Connector 規則（GitHub / GCS / Discord，憑證僅寫入環境變數名稱）
$WAKE add --source github --on "pr.opened,check_run.failed" --filter repo=my-org/my-repo \
  --secret-env GITHUB_TOKEN --repeat --cooldown 30s \
  --prompt "PR/CI 更新：[{{event.type}}] {{event.title}} ({{event.url}})"

$WAKE add --source gcs --on "object.created,object.updated" --filter bucket=my-bucket,prefix=exports/ \
  --secret-env GCS_ACCESS_TOKEN --prompt "GCS 新物件：{{event.title}}"

$WAKE add --source discord --on "message.mention" --filter channel=1234567890 \
  --secret-env DISCORD_BOT_TOKEN --repeat --prompt "Discord 提及：{{event.actor}}: {{event.summary}}"

# 4. Loopback Webhook Gateway 規則（Bearer + HMAC-SHA256，fail-closed）
$WAKE add --source github --on "pr.opened" --webhook \
  --webhook-token-env WEBHOOK_BEARER_TOKEN --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "收到 Webhook 事件：{{event.title}}"

# 5. 受保護本機 IPC 主動推流（支援 stdin payload 與去重鍵）
echo '{"status":"ok"}' | $WAKE emit --source custom --type build.done \
  --title "Nightly build finished" --dedupe-key "build-42" --payload-file -

# 6. Connector 探索、測試與逃生口
$WAKE connectors list
$WAKE connectors test github --filter repo=my-org/my-repo --secret-env GITHUB_TOKEN --timeout 10s
$WAKE wait --path "./outputs" --glob "*.csv" --debounce 1s --timeout 30m
```

## Prompt 樣板變數與截斷上限

未寫任何佔位符時，`wake` 會自動在訊息尾端附加事件摘要區塊。所有非 `fs` 事件變數皆受 UTF-8 rune 安全截斷保護（超出時附加 `...[truncated]`，總 Prompt 上限 **8,000 runes**）：

| 變數 | 說明與適用來源 | 字元上限（Runes） |
|---|---|---|
| `{{path}}` / `{{events}}` / `{{count}}` | 監聽路徑、異動或批次事件清單、聚合筆數（`fs` 與全來源） | 依總長上限 |
| `{{time}}` / `{{rule_id}}` / `{{rule_name}}` | 觸發時間（RFC3339）、規則 ID 與規則名稱（全來源） | 依總長上限 |
| `{{event.id}}` / `{{event.source}}` / `{{event.type}}` | 事件 ID、來源名稱、正規化事件類型 | 依總長上限 |
| `{{event.actor}}` / `{{event.url}}` | 觸發者帳號、事件關聯 URL | 依總長上限 |
| `{{event.title}}` / `{{event.meta.<key>}}` | 事件標題、`Meta` 指定鍵值（支援點分路徑） | **256** |
| `{{event.summary}}` | 事件摘要 | **1,000** |
| `{{event.payload}}` | 壓縮後單行 JSON Payload | **2,000** |
