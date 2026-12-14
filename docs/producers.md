# 外部事件接入食譜（Producers Cookbook）

`waking-agents` 恪守 Unix 哲學：**只做好「本機事件喚醒路由器（Event -> Match / Dedupe / Cooldown -> Wake Agent）」這一件事**，不在主程式內建 GitHub、GCP、Google Drive、Discord 客戶端或瀏覽器 CORS 代理，也不託管第三方平台帳密。

外部世界如何認證、抓取資料、維持游標或處理瀏覽器跨域協定，統一交給外圍工具（`gh`、`gcloud`、`rclone`、簡短腳本、Browser Extension Native Messaging 或本機反向代理）負責；只要將標準 JSON 透過 pipe 送進 `wake emit --stdin`，或呼叫 Loopback Webhook，就能共用同一套規則比對、Rule TTL、滑動去重與 `agentapi` 喚醒機制。

**語言**：**繁體中文** | [English](producers.en.md)

---

## 食譜速查索引

| 來源／場景 | 推薦模式 | 核心工具／作法 |
|---|---|---|
| 建置腳本、測試或 Cron 完成回報 | 單次推流 `wake emit` | 腳本結束時直接呼叫 `wake emit` |
| Google Cloud Storage（`gs://`） | Pipe `wake emit --stdin` | 既有 `gcloud`（Bash `jq` 或 Windows PowerShell 原生） |
| GitHub PR / Issue | Pipe `wake emit --stdin` | 既有 `gh` CLI 輪詢或轉發 |
| Google Drive 檔案更新 | Pipe `wake emit --stdin` 或 Webhook | `rclone lsjson` / Drive API `changes` 游標輪詢，或 Apps Script 轉送 |
| Discord 頻道／Mention 訊息 | Pipe `wake emit --stdin` | 約 25 行 `discord.py`（內建 `author.bot` 護欄） |
| 任意自訂程式／實驗監控 | Pipe `wake emit --stdin` | 任何語言每行輸出 1 筆 JSON（NDJSON） |
| 雲端服務／後端即時事件 | Loopback Webhook `--webhook` | `POST 127.0.0.1:<port>/v1/webhooks/<rule_id>`（Bearer + HMAC） |
| 瀏覽器網頁／擴充功能事件 | 外圍接入（不膨脹核心） | **Recipe A**：Extension Native Messaging（推薦）；**Recipe B**：本機 Caddy 反向代理處理 CORS & PNA |

---

## EventEnvelope 最小欄位規格

無論是 `wake emit`、`wake emit --stdin` 或 Loopback Webhook，內部統一正規化為 `EventEnvelope`：

| 欄位 | 必填 | 說明 |
|---|---|---|
| `source` | 是（`--stdin` 可由 CLI `--source` 補預設） | 事件來源名稱（例如 `gcs`、`github`、`gdrive`、`discord`、`app`、`ci`；上限 128 bytes，字元限 `a-z0-9._:/-`） |
| `event_type` | 是（`--stdin` 可由 CLI `--type` 補預設） | 事件類型（例如 `object.updated`、`pr.opened`、`file.updated`、`message.mention`；上限 128 bytes，字元限 `a-z0-9._:/-`） |
| `id` | 否 | 事件 ID（省略時自動產生 `evt_...`） |
| `dedupe_key` | 否 | 滑動去重鍵（預設 `60s` 視窗內相同 key 不重複喚醒；上限 256 bytes，禁用控制字元與換行） |
| `timestamp` | 否 | RFC3339 時間戳記（省略時補當前時間） |
| `actor` | 否 | 觸發者或帳號 |
| `title` | 否 | 簡短標題（Prompt 展開上限 256 runes） |
| `url` | 否 | 關聯連結 |
| `summary` | 否 | 摘要文字（上限 1,000 runes） |
| `payload` | 否 | 任意 JSON 值（單行壓縮上限 2,000 runes；支援 `--filter payload.*` 點分過濾） |
| `meta` | 否 | 鍵值對（支援 `--filter meta.*` 與 `{{event.meta.<key>}}`） |

---

## 除錯黃金工作流：Rule TTL ＋ `wake emit --dry-run`

接入新 Producer 時，建議一律先加上臨時存活期（`--expires-in` 或 `--until`）並用 `--dry-run` 空跑驗證，避免規則漏關或樣板變數拼錯：

```bash
# 1. 建立帶 TTL 的重複規則（到期後 daemon 自動停用並釋放資源，之後可由 wake prune 回收）
wake add --source ci --on "build.done" --filter pipeline=42 --repeat --expires-in 4h \
  --prompt "建置完成：{{event.title}} (status={{event.meta.status}})"

# 2. 空跑驗證（支援單筆與 --stdin）：零副作用、不寫入去重快取、不寫日誌、不實際喚醒
wake emit --source ci --type build.done \
  --title "Nightly Suite" \
  --dedupe-key "nightly-42" \
  --meta pipeline=42,status=passed \
  --dry-run --json
```

`--dry-run` 會明確回傳：
- `results`：命中規則的預期狀態（`would_dispatch`、`deduped`、`cooldown_deferred`、`debounced`）與完整展開後的 `rendered_prompt`。
- `skipped`：同 `source` 下未命中規則的精確原因（例如 `event_type` 不符、`filter` 鍵缺失或值不符、規則已停用／過期／單次規則已完成）。
- 針對 `fs` 規則：`wake emit --source fs --dry-run` 會嚴格略過本機檔案規則（回傳 0 匹配），避免與 `fsnotify` 混用誤判。

---

## 食譜 1：CLI / Cron 單次事件推流（`wake emit`）

適合訓練腳本、CI 步驟或 Cron 任務完成時直接回報：

```bash
# 1. 註冊非 fs 規則（可選加 --expires-in 限制生命週期）
wake add --source custom --on build.done --repeat --expires-in 12h \
  --prompt "建置完成：{{event.title}} (payload={{event.payload}})"

# 2. 腳本結束時送一筆事件
echo '{"passed":true,"duration_sec":42}' | wake emit \
  --source custom \
  --type build.done \
  --title "Nightly eval finished" \
  --dedupe-key "nightly-20261214" \
  --payload-file -
```

---

## 食譜 2：NDJSON Pipe 串流（`wake emit --stdin`）

當外部程式會持續或批次吐出事件時，每行輸出一筆 JSON 並直接 pipe 進 `wake emit --stdin`。若該行省略 `source` 或 `event_type`，會自動套用 CLI 旗標 `--source`／`--type` 作為預設值；單行格式錯誤只記錄於 stderr 並跳過該行，其餘合法事件仍會持續處理，直到 EOF 才以非零退出碼收尾。

> **長跑輪詢的分工界線（無狀態去重 vs 有狀態游標）**：`wake` 的 `--dedupe-window` 存於 Daemon 記憶體中，用來抑制短期重試與連發重複（重啟 Sidecar 後即歸零）。跨天或定時輪詢外部 API 時，請由呼叫端腳本自行記錄最後看過的 `generation`／`pageToken`／時間戳游標，只在數值變化時才送出事件。

### 食譜 2A：Google Cloud Storage（`gs://`）— 既有 `gcloud` 零額外 OAuth

```bash
# 1. 註冊規則
wake add --source gcs --on object.updated --filter bucket=my-bucket --repeat \
  --prompt "GCS 檔案已更新：{{event.title}} (gen={{event.meta.generation}})"

# 2a. Bash / macOS / Linux（使用 jq）
gcloud storage objects list gs://my-bucket/submissions.json --format=json \
  | jq -c '.[] | {dedupe_key: ("gcs:" + .name + ":" + (.generation|tostring)), title: .name, meta: {bucket: .bucket, generation: (.generation|tostring)}, payload: .}' \
  | wake emit --stdin --source gcs --type object.updated
```

Windows PowerShell 免裝 `jq` 可直接用內建物件管線轉換：

```powershell
# 2b. Windows PowerShell 原生寫法（無需 jq，假設 wake 已安裝於 PATH）
gcloud storage objects describe gs://my-bucket/submissions.json --format="json(name,bucket,generation,metageneration,size)" |
  ConvertFrom-Json |
  ForEach-Object {
    [ordered]@{
      dedupe_key = "gcs:$($_.bucket)/$($_.name):$($_.generation):$($_.metageneration)"
      title      = "gs://$($_.bucket)/$($_.name)"
      meta       = @{ bucket = $_.bucket; generation = "$($_.generation)"; size = "$($_.size)" }
      payload    = $_
    } | ConvertTo-Json -Compress -Depth 6
  } |
  wake emit --stdin --source gcs --type object.updated
```

### 食譜 2B：GitHub PR / Issue — 既有 `gh` CLI 轉發

直接沿用已完成認證的 `gh pr list` 或 `gh api`，免手動託管 PAT：

```bash
wake add --source github --on pr.opened --repeat \
  --prompt "PR #{{event.meta.number}}: {{event.title}} ({{event.url}})"

gh pr list --repo my-org/my-repo --state open --json number,title,url,author,updatedAt \
  | jq -c '.[] | {dedupe_key: ("pr-" + (.number|tostring) + "-" + .updatedAt), actor: .author.login, title: .title, url: .url, meta: {number: (.number|tostring)}}' \
  | wake emit --stdin --source github --type pr.opened
```

### 食譜 2C：Google Drive 檔案更新 — `rclone` 游標輪詢或 Apps Script 轉送

使用已登入本機的 `rclone` 輪詢指定資料夾，呼叫端自行維護游標檔（最後看過的 `ModTime`），並以 `file_id + modifiedTime` 組成 `dedupe_key`：

```bash
# 1. 註冊規則
wake add --source gdrive --on file.updated --repeat \
  --prompt "Google Drive 檔案更新：{{event.title}} (id={{event.meta.file_id}}, mod={{event.meta.modified_time}})"

# 2. 以 rclone lsjson 掃描異動並對比呼叫端本地游標（僅送出比上次更新的檔案）
CURSOR_FILE="./.gdrive-cursor"
LAST_MOD="$(cat "$CURSOR_FILE" 2>/dev/null || echo '1970-01-01T00:00:00Z')"

rclone lsjson "gdrive:shared-reports" --files-only --recursive \
  | jq -c --arg since "$LAST_MOD" '
      .[] | select(.ModTime > $since)
      | {
          dedupe_key: ("gdrive:" + .ID + ":" + .ModTime),
          title: .Path,
          meta: {file_id: .ID, modified_time: .ModTime},
          payload: {id: .ID, path: .Path, size: .Size, mime: .MimeType}
        }' \
  | wake emit --stdin --source gdrive --type file.updated

# 更新本地游標（改用 Drive API changes.list 時則保存 nextStartPageToken）
date -u +"%Y-%m-%dT%H:%M:%SZ" > "$CURSOR_FILE"
```

若是雲端自動觸發（例如 Google Workspace 表單送出或定時觸發），也可在 Google Apps Script 透過 `UrlFetchApp.fetch` 搭配 HMAC-SHA256 轉送到你的雲端／隧道入口，再進到本機 Loopback Webhook（見食譜 3），同樣以 `file_id + modifiedTime` 帶入 `X-Delivery-ID`。

### 食譜 2D：Discord 頻道／Mention 監聽 — 極簡 `discord.py` Pipe

約 25 行 Python，把 `DISCORD_BOT_TOKEN` 留在呼叫端環境變數（絕不寫進 `rules.json`），並務必保留 `if message.author.bot: return` 防止機器人互相喚醒造成無限迴圈：

```bash
# 1. 註冊規則（可依頻道 ID 過濾）
wake add --source discord --on message.mention --filter channel_id=1234567890 --repeat \
  --prompt "Discord 提及 [{{event.actor}}]：{{event.summary}}"
```

```python
import json, os, subprocess, discord

intents = discord.Intents.default()
intents.message_content = True
client = discord.Client(intents=intents)
wake = subprocess.Popen(
    ["wake", "emit", "--stdin", "--source", "discord", "--type", "message.mention"],
    stdin=subprocess.PIPE,
    text=True,
)

@client.event
async def on_message(message: discord.Message):
    if message.author.bot:  # 必要護欄：嚴禁回應 Bot 自身或他人 Bot 訊息，防止無限迴圈
        return
    if client.user not in message.mentions:
        return
    event = {
        "dedupe_key": f"discord:{message.id}",
        "actor": str(message.author),
        "title": f"#{getattr(message.channel, 'name', message.channel.id)}",
        "summary": message.content,
        "meta": {"channel_id": str(message.channel.id), "message_id": str(message.id)},
    }
    wake.stdin.write(json.dumps(event, ensure_ascii=False) + "\n")
    wake.stdin.flush()

client.run(os.environ["DISCORD_BOT_TOKEN"])
```

### 食譜 2E：通用極簡 Python NDJSON Producer（跨平台）

任何語言只要會 `print(json.dumps(...), flush=True)` 就能成為 `wake` 的事件來源：

```python
import json, subprocess, sys, time

proc = subprocess.Popen(
    ["wake", "emit", "--stdin", "--source", "lab", "--type", "metric.ready"],
    stdin=subprocess.PIPE,
    text=True,
)
try:
    for epoch in range(1, 4):
        event = {
            "dedupe_key": f"exp-01-epoch-{epoch}",
            "title": f"Epoch {epoch} finished",
            "payload": {"epoch": epoch, "val_loss": round(0.5 / epoch, 4)},
        }
        proc.stdin.write(json.dumps(event, ensure_ascii=False) + "\n")
        proc.stdin.flush()
        time.sleep(1)
finally:
    proc.stdin.close()
    sys.exit(proc.wait())
```

---

## 食譜 3：通用 Loopback Webhook（`--webhook`）

當事件來自雲端服務（例如 Cloud Run、反向代理或本地 Webhook 轉發器），可替規則啟用單獨驗證的 Loopback Webhook 端點（僅綁 `127.0.0.1`、僅接受 `POST`，絕不接受 `daemon.token` 旁路，且已過期規則會直接回傳 `404`）：

```bash
# 1. 設定規則（憑證僅傳環境變數名稱）
wake add --source app --on order.created --repeat \
  --webhook --webhook-hmac-env WEBHOOK_HMAC_SECRET \
  --prompt "收到新訂單：{{event.title}} | {{event.payload}}"

# 2. 取得目前 daemon 監聽的本機 IPC / Webhook 位址
wake status --json
```

> **Sidecar 環境變數注入注意**：常駐 `wake daemon` Sidecar 是獨立於目前互動式終端機的子行程；只在目前 shell 執行 `export WEBHOOK_HMAC_SECRET=...` 或 `$env:WEBHOOK_HMAC_SECRET = ...` **不會**傳遞給已在背景執行的 Sidecar，Webhook 會因讀不到金鑰而 fail-closed 回傳 HTTP `503`。請在 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json` 的 `env` 欄位注入 `WEBHOOK_HMAC_SECRET` / `WEBHOOK_BEARER_TOKEN`（修改後重啟 Sidecar），或在啟動 Antigravity 前將其設為作業系統的使用者／系統級環境變數。

外部轉發器打進 `POST http://<ipc_addr>/v1/webhooks/<rule_id>` 時支援兩種格式：
- **完整 `EventEnvelope` JSON**（含頂層 `event_type` 欄位）：直接解析，`source` 省略時補該規則之 `source`，`dedupe_key` 省略時依序讀取 `X-Delivery-ID` / `X-Request-ID`。若第三方 JSON 未提供 `payload` 鍵但包含標準 11 鍵以外的自訂業務欄位，系統會自動將原始 JSON 保留進 `payload`，確保 `--filter payload.*` 與 `{{event.payload}}` 不遺失資料。
- **任意 JSON Body ＋ HTTP 標頭**：透過 `X-Event-Type` 指定事件類型（省略時預設為 `webhook.received`；上限 128 bytes，字元限 `a-zA-Z0-9._:/-`），透過 `X-Delivery-ID` 或 `X-Request-ID` 提供去重鍵（上限 256 bytes，禁用控制字元與換行），原始 JSON 會放入 `payload` 並支援 `--filter payload.*` 過濾；非法或超長標頭一律回傳 HTTP `400`。

```bash
BODY='{"order_id":"ord-101","amount":250}'
SIG="sha256=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "$WEBHOOK_HMAC_SECRET" -hex | awk '{print $2}')"

curl -sS -X POST "http://127.0.0.1:<port>/v1/webhooks/<rule_id>" \
  -H "Content-Type: application/json" \
  -H "X-Event-Type: order.created" \
  -H "X-Delivery-ID: order-20261214-01" \
  -H "X-Hub-Signature-256: $SIG" \
  -d "$BODY"
```

---

## 食譜 4：瀏覽器事件外圍接入（不膨脹核心）

為守住 `wake` 作為純 Unix 路由器的精簡邊界，核心 Loopback Webhook **刻意不內建瀏覽器 CORS 與 Chrome Private Network Access (PNA)**（`OPTIONS` 直接回傳 `405`）。若要從瀏覽器頁面或擴充功能觸發 Agent 喚醒，請依信任模型選用以下兩種外圍架構：

> **安全紅線 — 切勿在公開網頁前端內嵌 Secret**：任何寫在網頁 JavaScript、Userscript 或公開前端程式碼內的 Bearer Token 或 HMAC Secret 都可在瀏覽器 DevTools 一秒抽出，等同沒有驗證。**嚴禁**在公開網站前端存放 `WEBHOOK_BEARER_TOKEN` 或 `WEBHOOK_HMAC_SECRET`；涉及瀏覽器事件時，應優先採 **Recipe A（Native Messaging）**，或由你控管的本機／後端反向代理在伺服器端補簽（Recipe B）。

### Recipe A（推薦）：Browser Extension Native Messaging 直接 pipe `wake emit --stdin`

透過 Chrome / Edge / Firefox 原生支援的 **Native Messaging** 機制，由擴充功能背景腳本把事件傳給本機極簡 Host 程式，直接轉送進 `wake emit --stdin`：
- **零 HTTP 端口曝露**：完全走 OS stdin/stdout 管線，不需處理 CORS、PNA 或 TLS。
- **零 Secret 曝露**：擴充功能完全不需要知道 `daemon.token` 或 Webhook 金鑰；本機 `wake emit` 自動讀取 `0600` 權限的 `daemon.token`。
- **嚴格來源鎖定**：Native Messaging Manifest 的 `allowed_origins` 由作業系統強制限定只允許你自己的擴充功能 ID 呼叫。

本機 Native Messaging Host 極簡範例（Python，約 20 行）：

```python
#!/usr/bin/env python3
import json, struct, subprocess, sys

wake = subprocess.Popen(
    ["wake", "emit", "--stdin", "--source", "browser", "--type", "tab.event"],
    stdin=subprocess.PIPE,
    text=True,
)
while True:
    raw_len = sys.stdin.buffer.read(4)
    if len(raw_len) < 4:
        break
    msg_len = struct.unpack("<I", raw_len)[0]
    msg = json.loads(sys.stdin.buffer.read(msg_len).decode("utf-8"))
    wake.stdin.write(json.dumps(msg, ensure_ascii=False) + "\n")
    wake.stdin.flush()
    ack = json.dumps({"ok": True}).encode("utf-8")
    sys.stdout.buffer.write(struct.pack("<I", len(ack)) + ack)
    sys.stdout.buffer.flush()
```

### Recipe B：外掛本機反向代理（Caddy）處理 CORS 與 Chrome PNA

若你正在開發本機 Web App 或受信任的內部前端工具，必須從瀏覽器直接送出 `fetch`，請在 `wake` 外圍掛一層輕量本機反向代理（如 Caddy）統一處理明確白名單 `Origin`、`OPTIONS` preflight、`Access-Control-Allow-Private-Network: true`，並在代理層注入認證標頭後轉發至 `127.0.0.1:<wake_port>`（前端依然不存放機密）：

```caddyfile
127.0.0.1:18443 {
    @allowed_origin header Origin https://app.example.com

    @preflight {
        method OPTIONS
        header Origin https://app.example.com
    }
    handle @preflight {
        header Access-Control-Allow-Origin "https://app.example.com"
        header Access-Control-Allow-Methods "POST, OPTIONS"
        header Access-Control-Allow-Headers "Content-Type, X-Event-Type, X-Delivery-ID"
        header Access-Control-Allow-Private-Network "true"
        header Vary "Origin, Access-Control-Request-Method, Access-Control-Request-Headers, Access-Control-Request-Private-Network"
        respond 204
    }

    handle @allowed_origin {
        header Access-Control-Allow-Origin "https://app.example.com"
        header Vary "Origin"
        reverse_proxy 127.0.0.1:<wake_port> {
            # 由本機代理層注入 Bearer Token，避免寫死在瀏覽器前端
            header_up Authorization "Bearer {$WEBHOOK_BEARER_TOKEN}"
        }
    }

    respond 403
}
```

搭配帶 TTL 的規則與 `--dry-run` 驗證，即可在不污染核心路由器程式碼的前提下，安全接入任意瀏覽器或桌面工作流。
