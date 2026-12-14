# 外部 Producer 與 Unix Pipe 組合指南

`waking-agents` 恪守 Unix 哲學：**只做好「本機事件喚醒路由器（Event -> Match / Dedupe / Cooldown -> Wake Agent）」這一件事**，不在主程式內建 GitHub、GCP 或 Discord 客戶端，也不託管第三方平台帳密。

外部世界怎麼登入與抓取資料，交給現成的 CLI（例如 `gh`、`gcloud`）、你的後端服務或簡短的腳本負責；只要透過標準輸出 pipe 進 `wake emit --stdin`，或呼叫 Loopback Webhook，就能共用同一套規則比對、滑動去重與 `agentapi` 喚醒機制。

**語言**：**繁體中文** | [English](producers.en.md)

---

## EventEnvelope 最小欄位規格

無論是 `wake emit`、`wake emit --stdin` 或 Loopback Webhook，內部統一正規化為 `EventEnvelope`：

| 欄位 | 必填 | 說明 |
|---|---|---|
| `source` | 是（`--stdin` 可由 CLI `--source` 補預設） | 事件來源名稱（例如 `gcs`、`github`、`app`、`ci`；上限 128 bytes，字元限 `a-z0-9._:/-`） |
| `event_type` | 是（`--stdin` 可由 CLI `--type` 補預設） | 事件類型（例如 `object.updated`、`pr.opened`、`order.created`；上限 128 bytes，字元限 `a-z0-9._:/-`） |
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

## 模式一：單次事件推流（`wake emit`）

適合訓練腳本、CI 步驟或測試腳本完成時直接回報：

```bash
# 1. 先註冊非 fs 規則
wake add --source custom --on build.done --repeat \
  --prompt "建置完成：{{event.title}} (status={{event.payload}})"

# 2. 腳本結束時送一筆事件
echo '{"passed":true,"duration_sec":42}' | wake emit \
  --source custom \
  --type build.done \
  --title "Nightly eval finished" \
  --dedupe-key "nightly-20261214" \
  --payload-file -
```

---

## 模式二：NDJSON Pipe 串流（`wake emit --stdin`）

當外部程式會持續或批次吐出事件時，每行輸出一筆 JSON 並直接 pipe 進 `wake emit --stdin`。若該行省略 `source` 或 `event_type`，會自動套用 CLI 旗標 `--source`／`--type` 作為預設值；單行格式錯誤只記錄於 stderr 並跳過該行，其餘合法事件仍會持續處理，直到 EOF 才以非零退出碼收尾。

### 範例 A：用既有 `gcloud` 監看 GCS Bucket 物件異動（零額外 OAuth 程式碼）

本機已經登入 `gcloud` 的專案，不需要把過期 token 塞進 Sidecar，直接讓專案自己的小迴圈定時查詢並 pipe 給 `wake emit --stdin`：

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

> **長跑輪詢的分工界線（無狀態去重 vs 有狀態游標）**：`wake` 的 `--dedupe-window` 存於 Daemon 記憶體中，用來抑制短期重試與連發重複（重啟 Sidecar 後即歸零）。若需要跨天或定時輪詢外部 API，請由呼叫端腳本自行記錄最後看過的 `generation`／游標並只在數值變化時才 `wake emit`。

### 範例 B：用現成 `gh` CLI 轉發 GitHub PR / Issue 事件

直接沿用已經完成認證的 `gh api` 或 `gh pr list`，免手動處理 PAT：

```bash
wake add --source github --on pr.opened --repeat \
  --prompt "PR #{{event.meta.number}}: {{event.title}} ({{event.url}})"

gh pr list --repo my-org/my-repo --state open --json number,title,url,author,updatedAt \
  | jq -c '.[] | {dedupe_key: ("pr-" + (.number|tostring) + "-" + .updatedAt), actor: .author.login, title: .title, url: .url, meta: {number: (.number|tostring)}}' \
  | wake emit --stdin --source github --type pr.opened
```

### 範例 C：極簡 Python NDJSON Producer（約 25 行，跨平台）

任何語言只要會 `print(json.dumps(...), flush=True)` 就能成為 `wake` 的事件來源：

```python
import json, subprocess, sys, time

WAKE = r"wake"  # 或填入完整執行檔路徑
proc = subprocess.Popen(
    [WAKE, "emit", "--stdin", "--source", "lab", "--type", "metric.ready"],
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

## 模式三：通用 Loopback Webhook（`--webhook`）

當事件來自雲端服務（例如 Cloud Run、反向代理或本地 Webhook 轉發器），可替規則啟用單獨驗證的 Loopback Webhook 端點（僅綁 `127.0.0.1`，絕不接受 `daemon.token` 旁路）：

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

### 瀏覽器跨域呼叫（選配 CORS 與 Private Network Access 白名單）

預設情況下，Loopback Webhook 不開放跨來源瀏覽器呼叫（`OPTIONS` preflight 回傳 `403`）。若需從特定網頁或瀏覽器擴充功能透過 `fetch` 觸發喚醒，可明確指定白名單 `--webhook-cors-origin`（可重複指定，嚴禁萬用字元 `*` 與 `null`）：

```bash
wake add --source browser --on video.ended,video.paused --repeat --expires-in 4h \
  --webhook --webhook-token-env WEBHOOK_BEARER_TOKEN \
  --webhook-cors-origin "https://app.example.com" \
  --prompt "瀏覽器事件（{{event.type}}）：{{event.title}}"
```

白名單內來源的 `OPTIONS` preflight 會回傳 `204 No Content` 並附帶 `Access-Control-Allow-Origin` 與 `Access-Control-Allow-Private-Network: true`；非白名單來源的 `OPTIONS` 與 `POST` 皆 fail-closed 回傳 `403`。

### 空跑驗證規則匹配與 Prompt 展開（`--dry-run`）

在實際接入外部腳本前，可加 `--dry-run`（支援單筆與 `--stdin`）驗證 `--on`、`--filter`、去重／冷卻狀態與 `{{event.*}}` 展開結果，完全不寫入快取、不記日誌也不發送喚醒訊息：

```bash
wake emit --source browser --type video.ended --title "Training" --dry-run --json
```
