# waking-agents v2.0.0 Connector Protocol 規格文件

**繁體中文** | [English](connector-protocol.en.md)

`waking-agents` v2.0.0 將既有的本機檔案系統監聽器（`fsnotify`）擴展為可插拔的事件匯流排（Event Bus）與語言無關的 Connector 框架。外部事件可透過三條互補的接入路徑送入 `Agent Wakeup` 常駐服務（Daemon），並統一正規化為 `EventEnvelope`，經由相同的 `--on`、`--filter`、滑動 `dedupe_key` 去重、防抖／冷卻合併與 UTF-8 安全樣板截斷管線派送至目標會話。

主程式 `wake`（`src/go.mod`）不依賴任何第三方重量級框架，也不綁定特定雲端 SDK；任何語言只要能讀寫標準輸入輸出（Stdio NDJSON）、呼叫 CLI（`wake emit`），或發送本機 HTTP POST（Webhook Gateway），都能零門檻接入。

---

## 目錄

- [1. 三大事件接入路徑總覽](#1-三大事件接入路徑總覽)
- [2. 統一事件信封（EventEnvelope）Schema](#2-統一事件信封eventenvelope-schema)
- [3. 路徑一：Stdio NDJSON Connector Supervisor](#3-路徑一stdio-ndjson-connector-supervisor)
  - [3.1 探索優先順序與 `connectors.json` 登錄檔](#31-探索優先順序與-connectorsjson-登錄檔)
  - [3.2 Stdin `RuleConfig` JSON Schema](#32-stdin-ruleconfig-json-schema)
  - [3.3 Stdout NDJSON `EventEnvelope` 串流規範](#33-stdout-ndjson-eventenvelope-串流規範)
  - [3.4 Stderr 日誌收錄格式](#34-stderr-日誌收錄格式)
  - [3.5 生命週期、指數退避與 3 秒優雅關閉](#35-生命週期指數退避與-3-秒優雅關閉)
  - [3.6 完整 30 行 Python Stdio NDJSON Connector 範例](#36-完整-30-行-python-stdio-ndjson-connector-範例)
  - [3.7 探索與離線測試指令（`wake connectors`）](#37-探索與離線測試指令wake-connectors)
- [4. 路徑二：`wake emit` 與受保護本機 IPC](#4-路徑二wake-emit-與受保護本機-ipc)
- [5. 路徑三：Loopback Webhook Gateway](#5-路徑三loopback-webhook-gateway)
- [6. `--secret-env` 憑證隔離與安全邊界](#6---secret-env-憑證隔離與安全邊界)
- [7. 官方示範 Connector 與 EventBus 匹配／截斷規格](#7-官方示範-connector-與-eventbus-匹配截斷規格)

---

## 1. 三大事件接入路徑總覽

| 接入路徑 | 傳輸協定 | 路由隔離函式 | 認證與安全邊界 | 適用場景 |
|---|---|---|---|---|
| **Stdio NDJSON Supervisor** | 子程序 `stdin` / `stdout` / `stderr` | `EventBus.IngestRule`（嚴格單規則隔離） | 記憶體內解析 `--secret-env`，無 shell 注入 | 長駐輪詢或 WebSocket 串流（如 `github`、`gcs`、`discord`、自訂 Python 腳本） |
| **`wake emit` Loopback IPC** | 本機 HTTP (`POST /v1/emit`) | `EventBus.Ingest`（廣播所有匹配非 `fs` 規則） | 僅綁 `127.0.0.1` + `0600` `daemon.token`（常數時間比對） | 腳本、CI Hook、背景任務完成時主動推流事件 |
| **Loopback Webhook Gateway** | 本機 HTTP (`POST /v1/webhooks/{rule_id}`) | `EventBus.IngestRule`（嚴格單規則隔離） | Fail-closed 每規則獨立 Bearer + HMAC-SHA256 `X-Hub-Signature-256`（拒收 `daemon.token`） | 經本機反向代理（如 Tailscale Funnel／Cloudflare Tunnel）轉發之 GitHub 或第三方 Webhook |

> 注意：`rules.json` 中省略 `source` 欄位或設為 `"fs"` 的規則仍完全由既有 `fsnotify` 監聽器處理，維持 100% 向後相容；三條 v2 接入路徑僅處理 `source != "fs"` 的啟用規則。

---

## 2. 統一事件信封（EventEnvelope）Schema

所有來源的事件進入 Event Bus 時皆須符合以下 11 個欄位的 `EventEnvelope` JSON 結構：

```json
{
  "id": "evt_9f8e7d6c5b4a3210",
  "source": "github",
  "event_type": "pr.opened",
  "dedupe_key": "github:AcaiHi/waking-agents:pr:42:opened",
  "timestamp": "2026-12-13T18:00:00Z",
  "actor": "octocat",
  "title": "feat: support pluggable connectors",
  "url": "https://github.com/AcaiHi/waking-agents/pull/42",
  "summary": "Opened PR #42 on AcaiHi/waking-agents",
  "payload": {
    "repository": { "full_name": "AcaiHi/waking-agents" },
    "number": 42,
    "labels": ["enhancement"]
  },
  "meta": {
    "repo": "AcaiHi/waking-agents",
    "base_ref": "main"
  }
}
```

### 欄位完整定義與正規化規則

| 欄位 | 型別 | 必填 | 正規化與預設行為 |
|---|---|---|---|
| `id` | `string` | 否 | 若為空或僅空白，Event Bus 自動填入 `"evt_" + 16 位隨機十六進位字元`。 |
| `source` | `string` | **是** | 執行 `strings.ToLower(strings.TrimSpace(...))`。Connector `stdout` 若省略可由 Supervisor 補上規則之 `source`；若明確提供且與規則不符則記錄 `warn:` 並丟棄。 |
| `event_type` | `string` | **是** | 執行 `strings.ToLower(strings.TrimSpace(...))`，不可為空。 |
| `dedupe_key` | `string` | 否 | 非空時啟用規則級 `(rule_id, dedupe_key)` 滑動去重窗；省略時不進行去重。 |
| `timestamp` | `string` | 否 | 須為合法 `RFC3339` 或 `RFC3339Nano` 時間字串；省略時自動填入目前 UTC/本地 `RFC3339` 時間。非法格式會被拒收。 |
| `actor` | `string` | 否 | 事件觸發者或發送者識別名稱（可供 `{{event.actor}}` 與 `--filter actor=...` 使用）。 |
| `title` | `string` | 否 | 事件簡短標題（`{{event.title}}` 展開上限 256 runes）。 |
| `url` | `string` | 否 | 相關連結（`{{event.url}}`）。 |
| `summary` | `string` | 否 | 人類可讀摘要（`{{event.summary}}` 展開上限 1,000 runes）。 |
| `payload` | JSON Value | 否 | 任意合法 JSON 物件、陣列、數字、布林或字串；上限 **1 MiB**。透過 `wake emit --payload` 傳入非 JSON 純文字時會自動包裝為 JSON 字串。 |
| `meta` | `object` | 否 | 任意結構化鍵值對（`map[string]any`），供 `--filter` 與 `{{event.meta.<key>}}` 使用。 |

---

## 3. 路徑一：Stdio NDJSON Connector Supervisor

當 `rules.json` 中某條啟用規則之 `source != "fs"`、且未將控制權交給純 Webhook 模式（`webhook.enabled == true` 且未設定 `connector_config.enable_connector = true`）時，Daemon 內的 `ConnectorSupervisor` 會依規則生命週期自動管理對應的外部子程序。

### 3.1 探索優先順序與 `connectors.json` 登錄檔

Supervisor 與 `wake connectors` 依以下嚴格優先順序解析 `<name>`（小寫正規化，禁止含 `/`、`\`、`..`）：

1. **`<home>/connectors.json` 登錄檔**（`origin: "registry"`，最高優先）
2. **`<home>/connectors/wake-source-<name>`**（`origin: "dir"`；Windows 優先檢查 `.exe` 後再檢查無副檔名檔案）
3. **系統 `PATH` 中的 `wake-source-<name>`**（`origin: "path"`）

預設 `<home>` 為 `~/.gemini/antigravity/waking-agents`（可透過 `WAKE_HOME` 或 `--home` 覆寫）。

`<home>/connectors.json` 格式如下：

```json
{
  "connectors": {
    "custom": {
      "command": "python3",
      "args": ["/path/to/my_connector.py"]
    },
    "github": {
      "command": "/usr/local/bin/wake-source-github",
      "args": []
    }
  }
}
```

- **禁止 Shell 展開**：Supervisor 一律直接呼叫 `exec.CommandContext(procCtx, command, args...)`，絕不透過 `sh -c` 或 `cmd /c` 啟動子程序，避免指令注入與 Windows 引號截斷問題。
- **Push-only 相容**：若上述三處皆找不到對應的 Connector，Supervisor 會將該規則標記為 `push_only`，維持規則啟用狀態以等待 `wake emit` 推流，不會進入錯誤或重啟迴圈。

### 3.2 Stdin `RuleConfig` JSON Schema

Supervisor 啟動子程序後，會立即透過 `stdin` 寫入**單行 JSON**（以 `\n` 結尾），並**保持 `stdin` 管道開啟**直到需要關閉子程序為止：

```json
{"protocol_version":1,"rule_id":"w-abc123","source":"github","on":["pr.opened","pr.*"],"filter":{"repo":"AcaiHi/waking-agents"},"config":{"poll_interval":"30s","emit_initial":false},"secret_env":"GITHUB_TOKEN","secret":"..."}
```

| 欄位 | 型別 | 說明 |
|---|---|---|
| `protocol_version` | `int` | 協定版本，現行固定為 `1`。 |
| `rule_id` | `string` | 所屬規則 ID（`rules.json` 中的 `id`）。 |
| `source` | `string` | 正規化後的小寫來源名稱。 |
| `on` | `[]string` | 規則設定的 `--on` 事件類型清單（選填，省略時表示接受所有類型）。 |
| `filter` | `map[string]string` | 規則設定的 `--filter` 鍵值對（選填）。 |
| `config` | `map[string]any` | 來自規則 `connector_config` 欄位的額外參數物件（若未設定則為 `{}`）。 |
| `secret_env` | `string` | 規則登記的環境變數名稱（選填）。 |
| `secret` | `string` | Supervisor 於啟動前在記憶體中讀取 `os.Getenv(secret_env)` 後填入的秘密值（選填；僅於記憶體管道傳遞，嚴禁落地磁碟或寫入任何日誌）。 |

### 3.3 Stdout NDJSON `EventEnvelope` 串流規範

Connector 須透過 `stdout` 輸出 **NDJSON（Newline-Delimited JSON）**：

- 每行恰好一筆完整的 `EventEnvelope` JSON 物件，結尾必須為 `\n`（Windows `\r\n` 亦可容錯剝除），並立即 **flush** 緩衝區。
- 單行緩衝上限為 **2 MiB**（`maxConnectorLineBytes = 2 << 20`）；超過上限的單行會被安全排空並記錄 `warn:` 後繼續讀取後續行。
- 空白行會被略過；無法解析為合法 JSON、格式不合、或 `source` 與所屬規則不符的紀錄會輸出 `warn:` 日誌並忽略，不會導致 Supervisor 崩潰。
- 所有合法事件均透過 **`EventBus.IngestRule(ctx, rule.ID, env)`** 投遞，**嚴格隔離至啟動該子程序的單一 `rule_id`**，不會跨規則廣播。
- 若規則設有 `once: true` 且派送成功，Supervisor 會主動對該規則子程序發起優雅關閉。

### 3.4 Stderr 日誌收錄格式

Connector 的診斷訊息、錯誤與啟動狀態應一律輸出至 `stderr`（嚴禁輸出至 `stdout`，以免汙染 NDJSON 事件串流）：

- Supervisor 逐行讀取 `stderr`（單行緩衝上限 **512 KiB**）。
- 每行自動加上前綴後寫入 Daemon 日誌：

```text
[connector=<name> rule=<id>] <stderr 原始單行內容>
```

- **嚴禁在 `stderr` 印出 `cfg["secret"]` 明文**。

### 3.5 生命週期、指數退避與 3 秒優雅關閉

1. **啟動前憑證檢查（防 Crash-Loop）**：
   - 若規則設定了 `secret_env`，Supervisor 在每次 `spawn` 前都會檢查該環境變數是否存在且非空。
   - 若未設定或為空字串，Supervisor **不會啟動子程序**，而是將僅含變數名稱的非機密訊息（`missing or empty env var <VAR>`）寫入 `rule.LastError` 與日誌，避免無限 crash-loop。
2. **規則熱重載隔離**：
   - Supervisor 以 `ruleConfigFingerprint(rule)` 判斷設定是否變更；更新 `triggered_count`、`last_triggered_at`、`last_status` 等執行統計不會重啟子程序。
3. **Stdin-EOF 3 秒優雅關閉**：
   - 當規則被停用、移除、設定變更或 Daemon 關閉時，Supervisor **不會立即殺死子程序**（`procCtx` 獨立於 `daemonCtx`）：
     1. 關閉子程序的 `stdin` 管道，作為跨平台優雅關閉訊號。
     2. 啟動 **3 秒寬限計時器**（`defaultConnectorGraceTimeout = 3s`）。
     3. 若子程序未在 3 秒內結束，才呼叫 `procCancel()` 強制終止。
     4. 嚴格等待 `stdout` / `stderr` 讀取協程全數排空結束（`ioWG.Wait()`）後，才呼叫 `cmd.Wait()` 回收程序。
4. **指數退避重啟（Exponential Backoff）**：
   - 若規則仍為啟用且非主動關閉下子程序異常退出，Supervisor 以指數退避重啟：
     `1s -> 2s -> 4s -> 8s -> 16s -> 32s -> 60s`（上限 **60 秒**）。
   - 若子程序連續穩定運行滿 **60 秒** 以上後才退出，退避時間重設回 **1 秒**。

### 3.6 完整 30 行 Python Stdio NDJSON Connector 範例

以下範例僅使用 Python 標準函式庫（`datetime`、`json`、`sys`、`threading`、`time`），示範如何讀取 `stdin` 的 `RuleConfig`、監聽 `stdin` EOF 並在收到關閉訊號時於 3 秒內結束、將日誌安全輸出至 `stderr`，以及透過 `stdout` 發送合法的 `EventEnvelope` NDJSON：

```python
#!/usr/bin/env python3
import datetime, json, sys, threading, time

line = sys.stdin.readline()
if not line:
    sys.exit(0)
cfg = json.loads(line)
source = cfg.get("source") or "custom"
interval = float((cfg.get("config") or {}).get("poll_interval_sec", 5))
print(f"started rule={cfg.get('rule_id')} has_secret={bool(cfg.get('secret'))}", file=sys.stderr, flush=True)

stop = threading.Event()
threading.Thread(target=lambda: (sys.stdin.read(), stop.set()), daemon=True).start()

seq = 0
while not stop.is_set():
    seq += 1
    env = {
        "id": f"evt_{cfg.get('rule_id', 'py')}_{seq}",
        "source": source,
        "event_type": "heartbeat.tick",
        "dedupe_key": f"{source}:{cfg.get('rule_id')}:{seq}",
        "timestamp": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "actor": "python-connector",
        "title": f"Tick #{seq}",
        "url": "https://example.com/events/" + str(seq),
        "summary": "Periodic synthetic event from Python stdio connector",
        "payload": {"seq": seq, "unix": int(time.time()), "filter": cfg.get("filter") or {}},
        "meta": {"protocol_version": cfg.get("protocol_version", 1)},
    }
    print(json.dumps(env, ensure_ascii=False), file=sys.stdout, flush=True)
    stop.wait(interval)
```

將此腳本登記至 `~/.gemini/antigravity/waking-agents/connectors.json`（使用 `"source": "custom"`）即可立即透過 `wake connectors test custom` 驗證。

### 3.7 探索與離線測試指令（`wake connectors`）

```bash
# 列出所有已探索到的 Connector（含 origin、啟用規則數與即時狀態）
wake connectors list [--home <dir>] [--json]

# 依 Stdio NDJSON 協議單次試跑目標 Connector（預設 10s 後關閉 stdin 優雅結束）
wake connectors test <name> \
  [--rule <rule-id>] \
  [--on <t1,t2>] \
  [--filter <k=v>] \
  [--secret-env <VAR>] \
  [--timeout 10s] \
  [--home <dir>] \
  [--json]
```

---

## 4. 路徑二：`wake emit` 與受保護本機 IPC

任何腳本或 CLI 工具可透過 `wake emit`（或直接向本機 IPC HTTP 端點送出請求）將事件推入 Event Bus。

### 本機 IPC 安全啟動順序與認證檔案

Daemon 啟動 IPC Server 時嚴格遵守以下順序，防止熱重啟期間讀到新位址卻搭配舊 Token：

1. 使用密碼學亂數（`crypto/rand`）產生 32-byte 隨機 Token（64 字元十六進位字串），以 `0600` 權限原子寫入 `<home>/daemon.token`。
2. 綁定監聽位址（預設 `127.0.0.1:0`，可由 `--listen` 或 `WAKE_IPC_ADDR` 覆寫，且強制驗證必須為 `127.0.0.1`、`::1` 或 `localhost`）。
3. 啟動 `http.Server`（`ReadHeaderTimeout: 5s`）。
4. 最後才以 `0600` 權限原子寫入實際綁定之 `host:port` 至 `<home>/daemon.addr`。
5. Daemon 優雅關閉時會停止 HTTP Server（5 秒逾時）並移除 `daemon.addr`、`daemon.token` 與 `daemon.json`。

### HTTP 端點契約

所有端點皆須攜帶 `Authorization: Bearer <token>`（以常數時間比對 `crypto/subtle.ConstantTimeCompare` 驗證，失敗回傳 `401 Unauthorized`）：

- **`GET /v1/health`**：回傳 `{"ok":true,"pid":...,"active_rules":...,"connectors":0}`（絕不回傳 Token）。
- **`GET /v1/connectors`**：回傳目前 Supervisor 管理的 Connector 執行期狀態清單（`connectors` 陣列）。
- **`POST /v1/emit`**：
  - 請求內文上限 **1 MiB**（`http.MaxBytesReader`；超過回傳 `413`）。
  - 解析並正規化 `EventEnvelope`（不合法回傳 `400`）。
  - 呼叫 **`EventBus.Ingest(ctx, env)`** 廣播至所有啟用且匹配 `(source, --on, --filter)` 的非 `fs` 規則，回傳 HTTP `200`：

```json
{
  "event_id": "evt_9f8e7d6c5b4a3210",
  "matched_rules": 1,
  "results": [
    {
      "rule_id": "w-abc123",
      "status": "dispatched",
      "target_mode": "session",
      "session_id": "sess-example"
    }
  ]
}
```

### `wake emit` CLI 用法與結束碼

```bash
wake emit \
  --source custom \
  --type build.done \
  --actor ci-runner \
  --title "Build #42 passed" \
  --dedupe-key "build:42" \
  --payload '{"status":"green"}' \
  --meta branch=main
```

- 支援 `--payload-file -` 從 `stdin` 讀取內容（上限 1 MiB，與 `--payload` 互斥）。
- HTTP Client 逾時設為 **45 秒**（高於 `AgentAPIDispatcher` 的 30 秒逾時），確保能等待真實派送結果。
- 狀態值包含 `dispatched`、`deduped`、`cooldown_deferred`、`debounced`（附 `retry_after`）與 `error`。若任一匹配規則回傳 `error`，`wake emit` 會印出錯誤細節並以結束碼 **1** 退出；其餘狀況（含無匹配規則）回傳結束碼 **0**。

---

## 5. 路徑三：Loopback Webhook Gateway

Loopback Webhook Gateway 預設與本機 IPC 共用同一個 `http.ServeMux` 與監聽位址（亦可於 `wake daemon --webhook-addr 127.0.0.1:<port>` 或 `WAKE_WEBHOOK_ADDR` 指定獨立 Loopback 位址，同樣強制驗證為 `127.0.0.1`、`::1` 或 `localhost`）。

### 路由與 Fail-Closed 驗證流程

- 路由：`POST /v1/webhooks/{rule_id}`（別名 `POST /webhooks/{rule_id}`）。
- **嚴格隔離**：僅使用該條規則自身的憑證驗證，**絕不接受 `daemon.token` 作為旁路**。

驗證步驟依序執行（先以 `1 MiB` 上限讀取原始請求位元組 `rawBody`）：

1. **規則查找**：尋找啟用中、`source != "fs"` 且 `webhook.enabled == true` 的目標 `{rule_id}`；不存在或停用回傳 `404 Not Found`。
2. **設定檢查（Fail-Closed）**：
   - 若 `webhook.token_env` 與 `webhook.hmac_secret_env` 兩者皆為空，或環境變數名稱不合法，回傳 `403 Forbidden`。
   - 若已設定之 `token_env` 或 `hmac_secret_env` 在執行期未設定或為空字串（`os.Getenv(...) == ""`），回傳 `503 Service Unavailable`，**嚴禁以空字串比對或跳過驗簽**。
3. **Bearer Token 驗證**（有設定 `token_env` 時）：驗證 `Authorization: Bearer <secret>`（常數時間比對），失敗回傳 `401 Unauthorized`。
4. **HMAC-SHA256 簽章驗證**（有設定 `hmac_secret_env` 時）：讀取 Header（預設 `X-Hub-Signature-256`，可由 `--webhook-sig-header` 自訂），格式必須為 `sha256=<64 字元十六進位>`，以 `rawBody` 計算 HMAC-SHA256 並用 `hmac.Equal` 常數時間比對，失敗回傳 `401 Unauthorized`。
5. **事件正規化**：
   - **GitHub Webhook**（偵測到 `X-GitHub-Event` 標頭）：自動設為 `source="github"`、以 `X-GitHub-Delivery` 作為 `dedupe_key`，萃取 `actor`、`title`、`url`、`summary`、`meta`，並將事件型別統一映射：
     - `pull_request`：`opened` -> `pr.opened`、`review_requested` -> `pr.review_requested`、`synchronize`/`edited`/`reopened` -> `pr.updated`、`closed`（`merged == true` -> `pr.merged`，否則 `pr.closed`）
     - `issues`：`opened` -> `issue.opened`、其餘 `<action>` -> `issue.<action>`
     - `issue_comment`：`created` -> `issue_comment.created`
     - `check_run`：`conclusion` 為 `failure`/`timed_out`/`action_required` -> `check_run.failed`，否則 `check_run.<action>`
     - 其餘事件：`action` 非空時為 `<github_event>.<action>`，否則 `<github_event>`
   - **通用 JSON Webhook**：若 JSON 含非空 `event_type` 則直接反序列化為 `EventEnvelope`（省略 `source` 時自動補上規則之 `source`，省略 `dedupe_key` 時嘗試讀取 `X-Delivery-ID` / `X-Request-ID`）；否則將完整 JSON 包裝為 `payload` 並設 `event_type="webhook.received"`。
6. **單規則投遞**：透過 **`EventBus.IngestRule(ctx, rule.ID, env)`** 僅投遞給目標 `{rule_id}`，回傳包含 `event_id`、`rule_id`、`source`、`event_type`、`status` 的 JSON 回應。

---

## 6. `--secret-env` 憑證隔離與安全邊界

為確保憑證與 Token 絕不外洩至磁碟設定檔或稽核日誌，CLI 與執行期強制實施以下隔離：

1. **僅儲存環境變數名稱**：`--secret-env`、`--webhook-token-env`、`--webhook-hmac-env` 於 `rules.json` 僅紀錄環境變數名稱字串（如 `GITHUB_TOKEN`），絕不儲存實際密鑰。
2. **阻擋明文 Token 誤傳**：所有環境變數旗標均通過 `validateEnvVarName` 驗證：必須符合 `^[A-Za-z_][A-Za-z0-9_]*$`，且明確拒絕含空白、`=` 或已知明文 Token 前綴／格式（`ghp_`、`gho_`、`ghu_`、`ghs_`、`ghr_`、`github_pat_`、`glpat-`、`xoxb-`、`xoxp-`、`sk-`、`AKIA`、`AIza`、`ya29.`、`eyJ`）。
3. **記憶體專用傳遞**：Stdio Connector 僅透過父子程序記憶體 `stdin` 管道接收 `secret`；Webhook Secret 僅在 Daemon 記憶體中驗簽；`events.jsonl` 僅紀錄 `source`、`event_type`、`event_id`、`dedupe_key` 與簡短摘要，不落地任何憑證或完整原始 payload。

---

## 7. 官方示範 Connector 與 EventBus 匹配／截斷規格

### 官方示範 Connector（位於獨立模組 `connectors/`）

| 執行檔 | 來源與協定 | 預設輪詢／連線設定 | 關鍵防洗版與過濾設計 |
|---|---|---|---|
| `wake-source-github` | GitHub REST API（`net/http`） | `poll_interval=30s`、`emit_initial=false` | `ETag`/`If-None-Match` 節流、支援 `repo`（`owner/name`）與 `check_ref`、預設忽略 `Bot`/`[bot]` actor（可用 `include_bots=true` 覆寫）、決定性 `dedupe_key` |
| `wake-source-gcs` | Google Cloud Storage JSON API（`net/http`） | `poll_interval=15s`、`emit_initial=false` | 追蹤 `(object, generation, metageneration)`、支援 `bucket`/`object`/`prefix` 與 `exact_object`、首次掃描僅建基線不重放歷史物件 |
| `wake-source-discord` | Discord Gateway v10 WebSocket | `reconnect_delay=1s..60s`、`intents=33281` | 支援 `Hello`/`Identify`/`Heartbeat`/`ACK`/`Resume`、Missed-ACK 殭屍連線偵測重連、強制過濾 `author.bot` 與 `self_bot_id` 自我觸發（`MESSAGE_CREATE`/`THREAD_CREATE`） |

### EventBus 匹配、去重與截斷規格

- **`--on` 事件類型匹配**：支援精確比對與字尾萬用字元（如 `pr.*`）；空清單或 `*` 匹配所有事件類型。
- **`--filter` 鍵值匹配**：採 AND 邏輯，支援頂層欄位（`source`、`event_type`、`actor`、`title`、`url`、`id`、`dedupe_key`）、`meta.<key>` 與 `payload.<nested.path>` 點分巢狀路徑，目標為 JSON array 時任一元素相符即匹配；字串支援字尾 `*` 前綴比對。
- **滑動 `dedupe_key` 去重窗**：預設 `60s`（`--dedupe-window 0s` 可停用），作用域為 `(rule_id, dedupe_key)`，快取上限 10,000 筆防記憶體膨脹。
- **UTF-8 安全截斷上限**：依 `utf8.RuneCountInString` 計算並移除 `\x00`，超長附加 `...[truncated]`：
  - `{{event.title}}`：**256** runes
  - `{{event.summary}}`：**1,000** runes
  - `{{event.payload}}`：**2,000** runes（單行壓縮 JSON）
  - `{{event.meta.<key>}}`：**256** runes
  - 完整渲染後 Prompt 總長度上限：**8,000** runes
