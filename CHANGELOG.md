# Changelog

本檔案記錄 `waking-agents`（`wake`）的完整演進與架構取捨。

---

## [3.1.0] - 2026-12-14

在嚴守純 Unix 路由器精簡邊界的前提下，新增 **Rule TTL（`--expires-in` / `--until`）** 與零副作用 **`wake emit --dry-run`** 診斷原語，並將雙語 `docs/producers*.md` 升級為完整的 **外部事件接入食譜（Producers Cookbook）**（#25、#27）。原提案中內建瀏覽器 CORS / Chrome Private Network Access (PNA) 經獨立架構審查後刻意收斂至外圍 Cookbook（Browser Extension Native Messaging 與本機 Caddy 反向代理），不讓核心路由器沾染瀏覽器跨來源協定與前端 Secret 曝露風險。

### Added
- **Rule TTL（`--expires-in` / `--until`）**：
  - `Rule` 新增選填 `expires_at`（`omitempty`，保留次秒精度 RFC3339Nano），與既有 `v1`／`v2`／`v3` `rules.json` 100% 向後相容；`wake add` 新增互斥旗標 `--expires-in <duration>` 與 `--until <RFC3339>`。
  - Daemon `syncRules`、`EventBus`、`fs` watcher 與 Loopback Webhook 自動停用／忽略過期規則：標記 `enabled=false`、`last_status="expired"`、立即釋放 `fsnotify` watcher 並呼叫 `writeHeartbeat()` 同步最新 `active_rules`；過期 Webhook 回傳 HTTP `404`；若進行中派送回寫時規則已被標記過期，保留 `last_status="expired"` 不蓋回 `"ok"`；若 `rules.json` 含無法解析的 `expires_at`，於 `syncRules` 輸出明確 `warn:`（不洗版）。
  - `wake list` 顯示 `[EXPIRED]`（已完成的一次性規則即使過期仍維持顯示 `[TRIGGERED]`）、`wake enable` 拒絕重新啟用已過期規則並提示重建、`wake status` 排除已過期規則計數、`wake prune` 支援於 Daemon 線上或離線狀態安全回收過期規則，且 `--days N` 對過期規則取 `ExpiresAt`／`UpdatedAt`／`LastTriggeredAt` 較晚者為基準避免誤刪剛過期的重複規則。
- **零副作用空跑診斷（`wake emit --dry-run`）**：
  - `wake emit`（單筆與 `--stdin` NDJSON）新增 `--dry-run` 旗標，後端由 `POST /v1/emit?dry_run=1` 與 `EventBus.DryRun` 提供完整匹配評估、未命中診斷原因（`ExplainEventMatch`）、去重／冷卻／防抖／in-flight 狀態檢查與 `{{event.*}}` 樣板展開，完全不寫入 `DedupeCache`、`events.jsonl` 也不派送喚醒訊息。
  - 明確略過 `fs` 規則（`wake emit --source fs --dry-run` 回傳 0 匹配不誤報）並檢查 `b.stopped` 與 `st.stopped` 狀態。
- **雙語外部事件接入食譜（Producers Cookbook）**：
  - 升級 `docs/producers.md` 與 `docs/producers.en.md`，涵蓋速查索引、Rule TTL ＋ `--dry-run` 除錯工作流、CLI/Cron 推流、GCS（`gcloud`）、GitHub（`gh`）、Google Drive（`rclone` 游標輪詢／Apps Script）、Discord（極簡 `discord.py` ＋ `author.bot` 護欄）、通用 Python、Loopback HMAC Webhook，以及瀏覽器外圍接入雙食譜（Recipe A：Browser Extension Native Messaging 零 Secret 曝露；Recipe B：本機 Caddy 反向代理處理 CORS/PNA，明列切勿於公開網頁前端內嵌密鑰之安全紅線）。
- **完整邊界測試與 Fresh Eval（`EV-12`）**：
  - 新增 `src/ttl_dryrun_test.go`（涵蓋 `fs` TTL watcher 釋放、離線 `prune` 與 `--days` 基準、`--once` 完成後過期維持 `TRIGGERED`、進行中派送保留 `expired`、非法 `expires_at` 告警、`--dry-run` 全狀態分支與零副作用、過期 Webhook 回 `404` 與核心 `OPTIONS` 回 `405`），頂層 `-race` 測試擴充至 **50 項**、語句覆蓋率提升至 **82.4%**；同步更新 `evals/evals.json` 與 `evals/eval-record.json`。

---

## [3.0.1] - 2026-12-14

接入 `AcaiHi/skill-ci` 衛生閘道並移除本機專屬路徑假設（#23）。

### Changed
- **接入 CI 衛生檢查**：於 `.github/workflows/ci.yml` 新增獨立 `hygiene` job，呼叫 `AcaiHi/skill-ci/.github/workflows/skill-hygiene.yml@v1`。
- **純 `PATH` 命令契約**：重寫 `SKILL.md`、`README.md`、`README.en.md`、`docs/producers.md` 與 `docs/producers.en.md`，移除個人目錄與執行檔路徑變數探測樣板，統一透過 `PATH` 直接呼叫 `wake`，並補齊標準 `PATH`／`go install` 安裝指南；中性化歷史紀錄檔案中的個人目錄字樣。
- **顯式標註引擎適配路徑與標準化測試 IP**：於 `src/dispatcher.go`、`src/main.go`、`src/sidecar.go`、`src/store.go` 保留既有 `~/.gemini` Antigravity Sidecar／`agentapi`／`rules.json` 100% 相容路徑並加上 `skill-lint:allow:no-hardcoded-engine-dir`；將 `src/webhook_test.go` 非 loopback 測試位址改為 RFC 5737 範例 IP `203.0.113.50:8080`。

---

## [3.0.0] - 2026-12-14

架構重大收斂（純 Unix 核心簡化重構）：遵循 Unix「只做好一件事」原則，將 `waking-agents` 收斂為平台無關的本機事件喚醒路由器（`fs` ＋ `wake emit` / `--stdin` ＋ 通用 Loopback Webhook），把第三方平台認證與輪詢移交給呼叫端既有工具（`gh`、`gcloud` 或外部腳本）。由於移除內建 Connector 模組、3 支獨立執行檔與平台特例解析，依 SemVer 正式發布為 **`v3.0.0`**。

### Removed (Breaking)
- 移除內建子程序託管與平台專用程式：刪除 `connectors/` Go Module（`wake-source-github`、`wake-source-gcs`、`wake-source-discord` 3 支發行執行檔）、`src/supervisor.go` 與 `docs/connector-protocol*.md`。
- 移除 `wake connectors list|test` 子命令、規則中的 `--secret-env` / `ConnectorConfig` 欄位、`/v1/health` 中的 `connectors` 欄位、`src/matcher.go` 的 GCS/Discord 專用 filter 別名特例分支，以及 `src/webhook.go` 的 `X-GitHub-Event` 專用解析。
- 精簡 `.github/workflows/ci.yml` 與 `release.yml`，僅測試與發布 4 平台單一 `wake` 執行檔與 `checksums.txt`。

### Added
- **`wake emit --stdin` NDJSON Pipe 串流與長跑自癒**：每行讀取一筆 JSON `EventEnvelope` 經共用 `http.Client` 推流至 `/v1/emit`（支援 `--source` / `--type` 預設值、2 MiB 單行緩衝、自動剝離 Windows UTF-8 BOM、嚴格拒絕與 `--stdin` 不相容的單筆事件旗標、支援 `--json` 逐行 NDJSON 輸出）。單行格式錯誤或派送失敗只輸出 stderr 不中斷後續合法事件，於 EOF 回傳非零退出碼；若長跑途中遇 Sidecar 熱更新重啟造成連線中斷或 HTTP 401，自動重讀 `daemon.addr` / `daemon.token` 並重試該筆事件一次。
- **通用 Webhook `X-Event-Type` 與自訂業務欄位保留**：非 `EventEnvelope` JSON payload 可透過 `X-Event-Type` 指定事件類型（省略時預設為 `webhook.received`），搭配 `X-Delivery-ID` / `X-Request-ID` 去重；若第三方 JSON 頂層含非空 `"event_type"` 且未指定 `"payload"` 但帶有標準 11 鍵以外的業務欄位，自動保留原始 JSON 至 `payload` 以支援 `--filter payload.*` 與 `{{event.payload}}`。
- **嚴格事件識別字與標頭防禦**：對 `Source` / `EventType`（<= 128 bytes、白名單 `^[a-zA-Z0-9._:/-]+$`）與 `DedupeKey`（<= 256 bytes、禁用控制字元與換行）強制驗證，非法或超長輸入於 `/v1/emit` 與 Webhook 一律回傳 HTTP `400 Bad Request`；並統一以 `subtle.ConstantTimeCompare` 比對憑證，為 IPC 與 Webhook HTTP Server 補齊 `ReadTimeout` / `IdleTimeout` 與鎖保護 `callBeforeIngest()`。
- **`wake status` 回報活躍 IPC / Webhook 位址**：當 daemon 執行中，JSON 輸出新增 `ipc_addr`（及選填 `webhook_addr`），人類可讀輸出顯示 `IPC address` 與 `Webhook address`。
- 新增雙語外部 Producer 與 Unix Pipe 實作指南 `docs/producers.md` / `docs/producers.en.md`（含無 `jq` Windows PowerShell 範例、有狀態輪詢界線與 Sidecar 環境變數注入說明），更新 `SKILL.md`、`evals/evals.json`、`evals/eval-record.json` 與純向量 `actflow` 架構圖（0 errors, 0 warnings）。

### Migration Guide (`v2.0.0 -> v3.0.0`)
1. **舊版 `rules.json` 相容與回寫行為**：`v1` 與 `v2.0.0` 既有 `rules.json` 可直接載入不報錯，但原有依賴內建 Connector 的規則將不再自動輪詢；且在下一次觸發 `UpdateRules` 回寫時，舊版冗餘欄位 `secret_env` 與 `connector_config` 會被清除。請改由外部腳本（如 `gh`、`gcloud` 或 cron/輪詢程式）透過 `wake emit --stdin` 或 Loopback `--webhook` 推入事件（範例見 `docs/producers.md`）。
2. **移除 GCS / Discord 專用 filter 別名**：原 `v2.0.0` 內建的平台特例別名已收斂為通用點分路徑比對，請統一使用標準頂層欄位、`meta.<key>` 或 `payload.<path>`（例如 `--filter bucket=my-bucket` 或 `--filter payload.bucket=my-bucket`）。
3. **移除 `X-GitHub-Event` 專用解析**：GitHub 或其他第三方 Webhook 請於轉發層改帶通用 `X-Event-Type` 與 `X-Delivery-ID` 標頭，或在 JSON 頂層直接傳入 `event_type`。
4. **Webhook Sidecar 環境變數注入**：常駐 `wake daemon` 獨立於互動式 shell，請務必在 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json` 的 `env` 欄位或 OS 使用者／系統環境變數提供 `WEBHOOK_HMAC_SECRET` / `WEBHOOK_BEARER_TOKEN` 並重啟 Sidecar，避免驗證階段 fail-closed 回傳 `503`。

---

## [2.0.0] - 2026-12-13

架構重大升級：將 `waking-agents` 從純本機檔案監聽器擴充為**可插拔事件匯流排與 Connector Framework（#13）**，同時維持既有 `v1` `rules.json` 與 `fs` 監聽行為 100% 向後相容，並將官方外部來源拆入獨立 `connectors/` Go Module，保持主程式 `src/go.mod` 零重量級框架膨脹。

### Added

- **Phase 1 — 核心 Event Bus、v1 相容 Schema 與受保護本機推流 `wake emit`（#15）**：
  - 新增統一事件信封 `EventEnvelope`（`id`、`source`、`event_type`、`dedupe_key`、`timestamp`、`actor`、`title`、`url`、`summary`、`payload`、`meta`）與事件匯流排 `EventBus`（`src/event.go`）。
  - 實作廣播入口 `EventBus.Ingest`（供 `wake emit` 使用）與單規則隔離入口 `EventBus.IngestRule`（供 Connector 與 Webhook 使用，絕不跨規則誤播）。
  - 實作通用 `--on <event_type,...>`（支援精確與前綴萬用字元 `pr.*`）與 `--filter key=val`（AND 邏輯、點分巢狀路徑 `payload.*` / `meta.*`、JSON 陣列元素比對）匹配器，以及每條規則隔離的上限 10,000 筆滑動 `dedupe_key` 去重窗（預設 `60s`，`0s` 停用）。
  - 新增 UTF-8 rune 安全截斷之 `{{event.id}}`、`{{event.source}}`、`{{event.type}}`、`{{event.actor}}`、`{{event.title}}`（256 runes）、`{{event.url}}`、`{{event.summary}}`（1,000 runes）、`{{event.payload}}`（2,000 runes）、`{{event.meta.<key>}}`（256 runes）樣板變數，並限制完整渲染 Prompt 上限為 8,000 runes。
  - 新增 `--secret-env` 憑證隔離驗證，拒絕含 `=`、空白或已知明文 Token 前綴（如 `ghp_`、`github_pat_`、`sk-`、`xoxb-` 等）之輸入，確保 `rules.json` 與 `events.jsonl` 永不落地明文秘密。
  - 新增僅綁定 `127.0.0.1` 的受保護本機 IPC HTTP 伺服器（`src/ipc.go`，先以 `0600` 原子寫入 32-byte 隨機 `daemon.token`，監聽成功後再寫入 `daemon.addr`），提供 `GET /v1/health`、`POST /v1/emit` 與 `wake emit` CLI（支援 `--payload-file -` 讀取 stdin，45 秒逾時並回報真實 `dispatched`/`deduped`/`cooldown_deferred`/`debounced`/`error` 狀態）。
- **Phase 2 — Out-of-process Stdio NDJSON Connector Supervisor 與官方 GitHub / GCS Connectors（#17）**：
  - 新增 Out-of-process Connector Supervisor（`src/supervisor.go`），依序自 `<home>/connectors.json`、`<home>/connectors/wake-source-<name>[.exe]` 與 `PATH` 探索執行檔，透過 stdin 下發規則設定與執行期記憶體解析之 `secret`，自 stdout 讀取 2 MiB 上限 NDJSON 事件信封並經 `EventBus.IngestRule` 精準投遞，將 stderr 統一收錄於 daemon 日誌。
  - 缺失或空值 `SecretEnv` 時阻擋啟動並寫入僅含變數名稱的 `last_error` 防止 crash-loop；異常退出採 `1s -> 60s` 指數退避重啟；優雅關閉採獨立 `procCtx` 關閉 stdin、等待 `ioWG.Wait()` 排空後再執行 `cmd.Wait()`，確保 Windows 與 `-race` 零競態。
  - 新增 `wake connectors list` 與 `wake connectors test <name>`（支援 `--rule`、`--on`、`--filter`、`--secret-env`、`--timeout`、`--json`）子命令。
  - 新增獨立 Go Module `connectors/`（`wake-connectors`，不污染 `src/go.mod`），交付純 Go stdlib 實作之 `wake-source-github`（PR / Issue / Issue Comment / Check Run、ETag 快取、`emit_initial=false`、預設忽略 Bot actor）與 `wake-source-gcs`（`gs://` 物件建立與 generation/metageneration 異動追蹤），並納入 CI 與四平台 Release 管線。
- **Phase 3 — Loopback Webhook Gateway 與 Discord Gateway Connector（#19）**：
  - 與主 IPC 共用 HTTP 核心實作 Loopback Webhook Gateway（`src/webhook.go`，支援選用獨立 `--webhook-addr`），提供 `POST /v1/webhooks/{rule_id}` 與 `POST /webhooks/{rule_id}`。
  - 採 Fail-closed 每規則獨立憑證驗證（`--webhook` 至少須搭配 `--webhook-token-env` Bearer 或 `--webhook-hmac-env` HMAC-SHA256 `X-Hub-Signature-256`，拒絕空環境變數與 `daemon.token` 旁路），支援 `X-GitHub-Event` / `X-GitHub-Delivery` 事件正規化並嚴格經 `EventBus.IngestRule` 投遞。
  - 於 `connectors/` 新增 `wake-source-discord`（僅引入單一輕量 `github.com/coder/websocket`），實作 Discord Gateway v10 生命週期（Hello / Identify / Heartbeat / ACK、Missed-ACK 殭屍連線重連、Resume op 6、Reconnect op 7、Invalid Session op 9），並內建不可關閉的 `self_bot_id` 與 `author.bot` 自我觸發過濾（涵蓋 `MESSAGE_CREATE` 與 `THREAD_CREATE`）。
- **Phase 4 — 協議規格、雙語文件、UML 流程圖與 Fresh Eval**：
  - 新增 `docs/connector-protocol.md` 完整規範 Stdio NDJSON 與 Webhook 接入契約，隨附約 30 行可執行 Python Stdio NDJSON Connector 範例。
  - 更新中英文雙版 `actflow --theme clean --strict-uml`（0 warnings）架構流程圖（`docs/diagrams/architecture-{zh,en}.{yaml,svg,png}`）。
  - 對標 `AcaiHi/parsing-sessions` 重寫雙語 `README.md` 與 `README.en.md`、更新 `SKILL.md` 通過 `lint_skill.py`（0 errors），並完成 `evals/evals.json` 與無上下文 Fresh Eval（`evals/eval-record.json`）。

### Changed

- `rules.json` 新增選填 v2 欄位（`source`、`on`、`filter`、`dedupe_window`、`secret_env`、`webhook`、`connector_config`），舊版無 `source` 規則自動視為 `fs`；`once` 規則若派送失敗會回滾 `inFlightOnce` 並套用 10 秒退避重試。
- `wake list` 與 `wake logs` 依規則來源動態顯示 `source`、`on`、`filter`、`secret_env`、`webhook` 與 `event_id`；`src/` 擴充至 43 項頂層 `-race` 測試（69.9% 覆蓋率），`connectors/` 4 套件達 74.0%–83.0% 覆蓋率，既有 `fs` 微基準維持無退化。

---

## [1.0.1] - 2026-12-11

緊急修復版（Hotfix）：修復實機常駐 Sidecar 派送預設 `session` 規則時觸發 `agentapi send-message` 旗標互斥導致 100% 喚醒失敗的 P0 缺陷，並補齊 `SKILL.md` 與雙語文件的集中技能目錄執行檔路徑指引。

### Fixed
- **`agentapi send-message` `--title`／`--as-user` 互斥契約修復（#9、#10）**：
  - 修正 `src/dispatcher.go` 的 `buildAgentAPIArgs`：在 `TargetMode == "session"` 分支中，`rule.AsUser == true` 時僅傳遞 `--as-user`（及選填 `--model`），嚴禁同時附加 `--title`，徹底解決實機 `agentapi` 回傳 `exit status 1 ("--title cannot be used with --as-user")` 的阻斷問題。
  - `rule.AsUser == false` 與 `new_conversation` 分支維持傳遞 `--title=<title>`。
- **旗標互斥契約回歸測試（#9、#10）**：
  - 更新 `src/cli_test.go` 的 `TestBuildAgentAPIArgsAndDescribe`，並新增 `TestAgentAPISendMessageFlagContract` 驗證全模式／旗標組合的互斥不變數；當本機存在 `agentapi` 時同步驗證 `agentapi send-message --help` 契約，於無 `agentapi` 的 CI 環境自動略過。

### Documentation
- **`SKILL.md` 與雙語文件集中技能目錄路徑收斂（#11、#12）**：
  - 統一文件內的執行檔定位範例與備援技能目錄說明，並補上 PowerShell 變數呼叫必須加上 `&` 運算子的防呆提示（已於 `v3.0.1` 進一步簡化為跨平台純 `PATH` 命令契約）。
  - 更新 `evals/eval-record.json`（新增 `EV-05` 紀錄 `v1.0.1` 契約回歸驗證）與 `CHANGELOG.md`。

---

## [1.0.0] - 2026-12-11

將 `waking-agents` 推進至可開源交付的 `v1.0.0` 正式版。依據實機取證盤點出的四類摩擦點與缺口，拆分為四個獨立 Issue 與 PR 逐項執行 Red → Green 回歸驗證並全數通過跨平台 CI。

### 為什麼這樣改
- **零手動配置缺口**：初版將 `sidecar.json` 放於本機設定目錄並寫死絕對路徑，外部使用者下載後無法自動化註冊 Sidecar，也缺少 `--version` 供除錯確認版本。
- **Go `flag` 位置參數陷阱**：`printUsage()` 示範 `wake remove <rule-id> [--home <dir>]`，但 Go 標準庫 `flag.FlagSet` 遇位置參數即中止解析，導致把 `--home` 放後面時靜默失效；同時 Windows `.bat` 解包失敗時會無聲回退 `cmd.exe`，測試覆蓋率僅 44.2%。
- **長期運行狀態膨脹與鎖爭用**：`AppendEventLog` 與 `UpdateRules` 共用同一把 `rules.lock`，`events.jsonl` 無上限增長，且已觸發完畢的單次規則（`TRIGGERED`）會永久累積於 `rules.json`。
- **開源文件與視覺完整性**：缺少面向使用者的雙語說明文件、純向量架構流程圖、跨平台去敏後的 `SKILL.md` 與可驗證的對照評測紀錄。

### Added
- **Sidecar 安裝與版本注入（#1、#2）**：
  - 新增 `wake install-sidecar` 與 `wake uninstall-sidecar`，以 `os.Executable()` 動態解析當前執行檔絕對路徑並原子管理 `~/.gemini/config/sidecars/agent-wakeup/sidecar.json`，嚴格守住不建立也不修改 `config.json` 的安全紅線。
  - 新增 `wake version` / `--version` / `-v`，支援編譯期 `-ldflags "-X main.version=..."` 注入。
- **獨立事件鎖、5 MB 日誌自動輪轉與規則清理（#5、#6）**：
  - 拆分 `events.lock` 獨立鎖檔，消除高頻寫入日誌對規則更新的鎖爭用。
  - `events.jsonl` 超過 5 MB 時自動以原子換檔方式輪轉，保留最新 1,000 筆合法 JSONL 紀錄。
  - 新增 `wake prune [--days N] [--include-disabled] [--dry-run] [--json]`，批次清理已完成的單次觸發規則，嚴格保護所有 `ACTIVE` 規則不被誤刪。
- **微基準測試與高覆蓋率測試套件（#3、#4）**：
  - 補齊 CLI、Dispatcher、Store、Matcher 單元與壓力回歸測試（`src/cli_test.go`、`src/sidecar_test.go`、`src/rotation_prune_test.go`），在 `go test -race` 下語句覆蓋率由 44.2% 提升至 **79.4%**。
  - 新增可重現 Go Benchmark（`src/bench_test.go`）：`BenchmarkMatchRuleEvent`、`BenchmarkRenderPrompt`、`BenchmarkStoreLoadRules100`。
- **雙語文件、UML 活動圖與評測留存（#7）**：
  - 使用 `actflow --theme clean --strict-uml`（0 warnings）繪製中英文雙版架構流程圖（`docs/diagrams/architecture-{zh,en}.{yaml,svg,png}`，2x PNG + 純向量 SVG）。
  - 新增親切場景導向雙語 `README.md` 與 `README.en.md`、`sidecar.example.json`、`evals/evals.json` 與 Baseline vs. Candidate 實測紀錄 `evals/eval-record.json`。

### Fixed
- **全子命令旗標位置重排（#3、#4）**：實作 `reorderFlags`，修正 `remove`/`enable`/`disable <rule-id> --home <dir>` 等將旗標放於位置參數後失效的漏洞，同時正確處理 boolean flag 與 `--` 分隔符。
- **Windows `.bat` 解包可觀測性（#3、#4）**：抽出 `unwrapBatWrapper` 與 `buildAgentAPIArgs`，當 `.bat` 格式異動或目標 `language_server.exe` 缺失時輸出明確 `warn:` 日誌而非靜默回退。
- **依賴標記修復（#1、#2）**：執行 `go mod tidy` 移除 `src/go.mod` 中 `github.com/fsnotify/fsnotify` 誤標的 `// indirect`。
- **跨平台去敏（#7）**：清理 `SKILL.md` 範例中的 Windows 磁碟機硬編碼，改為跨平台通用範例與 PowerShell / Bash 完整路徑指引。

---

## [0.1.0] - 2026-12-11

初版事件喚醒核心落地並品牌重塑為 `waking-agents`（`wake` CLI + `Agent Wakeup` Sidecar），同步建立 MIT License 與跨平台 GitHub Actions CI/Release 自動化管線。

### 核心架構
- 以 Go 1.24 + `fsnotify v1.10.1` 實作單一常駐 Sidecar Daemon 與規則熱重載引擎（`src/watcher.go`、`src/store.go`、`src/matcher.go`、`src/dispatcher.go`、`src/main.go`）。
- 支援防抖（debounce）、冷卻不遺失事件（cooldown deferral）、單檔父目錄監聽（抵禦 atomic-save）、遞迴子目錄動態掛載與預設單次觸發自動停用（`--once=true`）。
- 內建 Windows `agentapi.bat` 解包直呼 `language_server.exe`，避免 `cmd.exe` 截斷多行 Prompt 與特殊字元。
- 拆分 `pid_windows.go` 與 `pid_other.go` 支援 Windows / macOS / Linux 四平台交叉編譯，並提供免 Sidecar 逃生口 `wake wait`。
