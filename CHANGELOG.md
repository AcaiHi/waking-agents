# Changelog

本檔案記錄 `waking-agents`（`wake`）從事件驅動構想落地、品牌重塑，到完成開源工程化演化（獨立 Sidecar 安裝器、旗標解析修復、高覆蓋率回歸測試與日誌輪轉治理）的完整演進與設計取捨。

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
