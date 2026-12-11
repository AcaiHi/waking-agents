---
name: waking-agents
description: 讓 Agent 透過內建 Go 工具 wake 搭配常駐 Sidecar（Agent Wakeup）自行設定檔案或資料夾事件觸發器，條件成立時透過 agentapi 主動喚醒自己、喚醒其他指定 Antigravity session，或自動開啟新對話；支援跨重啟持久化、防抖（debounce）、冷卻（cooldown）、遞迴子目錄動態掛載、預設單次觸發自動停用與規則熱重載，並提供免常駐服務的單次等待子命令 wait。當使用者說「資料夾有變動叫醒我」「有新檔案時通知這個 session」「提醒某個 session」「幫自己設個喚醒條件」「盯這個目錄」「跨重啟監聽檔案」「waking-agents」「wake」「agent wakeup」時使用。邊界：時間排程（cron）請用 /automation 或 /schedule；Agent 主動呼叫其他 Agent CLI 請用 calling-agents；工具執行前後攔截請用 hooks.json。
---

# 讓 Agent 設定事件喚醒（`waking-agents`）

透過原生編譯的 `$SKILL/bin/wake.exe`（零執行期依賴），讓 Agent 自主建立與管理檔案／資料夾喚醒規則，並由單一常駐的 **`Agent Wakeup`** Sidecar 跨重啟監聽、在條件成立時以 `agentapi` 喚醒目標對話。`$SKILL` 為本檔所在目錄；直接執行執行檔即可，無需讀取原始碼。

## 預設路線與逃生口

- **預設（跨重啟存活／喚醒指定 session／開新對話）**：執行 `wake add` 寫入規則檔（`~/.gemini/antigravity/waking-agents/rules.json`），由 **`Agent Wakeup`** Sidecar 熱重載監聽，觸發時呼叫 `agentapi send-message --as-user`（或 `new-conversation`）。
- **逃生口（僅在目前工作階段內短暫等一次變動來喚醒當前 session）**：執行 `wake wait --path <dir>` 丟背景跑，觸發即印出異動清單並退出，不依賴 Sidecar。

## 工作流程

複製此清單並逐項完成：

```text
- [ ] 1. 檢查喚醒服務狀態：wake.exe status
- [ ] 2. 新增喚醒規則：wake.exe add --path <dir|file> --prompt <text> [options]
- [ ] 3. 確認規則已啟用：wake.exe list
- [ ] 4. 若 daemon 未運行，引導使用者到 Automations Dashboard 啟用 Agent Wakeup
```

1. **檢查狀態**：先執行 `$SKILL/bin/wake.exe status` 確認 `Daemon running: true`。
   - **禁止自行修改 `~/.gemini/config/config.json` 啟用 Sidecar**。若 `Daemon running: false`，仍可先寫入規則，接著明確請使用者透過 `[Open Automations Dashboard](sidecar://dashboard)` 手動啟用 **`Agent Wakeup`**（只需啟用一次，後續所有規則自動熱重載）。
2. **設定喚醒規則**：
   - 省略 `--session` 時預設讀取環境變數 `ANTIGRAVITY_CONVERSATION_ID`（喚醒當前對話）；要叫醒其他對話時傳入 `--session <conversation-id>`；要開全新對話改用 `--new-conversation`。
   - 預設 `--once=true`（喚醒成功一次即自動停用，避免反覆觸發消耗額度）；確定要長期重複喚醒時才加 `--repeat`。
   - 預設防抖 `--debounce 1s` 並自動忽略常見暫存檔（`*.tmp`、`~*`、`.git`、`*.crdownload` 等）；Windows 存檔常連發事件，防抖建議不低於 `500ms`。
3. **檢視與管理**：
   - 檢視活躍規則：`$SKILL/bin/wake.exe list`（加 `--all` 包含已觸發或停用的規則）。
   - 查看觸發與派送紀錄：`$SKILL/bin/wake.exe logs --tail 20`。
   - 取消或暫停規則：`$SKILL/bin/wake.exe remove <rule-id>` 或 `disable <rule-id>`。

## 常用指令速查

```bash
# 檢查 Agent Wakeup 狀態
$SKILL/bin/wake.exe status

# 資料夾出現新 PDF 時喚醒目前 session 一次（預設 --once=true、--as-user=true）
$SKILL/bin/wake.exe add \
  --name "新論文 PDF 到達" \
  --path "D:\Downloads\papers" \
  --glob "*.pdf" \
  --prompt "有新論文存進來了，請摘要以下檔案重點：\n{{events}}"

# 遞迴監聽目錄並反覆喚醒指定 session（含冷卻時間避免洗版）
$SKILL/bin/wake.exe add \
  --name "實驗輸出監控" \
  --path "D:\exp\outputs" \
  --recursive \
  --repeat \
  --cooldown 30s \
  --session "<target-conversation-id>" \
  --prompt "實驗目錄有新輸出，請檢查指標是否異常。"

# 檔案異動時自動開啟新對話處理
$SKILL/bin/wake.exe add \
  --name "報告自動彙整" \
  --path "D:\reports" \
  --glob "summary_*.json" \
  --new-conversation \
  --model flash \
  --prompt "請彙整這份報告並列出失敗項目。"

# 免常駐服務逃生口：在目前對話背景阻塞等一次變動（逾時退出碼為 2）
$SKILL/bin/wake.exe wait --path "D:\exp\outputs" --glob "*.csv" --debounce 1s --timeout 30m

# 檢視規則、紀錄與移除規則
$SKILL/bin/wake.exe list --all
$SKILL/bin/wake.exe logs --tail 10
$SKILL/bin/wake.exe remove <rule-id>
```

## Prompt 樣板變數

`--prompt` 支援以下佔位符；若未寫任何佔位符，`wake` 會自動在訊息尾端附加觸發明細區塊（規則 ID、路徑、異動數、時間與變更清單）：

| 變數 | 展開內容 |
|---|---|
| `{{path}}` | 監聽的目標絕對路徑 |
| `{{events}}` | 排序後的變更清單（每行格式 `[action] <abs_path>`） |
| `{{count}}` | 本次聚合的變更檔案數 |
| `{{time}}` | 觸發時間（RFC3339） |
| `{{rule_id}}` | 規則 ID |
| `{{rule_name}}` | 規則名稱（未填則回退為規則 ID） |

## 關鍵設計與限制

- **單檔監聽**：`--path` 指向單一檔案時，內部會監聽其父目錄並比對檔名，避免編輯器 atomic-save（寫暫存再 rename 覆蓋）導致監聽失效。
- **跨重啟恢復**：規則以鎖保護與原子寫入保存於 `~/.gemini/antigravity/waking-agents/rules.json`，Sidecar 重啟後自動恢復所有 `enabled=true` 規則。
- **無人值守權限邊界**：使用 `--new-conversation` 開啟的新對話僅具全域權限；若需在特定工作區內延續既有脈絡操作，優先使用 `--session <id>` 喚醒既有對話。
