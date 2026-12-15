# 回饋

本檔為任務結束時對自有套件、全域技能、全域設定之調整與抽提提案,一條一列,只增不改(處置結果另記一列,寫明承接哪一列).由agent自行編列與維護.欄位:日期、類別、對象、內容、依據.

| # | 日期 | 類別 | 對象 | 內容 | 依據 |
| --- | --- | --- | --- | --- | --- |
| 1 | 2026-12-15 | 自有套件 | wsemi | 對拍/行為測試常需「可推進之假計時器」,本套件自備`test/tools/fakeTimer.mjs`(含`pending()`與觀察回調);可評估收錄為wsemi之測試輔助,避免各套件重複 | `test/tools/fakeTimer.mjs`;本套件`timer.pending()===0`之斷言用法 |
| 2 | 2026-12-15 | 全域技能 | role-writer-for-sgud / README檢查工具 | 新套件之README檢查工具清單為凍結名單,無法評估本套件,只能手對規格;建議該工具對名單外之套件提示「未納入清單」而非靜默略過,或提供以指定路徑檢查之模式 | 嘗試以該工具評估本套件之結果(清單凍結) |
| 3 | 2026-12-15 | 自有套件 | w-convercr | `tokenType`給空字串時目前收下(`authorization`為`' <權杖>'`);建議改為視同未給而取`'Bearer'`,待主控裁示 | `src/readSessionOpt.mjs`;`test/unit-readSessionOpt.test.mjs` |
| 4 | 2026-12-15 | 全域技能 | role-coder-for-test | 子代理分檔產出行為表測試時,以「列清單檔＋標註掃描器＋檢查標註之測試」同步驗收,可免人工逐列核對;建議收進該技能之派工範例 | `test/tools/rows.txt`、`test/tools/checkRows.mjs`、`test/unit-rows.test.mjs` |
| 5 | 2026-12-15 | 全域技能 | role-coder-for-test | 子代理寫之「拒絕輸入」測試須同時斷言違規計數(trace `protocol-violation`)為空或為預期次數,否則「回了拒收ack」與「回了ack且被計違規」無法分辨(本輪子代理所寫之拒絕類測試曾有此弱斷言,經補斷言後修正); 建議於派工範例加一句 | `test/unit-malicious.test.mjs`、`test/unit-session-server.test.mjs` |
| 6 | 2026-12-15 | 全域技能 | role-coder-for-test | 假計時器同步`advance()`後立即斷言`pending()`會讀到推進前之狀態(回呼之後續動作在微任務); 斷言前須`await idle()`; 建議收進該技能之計時器測試章節 | `test/tools/fakeTimer.mjs`、`test/unit-session-client.test.mjs` |
| 7 | 2026-12-15 | 全域技能 | role-coder-for-test | 變異檢查工具原地改寫`src/`,執行期間不得讀、複製或編輯`src/`與所選測試(離開碼4),且持有測試鎖使他處之全套無法並行; 無`--bail`時全套跑每個變異過慢; 建議於技能載明「先備好測試補案草稿、跑完再一次插入」之流程 | mutcheck 之用法與本輪執行紀錄 |
| 8 | 2026-12-15 | 全域技能 | role-coder-for-validate | 變異存活之「等價」判定宜以「原碼與變異碼對同一情境之差分比對＋必有差異之對照變異」為證據(避免空口稱等價); 建議收進該技能之變異判讀章節,並提供可重用之差分框架(各變異獨立目錄,避免ESM依URL快取) | 本輪差分腳本(交付報告附) |
| 9 | 2026-12-15 | 自有套件 | wsemi | `getTrace({ onTrace })`收事件物件並轉為`(type, info)`; 與規格文字`opt.onTrace(type, info)`易混,轉接層作者須自讀其行為; 建議其README載明兩種簽名之對應 | `src/` 之 trace 用法;README〈觀察事件〉 |
| 10 | 2026-12-15 | 自有套件 | w-converws(其 ws 規格文字) | ws 規格:控制框表漏列`partial expired`、`server stopped`與`disconnected by server`之詞彙、握手期限之歸屬(客戶端hello逾時核心為永久關閉)、`opt.onTrace`簽名; 建議主控於規格修訂 | 報告七、[需你決定] |
| 11 | 2026-12-15 | 全域技能 | role-coder-for-test | 變異檢查中「同步無窮迴圈」型變異(如移除驅動迴圈內之`await`)會使 mocha 之計時器不再觸發而整檔凍結,無法以一般 `it` 偵測; 須以子行程(`spawnSync`加 `timeout`)跑情境腳本、逐行比對其輸出才能轉為可偵測之失敗; 另「非同步懸置」(等待永不落定之 Promise)被 mocha 判逾時,但全域逾時過長時變異工具以「逾時」分類,須以較短之 `--test-timeout` 重跑才轉為擊殺; 建議於「變異存活判讀」章節載明兩類懸置與偵測寫法 | `test/unit-hang-guard.test.mjs`、`test/tools/hangScenario.mjs` |
| 12 | 2026-12-15 | 全域技能 | role-coder-for-test | 同類掃描之低成本作法: 某類不變式(如「每個`protocol-violation`追蹤之`code`須屬`ERR_CODES`且`count`為≥1之整數」)改在共用夾具掛全域`beforeEach`/`afterEach`檢查,一次涵蓋既有與日後新增之全部案,取代逐案補斷言; 建議收進該技能之「同類掃描」節 | `test/tools/fakeConn.mjs`之`useViolationCheck` |
| 13 | 2026-12-15 | 全域技能 | role-coder-for-test | 變異檢查序列模式(`--bail`併`--no-parallel`)下單一變異限時為基準耗時×3,機器負載上升時,位於序列末段之殺死案可能未跑到即逾時(本套件之一例: 基準17秒、限時52秒,負載下序列跑整套實測49～52秒); 建議該技能載明「逾時先看負載、以`--timeout-min`放寬後單獨重跑」,工具亦可考慮限時取max(基準×3, 基準+60秒)或於摘要提示負載; 另約10秒之同步大案會使心跳探測誤判為`timeout-sync` | 變異檢查之重跑紀錄(M177) |
| 14 | 2026-12-15 | 自有套件 | w-convercr | 承#3: `tokenType`空字串與只有空白者已改視為未給取`'Bearer'`(cr1007c,主控裁定); 手組`po`(不經`readSessionOpt`)之`tokenType`仍只檢型別,未擋空白,待裁示是否收嚴 | `src/readSessionOpt.mjs:81`;規則帳本〈四、刻意不做〉 |
| 15 | 2026-12-15 | 全域技能 | role-coder-for-test | 「不得出現某文字」類斷言以`JSON.stringify(x).includes(文字)`為false判定時,對含`Error`之物恆真(`JSON.stringify(new Error('x'))`為`{}`),斷言形同不存在且全綠; 建議於「§1 測試是規格的翻譯」或「§6.3」加一條: 此類斷言改用全深度序列化(如`util.inspect`)並附正向對照(同一偵測方式須看得到該文字),再以讓細節外流之變異驗證其會紅 | 本輪F7: 舊式斷言於`logDetail`強制為true之變異下全綠、新式轉紅(`test/unit-isolation.test.mjs`、`test/tools/dumpAll.mjs`) |
| 16 | 2026-12-15 | 全域技能 | role-coder-for-validate | 「資源上限」類規則(如每連線在途名額)易只計「執行中」而漏計「已完成但未釋放之外送(如回覆待ack)」; 建議於漏做掃描加一項: 對任何以計數器限量之資源,列出「占用起點」與「釋放點」,檢查釋放點是否早於資源真正釋放(如先釋放名額、後送出而對端不回應),並以「對端不回應而連送N倍請求」之測試驗總量有界 | 本輪F1: `reply`先自`st.inflight`刪除再外送,對端不回ack時外送、計時器、位元組無上限累積 |
| 17 | 2026-12-15 | 全域技能 | role-coder-for-validate | 「永久關閉/終態」類入口(`failPermanent`、`shutdown`)須列為重入掃描項: 已關閉之防護、終態先記後發、監聽者內同步呼叫自身或其他入口(`onDisconnect`、`onDenied`)之三種重入各一案; 建議併入「漏做掃描」之終止路徑項 | 本輪F3、F4: `failPermanent`無已關閉防護,`error`監聽者內再呼叫`onDenied`同步無限遞迴; `disconnectCore`未看`closedCode` |
