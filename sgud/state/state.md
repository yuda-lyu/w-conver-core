# 狀態

本檔記載當前已開發功能之最新狀態(各功能做到哪裡、對應之規則帳本條目與測試檔、已知缺口與待辦、最近一次驗證),只記現況、不寫過程(過程寫入`sgud/exp/experience.md`).規則帳本(`sgud/rule/rulebook.md`)為藍圖、本檔為現況,兩者比對即知尚未做到者.過長時依功能類型拆為`state_<類型>.md`,本檔只留索引.

## 一、總況(`package.json`版本1.0.1;修正輪cr1250之改動尚未發布)

- 本套件為與傳輸無關之w-conver協定2與會期核心,入口`src/WConvercr.mjs`具名匯出17項(R-CR-03);`dist/w-convercr.umd.js`以`node toolg/gDistRollup.mjs`建置,`node test/tools/checkDist.mjs`核對匯出集合與型別(17項,無缺漏)。
- 測試:`npm test`(平行,約10秒)1117案全過、0待處理(16個測試檔);`npx eslint --ext .mjs src test`無錯誤;`node test/tools/checkRows.mjs`行為表95列全部有測試(95/95)。
- 修正輪cr1250(對1.0.1之審查8則與轉接層遷移3則)已落實:G1(進行中`execute`之id收到`push`封套即協定違規,R-CR-05、R-CR-23)、G2(非末片長度下限與片數上限共用`minChunk`,R-CR-05、R-CR-13)、G3(`authSecrets`加列最後一個空白之後者,R-CR-08)、G5(監聽者與`cbProgress`失敗之診斷細節為錯誤本身並遮罩,R-CR-08)、G6(外送之控制物件先登記再送第一片,R-CR-24;三處補查補取消已移除)、G4與G7(只改README與JSDoc)。
- 兩端會期物件另提供轉接層鉤子:客戶端`cs.onViolation()`(轉接層自行偵測之畸形訊框,計入3次違規上限)、伺服端`verify-late`觀察事件(`verifyConn`逾握手期限才落定者);伺服端與客戶端會期物件各成員之JSDoc皆已補齊。
- 設計決定與待主控裁示事項見規則帳本〈三、設計決定〉。

## 二、功能現況

| 功能 | 原始碼 | 規則帳本 | 測試檔 | 現況 |
| --- | --- | --- | --- | --- |
| 協定常數與固定詞彙(`PROTOCOL_VERSION`、`RE_ID`、`ENVELOPE_TYPES`、`ERR_CODES`23詞、`ACK_CODES`10詞) | `src/protocol.mjs` | R-CR-01、R-CR-04 | `unit-protocol` | 完成 |
| 封套編解碼與酬載轉換(`encodeEnvelope`、`decodeEnvelope`、`toU8`) | `src/envelope.mjs` | R-CR-04、R-CR-05 | `unit-envelope` | 完成 |
| 切片與視窗送出(`splitBytes`、`maxChunks`、`sendChunks`;內部`prepareSend`不自入口匯出) | `src/chunks.mjs` | R-CR-04、R-CR-06、R-CR-13、R-CR-24 | `unit-chunks`、`unit-entry`(`kit.startSend`之先登記) | 完成;`sendChunks`=`prepareSend`加`start()`,用法不變 |
| 組裝器(`createAssembler`:依序、非末片長度下限、每連線與全體位元組上限、TTL、已拒收後續片) | `src/assembler.mjs` | R-CR-05、R-CR-13 | `unit-assembler`(含自舊實作移植之回歸與〈G2〉)、`unit-malicious` | 完成;非末片須 ≥ `min(chunkBytes, MIN_CHUNK_BYTES)`,每連線可留片段物件數 ≤ `min(floor(maxPendingBytesPerConn / minChunk), maxPendingPerConn * (maxTotal - 1))` |
| 兩端共用opt(`readSessionOpt`)與秘密(`authSecrets`) | `src/readSessionOpt.mjs`、`src/authSecrets.mjs` | R-CR-08、R-CR-09 | `unit-readSessionOpt`、`unit-diag` | 完成;`tokenType`為空字串或只有空白者視為未給取`'Bearer'`(已裁定) |
| 伺服端會期(`createServerSession`:握手、驗證、派發、回覆、推送、取消、違規、停止) | `src/sessionServer.mjs`、`src/_kit.mjs` | R-CR-05~R-CR-07、R-CR-10、R-CR-13 | `unit-session-server`、`unit-session-pair`、`unit-malicious`、`unit-isolation` | 完成;名額計「執行中之請求+未落定之回覆」,至回覆外送落定才釋放(對端不回ack時外送總量有界);每請求至多一次`reply-dropped` |
| 客戶端會期(`createClientSession`:握手、呼叫、推送、取消、排隊、閒置逾時、永久關閉) | `src/sessionClient.mjs`、`src/_kit.mjs` | R-CR-10~R-CR-12 | `unit-session-client`、`unit-session-pair`、`unit-malicious`、`unit-isolation`、`unit-reentry` | 完成;已永久關閉者再入(`onDenied`、版本不合、違規)無作用;`error`監聽者內同步`onDisconnect`改走永久關閉之收尾;`po`快照之`errs`複製並凍結 |
| 診斷與遮罩(經wsemi `getDiag`、`maskDiagErr`) | `src/_kit.mjs`、`src/sessionServer.mjs` | R-CR-08 | `unit-diag` | 完成 |
| 事件隔離與永不懸置 | `src/_kit.mjs`(`emitSafe`經wsemi `evEmit`) | R-CR-07 | `unit-isolation`、`unit-reentry`(同步重入與遠端值只讀一次)、`unit-session-pair`(隨機斷線之永不懸置)、`unit-hang-guard`(子行程限時之7個永不懸置情境,場景於`test/tools/hangScenario.mjs`) | 完成 |
| 入口與依賴邊界 | `src/WConvercr.mjs` | R-CR-02、R-CR-03 | `unit-entry` | 完成 |
| 行為表逐列對應 | — | R-CR-14 | `unit-rows`;工具`test/tools/checkRows.mjs`、清單`test/tools/rows.txt` | 完成(95/95) |
| 文件 | `README.md`(API一覽以`node toolg/modifyReadme.mjs`產生)、各函數JSDoc | R-CR-15 | — | 完成 |

測試夾具:`test/tools/fakeConn.mjs`(假連線與兩端對接;`useViolationCheck()`於各會期測試檔之頂層`describe`掛上,斷言每個`protocol-violation`追蹤之`code`屬`ERR_CODES`且`count`為≥1之整數)、`test/tools/fakeTimer.mjs`(可推進之假計時器,含`pending()`)、`test/tools/chunkVectors.mjs`(畸形片段向量)。

## 三、已知缺口與待辦

- 尚無下游套件(socket.io與WebSocket轉接層)以本套件為核心;轉接層介面見README〈轉接層須實作之介面〉。轉接層之線上訊框須含`'partial expired'`控制訊息(本套件伺服端以`conn.sendControl`送出)。
- 低階入口(`splitBytes`、`maxChunks`、`sendChunks`、`createAssembler`)之數值參數只收原始number(不收數字字串);`createAssembler`之`maxPendingBytesTotal`給了而無效者為不限(經`readSessionOpt`之路徑恆有限)。兩者已寫入JSDoc與README,待主控確認是否改依「數字字串一律轉換」。
- `ss.pushTo`對非字串之`clientId`以`'disconnected'`落定(詞彙表不另增參數無效詞)。
- 約10秒之大陣列案(`unit-envelope`,`this.timeout(120000)`);序列執行(`--no-parallel`)整套約20～50秒(視機器負載),變異檢查類工具以序列跑時須放寬單一變異之時限(如`--timeout-min`)。
- 待主控裁示且已先依保守者實作之項目:伺服端停止之詞彙(`'disconnected by server'`)、客戶端hello逾時為永久關閉、對端`chunkBytes`下限16384、握手被拒不再重試、逐則授權(握手之授權不保存)、轉接層偵測之畸形控制框是否計入違規上限;細目見規則帳本〈三、設計決定〉。
- 手組`po`(不經`readSessionOpt`)之`tokenType`仍只檢型別(`_kit.chkPo`),空白視為未給之規則只在`readSessionOpt`;是否收嚴待裁示(規則帳本〈四、刻意不做〉)。
- 刻意不做:審查3-1(注入之`timer.setTimeout`拋錯屬使用端錯誤,`guard`已收斂)、審查5-2(`guard`所收內部例外之診斷不另遮罩;無可得知之權杖),見規則帳本〈四、刻意不做〉。
- 已知限制(README已載):封套解析後之巢狀深度無上限(只受`maxMessageBytes`約束),監聽者遞迴走訪須自行設限;`getToken`自己拋出之錯誤若在訊息內帶新權杖,核心無法遮罩。
- 轉接層(ws、socket.io)尚未以本套件為核心實作;「僅憑README與JSDoc能否寫出轉接層」之獨立複審兩輪皆為「部分能(接近能)」,殘餘須猜處見README〈轉接層須實作之介面〉。

## 四、最近一次驗證(2026-12-15,修正輪cr1250)

- 外部審查後補修(2026-12-15):`cbProgress`失敗之診斷改以該呼叫自己之權杖與最近一次之權杖遮罩;推送逾外送上限時發`over-budget`(scope`'sends'`);README補4處說明。新增2案(於補修前之`src/`皆紅),`npm test` 1119 passing、0 failing、0 pending,eslint 0。已知而不改(觸發不實際):使用端輸出物件之getter於編碼中同步餵入cancel、注入之計時器本身拋錯、ack函數同步結束連線後仍派發已完整收到之`serverPush`。
- 以下為補修前之驗證:`npm test`(平行,連跑3次)與序列(`--no-parallel`)各:1117 passing、0 failing、0 pending。
- `npx eslint --ext .mjs src test toolg`:0 errors;`node test/tools/checkRows.mjs`:95/95。
- `node toolg/gDistRollup.mjs`、`node test/tools/checkDist.mjs`:通過(src=17、dist=17)。
- 修前紅:以改動前(1.0.1)之`src/`複本加最終測試檔跑全部測試檔(`unit-*.test.mjs`),1090 passing、27 failing(G6 11、G2 5、G3 3、G5 5、G1 3);修後 1117 passing、0 failing。
- 變異檢查(本輪,只在改動行,6個`src`檔、177處):killed 164/177、survived 13、timeout 0、invalid 1;13列存活皆有處置——補案10列(M019、M026、M040、M102~M106、M144、M145;補案後以`--rerun`重跑 killed 10/10)、等價3列(M081、M098、M160,附可重跑之證據腳本與邏輯推演)。
- 前輪(cr1007c)變異檢查:初跑 killed 70/86、survived 8、timeout 8;補案後 16列中被殺14、存活2(M031、M059,皆附可重跑之等價證據)。等價判定之證據為差分比對與哨兵插樁,皆為取樣證據、非形式證明;取樣以外之變異未檢。
