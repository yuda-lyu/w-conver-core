# 狀態

本檔記載當前已開發功能之最新狀態(各功能做到哪裡、對應之規則帳本條目與測試檔、已知缺口與待辦、最近一次驗證),只記現況、不寫過程(過程寫入`sgud/exp/experience.md`).規則帳本(`sgud/rule/rulebook.md`為索引,各條在`rulebook_<類型>.md`)為藍圖、本檔為現況,兩者比對即知尚未做到者.過長時依功能類型拆為`state_<類型>.md`,本檔只留索引.

## 一、總況(2027-01-02;`package.json`版本1.0.17,本輪之改動晚於1.0.17)

- 本套件為與傳輸無關之w-conver協定2與會期核心,入口`src/WConvercr.mjs`具名匯出18項(R-CR-03);`dist/w-convercr.umd.js`以`node toolg/gDistRollup.mjs`建置,`node test/tools/checkDist.mjs`核對匯出集合與型別.
- 下游`w-conver-ws`、`w-conver-socketio`、`w-conver-ws-client-webworker`、`w-runq-ws`皆以本套件為核心;線上格式(協定版本2)不變,新舊版互通.
- 測試檔19個(`test/unit-*.test.mjs`),行為表95列全部有測試(`node test/tools/checkRows.mjs`).
- 兩端會期物件另提供轉接層鉤子:客戶端`cs.onViolation()`(轉接層自行偵測之畸形訊框,計入3次違規上限)、`cs.onConnectFail()`(一次建立傳輸失敗),伺服端`ss.admitConn()`(可否再建立一條傳輸連線)、`verify-late`觀察事件(`verifyConn`逾握手期限才落定者);會期物件各成員皆有JSDoc.
- 設計決定與刻意不做見`sgud/rule/rulebook_decision.md`.

## 二、功能現況

| 功能 | 原始碼 | 規則帳本 | 測試檔 | 現況 |
| --- | --- | --- | --- | --- |
| 協定常數與固定詞彙(`PROTOCOL_VERSION`、`RE_ID`、`ENVELOPE_TYPES`、`ERR_CODES`24詞,其中`'can not connect'`只作`error`事件之值、`ACK_CODES`10詞) | `src/protocol.mjs` | R-CR-01、R-CR-04 | `unit-protocol` | 完成 |
| 封套編解碼與酬載轉換(`encodeEnvelope`、`decodeEnvelope`、`toU8`;內部`withAuthorization`不自入口匯出) | `src/envelope.mjs` | R-CR-04、R-CR-05、R-CR-25 | `unit-envelope`、`unit-snapshot` | 完成 |
| 切片與視窗送出(`splitBytes`、`maxChunks`、`sendChunks`;內部`prepareSend`不自入口匯出) | `src/chunks.mjs` | R-CR-04、R-CR-06、R-CR-13、R-CR-24 | `unit-chunks`、`unit-entry`(`kit.startSend`之先登記) | 完成;`sendChunks`=`prepareSend`加`start()`,用法不變 |
| 組裝器(`createAssembler`:依序、非末片長度下限、每連線與全體位元組上限、TTL、已拒收後續片) | `src/assembler.mjs` | R-CR-05、R-CR-13 | `unit-assembler`(含自舊實作移植之回歸與〈G2〉)、`unit-malicious` | 完成;非末片須 ≥ `min(chunkBytes, MIN_CHUNK_BYTES)`,每連線可留片段物件數 ≤ `min(floor(maxPendingBytesPerConn / minChunk), maxPendingPerConn * (maxTotal - 1))` |
| 兩端共用opt(`readSessionOpt`)與秘密(`authSecrets`) | `src/readSessionOpt.mjs`、`src/authSecrets.mjs` | R-CR-08、R-CR-09 | `unit-readSessionOpt`、`unit-diag` | 完成;`tokenType`為空字串或只有空白者視為未給取`'Bearer'`(已裁定);已移除之鍵讀取拋錯者同給了值;鍵名清單`SESSION_OPT_KEYS`(server、client,含已移除之鍵,不含`debug`)供轉接層併為已宣告之鍵 |
| 使用端資料於呼叫當下編碼(`execute`、`push`、`pushAll`、`pushTo`、`pm.resolve`、`pm.reject`) | `src/sessionClient.mjs`、`src/sessionServer.mjs` | R-CR-25 | `unit-snapshot` | 完成 |
| 伺服端會期(`createServerSession`:握手、驗證、派發、回覆、推送、取消、違規、停止) | `src/sessionServer.mjs`、`src/_kit.mjs` | R-CR-05~R-CR-07、R-CR-10、R-CR-13、R-CR-17、R-CR-19 | `unit-session-server`、`unit-session-pair`、`unit-malicious`、`unit-isolation`、`unit-state` | 完成;名額計「執行中之請求+未落定之回覆」,回覆外送落定當下釋放;每請求至多一次`reply-dropped`;`connChange`於hello確實送出而連線仍在時及其結束時發,清單只含hello已送出者(R-CR-18⑧);每次交給`verifyConn`之`query`、`headers`為淺複本,未給`verifyConn`者`checkConn`不讀輸入之欄位;已驗證模式之對端片長只取`conn.peerChunkBytes`;`pushAll`之進度為增量累加 |
| 客戶端會期(`createClientSession`:握手、呼叫、推送、取消、排隊、閒置逾時、永久關閉) | `src/sessionClient.mjs`、`src/_kit.mjs` | R-CR-10~R-CR-12、R-CR-18 | `unit-session-client`、`unit-session-pair`、`unit-malicious`、`unit-isolation`、`unit-reentry`、`unit-state` | 完成;連線結束與換連線皆先改完狀態再呼叫外部函數;已永久關閉者再入(`onDenied`、版本不合、違規)無作用;`error`監聽者內同步`onDisconnect`改走永久關閉之收尾;`cs.getAuthorization()`取權杖失敗之原因先於`error`記下,其後之`shutdown`、`close`(含監聽者內)以`'getToken failed'`為終態,重疊呼叫者以最近一次之結果為準;此規則只適用於`cs.getAuthorization()`,`execute`、`push`逐則取權杖之失敗只落定該呼叫,不影響終態 |
| 連不上之通知(`cs.onConnectFail`:每次失敗發`connect-failed`,每段期間發一次`error('can not connect')`,握手通過後重新計;`retry:false`者只發觀察事件) | `src/sessionClient.mjs` | R-CR-26 | `unit-session-client`、`unit-protocol` | 完成;兩個轉接層皆已接線 |
| 同時連線數上限(`maxConns`預設10000;`ss.admitConn`:拒絕時發`conn-refused`,每段滿載期間發一次`error('server busy')`) | `src/readSessionOpt.mjs`、`src/sessionServer.mjs` | R-CR-27 | `unit-readSessionOpt`、`unit-session-server` | 完成;兩個轉接層皆已接線 |
| 診斷與遮罩(經wsemi `getDiag`、`maskDiagErr`) | `src/_kit.mjs`、`src/sessionServer.mjs` | R-CR-08 | `unit-diag` | 完成 |
| 事件隔離與永不懸置 | `src/_kit.mjs`(`emitSafe`經wsemi `evEmit`) | R-CR-07 | `unit-isolation`、`unit-reentry`(同步重入與遠端值只讀一次)、`unit-session-pair`(隨機斷線之永不懸置)、`unit-hang-guard`(子行程限時之7個永不懸置情境,場景於`test/tools/hangScenario.mjs`) | 完成 |
| 入口與依賴邊界 | `src/WConvercr.mjs` | R-CR-02、R-CR-03 | `unit-entry` | 完成 |
| 行為表逐列對應 | — | R-CR-14 | `unit-rows`;工具`test/tools/checkRows.mjs`、清單`test/tools/rows.txt` | 完成(95/95) |
| 文件 | `README.md`(API一覽以`node toolg/modifyReadme.mjs`產生)、各函數JSDoc | R-CR-15 | `unit-close-reasons`(README所列`conn.close`之核心自傳原因與`src`相同;推導工具`test/tools/closeReasons.mjs`) | 完成 |

測試夾具:`test/tools/fakeConn.mjs`(假連線與兩端對接;`useViolationCheck()`於各會期測試檔之頂層`describe`掛上,斷言每個`protocol-violation`追蹤之`code`屬`ERR_CODES`且`count`為≥1之整數)、`test/tools/fakeTimer.mjs`(可推進之假計時器,含`pending()`)、`test/tools/chunkVectors.mjs`(畸形片段向量)、`test/tools/pushAllCost.mjs`(以精確涵蓋計廣播之工作量,供子行程執行)。

## 三、已知缺口與待辦

- 低階入口(`splitBytes`、`maxChunks`、`sendChunks`、`createAssembler`)之數值參數只收原始number(不收數字字串);`createAssembler`之`maxPendingBytesTotal`給了而無效者為不限(經`readSessionOpt`之路徑恆有限)。兩者已寫入JSDoc與README;主控2026-12-29裁定維持(供轉接層以`readSessionOpt`所得之值呼叫,不直接收使用者輸入)。
- `ss.pushTo`對非字串之`clientId`以`'disconnected'`落定(詞彙表不另增參數無效詞)。
- `execute`、`push`之權杖與前次取得者不同時須重新編碼一次(R-CR-25):`getToken`每次回傳不同權杖而資料甚大者,編碼耗時與記憶體高點約為二至五倍(依資料形狀);權杖不變者無此成本。
- 約10秒之大陣列案(`unit-envelope`,`this.timeout(120000)`);序列執行(`--no-parallel`)整套約20～50秒(視機器負載),變異檢查類工具以序列跑時須放寬單一變異之時限(如`--timeout-min`)。
- 已依保守者實作、主控2026-12-29裁定維持之項目:伺服端停止之詞彙(`'disconnected by server'`)、客戶端hello逾時為永久關閉、對端`chunkBytes`下限16384、握手被拒不再重試、逐則授權(握手之授權不保存)、轉接層偵測之畸形控制框是否計入違規上限;細目見規則帳本〈三、設計決定〉。
- 送某連線之伺服端hello期間,因他連線之變動已發過`connChange`,而該連線其後送出失敗或結束者,仍再發一次`connChange`(清單不含該連線,內容與前一次相同);改為不發會使事件變少,主控2026-12-29裁定維持(規則帳本〈四、刻意不做〉).
- 手組`po`(不經`readSessionOpt`)之`tokenType`仍只檢型別(`_kit.chkPo`),主控2026-12-29裁定維持。此項與其他刻意不做者見規則帳本〈四、刻意不做〉。
- 已知限制(README已載):封套解析後之巢狀深度無上限(只受`maxMessageBytes`約束),監聽者遞迴走訪須自行設限;`getToken`自己拋出之錯誤若在訊息內帶新權杖,核心無法遮罩。

## 四、最近一次驗證(cv2097,2027-01-02,1.0.17之後)

- 全套`npm test`:1246 passing、0 failing;wsemi 1.9.137.
- 改動:連不上之通知(R-CR-26)、同時連線數上限(R-CR-27);呼叫使用端函數而不等結果者改用`pm2resolve`.新測試配改前之`src`:52案轉紅.
- 改動行之機械變異:184項,首輪殺179;存活5項中2項補案後轉被殺,3項為等價(逐值比對差異0).
- 新舊互通:以兩個轉接層各跑用戶端與伺服端新舊共四種組合(小訊息、多片大訊息、推送、廣播、取消、驗證不過、關閉),輸出逐項相同.
- 下游以本版之核心跑其測試:兩個轉接層之全套分別為528、333 passing,皆0 failing;依賴轉接層之兩個自有套件,其一125 passing、0 failing,另一791 passing、1 failing(該套件轉交傳輸選項之清單尚無`maxConns`,須由其加入;其餘皆過).

### 前一次(sh2053,2026-12-31,1.0.16之後)

- 全套`npm test`:1225 passing、0 failing;wsemi 1.9.133.
- 改動(R-CR-25):`execute`之回覆於編碼途中被取消或連線結束者,不論輸出可否序列化皆只記`reply-dropped`,不發`error`;README補`terminate`內不要呼叫`cs.close()`,與型別陣列、`DataView`、`Buffer`以原種類往返所需之wsemi版本.
- 新增2案(取消、連線結束、未結束 × 可序列化、不可序列化;直接給物件與以Promise落定),以Promise落定者對改前之`src`轉紅,直接給物件者為釘住之現行行為;改動行之機械變異10項與改回舊寫法1項全數轉紅.

### 前一次(1.0.15之後,2026-12-30)

- 全套`npm test`:1223 passing、0 failing.
- 改動(R-CR-12):`cs.getAuthorization()`之失敗晚於較新之一次呼叫或會期永久關閉者,只reject並發`trace('token-late')`,不發`error`;README〈轉接層之責任界線〉補`ss.checkConn`沒有期限、由轉接層計時.
- 新增1案、改寫1案,兩案於改前之`src`皆紅;改動行之機械變異12種,11種被驗出,1種等價(`trace`之第2引數為空物件,展開後與未給相同).
- 下游以本版之核心跑其測試:`w-conver-ws` 489案、`w-conver-socketio` 287案、`w-conver-ws-client-webworker` 115案,皆全過.

### 前一次(1.0.14之後,2026-12-29)

- 全套`npm test`:1222 passing、0 failing.
- 改動(R-CR-25):`pm.resolve(v)`之`v.then`只讀一次而回覆只依該次;推送於編碼時停止會期或結束該連線者一律`'disconnected'`,先於資料之錯誤且不發`error`事件.
- 新增4案、改寫2案;12種植入錯誤全數轉紅(另1種為無作用之條件,已自程式移除).
- 下游以本版之核心跑其測試:`w-conver-ws` 336案、`w-conver-socketio` 169案、`w-runq-ws` 145案,皆全過;`w-conver-ws-client-webworker`未跑.

### 前一次(修正輪cc1835)

- 全套`npm test`:1211 passing、0 failing;行為表95/95.
- 本輪改動:重疊呼叫`cs.getAuthorization()`以最近一次之結果為準;未給`verifyConn`者`checkConn`不讀輸入;`connChange`之清單只含hello已送出者;廣播進度改為增量累加;README補`conn.close`之原因並加守門測試.
- 新增與改寫之案對改前之`src`與README:7案轉紅;每一項修正單獨改回(6項)皆至少一案轉紅.機械變異(改動行):38項殺33,存活5項為等價.
- 新舊對拍(隨機操作3,000組、136,814筆紀錄):0組不符;`connChange`列舉124種情形:次數與最後之清單皆同,清單內容依修正而異者78種.
- 下游以本輪之核心跑其測試:`w-conver-ws`(487案)全過;`w-conver-socketio`、`w-conver-ws-client-webworker`、`w-runq-ws`本輪未跑(前一輪cw1735時`w-conver-socketio`237案全過).
- 於複本試建`dist`成功且無循環依賴警告,匯出18項與`src`相同;jsdoc產製無錯誤.
