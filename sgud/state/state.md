# 狀態

本檔記載當前已開發功能之最新狀態(各功能做到哪裡、對應之規則帳本條目與測試檔、已知缺口與待辦、最近一次驗證),只記現況、不寫過程(過程寫入`sgud/exp/experience.md`).規則帳本(`sgud/rule/rulebook.md`)為藍圖、本檔為現況,兩者比對即知尚未做到者.過長時依功能類型拆為`state_<類型>.md`,本檔只留索引.

## 一、總況(`package.json`版本1.0.11;修正輪cc1729之改動晚於1.0.11)

- 本套件為與傳輸無關之w-conver協定2與會期核心,入口`src/WConvercr.mjs`具名匯出17項(R-CR-03);`dist/w-convercr.umd.js`以`node toolg/gDistRollup.mjs`建置,`node test/tools/checkDist.mjs`核對匯出集合與型別.
- 下游`w-conver-ws`、`w-conver-socketio`、`w-conver-ws-client-webworker`、`w-runq-ws`皆以本套件為核心;線上格式(協定版本2)不變,新舊版互通.
- 測試檔18個(`test/unit-*.test.mjs`),行為表95列全部有測試(`node test/tools/checkRows.mjs`).
- 兩端會期物件另提供轉接層鉤子:客戶端`cs.onViolation()`(轉接層自行偵測之畸形訊框,計入3次違規上限)、伺服端`verify-late`觀察事件(`verifyConn`逾握手期限才落定者);會期物件各成員皆有JSDoc.
- 設計決定與待主控裁示事項見規則帳本〈三、設計決定〉.

## 二、功能現況

| 功能 | 原始碼 | 規則帳本 | 測試檔 | 現況 |
| --- | --- | --- | --- | --- |
| 協定常數與固定詞彙(`PROTOCOL_VERSION`、`RE_ID`、`ENVELOPE_TYPES`、`ERR_CODES`23詞、`ACK_CODES`10詞) | `src/protocol.mjs` | R-CR-01、R-CR-04 | `unit-protocol` | 完成 |
| 封套編解碼與酬載轉換(`encodeEnvelope`、`decodeEnvelope`、`toU8`;內部`withAuthorization`不自入口匯出) | `src/envelope.mjs` | R-CR-04、R-CR-05、R-CR-25 | `unit-envelope`、`unit-snapshot` | 完成 |
| 切片與視窗送出(`splitBytes`、`maxChunks`、`sendChunks`;內部`prepareSend`不自入口匯出) | `src/chunks.mjs` | R-CR-04、R-CR-06、R-CR-13、R-CR-24 | `unit-chunks`、`unit-entry`(`kit.startSend`之先登記) | 完成;`sendChunks`=`prepareSend`加`start()`,用法不變 |
| 組裝器(`createAssembler`:依序、非末片長度下限、每連線與全體位元組上限、TTL、已拒收後續片) | `src/assembler.mjs` | R-CR-05、R-CR-13 | `unit-assembler`(含自舊實作移植之回歸與〈G2〉)、`unit-malicious` | 完成;非末片須 ≥ `min(chunkBytes, MIN_CHUNK_BYTES)`,每連線可留片段物件數 ≤ `min(floor(maxPendingBytesPerConn / minChunk), maxPendingPerConn * (maxTotal - 1))` |
| 兩端共用opt(`readSessionOpt`)與秘密(`authSecrets`) | `src/readSessionOpt.mjs`、`src/authSecrets.mjs` | R-CR-08、R-CR-09 | `unit-readSessionOpt`、`unit-diag` | 完成;`tokenType`為空字串或只有空白者視為未給取`'Bearer'`(已裁定);已移除之鍵讀取拋錯者同給了值 |
| 使用端資料於呼叫當下編碼(`execute`、`push`、`pushAll`、`pushTo`、`pm.resolve`、`pm.reject`) | `src/sessionClient.mjs`、`src/sessionServer.mjs` | R-CR-25 | `unit-snapshot` | 完成 |
| 伺服端會期(`createServerSession`:握手、驗證、派發、回覆、推送、取消、違規、停止) | `src/sessionServer.mjs`、`src/_kit.mjs` | R-CR-05~R-CR-07、R-CR-10、R-CR-13、R-CR-17、R-CR-19 | `unit-session-server`、`unit-session-pair`、`unit-malicious`、`unit-isolation`、`unit-state` | 完成;名額計「執行中之請求+未落定之回覆」,回覆外送落定當下釋放;每請求至多一次`reply-dropped`;`connChange`只在確實送出hello而連線仍在時發 |
| 客戶端會期(`createClientSession`:握手、呼叫、推送、取消、排隊、閒置逾時、永久關閉) | `src/sessionClient.mjs`、`src/_kit.mjs` | R-CR-10~R-CR-12、R-CR-18 | `unit-session-client`、`unit-session-pair`、`unit-malicious`、`unit-isolation`、`unit-reentry`、`unit-state` | 完成;連線結束與換連線皆先改完狀態再呼叫外部函數;已永久關閉者再入(`onDenied`、版本不合、違規)無作用;`error`監聽者內同步`onDisconnect`改走永久關閉之收尾 |
| 診斷與遮罩(經wsemi `getDiag`、`maskDiagErr`) | `src/_kit.mjs`、`src/sessionServer.mjs` | R-CR-08 | `unit-diag` | 完成 |
| 事件隔離與永不懸置 | `src/_kit.mjs`(`emitSafe`經wsemi `evEmit`) | R-CR-07 | `unit-isolation`、`unit-reentry`(同步重入與遠端值只讀一次)、`unit-session-pair`(隨機斷線之永不懸置)、`unit-hang-guard`(子行程限時之7個永不懸置情境,場景於`test/tools/hangScenario.mjs`) | 完成 |
| 入口與依賴邊界 | `src/WConvercr.mjs` | R-CR-02、R-CR-03 | `unit-entry` | 完成 |
| 行為表逐列對應 | — | R-CR-14 | `unit-rows`;工具`test/tools/checkRows.mjs`、清單`test/tools/rows.txt` | 完成(95/95) |
| 文件 | `README.md`(API一覽以`node toolg/modifyReadme.mjs`產生)、各函數JSDoc | R-CR-15 | — | 完成 |

測試夾具:`test/tools/fakeConn.mjs`(假連線與兩端對接;`useViolationCheck()`於各會期測試檔之頂層`describe`掛上,斷言每個`protocol-violation`追蹤之`code`屬`ERR_CODES`且`count`為≥1之整數)、`test/tools/fakeTimer.mjs`(可推進之假計時器,含`pending()`)、`test/tools/chunkVectors.mjs`(畸形片段向量)。

## 三、已知缺口與待辦

- 低階入口(`splitBytes`、`maxChunks`、`sendChunks`、`createAssembler`)之數值參數只收原始number(不收數字字串);`createAssembler`之`maxPendingBytesTotal`給了而無效者為不限(經`readSessionOpt`之路徑恆有限)。兩者已寫入JSDoc與README,待主控確認是否改依「數字字串一律轉換」。
- `ss.pushTo`對非字串之`clientId`以`'disconnected'`落定(詞彙表不另增參數無效詞)。
- `execute`、`push`之權杖與前次取得者不同時須重新編碼一次(R-CR-25):`getToken`每次回傳不同權杖而資料甚大者,編碼耗時與記憶體高點約為二至五倍(依資料形狀);權杖不變者無此成本。
- 約10秒之大陣列案(`unit-envelope`,`this.timeout(120000)`);序列執行(`--no-parallel`)整套約20～50秒(視機器負載),變異檢查類工具以序列跑時須放寬單一變異之時限(如`--timeout-min`)。
- 待主控裁示且已先依保守者實作之項目:伺服端停止之詞彙(`'disconnected by server'`)、客戶端hello逾時為永久關閉、對端`chunkBytes`下限16384、握手被拒不再重試、逐則授權(握手之授權不保存)、轉接層偵測之畸形控制框是否計入違規上限;細目見規則帳本〈三、設計決定〉。
- 手組`po`(不經`readSessionOpt`)之`tokenType`仍只檢型別(`_kit.chkPo`);是否收嚴待裁示。此項與其他刻意不做者見規則帳本〈四、刻意不做〉。
- 已知限制(README已載):封套解析後之巢狀深度無上限(只受`maxMessageBytes`約束),監聽者遞迴走訪須自行設限;`getToken`自己拋出之錯誤若在訊息內帶新權杖,核心無法遮罩。

## 四、最近一次驗證(2026-12-28,修正輪cc1729)

- 全套`npm test`:1191 passing、0 failing;行為表95/95。
- 隨機模擬(兩端真實會期3組、假時鐘、投遞同步／微任務／排隊混合、外部函數內隨機重入,5,300組):每筆呼叫皆落定且內容為呼叫當下者、不殘留計時器、`connClose`次數等於連上次數、最後一次`connChange`之清單等於`connIds()`,皆無不符(同一程式對改前之`src`,200組有162組不符)。由此查出並修正一處:送hello期間由他連線之公告先行列入、其後送出失敗者未再公告(R-CR-18⑧)。
- 本輪新增之案對改前之`src`:55案轉紅;每一項修正單獨改回(23項)皆至少一案轉紅。
- 機械變異(改動行):444項殺423,存活21項中6項補案後轉被殺、15項為等價。
- 新舊對拍(8種情境、同步與非同步、兩端新舊四種組合)0差異;真實WebSocket以`w-conver-ws`之轉接層互通,四種組合各3輪之兩端紀錄全同。下游`w-conver-ws`(400案)、`w-conver-socketio`(237案)以本輪之核心跑其測試全過;`w-conver-ws-client-webworker`、`w-runq-ws`未跑。
- 於複本試建`dist`成功且無循環依賴警告,匯出17項不變;jsdoc產製無錯誤。
