# 規則帳本: 安全與資源: 遠端輸入、診斷與秘密、資源上限、協定違規

本檔為`rulebook.md`之分冊;套件定位、盤點指令之執行方式與各分冊之索引見`rulebook.md`.

### R-CR-05 遠端輸入不可信
- 規則:遠端字串(id、func、meta之鍵)只當`Map`/`Set`之鍵;片標頭與hello逐項驗證(安全整數、依序、範圍);遠端值不進`error`事件與預設診斷;`decodeEnvelope`只接受`t`為自有鍵且屬`ENVELOPE_TYPES`、`id`合`RE_ID`者; **非末片之長度下限**:多片訊息之非末片(`seq < total - 1`)長度須 ≥ `minChunk = Math.min(chunkBytes, MIN_CHUNK_BYTES)`,不足者`'protocol error'`並計違規(末片不限),片數上限`maxTotal = ceil(maxMessageBytes / minChunk)`與此下限共用同一個`minChunk`(協定版本2之合法送端非末片恆為`min(兩端chunkBytes)` ≥ 16384,不受影響); **回覆關聯id**:客戶端對進行中`execute`之id所組成之完整訊息只收`res`、`err`(封套id同片段id),封套為`push`者視同協定違規(回ack`'protocol error'`、該呼叫以`'protocol error'`落定、計一次違規、不發`serverPush`).
- 盤點:`git grep --untracked -nE "\[(id|connKey|env\.id|meta\.id)\]\s*(=[^=]|\))" -- src`(以遠端字串當物件鍵之寫入;應無命中).
- 測試:`test/unit-malicious.test.mjs`(畸形meta表24項、缺片、重送、`__proto__`id、hello表、惡意回覆封套)、`test/unit-envelope.test.mjs`、`test/unit-assembler.test.mjs`(〈G2: 非末片之長度下限…〉6案:小`chunkBytes`時下限隨之變小、末片不限、片數上限與下限共用)、`test/unit-session-client.test.mjs`(〈G1: 進行中之execute收到id相同之push封套〉5案).
- 盤點(非末片下限):`git grep -nE "minChunk" -- src/assembler.mjs`(下限判定與片數上限共用同一個`minChunk`);自`unit-assembler`之案內以小於`minChunk`之非末片為合法輸入者,須是以低階入口之小`chunkBytes`為前提(下限隨之變小).

### R-CR-08 診斷與秘密
- 規則:診斷一律經wsemi `getDiag`(`funLog(label, safe, detail)`);該請求之`authorization`以`diag.with({ values })`加為秘密;`pm.reject`之值經`maskDiagErr`後才回給遠端,不可序列化者為`'handler error'`;`error`事件只發固定詞彙; `authSecrets(authorization)`列全文、第一個空白之後者與最後一個空白之後者(後兩者至少4字元,回傳值去重),使`tokenType`內含空白(如`'My Scheme'`)時單獨出現之權杖亦被遮罩; 監聽者(`execute`以外)與`cbProgress`之失敗診斷之`getDetail`為錯誤本身,遮罩與`execute`路徑同等(客戶端區域之`emitSafe`以事件發出當時之`lastAuth`;`kit.makeProgress(cb, getD)`以該呼叫自己之`authorization`與`lastAuth`兩者〔權杖輪換後兩者不同,只遮後者會漏〕;伺服端`clientPush`與`execute`以該則請求之`authorization`; `connChange`與`pushAll`/`pushTo`之`cbProgress`無請求,用預設診斷);`error`事件之監聽者失敗只隔離不記錄(防遞迴).
- 測試:`test/unit-diag.test.mjs`(權杖與遠端func不出現於落定值、事件、診斷、trace;〈G5: …〉6案:監聽者與`cbProgress`失敗之`detail`為錯誤本身且已遮罩、`error`監聽者失敗不記錄;`tokenType`含空白之端到端遮罩)、`test/unit-protocol.test.mjs`(`authSecrets`之全部組合,行為表(1)第5列);`test/unit-isolation.test.mjs`(`guard`之診斷:標籤與安全摘要不含例外文字,細節為例外本身(正向對照);預設出口(console)於`logDetail`為false時只輸出安全摘要、為true時含細節).
- 斷言寫法:「不得出現某文字」類斷言之序列化一律用`test/tools/dumpAll.mjs`(`util.inspect`全深度),不用`JSON.stringify`——`JSON.stringify(Error)`得`{}`,對含`Error`之診斷細節恆真(F7);並須附正向對照(同一偵測方式看得到該文字).
- 已知限制:核心只能遮罩其已知之權杖(`lastAuth`);`getToken`自己拋出之錯誤若在訊息內帶新權杖,核心認不得而無法遮罩(README〈身分驗證責任〉已寫明,使用方勿把權杖寫進錯誤訊息).

### R-CR-13 資源上限與釋放
- 規則:每連線與全體之組裝位元組與則數上限、外送視窗;連線結束(`onClose`)全數釋放並清計時器.**名額**(每連線`maxInflightPerConn`):`execute`請求自收到起占用,至其回覆之外送落定(全部片段獲ack、`cancel`停止、ack逾時、負ack或連線結束)才釋放(用戶端`push`無回覆,至驗證通過即釋放: **先釋放名額,再發`clientPush`並回ack**),即`admit`之上限以`st.inflight.size + st.replies.size`計,`reply`先登錄`st.replies`再釋放`st.inflight`(名額交棒,同步重入不見名額空出);`id`已在`st.inflight`或`st.replies`者以`'protocol error'`拒收並計違規(不覆寫傳送中之回覆);超額者ack`'too many pending'`(不計違規),故對端不回ack時外送片數、ack計時器與已編碼位元組之總量有界;`cancel`仍能停止傳送中之回覆.**外送上限**:推送(`pushAll`、`pushTo`)以`st.sends.size`計,達`maxInflightPerConn`時`'server busy'`;回覆不因外送上限被拒(數量已受名額約束),外送控制物件先登記於`st.sends`才送第一片(R-CR-24).**每連線最多可留之片段物件數**(組裝中之訊息只留非末片,末片到齊即組裝交付):`min(floor(maxPendingBytesPerConn / minChunk), maxPendingPerConn * (maxTotal - 1))`,其中`minChunk = min(chunkBytes, MIN_CHUNK_BYTES)`、`maxTotal = ceil(maxMessageBytes / minChunk)`(R-CR-05).`teardown`標記後晚到之落定不再發`reply-dropped`(每請求至多一次).**落定當下同步釋放**:外送自`st.sends`、`st.replies`移除於其落定之同一同步流程內(`sendOf`之`unregister`),不待微任務,故同步獲ack後隨即再推送、再收請求或`cancel`者,所計只含未落定者.**廣播進度**:`pushAll`之合計逐片累加增量,每片之工作量不隨連線數增加(總工作量與片數成正比).
- 盤點:`git grep --untracked -nE "st\.replies|st\.inflight|st\.sends" -- src/sessionServer.mjs`(`admit`、`reply`、`teardown`、`cancel`、推送各站點).
- 盤點(每片或每則走訪全部連線者):`git grep --untracked -nE "reduce\(|states\.values\(\)" -- src`(5處,皆非逐片:`connIds`、`announce`每次連線變動一次,`pushAll`取對象每次廣播一次,`stopSessions`二處各一次);工作量之量測`node test/tools/pushAllCost.mjs 25 100 400`.
- 測試:`test/unit-assembler.test.mjs`、`test/unit-chunks.test.mjs`、`test/unit-malicious.test.mjs`(大量未完成後斷線)、`test/unit-session-server.test.mjs`(〈名額: 請求自收到起占用, 至其回覆外送落定才釋放〉:F1①3倍請求有界且超額`'too many pending'`、F1②同id、F1③名額恢復(ack、多片、cancel、負ack、連線結束)、每連線獨立、F2每請求至多一次`reply-dropped`;廣播進度之逐片值、廣播之工作量與連線數成正比)、`test/unit-state.test.mjs`(落定當下同步釋放).

### R-CR-20 遠端值只讀一次(快照)
- 規則:遠端提供之物件(`meta`、hello、`conn`成員、`opt`)之欄位以`snapKeys`取一次快照後再使用,酬載長度以`u8Len`讀一次並與內部槽長度比對; 不信任可被覆寫之`length`、每次回不同值之取值器; 讀取拋錯者視為畸形(不外洩).`snapKeys`對讀取拋錯之鍵取`undefined`,與未給混同:選用而須嚴格檢查之鍵(hello之`authorization`與`chunkBytes`、`opt.verified`、`o.diag`、`o.trace`、`o.timer`)須給第3參數`bad`並據以拒收;`conn`之選用鍵(`address`、`query`、`headers`、`peerChunkBytes`)與必有值檢查之鍵(`meta`三欄、`id`、`sendChunk`等)不需要.
- 盤點:`git grep --untracked -nE "snapKeys\(|u8Len\(" -- src`.
- 測試:`test/unit-assembler.test.mjs`(`length`存取器拋錯與不穩)、`test/unit-malicious.test.mjs`、`test/unit-reentry.test.mjs`(客戶端meta單一快照;酬載`length`於組裝器驗證後才改值者該片不計入下載進度)、`test/unit-entry.test.mjs`.

### R-CR-21 協定違規之計數站點與其 code 不變式
- 規則:每個違規站點以`viol.hit(code)`計一次(伺服端`st.viol.hit`、客戶端`viol.hit`),`code`須為`ERR_CODES`之詞,經`trace('protocol-violation', { code, count })`對外,`count`自1起逐次加1,累計3次關閉(伺服端`close('protocol error')`、客戶端永久關閉); 組裝層拒收而帶`violation`者傳其拒收碼,其餘站點傳`'protocol error'`; 容量類拒收(`message too large`之客戶端、`too many pending`、`server busy`)不計違規.
- 盤點:`git grep --untracked -nE "\bhit\(" -- src`(命中14處=站點全集13處加1處定義:伺服端`st.viol.hit(`7處;客戶端`handleChunk`內`hit(`5處、`onViolation`之`viol.hit(`1處;`handleChunk`之`hit`為「回ack後連線未換者才`viol.hit`」之包裝,其定義內之`viol.hit(code)`不另計;新增站點須同時被至少一案觸發).
- 測試:夾具`test/tools/fakeConn.mjs`之`useViolationCheck()`於各會期測試檔(`unit-session-server`、`unit-session-client`、`unit-session-pair`、`unit-malicious`、`unit-reentry`、`unit-isolation`、`unit-diag`)之`describe`內呼叫,每案之後統一斷言該案內全部`protocol-violation`之trace皆帶屬`ERR_CODES`之`code`與正整數`count`(任一站點誤傳`undefined`者於觸發它之任一案現形); 逐站點之次數與關閉行為見`unit-session-server`、`unit-session-client`、`unit-malicious`.

### R-CR-27 同時連線數上限由核心判定
- 規則:`maxConns`由`readSessionOpt`讀(1～1000000,預設10000);轉接層於建立傳輸之前呼叫`ss.admitConn(count)`,`false`者以傳輸之拒絕方式回應.計數由轉接層負責(含尚未通過握手者;獲准至建立完成之間有非同步空檔者另計),核心不以`states`計(尚未`attach`者不在其內).每次拒絕發`trace('conn-refused', { count, max })`;`error('server busy')`每段滿載只發一次(`full`),先記旗標再通知,某次呼叫之`count`低於上限即清除;停止中不發`error`.`count`不是0以上之整數者拋錯,不得默認放行或拒絕.
- 盤點:`git grep --untracked -nE "maxConns|admitConn|\bfull\b" -- src`.
- 測試:`test/unit-session-server.test.mjs`(〈admitConn〉6案)、`test/unit-readSessionOpt.test.mjs`(範圍、預設、無效值).
