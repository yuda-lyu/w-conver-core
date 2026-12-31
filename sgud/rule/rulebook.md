# 規則帳本

本檔為套件設計與開發階段之規則帳本(藍圖),為要求程式碼須長成什麼樣,或由規格產出之測試(項目/說明/流程)有哪些,包含軸、單一擁有者、已知限制、破壞性變更紀錄,以及對應是哪些測試檔案或指令等,由agent自行編列、擴充與維護.當前已做到哪些記於`sgud/state/state.md`.過長時依類型拆為`rulebook_<類型>.md`,本檔只留索引.

盤點指令一律於套件根執行;檔案皆未必入版控,故`git grep`加`--untracked`.測試指令:`npm test`(全部)或`node node_modules/mocha/bin/mocha.js test/<檔> --no-parallel --timeout 60000`.

## 一、套件定位與單一擁有者

- 本套件為與傳輸無關之w-conver協定2與會期核心:協定常數、封套編解碼、分片與組裝、握手、請求與回覆、推送、取消、逾時、違規處置、資源上限與診斷;**不含任何傳輸**(連線建立、重連、心跳、框架編碼皆屬轉接層).
- 單一擁有者:錯誤與拒收詞彙=`src/protocol.mjs`(`ERR`、`ERR_CODES`、`ACK_CODES`);兩端共用opt=`src/readSessionOpt.mjs`;兩端共用之事件隔離、外送、診斷、違規計數=`src/_kit.mjs`;片段切分與送出=`src/chunks.mjs`;組裝=`src/assembler.mjs`;封套=`src/envelope.mjs`.

## 二、規則

### R-CR-01 錯誤詞彙單一來源
- 規則:落定值、`error`事件值、ack拒收碼與`conn.close(reason)`之`reason`之字面只定義於`src/protocol.mjs`;他處一律引用`ERR.*`;`conn.close/terminate`只收`ERR_CODES`內之詞彙(其餘取`'disconnected'`).控制訊息之`t`值(`'hello'`、`'partial expired'`)為線上格式,不屬詞彙表.
- 盤點:`git grep --untracked -nE "['\"](disconnected|disconnected by server|closed|timeout|aborted|permission denied|message too large|too many pending|server busy|no handler|handler error|protocol error|protocol version mismatch|getToken failed|listener threw|partial expired)['\"]" -- src ':!src/protocol.mjs' | grep -vE "^[^:]+:[0-9]+:\s*(//|\*|/\*)"`
- 站點全集與判準:去掉整行註解後只應命中2處:`src/sessionServer.mjs`之控制訊息`{ t: 'partial expired', id }`(線上格式)與`src/readSessionOpt.mjs`之選項名`'timeout'`;其餘命中=未套.
- 盤點(核心自己傳給`conn.close`、`conn.terminate`之原因):`node test/tools/closeReasons.mjs`(以語法樹自各呼叫站點往回推導,`unknown`須為空;新增站點而推導不出者先補工具).
- 測試:`test/unit-close-reasons.test.mjs`(上列推導之結果與README所列逐項相同)、`test/unit-protocol.test.mjs`(`ERR_CODES`23詞與`ACK_CODES`10詞逐字)、`test/unit-malicious.test.mjs`(錯誤詞彙屬`ERR_CODES`)、`test/unit-session-pair.test.mjs`(永不懸置之落定值屬`ERR_CODES`).

### R-CR-02 無傳輸專屬字樣與依賴
- 規則:`src/`只匯入`wsemi/src/<名>.mjs`與相對模組;不使用`events`、`ws`、`socket.io`、Node內建、`require`、`window`/`document`/`navigator`、`Buffer`、`process`;瀏覽器與Node皆可用.
- 盤點:`git grep --untracked -nE "from '[^.w]|\brequire\(|\b(Buffer|process|__dirname)\b" -- src | grep -vE "^[^:]+:[0-9]+:\s*(//|\*|/\*)"`(去掉整行註解後應無命中;`window`為視窗大小之選項名,不計).
- 測試:`test/unit-entry.test.mjs`(掃描原始碼);建置:`node toolg/gDistRollup.mjs && node test/tools/checkDist.mjs`.

### R-CR-03 入口只有具名匯出(18項)
- 規則:`src/WConvercr.mjs`只有具名匯出:`PROTOCOL_VERSION`、`RE_ID`、`MIN_CHUNK_BYTES`、`ENVELOPE_TYPES`、`ERR_CODES`、`ACK_CODES`、`toU8`、`encodeEnvelope`、`decodeEnvelope`、`splitBytes`、`maxChunks`、`sendChunks`、`createAssembler`、`authSecrets`、`readSessionOpt`、`SESSION_OPT_KEYS`、`createServerSession`、`createClientSession`;內部模組(`_util`、`_kit`)不匯出;`dist/w-convercr.umd.js`以`require`載入後匯出集合相同.
- 盤點:`node test/tools/checkDist.mjs`(須先建置).
- 測試:`test/unit-entry.test.mjs`、`test/unit-assembler.test.mjs`(匯出集合).

### R-CR-04 線上格式不變(協定版本2)
- 規則:`PROTOCOL_VERSION`=2;封套鍵與`ENVELOPE_TYPES`(`req`、`res`、`push`、`err`、`cancel`);片標頭`{ id, seq, total }`;`RE_ID`=`/^[A-Za-z0-9_-]{1,64}$/`;`ACK_CODES`之值;兩端共用opt之鍵名、範圍與預設.
- 測試:`test/unit-protocol.test.mjs`(常數與詞彙表)、`test/unit-assembler.test.mjs`(自舊實作移植之回歸,含向量比對)、`test/unit-readSessionOpt.test.mjs`(範圍與預設).

### R-CR-05 遠端輸入不可信
- 規則:遠端字串(id、func、meta之鍵)只當`Map`/`Set`之鍵;片標頭與hello逐項驗證(安全整數、依序、範圍);遠端值不進`error`事件與預設診斷;`decodeEnvelope`只接受`t`為自有鍵且屬`ENVELOPE_TYPES`、`id`合`RE_ID`者; **非末片之長度下限**:多片訊息之非末片(`seq < total - 1`)長度須 ≥ `minChunk = Math.min(chunkBytes, MIN_CHUNK_BYTES)`,不足者`'protocol error'`並計違規(末片不限),片數上限`maxTotal = ceil(maxMessageBytes / minChunk)`與此下限共用同一個`minChunk`(協定版本2之合法送端非末片恆為`min(兩端chunkBytes)` ≥ 16384,不受影響); **回覆關聯id**:客戶端對進行中`execute`之id所組成之完整訊息只收`res`、`err`(封套id同片段id),封套為`push`者視同協定違規(回ack`'protocol error'`、該呼叫以`'protocol error'`落定、計一次違規、不發`serverPush`).
- 盤點:`git grep --untracked -nE "\[(id|connKey|env\.id|meta\.id)\]\s*(=[^=]|\))" -- src`(以遠端字串當物件鍵之寫入;應無命中).
- 測試:`test/unit-malicious.test.mjs`(畸形meta表24項、缺片、重送、`__proto__`id、hello表、惡意回覆封套)、`test/unit-envelope.test.mjs`、`test/unit-assembler.test.mjs`(〈G2: 非末片之長度下限…〉6案:小`chunkBytes`時下限隨之變小、末片不限、片數上限與下限共用)、`test/unit-session-client.test.mjs`(〈G1: 進行中之execute收到id相同之push封套〉5案).
- 盤點(非末片下限):`git grep -nE "minChunk" -- src/assembler.mjs`(下限判定與片數上限共用同一個`minChunk`);自`unit-assembler`之案內以小於`minChunk`之非末片為合法輸入者,須是以低階入口之小`chunkBytes`為前提(下限隨之變小).

### R-CR-06 全部計時器經注入之timer,且可由trace觀察
- 規則:`setTimeout/clearTimeout`只出現於`src/_util.mjs`之全域後備(`pickTimer`),其餘一律`timer.setTimeout`;hello逾時、ack逾時、組裝逾時、閒置逾時皆有trace事件;連線關閉、呼叫落定、`stopSessions`、`cs.close`後`timer.pending()`為0.
- 盤點:`git grep --untracked -nE "\b(setTimeout|clearTimeout|setInterval|clearInterval)\(" -- src | grep -v "timer\."`(只應命中`src/_util.mjs`之全域後備2行).
- 測試:`test/unit-session-pair.test.mjs`(各案末斷言`timer.pending()===0`)、`test/unit-diag.test.mjs`(`onTrace`路徑).

### R-CR-07 使用端與轉接層程式被隔離,永不懸置
- 規則:監聽者(經wsemi `evEmit`)、`verifyConn`、`getToken`、`cbProgress`、`onTrace`、`funLog`、`conn`成員(`sendChunk`、`sendControl`、`close`、`terminate`、`release`)與`ack`函數拋錯或回傳被拒絕之Promise,皆不成為uncaughtException或unhandledRejection;`execute`、`push`、`pushAll`、`pushTo`、`close`必然落定.不得自寫派發器:全部通知經`kit.emitSafe`(`evEmit`).
- 盤點:`git grep --untracked -nE "\.emit\(|\bevEmit\(" -- src | grep -vE "^[^:]+:[0-9]+:\s*(//|\*|/\*)"`(只應命中2處`evEmit(`之呼叫:`src/_kit.mjs`之`emitSafeD`與`src/sessionServer.mjs`之派發`execute`;出現`.emit(`=自寫派發).
- 測試:`test/unit-isolation.test.mjs`(5種壞函數×各接點)、`test/unit-session-pair.test.mjs`(隨機丟片/斷線之永不懸置)、`test/unit-session-server.test.mjs`、`test/unit-session-client.test.mjs`.

### R-CR-08 診斷與秘密
- 規則:診斷一律經wsemi `getDiag`(`funLog(label, safe, detail)`);該請求之`authorization`以`diag.with({ values })`加為秘密;`pm.reject`之值經`maskDiagErr`後才回給遠端,不可序列化者為`'handler error'`;`error`事件只發固定詞彙; `authSecrets(authorization)`列全文、第一個空白之後者與最後一個空白之後者(後兩者至少4字元,回傳值去重),使`tokenType`內含空白(如`'My Scheme'`)時單獨出現之權杖亦被遮罩; 監聽者(`execute`以外)與`cbProgress`之失敗診斷之`getDetail`為錯誤本身,遮罩與`execute`路徑同等(客戶端區域之`emitSafe`以事件發出當時之`lastAuth`;`kit.makeProgress(cb, getD)`以該呼叫自己之`authorization`與`lastAuth`兩者〔權杖輪換後兩者不同,只遮後者會漏〕;伺服端`clientPush`與`execute`以該則請求之`authorization`; `connChange`與`pushAll`/`pushTo`之`cbProgress`無請求,用預設診斷);`error`事件之監聽者失敗只隔離不記錄(防遞迴).
- 測試:`test/unit-diag.test.mjs`(權杖與遠端func不出現於落定值、事件、診斷、trace;〈G5: …〉6案:監聽者與`cbProgress`失敗之`detail`為錯誤本身且已遮罩、`error`監聽者失敗不記錄;`tokenType`含空白之端到端遮罩)、`test/unit-protocol.test.mjs`(`authSecrets`之全部組合,行為表(1)第5列);`test/unit-isolation.test.mjs`(`guard`之診斷:標籤與安全摘要不含例外文字,細節為例外本身(正向對照);預設出口(console)於`logDetail`為false時只輸出安全摘要、為true時含細節).
- 斷言寫法:「不得出現某文字」類斷言之序列化一律用`test/tools/dumpAll.mjs`(`util.inspect`全深度),不用`JSON.stringify`——`JSON.stringify(Error)`得`{}`,對含`Error`之診斷細節恆真(F7);並須附正向對照(同一偵測方式看得到該文字).
- 已知限制:核心只能遮罩其已知之權杖(`lastAuth`);`getToken`自己拋出之錯誤若在訊息內帶新權杖,核心認不得而無法遮罩(README〈身分驗證責任〉已寫明,使用方勿把權杖寫進錯誤訊息).

### R-CR-09 opt單一讀取處與已移除之鍵
- 規則:兩端共用opt只由`readSessionOpt(rd, side)`讀取(每鍵一次,不改寫呼叫端opt);已移除之鍵先於其他鍵讀取並同步拋錯:`strSplitLength`(兩端)、`token`(客戶端),以`rd.status(鍵) !== 'absent'`判定(讀取拋錯屬給了值而同樣拋錯;不以`rd.read`之值判定,其讀取拋錯與未給同為`undefined`);其餘無效值取預設(`tokenType`為空字串或只有空白者亦視為無效而取`'Bearer'`,否則`authorization`為`' <權杖>'`;警告尾句為`must be a non-blank string`);`verifyConn`給了而無效者全部拒絕並於建構後下一微任務發一次`error`.所讀之鍵另以`SESSION_OPT_KEYS`(`{ server, client }`,皆凍結)匯出,供轉接層併入`getOptReader`之`known`;新增或移除共用鍵時一併改此表(測試以記錄讀取之`rd`比對兩者集合相等).
- 測試:`test/unit-readSessionOpt.test.mjs`(行為表(9)全16列,含`tokenType`之空白掃描、`SESSION_OPT_KEYS`與實際所讀之鍵相等);`test/unit-session-client.test.mjs`(`tokenType`空白者之`authorization`);`test/unit-entry.test.mjs`(`o`之鍵只讀一次).

### R-CR-10 `conn`契約
- 規則:`sendChunk`回傳`false`=無法送出;回傳`{ release() }`者於該訊息全部片段落定時呼叫;其他回傳值=已送出無須釋放;ack逾時以`terminate`(未提供則`close`);對端片長驗證於16384～1048576,外送片長取己方與對端較小者;`_kit.chkPo`拒收手組之`po`(`chunkBytes`範圍、`maxMessageBytes≥chunkBytes`); `verifyConn`每次收到之`query`、`headers`為淺複本(一般物件逐一複製自有可列舉鍵,值為陣列者亦複製;非一般物件照原樣;複製時讀取拋錯者視為拒絕),使用端於其內之改動不影響同一連線其後之驗證與`conn`; 未給`verifyConn`者`ss.checkConn`不讀輸入之任何欄位(先判`verifyConn`再讀),輸入為一般物件且未停止即`true`; 對端片長之來源:未驗證模式取客戶端hello之`chunkBytes`,已驗證模式(`opt.verified`)只取`conn.peerChunkBytes`(其後之`onHello`為空操作),未給者取己方之片長而可能超過對端之上限,故轉接層須自行給.
- 測試:`test/unit-session-pair.test.mjs`(各種回傳形狀、片長取小、ack逾時terminate)、`test/unit-isolation.test.mjs`、`test/unit-session-server.test.mjs`(含未給`verifyConn`者不讀欄位、已驗證模式之片長來源)、`test/unit-session-client.test.mjs`、`test/unit-entry.test.mjs`.

### R-CR-11 用戶端排隊與斷線政策
- 規則:等候hello之呼叫跨重連保留,直到其自身之`timeout`、`signal`或永久關閉;已送出任一片之呼叫(在途)於`cs.onDisconnect`以其`code`落定(`'disconnected'`或`'disconnected by server'`,其餘取`'disconnected'`);`onDisconnect`恆為暫時中斷.
- 測試:`test/unit-session-pair.test.mjs`(排隊、在途、逾時與signal)、`test/unit-session-client.test.mjs`(行為表(11)第5、13列).

### R-CR-12 永久關閉只有四條路徑
- 規則:`cs.shutdown(code)`(含`cs.close()`=`shutdown('closed')`,恆resolve)、`cs.onDenied()`(`'permission denied'`)、協定版本不合(含hello逾時)、累計3次協定違規(每連線);關閉後所有排隊與在途呼叫及其後之呼叫以首個`code`落定; `cs.getAuthorization()`失敗者先記下(`authFailed`)再發`error`,其後之`shutdown`、`close`(含該`error`監聽者內呼叫者)以`'getToken failed'`為終態,再次呼叫`cs.getAuthorization()`時清除; 重疊呼叫`cs.getAuthorization()`者以呼叫序號(`authSeq`)判,只有最近一次者之結果可改`authFailed`,較舊者晚到之失敗,與會期永久關閉後才到之失敗,只reject並發`trace('token-late')`,不發`error`,不影響終態; `execute`、`push`逐則取權杖之失敗只落定該呼叫(連線仍有效),不屬終態原因; 已永久關閉者(含`cs.close()`、`cs.shutdown(code)`之後)再呼叫`onDenied`、版本不合、違規累計皆無作用(`failPermanent`首個原因為準,不重發`error`、不改原因,`error`監聽者內再呼叫亦不遞迴); `error`監聽者於永久關閉之通知期間同步使轉接層呼叫`cs.onDisconnect`者(連線尚未收尾),`disconnectCore`改走永久關閉之收尾(全部呼叫以終態原因落定、`connClose`之原因為終態原因且恰一次),其間之內部例外(`guard`→`lostConn`)亦以終態原因`close`而不另`terminate`.
- 盤點:`git grep --untracked -nE "authFailed|authSeq" -- src/sessionClient.mjs`(寫入只在`getAuthorization`內,讀取只在`shutdown`).
- 測試:`test/unit-session-client.test.mjs`(行為表(11)第6、7、8、12列;〈getAuthorization() 重疊呼叫〉6格、〈失敗晚於永久關閉〉6格與對照)、`test/unit-session-pair.test.mjs`、`test/unit-malicious.test.mjs`、`test/unit-reentry.test.mjs`(〈客戶端: 永久關閉與error監聽者之同步重入〉:F3(onDenied與3次違規各配`onDisconnect`兩種重入、`guard`→`lostConn`)、F4(重複`onDenied`、監聽者內再呼叫不遞迴、畸形片累計、`cs.close()`/`cs.shutdown`/違規之後才到之`onDenied`)).

### R-CR-13 資源上限與釋放
- 規則:每連線與全體之組裝位元組與則數上限、外送視窗;連線結束(`onClose`)全數釋放並清計時器.**名額**(每連線`maxInflightPerConn`):`execute`請求自收到起占用,至其回覆之外送落定(全部片段獲ack、`cancel`停止、ack逾時、負ack或連線結束)才釋放(用戶端`push`無回覆,至驗證通過即釋放: **先釋放名額,再發`clientPush`並回ack**),即`admit`之上限以`st.inflight.size + st.replies.size`計,`reply`先登錄`st.replies`再釋放`st.inflight`(名額交棒,同步重入不見名額空出);`id`已在`st.inflight`或`st.replies`者以`'protocol error'`拒收並計違規(不覆寫傳送中之回覆);超額者ack`'too many pending'`(不計違規),故對端不回ack時外送片數、ack計時器與已編碼位元組之總量有界;`cancel`仍能停止傳送中之回覆.**外送上限**:推送(`pushAll`、`pushTo`)以`st.sends.size`計,達`maxInflightPerConn`時`'server busy'`;回覆不因外送上限被拒(數量已受名額約束),外送控制物件先登記於`st.sends`才送第一片(R-CR-24).**每連線最多可留之片段物件數**(組裝中之訊息只留非末片,末片到齊即組裝交付):`min(floor(maxPendingBytesPerConn / minChunk), maxPendingPerConn * (maxTotal - 1))`,其中`minChunk = min(chunkBytes, MIN_CHUNK_BYTES)`、`maxTotal = ceil(maxMessageBytes / minChunk)`(R-CR-05).`teardown`標記後晚到之落定不再發`reply-dropped`(每請求至多一次).**落定當下同步釋放**:外送自`st.sends`、`st.replies`移除於其落定之同一同步流程內(`sendOf`之`unregister`),不待微任務,故同步獲ack後隨即再推送、再收請求或`cancel`者,所計只含未落定者.**廣播進度**:`pushAll`之合計逐片累加增量,每片之工作量不隨連線數增加(總工作量與片數成正比).
- 盤點:`git grep --untracked -nE "st\.replies|st\.inflight|st\.sends" -- src/sessionServer.mjs`(`admit`、`reply`、`teardown`、`cancel`、推送各站點).
- 盤點(每片或每則走訪全部連線者):`git grep --untracked -nE "reduce\(|states\.values\(\)" -- src`(5處,皆非逐片:`connIds`、`announce`每次連線變動一次,`pushAll`取對象每次廣播一次,`stopSessions`二處各一次);工作量之量測`node test/tools/pushAllCost.mjs 25 100 400`.
- 測試:`test/unit-assembler.test.mjs`、`test/unit-chunks.test.mjs`、`test/unit-malicious.test.mjs`(大量未完成後斷線)、`test/unit-session-server.test.mjs`(〈名額: 請求自收到起占用, 至其回覆外送落定才釋放〉:F1①3倍請求有界且超額`'too many pending'`、F1②同id、F1③名額恢復(ack、多片、cancel、負ack、連線結束)、每連線獨立、F2每請求至多一次`reply-dropped`;廣播進度之逐片值、廣播之工作量與連線數成正比)、`test/unit-state.test.mjs`(落定當下同步釋放).

### R-CR-14 行為表逐列有測試
- 規則:`test/tools/rows.txt`列出行為表(1)～(11)之全部95列;每列至少一個測試,於測試檔內以註解`§7.3(n) 第 k 列`標明;標註不得出現於清單外.
- 盤點:`node test/tools/checkRows.mjs`(離開碼0為全部對上).
- 測試:`test/unit-rows.test.mjs`(含以植入缺漏與多餘驗盤點工具本身).

### R-CR-15 文件
- 規則:`README.md`依自有套件README格式(定位=`package.json`之`description`;何時用/不適用;API一覽由`node toolg/modifyReadme.mjs`產生;用法為實跑過之最小範例;轉接層須實作之介面;身分驗證責任);每個公開函數有JSDoc(`@memberof WConvercr`、`@param`、`@returns`);`CLAUDE.md`定位句=`description`.
- 盤點:`node toolg/modifyReadme.mjs`(無警告;表內每個匯出之函數皆有說明列);README所列`conn.close`之核心自傳原因由`test/unit-close-reasons.test.mjs`與`src`核對(增減任一方即紅).

### R-CR-16 低階入口數值只收原始number;opt給了而無效取預設
- 規則:`splitBytes`、`maxChunks`、`sendChunks`、`createAssembler`之數值參數只收原始number之安全整數(不收數字字串;協定原語,數值來自`readSessionOpt`已轉換之`po`;線上欄位亦只收number),給了而不合者同步拋錯`invalid <鍵>: ...`;例外:`createAssembler`之`maxPendingBytesTotal`給了而無效者為不限(`readSessionOpt`恆給有限值).`readSessionOpt`(使用者opt之唯一讀取處)依wsemi `getOptReader`:數字類收數字字串並轉換,給了而無效取預設(`debug`時警告).
- 盤點:`git grep --untracked -nE "Number\.isSafeInteger|isPosInt|isTimerMs|isChunkBytes" -- src`(判定站點全集:`_util.mjs`、`chunks.mjs`、`assembler.mjs`、`_kit.mjs`、`sessionServer.mjs`、`sessionClient.mjs`;皆為number型別檢查).
- 測試:`test/unit-chunks.test.mjs`(行為表(5)-3、(6)-2、(8))、`test/unit-assembler.test.mjs`(行為表(7))、`test/unit-readSessionOpt.test.mjs`(行為表(9)).

### R-CR-17 會期建構後設定不可變
- 規則:`createServerSession`、`createClientSession`於建構時取`o.po`之快照(`Object.freeze({ ...po })`,其中伺服端之`errs`陣列另複製並凍結,不與呼叫端共用),建構後呼叫端改動原物件(含`errs`)不影響會期;`ss.attach(conn, opt)`之`opt`給了而非一般物件、或`opt.verified`給了而非布林者同步拋錯(`verified`為true會略過握手驗證,不得靜默回退);嚴格檢查之選用鍵(`opt.verified`、`o.diag`、`o.trace`、`o.timer`)讀取拋錯屬給了而無效,拋該鍵既有之錯誤(見R-CR-20之`bad`).
- 測試:`test/unit-entry.test.mjs`(po快照、`errs`之複製與凍結(F5)、attach之opt檢查)、`test/unit-state.test.mjs`(讀取拋錯).

### R-CR-18 重入安全與落定順序
- 規則:對使用者與轉接層函數(`conn.sendChunk`、`sendControl`、`close`、`terminate`、`ack`、監聽者、`trace`、`verifyConn`、`getToken`)之呼叫皆可能同步重入本模組(如於`sendChunk`內呼叫`cs.onDisconnect`、`cs.close()`或`h.onClose()`): ①狀態先登錄再送出(外送之控制物件先登記再送**第一片**,見R-CR-24;不再以「送出後補查連線仍有效、無效則補取消」彌補順序); ②終態先記後發(`failPermanent`先記`closedCode`再發`error`,`error`監聽者呼叫`cs.close()`不改寫原因;已永久關閉者`failPermanent`再入無作用,故監聽者內再呼叫`onDenied`或累計違規不遞迴、不重發`error`;連線尚未收尾時之`onDisconnect`改走永久關閉之收尾,見R-CR-12); ③逾時、取消先落定本地終態再通知對端(`settle`先於`sendCancel`),逐則請求之取權杖失敗亦先落定該呼叫再發`error`; ④已無連線時遲到之資料片靜默丟棄(不回ack、不計違規); ⑤內部非預期例外由`guard`記`'internal error'`診斷並結束該連線,不外洩; ⑥`trace`回呼經`safeTrace`隔離(拋錯與被拒絕之Promise皆不影響狀態推進); ⑦**先改完狀態再呼叫外部函數,呼叫後不使用先前讀得之狀態**:連線之結束分兩段——客戶端`detach(code)`、伺服端`teardown(st)`只改狀態(落定、清計時器、清登記簿),其後才呼叫`conn`之成員與發事件(`disconnectCore`、`dropConn`、`onConnect`);外部函數返回後還要作用於該連線者,以現行狀態重查(客戶端`conn === cn`、`due()`,伺服端`st.alive`),不另設旗標.客戶端之`error`事件例外:`failPermanent`先記終態原因、再發`error`、最後才收尾(②),其間之重入由`disconnectCore`與`shutdown`以`closedCode`收斂; ⑧`connChange`一律經`announce()`發出,清單只含伺服端hello已送出者(`st.greeted`):他連線之變動於本連線送hello之期間所發者不含本連線,由本連線自己之公告列入;發出時已就緒者(`st.ready`,含正在送hello者)記為`st.announced`,其送出失敗或結束時再公告一次,故次數與順序不因清單之條件而變,**連線之變動處理完後,最後一次公告之清單恆等於`connIds()`**(`connIds()`為可收送資料片者,送hello之期間即含該連線).
- 盤點(⑦):`git grep --untracked -nE "conn\.(sendChunk|sendControl|close|terminate)\b|emitSafeD?\(|emitError(Auth)?\(|trace\(|\back(Safe)?\(|closeConn\(|sendControl\(|EventListener\(|getToken\(|verifyConn\(|encodeEnvelope\(|getEnc\(" -- src`(外部函數之呼叫站點;新增站點逐一確認其後之敘述不倚賴呼叫前讀得之狀態).
- 盤點:`git grep --untracked -nE "guard\(|failPermanent\(|safeTrace\(|settle\(false" -- src`(站點全集:伺服端`onHello`、`onChunk`、`onViolation`、`onClose`與驗證之then處理器皆經`guard(st, …)`; 客戶端`onChunk`、`onViolation`經`guard(…)`; 其餘入口只呼叫隔離後之`kit.*`).
- 盤點(⑧):`git grep --untracked -nE "st\.(ready|greeted|announced)\b|'connChange'" -- src`(`'connChange'`只在`announce`;`greeted`只在`becomeReady`設、`announce`讀;`announced`只在`announce`設、`teardown`讀).
- 測試:`test/unit-state.test.mjs`(⑦;⑧之〈送hello時他連線同步結束〉二案、〈送hello時他連線同步加入〉)、`test/unit-reentry.test.mjs`(含〈G6: 外送之控制物件先登記再送第一片〉11案)、`test/unit-isolation.test.mjs`(含`guard`之內部例外不外洩)、`test/unit-session-server.test.mjs`、`test/unit-session-client.test.mjs`.

### R-CR-19 轉接層鉤子與關閉語意
- 規則:①兩端各有`onViolation`(轉接層收到無法解成片段之訊框時呼叫,與組裝層之違規共用同一計數,累計3次伺服端以`'protocol error'`關閉連線、客戶端永久關閉); ②`verify-late` trace(連線驗證或逐則驗證之結果晚於連線結束或`stopSessions`者丟棄); ③核心呼叫用戶端`conn.close(reason)`表示永久關閉、`conn.terminate(reason)`恆表示暫時中斷(唯`terminate`未提供時,ack逾時等暫時中斷亦改以`close('timeout')`等傳入,故核心傳給`conn.close`之原因含`'timeout'`); ④`stopSessions`不呼叫既有連線之`close`(只清核心狀態),其後之`attach`才由核心以`close('disconnected by server')`拒絕; ⑤伺服端hello計時自`attach`起算並涵蓋`verifyConn`,逾時以`terminate`結束並發`error('protocol error')`; 客戶端hello計時自`onConnect`起算,逾時視同hello不合而永久關閉; ⑥伺服端hello送出同步失敗者不公告ready,以`terminate('disconnected')`結束;送出hello之期間該連線已結束或會期已停止者亦不公告;`st.greeted`記伺服端hello已送出(列入清單之條件),`st.announced`記就緒後是否已發過`connChange`,未發過者結束時不發(`st.ready`只表示已通過握手而可收送資料片),見R-CR-18⑧.
- 盤點:`git grep --untracked -nE "onViolation|verify-late|hello-timeout" -- src`.
- 測試:`test/unit-session-server.test.mjs`、`test/unit-session-client.test.mjs`、`test/unit-session-pair.test.mjs`、`test/unit-malicious.test.mjs`.

### R-CR-20 遠端值只讀一次(快照)
- 規則:遠端提供之物件(`meta`、hello、`conn`成員、`opt`)之欄位以`snapKeys`取一次快照後再使用,酬載長度以`u8Len`讀一次並與內部槽長度比對; 不信任可被覆寫之`length`、每次回不同值之取值器; 讀取拋錯者視為畸形(不外洩).`snapKeys`對讀取拋錯之鍵取`undefined`,與未給混同:選用而須嚴格檢查之鍵(hello之`authorization`與`chunkBytes`、`opt.verified`、`o.diag`、`o.trace`、`o.timer`)須給第3參數`bad`並據以拒收;`conn`之選用鍵(`address`、`query`、`headers`、`peerChunkBytes`)與必有值檢查之鍵(`meta`三欄、`id`、`sendChunk`等)不需要.
- 盤點:`git grep --untracked -nE "snapKeys\(|u8Len\(" -- src`.
- 測試:`test/unit-assembler.test.mjs`(`length`存取器拋錯與不穩)、`test/unit-malicious.test.mjs`、`test/unit-reentry.test.mjs`(客戶端meta單一快照;酬載`length`於組裝器驗證後才改值者該片不計入下載進度)、`test/unit-entry.test.mjs`.

### R-CR-21 協定違規之計數站點與其 code 不變式
- 規則:每個違規站點以`viol.hit(code)`計一次(伺服端`st.viol.hit`、客戶端`viol.hit`),`code`須為`ERR_CODES`之詞,經`trace('protocol-violation', { code, count })`對外,`count`自1起逐次加1,累計3次關閉(伺服端`close('protocol error')`、客戶端永久關閉); 組裝層拒收而帶`violation`者傳其拒收碼,其餘站點傳`'protocol error'`; 容量類拒收(`message too large`之客戶端、`too many pending`、`server busy`)不計違規.
- 盤點:`git grep --untracked -nE "\bhit\(" -- src`(命中14處=站點全集13處加1處定義:伺服端`st.viol.hit(`7處;客戶端`handleChunk`內`hit(`5處、`onViolation`之`viol.hit(`1處;`handleChunk`之`hit`為「回ack後連線未換者才`viol.hit`」之包裝,其定義內之`viol.hit(code)`不另計;新增站點須同時被至少一案觸發).
- 測試:夾具`test/tools/fakeConn.mjs`之`useViolationCheck()`於各會期測試檔(`unit-session-server`、`unit-session-client`、`unit-session-pair`、`unit-malicious`、`unit-reentry`、`unit-isolation`、`unit-diag`)之`describe`內呼叫,每案之後統一斷言該案內全部`protocol-violation`之trace皆帶屬`ERR_CODES`之`code`與正整數`count`(任一站點誤傳`undefined`者於觸發它之任一案現形); 逐站點之次數與關閉行為見`unit-session-server`、`unit-session-client`、`unit-malicious`.

### R-CR-22 永不懸置之偵測(同步無窮迴圈型)
- 規則:會期之驅動迴圈(客戶端`drive`:排隊→取權杖→編碼→送出)不得因移除`await`或條件反轉而同步旋轉; 此類缺陷會凍結事件迴圈,mocha之逾時計時器亦不觸發,一般`it`偵測不到.
- 盤點:`test/tools/hangScenario.mjs`內情境全集(排隊後握手、跨重連排隊、取權杖失敗、取權杖中被關閉、輸入不可序列化(BigInt)、排隊中中止、不合之hello落定排隊).
- 測試:`test/unit-hang-guard.test.mjs`以子行程(`spawnSync`加15秒限時)跑情境腳本,逐行比對輸出(`OK <情境名>`…`DONE`); 子行程逾時或輸出不符即失敗.

### R-CR-23 閒置計時之重設只由使該呼叫前進者觸發
- 規則:客戶端呼叫之閒置計時(`rec.activity()`)只在「該呼叫確實前進」時重設,不得因收到合法而不使呼叫前進之訊息而重設(否則對端可反覆送此類訊息使呼叫永不落定,與〈失敗通道〉之永不懸置不符).站點全集3處:①`call`建立時(開始計時); ②上傳之`onAck`(每片獲ack推進上傳,片數受`maxChunks`約束); ③`handleChunk`之回覆片段(片段id為進行中`execute`之id者: 每片被組裝器接受才重設,片數受`maxTotal`與`partialTtlMs`約束; 完整訊息則必使該呼叫落定——`res`/`err`以其內容落定、`push`或其他不合者以`'protocol error'`落定並計違規——故反覆送完整訊息不能延長閒置計時).
- 盤點:`git grep -nE "\bactivity\b" -- src`(4處:1處定義`activity: () =>`加3處呼叫`rec.activity()`; 新增站點須說明其前進之理由).
- 測試:`test/unit-session-client.test.mjs`(〈G1: 進行中之execute收到id相同之push封套〉:反覆送push使呼叫以`'protocol error'`落定、一般推送(自產id)於呼叫進行中照常送達且不影響閒置計時、多片push、push類呼叫不受影響).

### R-CR-24 外送之控制物件先登記、再送第一片
- 規則:兩端外送(`sendChunks`之控制物件)皆先登記(伺服端`st.sends`與回覆之`st.replies`/名額交棒; 客戶端`outs`與呼叫之`sender`)、再送第一片: `src/chunks.mjs`之內部`prepareSend(opt)`建立控制物件(不送片,回傳`{ promise, cancel, isSettled, start }`,`start()`冪等且已落定者為無操作),`_kit.startSend(x)`先呼叫`x.register(ctl)`再`start()`; 公開之`sendChunks(opt)`為`prepareSend`加`start()`之薄包裝,用法與行為不變(`prepareSend`不自入口匯出). 第一片仍於同一個同步流程內送出(不經微任務). 由此於第一片送出之同步流程內(`conn.sendChunk`、`trace`之`send-chunk`)重入者(再`pushTo`、`cancel`、結束連線、`settle`)所見之登記簿已含該外送,不必於送出後補查連線是否仍有效再補取消.移除與登記對稱:`x.unregister(ctl)`於落定當下同步呼叫(`prepareSend(opt, onSettled)`之`onSettled`,於清計時器與釋放位元組之後、`promise`落定之前),不以`promise.then`移除.
- 盤點:`git grep -nE "sendChunks\(|prepareSend\(|startSend\(" -- src`(全集:`chunks.mjs`之`sendChunks`包裝與`prepareSend`定義; `_kit.startSend`為唯一呼叫`prepareSend`處; 呼叫`startSend`者: 伺服端`sendOf`〔←`pushOne`、`reply`〕、客戶端`startOut`〔←`call`、`sendCancel`〕,皆帶`register`; 有登記簿者〔`pushOne`、`reply`、`sendCancel`〕另帶`unregister`,`call`之`sender`為該呼叫自己之變數,不需要).
- 測試:`test/unit-reentry.test.mjs`(〈G6〉:伺服端`pushTo`於`send-chunk`與`conn.sendChunk`內重入(`maxInflightPerConn: 1`時第二則`'server busy'`)、`pushAll`重入、回覆於第一片即取消、名額交棒、`sendChunk`內同步結束連線後`timer.pending()`為0〔伺服端`pushTo`、回覆;客戶端`execute`之`cs.close()`、`signal`中止、`cancel`〕); `test/unit-chunks.test.mjs`(`sendChunks`行為不變); `test/unit-state.test.mjs`(落定當下移除).

### R-CR-25 使用端之資料於呼叫當下編碼
- 規則:使用端交來之資料一律於該函數呼叫之同步流程內編碼,返回後改動原物件不影響送出之內容,不可序列化者當下拒收.站點全集5處:客戶端`call`(`execute`、`push`);伺服端`pushAll`、`pushTo`(皆經`encodePush`);`dispatchExecute`之`pm.resolve`與`pm.reject`(`pm.resolve`給thenable者於其落定時編碼).編碼時執行使用端之取值器與`toJSON`,其內可同步重入,故編碼後以現行狀態重查(客戶端`refused()`、伺服端回覆`gone(st, rec)`、推送由`encodePush`之`ended`查:`pushAll`為`stopping`,`pushTo`為`!st.alive`〔停止會期者全部連線已結束〕)才送出;重查先於資料之錯誤,已結束者一律`'disconnected'`且不發`error`;伺服端回覆於編碼途中被取消或連線結束者亦同,不論輸出可否序列化皆只記`reply-dropped`而不發`error`.`pm.resolve(v)`之`v.then`只由`readThen`讀一次,回覆只依該次:函數者把已讀得之`then`包成物件交給Promise(不再讀`v.then`),拋錯者同`pm.reject`,其餘以當下之編碼回覆(不待`pm`落定,因Promise自身會再讀一次而結果可能不同);`answer`使每個請求只回覆一次.
- 權杖:仍於送出前才取得(每呼叫一次);`call`先以`lastAuth`編碼,取得者不同時以`withAuthorization`換掉(`authorization`為封套之最末鍵,結果與直接編碼者逐位元組相同;內部函數,不自入口匯出).排隊期間只保留編碼後之位元組,不保留原物件.
- 盤點:`git grep --untracked -nE "encodeEnvelope\(|withAuthorization\(|encodeRes\(" -- src`.
- 測試:`test/unit-snapshot.test.mjs`.

## 三、設計決定(2026-12-15,依主控覆寫)

| 項 | 決定 | 依據 |
| --- | --- | --- |
| 詞彙 | `ERR`/`ERR_CODES`為單一來源(23詞,含`invalid opt.signal…`與`invalid verifyConn…`二項);伺服端停止時`conn.close`用`'disconnected by server'`(不用`'server stopped'`) | R-CR-01 |
| 握手 | 伺服端hello由會期層經`conn.sendControl({ t: 'hello', ... })`送出;轉接層可於其`sendControl`內附加傳輸鍵;客戶端hello由轉接層取`cs.hello()`與`cs.getAuthorization()`送出; 伺服端hello逾時以`terminate`結束(轉接層可映射為異常中斷使對端重連),客戶端hello逾時維持永久關閉(行為表(11)第1列),須能重連之傳輸由轉接層自建較早屆至之握手計時器 | R-CR-19、README〈轉接層之責任界線〉 |
| 授權 | 伺服端逐則`req`/`push`以封套自帶之`authorization`驗證,握手之`authorization`不保存 | README〈身分驗證責任〉 |
| 取消與名額 | `cancel`只標記取消並停止傳送中之回覆,不提早釋放名額(名額計仍在執行之處理與未落定之回覆,至回覆外送落定才釋放) | R-CR-13 |
| 片長 | 對端片長一律驗16384～1048576(客戶端舊版只驗≥1);外送取較小者 | R-CR-10 |
| 拒絕 | 握手被拒併入永久關閉(`cs.onDenied()`),會關閉連線,不再重試(舊版會重試) | R-CR-12 |
| 回覆與推送 | 回覆不受外送上限(其數量已受名額約束:每連線在途請求加未落定回覆不超過`maxInflightPerConn`,對端不回ack時總量有界);推送受`maxInflightPerConn`限(`'server busy'`,以`st.sends.size`計) | R-CR-13 |
| 擴充(超出行為表) | `cs.emit`、`ss.emit`、`cs.hello`、`cs.getAuthorization`、`ss.attach(conn, { verified })`、`ss.hello`、`ss.checkConn` | 行為表(10)(11)之擴充列 |
| `tokenType`空白 | `tokenType`給空字串或只有空白者視為未給,取`'Bearer'`(2026-12-15 主控裁定,修正輪cr1007c) | R-CR-09 |

## 四、刻意不做

| 項 | 不做之內容 | 理由 |
| --- | --- | --- |
| 審查3-1 | 不為注入之`timer.setTimeout`拋錯另設收斂 | 該拋錯屬使用端錯誤(注入之計時器須可用);會期層之`guard`已收斂(記`'internal error'`診斷並結束該連線,不外洩),見R-CR-18⑤ |
| 審查5-2 | 不另行遮罩或檢查`guard`所收內部非預期例外之診斷內容 | 該處無可得知之權杖可遮罩(請求之權杖不在`guard`之範圍內);診斷細節為例外本身,預設出口(console)於`logDetail`為false時只輸出標籤與安全摘要,不輸出細節 |
| 手組`po`之`tokenType` | `_kit.chkPo`不檢查手組`po`(不經`readSessionOpt`)之`tokenType`是否空白 | `chkPo`只檢型別(字串);空白視為未給之規則在`readSessionOpt`(opt之唯一讀取處,R-CR-09);手組`po`屬低階用法,改嚴屬行為變更,未經裁示不做(報告列[需你決定]) |
| 永久關閉之通知順序 | `failPermanent`不改為先收尾再發`error` | 終態原因已先記下,其間之重入由`disconnectCore`、`shutdown`以`closedCode`收斂而無狀態不一致(R-CR-12、R-CR-18②);`error`先於`connClose`為既有之對外順序,有測試斷言 |
| ack函數內同步結束連線 | 已完整收到之推送仍派發(客戶端`serverPush`) | 資料已完整收到,派發與否皆屬合理;該連線其後之片段照常丟棄 |
| 寬鬆鍵之讀取拋錯 | `conn`之選用鍵、`ropt.mode`、`onDisconnect`之`info`、低階入口之選用鍵讀取拋錯者取預設,不拒收 | 這些鍵給了而無效時本即取預設(R-CR-16),讀取拋錯與無效同等 |
| 已驗證模式之對端片長 | `opt.verified`為`true`者不採用客戶端hello之`chunkBytes` | 此模式之轉接層不送客戶端hello(README之呼叫順序),片長由`conn.peerChunkBytes`給(2026-12-29 主控裁定,修正輪cc1835;文件已寫明須自行給),R-CR-10 |
| 逐則取權杖失敗後之終態 | `execute`、`push`取權杖失敗不設終態原因 | 該失敗只影響該則呼叫,連線仍有效(同上裁定),R-CR-12 |
| 重疊取權杖之`lastAuth` | 不以序號限制`lastAuth`(較舊之`getToken`晚到成功者仍覆寫) | `lastAuth`之定義為最近一次**取得**者,只用於診斷遮罩與預先編碼;送出之權杖為各呼叫自己取得者,不同即重新編碼(R-CR-25),診斷另併該呼叫自己之權杖(R-CR-08) |
| 連線變動時走訪全部連線 | `announce`、`connIds`不改為增量維護 | 每次連線變動一次而非每片一次;2,000條連線同時建立實測共約15 ms、全部結束約15 ms |
| 送hello期間已公告過者之再公告 | 本連線送hello期間因他連線之變動已發過`connChange`,其後送出失敗或結束者仍再發一次(清單不含它,故與前一次之內容相同) | 改為不發會使既有事件變少(列舉之124種情形中36種),2026-12-29 主控裁定次數與順序不變,維持再發 |
| 多監聽者之巢狀順序 | 監聽者內同步觸發同名事件時,其後之監聽者先收到內層之事件 | 同步事件發射器之通性;核心之狀態已於發事件前改妥,使用端以事件之值(如`connChange`之`ids`)為準即可 |
