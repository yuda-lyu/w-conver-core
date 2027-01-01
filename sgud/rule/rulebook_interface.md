# 規則帳本: 介面: 詞彙、入口、線上格式、opt與文件

本檔為`rulebook.md`之分冊;套件定位、盤點指令之執行方式與各分冊之索引見`rulebook.md`.

### R-CR-01 錯誤詞彙單一來源
- 規則:落定值、`error`事件值、ack拒收碼與`conn.close(reason)`之`reason`之字面只定義於`src/protocol.mjs`;他處一律引用`ERR.*`;`conn.close/terminate`只收`ERR_CODES`內之詞彙(其餘取`'disconnected'`).`ERR.CAN_NOT_CONNECT`只作`error`事件值(R-CR-26),不作落定值與結束之原因:凡收外來之原因者(`closeConn`、`cs.shutdown`)以`protocol.mjs`之`isEndCode`判,不以`ERR_CODES.indexOf`判.控制訊息之`t`值(`'hello'`、`'partial expired'`)為線上格式,不屬詞彙表.
- 盤點:`git grep --untracked -nE "['\"](disconnected|disconnected by server|closed|timeout|aborted|permission denied|message too large|too many pending|server busy|can not connect|no handler|handler error|protocol error|protocol version mismatch|getToken failed|listener threw|partial expired)['\"]" -- src ':!src/protocol.mjs' | grep -vE "^[^:]+:[0-9]+:\s*(//|\*|/\*)"`
- 站點全集與判準:去掉整行註解後只應命中2處:`src/sessionServer.mjs`之控制訊息`{ t: 'partial expired', id }`(線上格式)與`src/readSessionOpt.mjs`之選項名`'timeout'`;其餘命中=未套.
- 盤點(核心自己傳給`conn.close`、`conn.terminate`之原因):`node test/tools/closeReasons.mjs`(以語法樹自各呼叫站點往回推導,`unknown`須為空;新增站點而推導不出者先補工具).
- 測試:`test/unit-close-reasons.test.mjs`(上列推導之結果與README所列逐項相同)、`test/unit-protocol.test.mjs`(`ERR_CODES`24詞與`ACK_CODES`10詞逐字)、`test/unit-malicious.test.mjs`(錯誤詞彙屬`ERR_CODES`)、`test/unit-session-pair.test.mjs`(永不懸置之落定值屬`ERR_CODES`)、`test/unit-session-client.test.mjs`(`cs.shutdown('can not connect')`取`'disconnected'`).
- 盤點(結束原因之判定):`git grep --untracked -nE "ERR_CODES\.|isEndCode\(" -- src`(`ERR_CODES.indexOf`只在`protocol.mjs`之`isEndCode`內;其餘皆經`isEndCode`).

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

### R-CR-09 opt單一讀取處與已移除之鍵
- 規則:兩端共用opt只由`readSessionOpt(rd, side)`讀取(每鍵一次,不改寫呼叫端opt);已移除之鍵先於其他鍵讀取並同步拋錯:`strSplitLength`(兩端)、`token`(客戶端),以`rd.status(鍵) !== 'absent'`判定(讀取拋錯屬給了值而同樣拋錯;不以`rd.read`之值判定,其讀取拋錯與未給同為`undefined`);其餘無效值取預設(`tokenType`為空字串或只有空白者亦視為無效而取`'Bearer'`,否則`authorization`為`' <權杖>'`;警告尾句為`must be a non-blank string`);`verifyConn`給了而無效者全部拒絕並於建構後下一微任務發一次`error`.所讀之鍵另以`SESSION_OPT_KEYS`(`{ server, client }`,皆凍結)匯出,供轉接層併入`getOptReader`之`known`;新增或移除共用鍵時一併改此表(測試以記錄讀取之`rd`比對兩者集合相等).
- 測試:`test/unit-readSessionOpt.test.mjs`(行為表(9)全16列,含`tokenType`之空白掃描、`SESSION_OPT_KEYS`與實際所讀之鍵相等);`test/unit-session-client.test.mjs`(`tokenType`空白者之`authorization`);`test/unit-entry.test.mjs`(`o`之鍵只讀一次).

### R-CR-14 行為表逐列有測試
- 規則:`test/tools/rows.txt`列出行為表(1)～(11)之全部95列;每列至少一個測試,於測試檔內以註解`§7.3(n) 第 k 列`標明;標註不得出現於清單外.
- 盤點:`node test/tools/checkRows.mjs`(離開碼0為全部對上).
- 測試:`test/unit-rows.test.mjs`(含以植入缺漏與多餘驗盤點工具本身).

### R-CR-15 文件
- 規則:`README.md`依自有套件README格式(定位=`package.json`之`description`;何時用/不適用;API一覽由`node toolg/modifyReadme.mjs`產生;用法為實跑過之最小範例;轉接層須實作之介面;身分驗證責任);每個公開函數有JSDoc(`@memberof WConvercr`、`@param`、`@returns`);`CLAUDE.md`定位句=`description`.
- 盤點:`node toolg/modifyReadme.mjs`(無警告;表內每個匯出之函數皆有說明列);README所列`conn.close`之核心自傳原因由`test/unit-close-reasons.test.mjs`與`src`核對(增減任一方即紅).

### R-CR-16 低階入口數值只收原始number;opt給了而無效取預設
- 規則:`splitBytes`、`maxChunks`、`sendChunks`、`createAssembler`之數值參數只收原始number之安全整數(不收數字字串;協定原語,數值來自`readSessionOpt`已轉換之`po`;線上欄位亦只收number),給了而不合者同步拋錯`invalid <鍵>: ...`(`ss.admitConn(count)`亦同);例外:`createAssembler`之`maxPendingBytesTotal`給了而無效者為不限(`readSessionOpt`恆給有限值).`readSessionOpt`(使用者opt之唯一讀取處)依wsemi `getOptReader`:數字類收數字字串並轉換,給了而無效取預設(`debug`時警告).`_util`之`isPosInt`等維持自寫而不用wsemi `chkValue`(N3):每片判定數次,而`chkValue`每次另建結果物件,兩次量測為10.0對723.6奈秒、7.7對828.9奈秒(約72倍與108倍);判定結果逐值相同.
- 盤點:`git grep --untracked -nE "Number\.isSafeInteger|isPosInt|isTimerMs|isChunkBytes" -- src`(判定站點全集:`_util.mjs`、`chunks.mjs`、`assembler.mjs`、`_kit.mjs`、`sessionServer.mjs`、`sessionClient.mjs`;皆為number型別檢查).
- 測試:`test/unit-chunks.test.mjs`(行為表(5)-3、(6)-2、(8))、`test/unit-assembler.test.mjs`(行為表(7))、`test/unit-readSessionOpt.test.mjs`(行為表(9)).
