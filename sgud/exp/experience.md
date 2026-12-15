# 累積經驗

本檔為執行工作時特有之累積經驗,留給後續之嘗試、執行與判斷,由agent自行編列、擴充與維護.過長時抽出舊者為`experience_<年月日>.md`,並於本檔註明何時抽出.

## 一、測試夾具(`test/tools/fakeConn.mjs`)之用法與陷阱

- `createLink`把伺服端會期與客戶端會期以假連線對接,預設`chunkBytes:16384`與無聲之`funLog`;`sync:true`時片段同步遞送,否則經微任務(兩種模式皆須跑,同步模式會藏住排序錯誤).
- 預設`chunkBytes`為524288:測多片訊息時,不顯式降低片長則訊息只有一片,多片路徑(視窗、釋放計數、`partialTtlMs`)根本沒走到.
- 同一連線同時組裝之多片訊息預設上限`maxPendingPerConn`=16:並發40個多片呼叫會得`'too many pending'`(非違規);測並發須顯式調高,另以大於4片之訊息單測此上限.
- 請求與推送之ack為非同步(須先過`verifyConn`):斷言ack前須`await`夾具之`settle`/`idle`,同步斷言必空.
- 偽造封套不能手寫JSON:封套為`obj2u8arr`之二進位格式,須經`encodeEnvelope`+`chunksOf`產生再改meta.
- `funLog(label, safe, detail)`之`detail`恆為已遮罩者,`logDetail`只影響主控台路徑;`onTrace`收單一凍結事件`{ type, ... }`.
- `getToken`於握手呼叫一次(`cs.getAuthorization`);計數呼叫次數須扣掉握手那次.
- 以`JSON.stringify`印帶拋錯getter之物件會失敗:測試中改印名稱標籤.
- **「不得出現某文字」類斷言不可用`JSON.stringify`序列化**:`JSON.stringify(new Error('x'))`得`{}`(`message`、`stack`皆不可列舉),對含`Error`之診斷細節恆真,斷言形同不存在;改用`test/tools/dumpAll.mjs`(`util.inspect`全深度)並附正向對照(同一偵測方式須看得到該文字),再以變異(讓細節外流)證明會紅:例如把`getDiag`之`logDetail`強制為true,舊斷言形式全綠、新式之預設出口(console)測試轉紅(2026-12-15 cr1007c,審查F7).
- 測「請求占名額」類上限時,以`reqSeq`式依序送出(每則之後`await idle()`)取各自之ack,並以`c.sent.length`與`timer.pending()`斷言總量有界;一次連送不讓出事件迴圈者,驗證與派發尚未發生,名額尚未占用,斷言會讀到錯誤之時點.

## 二、設計時之決定與其理由

- `RE_ID`允許`__proto__`、`constructor`:不排除,而以`Map`/`Set`承接遠端字串,測試逐一餵入;排除會改變線上格式.
- 計時器全經注入之`timer`:測試以`fakeTimer`推進,斷言各案末`timer.pending()===0`即同時驗證「不洩漏計時器」與「連線結束全釋放」.
- 不自寫事件派發器:用wsemi `evEmit`,監聽者拋錯或回傳被拒絕之Promise時由其隔離;壞函數測試涵蓋5種型態(拋錯、被拒絕、不回傳、回傳非函數之值、永不落定).
- `cs.onDisconnect`恆為暫時中斷:永久關閉只走`shutdown`、`onDenied`、版本不合、3次違規,使轉接層之重連策略與會期層之落定政策可分開測.唯一例外:`failPermanent`於發`error`期間(終態原因已記、連線尚未收尾),監聽者同步使轉接層呼叫`onDisconnect`者,`disconnectCore`改走永久關閉之收尾(2026-12-15 cr1007c),否則在途呼叫以`'disconnected'`落定而非終態原因.
- 名額(`maxInflightPerConn`)計「執行中之請求+未落定之回覆」,不只計執行中:回覆送出時先自`st.inflight`釋放、`admit`又只看`inflight.size`,對端不回ack而連送快速完成之請求即可使外送片、ack計時器與已編碼位元組在一個`ackTimeoutMs`內無上限累積,同id再來還會覆寫`st.replies`之同鍵項(2026-12-15 cr1007c,審查F1).修法為`admit`以兩者之和計並視`st.replies`之同id為重複;`reply`須先登錄`st.replies`再釋放`st.inflight`(名額交棒),否則`sendChunk`或`trace`同步重入時見到名額空出.代價:慢速連線上回覆未ack時之新請求得`'too many pending'`(README已寫明).
- 「永久關閉」類入口須有已關閉之防護:`failPermanent`無防護時,`error`監聽者內再呼叫`cs.onDenied()`即同步無限遞迴,重複`onDenied()`亦重發`error`;防護以首個原因為準(2026-12-15 cr1007c,審查F4).
- 以`kit`之`po`快照共用呼叫端之陣列(淺拷貝之`errs`)會使建構後改動原陣列影響會期;快照內之陣列須另複製並凍結.

## 三、工具與流程

- 全套測試以`quiet-run`加鎖執行;平行模式`npm test`與單檔`--no-parallel`皆須綠.含約10秒之大陣列案(`this.timeout(120000)`).
- 子代理產出之測試檔,首次lint常有大量風格錯誤:先`eslint --fix`再看剩餘;子代理回報之「src缺陷」須自行重現再判斷,不以測試遷就src.
- `readme-lint`對本套件之清單為凍結而無法評估,README格式依規格逐項手對.

## 四、變異檢查(mutcheck)之使用與判讀

- 工具原地改寫`src/`並取樣約200處(總數約3000):執行期間不得讀、複製、編輯`src/`與所選測試(離開碼4),且持有測試鎖;先把待補之測試草稿備在暫存區(以原版`src/`之複本加新測試先行驗證),整批跑完再一次插入真`test/`,最後以`--rerun <輸出夾> --ids ...`只重跑存活者與逾時者. 註解類編輯會位移行號而使`--rerun`比對不到(`gone`),JSDoc與註解之修改須在最後一次重跑之後才做.
- 存活變異只有兩種處置:補案(須先在原版複本上確認新案為綠、在變異複本上轉紅)或等價(須附證據). 等價證據用「差分」:同一組情境(含壞輸入、同步拋錯、被拒絕之Promise、取值器拋錯)餵原版與變異版,逐項比對可觀察輸出(落定值、事件、trace、關閉紀錄、未處理之rejection與例外),並為每個判定另植一個「必有差異」之對照變異,對照未被分辨即表示工具無鑑別力. 變異版須各自獨立目錄載入(ESM依URL快取,同一路徑改寫後重載仍是舊模組);隨機id等不可比欄位須遮蔽後再比.
- 常見等價形狀:詞彙表之首項恰等於後備值(如`ACK_CODES[0]`即`'protocol error'`,把`>= 0`改`> 0`結果相同);呼叫端只以真假判斷之回傳值(`{ ok: false }`改`{}`);catch內之清空動作其結果被外層同值覆寫;防禦分支其上游已先拒收(如組裝器已拒空酬載,故其後`pn > 0 ? pn : 0`之後備值不可達,除非長度存取器被偽造——此情形可補案).
- 懸置型變異分兩類:①同步無窮迴圈(如移除驅動迴圈內之`await`)使mocha計時器不再觸發而整檔凍結,一般`it`偵測不到,須以子行程(`spawnSync`加`timeout`)跑情境腳本並逐行比對輸出(`test/unit-hang-guard.test.mjs`、`test/tools/hangScenario.mjs`);②非同步懸置(等待永不落定之Promise)被mocha判逾時,但全域逾時過長時工具歸為「逾時」,以較短之`--test-timeout`重跑即轉為擊殺;兩類之存活判定都須附偵測之測試名.
- 偽造輸入之「已驗證長度」原則:對遠端酬載之長度只信`u8Len`(同時比對自有屬性`length`與內部槽,不一致即-1),且驗證後再取長度時須容許不一致(此時不計入進度);測試用「第一次讀回真值、其後改值」之存取器重現.
