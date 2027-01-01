# 規則帳本: 設計決定與刻意不做

本檔為`rulebook.md`之分冊;套件定位與各分冊之索引見`rulebook.md`.

## 三、設計決定(2026-12-15,依主控覆寫)

| 項 | 決定 | 依據 |
| --- | --- | --- |
| 詞彙 | `ERR`/`ERR_CODES`為單一來源(24詞,含`invalid opt.signal…`與`invalid verifyConn…`二項);伺服端停止時`conn.close`用`'disconnected by server'`(不用`'server stopped'`) | R-CR-01 |
| 握手 | 伺服端hello由會期層經`conn.sendControl({ t: 'hello', ... })`送出;轉接層可於其`sendControl`內附加傳輸鍵;客戶端hello由轉接層取`cs.hello()`與`cs.getAuthorization()`送出; 伺服端hello逾時以`terminate`結束(轉接層可映射為異常中斷使對端重連),客戶端hello逾時維持永久關閉(行為表(11)第1列),須能重連之傳輸由轉接層自建較早屆至之握手計時器 | R-CR-19、README〈轉接層之責任界線〉 |
| 授權 | 伺服端逐則`req`/`push`以封套自帶之`authorization`驗證,握手之`authorization`不保存 | README〈身分驗證責任〉 |
| 取消與名額 | `cancel`只標記取消並停止傳送中之回覆,不提早釋放名額(名額計仍在執行之處理與未落定之回覆,至回覆外送落定才釋放) | R-CR-13 |
| 片長 | 對端片長一律驗16384～1048576(客戶端舊版只驗≥1);外送取較小者 | R-CR-10 |
| 拒絕 | 握手被拒併入永久關閉(`cs.onDenied()`),會關閉連線,不再重試(舊版會重試) | R-CR-12 |
| 回覆與推送 | 回覆不受外送上限(其數量已受名額約束:每連線在途請求加未落定回覆不超過`maxInflightPerConn`,對端不回ack時總量有界);推送受`maxInflightPerConn`限(`'server busy'`,以`st.sends.size`計) | R-CR-13 |
| 擴充(超出行為表) | `cs.emit`、`ss.emit`、`cs.hello`、`cs.getAuthorization`、`ss.attach(conn, { verified })`、`ss.hello`、`ss.checkConn`、`cs.onConnectFail`、`ss.admitConn` | 行為表(10)(11)之擴充列;後二者見R-CR-26、R-CR-27 |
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
| 帶期限之連線驗證入口 | 核心不提供帶期限之`ss.checkConn`,由於建立連線之前自行驗證之轉接層計時 | 現有轉接層中只有一個如此驗證;其逾時之處置(中斷傳輸、丟棄遲到之結果、停止時清除計時器、傳輸先結束時之收尾、同一傳輸重複握手之判定)皆作用於傳輸,移入核心後仍須全部保留,程式不會變少;未於建立連線之前驗證者已由`ss.attach`計時 |
| 多監聽者之巢狀順序 | 監聽者內同步觸發同名事件時,其後之監聽者先收到內層之事件 | 同步事件發射器之通性;核心之狀態已於發事件前改妥,使用端以事件之值(如`connChange`之`ids`)為準即可 |
