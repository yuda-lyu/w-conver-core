# w-conver-core
A transport-agnostic protocol and session core of w-conver (protocol 2) for nodejs and browser.

![language](https://img.shields.io/badge/language-JavaScript-orange.svg) 
[![npm version](http://img.shields.io/npm/v/w-conver-core.svg?style=flat)](https://npmjs.org/package/w-conver-core) 
[![license](https://img.shields.io/npm/l/w-conver-core.svg?style=flat)](https://npmjs.org/package/w-conver-core) 
[![npm download](https://img.shields.io/npm/dt/w-conver-core.svg)](https://npmjs.org/package/w-conver-core) 
[![npm download](https://img.shields.io/npm/dm/w-conver-core.svg)](https://npmjs.org/package/w-conver-core) 
[![jsdelivr download](https://img.shields.io/jsdelivr/npm/hm/w-conver-core.svg)](https://www.jsdelivr.com/package/npm/w-conver-core)

## 定位
與傳輸無關之w-conver協定與會期核心

## 何時用 / 不適用
- 適用:要為某種傳輸(WebSocket、socket.io、MessagePort、行程間管道等)實作w-conver協定2之轉接層時,由本套件提供協定、分片與組裝、握手、請求與回覆、推送、取消、逾時、違規處置與資源上限,轉接層只負責收發位元組、ack與連線生命週期
- 適用:要在記憶體內(測試、同行程之兩端)以假傳輸驗證協定行為
- 不適用:要直接用socket.io收發請用`w-conver-socketio`;要直接用原生WebSocket(`ws`)請用`w-conver-ws`——兩者各自提供完整之伺服端與用戶端,不必自寫轉接層
- 不適用:本套件不建立任何連線、不監聽埠、不重連、不送心跳,也不驗證身分(見〈身分驗證責任〉)
- 不適用:一次性HTTP請求或大檔上傳下載請用`w-conver-hapi`

## API 一覽
<!-- wpt:api:start files=WConvercr.mjs -->

| 名稱 | 參數 | 說明 |
| --- | --- | --- |
| toU8 | payload | 片段酬載轉為Uint8Array: 接受Uint8Array(含Node之Buffer與他realm者)與ArrayBuffer(以內部槽判定), 其餘(含已撤銷之Proxy)回傳null, 不拋錯 |
| encodeEnvelope | env | 封套轉位元組(wsemi obj2u8arr): 不可序列化者回傳{ ok: false }, 不因內容拋錯 |
| decodeEnvelope | bytes | 位元組轉封套(wsemi u8arr2obj): 須為一般物件、t為自有鍵且於封套種類內、id符合RE_ID, 否則回傳null, 不拋錯 |
| splitBytes | bytes, chunkBytes | 位元組依chunkBytes切片(回傳子視圖, 不複製) |
| maxChunks | maxMessageBytes, chunkBytes | 單一訊息之片數上限: ceil(maxMessageBytes / chunkBytes)(以除法計, 不以乘法, 避免溢位) |
| sendChunks | opt, opt.id, opt.bytes, opt.chunkBytes, opt.window, opt.ackTimeoutMs, opt.emit, [opt.onAck], [opt.timer], [opt.trace] | 以視窗送出一則訊息之全部片段(送端): 同時未ack之片數 ≤ window, 每片以自有計時器等ackTimeoutMs, 全部片段ack即resolve |
| createAssembler | opt, opt.chunkBytes, opt.maxMessageBytes, opt.maxPendingPerConn, opt.maxPendingBytesPerConn, [opt.maxPendingBytesTotal], opt.partialTtlMs, [opt.timer], [opt.onExpire], [opt.trace] | 建立組裝器(收端; 每個伺服器或客戶端實例一個, 其下每連線一個Map, 兩端共用) |
| authSecrets | authorization | 由authorization(`${tokenType} ${token}`)取得應列為秘密之字串陣列(全文、第一個空白之後者與最後一個空白之後者) |
| readSessionOpt | rd, side | 讀取兩端共用之會期opt(單一讀取處; 轉接層以同一個rd另讀其傳輸專屬之鍵, 不得再讀本函數已讀之鍵) |
| createServerSession | o, o.po, o.wo, [o.diag], [o.trace], [o.timer] | 建立伺服端會期層(與傳輸無關): 協定2之組裝、握手、派發、回覆、推送與違規處置; 傳輸之建立與拆除由轉接層負責 |
| createClientSession | o, o.po, o.wo, [o.diag], [o.trace], [o.timer] | 建立客戶端會期層(與傳輸無關): 協定2之組裝、握手、呼叫(execute、push)、取消、逾時與違規處置; 傳輸之建立、重連與其hello之傳送由轉接層負責 |

<!-- wpt:api:end -->

## Installation

### Using npm(ES6 module):
```alias
npm i w-conver-core
```

匯入:`import { createServerSession, createClientSession, readSessionOpt } from 'w-conver-core/src/WConvercr.mjs'`;瀏覽器(UMD)為`dist/w-convercr.umd.js`,全域名稱`w-convercr`。入口只有具名匯出,無預設匯出;僅依賴`wsemi`(以深層路徑匯入),不使用`events`、`ws`、`socket.io`、Node內建模組與瀏覽器專屬全域,Node.js與瀏覽器皆可用。

## 用法

以下為最小之記憶體內轉接層(兩端各一個`conn`物件,呼叫直接送達對端):握手、`execute`、伺服端推送與關閉。實際之轉接層把`queueMicrotask`處換成傳輸之收發即可。

```alias
import evem from 'wsemi/src/evem.mjs'
import getOptReader from 'wsemi/src/getOptReader.mjs'
import { readSessionOpt, createServerSession, createClientSession } from 'w-conver-core/src/WConvercr.mjs'

//兩端之事件實例與會期(opt只經readSessionOpt讀取一次; 轉接層專屬之鍵請以同一個rd另讀)
let wsrv = evem()
let wcli = evem()
let ss = createServerSession({ po: readSessionOpt(getOptReader('server', {}), 'server'), wo: wsrv })
let cs = createClientSession({ po: readSessionOpt(getOptReader('client', { getToken: () => 'demo-token' }), 'client'), wo: wcli })

wsrv.on('execute', (func, input, pm, ctx) => {
    if (func === 'add') {
        pm.resolve(input.p1 + input.p2)
    }
    else {
        pm.reject('unknown func')
    }
})
wcli.on('serverPush', (data, ctx) => {
    console.log('client: serverPush', ctx.mode, data)
})

//記憶體內之傳輸: 每片以微任務送達對端, 對端之ack原樣回呼
let sh = null //伺服端對此連線之處理器
let serverConn = {
    id: 'c1',
    sendChunk: (meta, bytes, ackCb) => {
        queueMicrotask(() => cs.onChunk(meta, bytes, ackCb))
    },
    sendControl: (obj) => {
        queueMicrotask(() => {
            if (obj.t === 'hello') {
                cs.onHello(obj)
            }
            else if (obj.t === 'partial expired') {
                cs.onPartialExpired(obj.id)
            }
        })
    },
    close: (reason) => {
        //依〈對端關閉之原因與核心入口對照〉表: 拒絕與協定錯誤為永久, 其餘為暫時中斷
        queueMicrotask(() => {
            if (reason === 'permission denied') {
                cs.onDenied()
            }
            else if (reason === 'protocol error' || reason === 'protocol version mismatch') {
                cs.emit('error', reason)
                cs.shutdown(reason)
            }
            else {
                cs.onDisconnect({ reason, code: 'disconnected by server' })
            }
        })
    },
}
let clientConn = {
    sendChunk: (meta, bytes, ackCb) => {
        queueMicrotask(() => sh.onChunk(meta, bytes, ackCb))
    },
    close: () => {
        queueMicrotask(() => sh.onClose())
    },
}

//傳輸連上: 用戶端先onConnect, 再送客戶端hello(含authorization); 伺服端之hello由sendControl送回cs.onHello
cs.onConnect(clientConn)
sh = ss.attach(serverConn)
sh.onHello({ ...cs.hello(), authorization: await cs.getAuthorization() })

let r = await cs.execute('add', { p1: 1, p2: 2 })
console.log(r)
// => 3
console.log(await ss.pushAll({ text: 'hi' }))
// => client: serverPush broadcast { text: 'hi' }
// => { total: 1, ok: 1, failed: 0 }

await cs.close()
ss.stopSessions()
```

## 轉接層須實作之介面

轉接層(如`w-conver-socketio`、`w-conver-ws`)把一種傳輸接到本套件之兩個會期物件。本套件不呼叫任何傳輸API,只呼叫轉接層交來之`conn`物件;`conn`之呼叫與回傳值一律被隔離(拋錯、回傳被拒絕之Promise皆不外洩)。

### 伺服端`conn`(交給`ss.attach(conn, opt)`)

| 成員 | 必要 | 說明 |
| --- | --- | --- |
| `id` | 是 | 非空字串, 連線識別; 同時存在之連線不可重複(重複者以`'protocol error'`關閉); 即`execute`之`ctx.clientId`、`connIds()`、`pushTo(clientId)`所用之值 |
| `sendChunk(meta, bytes, ackCb)` | 是 | 送出一片: `meta`為`{ id, seq, total }`, `bytes`為`Uint8Array`; 對端收下後須以`{ ok, code }`呼叫`ackCb`(`code`屬`ACK_CODES`)。回傳`false`表示無法送出(視同斷線); 回傳`{ release() }`者, 本套件於該訊息全部片段落定時呼叫`release()`(如釋放傳輸之緩衝; 每片所回之物件各呼叫恰一次, 訊息已落定後才回傳者隨即呼叫〔至遲於落定後之微任務〕; 落定含全部片段ack、逾時、負ack、取消與斷線); 其他回傳值(`undefined`、`true`)視為已送出、無須釋放 |
| `sendControl(obj)` | 是 | 送出控制訊息: `{ t: 'hello', v, chunkBytes, maxMessageBytes }`(伺服端之hello, 轉接層可再附加傳輸專屬之鍵如心跳間隔)與`{ t: 'partial expired', id }`; 對端收到後分別呼叫`cs.onHello(obj)`與`cs.onPartialExpired(obj.id)`。同步拋錯視為未送出(伺服端之hello未送出者不公告ready並以`terminate('disconnected')`結束該連線); 送出伺服端hello之期間該連線已結束或會期已停止者亦不公告; 其回傳值(含被拒絕之Promise)被忽略 |
| `close(reason)` | 是 | 關閉連線; `reason`恆為`ERR_CODES`之一(如`'permission denied'`、`'protocol error'`、`'protocol version mismatch'`、`'disconnected by server'`)。對端(用戶端)依`reason`與傳輸之關閉碼呼叫核心入口, 對照見下方〈對端關閉之原因與核心入口對照〉表(`'permission denied'`→`cs.onDenied()`; `'protocol error'`、`'protocol version mismatch'`→`cs.emit('error', reason)`後`cs.shutdown(reason)`, 永久; `'disconnected by server'`→`cs.onDisconnect({ reason, code: 'disconnected by server' })`, 暫時) |
| `terminate(reason)` | 否 | 強制中斷(ack逾時等「已交給傳輸之位元組無從收回」時用; `reason`為`'timeout'`(ack逾時)、`'protocol error'`(握手逾時)或`'disconnected'`(hello送出失敗)); 未提供則改用`close` |
| `address`、`query`、`headers` | 否 | 連線之位址(字串)、查詢與標頭; 交給`verifyConn`(及`ctx.address`)。`query`、`headers`為一般物件者(值為陣列者連同該陣列)每次呼叫`verifyConn`各交一份淺複本, 於其內改動不影響其後之呼叫; 其他值照原樣交出; 複製時讀取拋錯者視為拒絕 |
| `peerChunkBytes` | 否 | 對端告知之片長; 外送片長取己方`chunkBytes`與對端之較小者。優先序: 客戶端hello之合法`chunkBytes`(經`h.onHello`收到者)覆寫`conn.peerChunkBytes`; 兩者皆未給則取己方之值。**以`{ verified: true }`登錄者不採用客戶端hello, 須由此給對端之`chunkBytes`**: 未給者取己方之值, 對端之`chunkBytes`較小時, 送出之片會超過對端之上限而被拒收 |

伺服端呼叫順序: `h = ss.attach(conn, { verified })` → (`verified`為`false`或未給)收到客戶端hello時`h.onHello({ v, chunkBytes, authorization })` → 每收到一片`h.onChunk(meta, bytes, ack)`(`ack`為回應對端之函數, 以`{ ok, code }`呼叫); 傳輸層收到無法解成片段之訊框(如文字訊框、長度不合之二進位框)時`h.onViolation()`(計一次協定違規, 與組裝層之違規共用同一計數, 累計3次以`'protocol error'`關閉連線) → 傳輸關閉時`h.onClose()`; 停止服務時先`ss.stopSessions()`再拆除傳輸。`opt.verified`為`true`者表示傳輸於連線建立前已完成驗證(會期層不再等客戶端hello, 其後之`h.onHello`為空操作; 對端之片長由`conn.peerChunkBytes`給)。`h`綁定該次`attach`之連線: 重連須重新`attach`, 舊連線之遲到事件由轉接層丟棄(核心不辨識事件來源)。

### 用戶端`conn`(交給`cs.onConnect(conn)`)

| 成員 | 必要 | 說明 |
| --- | --- | --- |
| `sendChunk(meta, bytes, ackCb)` | 是 | 同伺服端 |
| `close(reason)` | 是 | 關閉本次傳輸連線; `reason`恆為`ERR_CODES`之一。**核心呼叫用戶端之`close(reason)`表示會期已永久關閉**(`reason`即終態原因: `'closed'`、`'protocol error'`、`'protocol version mismatch'`、`'permission denied'`、`'getToken failed'`, 或轉接層給`cs.shutdown`之`code`), 該傳輸結束後轉接層不得重連; 唯一例外: 未提供`terminate`時, 暫時中斷(ack逾時之`'timeout'`等)亦改以`close(reason)`傳入(見下列`terminate`) |
| `terminate(reason)` | 否 | 同伺服端; `reason`為`'timeout'`(ack逾時)或`'protocol error'`(內部非預期例外)。**核心呼叫`terminate`表示核心已視本次連線為暫時中斷**(在途呼叫已以`'disconnected'`落定, 其後之`cs.onDisconnect`為空操作), 轉接層結束傳輸後依自己之策略重連; 不要於其中呼叫`cs.close()`, 要永久關閉者於其後呼叫; 未提供`terminate`者改呼叫`close`, 此時轉接層無從由呼叫本身分辨永久與暫時, 故建議提供 |

用戶端呼叫順序(每次傳輸連上): `cs.onConnect(conn)` → 轉接層送出客戶端hello(內容取`cs.hello()`與`await cs.getAuthorization()`: `{ v, chunkBytes, authorization }`) → 收到伺服端hello時`cs.onHello(h)`(此時才建立組裝與放行排隊之呼叫, 並發`connOpen`) → 每收到一片`cs.onChunk(meta, bytes, ack)` → 收到`'partial expired'`控制訊息時`cs.onPartialExpired(id)`; 傳輸層收到無法解成片段之訊框時`cs.onViolation()`(計一次協定違規, 累計3次永久關閉; 未連線者無作用) → 傳輸中斷時`cs.onDisconnect({ reason, code })`。另: 重連成功時由轉接層呼叫`cs.emit('connReconnect')`(**核心不發`connReconnect`**, 只發`connOpen`; 轉接層以通過hello為界, 於`cs.onHello(h)`之後發; 傳輸僅連上而未通過hello不算成功; **`connReconnect`與`connOpen`之先後不保證**——`connOpen`由核心於收到hello時發, `connReconnect`發於轉接層之呼叫點, 使用端不得倚賴兩者之順序); 放棄重連時`cs.shutdown('disconnected')`; 使用端關閉時`cs.close()`。`cs.hello()`回傳`{ v, chunkBytes }`(不含`t`與`authorization`, 由轉接層加上)。`await cs.getAuthorization()`可於建立傳輸之前先呼叫(其耗時不計入核心之握手期限); 於`cs.onConnect`之後才呼叫者, 其耗時計入握手期限。`getToken`失敗(`cs.getAuthorization()`reject `'getToken failed'`並發一次`error`)不使會期永久關閉, 是否重試、何時重試由轉接層決定(排隊中之呼叫保留至各自之`timeout`或下次連線)。

### 訊框分流與控制訊息
轉接層之線上格式由轉接層決定(核心只規定`meta`、`bytes`與ack之內容); 轉接層收到之訊框依下表分流:

| 轉接層收到 | 處置 |
| --- | --- |
| 無法解成片段或ack之訊框(文字訊框、長度不足以解出標頭之二進位框、未知之訊框種類、`id`長度為0等標頭本身殘缺者) | `h.onViolation()`(伺服端)、`cs.onViolation()`(用戶端; 自`cs.onConnect`起生效): 計一次協定違規, 累計3次核心以`'protocol error'`關閉連線。轉接層不另行計數 |
| 可解出之資料片 | `h.onChunk(meta, bytes, ack)`、`cs.onChunk(meta, bytes, ack)`; `meta`之合法性(`id`合`RE_ID`、`seq`與`total`依序與範圍)、酬載長度(含**非末片之長度下限**: `seq < total - 1`之片短於`Math.min(chunkBytes, MIN_CHUNK_BYTES)`者以`'protocol error'`拒收並計違規, 末片不限; 協定版本2之合法送端非末片恆為`min(兩端chunkBytes)`, 其下限即`MIN_CHUNK_BYTES`)、預算由核心驗證: 不合者核心自己以`ack({ ok: false, code })`回對端並計違規, 轉接層不重複計。用戶端另有一項: 進行中之`execute`之回覆片段(片段`id`為該`execute`之`id`)組成之完整訊息, 其封套須為`res`或`err`且封套`id`同片段`id`, 否則(含封套種類為`push`者)以`'protocol error'`回ack、計一次違規、該呼叫以`'protocol error'`落定、不發`serverPush`(伺服端正常之推送另以自產之`id`送出, 不受影響)。核心對每片至多呼叫`ack`一次(其回傳值與拋錯被隔離; 連線已結束後呼叫`ack`時是否送出由轉接層判斷, 核心不依賴其結果) |
| ack訊框 | 以請求序號查表: 找不到者(遲到或重複)靜默忽略; 找到者刪表項並以`{ ok: true }`或`{ ok: false, code }`呼叫該片之`ackCb`; `code`不屬`ACK_CODES`者核心視為`'protocol error'` |
| 控制訊框 | 見下表 |

| 控制訊息 | 方向 | 欄位 | 核心入口 |
| --- | --- | --- | --- |
| 客戶端hello | 客戶端→伺服端 | `{ t: 'hello', v, chunkBytes, authorization }`(`v`、`chunkBytes`取自`cs.hello()`) | `h.onHello({ v, chunkBytes, authorization })`; 同一連線重複之hello核心忽略 |
| 伺服端hello | 伺服端→客戶端 | `{ t: 'hello', v, chunkBytes, maxMessageBytes }`加轉接層附加之傳輸專屬鍵(如心跳間隔) | `cs.onHello(obj)` |
| `partial expired` | 伺服端→客戶端(僅此向) | `{ t: 'partial expired', id }` | `cs.onPartialExpired(id)` |
| 其餘(心跳等) | 由轉接層自訂 | — | 核心不處理 |

核心送出之控制訊息只有上列兩種(經`sendControl`); 轉接層自訂之控制訊息(如心跳)與核心互不干擾。控制訊息之編解碼由轉接層決定(`encodeEnvelope`、`decodeEnvelope`只處理封套, 不適用於控制訊息; 可用wsemi之`obj2u8arr`、`u8arr2obj`, 如`import obj2u8arr from 'wsemi/src/obj2u8arr.mjs'`)。轉接層專屬之opt鍵以傳給`readSessionOpt`之同一個`rd`另讀(如`rd.int('heartbeatMs', 30000, { use: 'timer' }, 'an integer of milliseconds')`; 鍵名、預設與值域由轉接層自訂, 不屬本套件); 診斷與計時事件可用wsemi之`getDiag`、`getTrace`(`wsemi/src/getDiag.mjs`、`wsemi/src/getTrace.mjs`)。hello前收到之其他框如何處置(如以傳輸之關閉碼拒絕)由轉接層依其傳輸規格決定; 資料片於hello前到達者: 伺服端立即以`ack({ ok: false, code: 'protocol error' })`回對端、發`error('protocol error')`並以`'protocol error'`關閉該連線; 用戶端(`cs.onHello`之前)則回同樣之ack並**計一次協定違規**(累計3次才永久關閉, 與其他違規相同), 不立即關閉。轉接層自行偵測之畸形控制訊框(解不出、非一般物件、未知`t`、超過長度上限)核心不介入、也不計入核心之違規計數: 轉接層依其傳輸規格結束連線(如以其協定錯誤碼), 伺服端以`h.onClose()`通知核心, 客戶端依〈對端關閉之原因與核心入口對照〉表之協定錯誤列(`cs.emit('error', 'protocol error')`後`cs.shutdown('protocol error')`; 伺服端另可`ss.emit('error', 'protocol error')`)。

### 會期物件之成員(`createServerSession`、`createClientSession`之回傳值)

| 成員 | 說明 |
| --- | --- |
| `ss.attach(conn, opt)` | 登錄一條傳輸連線並回傳其處理器`{ onHello, onChunk, onViolation, onClose }`(停止中者回傳空操作之處理器並以`close('disconnected by server')`拒絕); 見上方呼叫順序 |
| `ss.pushAll(data, cbProgress)`、`ss.pushTo(clientId, data, cbProgress)` | 伺服端推送給全部(已通過握手者)或單一連線; 失敗詞彙見〈失敗通道〉 |
| `ss.connIds()` | 已通過握手(ready)之連線id陣列; **不含**尚在握手中之連線(須強制中斷握手中之連線者, 轉接層自行維持其傳輸清單) |
| `ss.stopSessions()` | 停止會期(同步、冪等): 其後之`attach`被拒、`checkConn`恆為false; 在途以`'disconnected'`落定, 清組裝與計時器; **不呼叫既有連線之`close`**(傳輸之拆除由轉接層負責) |
| `ss.hello()` | 伺服端hello之內容`{ v, chunkBytes, maxMessageBytes }`(核心送hello時自用; 轉接層一般不須呼叫) |
| `ss.checkConn({ apiType, authorization, query, headers, address })` | `verifyConn`之唯一出口(核心對握手與逐則請求自用; 轉接層若自行於升級前驗證可呼叫, 此時以`attach(conn, { verified: true })`略過握手驗證): 嚴格`true`才放行, 拋錯、reject、停止中、`verifyConn`給了而無效或**輸入非一般物件者**(`null`、陣列、基本型別等)一律恆resolve `false`; 未給`verifyConn`而輸入為一般物件且未停止者resolve `true` |
| `ss.admitConn(count)` | 是否可再建立一條傳輸連線(`opt.maxConns`): 轉接層於建立傳輸(升級)之**前**以目前之連線數`count`呼叫, 回傳`false`者以該傳輸之拒絕方式回應, 不建立連線。每次拒絕發`trace`之`conn-refused`; 每一段滿載期間只發一次`error('server busy')`, 其後某次呼叫之`count`低於上限才重新計。`count`不是0以上之整數者同步拋錯; `stopSessions`後不發`error` |
| `ss.emit(name, ...args)`、`cs.emit(name, ...args)` | 供轉接層發事件(逐一隔離監聽者); `name`須為非空字串, 否則同步拋錯 |
| `cs.hello()` | 客戶端hello之內容`{ v, chunkBytes }`(不含`t`與`authorization`, 由轉接層加上) |
| `cs.getAuthorization()` | 取權杖並組成`${tokenType} ${token}`; `getToken`拋錯或reject時發`error('getToken failed')`並reject `'getToken failed'`; 其後之`cs.shutdown`、`cs.close`(含於該`error`事件內呼叫者)以`'getToken failed'`為終態原因, 再次呼叫本函數時清除。重疊呼叫者以最近一次之結果為準: 較舊者晚到之失敗, 與會期永久關閉後才到之失敗, 只reject並發`trace`之`token-late`, 不發`error`, 不影響終態原因。`cs.execute`、`cs.push`逐則取權杖之失敗不在此列: 只以`'getToken failed'`落定該呼叫並發`error`, 其後之`cs.shutdown(code)`、`cs.close()`仍以`code`、`'closed'`為終態原因 |
| `cs.onConnect(conn)`、`cs.onHello(h)`、`cs.onChunk(meta, bytes, ack)`、`cs.onPartialExpired(id)`、`cs.onViolation()` | 見上方呼叫順序; 同一連線重複之`cs.onHello`忽略(不重建組裝槽、不重發`connOpen`); `cs.onViolation`自`cs.onConnect`起生效; `cs.onHello`回傳布林: 本次呼叫使握手通過者為`true`, 其餘(重複、無現行連線、版本不合、內容不合)為`false`; 先前之連線未通報中斷即再呼叫`cs.onConnect`者, 先前之連線視為中斷, 新連線就位後才發`connClose('disconnected')`(監聽者內呼叫`cs.close()`者關閉新連線) |
| `cs.onDisconnect({ reason, code })` | 傳輸中斷(暫時): 在途呼叫以`code`落定, 等候hello者保留; **無現行連線(從未`cs.onConnect`、已被核心視為中斷、或已永久關閉)時為空操作**(不發`connClose`、不影響排隊中之呼叫), 轉接層於傳輸之關閉事件到來而不確定核心狀態時可放心呼叫; 永久關閉所發之`error`事件期間(連線尚未收尾)呼叫者, 直接完成永久關閉之收尾(`connClose`恰發一次, 原因為永久關閉之原因) |
| `cs.onConnectFail({ status, retry, getDetail })` | 一次建立傳輸失敗(連線被拒、逾時、對端以非成功之HTTP狀態碼回應、握手通過前中斷): 每次發`trace`之`connect-failed`; 每一段連不上之期間只發一次`error('can not connect')`(先診斷後事件), 自第一次失敗起算, 握手通過後才重新計。`status`為HTTP狀態碼(100～599之整數, 取不到者不給); `retry`為`false`者(不再重試)只發觀察事件, 由轉接層其後之`cs.shutdown('disconnected')`與`error('disconnected')`通知; `getDetail`為取得原錯誤之函數, 其值只進診斷之遮罩細節。不影響排隊中之呼叫與重連; 已永久關閉者無作用 |
| `cs.onDenied()` | 握手被伺服端拒絕: 發`error('permission denied')`並永久關閉 |
| `cs.shutdown(code)` | 永久關閉(冪等, 首個原因為準, 含先前`cs.getAuthorization()`之失敗; `code`不屬`ERR_CODES`者, 與只供通知之`'can not connect'`, 取`'disconnected'`): 全部排隊與在途呼叫及其後之呼叫以`code`落定; 有現行連線者以`conn.close(code)`關閉並發`connClose(code)`(無現行連線者不呼叫`close`、不發`connClose`); **不發`error`事件**(要發者先自行`cs.emit('error', code)`; 接在`cs.onDisconnect`之後呼叫亦可); 轉接層放棄重連時呼叫`cs.shutdown('disconnected')` |
| `cs.execute(func, input, cbProgress, ropt)`、`cs.push(data, cbProgress, ropt)`、`cs.close()` | 使用端之呼叫、推送與關閉; `input`與`data`於呼叫當下即編碼(見〈失敗通道〉); `cs.close()`恆resolve |

wsemi輔助函數(如`obj2u8arr`、`u8arr2obj`、`getDiag`、`getTrace`、`getOptReader`)之簽名與失敗語意以wsemi自身文件為準, 本套件不重述; 轉接層對其拋錯與回傳值須自行防禦。

### 轉接層之責任界線
- 傳輸之建立、重連、心跳、逾時偵測與編碼(一片如何裝進傳輸之訊框)由轉接層決定; 本套件只規定`meta`、`bytes`與ack之內容。傳輸若無內建ack(如原生WebSocket), 轉接層須自行為每片加請求序號並回送ack。
- 舊連線之遲到事件由轉接層丟棄: 用戶端之入站方法(`onHello`、`onChunk`、`onPartialExpired`、`onViolation`、`onDisconnect`)不辨識事件來自哪一條連線, 重連後舊連線之遲到`onDisconnect`會中斷新連線, 遲到之`onHello`會被當成新連線之hello; 轉接層須以連線物件或世代比對後才轉交。已無連線(已中斷或永久關閉)時遲到之片由核心靜默丟棄(不回ack、不計違規)。伺服端每條連線各有自己之處理器, 無此問題。
- 握手期限: 核心於`ss.attach`(伺服端)與`cs.onConnect`(用戶端)起算`ackTimeoutMs`; 伺服端之期限涵蓋`verifyConn`(自`attach`起算至握手通過; `verifyConn`久不落定者逾時即結束該連線, 其遲到之結果以`verify-late`丟棄), 逾時以`terminate`(未提供則`close`)結束連線並發`error('protocol error')`; 用戶端逾時視同hello不合而永久關閉(以`close('protocol version mismatch')`)。傳輸若自連線建立起另有握手期限(含升級前之階段), 且逾時須能重連, 轉接層應自建一個**早於核心**之計時器(自建立傳輸起算, 時長不長於核心之期限)並於屆至時自行結束該傳輸、呼叫`h.onClose()`(伺服端)或`cs.onDisconnect(...)`(用戶端), 核心之計時器隨之清除, 排隊中之呼叫保留至下次連線(核心之用戶端計時器自`cs.onConnect`起算, 轉接層自建立傳輸起算, 故前者必較晚屆至)。
- 傳輸於建立連線之前即自行完成連線驗證者(先`ss.checkConn(inp)`, 通過才`ss.attach(conn, { verified: true })`): 核心之計時自`ss.attach`起算, 不涵蓋`ss.checkConn`; `verifyConn`久不落定時`ss.checkConn`亦不落定。轉接層須自行計時(以`ackTimeoutMs`為宜), 逾時即拒絕該次連線, 其後才到之結果不使用。
  此期限由轉接層計, 核心不另提供帶期限之`ss.checkConn`: 逾時之處置(中斷傳輸、丟棄遲到之結果、停止時清除計時器、傳輸先結束時之收尾)皆作用於傳輸本身, 由核心計時並不能省去這些處理; 未於建立連線之前驗證者(`ss.attach`之未驗證模式)已由核心計時。
- 連不上: 每一次建立傳輸失敗, 轉接層只呼叫一次`cs.onConnectFail({ status, retry, getDetail })`, 不自行計次、不自行發`error`: 次數、期間與只通知一次皆由核心判定。同一次傳輸之失敗由多個事件通知者(如先連線錯誤後中斷)由轉接層去除重複; 已呼叫`cs.onConnect`而握手未通過即中斷者, 先`cs.onDisconnect`再`cs.onConnectFail`; 握手已通過(`cs.onHello`回傳過`true`)而後中斷者不呼叫, 其後之重連失敗才呼叫。被拒絕(`cs.onDenied()`)、版本不合、`getToken`失敗等已有確定原因而永久關閉者亦不呼叫。通知之監聽者內可能已同步關閉, 故轉接層於其返回後才以現行狀態決定是否排定重連。
- 同時連線數上限: 由核心讀`opt.maxConns`並判定, 轉接層於建立傳輸(升級)之前呼叫`ss.admitConn(count)`並以傳輸之方式拒絕(HTTP升級者回503)。`count`由轉接層計: 自傳輸建立完成起算, **含尚未通過握手者**(`ss.connIds()`不含之), 傳輸結束即扣除; 獲准至建立完成之間有非同步空檔之傳輸, 已獲准而未建立者亦須計入。同一條連線之後續請求(如長輪詢、輪詢升級為WebSocket)不得再次呼叫。用戶端把這種拒絕視為暫時失敗(`cs.onConnectFail`)而照常重試。
- `cs.onDisconnect`恆為暫時中斷: 在途之呼叫(已送出任一片者)以`code`落定(`'disconnected'`或`'disconnected by server'`, 其他值視為`'disconnected'`), 等候hello之呼叫保留至下次連線(各呼叫仍受自身`timeout`與`signal`約束)。永久關閉只有四條路徑: `cs.shutdown(code)`(含`cs.close()`)、`cs.onDenied()`、協定版本不合與累計3次協定違規; 多條路徑先後觸發時以首個原因為準(`error`事件之監聽者於通知中呼叫`cs.close()`不改寫已記下之原因)。
- 對端關閉之原因與核心入口對照(轉接層依傳輸之關閉碼自訂其映射, 核心不規定線上之碼):

| 對端關閉之情形 | 用戶端應呼叫 | 在途呼叫之落定值 | 會期 |
| --- | --- | --- | --- |
| 伺服端停止(轉接層於`ss.stopSessions()`後自行以傳輸之關閉碼關閉各連線; 核心不對既有連線呼叫`close`, 只對其後之`attach`呼叫`close('disconnected by server')`) | `cs.onDisconnect({ reason: 'disconnected by server', code: 'disconnected by server' })` | `'disconnected by server'`(另發`error`) | 暫時, 轉接層可重連(是否重連由轉接層規格決定) |
| 握手被拒(`close('permission denied')`) | `cs.onDenied()` | 全部呼叫與其後之呼叫`'permission denied'` | 永久 |
| 協定錯誤(`'protocol error'`)或版本不合(`'protocol version mismatch'`) | `cs.emit('error', reason)`後`cs.shutdown(reason)`(`shutdown`不發`error`; 要重連者改呼叫`cs.onDisconnect`) | `reason` | 永久(`shutdown`) |
| 傳輸異常中斷(含`terminate`、心跳逾時) | `cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })` | `'disconnected'` | 暫時 |
| 使用端關閉(`cs.close()`) | 轉接層於`cs.close()`後結束傳輸(核心已對現行連線呼叫`conn.close('closed')`) | `'closed'`(先前已永久關閉者為其首個原因) | 永久 |
- 所有計時器(hello逾時、ack逾時、組裝逾時、閒置逾時)經`o.timer`(未給用全域計時器), 每個計時事件皆可由`trace`(或`onTrace`)觀察; 呼叫落定、連線關閉與`stopSessions`後不殘留計時器。
- 事件(`wo`): 伺服端`'execute'(func, input, pm, ctx)`、`'clientPush'(data, ctx)`、`'connChange'(ids)`、`'error'(msg)`; 用戶端`'serverPush'(data, ctx)`、`'connOpen'`、`'connClose'(reason)`、`'connReconnect'`、`'error'(msg)`。核心自己發之`error`事件只發固定詞彙字串(`ERR_CODES`之一), 不含遠端之值; 轉接層經`ss.emit`、`cs.emit`發事件時參數原樣轉發(核心不改寫), 轉接層發`error`前須自行轉為固定詞彙(傳輸底層之錯誤只進診斷, 不進事件)。監聽者拋錯或回傳被拒絕之Promise時被隔離。
- 事件之細則: `execute(func, input, pm, ctx)`之`ctx`為凍結之`{ clientId, address }`, `clientPush(data, ctx)`之`ctx`為凍結之`{ clientId, address, mode }`(`mode`只是語意標記, 伺服端不轉送); `pm`第一次落定為準; 無監聽者回`'no handler'`, 全部監聽者皆同步拋錯或其回傳之Promise被拒絕而`pm`未落定回`'handler error'`(另發一次`error('listener threw')`)。`req`先回ack再派發`execute`, `push`先發`clientPush`再回ack; `connChange(ids)`之`ids`為在線連線id之副本, 只含伺服端hello已送出者(送出某連線之hello期間, 他連線之變動所發者不含該連線, 由該連線自己之公告列入), 握手通過時(伺服端hello送出之後)與連線結束時各發一次(`stopSessions`造成之結束不發; 送出伺服端hello之期間即結束或送出失敗者兩次皆不發, 惟該期間他連線之變動已發過`connChange`者, 其結束時再發一次, `ids`不含該連線)。轉接層自有之計時事件(心跳、重連、啟動逾時等)可用wsemi `getTrace({ onTrace: po.onTrace })`取得與核心同一個`onTrace`出口。
- 外送與名額: 伺服端每連線有兩項以`maxInflightPerConn`計之上限。**名額**(請求與其回覆): 用戶端之`execute`自收到起占用一個名額, 至其回覆之外送落定(回覆之全部片段獲ack、被`cancel`停止、ack逾時或負ack、或連線結束)才釋放; 監聽者落定`pm`並不釋放, 回覆已送出而尚未獲ack者仍占名額; 用戶端之`push`(無回覆)自收到起占用名額, 至驗證通過即釋放(**先釋放名額**, 再發出`clientPush`、回ack; 故`clientPush`監聽者執行時該`push`已不占名額)。故每連線「執行中之請求」與「未落定之回覆」合計不超過`maxInflightPerConn`, 外送之片數、待辦之ack計時器與已編碼位元組之總量因而有界: 對端即使不回ack而連送請求, 超額者於收到時即以ack回`'too many pending'`(容量類拒收, 不計協定違規); 同`id`之請求於其前一則之執行中或回覆未落定時再來, 以`'protocol error'`拒收並計違規(傳送中之回覆不被覆寫, `cancel`仍能停止之)。**慢速連線**: 對端遲遲未ack回覆時, 新請求會因名額被占滿而得`'too many pending'`(此為預期之背壓, 用戶端可稍後重試, 或調高`maxInflightPerConn`)。**外送上限**(推送): `ss.pushAll`、`ss.pushTo`於該連線之外送(含傳送中之回覆)達`maxInflightPerConn`時reject `'server busy'`; 回覆本身不因此被拒(其數量已受名額約束)。外送之控制物件**先登記、再送出第一片**(登記後才呼叫`conn.sendChunk`、發`send-chunk`事件): 於第一片送出之同步流程內(`conn.sendChunk`、`trace`回呼)重入`ss.pushTo`、`ss.pushAll`者, 所見之外送數已含該筆外送, 故不超過`maxInflightPerConn`; 於其中結束連線者, 該外送隨連線結束取消, 不殘留計時器。用戶端之`cancel`只標記取消(遲到之回覆被丟棄)並停止傳送中之回覆, 不提早釋放仍在執行之處理之名額(名額計的是仍在執行之處理)。

## 身分驗證責任
本套件不驗證權杖, 只把`authorization`(用戶端`getToken`之回傳依`tokenType`組成之字串, 如`'Bearer xxx'`)交給伺服端opt之`verifyConn`: 於握手(`apiType: 'connect'`)與每則請求(`'execute'`、`'push'`)各呼叫一次, 嚴格回傳(或resolve)`true`才放行, 其他值、拋錯或reject一律拒絕(握手被拒關閉連線, 請求被拒回`'permission denied'`)。未給`verifyConn`時**所有人皆放行**; 給了而不是函數(或讀取拋錯)時**所有人皆被拒絕**並發一次`error`。使用方須自行完整驗證權杖(有效、使用者存在且啟用、部署方授權); `execute`之`ctx`只含`{ clientId, address }`, 不含權杖。診斷與`pm.reject`之值以該請求之`authorization`全文、第一個空白之後者與最後一個空白之後者(後兩者至少4字元)為秘密遮罩(權杖部分〔第一個空白之後〕不足4字元者全部不列, 以免一般文字被誤遮; `tokenType`內含空白如`'My Scheme'`時, 單獨出現之權杖亦被遮罩); 用戶端之監聽者失敗(`serverPush`、`connOpen`、`connClose`、`connReconnect`、`cs.emit`所發者)之診斷, 以事件發出當時最近一次取得之`authorization`為秘密, `cbProgress`失敗之診斷則以該呼叫自己之`authorization`與最近一次取得者為秘密; 伺服端`execute`、`clientPush`之監聽者失敗以該則請求之`authorization`為秘密(`connChange`與`ss.pushAll`、`ss.pushTo`之`cbProgress`與任何請求無關, 用預設診斷)。以上診斷之細節(`getDetail`)皆為該錯誤本身, 使用端之`funLog`取得得到; `error`事件之監聽者失敗只隔離、不記錄。`tokenType`為空字串或只有空白者視為未給, 用預設`'Bearer'`(否則`authorization`會成為`' <權杖>'`)。**勿把權杖寫進`getToken`拋出之錯誤訊息**: 核心只能遮罩其已知之權杖(最近一次取得者), `getToken`自己拋出之錯誤若在訊息內帶了新權杖, 核心認不得、無法遮罩(核心對外只發固定詞彙`'getToken failed'`, 但診斷細節會含該錯誤)。

## 失敗通道
- 用戶端`execute`、`push`: 成功resolve伺服端`pm.resolve`之值(`0`、`false`、`''`、`null`原樣; `undefined`為`undefined`; `NaN`為`null`); `push`成功resolve `undefined`。
- 失敗reject固定詞彙(`ERR_CODES`): `'disconnected'`、`'disconnected by server'`、`'closed'`、`'timeout'`、`'aborted'`、`'permission denied'`、`'message too large'`、`'too many pending'`、`'server busy'`、`'partial expired'`、`'no handler'`、`'handler error'`、`'protocol error'`、`'protocol version mismatch'`、`'getToken failed'`、`'invalid …: …'`(參數無效)等; 或伺服端`pm.reject`之值(遮罩後; 不可序列化者為`'handler error'`); 以`{ signal }`中止者reject該`signal.reason`。連不上而仍在重試者不使呼叫落定(呼叫保留至連上、自身逾時、`signal`或永久關閉), 只以`error('can not connect')`事件通知: 該詞彙不作為reject之值。
- 送出之內容以呼叫當下為準: `execute`之`input`與`push`、`pushAll`、`pushTo`之`data`於呼叫當下即編碼, `pm.resolve`、`pm.reject`之值於其呼叫當下即編碼(`pm.resolve`給Promise者於其落定時編碼); 返回後改動原物件不影響送出之內容。不可序列化之`input`與`data`當下即拒收(用戶端`'invalid input: must be serializable'`, 未連線時亦同; 伺服端推送`'invalid output: must be serializable'`)。編碼為同步作業, 其耗時計入該次呼叫; 用戶端等候連線期間保留編碼後之位元組, 不保留原物件。用戶端之權杖仍於送出前才取得, 與前次取得者不同時須重新編碼一次。
- `cs.close()`恆resolve, 其永久關閉之原因為`'closed'`; 但永久關閉以**首個原因為準**: 先前已因他因永久關閉者(如`'protocol error'`、`'permission denied'`), `cs.close()`不改寫, 在途與其後之呼叫以該首個原因落定。`cs.close()`之後之呼叫依檢查順序reject: `execute`之`func`無效者`'invalid func: must be a non-empty string'`(引數錯誤, 先於關閉判定)、`opt.signal`無效者`'invalid opt.signal: must be an AbortSignal'`、`signal`已中止者該`signal.reason`, 其餘為永久關閉之首個原因(通常`'closed'`)。`ss.pushAll`、`ss.pushTo`於停止中reject `'disconnected'`。
- 永不懸置: `execute`、`push`、`pushAll`、`pushTo`、`close`必然落定(依序受ack逾時、組裝逾時、閒置逾時、`signal`與永久關閉約束); 無uncaught exception或unhandled rejection。此保證限於本套件掌握之期限: 使用端自行決定何時落定之等待(`getToken`之Promise、伺服端監聽者之`pm`)不在其內, 此時`opt.timeout`設為`0`(不限閒置)且未給`signal`之呼叫會持續等待至使用端落定或會期永久關閉。

## 匯出之常數
- `PROTOCOL_VERSION`(`2`)、`MIN_CHUNK_BYTES`(`16384`, 片長下限)、`RE_ID`(訊息`id`之格式`/^[A-Za-z0-9_-]{1,64}$/`)、`ENVELOPE_TYPES`(封套種類`req`、`res`、`push`、`err`、`cancel`)。
- `SESSION_OPT_KEYS`: `readSessionOpt`所讀之全部鍵, `{ server, client }`各為凍結之字串陣列(含已移除之鍵`strSplitLength`、`token`; 不含由`getOptReader`自讀之`debug`)。供轉接層與其傳輸專屬之鍵一併交給wsemi `getOptReader`之`known`, 使`opt.debug`為`true`時可提示拼錯之鍵。
- `ACK_CODES`: ack之拒收碼(轉接層回給對端之`ack`物件`{ ok: false, code }`, `code`須屬此表; 成功之ack為`{ ok: true }`)。共10個: `'protocol error'`、`'message too large'`、`'too many pending'`、`'server busy'`、`'partial expired'`、`'permission denied'`、`'no handler'`、`'handler error'`、`'invalid func: must be a non-empty string'`、`'invalid output: must be serializable'`。
- `ERR_CODES`: 全部固定詞彙(落定值、`error`事件值與`conn.close(reason)`、`conn.terminate(reason)`之`reason`皆屬此表), 共24個: `'disconnected'`、`'disconnected by server'`、`'closed'`、`'permission denied'`、`'protocol error'`、`'protocol version mismatch'`、`'timeout'`、`'aborted'`、`'message too large'`、`'too many pending'`、`'server busy'`、`'no handler'`、`'handler error'`、`'getToken failed'`、`'invalid func: must be a non-empty string'`、`'invalid input: must be serializable'`、`'invalid output: must be serializable'`、`'listen failed'`、`'listener threw'`、`'partial expired'`、`'stop failed'`、`'invalid opt.signal: must be an AbortSignal'`、`'invalid verifyConn: must be a function, all connections will be denied'`、`'can not connect'`。其中`'can not connect'`只作用戶端`error`事件之值(連不上而仍在重試), 不作reject之值、`connClose`與`conn.close`之原因; `'listen failed'`、`'stop failed'`供轉接層經`ss.emit('error', …)`發啟動與停止失敗之事件(核心本身不發); `conn.close(reason)`之`reason`為`ERR_CODES`任一(`'can not connect'`除外): 核心自己會傳者為`'closed'`、`'permission denied'`、`'protocol error'`、`'protocol version mismatch'`、`'disconnected by server'`、`'disconnected'`、`'getToken failed'`(`cs.getAuthorization()`失敗後之`cs.shutdown`、`cs.close`), 以及`'timeout'`(ack逾時而轉接層未提供`terminate`時, 核心改以`close('timeout')`結束連線; 已提供`terminate`者傳給`terminate`); 另外`cs.shutdown(code)`之`code`(屬`ERR_CODES`者)由轉接層給定, 核心原樣傳入`conn.close(code)`(如轉接層呼叫`cs.shutdown('timeout')`則為`'timeout'`), 故轉接層之`close`須接受`ERR_CODES`任一詞彙。傳給`conn.terminate`者為`'timeout'`、`'protocol error'`、`'disconnected'`。兩表為唯一來源, 轉接層不自創詞彙。

## 資料之種類
`execute`之輸入與回覆、`push`、`pushAll`、`pushTo`之資料內, 各種型別陣列、`DataView`與Node之`Buffer`以原種類往返(wsemi 1.9.130起)。兩端所用之wsemi皆須為1.9.130以上: 較舊之一端讀不出`Uint8Array`、`Uint16Array`、`ArrayBuffer`以外之種類, 含這些種類之訊息整則以`'protocol error'`拒收並計一次協定違規。

## 資源上限與惡意輸入
遠端輸入一律視為不可信: 片標頭(`id`須合`RE_ID`、`seq`與`total`須為安全整數且依序)、封套(`decodeEnvelope`)、hello(版本與片長範圍)皆先驗證; 遠端字串只當`Map`/`Set`之鍵, 不進`error`事件與預設診斷。上限(皆由`readSessionOpt`讀取): `chunkBytes`、`maxMessageBytes`、`maxPendingPerConn`、`maxPendingBytesPerConn`、`maxPendingBytesTotal`(伺服端)、`maxInflightPerConn`(伺服端)、`maxConns`(伺服端, 同時連線數, 含尚未通過握手者; 1～1000000, 預設10000)、`window`、`ackTimeoutMs`、`partialTtlMs`; 每連線累計3次協定違規即關閉。**片段物件數有界**: 多片訊息之非末片(`seq < total - 1`)長度須不小於`minChunk = Math.min(chunkBytes, MIN_CHUNK_BYTES)`(不足者`'protocol error'`並計違規; 末片不限; 協定版本2之合法送端非末片恆為`min(兩端chunkBytes)` ≥ `MIN_CHUNK_BYTES`, 不受影響), 單一訊息之片數上限`maxTotal = ceil(maxMessageBytes / minChunk)`與此下限共用同一個`minChunk`; 組裝中之訊息只保留非末片(末片到齊即組裝交付、不留), 故每連線最多可留之片段物件數為`min(floor(maxPendingBytesPerConn / minChunk), maxPendingPerConn * (maxTotal - 1))`。範圍與預設見`readSessionOpt`之JSDoc。封套(`decodeEnvelope`)解析後之`input`、`data`、回覆值之**巢狀深度無上限**(只受`maxMessageBytes`約束): 監聽者(`execute`、`clientPush`、`serverPush`)若遞迴走訪這些值, 須自行設定深度上限。

## 觀察事件(trace)
所有計時事件與限額事件皆可由`trace`(或opt之`onTrace`)觀察;事件內不含權杖與遠端資料值(`id`由對端給定, 核心只保證其合`RE_ID`; 格式合法不代表可信, 不得據以授權或當作可信識別)。轉接層之測試以事件同步,不以固定等待。兩種簽名: `opt.onTrace`之回呼收單一凍結事件物件`{ type, ... }`; 直接傳給`createServerSession`、`createClientSession`之`o.trace`(及低階`sendChunks`、`createAssembler`之`trace`)為`(type, info)`兩個參數。通知函數之拋錯與回傳被拒絕之Promise皆被隔離, 不影響狀態推進。

| type | 欄位 | 端 | 說明 |
| --- | --- | --- | --- |
| `send-chunk`、`ack` | `id`、`seq` | 兩端 | 片段送出、收到ok之ack |
| `ack-timeout` | `id`、`seq` | 兩端 | ack逾時(其後以`terminate`中斷連線) |
| `partial-expired` | `id` | 兩端 | 組裝逾時(`partialTtlMs`) |
| `over-budget` | `scope`(`'conn'`、`'total'`、`'inflight'`、`'sends'`) | `'conn'`兩端; `'total'`、`'inflight'`、`'sends'`僅伺服端(`maxPendingBytesTotal`、請求名額與外送上限為伺服端之上限) | 組裝量超限(`'conn'`、`'total'`)、請求名額已滿(`'inflight'`)、`pushAll`或`pushTo`時該連線之外送則數已達`maxInflightPerConn`(`'sends'`, 每條連線各一次) |
| `protocol-violation` | `code`、`count` | 兩端 | 協定違規與累計次數 |
| `hello-timeout` | 無 | 兩端 | 握手逾時(伺服端自`attach`、用戶端自`onConnect`起算`ackTimeoutMs`) |
| `verify-late` | 無 | 伺服端 | 連線驗證或逐則驗證之結果晚於連線結束或`stopSessions`而被丟棄(不送hello、不回ack、不派發) |
| `connect-failed` | `attempt`、`status` | 客戶端 | 一次建立連線失敗: `attempt`為本段連不上期間之第幾次(1起, 握手通過後重新計), `status`為對端回應之HTTP狀態碼(取不到者無此鍵); 不含位址、權杖與原錯誤之文字 |
| `conn-refused` | `count`、`max` | 伺服端 | 因連線數已達`maxConns`而拒絕一次連線: 當時之連線數與上限 |
| `token-late` | 無 | 客戶端 | `cs.getAuthorization()`之失敗晚於較新之一次呼叫或會期永久關閉而被丟棄(只reject該次呼叫, 不發`error`) |
| `execute-timeout` | `id` | 客戶端 | `execute`閒置逾時(`timeout`) |
| `reply-dropped` | `id` | 伺服端 | 回覆已無處可送(連線已關或停止中) |
| `stop` | `inflight` | 伺服端 | `stopSessions`時各連線之「名額內之請求數(執行中與驗證中)」加「外送中之推送與回覆數」之總和(推送與回覆之外送各計一筆, 並非只計執行中之請求) |

## 低階入口之數值參數
`splitBytes`、`maxChunks`、`sendChunks`、`createAssembler`之數值參數(`chunkBytes`、`window`、毫秒數等)只收原始number之安全整數,不收數字字串(線上欄位與協定原語須為number,檢測之值即使用之值);由`readSessionOpt`解析之`po`已為轉換後之number。

## Breaking changes
- 協定版本2; 與協定版本1不互通。`opt.strSplitLength`與用戶端`opt.token`已移除(給了值即同步拋錯), 分別改用`opt.chunkBytes`與`opt.getToken`。
- 對端行為之收緊(協定版本不變; 協定版本2之合法對端不受影響): 多片訊息之非末片短於`Math.min(chunkBytes, MIN_CHUNK_BYTES)`者, `createAssembler`與兩端會期層以`'protocol error'`拒收並計違規(原只要求`1 ≤ 長度 ≤ chunkBytes`); 用戶端於進行中之`execute`收到片段`id`與封套`id`皆為該`execute`之`id`、封套種類為`push`之訊息, 以`'protocol error'`落定該呼叫並計違規(原會重設該呼叫之閒置逾時而不使其前進)。`sendChunks`之用法不變。
- 晚於1.0.11之版本(線上格式不變, 與先前版本互通):

| 項目 | 改前 | 改後 | 使用端該怎麼改 |
| --- | --- | --- | --- |
| `cs.execute`、`cs.push`之輸入 | 送出前才編碼: 呼叫後改動原物件會改變送出之內容; 不可序列化者待連線後才拒收 | 呼叫當下即編碼, 不可序列化者當下即拒收(未連線時亦同) | 倚賴「呼叫後再填值」者改為填妥後才呼叫。大型資料之編碼耗時改計入呼叫本身; 未連線時大量排隊者, 每則保留其編碼後之位元組 |
| `pm.resolve`、`pm.reject`之值 | 其後之微任務才編碼 | 呼叫當下即編碼(`pm.resolve`給Promise者於其落定時) | 同上 |
| 伺服端`connChange` | 送出伺服端hello之期間連線已結束或會期已停止者仍發 | 不發; 未公告過之連線結束時亦不發 | 通常不必改; 以`connChange`次數推算連線數者改讀其`ids` |
| 用戶端`push`之落定 | 收到與該`push`同`id`而組裝逾時之片段者, 以`'partial expired'`落定 | 不受其影響, 仍以自身之ack落定 | 不必改 |
| 讀取時拋錯之設定鍵 | 已移除之鍵(`strSplitLength`、`token`)、`ss.attach`之`opt.verified`、`o.diag`、`o.trace`、`o.timer`視同未給 | 視同給了而無效, 同步拋出各鍵原有之錯誤 | 修正該設定物件 |
| 客戶端hello之鍵讀取時拋錯 | `chunkBytes`、`authorization`視同未給 | 視同版本不合而結束連線 | 轉接層交給`h.onHello`者須為可讀之一般物件(由線上解出者皆是) |
| `ropt.signal`無法掛上監聽者 | `execute`、`push`以該例外拒收 | 以`'invalid opt.signal: must be an AbortSignal'`拒收並發`error` | 不必改 |

- 晚於1.0.12之版本(線上格式不變, 與先前版本互通):

| 項目 | 改前 | 改後 | 使用端該怎麼改 |
| --- | --- | --- | --- |
| `verifyConn`所收之`query`、`headers` | 每次呼叫皆為`conn.query`、`conn.headers`之同一物件, 於其內改動會影響同一連線其後之呼叫 | 一般物件者每次呼叫各交一份淺複本, 改動不影響其後之呼叫 | 以改動`query`、`headers`在各次呼叫之間傳遞資料者, 改為自行保存。`verifyConn`內比對物件身分(`===`)者改比對其內容 |
| `cs.getAuthorization()`失敗後(含其`error`事件內)呼叫`cs.close()`、`cs.shutdown(code)` | 終態為`'closed'`或所給之`code` | 終態為`'getToken failed'`(首個原因), 並以此呼叫`conn.close`; 重疊呼叫`cs.getAuthorization()`者以最近一次之結果為準。`cs.execute`、`cs.push`逐則取權杖之失敗不影響終態(同改前) | 通常不必改; 以`'closed'`判斷為使用端自行關閉者, 一併處理`'getToken failed'` |
| 送出某連線之伺服端hello期間, 他連線加入或結束所發之`connChange` | `ids`已含該連線, 即使其hello其後送出失敗 | `ids`不含該連線; 其hello送出後, 由其自己之`connChange`列入。發出之次數與順序不變(其hello送出失敗者, 結束時仍再發一次) | 通常不必改; 以`ids`為準者照舊 |
| 未給`verifyConn`之`ss.checkConn(inp)` | 仍讀取`inp`之各欄位, 讀取拋錯者resolve `false` | 不讀取, 輸入為一般物件且未停止者resolve `true` | 不必改 |

- 晚於1.0.13之版本(線上格式不變, 與先前版本互通):

| 項目 | 改前 | 改後 | 使用端該怎麼改 |
| --- | --- | --- | --- |
| `ss.pushAll(data)`之`data`於編碼時(其`toJSON`或取值器內)呼叫`ss.stopSessions()` | resolve `{ total: 0, ok: 0, failed: 0 }` | reject `'disconnected'`(同`ss.pushTo`) | 不必改 |
| `pm.resolve(v)`之`v.then`為取值器, 且其讀取於第二次拋錯 | 回覆成功 | 以該錯誤回覆失敗(晚於1.0.14之版本另改, 見下表) | 不必改 |

- 晚於1.0.14之版本(線上格式不變, 與先前版本互通):

| 項目 | 改前 | 改後 | 使用端該怎麼改 |
| --- | --- | --- | --- |
| `pm.resolve(v)`之`v.then`為取值器, 且每次讀取之結果不同 | 讀取兩次, 回覆可能不是呼叫當下之內容 | 只依第一次讀取回覆: 為函數者回覆其落定值, 拋錯者以該錯誤回覆失敗, 其餘回覆呼叫當下之`v` | 不必改 |
| `ss.pushAll(data)`、`ss.pushTo(clientId, data)`之`data`於編碼時停止會期(`pushTo`另含結束該連線), 而`data`又不可序列化或過大 | reject該資料之錯誤, 不可序列化者並發`error`事件 | reject`'disconnected'`, 不發`error`事件 | 不必改 |

- 晚於1.0.15之版本(線上格式不變, 與先前版本互通):

| 項目 | 改前 | 改後 | 使用端該怎麼改 |
| --- | --- | --- | --- |
| `cs.getAuthorization()`之失敗晚於較新之一次呼叫, 或晚於會期永久關閉 | reject `'getToken failed'`, 並發`error('getToken failed')` | 只reject, 不發`error`; 以`trace`(或`onTrace`)之`token-late`觀察 | 不必改; 以`error`事件計算取權杖失敗之次數者改計`token-late` |

- 晚於1.0.16之版本(線上格式不變, 與先前版本互通):

| 項目 | 改前 | 改後 | 使用端該怎麼改 |
| --- | --- | --- | --- |
| `pm.resolve(v)`之`v`於編碼時(其`toJSON`或取值器內)取消該請求或結束該連線, 而`v`又不可序列化(`v`為Promise之落定值時) | 發`error('invalid output: must be serializable')` | 不發`error`; 以`trace`(或`onTrace`)之`reply-dropped`觀察 | 不必改 |

- 晚於1.0.17之版本(線上格式不變, 與先前版本互通):

| 項目 | 改前 | 改後 | 使用端該怎麼改 |
| --- | --- | --- | --- |
| `ERR_CODES`、`ERR` | 23個詞彙 | 增`'can not connect'`(共24個): 用戶端連不上而仍在重試時, 每段期間以`error`事件通知一次(轉接層呼叫`cs.onConnectFail`者才有) | 把`error`事件一律當成連線已永久關閉者, 排除此詞彙; 逐一列舉詞彙者補上 |
| `readSessionOpt(rd, 'server')`之`maxConns` | (新增之選項) | 預設10000(轉接層呼叫`ss.admitConn`者才有作用) | 須同時逾10000條連線者給`maxConns` |
| `ss.attach(conn, opt)`之`opt`無效 | 非一般物件者拋`invalid opt: must be a plain object`; `verified`為`null`者拋錯 | 不是可讀取之物件者拋`invalid opt: must be a readable object`; `verified`為`null`者視同未給(須握手) | 比對訊息文字者改之; 其餘不必改 |
| `conn.sendChunk`、`conn.sendControl`、其`release`、`sendChunks`之`emit`與`onAck`、`createAssembler`之`onExpire`與`o.trace`回傳只有`then`之物件(非Promise) | 會呼叫其`then` | 不呼叫(核心不等候亦不使用其結果) | 不必改; 靠該呼叫才執行之工作改為於函數內直接執行 |
| 以產生器函數(`function*`)作為`verifyConn`、`getToken`、`onTrace`、`funLog`(wsemi 1.9.137起) | 視為函數, 但其內容不會執行 | 視為給了而無效(`verifyConn`全部拒絕並發`error`; 其餘不使用, `getToken`者即不帶權杖) | 改用一般函數或`async`函數 |

## Documentation
[JSDoc](https://yuda-lyu.github.io/w-conver-core/docs/)
