import evEmit from 'wsemi/src/evEmit.mjs'
import genPm from 'wsemi/src/genPm.mjs'
import genID from 'wsemi/src/genID.mjs'
import maskDiagErr from 'wsemi/src/maskDiagErr.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import getOptReader from 'wsemi/src/getOptReader.mjs'
import pm2resolve from 'wsemi/src/pm2resolve.mjs'
import setOwnKey from 'wsemi/src/setOwnKey.mjs'
import { PROTOCOL_VERSION, ERR } from './protocol.mjs'
import { encodeEnvelope, decodeEnvelope } from './envelope.mjs'
import { createAssembler } from './assembler.mjs'
import { authSecrets } from './authSecrets.mjs'
import { createKit, okConn } from './_kit.mjs'
import { snapKeys, isChunkBytes } from './_util.mjs'


//copyBag, 一般物件(如查詢、標頭)之淺複本: 逐鍵複製自有可列舉之鍵(無原型者其複本亦無原型), 值為陣列者另複製一層; 非一般物件原樣回傳; 讀取拋錯者照拋
function copyBag(v) {
    if (!isPlainObj(v)) {
        return v
    }
    let r = Object.getPrototypeOf(v) === null ? Object.create(null) : {}
    for (let k of Object.keys(v)) {
        let x = v[k]
        setOwnKey(r, k, Array.isArray(x) ? [...x] : x) //鍵名__proto__(可由遠端之查詢字串決定)為一般鍵, 不改原型
    }
    return r
}


/**
 * 建立伺服端會期層(與傳輸無關): 協定2之組裝、握手、派發、回覆、推送與違規處置; 傳輸之建立與拆除由轉接層負責
 *
 * 轉接層以readSessionOpt(rd, 'server')取得po, 建evem實例wo(監聽者以wo.on掛載: 'execute'、'clientPush'、'connChange'、'error'), 並對每條傳輸連線呼叫ss.attach(conn)
 *
 * conn(轉接層之傳輸物件)之成員:
 * - id(非空字串, 連線識別, 同時存在者不可重複)、address(字串, 選用)、query與headers(選用, 每次以淺複本交給verifyConn, 見checkConn)、peerChunkBytes(選用, 對端告知之片長; 已驗證模式之連線須由此給, 見attach)
 * - sendChunk(meta, bytes, ackCb): 送出一片; 回傳false表示無法送出(斷線), 回傳{ release() }者於該訊息之全部片段落定時呼叫release, 其他回傳值(undefined、true)表示已送出且無須釋放; 收到對端之ack時以ack物件呼叫ackCb
 * - sendControl(obj): 送出控制訊息, obj為{ t:'hello', v, chunkBytes, maxMessageBytes }(轉接層可附加傳輸鍵)或{ t:'partial expired', id }
 * - close(reason)、terminate(reason, 選用): 關閉連線; terminate用於已交給傳輸之位元組無從收回時(ack逾時), 未提供則以close代之; reason恆為ERR_CODES之一
 *
 * 連線數上限(maxConns): 轉接層於建立傳輸(升級)之前以admitConn(目前連線數)詢問, 回傳false者以傳輸之拒絕方式回應而不建立連線; 觀察事件與error之通知由核心負責
 * 呼叫順序: attach(conn) → (未驗證模式)收到對端hello時呼叫回傳之onHello(h) → 每片呼叫onChunk(meta, bytes, ack); 傳輸層收到無法解成片段之訊框(如文字訊框、長度不合之二進位框)時呼叫onViolation(計一次協定違規) → 傳輸關閉時呼叫onClose(); 停止服務時先呼叫ss.stopSessions()再拆除傳輸
 * 回傳之處理器綁定該次attach之連線; 同一傳輸物件重連時須重新attach(新conn.id), 並丟棄舊連線之遲到事件(核心不辨識事件來源)
 *
 * 握手期限: 核心於attach起算ackTimeoutMs, 逾時以terminate優先(無則close)結束連線並發error('protocol error'); 轉接層若自傳輸建立起另有握手期限(含升級前之階段), 應於其期限屆至時自行結束該傳輸並呼叫onClose()(核心之計時器隨之清除)
 *
 * 名額(每連線maxInflightPerConn): execute請求自收到起占用一個名額, 至其回覆之全部片段落定(獲ack、失敗、cancel停止或連線結束)才釋放, 即名額計入執行中與回覆外送中之請求(用戶端push無回覆, 至驗證通過即釋放: 先釋放名額, 再發clientPush並回ack); 對端不回ack時外送量、ack計時器與已編碼位元組之總量因而有界; 超額者ack'too many pending'(不計違規); 同id之請求於其執行中或回覆未落定時再來者ack'protocol error'並計違規(不覆寫傳送中之回覆); cancel只標記取消(遲到之回覆被丟棄)並停止傳送中之回覆, 不提早釋放仍在執行之處理之名額(名額計的是仍在執行之處理); 慢速連線上回覆尚未獲ack時之新請求會因占滿而得'too many pending'
 * 送出之內容: 推送之資料於pushAll、pushTo呼叫當下即編碼; execute之回覆於pm.resolve、pm.reject呼叫當下即編碼(返回後改動原物件不影響送出之內容), pm.resolve給Promise者於其落定時編碼
 * 外送上限: 推送(pushAll、pushTo)於該連線之外送(含傳送中之回覆)達maxInflightPerConn時reject 'server busy'; 回覆不因外送上限被拒(其數量已受名額約束); 外送之控制物件先登記(st.sends)再送第一片, 故於第一片送出之同步流程內(conn.sendChunk、trace回呼)重入pushTo、pushAll者所見之外送數已含該筆外送
 *
 * 全部計時器(組裝逾時、ack逾時、hello逾時)經o.timer(未給用全域計時器), 其觸發皆可由trace觀察; 連線關閉、落定或stopSessions後不殘留計時器
 * 監聽者、verifyConn、onTrace、funLog與conn之成員拋錯或回傳被拒絕之Promise時皆被隔離, 不會成為uncaughtException或unhandled rejection
 *
 * 身分驗證責任: 本套件不驗證權杖, 只於握手(apiType為'connect')與每則請求('execute'、'push')呼叫po.verifyConn, 嚴格回true(或resolve true)才放行; 未給verifyConn則全放行, 給了而無效則全拒絕; 使用方須自行完整驗證(權杖有效、使用者存在且啟用、部署方授權)
 * trace事件(type: 欄位): 'protocol-violation': { code, count }、'over-budget': { scope }(scope為'conn'、'total'、'inflight'或'sends'(推送逾外送上限); 後三者僅伺服端有)、'partial-expired': { id }、'send-chunk'與'ack'與'ack-timeout': { id, seq }、'hello-timeout': {}、'verify-late': {}(連線驗證或逐則驗證之結果晚於連線結束或停止而被丟棄)、'reply-dropped': { id }、'stop': { inflight }(各連線之名額內請求數與外送中之推送與回覆數之總和)、'conn-refused': { count, max }(見admitConn)
 *
 * @memberof WConvercr
 * @param {Object} o 輸入設定物件
 * @param {Object} o.po 輸入readSessionOpt(rd, 'server')之結果; 其errs於建立後之下一個微任務以error事件發出
 * @param {Object} o.wo 輸入wsemi evem所建之事件實例
 * @param {Function} [o.diag] 輸入wsemi getDiag所得之診斷函數, 未給則依po.logDetail與po.funLog建立
 * @param {Function} [o.trace] 輸入觀察通知函數(type, info), 未給則依po.onTrace建立
 * @param {Object} [o.timer] 輸入計時器{ setTimeout, clearTimeout }, 未給用全域
 * @returns {Object} 回傳{ admitConn, checkConn, hello, attach, pushAll, pushTo, connIds, stopSessions, emit }; o之鍵不合時同步拋錯invalid o.<鍵>: ...
 */
function createServerSession(o) {
    let kit = createKit(o, 'server')
    let { po, wo, diag, trace, diagAuth, emitSafe, emitSafeD, emitError, closeConn, sendControl } = kit

    //states, 每連線狀態(鍵為轉接層給之連線id)
    let states = new Map()
    let stopping = false
    let full = false //本段滿載期間已以error通知(連線數降到上限以下後清除)

    //asm, 全部連線共用之組裝器(全域位元組上限)
    let asm = createAssembler({
        chunkBytes: po.chunkBytes,
        maxMessageBytes: po.maxMessageBytes,
        maxPendingPerConn: po.maxPendingPerConn,
        maxPendingBytesPerConn: po.maxPendingBytesPerConn,
        maxPendingBytesTotal: po.maxPendingBytesTotal,
        partialTtlMs: po.partialTtlMs,
        timer: kit.timer,
        onExpire: (connKey, id) => {
            let st = states.get(connKey)
            if (st && st.alive) {
                sendControl(st.conn, { t: 'partial expired', id })
            }
        },
        trace,
    })

    //建構期之錯誤: 下一個微任務發出(使用端於建立後掛監聽即可收到)
    Promise.resolve().then(() => {
        for (let m of po.errs) {
            emitError(m)
        }
    })

    /**
     * 取得目前已通過握手(ready)之連線id
     *
     * @memberof WConvercr
     * @function connIds
     * @returns {Array} 回傳連線id字串陣列(依連線加入順序; 尚未通過握手或已中斷者不在內)
     */
    function connIds() {
        let r = []
        for (let st of states.values()) {
            if (st.ready) {
                r.push(st.id)
            }
        }
        return r
    }

    /**
     * 取得伺服端hello之內容(核心於連線通過驗證後自行以conn.sendControl送出; 此函數供轉接層查閱協商值)
     *
     * @memberof WConvercr
     * @function hello
     * @returns {Object} 回傳{ v, chunkBytes, maxMessageBytes }
     */
    function hello() {
        return { v: PROTOCOL_VERSION, chunkBytes: po.chunkBytes, maxMessageBytes: po.maxMessageBytes }
    }

    /**
     * 判定是否可再建立一條傳輸連線(maxConns): 轉接層於建立傳輸(升級)之前呼叫, 回傳false者不建立該連線
     *
     * 每次拒絕發trace('conn-refused', { count, max }); 每一段滿載期間只發一次error('server busy'): 自第一次拒絕起算, 至其後某次呼叫之連線數低於上限為止(連線數只於獲准後增加, 故再度滿載之前必有該次呼叫); 已停止者不發error
     * 連線數由轉接層計: 自傳輸建立完成起算, 含尚未通過握手者(connIds不含之), 傳輸結束即扣除; 獲准後至建立完成之間有非同步空檔之傳輸, 須把已獲准而未建立者計入
     *
     * @memberof WConvercr
     * @function admitConn
     * @param {Integer} count 輸入目前之連線數(不含本次)
     * @returns {Boolean} 回傳是否可建立; count非0以上之安全整數時同步拋錯invalid count: must be a non-negative integer
     */
    function admitConn(count) {
        if (!Number.isSafeInteger(count) || count < 0) {
            throw new Error('invalid count: must be a non-negative integer')
        }
        if (count < po.maxConns) {
            full = false
            return true
        }
        if (trace) {
            trace('conn-refused', { count, max: po.maxConns })
        }
        if (!full && !stopping) {
            full = true //先記下再通知
            emitError(ERR.SERVER_BUSY)
        }
        return false
    }

    /**
     * 於傳輸握手階段檢查連線是否放行(verifyConn之唯一出口): 嚴格回傳true才放行, 拋錯、reject、非true、輸入非一般物件、verifyConn給了而非函數(建構時已發error)或檢查期間已停止一律不通過
     *
     * 交給verifyConn之物件為凍結之快照, 其query與headers為每次呼叫各自之淺複本(逐鍵複製, 值為陣列者亦複製): verifyConn內改動其鍵值不影響其後各次驗證所見者, 亦不影響轉接層之物件; 非一般物件者照原樣交出; 讀取其內容拋錯者視為不通過
     *
     * @memberof WConvercr
     * @function checkConn
     * @param {Object} inp 輸入{ apiType, authorization, query, headers, address }(authorization非字串者視為空字串)
     * @returns {Promise} 回傳Promise, 恆resolve布林值(true為放行); 未給verifyConn時, 輸入為一般物件且未停止者為true(不讀其任何欄位)
     */
    async function checkConn(inp) {
        let s
        try {
            if (stopping || po.verifyDenyAll) {
                return false
            }
            if (!isPlainObj(inp)) {
                return false
            }
            if (po.verifyConn === null) {
                return true //無驗證函數: 不讀輸入之任何欄位
            }
            let authorization = inp.authorization
            let { apiType, query, headers, address } = inp
            s = Object.freeze({ apiType, authorization: typeof authorization === 'string' ? authorization : '', query: copyBag(query), headers: copyBag(headers), address })
        }
        catch (err) {
            return false
        }
        try {
            let r = await po.verifyConn(s)
            if (stopping) {
                return false
            }
            return r === true
        }
        catch (err) {
            kit.callD(diagAuth(s.authorization), 'verifyConn threw', { apiType: s.apiType }, () => err, 'error')
            return false
        }
    }

    //announce, 以connChange公告現有連線: 清單只含伺服端hello已送出者, 正在送hello之連線(由他連線之變動而公告時)不列入, 待其自己之公告補上
    //公告時已就緒之連線(含正在送hello者)皆記為announced, 使其後之結束必再公告一次
    function announce() {
        let ids = []
        for (let st of states.values()) {
            if (st.ready) {
                st.announced = true
            }
            if (st.greeted) {
                ids.push(st.id)
            }
        }
        emitSafe('connChange', ids)
    }

    //teardown, 連線狀態清空(冪等): 組裝槽清空、外送以disconnected落定、inflight標記取消並清空
    function teardown(st) {
        if (!st.alive) {
            return
        }
        st.alive = false
        kit.clearT(st.helloTimer)
        st.helloTimer = null
        if (states.get(st.id) === st) {
            states.delete(st.id)
        }
        st.asm.clear()
        for (let h of [...st.sends]) {
            h.cancel(ERR.DISCONNECTED)
        }
        st.sends.clear()
        st.replies.clear()
        for (let [id, rec] of st.inflight) {
            rec.cancelled = true
            if (!rec.done && rec.kind !== 'push' && trace) {
                trace('reply-dropped', { id })
            }
            rec.done = true //已通報: 處理器其後才落定者由reply直接略過, 每個請求至多一次reply-dropped
        }
        st.inflight.clear()
        if (!stopping && st.announced) {
            announce()
        }
    }

    //dropConn, 本端結束該連線: 先清狀態再通知傳輸(其後轉接層之onClose為空操作); 已結束者(呼叫前之error、ack、trace內同步結束)不再通知傳輸
    function dropConn(st, reason, hard) {
        if (!st.alive) {
            return
        }
        teardown(st)
        closeConn(st.conn, reason, hard)
    }

    //guard, 內部處理之非預期例外不外洩至轉接層: 記診斷並結束該連線(例外可發生於teardown途中, 故不論是否已標記結束皆通知傳輸)
    function guard(st, fn) {
        try {
            fn()
        }
        catch (err) {
            kit.callD(diag, 'internal error', undefined, () => err, 'error')
            teardown(st)
            closeConn(st.conn, ERR.PROTOCOL_ERROR)
        }
    }

    //sendOf, 對一個連線送出一則訊息之全部片段; 片長取己方與對端之較小者; ack逾時者中斷該連線
    //控制物件先登記(st.sends, 及呼叫端之reg)再送第一片: 送第一片時(conn.sendChunk、trace)同步重入者(再推送、cancel、結束連線)所見之登記簿已含該外送,
    //故不超過外送上限、cancel停得到該外送、teardown取消得到(不必於送出後補查連線是否仍有效); 落定當下即移除, 登記簿只含未落定者
    //rec(選用)為該外送所回覆之請求(inflight之占位物件), 未給者為推送
    function sendOf(st, id, bytes, onAck, rec) {
        return kit.startSend({
            conn: st.conn,
            alive: () => st.alive,
            id,
            bytes,
            chunkBytes: Math.min(po.chunkBytes, st.peer),
            onAck,
            onTimeout: () => dropConn(st, ERR.TIMEOUT, true),
            register: (h) => {
                if (!st.alive) {
                    h.cancel(ERR.DISCONNECTED) //連線已結束(teardown已清空登記簿, 登記無意義): 以disconnected落定, 不送出
                    return
                }
                st.sends.add(h)
                if (rec) {
                    //名額交棒: 請求之名額(inflight)交給外送中之回覆(replies), 至回覆之全部片段落定才釋放(admit以兩者之和計上限、兩者皆擋同id);
                    //先登錄回覆再釋放請求, 且皆在送第一片之前: 送出時(conn.sendChunk、trace)同步重入不見名額空出, 同步交付之cancel停得到該回覆
                    st.replies.set(id, h)
                    release(st, id, rec)
                }
            },
            unregister: (h) => {
                st.sends.delete(h)
                if (st.replies.get(id) === h) {
                    st.replies.delete(id)
                }
            },
        })
    }

    //release, 釋放請求之占位(同id已為他筆者不動)
    function release(st, id, rec) {
        if (st.inflight.get(id) === rec) {
            st.inflight.delete(id)
        }
    }

    //toRejectValue, pm.reject之值: 經maskDiagErr(以該請求之authorization為秘密), 不可序列化者為'handler error'
    function toRejectValue(v, authorization) {
        let m
        try {
            m = maskDiagErr(v, authSecrets(authorization))
        }
        catch (err) {
            m = ERR.HANDLER_ERROR
        }
        //Symbol、函數於序列化時被省略(客戶端將收到undefined), 屬不可序列化
        if (typeof m === 'symbol' || typeof m === 'function') {
            m = ERR.HANDLER_ERROR
        }
        return m
    }

    //encodeRes, 編碼execute之回覆(回覆封套一律新建); 不可序列化、過大者改為對應之固定詞彙; 回傳{ bytes, bad }, bad代表使用端之輸出不可序列化(須發error)
    function encodeRes(id, res) {
        let env = { t: 'res', id, state: res.state }
        if (res.state === 'success') {
            env.output = res.output
        }
        else {
            env.msg = res.msg
        }
        let enc = encodeEnvelope(env)
        let bad = !enc.ok && res.state === 'success'
        if (!enc.ok) {
            enc = encodeEnvelope({ t: 'res', id, state: 'error', msg: bad ? ERR.INVALID_OUTPUT : ERR.HANDLER_ERROR })
        }
        if (enc.bytes.length > po.maxMessageBytes) {
            enc = encodeEnvelope({ t: 'res', id, state: 'error', msg: ERR.MESSAGE_TOO_LARGE })
        }
        return { bytes: enc.bytes, bad }
    }

    //gone, 該請求已不必回覆(已取消、連線已結束)
    function gone(st, rec) {
        return rec.cancelled || !st.alive
    }

    //reply, 送回execute之回覆(getEnc取得encodeRes之結果, 不必回覆者不呼叫)
    function reply(st, id, rec, getEnc) {
        let enc = gone(st, rec) ? null : getEnc()
        if (enc !== null && enc.bad && !gone(st, rec)) { //編碼途中已取消或連線已結束者只記reply-dropped, 不發error
            emitError(ERR.INVALID_OUTPUT)
        }
        if (rec.done) {
            return //連線結束時已由teardown通報
        }
        rec.done = true
        if (gone(st, rec)) { //編碼(使用端之取值器與toJSON)與error監聽者內可同步取消或結束連線: 以現行狀態為準
            release(st, id, rec)
            if (trace) {
                trace('reply-dropped', { id })
            }
            return
        }
        sendOf(st, id, enc.bytes, null, rec)
    }

    //readThen, 讀取v.then一次: thenable者then為該函數, 否則null; 讀取拋錯者threw為true且err為該錯誤
    function readThen(v) {
        try {
            let th = v !== null && (typeof v === 'object' || typeof v === 'function') ? v.then : null
            return { then: typeof th === 'function' ? th : null, threw: false }
        }
        catch (err) {
            return { then: null, threw: true, err }
        }
    }

    //dispatchExecute, 逐一呼叫當下之監聽者、各自隔離; pm以第一次落定為準
    //值於pm.resolve、pm.reject呼叫當下即編碼(返回後改動原物件不影響送出之內容); pm.resolve給Promise者於其落定後編碼
    function dispatchExecute(st, env, rec) {
        let id = env.id
        let n = wo.listenerCount('execute')
        let resOk = (output) => encodeRes(id, { state: 'success', output })
        let resErr = (msg) => encodeRes(id, { state: 'error', msg })
        if (n === 0) {
            reply(st, id, rec, () => resErr(ERR.NO_HANDLER))
            return
        }
        let pm = genPm()
        let rs = pm.resolve
        let rj = pm.reject
        let settled = false
        let answered = false
        let answer = (getEnc) => {
            if (!answered) {
                answered = true
                reply(st, id, rec, getEnc)
            }
        }
        let resReject = (v) => resErr(toRejectValue(v, env.authorization))
        let encErr = null //呼叫當下所得之失敗編碼
        let lose = (v) => {
            if (!gone(st, rec)) {
                encErr = resReject(v)
            }
            rj(v)
        }
        pm.resolve = (v) => {
            if (settled) {
                return
            }
            settled = true
            let r = readThen(v) //回覆只依這一次讀取: v.then為取值器者, Promise自身再讀一次之結果可能不同
            if (r.threw) {
                lose(r.err)
                return
            }
            if (r.then !== null) {
                rs({ then: (a, b) => Reflect.apply(r.then, v, [a, b]) }) //交給Promise者為已讀得之then
                return
            }
            let enc = gone(st, rec) ? null : resOk(v)
            Promise.resolve().then(() => answer(() => enc)) //先於pm之處理函數, 且不待pm落定
            rs(v)
        }
        pm.reject = (v) => {
            if (!settled) {
                settled = true
                lose(v)
            }
        }
        pm.then(
            (output) => answer(() => resOk(output)),
            (v) => answer(() => encErr || resReject(v))
        )
        let ctx = Object.freeze({ clientId: st.id, address: st.address })
        let failed = 0
        evEmit(wo, 'execute', [env.func, env.input, pm, ctx], {
            funError: (err) => {
                failed += 1
                kit.callD(diagAuth(env.authorization), ERR.LISTENER_THREW, { code: 'execute' }, () => err, 'error')
                if (failed === 1) {
                    emitSafe('error', ERR.LISTENER_THREW)
                }
                //全部監聽者皆失敗(同步拋錯或回傳之Promise被reject)而pm未落定 → handler error
                if (failed >= n && !settled) {
                    settled = true
                    reply(st, id, rec, () => resErr(ERR.HANDLER_ERROR))
                }
            },
        })
    }

    //admit, req與push之共同前段: 驗證占位與上限; 回傳null表示已回應拒絕, 否則回傳占位物件
    //名額計入執行中(inflight)與回覆外送中(replies)之請求, 至回覆外送落定才釋放: 對端不回ack時外送量、計時器與編碼位元組之總量有界;
    //同id已在inflight或其回覆尚在外送(replies)者為重複(protocol error並計違規), 不覆寫傳送中之回覆
    function admit(st, env, ack, kind) {
        if (st.inflight.has(env.id) || st.replies.has(env.id)) {
            ack({ ok: false, code: ERR.PROTOCOL_ERROR })
            st.viol.hit(ERR.PROTOCOL_ERROR)
            return null
        }
        if (st.inflight.size + st.replies.size >= po.maxInflightPerConn) {
            if (trace) {
                trace('over-budget', { scope: 'inflight' })
            }
            ack({ ok: false, code: ERR.TOO_MANY_PENDING })
            return null
        }
        let hold = { done: false, cancelled: false, kind }
        st.inflight.set(env.id, hold) //驗證期間先占位(計入上限; cancel可標記)
        return hold
    }

    //verifyThen, 以該請求之authorization驗證, 通過才執行next(占位物件仍在inflight, 由next負責釋放或沿用); 其餘釋放占位並依序回應
    function verifyThen(st, env, ack, hold, apiType, next) {
        let authorization = typeof env.authorization === 'string' ? env.authorization : ''
        checkConn({ apiType, authorization, query: st.query, headers: st.headers, address: st.address })
            .then((ok) => guard(st, () => {
                if (!st.alive) {
                    //驗證結果晚於連線結束或停止: 丟棄(不回ack、不派發)
                    if (trace) {
                        trace('verify-late', {})
                    }
                    return
                }
                if (!ok || hold.cancelled) {
                    if (st.inflight.get(env.id) === hold) {
                        st.inflight.delete(env.id)
                    }
                    ack(ok ? { ok: true } : { ok: false, code: ERR.PERMISSION_DENIED })
                    return
                }
                next()
            }))
    }

    //handleEnvelope
    function handleEnvelope(st, env, ack) {
        if (env.t === 'req') {
            if (typeof env.func !== 'string' || env.func === '') {
                ack({ ok: false, code: ERR.INVALID_FUNC })
                return
            }
            let hold = admit(st, env, ack, 'req')
            if (hold === null) {
                return
            }
            verifyThen(st, env, ack, hold, 'execute', () => {
                //占位全程保留於inflight(其後之cancel標記於其上); ack為轉接層之回呼, 可同步重入(交付cancel、結束連線), 故回ack後重查才派發
                ack({ ok: true })
                if (!st.alive || hold.cancelled) {
                    if (st.inflight.get(env.id) === hold) {
                        st.inflight.delete(env.id)
                    }
                    return
                }
                dispatchExecute(st, env, hold)
            })
            return
        }
        if (env.t === 'push') {
            let mode = env.mode
            if (mode !== 'broadcast' && mode !== 'deliver') {
                ack({ ok: false, code: ERR.PROTOCOL_ERROR })
                st.viol.hit(ERR.PROTOCOL_ERROR)
                return
            }
            let hold = admit(st, env, ack, 'push')
            if (hold === null) {
                return
            }
            verifyThen(st, env, ack, hold, 'push', () => {
                if (st.inflight.get(env.id) === hold) {
                    st.inflight.delete(env.id)
                }
                emitSafeD(diagAuth(env.authorization), 'clientPush', env.data, Object.freeze({ clientId: st.id, address: st.address, mode }))
                ack({ ok: true })
            })
            return
        }
        if (env.t === 'cancel') {
            st.asm.drop(env.id)
            let rec = st.inflight.get(env.id)
            if (rec) {
                rec.cancelled = true
            }
            let h = st.replies.get(env.id)
            if (h) {
                h.cancel('cancelled') //回覆傳送中者停止送出後續片
                if (trace) {
                    trace('reply-dropped', { id: env.id })
                }
            }
            ack({ ok: true })
            return
        }
        //res、err 不由客戶端送出
        ack({ ok: false, code: ERR.PROTOCOL_ERROR })
        st.viol.hit(ERR.PROTOCOL_ERROR)
    }

    //handleChunk
    function handleChunk(st, meta, payload, ack) {
        if (typeof ack !== 'function') {
            st.viol.hit(ERR.PROTOCOL_ERROR)
            return
        }
        let ackSafe = pm2resolve(ack) //同步呼叫而不等待; 拋錯與拒絕皆隔離
        if (!st.ready) {
            //hello前收到資料片
            ackSafe({ ok: false, code: ERR.PROTOCOL_ERROR })
            if (st.alive) { //ack內同步結束連線者不另通報
                emitError(ERR.PROTOCOL_ERROR)
                dropConn(st, ERR.PROTOCOL_ERROR)
            }
            return
        }
        //meta(遠端輸入)只取一次快照, 組裝器與其後之關聯比對用同一份(取值器每次回不同值者不致使兩處各見一值)
        let sm = isPlainObj(meta) ? snapKeys(meta, ['id', 'seq', 'total']) : meta
        let r = st.asm.push(sm, payload)
        if (!r.ok) {
            ackSafe({ ok: false, code: r.code })
            if (r.violation) {
                st.viol.hit(r.code)
            }
            return
        }
        if (!r.done) {
            ackSafe({ ok: true })
            return
        }
        let env = decodeEnvelope(r.bytes)
        let mid = sm.id
        //封套id須與片段id相同(同一筆關聯id); cancel之封套id為其目標id, 不在此限
        if (env === null || (env.t !== 'cancel' && env.id !== mid)) {
            ackSafe({ ok: false, code: ERR.PROTOCOL_ERROR })
            st.viol.hit(ERR.PROTOCOL_ERROR)
            return
        }
        handleEnvelope(st, env, ackSafe)
    }

    //becomeReady, 握手通過: 送伺服端hello並發connChange; hello送出時同步失敗(對端不會收到)或其間同步結束者不公告
    //ready於送hello之前即設(對端可於其間同步送來資料片), greeted於送出之後才設(列入公告之條件); announced於公告時才設(見announce), 其前結束者不發connChange
    function becomeReady(st) {
        kit.clearT(st.helloTimer)
        st.helloTimer = null
        st.ready = true
        if (!sendControl(st.conn, { t: 'hello', ...hello() })) {
            dropConn(st, ERR.DISCONNECTED, true)
        }
        if (st.alive) {
            st.greeted = true
            announce()
        }
    }

    /**
     * 登錄一條傳輸連線, 回傳其處理器
     *
     * 未驗證模式(預設): 起hello計時(ackTimeoutMs), 收到合格之客戶端hello(onHello)後以checkConn({ apiType: 'connect', ... })驗證, 通過才送伺服端hello並發connChange; hello前收到資料片、hello逾時、版本不合者以對應之固定詞彙關閉連線
     * 已驗證模式(opt.verified為true): 傳輸於連線建立前已完成驗證, 直接送hello並發connChange; 其後之onHello為空操作, 不採用客戶端hello之chunkBytes: 對端之片長須由conn.peerChunkBytes給, 未給者取己方之chunkBytes, 對端之chunkBytes較小時送出之片會超過其上限而被拒收
     * connChange於送出伺服端hello之後發: hello送出時同步失敗, 或其間連線已結束、已停止者不發; 未以connChange公告過之連線結束時亦不發
     * connChange之清單只含伺服端hello已送出之連線: 送出某連線之hello期間, 他連線之變動所發者不含該連線, 由該連線自己之公告列入; 該期間已因他連線之變動而發過者, 其送出失敗或結束時再發一次(清單不含該連線)
     * 停止中(stopSessions後)則conn.close('disconnected by server')並回傳空處理器
     *
     * @memberof WConvercr
     * @function attach
     * @param {Object} conn 輸入傳輸連線物件(成員見createServerSession)
     * @param {Object} [opt] 輸入設定物件
     * @param {Boolean} [opt.verified=false] 輸入傳輸是否已完成連線驗證
     * @returns {Object} 回傳{ onHello(h), onChunk(meta, bytes, ack), onViolation(), onClose() }(onViolation計一次協定違規, 累計3次以'protocol error'結束連線); conn不合時同步拋錯invalid conn: ...; opt給了而非一般物件、或opt.verified給了而非布林(含讀取拋錯)時同步拋錯invalid opt: ...
     */
    function attach(conn, opt) {
        let noop = { onHello: () => {}, onChunk: () => {}, onViolation: () => {}, onClose: () => {} }
        if (!okConn(conn, ['sendChunk', 'sendControl', 'close'])) {
            throw new Error('invalid conn: must have sendChunk, sendControl and close functions')
        }
        let c = snapKeys(conn, ['id', 'address', 'query', 'headers', 'peerChunkBytes'])
        if (typeof c.id !== 'string' || c.id === '') {
            throw new Error('invalid conn.id: must be a non-empty string')
        }
        let verified = getOptReader('w-conver-core', opt).assertOpt().strictBol('verified', false) //true會略過握手驗證, 故給了而非布林者拋錯; 未給(undefined、null)為仍須驗證
        if (stopping) {
            closeConn(conn, ERR.DISCONNECTED_BY_SERVER)
            return noop
        }
        if (states.has(c.id)) {
            closeConn(conn, ERR.PROTOCOL_ERROR)
            return noop
        }
        let st = {
            conn,
            id: c.id,
            address: typeof c.address === 'string' ? c.address : '',
            query: c.query,
            headers: c.headers,
            peer: isChunkBytes(c.peerChunkBytes) ? c.peerChunkBytes : po.chunkBytes,
            asm: asm.open(c.id),
            viol: null,
            inflight: new Map(),
            sends: new Set(),
            replies: new Map(), //id -> 傳送中之回覆(供cancel停止)
            alive: true,
            ready: false, //已通過握手(可收送資料片)
            greeted: false, //伺服端hello已送出(可列入connChange之清單)
            announced: false, //就緒後已發過connChange(其結束時須再發一次)
            helloSeen: false,
            helloTimer: null,
        }
        st.viol = kit.makeViolator(() => {
            if (st.alive) {
                emitError(ERR.PROTOCOL_ERROR)
                dropConn(st, ERR.PROTOCOL_ERROR)
            }
        })
        states.set(c.id, st)

        if (verified) {
            becomeReady(st)
        }
        else {
            st.helloTimer = kit.setT(po.ackTimeoutMs, () => {
                st.helloTimer = null
                if (!st.alive || st.ready) {
                    return
                }
                if (trace) {
                    trace('hello-timeout', {})
                }
                if (st.alive) { //trace內同步結束連線者不另通報
                    emitError(ERR.PROTOCOL_ERROR)
                    dropConn(st, ERR.PROTOCOL_ERROR, true) //握手逾時: 已交給傳輸之位元組無從收回, 優先terminate(轉接層可映射為異常中斷, 使對端重連)
                }
            })
        }

        return {
            onHello: (h) => guard(st, () => {
                if (!st.alive || st.helloSeen || st.ready || stopping) {
                    return
                }
                st.helloSeen = true
                let bad = [] //讀取拋錯之鍵: 視為畸形(只看值會與未給之選用鍵混同)
                let s = isPlainObj(h) ? snapKeys(h, ['v', 'authorization', 'chunkBytes'], bad) : null
                if (s === null || bad.length > 0 || s.v !== PROTOCOL_VERSION || (s.chunkBytes !== undefined && !isChunkBytes(s.chunkBytes))) {
                    emitError(ERR.PROTOCOL_VERSION_MISMATCH)
                    dropConn(st, ERR.PROTOCOL_VERSION_MISMATCH)
                    return
                }
                if (s.chunkBytes !== undefined) {
                    st.peer = s.chunkBytes
                }
                checkConn({ apiType: 'connect', authorization: s.authorization, query: st.query, headers: st.headers, address: st.address })
                    .then((ok) => guard(st, () => {
                        if (!st.alive || stopping) {
                            //驗證結果晚於連線結束或停止: 丟棄(不送hello、不發事件)
                            if (trace) {
                                trace('verify-late', {})
                            }
                            return
                        }
                        if (!ok) {
                            dropConn(st, ERR.PERMISSION_DENIED)
                            return
                        }
                        becomeReady(st)
                    }))
            }),
            onChunk: (meta, payload, ack) => guard(st, () => {
                if (st.alive) {
                    handleChunk(st, meta, payload, ack)
                }
            }),
            onViolation: () => guard(st, () => {
                if (st.alive) {
                    st.viol.hit(ERR.PROTOCOL_ERROR)
                }
            }),
            onClose: () => guard(st, () => teardown(st)),
        }
    }

    //encodePush, 推送訊息之編碼與大小檢查; ended為推送對象是否已不在
    function encodePush(data, mode, ended) {
        let id = genID()
        let enc = encodeEnvelope({ t: 'push', id, mode, data })
        if (ended()) {
            return { err: ERR.DISCONNECTED } //編碼時執行使用端之toJSON與取值器, 其內可能已停止會期或結束連線: 先於資料之錯誤, 亦不發error
        }
        if (!enc.ok) {
            emitError(ERR.INVALID_OUTPUT)
            return { err: ERR.INVALID_OUTPUT }
        }
        if (enc.bytes.length > po.maxMessageBytes) {
            return { err: ERR.MESSAGE_TOO_LARGE }
        }
        return { id, bytes: enc.bytes }
    }

    //pushTarget, 推送給一個連線(外送則數達maxInflightPerConn者reject 'server busy')
    function pushOne(st, e, onAck) {
        if (st.sends.size >= po.maxInflightPerConn) {
            if (trace) {
                trace('over-budget', { scope: 'sends' })
            }
            return Promise.reject(ERR.SERVER_BUSY)
        }
        return sendOf(st, e.id, e.bytes, onAck).promise
    }

    /**
     * 對當下已通過握手之全部連線各送一次(資料只序列化一次)
     *
     * @memberof WConvercr
     * @function pushAll
     * @param {*} data 輸入資料(須可序列化)
     * @param {Function} [cbProgress] 輸入進度回調({ prog, p, m }), prog為0～100整數(依ack計)、p為已確認之位元組數(各連線合計)、m為'upload'
     * @returns {Promise} 回傳Promise, resolve{ total, ok, failed }(逾外送上限之連線計入failed); 停止中reject'disconnected'; 不可序列化reject'invalid output: must be serializable'; 過大reject'message too large'
     */
    function pushAll(data, cbProgress) {
        if (stopping) {
            return Promise.reject(ERR.DISCONNECTED)
        }
        let e = encodePush(data, 'broadcast', () => stopping)
        if (e.err) {
            return Promise.reject(e.err)
        }
        let sts = [...states.values()].filter((st) => st.alive && st.ready)
        let total = sts.length
        if (total === 0) {
            return Promise.resolve({ total: 0, ok: 0, failed: 0 })
        }
        let prog = kit.makeProgress(cbProgress)
        let all = e.bytes.length * total
        let sum = 0 //各連線已ack位元組之合計: 逐片累加增量, 不於每片重算全部連線
        let ps = sts.map((st) => {
            let acked = 0 //該連線已計入合計者
            return pushOne(st, e, (p) => {
                sum += p - acked
                acked = p
                if (prog) {
                    prog('upload', Math.floor(sum / all * 100), sum)
                }
            })
        })
        return Promise.allSettled(ps).then((rs) => {
            let ok = rs.filter((r) => r.status === 'fulfilled').length
            return { total, ok, failed: total - ok }
        })
    }

    /**
     * 對單一連線送出
     *
     * @memberof WConvercr
     * @function pushTo
     * @param {String} clientId 輸入連線id(connIds、connChange、execute之ctx.clientId)
     * @param {*} data 輸入資料(須可序列化)
     * @param {Function} [cbProgress] 輸入進度回調({ prog, p, m })
     * @returns {Promise} 回傳Promise, 全部片段ack即resolve undefined; 連線不存在、未通過握手、已斷或停止中reject'disconnected'; 逾外送上限reject'server busy'; 途中ack逾時reject'timeout'; 資料之錯誤同pushAll
     */
    function pushTo(clientId, data, cbProgress) {
        let st = typeof clientId === 'string' ? states.get(clientId) : undefined
        if (stopping || !st || !st.alive || !st.ready) {
            return Promise.reject(ERR.DISCONNECTED)
        }
        let e = encodePush(data, 'deliver', () => !st.alive) //停止會期者, 全部連線皆已結束
        if (e.err) {
            return Promise.reject(e.err)
        }
        let prog = kit.makeProgress(cbProgress)
        return pushOne(st, e, prog ? (p, total) => prog('upload', total > 0 ? Math.floor(p / total * 100) : 100, p) : null).then(() => undefined)
    }

    /**
     * 停止會期(冪等): 其後之attach被拒、checkConn一律false; 全部連線之組裝清空、外送以'disconnected'落定、inflight清空; 傳輸之拆除由轉接層負責
     *
     * @memberof WConvercr
     * @function stopSessions
     * @returns {undefined} 無回傳值
     */
    function stopSessions() {
        if (stopping) {
            return
        }
        stopping = true
        let n = 0
        for (let st of states.values()) {
            n += st.inflight.size + st.sends.size
        }
        if (trace) {
            trace('stop', { inflight: n })
        }
        for (let st of [...states.values()]) {
            teardown(st)
        }
    }

    /**
     * 供轉接層發事件(逐一隔離監聽者; 監聽者失敗時記診斷並發error('listener threw'), error事件之監聽者失敗不再發error)
     *
     * @memberof WConvercr
     * @function emit
     * @param {String} name 輸入事件名稱(非空字串)
     * @param {...*} args 輸入事件參數
     * @returns {undefined} 無回傳值
     */
    function emit(name, ...args) {
        if (typeof name !== 'string' || name === '') {
            throw new Error('invalid name: must be a non-empty string')
        }
        emitSafe(name, ...args)
    }

    return { admitConn, checkConn, hello, attach, pushAll, pushTo, connIds, stopSessions, emit }
}


export {
    createServerSession
}
