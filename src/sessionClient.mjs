import genID from 'wsemi/src/genID.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import isAbortSignal from 'wsemi/src/isAbortSignal.mjs'
import pm2resolve from 'wsemi/src/pm2resolve.mjs'
import { PROTOCOL_VERSION, ERR, isEndCode, ACK_CODES } from './protocol.mjs'
import { encodeEnvelope, decodeEnvelope, toU8, withAuthorization } from './envelope.mjs'
import { createAssembler } from './assembler.mjs'
import { createKit, okConn } from './_kit.mjs'
import { snapKeys, isChunkBytes, u8Len } from './_util.mjs'


/**
 * 建立客戶端會期層(與傳輸無關): 協定2之組裝、握手、呼叫(execute、push)、取消、逾時與違規處置; 傳輸之建立、重連與其hello之傳送由轉接層負責
 *
 * 轉接層以readSessionOpt(rd, 'client')取得po, 建evem實例wo(監聽者以wo.on掛載: 'serverPush'、'connOpen'、'connClose'、'connReconnect'、'error')
 *
 * conn(轉接層之傳輸物件)之成員:
 * - sendChunk(meta, bytes, ackCb): 送出一片; 回傳false表示無法送出(斷線), 回傳{ release() }者於該訊息之全部片段落定時呼叫release, 其他回傳值(undefined、true)表示已送出且無須釋放; 收到對端之ack時以ack物件呼叫ackCb
 * - close(reason)、terminate(reason, 選用): 關閉連線; terminate用於已交給傳輸之位元組無從收回時(ack逾時), 未提供則以close代之; reason恆為ERR_CODES之一
 *
 * 呼叫順序(每次傳輸連上): cs.onConnect(conn) → 轉接層送出客戶端hello(內容取cs.hello()與cs.getAuthorization()) → 收到伺服端hello時cs.onHello(h) → 每片呼叫cs.onChunk(meta, bytes, ack); 收到伺服端之'partial expired'控制訊息時cs.onPartialExpired(id); 傳輸層收到無法解成片段之訊框時cs.onViolation(計一次協定違規) → 傳輸中斷時cs.onDisconnect({ reason, code })
 * 連不上: 每一次建立傳輸失敗(連線被拒、逾時、對端以非成功之狀態碼回應、握手完成前中斷)時由轉接層呼叫cs.onConnectFail({ status, retry, getDetail })(已呼叫onConnect者先onDisconnect); 次數、期間與只通知一次之判定皆由核心負責
 * 另: 傳輸之重連成功時由轉接層呼叫cs.emit('connReconnect')(核心不發connReconnect, 只於收到hello時發connOpen; 兩者之先後不保證); 握手被伺服端拒絕時cs.onDenied(); 傳輸放棄重連時cs.shutdown('disconnected'); 使用端關閉時cs.close()
 *
 * 入站方法(onHello、onChunk、onPartialExpired、onViolation、onDisconnect)不辨識事件來自哪一條連線: 轉接層須丟棄舊連線之遲到事件(以連線物件或世代比對), 否則舊連線之事件會作用於新連線; 惟已無連線(已中斷或永久關閉)時遲到之片靜默丟棄
 * 握手期限: 核心於onConnect起算ackTimeoutMs, 逾時視同hello不合而永久關閉; 轉接層若自傳輸建立起另有握手期限(含升級前之階段), 且逾時須能重連, 應於其期限屆至時自行結束該傳輸並呼叫onDisconnect(核心之計時器隨之清除)
 *
 * 送出之內容: execute與push之輸入於呼叫當下即編碼, 返回後改動原物件不影響送出之內容; 不可序列化者當下即以'invalid input: must be serializable'拒收(未連線時亦同); 排隊期間保留編碼後之位元組而不保留原物件; 權杖仍於送出前才取得
 * 佇列政策: 等候hello之呼叫跨重連保留, 直到其自身之timeout、signal或永久關閉; 已送出任一片之呼叫(在途)於onDisconnect時以其code落定('disconnected'或'disconnected by server')
 * 永久關閉只有四條路徑: cs.shutdown(code)(含cs.close())、cs.onDenied()、協定版本不合、累計3次協定違規; onDisconnect恆為暫時中斷
 *
 * 全部計時器(hello逾時、閒置逾時、ack逾時、組裝逾時)經o.timer(未給用全域計時器), 其觸發皆可由trace觀察; 落定或關閉後不殘留計時器
 * 監聽者、getToken、cbProgress、onTrace、funLog與conn之成員拋錯或回傳被拒絕之Promise時皆被隔離, 不會成為uncaughtException或unhandled rejection
 *
 * trace事件(type: 欄位): 'protocol-violation': { code, count }、'over-budget': { scope }(客戶端之scope只有'conn'; 'total'、'inflight'與'sends'僅伺服端)、'partial-expired': { id }、'send-chunk'與'ack'與'ack-timeout': { id, seq }、'hello-timeout': {}、'token-late': {}、'execute-timeout': { id }、'connect-failed': { attempt, status }(見onConnectFail)
 *
 * @memberof WConvercr
 * @param {Object} o 輸入設定物件
 * @param {Object} o.po 輸入readSessionOpt(rd, 'client')之結果
 * @param {Object} o.wo 輸入wsemi evem所建之事件實例
 * @param {Function} [o.diag] 輸入wsemi getDiag所得之診斷函數, 未給則依po.logDetail與po.funLog建立
 * @param {Function} [o.trace] 輸入觀察通知函數(type, info), 未給則依po.onTrace建立
 * @param {Object} [o.timer] 輸入計時器{ setTimeout, clearTimeout }, 未給用全域
 * @returns {Object} 回傳{ hello, getAuthorization, onConnect, onHello, onChunk, onPartialExpired, onDisconnect, onConnectFail, onDenied, onViolation, shutdown, execute, push, close, emit }; o之鍵不合時同步拋錯invalid o.<鍵>: ...
 */
function createClientSession(o) {
    let kit = createKit(o, 'client')
    let { po, trace, diagAuth, emitSafeD, emitError, closeConn, setT, clearT } = kit

    //狀態
    let closedCode = null //非null代表永久關閉, 其後之呼叫以此值reject
    let conn = null //本次傳輸連線
    let hello = null //本次連線之伺服端hello
    let helloTimer = null
    let inConn = null //本次連線之接收組裝
    let calls = new Map() //id -> rec(execute與push)
    let waiters = new Set() //等待hello之呼叫
    let outs = new Set() //本次連線上之cancel外送(不屬任一呼叫, 連線結束時一併取消)
    let lastAuth = '' //最近一次取得之authorization, 列為診斷細節之秘密
    let authFailed = false //最近一次getAuthorization(握手之權杖)已失敗: 其後之shutdown、close以此為終態原因; 再次呼叫時清除
    let failCount = 0 //本段連不上期間之失敗次數: 自第一次失敗起算, 握手通過即歸零
    let authSeq = 0 //getAuthorization之呼叫序號: 重疊呼叫時較舊者之結果可晚到, 只有最近一次者可改authFailed

    //emitSafe, 通知型事件(connOpen、connClose、connReconnect、error、cs.emit所發者): 監聽者失敗之診斷細節另遮罩最近一次之權杖(與serverPush同等)
    function emitSafe(name, ...args) {
        emitSafeD(diagAuth(lastAuth), name, ...args)
    }

    //emitErrorAuth, 同emitError而診斷細節另遮罩最近一次之權杖
    function emitErrorAuth(msg, getDetail) {
        kit.callD(diagAuth(lastAuth), msg, undefined, getDetail, 'error')
        emitSafe('error', msg)
    }

    //failPermanent, 以固定詞彙永久關閉並發error: 先記下終態原因再通知觀察者(error監聽者同步呼叫cs.close()者不致改寫原因)
    //已永久關閉者(首個原因為準)無作用: 不重發error、不改原因, error監聽者內再呼叫者(onDenied、違規累計)亦不遞迴
    function failPermanent(code) {
        if (closedCode !== null) {
            return
        }
        closedCode = code
        emitError(code)
        shutdown(code)
    }

    //viol, 協定違規計數: 累計3次永久關閉
    let viol = kit.makeViolator(() => failPermanent(ERR.PROTOCOL_ERROR))

    //resetConn, 本次連線之狀態清空
    function resetConn() {
        hello = null
        viol.reset()
        clearT(helloTimer)
        helloTimer = null
        if (inConn !== null) {
            inConn.clear()
            inConn = null
        }
        for (let h of [...outs]) {
            h.cancel(ERR.DISCONNECTED)
        }
        outs.clear()
    }

    /**
     * 永久關閉(冪等; 首個code為準): 在途、排隊與等待hello之呼叫全以code落定, 現有連線以conn.close(code)關閉並發connClose
     * 握手之權杖取得失敗(getAuthorization已reject)後才呼叫者, 該失敗為首個原因, 以'getToken failed'落定而不論所給之code(含error監聽者內呼叫cs.close()); 轉接層再次呼叫getAuthorization者不在此限; execute、push逐則取權杖之失敗只落定該呼叫, 不是會期之終態原因
     *
     * @memberof WConvercr
     * @function shutdown
     * @param {String} code 輸入關閉原因(須屬ERR_CODES且不為'can not connect', 否則以'disconnected'代)
     * @returns {undefined} 無回傳值
     */
    function shutdown(code) {
        if (closedCode === null) {
            let c = authFailed ? ERR.GET_TOKEN_FAILED : code //已發生之首個原因
            closedCode = isEndCode(c) ? c : ERR.DISCONNECTED
        }
        let cn = conn
        conn = null
        resetConn()
        for (let rec of [...calls.values()]) {
            rec.settle(false, closedCode)
        }
        if (cn !== null) {
            closeConn(cn, closedCode)
            emitSafe('connClose', closedCode)
        }
    }

    function protocolMismatch() {
        failPermanent(ERR.PROTOCOL_VERSION_MISMATCH)
    }

    //detach, 現行連線之狀態結束(只改狀態, 不呼叫conn之成員與監聽者): 已送出任一片者(在途)以code落定, 等待hello者保留至下次連線
    function detach(code) {
        conn = null
        resetConn()
        for (let rec of [...calls.values()]) {
            if (rec.isSent()) {
                rec.settle(false, code)
            }
        }
    }

    //disconnectCore, 本次連線中斷(暫時): 先結束連線狀態, 再呼叫外部函數(kill為true者強制中斷傳輸、發事件)——外部函數內同步連上之新連線因而不受影響
    function disconnectCore(reason, code, kill) {
        if (conn === null) {
            return
        }
        if (closedCode !== null) {
            //已永久關閉而連線尚未收尾(failPermanent於發error期間, 監聽者同步使轉接層呼叫onDisconnect, 或ack逾時): 改走永久關閉之收尾(以終態原因close, 不另terminate),
            //全部呼叫以終態原因落定、connClose之原因為終態原因且恰一次(其後failPermanent之shutdown因已無連線而不重複)
            shutdown(closedCode)
            return
        }
        let cn = conn
        detach(code)
        if (kill) {
            closeConn(cn, reason, true)
        }
        if (code === ERR.DISCONNECTED_BY_SERVER) {
            emitError(ERR.DISCONNECTED_BY_SERVER)
        }
        emitSafe('connClose', reason)
    }

    //lostConn, 本端中斷該連線(ack逾時): 通知傳輸強制中斷, 並視同傳輸已中斷
    function lostConn(cn, reason) {
        if (conn === cn) {
            disconnectCore(reason, ERR.DISCONNECTED, true)
        }
    }

    //guard, 內部處理之非預期例外不外洩至轉接層: 記診斷並中斷本次連線
    function guard(fn) {
        try {
            fn()
        }
        catch (err) {
            kit.callD(kit.diag, 'internal error', undefined, () => err, 'error')
            if (conn !== null) {
                lostConn(conn, ERR.PROTOCOL_ERROR)
            }
        }
    }

    //startOut, 對現行連線送出一則訊息之全部片段; ack逾時者中斷該連線
    //register(h)於送第一片之前呼叫(控制物件先登記再送): 送第一片時(conn.sendChunk、trace)同步重入之落定、取消、結束連線取消得到該外送; unregister(h)於落定當下呼叫
    function startOut(id, bytes, alive, onAck, register, unregister) {
        let cn = conn
        return kit.startSend({
            conn: cn,
            alive: () => conn === cn && hello !== null && alive(),
            id,
            bytes,
            chunkBytes: Math.min(po.chunkBytes, hello.chunkBytes),
            onAck,
            onTimeout: () => lostConn(cn, ERR.TIMEOUT),
            register,
            unregister,
        })
    }

    //sendCancel, 通知伺服器丟棄該id(不等待結果)
    function sendCancel(targetId) {
        if (conn === null || hello === null) {
            return
        }
        let enc = encodeEnvelope({ t: 'cancel', id: targetId })
        if (!enc.ok) {
            return
        }
        //連線結束(斷線、永久關閉、換連線)時於resetConn取消, 不殘留ack計時器; 先於第一片登記, sendChunk內同步結束連線者亦取消得到
        startOut(genID(), enc.bytes, () => true, null, (h) => outs.add(h), (h) => outs.delete(h))
    }

    //waitHello, 回傳{ promise, cancel }: 呼叫落定(中止、逾時)時以cancel移除其等待者(不留至hello或關閉)
    function waitHello() {
        if (hello !== null) {
            return { promise: Promise.resolve(), cancel: () => {} }
        }
        let w = null
        let promise = new Promise((resolve) => {
            w = resolve
            waiters.add(w)
        })
        return {
            promise,
            cancel: () => {
                if (waiters.delete(w)) {
                    w()
                }
            },
        }
    }

    //readAuthorization, 取權杖並組authorization; 拒絕值可為undefined, 以旗標判
    function readAuthorization() {
        return Promise.resolve()
            .then(() => po.getToken())
            .then((tk) => {
                let authorization = `${po.tokenType} ${typeof tk === 'string' ? tk : ''}`
                lastAuth = authorization
                return { failed: false, authorization }
            }, (err) => ({ failed: true, err }))
    }

    //readSignal, ropt.signal: 未給可, 給了須為AbortSignal
    function readSignal(ropt) {
        if (ropt === undefined || ropt === null) {
            return { ok: true, signal: null }
        }
        let s
        try {
            s = ropt.signal
        }
        catch (err) {
            return { ok: false }
        }
        if (s === undefined || s === null) {
            return { ok: true, signal: null }
        }
        if (!isAbortSignal(s)) {
            return { ok: false }
        }
        return { ok: true, signal: s }
    }

    //call, execute與push之共用流程
    //輸入於呼叫當下即編碼: 呼叫返回後改動原物件不影響送出之內容, 不可序列化者當下即拒收(不待連線)
    function call(kind, buildEnv, cbProgress, ropt) {
        return new Promise((resolve, reject) => {
            let sg = readSignal(ropt)
            if (!sg.ok) {
                emitError(ERR.INVALID_SIGNAL)
                reject(ERR.INVALID_SIGNAL)
                return
            }
            let signal = sg.signal

            //refused, 已中止或已永久關閉者以其原因落定
            let refused = () => {
                if (signal !== null && signal.aborted) {
                    reject(signal.reason)
                    return true
                }
                if (closedCode !== null) {
                    reject(closedCode)
                    return true
                }
                return false
            }
            if (refused()) {
                return
            }

            //權杖於送出前才取得: 先以最近一次之權杖編碼, 屆時權杖不同者才換掉(見drive)
            let id = genID()
            let encAuth = lastAuth
            let enc = encodeEnvelope(buildEnv(id, encAuth))
            if (refused()) {
                return //編碼時執行使用端之取值器與toJSON, 其內可同步中止或關閉: 以現行狀態為準
            }
            if (!enc.ok) {
                reject(ERR.INVALID_INPUT)
                return
            }
            let bytes = enc.bytes
            buildEnv = null //已編碼: 不再持有使用端之輸入(排隊期間只留編碼後之位元組)

            let done = false
            let idle = null
            let sender = null
            let sent = false
            let authorization = null //本呼叫所用之權杖(每呼叫只取一次, 見drive)
            let prog = kit.makeProgress(cbProgress, () => diagAuth(authorization, lastAuth)) //cbProgress失敗之診斷細節: 遮罩本呼叫之權杖與最近一次之權杖(兩者於權杖輪換後不同)
            let onAbort = null
            let wh = null

            let rec = {
                kind,
                recvBytes: 0,
                isSent: () => sent,
                settle: (ok, v) => {
                    if (done) {
                        return
                    }
                    done = true
                    calls.delete(id)
                    if (wh !== null) {
                        wh.cancel()
                    }
                    if (inConn !== null && inConn.has(id)) {
                        inConn.drop(id) //組裝中之回覆片段丟棄(其後之片回拒收碼、不計違規)
                    }
                    clearT(idle)
                    idle = null
                    if (signal !== null && onAbort !== null) {
                        try {
                            signal.removeEventListener('abort', onAbort)
                        }
                        catch (err) {}
                    }
                    if (sender !== null) {
                        sender.cancel('done')
                    }
                    if (ok) {
                        resolve(v)
                    }
                    else {
                        reject(v)
                    }
                },
                activity: () => {
                    if (done || po.timeout <= 0) {
                        return
                    }
                    clearT(idle)
                    idle = setT(po.timeout, () => {
                        idle = null
                        if (done) {
                            return
                        }
                        let wasSent = sent
                        rec.settle(false, ERR.TIMEOUT) //先提交本地終態, 再通知觀察者與伺服端(trace與cancel之送出可同步重入, 不得使已逾時之呼叫被同步交付之回覆蓋過)
                        if (trace) {
                            trace('execute-timeout', { id })
                        }
                        if (wasSent) {
                            sendCancel(id)
                        }
                    })
                },
                progress: (seq, total, p) => {
                    if (prog) {
                        prog('download', Math.floor(seq / total * 100), p)
                    }
                },
            }
            calls.set(id, rec)
            rec.activity()

            if (signal !== null) {
                onAbort = () => {
                    let wasSent = sent
                    rec.settle(false, signal.reason) //先提交本地終態, 再通知伺服端(同上)
                    if (wasSent) {
                        sendCancel(id)
                    }
                }
                try {
                    signal.addEventListener('abort', onAbort, { once: true })
                }
                catch (err) {
                    rec.settle(false, ERR.INVALID_SIGNAL) //無法監聽中止者同無效之signal
                    emitError(ERR.INVALID_SIGNAL)
                    return
                }
                if (done) {
                    return //addEventListener內同步關閉或中止者已落定, 不進入等候(尚未收到hello時, 其等候者於關閉後無人移除)
                }
            }

            //drive, 等hello → 取權杖(每呼叫只取一次) → 權杖與編碼時不同者換掉 → 送出; 等候期間連線中斷者續等下一次連線之hello(排隊政策)
            let drive = async() => {
                for (;;) {
                    wh = waitHello()
                    await wh.promise
                    if (done) {
                        return
                    }
                    if (authorization === null) {
                        let r = await readAuthorization()
                        if (done) {
                            return
                        }
                        if (r.failed) {
                            rec.settle(false, ERR.GET_TOKEN_FAILED) //先落定再通知: error監聽者內同步關閉者不改寫本呼叫之原因
                            emitErrorAuth(ERR.GET_TOKEN_FAILED, () => r.err)
                            return
                        }
                        authorization = r.authorization
                        if (authorization !== encAuth) {
                            let enc2 = withAuthorization(bytes, authorization)
                            if (!enc2.ok) {
                                rec.settle(false, ERR.INVALID_INPUT)
                                return
                            }
                            bytes = enc2.bytes
                        }
                    }
                    if (hello === null) {
                        continue
                    }
                    if (bytes.length > hello.maxMessageBytes) {
                        rec.settle(false, ERR.MESSAGE_TOO_LARGE)
                        return
                    }
                    sent = true
                    //sender於送第一片之前指派(register): sendChunk之內同步落定該呼叫者(settle)取消得到, 不殘留ack計時器
                    sender = startOut(id, bytes, () => !done, (p, total) => {
                        rec.activity()
                        if (prog) {
                            prog('upload', Math.floor(p / total * 100), p)
                        }
                    }, (h) => {
                        sender = h
                    })
                    sender.promise.then(() => {
                        if (kind === 'push') {
                            rec.settle(true, undefined)
                        }
                    }, (code) => {
                        if (code !== 'done') {
                            rec.settle(false, code)
                        }
                    })
                    return
                }
            }
            drive().catch(() => rec.settle(false, ERR.DISCONNECTED))
        })
    }

    /**
     * 組客戶端hello之內容(轉接層於傳輸連上後送出; authorization另以getAuthorization取得)
     *
     * @memberof WConvercr
     * @function hello
     * @returns {Object} 回傳{ v, chunkBytes }
     */
    function helloInfo() {
        return { v: PROTOCOL_VERSION, chunkBytes: po.chunkBytes }
    }

    /**
     * 取得authorization字串(`${tokenType} ${token}`): 呼叫po.getToken, 其回傳非字串者以空字串組之
     * 失敗時本函數不關閉會期(由轉接層決定重試或cs.shutdown), 惟其後(含error監聽者內)之關閉以'getToken failed'為終態原因, 直到再次呼叫本函數; 重疊呼叫者以最近一次之結果為準; 較舊者晚到之失敗, 與會期永久關閉後才到之失敗, 只reject並發trace('token-late'), 不發error亦不影響終態原因
     *
     * @memberof WConvercr
     * @function getAuthorization
     * @returns {Promise} 回傳Promise, resolve authorization字串; getToken拋錯或reject時reject'getToken failed'並發error('getToken failed')(晚到者除外, 見上)
     */
    function getAuthorization() {
        authFailed = false
        authSeq += 1
        let seq = authSeq
        return readAuthorization().then((r) => {
            if (r.failed) {
                if (seq !== authSeq || closedCode !== null) { //已由較新之一次取代, 或會期已永久關閉: 不影響現行之握手與終態, 不以error通知
                    if (trace) {
                        trace('token-late', {})
                    }
                    return Promise.reject(ERR.GET_TOKEN_FAILED)
                }
                authFailed = true //先記下原因再通知
                emitErrorAuth(ERR.GET_TOKEN_FAILED, () => r.err)
                return Promise.reject(ERR.GET_TOKEN_FAILED)
            }
            return r.authorization
        })
    }

    /**
     * 傳輸連上時呼叫: 清本次連線狀態並起hello計時(ackTimeoutMs, 逾時視同hello不合而永久關閉); 已永久關閉者以固定詞彙關閉該連線
     * 先前之連線未通報中斷即再呼叫者: 先前之連線視為中斷(在途呼叫以'disconnected'落定), 新連線就位後才發connClose, 故監聽者內呼叫close()或再次onConnect者作用於新連線
     *
     * @memberof WConvercr
     * @function onConnect
     * @param {Object} c 輸入傳輸連線物件(成員見createClientSession)
     * @returns {undefined} 無回傳值; c不合時同步拋錯invalid conn: ...
     */
    function onConnect(c) {
        if (!okConn(c, ['sendChunk', 'close'])) {
            throw new Error('invalid conn: must have sendChunk and close functions')
        }
        if (closedCode !== null) {
            closeConn(c, closedCode)
            return
        }
        let replaced = conn !== null //先前之連線未通報中斷: 視為已中斷
        detach(ERR.DISCONNECTED)
        conn = c
        let due = () => conn === c && hello === null && closedCode === null
        helloTimer = setT(po.ackTimeoutMs, () => {
            helloTimer = null
            if (!due()) {
                return
            }
            if (trace) {
                trace('hello-timeout', {})
            }
            if (due()) { //trace內同步換連線或關閉者不作用於現行連線
                protocolMismatch()
            }
        })
        if (replaced) {
            emitSafe('connClose', ERR.DISCONNECTED) //新連線已就位才通知: 監聽者內同步關閉或再連上者作用於現行連線, 不被後續步驟蓋過
        }
    }

    /**
     * 收到伺服端hello時呼叫: 合法者建組裝槽、喚醒等待hello之呼叫並發connOpen; 不合(非物件、v不是2、chunkBytes超出16384～1048576、maxMessageBytes小於chunkBytes)者發error('protocol version mismatch')並永久關閉
     *
     * @memberof WConvercr
     * @function onHello
     * @param {Object} h 輸入伺服端hello({ v, chunkBytes, maxMessageBytes })
     * @returns {Boolean} 回傳本次呼叫是否使連線通過握手(重複之hello、不合者、已中斷或已永久關閉者為false)
     */
    function onHello(h) {
        if (conn === null || hello !== null || closedCode !== null) {
            return false
        }
        let s = isPlainObj(h) ? snapKeys(h, ['v', 'chunkBytes', 'maxMessageBytes']) : null
        let ok = s !== null && s.v === PROTOCOL_VERSION && isChunkBytes(s.chunkBytes) &&
            Number.isSafeInteger(s.maxMessageBytes) && s.maxMessageBytes >= s.chunkBytes
        if (!ok) {
            protocolMismatch()
            return false
        }
        clearT(helloTimer)
        helloTimer = null
        failCount = 0
        hello = { chunkBytes: s.chunkBytes, maxMessageBytes: s.maxMessageBytes }
        let asm = createAssembler({
            chunkBytes: po.chunkBytes,
            maxMessageBytes: po.maxMessageBytes,
            maxPendingPerConn: po.maxPendingPerConn,
            maxPendingBytesPerConn: po.maxPendingBytesPerConn,
            partialTtlMs: po.partialTtlMs,
            timer: kit.timer,
            onExpire: (k, id) => {
                let rec = calls.get(id)
                if (rec && rec.kind === 'execute') { //伺服端送來之片段只能是execute之回覆; push之落定只看自身之ack與伺服端之通知
                    rec.settle(false, ERR.PARTIAL_EXPIRED)
                }
            },
            trace,
        })
        inConn = asm.open('server')
        for (let w of [...waiters]) {
            w()
        }
        waiters.clear()
        emitSafe('connOpen')
        return true
    }

    //handleChunk
    function handleChunk(meta, payload, ack) {
        if (conn === null) {
            return //連線已結束(斷線或永久關閉)後之遲到片: 靜默丟棄(不回ack、不計違規、不發事件)
        }
        let cn = conn
        let hit = (code) => {
            if (conn === cn) { //違規皆於回ack後才計: ack為外部函數, 其內同步換連線者不計入新連線
                viol.hit(code)
            }
        }
        if (typeof ack !== 'function') {
            hit(ERR.PROTOCOL_ERROR) //每片須帶ack(與伺服端同)
            return
        }
        let ackSafe = pm2resolve(ack) //同步呼叫而不等待; 拋錯與拒絕皆隔離
        if (inConn === null) {
            ackSafe({ ok: false, code: ERR.PROTOCOL_ERROR })
            hit(ERR.PROTOCOL_ERROR)
            return
        }
        //meta(遠端輸入)只取一次快照, 組裝器與其後之關聯比對用同一份(取值器每次回不同值者不致使兩處各見一值)
        let plainMeta = isPlainObj(meta)
        let m = plainMeta ? snapKeys(meta, ['id', 'seq', 'total']) : {}
        let r = inConn.push(plainMeta ? m : meta, payload)
        if (!r.ok) {
            ackSafe({ ok: false, code: r.code })
            //回覆被拒收(過大、超量、畸形)者回覆不會送達: 該execute以拒收碼落定(不等閒置逾時)
            let rec0 = typeof m.id === 'string' ? calls.get(m.id) : undefined
            if (rec0 && rec0.kind === 'execute') {
                rec0.settle(false, r.code)
            }
            //伺服端不知客戶端之maxMessageBytes, 回覆過大屬容量差異而非協定違規
            if (r.violation && r.code !== ERR.MESSAGE_TOO_LARGE) {
                hit(r.code)
            }
            return
        }
        //回覆片段: 閒置計時重設、下載進度(末片於封套解碼成功後才報)
        let rec = calls.get(m.id)
        let isExec = rec !== undefined && rec.kind === 'execute'
        if (isExec) {
            let pu8 = toU8(payload)
            let pn = pu8 === null ? 0 : u8Len(pu8) //已收片之長度取組裝器驗證之同一個內部長度(不重讀可被覆寫之byteLength)
            rec.recvBytes += pn > 0 ? pn : 0
            rec.activity()
        }
        if (!r.done) {
            if (isExec) {
                rec.progress(m.seq + 1, m.total, rec.recvBytes)
            }
            ackSafe({ ok: true })
            return
        }
        let env = decodeEnvelope(r.bytes)
        //伺服端只送res、push、err, 且封套id須與片段id相同(同一筆關聯id); 不合者先回拒絕再記違規
        //另: 片段id為進行中execute之id者(其回覆之關聯id)只可為res、err; push之id由伺服端自產、不會等於用戶端之呼叫id,
        //故此處之push為協定違規(否則伺服端反覆送出可每則皆重設該呼叫之閒置計時而使其永不落定)
        if (env === null || (env.t !== 'res' && env.t !== 'push' && env.t !== 'err') || env.id !== m.id || (isExec && env.t === 'push')) {
            ackSafe({ ok: false, code: ERR.PROTOCOL_ERROR })
            if (isExec) {
                rec.settle(false, ERR.PROTOCOL_ERROR)
            }
            hit(ERR.PROTOCOL_ERROR)
            return
        }
        if (isExec) {
            rec.progress(m.seq + 1, m.total, rec.recvBytes)
        }
        ackSafe({ ok: true })
        if (env.t === 'res' || env.t === 'err') {
            let rc = calls.get(env.id)
            if (!rc || rc.kind !== 'execute') {
                return //未知id之回覆: 靜默丟棄(非違規)
            }
            if (env.t === 'err') {
                rc.settle(false, ACK_CODES.indexOf(env.code) >= 0 ? env.code : ERR.PROTOCOL_ERROR)
            }
            else if (env.state === 'success') {
                rc.settle(true, env.output)
            }
            else if (env.state === 'error') {
                rc.settle(false, env.msg)
            }
            else {
                rc.settle(false, ERR.PROTOCOL_ERROR)
                hit(ERR.PROTOCOL_ERROR)
            }
            return
        }
        let mode = env.mode === 'broadcast' || env.mode === 'deliver' ? env.mode : 'deliver'
        emitSafeD(diagAuth(lastAuth), 'serverPush', env.data, Object.freeze({ mode }))
    }

    /**
     * 收到伺服端之資料片時呼叫(每片須帶ack函數, 否則計違規)
     *
     * 已連線而未收hello者回ack'protocol error'並計違規(已無連線者之遲到片靜默丟棄); 組裝拒絕者回拒收碼, 若該id為進行中之execute即以該碼落定(超量'message too large'不計違規); 完成後依封套分派: res(success以output resolve, error以伺服端之msg reject)、err(以其碼reject, 不在ACK_CODES者為'protocol error')、push(發serverPush(data, { mode })); 片段id為進行中之execute之id者, 其完整訊息只收res與err(封套id須同片段id), 其餘(含封套種類為push者)回ack'protocol error'、計一次違規並以'protocol error'落定該呼叫(不發serverPush; 否則伺服端可反覆送此類訊息使該呼叫之閒置逾時永不屆至)
     *
     * @memberof WConvercr
     * @function onChunk
     * @param {Object} meta 輸入片標頭{ id, seq, total }
     * @param {Uint8Array|ArrayBuffer} payload 輸入片內容
     * @param {Function} ack 輸入ack函數, 以{ ok, code }呼叫
     * @returns {undefined} 無回傳值
     */
    function onChunk(meta, payload, ack) {
        guard(() => handleChunk(meta, payload, ack))
    }

    /**
     * 收到伺服端之'partial expired'控制訊息時呼叫: 該id之呼叫以'partial expired'落定
     *
     * @memberof WConvercr
     * @function onPartialExpired
     * @param {String} id 輸入訊息id
     * @returns {undefined} 無回傳值
     */
    function onPartialExpired(id) {
        let rec = typeof id === 'string' ? calls.get(id) : undefined
        if (rec) {
            rec.settle(false, ERR.PARTIAL_EXPIRED)
        }
    }

    /**
     * 傳輸中斷時呼叫(恆為暫時中斷): 本次連線狀態清空, 在途呼叫(已送出任一片者)以code落定, 等待hello者保留至下次連線; 發connClose(reason); 已永久關閉而連線尚未收尾者(如於error事件之監聽者內同步呼叫)改走永久關閉之收尾: 全部呼叫以終態原因落定, connClose之原因為終態原因
     *
     * @memberof WConvercr
     * @function onDisconnect
     * @param {Object} info 輸入{ reason, code }: code為'disconnected by server'(伺服端主動斷線, 另發error)或其他值(視為'disconnected'); reason限ERR_CODES之一(不含'can not connect'), 其餘取code
     * @returns {undefined} 無回傳值
     */
    function onDisconnect(info) {
        let s = isPlainObj(info) ? snapKeys(info, ['reason', 'code']) : {}
        let code = s.code === ERR.DISCONNECTED_BY_SERVER ? ERR.DISCONNECTED_BY_SERVER : ERR.DISCONNECTED
        let reason = isEndCode(s.reason) ? s.reason : code
        disconnectCore(reason, code)
    }

    /**
     * 一次建立傳輸失敗時呼叫(連線被拒、逾時、對端以非成功之狀態碼回應、握手完成前中斷): 發trace('connect-failed', { attempt, status }); 每一段連不上之期間之第一次失敗另發error('can not connect')(先診斷後事件)
     *
     * 期間自第一次失敗起算, 至握手通過(onHello收到合格之hello)為止; attempt為該期間之第幾次失敗(1起). 該詞只作error事件之值: 等候中之呼叫不因此落定, 仍依佇列政策等待
     * 已呼叫onConnect者先呼叫onDisconnect再呼叫本函數; 已有確定原因而永久關閉者無作用(不計次、不通知). 不會再重試者給retry為false: 只發觀察事件, 其後由轉接層以shutdown永久關閉並發其現行之通知
     * 通知之途中(trace、診斷、error監聽者)同步關閉者, 其後之通知不再發出; 轉接層於本函數返回後須以現行狀態決定是否排定重連
     *
     * @memberof WConvercr
     * @function onConnectFail
     * @param {Object} [info] 輸入{ status, retry, getDetail }
     * @param {Integer} [info.status] 輸入對端回應之HTTP狀態碼(100～599之整數), 其他值視為取不到(觀察事件無此鍵)
     * @param {Boolean} [info.retry] 輸入是否會再重試, 只有false代表不會
     * @param {Function} [info.getDetail] 輸入取得原錯誤之函數, 其值只進診斷之遮罩細節
     * @returns {undefined} 無回傳值
     */
    function onConnectFail(info) {
        if (closedCode !== null) {
            return
        }
        let s = isPlainObj(info) ? snapKeys(info, ['status', 'retry', 'getDetail']) : {}
        failCount += 1
        let attempt = failCount
        if (trace) {
            trace('connect-failed', Number.isInteger(s.status) && s.status >= 100 && s.status <= 599 ? { attempt, status: s.status } : { attempt })
        }
        if (attempt > 1 || s.retry === false || closedCode !== null) {
            return
        }
        kit.callD(diagAuth(lastAuth), ERR.CAN_NOT_CONNECT, undefined, typeof s.getDetail === 'function' ? s.getDetail : undefined, 'error')
        if (closedCode === null) { //診斷輸出內同步關閉者不再發事件
            emitSafe('error', ERR.CAN_NOT_CONNECT)
        }
    }

    /**
     * 握手被伺服端拒絕時呼叫: 發error('permission denied')並永久關閉(全部呼叫與其後之呼叫以'permission denied'落定); 已永久關閉者(含cs.close()之後)無作用: 不重發error、不改終態原因
     *
     * @memberof WConvercr
     * @function onDenied
     * @returns {undefined} 無回傳值
     */
    function onDenied() {
        failPermanent(ERR.PERMISSION_DENIED)
    }

    /**
     * 傳輸層收到無法解成片段之訊框(如文字訊框、長度不合之二進位框)時呼叫: 計一次協定違規, 累計3次發error('protocol error')並永久關閉; 未連線(含已斷線)或已永久關閉者無作用
     *
     * @memberof WConvercr
     * @function onViolation
     * @returns {undefined} 無回傳值
     */
    function onViolation() {
        guard(() => {
            if (conn !== null && closedCode === null) {
                viol.hit(ERR.PROTOCOL_ERROR)
            }
        })
    }

    /**
     * 執行伺服端函數
     *
     * @memberof WConvercr
     * @function execute
     * @param {String} func 輸入函數名稱(非空字串)
     * @param {*} [input] 輸入資料(須可序列化), 於呼叫當下即編碼: 返回後改動原物件不影響送出之內容, 不可序列化者當下即拒收
     * @param {Function} [cbProgress] 輸入進度回調({ prog, p, m }), prog為0～100整數、p為已確認之位元組數、m為'upload'或'download'
     * @param {Object} [ropt] 輸入設定物件
     * @param {AbortSignal} [ropt.signal] 輸入中止訊號
     * @returns {Promise} 回傳Promise, resolve伺服端pm.resolve之值(0、false、''、null原值, undefined為undefined, NaN為null); reject固定詞彙(ERR_CODES)、伺服端pm.reject之值(經遮罩)或signal.reason
     */
    function execute(func, input, cbProgress, ropt) {
        if (typeof func !== 'string' || func === '') {
            return Promise.reject(ERR.INVALID_FUNC)
        }
        return call('execute', (id, authorization) => ({ t: 'req', id, func, input, authorization }), cbProgress, ropt)
    }

    /**
     * 送資料給伺服端(伺服端以clientPush事件接收, 不自動轉送給其他客戶端)
     *
     * @memberof WConvercr
     * @function push
     * @param {*} data 輸入資料(須可序列化), 於呼叫當下即編碼: 返回後改動原物件不影響送出之內容, 不可序列化者當下即拒收
     * @param {Function} [cbProgress] 輸入進度回調({ prog, p, m })
     * @param {Object} [ropt] 輸入設定物件
     * @param {String} [ropt.mode='deliver'] 輸入語意標記'broadcast'或'deliver'(其他值或讀取拋錯視為'deliver')
     * @param {AbortSignal} [ropt.signal] 輸入中止訊號
     * @returns {Promise} 回傳Promise, 全部片段經伺服端確認即resolve undefined; reject固定詞彙或signal.reason
     */
    function push(data, cbProgress, ropt) {
        let mode = 'deliver'
        try {
            let m = ropt ? ropt.mode : undefined //只讀一次
            if (m === 'broadcast' || m === 'deliver') {
                mode = m
            }
        }
        catch (err) {}
        return call('push', (id, authorization) => ({ t: 'push', id, mode, data, authorization }), cbProgress, ropt)
    }

    /**
     * 關閉(恆resolve): 永久關閉為'closed', 不再重連; 排隊與在途呼叫以'closed'落定; 永久關閉以首個原因為準(先前已因他因永久關閉者不改寫, 呼叫以該首個原因落定); 其後之呼叫: func無效者reject引數錯誤、signal無效或已中止者reject其錯誤或signal.reason, 其餘reject永久關閉之原因(通常'closed')
     *
     * @memberof WConvercr
     * @function close
     * @returns {Promise} 回傳Promise, 恆resolve undefined
     */
    function close() {
        shutdown(ERR.CLOSED)
        return Promise.resolve()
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

    return {
        hello: helloInfo,
        getAuthorization,
        onConnect,
        onHello,
        onChunk,
        onPartialExpired,
        onDisconnect,
        onConnectFail,
        onDenied,
        onViolation,
        shutdown,
        execute,
        push,
        close,
        emit,
    }
}


export {
    createClientSession
}
