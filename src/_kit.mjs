import evEmit from 'wsemi/src/evEmit.mjs'
import getTrace from 'wsemi/src/getTrace.mjs'
import getDiag from 'wsemi/src/getDiag.mjs'
import isCallbackFun from 'wsemi/src/isCallbackFun.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import { ERR, ERR_CODES } from './protocol.mjs'
import { prepareSend } from './chunks.mjs'
import { authSecrets } from './authSecrets.mjs'
import { pickTimer, isPosInt, isTimerMs, isChunkBytes, snapKeys, muteThen, safeTrace, TIMER_MAX } from './_util.mjs'


//兩端會期層共用之內部工具(不對外匯出): 事件隔離與通報、診斷、進度包裝、違規計數、外送(含release與逾時之處置)、計時器


//MAX_VIOLATIONS, 單一連線之協定違規上限
const MAX_VIOLATIONS = 3


//PO_KEYS
const PO_POS = ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'window']
const PO_MS = ['ackTimeoutMs', 'partialTtlMs']


//chkPo, o.po是否為readSessionOpt(rd, side)之結果形狀(只查會期層會用到之鍵)
function chkPo(po, side) {
    if (!isPlainObj(po)) {
        return false
    }
    for (let k of PO_POS) {
        if (!isPosInt(po[k])) {
            return false
        }
    }
    if (!isChunkBytes(po.chunkBytes) || po.maxMessageBytes < po.chunkBytes) {
        return false
    }
    for (let k of PO_MS) {
        if (!isTimerMs(po[k])) {
            return false
        }
    }
    if (side === 'server') {
        return isPosInt(po.maxPendingBytesTotal) && isPosInt(po.maxInflightPerConn) &&
            (po.verifyConn === null || typeof po.verifyConn === 'function') &&
            typeof po.verifyDenyAll === 'boolean' && Array.isArray(po.errs)
    }
    return Number.isSafeInteger(po.timeout) && po.timeout >= 0 && po.timeout <= TIMER_MAX &&
        typeof po.getToken === 'function' && typeof po.tokenType === 'string'
}


//okConn, 傳輸轉接物件之必要成員
function okConn(conn, need) {
    if (conn === null || typeof conn !== 'object') {
        return false
    }
    for (let k of need) {
        if (typeof conn[k] !== 'function') {
            return false
        }
    }
    return true
}


/**
 * 建立兩端會期層共用之工具組(內部使用)
 *
 * @param {Object} o 輸入設定物件(createServerSession、createClientSession之o)
 * @param {String} side 輸入端別'server'或'client'
 * @returns {Object} 回傳工具組
 */
function createKit(o, side) {
    if (!isPlainObj(o)) {
        throw new Error('invalid o: must be a plain object')
    }
    let bad = [] //讀取拋錯之鍵: 選用之diag、trace、timer屬給了而無效(只看值會與未給混同), 拋既有之錯誤
    let r = snapKeys(o, ['po', 'wo', 'diag', 'trace', 'timer'], bad)
    if (!chkPo(r.po, side)) {
        throw new Error(`invalid o.po: must be the result of readSessionOpt(rd, '${side}')`)
    }
    //快照: 建構後呼叫端改動原物件不影響本會期; errs(伺服端建構期訊息)另複製並凍結(淺拷貝仍共用呼叫端之陣列)
    let snap = { ...r.po }
    if (Array.isArray(snap.errs)) {
        snap.errs = Object.freeze([...snap.errs])
    }
    let po = Object.freeze(snap)
    let wo = r.wo
    if (wo === null || typeof wo !== 'object' || typeof wo.emit !== 'function' || typeof wo.on !== 'function' || typeof wo.listenerCount !== 'function') {
        throw new Error('invalid o.wo: must be an evem instance')
    }
    let given = (k) => bad.includes(k) || (r[k] !== undefined && r[k] !== null)
    let diag = r.diag
    if (!given('diag')) {
        diag = getDiag({ logDetail: po.logDetail, funLog: po.funLog }, { safeKeys: ['apiType', 'code', 'count'] })
    }
    else if (typeof diag !== 'function') {
        throw new Error('invalid o.diag: must be a function')
    }
    let trace = null
    if (!given('trace')) {
        trace = getTrace({ onTrace: po.onTrace })
    }
    else if (typeof r.trace === 'function') {
        trace = safeTrace(r.trace)
    }
    else {
        throw new Error('invalid o.trace: must be a function')
    }
    if (given('timer') && pickTimer(r.timer) !== r.timer) {
        throw new Error('invalid o.timer: must have setTimeout and clearTimeout functions')
    }
    let timer = pickTimer(r.timer)

    //callD, 診斷輸出(其拋錯不外洩)
    function callD(d, label, safe, getDetail, level) {
        try {
            d(label, safe, getDetail, level)
        }
        catch (err) {}
    }

    //diagAuth, 另以所給之各authorization(權杖)為秘密之diag(使用方之拋錯訊息含裸權杖時於細節亦遮罩); 可給多個(如該呼叫自己之權杖與最近一次之權杖)
    function diagAuth(...auths) {
        let ss = [...new Set(auths.flatMap((a) => authSecrets(a)))]
        if (ss.length > 0 && typeof diag.with === 'function') {
            try {
                return diag.with({ values: ss })
            }
            catch (err) {}
        }
        return diag
    }

    //emitSafeD, 通知型事件: 逐一呼叫監聽者並各自隔離(同步拋錯與回傳之Promise拒絕皆不外洩); d為記錄監聽者失敗之diag(細節為該錯誤本身, 其遮罩由d決定)
    //error事件之監聽者失敗只隔離不記錄(防遞迴)
    function emitSafeD(d, name, ...args) {
        evEmit(wo, name, args, {
            funError: (err) => {
                if (name !== 'error') {
                    callD(d, ERR.LISTENER_THREW, { code: name }, () => err, 'error')
                    emitSafeD(diag, 'error', ERR.LISTENER_THREW)
                }
            },
        })
    }

    function emitSafe(name, ...args) {
        emitSafeD(diag, name, ...args)
    }

    //emitError, error事件之msg一律為固定詞彙(不含遠端原值)
    function emitError(msg, getDetail) {
        callD(diag, msg, undefined, getDetail, 'error')
        emitSafe('error', msg)
    }

    //makeProgress, cbProgress({ prog, p, m })之包裝: 同m不倒退, 拋錯與拒絕只記一次診斷(細節為該錯誤本身)、不中斷; 非可用回呼回傳null
    //getD(選用)回傳記錄該診斷之diag(如另以該連線之權杖為秘密者, 與execute路徑同等之遮罩); 未給用預設diag
    function makeProgress(cb, getD) {
        if (!isCallbackFun(cb)) {
            return null
        }
        let warned = false
        let last = { upload: -1, download: -1 }
        return (m, prog, p) => {
            if (prog < last[m]) {
                return
            }
            last[m] = prog
            let warn = (err) => {
                if (!warned) {
                    warned = true
                    let d = diag
                    if (typeof getD === 'function') {
                        try {
                            d = getD()
                        }
                        catch (err2) {}
                    }
                    callD(d, 'cbProgress threw', undefined, () => err, 'warn')
                }
            }
            try {
                let v = cb({ prog, p, m })
                if (v && typeof v.then === 'function') {
                    v.then(null, warn) //非同步回呼之reject亦隔離(不成為未處理之rejection)
                }
            }
            catch (err) {
                warn(err)
            }
        }
    }

    //makeViolator, 協定違規計數: 累計達MAX_VIOLATIONS呼叫onLimit
    function makeViolator(onLimit) {
        let n = 0
        return {
            hit: (code) => {
                n += 1
                if (trace) {
                    trace('protocol-violation', { code, count: n })
                }
                if (n >= MAX_VIOLATIONS) {
                    onLimit()
                }
            },
            reset: () => {
                n = 0
            },
        }
    }

    //takeHandle, conn.sendChunk之回傳(非false)取其release函數; 回傳之Promise之拒絕隔離
    function takeHandle(v) {
        if (v === null || (typeof v !== 'object' && typeof v !== 'function')) {
            return null
        }
        let rel = null
        try {
            if (typeof v.release === 'function') {
                rel = () => muteThen(v.release()) //非同步release被拒絕者隔離
            }
        }
        catch (err) {}
        muteThen(v)
        return rel
    }

    /**
     * 外送一則訊息之全部片段: 以conn.sendChunk送出; 落定時呼叫各片所回之release; 回傳控制物件
     *
     * 控制物件先交給x.register(h)登記(呼叫端之登記簿: 名額、取消對象、連線結束時之取消清單), 登記後才送出第一片:
     * 送第一片時(conn.sendChunk、trace)同步重入者所見之登記簿已含該外送(不超過名額、取消與結束連線取消得到), 呼叫端不必於送出後補查補取消
     * 落定當下即同步呼叫x.unregister(h)自登記簿移除: 登記簿只含未落定者, 同步獲ack後隨即再送者不被已落定者占去名額
     *
     * ack逾時(promise以'timeout'拒絕)者, 於呼叫端之落定處理器之後(微任務)再呼叫x.onTimeout(使該呼叫先以'timeout'落定, 再處置連線)
     *
     * @param {Object} x 輸入{ conn, alive, id, bytes, chunkBytes, onAck, onTimeout, register, unregister }
     * @returns {Object} 回傳{ promise, cancel(code), isSettled() }
     */
    function startSend(x) {
        let rels = []
        let settled = false
        let ctl = null
        let h = prepareSend({
            id: x.id,
            bytes: x.bytes,
            chunkBytes: x.chunkBytes,
            window: po.window,
            ackTimeoutMs: po.ackTimeoutMs,
            emit: (meta, chunk, ack) => {
                if (!x.alive()) {
                    return false
                }
                let v = x.conn.sendChunk(meta, chunk, ack)
                if (v === false) {
                    return false
                }
                let rel = takeHandle(v)
                if (rel !== null) {
                    if (settled) {
                        try {
                            rel()
                        }
                        catch (err) {}
                    }
                    else {
                        rels.push(rel)
                    }
                }
                return true
            },
            onAck: x.onAck,
            timer,
            trace,
        }, () => {
            if (typeof x.unregister === 'function') {
                x.unregister(ctl)
            }
        })
        let fin = (code) => {
            settled = true
            for (let rel of rels) {
                try {
                    rel()
                }
                catch (err) {}
            }
            rels.length = 0
            if (code === ERR.TIMEOUT && typeof x.onTimeout === 'function') {
                queueMicrotask(x.onTimeout)
            }
        }
        h.promise.then(() => fin(null), fin)
        ctl = { promise: h.promise, cancel: h.cancel, isSettled: h.isSettled }
        if (typeof x.register === 'function') {
            x.register(ctl) //先登記
        }
        h.start() //再送第一片
        return ctl
    }

    //closeConn, 呼叫conn.close(reason)或conn.terminate(reason); reason限固定詞彙表(其餘以'disconnected'); 拋錯與拒絕不外洩
    //hard為true而terminate不可用(未提供、非函數、讀取拋錯)者改用close
    function closeConn(conn, reason, hard) {
        let rs = ERR_CODES.indexOf(reason) >= 0 ? reason : ERR.DISCONNECTED
        let fn = null
        if (hard === true) {
            try {
                let t = conn.terminate
                if (typeof t === 'function') {
                    fn = t
                }
            }
            catch (err) {}
        }
        try {
            let v = fn !== null ? Reflect.apply(fn, conn, [rs]) : conn.close(rs)
            if (v && typeof v.catch === 'function') {
                v.catch(() => {})
            }
        }
        catch (err) {}
    }

    //sendControl, 呼叫conn.sendControl(obj); 拋錯與拒絕不外洩; 其本身同步拋錯者回傳false(控制訊息未送出), 其餘true(回傳值之讀取拋錯不算未送出)
    function sendControl(conn, obj) {
        let v
        try {
            v = conn.sendControl(obj)
        }
        catch (err) {
            return false
        }
        muteThen(v)
        return true
    }

    //setT, clearT, 一律經注入之計時器
    function setT(ms, fn) {
        return timer.setTimeout(fn, ms)
    }

    function clearT(t) {
        try {
            timer.clearTimeout(t)
        }
        catch (err) {}
    }

    return {
        po,
        wo,
        diag,
        trace,
        timer,
        diagAuth,
        callD,
        emitSafe,
        emitSafeD,
        emitError,
        makeProgress,
        makeViolator,
        startSend,
        closeConn,
        sendControl,
        setT,
        clearT,
    }
}


export {
    createKit,
    okConn
}
