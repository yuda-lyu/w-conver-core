import isu8arr from 'wsemi/src/isu8arr.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import isCallbackFun from 'wsemi/src/isCallbackFun.mjs'
import { RE_ID, ACK_CODES, ERR } from './protocol.mjs'
import { isPosInt, isTimerMs, pickTimer, snapKeys, safeTrace, muteThen } from './_util.mjs'


/**
 * 位元組依chunkBytes切片(回傳子視圖, 不複製)
 * 數值參數只收原始number之安全整數(不收數字字串; 協定原語, 數值來自readSessionOpt已轉換之po)
 *
 * @memberof WConvercr
 * @param {Uint8Array} bytes 輸入位元組, 非Uint8Array時同步拋錯
 * @param {Integer} chunkBytes 輸入每片位元組數(正安全整數), 不合時同步拋錯
 * @returns {Array} 回傳Uint8Array陣列, bytes長度為0時回傳[]
 */
function splitBytes(bytes, chunkBytes) {
    if (!isu8arr(bytes)) {
        throw new Error('invalid bytes: must be a Uint8Array')
    }
    if (!isPosInt(chunkBytes)) {
        throw new Error('invalid chunkBytes: must be a positive integer')
    }
    let rs = []
    for (let i = 0; i < bytes.length; i += chunkBytes) {
        rs.push(bytes.subarray(i, Math.min(i + chunkBytes, bytes.length)))
    }
    return rs
}


/**
 * 單一訊息之片數上限: ceil(maxMessageBytes / chunkBytes)(以除法計, 不以乘法, 避免溢位)
 * 數值參數只收原始number之安全整數(不收數字字串)
 *
 * @memberof WConvercr
 * @param {Integer} maxMessageBytes 輸入訊息位元組上限(正安全整數), 不合時同步拋錯
 * @param {Integer} chunkBytes 輸入每片位元組數(正安全整數), 不合時同步拋錯
 * @returns {Integer} 回傳片數上限
 */
function maxChunks(maxMessageBytes, chunkBytes) {
    if (!isPosInt(maxMessageBytes)) {
        throw new Error('invalid maxMessageBytes: must be a positive integer')
    }
    if (!isPosInt(chunkBytes)) {
        throw new Error('invalid chunkBytes: must be a positive integer')
    }
    return Math.ceil(maxMessageBytes / chunkBytes)
}


/**
 * 以視窗送出一則訊息之全部片段(送端): 同時未ack之片數 ≤ window, 每片以自有計時器等ackTimeoutMs, 全部片段ack即resolve
 * 數值參數只收原始number(不收數字字串)
 *
 * promise之reject值為固定詞彙或呼叫端給之值: 'timeout'(某片ackTimeoutMs內無ack)、'disconnected'(emit回傳false或拋錯)、ack所帶之代碼(須為{ ok: false, code }且code屬ACK_CODES; 其餘含ok為其他型別、ACK_CODES以外或ack畸形者為'protocol error')、
 * 'protocol error'(bytes長度為0)、cancel(code)之code(原樣); 只認第一次落定, 其後之ack與逾時忽略; 落定即清除全部計時器並釋放訊息位元組
 *
 * emit於其內同步呼叫ack者, 該ack立即處理(可續送下一片或直接落定), 其後emit才回false或拋錯者不再生效; emit回非布林(如undefined)視為已送出, 只有=== false為失敗; emit回傳之Promise被拒絕者、回傳值於讀取或呼叫then時拋錯者皆隔離(不成為未處理之rejection, 亦不視為失敗)
 *
 * @memberof WConvercr
 * @param {Object} opt 輸入設定物件
 * @param {String} opt.id 輸入訊息id(符合RE_ID)
 * @param {Uint8Array} opt.bytes 輸入訊息位元組
 * @param {Integer} opt.chunkBytes 輸入每片位元組數(正安全整數)
 * @param {Integer} opt.window 輸入同時未ack之片數上限(正安全整數)
 * @param {Integer} opt.ackTimeoutMs 輸入每片ack逾時毫秒數(1～2147483647)
 * @param {Function} opt.emit 輸入送出函數(meta, chunk, ackCb), meta為{ id, seq, total }, 回傳false代表連線已斷
 * @param {Function} [opt.onAck] 輸入每片ack之通知函數(ackedBytes, totalBytes), 拋錯與回傳之拒絕被隔離
 * @param {Object} [opt.timer] 輸入計時器{ setTimeout, clearTimeout }, 未給或不合時用全域計時器
 * @param {Function} [opt.trace] 輸入觀察通知函數(type, info)(wsemi getTrace所得), type為'send-chunk'、'ack'、'ack-timeout', 非函數視為未給, 拋錯與回傳之拒絕被隔離(不影響落定與計時器之清除)
 * @returns {Object} 回傳{ promise, cancel(code), isSettled() }; opt不合時同步拋錯invalid opt.<鍵>: ...
 */
function sendChunks(opt) {
    let h = prepareSend(opt)
    h.start()
    return { promise: h.promise, cancel: h.cancel, isSettled: h.isSettled }
}


/**
 * 同sendChunks之驗證與建立, 但不送出任何片段(內部使用, 不匯出於入口): 回傳{ promise, cancel(code), isSettled(), start() }, 呼叫start()才送出第一片(冪等; start之前已cancel者不送出)
 *
 * 供會期層先登記控制物件、再送第一片: 送第一片時(emit、trace)同步重入之呼叫者所見之登記簿已含該外送, 重入之取消、結束連線與名額判定皆作用得到
 *
 * @param {Object} opt 輸入設定物件(同sendChunks)
 * @param {Function} [onSettled] 輸入落定時同步呼叫之函數(供會期層於落定當下自登記簿移除; promise之處理器晚一個微任務, 其間登記簿會多計已落定者)
 * @returns {Object} 回傳{ promise, cancel(code), isSettled(), start() }; opt不合時同步拋錯invalid opt.<鍵>: ...
 */
function prepareSend(opt, onSettled) {
    if (!isPlainObj(opt)) {
        throw new Error('invalid opt: must be a readable object')
    }
    let o = snapKeys(opt, ['id', 'bytes', 'chunkBytes', 'window', 'ackTimeoutMs', 'emit', 'onAck', 'timer', 'trace'])
    if (typeof o.id !== 'string' || !RE_ID.test(o.id)) {
        throw new Error(`invalid opt.id: must be a string of 1 to 64 letters, digits, '_' or '-'`)
    }
    if (!isu8arr(o.bytes)) {
        throw new Error('invalid opt.bytes: must be a Uint8Array')
    }
    if (!isPosInt(o.chunkBytes)) {
        throw new Error('invalid opt.chunkBytes: must be a positive integer')
    }
    if (!isPosInt(o.window)) {
        throw new Error('invalid opt.window: must be a positive integer')
    }
    if (!isTimerMs(o.ackTimeoutMs)) {
        throw new Error('invalid opt.ackTimeoutMs: must be an integer of milliseconds from 1 to 2147483647')
    }
    if (!isCallbackFun(o.emit)) {
        throw new Error('invalid opt.emit: must be a function')
    }

    let id = o.id
    let bytes = o.bytes
    let c = o.chunkBytes
    let n = bytes.length
    let total = Math.ceil(n / c)
    let win = o.window
    let ackTimeoutMs = o.ackTimeoutMs
    let emit = o.emit
    let onAck = isCallbackFun(o.onAck) ? o.onAck : null
    let timer = pickTimer(o.timer)
    let trace = safeTrace(o.trace) //觀察通知之拋錯與拒絕被隔離(不影響落定與計時器之清除)

    let next = 0
    let inflight = 0
    let acked = 0
    let ackedBytes = 0
    let settled = false
    let pumping = false
    let timers = new Map() //seq -> t
    let res
    let rej
    let promise = new Promise((resolve, reject) => {
        res = resolve
        rej = reject
    })
    promise.catch(() => {}) //呼叫端不接rejection者亦不成為未處理之rejection(接了者各自處理)

    //lenOf, 第seq片之長度(不持有切片, 以算式取得)
    function lenOf(seq) {
        return Math.min(c, n - seq * c)
    }

    function finish(ok, v) {
        if (settled) {
            return
        }
        settled = true
        for (let t of timers.values()) {
            timer.clearTimeout(t)
        }
        timers.clear()
        bytes = null //傳輸層可能於斷線前仍持有未回之ack回呼(其閉包含本函數之環境), 落定即釋放訊息位元組
        if (onSettled) {
            onSettled()
        }
        if (ok) {
            res(v)
        }
        else {
            rej(v)
        }
    }

    function onAckOf(seq, r) {
        if (settled || !timers.has(seq)) {
            return
        }

        //先取快照(ack來自傳輸層, 物件之getter拋錯者視為畸形)
        let aok
        let code
        let plain = isPlainObj(r)
        if (plain) {
            try {
                aok = r.ok
                code = r.code
            }
            catch (err) {
                plain = false
            }
        }

        timer.clearTimeout(timers.get(seq))
        timers.delete(seq)
        inflight -= 1
        if (!plain || aok !== true) {
            //只有ok === false且code屬ACK_CODES者為合法拒絕, 其餘(含ok為其他型別)皆為畸形ack
            finish(false, plain && aok === false && ACK_CODES.indexOf(code) >= 0 ? code : ERR.PROTOCOL_ERROR)
            return
        }
        acked += 1
        ackedBytes += lenOf(seq)
        if (trace) {
            trace('ack', { id, seq })
        }
        if (onAck !== null && !settled) { //trace內同步取消者不再通知進度
            try {
                let r2 = onAck(ackedBytes, n)
                if (r2 && typeof r2.then === 'function') {
                    r2.then(null, () => {})
                }
            }
            catch (err) {}
        }
        if (acked === total) {
            finish(true, { total, bytes: n })
            return
        }
        pump()
    }

    //pump, 補滿視窗; pumping旗標使emit內同步ack引起之重入改由外層迴圈續送(不以遞迴, 大訊息配同步ack時不致堆疊溢位)
    function pump() {
        if (pumping) {
            return
        }
        pumping = true
        try {
            while (!settled && inflight < win && next < total) {
                let seq = next
                next += 1
                inflight += 1
                let t = timer.setTimeout(() => {
                    if (settled) {
                        return
                    }
                    timers.delete(seq)
                    if (trace) {
                        trace('ack-timeout', { id, seq })
                    }
                    finish(false, ERR.TIMEOUT)
                }, ackTimeoutMs)
                timers.set(seq, t)
                let called = false
                let b
                try {
                    b = emit({ id, seq, total }, bytes.subarray(seq * c, seq * c + lenOf(seq)), (r) => {
                        if (called) {
                            return
                        }
                        called = true
                        onAckOf(seq, r)
                    })
                }
                catch (err) {
                    b = false
                }
                muteThen(b) //emit回傳之Promise被拒絕、讀取或呼叫then時拋錯者皆隔離(失敗只以同步之false表示)
                if (b === false) {
                    finish(false, ERR.DISCONNECTED)
                    return
                }
                if (trace) {
                    trace('send-chunk', { id, seq })
                }
            }
        }
        finally {
            pumping = false
        }
    }

    let started = false

    //start, 送出第一片(冪等); 已落定者(start之前已cancel)不送出
    function start() {
        if (started) {
            return
        }
        started = true
        if (settled) {
            return
        }
        if (total === 0) {
            finish(false, ERR.PROTOCOL_ERROR)
        }
        else {
            pump()
        }
    }

    return {
        promise,
        cancel: (code) => finish(false, code),
        isSettled: () => settled,
        start,
    }
}


export {
    splitBytes,
    maxChunks,
    sendChunks,
    prepareSend
}
