import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import { RE_ID, MIN_CHUNK_BYTES, ERR } from './protocol.mjs'
import { toU8 } from './envelope.mjs'
import { maxChunks } from './chunks.mjs'
import { isPosInt, isTimerMs, pickTimer, snapKeys, u8Len, safeTrace } from './_util.mjs'


//REFUSED_FOLLOW, 已拒收訊息之後續片不計違規之片數上限(=window之上限16); REFUSED_KEEP, 每連線記住之已拒收id數上限
let REFUSED_FOLLOW = 16
let REFUSED_KEEP = 64


/**
 * 建立組裝器(收端; 每個伺服器或客戶端實例一個, 其下每連線一個Map, 兩端共用)
 * 數值參數只收原始number(不收數字字串); maxPendingBytesTotal未給或不合者為不限(readSessionOpt恆給有限值)
 *
 * 依序檢查每個片段, 不合即丟棄該訊息(含其已收之片段)並回傳拒絕, push永不拋錯(meta、酬載之讀取拋錯視為畸形):
 * 1. meta須為一般物件; id須為字串且符合RE_ID(以Map存放, 與原型鏈無關); seq、total須為安全整數, 1 ≤ total ≤ ceil(maxMessageBytes / min(chunkBytes, MIN_CHUNK_BYTES))(送端以兩端較小之片長切片, 故以協定最小片長計; 否則'message too large'); seq須等於下一個應收序號(拒重複、亂序、缺片); 同一id之total與首片一致
 * 2. 酬載須為Uint8Array/ArrayBuffer/Buffer, 長度1～chunkBytes, 累計不超過maxMessageBytes; 非末片(seq < total - 1)之長度須 ≥ min(chunkBytes, MIN_CHUNK_BYTES)(送端之非末片恆為兩端chunkBytes之較小者, 與第1點之片數上限共用同一個最小片長; 否則'protocol error', 計違規), 末片(及單片訊息)不限
 * 3. 上限(只對多片訊息; 單片訊息即收即交, 不進入組裝中): 本連線組裝中之訊息數 ≤ maxPendingPerConn、位元組和 ≤ maxPendingBytesPerConn、全部連線位元組和 ≤ maxPendingBytesTotal, 超過回'too many pending'或'server busy'(violation為false, 不計違規)
 * 4. 首片起算partialTtlMs未組完即丟棄, 並呼叫opt.onExpire(connKey, id)與trace('partial-expired')
 *
 * 已拒收訊息之後續片: 送端於收到拒絕前已在視窗內送出者(至多16片, 與原片數相同、seq < total、本連線無此id之組裝項), 回原碼且不計違規(先於酬載檢查); 每連線至多記64筆, 逾者去最舊
 *
 * @memberof WConvercr
 * @param {Object} opt 輸入設定物件(不合時同步拋錯invalid opt.<鍵>: ...)
 * @param {Integer} opt.chunkBytes 輸入每片位元組上限(正安全整數)
 * @param {Integer} opt.maxMessageBytes 輸入單一訊息位元組上限(正安全整數)
 * @param {Integer} opt.maxPendingPerConn 輸入每連線組裝中訊息數上限(正安全整數)
 * @param {Integer} opt.maxPendingBytesPerConn 輸入每連線組裝中位元組上限(正安全整數)
 * @param {Integer} [opt.maxPendingBytesTotal=Infinity] 輸入全部連線組裝中位元組上限, 未給或不合為不限
 * @param {Integer} opt.partialTtlMs 輸入未組完訊息之存活毫秒數(1～2147483647)
 * @param {Object} [opt.timer] 輸入計時器{ setTimeout, clearTimeout }, 未給或不合時用全域計時器
 * @param {Function} [opt.onExpire] 輸入逾時丟棄之通知函數(connKey, id), 拋錯被隔離
 * @param {Function} [opt.trace] 輸入觀察通知函數(type, info)(wsemi getTrace所得), type為'over-budget'、'partial-expired', 非函數視為未給, 拋錯與回傳之拒絕被隔離(逾時之丟棄與onExpire通知照常進行)
 * @returns {Object} 回傳組裝器{ open(connKey), size(), bytes(), connCount() }; open回傳連線槽{ push(meta, payload), drop(id), clear(), size(), bytes(), has(id) }
 */
function createAssembler(opt) {
    if (!isPlainObj(opt)) {
        throw new Error('invalid opt: must be a readable object')
    }
    let o = snapKeys(opt, ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'maxPendingBytesTotal', 'partialTtlMs', 'timer', 'onExpire', 'trace'])
    for (let k of ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn']) {
        if (!isPosInt(o[k])) {
            throw new Error(`invalid opt.${k}: must be a positive integer`)
        }
    }
    if (!isTimerMs(o.partialTtlMs)) {
        throw new Error('invalid opt.partialTtlMs: must be an integer of milliseconds from 1 to 2147483647')
    }
    let chunkBytes = o.chunkBytes
    let maxMessageBytes = o.maxMessageBytes
    //minChunk, 協定之最小片長(兩端chunkBytes之下限; 低階入口之chunkBytes更小者取之): 片數上限與非末片之長度下限共用此值——
    //送端之非末片恆為兩端chunkBytes之較小者(≥ minChunk), 故片數 ≤ ceil(maxMessageBytes / minChunk), 且每個已收之非末片 ≥ minChunk,
    //每連線可留之片段物件數 ≤ min(floor(maxPendingBytesPerConn / minChunk), maxPendingPerConn * (maxTotal - 1)); 否則少量位元組即可使連線留下大量物件
    let minChunk = Math.min(chunkBytes, MIN_CHUNK_BYTES)
    let maxTotal = maxChunks(maxMessageBytes, minChunk)
    let maxPendingPerConn = o.maxPendingPerConn
    let maxPendingBytesPerConn = o.maxPendingBytesPerConn
    let maxPendingBytesTotal = isPosInt(o.maxPendingBytesTotal) ? o.maxPendingBytesTotal : Infinity
    let partialTtlMs = o.partialTtlMs
    let timer = pickTimer(o.timer)
    let onExpire = typeof o.onExpire === 'function' ? o.onExpire : () => {}
    let trace = safeTrace(o.trace) //觀察通知之拋錯與拒絕被隔離(不影響組裝狀態與逾時通知)

    let conns = new Set()
    let totalBytes = 0

    function open(connKey) {
        let map = new Map() //id -> { total, next, parts, bytes, t }
        let connBytes = 0
        let closed = false

        //refused, 已拒收、丟棄或逾時之訊息id -> { code, total, left }: 送端於收到拒絕前已在視窗內送出之後續片(至多REFUSED_FOLLOW片)
        //回同一碼且不計違規(否則一次拒收即因後續片連鎖累計違規而斷線); 只認total與原片數相同且seq < total者(畸形之後續片照常檢查); 至多記REFUSED_KEEP個, 逾者去最舊
        let refused = new Map()
        function markRefused(id, code, total) {
            if (typeof id !== 'string') {
                return
            }
            refused.delete(id)
            refused.set(id, { code, total: Number.isSafeInteger(total) && total >= 1 ? total : null, left: REFUSED_FOLLOW })
            if (refused.size > REFUSED_KEEP) {
                refused.delete(refused.keys().next().value)
            }
        }

        function dropEntry(id) {
            let e = map.get(id)
            if (e === undefined) {
                return
            }
            if (e.t !== null) {
                timer.clearTimeout(e.t)
            }
            map.delete(id)
            connBytes -= e.bytes
            totalBytes -= e.bytes
        }

        function reject(id, code, violation, total) {
            if (typeof id === 'string') {
                let e = map.get(id)
                dropEntry(id)
                markRefused(id, code, e !== undefined ? e.total : total)
            }
            return { ok: false, code, violation }
        }

        function push(meta, payload) {
            if (closed) {
                return { ok: false, code: ERR.PROTOCOL_ERROR, violation: false }
            }

            //meta(遠端輸入: 取快照, 讀取拋錯視為畸形)
            if (!isPlainObj(meta)) {
                return reject(null, ERR.PROTOCOL_ERROR, true)
            }
            let { id, seq, total } = snapKeys(meta, ['id', 'seq', 'total'])
            if (typeof id !== 'string' || !RE_ID.test(id)) {
                return reject(null, ERR.PROTOCOL_ERROR, true)
            }
            let rj = (code, violation) => reject(id, code, violation, total)

            //已拒收訊息之後續片(與原片數相同且seq < total): 回原碼、不計違規、不另記
            if (!map.has(id) && Number.isSafeInteger(seq) && seq > 0) {
                let rf = refused.get(id)
                if (rf !== undefined && rf.total !== null && total === rf.total && seq < total) {
                    rf.left -= 1
                    if (rf.left <= 0) {
                        refused.delete(id)
                    }
                    return { ok: false, code: rf.code, violation: false }
                }
            }

            if (!Number.isSafeInteger(seq) || !Number.isSafeInteger(total)) {
                return rj(ERR.PROTOCOL_ERROR, true)
            }
            if (total < 1) {
                return rj(ERR.PROTOCOL_ERROR, true)
            }
            if (total > maxTotal) {
                return rj(ERR.MESSAGE_TOO_LARGE, true)
            }
            if (seq < 0 || seq >= total) {
                return rj(ERR.PROTOCOL_ERROR, true)
            }

            //payload
            let u8 = toU8(payload)
            let n = u8 === null ? -1 : u8Len(u8) //自有屬性length與內部長度不一致(偽造之存取器)或讀取拋錯者視為畸形, 以免帳目與實際複製之位元組數不符
            if (n < 1 || n > chunkBytes) {
                return rj(ERR.PROTOCOL_ERROR, true)
            }
            if (seq < total - 1 && n < minChunk) {
                return rj(ERR.PROTOCOL_ERROR, true) //非末片短於協定之最小片長(送端之非末片恆為兩端片長之較小者): 末片不限
            }

            //entry
            let e = map.get(id)
            if (e === undefined) {
                if (seq !== 0) {
                    return rj(ERR.PROTOCOL_ERROR, true) //缺片或亂序(首片須為0)
                }
                if (total > 1 && map.size >= maxPendingPerConn) { //單片訊息不進入組裝中(不受組裝中上限約束)
                    if (trace) {
                        trace('over-budget', { scope: 'conn' })
                    }
                    return rj(ERR.TOO_MANY_PENDING, false)
                }
            }
            else {
                if (total !== e.total) {
                    return rj(ERR.PROTOCOL_ERROR, true)
                }
                if (seq !== e.next) {
                    return rj(ERR.PROTOCOL_ERROR, true) //重複、亂序或缺片
                }
            }

            //bytes
            let curBytes = e === undefined ? 0 : e.bytes
            if (curBytes + n > maxMessageBytes) {
                return rj(ERR.MESSAGE_TOO_LARGE, true)
            }
            if (total > 1 && connBytes + n > maxPendingBytesPerConn) {
                if (trace) {
                    trace('over-budget', { scope: 'conn' })
                }
                return rj(ERR.TOO_MANY_PENDING, false)
            }
            if (total > 1 && totalBytes + n > maxPendingBytesTotal) {
                if (trace) {
                    trace('over-budget', { scope: 'total' })
                }
                return rj(ERR.SERVER_BUSY, false)
            }

            //首片已收: 同id重新開始者不再視為已拒收
            if (e === undefined) {
                refused.delete(id)
            }

            //single
            if (total === 1) {
                return { ok: true, done: true, bytes: new Uint8Array(u8) }
            }

            //save
            if (e === undefined) {
                e = { total, next: 0, parts: [], bytes: 0, t: null }
                map.set(id, e)
                e.t = timer.setTimeout(() => {
                    e.t = null
                    if (map.get(id) !== e) {
                        return
                    }
                    dropEntry(id)
                    markRefused(id, ERR.PARTIAL_EXPIRED, e.total)
                    if (trace) {
                        trace('partial-expired', { id })
                    }
                    try {
                        let r = onExpire(connKey, id)
                        if (r && typeof r.then === 'function') {
                            r.then(null, () => {})
                        }
                    }
                    catch (err) {}
                }, partialTtlMs)
            }
            e.parts.push(new Uint8Array(u8)) //複製, 不持有傳輸層之緩衝
            e.next += 1
            e.bytes += n
            connBytes += n
            totalBytes += n

            //done
            if (e.next === e.total) {
                let all = new Uint8Array(e.bytes)
                let off = 0
                for (let p of e.parts) {
                    all.set(p, off)
                    off += p.length
                }
                dropEntry(id)
                return { ok: true, done: true, bytes: all }
            }
            return { ok: true, done: false }
        }

        function drop(id) {
            let e = map.get(id)
            if (e !== undefined) {
                dropEntry(id)
                markRefused(id, ERR.PROTOCOL_ERROR, e.total) //送端取消: 其視窗內之後續片不計違規
            }
        }

        function clear() {
            for (let id of [...map.keys()]) {
                dropEntry(id)
            }
            refused.clear()
            closed = true
            conns.delete(conn)
        }

        let conn = {
            push,
            drop,
            clear,
            size: () => map.size,
            bytes: () => connBytes,
            has: (id) => map.has(id),
        }
        conns.add(conn)
        return conn
    }

    return {
        open,
        size: () => {
            let n = 0
            for (let c of conns) {
                n += c.size()
            }
            return n
        },
        bytes: () => totalBytes,
        connCount: () => conns.size,
    }
}


export {
    createAssembler
}
