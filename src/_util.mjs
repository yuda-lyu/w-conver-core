//本套件內部之小工具(不對外匯出; 底線起首之檔不列入建置入口與API一覽)
//已查wsemi: 只收number之整數判定有chkValue之N3, 惟下列判定於每片執行, 而chkValue每次另建結果物件(量測見帳本), 故自寫(ispint、iseint皆收數字字串, 不合線上欄位與低階協定入口之N3); 無可注入之計時器


import pm2resolve from 'wsemi/src/pm2resolve.mjs'
import { MIN_CHUNK_BYTES } from './protocol.mjs'


//TIMER_MAX, 計時器毫秒之上限(超過者setTimeout會改為1ms)
let TIMER_MAX = 2147483647


/**
 * 是否為正安全整數(只收number型別, 不收數字字串)
 *
 * @param {*} v 輸入任意值
 * @returns {Boolean} 回傳布林值
 */
function isPosInt(v) {
    return Number.isSafeInteger(v) && v > 0
}


/**
 * 是否為計時器可表示之毫秒數(number型別之整數, 1～2147483647)
 *
 * @param {*} v 輸入任意值
 * @returns {Boolean} 回傳布林值
 */
function isTimerMs(v) {
    return Number.isSafeInteger(v) && v >= 1 && v <= TIMER_MAX
}


/**
 * 是否為對端告知之片長(number型別之整數, MIN_CHUNK_BYTES～1 MiB)
 *
 * @param {*} v 輸入任意值
 * @returns {Boolean} 回傳布林值
 */
function isChunkBytes(v) {
    return Number.isSafeInteger(v) && v >= MIN_CHUNK_BYTES && v <= 1024 * 1024
}


//defTimer, 預設計時器(未注入時用全域; 每次呼叫才取全域, 不於載入時固定)
let defTimer = {
    setTimeout: (fn, ms) => setTimeout(fn, ms),
    clearTimeout: (t) => clearTimeout(t),
}


/**
 * 取計時器: 給了且具setTimeout、clearTimeout兩函數者用之, 否則用全域
 *
 * @param {*} t 輸入計時器
 * @returns {Object} 回傳{ setTimeout, clearTimeout }
 */
function pickTimer(t) {
    try {
        if (t !== null && typeof t === 'object' && typeof t.setTimeout === 'function' && typeof t.clearTimeout === 'function') {
            return t
        }
    }
    catch (err) {}
    return defTimer
}


/**
 * 取物件之多個鍵的快照(每鍵只讀一次, 讀取拋錯之鍵為undefined)
 *
 * 選用而須嚴格檢查之鍵(給了而無效即拒收者)須給bad: 讀取拋錯屬給了而無效, 只看值會與未給混同
 *
 * @param {Object} obj 輸入物件
 * @param {Array} keys 輸入鍵名陣列
 * @param {Array} [bad] 輸入陣列, 讀取拋錯之鍵名依序加入其中
 * @returns {Object} 回傳快照物件
 */
function snapKeys(obj, keys, bad) {
    let r = {}
    for (let k of keys) {
        try {
            r[k] = obj[k]
        }
        catch (err) {
            r[k] = undefined
            if (bad) {
                bad.push(k)
            }
        }
    }
    return r
}


/**
 * 隔離外部函數回傳之Promise之拒絕, 不成為未處理之rejection(不等待); 非Promise者(含只有then之物件)不作用
 *
 * @param {*} v 輸入外部函數之回傳值
 * @returns {undefined} 無回傳值
 */
function muteThen(v) {
    pm2resolve(() => v)()
}


//TypedArray之length存取器(取內部長度, 不受實例自有屬性length之覆寫)
let getLen = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(Uint8Array.prototype), 'length').get


/**
 * 取Uint8Array之已驗證長度: 實例自有屬性length(偽造之存取器)與內部長度不一致、或讀取拋錯者回傳-1(視為畸形)
 *
 * @param {Uint8Array} u8 輸入Uint8Array
 * @returns {Number} 回傳長度, 畸形者為-1
 */
function u8Len(u8) {
    try {
        let n = u8.length //只讀一次
        return n === Reflect.apply(getLen, u8, []) ? n : -1
    }
    catch (err) {
        return -1
    }
}


/**
 * 包裝觀察通知函數(trace): 同步拋錯與回傳之Promise被拒絕皆隔離, 不影響呼叫端之狀態推進
 *
 * @param {*} fn 輸入(type, info)函數
 * @returns {Function|null} 回傳包裝後之函數, fn非函數者為null
 */
function safeTrace(fn) {
    if (typeof fn !== 'function') {
        return null
    }
    let run = pm2resolve(fn)
    return (type, info) => {
        run(type, info) //同步呼叫而不等待
    }
}


export {
    TIMER_MAX,
    isPosInt,
    isTimerMs,
    isChunkBytes,
    pickTimer,
    snapKeys,
    muteThen,
    u8Len,
    safeTrace
}
