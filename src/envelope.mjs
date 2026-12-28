import obj2u8arr from 'wsemi/src/obj2u8arr.mjs'
import u8arr2obj from 'wsemi/src/u8arr2obj.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import isu8arr from 'wsemi/src/isu8arr.mjs'
import isab from 'wsemi/src/isab.mjs'
import chkReadable from 'wsemi/src/chkReadable.mjs'
import { ENVELOPE_TYPES, RE_ID } from './protocol.mjs'


//值之往返(obj2u8arr, 實測): 0、false、''、null、{}、[]、Uint8Array(直接、為屬性值或陣列元素)原樣; undefined之鍵消失; NaN、±Infinity→null; -0→0; Date→ISO字串; Error→'Error: 訊息'; BigInt與循環參照為不可序列化


//DEEP, chkReadable深探之上限(不限, 使大型陣列不被誤判為不可讀; 走訪量與序列化同階)
let DEEP = { deep: true, maxElements: Number.MAX_SAFE_INTEGER, maxReads: Number.MAX_SAFE_INTEGER }


/**
 * 片段酬載轉為Uint8Array: 接受Uint8Array(含Node之Buffer與他realm者)與ArrayBuffer(以內部槽判定), 其餘(含已撤銷之Proxy)回傳null, 不拋錯
 *
 * 輸入為Uint8Array時回傳原物件(不複製); 為ArrayBuffer時回傳其視圖; 以已分離(detached)之ArrayBuffer建視圖失敗者回傳null; 已分離之Uint8Array本身仍回原物件(長度0, 其後組裝器以長度0拒收)
 *
 * @memberof WConvercr
 * @param {*} payload 輸入片段酬載
 * @returns {Uint8Array|null} 回傳Uint8Array或null
 */
function toU8(payload) {
    try {
        if (isu8arr(payload)) {
            return payload
        }
        if (isab(payload)) {
            return new Uint8Array(payload)
        }
    }
    catch (err) {}
    return null
}


/**
 * 封套轉位元組(wsemi obj2u8arr): 不可序列化者回傳{ ok: false }, 不因內容拋錯
 *
 * 不可序列化: 空物件、含BigInt或循環參照、含不可讀值(拋錯之getter與toJSON、已撤銷之Proxy、get陷阱拋錯之Proxy)
 * 值之往返語意: 0、false、''、null原值還原; undefined之鍵消失(收端讀為undefined); NaN、Infinity、-Infinity轉為null; -0轉為0; Error轉為字串(如'Error: boom'); Date轉為ISO字串
 *
 * @memberof WConvercr
 * @param {Object} env 輸入封套物件(須為一般物件, 否則同步拋錯)
 * @returns {Object} 回傳{ ok: true, bytes }或{ ok: false }
 */
function encodeEnvelope(env) {
    if (!isPlainObj(env)) {
        throw new Error('invalid env: must be a plain object')
    }
    try {
        if (chkReadable(env, DEEP) !== '') {
            return { ok: false }
        }
    }
    catch (err) {
        return { ok: false }
    }
    return pack(env)
}


//pack, 封套序列化(不檢查可讀, 供已知可讀者直接使用)
function pack(env) {
    let r
    try {
        r = obj2u8arr(env, { returnWithStateAndMsg: true })
    }
    catch (err) {
        return { ok: false }
    }
    if (!r || r.state !== 'success' || !isu8arr(r.msg) || r.msg.length === 0) {
        return { ok: false }
    }
    return { ok: true, bytes: r.msg }
}


/**
 * 位元組轉封套(wsemi u8arr2obj): 須為一般物件、t為自有鍵且於封套種類內、id符合RE_ID, 否則回傳null, 不拋錯
 *
 * @memberof WConvercr
 * @param {Uint8Array} bytes 輸入位元組
 * @returns {Object|null} 回傳封套物件或null
 */
function decodeEnvelope(bytes) {
    if (!isu8arr(bytes)) {
        return null
    }
    let o
    try {
        o = u8arr2obj(bytes)
    }
    catch (err) {
        return null
    }
    if (!isPlainObj(o)) {
        return null
    }
    if (!Object.hasOwn(o, 't') || ENVELOPE_TYPES.indexOf(o.t) < 0) {
        return null
    }
    if (typeof o.id !== 'string' || !RE_ID.test(o.id)) {
        return null
    }
    return o
}


/**
 * 換掉已編碼封套之authorization(內部使用, 不匯出於入口): 供「資料於呼叫當下編碼, 權杖於送出前才取得」者, 結果與以該authorization直接編碼者逐位元組相同
 *
 * authorization須為原封套之最末鍵(鍵序不變)
 *
 * @param {Uint8Array} bytes 輸入encodeEnvelope所得之位元組
 * @param {String} authorization 輸入authorization字串
 * @returns {Object} 回傳{ ok: true, bytes }, bytes無法解回封套者為{ ok: false }
 */
function withAuthorization(bytes, authorization) {
    let env = decodeEnvelope(bytes)
    if (env === null) {
        return { ok: false }
    }
    return pack({ ...env, authorization }) //env為本函數剛解出之純資料, 不必再檢查可讀(大型資料之檢查與序列化同階)
}


export {
    toU8,
    encodeEnvelope,
    decodeEnvelope,
    withAuthorization
}
