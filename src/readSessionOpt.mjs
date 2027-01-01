import isCallbackFun from 'wsemi/src/isCallbackFun.mjs'
import { ERR } from './protocol.mjs'


//KB/MB
let KB = 1024
let MB = 1024 * KB


//KEYS_BOTH, 兩端共用之鍵(含已移除之strSplitLength)
let KEYS_BOTH = ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'funLog', 'logDetail', 'strSplitLength']


//SESSION_OPT_KEYS, readSessionOpt於各端所讀之全部鍵(含已移除之鍵, debug由讀取器自讀故不列): 供轉接層併入getOptReader之known(未宣告之鍵於debug時提示), 不另抄一份
const SESSION_OPT_KEYS = Object.freeze({
    server: Object.freeze([...KEYS_BOTH, 'verifyConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'maxConns']),
    client: Object.freeze([...KEYS_BOTH, 'getToken', 'tokenType', 'timeout', 'token']),
})


/**
 * 讀取兩端共用之會期opt(單一讀取處; 轉接層以同一個rd另讀其傳輸專屬之鍵, 不得再讀本函數已讀之鍵)
 *
 * rd須為wsemi getOptReader所建之讀取器(同一份opt只建一個, 使每鍵只讀一次); 不改寫呼叫端之opt; 本函數於各端所讀之鍵見SESSION_OPT_KEYS(可併入getOptReader之known)
 * 已移除之鍵最先讀並即拋(先於其他任何鍵): strSplitLength(兩端)給了值(非undefined、null; 讀取拋錯屬給了值)者拋invalid opt.strSplitLength: removed, use opt.chunkBytes; token(客戶端)給了值者拋invalid opt.token: removed, use opt.getToken
 * 其餘鍵給了而無效時取預設(opt.debug為true時警告, 不含值); verifyConn給了而非可用回呼(含讀取拋錯)者全部拒絕並於errs收一則訊息
 * 身分驗證責任: 本套件不驗證權杖, 只把authorization交給verifyConn(伺服端; 未給全放行, 嚴格回true才放行); 使用方須自行完整驗證(權杖有效、使用者存在且啟用、部署方授權)
 *
 * 鍵(端; 種類與範圍; 預設):
 * - chunkBytes(兩端; 整數16384～1048576; 524288)、maxMessageBytes(兩端; 整數≥chunkBytes; max(100 MiB, chunkBytes))、maxPendingPerConn(兩端; 1～256; 16)、maxPendingBytesPerConn(兩端; ≥maxMessageBytes; maxMessageBytes)
 * - window(兩端; 1～16; 4)、ackTimeoutMs與partialTtlMs(兩端; 計時器毫秒1000～2147483647; 30000、60000)、onTrace與funLog(兩端; 可用回呼; 無)、logDetail(兩端; 布林; false)
 * - maxPendingBytesTotal(伺服端; ≥maxPendingBytesPerConn; min(max(4×maxMessageBytes, maxPendingBytesPerConn), MAX_SAFE_INTEGER))、maxInflightPerConn(伺服端; 1～1024; 64)、maxConns(伺服端; 同時連線數, 1～1000000; 10000; 其判定見createServerSession之admitConn)、verifyConn(伺服端; 可用回呼; 未給全放行)
 * - getToken(客戶端; 可用回呼, 同步或非同步; () => '')、tokenType(客戶端; 非空白字串, 空字串與只有空白者視為未給; 'Bearer')、timeout(客戶端; 計時器毫秒0～2147483647, 0不限; 300000)
 *
 * @memberof WConvercr
 * @param {Function} rd 輸入wsemi getOptReader所建之讀取器, 非讀取器時同步拋錯invalid rd: must be an opt reader
 * @param {String} side 輸入端別'server'或'client', 其他值同步拋錯invalid side: must be 'server' or 'client'
 * @returns {Object} 回傳解析結果po: 上列各鍵與debug; 伺服端另含verifyDenyAll(布林)與errs(建構期須以error事件發出之訊息陣列); 客戶端另含getToken、tokenType、timeout
 */
function readSessionOpt(rd, side) {
    if (typeof rd !== 'function' || typeof rd.int !== 'function' || typeof rd.status !== 'function' || typeof rd.read !== 'function' || typeof rd.warn !== 'function') {
        throw new Error('invalid rd: must be an opt reader')
    }
    if (side !== 'server' && side !== 'client') {
        throw new Error(`invalid side: must be 'server' or 'client'`)
    }
    let isServer = side === 'server'

    //已移除之鍵(V6): undefined、null通過, 其他值(含讀取拋錯: 有此鍵而讀不出)同步throw
    if (rd.status('strSplitLength') !== 'absent') {
        throw new Error('invalid opt.strSplitLength: removed, use opt.chunkBytes')
    }
    if (!isServer && rd.status('token') !== 'absent') {
        throw new Error('invalid opt.token: removed, use opt.getToken')
    }

    let po = {}
    let errs = []

    //伺服端: verifyConn(未給全部放行; 給了而非可用回呼或讀取拋錯 → 全部拒絕＋一則error)
    if (isServer) {
        let verifyConn = null
        let verifyDenyAll = false
        let vsStatus = rd.status('verifyConn')
        if (vsStatus === 'given') {
            let v = rd.read('verifyConn')
            if (isCallbackFun(v)) {
                verifyConn = v
            }
            else {
                verifyDenyAll = true
            }
        }
        else if (vsStatus === 'unreadable') {
            verifyDenyAll = true
        }
        if (verifyDenyAll) {
            rd.warn('verifyConn', 'a function', '')
            errs.push(ERR.INVALID_VERIFY_CONN)
        }
        po.verifyConn = verifyConn
        po.verifyDenyAll = verifyDenyAll
    }

    //客戶端: 身分
    if (!isServer) {
        po.getToken = rd('getToken', () => '', isCallbackFun, 'a function', 'none')
        po.tokenType = rd('tokenType', 'Bearer', (v) => typeof v === 'string' && v.trim() !== '', 'a non-blank string', `'Bearer'`) //空字串與只有空白者視為未給(否則authorization為' <權杖>')
    }

    //兩端共用
    let chunkBytes = rd.int('chunkBytes', 512 * KB, { use: 'safe', min: 16 * KB, max: 1 * MB }, 'an integer from 16384 to 1048576')
    let maxMessageBytes = rd.int('maxMessageBytes', Math.max(100 * MB, chunkBytes), { use: 'safe', min: chunkBytes }, 'an integer not less than chunkBytes')
    let maxPendingPerConn = rd.int('maxPendingPerConn', 16, { use: 'safe', min: 1, max: 256 }, 'an integer from 1 to 256')
    let maxPendingBytesPerConn = rd.int('maxPendingBytesPerConn', maxMessageBytes, { use: 'safe', min: maxMessageBytes }, 'an integer not less than maxMessageBytes')
    po.chunkBytes = chunkBytes
    po.maxMessageBytes = maxMessageBytes
    po.maxPendingPerConn = maxPendingPerConn
    po.maxPendingBytesPerConn = maxPendingBytesPerConn

    //伺服端: 全體與並行上限
    if (isServer) {
        po.maxPendingBytesTotal = rd.int('maxPendingBytesTotal', Math.min(Math.max(4 * maxMessageBytes, maxPendingBytesPerConn), Number.MAX_SAFE_INTEGER), { use: 'safe', min: maxPendingBytesPerConn }, 'an integer not less than maxPendingBytesPerConn')
        po.maxInflightPerConn = rd.int('maxInflightPerConn', 64, { use: 'safe', min: 1, max: 1024 }, 'an integer from 1 to 1024')
        po.maxConns = rd.int('maxConns', 10000, { use: 'safe', min: 1, max: 1000000 }, 'an integer from 1 to 1000000')
    }

    po.window = rd.int('window', 4, { use: 'safe', min: 1, max: 16 }, 'an integer from 1 to 16')
    po.ackTimeoutMs = rd.int('ackTimeoutMs', 30000, { use: 'timer', min: 1000 }, 'an integer of milliseconds not less than 1000')
    po.partialTtlMs = rd.int('partialTtlMs', 60000, { use: 'timer', min: 1000 }, 'an integer of milliseconds not less than 1000')

    //客戶端: 閒置逾時
    if (!isServer) {
        po.timeout = rd.int('timeout', 300000, { use: 'timer' }, 'an integer of milliseconds (0 for no limit)')
    }

    po.onTrace = rd('onTrace', null, isCallbackFun, 'a function', 'none')
    po.funLog = rd('funLog', null, isCallbackFun, 'a function', 'none')
    po.logDetail = rd('logDetail', false, (v) => typeof v === 'boolean', 'a boolean', 'false')
    po.debug = rd.debug

    if (isServer) {
        po.errs = errs
    }
    return po
}


export {
    SESSION_OPT_KEYS,
    readSessionOpt
}
