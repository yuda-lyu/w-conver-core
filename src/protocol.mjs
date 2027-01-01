//協定2之常數與固定詞彙(單一來源): 本模組不引用任何模組, 其他模組一律引用此處之常數, 不重寫字面
//線上內容(封套之鍵與種類、片標頭之鍵、版本、id格式、ACK_CODES之值)與既已發布之協定2相同, 不得更動


/**
 * 協定版本
 *
 * @memberof WConvercr
 */
let PROTOCOL_VERSION = 2


/**
 * 訊息id之格式: 1～64個英數字、底線或連字號
 *
 * @memberof WConvercr
 */
let RE_ID = /^[A-Za-z0-9_-]{1,64}$/


/**
 * 協定之最小片長(兩端chunkBytes之下限): 收端之片數上限以此計, 使以較小片長切片之送端之合法訊息不被判過大
 *
 * @memberof WConvercr
 */
let MIN_CHUNK_BYTES = 16 * 1024


/**
 * 封套種類
 *
 * @memberof WConvercr
 */
let ENVELOPE_TYPES = Object.freeze(['req', 'res', 'push', 'err', 'cancel'])


//ERR, 固定詞彙之具名表(本套件內部引用用; 對外只匯出值陣列ERR_CODES): reject值、error事件之msg、conn.close之reason皆取自此表; CAN_NOT_CONNECT只作error事件之msg(見isEndCode)
let ERR = Object.freeze({
    DISCONNECTED: 'disconnected',
    DISCONNECTED_BY_SERVER: 'disconnected by server',
    CLOSED: 'closed',
    PERMISSION_DENIED: 'permission denied',
    PROTOCOL_ERROR: 'protocol error',
    PROTOCOL_VERSION_MISMATCH: 'protocol version mismatch',
    TIMEOUT: 'timeout',
    ABORTED: 'aborted',
    MESSAGE_TOO_LARGE: 'message too large',
    TOO_MANY_PENDING: 'too many pending',
    SERVER_BUSY: 'server busy',
    NO_HANDLER: 'no handler',
    HANDLER_ERROR: 'handler error',
    GET_TOKEN_FAILED: 'getToken failed',
    INVALID_FUNC: 'invalid func: must be a non-empty string',
    INVALID_INPUT: 'invalid input: must be serializable',
    INVALID_OUTPUT: 'invalid output: must be serializable',
    LISTEN_FAILED: 'listen failed',
    LISTENER_THREW: 'listener threw',
    PARTIAL_EXPIRED: 'partial expired',
    STOP_FAILED: 'stop failed',
    INVALID_SIGNAL: 'invalid opt.signal: must be an AbortSignal',
    INVALID_VERIFY_CONN: 'invalid verifyConn: must be a function, all connections will be denied',
    CAN_NOT_CONNECT: 'can not connect',
})


/**
 * 錯誤詞彙全表(reject值、error事件之msg與connClose之reason皆取自此表; 各轉接層不得增列); 其中'can not connect'只作error事件之msg, 不作reject值與connClose之reason
 *
 * @memberof WConvercr
 */
let ERR_CODES = Object.freeze(Object.values(ERR))


//isEndCode, 是否可作為連線或會期結束之原因(reject值、connClose與conn.close之reason): 屬詞彙表而非只供通知者(連不上為暫時狀態, 呼叫仍在等候而未落定)
function isEndCode(v) {
    return v !== ERR.CAN_NOT_CONNECT && ERR_CODES.indexOf(v) >= 0
}


/**
 * 片段ack與拒絕之線上詞彙(收到此清單以外之代碼一律視為'protocol error')
 *
 * @memberof WConvercr
 */
let ACK_CODES = Object.freeze([
    ERR.PROTOCOL_ERROR,
    ERR.MESSAGE_TOO_LARGE,
    ERR.TOO_MANY_PENDING,
    ERR.SERVER_BUSY,
    ERR.PARTIAL_EXPIRED,
    ERR.PERMISSION_DENIED,
    ERR.NO_HANDLER,
    ERR.HANDLER_ERROR,
    ERR.INVALID_FUNC,
    ERR.INVALID_OUTPUT,
])


export {
    PROTOCOL_VERSION,
    RE_ID,
    MIN_CHUNK_BYTES,
    ENVELOPE_TYPES,
    ERR,
    ERR_CODES,
    isEndCode,
    ACK_CODES
}
