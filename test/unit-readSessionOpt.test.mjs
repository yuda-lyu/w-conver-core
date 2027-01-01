import assert from 'assert'
import getOptReader from 'wsemi/src/getOptReader.mjs'
import { readSessionOpt } from '../src/readSessionOpt.mjs'
import * as WConvercr from '../src/WConvercr.mjs'


//本檔對應行為表(9)readSessionOpt(與傳輸無關, 不開埠、不用固定等待)
//預設值與範圍取自規格之行為表而非複製自實作; 各鍵取逐鍵相異之值, 鍵名張冠李戴即與預期不符


let TAG = 'unit-opt'

let MSG_STR = 'invalid opt.strSplitLength: removed, use opt.chunkBytes'
let MSG_TOKEN = 'invalid opt.token: removed, use opt.getToken'
let MSG_VERIFY = 'invalid verifyConn: must be a function, all connections will be denied'
let MSG_RD = 'invalid rd: must be an opt reader'
let MSG_SIDE = `invalid side: must be 'server' or 'client'`

let SIDES = ['server', 'client']
let NONE = Symbol('none') //不給此鍵
let THROW = Symbol('throw') //此鍵之getter拋錯


//測試用回呼(各不相同, 以身分比對)
function fnTrace() {}
function fnLog() {}
function fnVerify() {}
function fnToken() {}
function fnPlain() {}
let asyncGen = async function* () {}
let syncGen = function* () {} //產生器函數呼叫後不執行其內容, 不是可用之回呼(同asyncGen)
let CALLBACKS = [
    function() {},
    () => 1,
    async() => 1,
    async function() {},
    fnPlain.bind(null),
]


//預設(規格行為表(9)之預設欄): maxMessageBytes=max(100 MiB, chunkBytes), maxPendingBytesPerConn=maxMessageBytes, maxPendingBytesTotal=min(max(4×maxMessageBytes, maxPendingBytesPerConn), MAX_SAFE_INTEGER)
let DEF_SERVER = {
    chunkBytes: 524288,
    maxMessageBytes: 104857600,
    maxPendingPerConn: 16,
    maxPendingBytesPerConn: 104857600,
    maxPendingBytesTotal: 419430400,
    maxInflightPerConn: 64,
    maxConns: 10000,
    window: 4,
    ackTimeoutMs: 30000,
    partialTtlMs: 60000,
    onTrace: null,
    funLog: null,
    logDetail: false,
    verifyConn: null,
    verifyDenyAll: false,
    errs: [],
    debug: false,
}
let DEF_CLIENT = {
    chunkBytes: 524288,
    maxMessageBytes: 104857600,
    maxPendingPerConn: 16,
    maxPendingBytesPerConn: 104857600,
    window: 4,
    ackTimeoutMs: 30000,
    partialTtlMs: 60000,
    onTrace: null,
    funLog: null,
    logDetail: false,
    getToken: 'function', //norm()以字串'function'代表函數
    tokenType: 'Bearer',
    timeout: 300000,
    debug: false,
}
let DEF = { server: DEF_SERVER, client: DEF_CLIENT }

//回傳之鍵集合(含debug; 伺服端另含verifyConn、verifyDenyAll、errs; 客戶端另含getToken、tokenType、timeout)
let PO_KEYS = {
    server: ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'maxConns', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'funLog', 'logDetail', 'verifyConn', 'verifyDenyAll', 'errs', 'debug'].sort(),
    client: ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'funLog', 'logDetail', 'getToken', 'tokenType', 'timeout', 'debug'].sort(),
}

//各端讀取之opt鍵(不含已移除之strSplitLength、token)
let OPT_KEYS = {
    server: ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'maxConns', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'funLog', 'logDetail', 'verifyConn'],
    client: ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'funLog', 'logDetail', 'getToken', 'tokenType', 'timeout'],
}

//全部給合法且逐鍵相異之值(滿足 chunkBytes ≤ maxMessageBytes ≤ maxPendingBytesPerConn ≤ maxPendingBytesTotal)
let FULL = {
    server: {
        opt: {
            chunkBytes: 20000,
            maxMessageBytes: 3000001,
            maxPendingPerConn: 33,
            maxPendingBytesPerConn: 4000002,
            maxPendingBytesTotal: 9000003,
            maxInflightPerConn: 77,
            maxConns: 8888,
            window: 7,
            ackTimeoutMs: 12345,
            partialTtlMs: 23456,
            onTrace: fnTrace,
            funLog: fnLog,
            logDetail: true,
            verifyConn: fnVerify,
        },
    },
    client: {
        opt: {
            chunkBytes: 20000,
            maxMessageBytes: 3000001,
            maxPendingPerConn: 33,
            maxPendingBytesPerConn: 4000002,
            window: 7,
            ackTimeoutMs: 12345,
            partialTtlMs: 23456,
            onTrace: fnTrace,
            funLog: fnLog,
            logDetail: true,
            getToken: fnToken,
            tokenType: 'Basic',
            timeout: 34567,
        },
    },
}
FULL.server.exp = { ...FULL.server.opt, verifyDenyAll: false, errs: [], debug: false }
FULL.client.exp = { ...FULL.client.opt, getToken: 'function', debug: false }


function lbl(v) {
    try {
        let t = typeof v
        if (t === 'string') {
            return `'${v}'`
        }
        if (t === 'bigint') {
            return `${v}n`
        }
        if (t === 'symbol') {
            return v.toString()
        }
        if (t === 'function') {
            return 'function'
        }
        if (t === 'object' && v !== null) {
            return Object.prototype.toString.call(v)
        }
        return String(v)
    }
    catch (err) {
        return 'unreadable'
    }
}


function eq(actual, expected, label) {
    try {
        assert.deepStrictEqual(actual, expected)
    }
    catch (err) {
        err.message = `${label}\n${err.message}`
        throw err
    }
}


function omit(o, keys) {
    let r = { ...o }
    for (let k of keys) {
        delete r[k]
    }
    return r
}


//withKey, 於base上設定一個鍵: NONE為不給, THROW為getter拋錯
function withKey(base, key, val) {
    let opt = { ...base }
    if (val === NONE) {
        delete opt[key]
    }
    else if (val === THROW) {
        Object.defineProperty(opt, key, {
            enumerable: true,
            configurable: true,
            get() {
                throw new Error('unreadable')
            }
        })
    }
    else {
        opt[key] = val
    }
    return opt
}


//countedOpt, 每鍵以getter計次(THROW者讀取即拋錯)
function countedOpt(vals) {
    let counts = {}
    let opt = {}
    for (let k of Object.keys(vals)) {
        counts[k] = 0
        let v = vals[k]
        Object.defineProperty(opt, k, {
            enumerable: true,
            configurable: true,
            get() {
                counts[k] += 1
                if (v === THROW) {
                    throw new Error('unreadable')
                }
                return v
            }
        })
    }
    return { opt, counts }
}


function revokedFn() {
    let r = Proxy.revocable(function() {}, {})
    r.revoke()
    return r.proxy
}


function run(opt, side) {
    return readSessionOpt(getOptReader(TAG, opt), side)
}


//norm, getToken為函數者以字串'function'代表(其身分另行斷言)
function norm(po) {
    let o = { ...po }
    if (typeof o.getToken === 'function') {
        o.getToken = 'function'
    }
    return o
}


//chk, 執行並以整份po比對(未列於over之鍵須為預設, 使跨鍵污染現形)
function chk(side, opt, over, label) {
    let po = run(opt, side)
    eq(norm(po), { ...DEF[side], ...over }, label)
    return po
}


//sweep, 以FULL之其餘鍵為底(逐鍵相異之合法值), 逐筆設定key並比對整份po; cases為[值, 該鍵預期, 另需覆寫之預期鍵]
function sweep(side, key, drop, cases) {
    let base = omit(FULL[side].opt, [key, ...drop])
    let baseExp = omit(FULL[side].exp, [key, ...drop])
    for (let c of cases) {
        let val = c[0]
        let exp = c[1]
        let more = { ...(c[2] || {}) }
        if (side === 'client') {
            delete more.maxPendingBytesTotal
        }
        chk(side, withKey(base, key, val), { ...baseExp, ...more, [key]: exp }, `${side} ${key}=${lbl(val)}`)
    }
}


//各整數鍵共通之無效值(皆應取預設)
function genericBad() {
    return [NaN, Infinity, -Infinity, 0.5, -0.5, 1.5, 'abc', '', ' ', '1.5', '0x10', '1,000', '1_000', '12abc', 'Infinity', 'NaN', {}, [], [8], true, false, 8n, function() {}, Symbol('s'), Object(8), null, undefined]
}
function bad(def, more) {
    return genericBad().map((v) => [v, def, more])
}


//capWarn, 攔截console.warn(含還原)
function capWarn(fn) {
    let calls = []
    let orig = console.warn
    console.warn = (...args) => {
        calls.push(args)
    }
    try {
        fn()
    }
    finally {
        console.warn = orig
    }
    return calls
}


//runWarn, debug為true且以funLog收警告
function runWarn(opt, side) {
    let msgs = []
    let infos = []
    let o = Object.defineProperties({}, Object.getOwnPropertyDescriptors(opt)) //不展開, 保留拋錯之getter
    o.debug = true
    o.funLog = (msg, info) => {
        msgs.push(msg)
        infos.push(info)
    }
    let po = run(o, side)
    return { po, msgs, infos }
}


describe('unit-readSessionOpt', function() {

    beforeEach(function() {
        getOptReader.resetWarned()
    })


    describe('已移除之鍵(V6)', function() {

        //§7.3(9) 第 1 列
        it('strSplitLength(兩端): 給了非undefined/null之值(含0、空字串、false)即同步throw固定訊息', function() {
            let vals = [0, '', false, 1, 524288, -1, 'x', '0', true, NaN, [], {}, () => 1, Symbol('s'), 8n, Object(0)]
            for (let side of SIDES) {
                for (let v of vals) {
                    assert.throws(() => run({ strSplitLength: v }, side), (err) => {
                        assert.ok(err instanceof Error, `${side} ${lbl(v)}: Error`)
                        assert.strictEqual(err.message, MSG_STR, `${side} ${lbl(v)}: message`)
                        return true
                    })
                }

                //其餘鍵皆合法時亦拋
                assert.throws(() => run({ ...FULL[side].opt, strSplitLength: 0 }, side), { message: MSG_STR })
            }
        })

        //§7.3(9) 第 1 列
        it('strSplitLength(兩端): undefined、null與未給通過, 結果同無此鍵', function() {
            for (let side of SIDES) {
                for (let v of [NONE, undefined, null]) {
                    chk(side, withKey({}, 'strSplitLength', v), {}, `${side} strSplitLength=${lbl(v)}`)
                    chk(side, withKey(FULL[side].opt, 'strSplitLength', v), FULL[side].exp, `${side} FULL strSplitLength=${lbl(v)}`)
                }
            }
        })

        //§7.3(9) 第 1 列
        it('strSplitLength最先讀並即拋: 先於其他任何鍵(含無效之chunkBytes與token), 其後之鍵不被讀取, 自身只讀1次', function() {
            for (let side of SIDES) {
                let vals = { ...FULL[side].opt, chunkBytes: 'bad', token: 'x', strSplitLength: 5 }
                let { opt, counts } = countedOpt(vals)
                assert.throws(() => run(opt, side), { message: MSG_STR })
                assert.strictEqual(counts.strSplitLength, 1, `${side} strSplitLength讀取次數`)
                for (let k of Object.keys(vals)) {
                    if (k !== 'strSplitLength') {
                        assert.strictEqual(counts[k], 0, `${side} ${k}不應被讀取`)
                    }
                }
            }
        })

        //§7.3(9) 第 2 列
        it('token(客戶端): 給了非undefined/null之值(含0、空字串、false)即同步throw固定訊息, 即使getToken合法亦拋', function() {
            let vals = [0, '', false, 1, -1, 'abc', 'Bearer x', '0', true, NaN, [], {}, () => 'x', Symbol('s'), 8n, Object(0)]
            for (let v of vals) {
                assert.throws(() => run({ token: v }, 'client'), (err) => {
                    assert.ok(err instanceof Error, `${lbl(v)}: Error`)
                    assert.strictEqual(err.message, MSG_TOKEN, `${lbl(v)}: message`)
                    return true
                })
            }
            assert.throws(() => run({ ...FULL.client.opt, token: 'abc' }, 'client'), { message: MSG_TOKEN })
        })

        //§7.3(9) 第 2 列
        it('token(客戶端): undefined、null與未給通過, 結果同無此鍵', function() {
            for (let v of [NONE, undefined, null]) {
                chk('client', withKey({}, 'token', v), {}, `token=${lbl(v)}`)
                chk('client', withKey(FULL.client.opt, 'token', v), FULL.client.exp, `FULL token=${lbl(v)}`)
            }
        })

        //§7.3(9) 第 2 列
        it('token(伺服端): 此鍵只於客戶端檢查, 伺服端給任何值皆不拋且不入回傳', function() {
            for (let v of [0, '', false, 'abc', 1, true, {}, [], () => 'x']) {
                let po = chk('server', { token: v }, {}, `server token=${lbl(v)}`)
                assert.strictEqual('token' in po, false, `server token=${lbl(v)}: po無token鍵`)
                chk('server', { ...FULL.server.opt, token: v }, FULL.server.exp, `server FULL token=${lbl(v)}`)
            }
        })

        //§7.3(9) 第 2 列
        it('token最先讀並即拋: 先於其餘鍵(strSplitLength除外), 自身只讀1次', function() {
            let vals = { ...FULL.client.opt, chunkBytes: 'bad', strSplitLength: undefined, token: 'x' }
            let { opt, counts } = countedOpt(vals)
            assert.throws(() => run(opt, 'client'), { message: MSG_TOKEN })
            assert.strictEqual(counts.token, 1, 'token讀取次數')
            assert.strictEqual(counts.strSplitLength, 1, 'strSplitLength讀取次數')
            for (let k of Object.keys(vals)) {
                if (k !== 'token' && k !== 'strSplitLength') {
                    assert.strictEqual(counts[k], 0, `${k}不應被讀取`)
                }
            }
        })

        //§7.3(9) 第 1 列
        //§7.3(9) 第 2 列
        it('兩個已移除之鍵並存: 客戶端先報strSplitLength(token不被讀取); 伺服端只有strSplitLength', function() {
            let { opt, counts } = countedOpt({ strSplitLength: 1, token: 'x', chunkBytes: 20000 })
            assert.throws(() => run(opt, 'client'), { message: MSG_STR })
            assert.strictEqual(counts.token, 0, 'token不應被讀取')
            assert.strictEqual(counts.chunkBytes, 0, 'chunkBytes不應被讀取')
            assert.throws(() => run({ strSplitLength: 1, token: 'x' }, 'server'), { message: MSG_STR })
        })

        //§7.3(9) 第 1 列
        //§7.3(9) 第 2 列
        it('已移除之鍵之取值器拋錯: 視為給了值, 同步throw同一固定訊息(伺服端不檢查token)', function() {
            let bad = (k) => Object.defineProperty({}, k, {
                enumerable: true,
                get: () => {
                    throw new Error('boom')
                }
            })
            for (let side of SIDES) {
                assert.throws(() => run(bad('strSplitLength'), side), { message: MSG_STR }, side)
            }
            assert.throws(() => run(bad('token'), 'client'), { message: MSG_TOKEN })
            run(bad('token'), 'server')
        })

    })


    describe('整數鍵之預設、範圍與數字字串', function() {

        //§7.3(9) 第 3 列
        it('chunkBytes(兩端): 預設524288, 合法邊界16384與1048576, 越界與無效取預設, 數字字串轉為數值', function() {
            for (let side of SIDES) {
                sweep(side, 'chunkBytes', [], [
                    [NONE, 524288],
                    [16384, 16384],
                    [16385, 16385],
                    [700001, 700001],
                    [1048575, 1048575],
                    [1048576, 1048576],
                    [16383, 524288],
                    [1048577, 524288],
                    [0, 524288],
                    [-16384, 524288],
                    [Number.MAX_SAFE_INTEGER, 524288],
                    ['32768', 32768],
                    [' 65536 ', 65536],
                    ['16384', 16384],
                    ['1048576', 1048576],
                    ['16383', 524288],
                    ['1048577', 524288],
                    [THROW, 524288],
                    ...bad(524288),
                ])
            }
        })

        //§7.3(9) 第 4 列
        it('maxMessageBytes(兩端): 預設為max(100 MiB, chunkBytes), 下限為chunkBytes(含等於), 無效取預設, 數字字串轉為數值', function() {
            for (let side of SIDES) {
                let T = (m, t) => ({ maxPendingBytesPerConn: m, maxPendingBytesTotal: t })
                let D = T(104857600, 419430400)
                sweep(side, 'maxMessageBytes', ['maxPendingBytesPerConn', 'maxPendingBytesTotal'], [
                    [NONE, 104857600, D],
                    [20000, 20000, T(20000, 80000)],
                    [20001, 20001, T(20001, 80004)],
                    [19999, 104857600, D],
                    [3000000, 3000000, T(3000000, 12000000)],
                    ['3000000', 3000000, T(3000000, 12000000)],
                    [' 5000000 ', 5000000, T(5000000, 20000000)],
                    [104857601, 104857601, T(104857601, 419430404)],
                    [2251799813685247, 2251799813685247, T(2251799813685247, 9007199254740988)],
                    [2251799813685248, 2251799813685248, T(2251799813685248, 9007199254740991)],
                    [9007199254740991, 9007199254740991, T(9007199254740991, 9007199254740991)],
                    [9007199254740992, 104857600, D],
                    [0, 104857600, D],
                    [-1, 104857600, D],
                    ['19999', 104857600, D],
                    [THROW, 104857600, D],
                    ...bad(104857600, D),
                ])
            }
        })

        //§7.3(9) 第 4 列
        it('maxMessageBytes之下限取chunkBytes之有效值(給了合法者用其值, 給了無效者用預設524288), 預設不因chunkBytes而低於100 MiB', function() {
            //[chunkBytes, maxMessageBytes, 預期chunkBytes, 預期maxMessageBytes, 預期maxPendingBytesTotal(伺服端)]
            let tbl = [
                [1048576, 1048576, 1048576, 1048576, 4194304],
                [1048576, 1048575, 1048576, 104857600, 419430400],
                [777, 524288, 524288, 524288, 2097152],
                [777, 524287, 524288, 104857600, 419430400],
                ['16384', 16384, 16384, 16384, 65536],
                ['16384', 16383, 16384, 104857600, 419430400],
                [16384, 16384, 16384, 16384, 65536],
                [16384, 16383, 16384, 104857600, 419430400],
                [undefined, 524288, 524288, 524288, 2097152],
                [undefined, 524287, 524288, 104857600, 419430400],
            ]
            for (let side of SIDES) {
                for (let r of tbl) {
                    let over = { chunkBytes: r[2], maxMessageBytes: r[3], maxPendingBytesPerConn: r[3] }
                    if (side === 'server') {
                        over.maxPendingBytesTotal = r[4]
                    }
                    chk(side, { chunkBytes: r[0], maxMessageBytes: r[1] }, over, `${side} chunkBytes=${lbl(r[0])} maxMessageBytes=${lbl(r[1])}`)
                }
            }
        })

        //§7.3(9) 第 5 列
        it('maxPendingPerConn(兩端): 預設16, 合法1～256(兩端含), 越界與無效取預設, 數字字串轉為數值', function() {
            for (let side of SIDES) {
                sweep(side, 'maxPendingPerConn', [], [
                    [NONE, 16],
                    [1, 1],
                    [2, 2],
                    [255, 255],
                    [256, 256],
                    [0, 16],
                    [257, 16],
                    [-1, 16],
                    ['34', 34],
                    [' 200 ', 200],
                    ['0', 16],
                    ['257', 16],
                    [THROW, 16],
                    ...bad(16),
                ])
            }
        })

        //§7.3(9) 第 6 列
        it('maxPendingBytesPerConn(兩端): 預設為maxMessageBytes, 下限為maxMessageBytes(含等於), 無效取預設, 數字字串轉為數值', function() {
            for (let side of SIDES) {
                let TT = (t) => ({ maxPendingBytesTotal: t })
                let D = TT(12000004)
                sweep(side, 'maxPendingBytesPerConn', ['maxPendingBytesTotal'], [
                    [NONE, 3000001, D],
                    [3000001, 3000001, D],
                    [3000002, 3000002, D],
                    [3000000, 3000001, D],
                    [4000003, 4000003, D],
                    ['4000003', 4000003, D],
                    [' 5000000 ', 5000000, D],
                    [12000004, 12000004, D],
                    [12000005, 12000005, TT(12000005)],
                    [9007199254740991, 9007199254740991, TT(9007199254740991)],
                    [9007199254740992, 3000001, D],
                    [0, 3000001, D],
                    [-1, 3000001, D],
                    ['3000000', 3000001, D],
                    [THROW, 3000001, D],
                    ...bad(3000001, D),
                ])
            }
        })

        //§7.3(9) 第 6 列
        it('maxPendingBytesPerConn之預設隨maxMessageBytes之有效值變化', function() {
            for (let side of SIDES) {
                let cases = [
                    [{}, 104857600],
                    [{ maxMessageBytes: 5000000 }, 5000000],
                    [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 4999999 }, 5000000],
                    [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 5000000 }, 5000000],
                    [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 5000001 }, 5000001],
                    [{ chunkBytes: 30000, maxMessageBytes: 29999 }, 104857600], //maxMessageBytes無效取預設, 其後maxPendingBytesPerConn隨之
                    [{ chunkBytes: 30000, maxMessageBytes: 29999, maxPendingBytesPerConn: 104857599 }, 104857600],
                ]
                for (let c of cases) {
                    let po = run(c[0], side)
                    assert.strictEqual(po.maxPendingBytesPerConn, c[1], `${side} ${JSON.stringify(c[0])}`)
                }
            }
        })

        //§7.3(9) 第 7 列
        it('window(兩端): 預設4, 合法1～16(兩端含), 越界與無效取預設, 數字字串轉為數值', function() {
            for (let side of SIDES) {
                sweep(side, 'window', [], [
                    [NONE, 4],
                    [1, 1],
                    [2, 2],
                    [15, 15],
                    [16, 16],
                    [0, 4],
                    [17, 4],
                    [-1, 4],
                    ['9', 9],
                    [' 12 ', 12],
                    ['0', 4],
                    ['17', 4],
                    [THROW, 4],
                    ...bad(4),
                ])
            }
        })

        //§7.3(9) 第 8 列
        it('ackTimeoutMs與partialTtlMs(兩端): 預設30000與60000, 合法1000～2147483647(兩端含), 越界與無效取預設, 數字字串轉為數值', function() {
            for (let side of SIDES) {
                for (let r of [['ackTimeoutMs', 30000], ['partialTtlMs', 60000]]) {
                    let key = r[0]
                    let def = r[1]
                    sweep(side, key, [], [
                        [NONE, def],
                        [1000, 1000],
                        [1001, 1001],
                        [2147483646, 2147483646],
                        [2147483647, 2147483647],
                        [999, def],
                        [0, def],
                        [-1, def],
                        [2147483648, def],
                        [4294967296, def],
                        [1000.5, def],
                        [Number.MAX_SAFE_INTEGER, def],
                        ['5000', 5000],
                        [' 1000 ', 1000],
                        ['999', def],
                        ['2147483647', 2147483647],
                        ['2147483648', def],
                        [THROW, def],
                        ...bad(def),
                    ])
                }
            }
        })

        //§7.3(9) 第 8 列
        it('ackTimeoutMs與partialTtlMs互不影響: 只給其一時另一個為各自之預設', function() {
            for (let side of SIDES) {
                chk(side, { ackTimeoutMs: 5000 }, { ackTimeoutMs: 5000 }, `${side} 只給ackTimeoutMs`)
                chk(side, { partialTtlMs: 5001 }, { partialTtlMs: 5001 }, `${side} 只給partialTtlMs`)
                chk(side, { ackTimeoutMs: 999, partialTtlMs: 5002 }, { partialTtlMs: 5002 }, `${side} ackTimeoutMs無效`)
                chk(side, { ackTimeoutMs: 5003, partialTtlMs: 999 }, { ackTimeoutMs: 5003 }, `${side} partialTtlMs無效`)
            }
        })

        //§7.3(9) 第 11 列
        it('maxPendingBytesTotal(伺服端): 預設為max(4×maxMessageBytes, maxPendingBytesPerConn)並以MAX_SAFE_INTEGER封頂', function() {
            //[opt, 預期maxMessageBytes, 預期maxPendingBytesPerConn, 預期maxPendingBytesTotal]
            let tbl = [
                [{}, 104857600, 104857600, 419430400],
                [{ maxMessageBytes: 5000000 }, 5000000, 5000000, 20000000],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 30000000 }, 5000000, 30000000, 30000000],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 20000000 }, 5000000, 20000000, 20000000],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 20000001 }, 5000000, 20000001, 20000001],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 19999999 }, 5000000, 19999999, 20000000],
                [{ maxPendingBytesPerConn: 500000000 }, 104857600, 500000000, 500000000],
                [{ maxPendingBytesPerConn: 419430400 }, 104857600, 419430400, 419430400],
                [{ maxPendingBytesPerConn: 419430399 }, 104857600, 419430399, 419430400],
                [{ maxMessageBytes: 2251799813685247 }, 2251799813685247, 2251799813685247, 9007199254740988],
                [{ maxMessageBytes: 2251799813685248 }, 2251799813685248, 2251799813685248, 9007199254740991],
                [{ maxMessageBytes: 9007199254740991 }, 9007199254740991, 9007199254740991, 9007199254740991],
                [{ maxPendingBytesPerConn: 9007199254740991 }, 104857600, 9007199254740991, 9007199254740991],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 4999999 }, 5000000, 5000000, 20000000],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 'bad' }, 5000000, 5000000, 20000000],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 30000000, maxPendingBytesTotal: 29999999 }, 5000000, 30000000, 30000000],
                [{ maxMessageBytes: 5000000, maxPendingBytesPerConn: 30000000, maxPendingBytesTotal: 30000001 }, 5000000, 30000000, 30000001],
            ]
            for (let r of tbl) {
                chk('server', r[0], { maxMessageBytes: r[1], maxPendingBytesPerConn: r[2], maxPendingBytesTotal: r[3] }, `server ${JSON.stringify(r[0])}`)
            }

            //maxMessageBytes低於chunkBytes而取預設時, 其後兩鍵隨預設
            chk('server', { chunkBytes: 30000, maxMessageBytes: 29999 }, { chunkBytes: 30000, maxMessageBytes: 104857600, maxPendingBytesPerConn: 104857600, maxPendingBytesTotal: 419430400 }, 'server maxMessageBytes低於chunkBytes')
        })

        //§7.3(9) 第 11 列
        it('maxPendingBytesTotal(伺服端): 下限為maxPendingBytesPerConn(含等於), 無效取預設, 數字字串轉為數值', function() {
            //FULL: maxMessageBytes=3000001, maxPendingBytesPerConn=4000002 → 預設max(12000004, 4000002)=12000004
            sweep('server', 'maxPendingBytesTotal', [], [
                [NONE, 12000004],
                [4000002, 4000002],
                [4000001, 12000004],
                [4000003, 4000003],
                [12000003, 12000003],
                [12000005, 12000005],
                [9007199254740991, 9007199254740991],
                [9007199254740992, 12000004],
                ['4000002', 4000002],
                [' 5000000 ', 5000000],
                ['4000001', 12000004],
                [0, 12000004],
                [-1, 12000004],
                [THROW, 12000004],
                ...bad(12000004),
            ])
        })

        //§7.3(9) 第 12 列
        it('maxInflightPerConn(伺服端): 預設64, 合法1～1024(兩端含), 越界與無效取預設, 數字字串轉為數值', function() {
            sweep('server', 'maxInflightPerConn', [], [
                [NONE, 64],
                [1, 1],
                [2, 2],
                [1023, 1023],
                [1024, 1024],
                [0, 64],
                [1025, 64],
                [-1, 64],
                ['100', 100],
                [' 512 ', 512],
                ['0', 64],
                ['1025', 64],
                [THROW, 64],
                ...bad(64),
            ])
        })

        it('maxConns(伺服端): 預設10000, 合法1～1000000(兩端含), 越界與無效取預設, 數字字串轉為數值', function() {
            sweep('server', 'maxConns', [], [
                [NONE, 10000],
                [1, 1],
                [2, 2],
                [999999, 999999],
                [1000000, 1000000],
                [0, 10000],
                [1000001, 10000],
                [-1, 10000],
                ['100', 100],
                [' 512 ', 512],
                ['0', 10000],
                ['1000001', 10000],
                [THROW, 10000],
                ...bad(10000),
            ])
        })

        //§7.3(9) 第 16 列
        it('timeout(客戶端): 預設300000, 合法0(不限)～2147483647(兩端含), 越界與無效取預設, 數字字串轉為數值, -0為0', function() {
            sweep('client', 'timeout', [], [
                [NONE, 300000],
                [0, 0],
                [-0, 0],
                [1, 1],
                [2147483646, 2147483646],
                [2147483647, 2147483647],
                [2147483648, 300000],
                [4294967296, 300000],
                [-1, 300000],
                [Number.MAX_SAFE_INTEGER, 300000],
                ['0', 0],
                ['-0', 0],
                [' 7 ', 7],
                ['5000', 5000],
                ['2147483647', 2147483647],
                ['2147483648', 300000],
                ['-1', 300000],
                [THROW, 300000],
                ...bad(300000),
            ])
        })

    })


    describe('回呼與字串、布林鍵', function() {

        //§7.3(9) 第 9 列
        it('onTrace與funLog(兩端): 可用回呼原函數回傳(不呼叫、不包裹), 兩鍵不互換', function() {
            for (let side of SIDES) {
                for (let key of ['onTrace', 'funLog']) {
                    for (let fn of CALLBACKS) {
                        let n = 0
                        let spy = (...args) => {
                            n += 1
                        }
                        let po = run({ ...FULL[side].opt, [key]: fn }, side)
                        assert.ok(po[key] === fn, `${side} ${key}: 須為原函數`)
                        let other = key === 'onTrace' ? 'funLog' : 'onTrace'
                        assert.ok(po[other] === FULL[side].opt[other], `${side} ${key}: 另一鍵不變`)
                        run({ [key]: spy }, side)
                        assert.strictEqual(n, 0, `${side} ${key}: 讀取時不呼叫回呼`)
                    }
                }
            }
        })

        //§7.3(9) 第 9 列
        it('onTrace與funLog(兩端): 預設與非可用回呼(非函數、async generator函數、已撤銷之函數Proxy、讀取拋錯)取null', function() {
            let invalids = ['fn', 'x', '', 1, 0, NaN, true, false, {}, [], { call() {} }, Symbol('s'), 8n, asyncGen, syncGen, null, undefined, NONE, THROW]
            for (let side of SIDES) {
                for (let key of ['onTrace', 'funLog']) {
                    let other = key === 'onTrace' ? 'funLog' : 'onTrace'
                    for (let v of invalids) {
                        sweep(side, key, [], [[v, null]])
                    }
                    let po = run({ ...omit(FULL[side].opt, [key]), [key]: revokedFn() }, side)
                    assert.ok(po[key] === null, `${side} ${key}: 已撤銷之函數Proxy取null`)
                    assert.ok(po[other] === FULL[side].opt[other], `${side} ${key}: 另一鍵不變`)
                }
            }
        })

        //§7.3(9) 第 10 列
        it('logDetail(兩端): 預設false, 布林true與false原值, 非布林(字串、數字、物件、包裝物件)取false', function() {
            for (let side of SIDES) {
                sweep(side, 'logDetail', [], [
                    [NONE, false],
                    [true, true],
                    [false, false],
                    ['true', false],
                    ['false', false],
                    ['yes', false],
                    [1, false],
                    [0, false],
                    ['', false],
                    [{}, false],
                    [[], false],
                    [[true], false],
                    [null, false],
                    [undefined, false],
                    [NaN, false],
                    [Symbol('s'), false],
                    [function() {}, false],
                    [Object(true), false],
                    [THROW, false],
                ])
            }
        })

        //§7.3(9) 第 14 列
        it('getToken(客戶端): 預設為呼叫得空字串之函數, 可用回呼原函數回傳(同步或非同步, 不呼叫)', function() {
            let po = chk('client', {}, {}, '預設')
            assert.strictEqual(typeof po.getToken, 'function')
            assert.strictEqual(po.getToken(), '')

            for (let fn of CALLBACKS) {
                let p = chk('client', { ...FULL.client.opt, getToken: fn }, FULL.client.exp, 'getToken回呼')
                assert.ok(p.getToken === fn, 'getToken須為原函數')
            }
            let n = 0
            let spy = () => {
                n += 1
                return 'tok'
            }
            run({ getToken: spy }, 'client')
            assert.strictEqual(n, 0, '讀取時不呼叫getToken')
        })

        //§7.3(9) 第 14 列
        it('getToken(客戶端): 非可用回呼(非函數、async generator函數、已撤銷之函數Proxy、讀取拋錯)取預設函數(呼叫得空字串)', function() {
            let invalids = ['tok', 'Bearer x', '', 1, 0, NaN, true, false, {}, [], { call() {} }, Symbol('s'), 8n, asyncGen, syncGen, null, undefined, NONE, THROW]
            for (let v of invalids.concat([revokedFn()])) {
                let opt = withKey(omit(FULL.client.opt, ['getToken']), 'getToken', v)
                let po = chk('client', opt, omit(FULL.client.exp, ['getToken']), `getToken=${lbl(v)}`)
                assert.strictEqual(typeof po.getToken, 'function', `getToken=${lbl(v)}: 為函數`)
                assert.notStrictEqual(po.getToken, fnToken, `getToken=${lbl(v)}: 非other之函數`)
                assert.strictEqual(po.getToken(), '', `getToken=${lbl(v)}: 預設函數呼叫得空字串`)
            }
        })

        //§7.3(9) 第 15 列
        it('tokenType(客戶端): 預設Bearer, 非空白字串原值, 非字串與空字串(含只有空白者)視為未給取Bearer', function() {
            sweep('client', 'tokenType', [], [
                [NONE, 'Bearer'],
                ['Token', 'Token'],
                ['Basic2', 'Basic2'],
                [' x ', ' x '], //含空白但非全空白: 原值
                ['a b', 'a b'],
                ['', 'Bearer'], //F6: 空字串視為未給(舊: 收下, authorization為' <權杖>')
                [' ', 'Bearer'],
                ['   ', 'Bearer'],
                ['\t', 'Bearer'],
                ['\n', 'Bearer'],
                [' \t\r\n ', 'Bearer'],
                [String.fromCharCode(0xa0), 'Bearer'], //不換行空白
                [String.fromCharCode(0x3000), 'Bearer'], //全形空白
                [String.fromCharCode(0xfeff), 'Bearer'], //BOM(String.prototype.trim視為空白)
                [String.fromCharCode(0x2028, 0x2029), 'Bearer'], //行與段分隔符
                [1, 'Bearer'],
                [0, 'Bearer'],
                [true, 'Bearer'],
                [false, 'Bearer'],
                [{}, 'Bearer'],
                [[], 'Bearer'],
                [['Basic'], 'Bearer'],
                [null, 'Bearer'],
                [undefined, 'Bearer'],
                [NaN, 'Bearer'],
                [Symbol('s'), 'Bearer'],
                [function() {}, 'Bearer'],
                [Object('Basic'), 'Bearer'],
                [8n, 'Bearer'],
                [THROW, 'Bearer'],
            ])
        })

    })


    describe('verifyConn(伺服端)', function() {

        //§7.3(9) 第 13 列
        it('未給(省略、undefined、null): verifyConn為null、verifyDenyAll為false、errs為空陣列', function() {
            for (let v of [NONE, undefined, null]) {
                let po = chk('server', withKey({}, 'verifyConn', v), {}, `verifyConn=${lbl(v)}`)
                assert.strictEqual(po.verifyConn, null)
                assert.strictEqual(po.verifyDenyAll, false)
                eq(po.errs, [], `verifyConn=${lbl(v)} errs`)
                sweep('server', 'verifyConn', [], [[v, null, { verifyDenyAll: false, errs: [] }]])
            }
        })

        //§7.3(9) 第 13 列
        it('給函數: 原函數回傳、不呼叫、verifyDenyAll為false、errs為空陣列', function() {
            for (let fn of CALLBACKS) {
                let po = chk('server', { ...FULL.server.opt, verifyConn: fn }, { ...FULL.server.exp, verifyConn: fn }, 'verifyConn回呼')
                assert.ok(po.verifyConn === fn, 'verifyConn須為原函數')
                assert.strictEqual(po.verifyDenyAll, false)
                eq(po.errs, [], 'errs')
            }
            let n = 0
            let spy = () => {
                n += 1
                return true
            }
            run({ verifyConn: spy }, 'server')
            assert.strictEqual(n, 0, '讀取時不呼叫verifyConn')
        })

        //§7.3(9) 第 13 列
        it('給了而非可用回呼(字串、數字、0、空字串、false、物件、async generator函數、已撤銷之函數Proxy): 全部拒絕且errs恰為一則固定訊息', function() {
            let invalids = ['x', 'function', '', 0, 1, -1, NaN, false, true, {}, [], [fnVerify], { call: fnVerify }, Symbol('s'), 8n, asyncGen, syncGen, Object('x')]
            for (let v of invalids) {
                let po = chk('server', { verifyConn: v }, { verifyConn: null, verifyDenyAll: true, errs: [MSG_VERIFY] }, `verifyConn=${lbl(v)}`)
                assert.strictEqual(po.errs.length, 1)

                //其餘鍵不受影響(整份比對)
                chk('server', { ...FULL.server.opt, verifyConn: v }, { ...FULL.server.exp, verifyConn: null, verifyDenyAll: true, errs: [MSG_VERIFY] }, `FULL verifyConn=${lbl(v)}`)
            }
            let po = run({ verifyConn: revokedFn() }, 'server')
            assert.ok(po.verifyConn === null, '已撤銷之函數Proxy: verifyConn為null')
            assert.ok(po.verifyDenyAll === true, '已撤銷之函數Proxy: 全拒')
            assert.ok(po.errs.length === 1 && po.errs[0] === MSG_VERIFY, '已撤銷之函數Proxy: errs為固定訊息')
        })

        //§7.3(9) 第 13 列
        it('讀取拋錯(getter拋錯): 同樣全部拒絕且errs恰為一則固定訊息, 其餘鍵不受影響', function() {
            chk('server', withKey({}, 'verifyConn', THROW), { verifyConn: null, verifyDenyAll: true, errs: [MSG_VERIFY] }, 'verifyConn getter拋錯')
            chk('server', withKey(FULL.server.opt, 'verifyConn', THROW), { ...FULL.server.exp, verifyConn: null, verifyDenyAll: true, errs: [MSG_VERIFY] }, 'FULL verifyConn getter拋錯')
        })

        //§7.3(9) 第 13 列
        it('errs每次呼叫為新陣列(改動其一不影響另一次之結果)', function() {
            let a = run({ verifyConn: 'x' }, 'server')
            let b = run({ verifyConn: 'x' }, 'server')
            assert.notStrictEqual(a.errs, b.errs)
            a.errs.push('other')
            eq(b.errs, [MSG_VERIFY], '另一次之errs')
            let c = run({}, 'server')
            let d = run({}, 'server')
            assert.notStrictEqual(c.errs, d.errs)
            c.errs.push('other')
            eq(d.errs, [], '未給時另一次之errs')
        })

        //§7.3(9) 第 13 列
        it('客戶端不含verifyConn、verifyDenyAll、errs, 給了非函數之verifyConn亦不拋', function() {
            for (let v of [NONE, undefined, null, 'x', 0, {}, fnVerify, THROW]) {
                let po = chk('client', withKey({}, 'verifyConn', v), {}, `client verifyConn=${lbl(v)}`)
                for (let k of ['verifyConn', 'verifyDenyAll', 'errs']) {
                    assert.strictEqual(k in po, false, `client verifyConn=${lbl(v)}: 不含${k}`)
                }
            }
        })

    })


    describe('端別專屬之鍵', function() {

        //§7.3(9) 第 11 列
        //§7.3(9) 第 12 列
        //§7.3(9) 第 13 列
        it('客戶端之回傳不含伺服端專屬鍵(maxPendingBytesTotal、maxInflightPerConn、maxConns、verifyConn), 且不受其值影響', function() {
            let opt = { ...FULL.client.opt, maxPendingBytesTotal: 9000003, maxInflightPerConn: 77, maxConns: 8888, verifyConn: fnVerify }
            let po = chk('client', opt, FULL.client.exp, 'client含伺服端鍵')
            for (let k of ['maxPendingBytesTotal', 'maxInflightPerConn', 'maxConns', 'verifyConn']) {
                assert.strictEqual(k in po, false, `client不含${k}`)
            }
        })

        //§7.3(9) 第 14 列
        //§7.3(9) 第 15 列
        //§7.3(9) 第 16 列
        it('伺服端之回傳不含客戶端專屬鍵(getToken、tokenType、timeout), 且不受其值影響', function() {
            let opt = { ...FULL.server.opt, getToken: fnToken, tokenType: 'Basic', timeout: 34567 }
            let po = chk('server', opt, FULL.server.exp, 'server含客戶端鍵')
            for (let k of ['getToken', 'tokenType', 'timeout']) {
                assert.strictEqual(k in po, false, `server不含${k}`)
            }
        })

    })


    describe('整體契約', function() {

        //§7.3(9) 第 3 列
        //§7.3(9) 第 4 列
        //§7.3(9) 第 5 列
        //§7.3(9) 第 6 列
        //§7.3(9) 第 7 列
        //§7.3(9) 第 8 列
        //§7.3(9) 第 9 列
        //§7.3(9) 第 10 列
        //§7.3(9) 第 11 列
        //§7.3(9) 第 12 列
        //§7.3(9) 第 13 列
        it('伺服端: 各鍵給逐鍵相異之合法值, 整份回傳逐鍵相符', function() {
            let po = chk('server', FULL.server.opt, FULL.server.exp, 'server全給')
            assert.ok(po.onTrace === fnTrace && po.funLog === fnLog && po.verifyConn === fnVerify, '回呼為原函數且不互換')
        })

        //§7.3(9) 第 3 列
        //§7.3(9) 第 4 列
        //§7.3(9) 第 5 列
        //§7.3(9) 第 6 列
        //§7.3(9) 第 7 列
        //§7.3(9) 第 8 列
        //§7.3(9) 第 9 列
        //§7.3(9) 第 10 列
        //§7.3(9) 第 14 列
        //§7.3(9) 第 15 列
        //§7.3(9) 第 16 列
        it('客戶端: 各鍵給逐鍵相異之合法值, 整份回傳逐鍵相符', function() {
            let po = chk('client', FULL.client.opt, FULL.client.exp, 'client全給')
            assert.ok(po.onTrace === fnTrace && po.funLog === fnLog && po.getToken === fnToken, '回呼為原函數且不互換')
        })

        //§7.3(9) 第 3 列
        //§7.3(9) 第 4 列
        //§7.3(9) 第 5 列
        //§7.3(9) 第 6 列
        //§7.3(9) 第 7 列
        //§7.3(9) 第 8 列
        //§7.3(9) 第 9 列
        //§7.3(9) 第 10 列
        //§7.3(9) 第 11 列
        //§7.3(9) 第 12 列
        //§7.3(9) 第 13 列
        //§7.3(9) 第 14 列
        //§7.3(9) 第 15 列
        //§7.3(9) 第 16 列
        it('各鍵同時給無效值: 全部取各自之預設(伺服端verifyConn全拒), 未給(空opt)、opt非一般物件時亦全為預設', function() {
            let junkS = {
                chunkBytes: 1,
                maxMessageBytes: 'x',
                maxPendingPerConn: 0,
                maxPendingBytesPerConn: -5,
                maxPendingBytesTotal: {},
                maxInflightPerConn: 9999,
                maxConns: 1000001,
                window: 99,
                ackTimeoutMs: 5,
                partialTtlMs: 'y',
                onTrace: 'z',
                funLog: 1,
                logDetail: 'true',
                verifyConn: 'f',
            }
            chk('server', junkS, { verifyConn: null, verifyDenyAll: true, errs: [MSG_VERIFY] }, 'server全無效')
            let junkC = {
                chunkBytes: 1,
                maxMessageBytes: 'x',
                maxPendingPerConn: 0,
                maxPendingBytesPerConn: -5,
                window: 99,
                ackTimeoutMs: 5,
                partialTtlMs: 'y',
                onTrace: 'z',
                funLog: 1,
                logDetail: 'true',
                getToken: 'g',
                tokenType: 2,
                timeout: -1,
            }
            chk('client', junkC, {}, 'client全無效')
            for (let side of SIDES) {
                chk(side, {}, {}, `${side} 空opt`)
                for (let o of [undefined, null, [], 'str', 5, () => 1]) {
                    chk(side, o, {}, `${side} opt=${lbl(o)}`)
                }
            }
        })

        it('回傳之鍵集合恰如規格(伺服端含verifyConn、verifyDenyAll、errs, 客戶端含getToken、tokenType、timeout, 兩端皆含debug), 與是否給鍵無關', function() {
            for (let side of SIDES) {
                for (let opt of [{}, FULL[side].opt, { ...FULL[side].opt, debug: true, funLog: () => 1 }]) {
                    let po = run(opt, side)
                    eq(Object.keys(po).sort(), PO_KEYS[side], `${side} 鍵集合`)
                }
            }
        })

        it('debug反映opt.debug: 恰為true時為true, 其餘(字串、數字、false、null、未給、物件)為false', function() {
            for (let side of SIDES) {
                let calls = capWarn(() => {
                    let po = chk(side, { debug: true }, { debug: true }, `${side} debug=true`)
                    assert.strictEqual(po.debug, true)
                })
                assert.strictEqual(calls.length, 0, `${side} 無無效鍵時不輸出警告`)
                for (let v of [false, 'true', 'yes', 1, 0, {}, [], null, undefined, NaN]) {
                    let po = chk(side, { debug: v }, { debug: false }, `${side} debug=${lbl(v)}`)
                    assert.strictEqual(po.debug, false)
                }
                let po = chk(side, withKey({}, 'debug', THROW), { debug: false }, `${side} debug getter拋錯`)
                assert.strictEqual(po.debug, false)
            }
        })

        it('不改寫呼叫端之opt(凍結之opt亦可), 同一份opt重複呼叫之結果相同', function() {
            for (let side of SIDES) {
                let srcs = [
                    FULL[side].opt,
                    { ...FULL[side].opt, chunkBytes: 'bad', window: 99, verifyConn: 'x', getToken: 'x' },
                    {},
                    { strSplitLength: undefined, debug: true, funLog: () => 1 },
                ]
                for (let src of srcs) {
                    let opt = Object.freeze({ ...src })
                    let keysBefore = Reflect.ownKeys(opt)
                    let snap = { ...opt }
                    let a = run(opt, side)
                    let b = run(opt, side)
                    eq({ ...opt }, snap, `${side} opt內容`)
                    eq(Reflect.ownKeys(opt), keysBefore, `${side} opt之鍵`)
                    assert.strictEqual(Object.isFrozen(opt), true)
                    eq(norm(a), norm(b), `${side} 重複呼叫`)
                    assert.notStrictEqual(a, b)
                }

                //拋錯之路徑亦不改寫
                let bad1 = Object.freeze({ strSplitLength: 5, chunkBytes: 20000 })
                assert.throws(() => run(bad1, side), { message: MSG_STR })
                eq({ ...bad1 }, { strSplitLength: 5, chunkBytes: 20000 }, `${side} 拋錯後opt`)
            }
        })

    })


    describe('每鍵只讀一次(V11)', function() {

        it('各鍵(含strSplitLength、token、verifyConn)給合法值時各讀1次', function() {
            for (let side of SIDES) {
                let vals = { ...FULL[side].opt, strSplitLength: undefined }
                if (side === 'client') {
                    vals.token = null
                }
                let { opt, counts } = countedOpt(vals)
                chk(side, opt, FULL[side].exp, `${side} 合法值`)
                for (let k of Object.keys(vals)) {
                    assert.strictEqual(counts[k], 1, `${side} ${k}讀取次數`)
                }
            }
        })

        it('各鍵給無效值或讀取拋錯時仍各讀1次(含verifyConn)', function() {
            for (let side of SIDES) {
                let vals = {}
                let nonStr = ['tokenType', 'getToken', 'verifyConn', 'onTrace', 'funLog', 'logDetail']
                for (let k of OPT_KEYS[side]) {
                    vals[k] = nonStr.includes(k) ? 12345 : 'bad'
                }
                vals.window = THROW
                vals.chunkBytes = THROW
                if (side === 'server') {
                    vals.verifyConn = THROW
                }
                vals.strSplitLength = null
                if (side === 'client') {
                    vals.token = undefined
                }
                let { opt, counts } = countedOpt(vals)
                let po = run(opt, side)
                for (let k of Object.keys(vals)) {
                    assert.strictEqual(counts[k], 1, `${side} ${k}讀取次數`)
                }
                assert.strictEqual(po.chunkBytes, 524288)
                assert.strictEqual(po.window, 4)
            }
        })

        it('以同一個rd建立後, 轉接層另讀傳輸鍵不受影響, 且rd之debug與opt.debug一致(單一讀取處)', function() {
            let { opt, counts } = countedOpt({ ...FULL.server.opt, url: 'x' })
            let rd = getOptReader(TAG, opt)
            let po = readSessionOpt(rd, 'server')
            assert.strictEqual(rd.read('url'), 'x')
            assert.strictEqual(counts.url, 1)
            assert.strictEqual(counts.chunkBytes, 1)
            assert.strictEqual(po.debug, rd.debug)
        })

    })


    describe('SESSION_OPT_KEYS(本函數於各端所讀之全部鍵)', function() {

        let SESSION_OPT_KEYS = WConvercr.SESSION_OPT_KEYS

        //readKeysOf, 以記錄讀取之rd替身取得該端實際讀取之鍵(含已移除之鍵與debug以外之全部讀取方法)
        function readKeysOf(side) {
            let got = new Set()
            let rd = getOptReader(TAG, {})
            let spy = (...a) => {
                got.add(a[0])
                return rd(...a)
            }
            for (let k of ['int', 'num', 'status', 'read', 'warn', 'strict', 'strictInt']) {
                spy[k] = (...a) => {
                    got.add(a[0])
                    return rd[k](...a)
                }
            }
            spy.debug = rd.debug
            readSessionOpt(spy, side)
            return [...got].sort()
        }

        it('兩端各為字串陣列且不重複, 恰為該端實際讀取之鍵(含已移除之鍵)', function() {
            assert.deepStrictEqual(Object.keys(SESSION_OPT_KEYS), ['server', 'client'])
            for (let side of SIDES) {
                let ks = SESSION_OPT_KEYS[side]
                assert.ok(Array.isArray(ks))
                assert.strictEqual(new Set(ks).size, ks.length, side)
                assert.deepStrictEqual([...ks].sort(), readKeysOf(side), side)
            }
            assert.ok(SESSION_OPT_KEYS.client.includes('token'))
            assert.ok(!SESSION_OPT_KEYS.server.includes('token'))
            assert.ok(SIDES.every((side) => SESSION_OPT_KEYS[side].includes('strSplitLength')))
        })

        it('整體與各端之陣列皆凍結(使用端不得改動共用之清單)', function() {
            assert.ok(Object.isFrozen(SESSION_OPT_KEYS))
            assert.ok(SIDES.every((side) => Object.isFrozen(SESSION_OPT_KEYS[side])))
        })

        it('作為getOptReader之known: 該端全部鍵皆不被提示, 其餘鍵(拼錯者)被提示', function() {
            for (let side of SIDES) {
                getOptReader.resetWarned()
                let msgs = []
                let opt = { debug: true, funLog: (m) => msgs.push(m), prot: 1 }
                for (let k of SESSION_OPT_KEYS[side]) {
                    if (k !== 'funLog') {
                        opt[k] = undefined
                    }
                }
                getOptReader(TAG, opt, { known: SESSION_OPT_KEYS[side] })
                assert.deepStrictEqual(msgs, [`[${TAG}] invalid opt.prot: unknown option, ignored`], side)
            }
        })

    })

    describe('rd與side之檢查', function() {

        it('rd非讀取器(undefined、null、{}、字串、數字、缺int/status/read/warn之函數)同步throw invalid rd', function() {
            let fakes = [undefined, null, {}, 'rd', 5, true, [], () => 0]
            let methods = ['int', 'status', 'read', 'warn']
            for (let m of methods) {
                let f = () => undefined
                for (let k of methods) {
                    if (k !== m) {
                        f[k] = () => undefined
                    }
                }
                fakes.push(f) //缺一個方法
            }
            for (let m of methods) {
                let f = () => undefined
                for (let k of methods) {
                    f[k] = k === m ? 5 : () => undefined
                }
                fakes.push(f) //方法非函數
            }
            for (let f of fakes) {
                for (let side of SIDES) {
                    assert.throws(() => readSessionOpt(f, side), (err) => {
                        assert.ok(err instanceof Error)
                        assert.strictEqual(err.message, MSG_RD, `rd=${lbl(f)} side=${side}`)
                        return true
                    })
                }
            }
            assert.throws(() => readSessionOpt(), { message: MSG_RD })
        })

        it('side非server/client(undefined、null、Server、CLIENT、空字串、前後空白、數字、物件、陣列)同步throw invalid side', function() {
            let vals = [undefined, null, 'Server', 'CLIENT', 'Client', '', ' server', 'server ', 'serverr', 'srv', 0, 1, true, {}, ['server']]
            for (let v of vals) {
                assert.throws(() => readSessionOpt(getOptReader(TAG, {}), v), (err) => {
                    assert.ok(err instanceof Error)
                    assert.strictEqual(err.message, MSG_SIDE, `side=${lbl(v)}`)
                    return true
                })
            }
            assert.throws(() => readSessionOpt(getOptReader(TAG, {})), { message: MSG_SIDE })
        })

        it('兩者皆無效時先報rd(以實作為準, 規格未指定), side無效時不讀任何鍵(含strSplitLength, 不報已移除之鍵)', function() {
            assert.throws(() => readSessionOpt({}, 'bad'), { message: MSG_RD })
            assert.throws(() => readSessionOpt(undefined), { message: MSG_RD })
            let { opt, counts } = countedOpt({ ...FULL.client.opt, strSplitLength: 5, token: 'x' })
            assert.throws(() => run(opt, 'bad'), { message: MSG_SIDE })
            for (let k of Object.keys(counts)) {
                assert.strictEqual(counts[k], 0, `${k}不應被讀取`)
            }
        })

        it('合法之rd與side(server、client)皆可執行', function() {
            for (let side of SIDES) {
                let po = readSessionOpt(getOptReader(TAG, {}), side)
                assert.strictEqual(typeof po, 'object')
                assert.notStrictEqual(po, null)
            }
        })

    })


    describe('警告(debug)', function() {

        it('opt.debug為true時, 無效鍵各警告一則且不含值(字串值與數值皆然), 他端專屬鍵不警告', function() {
            let keys = {
                server: ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'maxConns', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'logDetail', 'verifyConn'],
                client: ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'logDetail', 'getToken', 'tokenType', 'timeout'],
            }
            let others = {
                server: ['getToken', 'tokenType', 'timeout'],
                client: ['verifyConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'maxConns'],
            }
            let leaks = ['zz-sentinel', '987654321', '87654321']
            for (let side of SIDES) {
                for (let mode of ['str', 'num']) {
                    getOptReader.resetWarned()
                    let opt = {}
                    for (let k of keys[side].concat(others[side])) {
                        if (mode === 'str') {
                            opt[k] = k === 'tokenType' ? 87654321 : `zz-sentinel-${k}`
                        }
                        else {
                            opt[k] = -987654321
                        }
                    }
                    let { po, msgs, infos } = runWarn(opt, side)
                    assert.strictEqual(po.debug, true)
                    assert.strictEqual(msgs.length, keys[side].length, `${side} ${mode} 警告數: ${msgs.join(' | ')}`)
                    for (let m of msgs) {
                        assert.ok(/^\[unit-opt\] invalid opt\.\w+: must be /.test(m), `${side} ${mode} 訊息格式`)
                        for (let s of leaks) {
                            assert.strictEqual(m.includes(s), false, `${side} ${mode} 訊息不得含值`)
                        }
                    }
                    eq(infos.map((i) => i.key).sort(), keys[side].slice().sort(), `${side} ${mode} 警告之鍵`)
                    for (let i of infos) {
                        assert.strictEqual(i.fn, TAG)
                        assert.strictEqual(i.reason, 'invalid')
                    }
                    for (let k of keys[side]) {
                        assert.strictEqual(msgs.filter((m) => m.includes(`invalid opt.${k}:`)).length, 1, `${side} ${mode} ${k}警告一則`)
                    }
                    for (let k of others[side]) {
                        assert.strictEqual(msgs.some((m) => m.includes(`invalid opt.${k}:`)), false, `${side} ${mode} ${k}非本端之鍵不警告`)
                    }
                }
            }
        })

        it('無效值之警告尾句為「using default <預設描述>」: getToken、onTrace、funLog為none, logDetail為false, tokenType為\'Bearer\'', function() {
            //[端, 鍵, 無效值, 預期警告全文]
            let cases = [
                ['client', 'getToken', 5, `[${TAG}] invalid opt.getToken: must be a function, using default none`],
                ['server', 'onTrace', 5, `[${TAG}] invalid opt.onTrace: must be a function, using default none`],
                ['client', 'onTrace', 'x', `[${TAG}] invalid opt.onTrace: must be a function, using default none`],
                ['server', 'maxConns', 0, `[${TAG}] invalid opt.maxConns: must be an integer from 1 to 1000000, using default 10000`],
                ['server', 'logDetail', 'x', `[${TAG}] invalid opt.logDetail: must be a boolean, using default false`],
                ['client', 'logDetail', 1, `[${TAG}] invalid opt.logDetail: must be a boolean, using default false`],
                ['client', 'tokenType', 5, `[${TAG}] invalid opt.tokenType: must be a non-blank string, using default 'Bearer'`],
                ['client', 'tokenType', '', `[${TAG}] invalid opt.tokenType: must be a non-blank string, using default 'Bearer'`], //F6
                ['client', 'tokenType', '  ', `[${TAG}] invalid opt.tokenType: must be a non-blank string, using default 'Bearer'`], //F6
            ]
            for (let [side, key, val, text] of cases) {
                getOptReader.resetWarned()
                let r = runWarn({ [key]: val }, side)
                assert.strictEqual(r.msgs.length, 1, `${side} ${key} 警告數`)
                assert.strictEqual(r.msgs[0], text, `${side} ${key} 警告全文`)
            }
            //funLog本身無效時無從呼叫, 警告改走console.warn
            for (let side of SIDES) {
                getOptReader.resetWarned()
                let calls = capWarn(() => run({ debug: true, funLog: 'x' }, side))
                assert.strictEqual(calls.length, 1, `${side} funLog警告數`)
                assert.strictEqual(calls[0].join(' '), `[${TAG}] invalid opt.funLog: must be a function, using default none`)
            }
        })

        it('讀取拋錯之鍵警告原因為unreadable', function() {
            let r = runWarn(withKey({}, 'window', THROW), 'server')
            assert.strictEqual(r.po.window, 4)
            assert.strictEqual(r.msgs.length, 1)
            assert.ok(r.msgs[0].includes('invalid opt.window:'))
            assert.strictEqual(r.infos[0].key, 'window')
            assert.strictEqual(r.infos[0].reason, 'unreadable')
        })

        it('合法值、未給之鍵(含verifyConn未給或為函數)與已移除之鍵為undefined/null時不警告', function() {
            for (let side of SIDES) {
                let a = runWarn(FULL[side].opt, side)
                eq(a.msgs, [], `${side} 合法值`)
                let b = runWarn({}, side)
                eq(b.msgs, [], `${side} 空opt`)
                let c = runWarn({ strSplitLength: undefined, token: null, verifyConn: null }, side)
                eq(c.msgs, [], `${side} undefined/null`)
            }
        })

        it('verifyConn給了而非可用回呼時警告不含值', function() {
            let r = runWarn({ verifyConn: 'zz-sentinel-v' }, 'server')
            assert.strictEqual(r.po.verifyDenyAll, true)
            assert.strictEqual(r.msgs.length, 1)
            assert.ok(r.msgs[0].includes('invalid opt.verifyConn:'))
            assert.strictEqual(r.msgs[0].includes('zz-sentinel'), false)
            getOptReader.resetWarned()
            let t = runWarn(withKey({}, 'verifyConn', THROW), 'server')
            assert.strictEqual(t.po.verifyDenyAll, true)
            assert.strictEqual(t.msgs.length, 1)
            assert.ok(t.msgs[0].includes('invalid opt.verifyConn:'))
        })

        it('opt.debug非true(字串、數字、false、未給)時不輸出任何警告(funLog與console.warn皆無)', function() {
            for (let side of SIDES) {
                for (let dv of ['true', 1, false, null, undefined, {}, NONE]) {
                    getOptReader.resetWarned()
                    let msgs = []
                    let opt = withKey({ chunkBytes: 'zz-sentinel-c', window: 99, funLog: (m) => msgs.push(m) }, 'debug', dv)
                    if (side === 'server') {
                        opt.verifyConn = 'x'
                    }
                    let calls = capWarn(() => {
                        let po = run(opt, side)
                        assert.strictEqual(po.debug, false)
                        assert.strictEqual(po.chunkBytes, 524288)
                    })
                    assert.strictEqual(msgs.length, 0, `${side} debug=${lbl(dv)} funLog不應被呼叫`)
                    assert.strictEqual(calls.length, 0, `${side} debug=${lbl(dv)} console.warn不應被呼叫`)
                }
            }
        })

        it('opt.debug為true而未給funLog時以console.warn輸出, 訊息不含值', function() {
            for (let side of SIDES) {
                getOptReader.resetWarned()
                let po
                let calls = capWarn(() => {
                    po = run({ debug: true, chunkBytes: 'zz-sentinel-c' }, side)
                })
                assert.strictEqual(po.chunkBytes, 524288)
                assert.strictEqual(calls.length, 1, `${side} console.warn次數`)
                assert.strictEqual(typeof calls[0][0], 'string')
                assert.ok(calls[0][0].includes('invalid opt.chunkBytes:'))
                assert.strictEqual(calls[0][0].includes('zz-sentinel'), false)
            }
        })

    })

})
