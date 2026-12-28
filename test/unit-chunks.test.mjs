import assert from 'assert'
import vm from 'vm'
import { splitBytes, maxChunks, sendChunks, ACK_CODES, ERR_CODES } from '../src/WConvercr.mjs'
import createFakeTimer from './tools/fakeTimer.mjs'


//本檔對應 行為表(5)splitBytes、(6)maxChunks、(8)sendChunks(與傳輸無關, 以假時鐘驅動, 不等待真實時間)
//註解「§7.3(n) 第 k 列」標明該案涵蓋之行為表列; 未標列者為表外之補充(opt驗證、傳入值之邊界、JSDoc載明之行為)


//SELF, 收集器自驗用之拒絕值(file層級之收集器遇到它即略過)
let SELF = new Error('collector self check')


//mkData, 逐筆相異之位元組(取 (i*7+salt+3) % 251, 251為質數, 使切片位移錯誤可被抓到)
function mkData(n, salt = 0) {
    return new Uint8Array(n).map((x, i) => (i * 7 + salt + 3) % 251)
}


//expectAt, mkData(n) 第 i 個位元組之期望值(獨立於 mkData 之實作)
function expectAt(i, salt = 0) {
    return (i * 7 + salt + 3) % 251
}


//lab, 斷言訊息用之值標籤(不展開值, 已撤銷之Proxy亦不拋錯)
function lab(v) {
    try {
        if (Object.is(v, -0)) {
            return '-0'
        }
        if (typeof v === 'bigint') {
            return `${v}n`
        }
        if (typeof v === 'string') {
            return JSON.stringify(v.length > 20 ? v.slice(0, 20) + '...' : v)
        }
        if (typeof v === 'object' && v !== null) {
            return Object.prototype.toString.call(v)
        }
        return String(v)
    }
    catch (e) {
        return '(unreadable)'
    }
}


//throwsMsg, 同步拋出Error且訊息恰為msg
function throwsMsg(fn, msg, label = '') {
    let thrown = null
    try {
        fn()
    }
    catch (e) {
        thrown = e
    }
    assert.ok(thrown !== null, `應同步拋錯 ${label}`)
    assert.ok(thrown instanceof Error, `拋出者應為Error ${label}`)
    assert.strictEqual(thrown.message, msg, label)
}


//throwsPrefix, 同步拋出Error且訊息以prefix起首
function throwsPrefix(fn, prefix, label = '') {
    let thrown = null
    try {
        fn()
    }
    catch (e) {
        thrown = e
    }
    assert.ok(thrown !== null, `應同步拋錯 ${label}`)
    assert.ok(thrown instanceof Error, `拋出者應為Error ${label}`)
    assert.strictEqual(thrown.message.startsWith(prefix), true, `${label} 實際訊息: ${thrown.message}`)
}


//tick, 讓出事件迴圈一輪
function tick() {
    return new Promise((resolve) => setImmediate(resolve))
}


//outcome, 把promise之落定轉為值(不產生未處理之拒絕); 讓出一輪事件迴圈仍未落定者回傳 { hung: true }(使懸置之缺陷以斷言失敗呈現, 不以逾時呈現)
function outcome(p) {
    return Promise.race([
        p.then((v) => ({ ok: true, v }), (e) => ({ ok: false, e })),
        tick().then(() => ({ hung: true }))
    ])
}


//revokedProxy, 已撤銷之Proxy(讀取即拋錯)
function revokedProxy(target = {}) {
    let r = Proxy.revocable(target, {})
    r.revoke()
    return r.proxy
}


//collectUnhandled, 於fn執行期間收集unhandledRejection(結束後讓出兩輪事件迴圈再取; 同一拒絕可能收到多次, 只斷言為空)
async function collectUnhandled(fn) {
    let got = []
    let h = (reason) => got.push(reason)
    process.on('unhandledRejection', h)
    try {
        await fn()
        await tick()
        await tick()
    }
    finally {
        process.off('unhandledRejection', h)
    }
    return got
}


//recTimer, 假時鐘之記錄版(記錄每次setTimeout之毫秒數)
function recTimer() {
    let t = createFakeTimer()
    let sets = []
    return {
        setTimeout: (fn, ms) => {
            sets.push(ms)
            return t.setTimeout(fn, ms)
        },
        clearTimeout: (id) => t.clearTimeout(id),
        advance: (ms) => t.advance(ms),
        now: () => t.now(),
        pending: () => t.pending(),
        sets,
    }
}


//withGlobalTimer, 於fn(同步)執行期間以假時鐘取代全域setTimeout與clearTimeout(測未給或無效timer時用全域計時器, 不起真實計時器)
function withGlobalTimer(fn) {
    let ft = createFakeTimer()
    let st = globalThis.setTimeout
    let ct = globalThis.clearTimeout
    globalThis.setTimeout = ft.setTimeout
    globalThis.clearTimeout = ft.clearTimeout
    try {
        return fn(ft)
    }
    finally {
        globalThis.setTimeout = st
        globalThis.clearTimeout = ct
    }
}


//mk, 建立sendChunks與記錄用之夾具; hook(meta, chunk, ack, k)可於emit內同步ack、回傳false或拋錯(未給則回傳true)
function mk(n, over = {}, hook = null) {
    let timer = recTimer()
    let sent = []
    let acks = []
    let traces = []
    let prog = []
    let src = mkData(n)
    let s = sendChunks({
        id: 'm',
        bytes: src,
        chunkBytes: 4,
        window: 2,
        ackTimeoutMs: 1000,
        timer,
        emit: (meta, chunk, ack) => {
            sent.push({ meta, chunk: Array.from(chunk) })
            acks.push(ack)
            return hook === null ? true : hook(meta, chunk, ack, sent.length)
        },
        onAck: (p, t) => prog.push([p, t]),
        trace: (type, info) => traces.push([type, info]),
        ...over,
    })
    return { s, timer, sent, acks, traces, prog, src }
}


//evs, 取某type之trace事件內容
function evs(h, type) {
    return h.traces.filter((e) => e[0] === type).map((e) => e[1])
}


//ACK_LIST, 規格載明之10個線上碼(逐字)
let ACK_LIST = [
    'protocol error',
    'message too large',
    'too many pending',
    'server busy',
    'partial expired',
    'permission denied',
    'no handler',
    'handler error',
    'invalid func: must be a non-empty string',
    'invalid output: must be serializable',
]


//BAD_POS, 非正安全整數之值
let BAD_POS = [0, -1, -4, 1.5, NaN, Infinity, -Infinity, -0, '4', '', undefined, null, true, [4], {}, 4n, Number.MAX_SAFE_INTEGER + 1]


describe('unit-chunks', function() {

    let unhandledAll = []
    let onUnhandled = (reason) => unhandledAll.push(reason)

    before(function() {
        process.on('unhandledRejection', onUnhandled)
    })

    after(function() {
        process.off('unhandledRejection', onUnhandled)
        //整個檔案執行期間不得有未處理之拒絕(sendChunks之promise、onAck回傳之拒絕皆須被隔離)
        assert.deepStrictEqual(unhandledAll.filter((r) => r !== SELF), [])
    })

    it('收集器自驗: 未處理之拒絕確實被collectUnhandled收到(使「未收到」才有意義)', async function() {
        let got = await collectUnhandled(() => {
            Promise.reject(SELF)
        })
        assert.strictEqual(got.length >= 1, true)
        assert.strictEqual(got[0], SELF)
    })

    describe('splitBytes(行為表(5))', function() {

        //§7.3(5) 第 1 列
        it('片數ceil(n/c)、末片 ≤ c其餘恰為c、串接還原; 各片為原ArrayBuffer之子視圖(位移 = 起點)', function() {
            let sizes = [1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 100, 251, 1000]
            let cs = [1, 2, 3, 4, 5, 8, 16, 17, 99, 100, 101, 1024]
            for (let n of sizes) {
                for (let c of cs) {
                    let u = mkData(n)
                    let ps = splitBytes(u, c)
                    let k = Math.floor((n + c - 1) / c) //ceil(n/c)之整數算法
                    let label = `n=${n} c=${c}`
                    assert.strictEqual(Array.isArray(ps), true, label)
                    assert.strictEqual(ps.length, k, label)
                    for (let i = 0; i < k; i++) {
                        let want = i < k - 1 ? c : n - (k - 1) * c
                        assert.strictEqual(ps[i].length, want, `${label} 第${i}片長`)
                        assert.strictEqual(ps[i].length >= 1 && ps[i].length <= c, true, `${label} 第${i}片 1～c`)
                        assert.strictEqual(ps[i].buffer, u.buffer, `${label} 第${i}片同一ArrayBuffer`)
                        assert.strictEqual(ps[i].byteOffset, u.byteOffset + i * c, `${label} 第${i}片位移`)
                        for (let j = 0; j < want; j++) {
                            assert.strictEqual(ps[i][j], expectAt(i * c + j), `${label} 第${i}片第${j}位元組`)
                        }
                    }
                }
            }
        })

        //§7.3(5) 第 1 列
        it('子視圖不複製: 修改原位元組後子視圖跟著變(反之亦然), 各片互不重疊', function() {
            let u = mkData(10)
            let ps = splitBytes(u, 4)
            assert.deepStrictEqual(ps.map((p) => p.length), [4, 4, 2])
            u[5] = 200
            assert.strictEqual(ps[1][1], 200)
            ps[2][0] = 201
            assert.strictEqual(u[8], 201)
            ps[0][3] = 202
            assert.strictEqual(u[3], 202)
            assert.strictEqual(u[4], expectAt(4)) //相鄰片之首位元組不受影響
            assert.strictEqual(ps[1][0], expectAt(4))
        })

        //§7.3(5) 第 1 列
        it('n為c之整數倍不多出空片; n=0 → []; c ≥ n 得單片; 零長度之視圖 → []', function() {
            for (let c of [1, 2, 3, 4, 6, 12]) {
                let ps = splitBytes(mkData(12), c)
                assert.strictEqual(ps.length, 12 / c, `c=${c}`)
                assert.strictEqual(ps.every((p) => p.length === c), true, `c=${c} 每片恰為c`)
            }
            assert.deepStrictEqual(splitBytes(new Uint8Array(0), 4), [])
            assert.deepStrictEqual(splitBytes(new Uint8Array(0), 1), [])
            assert.deepStrictEqual(splitBytes(new Uint8Array(mkData(8).buffer, 3, 0), 2), [])
            //c = n、c > n、c為最大安全整數: 單片, 內容為全部位元組
            for (let c of [5, 6, 1000, Number.MAX_SAFE_INTEGER]) {
                let ps = splitBytes(mkData(5), c)
                assert.strictEqual(ps.length, 1, `c=${c}`)
                assert.deepStrictEqual(Array.from(ps[0]), [3, 10, 17, 24, 31])
            }
            assert.deepStrictEqual(splitBytes(mkData(1), 1).map((p) => Array.from(p)), [[3]])
        })

        //§7.3(5) 第 1 列
        it('輸入為他物之視圖(byteOffset ≠ 0)、Node Buffer、他realm之Uint8Array亦依視圖範圍切片', function() {
            let big = mkData(40, 5)
            let view = new Uint8Array(big.buffer, 5, 10) //big[5..14]
            let ps = splitBytes(view, 4)
            assert.deepStrictEqual(ps.map((p) => p.length), [4, 4, 2])
            assert.deepStrictEqual(ps.map((p) => p.byteOffset), [5, 9, 13])
            assert.deepStrictEqual(ps.flatMap((p) => Array.from(p)), Array.from({ length: 10 }, (x, i) => expectAt(5 + i, 5)))
            let buf = Buffer.from(mkData(9, 11))
            let bps = splitBytes(buf, 4)
            assert.deepStrictEqual(bps.map((p) => p.length), [4, 4, 1])
            assert.deepStrictEqual(bps.flatMap((p) => Array.from(p)), Array.from({ length: 9 }, (x, i) => expectAt(i, 11)))
            let other = vm.runInNewContext('new Uint8Array([9, 8, 7, 6, 5])')
            assert.deepStrictEqual(splitBytes(other, 2).map((p) => Array.from(p)), [[9, 8], [7, 6], [5]])
        })

        //§7.3(5) 第 2 列
        it('bytes非Uint8Array(字串、陣列、ArrayBuffer、null、型別陣列、已撤銷之Proxy等) → 同步throw invalid bytes: must be a Uint8Array', function() {
            let vals = [
                'abcd', '', [1, 2, 3, 4], new ArrayBuffer(4), null, undefined, 4, true, {}, { length: 4 }, new Map(),
                new Uint16Array(4), new Int8Array(4), new Uint8ClampedArray(4), new DataView(new ArrayBuffer(4)),
                revokedProxy(new Uint8Array(4)), () => 1
            ]
            for (let v of vals) {
                throwsMsg(() => splitBytes(v, 4), 'invalid bytes: must be a Uint8Array', lab(v))
            }
            //兩者皆無效時先報bytes(實作之檢查順序; 規格未定先後)
            throwsMsg(() => splitBytes('abcd', 0), 'invalid bytes: must be a Uint8Array')
            throwsMsg(() => splitBytes(), 'invalid bytes: must be a Uint8Array')
        })

        //§7.3(5) 第 3 列
        it('chunkBytes非正安全整數(0、負、小數、NaN、Infinity、字串、undefined、null、BigInt、超過安全整數) → 同步throw invalid chunkBytes: must be a positive integer', function() {
            for (let v of BAD_POS) {
                throwsMsg(() => splitBytes(mkData(8), v), 'invalid chunkBytes: must be a positive integer', lab(v))
                //空位元組亦先驗chunkBytes(不因無片可切而略過)
                throwsMsg(() => splitBytes(new Uint8Array(0), v), 'invalid chunkBytes: must be a positive integer', `空位元組 ${lab(v)}`)
            }
            throwsMsg(() => splitBytes(mkData(8)), 'invalid chunkBytes: must be a positive integer')
            //界線: 1與最大安全整數為有效
            assert.strictEqual(splitBytes(mkData(3), 1).length, 3)
            assert.strictEqual(splitBytes(mkData(3), Number.MAX_SAFE_INTEGER).length, 1)
        })

    })

    describe('maxChunks(行為表(6))', function() {

        //§7.3(6) 第 1 列
        it('兩者皆正安全整數 → ceil(maxMessageBytes / chunkBytes): 整除與不整除之邊界', function() {
            let tbl = [
                [16, 4, 4], [17, 4, 5], [15, 4, 4], [1, 16384, 1], [16384, 16384, 1], [16385, 16384, 2], [16383, 16384, 1],
                [1, 1, 1], [2, 1, 2], [5, 10, 1], [10, 3, 4], [9, 3, 3], [100 * 1024 * 1024, 512 * 1024, 200], [100 * 1024 * 1024 + 1, 512 * 1024, 201]
            ]
            for (let [a, c, want] of tbl) {
                assert.strictEqual(maxChunks(a, c), want, `maxChunks(${a}, ${c})`)
            }
        })

        //§7.3(6) 第 1 列
        it('對照整數(BigInt)算式之網格: 含最大安全整數, 回傳值為整數', function() {
            let as = [1, 2, 3, 7, 16, 17, 100, 16383, 16384, 16385, 1048576, 1048577, 4294967296, Number.MAX_SAFE_INTEGER - 1, Number.MAX_SAFE_INTEGER]
            let cs = [1, 2, 3, 4, 16384, 65536, 1048576, 4294967295, Number.MAX_SAFE_INTEGER]
            for (let a of as) {
                for (let c of cs) {
                    let want = Number((BigInt(a) + BigInt(c) - 1n) / BigInt(c))
                    let got = maxChunks(a, c)
                    assert.strictEqual(Number.isInteger(got), true, `maxChunks(${a}, ${c})`)
                    assert.strictEqual(got, want, `maxChunks(${a}, ${c})`)
                }
            }
        })

        //§7.3(6) 第 2 列
        it('maxMessageBytes非正安全整數 → 同步throw invalid maxMessageBytes: must be a positive integer', function() {
            for (let v of BAD_POS) {
                throwsMsg(() => maxChunks(v, 4), 'invalid maxMessageBytes: must be a positive integer', lab(v))
            }
            throwsMsg(() => maxChunks(), 'invalid maxMessageBytes: must be a positive integer')
        })

        //§7.3(6) 第 2 列
        it('chunkBytes非正安全整數(含0, 現況曾得Infinity) → 同步throw invalid chunkBytes: must be a positive integer', function() {
            for (let v of BAD_POS) {
                throwsMsg(() => maxChunks(16, v), 'invalid chunkBytes: must be a positive integer', lab(v))
            }
            throwsMsg(() => maxChunks(16), 'invalid chunkBytes: must be a positive integer')
        })

        //§7.3(6) 第 2 列
        it('兩個參數皆無效時先報maxMessageBytes(實作之檢查順序; 規格未定先後)', function() {
            throwsMsg(() => maxChunks(0, 0), 'invalid maxMessageBytes: must be a positive integer')
            throwsMsg(() => maxChunks('16', '4'), 'invalid maxMessageBytes: must be a positive integer')
            throwsMsg(() => maxChunks(NaN, -1), 'invalid maxMessageBytes: must be a positive integer')
        })

    })

    describe('sendChunks 之 opt 驗證(規格(8)之opt說明, 不屬表列)', function() {

        function okOpt(over = {}) {
            return { id: 'm', bytes: mkData(10), chunkBytes: 4, window: 2, ackTimeoutMs: 1000, emit: () => true, timer: createFakeTimer(), ...over }
        }

        it('opt非一般物件 → 同步throw invalid opt: must be a readable object', function() {
            class Opt {
                constructor() {
                    Object.assign(this, okOpt())
                }
            }
            let vals = [null, undefined, 'x', 5, true, [], [okOpt()], () => 1, new Map(), new Opt(), revokedProxy(okOpt())]
            for (let v of vals) {
                throwsMsg(() => sendChunks(v), 'invalid opt: must be a readable object', lab(v))
            }
            throwsMsg(() => sendChunks(), 'invalid opt: must be a readable object')
        })

        it('必要鍵不合 → 同步throw invalid opt.<鍵>: ..., 且未呼叫emit、未起任何計時器', function() {
            let BAD = {
                id: [undefined, null, '', 'a|b', 'a b', 'a.b', '中文', 'x'.repeat(65), 5, {}, ['a'], true],
                bytes: [undefined, null, 'abcd', [1, 2, 3, 4], new ArrayBuffer(4), new Uint16Array(4), new Uint8ClampedArray(4), {}, 5],
                chunkBytes: BAD_POS,
                window: BAD_POS,
                ackTimeoutMs: [0, -1, 1.5, NaN, Infinity, -Infinity, '1000', undefined, null, true, 2147483648, 4294967296, Number.MAX_SAFE_INTEGER + 1],
                emit: [undefined, null, 'f', {}, 5, true, [], revokedProxy(() => 1)],
            }
            for (let key of Object.keys(BAD)) {
                for (let v of BAD[key]) {
                    let calls = 0
                    let timer = createFakeTimer()
                    let emit = () => {
                        calls += 1
                        return true
                    }
                    let opt = okOpt({ timer, emit })
                    opt[key] = v
                    throwsPrefix(() => sendChunks(opt), `invalid opt.${key}: `, `${key}=${lab(v)}`)
                    assert.strictEqual(calls, 0, `${key}=${lab(v)} 不得呼叫emit`)
                    assert.strictEqual(timer.pending(), 0, `${key}=${lab(v)} 不得起計時器`)
                }
            }
        })

        it('必要鍵之存取器拋錯 → 視為不合, 同步throw invalid opt.<鍵>(不外洩存取器之錯誤)', function() {
            for (let key of ['id', 'bytes', 'chunkBytes', 'window', 'ackTimeoutMs', 'emit']) {
                let opt = okOpt()
                Object.defineProperty(opt, key, {
                    enumerable: true,
                    get() {
                        throw new Error('getter-boom')
                    }
                })
                throwsPrefix(() => sendChunks(opt), `invalid opt.${key}: `, key)
            }
            //包裝一般物件之Proxy, get陷阱拋錯 → 全鍵讀不到, 第一個必要鍵不合
            let p = new Proxy(okOpt(), {
                get() {
                    throw new Error('trap-boom')
                }
            })
            throwsPrefix(() => sendChunks(p), 'invalid opt.id: ')
        })

        it('選配鍵(onAck、timer、trace)之存取器拋錯 → 視為未給, 照常傳送', async function() {
            await withGlobalTimer(async(ft) => {
                let n = 0
                let opt = okOpt({
                    emit: (meta, chunk, ack) => {
                        n += 1
                        ack({ ok: true })
                        return true
                    }
                })
                delete opt.timer
                for (let key of ['onAck', 'timer', 'trace']) {
                    Object.defineProperty(opt, key, {
                        enumerable: true,
                        get() {
                            throw new Error('getter-boom')
                        }
                    })
                }
                let s = sendChunks(opt)
                assert.deepStrictEqual(await s.promise, { total: 3, bytes: 10 })
                assert.strictEqual(n, 3)
                assert.strictEqual(ft.pending(), 0)
            })
        })

        it('有效邊界: id 1與64字元(含_、-、數字)、chunkBytes與window為1或最大安全整數、ackTimeoutMs為1與2147483647', async function() {
            for (let id of ['a', 'Z', '0', '_', '-', 'x'.repeat(64), 'A_b-9']) {
                let h = mk(3, { id }, (meta, chunk, ack) => {
                    ack({ ok: true })
                    return true
                })
                assert.deepStrictEqual(await h.s.promise, { total: 1, bytes: 3 }, id)
                assert.strictEqual(h.sent[0].meta.id, id)
            }
            let h1 = mk(5, { chunkBytes: 1, window: 1 }, (meta, chunk, ack) => {
                ack({ ok: true })
                return true
            })
            assert.deepStrictEqual(await h1.s.promise, { total: 5, bytes: 5 })
            let h2 = mk(5, { chunkBytes: Number.MAX_SAFE_INTEGER, window: Number.MAX_SAFE_INTEGER }, (meta, chunk, ack) => {
                ack({ ok: true })
                return true
            })
            assert.deepStrictEqual(await h2.s.promise, { total: 1, bytes: 5 })
            for (let ms of [1, 2147483647]) {
                let h = mk(3, { ackTimeoutMs: ms })
                assert.deepStrictEqual(h.timer.sets, [ms]) //計時器之毫秒數恰為ackTimeoutMs
                h.acks[0]({ ok: true })
                assert.deepStrictEqual(await h.s.promise, { total: 1, bytes: 3 })
            }
        })

        it('bytes接受Buffer、他realm之Uint8Array與byteOffset ≠ 0之視圖, 傳出之片內容依視圖範圍', async function() {
            let view = new Uint8Array(mkData(30, 2).buffer, 7, 9) //第7..15個位元組
            let other = vm.runInNewContext('new Uint8Array([1, 2, 3, 4, 5, 6])')
            let want = [
                [view, Array.from({ length: 9 }, (x, i) => expectAt(7 + i, 2))],
                [Buffer.from([4, 5, 6, 7, 8, 9]), [4, 5, 6, 7, 8, 9]],
                [other, [1, 2, 3, 4, 5, 6]],
            ]
            for (let [bytes, vals] of want) {
                let h = mk(1, { bytes }, (meta, chunk, ack) => {
                    ack({ ok: true })
                    return true
                })
                assert.deepStrictEqual(await h.s.promise, { total: Math.ceil(vals.length / 4), bytes: vals.length })
                assert.deepStrictEqual(h.sent.flatMap((x) => x.chunk), vals)
            }
        })

        it('opt為原型null之物件可用; 凍結之opt可用且不被改寫', async function() {
            let emit = (meta, chunk, ack) => {
                ack({ ok: true })
                return true
            }
            let o = Object.create(null)
            Object.assign(o, okOpt({ emit }))
            assert.deepStrictEqual(await sendChunks(o).promise, { total: 3, bytes: 10 })
            let f = Object.freeze(okOpt({ emit }))
            let keys = Object.keys(f)
            let vals = keys.map((k) => f[k])
            assert.deepStrictEqual(await sendChunks(f).promise, { total: 3, bytes: 10 })
            assert.deepStrictEqual(Object.keys(f), keys)
            assert.deepStrictEqual(keys.map((k) => f[k]), vals)
        })

        it('未給或無效之timer(null、字串、缺clearTimeout、缺setTimeout、非函數、函數物件、已撤銷之Proxy) → 用全域計時器; 給了有效者只用它', function() {
            let bad = [undefined, null, 'x', 5, {}, { setTimeout: () => 1 }, { clearTimeout: () => 1 }, { setTimeout: 'a', clearTimeout: 'b' }, Object.assign(() => 1, { setTimeout: () => 1, clearTimeout: () => 1 }), revokedProxy()]
            for (let t of bad) {
                withGlobalTimer((ft) => {
                    let acks = []
                    let emit = (meta, chunk, ack) => {
                        acks.push(ack)
                        return true
                    }
                    let s = sendChunks(okOpt({ timer: t, emit }))
                    assert.strictEqual(ft.pending(), 2, `timer=${lab(t)} 起2個全域計時器(window 2)`)
                    acks[0]({ ok: true })
                    assert.strictEqual(ft.pending(), 2, `timer=${lab(t)} ack後續送下一片`) //第0片之計時器已清, 第2片新起
                    ft.advance(1000)
                    assert.strictEqual(s.isSettled(), true, `timer=${lab(t)} 全域計時器逾時即落定`)
                    assert.strictEqual(ft.pending(), 0)
                })
            }
            withGlobalTimer((ft) => {
                let own = recTimer()
                let acks = []
                let emit = (meta, chunk, ack) => {
                    acks.push(ack)
                    return true
                }
                sendChunks(okOpt({ timer: own, emit }))
                assert.strictEqual(own.pending(), 2)
                assert.strictEqual(ft.pending(), 0) //有效之timer不動用全域
            })
        })

        it('回傳物件恰有 promise、cancel、isSettled', function() {
            let h = mk(10)
            assert.deepStrictEqual(Object.keys(h.s).sort(), ['cancel', 'isSettled', 'promise'])
            assert.strictEqual(h.s.promise instanceof Promise, true)
            assert.strictEqual(typeof h.s.cancel, 'function')
            assert.strictEqual(typeof h.s.isSettled, 'function')
            assert.strictEqual(h.s.isSettled(), false)
        })

    })

    describe('sendChunks(行為表(8))', function() {

        //§7.3(8) 第 1 列
        it('全部片ack { ok:true } → resolve { total, bytes }(片數與位元組數); 未收到最後一個ack前不落定', async function() {
            let cases = [[1, 1], [3, 1], [4, 1], [5, 2], [8, 2], [9, 3], [10, 3], [25, 7], [1000, 250]]
            for (let [n, total] of cases) {
                let h = mk(n, { window: 3 })
                let k = 0
                while (k < h.acks.length) { //每ack一片, 視窗內續送後acks增長
                    assert.strictEqual(h.s.isSettled(), false, `n=${n} 第${k}個ack前`)
                    h.acks[k]({ ok: true })
                    k += 1
                }
                assert.strictEqual(h.acks.length, total, `n=${n} 共送出片數`)
                let r = await outcome(h.s.promise)
                assert.deepStrictEqual(r, { ok: true, v: { total, bytes: n } }, `n=${n}`)
                assert.strictEqual(h.s.isSettled(), true)
                assert.strictEqual(h.timer.pending(), 0)
            }
        })

        //§7.3(8) 第 1 列
        it('ack物件之額外欄位被忽略; 以 ok === true 為成功', async function() {
            let h = mk(8)
            h.acks[0]({ ok: true, extra: 'x', n: 1 })
            h.acks[1]({ ok: true, code: undefined })
            assert.deepStrictEqual(await h.s.promise, { total: 2, bytes: 8 })
        })

        //§7.3(8) 第 1 列
        it('meta之鍵恰為 id、seq、total; seq自0起連續, total為片數, 各片內容與長度同splitBytes(chunkBytes × window之組合)', async function() {
            let combos = []
            for (let n of [1, 6, 7, 20, 29]) {
                for (let c of [1, 3, 4, 7]) {
                    for (let w of [1, 2, 5, 100]) {
                        combos.push([n, c, w])
                    }
                }
            }
            for (let [n, c, w] of combos) {
                let h = mk(n, { id: 'abc-123_X', chunkBytes: c, window: w }, (meta, chunk, ack) => {
                    ack({ ok: true }) //同步ack, 依序送完
                    return true
                })
                let label = `n=${n} c=${c} w=${w}`
                let total = Math.floor((n + c - 1) / c)
                assert.deepStrictEqual(await h.s.promise, { total, bytes: n }, label)
                assert.strictEqual(h.sent.length, total, label)
                let want = splitBytes(h.src, c)
                h.sent.forEach((x, i) => {
                    assert.deepStrictEqual(Object.keys(x.meta).sort(), ['id', 'seq', 'total'], `${label} 第${i}片meta之鍵`)
                    assert.deepStrictEqual(x.meta, { id: 'abc-123_X', seq: i, total }, `${label} 第${i}片meta`)
                    assert.strictEqual(x.chunk.length, want[i].length, `${label} 第${i}片長`)
                    assert.deepStrictEqual(x.chunk, Array.from(want[i]), `${label} 第${i}片內容`)
                })
            }
        })

        //§7.3(8) 第 1 列
        it('window限制同時未ack之片數: 視窗小於片數(1、2、3、4)、等於片數、大於片數; 每個ack後視窗補滿', async function() {
            for (let window of [1, 2, 3, 4, 5, 6, 100]) {
                let h = mk(17, { window }) //5片
                assert.strictEqual(h.sent.length, Math.min(window, 5), `window=${window} 起始送出`)
                for (let k = 0; k < 5; k++) {
                    h.acks[k]({ ok: true })
                    assert.strictEqual(h.sent.length, Math.min(5, k + 1 + window), `window=${window} 第${k}個ack後`)
                    assert.strictEqual(h.sent.length - (k + 1) <= window, true, `window=${window} 未ack片數 ≤ window`)
                }
                assert.deepStrictEqual(await h.s.promise, { total: 5, bytes: 17 })
                assert.deepStrictEqual(h.sent.map((x) => x.meta.seq), [0, 1, 2, 3, 4])
            }
        })

        //§7.3(8) 第 1 列
        it('ack次序與送出次序不同(後送者先ack)亦可: 視窗依實際未ack片數補滿, 全部ack後resolve', async function() {
            let h = mk(21, { window: 3 }) //6片(末片1位元組)
            assert.deepStrictEqual(h.sent.map((x) => x.meta.seq), [0, 1, 2])
            h.acks[2]({ ok: true }) //先回第2片
            assert.deepStrictEqual(h.sent.map((x) => x.meta.seq), [0, 1, 2, 3])
            h.acks[3]({ ok: true })
            assert.deepStrictEqual(h.sent.map((x) => x.meta.seq), [0, 1, 2, 3, 4])
            h.acks[0]({ ok: true })
            assert.deepStrictEqual(h.sent.map((x) => x.meta.seq), [0, 1, 2, 3, 4, 5])
            assert.strictEqual(h.s.isSettled(), false)
            h.acks[5]({ ok: true })
            h.acks[1]({ ok: true })
            assert.strictEqual(h.s.isSettled(), false) //第4片尚未ack
            h.acks[4]({ ok: true })
            assert.deepStrictEqual(await h.s.promise, { total: 6, bytes: 21 })
        })

        //§7.3(8) 第 1 列
        it('進度onAck(ackedBytes, totalBytes)依ack計且單調: 次序與送出次序不同時以各片實際長度累計', async function() {
            let h = mk(10, { window: 3 }) //片長 4, 4, 2
            h.acks[2]({ ok: true }) //末片(2位元組)先回
            h.acks[0]({ ok: true })
            h.acks[1]({ ok: true })
            await h.s.promise
            assert.deepStrictEqual(h.prog, [[2, 10], [6, 10], [10, 10]])
            let p = h.prog.map((x) => x[0])
            assert.deepStrictEqual(p, [...p].sort((a, b) => a - b)) //單調
            //依序ack: 4、8、10
            let g = mk(10, { window: 3 })
            g.acks.forEach((a) => a({ ok: true }))
            assert.deepStrictEqual(g.prog, [[4, 10], [8, 10], [10, 10]])
            //整除之訊息: 每片4位元組
            let e = mk(12, { window: 3 })
            e.acks.forEach((a) => a({ ok: true }))
            assert.deepStrictEqual(e.prog, [[4, 12], [8, 12], [12, 12]])
        })

        //§7.3(8) 第 1 列
        it('onAck僅在ack成功時依每片呼叫一次; 逾時與負ack不呼叫', async function() {
            let h = mk(10)
            h.acks[0]({ ok: true })
            h.acks[1]({ ok: false, code: 'server busy' })
            assert.deepStrictEqual(h.prog, [[4, 10]])
            await outcome(h.s.promise)
            let t = mk(10)
            t.timer.advance(1000)
            assert.deepStrictEqual(t.prog, [])
        })

        //§7.3(8) 第 1 列
        it('trace事件: send-chunk、ack之type與欄位(id、seq)恰為 { id, seq }, 各片一次, 以(type, info)兩個參數呼叫', async function() {
            let argc = []
            let rec = []
            let h = mk(10, {
                id: 'tr-1',
                trace: (...args) => {
                    argc.push(args.length)
                    rec.push(args)
                }
            })
            h.acks[1]({ ok: true })
            h.acks[0]({ ok: true })
            h.acks[2]({ ok: true })
            await h.s.promise
            let of = (type) => rec.filter((e) => e[0] === type).map((e) => e[1])
            assert.deepStrictEqual(of('send-chunk'), [{ id: 'tr-1', seq: 0 }, { id: 'tr-1', seq: 1 }, { id: 'tr-1', seq: 2 }])
            assert.deepStrictEqual(of('ack'), [{ id: 'tr-1', seq: 1 }, { id: 'tr-1', seq: 0 }, { id: 'tr-1', seq: 2 }]) //依ack到達次序
            assert.deepStrictEqual([...new Set(rec.map((e) => e[0]))].sort(), ['ack', 'send-chunk'])
            assert.strictEqual(argc.length, 6) //3片 × (send-chunk + ack)
            assert.strictEqual(argc.every((x) => x === 2), true)
        })

        //§7.3(8) 第 2 列
        it('某片ackTimeoutMs內無ack → reject timeout: 差1ms不逾時, 恰到期才逾時; trace ack-timeout { id, seq }; 計時器清空; 不再續送', async function() {
            let h = mk(10)
            assert.deepStrictEqual(h.timer.sets, [1000, 1000]) //每片之計時器毫秒數恰為ackTimeoutMs
            h.timer.advance(999)
            assert.strictEqual(h.s.isSettled(), false)
            assert.strictEqual(h.timer.pending(), 2)
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [])
            h.timer.advance(1)
            assert.strictEqual(h.s.isSettled(), true)
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'timeout' })
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [{ id: 'm', seq: 0 }])
            assert.strictEqual(h.timer.pending(), 0)
            assert.strictEqual(h.sent.length, 2)
            h.timer.advance(100000)
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [{ id: 'm', seq: 0 }]) //逾時只記一次
        })

        //§7.3(8) 第 2 列
        it('每片各有自己之計時器(自送出起算): 前一片ack後新送之片自其送出時起算, 前一片之計時器已清', async function() {
            let h = mk(8, { window: 1 })
            h.timer.advance(900)
            h.acks[0]({ ok: true }) //第1片於t=900送出, 到期於t=1900
            assert.strictEqual(h.sent.length, 2)
            assert.deepStrictEqual(h.timer.sets, [1000, 1000])
            h.timer.advance(999) //t=1899(已過第0片原到期時刻1000, 其計時器應已清)
            assert.strictEqual(h.s.isSettled(), false)
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [])
            h.timer.advance(1)
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'timeout' })
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [{ id: 'm', seq: 1 }])
            assert.strictEqual(h.timer.pending(), 0)
        })

        //§7.3(8) 第 2 列
        it('差1ms到期前ack → 計時器清除, 不再逾時', async function() {
            let h = mk(4)
            h.timer.advance(999)
            h.acks[0]({ ok: true })
            assert.strictEqual(h.timer.pending(), 0)
            h.timer.advance(5000)
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: true, v: { total: 1, bytes: 4 } })
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [])
        })

        //§7.3(8) 第 2 列
        it('視窗內後送之片先到期: 逾時之seq為該片; 其餘計時器全清', async function() {
            let h = mk(10) //視窗2: 第0、1片於t=0送出
            h.timer.advance(600)
            h.acks[0]({ ok: true }) //第2片於t=600送出(到期1600)
            assert.strictEqual(h.sent.length, 3)
            h.timer.advance(400) //t=1000: 第1片到期
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'timeout' })
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [{ id: 'm', seq: 1 }])
            assert.strictEqual(h.timer.pending(), 0)
            h.timer.advance(5000)
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [{ id: 'm', seq: 1 }])
        })

        //§7.3(8) 第 3 列
        it('emit回false → reject disconnected, 同步落定, 其後不再emit, 計時器清空, 不記send-chunk', async function() {
            let h = mk(10, {}, () => false)
            assert.strictEqual(h.s.isSettled(), true)
            assert.strictEqual(h.sent.length, 1)
            assert.strictEqual(h.timer.pending(), 0)
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'disconnected' })
            assert.deepStrictEqual(evs(h, 'send-chunk'), [])
            h.timer.advance(100000)
            assert.strictEqual(h.sent.length, 1)
        })

        //§7.3(8) 第 3 列
        it('emit於後續片(ack推進時)回false → reject disconnected; 已ack之片仍計進度; 計時器清空', async function() {
            let h = mk(12, { window: 1 }, (meta) => meta.seq !== 1)
            assert.strictEqual(h.sent.length, 1)
            h.acks[0]({ ok: true })
            assert.strictEqual(h.s.isSettled(), true)
            assert.strictEqual(h.sent.length, 2)
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'disconnected' })
            assert.deepStrictEqual(h.prog, [[4, 12]])
            assert.deepStrictEqual(evs(h, 'send-chunk'), [{ id: 'm', seq: 0 }])
            assert.strictEqual(h.timer.pending(), 0)
        })

        //§7.3(8) 第 3 列
        it('emit拋錯(Error、字串、數字、null、undefined、物件)一律視同連線已斷 → reject disconnected; 不外洩拋出值', async function() {
            let thrown = [new Error('boom'), 'str', 42, null, undefined, { code: 1 }]
            for (let v of thrown) {
                let h = mk(10, {}, () => {
                    throw v
                })
                assert.strictEqual(h.s.isSettled(), true, lab(v))
                assert.strictEqual(h.sent.length, 1, lab(v))
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'disconnected' }, lab(v))
                assert.strictEqual(h.timer.pending(), 0)
            }
            //後續片拋錯
            let g = mk(12, { window: 1 }, (meta) => {
                if (meta.seq === 1) {
                    throw new Error('boom')
                }
                return true
            })
            g.acks[0]({ ok: true })
            assert.deepStrictEqual(await outcome(g.s.promise), { ok: false, e: 'disconnected' })
            assert.strictEqual(g.timer.pending(), 0)
        })

        //§7.3(8) 第 4 列
        it('ack { ok:false, code } 且code屬ACK_CODES(10碼逐一) → reject該code, 其後之ack忽略, 不再續送', async function() {
            assert.deepStrictEqual([...ACK_CODES], ACK_LIST) //線上詞彙恰為規格之10碼
            for (let code of ACK_LIST) {
                let h = mk(10)
                h.acks[0]({ ok: false, code })
                assert.strictEqual(h.s.isSettled(), true, code)
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: code }, code)
                assert.strictEqual(h.timer.pending(), 0, code)
                assert.strictEqual(h.sent.length, 2, `${code} 負ack後不續送`)
                h.acks[1]({ ok: true })
                assert.deepStrictEqual(h.prog, [], `${code} 其後之ack忽略`)
            }
        })

        //§7.3(8) 第 4 列
        it('中途某片負ack → reject該code; 先前之ack已計, 晚到之他片ack與逾時皆忽略', async function() {
            let h = mk(14, { window: 3 }) //4片, 視窗3
            h.acks[0]({ ok: true }) //續送第3片
            assert.strictEqual(h.sent.length, 4)
            h.acks[1]({ ok: false, code: 'server busy', extra: 1 })
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'server busy' })
            assert.deepStrictEqual(h.prog, [[4, 14]])
            h.acks[2]({ ok: true })
            h.acks[3]({ ok: true })
            h.timer.advance(100000)
            assert.deepStrictEqual(h.prog, [[4, 14]])
            assert.strictEqual(h.sent.length, 4)
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [])
            assert.strictEqual(h.timer.pending(), 0)
        })

        //§7.3(8) 第 5 列
        it('ack非一般物件(null、undefined、無參數、字串、數字、布林、陣列、函數、Map、類別實例、繼承ok之物件、已撤銷之Proxy) → reject protocol error', async function() {
            class Ack {
                constructor() {
                    this.ok = true
                }
            }
            let vals = [null, undefined, 'ok', '', 5, true, ['ok'], [], () => 1, new Map(), new Ack(), Object.create({ ok: true }), revokedProxy({ ok: true })]
            for (let v of vals) {
                let h = mk(10)
                h.acks[0](v)
                assert.strictEqual(h.s.isSettled(), true, lab(v))
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'protocol error' }, lab(v))
                assert.strictEqual(h.timer.pending(), 0, lab(v))
                assert.deepStrictEqual(h.prog, [], lab(v))
            }
            let h = mk(10)
            h.acks[0]() //未帶參數
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'protocol error' })
        })

        //§7.3(8) 第 5 列
        it('ack之code不屬ACK_CODES或缺失(含ERR_CODES中非ACK_CODES者: timeout、disconnected、closed...) → reject protocol error, 不採用該code', async function() {
            let outside = ERR_CODES.filter((c) => !ACK_LIST.includes(c))
            assert.strictEqual(outside.length > 0, true)
            assert.strictEqual(outside.includes('timeout') && outside.includes('disconnected') && outside.includes('closed'), true)
            let codes = [...outside, 'SECRET-x', '', ' server busy', 'Server Busy', 'server busy ', 123, null, undefined, ['server busy'], { code: 'server busy' }, true]
            for (let code of codes) {
                let h = mk(10)
                h.acks[0]({ ok: false, code })
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'protocol error' }, lab(code))
                assert.strictEqual(h.timer.pending(), 0)
            }
            //缺code與ok非true之畸形物件
            for (let a of [{ ok: false }, {}, { ok: 1 }, { ok: 'true' }, { ok: null }, { ok: 1, code: 'timeout' }]) {
                let h = mk(10)
                h.acks[0](a)
                let r = await outcome(h.s.promise)
                assert.strictEqual(r.ok, false, lab(a))
                assert.strictEqual(r.e, 'protocol error', lab(a))
            }
        })

        //§7.3(8) 第 6 列
        it('cancel(code) → reject該code(原樣), 其後之ack忽略, 計時器清空, 不再續送', async function() {
            let h = mk(10)
            h.s.cancel('disconnected')
            assert.strictEqual(h.s.isSettled(), true)
            h.acks[0]({ ok: true })
            h.acks[1]({ ok: true })
            h.timer.advance(100000)
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'disconnected' })
            assert.strictEqual(h.timer.pending(), 0)
            assert.strictEqual(h.sent.length, 2)
            assert.deepStrictEqual(h.prog, [])
            assert.deepStrictEqual(evs(h, 'ack'), [])
            assert.deepStrictEqual(evs(h, 'ack-timeout'), [])
        })

        //§7.3(8) 第 6 列
        it('cancel(code)之code為任意值(字串、空字串、數字、布林、null、undefined、物件、Error、函數、Symbol、已撤銷之Proxy)皆原樣為reject值(不經固定表)', async function() {
            let objv = { reason: 1 }
            let errv = new Error('why')
            let fnv = () => 1
            let sym = Symbol('s')
            let vals = ['x', '', 'done', 'cancelled', 'timeout', 0, 42, NaN, true, false, null, undefined, objv, errv, fnv, sym, [1, 2]]
            for (let v of vals) {
                let h = mk(10)
                h.s.cancel(v)
                let r = await outcome(h.s.promise)
                assert.strictEqual(r.ok, false, lab(v))
                assert.strictEqual(r.e, v, lab(v)) //Object.is: 物件為同一個參照
            }
            //已撤銷之Proxy: 實際值不可讀, 斷言不展開該值
            let rv = revokedProxy()
            let h = mk(10)
            h.s.cancel(rv)
            let r = await outcome(h.s.promise)
            assert.ok(r.ok === false && r.e === rv, 'cancel之已撤銷Proxy應原樣為reject值')
        })

        //§7.3(8) 第 6 列
        it('cancel只認第一次落定: 重複cancel以第一個code為準; 已resolve、已reject後cancel無效', async function() {
            let h = mk(10)
            h.s.cancel('first')
            h.s.cancel('second')
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'first' })
            let ok = mk(4)
            ok.acks[0]({ ok: true })
            ok.s.cancel('late')
            assert.deepStrictEqual(await outcome(ok.s.promise), { ok: true, v: { total: 1, bytes: 4 } })
            let to = mk(4)
            to.timer.advance(1000)
            to.s.cancel('late')
            assert.deepStrictEqual(await outcome(to.s.promise), { ok: false, e: 'timeout' })
        })

        //§7.3(8) 第 7 列
        it('bytes長度0(空Uint8Array、零長度視圖、空Buffer) → 同步落定reject protocol error, 不呼叫emit、不起計時器、不記trace', async function() {
            let vals = [new Uint8Array(0), new Uint8Array(mkData(8).buffer, 4, 0), Buffer.alloc(0)]
            for (let bytes of vals) {
                let h = mk(1, { bytes })
                assert.strictEqual(h.s.isSettled(), true)
                assert.strictEqual(h.sent.length, 0)
                assert.strictEqual(h.timer.pending(), 0)
                assert.deepStrictEqual(h.timer.sets, [])
                assert.deepStrictEqual(h.traces, [])
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'protocol error' })
                h.s.cancel('late')
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'protocol error' })
            }
        })

        //§7.3(8) 第 8 列
        it('同一片之ack回呼被呼叫多次 → 只取第一次: 進度與視窗只推進一次, 重複之ack不得提早凑滿片數', async function() {
            let h = mk(8) //2片
            h.acks[0]({ ok: true })
            h.acks[0]({ ok: true })
            h.acks[0]({ ok: true })
            assert.strictEqual(h.s.isSettled(), false) //重複ack不得當成第1片之ack
            assert.deepStrictEqual(h.prog, [[4, 8]])
            assert.deepStrictEqual(evs(h, 'ack'), [{ id: 'm', seq: 0 }])
            h.acks[1]({ ok: true })
            assert.deepStrictEqual(await h.s.promise, { total: 2, bytes: 8 })
            assert.deepStrictEqual(h.prog, [[4, 8], [8, 8]])
            //視窗: 重複ack不使視窗多送
            let w = mk(20, { window: 1 })
            w.acks[0]({ ok: true })
            w.acks[0]({ ok: true })
            assert.strictEqual(w.sent.length, 2)
        })

        //§7.3(8) 第 8 列
        it('同一片先ok後負(或先負後ok): 只取第一次', async function() {
            let a = mk(4)
            a.acks[0]({ ok: true })
            a.acks[0]({ ok: false, code: 'server busy' })
            assert.deepStrictEqual(await outcome(a.s.promise), { ok: true, v: { total: 1, bytes: 4 } })
            let b = mk(4)
            b.acks[0]({ ok: false, code: 'server busy' })
            b.acks[0]({ ok: true })
            assert.deepStrictEqual(await outcome(b.s.promise), { ok: false, e: 'server busy' })
            assert.deepStrictEqual(b.prog, [])
        })

        //§7.3(8) 第 9 列
        it('onAck拋錯(各種拋出值)被隔離: 不影響結果、不中斷續送, 每個ack仍呼叫一次', async function() {
            for (let v of [new Error('boom'), 'str', 0, null, undefined]) {
                let calls = 0
                let h = mk(10, {
                    onAck: () => {
                        calls += 1
                        throw v
                    }
                })
                h.acks[0]({ ok: true })
                assert.strictEqual(h.sent.length, 3, lab(v)) //拋錯不中斷視窗續送
                h.acks[1]({ ok: true })
                h.acks[2]({ ok: true })
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: true, v: { total: 3, bytes: 10 } }, lab(v))
                assert.strictEqual(calls, 3, lab(v))
                assert.strictEqual(h.timer.pending(), 0)
            }
        })

        //§7.3(8) 第 9 列
        it('onAck回傳rejected promise(Promise.reject、async拋錯、thenable、then存取器拋錯)亦隔離: 結果不變且無unhandled rejection', async function() {
            let thenableRej = {
                then(onF, onR) {
                    onR(new Error('r3'))
                }
            }
            let thenThrows = {
                then() {
                    throw new Error('r4')
                }
            }
            let thenGetterThrows = {
                get then() {
                    throw new Error('r5')
                }
            }
            let makers = [
                () => Promise.reject(new Error('r1')),
                async() => {
                    throw new Error('r2')
                },
                () => thenableRej,
                () => thenThrows,
                () => thenGetterThrows,
                () => new Promise(() => {}), //永不落定
                () => 'not a promise',
            ]
            let got = await collectUnhandled(async() => {
                for (let mkRet of makers) {
                    let h = mk(8, { onAck: () => mkRet() })
                    h.acks[0]({ ok: true })
                    h.acks[1]({ ok: true })
                    assert.deepStrictEqual(await h.s.promise, { total: 2, bytes: 8 })
                }
            })
            assert.deepStrictEqual(got.filter((r) => r !== SELF), [])
        })

        //§7.3(8) 第 9 列
        it('onAck非函數(字串、物件、數字、null)視為未給: 不拋錯、結果不變', async function() {
            for (let v of ['x', {}, 5, null, true]) {
                let h = mk(8, { onAck: v })
                h.acks[0]({ ok: true })
                h.acks[1]({ ok: true })
                assert.deepStrictEqual(await h.s.promise, { total: 2, bytes: 8 }, lab(v))
            }
        })

        it('未接promise之拒絕(逾時、取消、負ack)不成為unhandled rejection', async function() {
            let got = await collectUnhandled(async() => {
                let a = mk(10)
                a.timer.advance(1000)
                let b = mk(10)
                b.s.cancel('x')
                let c = mk(10)
                c.acks[0]({ ok: false, code: 'server busy' })
                let d = mk(10, {}, () => false)
                let e = mk(0)
                assert.strictEqual(a.s.isSettled() && b.s.isSettled() && c.s.isSettled() && d.s.isSettled() && e.s.isSettled(), true)
            })
            assert.deepStrictEqual(got.filter((r) => r !== SELF), [])
        })

        //§7.3(8) 第 10 列
        it('同步ack(emit內立即呼叫ack)與非同步ack(emit返回後才ack)兩種傳輸時序: 多片完整流程皆resolve, 各片恰送出一次', async function() {
            for (let window of [1, 2, 3, 100]) {
                for (let mode of ['sync', 'async', 'mixed']) {
                    let pending = []
                    let h = mk(25, { window }, (meta, chunk, ack) => {
                        if (mode === 'sync' || (mode === 'mixed' && meta.seq % 2 === 0)) {
                            ack({ ok: true })
                        }
                        else {
                            pending.push(ack)
                        }
                        return true
                    })
                    //非同步者於emit返回後才ack(依到達次序逐一回覆, 回覆時視窗可能續送而新增待回者)
                    while (pending.length > 0) {
                        pending.shift()({ ok: true })
                    }
                    let label = `window=${window} ${mode}`
                    assert.deepStrictEqual(await h.s.promise, { total: 7, bytes: 25 }, label)
                    assert.deepStrictEqual(h.sent.map((x) => x.meta.seq).sort((a, b) => a - b), [0, 1, 2, 3, 4, 5, 6], label)
                    let p = h.prog.map((x) => x[0])
                    assert.strictEqual(p.length, 7, label) //每片ack一次
                    assert.strictEqual(p[6], 25, label)
                    assert.deepStrictEqual(p, [...p].sort((a, b) => a - b), `${label} 進度單調`)
                    assert.strictEqual(new Set(p).size, 7, `${label} 進度嚴格遞增`)
                    if (mode !== 'mixed') { //ack次序同送出次序者, 進度逐片累計
                        assert.deepStrictEqual(p, [4, 8, 12, 16, 20, 24, 25], label)
                    }
                    assert.strictEqual(h.timer.pending(), 0, label)
                    //各片內容: 全部片依seq串接後即為原位元組
                    let all = h.sent.slice().sort((a, b) => a.meta.seq - b.meta.seq).flatMap((x) => x.chunk)
                    assert.deepStrictEqual(all, Array.from(h.src), label)
                }
            }
        })

        //§7.3(8) 第 10 列
        it('同步ack之訊息極大(10萬片)亦可跑完(不因重入遞迴而堆疊溢位), 逐片依序送出', async function() {
            let n = 100000
            let last = -1
            let order = true
            let h = mk(n, { chunkBytes: 1, window: 2, onAck: undefined, trace: undefined }, (meta, chunk, ack) => {
                if (meta.seq !== last + 1) {
                    order = false
                }
                last = meta.seq
                ack({ ok: true })
                return true
            })
            assert.deepStrictEqual(await h.s.promise, { total: n, bytes: n })
            assert.strictEqual(order, true)
            assert.strictEqual(last, n - 1)
            assert.strictEqual(h.timer.pending(), 0)
        })

        //§7.3(8) 第 10 列
        it('emit內同步ack完最後一片後, emit才回false或拋錯 → 結果仍依同步ack(不被disconnected蓋過)', async function() {
            //單片 ack ok 後回 false
            let a = mk(3, {}, (meta, chunk, ack) => {
                ack({ ok: true })
                return false
            })
            assert.deepStrictEqual(await outcome(a.s.promise), { ok: true, v: { total: 1, bytes: 3 } })
            //單片 ack ok 後拋錯
            let b = mk(3, {}, (meta, chunk, ack) => {
                ack({ ok: true })
                throw new Error('after ack')
            })
            assert.deepStrictEqual(await outcome(b.s.promise), { ok: true, v: { total: 1, bytes: 3 } })
            //多片之末片同步ack後才回false/拋錯, 前面各片為同步ack
            for (let how of ['false', 'throw']) {
                let c = mk(10, { window: 2 }, (meta, chunk, ack) => {
                    ack({ ok: true })
                    if (meta.seq === 2) {
                        if (how === 'false') {
                            return false
                        }
                        throw new Error('after ack')
                    }
                    return true
                })
                assert.deepStrictEqual(await outcome(c.s.promise), { ok: true, v: { total: 3, bytes: 10 } }, how)
            }
            //同步之負ack後emit才拋錯/回false → reject該code, 不是disconnected
            for (let how of ['false', 'throw']) {
                let d = mk(10, {}, (meta, chunk, ack) => {
                    ack({ ok: false, code: 'server busy' })
                    if (how === 'false') {
                        return false
                    }
                    throw new Error('after ack')
                })
                assert.deepStrictEqual(await outcome(d.s.promise), { ok: false, e: 'server busy' }, how)
            }
            //同步之畸形ack後emit回false → protocol error
            let e = mk(4, {}, (meta, chunk, ack) => {
                ack('bad')
                return false
            })
            assert.deepStrictEqual(await outcome(e.s.promise), { ok: false, e: 'protocol error' })
        })

        //§7.3(8) 第 10 列
        it('未落定時: 同步ack非末片後emit回false或拋錯 → 以disconnected落定(此時無先落定者)', async function() {
            for (let how of ['false', 'throw']) {
                let h = mk(12, { window: 1 }, (meta, chunk, ack) => {
                    ack({ ok: true }) //第0片同步ack(3片中之第1片)
                    if (how === 'false') {
                        return false
                    }
                    throw new Error('x')
                })
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'disconnected' }, how)
                assert.strictEqual(h.sent.length, 1, how)
                assert.strictEqual(h.timer.pending(), 0, how)
            }
        })

        //§7.3(8) 第 10 列
        it('emit回非布林(undefined、null、0、1、字串、空字串、物件、陣列、NaN)視為已送出; 只有 === false 為失敗', async function() {
            for (let ret of [undefined, null, 0, 1, 'x', '', 'false', {}, [], NaN]) {
                let h = mk(10, { window: 3 }, () => ret)
                assert.strictEqual(h.s.isSettled(), false, lab(ret))
                assert.strictEqual(h.sent.length, 3, `${lab(ret)} 視窗內全部送出`)
                h.acks.forEach((a) => a({ ok: true }))
                assert.deepStrictEqual(await outcome(h.s.promise), { ok: true, v: { total: 3, bytes: 10 } }, lab(ret))
                assert.deepStrictEqual(evs(h, 'send-chunk').map((x) => x.seq), [0, 1, 2], lab(ret))
            }
        })

        //§7.3(8) 第 10 列
        it('ack物件之ok或code為拋錯之getter(或get陷阱拋錯之Proxy) → 以protocol error落定, 不拋至呼叫ack處、無殘留計時器、promise不懸置(單片、末片、中途皆然)', async function() {
            let okGetter = () => {
                return {
                    get ok() {
                        throw new Error('ok-getter')
                    },
                    code: 'server busy'
                }
            }
            let codeGetterFalse = () => {
                return {
                    ok: false,
                    get code() {
                        throw new Error('code-getter')
                    }
                }
            }
            let codeGetterTrue = () => {
                return {
                    ok: true,
                    get code() {
                        throw new Error('code-getter')
                    }
                }
            }
            let trapProxy = () => {
                return new Proxy({ ok: true }, {
                    get() {
                        throw new Error('trap')
                    }
                })
            }
            let bads = [okGetter, codeGetterFalse, codeGetterTrue, trapProxy]
            for (let [i, mkBad] of bads.entries()) {
                //單片
                let a = mk(3)
                assert.doesNotThrow(() => a.acks[0](mkBad()), `案${i} 單片: 不拋至呼叫ack處`)
                assert.strictEqual(a.s.isSettled(), true, `案${i} 單片: 同步落定`)
                assert.deepStrictEqual(await outcome(a.s.promise), { ok: false, e: 'protocol error' }, `案${i} 單片`)
                assert.strictEqual(a.timer.pending(), 0, `案${i} 單片: 無殘留計時器`)
                //多片之末片
                let b = mk(8)
                b.acks[0]({ ok: true })
                assert.doesNotThrow(() => b.acks[1](mkBad()), `案${i} 末片`)
                assert.strictEqual(b.s.isSettled(), true, `案${i} 末片: promise不得懸置`)
                assert.deepStrictEqual(await outcome(b.s.promise), { ok: false, e: 'protocol error' }, `案${i} 末片`)
                assert.strictEqual(b.timer.pending(), 0, `案${i} 末片: 無殘留計時器`)
                //中途片
                let c = mk(20, { window: 3 })
                assert.doesNotThrow(() => c.acks[1](mkBad()), `案${i} 中途`)
                assert.deepStrictEqual(await outcome(c.s.promise), { ok: false, e: 'protocol error' }, `案${i} 中途`)
                assert.strictEqual(c.timer.pending(), 0, `案${i} 中途: 無殘留計時器`)
                c.acks[0]({ ok: true })
                assert.deepStrictEqual(c.prog, [], `案${i} 中途: 其後之ack忽略`)
                //同步ack(emit內)呼叫畸形ack, 末片
                let d = mk(3, {}, (meta, chunk, ack) => {
                    ack(mkBad())
                    return true
                })
                assert.deepStrictEqual(await outcome(d.s.promise), { ok: false, e: 'protocol error' }, `案${i} 同步ack`)
                assert.strictEqual(d.timer.pending(), 0)
            }
        })

        //§7.3(8) 第 10 列
        it('落定後(逾時、取消、他片負ack、已resolve)之ack一律忽略: 不呼叫onAck、不續送、不改結果', async function() {
            let flows = {
                逾時: (h) => h.timer.advance(1000),
                取消: (h) => h.s.cancel('x'),
                他片負ack: (h) => h.acks[1]({ ok: false, code: 'server busy' }),
            }
            for (let name of Object.keys(flows)) {
                let h = mk(14, { window: 3 })
                let before = h.sent.length
                flows[name](h)
                assert.strictEqual(h.s.isSettled(), true, name)
                let r0 = await outcome(h.s.promise)
                h.acks[0]({ ok: true })
                h.acks[2]({ ok: true })
                h.acks[0]({ ok: false, code: 'protocol error' })
                assert.deepStrictEqual(h.prog, [], name)
                assert.strictEqual(h.sent.length, before, name)
                assert.deepStrictEqual(evs(h, 'ack'), [], name)
                assert.deepStrictEqual(await outcome(h.s.promise), r0, name)
                assert.strictEqual(h.timer.pending(), 0, name)
            }
            //已resolve後再ack(同一片之重複ack與已無計時器之片)
            let ok = mk(8)
            ok.acks[0]({ ok: true })
            ok.acks[1]({ ok: true })
            ok.acks[0]({ ok: false, code: 'server busy' })
            ok.acks[1]({ ok: false, code: 'server busy' })
            assert.deepStrictEqual(await outcome(ok.s.promise), { ok: true, v: { total: 2, bytes: 8 } })
            assert.deepStrictEqual(ok.prog, [[4, 8], [8, 8]])
        })

        //§7.3(8) 第 10 列
        it('計時器上限: ackTimeoutMs=2147483647 可(計時器毫秒數原值), 2147483648 同步throw', function() {
            let h = mk(3, { ackTimeoutMs: 2147483647 })
            assert.deepStrictEqual(h.timer.sets, [2147483647])
            h.timer.advance(2147483646)
            assert.strictEqual(h.s.isSettled(), false)
            h.timer.advance(1)
            assert.strictEqual(h.s.isSettled(), true)
            throwsPrefix(() => mk(3, { ackTimeoutMs: 2147483648 }), 'invalid opt.ackTimeoutMs: ')
            throwsPrefix(() => mk(3, { ackTimeoutMs: 0 }), 'invalid opt.ackTimeoutMs: ')
            throwsPrefix(() => mk(3, { ackTimeoutMs: 1.5 }), 'invalid opt.ackTimeoutMs: ')
            let one = mk(3, { ackTimeoutMs: 1 })
            one.timer.advance(1)
            assert.strictEqual(one.s.isSettled(), true)
        })

        //§7.3(8) 第 1 列
        //§7.3(8) 第 2 列
        //§7.3(8) 第 3 列
        //§7.3(8) 第 4 列
        //§7.3(8) 第 5 列
        //§7.3(8) 第 6 列
        //§7.3(8) 第 7 列
        //§7.3(8) 第 10 列
        it('每個結束路徑之後 timer.pending() === 0 且 isSettled() === true', async function() {
            let paths = {
                全部ack: (h) => {
                    for (let k = 0; k < h.acks.length; k++) { //視窗續送使acks增長, 逐個回覆直到全部送出者皆已ack
                        h.acks[k]({ ok: true })
                    }
                },
                逾時: (h) => h.timer.advance(1000),
                emit回false: () => {},
                emit拋錯: () => {},
                負ack: (h) => h.acks[0]({ ok: false, code: 'no handler' }),
                畸形ack: (h) => h.acks[0]('x'),
                code不屬表: (h) => h.acks[0]({ ok: false, code: 'timeout' }),
                取消: (h) => h.s.cancel({ any: 'thing' }),
                空位元組: () => {},
                同步ack: () => {},
            }
            let hooks = {
                emit回false: () => false,
                emit拋錯: () => {
                    throw new Error('x')
                },
                同步ack: (meta, chunk, ack) => {
                    ack({ ok: true })
                    return true
                },
            }
            let over = { 空位元組: { bytes: new Uint8Array(0) } }
            for (let name of Object.keys(paths)) {
                let h = mk(10, over[name] || {}, hooks[name] || null)
                paths[name](h)
                assert.strictEqual(h.s.isSettled(), true, name)
                assert.strictEqual(h.timer.pending(), 0, name)
                await outcome(h.s.promise)
            }
        })

        //§7.3(8) 第 2 列
        it('trace ack-timeout 之type與欄位(id、seq)恰為 { id, seq }; 逾時前無此事件', async function() {
            let h = mk(10, { id: 'to-9' })
            assert.deepStrictEqual(h.traces.map((e) => e[0]), ['send-chunk', 'send-chunk'])
            h.timer.advance(1000)
            await outcome(h.s.promise)
            assert.deepStrictEqual(h.traces.filter((e) => e[0] === 'ack-timeout'), [['ack-timeout', { id: 'to-9', seq: 0 }]])
        })

        it('trace非函數(字串、物件、數字、null、布林)視為未給: 不拋錯, 流程照常', async function() {
            for (let v of ['x', {}, 5, null, true]) {
                let h = mk(8, { trace: v })
                h.acks[0]({ ok: true })
                h.acks[1]({ ok: true })
                assert.deepStrictEqual(await h.s.promise, { total: 2, bytes: 8 }, lab(v))
            }
            let t = mk(8, { trace: 'x' })
            t.timer.advance(1000) //逾時路徑亦不因trace非函數而拋錯
            assert.deepStrictEqual(await outcome(t.s.promise), { ok: false, e: 'timeout' })
        })

        it('emit回傳之thenable於讀取或呼叫then時拋錯: 隔離(不外洩、不視為失敗), 獲ack後照常完成且不殘留計時器', async function() {
            let boom = () => {
                throw new Error('boom')
            }
            for (let [name, v] of [['呼叫', { then: boom }], ['讀取', Object.defineProperty({}, 'then', { get: boom })]]) {
                let h = mk(8, {}, () => v)
                assert.strictEqual(h.acks.length, 2, name)
                h.acks[0]({ ok: true })
                h.acks[1]({ ok: true })
                assert.deepStrictEqual(await h.s.promise, { total: 2, bytes: 8 }, name)
                assert.strictEqual(h.timer.pending(), 0, name)
            }
        })

        it('trace之ack事件內cancel: 其後不再呼叫onAck, 以cancel之值落定', async function() {
            let h = mk(8, {
                trace: (type) => {
                    if (type === 'ack') {
                        h.s.cancel('stop')
                    }
                }
            })
            h.acks[0]({ ok: true })
            assert.deepStrictEqual(h.prog, [])
            assert.deepStrictEqual(await outcome(h.s.promise), { ok: false, e: 'stop' })
        })

    })

})
