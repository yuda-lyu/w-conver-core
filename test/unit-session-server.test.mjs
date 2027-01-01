import assert from 'assert'
import path from 'path'
import { inspect } from 'util'
import { spawnSync } from 'child_process'
import { fileURLToPath } from 'url'
import evem from 'wsemi/src/evem.mjs'
import {
    PROTOCOL_VERSION, ERR_CODES, ACK_CODES, encodeEnvelope, decodeEnvelope, createServerSession
} from '../src/WConvercr.mjs'
import { mkServer, mkPo, idle, chunksOf, feed, createFakeConn, useViolationCheck } from './tools/fakeConn.mjs'


//伺服端會期層(createServerSession)之單元測試: 以假連線與假時鐘驅動, 不開真埠, 不依賴真實時間
//每案皆於結尾讓出事件迴圈後確認無unhandledRejection與uncaughtException(遠端輸入與使用端回呼之失敗皆須被隔離)


//OPT, 基本設定(片長取下限16384, 訊息上限262144; 逾時取下限1000)
const OPT = { chunkBytes: 16384, maxMessageBytes: 262144, ackTimeoutMs: 1000, partialTtlMs: 2000 }


//guarded, 包裝測試: 期間收集unhandledRejection與uncaughtException, 測畢讓出事件迴圈兩次後須皆為空
function guarded(fn) {
    return async function() {
        let rej = []
        let exc = []
        let onRej = (e) => rej.push(e)
        let onExc = (e) => exc.push(e)
        process.on('unhandledRejection', onRej)
        process.on('uncaughtException', onExc)
        try {
            await fn.call(this)
            await idle()
            await idle()
            assert.deepStrictEqual(rej.map((e) => String(e)), [], 'unhandledRejection')
            assert.deepStrictEqual(exc.map((e) => String(e)), [], 'uncaughtException')
        }
        finally {
            process.off('unhandledRejection', onRej)
            process.off('uncaughtException', onExc)
        }
    }
}


//mkSrv, 建伺服端會期(附診斷紀錄logs: funLog收到之{ label, safe, detail }); over.opt併入readSessionOpt之opt, over.extra併入createServerSession之o
function mkSrv(over = {}) {
    let logs = []
    let funLog = (label, safe, detail) => logs.push({ label, safe, detail })
    let s = mkServer({ ...over, opt: { ...OPT, funLog, ...(over.opt || {}) } })
    s.logs = logs
    return s
}


//att, 登錄一條假連線(未驗證模式); attV, 已驗證模式
function att(s, over = {}, opt = undefined) {
    let c = createFakeConn(over)
    let h = s.ss.attach(c.conn, opt)
    return { c, h }
}
function attV(s, over = {}) {
    return att(s, over, { verified: true })
}


//事件與trace之篩選
let errs = (s) => s.ev.filter((e) => e[0] === 'error').map((e) => e[1])
let changes = (s) => s.ev.filter((e) => e[0] === 'connChange').map((e) => e[1])
let traces = (s, type) => s.tr.filter((t) => t.type === type)


//封套
let reqEnv = (id, func = 'f', input = 1, authorization = '') => ({ t: 'req', id, func, input, authorization })
let pushEnv = (id, mode = 'deliver', data = 1, authorization = '') => ({ t: 'push', id, mode, data, authorization })


//gate, 可由測試控制落定之Promise
function gate() {
    let res
    let rej
    let p = new Promise((resolve, reject) => {
        res = resolve
        rej = reject
    })
    return { p, res, rej }
}


//concatU8
function concatU8(parts) {
    let n = parts.reduce((a, p) => a + p.length, 0)
    let r = new Uint8Array(n)
    let o = 0
    for (let p of parts) {
        r.set(p, o)
        o += p.length
    }
    return r
}


//msgsOf, 把假連線所收到之片依序組回封套(只含已收齊者)
function msgsOf(c) {
    let cur = new Map()
    let out = []
    for (let r of c.sent) {
        let { id, seq, total } = r.meta
        if (seq === 0) {
            cur.set(id, { total, parts: [] })
        }
        let e = cur.get(id)
        e.parts.push(r.bytes)
        if (e.parts.length === e.total) {
            out.push(decodeEnvelope(concatU8(e.parts)))
            cur.delete(id)
        }
    }
    return out
}


//ackAll, 對假連線已收到而尚未回覆之片全部回ack(含回覆後續送出之片)
function ackAll(c, res = { ok: true }) {
    for (let i = 0; i < c.sent.length; i++) {
        let r = c.sent[i]
        if (r.acked !== true) {
            r.acked = true
            r.ackCb(res)
        }
    }
}


//assertReasons, 連線被本端關閉或中斷之reason須皆屬ERR_CODES
function assertReasons(c) {
    for (let r of [...c.closes, ...c.terminates]) {
        assert.ok(ERR_CODES.includes(r), `reason須屬ERR_CODES: ${r}`)
    }
}


//assertErrFixed, error事件之msg須皆為固定詞彙(不含遠端原值)
function assertErrFixed(s) {
    for (let m of errs(s)) {
        assert.ok(ERR_CODES.includes(m), `error事件須為固定詞彙: ${m}`)
    }
}


//protoSnap, 內建原型之自有鍵快照(遠端輸入不得汙染原型)
function protoSnap() {
    let o = {}
    for (let [k, v] of Object.entries({ Object: Object.prototype, Array: Array.prototype, Function: Function.prototype })) {
        o[k] = Object.getOwnPropertyNames(v).sort()
    }
    return JSON.stringify(o) + String(({}).polluted) + String([].polluted)
}


//cancelChunks, 取消訊息之片(封套id為取消目標之id, 片id另取新id)
let cancelChunks = (target, metaId = `c-${target}`) => chunksOf({ t: 'cancel', id: target }, 16384, metaId)


//u8, 長度n之位元組
let u8 = (n = 1) => new Uint8Array(n).fill(65)


//合法之客戶端hello
let helloOf = (over = {}) => ({ v: 2, authorization: '', ...over })


describe('unit-session-server', function() {

    useViolationCheck()

    describe('建構', function() {

        it('o之鍵不合時同步拋錯invalid o.<鍵>', function() {
            let po = mkPo('server', OPT)
            let wo = evem()
            let bads = [
                [undefined, /invalid o/],
                [null, /invalid o/],
                [{}, /invalid o\.po/],
                [{ po: mkPo('client', OPT), wo }, /invalid o\.po/],
                [{ po }, /invalid o\.wo/],
                [{ po, wo: {} }, /invalid o\.wo/],
                [{ po, wo, diag: 'x' }, /invalid o\.diag/],
                [{ po, wo, trace: 'x' }, /invalid o\.trace/],
                [{ po, wo, timer: {} }, /invalid o\.timer/],
            ]
            for (let [o, re] of bads) {
                assert.throws(() => createServerSession(o), re)
            }
            let ss = createServerSession({ po, wo })
            for (let k of ['admitConn', 'checkConn', 'hello', 'attach', 'pushAll', 'pushTo', 'connIds', 'stopSessions', 'emit']) {
                assert.strictEqual(typeof ss[k], 'function', k)
            }
        })

    })

    describe('admitConn', function() {

        let refused = (s) => traces(s, 'conn-refused').map(({ type, ...x }) => x)

        it('連線數低於上限回true, 達上限回false並發conn-refused({ count, max }); 每段滿載期間只發一次error(server busy), 降到上限以下後重新計', function() {
            for (let max of [1, 2]) {
                let s = mkSrv({ opt: { maxConns: max } })
                for (let n = 0; n < max; n++) {
                    assert.strictEqual(s.ss.admitConn(n), true)
                }
                assert.deepStrictEqual(s.ev, [])
                for (let i = 0; i < 3; i++) {
                    assert.strictEqual(s.ss.admitConn(max), false)
                }
                assert.deepStrictEqual(refused(s), [{ count: max, max }, { count: max, max }, { count: max, max }])
                assert.deepStrictEqual(errs(s), ['server busy'])
                assert.deepStrictEqual(s.logs.map((l) => l.label), ['server busy'])
                //釋出一名額後再滿
                assert.strictEqual(s.ss.admitConn(max - 1), true)
                assert.strictEqual(s.ss.admitConn(max), false)
                assert.strictEqual(s.ss.admitConn(max + 5), false)
                assert.deepStrictEqual(errs(s), ['server busy', 'server busy'])
                assert.deepStrictEqual(refused(s).slice(3), [{ count: max, max }, { count: max + 5, max }])
            }
        })

        it('預設上限為10000', function() {
            let s = mkSrv()
            assert.strictEqual(s.ss.admitConn(0), true)
            assert.strictEqual(s.ss.admitConn(9999), true)
            assert.strictEqual(s.ss.admitConn(10000), false)
        })

        it('count非0以上之安全整數 → 同步拋錯, 不發任何通知', function() {
            let s = mkSrv({ opt: { maxConns: 1 } })
            for (let v of [undefined, null, -1, 1.5, NaN, Infinity, '1', [], {}, 2 ** 53]) {
                assert.throws(() => s.ss.admitConn(v), /^Error: invalid count: must be a non-negative integer$/)
            }
            assert.deepStrictEqual(s.ev, [])
            assert.deepStrictEqual(s.tr, [])
        })

        it('已停止者: 仍回傳判定結果與觀察事件, 不發error', function() {
            let s = mkSrv({ opt: { maxConns: 1 } })
            s.ss.stopSessions()
            assert.strictEqual(s.ss.admitConn(0), true)
            assert.strictEqual(s.ss.admitConn(1), false)
            assert.strictEqual(refused(s).length, 1)
            assert.deepStrictEqual(errs(s), [])
        })

        it('error監聽者內再入: 同一段期間仍只發一次; 監聽者與觀察函數拋錯不改變判定', function() {
            let s = mkSrv({ opt: { maxConns: 1 } })
            let inner = []
            s.wo.on('error', () => {
                inner.push(s.ss.admitConn(1))
                throw new Error('boom')
            })
            assert.strictEqual(s.ss.admitConn(1), false)
            assert.deepStrictEqual(inner, [false])
            assert.strictEqual(errs(s).filter((e) => e === 'server busy').length, 1)
            assert.strictEqual(refused(s).length, 2)
        })

        it('與會期之登錄無關: 不影響attach與已登錄之連線', function() {
            let s = mkSrv({ opt: { maxConns: 1 } })
            attV(s, { id: 'a' })
            assert.strictEqual(s.ss.admitConn(1), false)
            attV(s, { id: 'b' })
            assert.deepStrictEqual(s.ss.connIds().slice().sort(), ['a', 'b'])
        })

    })


    describe('checkConn', function() {

        //§7.3(10) 第 1 列
        it('停止後一律false, 且不再呼叫verifyConn', guarded(async() => {
            let n = 0
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        n += 1
                        return true
                    }
                }
            })
            assert.strictEqual(await s.ss.checkConn({ apiType: 'execute' }), true)
            s.ss.stopSessions()
            assert.strictEqual(await s.ss.checkConn({ apiType: 'execute' }), false)
            assert.strictEqual(n, 1)
        }))

        //§7.3(10) 第 1 列
        it('verifyConn給了而非函數: 全部拒絕, 並於建立後之下一個微任務發出一則error', guarded(async() => {
            for (let bad of ['yes', 1, {}]) {
                let s = mkSrv({ opt: { verifyConn: bad } })
                assert.deepStrictEqual(s.ev, [], '建立當下尚未發出')
                await Promise.resolve()
                assert.deepStrictEqual(errs(s), ['invalid verifyConn: must be a function, all connections will be denied'])
                assert.ok(ERR_CODES.includes(errs(s)[0]))
                assert.strictEqual(await s.ss.checkConn({ apiType: 'connect', authorization: '' }), false)
                assert.strictEqual(await s.ss.checkConn({ apiType: 'execute', authorization: '' }), false)
                assert.strictEqual(errs(s).length, 1, '每次拒絕不再另發error')
            }
        }))

        //§7.3(10) 第 1 列
        it('未給verifyConn: 一般物件之inp一律true; inp非一般物件則false', guarded(async() => {
            let s = mkSrv()
            assert.strictEqual(await s.ss.checkConn({ apiType: 'connect', authorization: '', query: {}, headers: {}, address: '' }), true)
            assert.strictEqual(await s.ss.checkConn({}), true)
            let rp = Proxy.revocable({}, {})
            rp.revoke()
            for (let bad of [null, undefined, 'x', 42, [], new Map(), () => {}, rp.proxy]) {
                assert.strictEqual(await s.ss.checkConn(bad), false)
            }
        }))

        //§7.3(10) 第 1 列
        it('verifyConn之結果須嚴格為true才放行(1、"true"、undefined、null、{}、false皆不放行)', guarded(async() => {
            let cases = [[true, true], [1, false], ['true', false], [undefined, false], [null, false], [{}, false], [false, false], [0, false]]
            for (let [v, want] of cases) {
                let s1 = mkSrv({ opt: { verifyConn: () => v } })
                assert.strictEqual(await s1.ss.checkConn({ apiType: 'execute' }), want, `sync ${String(v)}`)
                let s2 = mkSrv({ opt: { verifyConn: async() => v } })
                assert.strictEqual(await s2.ss.checkConn({ apiType: 'execute' }), want, `async ${String(v)}`)
            }
        }))

        //§7.3(10) 第 1 列
        it('verifyConn拋錯或reject: 回false且不產生unhandled rejection, 診斷不含authorization之權杖', guarded(async() => {
            let makers = [
                () => {
                    throw new Error('boom SECRET1234')
                },
                () => Promise.reject(new Error('boom SECRET1234')),
                async() => {
                    // eslint-disable-next-line no-throw-literal
                    throw 'raw SECRET1234' //刻意拋出非Error值
                },
            ]
            for (let mk of makers) {
                let s = mkSrv({ opt: { verifyConn: mk, logDetail: true } })
                let r = await s.ss.checkConn({ apiType: 'execute', authorization: 'Bearer SECRET1234' })
                assert.strictEqual(r, false)
                assert.ok(s.logs.length >= 1, '拋錯須記診斷')
                assert.ok(inspect(s.logs, { depth: 6 }).includes('boom') || inspect(s.logs, { depth: 6 }).includes('raw'), '診斷帶細節(非空洞斷言)')
                assert.ok(!inspect(s.logs, { depth: 6 }).includes('SECRET1234'), '權杖須遮罩')
                assert.deepStrictEqual(errs(s), [])
            }
        }))

        //§7.3(10) 第 1 列
        it('verifyConn收到凍結快照: 其後改動inp不影響; 非字串authorization為空字串; 多餘鍵不帶入', guarded(async() => {
            let seen = []
            let g = gate()
            let s = mkSrv({
                opt: {
                    verifyConn: (x) => {
                        seen.push(x)
                        return g.p
                    }
                }
            })
            let inp = { apiType: 'execute', authorization: 'Bearer t1', query: { q: 1 }, headers: { h: 1 }, address: '1.2.3.4', extra: 'x' }
            let p = s.ss.checkConn(inp)
            inp.authorization = 'changed'
            inp.apiType = 'push'
            inp.address = 'changed'
            g.res(true)
            assert.strictEqual(await p, true)
            assert.strictEqual(seen.length, 1)
            assert.ok(Object.isFrozen(seen[0]))
            assert.deepStrictEqual(seen[0], { apiType: 'execute', authorization: 'Bearer t1', query: { q: 1 }, headers: { h: 1 }, address: '1.2.3.4' })
            seen.length = 0
            g.res(true)
            for (let a of [undefined, null, 123, {}, ['x']]) {
                await s.ss.checkConn({ apiType: 'execute', authorization: a })
            }
            assert.deepStrictEqual(seen.map((x) => x.authorization), ['', '', '', '', ''])
        }))

        //§7.3(10) 第 1 列
        it('檢查期間stopSessions: verifyConn之結果(true或reject)皆為false', guarded(async() => {
            let g = gate()
            let s = mkSrv({ opt: { verifyConn: () => g.p } })
            let p = s.ss.checkConn({ apiType: 'execute' })
            s.ss.stopSessions()
            g.res(true)
            assert.strictEqual(await p, false)
            let g2 = gate()
            let s2 = mkSrv({ opt: { verifyConn: () => g2.p } })
            let p2 = s2.ss.checkConn({ apiType: 'execute' })
            s2.ss.stopSessions()
            g2.rej(new Error('late'))
            assert.strictEqual(await p2, false)
        }))

        //§7.3(10) 第 1 列
        it('inp之欄位讀取拋錯: 回false(Promise恆resolve), 不呼叫verifyConn', guarded(async() => {
            let n = 0
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        n += 1
                        return true
                    }
                }
            })
            for (let k of ['authorization', 'apiType', 'query', 'headers', 'address']) {
                let bad = { apiType: 'execute', authorization: 'x' }
                Object.defineProperty(bad, k, {
                    enumerable: true,
                    get() {
                        throw new Error('getter')
                    }
                })
                assert.strictEqual(await s.ss.checkConn(bad), false, k)
            }
            assert.strictEqual(n, 0)
        }))

        //§7.3(10) 第 1 列(R-CR-10: 交給verifyConn之query與headers為淺複本)
        it('verifyConn內改動query與headers(改值、增鍵、刪鍵、改動陣列值)不影響其後各次驗證, 亦不影響轉接層之conn', guarded(async() => {
            let seen = []
            let s = mkSrv({
                opt: {
                    verifyConn: (x) => {
                        seen.push([x.apiType, JSON.stringify(x.query), JSON.stringify(x.headers)])
                        x.query.role = 'changed'
                        x.query.tags.push('changed')
                        x.headers.added = 'changed'
                        delete x.headers.origin
                        return true
                    }
                }
            })
            s.wo.on('execute', (func, input, pm) => pm.resolve(1))
            let query = { role: 'user', tags: ['a', 'b'] }
            let headers = { 'origin': 'http://a', 'x-n': '1' }
            let { h } = att(s, { id: 'k1', query, headers })
            h.onHello({ v: 2, chunkBytes: 16384, authorization: '' })
            await idle()
            feed(h.onChunk, reqEnv('r1'))
            await idle()
            feed(h.onChunk, pushEnv('p1'))
            await idle()
            let q = '{"role":"user","tags":["a","b"]}'
            let hd = '{"origin":"http://a","x-n":"1"}'
            assert.deepStrictEqual(seen, [['connect', q, hd], ['execute', q, hd], ['push', q, hd]])
            assert.strictEqual(JSON.stringify(query), q)
            assert.strictEqual(JSON.stringify(headers), hd)
        }))

        //§7.3(10) 第 1 列
        it('query與headers之淺複本: 只複製一層(值為陣列者複製, 值為物件者同一參考); 無原型之物件其複本亦無原型; 鍵__proto__為一般鍵', guarded(async() => {
            let seen = null
            let s = mkSrv({
                opt: {
                    verifyConn: (x) => {
                        seen = x
                        return true
                    }
                }
            })
            let inner = { a: 1 }
            let arr = ['a', inner]
            let kp = '__proto__' //無原型之物件: 一般鍵(查詢字串之鍵由遠端決定)
            let query = Object.assign(Object.create(null), { arr, inner })
            query[kp] = 'p'
            let headers = JSON.parse('{"h":1,"__proto__":{"polluted":true}}')
            assert.strictEqual(await s.ss.checkConn({ apiType: 'connect', query, headers }), true)
            assert.notStrictEqual(seen.query, query)
            assert.strictEqual(Object.getPrototypeOf(seen.query), null)
            assert.deepStrictEqual(Object.keys(seen.query), ['arr', 'inner', kp])
            assert.strictEqual(seen.query[kp], 'p')
            assert.notStrictEqual(seen.query.arr, arr)
            assert.deepStrictEqual(seen.query.arr, arr)
            assert.strictEqual(seen.query.arr[1], inner)
            assert.strictEqual(seen.query.inner, inner)
            assert.notStrictEqual(seen.headers, headers)
            assert.strictEqual(Object.getPrototypeOf(seen.headers), Object.prototype)
            assert.deepStrictEqual(Object.keys(seen.headers), ['h', kp])
            assert.strictEqual(seen.headers.polluted, undefined)
        }))

        //§7.3(10) 第 1 列
        it('query與headers非一般物件者(undefined、null、字串、陣列、Map、類別實例)照原樣交出', guarded(async() => {
            class Bag {}
            let seen = null
            let s = mkSrv({
                opt: {
                    verifyConn: (x) => {
                        seen = x
                        return true
                    }
                }
            })
            for (let v of [undefined, null, 'a=1', ['a'], new Map([['a', 1]]), new Bag()]) {
                assert.strictEqual(await s.ss.checkConn({ apiType: 'connect', query: v, headers: v }), true)
                assert.strictEqual(seen.query, v)
                assert.strictEqual(seen.headers, v)
            }
        }))

        //§7.3(10) 第 1 列
        it('query與headers之內容讀取拋錯: 回false且不呼叫verifyConn; 未給verifyConn者不讀其內容(放行同前)', guarded(async() => {
            let n = 0
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        n += 1
                        return true
                    }
                }
            })
            let s0 = mkSrv()
            let bad = {
                get a() {
                    throw new Error('getter')
                }
            }
            let rp = Proxy.revocable([], {})
            rp.revoke()
            for (let v of [bad, { a: rp.proxy }]) {
                for (let k of ['query', 'headers']) {
                    assert.strictEqual(await s.ss.checkConn({ apiType: 'connect', [k]: v }), false, k)
                    assert.strictEqual(await s0.ss.checkConn({ apiType: 'connect', [k]: v }), true, k)
                }
            }
            assert.strictEqual(n, 0)
            assert.deepStrictEqual(errs(s), [])
        }))

        //§7.3(10) 第 1 列
        it('未給verifyConn者不讀輸入之任何欄位: 各欄為拋錯之取值器者亦resolve true; 非一般物件與已停止者仍為false', guarded(async() => {
            let reads = []
            let mk = (ks) => {
                let r = {}
                for (let k of ks) {
                    Object.defineProperty(r, k, {
                        enumerable: true,
                        get() {
                            reads.push(k)
                            throw new Error('getter')
                        }
                    })
                }
                return r
            }
            let keys = ['authorization', 'apiType', 'query', 'headers', 'address']
            let s = mkSrv()
            for (let ks of [...keys.map((k) => [k]), keys]) {
                assert.strictEqual(await s.ss.checkConn(mk(ks)), true, ks.join())
            }
            assert.deepStrictEqual(reads, [])
            for (let bad of [null, undefined, [], 'x', 1, new Map()]) {
                assert.strictEqual(await s.ss.checkConn(bad), false)
            }
            //對照: 給了verifyConn者會讀各欄, 讀取拋錯者視為不通過且不呼叫verifyConn
            let n = 0
            let s2 = mkSrv({
                opt: {
                    verifyConn: () => {
                        n += 1
                        return true
                    }
                }
            })
            for (let k of keys) {
                assert.strictEqual(await s2.ss.checkConn(mk([k])), false, k)
            }
            assert.deepStrictEqual(reads, keys)
            assert.strictEqual(n, 0)
            s.ss.stopSessions()
            assert.strictEqual(await s.ss.checkConn({}), false)
        }))

    })

    describe('hello', function() {

        //§7.3(10) 第 2 列
        it('回傳協定版本2與己方之片長與訊息上限, 每次為新物件', function() {
            let s = mkSrv({ opt: { chunkBytes: 32768, maxMessageBytes: 100000 } })
            assert.strictEqual(PROTOCOL_VERSION, 2)
            let a = s.ss.hello()
            assert.deepStrictEqual(a, { v: 2, chunkBytes: 32768, maxMessageBytes: 100000 })
            a.v = 99
            a.chunkBytes = 1
            assert.deepStrictEqual(s.ss.hello(), { v: 2, chunkBytes: 32768, maxMessageBytes: 100000 })
        })

    })

    describe('attach', function() {

        //§7.3(10) 第 3 列
        it('conn不合(缺成員、非物件、id空或非字串、id讀取拋錯)同步拋錯, 且不登錄', function() {
            let s = mkSrv()
            let ok = createFakeConn().conn
            let noId = (id) => ({ ...ok, id })
            let throwId = { ...ok }
            Object.defineProperty(throwId, 'id', {
                enumerable: true,
                get() {
                    throw new Error('getter')
                }
            })
            let bads = [null, undefined, 'x', 42, {}, { ...ok, sendChunk: undefined }, { ...ok, sendControl: 'x' }, { ...ok, close: null }, noId(''), noId(5), noId(undefined), noId(null), throwId]
            for (let bad of bads) {
                assert.throws(() => s.ss.attach(bad), /invalid conn/)
            }
            assert.deepStrictEqual(s.ss.connIds(), [])
            assert.strictEqual(s.timer.pending(), 0)
        })

        //§7.3(10) 第 3 列
        it('已驗證模式: 不等hello, 直接送伺服端hello並發connChange; 其後之客戶端hello被忽略', guarded(async() => {
            let n = 0
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        n += 1
                        return true
                    }
                }
            })
            let { c, h } = attV(s, { id: 'k1' })
            assert.deepStrictEqual(c.controls, [{ t: 'hello', v: 2, chunkBytes: 16384, maxMessageBytes: 262144 }])
            assert.deepStrictEqual(changes(s), [['k1']])
            assert.deepStrictEqual(s.ss.connIds(), ['k1'])
            assert.strictEqual(s.timer.pending(), 0, '已驗證模式不起hello計時')
            h.onHello(helloOf({ authorization: 'Bearer x' }))
            await idle()
            assert.strictEqual(c.controls.length, 1)
            assert.strictEqual(n, 0)
            assert.deepStrictEqual(changes(s), [['k1']])
        }))

        //§7.3(10) 第 3 列
        it('已驗證模式之對端片長只取conn.peerChunkBytes: 客戶端hello之chunkBytes不採用; 未給peerChunkBytes者取己方之值', guarded(async() => {
            for (let [peer, want] of [[undefined, 65536], [16384, 16384]]) {
                let s = mkSrv({ opt: { chunkBytes: 65536 } })
                let { c, h } = attV(s, { id: 'k1', peerChunkBytes: peer })
                h.onHello(helloOf({ chunkBytes: 32768 }))
                await idle()
                let p = s.ss.pushTo('k1', 'x'.repeat(100000))
                assert.strictEqual(c.sent[0].bytes.length, want)
                ackAll(c)
                await p
            }
        }))

        //§7.3(10) 第 3 列
        it('未驗證模式: 收到合格hello並驗證通過後才送伺服端hello與發connChange; 驗證時帶apiType connect與連線之query、headers、address', guarded(async() => {
            let seen = []
            let g = gate()
            let s = mkSrv({
                opt: {
                    verifyConn: (x) => {
                        seen.push(x)
                        return g.p
                    }
                }
            })
            let { c, h } = att(s, { id: 'k1', address: '10.1.1.1', query: { a: 1 }, headers: { h: 'v' } })
            assert.strictEqual(s.timer.pending(), 1, '起hello計時')
            assert.deepStrictEqual(s.ss.connIds(), [], '握手前不在線')
            h.onHello(helloOf({ authorization: 'Bearer tok12' }))
            await idle()
            assert.deepStrictEqual(c.controls, [], '驗證完成前不送hello')
            assert.deepStrictEqual(changes(s), [])
            g.res(true)
            await idle()
            assert.deepStrictEqual(seen, [{ apiType: 'connect', authorization: 'Bearer tok12', query: { a: 1 }, headers: { h: 'v' }, address: '10.1.1.1' }])
            assert.deepStrictEqual(c.controls, [{ t: 'hello', v: 2, chunkBytes: 16384, maxMessageBytes: 262144 }])
            assert.deepStrictEqual(changes(s), [['k1']])
            assert.deepStrictEqual(s.ss.connIds(), ['k1'])
            assert.strictEqual(s.timer.pending(), 0, '握手完成後hello計時已清除')
            assert.deepStrictEqual(c.closes, [])
        }))

        //§7.3(10) 第 3 列
        it('重複之客戶端hello只驗證一次', guarded(async() => {
            let n = 0
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        n += 1
                        return true
                    }
                }
            })
            let { c, h } = att(s)
            h.onHello(helloOf())
            h.onHello(helloOf())
            await idle()
            h.onHello(helloOf())
            await idle()
            assert.strictEqual(n, 1)
            assert.strictEqual(c.controls.length, 1)
            assert.deepStrictEqual(changes(s), [['k1']])
        }))

        //§7.3(10) 第 3 列
        it('hello前收到資料片: ack protocol error、發error並關閉連線, 不殘留計時器, 其後之hello不再受理', guarded(async() => {
            let n = 0
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        n += 1
                        return true
                    }
                }
            })
            let { c, h } = att(s)
            let acks = feed(h.onChunk, reqEnv('r1'))
            assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(errs(s), ['protocol error'])
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.strictEqual(s.timer.pending(), 0)
            assert.deepStrictEqual(c.controls, [])
            assert.deepStrictEqual(changes(s), [])
            h.onHello(helloOf())
            await idle()
            assert.strictEqual(n, 0)
            assert.deepStrictEqual(c.controls, [])
            assertReasons(c)
        }))

        //§7.3(10) 第 3 列
        it('hello計時(ackTimeoutMs)逾時: 發error並以protocol error強制中斷(terminate), 並有hello-timeout之trace', guarded(async() => {
            let s = mkSrv()
            let { c } = att(s)
            s.timer.advance(999)
            assert.deepStrictEqual(c.closes, [], '未到期不關閉')
            assert.deepStrictEqual(c.terminates, [], '未到期不中斷')
            assert.deepStrictEqual(errs(s), [])
            s.timer.advance(1)
            assert.deepStrictEqual(c.terminates, ['protocol error'])
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(errs(s), ['protocol error'])
            assert.strictEqual(traces(s, 'hello-timeout').length, 1)
            assert.strictEqual(s.timer.pending(), 0)
            assert.deepStrictEqual(s.ss.connIds(), [])
            assertReasons(c)
        }))

        //§7.3(10) 第 3 列
        it('版本不合或不合格之hello: 發error並以protocol version mismatch關閉, 不驗證不送hello', guarded(async() => {
            let bads = [
                { v: 1 }, { v: '2' }, { v: 3 }, {}, null, undefined, 'hello', [2],
                { v: 2, chunkBytes: 100 }, { v: 2, chunkBytes: '16384' }, { v: 2, chunkBytes: NaN }, { v: 2, chunkBytes: 1024 * 1024 + 1 },
            ]
            for (let bad of bads) {
                let n = 0
                let s = mkSrv({
                    opt: {
                        verifyConn: () => {
                            n += 1
                            return true
                        }
                    }
                })
                let { c, h } = att(s)
                h.onHello(bad)
                await idle()
                let nm = inspect(bad)
                assert.deepStrictEqual(c.closes, ['protocol version mismatch'], nm)
                assert.deepStrictEqual(errs(s), ['protocol version mismatch'], nm)
                assert.strictEqual(n, 0, nm)
                assert.deepStrictEqual(c.controls, [], nm)
                assert.deepStrictEqual(changes(s), [], nm)
                assert.strictEqual(s.timer.pending(), 0, nm)
                assertReasons(c)
            }
        }))

        //§7.3(10) 第 3 列
        it('驗證不通過(false、拋錯、reject): 以permission denied關閉, 不送hello不發connChange', guarded(async() => {
            let makers = [
                () => false,
                () => {
                    throw new Error('no')
                },
                () => Promise.reject(new Error('no')),
                () => 'true',
            ]
            for (let mk of makers) {
                let s = mkSrv({ opt: { verifyConn: mk } })
                let { c, h } = att(s)
                h.onHello(helloOf())
                await idle()
                assert.deepStrictEqual(c.closes, ['permission denied'])
                assert.deepStrictEqual(c.controls, [])
                assert.deepStrictEqual(changes(s), [])
                assert.deepStrictEqual(s.ss.connIds(), [])
                assert.strictEqual(s.timer.pending(), 0)
                assertReasons(c)
            }
        }))

        //§7.3(10) 第 3 列
        it('驗證結果晚於連線關閉: 丟棄(不送hello、不發connChange、不再關閉)', guarded(async() => {
            let g = gate()
            let s = mkSrv({ opt: { verifyConn: () => g.p } })
            let { c, h } = att(s)
            h.onHello(helloOf())
            await idle()
            h.onClose()
            g.res(true)
            await idle()
            assert.deepStrictEqual(c.controls, [])
            assert.deepStrictEqual(changes(s), [])
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(s.ss.connIds(), [])
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 3 列
        it('驗證結果晚於stopSessions: 丟棄(不送hello、不發connChange)', guarded(async() => {
            let g = gate()
            let s = mkSrv({ opt: { verifyConn: () => g.p } })
            let { c, h } = att(s)
            h.onHello(helloOf())
            await idle()
            s.ss.stopSessions()
            g.res(true)
            await idle()
            assert.deepStrictEqual(c.controls, [])
            assert.deepStrictEqual(changes(s), [])
            assert.deepStrictEqual(s.ss.connIds(), [])
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 3 列
        it('stopSessions後attach: 以disconnected by server關閉並回傳不作用之處理器', guarded(async() => {
            let s = mkSrv()
            s.ss.stopSessions()
            for (let opt of [undefined, { verified: true }]) {
                let { c, h } = att(s, { id: 'late' }, opt)
                assert.deepStrictEqual(c.closes, ['disconnected by server'])
                assert.deepStrictEqual(c.terminates, [])
                assert.deepStrictEqual(c.controls, [])
                assert.strictEqual(typeof h.onHello, 'function')
                assert.strictEqual(typeof h.onChunk, 'function')
                assert.strictEqual(typeof h.onClose, 'function')
                h.onHello(helloOf())
                let acks = feed(h.onChunk, reqEnv('r1'))
                h.onClose()
                await idle()
                assert.deepStrictEqual(acks, [], '空處理器不回ack')
                assert.deepStrictEqual(c.controls, [])
                assertReasons(c)
            }
            assert.deepStrictEqual(s.ss.connIds(), [])
            assert.deepStrictEqual(changes(s), [])
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 3 列
        it('重複之連線id: 後者以protocol error關閉且處理器不作用, 先者不受影響', guarded(async() => {
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve('ok'))
            let a = attV(s, { id: 'dup' })
            let b = attV(s, { id: 'dup' })
            assert.deepStrictEqual(b.c.closes, ['protocol error'])
            assert.deepStrictEqual(b.c.controls, [])
            b.h.onClose()
            assert.deepStrictEqual(feed(b.h.onChunk, reqEnv('x1')), [])
            assert.deepStrictEqual(a.c.closes, [])
            assert.deepStrictEqual(s.ss.connIds(), ['dup'])
            assert.deepStrictEqual(changes(s), [['dup']], '只有先者發過connChange')
            let acks = feed(a.h.onChunk, reqEnv('r1'))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.deepStrictEqual(msgsOf(a.c).map((m) => m.output), ['ok'])
            assertReasons(b.c)
        }))

        //§7.3(10) 第 3 列
        it('握手中(尚未ready)之id亦不可重複登錄', guarded(async() => {
            let s = mkSrv()
            let a = att(s, { id: 'dup' })
            let b = att(s, { id: 'dup' })
            assert.deepStrictEqual(b.c.closes, ['protocol error'])
            assert.deepStrictEqual(a.c.closes, [])
            a.h.onHello(helloOf())
            await idle()
            assert.deepStrictEqual(s.ss.connIds(), ['dup'])
            assertReasons(b.c)
        }))

        //§7.3(10) 第 3 列
        it('外送片長取己方與對端peerChunkBytes之較小者(對端較小者以其為準)', guarded(async() => {
            let s = mkSrv({ opt: { chunkBytes: 65536 } })
            let { c } = attV(s, { id: 'k1', peerChunkBytes: 16384 })
            let p = s.ss.pushTo('k1', 'x'.repeat(40000))
            let sizes = c.sent.map((r) => r.bytes.length)
            assert.ok(sizes.length >= 3, `片數${sizes.length}`)
            assert.ok(sizes.every((n) => n <= 16384), `各片須不逾對端片長: ${sizes}`)
            assert.strictEqual(c.sent[0].meta.total, Math.ceil(sizes.reduce((a, n) => a + n, 0) / 16384))
            ackAll(c)
            assert.strictEqual(await p, undefined)
        }))

        //§7.3(10) 第 3 列
        it('外送片長取較小者(己方較小者以己方為準), 對端peerChunkBytes不合者視為未告知', guarded(async() => {
            for (let peer of [1048576, 100, 16383, 2 ** 21, NaN, '16384', undefined, null]) {
                let s = mkSrv({ opt: { chunkBytes: 16384 } })
                let { c } = attV(s, { id: 'k1', peerChunkBytes: peer })
                let p = s.ss.pushTo('k1', 'x'.repeat(40000))
                let sizes = c.sent.map((r) => r.bytes.length)
                assert.ok(sizes.every((n) => n <= 16384), `${String(peer)}: 各片須不逾己方片長`)
                assert.ok(sizes.length >= 3, `${String(peer)}: 片數${sizes.length}`)
                ackAll(c)
                await p
            }
            //對端不合時以己方片長(65536)送出, 40000位元組一片
            let s2 = mkSrv({ opt: { chunkBytes: 65536 } })
            let { c: c2 } = attV(s2, { id: 'k1', peerChunkBytes: 100 })
            let p2 = s2.ss.pushTo('k1', 'x'.repeat(40000))
            assert.strictEqual(c2.sent.length, 1)
            ackAll(c2)
            await p2
        }))

        //§7.3(10) 第 3 列
        it('未驗證模式: 客戶端hello告知之chunkBytes為外送片長之依據', guarded(async() => {
            let s = mkSrv({ opt: { chunkBytes: 65536 } })
            let { c, h } = att(s, { id: 'k1', peerChunkBytes: 65536 })
            h.onHello(helloOf({ chunkBytes: 16384 }))
            await idle()
            let p = s.ss.pushTo('k1', 'x'.repeat(40000))
            assert.ok(c.sent.length >= 3)
            assert.ok(c.sent.every((r) => r.bytes.length <= 16384))
            ackAll(c)
            await p
        }))

        it('推送逾外送上限(maxInflightPerConn): reject server busy且每條逾限之連線各發一次over-budget(scope為sends); 未逾限者不發', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            let a = attV(s, { id: 'k1' })
            let b = attV(s, { id: 'k2' })
            await idle()
            let p1 = s.ss.pushTo('k1', 1)
            assert.deepStrictEqual(traces(s, 'over-budget'), [], '上限內不發')
            await assert.rejects(s.ss.pushTo('k1', 2), (e) => e === 'server busy')
            assert.deepStrictEqual(traces(s, 'over-budget').map((t) => t.scope), ['sends'])
            let p2 = s.ss.pushAll(3) //k1逾限、k2未逾限
            assert.deepStrictEqual(traces(s, 'over-budget').map((t) => t.scope), ['sends', 'sends'])
            ackAll(a.c)
            ackAll(b.c)
            await p1
            assert.deepStrictEqual(await p2, { total: 2, ok: 1, failed: 1 })
        }))

        //§7.3(10) 第 3 列
        it('release: 該訊息之全部片段落定時才對每片所回之handle呼叫release各一次', guarded(async() => {
            let rels = []
            let s = mkSrv()
            let { c } = attV(s, { id: 'k1', sendChunk: (meta) => ({ release: () => rels.push(meta.seq) }) })
            let p = s.ss.pushTo('k1', 'x'.repeat(40000))
            let n = c.sent.length
            assert.ok(n >= 3)
            c.sent[0].acked = true
            c.sent[0].ackCb({ ok: true })
            c.sent[1].acked = true
            c.sent[1].ackCb({ ok: true })
            await idle()
            assert.deepStrictEqual(rels, [], '尚有片未ack不釋放')
            ackAll(c)
            await p
            await idle()
            assert.deepStrictEqual([...rels].sort(), c.sent.map((r) => r.meta.seq).sort())
        }))

        //§7.3(10) 第 3 列
        it('release: 連線中斷使外送以disconnected落定時亦呼叫', guarded(async() => {
            let rels = []
            let s = mkSrv()
            let { c, h } = attV(s, { id: 'k1', sendChunk: (meta) => ({ release: () => rels.push(meta.seq) }) })
            let p = s.ss.pushTo('k1', 'x'.repeat(40000))
            let n = c.sent.length
            assert.ok(n >= 3)
            h.onClose()
            await assert.rejects(p, (e) => e === 'disconnected')
            await idle()
            assert.strictEqual(rels.length, n)
        }))

        //§7.3(10) 第 3 列
        it('sendChunk之回傳(true、undefined、null、無release、release非函數)皆視為已送出且無須釋放', guarded(async() => {
            for (let ret of [true, undefined, null, {}, { release: 5 }]) {
                let s = mkSrv()
                let { c } = attV(s, { id: 'k1', sendChunk: () => ret })
                let p = s.ss.pushTo('k1', { a: 1 })
                assert.strictEqual(c.sent.length, 1)
                ackAll(c)
                assert.strictEqual(await p, undefined, inspect(ret))
            }
        }))

        //§7.3(10) 第 3 列
        it('release拋錯被隔離, 其餘片之release照常呼叫', guarded(async() => {
            let n = 0
            let s = mkSrv()
            let { c } = attV(s, {
                id: 'k1',
                sendChunk: () => ({
                    release: () => {
                        n += 1
                        throw new Error('release boom')
                    }
                })
            })
            let p = s.ss.pushTo('k1', 'x'.repeat(40000))
            let total = c.sent.length
            ackAll(c)
            await p
            await idle()
            assert.strictEqual(n, total)
        }))

        //§7.3(10) 第 3 列
        it('sendChunk回傳false或拋錯: 該次外送以disconnected落定; 回傳被拒絕之Promise視為已送出且不成為unhandled rejection', guarded(async() => {
            let s = mkSrv()
            attV(s, { id: 'f1', sendChunk: () => false })
            attV(s, {
                id: 'f2',
                sendChunk: () => {
                    throw new Error('send boom')
                }
            })
            let { c: c3 } = attV(s, { id: 'f3', sendChunk: () => Promise.reject(new Error('async boom')) })
            await assert.rejects(s.ss.pushTo('f1', 1), (e) => e === 'disconnected')
            await assert.rejects(s.ss.pushTo('f2', 1), (e) => e === 'disconnected')
            let p3 = s.ss.pushTo('f3', 1)
            assert.strictEqual(c3.sent.length, 1)
            ackAll(c3)
            assert.strictEqual(await p3, undefined)
        }))

        //§7.3(10) 第 3 列
        it('ack逾時: 對該連線呼叫terminate(reason屬ERR_CODES)而不呼叫close; 全部ack及時者不逾時', guarded(async() => {
            let s = mkSrv()
            let { c } = attV(s, { id: 'k1' })
            let p = s.ss.pushTo('k1', { a: 1 })
            let order = []
            p.then(() => order.push('resolved'), (e) => order.push(`rejected:${e}`))
            s.timer.advance(999)
            await idle()
            assert.deepStrictEqual(c.terminates, [])
            s.timer.advance(1)
            await idle()
            assert.deepStrictEqual(order, ['rejected:timeout'])
            assert.deepStrictEqual(c.terminates, ['timeout'])
            assert.deepStrictEqual(c.closes, [])
            assertReasons(c)
            //及時ack: 不逾時
            let s2 = mkSrv()
            let { c: c2 } = attV(s2, { id: 'k2' })
            let p2 = s2.ss.pushTo('k2', { a: 1 })
            ackAll(c2)
            await p2
            s2.timer.advance(100000)
            await idle()
            assert.deepStrictEqual(c2.terminates, [])
            assert.deepStrictEqual(c2.closes, [])
            assert.strictEqual(s2.timer.pending(), 0)
        }))

        //§7.3(10) 第 3 列
        it('ack逾時而conn未提供terminate: 改以close(timeout)', guarded(async() => {
            let s = mkSrv()
            let { c } = attV(s, { id: 'k1', noTerminate: true })
            let p = s.ss.pushTo('k1', { a: 1 })
            s.timer.advance(1000)
            await assert.rejects(p, (e) => e === 'timeout')
            await idle()
            assert.deepStrictEqual(c.closes, ['timeout'])
            assertReasons(c)
        }))

        //§7.3(10) 第 3 列
        it('sendControl、close、terminate拋錯或回傳被拒絕之Promise時被隔離', guarded(async() => {
            //sendControl(hello)同步拋錯: hello確定未送出, 連線不公告(無connChange、connIds不含)並以terminate結束; 回傳被拒絕之Promise: 無從同步得知, 視為已送出, 連線照常就緒並發connChange
            let s = mkSrv()
            let { c: ca } = attV(s, {
                id: 'a',
                sendControl: () => {
                    throw new Error('ctl boom')
                }
            })
            attV(s, { id: 'b', sendControl: () => Promise.reject(new Error('ctl async boom')) })
            assert.deepStrictEqual(s.ss.connIds(), ['b'])
            assert.deepStrictEqual(changes(s).map((a) => [...a].sort()), [['b']])
            assert.deepStrictEqual(ca.terminates, ['disconnected'])
            assert.deepStrictEqual(ca.closes, [])
            //close拋錯、reject
            for (let cl of [() => {
                throw new Error('close boom')
            }, () => Promise.reject(new Error('close async boom'))]) {
                let s2 = mkSrv()
                att(s2, { id: 'k1', close: cl })
                assert.doesNotThrow(() => s2.timer.advance(1000))
            }
            //terminate拋錯、reject
            for (let tm of [() => {
                throw new Error('term boom')
            }, () => Promise.reject(new Error('term async boom'))]) {
                let s3 = mkSrv()
                attV(s3, { id: 'k1', terminate: tm })
                let p = s3.ss.pushTo('k1', 1)
                s3.timer.advance(1000)
                await assert.rejects(p, (e) => e === 'timeout')
                await idle()
            }
        }))

    })

    describe('onChunk(組裝)', function() {

        //惡意或畸形之片段: mk(k)回傳[meta, payload], 同一連線連送3次(k為0、1、2, 使id各異以免被視為已拒收之後續片)
        let rp = Proxy.revocable({}, {})
        rp.revoke()
        let getterMeta = (k) => {
            let m = { id: `a${k}`, seq: 0 }
            Object.defineProperty(m, 'total', {
                enumerable: true,
                get() {
                    throw new Error('getter')
                }
            })
            return m
        }
        let M = (over) => (k) => [{ id: `a${k}`, seq: 0, total: 1, ...over }, u8()]
        let P = (payload) => (k) => [{ id: `a${k}`, seq: 0, total: 1 }, payload]
        let E = (env) => (k) => [{ id: `a${k}`, seq: 0, total: 1 }, encodeEnvelope({ ...env, id: `a${k}` }).bytes]
        const HOSTILE = [
            { name: 'total為Infinity', mk: M({ total: Infinity }), code: 'protocol error' },
            { name: 'total為NaN', mk: M({ total: NaN }), code: 'protocol error' },
            { name: 'total為小數', mk: M({ total: 1.5 }), code: 'protocol error' },
            { name: 'total為負數', mk: M({ total: -1 }), code: 'protocol error' },
            { name: 'total為0', mk: M({ total: 0 }), code: 'protocol error' },
            { name: 'total為字串', mk: M({ total: '1' }), code: 'protocol error' },
            { name: 'total為null', mk: M({ total: null }), code: 'protocol error' },
            { name: 'total為2的53次方(非安全整數)', mk: M({ total: 2 ** 53 }), code: 'protocol error' },
            { name: 'total為巨大之安全整數', mk: M({ total: Number.MAX_SAFE_INTEGER }), code: 'message too large' },
            { name: 'total為1e9', mk: M({ total: 1e9 }), code: 'message too large' },
            { name: 'total剛超過片數上限(17>16)', mk: M({ total: 17 }), code: 'message too large' },
            { name: 'seq為負數', mk: M({ seq: -1, total: 3 }), code: 'protocol error' },
            { name: 'seq為小數', mk: M({ seq: 0.5, total: 3 }), code: 'protocol error' },
            { name: 'seq為NaN', mk: M({ seq: NaN, total: 3 }), code: 'protocol error' },
            { name: 'seq為Infinity', mk: M({ seq: Infinity, total: Infinity }), code: 'protocol error' },
            { name: 'seq為字串', mk: M({ seq: '0' }), code: 'protocol error' },
            { name: 'seq等於total', mk: M({ seq: 2, total: 2 }), code: 'protocol error' },
            { name: 'seq大於total', mk: M({ seq: 9, total: 2 }), code: 'protocol error' },
            { name: '缺片(首片seq不為0)', mk: M({ seq: 1, total: 3 }), code: 'protocol error' },
            { name: 'id為__proto__而total為Infinity', mk: () => [{ id: '__proto__', seq: 0, total: Infinity }, u8()], code: 'protocol error' },
            { name: 'id為constructor而seq為負數', mk: () => [{ id: 'constructor', seq: -1, total: 3 }, u8()], code: 'protocol error' },
            { name: 'id超長(65字元)', mk: () => [{ id: 'x'.repeat(65), seq: 0, total: 1 }, u8()], code: 'protocol error' },
            { name: 'id為一萬字元', mk: () => [{ id: 'x'.repeat(10000), seq: 0, total: 1 }, u8()], code: 'protocol error' },
            { name: 'id為空字串', mk: () => [{ id: '', seq: 0, total: 1 }, u8()], code: 'protocol error' },
            { name: 'id含空白與斜線', mk: () => [{ id: 'a b/../c', seq: 0, total: 1 }, u8()], code: 'protocol error' },
            { name: 'id為null', mk: M({ id: null }), code: 'protocol error' },
            { name: 'id為數字', mk: M({ id: 123 }), code: 'protocol error' },
            { name: 'id為物件', mk: M({ id: {} }), code: 'protocol error' },
            { name: 'id為陣列', mk: M({ id: ['a'] }), code: 'protocol error' },
            { name: 'meta為null', mk: () => [null, u8()], code: 'protocol error' },
            { name: 'meta為字串', mk: () => ['meta', u8()], code: 'protocol error' },
            { name: 'meta為陣列', mk: () => [[], u8()], code: 'protocol error' },
            { name: 'meta為函數', mk: () => [() => {}, u8()], code: 'protocol error' },
            { name: 'meta為已撤銷之Proxy', mk: () => [rp.proxy, u8()], code: 'protocol error' },
            { name: 'meta欄位讀取拋錯', mk: (k) => [getterMeta(k), u8()], code: 'protocol error' },
            { name: '酬載為undefined', mk: P(undefined), code: 'protocol error' },
            { name: '酬載為null', mk: P(null), code: 'protocol error' },
            { name: '酬載為字串', mk: P('abc'), code: 'protocol error' },
            { name: '酬載為一般陣列', mk: P([1, 2, 3]), code: 'protocol error' },
            { name: '酬載為物件', mk: P({ length: 3 }), code: 'protocol error' },
            { name: '酬載為已撤銷之Proxy', mk: P(rp.proxy), code: 'protocol error' },
            { name: '酬載長度0', mk: P(new Uint8Array(0)), code: 'protocol error' },
            { name: '酬載超過chunkBytes', mk: P(u8(16385)), code: 'protocol error' },
            { name: '位元組無法解成封套', mk: P(new Uint8Array([1, 2, 3, 4])), code: 'protocol error' },
            { name: '封套種類不在表內', mk: E({ t: 'bogus' }), code: 'protocol error' },
            { name: '封套種類為hello(控制訊息不經資料片)', mk: E({ t: 'hello', v: 2 }), code: 'protocol error' },
            { name: '封套缺id(以片id代入前之原樣)', mk: (k) => [{ id: `a${k}`, seq: 0, total: 1 }, encodeEnvelope({ t: 'req', func: 'f' }).bytes], code: 'protocol error' },
            { name: '封套id不合RE_ID', mk: (k) => [{ id: `a${k}`, seq: 0, total: 1 }, encodeEnvelope({ t: 'req', id: '../x', func: 'f' }).bytes], code: 'protocol error' },
            { name: '封套id與片id不同', mk: (k) => [{ id: `a${k}`, seq: 0, total: 1 }, encodeEnvelope(reqEnv(`other${k}`)).bytes], code: 'protocol error' },
        ]

        for (let hc of HOSTILE) {
            //§7.3(10) 第 4 列
            //§7.3(10) 第 11 列
            it(`惡意片段(${hc.name}): 逐片回ack拒收碼, 累計3次發error並關閉連線, 不拋出不汙染原型不殘留計時器`, guarded(async() => {
                let before = protoSnap()
                let called = 0
                let s = mkSrv()
                s.wo.on('execute', () => {
                    called += 1
                })
                let { c, h } = attV(s)
                for (let k = 0; k < 3; k++) {
                    let [meta, payload] = hc.mk(k)
                    let acks = []
                    assert.doesNotThrow(() => h.onChunk(meta, payload, (r) => acks.push(r)))
                    assert.strictEqual(acks.length, 1, `第${k + 1}次須恰回一個ack`)
                    assert.strictEqual(acks[0].ok, false)
                    assert.strictEqual(acks[0].code, hc.code)
                    assert.ok(ACK_CODES.includes(acks[0].code), 'ack碼須屬ACK_CODES')
                    assert.deepStrictEqual(c.closes, k < 2 ? [] : ['protocol error'], `第${k + 1}次後之關閉狀態`)
                }
                await idle()
                assert.deepStrictEqual(errs(s), ['protocol error'])
                assert.deepStrictEqual(s.ss.connIds(), [])
                assert.strictEqual(s.timer.pending(), 0)
                assert.strictEqual(called, 0)
                assert.strictEqual(protoSnap(), before)
                assertReasons(c)
                assertErrFixed(s)
            }))
        }

        //§7.3(10) 第 4 列
        it('未完之多片訊息ack ok; 末片於驗證通過後ack ok, 並以完整之input派發', guarded(async() => {
            let got = []
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => {
                got.push([f, i])
                pm.resolve(1)
            })
            let { c, h } = attV(s)
            let input = 'x'.repeat(40000)
            let cs = chunksOf(reqEnv('big', 'fn', input), 16384)
            assert.ok(cs.length >= 3)
            let acks = []
            for (let [i, ch] of cs.entries()) {
                h.onChunk(ch.meta, ch.bytes, (r) => acks.push([i, r]))
            }
            assert.deepStrictEqual(acks, cs.slice(0, -1).map((_, i) => [i, { ok: true }]), '中途片同步ack ok, 末片待驗證')
            assert.strictEqual(s.timer.pending(), 0, '組裝完成後該訊息之逾時計時器已清除')
            await idle()
            assert.deepStrictEqual(acks[acks.length - 1], [cs.length - 1, { ok: true }])
            assert.deepStrictEqual(got, [['fn', input]])
            ackAll(c)
            await idle()
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 4 列
        it('組裝中之片逾partialTtlMs未收齊: 經sendControl通知partial expired, 並有partial-expired之trace', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            let cs = chunksOf(reqEnv('slow', 'fn', 'x'.repeat(40000)), 16384)
            assert.ok(cs.length >= 3)
            feed(h.onChunk, cs.slice(0, 2))
            s.timer.advance(1999)
            assert.deepStrictEqual(c.controls.filter((x) => x.t === 'partial expired'), [])
            s.timer.advance(1)
            assert.deepStrictEqual(c.controls.filter((x) => x.t === 'partial expired'), [{ t: 'partial expired', id: 'slow' }])
            assert.strictEqual(traces(s, 'partial-expired').length, 1)
            assert.deepStrictEqual(c.closes, [], '逾時不關閉連線')
            assert.strictEqual(s.timer.pending(), 0)
            //逾時後之後續片: 回原碼且不計違規
            let acks = feed(h.onChunk, cs.slice(2))
            assert.deepStrictEqual(acks, [{ ok: false, code: 'partial expired' }])
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(traces(s, 'protocol-violation'), [], '逾時後之後續片不計違規')
        }))

        //§7.3(10) 第 4 列
        it('封套id與片段id不同(cancel除外): ack protocol error並計違規, 不派發', guarded(async() => {
            let called = 0
            let s = mkSrv()
            s.wo.on('execute', () => {
                called += 1
            })
            let { c, h } = attV(s)
            for (let k = 0; k < 3; k++) {
                let acks = feed(h.onChunk, chunksOf(reqEnv(`env${k}`), 16384, `meta${k}`))
                assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }])
            }
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.strictEqual(called, 0)
            await idle()
        }))

        //§7.3(10) 第 4 列
        it('重複之末片與重複之中間片: protocol error並計違規', guarded(async() => {
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve(1))
            let { c, h } = attV(s)
            for (let k = 0; k < 3; k++) {
                let cs = chunksOf(reqEnv(`m${k}`, 'f', 'x'.repeat(20000)), 16384)
                assert.strictEqual(cs.length, 2)
                let acks = feed(h.onChunk, cs)
                assert.deepStrictEqual(acks[0], { ok: true })
                assert.deepStrictEqual(c.closes, [], `第${k + 1}輪前不關閉`)
                let dup = feed(h.onChunk, [cs[1]])
                assert.deepStrictEqual(dup, [{ ok: false, code: 'protocol error' }])
            }
            assert.deepStrictEqual(c.closes, ['protocol error'])
            //重複之中間片(新連線)
            let s2 = mkSrv()
            let { h: h2 } = attV(s2)
            let cs2 = chunksOf(reqEnv('m', 'f', 'x'.repeat(40000)), 16384)
            assert.deepStrictEqual(feed(h2.onChunk, [cs2[0]]), [{ ok: true }])
            assert.deepStrictEqual(feed(h2.onChunk, [cs2[0]]), [{ ok: false, code: 'protocol error' }])
            await idle()
        }))

        //§7.3(10) 第 4 列
        it('ack非函數: 計違規而不拋出; ack拋錯或回傳被拒絕之Promise時被隔離', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            for (let bad of [undefined, null, 'x', 5]) {
                assert.doesNotThrow(() => h.onChunk({ id: 'a', seq: 0, total: 1 }, u8(), bad))
            }
            assert.deepStrictEqual(c.closes, ['protocol error'], '第3次違規關閉')
            let s2 = mkSrv()
            let { c: c2, h: h2 } = attV(s2)
            assert.doesNotThrow(() => h2.onChunk({ id: 'a', seq: 5, total: 1 }, u8(), () => {
                throw new Error('ack boom')
            }))
            assert.doesNotThrow(() => h2.onChunk({ id: 'b', seq: 5, total: 1 }, u8(), () => Promise.reject(new Error('ack async boom'))))
            assert.deepStrictEqual(c2.closes, [])
            await idle()
        }))

        //§7.3(10) 第 4 列
        //§7.3(10) 第 11 列
        it('組裝中則數超過maxPendingPerConn: ack too many pending且不計違規(連線不關閉), 空出後可再收', guarded(async() => {
            let s = mkSrv({ opt: { maxPendingPerConn: 1 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve(1))
            let { c, h } = attV(s)
            let first = chunksOf(reqEnv('m0', 'f', 'x'.repeat(40000)), 16384)
            assert.deepStrictEqual(feed(h.onChunk, [first[0]]), [{ ok: true }])
            for (let k = 1; k <= 6; k++) {
                let cs = chunksOf(reqEnv(`m${k}`, 'f', 'x'.repeat(40000)), 16384)
                assert.deepStrictEqual(feed(h.onChunk, [cs[0]]), [{ ok: false, code: 'too many pending' }])
            }
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(errs(s), [])
            assert.strictEqual(traces(s, 'over-budget').filter((t) => t.scope === 'conn').length, 6)
            assert.ok(ACK_CODES.includes('too many pending'))
            //組完第一則後可再收
            feed(h.onChunk, first.slice(1))
            await idle()
            let cs7 = chunksOf(reqEnv('m7', 'f', 'x'.repeat(40000)), 16384)
            assert.deepStrictEqual(feed(h.onChunk, [cs7[0]]), [{ ok: true }])
        }))

        //§7.3(10) 第 4 列
        //§7.3(10) 第 11 列
        it('全連線組裝中位元組超過maxPendingBytesTotal: ack server busy且不計違規, 他連線釋放後可再收', guarded(async() => {
            let s = mkSrv({ opt: { maxMessageBytes: 32768, maxPendingBytesTotal: 32768 } })
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            let part = (id) => [{ id, seq: 0, total: 2 }, u8(16384)]
            assert.deepStrictEqual(feed(a.h.onChunk, [{ meta: part('m1')[0], bytes: part('m1')[1] }]), [{ ok: true }])
            assert.deepStrictEqual(feed(b.h.onChunk, [{ meta: part('m2')[0], bytes: part('m2')[1] }]), [{ ok: true }])
            for (let k = 3; k <= 8; k++) {
                let p = part(`m${k}`)
                assert.deepStrictEqual(feed(a.h.onChunk, [{ meta: p[0], bytes: p[1] }]), [{ ok: false, code: 'server busy' }])
            }
            assert.deepStrictEqual(a.c.closes, [])
            assert.strictEqual(traces(s, 'over-budget').filter((t) => t.scope === 'total').length, 6)
            assert.ok(ACK_CODES.includes('server busy'))
            b.h.onClose()
            let p9 = part('m9')
            assert.deepStrictEqual(feed(a.h.onChunk, [{ meta: p9[0], bytes: p9[1] }]), [{ ok: true }])
            await idle()
        }))

        //§7.3(10) 第 4 列
        it('id為原型鏈成員名(__proto__、constructor等)之合法請求照常處理, 回覆沿用該id, 不汙染原型', guarded(async() => {
            let before = protoSnap()
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve({ f, i }))
            let { c, h } = attV(s, { id: '__proto__' })
            let names = ['__proto__', 'constructor', 'prototype', 'toString', 'valueOf', 'hasOwnProperty']
            for (let nm of names) {
                let acks = feed(h.onChunk, reqEnv(nm, nm, { nm }))
                await idle()
                assert.deepStrictEqual(acks, [{ ok: true }], nm)
            }
            let rs = msgsOf(c)
            assert.deepStrictEqual(rs.map((m) => m.id), names)
            assert.deepStrictEqual(rs.map((m) => m.output), names.map((nm) => ({ f: nm, i: { nm } })))
            assert.deepStrictEqual(s.ss.connIds(), ['__proto__'])
            ackAll(c)
            let pp = s.ss.pushTo('__proto__', 'hi')
            ackAll(c)
            assert.strictEqual(await pp, undefined)
            assert.strictEqual(protoSnap(), before)
            //未登錄之原型鏈成員名不是連線
            await assert.rejects(s.ss.pushTo('constructor', 1), (e) => e === 'disconnected')
            await assert.rejects(s.ss.pushTo('toString', 1), (e) => e === 'disconnected')
        }))

    })

    describe('onChunk(req)', function() {

        //可控制驗證結果之伺服端: 每次驗證建一個gate, 依序收於gates; 監聽者收於held(不回覆)
        function mkHeld(over = {}) {
            let gates = []
            let seen = []
            let held = []
            let s = mkSrv({
                ...over,
                opt: {
                    verifyConn: (x) => {
                        let g = gate()
                        gates.push(g)
                        seen.push(x)
                        return g.p
                    },
                    ...(over.opt || {})
                }
            })
            s.wo.on('execute', (f, i, pm, ctx) => held.push({ f, i, pm, ctx }))
            return { s, gates, seen, held }
        }

        //§7.3(10) 第 5 列
        it('func非非空字串: ack invalid func且不計違規、不占用inflight、不派發', guarded(async() => {
            let called = 0
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => {
                called += 1
                pm.resolve(f)
            })
            let { c, h } = attV(s)
            for (let [i, v] of [undefined, null, '', 123, {}, [], true].entries()) {
                let acks = feed(h.onChunk, { t: 'req', id: `r${i}`, func: v, input: 1, authorization: '' })
                assert.deepStrictEqual(acks, [{ ok: false, code: 'invalid func: must be a non-empty string' }], inspect(v))
            }
            assert.deepStrictEqual(c.closes, [], '非違規')
            assert.strictEqual(called, 0)
            let ok = feed(h.onChunk, reqEnv('good', 'fn'))
            await idle()
            assert.deepStrictEqual(ok, [{ ok: true }])
            assert.strictEqual(called, 1)
            assert.ok(ACK_CODES.includes('invalid func: must be a non-empty string'))
        }))

        //§7.3(10) 第 5 列
        it('id已在inflight(驗證中或執行中): protocol error並計違規; 原請求不受影響', guarded(async() => {
            let { s, gates, held } = mkHeld()
            let { c, h } = attV(s)
            let a1 = feed(h.onChunk, reqEnv('r1'))
            assert.deepStrictEqual(feed(h.onChunk, reqEnv('r1')), [{ ok: false, code: 'protocol error' }], '驗證中重複')
            gates[0].res(true)
            await idle()
            assert.deepStrictEqual(a1, [{ ok: true }])
            assert.strictEqual(held.length, 1)
            assert.deepStrictEqual(feed(h.onChunk, reqEnv('r1')), [{ ok: false, code: 'protocol error' }], '執行中重複')
            assert.deepStrictEqual(c.closes, [], '2次違規尚未關閉')
            assert.deepStrictEqual(feed(h.onChunk, reqEnv('r1')), [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(c.closes, ['protocol error'], '第3次違規關閉')
            assert.strictEqual(gates.length, 1, '重複者不進入驗證')
            assertReasons(c)
        }))

        //§7.3(10) 第 5 列
        it('inflight已達maxInflightPerConn: ack too many pending且不計違規; 回覆外送落定(獲ack)後空出可再收', guarded(async() => {
            let { s, gates, held } = mkHeld({ opt: { maxInflightPerConn: 2 } })
            let { c, h } = attV(s)
            let a1 = feed(h.onChunk, reqEnv('r1'))
            let a2 = feed(h.onChunk, reqEnv('r2'))
            for (let k = 3; k <= 6; k++) {
                assert.deepStrictEqual(feed(h.onChunk, reqEnv(`r${k}`)), [{ ok: false, code: 'too many pending' }])
            }
            assert.deepStrictEqual(c.closes, [])
            assert.strictEqual(traces(s, 'over-budget').filter((t) => t.scope === 'inflight').length, 4)
            assert.strictEqual(gates.length, 2, '被拒者不進入驗證')
            gates[0].res(true)
            await idle()
            assert.deepStrictEqual(a1, [{ ok: true }])
            held[0].pm.resolve('done')
            await idle()
            //名額至回覆外送落定才釋放: 回覆已送出而未獲ack時仍占名額(F1)
            assert.deepStrictEqual(feed(h.onChunk, reqEnv('r7')), [{ ok: false, code: 'too many pending' }], '回覆未落定時名額未空出')
            assert.strictEqual(gates.length, 2)
            ackAll(c)
            await idle()
            let a7 = feed(h.onChunk, reqEnv('r7'))
            assert.strictEqual(gates.length, 3, '回覆落定後空出可再收')
            gates[1].res(true)
            gates[2].res(true)
            await idle()
            assert.deepStrictEqual(a2, [{ ok: true }])
            assert.deepStrictEqual(a7, [{ ok: true }])
        }))

        //§7.3(10) 第 5 列
        it('驗證以apiType execute與該請求自己之authorization及連線之query、headers、address進行; 非字串authorization為空字串', guarded(async() => {
            let { s, gates, seen } = mkHeld()
            let { h } = attV(s, { id: 'k1', address: '10.0.0.9', query: { q: 1 }, headers: { h: 2 } })
            feed(h.onChunk, reqEnv('r1', 'f', 1, 'Bearer AAAA1111'))
            feed(h.onChunk, reqEnv('r2', 'f', 1, 'Bearer BBBB2222'))
            feed(h.onChunk, { t: 'req', id: 'r3', func: 'f', input: 1, authorization: 5 })
            feed(h.onChunk, { t: 'req', id: 'r4', func: 'f', input: 1 })
            assert.deepStrictEqual(seen.map((x) => x.authorization), ['Bearer AAAA1111', 'Bearer BBBB2222', '', ''])
            for (let x of seen) {
                assert.strictEqual(x.apiType, 'execute')
                assert.deepStrictEqual(x.query, { q: 1 })
                assert.deepStrictEqual(x.headers, { h: 2 })
                assert.strictEqual(x.address, '10.0.0.9')
            }
            for (let g of gates) {
                g.res(true)
            }
            await idle()
        }))

        //§7.3(10) 第 5 列
        it('驗證不通過(false、拋錯、reject): ack permission denied、不派發、不占用inflight(同id可再送)', guarded(async() => {
            let mode = 'deny'
            let called = 0
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        if (mode === 'deny') {
                            return false
                        }
                        if (mode === 'throw') {
                            throw new Error('v boom')
                        }
                        if (mode === 'reject') {
                            return Promise.reject(new Error('v async boom'))
                        }
                        return true
                    }
                }
            })
            s.wo.on('execute', (f, i, pm) => {
                called += 1
                pm.resolve(1)
            })
            let { c, h } = attV(s)
            for (let m of ['deny', 'throw', 'reject']) {
                mode = m
                let acks = feed(h.onChunk, reqEnv('r1'))
                await idle()
                assert.deepStrictEqual(acks, [{ ok: false, code: 'permission denied' }], m)
            }
            assert.deepStrictEqual(c.closes, [], '不通過不是違規')
            assert.strictEqual(called, 0)
            mode = 'ok'
            let acks = feed(h.onChunk, reqEnv('r1'))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.strictEqual(called, 1)
            assert.ok(ACK_CODES.includes('permission denied'))
        }))

        //§7.3(10) 第 5 列
        it('驗證期間連線已關: 丟棄(不回ack、不派發); 驗證不通過亦然', guarded(async() => {
            let { s, gates, held } = mkHeld()
            let { c, h } = attV(s)
            let a1 = feed(h.onChunk, reqEnv('r1'))
            let a2 = feed(h.onChunk, reqEnv('r2'))
            h.onClose()
            gates[0].res(true)
            gates[1].res(false)
            await idle()
            assert.deepStrictEqual(a1, [])
            assert.deepStrictEqual(a2, [])
            assert.strictEqual(held.length, 0)
            assert.deepStrictEqual(c.sent, [])
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 5 列
        //§7.3(10) 第 9 列
        it('驗證期間收到cancel: 驗證通過後ack ok但不派發、不回覆', guarded(async() => {
            let { s, gates, held } = mkHeld()
            let { c, h } = attV(s)
            let a1 = feed(h.onChunk, reqEnv('r1'))
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r1')), [{ ok: true }])
            gates[0].res(true)
            await idle()
            assert.deepStrictEqual(a1, [{ ok: true }])
            assert.strictEqual(held.length, 0)
            assert.deepStrictEqual(c.sent, [])
            assert.strictEqual(s.timer.pending(), 0)
            //取消後該id不再占用
            let a2 = feed(h.onChunk, reqEnv('r1'))
            gates[1].res(true)
            await idle()
            assert.deepStrictEqual(a2, [{ ok: true }])
            assert.strictEqual(held.length, 1)
        }))

        //§7.3(10) 第 5 列
        it('先ack ok後派發(與push相反之順序)', guarded(async() => {
            let order = []
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => {
                order.push('exec')
                pm.resolve(1)
            })
            let { h } = attV(s)
            let cs = chunksOf(reqEnv('r1'), 16384)
            h.onChunk(cs[0].meta, cs[0].bytes, () => order.push('ack'))
            await idle()
            assert.deepStrictEqual(order, ['ack', 'exec'])
        }))

        //§7.3(10) 第 5 列
        it('回覆完成後該id可再用; 重複請求同一id各得一次回覆', guarded(async() => {
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve(i))
            let { c, h } = attV(s)
            for (let k = 0; k < 3; k++) {
                let acks = feed(h.onChunk, reqEnv('same', 'f', k))
                await idle()
                assert.deepStrictEqual(acks, [{ ok: true }])
                ackAll(c)
                await idle()
            }
            assert.deepStrictEqual(msgsOf(c).map((m) => m.output), [0, 1, 2])
            assert.deepStrictEqual(c.closes, [])
            assert.strictEqual(s.timer.pending(), 0)
        }))

    })

    describe('派發execute與回覆', function() {

        //§7.3(10) 第 6 列
        it('0個execute監聽者: 回覆state error、msg no handler', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            let acks = feed(h.onChunk, reqEnv('r1'))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.deepStrictEqual(msgsOf(c), [{ t: 'res', id: 'r1', state: 'error', msg: 'no handler' }])
            assert.ok(ACK_CODES.includes('no handler'))
        }))

        //§7.3(10) 第 6 列
        it('以(func, input, pm, ctx)呼叫監聽者, ctx為凍結之{ clientId, address }', guarded(async() => {
            let seen = []
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm, ctx) => {
                seen.push({ f, i, pm, ctx })
                pm.resolve('ok')
            })
            let a = attV(s, { id: 'k1', address: '10.0.0.7' })
            let b = attV(s, { id: 'k2', address: 12345 })
            feed(a.h.onChunk, reqEnv('r1', 'doIt', { a: [1, 2], b: null }))
            feed(b.h.onChunk, reqEnv('r2', 'other', 'x'))
            await idle()
            assert.strictEqual(seen.length, 2)
            assert.strictEqual(seen[0].f, 'doIt')
            assert.deepStrictEqual(seen[0].i, { a: [1, 2], b: null })
            assert.strictEqual(typeof seen[0].pm.resolve, 'function')
            assert.strictEqual(typeof seen[0].pm.reject, 'function')
            assert.deepStrictEqual(seen[0].ctx, { clientId: 'k1', address: '10.0.0.7' })
            assert.deepStrictEqual(seen[1].ctx, { clientId: 'k2', address: '' }, '非字串address為空字串')
            for (let x of seen) {
                assert.ok(Object.isFrozen(x.ctx))
                assert.throws(() => {
                    x.ctx.clientId = 'hacked'
                }, TypeError)
                assert.throws(() => {
                    x.ctx.extra = 1
                }, TypeError)
            }
        }))

        //§7.3(10) 第 6 列
        it('pm以第一次落定為準: 其後之resolve與reject皆無效, 只回覆一次', guarded(async() => {
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => {
                if (f === 'rr') {
                    pm.resolve('a')
                    pm.resolve('b')
                    pm.reject('c')
                }
                else if (f === 'ee') {
                    pm.reject('e1')
                    pm.resolve('x')
                }
            })
            s.wo.on('execute', (f, i, pm) => {
                pm.resolve('second listener')
            })
            let { c, h } = attV(s)
            feed(h.onChunk, reqEnv('r1', 'rr'))
            feed(h.onChunk, reqEnv('r2', 'ee'))
            await idle()
            let rs = msgsOf(c)
            assert.deepStrictEqual(rs.map((m) => [m.id, m.state, m.output, m.msg]), [['r1', 'success', 'a', undefined], ['r2', 'error', undefined, 'e1']])
        }))

        //§7.3(10) 第 6 列
        it('全部監聽者皆同步拋錯: 回覆handler error, 並發一則error(listener threw)', guarded(async() => {
            for (let n of [1, 2, 3]) {
                let s = mkSrv()
                for (let k = 0; k < n; k++) {
                    s.wo.on('execute', () => {
                        throw new Error('sync boom')
                    })
                }
                let { c, h } = attV(s)
                feed(h.onChunk, reqEnv('r1'))
                await idle()
                assert.deepStrictEqual(msgsOf(c), [{ t: 'res', id: 'r1', state: 'error', msg: 'handler error' }], `n=${n}`)
                assert.deepStrictEqual(errs(s), ['listener threw'], `n=${n}`)
                assert.ok(ACK_CODES.includes('handler error'))
            }
        }))

        //§7.3(10) 第 6 列
        it('全部監聽者皆回傳被拒絕之Promise(async拋錯): 回覆handler error, 並發一則error(listener threw), 不產生unhandled rejection', guarded(async() => {
            for (let n of [1, 2]) {
                let s = mkSrv()
                for (let k = 0; k < n; k++) {
                    s.wo.on('execute', async() => {
                        throw new Error('async boom')
                    })
                }
                let { c, h } = attV(s)
                feed(h.onChunk, reqEnv('r1'))
                await idle()
                assert.deepStrictEqual(msgsOf(c), [{ t: 'res', id: 'r1', state: 'error', msg: 'handler error' }], `n=${n}`)
                assert.deepStrictEqual(errs(s), ['listener threw'], `n=${n}`)
            }
            //同步拋錯與非同步拒絕混合
            let s2 = mkSrv()
            s2.wo.on('execute', () => {
                throw new Error('sync boom')
            })
            s2.wo.on('execute', () => Promise.reject(new Error('async boom')))
            let { c: c2, h: h2 } = attV(s2)
            feed(h2.onChunk, reqEnv('r1'))
            await idle()
            assert.deepStrictEqual(msgsOf(c2), [{ t: 'res', id: 'r1', state: 'error', msg: 'handler error' }])
            assert.deepStrictEqual(errs(s2), ['listener threw'])
        }))

        //§7.3(10) 第 6 列
        it('部分監聽者失敗而pm已(或其後)落定: 以pm為準, 不回handler error, 仍發一則error(listener threw)', guarded(async() => {
            //失敗者在前, 另一監聽者於稍後(非同步)resolve
            let s1 = mkSrv()
            s1.wo.on('execute', () => {
                throw new Error('boom')
            })
            s1.wo.on('execute', async(f, i, pm) => {
                await idle()
                pm.resolve('late ok')
            })
            let { c: c1, h: h1 } = attV(s1)
            feed(h1.onChunk, reqEnv('r1'))
            await idle()
            await idle()
            assert.deepStrictEqual(msgsOf(c1), [{ t: 'res', id: 'r1', state: 'success', output: 'late ok' }])
            assert.deepStrictEqual(errs(s1), ['listener threw'])
            //同一個監聽者先resolve再拋錯(全部監聽者皆失敗但pm已落定)
            let s2 = mkSrv()
            s2.wo.on('execute', (f, i, pm) => {
                pm.resolve(5)
                throw new Error('boom after resolve')
            })
            let { c: c2, h: h2 } = attV(s2)
            feed(h2.onChunk, reqEnv('r1'))
            await idle()
            assert.deepStrictEqual(msgsOf(c2), [{ t: 'res', id: 'r1', state: 'success', output: 5 }])
            assert.deepStrictEqual(errs(s2), ['listener threw'])
            //非同步拒絕於resolve之後
            let s3 = mkSrv()
            s3.wo.on('execute', async(f, i, pm) => {
                pm.resolve('kept')
                throw new Error('late boom')
            })
            let { c: c3, h: h3 } = attV(s3)
            feed(h3.onChunk, reqEnv('r1'))
            await idle()
            assert.deepStrictEqual(msgsOf(c3), [{ t: 'res', id: 'r1', state: 'success', output: 'kept' }])
        }))

        //§7.3(10) 第 6 列
        it('監聽者失敗之診斷不含authorization之權杖', guarded(async() => {
            let s = mkSrv({ opt: { logDetail: true } })
            s.wo.on('execute', () => {
                throw new Error('boom Bearer-SECRET9876 SECRET9876')
            })
            let { h } = attV(s)
            feed(h.onChunk, reqEnv('r1', 'f', 1, 'Bearer SECRET9876'))
            await idle()
            assert.ok(s.logs.length >= 1)
            assert.ok(inspect(s.logs, { depth: 6 }).includes('boom'), '診斷帶細節(非空洞斷言)')
            assert.ok(!inspect(s.logs, { depth: 6 }).includes('SECRET9876'))
            assertErrFixed(s)
        }))

        //§7.3(10) 第 7 列
        it('回覆時連線已關、已stopSessions或已取消: 丟棄(不送出、trace reply-dropped)', guarded(async() => {
            //連線關閉後
            let held = []
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => held.push(pm))
            let { c, h } = attV(s)
            feed(h.onChunk, reqEnv('r1'))
            await idle()
            h.onClose()
            held[0].resolve('late')
            await idle()
            assert.deepStrictEqual(c.sent, [])
            assert.ok(traces(s, 'reply-dropped').some((t) => t.id === 'r1'))
            //stopSessions後
            let held2 = []
            let s2 = mkSrv()
            s2.wo.on('execute', (f, i, pm) => held2.push(pm))
            let { c: c2, h: h2 } = attV(s2)
            feed(h2.onChunk, reqEnv('r1'))
            await idle()
            s2.ss.stopSessions()
            held2[0].resolve('late')
            await idle()
            assert.deepStrictEqual(c2.sent, [])
            assert.ok(traces(s2, 'reply-dropped').some((t) => t.id === 'r1'))
            //已取消
            let held3 = []
            let s3 = mkSrv()
            s3.wo.on('execute', (f, i, pm) => held3.push(pm))
            let { c: c3, h: h3 } = attV(s3)
            feed(h3.onChunk, reqEnv('r1'))
            await idle()
            assert.deepStrictEqual(feed(h3.onChunk, cancelChunks('r1')), [{ ok: true }])
            held3[0].reject('late')
            await idle()
            assert.deepStrictEqual(c3.sent, [])
            assert.ok(traces(s3, 'reply-dropped').some((t) => t.id === 'r1'))
            assert.strictEqual(s3.timer.pending(), 0)
        }))

        //§7.3(10) 第 7 列
        it('output不可序列化(BigInt、循環參照): 回覆invalid output並發一則同詞彙之error', guarded(async() => {
            let circ = {}
            circ.self = circ
            for (let bad of [{ n: 1n }, circ]) {
                let s = mkSrv()
                s.wo.on('execute', (f, i, pm) => pm.resolve(bad))
                let { c, h } = attV(s)
                feed(h.onChunk, reqEnv('r1'))
                await idle()
                assert.deepStrictEqual(msgsOf(c), [{ t: 'res', id: 'r1', state: 'error', msg: 'invalid output: must be serializable' }])
                assert.deepStrictEqual(errs(s), ['invalid output: must be serializable'])
                assert.ok(ACK_CODES.includes('invalid output: must be serializable'))
            }
        }))

        //§7.3(10) 第 7 列
        it('reject值經遮罩(秘密為authorization之權杖), 回覆之msg不含權杖', guarded(async() => {
            let vals = [
                () => new Error('failed with SECRET777 token'),
                () => 'plain SECRET777 string',
                () => ({ token: 'SECRET777', info: 'x SECRET777 y' }),
                () => ['a', 'SECRET777'],
            ]
            for (let mk of vals) {
                let s = mkSrv()
                s.wo.on('execute', (f, i, pm) => pm.reject(mk()))
                let { c, h } = attV(s)
                feed(h.onChunk, reqEnv('r1', 'f', 1, 'Bearer SECRET777'))
                await idle()
                let rs = msgsOf(c)
                assert.strictEqual(rs.length, 1)
                assert.strictEqual(rs[0].state, 'error')
                assert.ok(!inspect(rs[0], { depth: 8 }).includes('SECRET777'), inspect(rs[0], { depth: 8 }))
                assert.notStrictEqual(rs[0].msg, undefined)
            }
        }))

        //§7.3(10) 第 7 列
        it('reject值遮罩失敗或不可序列化(Symbol、函數、循環參照): 回覆handler error', guarded(async() => {
            let circ = {}
            circ.self = circ
            for (let bad of [Symbol('x'), () => 1, circ, { n: 1n }]) {
                let s = mkSrv()
                s.wo.on('execute', (f, i, pm) => pm.reject(bad))
                let { c, h } = attV(s)
                feed(h.onChunk, reqEnv('r1'))
                await idle()
                assert.deepStrictEqual(msgsOf(c), [{ t: 'res', id: 'r1', state: 'error', msg: 'handler error' }], String(typeof bad))
            }
        }))

        //§7.3(10) 第 7 列
        it('回覆封套超過maxMessageBytes: 回覆message too large(success與error皆然)', guarded(async() => {
            for (let mode of ['resolve', 'reject']) {
                let s = mkSrv()
                s.wo.on('execute', (f, i, pm) => pm[mode]('x'.repeat(300000)))
                let { c, h } = attV(s)
                feed(h.onChunk, reqEnv('r1'))
                await idle()
                assert.deepStrictEqual(msgsOf(c), [{ t: 'res', id: 'r1', state: 'error', msg: 'message too large' }], mode)
                assert.ok(ACK_CODES.includes('message too large'))
            }
        }))

        //§7.3(10) 第 7 列
        it('多片回覆: 各片之id同為該請求id, seq連續、total一致, 組回後為success與output', guarded(async() => {
            let out = 'y'.repeat(40000)
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve(out))
            let { c, h } = attV(s)
            feed(h.onChunk, reqEnv('r1'))
            await idle()
            ackAll(c)
            await idle()
            assert.ok(c.sent.length >= 3)
            assert.deepStrictEqual(c.sent.map((r) => r.meta), c.sent.map((_, i) => ({ id: 'r1', seq: i, total: c.sent.length })))
            assert.deepStrictEqual(msgsOf(c), [{ t: 'res', id: 'r1', state: 'success', output: out }])
            assert.strictEqual(s.timer.pending(), 0)
        }))

    })

    describe('onChunk(push)', function() {

        //§7.3(10) 第 8 列
        it('mode不是broadcast或deliver: ack protocol error並計違規(累計3次關閉), 不發事件', guarded(async() => {
            let events = 0
            for (let m of ['x', undefined, 'BROADCAST', 123, null, {}]) {
                let s = mkSrv()
                s.wo.on('clientPush', () => {
                    events += 1
                })
                let { c, h } = attV(s)
                let acks = feed(h.onChunk, { t: 'push', id: 'p1', mode: m, data: 1, authorization: '' })
                await idle()
                assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }], inspect(m))
                assert.deepStrictEqual(c.closes, [], '單次違規不關閉')
            }
            let s2 = mkSrv()
            s2.wo.on('clientPush', () => {
                events += 1
            })
            let { c: c2, h: h2 } = attV(s2)
            for (let k = 0; k < 3; k++) {
                feed(h2.onChunk, { t: 'push', id: `p${k}`, mode: 'x', data: 1, authorization: '' })
            }
            assert.deepStrictEqual(c2.closes, ['protocol error'])
            assert.strictEqual(events, 0)
        }))

        //§7.3(10) 第 8 列
        it('通過驗證後先發clientPush事件(data, 凍結之ctx含clientId、address、mode)才ack ok', guarded(async() => {
            let order = []
            let s = mkSrv()
            s.wo.on('clientPush', () => order.push('event'))
            let { h } = attV(s, { id: 'k1', address: '10.0.0.5' })
            for (let mode of ['broadcast', 'deliver']) {
                order.length = 0
                s.ev.length = 0
                let cs = chunksOf(pushEnv(`p-${mode}`, mode, { a: [1, 2] }), 16384)
                h.onChunk(cs[0].meta, cs[0].bytes, () => order.push('ack'))
                assert.deepStrictEqual(order, [], '驗證完成前不發事件亦不ack')
                await idle()
                assert.deepStrictEqual(order, ['event', 'ack'], mode)
                let evs = s.ev.filter((e) => e[0] === 'clientPush')
                assert.strictEqual(evs.length, 1)
                assert.deepStrictEqual(evs[0][1], { a: [1, 2] })
                assert.deepStrictEqual(evs[0][2], { clientId: 'k1', address: '10.0.0.5', mode })
                assert.ok(Object.isFrozen(evs[0][2]))
                assert.throws(() => {
                    evs[0][2].mode = 'x'
                }, TypeError)
            }
        }))

        //§7.3(10) 第 8 列
        it('驗證以apiType push進行; 不通過: ack permission denied且不發事件, 不占用inflight', guarded(async() => {
            let seen = []
            let ok = false
            let s = mkSrv({
                opt: {
                    verifyConn: (x) => {
                        seen.push(x)
                        return ok
                    }
                }
            })
            let { c, h } = attV(s, { id: 'k1', address: '1.1.1.1', query: { q: 1 } })
            let acks = feed(h.onChunk, pushEnv('p1', 'deliver', 1, 'Bearer PPPP1111'))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: false, code: 'permission denied' }])
            assert.deepStrictEqual(s.ev.filter((e) => e[0] === 'clientPush'), [])
            assert.deepStrictEqual(seen, [{ apiType: 'push', authorization: 'Bearer PPPP1111', query: { q: 1 }, headers: undefined, address: '1.1.1.1' }])
            ok = true
            let acks2 = feed(h.onChunk, pushEnv('p1'))
            await idle()
            assert.deepStrictEqual(acks2, [{ ok: true }])
            assert.strictEqual(s.ev.filter((e) => e[0] === 'clientPush').length, 1)
            assert.deepStrictEqual(c.closes, [])
        }))

        //§7.3(10) 第 8 列
        it('push驗證通過並交付後即釋放占位: 名額不累積(maxInflightPerConn為1亦可連續收), 同id可再用', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            let { c, h } = attV(s)
            for (let id of ['same', 'p1', 'p2', 'same']) {
                let acks = feed(h.onChunk, pushEnv(id))
                await idle()
                assert.deepStrictEqual(acks, [{ ok: true }], id)
            }
            assert.strictEqual(s.ev.filter((e) => e[0] === 'clientPush').length, 4)
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(traces(s, 'over-budget'), [], '名額未被占住, 不得有over-budget')
        }))

        //§7.3(10) 第 8 列
        it('clientPush之監聽者拋錯或回傳被拒絕之Promise: 被隔離, 發error(listener threw), 仍ack ok', guarded(async() => {
            let s = mkSrv()
            s.wo.on('clientPush', () => {
                throw new Error('push boom')
            })
            s.wo.on('clientPush', async() => {
                throw new Error('push async boom')
            })
            let { c, h } = attV(s)
            let acks = feed(h.onChunk, pushEnv('p1'))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.ok(errs(s).length >= 1 && errs(s).every((m) => m === 'listener threw'))
            assert.deepStrictEqual(c.closes, [])
        }))

        //§7.3(10) 第 8 列
        it('push之id重複占位、驗證期間cancel、連線已關之處置同req', guarded(async() => {
            let gates = []
            let s = mkSrv({
                opt: {
                    verifyConn: () => {
                        let g = gate()
                        gates.push(g)
                        return g.p
                    }
                }
            })
            let { c, h } = attV(s)
            let a1 = feed(h.onChunk, pushEnv('p1'))
            assert.deepStrictEqual(feed(h.onChunk, pushEnv('p1')), [{ ok: false, code: 'protocol error' }], '驗證中重複id')
            //驗證期間cancel: 通過後ack ok但不發事件
            let a2 = feed(h.onChunk, pushEnv('p2'))
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('p2')), [{ ok: true }])
            //連線已關: 丟棄
            gates[0].res(true)
            gates[1].res(true)
            await idle()
            assert.deepStrictEqual(a1, [{ ok: true }])
            assert.deepStrictEqual(a2, [{ ok: true }])
            assert.strictEqual(s.ev.filter((e) => e[0] === 'clientPush').length, 1, '被取消者不發事件')
            let a3 = feed(h.onChunk, pushEnv('p3'))
            h.onClose()
            gates[2].res(true)
            await idle()
            assert.deepStrictEqual(a3, [])
            assert.strictEqual(s.ev.filter((e) => e[0] === 'clientPush').length, 1)
            assert.deepStrictEqual(c.closes, [])
        }))

        //§7.3(10) 第 8 列
        it('push與req共用inflight上限(maxInflightPerConn)', guarded(async() => {
            let gates = []
            let s = mkSrv({
                opt: {
                    maxInflightPerConn: 1,
                    verifyConn: () => {
                        let g = gate()
                        gates.push(g)
                        return g.p
                    }
                }
            })
            let { c, h } = attV(s)
            feed(h.onChunk, pushEnv('p1'))
            assert.deepStrictEqual(feed(h.onChunk, pushEnv('p2')), [{ ok: false, code: 'too many pending' }])
            assert.deepStrictEqual(feed(h.onChunk, reqEnv('r1')), [{ ok: false, code: 'too many pending' }])
            assert.deepStrictEqual(c.closes, [])
            gates[0].res(true)
            await idle()
        }))

    })

    describe('onChunk(cancel)', function() {

        //§7.3(10) 第 9 列
        it('丟棄組裝中之訊息(含其逾時計時器): ack ok, 其後同id之後續片回protocol error且不計違規', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            let cs = chunksOf(reqEnv('big', 'f', 'x'.repeat(60000)), 16384)
            assert.ok(cs.length >= 4)
            assert.deepStrictEqual(feed(h.onChunk, [cs[0]]), [{ ok: true }])
            assert.strictEqual(s.timer.pending(), 1, '組裝中之逾時計時器')
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('big')), [{ ok: true }])
            assert.strictEqual(s.timer.pending(), 0)
            let acks = feed(h.onChunk, cs.slice(1))
            assert.deepStrictEqual(acks, cs.slice(1).map(() => ({ ok: false, code: 'protocol error' })))
            assert.deepStrictEqual(c.closes, [], '取消後之後續片不計違規(3片以上仍不關閉)')
            //一次違規亦不可有(只看是否關閉測不出僅計1次之情形)
            assert.deepStrictEqual(traces(s, 'protocol-violation'), [], '取消後之後續片一次違規亦不計')
            assert.deepStrictEqual(errs(s), [])
        }))

        //§7.3(10) 第 9 列
        it('標記執行中之請求為已取消: 其後之結果丟棄(不回覆), trace reply-dropped; 不論resolve或reject', guarded(async() => {
            let held = []
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => held.push(pm))
            let { c, h } = attV(s)
            feed(h.onChunk, reqEnv('r1'))
            feed(h.onChunk, reqEnv('r2'))
            await idle()
            assert.strictEqual(held.length, 2)
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r1')), [{ ok: true }])
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r2')), [{ ok: true }])
            held[0].resolve('late')
            held[1].reject('late')
            await idle()
            assert.deepStrictEqual(c.sent, [])
            assert.deepStrictEqual(traces(s, 'reply-dropped').map((t) => t.id).sort(), ['r1', 'r2'])
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 9 列
        it('停止回覆中之送出: 取消後不再送出後續片, 已送出之片釋放, 不殘留計時器亦不因ack逾時中斷連線', guarded(async() => {
            let rels = []
            let s = mkSrv({ opt: { window: 2 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve('y'.repeat(60000)))
            let { c, h } = attV(s, { id: 'k1', sendChunk: (meta) => ({ release: () => rels.push(meta.seq) }) })
            feed(h.onChunk, reqEnv('r1'))
            await idle()
            assert.strictEqual(c.sent.length, 2, '視窗為2, 先送2片')
            assert.ok(c.sent[0].meta.total >= 4)
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r1')), [{ ok: true }])
            assert.ok(traces(s, 'reply-dropped').some((t) => t.id === 'r1'))
            ackAll(c)
            await idle()
            assert.strictEqual(c.sent.length, 2, '取消後不再送出')
            assert.strictEqual(rels.length, 2)
            assert.strictEqual(s.timer.pending(), 0)
            s.timer.advance(100000)
            await idle()
            assert.deepStrictEqual(c.terminates, [])
            assert.deepStrictEqual(c.closes, [])
        }))

        //§7.3(10) 第 9 列
        it('取消不存在之id: 仍ack ok且不計違規; 封套id與片id不同亦不計違規', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            for (let k = 0; k < 6; k++) {
                assert.deepStrictEqual(feed(h.onChunk, cancelChunks(`nobody${k}`)), [{ ok: true }])
            }
            assert.deepStrictEqual(feed(h.onChunk, chunksOf({ t: 'cancel', id: 'same' }, 16384, 'same')), [{ ok: true }])
            assert.deepStrictEqual(feed(h.onChunk, chunksOf({ t: 'cancel', id: 'target' }, 16384, 'other')), [{ ok: true }])
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(errs(s), [])
        }))

        //§7.3(10) 第 9 列
        it('取消封套之id不合RE_ID: protocol error並計違規', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            let bytes = encodeEnvelope({ t: 'cancel', id: '../x' }).bytes
            let acks = feed(h.onChunk, [{ meta: { id: 'c1', seq: 0, total: 1 }, bytes }])
            assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(c.closes, [])
        }))

    })

    describe('onChunk(res、err)', function() {

        for (let env of [
            { t: 'res', id: 'x1', state: 'success', output: 1 },
            { t: 'res', id: 'x1', state: 'error', msg: 'boom' },
            { t: 'err', id: 'x1', code: 'protocol error' },
            { t: 'err', id: 'x1', code: 'no handler' },
        ]) {
            //§7.3(10) 第 10 列
            it(`客戶端不應送出之封套(${env.t}${env.state ? ' ' + env.state : ''}${env.code ? ' ' + env.code : ''}): ack protocol error並計違規, 3次關閉, 不派發不發事件`, guarded(async() => {
                let called = 0
                let s = mkSrv()
                s.wo.on('execute', () => {
                    called += 1
                })
                s.wo.on('clientPush', () => {
                    called += 1
                })
                let { c, h } = attV(s)
                for (let k = 0; k < 3; k++) {
                    assert.deepStrictEqual(c.closes, [], `第${k + 1}次前未關閉`)
                    let acks = feed(h.onChunk, { ...env, id: `x${k}` })
                    assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }])
                }
                assert.deepStrictEqual(c.closes, ['protocol error'])
                assert.deepStrictEqual(errs(s), ['protocol error'])
                assert.strictEqual(called, 0)
                assert.deepStrictEqual(c.sent, [])
                await idle()
            }))
        }

    })

    describe('違規累計', function() {

        let bad = (k) => ({ id: `bad${k}`, seq: 0, total: 0 })

        //§7.3(10) 第 11 列
        it('每連線累計(非連續)3次關閉: 其間之合法請求不歸零計數', guarded(async() => {
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve(1))
            let { c, h } = attV(s)
            assert.deepStrictEqual(feed(h.onChunk, [{ meta: bad(0), bytes: u8() }]), [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(feed(h.onChunk, [{ meta: bad(1), bytes: u8() }]), [{ ok: false, code: 'protocol error' }])
            let ok = feed(h.onChunk, reqEnv('good'))
            await idle()
            assert.deepStrictEqual(ok, [{ ok: true }])
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(feed(h.onChunk, [{ meta: bad(2), bytes: u8() }]), [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.deepStrictEqual(errs(s), ['protocol error'])
            assertReasons(c)
        }))

        //§7.3(10) 第 11 列
        it('各種違規一併累計: 畸形meta、無法解碼之酬載、res封套', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            feed(h.onChunk, [{ meta: null, bytes: u8() }])
            assert.deepStrictEqual(c.closes, [])
            feed(h.onChunk, [{ meta: { id: 'a1', seq: 0, total: 1 }, bytes: new Uint8Array([1, 2, 3, 4]) }])
            assert.deepStrictEqual(c.closes, [])
            feed(h.onChunk, { t: 'res', id: 'a2', state: 'success', output: 1 })
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.deepStrictEqual(errs(s), ['protocol error'])
        }))

        //§7.3(10) 第 11 列
        it('計數以連線為單位: 一連線之違規不影響他連線; 關閉者其後之片不再處理、不再發error', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            for (let k = 0; k < 2; k++) {
                feed(a.h.onChunk, [{ meta: bad(k), bytes: u8() }])
                feed(b.h.onChunk, [{ meta: bad(k), bytes: u8() }])
            }
            assert.deepStrictEqual(a.c.closes, [])
            assert.deepStrictEqual(b.c.closes, [])
            feed(a.h.onChunk, [{ meta: bad(2), bytes: u8() }])
            assert.deepStrictEqual(a.c.closes, ['protocol error'])
            assert.deepStrictEqual(b.c.closes, [])
            assert.deepStrictEqual(s.ss.connIds(), ['B'])
            let late = feed(a.h.onChunk, [{ meta: bad(3), bytes: u8() }])
            assert.deepStrictEqual(late, [], '已關閉者不再處理')
            assert.deepStrictEqual(errs(s), ['protocol error'])
            assert.deepStrictEqual(a.c.closes, ['protocol error'], '不重複關閉')
        }))

        //§7.3(10) 第 11 列
        it('trace protocol-violation逐次帶累計次數; 關閉時連線自在線清單移除並發connChange', guarded(async() => {
            let s = mkSrv()
            attV(s, { id: 'other' })
            let { c, h } = attV(s, { id: 'A' })
            for (let k = 0; k < 3; k++) {
                feed(h.onChunk, [{ meta: bad(k), bytes: u8() }])
            }
            assert.deepStrictEqual(traces(s, 'protocol-violation').map((t) => [t.code, t.count]), [['protocol error', 1], ['protocol error', 2], ['protocol error', 3]])
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.deepStrictEqual(changes(s).map((a) => [...a].sort()), [['other'], ['A', 'other'], ['other']])
        }))

        //§7.3(10) 第 11 列
        it('非違規之拒絕(permission denied、invalid func、too many pending、no handler)再多亦不關閉連線', guarded(async() => {
            let s = mkSrv({ opt: { verifyConn: (x) => x.authorization !== 'deny', maxInflightPerConn: 1 } })
            let { c, h } = attV(s)
            for (let k = 0; k < 6; k++) {
                feed(h.onChunk, reqEnv(`d${k}`, 'f', 1, 'deny'))
                feed(h.onChunk, { t: 'req', id: `e${k}`, func: '', input: 1, authorization: '' })
                feed(h.onChunk, reqEnv(`n${k}`))
                await idle()
            }
            assert.deepStrictEqual(c.closes, [])
            assert.deepStrictEqual(errs(s), [])
        }))

    })

    describe('onClose', function() {

        //§7.3(10) 第 12 列
        it('組裝槽清空: 組裝中之訊息與其計時器消失, 不再發partial expired', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            let cs = chunksOf(reqEnv('big', 'f', 'x'.repeat(60000)), 16384)
            feed(h.onChunk, [cs[0], cs[1]])
            assert.strictEqual(s.timer.pending(), 1)
            h.onClose()
            assert.strictEqual(s.timer.pending(), 0)
            s.timer.advance(100000)
            assert.deepStrictEqual(c.controls.filter((x) => x.t === 'partial expired'), [])
            //其後之片不處理(連線已結束)
            assert.deepStrictEqual(feed(h.onChunk, cs.slice(2)), [])
        }))

        //§7.3(10) 第 12 列
        it('外送以disconnected落定且不再送出後續片: 推送與回覆皆然', guarded(async() => {
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve('y'.repeat(100000)))
            let { c, h } = attV(s, { id: 'k1' })
            feed(h.onChunk, reqEnv('r1'))
            await idle()
            let p1 = s.ss.pushTo('k1', 'x'.repeat(100000))
            let p2 = s.ss.pushTo('k1', { a: 1 })
            let n = c.sent.length
            assert.ok(n >= 5, `已送出${n}片`)
            h.onClose()
            await assert.rejects(p1, (e) => e === 'disconnected')
            await assert.rejects(p2, (e) => e === 'disconnected')
            ackAll(c)
            await idle()
            assert.strictEqual(c.sent.length, n, '落定後不再送出')
            assert.strictEqual(s.timer.pending(), 0)
            assert.deepStrictEqual(c.terminates, [])
        }))

        //§7.3(10) 第 12 列
        it('inflight標記取消並清空: 執行中之請求其後之結果丟棄(trace reply-dropped)', guarded(async() => {
            let held = []
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => held.push(pm))
            let { c, h } = attV(s)
            feed(h.onChunk, reqEnv('r1'))
            await idle()
            h.onClose()
            assert.ok(traces(s, 'reply-dropped').some((t) => t.id === 'r1'))
            held[0].resolve('late')
            await idle()
            assert.deepStrictEqual(c.sent, [])
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 12 列
        it('發connChange(在線id之副本): 已就緒者關閉才發, 未就緒者不發; 重複onClose不再發', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'a' })
            attV(s, { id: 'b' })
            let notReady = att(s, { id: 'c' })
            assert.deepStrictEqual(changes(s).map((x) => [...x].sort()), [['a'], ['a', 'b']])
            notReady.h.onClose()
            assert.strictEqual(changes(s).length, 2, '未就緒者關閉不發connChange')
            a.h.onClose()
            assert.deepStrictEqual(changes(s).map((x) => [...x].sort()), [['a'], ['a', 'b'], ['b']])
            a.h.onClose()
            a.h.onClose()
            assert.strictEqual(changes(s).length, 3)
            assert.deepStrictEqual(s.ss.connIds(), ['b'])
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 12 列
        it('關閉後之舊處理器不作用; 同id重新登錄後舊處理器之onClose不影響新連線', guarded(async() => {
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => pm.resolve('ok'))
            let a = attV(s, { id: 'X' })
            a.h.onClose()
            assert.deepStrictEqual(feed(a.h.onChunk, reqEnv('r1')), [])
            a.h.onHello(helloOf())
            let b = attV(s, { id: 'X' })
            assert.deepStrictEqual(b.c.closes, [], '舊連線已釋放id, 新連線可登錄')
            a.h.onClose()
            assert.deepStrictEqual(s.ss.connIds(), ['X'])
            let acks = feed(b.h.onChunk, reqEnv('r2'))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.deepStrictEqual(msgsOf(b.c).map((m) => m.output), ['ok'])
            assert.deepStrictEqual(msgsOf(a.c), [])
        }))

        //§7.3(10) 第 12 列
        it('本端結束連線(違規、hello逾時)後, 傳輸層之onClose為空操作(不重複發connChange)', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s)
            for (let k = 0; k < 3; k++) {
                feed(h.onChunk, [{ meta: { id: `b${k}`, seq: 0, total: 0 }, bytes: u8() }])
            }
            assert.deepStrictEqual(c.closes, ['protocol error'])
            let n = changes(s).length
            h.onClose()
            assert.strictEqual(changes(s).length, n)
            assert.deepStrictEqual(c.closes, ['protocol error'])
        }))

    })

    describe('pushAll', function() {

        //§7.3(10) 第 13 列
        it('stopSessions後reject disconnected', guarded(async() => {
            let s = mkSrv()
            let { c } = attV(s)
            s.ss.stopSessions()
            await assert.rejects(s.ss.pushAll({ a: 1 }), (e) => e === 'disconnected')
            assert.deepStrictEqual(c.sent, [])
        }))

        //§7.3(10) 第 13 列
        it('data不可序列化(BigInt、循環參照): reject invalid output並發同詞彙之error, 不送出(有無連線皆然)', guarded(async() => {
            let circ = {}
            circ.self = circ
            for (let bad of [{ n: 1n }, circ]) {
                let s = mkSrv()
                await assert.rejects(s.ss.pushAll(bad), (e) => e === 'invalid output: must be serializable')
                let { c } = attV(s)
                await assert.rejects(s.ss.pushAll(bad), (e) => e === 'invalid output: must be serializable')
                assert.deepStrictEqual(c.sent, [])
                assert.deepStrictEqual(errs(s), ['invalid output: must be serializable', 'invalid output: must be serializable'])
            }
        }))

        //§7.3(10) 第 13 列
        it('data過大: reject message too large, 不送出', guarded(async() => {
            let s = mkSrv()
            let { c } = attV(s)
            await assert.rejects(s.ss.pushAll('x'.repeat(300000)), (e) => e === 'message too large')
            assert.deepStrictEqual(c.sent, [])
        }))

        //§7.3(10) 第 13 列
        it('0個在線連線(含只有握手中之連線): resolve { total: 0, ok: 0, failed: 0 }且不送出', guarded(async() => {
            let s = mkSrv()
            assert.deepStrictEqual(await s.ss.pushAll({ a: 1 }), { total: 0, ok: 0, failed: 0 })
            let { c } = att(s, { id: 'handshaking' })
            assert.deepStrictEqual(await s.ss.pushAll({ a: 1 }), { total: 0, ok: 0, failed: 0 })
            assert.deepStrictEqual(c.sent, [])
        }))

        //§7.3(10) 第 13 列
        it('在線連線各送一次(mode broadcast, 同一id與同一份位元組), 全部ack後resolve { total, ok, failed }', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            let n = att(s, { id: 'N' })
            let p = s.ss.pushAll({ a: [1, 2], t: 'x' })
            assert.strictEqual(a.c.sent.length, 1)
            assert.strictEqual(b.c.sent.length, 1)
            assert.strictEqual(n.c.sent.length, 0)
            let ma = msgsOf(a.c)
            let mb = msgsOf(b.c)
            assert.strictEqual(ma.length, 1)
            assert.deepStrictEqual(ma[0], { t: 'push', id: ma[0].id, mode: 'broadcast', data: { a: [1, 2], t: 'x' } })
            assert.deepStrictEqual(mb, ma)
            assert.deepStrictEqual(a.c.sent[0].bytes, b.c.sent[0].bytes)
            ackAll(a.c)
            ackAll(b.c)
            assert.deepStrictEqual(await p, { total: 2, ok: 2, failed: 0 })
            n.h.onClose()
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 13 列
        it('cbProgress以{ prog, p, m }呼叫: prog為0～100整數且不倒退、最後為100, p為各連線已ack位元組之合計; 回呼拋錯或被拒絕不影響結果', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            let progs = []
            let p = s.ss.pushAll('x'.repeat(40000), (e) => progs.push(e))
            let per = a.c.sent.reduce((sum, r) => sum + r.bytes.length, 0)
            assert.ok(a.c.sent.length >= 3)
            ackAll(a.c)
            ackAll(b.c)
            assert.deepStrictEqual(await p, { total: 2, ok: 2, failed: 0 })
            assert.ok(progs.length >= 2)
            assert.ok(progs.every((e) => e.m === 'upload' && Number.isInteger(e.prog) && e.prog >= 0 && e.prog <= 100))
            assert.deepStrictEqual(progs.map((e) => e.prog), [...progs.map((e) => e.prog)].sort((x, y) => x - y))
            assert.strictEqual(progs[progs.length - 1].prog, 100)
            assert.strictEqual(progs[progs.length - 1].p, per * 2)
            for (let cb of [() => {
                throw new Error('cb boom')
            }, () => Promise.reject(new Error('cb async boom')), 'not a function']) {
                let s2 = mkSrv()
                let { c } = attV(s2, { id: 'A' })
                let p2 = s2.ss.pushAll(1, cb)
                ackAll(c)
                assert.deepStrictEqual(await p2, { total: 1, ok: 1, failed: 0 })
            }
        }))

        //§7.3(10) 第 13 列
        it('cbProgress之p為「各連線已ack位元組之合計」: 僅一條連線已全數ack時, p為該連線之位元組數(未ack者計0)、prog為其佔全部(各連線位元組總和)之百分比', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            let progs = []
            let p = s.ss.pushAll('x'.repeat(40000), (e) => progs.push(e))
            let per = a.c.sent.reduce((sum, r) => sum + r.bytes.length, 0)
            assert.strictEqual(b.c.sent.reduce((sum, r) => sum + r.bytes.length, 0), per)
            ackAll(a.c)
            //B尚未ack: 合計=per(未ack之B計0, 不是負值), 佔比=floor(per / (2 * per) * 100)=50
            assert.ok(progs.length >= 1)
            assert.strictEqual(progs[progs.length - 1].p, per)
            assert.strictEqual(progs[progs.length - 1].prog, 50)
            assert.ok(progs.every((e) => e.p >= 0 && e.p <= per && e.prog >= 0 && e.prog <= 50))
            ackAll(b.c)
            assert.deepStrictEqual(await p, { total: 2, ok: 2, failed: 0 })
            assert.strictEqual(progs[progs.length - 1].p, per * 2)
            assert.strictEqual(progs[progs.length - 1].prog, 100)
        }))

        //§7.3(10) 第 13 列
        it('cbProgress之值逐片核對: 各連線之ack交錯、片長不同、其中一條中途失敗、一條逾外送上限而未送, 每次之p與prog皆為當下已ack位元組之合計', guarded(async() => {
            let s = mkSrv({ opt: { chunkBytes: 32768, maxInflightPerConn: 1 } })
            let cs = [
                attV(s, { id: 'A' }).c, //片長32768: 3片
                attV(s, { id: 'B', peerChunkBytes: 16384 }).c, //片長16384: 5片
                attV(s, { id: 'C', peerChunkBytes: 20000 }).c, //片長20000: 4片, 中途失敗
                attV(s, { id: 'D' }).c, //已達外送上限
            ]
            let busy = s.ss.pushTo('D', 'one')
            let progs = []
            let p = s.ss.pushAll('x'.repeat(70000), (e) => progs.push(e))
            let total = cs[0].sent.reduce((sum, r) => sum + r.bytes.length, 0) //A之視窗容得下全部片
            assert.strictEqual(cs[0].sent.length, 3)
            assert.ok(total > 70000 && total < 81920)
            let sum = 0
            let want = []
            let ack = (i, k, code) => {
                let r = cs[i].sent[k]
                if (code === undefined) {
                    sum += r.bytes.length
                    want.push({ prog: Math.floor(sum / (total * 4) * 100), p: sum, m: 'upload' })
                }
                r.ackCb(code === undefined ? { ok: true } : { ok: false, code })
                assert.deepStrictEqual(progs, want)
            }
            ack(1, 0)
            ack(0, 1)
            ack(2, 0)
            ack(1, 2)
            ack(0, 0)
            ack(1, 1)
            ack(2, 1, 'server busy')
            ack(0, 2)
            ack(1, 3)
            ack(1, 4)
            assert.deepStrictEqual(await p, { total: 4, ok: 2, failed: 2 })
            assert.strictEqual(sum, total * 2 + 20000)
            ackAll(cs[3])
            await busy
        }))

        //§7.3(10) 第 13 列
        it('廣播之工作量與連線數成正比: 給cbProgress者連線數為4倍時, 全部程式區塊之執行次數不逾4倍加一成', function() {
            this.timeout(60000)
            let tool = path.join(path.dirname(fileURLToPath(import.meta.url)), 'tools', 'pushAllCost.mjs')
            let r = spawnSync(process.execPath, [tool, '25', '100'], { encoding: 'utf8', timeout: 30000, windowsHide: true })
            assert.strictEqual(r.status, 0, r.stderr)
            let [a, b] = JSON.parse(r.stdout)
            assert.deepStrictEqual([a.conns, b.conns], [25, 100])
            for (let x of [a, b]) {
                assert.strictEqual(x.progress, x.conns * x.chunks) //確有逐片通知
                assert.ok(x.count > x.progress) //確有量到
            }
            assert.ok(b.count <= a.count * 4 * 1.1, `${a.conns}條: ${a.count}次, ${b.conns}條: ${b.count}次`)
        })

        //§7.3(10) 第 13 列
        it('每連線外送則數達maxInflightPerConn者(回覆與推送皆計)不再送出而計入failed, 其餘連線照送', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve('reply'))
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            let first = s.ss.pushTo('A', 'one')
            let p = s.ss.pushAll('two')
            assert.strictEqual(a.c.sent.length, 1, 'A已達上限, 不再送')
            assert.strictEqual(b.c.sent.length, 1)
            ackAll(b.c)
            assert.deepStrictEqual(await p, { total: 2, ok: 1, failed: 1 })
            ackAll(a.c)
            await first
            //回覆亦計入上限
            feed(b.h.onChunk, reqEnv('r1'))
            await idle()
            assert.strictEqual(msgsOf(b.c).filter((m) => m.t === 'res').length, 1)
            let p3 = s.ss.pushAll('three')
            let before = b.c.sent.length
            ackAll(a.c)
            assert.strictEqual(b.c.sent.length, before, 'B之回覆尚未ack, 占用外送上限')
            assert.deepStrictEqual(await p3, { total: 2, ok: 1, failed: 1 })
        }))

        //§7.3(10) 第 13 列
        it('某連線外送失敗(sendChunk回false、ack被拒): 計入failed, 不影響其他連線', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            attV(s, { id: 'B', sendChunk: () => false })
            let d = attV(s, { id: 'D' })
            let p = s.ss.pushAll('x')
            ackAll(a.c)
            ackAll(d.c, { ok: false, code: 'server busy' })
            assert.deepStrictEqual(await p, { total: 3, ok: 1, failed: 2 })
        }))

        //§7.3(10) 第 13 列
        it('某連線ack逾時: 計入failed並對該連線terminate, 其餘連線之結果不受影響', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            let p = s.ss.pushAll('x')
            ackAll(a.c)
            s.timer.advance(1000)
            assert.deepStrictEqual(await p, { total: 2, ok: 1, failed: 1 })
            await idle()
            assert.deepStrictEqual(b.c.terminates, ['timeout'])
            assert.deepStrictEqual(a.c.terminates, [])
            assert.deepStrictEqual(s.ss.connIds(), ['A'])
            assertReasons(b.c)
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 13 列
        it('進行中遇stopSessions: 各連線以disconnected落定, 計入failed', guarded(async() => {
            let s = mkSrv()
            attV(s, { id: 'A' })
            attV(s, { id: 'B' })
            let p = s.ss.pushAll('x')
            s.ss.stopSessions()
            assert.deepStrictEqual(await p, { total: 2, ok: 0, failed: 2 })
            assert.strictEqual(s.timer.pending(), 0)
        }))

    })

    describe('pushTo', function() {

        //§7.3(10) 第 14 列
        it('無此連線(含非字串與原型鏈成員名)或尚未通過握手: reject disconnected, 不送出', guarded(async() => {
            let s = mkSrv()
            let { c } = att(s, { id: 'handshaking' })
            for (let id of ['nobody', '', 123, null, undefined, {}, ['A'], '__proto__', 'constructor', 'toString', 'handshaking']) {
                await assert.rejects(s.ss.pushTo(id, 1), (e) => e === 'disconnected', inspect(id))
            }
            assert.deepStrictEqual(c.sent, [])
        }))

        //§7.3(10) 第 14 列
        it('stopSessions後reject disconnected; 連線已斷者亦然', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            attV(s, { id: 'B' })
            a.h.onClose()
            await assert.rejects(s.ss.pushTo('A', 1), (e) => e === 'disconnected')
            s.ss.stopSessions()
            await assert.rejects(s.ss.pushTo('B', 1), (e) => e === 'disconnected')
        }))

        //§7.3(10) 第 14 列
        it('成功: 全部片段ack即resolve undefined, 封套為mode deliver; 0、false、空字串、null原值送達', guarded(async() => {
            let s = mkSrv()
            let { c } = attV(s, { id: 'k1' })
            let datas = [0, false, '', null, { a: 1 }, 'x'.repeat(40000)]
            for (let d of datas) {
                let p = s.ss.pushTo('k1', d)
                ackAll(c)
                assert.strictEqual(await p, undefined)
            }
            let ms = msgsOf(c)
            assert.deepStrictEqual(ms.map((m) => [m.t, m.mode]), datas.map(() => ['push', 'deliver']))
            assert.deepStrictEqual(ms.map((m) => m.data), datas)
            assert.strictEqual(new Set(ms.map((m) => m.id)).size, datas.length, '各次推送之id不同')
        }))

        //§7.3(10) 第 14 列
        it('cbProgress以{ prog, p, m }呼叫: prog為0～100整數且不倒退、最後為100, p為已ack位元組', guarded(async() => {
            let s = mkSrv()
            let { c } = attV(s, { id: 'k1' })
            let progs = []
            let p = s.ss.pushTo('k1', 'x'.repeat(40000), (e) => progs.push(e))
            let total = c.sent.reduce((sum, r) => sum + r.bytes.length, 0)
            assert.ok(c.sent.length >= 3)
            ackAll(c)
            await p
            assert.strictEqual(progs.length, c.sent.length)
            assert.ok(progs.every((e) => e.m === 'upload' && Number.isInteger(e.prog) && e.prog >= 0 && e.prog <= 100))
            assert.deepStrictEqual(progs.map((e) => e.prog), [...progs.map((e) => e.prog)].sort((x, y) => x - y))
            assert.strictEqual(progs[progs.length - 1].prog, 100)
            assert.strictEqual(progs[progs.length - 1].p, total)
        }))

        //§7.3(10) 第 14 列
        it('途中斷線: 已送出而未全ack者reject disconnected', guarded(async() => {
            let s = mkSrv()
            let { c, h } = attV(s, { id: 'k1' })
            let p = s.ss.pushTo('k1', 'x'.repeat(40000))
            c.sent[0].acked = true
            c.sent[0].ackCb({ ok: true })
            h.onClose()
            await assert.rejects(p, (e) => e === 'disconnected')
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 14 列
        it('ack逾時: 該次呼叫以timeout落定(不因其後之連線處置而變為disconnected), 並對連線terminate(reason屬ERR_CODES)', guarded(async() => {
            let seen = []
            let hh
            let s = mkSrv()
            //terminate時模擬傳輸隨即回報關閉(onClose)
            let { c, h } = attV(s, {
                id: 'k1',
                terminate: (reason) => {
                    seen.push(`terminate:${reason}`)
                    hh.onClose()
                }
            })
            hh = h
            let p = s.ss.pushTo('k1', { a: 1 })
            p.then(() => seen.push('resolved'), (e) => seen.push(`rejected:${e}`))
            s.timer.advance(1000)
            await idle()
            assert.deepStrictEqual([...seen].sort(), ['rejected:timeout', 'terminate:timeout'])
            assert.deepStrictEqual(c.terminates, ['timeout'])
            assertReasons(c)
            assert.strictEqual(s.timer.pending(), 0)
            assert.deepStrictEqual(s.ss.connIds(), [])
        }))

        //§7.3(10) 第 14 列
        it('外送則數已達maxInflightPerConn: reject server busy(同步落定、不送出); 空出後可再送', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            let { c } = attV(s, { id: 'k1' })
            let p1 = s.ss.pushTo('k1', 1)
            let p2 = s.ss.pushTo('k1', 2)
            await assert.rejects(p2, (e) => e === 'server busy')
            assert.strictEqual(c.sent.length, 1)
            ackAll(c)
            await p1
            await idle()
            let p3 = s.ss.pushTo('k1', 3)
            assert.strictEqual(c.sent.length, 2)
            ackAll(c)
            assert.strictEqual(await p3, undefined)
            assert.ok(ACK_CODES.includes('server busy'))
        }))

        //§7.3(10) 第 14 列
        it('data不可序列化或過大: reject invalid output或message too large, 不送出', guarded(async() => {
            let circ = {}
            circ.self = circ
            let s = mkSrv()
            let { c } = attV(s, { id: 'k1' })
            await assert.rejects(s.ss.pushTo('k1', { n: 1n }), (e) => e === 'invalid output: must be serializable')
            await assert.rejects(s.ss.pushTo('k1', circ), (e) => e === 'invalid output: must be serializable')
            await assert.rejects(s.ss.pushTo('k1', 'x'.repeat(300000)), (e) => e === 'message too large')
            assert.deepStrictEqual(c.sent, [])
            assert.deepStrictEqual(errs(s), ['invalid output: must be serializable', 'invalid output: must be serializable'])
        }))

        //§7.3(10) 第 14 列
        it('對端ack之拒絕碼屬ACK_CODES者原樣為reject值, 其餘(未知碼、非物件)為protocol error', guarded(async() => {
            let cases = [[{ ok: false, code: 'no handler' }, 'no handler'], [{ ok: false, code: 'permission denied' }, 'permission denied'], [{ ok: false, code: 'weird code' }, 'protocol error'], [{ ok: false }, 'protocol error'], [undefined, 'protocol error'], ['ok', 'protocol error']]
            for (let [ack, want] of cases) {
                let s = mkSrv()
                let { c } = attV(s, { id: 'k1' })
                let p = s.ss.pushTo('k1', 1)
                c.sent[0].ackCb(ack)
                await assert.rejects(p, (e) => e === want, inspect(ack))
            }
        }))

    })

    describe('connIds', function() {

        //§7.3(10) 第 15 列
        it('只含已通過握手之在線連線; 連線關閉即移除; 每次回傳新陣列(改動不影響內部)', guarded(async() => {
            let s = mkSrv()
            assert.deepStrictEqual(s.ss.connIds(), [])
            let a = attV(s, { id: 'A' })
            let hs = att(s, { id: 'H' })
            let b = attV(s, { id: 'B' })
            assert.deepStrictEqual(s.ss.connIds().sort(), ['A', 'B'], '握手中者不在內')
            let x = s.ss.connIds()
            x.push('hacked')
            x.length = 0
            assert.deepStrictEqual(s.ss.connIds().sort(), ['A', 'B'])
            assert.notStrictEqual(s.ss.connIds(), s.ss.connIds())
            hs.h.onHello(helloOf())
            await idle()
            assert.deepStrictEqual(s.ss.connIds().sort(), ['A', 'B', 'H'])
            a.h.onClose()
            assert.deepStrictEqual(s.ss.connIds().sort(), ['B', 'H'])
            b.h.onClose()
            hs.h.onClose()
            assert.deepStrictEqual(s.ss.connIds(), [])
        }))

        //§7.3(10) 第 15 列
        it('connChange事件所帶之陣列為快照: 事後改動連線或改動該陣列皆不互相影響', guarded(async() => {
            let s = mkSrv()
            attV(s, { id: 'A' })
            let first = changes(s)[0]
            first.push('hacked')
            attV(s, { id: 'B' })
            assert.deepStrictEqual(s.ss.connIds().sort(), ['A', 'B'])
            assert.deepStrictEqual([...changes(s)[1]].sort(), ['A', 'B'])
            assert.deepStrictEqual(first, ['A', 'hacked'])
        }))

    })

    describe('stopSessions', function() {

        //§7.3(10) 第 16 列
        it('全部連線之組裝清空、外送以disconnected落定、inflight清空, 不殘留計時器, 不發connChange, 不代傳輸關閉連線', guarded(async() => {
            let held = []
            let s = mkSrv()
            s.wo.on('execute', (f, i, pm) => held.push(pm))
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            let u = att(s, { id: 'U' })
            feed(a.h.onChunk, reqEnv('r1'))
            await idle()
            let pa = s.ss.pushTo('A', { a: 1 })
            let cs = chunksOf(reqEnv('big', 'f', 'x'.repeat(60000)), 16384)
            feed(b.h.onChunk, [cs[0]])
            let pb = s.ss.pushTo('B', 'x'.repeat(40000))
            let nChanges = changes(s).length
            assert.ok(s.timer.pending() >= 4, `停止前有組裝逾時、ack逾時、hello逾時計時器(${s.timer.pending()})`)
            s.ss.stopSessions()
            assert.deepStrictEqual(traces(s, 'stop'), [{ type: 'stop', inflight: 3 }])
            await assert.rejects(pa, (e) => e === 'disconnected')
            await assert.rejects(pb, (e) => e === 'disconnected')
            held[0].resolve('late')
            await idle()
            assert.deepStrictEqual(msgsOf(a.c).filter((m) => m.t === 'res'), [], '停止前執行中之請求不再回覆')
            assert.strictEqual(s.timer.pending(), 0)
            assert.strictEqual(changes(s).length, nChanges, '停止期間不發connChange')
            assert.deepStrictEqual(s.ss.connIds(), [])
            for (let x of [a, b, u]) {
                assert.deepStrictEqual(x.c.closes, [])
                assert.deepStrictEqual(x.c.terminates, [])
            }
            s.timer.advance(100000)
            assert.deepStrictEqual(b.c.controls.filter((x) => x.t === 'partial expired'), [])
            assert.deepStrictEqual(errs(s), [])
        }))

        //§7.3(10) 第 16 列
        it('冪等: 重複呼叫不拋錯、不重複trace; 停止後attach、pushAll、pushTo、checkConn皆被拒, 既有處理器不再作用', guarded(async() => {
            let s = mkSrv()
            let a = attV(s, { id: 'A' })
            s.ss.stopSessions()
            s.ss.stopSessions()
            assert.strictEqual(traces(s, 'stop').length, 1)
            await assert.rejects(s.ss.pushAll(1), (e) => e === 'disconnected')
            await assert.rejects(s.ss.pushTo('A', 1), (e) => e === 'disconnected')
            assert.strictEqual(await s.ss.checkConn({ apiType: 'execute' }), false)
            assert.deepStrictEqual(feed(a.h.onChunk, reqEnv('r1')), [])
            a.h.onHello(helloOf())
            a.h.onClose()
            let late = att(s, { id: 'Z' }, { verified: true })
            assert.deepStrictEqual(late.c.closes, ['disconnected by server'])
            assertReasons(late.c)
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 16 列
        it('無連線時亦可停止; 驗證中(未就緒)之連線之hello計時器一併清除', guarded(async() => {
            let s = mkSrv()
            s.ss.stopSessions()
            assert.deepStrictEqual(traces(s, 'stop'), [{ type: 'stop', inflight: 0 }])
            let s2 = mkSrv()
            let { c } = att(s2, { id: 'U' })
            assert.strictEqual(s2.timer.pending(), 1)
            s2.ss.stopSessions()
            assert.strictEqual(s2.timer.pending(), 0)
            s2.timer.advance(100000)
            assert.deepStrictEqual(c.closes, [], 'hello逾時不再觸發')
            assert.deepStrictEqual(errs(s2), [])
        }))

        //§7.3(10) 第 3 列
        it('hello逾時之terminate以該conn為this呼叫(類別式轉接物件之方法可讀自身狀態)', guarded(async() => {
            let s = mkSrv()
            class K {
                constructor() {
                    this.id = 'cls1'
                    this.log = []
                }

                sendChunk() {
                    return true
                }

                sendControl() {
                    return undefined
                }

                close(reason) {
                    this.log.push(['close', reason])
                }

                terminate(reason) {
                    this.log.push(['terminate', reason])
                }
            }
            let k = new K()
            s.ss.attach(k)
            s.timer.advance(1000)
            await idle()
            assert.deepStrictEqual(k.log, [['terminate', 'protocol error']])
        }))

        //§7.3(10) 第 3 列
        it('sendChunk回傳原始型別(數字、字串、布林)者視為已送出: 不取其原型鏈上之release', guarded(async() => {
            let called = 0
            let protos = [Number.prototype, String.prototype, Boolean.prototype]
            for (let p of protos) {
                Object.defineProperty(p, 'release', {
                    configurable: true,
                    value: function() {
                        called += 1
                    },
                })
            }
            try {
                for (let v of [7, 'ok', true]) {
                    let s = mkSrv()
                    let { c } = attV(s, { id: 'k1', sendChunk: () => v })
                    let p = s.ss.pushTo('k1', { a: 1 })
                    await idle()
                    ackAll(c)
                    await p
                    assert.strictEqual(called, 0, `回傳${typeof v}不得取其原型release`)
                }
            }
            finally {
                for (let p of protos) {
                    delete p.release
                }
            }
        }))

    })

    describe('emit', function() {

        //§7.3(10) 第 17 列
        it('name須為非空字串, 否則同步拋錯', function() {
            let s = mkSrv()
            for (let bad of ['', 123, undefined, null, {}, ['a']]) {
                assert.throws(() => s.ss.emit(bad), /invalid name/, inspect(bad))
            }
        })

        //§7.3(10) 第 17 列
        it('逐一隔離監聽者: 失敗者(同步拋錯、被拒絕之Promise)不影響其餘, 發error(listener threw)並記診斷', guarded(async() => {
            let s = mkSrv()
            let calls = []
            s.wo.on('custom', () => {
                throw new Error('boom')
            })
            s.wo.on('custom', (...a) => calls.push(a))
            let r = s.ss.emit('custom', 1, { a: 2 })
            await idle()
            assert.strictEqual(r, undefined)
            assert.deepStrictEqual(calls, [[1, { a: 2 }]])
            assert.deepStrictEqual(errs(s), ['listener threw'])
            assert.ok(s.logs.some((l) => l.label === 'listener threw'))
            let s2 = mkSrv()
            s2.wo.on('custom', async() => {
                throw new Error('async boom')
            })
            s2.wo.on('custom', (...a) => calls.push(a))
            s2.ss.emit('custom', 3)
            await idle()
            assert.deepStrictEqual(calls[1], [3])
            assert.deepStrictEqual(errs(s2), ['listener threw'])
        }))

        //§7.3(10) 第 17 列
        it('error事件之監聽者拋錯或被拒絕: 只隔離不再發error(不遞迴), 不記診斷, 其餘error監聽者照呼叫', guarded(async() => {
            let s = mkSrv()
            let n = 0
            let other = []
            s.wo.on('error', () => {
                n += 1
                throw new Error('error listener boom')
            })
            s.wo.on('error', async() => {
                throw new Error('error listener async boom')
            })
            s.wo.on('error', (m) => other.push(m))
            s.ss.emit('error', 'x')
            await idle()
            assert.strictEqual(n, 1)
            assert.deepStrictEqual(other, ['x'])
            assert.deepStrictEqual(s.logs, [])
            //會期層自身發出之error亦然(hello逾時)
            att(s, { id: 'k1' })
            s.timer.advance(1000)
            await idle()
            assert.strictEqual(n, 2)
            assert.deepStrictEqual(other, ['x', 'protocol error'])
            //一般事件之監聽者失敗而error監聽者亦失敗: 仍不遞迴
            s.wo.on('custom', () => {
                throw new Error('boom')
            })
            s.ss.emit('custom')
            await idle()
            assert.strictEqual(n, 3)
        }))

        //§7.3(10) 第 17 列
        it('會期層自身發出之事件(connChange、clientPush)之監聽者失敗: 隔離, 不影響握手與ack', guarded(async() => {
            let s = mkSrv()
            s.wo.on('connChange', () => {
                throw new Error('cc boom')
            })
            s.wo.on('connChange', async() => {
                throw new Error('cc async boom')
            })
            s.wo.on('clientPush', async() => {
                throw new Error('cp async boom')
            })
            let { c, h } = attV(s, { id: 'k1' })
            assert.deepStrictEqual(c.controls.length, 1)
            assert.deepStrictEqual(s.ss.connIds(), ['k1'])
            let acks = feed(h.onChunk, pushEnv('p1'))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.ok(errs(s).length >= 2 && errs(s).every((m) => m === 'listener threw'))
        }))

        //§7.3(10) 第 17 列
        it('觀察回呼onTrace拋錯或回傳被拒絕之Promise: 隔離, 會期層之行為不變', guarded(async() => {
            for (let mk of [() => {
                throw new Error('trace boom')
            }, () => Promise.reject(new Error('trace async boom'))]) {
                let n = 0
                let s = mkSrv({
                    extra: { trace: undefined },
                    opt: {
                        onTrace: () => {
                            n += 1
                            return mk()
                        }
                    }
                })
                s.wo.on('execute', (f, i, pm) => pm.resolve('ok'))
                let { c, h } = attV(s, { id: 'k1' })
                let acks = feed(h.onChunk, reqEnv('r1'))
                await idle()
                ackAll(c)
                await idle()
                assert.deepStrictEqual(acks, [{ ok: true }])
                assert.deepStrictEqual(msgsOf(c).map((m) => m.output), ['ok'])
                assert.ok(n >= 2, `onTrace被呼叫${n}次`)
                assert.strictEqual(s.timer.pending(), 0)
            }
        }))

        //§7.3(10) 第 17 列
        it('觀察回呼onTrace內重入stopSessions(於送出片、違規、hello逾時之事件): 不拋錯, 其後無殘留計時器與後續外送', guarded(async() => {
            for (let type of ['send-chunk', 'protocol-violation', 'hello-timeout']) {
                let s
                let fired = 0
                s = mkSrv({
                    extra: { trace: undefined },
                    opt: {
                        onTrace: (e) => {
                            if (e.type === type && fired === 0) {
                                fired += 1
                                s.ss.stopSessions()
                            }
                        }
                    }
                })
                s.wo.on('execute', (f, i, pm) => pm.resolve('y'.repeat(100000)))
                let { c, h } = type === 'hello-timeout' ? att(s, { id: 'k1' }) : attV(s, { id: 'k1' })
                if (type === 'send-chunk') {
                    feed(h.onChunk, reqEnv('r1'))
                    await idle()
                    assert.strictEqual(c.sent.length, 1, '停止後之後續片不再送出')
                }
                else if (type === 'protocol-violation') {
                    feed(h.onChunk, [{ meta: null, bytes: u8() }])
                    await idle()
                }
                else {
                    s.timer.advance(1000)
                }
                assert.strictEqual(fired, 1, type)
                assert.strictEqual(s.timer.pending(), 0, `${type}: 停止後(未ack前)即無殘留計時器`)
                let n = c.sent.length
                ackAll(c)
                await idle()
                assert.strictEqual(c.sent.length, n, `${type}: 停止後不再外送`)
                assert.strictEqual(s.timer.pending(), 0, `${type}: 停止後無殘留計時器`)
                assert.deepStrictEqual(s.ss.connIds(), [])
            }
        }))

        //§7.3(10) 第 17 列
        it('觀察回呼funLog內重入stopSessions: 不拋錯, 其後無殘留計時器', guarded(async() => {
            let s
            let fired = 0
            s = mkSrv({
                opt: {
                    funLog: (label) => {
                        if (label === 'listener threw' && fired === 0) {
                            fired += 1
                            s.ss.stopSessions()
                        }
                    }
                }
            })
            s.wo.on('execute', () => {
                throw new Error('boom')
            })
            let { c, h } = attV(s, { id: 'k1' })
            feed(h.onChunk, reqEnv('r1'))
            await idle()
            assert.strictEqual(fired, 1)
            assert.deepStrictEqual(msgsOf(c).filter((m) => m.t === 'res'), [], '停止後不再回覆')
            assert.strictEqual(s.timer.pending(), 0)
            assert.deepStrictEqual(s.ss.connIds(), [])
        }))

        //§7.3(10) 第 17 列
        it('觀察回呼onTrace內重入pushAll與connIds: 不拋錯, 各自完成', guarded(async() => {
            let s
            let inner = []
            let done = false
            s = mkSrv({
                extra: { trace: undefined },
                opt: {
                    onTrace: (e) => {
                        if (e.type === 'send-chunk' && !done) {
                            done = true
                            inner.push(s.ss.connIds())
                            inner.push(s.ss.pushAll('inner'))
                        }
                    }
                }
            })
            let { c } = attV(s, { id: 'k1' })
            let p = s.ss.pushTo('k1', 'outer')
            assert.strictEqual(done, true)
            ackAll(c)
            assert.strictEqual(await p, undefined)
            ackAll(c)
            assert.deepStrictEqual(await inner[1], { total: 1, ok: 1, failed: 0 })
            assert.deepStrictEqual(inner[0], ['k1'])
            assert.strictEqual(s.timer.pending(), 0)
        }))

    })

    //修正輪(cr1007c)F1: 名額自收到請求起占用, 至其回覆外送落定(全部片段獲ack、失敗或連線結束)才釋放
    describe('名額: 請求自收到起占用, 至其回覆外送落定才釋放', function() {

        //reqSeq, 依序送出請求(每則之後讓出事件迴圈, 使其驗證、派發、落定與回覆送出), 回傳各自之ack
        async function reqSeq(h, ids, mk = reqEnv) {
            let out = []
            for (let id of ids) {
                out.push(feed(h.onChunk, mk(id)))
                await idle()
            }
            return out
        }

        //§7.3(10) 第 5 列
        it('F1①: 對端不回ack而連送maxInflightPerConn之3倍請求(皆即時落定): 外送、待辦計時器有界, 超額者得too many pending且不計違規', guarded(async() => {
            let N = 4
            let s = mkSrv({ opt: { maxInflightPerConn: N } })
            let ran = 0
            s.wo.on('execute', (f, i, pm) => {
                ran += 1
                pm.resolve(i)
            })
            let { c, h } = attV(s)
            let ids = Array.from({ length: 3 * N }, (_, k) => `r${k}`)
            let acks = await reqSeq(h, ids)
            assert.deepStrictEqual(acks.slice(0, N), Array.from({ length: N }, () => [{ ok: true }]), '前N則收下')
            assert.deepStrictEqual(acks.slice(N), Array.from({ length: 2 * N }, () => [{ ok: false, code: 'too many pending' }]), '其後2N則皆too many pending')
            assert.strictEqual(ran, N, '被拒者不派發')
            assert.strictEqual(c.sent.length, N, '外送片數有界')
            assert.strictEqual(s.timer.pending(), N, '待辦之ack計時器有界')
            assert.deepStrictEqual(msgsOf(c).map((m) => m.id), ids.slice(0, N))
            assert.strictEqual(traces(s, 'over-budget').filter((t) => t.scope === 'inflight').length, 2 * N)
            assert.strictEqual(traces(s, 'protocol-violation').length, 0, '容量類拒收不計違規')
            assert.deepStrictEqual(c.closes, [])
            //ack逾時: 全部落定, 不殘留計時器
            s.timer.advance(OPT.ackTimeoutMs)
            await idle()
            assert.strictEqual(s.timer.pending(), 0)
            assert.deepStrictEqual(c.terminates, ['timeout'])
        }))

        //§7.3(10) 第 5 列
        it('F1①: 無監聽者(回no handler)與同步落定之處理器亦同: 未ack之回覆占名額, 其後之請求與push皆得too many pending', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 2 } })
            let { c, h } = attV(s)
            let acks = await reqSeq(h, ['a', 'b', 'c', 'd'])
            assert.deepStrictEqual(acks, [[{ ok: true }], [{ ok: true }], [{ ok: false, code: 'too many pending' }], [{ ok: false, code: 'too many pending' }]])
            assert.deepStrictEqual(msgsOf(c).map((m) => [m.id, m.msg]), [['a', 'no handler'], ['b', 'no handler']])
            let pk = feed(h.onChunk, pushEnv('p1'))
            await idle()
            assert.deepStrictEqual(pk, [{ ok: false, code: 'too many pending' }], 'push與req共用名額')
            assert.strictEqual(c.sent.length, 2)
            assert.strictEqual(s.timer.pending(), 2)
        }))

        //§7.3(10) 第 5 列
        it('F1②: 同id之請求於其回覆尚未落定時再來: protocol error並計違規, 不覆寫st.replies、不再外送; 第3次關閉連線', guarded(async() => {
            let s = mkSrv()
            let ran = 0
            s.wo.on('execute', (f, i, pm) => {
                ran += 1
                pm.resolve('v1')
            })
            let { c, h } = attV(s)
            assert.deepStrictEqual(await reqSeq(h, ['r1']), [[{ ok: true }]])
            assert.strictEqual(c.sent.length, 1)
            assert.strictEqual(s.timer.pending(), 1)
            assert.deepStrictEqual(await reqSeq(h, ['r1']), [[{ ok: false, code: 'protocol error' }]], '回覆未落定時同id再來')
            assert.strictEqual(ran, 1, '不再派發')
            assert.strictEqual(c.sent.length, 1, '不再外送')
            assert.strictEqual(s.timer.pending(), 1, '無新增計時器')
            assert.deepStrictEqual(c.closes, [], '2次違規尚未關閉')
            assert.deepStrictEqual(traces(s, 'protocol-violation').map((t) => t.count), [1])
            //push之id同理(同id占用中)
            let pk = feed(h.onChunk, pushEnv('r1'))
            await idle()
            assert.deepStrictEqual(pk, [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(await reqSeq(h, ['r1']), [[{ ok: false, code: 'protocol error' }]])
            assert.deepStrictEqual(c.closes, ['protocol error'], '第3次違規關閉')
            assert.strictEqual(s.timer.pending(), 0)
            assertReasons(c)
        }))

        //§7.3(10) 第 5 列
        it('F1②: 同id再來而其回覆為多片: 舊回覆之片不被覆寫, cancel仍能停止舊回覆之後續片', guarded(async() => {
            let s = mkSrv({ opt: { window: 1 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve('x'.repeat(40000)))
            let { c, h } = attV(s)
            await reqSeq(h, ['r1'])
            assert.strictEqual(c.sent.length, 1, 'window為1: 先送首片')
            assert.deepStrictEqual(await reqSeq(h, ['r1']), [[{ ok: false, code: 'protocol error' }]])
            assert.strictEqual(c.sent.length, 1)
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r1')), [{ ok: true }])
            ackAll(c)
            await idle()
            assert.strictEqual(c.sent.length, 1, 'cancel後舊回覆不再送後續片')
            assert.ok(traces(s, 'reply-dropped').some((t) => t.id === 'r1'))
            assert.strictEqual(s.timer.pending(), 0)
        }))

        //§7.3(10) 第 5 列
        it('F1③: 回覆全部片段獲ack後名額恢復(新id與同id皆可再收)', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve(i))
            let { c, h } = attV(s)
            assert.deepStrictEqual(await reqSeq(h, ['r1', 'r2']), [[{ ok: true }], [{ ok: false, code: 'too many pending' }]])
            ackAll(c)
            await idle()
            assert.strictEqual(s.timer.pending(), 0)
            assert.deepStrictEqual(await reqSeq(h, ['r2', 'r1']).then((a) => a.slice(0, 1)), [[{ ok: true }]], '新id可再收')
            ackAll(c)
            await idle()
            assert.deepStrictEqual(await reqSeq(h, ['r1']), [[{ ok: true }]], '同id於回覆落定後可再用')
            assert.deepStrictEqual(msgsOf(c).map((m) => m.id), ['r1', 'r2', 'r1'])
            assert.deepStrictEqual(c.closes, [])
        }))

        //§7.3(10) 第 5 列
        it('F1③: 執行中之請求被cancel後處理器才落定: 落定前仍占名額, 落定時回覆被丟棄(reply-dropped)且名額釋放', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            let held = []
            s.wo.on('execute', (f, i, pm) => held.push(pm))
            let { c, h } = attV(s)
            assert.deepStrictEqual(await reqSeq(h, ['r1']), [[{ ok: true }]])
            assert.strictEqual(held.length, 1)
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r1')), [{ ok: true }], 'cancel只標記取消')
            await idle()
            assert.deepStrictEqual(await reqSeq(h, ['r2']), [[{ ok: false, code: 'too many pending' }]], '處理器未落定: 仍占名額')
            held[0].resolve('late')
            await idle()
            assert.strictEqual(c.sent.length, 0, '遲到之回覆被丟棄, 不外送')
            assert.deepStrictEqual(traces(s, 'reply-dropped').map((t) => t.id), ['r1'])
            assert.deepStrictEqual(await reqSeq(h, ['r2']), [[{ ok: true }]], '落定後名額釋放')
        }))

        //§7.3(10) 第 5 列
        it('F1③: 多片回覆於最後一片之ack後才釋放名額, 其間之請求得too many pending', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1, window: 1 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve('x'.repeat(40000)))
            let { c, h } = attV(s)
            await reqSeq(h, ['r1'])
            let total = c.sent[0].meta.total
            assert.ok(total >= 3, `回覆為多片: ${total}`)
            for (let k = 1; k < total; k++) {
                assert.deepStrictEqual(await reqSeq(h, [`x${k}`]), [[{ ok: false, code: 'too many pending' }]], `第${k}片ack前`)
                c.sent[k - 1].ackCb({ ok: true })
                await idle()
                assert.strictEqual(c.sent.length, k + 1)
            }
            assert.deepStrictEqual(await reqSeq(h, ['y']), [[{ ok: false, code: 'too many pending' }]], '最後一片未ack')
            c.sent[total - 1].ackCb({ ok: true })
            await idle()
            assert.deepStrictEqual(await reqSeq(h, ['z']), [[{ ok: true }]], '全部片段獲ack後恢復')
        }))

        //§7.3(10) 第 5 列
        it('F1③: 回覆因cancel停止、ack逾時、負ack或連線結束而落定者亦釋放名額', guarded(async() => {
            //cancel停止傳送中之回覆
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve(i))
            let { c, h } = attV(s)
            await reqSeq(h, ['r1'])
            assert.deepStrictEqual(await reqSeq(h, ['r2']), [[{ ok: false, code: 'too many pending' }]])
            assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r1')), [{ ok: true }])
            await idle()
            assert.deepStrictEqual(await reqSeq(h, ['r3']), [[{ ok: true }]], 'cancel後釋放')
            //負ack
            c.sent[1].ackCb({ ok: false, code: 'protocol error' })
            await idle()
            assert.deepStrictEqual(await reqSeq(h, ['r4']), [[{ ok: true }]], '負ack落定後釋放')
            //連線結束: 名額為每連線所有, 新連線不受舊連線占用影響
            h.onClose()
            let b = attV(s, { id: 'k2' })
            assert.deepStrictEqual(await reqSeq(b.h, ['r1']), [[{ ok: true }]])
        }))

        //§7.3(10) 第 5 列
        it('F1: 名額之上限為每連線: 一條連線占滿不影響另一條', guarded(async() => {
            let s = mkSrv({ opt: { maxInflightPerConn: 1 } })
            s.wo.on('execute', (f, i, pm) => pm.resolve(i))
            let a = attV(s, { id: 'A' })
            let b = attV(s, { id: 'B' })
            assert.deepStrictEqual(await reqSeq(a.h, ['r1', 'r2']), [[{ ok: true }], [{ ok: false, code: 'too many pending' }]])
            assert.deepStrictEqual(await reqSeq(b.h, ['r1']), [[{ ok: true }]])
            assert.strictEqual(a.c.sent.length, 1)
            assert.strictEqual(b.c.sent.length, 1)
        }))

        //§7.3(10) 第 7 列
        it('F2: 連線結束(onClose、stopSessions)後處理器才落定: 每個請求至多一次reply-dropped', guarded(async() => {
            for (let how of ['onClose', 'stopSessions']) {
                for (let settle of ['resolve', 'reject']) {
                    let held = []
                    let s = mkSrv()
                    s.wo.on('execute', (f, i, pm) => held.push(pm))
                    let { h } = attV(s)
                    feed(h.onChunk, reqEnv('r1'))
                    feed(h.onChunk, reqEnv('r2'))
                    await idle()
                    if (how === 'onClose') {
                        h.onClose()
                    }
                    else {
                        s.ss.stopSessions()
                    }
                    let n = traces(s, 'reply-dropped').length
                    assert.strictEqual(n, 2, `${how}: 結束時各一次`)
                    held[0][settle]('late')
                    held[1][settle]('late')
                    await idle()
                    assert.deepStrictEqual(traces(s, 'reply-dropped').map((t) => t.id).sort(), ['r1', 'r2'], `${how}/${settle}: 晚到之落定不再發`)
                }
            }
        }))

        //§7.3(10) 第 7 列
        it('F2: 已cancel之請求其後連線結束再落定: 仍至多一次reply-dropped(落定在先或在後皆同)', guarded(async() => {
            for (let order of ['close-then-settle', 'settle-then-close']) {
                let held = []
                let s = mkSrv()
                s.wo.on('execute', (f, i, pm) => held.push(pm))
                let { h } = attV(s)
                feed(h.onChunk, reqEnv('r1'))
                await idle()
                assert.deepStrictEqual(feed(h.onChunk, cancelChunks('r1')), [{ ok: true }])
                if (order === 'close-then-settle') {
                    h.onClose()
                    held[0].resolve('late')
                }
                else {
                    held[0].resolve('late')
                    await idle()
                    h.onClose()
                }
                await idle()
                assert.deepStrictEqual(traces(s, 'reply-dropped').map((t) => t.id), ['r1'], order)
            }
        }))

    })

})
