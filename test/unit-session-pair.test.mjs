import assert from 'assert'
import { ERR_CODES } from '../src/WConvercr.mjs'
import { createLink, useViolationCheck } from './tools/fakeConn.mjs'


//兩端會期(createServerSession + createClientSession)經記憶體假傳輸相連之端對端行為; 全部以假時鐘驅動, 不開真埠
//每案皆於 sync(同步投遞)與 microtask(非同步投遞)兩種排程下各跑一次; 全檔之unhandledRejection與uncaughtException皆須為0


let leaks = []
let onRej = (e) => leaks.push(['unhandledRejection', e])
let onExc = (e) => leaks.push(['uncaughtException', e])

//out, 把promise之結果收成{ ok, v }(掛上處理器, 不產生未處理之rejection)
function out(p) {
    return p.then((v) => ({ ok: true, v }), (v) => ({ ok: false, v }))
}

function onExecute(link, fn) {
    link.wsrv.on('execute', fn)
}

//bigText, 逐位置相異之長字串(長度約為n個數字加逗號)
function bigText(n) {
    return Array.from({ length: n }, (v, i) => i).join(',')
}

//rng, 固定種子之偽隨機(回傳[0,1))
function rng(seed) {
    let s = seed >>> 0
    return () => {
        s = (Math.imul(s, 1664525) + 1013904223) >>> 0
        return s / 4294967296
    }
}


describe('unit-session-pair', function() {

    useViolationCheck()

    before(() => {
        process.on('unhandledRejection', onRej)
        process.on('uncaughtException', onExc)
    })

    after(async() => {
        await new Promise((resolve) => setImmediate(resolve))
        await new Promise((resolve) => setImmediate(resolve))
        process.off('unhandledRejection', onRej)
        process.off('uncaughtException', onExc)
        assert.deepStrictEqual(leaks, [], '全檔不得有未處理之rejection或例外')
    })

    for (let sync of [true, false]) {

        describe(sync ? 'sync' : 'microtask', function() {

            it('握手: 連上後兩端各發connOpen與connChange, connIds含該連線, 不殘留計時器', async() => {
                let link = createLink({ sync })
                link.connect({ id: 'cli-1' })
                await link.settle()
                assert.deepStrictEqual(link.ss.connIds(), ['cli-1'])
                assert.deepStrictEqual(link.ev.s.filter((e) => e[0] === 'connChange'), [['connChange', ['cli-1']]])
                assert.deepStrictEqual(link.ev.c.filter((e) => e[0] === 'connOpen'), [['connOpen']])
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(11) 第 9 列
            it('execute往返: 0、false、空字串、null原值回傳, undefined為undefined', async() => {
                let link = createLink({ sync })
                let vals = { v0: 0, vf: false, vs: '', vn: null, vu: undefined, vo: { a: [1, 2], b: 'x' } }
                onExecute(link, (func, input, pm) => {
                    pm.resolve(vals[func])
                })
                link.connect()
                await link.settle()
                for (let k of Object.keys(vals)) {
                    let r = await link.cs.execute(k, 1)
                    assert.deepStrictEqual(r, vals[k], k)
                }
                assert.strictEqual(link.timer.pending(), 0)
            })

            it('execute輸入之falsy值(0、false、空字串、null)原樣送達伺服端', async() => {
                let link = createLink({ sync })
                let seen = []
                onExecute(link, (func, input, pm) => {
                    seen.push(input)
                    pm.resolve(input)
                })
                link.connect()
                await link.settle()
                for (let v of [0, false, '', null]) {
                    assert.deepStrictEqual(await link.cs.execute('f', v), v)
                }
                assert.deepStrictEqual(seen, [0, false, '', null])
            })

            //§7.3(10) 第 6 列
            it('派發execute: ctx凍結且含clientId與address; 0個監聽者回no handler; 全部監聽者失敗回handler error', async() => {
                let link = createLink({ sync })
                link.connect({ id: 'cx' })
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: false, v: 'no handler' })

                let ctx = null
                let h1 = (func, input, pm, c) => {
                    ctx = c
                    throw new Error('boom')
                }
                link.wsrv.on('execute', h1)
                assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: false, v: 'handler error' })
                assert.strictEqual(Object.isFrozen(ctx), true)
                assert.strictEqual(ctx.clientId, 'cx')
                assert.strictEqual(ctx.address, '10.0.0.1')
                assert.ok(link.ev.s.some((e) => e[0] === 'error' && e[1] === 'listener threw'))

                //一個監聽者失敗、另一個成功落定 → 以成功者為準
                link.wsrv.on('execute', (func, input, pm) => pm.resolve('ok2'))
                assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: true, v: 'ok2' })

                //回傳被reject之Promise視同失敗
                let link2 = createLink({ sync })
                onExecute(link2, () => Promise.reject(new Error('async boom')))
                link2.connect()
                await link2.settle()
                assert.deepStrictEqual(await out(link2.cs.execute('f', 1)), { ok: false, v: 'handler error' })
            })

            //§7.3(10) 第 7 列
            it('回覆: pm.reject之值原樣送回(字串); 不可序列化之輸出回invalid output並發error; 不可序列化之reject值回handler error', async() => {
                let link = createLink({ sync })
                onExecute(link, (func, input, pm) => {
                    if (func === 'rej') {
                        pm.reject('boom')
                    }
                    else if (func === 'big') {
                        pm.resolve(1n)
                    }
                    else if (func === 'sym') {
                        pm.reject(Symbol('x'))
                    }
                    else {
                        pm.reject(() => 1)
                    }
                })
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.execute('rej', 1)), { ok: false, v: 'boom' })
                assert.deepStrictEqual(await out(link.cs.execute('big', 1)), { ok: false, v: 'invalid output: must be serializable' })
                assert.ok(link.ev.s.some((e) => e[0] === 'error' && e[1] === 'invalid output: must be serializable'))
                assert.deepStrictEqual(await out(link.cs.execute('sym', 1)), { ok: false, v: 'handler error' })
                assert.deepStrictEqual(await out(link.cs.execute('fn', 1)), { ok: false, v: 'handler error' })
            })

            //§7.3(11) 第 9 列
            it('客戶端輸入不可序列化(BigInt、循環)回invalid input; func非字串回invalid func', async() => {
                let link = createLink({ sync })
                onExecute(link, (func, input, pm) => pm.resolve(1))
                link.connect()
                await link.settle()
                let circ = {}
                circ.self = circ
                assert.deepStrictEqual(await out(link.cs.execute('f', 1n)), { ok: false, v: 'invalid input: must be serializable' })
                assert.deepStrictEqual(await out(link.cs.execute('f', circ)), { ok: false, v: 'invalid input: must be serializable' })
                assert.deepStrictEqual(await out(link.cs.execute('', 1)), { ok: false, v: 'invalid func: must be a non-empty string' })
                assert.deepStrictEqual(await out(link.cs.execute(5, 1)), { ok: false, v: 'invalid func: must be a non-empty string' })
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(11) 第 10 列
            it('client push: 全部片段確認即resolve undefined; 伺服端clientPush收到data與ctx(clientId、address、mode)', async() => {
                let link = createLink({ sync })
                link.connect({ id: 'p1' })
                await link.settle()
                assert.strictEqual(await link.cs.push({ a: 1 }), undefined)
                assert.strictEqual(await link.cs.push(0, undefined, { mode: 'broadcast' }), undefined)
                assert.strictEqual(await link.cs.push('', undefined, { mode: 'nonsense' }), undefined)
                let cp = link.ev.s.filter((e) => e[0] === 'clientPush')
                assert.deepStrictEqual(cp.map((e) => e[1]), [{ a: 1 }, 0, ''])
                assert.deepStrictEqual(cp.map((e) => e[2].mode), ['deliver', 'broadcast', 'deliver'])
                assert.strictEqual(cp[0][2].clientId, 'p1')
                assert.strictEqual(cp[0][2].address, '10.0.0.1')
                assert.strictEqual(Object.isFrozen(cp[0][2]), true)
            })

            //§7.3(10) 第 13 列
            it('pushAll: 對全部已握手連線各送一次, 客戶端收到serverPush(data, { mode: broadcast })', async() => {
                let link = createLink({ sync })
                let got = []
                link.wcli.on('serverPush', (data, ctx) => got.push([data, ctx]))
                link.connect()
                await link.settle()
                let r = await link.ss.pushAll({ n: 1, s: bigText(10) })
                assert.deepStrictEqual(r, { total: 1, ok: 1, failed: 0 })
                assert.strictEqual(got.length, 1)
                assert.deepStrictEqual(got[0][0], { n: 1, s: bigText(10) })
                assert.deepStrictEqual(got[0][1], { mode: 'broadcast' })
                assert.strictEqual(Object.isFrozen(got[0][1]), true)
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(10) 第 14 列
            it('pushTo: 依clientId送出(deliver); 不存在之id reject disconnected', async() => {
                let link = createLink({ sync })
                let got = []
                link.wcli.on('serverPush', (data, ctx) => got.push([data, ctx.mode]))
                link.connect({ id: 'z1' })
                await link.settle()
                assert.strictEqual(await link.ss.pushTo('z1', 0), undefined)
                assert.strictEqual(await link.ss.pushTo('z1', ''), undefined)
                assert.deepStrictEqual(got, [[0, 'deliver'], ['', 'deliver']])
                assert.deepStrictEqual(await out(link.ss.pushTo('nope', 1)), { ok: false, v: 'disconnected' })
            })

            it('多片大訊息: 輸入與回覆各切成多片(每片不超過片長), 內容逐位相同, 全部片之release皆被呼叫', async() => {
                let link = createLink({ sync })
                onExecute(link, (func, input, pm) => pm.resolve({ echo: input }))
                link.connect()
                await link.settle()
                let big = bigText(20000)
                let r = await link.cs.execute('echo', big)
                assert.deepStrictEqual(r, { echo: big })
                assert.ok(link.c2s.length >= 7, `客戶端外送片數: ${link.c2s.length}`)
                assert.ok(link.s2c.length >= 7, `伺服端外送片數: ${link.s2c.length}`)
                for (let rec of [...link.c2s, ...link.s2c]) {
                    assert.ok(rec.bytes.length <= 16384)
                    assert.strictEqual(rec.meta.total >= 7, true)
                }
                await link.settle()
                assert.strictEqual(link.released, link.c2s.length + link.s2c.length)
                assert.strictEqual(link.timer.pending(), 0)
            })

            it('兩端chunkBytes不同: 外送片長取己方與對端之較小者', async() => {
                let big = bigText(60000)
                let max = (arr) => Math.max(...arr.map((r) => r.bytes.length))
                for (let [s, c, ex] of [[16384, 65536, 16384], [65536, 16384, 16384], [65536, 65536, 65536]]) {
                    let link = createLink({ sync, server: { chunkBytes: s }, client: { chunkBytes: c } })
                    onExecute(link, (func, input, pm) => pm.resolve(input))
                    link.connect()
                    await link.settle()
                    assert.deepStrictEqual(await link.cs.execute('echo', big), big, `${s}/${c}`)
                    if (ex === 16384) {
                        assert.ok(max(link.c2s) <= ex && max(link.s2c) <= ex, `${s}/${c}: ${max(link.c2s)}/${max(link.s2c)}`)
                    }
                    else {
                        assert.strictEqual(max(link.c2s), ex, `${s}/${c}`)
                        assert.strictEqual(max(link.s2c), ex, `${s}/${c}`)
                    }
                }
            })

            it('sendChunk回傳值之各種形狀(undefined、true、release非函數)皆視為已送出, 往返成功', async() => {
                for (let handle of ['undefined', 'true', 'nonfn', 'release']) {
                    let link = createLink({ sync, handle })
                    onExecute(link, (func, input, pm) => pm.resolve(input))
                    link.connect()
                    await link.settle()
                    assert.deepStrictEqual(await link.cs.execute('echo', bigText(8000)), bigText(8000), handle)
                    assert.strictEqual(link.timer.pending(), 0, handle)
                }
            })

            //§7.3(11) 第 13 列
            it('排隊: 尚未連上時之呼叫於連上並握手後才送出', async() => {
                let link = createLink({ sync })
                onExecute(link, (func, input, pm) => pm.resolve(input * 2))
                let o = out(link.cs.execute('x', 21))
                await link.settle()
                assert.strictEqual(link.c2s.length, 0, '握手前不得送出任何片')
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await o, { ok: true, v: 42 })
            })

            //§7.3(11) 第 13 列
            it('排隊與在途: 斷線時在途者以disconnected落定, 等待hello者保留至重連後送出', async() => {
                let link = createLink({ sync })
                let held = []
                onExecute(link, (func, input, pm) => {
                    if (func === 'hold') {
                        held.push(pm)
                    }
                    else {
                        pm.resolve(`done-${input}`)
                    }
                })
                link.connect({ id: 'a' })
                await link.settle()
                let inflight = out(link.cs.execute('hold', 1))
                await link.settle()
                assert.strictEqual(held.length, 1)
                link.drop()
                assert.deepStrictEqual(await inflight, { ok: false, v: 'disconnected' })
                //斷線期間發出之呼叫排隊, 重連後送出
                let queued = out(link.cs.execute('q', 7))
                await link.settle()
                assert.strictEqual(link.timer.pending() > 0, true, '排隊者持有閒置逾時計時器')
                link.connect({ id: 'b' })
                await link.settle()
                assert.deepStrictEqual(await queued, { ok: true, v: 'done-7' })
                //舊連線之回覆不得再送出: 舊pm落定時連線已拆, 以reply-dropped告知
                held[0].resolve('late')
                await link.settle()
                assert.ok(link.tr.s.some((t) => t.type === 'reply-dropped'))
            })

            //§7.3(11) 第 13 列
            it('排隊者之逾時與signal: 等待hello中之呼叫自身逾時/中止後不殘留, 其後hello到達不再送出其片', async() => {
                let link = createLink({ sync, client: { timeout: 5000 } })
                onExecute(link, (func, input, pm) => pm.resolve(input))
                let ac = new AbortController()
                let o1 = out(link.cs.execute('a', 1))
                let o2 = out(link.cs.execute('b', 2, undefined, { signal: ac.signal }))
                ac.abort('stop')
                link.timer.advance(5000)
                assert.deepStrictEqual(await o1, { ok: false, v: 'timeout' })
                assert.deepStrictEqual(await o2, { ok: false, v: 'stop' })
                assert.strictEqual(link.timer.pending(), 0)
                link.connect()
                await link.settle()
                assert.strictEqual(link.c2s.length, 0, '已落定之呼叫不得於hello後送出')
            })

            //§7.3(11) 第 9 列
            it('取消: signal中止 → 以signal.reason落定並送cancel; 伺服端其後落定之回覆被丟棄', async() => {
                let link = createLink({ sync })
                let held = null
                onExecute(link, (func, input, pm) => {
                    held = pm
                })
                link.connect()
                await link.settle()
                let ac = new AbortController()
                let o = out(link.cs.execute('slow', 1, undefined, { signal: ac.signal }))
                await link.settle()
                assert.ok(held)
                ac.abort('stop')
                assert.deepStrictEqual(await o, { ok: false, v: 'stop' })
                await link.settle()
                held.resolve('late')
                await link.settle()
                assert.ok(link.tr.s.some((t) => t.type === 'reply-dropped'))
                assert.strictEqual(link.s2c.length, 0, '被取消之回覆不得送出任何片')
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(11) 第 9 列
            it('signal已中止或不合: 已中止以reason落定, 非AbortSignal回invalid opt.signal並發error', async() => {
                let link = createLink({ sync })
                link.connect()
                await link.settle()
                let ac = new AbortController()
                ac.abort('pre')
                assert.deepStrictEqual(await out(link.cs.execute('f', 1, undefined, { signal: ac.signal })), { ok: false, v: 'pre' })
                assert.deepStrictEqual(await out(link.cs.execute('f', 1, undefined, { signal: {} })), { ok: false, v: 'invalid opt.signal: must be an AbortSignal' })
                assert.ok(link.ev.c.some((e) => e[0] === 'error' && e[1] === 'invalid opt.signal: must be an AbortSignal'))
            })

            //§7.3(11) 第 9 列
            it('閒置逾時: 伺服端無回覆超過timeout即以timeout落定並送cancel, 其後之回覆被丟棄', async() => {
                let link = createLink({ sync, client: { timeout: 5000 } })
                let held = null
                onExecute(link, (func, input, pm) => {
                    held = pm
                })
                link.connect()
                await link.settle()
                let o = out(link.cs.execute('slow', 1))
                await link.settle()
                link.timer.advance(5000)
                assert.deepStrictEqual(await o, { ok: false, v: 'timeout' })
                await link.settle()
                assert.ok(link.tr.c.some((t) => t.type === 'execute-timeout'))
                held.resolve('late')
                await link.settle()
                assert.ok(link.tr.s.some((t) => t.type === 'reply-dropped'))
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(10) 第 5 列
            it('inflight上限: 超過maxInflightPerConn者回too many pending, 其餘照常', async() => {
                let link = createLink({ sync, server: { maxInflightPerConn: 2 } })
                let held = []
                onExecute(link, (func, input, pm) => held.push(pm))
                link.connect()
                await link.settle()
                let a = out(link.cs.execute('f', 1))
                let b = out(link.cs.execute('f', 2))
                await link.settle()
                let c = out(link.cs.execute('f', 3))
                assert.deepStrictEqual(await c, { ok: false, v: 'too many pending' })
                held[0].resolve('r1')
                held[1].resolve('r2')
                assert.deepStrictEqual(await a, { ok: true, v: 'r1' })
                assert.deepStrictEqual(await b, { ok: true, v: 'r2' })
            })

            //§7.3(10) 第 5 列
            it('身分驗證: 連線階段與每個請求各驗一次; 請求被拒只該呼叫失敗(permission denied), 連線續用', async() => {
                let seen = []
                let tk = 'good'
                let link = createLink({
                    sync,
                    server: {
                        verifyConn: (s) => {
                            seen.push([s.apiType, s.authorization])
                            return s.authorization === 'Bearer good'
                        }
                    },
                    client: { getToken: () => tk },
                })
                onExecute(link, (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await link.cs.execute('f', 1), 1)
                tk = 'bad'
                assert.deepStrictEqual(await out(link.cs.execute('f', 2)), { ok: false, v: 'permission denied' })
                tk = 'good'
                assert.deepStrictEqual(await link.cs.execute('f', 3), 3)
                assert.deepStrictEqual(seen, [['connect', 'Bearer good'], ['execute', 'Bearer good'], ['execute', 'Bearer bad'], ['execute', 'Bearer good']])
                assert.strictEqual(link.up, true)
            })

            //§7.3(11) 第 6 列
            it('握手被拒: 全部排隊與其後之呼叫以permission denied永久落定, 客戶端發error', async() => {
                let link = createLink({ sync, server: { verifyConn: () => false } })
                let o = out(link.cs.execute('f', 1))
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await o, { ok: false, v: 'permission denied' })
                assert.deepStrictEqual(await out(link.cs.execute('g', 1)), { ok: false, v: 'permission denied' })
                assert.ok(link.ev.c.some((e) => e[0] === 'error' && e[1] === 'permission denied'))
                assert.strictEqual(link.ss.connIds().length, 0)
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(11) 第 5 列
            it('伺服端停止: 在途以disconnected by server落定並發error; 其後attach被拒、pushAll reject disconnected', async() => {
                let link = createLink({ sync })
                let held = null
                onExecute(link, (func, input, pm) => {
                    held = pm
                })
                link.connect()
                await link.settle()
                let o = out(link.cs.execute('f', 1))
                await link.settle()
                assert.ok(held)
                link.ss.stopSessions()
                link.sc.close('disconnected by server')
                assert.deepStrictEqual(await o, { ok: false, v: 'disconnected by server' })
                assert.ok(link.ev.c.some((e) => e[0] === 'error' && e[1] === 'disconnected by server'))
                assert.deepStrictEqual(await out(link.ss.pushAll(1)), { ok: false, v: 'disconnected' })
                assert.deepStrictEqual(await out(link.ss.pushTo('c1', 1)), { ok: false, v: 'disconnected' })
                link.connect({ id: 'late' })
                await link.settle()
                assert.deepStrictEqual(link.closed[link.closed.length - 1], { by: 'server', reason: 'disconnected by server', hard: false })
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(8) 第 2 列
            it('ack逾時: 客戶端以timeout落定並強制中斷(terminate), 伺服端清理, 不殘留計時器', async() => {
                let link = createLink({ sync })
                onExecute(link, (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                link.hook.c2s = () => true //伺服端收不到也不回ack
                let o = out(link.cs.execute('f', 1))
                await link.settle()
                link.timer.advance(link.cPo.ackTimeoutMs)
                assert.deepStrictEqual(await o, { ok: false, v: 'timeout' })
                await link.settle()
                assert.deepStrictEqual(link.closed[link.closed.length - 1], { by: 'client', reason: 'timeout', hard: true })
                assert.ok(link.tr.c.some((t) => t.type === 'ack-timeout'))
                assert.strictEqual(link.ss.connIds().length, 0)
                assert.strictEqual(link.timer.pending(), 0)
            })

            it('伺服端回覆之ack逾時: 伺服端強制中斷該連線, 客戶端之等待以閒置逾時落定', async() => {
                let link = createLink({ sync, client: { timeout: 60000 } })
                onExecute(link, (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                link.hook.s2c = () => true //客戶端收不到回覆
                let o = out(link.cs.execute('f', 1))
                await link.settle()
                link.timer.advance(link.sPo.ackTimeoutMs)
                await link.settle()
                assert.deepStrictEqual(link.closed[link.closed.length - 1], { by: 'server', reason: 'timeout', hard: true })
                assert.deepStrictEqual(await o, { ok: false, v: 'disconnected by server' })
                assert.strictEqual(link.ss.connIds().length, 0)
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(10) 第 4 列
            it('伺服端組裝逾時: 只到一部分之大訊息超過partialTtlMs, 客戶端之呼叫以partial expired落定', async() => {
                let link = createLink({ sync, server: { partialTtlMs: 1000 } })
                link.connect()
                await link.settle()
                link.hook.c2s = (rec) => rec.meta.seq >= 1 //只有首片到達並確認
                let o = out(link.cs.execute('f', bigText(20000)))
                await link.settle()
                link.timer.advance(1000)
                await link.settle()
                assert.deepStrictEqual(await o, { ok: false, v: 'partial expired' })
                assert.ok(link.tr.s.some((t) => t.type === 'partial-expired'))
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(11) 第 12 列
            it('close: 在途以closed落定, 其後之呼叫reject closed, 連線以closed關閉, 不殘留計時器', async() => {
                let link = createLink({ sync })
                onExecute(link, () => {})
                link.connect()
                await link.settle()
                let o = out(link.cs.execute('f', 1))
                await link.settle()
                assert.strictEqual(await link.cs.close(), undefined)
                assert.deepStrictEqual(await o, { ok: false, v: 'closed' })
                assert.deepStrictEqual(await out(link.cs.execute('g', 1)), { ok: false, v: 'closed' })
                assert.deepStrictEqual(await out(link.cs.push(1)), { ok: false, v: 'closed' })
                assert.strictEqual(await link.cs.close(), undefined, '重複close仍resolve')
                assert.ok(link.closed.some((c) => c.by === 'client' && c.reason === 'closed'))
                await link.settle()
                assert.strictEqual(link.ss.connIds().length, 0)
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(7) 第 7 列
            it('並行: 40個execute各自取回自己之結果(不串線), 且全部落定後不殘留計時器', async() => {
                let link = createLink({ sync, server: { maxPendingPerConn: 64 } })
                onExecute(link, (func, input, pm) => {
                    queueMicrotask(() => pm.resolve({ i: input.i, t: input.t.length }))
                })
                link.connect()
                await link.settle()
                let ps = []
                for (let i = 0; i < 40; i++) {
                    ps.push(link.cs.execute('f', { i, t: bigText(i * 700 + 1) }))
                }
                let rs = await Promise.all(ps)
                for (let i = 0; i < 40; i++) {
                    assert.strictEqual(rs[i].i, i)
                    assert.strictEqual(rs[i].t, bigText(i * 700 + 1).length)
                }
                assert.strictEqual(link.timer.pending(), 0)
            })

            if (!sync) {
                //§7.3(7) 第 7 列
                it('並行組裝上限: 同時組裝中之多片訊息超過maxPendingPerConn者回too many pending(非違規, 連線續用), 其餘照常', async() => {
                    let link = createLink({ sync, server: { maxPendingPerConn: 4 } })
                    onExecute(link, (func, input, pm) => pm.resolve(input.i))
                    link.connect()
                    await link.settle()
                    let rs = []
                    for (let i = 0; i < 10; i++) {
                        rs.push(out(link.cs.execute('f', { i, t: bigText(20000) })))
                    }
                    let all = await Promise.all(rs)
                    let ok = all.filter((r) => r.ok)
                    let busy = all.filter((r) => !r.ok)
                    assert.ok(ok.length >= 4 && busy.length >= 1, `ok=${ok.length} busy=${busy.length}`)
                    for (let r of busy) {
                        assert.strictEqual(r.v, 'too many pending')
                    }
                    assert.strictEqual(link.up, true, '拒收非違規, 連線續用')
                    assert.deepStrictEqual(await link.cs.execute('f', { i: 99, t: bigText(20000) }), 99)
                    assert.strictEqual(link.timer.pending(), 0)
                })
            }

            it('永不懸置: 隨機丟片與丟ack、隨機斷線重連之下, 全部呼叫皆落定, 落定值皆屬固定詞彙, 結束後不殘留計時器', async() => {
                let rand = rng(20261215)
                let link = createLink({ sync })
                onExecute(link, (func, input, pm) => {
                    if (func === 'ok') {
                        pm.resolve(input)
                    }
                    else if (func === 'rej') {
                        pm.reject('r')
                    }
                })
                link.connect()
                await link.settle()
                let drop = () => rand() < 0.15
                link.hook.c2s = () => drop()
                link.hook.s2c = () => drop()
                let rs = []
                for (let i = 0; i < 30; i++) {
                    let r = rand()
                    let p
                    if (r < 0.4) {
                        p = link.cs.execute('ok', bigText(Math.floor(rand() * 5000)))
                    }
                    else if (r < 0.6) {
                        p = link.cs.execute('rej', i)
                    }
                    else if (r < 0.8) {
                        p = link.cs.execute('hold', i)
                    }
                    else {
                        p = link.cs.push({ i, s: bigText(Math.floor(rand() * 3000)) })
                    }
                    rs.push(out(p))
                }
                for (let round = 0; round < 8; round++) {
                    await link.settle()
                    link.timer.advance(link.cPo.ackTimeoutMs)
                    await link.settle()
                    if (!link.up) {
                        link.connect()
                    }
                }
                link.hook.c2s = null
                link.hook.s2c = null
                if (!link.up) {
                    link.connect()
                }
                await link.settle()
                link.timer.advance(link.cPo.timeout)
                await link.settle()
                let all = await Promise.all(rs) //任一呼叫懸置時由mocha之逾時判失敗
                assert.strictEqual(all.length, 30)
                for (let r of all) {
                    if (!r.ok) {
                        assert.ok(ERR_CODES.includes(r.v) || r.v === 'r', `落定值不在固定詞彙: ${String(r.v)}`)
                    }
                }
                await link.cs.close()
                link.ss.stopSessions()
                await link.settle()
                assert.strictEqual(link.timer.pending(), 0)
            })

        })

    }

})
