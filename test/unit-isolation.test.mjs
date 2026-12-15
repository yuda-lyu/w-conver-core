import assert from 'assert'
import { createLink, createFakeConn, mkServer, mkClient, chunksOf, feed, idle, useViolationCheck } from './tools/fakeConn.mjs'
import createFakeTimer from './tools/fakeTimer.mjs'
import dumpAll from './tools/dumpAll.mjs'


//使用端與轉接層之程式(監聽者、verifyConn、getToken、cbProgress、onTrace、funLog、conn成員)拋錯或回傳被拒絕之Promise時:
//不得成為uncaughtException或unhandledRejection, 呼叫仍須落定(永不懸置), 計時器不殘留


let leaks = []
let onRej = (e) => leaks.push(['unhandledRejection', e])
let onExc = (e) => leaks.push(['uncaughtException', e])

function out(p) {
    return p.then((v) => ({ ok: true, v }), (v) => ({ ok: false, v }))
}

function bigText(n) {
    return Array.from({ length: n }, (v, i) => i).join(',')
}

//bads, 各種壞函數: 同步拋錯、回傳被拒絕之Promise(含reject(undefined))、非同步函數拋錯
const BADS = {
    throw: () => {
        throw new Error('bad')
    },
    throwStr: () => {
        throw 'bad' // eslint-disable-line no-throw-literal
    },
    reject: () => Promise.reject(new Error('bad')),
    rejectUndef: () => Promise.reject(undefined),
    asyncThrow: async() => {
        throw new Error('bad')
    },
}

async function flush() {
    for (let i = 0; i < 4; i++) {
        await new Promise((resolve) => setImmediate(resolve))
    }
}

//assertNoTextInSummary, 診斷(funLog收到之{ label, safe, detail }陣列)之標籤與安全摘要不含例外文字'boom-secret';
//細節(detail)為經遮罩之例外, 依設計可含其文字: 以其為正向對照(證明此偵測方式看得到例外文字, 不因序列化吃掉Error之message而恆真)
//(JSON.stringify對Error得{}, 故不用之; 見test/tools/dumpAll.mjs)
function assertNoTextInSummary(logs) {
    let internal = logs.filter((l) => l.label === 'internal error')
    assert.ok(internal.length >= 1, '有internal error診斷')
    assert.strictEqual(dumpAll(internal.map((l) => l.detail)).includes('boom-secret'), true, '正向對照: 細節含例外文字, 偵測方式看得到')
    assert.ok(internal.every((l) => l.detail instanceof Error && l.detail.message === 'boom-secret'), '細節為例外本身(message即boom-secret)')
    assert.strictEqual(dumpAll(logs.map((l) => [l.label, l.safe])).includes('boom-secret'), false, '診斷之標籤與安全摘要不含例外文字')
}


describe('unit-isolation', function() {

    useViolationCheck()

    before(() => {
        process.on('unhandledRejection', onRej)
        process.on('uncaughtException', onExc)
    })

    after(async() => {
        await flush()
        process.off('unhandledRejection', onRej)
        process.off('uncaughtException', onExc)
        assert.deepStrictEqual(leaks, [])
    })

    for (let [name, bad] of Object.entries(BADS)) {

        describe(`壞函數: ${name}`, function() {

            //§7.3(10) 第 17 列
            it('伺服端全部通知事件之監聽者皆壞: 往返照常, 另有一個好監聽者者仍收到', async() => {
                let link = createLink({ sync: true })
                let good = []
                for (let ev of ['error', 'connChange', 'clientPush']) {
                    link.wsrv.on(ev, bad)
                    link.wsrv.on(ev, (...a) => good.push([ev, ...a]))
                }
                link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: true, v: 1 })
                assert.strictEqual(await link.cs.push('p'), undefined)
                assert.ok(good.some((g) => g[0] === 'connChange'))
                assert.ok(good.some((g) => g[0] === 'clientPush' && g[1] === 'p'))
                link.ss.emit('clientPush', 1) //轉接層發之事件亦隔離
                link.ss.emit('error', 'x')
                await flush()
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(11) 第 14 列
            it('客戶端全部通知事件之監聽者皆壞: 往返照常, 伺服端推送照常', async() => {
                let link = createLink({ sync: true })
                let good = []
                for (let ev of ['error', 'connOpen', 'connClose', 'serverPush', 'connReconnect']) {
                    link.wcli.on(ev, bad)
                    link.wcli.on(ev, (...a) => good.push([ev, ...a]))
                }
                link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.execute('f', 2)), { ok: true, v: 2 })
                assert.deepStrictEqual(await link.ss.pushAll('s'), { total: 1, ok: 1, failed: 0 })
                link.cs.emit('connReconnect')
                link.drop()
                link.cs.emit('error', 'x')
                await flush()
                assert.ok(good.some((g) => g[0] === 'connOpen'))
                assert.ok(good.some((g) => g[0] === 'serverPush' && g[1] === 's'))
                assert.ok(good.some((g) => g[0] === 'connClose'))
                assert.strictEqual(link.timer.pending(), 0)
            })

            //§7.3(11) 第 11 列
            it('cbProgress壞: execute與push仍成功, 上傳與下載進度皆持續', async() => {
                let link = createLink({ sync: true })
                link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                let big = bigText(20000)
                assert.deepStrictEqual(await out(link.cs.execute('f', big, bad)), { ok: true, v: big })
                assert.deepStrictEqual(await out(link.cs.push(big, bad)), { ok: true, v: undefined })
                assert.deepStrictEqual(await out(link.ss.pushTo('c1', big, bad)), { ok: true, v: undefined })
                assert.deepStrictEqual(await out(link.ss.pushAll(big, bad)), { ok: true, v: { total: 1, ok: 1, failed: 0 } })
                await flush()
            })

            //§7.3(11) 第 9 列
            it('getToken壞: execute以getToken failed落定, 握手(getAuthorization)亦以同碼reject, 並發error', async() => {
                let link = createLink({ sync: true, client: { getToken: bad } })
                link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
                link.connect() //握手之getAuthorization失敗: 不送hello
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.getAuthorization()), { ok: false, v: 'getToken failed' })
                assert.ok(link.ev.c.some((e) => e[0] === 'error' && e[1] === 'getToken failed'))
                //補送hello使呼叫可進行
                link.sh.onHello({ ...link.cs.hello(), authorization: '' })
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: false, v: 'getToken failed' })
                await flush()
            })

            //§7.3(10) 第 1 列
            it('verifyConn壞: 連線與請求皆以permission denied處置, 不外洩', async() => {
                let link = createLink({ sync: true, server: { verifyConn: bad } })
                link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: false, v: 'permission denied' })
                assert.strictEqual(link.ss.connIds().length, 0)
                assert.deepStrictEqual(await link.ss.checkConn({ apiType: 'execute', authorization: 'x' }), false)
                await flush()
            })

            //§7.3(10) 第 6 列
            it('execute監聽者壞(同步拋錯或回傳之Promise被reject): 該呼叫得handler error', async() => {
                let link = createLink({ sync: true })
                link.wsrv.on('execute', bad)
                link.connect()
                await link.settle()
                assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: false, v: 'handler error' })
                await flush()
            })

            //§7.3(10) 第 3 列
            it('伺服端conn之sendControl、close、terminate壞: 握手與關閉流程不外洩', async() => {
                let { ss, timer } = mkServer()
                let c = createFakeConn({ id: 'bad1', sendControl: bad, close: bad, terminate: bad })
                let h = ss.attach(c.conn, { verified: true })
                await flush()
                assert.strictEqual(c.controls.length, 1, '仍嘗試送出hello')
                //sendControl同步拋錯者: hello確定未送出 → 連線不公告, 以terminate(reason為disconnected)結束(terminate亦壞而被隔離); 回傳被拒絕之Promise者無從同步得知, 視為已送出而照常公告
                let syncBad = name === 'throw' || name === 'throwStr'
                assert.deepStrictEqual(ss.connIds(), syncBad ? [] : ['bad1'])
                assert.deepStrictEqual(c.terminates, syncBad ? ['disconnected'] : [])
                //使其被關閉: 三次違規(已被結束者其後無作用)
                for (let i = 0; i < 3; i++) {
                    h.onChunk({ id: 'x', seq: 0, total: -1 }, new Uint8Array(2), () => {})
                }
                await flush()
                assert.deepStrictEqual(c.closes, syncBad ? [] : ['protocol error'])
                h.onClose()
                assert.strictEqual(timer.pending(), 0)
            })

            //§7.3(10) 第 4 列
            it('伺服端收到之ack函數壞(拋錯或回傳被拒絕之Promise): 不外洩', async() => {
                let { ss } = mkServer()
                let c = createFakeConn({ id: 'bad2' })
                let h = ss.attach(c.conn, { verified: true })
                for (let k of chunksOf({ t: 'req', id: 'a1', func: 'f', input: 1, authorization: '' })) {
                    h.onChunk(k.meta, k.bytes, bad)
                }
                h.onChunk({ id: 'a2', seq: 0, total: 1 }, new Uint8Array(0), bad)
                await flush()
                h.onClose()
            })

            //§7.3(11) 第 3 列
            it('客戶端收到之ack函數壞: 不外洩', async() => {
                let { cs } = mkClient()
                let c = createFakeConn()
                cs.onConnect(c.conn)
                cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1 << 20 })
                feed(cs.onChunk, chunksOf({ t: 'res', id: 'zz', state: 'success', output: 1 }), 16384)
                for (let k of chunksOf({ t: 'push', id: 'p1', mode: 'deliver', data: 1 })) {
                    cs.onChunk(k.meta, k.bytes, bad)
                }
                cs.onChunk({ id: 'p2', seq: 0, total: -1 }, new Uint8Array(2), bad)
                await flush()
                await cs.close()
            })

            //§7.3(8) 第 3 列
            it('客戶端conn.sendChunk壞: 拋錯者呼叫以disconnected落定; 回傳被拒絕之Promise者視為已送出(其拒絕被隔離), 無ack時由ack逾時落定', async() => {
                let { cs, timer, po } = mkClient()
                let c = createFakeConn({ sendChunk: bad })
                cs.onConnect(c.conn)
                cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1 << 20 })
                let o = out(cs.execute('f', 1))
                await flush()
                if (name === 'throw' || name === 'throwStr') {
                    assert.deepStrictEqual(await o, { ok: false, v: 'disconnected' })
                }
                else {
                    timer.advance(po.ackTimeoutMs)
                    assert.deepStrictEqual(await o, { ok: false, v: 'timeout' })
                    assert.deepStrictEqual(c.terminates, ['timeout'])
                }
                await cs.close()
                await flush()
                assert.strictEqual(timer.pending(), 0)
            })

        })

    }

    //§7.3(8) 第 1 列
    it('release壞(拋錯): 外送之其餘流程不受影響, 往返照常', async() => {
        let link = createLink({ sync: true })
        link.connect()
        await link.settle()
        let n = 0
        let wrap = (conn) => {
            let orig = conn.sendChunk
            conn.sendChunk = (meta, bytes, ackCb) => {
                let r = orig(meta, bytes, ackCb)
                n += 1
                return r && {
                    release: () => {
                        throw new Error('bad release')
                    }
                }
            }
        }
        wrap(link.sc)
        wrap(link.cc)
        link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
        assert.deepStrictEqual(await out(link.cs.execute('f', bigText(20000))), { ok: true, v: bigText(20000) })
        assert.ok(n >= 14, `兩端共外送${n}片`)
        await flush()
        assert.strictEqual(link.timer.pending(), 0)
    })

    describe('guard: 內部非預期例外不外洩', function() {

        //組裝逾時計時器(ms為PTTL者)拋錯, 其餘照常; 使組裝器push於首片時內部拋錯(使用端注入之timer拋錯屬非預期例外)
        const PTTL = 7777
        let faultyTimer = () => {
            let ft = createFakeTimer()
            return {
                ...ft,
                setTimeout: (fn, ms) => {
                    if (ms === PTTL) {
                        throw new Error('boom-secret')
                    }
                    return ft.setTimeout(fn, ms)
                },
            }
        }

        it('客戶端: onChunk內部拋錯 → 記診斷internal error(不含例外文字), 以protocol error強制中斷本次連線並發connClose, 不外洩', async() => {
            let logs = []
            let m = mkClient({ timer: faultyTimer(), opt: { partialTtlMs: PTTL, chunkBytes: 16384, funLog: (label, safe, detail) => logs.push({ label, safe, detail }) } })
            let c = createFakeConn({ id: 'c1' })
            m.cs.onConnect(c.conn)
            m.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1 << 20 })
            let acks = []
            assert.doesNotThrow(() => m.cs.onChunk({ id: 'z1', seq: 0, total: 2 }, new Uint8Array(16384), (a) => acks.push(a))) //非末片須 ≥ 協定最小片長(G2)
            await idle()
            assert.strictEqual(logs.filter((l) => l.label === 'internal error').length, 1)
            assertNoTextInSummary(logs)
            assert.deepStrictEqual(c.terminates, ['protocol error'])
            assert.deepStrictEqual(m.ev.filter((e) => e[0] === 'connClose'), [['connClose', 'protocol error']])
        })

        it('伺服端: onChunk內部拋錯 → 記診斷internal error, 以protocol error結束該連線(close), 不外洩', async() => {
            let logs = []
            let s = mkServer({ timer: faultyTimer(), opt: { partialTtlMs: PTTL, chunkBytes: 16384, funLog: (label, safe, detail) => logs.push({ label, safe, detail }) } })
            let c = createFakeConn({ id: 's1' })
            let h = s.ss.attach(c.conn, { verified: true })
            assert.doesNotThrow(() => h.onChunk({ id: 'z1', seq: 0, total: 2 }, new Uint8Array(16384), () => {}))
            await idle()
            assert.strictEqual(logs.filter((l) => l.label === 'internal error').length, 1)
            assertNoTextInSummary(logs)
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.deepStrictEqual(s.ss.connIds(), [])
        })

        //預設出口(未給funLog)為console: logDetail為false時只輸出安全摘要(標籤與摘要), 不含例外文字; logDetail為true時輸出細節(經遮罩之例外), 含之(正向對照)
        for (let side of ['client', 'server']) {
            for (let logDetail of [false, true]) {

                it(`${side}: onChunk內部拋錯之診斷於預設出口(console), logDetail=${logDetail}: ${logDetail ? '輸出細節(含例外文字)' : '只輸出安全摘要(不含例外文字)'}`, async() => {
                    let lines = []
                    let orig = console.error
                    console.error = (...a) => lines.push(a)
                    try {
                        let opt = { partialTtlMs: PTTL, chunkBytes: 16384, funLog: undefined, logDetail }
                        if (side === 'client') {
                            let m = mkClient({ timer: faultyTimer(), opt })
                            m.cs.onConnect(createFakeConn({ id: 'c1' }).conn)
                            m.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1 << 20 })
                            m.cs.onChunk({ id: 'z1', seq: 0, total: 2 }, new Uint8Array(16384), () => {})
                        }
                        else {
                            let s = mkServer({ timer: faultyTimer(), opt })
                            let h = s.ss.attach(createFakeConn({ id: 's1' }).conn, { verified: true })
                            h.onChunk({ id: 'z1', seq: 0, total: 2 }, new Uint8Array(16384), () => {})
                        }
                        await idle()
                    }
                    finally {
                        console.error = orig
                    }
                    let internal = lines.filter((a) => a[0] === 'internal error')
                    assert.strictEqual(internal.length, 1, '診斷有輸出(非空洞斷言)')
                    assert.strictEqual(dumpAll(internal).includes('boom-secret'), logDetail, logDetail ? '細節含例外文字(正向對照: 此偵測方式看得到例外文字)' : '安全摘要不含例外文字')
                })
            }
        }

    })

})
