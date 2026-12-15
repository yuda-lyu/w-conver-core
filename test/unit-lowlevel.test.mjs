import assert from 'assert'
import { sendChunks, createAssembler, ACK_CODES } from '../src/WConvercr.mjs'
import createFakeTimer from './tools/fakeTimer.mjs'
import { mkServer, mkClient, createFakeConn, idle } from './tools/fakeConn.mjs'


//低階入口(sendChunks、createAssembler)與會期層對轉接層成員之隔離:
//觀察通知(trace)、emit、release、terminate之拋錯或拒絕不得使落定懸置、計時器殘留、例外外洩或成為unhandled rejection


let leaks = []
let onRej = (e) => leaks.push(['unhandledRejection', e])
let onExc = (e) => leaks.push(['uncaughtException', e])

async function flush() {
    for (let i = 0; i < 4; i++) {
        await idle()
    }
}

function out(p) {
    return p.then((v) => ({ ok: true, v }), (v) => ({ ok: false, v }))
}

const BAD_TRACES = {
    throw: () => {
        throw new Error('bad')
    },
    reject: () => Promise.reject(new Error('bad')),
}


describe('unit-lowlevel', function() {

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

    for (let [name, bad] of Object.entries(BAD_TRACES)) {

        describe(`trace壞: ${name}`, function() {

            it('sendChunks: ack逾時仍以timeout落定, 計時器清除(例外不穿出計時器回呼)', async() => {
                let timer = createFakeTimer()
                let h = sendChunks({ id: 'a1', bytes: new Uint8Array(10), chunkBytes: 16384, window: 1, ackTimeoutMs: 100, emit: () => true, timer, trace: bad })
                timer.advance(100)
                assert.deepStrictEqual(await out(h.promise), { ok: false, v: 'timeout' })
                assert.strictEqual(timer.pending(), 0)
            })

            it('sendChunks: 同步ack全部片段仍resolve(ack與send-chunk之trace皆壞)', async() => {
                let timer = createFakeTimer()
                let h = sendChunks({
                    id: 'a1',
                    bytes: new Uint8Array(40000),
                    chunkBytes: 16384,
                    window: 2,
                    ackTimeoutMs: 100,
                    emit: (meta, chunk, ack) => {
                        ack({ ok: true })
                        return true
                    },
                    timer,
                    trace: bad,
                })
                assert.deepStrictEqual(await out(h.promise), { ok: true, v: { total: 3, bytes: 40000 } })
                assert.strictEqual(timer.pending(), 0)
            })

            it('createAssembler: 組裝逾時仍丟棄並通知onExpire(例外不穿出計時器回呼)', async() => {
                let timer = createFakeTimer()
                let expired = []
                let asm = createAssembler({
                    chunkBytes: 16384,
                    maxMessageBytes: 1048576,
                    maxPendingPerConn: 4,
                    maxPendingBytesPerConn: 1048576,
                    partialTtlMs: 100,
                    timer,
                    onExpire: (k, id) => expired.push([k, id]),
                    trace: bad,
                })
                let c = asm.open('k1')
                assert.deepStrictEqual(c.push({ id: 'm1', seq: 0, total: 2 }, new Uint8Array(16384)), { ok: true, done: false })
                timer.advance(100)
                assert.deepStrictEqual(expired, [['k1', 'm1']])
                assert.strictEqual(c.size(), 0)
                assert.strictEqual(timer.pending(), 0)
            })

            it('createAssembler: 超量拒收仍回傳拒絕碼(over-budget之trace壞)', async() => {
                let timer = createFakeTimer()
                let asm = createAssembler({
                    chunkBytes: 16384,
                    maxMessageBytes: 1048576,
                    maxPendingPerConn: 1,
                    maxPendingBytesPerConn: 1048576,
                    partialTtlMs: 100,
                    timer,
                    trace: bad,
                })
                let c = asm.open('k1')
                //非末片須 ≥ 協定最小片長(G2), 故以16384位元組為首片
                assert.strictEqual(c.push({ id: 'm1', seq: 0, total: 2 }, new Uint8Array(16384)).ok, true)
                assert.deepStrictEqual(c.push({ id: 'm2', seq: 0, total: 2 }, new Uint8Array(16384)), { ok: false, code: 'too many pending', violation: false })
            })
        })
    }

    describe('sendChunks: emit與ack', function() {

        it('emit回傳被拒絕之Promise: 隔離(不成為unhandled rejection), 視為已送出', async() => {
            let timer = createFakeTimer()
            let h = sendChunks({
                id: 'a1',
                bytes: new Uint8Array(10),
                chunkBytes: 16384,
                window: 1,
                ackTimeoutMs: 100,
                emit: (meta, chunk, ack) => {
                    ack({ ok: true })
                    return Promise.reject(new Error('bad'))
                },
                timer,
            })
            assert.deepStrictEqual(await out(h.promise), { ok: true, v: { total: 1, bytes: 10 } })
            await flush()
        })

        it('ack之ok非布林false(含1、"true"、undefined): 一律為畸形ack, 以protocol error落定; 只有ok === false且code屬ACK_CODES者採用其code', async() => {
            assert.ok(ACK_CODES.indexOf('permission denied') >= 0)
            let cases = [
                [{ ok: 1, code: 'permission denied' }, 'protocol error'],
                [{ ok: 'true', code: 'permission denied' }, 'protocol error'],
                [{ ok: undefined, code: 'permission denied' }, 'protocol error'],
                [{ code: 'permission denied' }, 'protocol error'],
                [{ ok: false }, 'protocol error'],
                [{ ok: false, code: 'not in list' }, 'protocol error'],
                [{ ok: false, code: 'permission denied' }, 'permission denied'],
            ]
            for (let [ack, expected] of cases) {
                let timer = createFakeTimer()
                let h = sendChunks({
                    id: 'a1',
                    bytes: new Uint8Array(10),
                    chunkBytes: 16384,
                    window: 1,
                    ackTimeoutMs: 100,
                    emit: (meta, chunk, cb) => {
                        cb(ack)
                        return true
                    },
                    timer,
                })
                assert.deepStrictEqual(await out(h.promise), { ok: false, v: expected }, JSON.stringify(ack))
                assert.strictEqual(timer.pending(), 0)
            }
        })
    })

    describe('會期層對conn成員之隔離', function() {

        it('release回傳被拒絕之Promise(伺服端推送、客戶端push): 隔離, 呼叫照常成功', async() => {
            let rel = () => Promise.reject(new Error('bad'))
            //伺服端
            let m = mkServer()
            let fc = createFakeConn({
                sendChunk: (meta, bytes, ackCb) => {
                    queueMicrotask(() => ackCb({ ok: true }))
                    return { release: rel }
                },
            })
            m.ss.attach(fc.conn, { verified: true })
            assert.deepStrictEqual(await out(m.ss.pushTo('k1', 'x')), { ok: true, v: undefined })
            //客戶端
            let c = mkClient()
            let fcc = createFakeConn({
                sendChunk: (meta, bytes, ackCb) => {
                    queueMicrotask(() => ackCb({ ok: true }))
                    return { release: rel }
                },
            })
            c.cs.onConnect(fcc.conn)
            c.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
            assert.deepStrictEqual(await out(c.cs.push('x')), { ok: true, v: undefined })
            await flush()
        })

        for (let [name, bad] of Object.entries({
            throw: () => {
                throw new Error('bad')
            },
            reject: () => Promise.reject(new Error('bad')),
            asyncThrow: async() => {
                throw new Error('bad')
            },
        })) {

            it(`terminate被呼叫而壞(${name}): 伺服端與客戶端之ack逾時皆確實呼叫terminate, 清理照常完成, 不外洩`, async() => {
                let m = mkServer()
                let fc = createFakeConn({ terminate: bad })
                m.ss.attach(fc.conn, { verified: true })
                let p = out(m.ss.pushTo('k1', 'x'))
                await idle()
                m.timer.advance(m.po.ackTimeoutMs)
                assert.deepStrictEqual(await p, { ok: false, v: 'timeout' })
                await flush()
                assert.deepStrictEqual(fc.terminates, ['timeout'])
                assert.deepStrictEqual(fc.closes, [])
                assert.deepStrictEqual(m.ss.connIds(), [])
                assert.strictEqual(m.timer.pending(), 0)

                let c = mkClient()
                let fcc = createFakeConn({ terminate: bad })
                c.cs.onConnect(fcc.conn)
                c.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
                let q = out(c.cs.execute('f', 1))
                await idle()
                c.timer.advance(c.po.ackTimeoutMs)
                assert.deepStrictEqual(await q, { ok: false, v: 'timeout' })
                await flush()
                assert.deepStrictEqual(fcc.terminates, ['timeout'])
                assert.strictEqual(c.timer.pending(), 0)
            })
        }

        it('terminate為拋錯之取值器: 伺服端ack逾時改以close結束連線, 例外不外洩', async() => {
            let m = mkServer()
            let fc = createFakeConn({ noTerminate: true })
            Object.defineProperty(fc.conn, 'terminate', {
                get() {
                    throw new Error('bad')
                },
            })
            m.ss.attach(fc.conn, { verified: true })
            let p = out(m.ss.pushTo('k1', 'x'))
            await idle()
            m.timer.advance(m.po.ackTimeoutMs)
            assert.deepStrictEqual(await p, { ok: false, v: 'timeout' })
            await flush()
            assert.deepStrictEqual(fc.closes, ['timeout'])
            assert.deepStrictEqual(m.ss.connIds(), [])
            assert.strictEqual(m.timer.pending(), 0)
        })

        it('terminate為拋錯之取值器: 客戶端ack逾時改以close結束連線, 他呼叫仍落定(不被拋錯中斷清理)', async() => {
            let c = mkClient()
            let fc = createFakeConn({ noTerminate: true })
            Object.defineProperty(fc.conn, 'terminate', {
                get() {
                    throw new Error('bad')
                },
            })
            c.cs.onConnect(fc.conn)
            c.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
            let p1 = out(c.cs.execute('f', 1))
            await idle()
            c.timer.advance(c.po.ackTimeoutMs)
            assert.deepStrictEqual(await p1, { ok: false, v: 'timeout' })
            await flush()
            assert.deepStrictEqual(fc.closes, ['timeout'])
            assert.strictEqual(c.timer.pending(), 0)
        })
    })
})
