import assert from 'assert/strict'
import { mkServer, mkClient, mkPo, createFakeConn, chunksOf, feed, idle, useViolationCheck } from './tools/fakeConn.mjs'
import { decodeEnvelope, createServerSession, createClientSession } from '../src/WConvercr.mjs'
import evem from 'wsemi/src/evem.mjs'


//會期層呼叫外部函數(監聽者、trace、conn之成員、ack、signal)時已先改完自身狀態, 呼叫返回後以現行狀態為準:
//外部函數內同步關閉、換連線、再呼叫者, 其結果不被返回後之後續步驟蓋過


const HELLO = { v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 }


//track, 追蹤Promise之落定狀態
function track(p) {
    let st = { state: 'pending', v: undefined }
    p.then((v) => {
        st.state = 'resolved'
        st.v = v
    }, (e) => {
        st.state = 'rejected'
        st.v = e
    })
    return st
}


//evs, 事件紀錄內指定名稱者
function evs(m, name) {
    return m.ev.filter((e) => e[0] === name)
}


//opened, 已連上且已收伺服端hello之客戶端
function opened(o = {}) {
    let m = mkClient(o)
    let fc = createFakeConn(o.conn || {})
    m.cs.onConnect(fc.conn)
    m.cs.onHello(HELLO)
    return { ...m, fc }
}


describe('unit-state', function() {

    useViolationCheck()

    describe('客戶端: 未通報中斷即換連線', function() {

        it('無重入(對照): 發一次connClose, 在途呼叫以disconnected落定, 新連線收hello後可送出', async() => {
            let t = opened()
            let a = track(t.cs.execute('a', 1))
            await idle()
            let fc2 = createFakeConn()
            t.cs.onConnect(fc2.conn)
            await idle()
            assert.deepEqual(a, { state: 'rejected', v: 'disconnected' })
            assert.deepEqual(evs(t, 'connClose'), [['connClose', 'disconnected']])
            t.cs.onHello(HELLO)
            track(t.cs.execute('b', 1))
            await idle()
            assert.equal(fc2.sent.length, 1)
            assert.deepEqual([fc2.closes, fc2.terminates], [[], []])
        })

        it('connClose監聽者內cs.close(): 新連線以closed關閉, 不殘留計時器', async() => {
            let t = opened()
            t.wo.once('connClose', () => t.cs.close())
            let fc2 = createFakeConn()
            t.cs.onConnect(fc2.conn)
            assert.deepEqual(fc2.closes, ['closed'])
            assert.equal(t.timer.pending(), 0)
            assert.deepEqual(evs(t, 'connClose'), [['connClose', 'disconnected'], ['connClose', 'closed']])
        })

        it('connClose監聽者內再onConnect: 以最後連上者為現行連線, 只留其hello計時器', async() => {
            let t = opened()
            let fc2 = createFakeConn()
            let fc3 = createFakeConn()
            t.wo.once('connClose', () => t.cs.onConnect(fc3.conn))
            t.cs.onConnect(fc2.conn)
            assert.equal(t.timer.pending(), 1)
            t.cs.onHello(HELLO)
            assert.equal(t.timer.pending(), 0)
            track(t.cs.execute('b', 1))
            await idle()
            assert.deepEqual([fc2.sent.length, fc3.sent.length], [0, 1])
        })
    })

    describe('客戶端: 本端中斷連線(ack逾時)', function() {

        it('terminate內同步onConnect: 新連線不受影響, connClose恰一次', async() => {
            let fc2 = createFakeConn()
            let t = opened({
                opt: { timeout: 0 },
                conn: {
                    terminate: () => {
                        t.cs.onConnect(fc2.conn)
                        t.cs.onHello(HELLO)
                    }
                }
            })
            let a = track(t.cs.execute('a', 1))
            await idle()
            t.timer.advance(t.po.ackTimeoutMs)
            await idle()
            assert.deepEqual(t.fc.terminates, ['timeout'])
            assert.deepEqual(a, { state: 'rejected', v: 'timeout' })
            assert.deepEqual([fc2.closes, fc2.terminates], [[], []])
            assert.deepEqual(evs(t, 'connClose'), [['connClose', 'timeout']])
            track(t.cs.execute('c', 1))
            await idle()
            assert.equal(fc2.sent.length, 1, '新連線照常送出')
        })

        it('terminate內同步onDisconnect: connClose恰一次, 原因為timeout', async() => {
            let t = opened({ opt: { timeout: 0 }, conn: { terminate: () => t.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' }) } })
            track(t.cs.execute('a', 1))
            await idle()
            t.timer.advance(t.po.ackTimeoutMs)
            await idle()
            assert.deepEqual(evs(t, 'connClose'), [['connClose', 'timeout']])
        })
    })

    describe('客戶端: 逾時與違規之通知內換連線', function() {

        it('hello逾時之trace內同步換連線: 新連線不因前一條之逾時而永久關閉', async() => {
            let m = mkClient({
                extra: {
                    trace: (type) => {
                        if (type === 'hello-timeout') {
                            m.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
                            m.cs.onConnect(fc2.conn)
                        }
                    }
                }
            })
            let fc2 = createFakeConn()
            m.cs.onConnect(createFakeConn().conn)
            m.timer.advance(m.po.ackTimeoutMs)
            assert.deepEqual(evs(m, 'error'), [])
            assert.deepEqual(fc2.closes, [])
            m.cs.onHello(HELLO)
            assert.equal(evs(m, 'connOpen').length, 1)
        })

        it('hello逾時(對照): 無重入者發hello-timeout(欄位為空物件), 以protocol version mismatch永久關閉', () => {
            let tr = []
            let m = mkClient({ extra: { trace: (...a) => tr.push(a) } })
            let fc = createFakeConn()
            m.cs.onConnect(fc.conn)
            m.timer.advance(m.po.ackTimeoutMs)
            assert.deepEqual(tr, [['hello-timeout', {}]])
            assert.deepEqual(evs(m, 'error'), [['error', 'protocol version mismatch']])
            assert.deepEqual(fc.closes, ['protocol version mismatch'])
        })

        //kinds, 客戶端於回ack之後才計違規之各種片: [名稱, 是否先收hello, 片]
        let kinds = [
            ['收hello前之片', false, [{ meta: { id: 'x1', seq: 0, total: 1 }, bytes: new Uint8Array([1]) }]],
            ['畸形之片', true, [{ meta: { id: 'x1', seq: 5, total: 1 }, bytes: new Uint8Array([1]) }]],
            ['封套種類不合', true, chunksOf({ t: 'req', id: 'x1', func: 'f' })],
        ]
        for (let [name, withHello, cks] of kinds) {

            it(`${name}: ack內同步換連線, 該次違規不計入新連線`, async() => {
                let m = mkClient()
                let fc2 = createFakeConn()
                m.cs.onConnect(createFakeConn().conn)
                if (withHello) {
                    m.cs.onHello(HELLO)
                }
                m.cs.onChunk(cks[0].meta, cks[0].bytes, () => {
                    m.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
                    m.cs.onConnect(fc2.conn)
                    m.cs.onHello(HELLO)
                })
                m.cs.onViolation()
                m.cs.onViolation()
                assert.deepEqual(fc2.closes, [], '新連線自身僅2次')
                m.cs.onViolation()
                assert.deepEqual(fc2.closes, ['protocol error'], '第3次才關閉')
            })
        }

        it('回覆之state不合: ack內同步換連線, 該次違規不計入新連線', async() => {
            let t = opened()
            let fc2 = createFakeConn()
            track(t.cs.execute('f', 1))
            await idle()
            let id = decodeEnvelope(t.fc.sent[0].bytes).id
            let [ck] = chunksOf({ t: 'res', id, state: 'x' })
            t.cs.onChunk(ck.meta, ck.bytes, () => {
                t.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
                t.cs.onConnect(fc2.conn)
                t.cs.onHello(HELLO)
            })
            t.cs.onViolation()
            t.cs.onViolation()
            assert.deepEqual(fc2.closes, [])
        })

        it('閒置逾時之trace內同步交付回覆: 呼叫仍以timeout落定, 只送一則cancel', async() => {
            let t = null
            let trace = (type) => {
                if (type === 'execute-timeout') {
                    feed(t.cs.onChunk, { t: 'res', id: decodeEnvelope(t.fc.sent[0].bytes).id, state: 'success', output: 1 })
                }
            }
            t = opened({ opt: { timeout: 1000 }, extra: { trace } })
            let a = track(t.cs.execute('f', 1))
            await idle()
            t.timer.advance(1000)
            await idle()
            assert.deepEqual(a, { state: 'rejected', v: 'timeout' })
            assert.deepEqual(t.fc.sent.map((s) => decodeEnvelope(s.bytes).t), ['req', 'cancel'])
        })
    })

    describe('客戶端: 中止訊號與組裝逾時', function() {

        for (let [name, call] of [['execute', (cs, ropt) => cs.execute('f', 1, null, ropt)], ['push', (cs, ropt) => cs.push(1, null, ropt)]]) {

            it(`${name}: signal之addEventListener拋錯, 以invalid opt.signal落定並發error, 不殘留計時器, 不送出`, async() => {
                let t = opened()
                let { signal } = new AbortController()
                signal.addEventListener = () => {
                    throw new Error('boom')
                }
                let st = track(call(t.cs, { signal }))
                assert.equal(t.timer.pending(), 0)
                await idle()
                assert.deepEqual(st, { state: 'rejected', v: 'invalid opt.signal: must be an AbortSignal' })
                assert.deepEqual(evs(t, 'error'), [['error', 'invalid opt.signal: must be an AbortSignal']])
                assert.equal(t.fc.sent.length, 0)
            })
        }

        for (let [name, act, v] of [
            ['cs.close()', (cs) => cs.close(), 'closed'],
            ['中止', (cs, ac, orig) => {
                orig()
                ac.abort('stop')
            }, 'stop'],
        ]) {

            it(`尚未連線時, signal之addEventListener內同步${name}: 落定且不殘留等待hello之函數`, async() => {
                let m = mkClient()
                let ac = new AbortController()
                let add0 = ac.signal.addEventListener.bind(ac.signal)
                ac.signal.addEventListener = (type, fn, o) => act(m.cs, ac, () => add0(type, fn, o))
                //以Set之add取得等待登記之函數(會期不對外提供其內部登記)
                let kp = []
                let add = Set.prototype.add
                Set.prototype.add = function(x) { // eslint-disable-line no-extend-native
                    if (typeof x === 'function') {
                        kp.push([this, x])
                    }
                    return Reflect.apply(add, this, [x])
                }
                let count = () => kp.filter(([s, x]) => s.has(x)).length
                try {
                    let ctrl = track(m.cs.execute('f', 1)) //對照: 一般之呼叫於連線前確有登記
                    assert.ok(count() > 0, '對照應有登記')
                    if (name === '中止') {
                        assert.equal(ctrl.state === 'rejected', false)
                    }
                    let n0 = count()
                    let st = track(m.cs.execute('f', 1, null, { signal: ac.signal }))
                    await idle()
                    assert.deepEqual(st, { state: 'rejected', v })
                    assert.equal(count(), name === '中止' ? n0 : 0)
                }
                finally {
                    Set.prototype.add = add // eslint-disable-line no-extend-native
                }
            })
        }

        it('signal之addEventListener內同步cs.close(): 以closed落定, 不殘留計時器', async() => {
            let t = opened()
            let { signal } = new AbortController()
            signal.addEventListener = () => t.cs.close()
            let st = track(t.cs.execute('f', 1, null, { signal }))
            assert.equal(t.timer.pending(), 0)
            await idle()
            assert.deepEqual(st, { state: 'rejected', v: 'closed' })
            assert.equal(t.fc.sent.length, 0)
        })

        it('伺服端片段組裝逾時: 其id為進行中之push者不受影響(push只由自身之ack或伺服端之通知落定)', async() => {
            let t = opened({ opt: { timeout: 0, partialTtlMs: 1000 } })
            let st = track(t.cs.push('x'))
            await idle()
            let { id } = decodeEnvelope(t.fc.sent[0].bytes)
            t.cs.onChunk({ id, seq: 0, total: 2 }, new Uint8Array(16384), () => {})
            t.timer.advance(1000)
            await idle()
            assert.equal(t.tr.filter((x) => x.type === 'partial-expired').length, 1)
            assert.equal(st.state, 'pending')
            t.fc.sent[0].ackCb({ ok: true })
            await idle()
            assert.equal(st.state, 'resolved')
        })
    })

    describe('伺服端: 送伺服端hello期間同步結束', function() {

        for (let how of ['stopSessions', 'onClose']) {

            it(`未驗證模式, 送hello時同步${how}: 不發connChange, connIds不含該連線, 不殘留計時器`, async() => {
                let m = mkServer()
                let h = null
                let fc = createFakeConn({ sendControl: () => (how === 'onClose' ? h.onClose() : m.ss.stopSessions()) })
                h = m.ss.attach(fc.conn)
                h.onHello({ v: 2, authorization: '' })
                await idle()
                assert.equal(fc.controls.length, 1)
                assert.deepEqual(evs(m, 'connChange'), [])
                assert.deepEqual(m.ss.connIds(), [])
                assert.equal(m.timer.pending(), 0)
            })
        }

        it('已驗證模式, 送hello時同步stopSessions: 不發connChange', () => {
            let m = mkServer()
            let fc = createFakeConn({ sendControl: () => m.ss.stopSessions() })
            m.ss.attach(fc.conn, { verified: true })
            assert.deepEqual(evs(m, 'connChange'), [])
            assert.deepEqual(m.ss.connIds(), [])
        })

        it('送hello時同步onClose後拋錯: 不重複關閉', async() => {
            let m = mkServer()
            let h = null
            let fc = createFakeConn({
                sendControl: () => {
                    h.onClose()
                    throw new Error('boom')
                }
            })
            h = m.ss.attach(fc.conn)
            h.onHello({ v: 2, authorization: '' })
            await idle()
            assert.deepEqual([fc.closes, fc.terminates], [[], []])
        })

        it('送hello時他連線同步結束: 其公告不含本連線(hello尚未送出); 本連線其後送出失敗者始終未列入, 最後公告之清單即現況', () => {
            let m = mkServer()
            let h1 = m.ss.attach(createFakeConn({ id: 'k1' }).conn, { verified: true })
            m.ss.attach(createFakeConn({
                id: 'k2',
                sendControl: () => {
                    h1.onClose()
                    throw new Error('boom')
                }
            }).conn, { verified: true })
            assert.deepEqual(evs(m, 'connChange'), [['connChange', ['k1']], ['connChange', []], ['connChange', []]])
            assert.deepEqual(m.ss.connIds(), [])
        })

        it('送hello時他連線同步結束: 本連線其後送出成功者由其自己之公告列入', async() => {
            for (let verified of [true, false]) {
                let m = mkServer()
                let h1 = m.ss.attach(createFakeConn({ id: 'k1' }).conn, { verified: true })
                let h2 = m.ss.attach(createFakeConn({ id: 'k2', sendControl: () => h1.onClose() }).conn, { verified })
                if (!verified) {
                    h2.onHello({ v: 2, authorization: '' })
                    await idle()
                }
                assert.deepEqual(evs(m, 'connChange'), [['connChange', ['k1']], ['connChange', []], ['connChange', ['k2']]])
                assert.deepEqual(m.ss.connIds(), ['k2'])
                h2.onClose()
                assert.deepEqual(evs(m, 'connChange').slice(3), [['connChange', []]])
            }
        })

        it('送hello時他連線同步加入: 其公告只含hello已送出者(依連線加入順序), 本連線由其自己之公告列入', () => {
            let m = mkServer()
            let during = null
            m.ss.attach(createFakeConn({ id: 'k1' }).conn, { verified: true })
            m.ss.attach(createFakeConn({
                id: 'k2',
                sendControl: () => {
                    m.ss.attach(createFakeConn({ id: 'k3' }).conn, { verified: true })
                    during = m.ss.connIds()
                }
            }).conn, { verified: true })
            assert.deepEqual(evs(m, 'connChange'), [['connChange', ['k1']], ['connChange', ['k1', 'k3']], ['connChange', ['k1', 'k2', 'k3']]])
            assert.deepEqual(during, ['k1', 'k2', 'k3']) //connIds為可收送資料片者, 送hello之期間即含該連線
            assert.deepEqual(m.ss.connIds(), ['k1', 'k2', 'k3'])
        })

        it('對照: 送hello時connIds已含該連線; 公告後結束者發connChange各一次', () => {
            let m = mkServer()
            let during = null
            let fc = createFakeConn({
                sendControl: () => {
                    during = m.ss.connIds()
                }
            })
            let h = m.ss.attach(fc.conn, { verified: true })
            assert.deepEqual(during, ['k1'])
            h.onClose()
            assert.deepEqual(evs(m, 'connChange'), [['connChange', ['k1']], ['connChange', []]])
        })

        it('hello送出之回傳值之catch為拋錯之取值器: 不視為送出失敗, 照常公告', () => {
            let m = mkServer()
            let fc = createFakeConn({
                sendControl: () => ({
                    get catch() {
                        throw new Error('boom')
                    }
                })
            })
            m.ss.attach(fc.conn, { verified: true })
            assert.deepEqual(evs(m, 'connChange'), [['connChange', ['k1']]])
            assert.deepEqual([fc.closes, fc.terminates], [[], []])
        })
    })

    describe('伺服端: 通知期間連線已結束者不再關閉', function() {

        //fires, 伺服端先發error再結束連線之入口: [名稱, 是否已驗證, 觸發]
        let fires = [
            ['hello逾時', false, (h, m) => m.timer.advance(m.po.ackTimeoutMs)],
            ['版本不合', false, (h) => h.onHello({ v: 1 })],
            ['收hello前之片', false, (h) => feed(h.onChunk, { t: 'req', id: 'r1', func: 'f' })],
            ['3次協定違規', true, (h) => {
                h.onViolation()
                h.onViolation()
                h.onViolation()
            }],
        ]
        for (let [name, verified, fire] of fires) {

            it(`${name}: error監聽者內同步onClose, 不再呼叫conn.close與terminate`, () => {
                let m = mkServer()
                let fc = createFakeConn()
                let h = m.ss.attach(fc.conn, { verified })
                m.wo.on('error', () => h.onClose())
                fire(h, m)
                assert.equal(evs(m, 'error').length, 1)
                assert.deepEqual([fc.closes, fc.terminates], [[], []])
            })
        }

        it('hello逾時之trace內同步onClose: 不發error', () => {
            let h = null
            let m = mkServer({
                extra: {
                    trace: (type) => {
                        if (type === 'hello-timeout') {
                            h.onClose()
                        }
                    }
                }
            })
            h = m.ss.attach(createFakeConn().conn)
            m.timer.advance(m.po.ackTimeoutMs)
            assert.deepEqual(evs(m, 'error'), [])
        })

        it('收hello前之片: 拒收之ack內同步onClose, 不發error', () => {
            let m = mkServer()
            let fc = createFakeConn()
            let h = m.ss.attach(fc.conn)
            h.onChunk({ id: 'x1', seq: 0, total: 1 }, new Uint8Array([1]), () => h.onClose())
            assert.deepEqual(evs(m, 'error'), [])
            assert.deepEqual(fc.closes, [])
        })
    })

    describe('伺服端: 外送落定即自登記簿移除', function() {

        it('pushTo同步獲ack: 隨即再推送不得server busy', async() => {
            let m = mkServer({ opt: { maxInflightPerConn: 1 } })
            let fc = createFakeConn({ sendChunk: (meta, bytes, ack) => ack({ ok: true }) })
            m.ss.attach(fc.conn, { verified: true })
            let a = track(m.ss.pushTo('k1', 1))
            let b = track(m.ss.pushTo('k1', 2))
            await idle()
            assert.deepEqual([a.state, b.state], ['resolved', 'resolved'])
        })

        it('回覆獲ack: 同步再來一則請求不得too many pending', async() => {
            let m = mkServer({ opt: { maxInflightPerConn: 1 } })
            let fc = createFakeConn()
            let h = m.ss.attach(fc.conn, { verified: true })
            m.wo.on('execute', (func, input, pm) => pm.resolve(input))
            feed(h.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1 })
            await idle()
            fc.sent[0].ackCb({ ok: true })
            let acks = feed(h.onChunk, { t: 'req', id: 'r2', func: 'f', input: 2 })
            await idle()
            assert.deepEqual(acks, [{ ok: true }])
        })

        it('傳送中之回覆於同一流程內收兩次cancel: reply-dropped恰一次, 兩次皆回ok', async() => {
            let m = mkServer()
            let fc = createFakeConn()
            let h = m.ss.attach(fc.conn, { verified: true })
            m.wo.on('execute', (func, input, pm) => pm.resolve(input))
            feed(h.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1 })
            await idle()
            assert.equal(fc.sent.length, 1)
            let acks = [...feed(h.onChunk, { t: 'cancel', id: 'r1' }), ...feed(h.onChunk, { t: 'cancel', id: 'r1' })]
            assert.deepEqual(acks, [{ ok: true }, { ok: true }])
            assert.deepEqual(m.tr.filter((x) => x.type === 'reply-dropped').map((x) => x.id), ['r1'])
            assert.equal(m.timer.pending(), 0)
        })
    })

    describe('伺服端: conn.sendChunk之回傳值', function() {

        it('回傳被拒絕之Promise而其release之取值器拋錯: 隔離, 不成為未處理之rejection, 獲ack後照常完成', async() => {
            let rej = []
            let onRej = (e) => rej.push(e)
            process.on('unhandledRejection', onRej)
            try {
                let m = mkServer()
                let fc = createFakeConn({
                    sendChunk: () => Object.defineProperty(Promise.reject(new Error('sent')), 'release', {
                        get: () => {
                            throw new Error('boom')
                        }
                    })
                })
                m.ss.attach(fc.conn, { verified: true })
                let st = track(m.ss.pushTo('k1', 1))
                await idle()
                fc.sent[0].ackCb({ ok: true })
                await idle()
                await idle()
                assert.equal(st.state, 'resolved')
                assert.deepEqual(rej, [])
            }
            finally {
                process.off('unhandledRejection', onRej)
            }
        })
    })

    describe('給了而讀取拋錯之輸入', function() {

        //bad, 一鍵之取值器拋錯
        function bad(o, k) {
            return Object.defineProperty({ ...o }, k, {
                enumerable: true,
                get: () => {
                    throw new Error('boom')
                }
            })
        }

        it('attach之opt.verified: 同步拋錯invalid opt.verified, 不登錄該連線', () => {
            let m = mkServer()
            let fc = createFakeConn()
            assert.throws(() => m.ss.attach(fc.conn, bad({}, 'verified')), { message: 'invalid opt.verified: must be a boolean' })
            assert.equal(m.timer.pending(), 0)
            assert.equal(fc.controls.length, 0)
        })

        for (let k of ['v', 'authorization', 'chunkBytes']) {

            it(`客戶端hello之${k}: 視為畸形, 以protocol version mismatch結束連線, 不呼叫verifyConn`, async() => {
                let n = 0
                let m = mkServer({
                    opt: {
                        verifyConn: () => {
                            n += 1
                            return true
                        }
                    }
                })
                let fc = createFakeConn()
                let h = m.ss.attach(fc.conn)
                h.onHello(bad({ v: 2, authorization: 'Bearer tk', chunkBytes: 16384 }, k))
                await idle()
                assert.deepEqual(fc.closes, ['protocol version mismatch'])
                assert.equal(n, 0)
                assert.deepEqual(m.ss.connIds(), [])
            })
        }

        for (let [side, create] of [['server', createServerSession], ['client', createClientSession]]) {
            for (let [k, msg] of [['diag', 'must be a function'], ['trace', 'must be a function'], ['timer', 'must have setTimeout and clearTimeout functions']]) {

                it(`${side}會期之o.${k}: 同步拋錯invalid o.${k}`, () => {
                    assert.throws(() => create(bad({ po: mkPo(side, { funLog: () => {} }), wo: evem() }, k)), { message: `invalid o.${k}: ${msg}` })
                })
            }
        }
    })
})
