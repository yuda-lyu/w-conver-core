import assert from 'assert'
import { mkServer, mkClient, createFakeConn, chunksOf, feed, idle, useViolationCheck } from './tools/fakeConn.mjs'
import { decodeEnvelope } from '../src/WConvercr.mjs'
import createFakeTimer from './tools/fakeTimer.mjs'


//轉接層回呼(conn.sendChunk、ack)可同步重入會期層: 重入結束連線、交付cancel或回覆時,
//落定之結果須與呼叫者已觀察到者一致, 且關閉後不殘留計時器、不派發已取消之請求


function out(p) {
    return p.then((v) => ({ ok: true, v }), (v) => ({ ok: false, v }))
}

//readyClient, 已連上且已收伺服端hello之客戶端; hook(cs, meta, bytes, ackCb, rec)為conn.sendChunk之注入行為(回傳值即conn之回傳值, 未給回true)
function readyClient(hook, opt) {
    let m = mkClient({ opt })
    let fc = createFakeConn({ sendChunk: (meta, bytes, ackCb, r) => (hook ? hook(m.cs, meta, bytes, ackCb, r) : true) })
    m.cs.onConnect(fc.conn)
    m.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
    return { ...m, fc }
}


describe('unit-reentry', function() {

    useViolationCheck()

    describe('伺服端: sendChunk內同步結束連線', function() {

        for (let how of ['stopSessions', 'onClose']) {

            it(`推送單片且無ack: sendChunk內${how} → 以disconnected落定, 不殘留ack計時器`, async() => {
                let { ss, timer } = mkServer()
                let hnd = null
                let fc = createFakeConn({
                    sendChunk: () => {
                        if (how === 'stopSessions') {
                            ss.stopSessions()
                        }
                        else {
                            hnd.onClose()
                        }
                        return true
                    },
                })
                hnd = ss.attach(fc.conn, { verified: true })
                let settled = null
                ss.pushTo('k1', 'x').then((v) => {
                    settled = { ok: true, v }
                }, (v) => {
                    settled = { ok: false, v }
                })
                await idle()
                assert.strictEqual(fc.sent.length, 1)
                assert.deepStrictEqual(settled, { ok: false, v: 'disconnected' })
                assert.strictEqual(timer.pending(), 0)
            })

            it(`回覆單片且無ack: sendChunk內${how} → 不殘留ack計時器`, async() => {
                let { ss, wo, timer } = mkServer()
                wo.on('execute', (func, input, pm) => pm.resolve(input))
                let hnd = null
                let fc = createFakeConn({
                    sendChunk: () => {
                        if (how === 'stopSessions') {
                            ss.stopSessions()
                        }
                        else {
                            hnd.onClose()
                        }
                        return true
                    },
                })
                hnd = ss.attach(fc.conn, { verified: true })
                let acks = feed(hnd.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: '' })
                await idle()
                assert.deepStrictEqual(acks, [{ ok: true }])
                assert.strictEqual(fc.sent.length, 1) //回覆已嘗試送出
                assert.strictEqual(timer.pending(), 0)
            })
        }
    })

    describe('伺服端: req之ack內同步重入', function() {

        it('ack內同步交付同一請求之cancel: 不派發, 占位釋放(後續請求不被擋)', async() => {
            let { ss, wo } = mkServer({ opt: { maxInflightPerConn: 1 } })
            let ran = []
            wo.on('execute', (func) => {
                ran.push(func) //不落定pm
            })
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn, { verified: true })
            let [rq] = chunksOf({ t: 'req', id: 'r1', func: 'a', input: 1, authorization: '' })
            let [cc] = chunksOf({ t: 'cancel', id: 'r1' }, 16384, 'c1')
            let acks = []
            let inner = []
            hnd.onChunk(rq.meta, rq.bytes, (r) => {
                acks.push(r)
                hnd.onChunk(cc.meta, cc.bytes, (r2) => inner.push(r2))
            })
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.deepStrictEqual(inner, [{ ok: true }])
            assert.deepStrictEqual(ran, [])
            let acks2 = feed(hnd.onChunk, { t: 'req', id: 'r2', func: 'b', input: 2, authorization: '' })
            await idle()
            assert.deepStrictEqual(acks2, [{ ok: true }])
            assert.deepStrictEqual(ran, ['b'])
        })

        it('ack內同步結束連線: 不派發', async() => {
            let { ss, wo, timer } = mkServer()
            let ran = []
            wo.on('execute', (func) => {
                ran.push(func)
            })
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn, { verified: true })
            let [rq] = chunksOf({ t: 'req', id: 'r1', func: 'a', input: 1, authorization: '' })
            let acks = []
            hnd.onChunk(rq.meta, rq.bytes, (r) => {
                acks.push(r)
                hnd.onClose()
            })
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.deepStrictEqual(ran, [])
            assert.strictEqual(timer.pending(), 0)
        })
    })

    describe('伺服端: 驗證結果晚於連線結束或停止(trace verify-late)', function() {

        it('握手驗證: 驗證中連線結束 → 結果丟棄(不送hello、不發connChange)', async() => {
            let gates = []
            let { ss, ev, tr } = mkServer({ opt: { verifyConn: () => new Promise((resolve) => gates.push(resolve)) } })
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn)
            hnd.onHello({ v: 2, authorization: 'Bearer x', chunkBytes: 16384 })
            await idle()
            assert.strictEqual(gates.length, 1)
            hnd.onClose()
            gates[0](true)
            await idle()
            assert.ok(tr.some((x) => x.type === 'verify-late'))
            assert.deepStrictEqual(fc.controls, [])
            assert.strictEqual(ev.filter((e) => e[0] === 'connChange').length, 0)
        })

        it('握手驗證: 驗證中stopSessions → 結果丟棄', async() => {
            let gates = []
            let { ss, ev, tr } = mkServer({ opt: { verifyConn: () => new Promise((resolve) => gates.push(resolve)) } })
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn)
            hnd.onHello({ v: 2, authorization: 'Bearer x', chunkBytes: 16384 })
            await idle()
            ss.stopSessions()
            gates[0](true)
            await idle()
            assert.ok(tr.some((x) => x.type === 'verify-late'))
            assert.deepStrictEqual(fc.controls, [])
            assert.strictEqual(ev.filter((e) => e[0] === 'connChange').length, 0)
        })

        it('逐則驗證: 驗證中連線結束 → 不回ack、不派發', async() => {
            let gates = []
            let { ss, wo, tr } = mkServer({ opt: { verifyConn: () => new Promise((resolve) => gates.push(resolve)) } })
            let ran = 0
            wo.on('execute', () => {
                ran += 1
            })
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn, { verified: true })
            let acks = feed(hnd.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: 'Bearer x' })
            await idle()
            assert.strictEqual(gates.length, 1)
            hnd.onClose()
            gates[0](true)
            await idle()
            assert.ok(tr.some((x) => x.type === 'verify-late'))
            assert.deepStrictEqual(acks, [])
            assert.strictEqual(ran, 0)
        })

        it('驗證結果及時抵達: 不發verify-late', async() => {
            let { ss, tr } = mkServer({ opt: { verifyConn: () => true } })
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn)
            hnd.onHello({ v: 2, authorization: 'Bearer x', chunkBytes: 16384 })
            await idle()
            assert.strictEqual(fc.controls.length, 1)
            assert.strictEqual(tr.filter((x) => x.type === 'verify-late').length, 0)
        })
    })

    describe('伺服端: 握手與外送之邊界', function() {

        it('握手逾時: 以terminate結束連線(無terminate者以close), reason為protocol error', async() => {
            for (let noTerminate of [false, true]) {
                let { ss, timer, po, ev } = mkServer()
                let fc = createFakeConn({ noTerminate })
                ss.attach(fc.conn)
                timer.advance(po.ackTimeoutMs)
                assert.deepStrictEqual(noTerminate ? fc.closes : fc.terminates, ['protocol error'])
                assert.deepStrictEqual(noTerminate ? fc.terminates : fc.closes, [])
                assert.deepStrictEqual(ev.filter((e) => e[0] === 'error'), [['error', 'protocol error']])
                assert.strictEqual(timer.pending(), 0)
            }
        })

        it('hello送出同步失敗: 不公告該連線(無connChange、connIds不含), 以terminate結束', async() => {
            let { ss, ev } = mkServer()
            let fc = createFakeConn({
                sendControl: () => {
                    throw new Error('bad')
                },
            })
            ss.attach(fc.conn, { verified: true })
            await idle()
            assert.deepStrictEqual(ss.connIds(), [])
            assert.strictEqual(ev.filter((e) => e[0] === 'connChange').length, 0)
            assert.deepStrictEqual(fc.terminates, ['disconnected'])
        })

        it('hello送出回傳被拒絕之Promise: 隔離, 連線照常公告(送出結果無從同步得知)', async() => {
            let { ss, ev } = mkServer()
            let fc = createFakeConn({ sendControl: () => Promise.reject(new Error('bad')) })
            ss.attach(fc.conn, { verified: true })
            await idle()
            assert.deepStrictEqual(ss.connIds(), ['k1'])
            assert.strictEqual(ev.filter((e) => e[0] === 'connChange').length, 1)
        })

        it('外送上限涵蓋回覆與推送: 推送占位時回覆照送(回覆數已受inflight上限約束), 其間再推送reject server busy', async() => {
            let { ss, wo } = mkServer({ opt: { maxInflightPerConn: 1 } })
            wo.on('execute', (func, input, pm) => pm.resolve(input))
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn, { verified: true })
            let p1 = out(ss.pushTo('k1', 'a')) //不ack: 占一個外送名額
            await idle()
            assert.strictEqual(fc.sent.length, 1)
            let acks = feed(hnd.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: '' })
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.strictEqual(fc.sent.length, 2) //回覆未被外送上限擋下
            assert.deepStrictEqual(await out(ss.pushTo('k1', 'b')), { ok: false, v: 'server busy' })
            hnd.onClose()
            assert.deepStrictEqual(await p1, { ok: false, v: 'disconnected' })
        })

        it('meta之id取值器每次回不同值: 組裝與關聯用同一份快照, 不誤判違規', async() => {
            let { ss, wo, tr } = mkServer()
            wo.on('execute', (func, input, pm) => pm.resolve(input))
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn, { verified: true })
            let [rq] = chunksOf({ t: 'req', id: 'a1', func: 'f', input: 1, authorization: '' })
            let n = 0
            let meta = {
                get id() {
                    n += 1
                    return n === 1 ? 'a1' : 'b2'
                },
                seq: rq.meta.seq,
                total: rq.meta.total,
            }
            let acks = []
            hnd.onChunk(meta, rq.bytes, (r) => acks.push(r))
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.strictEqual(tr.filter((x) => x.type === 'protocol-violation').length, 0)
        })
    })

    describe('客戶端: sendChunk內同步落定與重入', function() {

        it('sendChunk內cs.close(): 呼叫以closed落定, 不殘留ack計時器', async() => {
            let t = readyClient((cs) => {
                cs.close()
                return true
            })
            let p = out(t.cs.execute('f', 1))
            await idle()
            assert.strictEqual(t.fc.sent.length, 1)
            assert.deepStrictEqual(await p, { ok: false, v: 'closed' })
            assert.strictEqual(t.timer.pending(), 0)
        })

        it('signal中止: 送cancel時同步交付之成功回覆不得蓋過中止(以signal.reason落定)', async() => {
            let t = readyClient((cs, meta, bytes, ackCb, r) => {
                if (r.sent.length === 2) {
                    let id = decodeEnvelope(r.sent[0].bytes).id
                    feed(cs.onChunk, { t: 'res', id, state: 'success', output: 'late' })
                }
                return true
            })
            let ac = new AbortController()
            let p = out(t.cs.execute('f', 1, null, { signal: ac.signal }))
            await idle()
            assert.strictEqual(t.fc.sent.length, 1)
            ac.abort('stop')
            assert.deepStrictEqual(await p, { ok: false, v: 'stop' })
            assert.strictEqual(t.fc.sent.length, 2) //cancel照送
        })

        it('閒置逾時: 送cancel時同步交付之成功回覆不得蓋過逾時(以timeout落定)', async() => {
            let t = readyClient((cs, meta, bytes, ackCb, r) => {
                if (r.sent.length === 2) {
                    let id = decodeEnvelope(r.sent[0].bytes).id
                    feed(cs.onChunk, { t: 'res', id, state: 'success', output: 'late' })
                }
                return true
            }, { timeout: 1000 })
            let p = out(t.cs.execute('f', 1))
            await idle()
            assert.strictEqual(t.fc.sent.length, 1)
            t.timer.advance(1000)
            assert.deepStrictEqual(await p, { ok: false, v: 'timeout' })
            assert.strictEqual(t.fc.sent.length, 2)
        })

        for (let how of ['close', 'onDisconnect']) {

            it(`cancel已送出而未ack即${how}: cancel之ack計時器隨連線清除`, async() => {
                let t = readyClient()
                let ac = new AbortController()
                let p = out(t.cs.execute('f', 1, null, { signal: ac.signal }))
                await idle()
                ac.abort('stop')
                assert.deepStrictEqual(await p, { ok: false, v: 'stop' })
                assert.strictEqual(t.fc.sent.length, 2)
                assert.ok(t.timer.pending() > 0) //cancel之ack計時器尚在
                if (how === 'close') {
                    await t.cs.close()
                }
                else {
                    t.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
                }
                assert.strictEqual(t.timer.pending(), 0)
            })
        }

        it('cancel之ack逾時: 中斷該連線(terminate), 呼叫端早已落定', async() => {
            let t = readyClient()
            let ac = new AbortController()
            let p = out(t.cs.execute('f', 1, null, { signal: ac.signal }))
            await idle()
            ac.abort('stop')
            await p
            t.timer.advance(t.po.ackTimeoutMs)
            await idle()
            assert.deepStrictEqual(t.fc.terminates, ['timeout'])
            assert.strictEqual(t.timer.pending(), 0)
        })

        it('error監聽者於onDenied內同步cs.close(): 終態原因仍為permission denied(排隊中與其後之呼叫皆是)', async() => {
            let m = mkClient()
            m.wo.on('error', () => {
                m.cs.close()
            })
            let waiting = out(m.cs.execute('f', 1)) //等候hello
            m.cs.onConnect(createFakeConn().conn)
            m.cs.onDenied()
            assert.deepStrictEqual(await waiting, { ok: false, v: 'permission denied' })
            assert.deepStrictEqual(await out(m.cs.execute('g', 2)), { ok: false, v: 'permission denied' })
        })

        it('error監聽者於版本不合時同步cs.close(): 終態原因仍為protocol version mismatch', async() => {
            let m = mkClient()
            m.wo.on('error', () => {
                m.cs.close()
            })
            let waiting = out(m.cs.execute('f', 1))
            m.cs.onConnect(createFakeConn().conn)
            m.cs.onHello({ v: 1, chunkBytes: 16384, maxMessageBytes: 1048576 })
            assert.deepStrictEqual(await waiting, { ok: false, v: 'protocol version mismatch' })
        })

        it('payload之byteLength為拋錯之取值器: 下載進度取已驗證長度, 呼叫照常完成', async() => {
            let t = readyClient()
            let progs = []
            let p = out(t.cs.execute('f', 1, (x) => progs.push(x)))
            await idle()
            let id = decodeEnvelope(t.fc.sent[0].bytes).id
            let [c] = chunksOf({ t: 'res', id, state: 'success', output: 'ok' })
            let u8 = new Uint8Array(c.bytes)
            Object.defineProperty(u8, 'byteLength', {
                get() {
                    throw new Error('bad')
                },
            })
            let acks = []
            t.cs.onChunk(c.meta, u8, (r) => acks.push(r))
            assert.deepStrictEqual(await p, { ok: true, v: 'ok' })
            assert.deepStrictEqual(acks, [{ ok: true }])
            let down = progs.filter((x) => x.m === 'download')
            assert.ok(down.length > 0)
            assert.strictEqual(down[down.length - 1].p, c.bytes.length)
        })

        it('payload之length於組裝器驗證後才改值(偽造存取器): 該片不計入下載進度(不虛增), 呼叫照常完成', async() => {
            let t = readyClient()
            let progs = []
            let p = out(t.cs.execute('f', 1, (x) => progs.push(x)))
            await idle()
            let id = decodeEnvelope(t.fc.sent[0].bytes).id
            let [c] = chunksOf({ t: 'res', id, state: 'success', output: 'ok' })
            let u8 = new Uint8Array(c.bytes)
            let reads = 0
            Object.defineProperty(u8, 'length', {
                get() {
                    reads++
                    return reads === 1 ? c.bytes.length : c.bytes.length + 5 //第一次讀(組裝器驗證)為真值, 其後與內部長度不一致
                },
            })
            let acks = []
            t.cs.onChunk(c.meta, u8, (r) => acks.push(r))
            assert.deepStrictEqual(await p, { ok: true, v: 'ok' })
            assert.deepStrictEqual(acks, [{ ok: true }])
            let down = progs.filter((x) => x.m === 'download')
            assert.ok(down.length > 0)
            assert.strictEqual(down[down.length - 1].p, 0) //不可信之長度不計(不得以回報值或補1之類虛增)
        })
    })

    describe('客戶端: 連線結束後之遲到事件', function() {

        for (let how of ['onDisconnect', 'close']) {

            it(`${how}後之遲到片: 靜默丟棄(不回ack、不計違規、不發error), 3次亦不關閉會期`, async() => {
                let t = readyClient()
                if (how === 'close') {
                    await t.cs.close()
                }
                else {
                    t.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
                }
                let acks = []
                for (let i = 0; i < 3; i++) {
                    t.cs.onChunk({ id: 'a1', seq: 0, total: 1 }, new Uint8Array([1]), (r) => acks.push(r))
                }
                assert.deepStrictEqual(acks, [])
                assert.strictEqual(t.tr.filter((x) => x.type === 'protocol-violation').length, 0)
                assert.strictEqual(t.ev.filter((e) => e[0] === 'error').length, 0)
                if (how === 'onDisconnect') {
                    //會期未被關閉: 新連線可連上並完成呼叫
                    let fc2 = createFakeConn()
                    t.cs.onConnect(fc2.conn)
                    t.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
                    let p = out(t.cs.push('x'))
                    await idle()
                    fc2.sent[0].ackCb({ ok: true })
                    assert.deepStrictEqual(await p, { ok: true, v: undefined })
                }
            })
        }

        it('已連線而未收hello之片: 仍回protocol error並計違規(3次永久關閉)', async() => {
            let m = mkClient()
            let fc = createFakeConn()
            m.cs.onConnect(fc.conn)
            let acks = []
            for (let i = 0; i < 3; i++) {
                m.cs.onChunk({ id: 'a1', seq: 0, total: 1 }, new Uint8Array([1]), (r) => acks.push(r))
            }
            assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }, { ok: false, code: 'protocol error' }, { ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(fc.closes, ['protocol error'])
        })

        it('契約: 核心不辨識事件來源, 重連後舊連線之遲到onDisconnect會中斷新連線(轉接層須丟棄舊連線之事件)', async() => {
            let m = mkClient()
            let fcA = createFakeConn()
            m.cs.onConnect(fcA.conn)
            m.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
            m.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
            let fcB = createFakeConn()
            m.cs.onConnect(fcB.conn)
            m.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
            let n0 = m.ev.filter((e) => e[0] === 'connClose').length
            m.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' }) //舊連線A之遲到通知
            assert.strictEqual(m.ev.filter((e) => e[0] === 'connClose').length, n0 + 1) //B被視為中斷
            //B之後續片因已無連線而被丟棄
            let acks = []
            m.cs.onChunk({ id: 'a1', seq: 0, total: 1 }, new Uint8Array([1]), (r) => acks.push(r))
            assert.deepStrictEqual(acks, [])
        })
    })

    //修正輪(cr1007c)F3、F4: 永久關閉之收尾與「已永久關閉」之防護
    //§7.3(11) 第 5 列, §7.3(11) 第 6 列, §7.3(11) 第 8 列
    describe('客戶端: 永久關閉與error監聽者之同步重入', function() {

        //inflightClient, 已連上且收伺服端hello; 呼叫A已送出(在途), 呼叫B尚未取得權杖(排隊中, 未送出); getToken第2次起永不落定
        async function inflightClient(opt = {}) {
            let n = 0
            let t = readyClient(null, { getToken: () => (++n === 1 ? 'tk' : new Promise(() => {})), ...opt })
            let a = out(t.cs.execute('a', 1))
            await idle()
            assert.strictEqual(t.fc.sent.length, 1, 'A已送出')
            let b = out(t.cs.execute('b', 2))
            await idle()
            assert.strictEqual(t.fc.sent.length, 1, 'B未送出')
            return { ...t, a, b }
        }

        //triggers, 引發永久關閉之入口: [名稱, 呼叫, 終態原因]
        let triggers = [
            ['onDenied', (cs) => cs.onDenied(), 'permission denied'],
            ['3次協定違規', (cs) => {
                cs.onViolation()
                cs.onViolation()
                cs.onViolation()
            }, 'protocol error'],
        ]

        let reentries = [
            ['onDisconnect(disconnected)', (cs) => cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })],
            ['onDisconnect(disconnected by server)', (cs) => cs.onDisconnect({ reason: 'disconnected by server', code: 'disconnected by server' })],
        ]

        for (let [tn, fire, why] of triggers) {
            for (let [rn, reenter] of reentries) {

                it(`F3: ${tn}之error監聽者同步${rn}: 在途與排隊之呼叫皆以${why}落定, connClose與conn.close之原因皆為${why}且各一次`, async() => {
                    let t = await inflightClient()
                    let seen = 0
                    let after = null
                    t.wo.on('error', () => {
                        seen += 1
                        reenter(t.cs)
                        //onDisconnect返回時永久關閉之收尾已完成(不待error之通知結束): 連線已以終態原因關閉、connClose已發
                        after = { closes: [...t.fc.closes], connClose: t.ev.filter((e) => e[0] === 'connClose') }
                    })
                    fire(t.cs)
                    assert.deepStrictEqual(after, { closes: [why], connClose: [['connClose', why]] }, 'onDisconnect返回時收尾已完成')
                    assert.deepStrictEqual(await t.a, { ok: false, v: why }, '在途')
                    assert.deepStrictEqual(await t.b, { ok: false, v: why }, '排隊')
                    assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'error'), [['error', why]], '只發一次error')
                    assert.strictEqual(seen, 1)
                    assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'connClose'), [['connClose', why]], 'connClose恰一次且原因為終態原因')
                    assert.deepStrictEqual(t.fc.closes, [why])
                    assert.deepStrictEqual(t.fc.terminates, [])
                    assert.deepStrictEqual(await out(t.cs.execute('c', 3)), { ok: false, v: why }, '其後之呼叫')
                    assert.strictEqual(t.timer.pending(), 0)
                })
            }
        }

        it('F3: 無重入時之結果(對照): 在途與排隊之呼叫皆以permission denied落定, connClose與conn.close各一次', async() => {
            let t = await inflightClient()
            t.cs.onDenied()
            assert.deepStrictEqual(await t.a, { ok: false, v: 'permission denied' })
            assert.deepStrictEqual(await t.b, { ok: false, v: 'permission denied' })
            assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'connClose'), [['connClose', 'permission denied']])
            assert.deepStrictEqual(t.fc.closes, ['permission denied'])
        })

        it('F3: error監聽者內觸發內部非預期例外(組裝逾時計時器拋錯, 經guard與lostConn): 連線以終態原因close恰一次且不terminate, 呼叫以終態原因落定', async() => {
            const PTTL = 7777
            let ft = createFakeTimer()
            let timer = {
                ...ft,
                setTimeout: (fn, ms) => {
                    if (ms === PTTL) {
                        throw new Error('boom')
                    }
                    return ft.setTimeout(fn, ms)
                },
            }
            let m = mkClient({ timer, opt: { partialTtlMs: PTTL, getToken: () => 'tk' } })
            let fc = createFakeConn({ id: 'c1' })
            m.cs.onConnect(fc.conn)
            m.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 })
            let a = out(m.cs.execute('a', 1))
            await idle()
            assert.strictEqual(fc.sent.length, 1, 'A已送出')
            m.wo.on('error', () => {
                //永久關閉之通知期間, 收到多片訊息之首片: 組裝逾時計時器拋錯 → guard → lostConn
                m.cs.onChunk({ id: 'z1', seq: 0, total: 2 }, new Uint8Array(100), () => {})
            })
            m.cs.onDenied()
            assert.deepStrictEqual(await a, { ok: false, v: 'permission denied' })
            assert.deepStrictEqual(fc.closes, ['permission denied'], '以終態原因close恰一次')
            assert.deepStrictEqual(fc.terminates, [], '不另terminate')
            assert.deepStrictEqual(m.ev.filter((e) => e[0] === 'error'), [['error', 'permission denied']])
            assert.deepStrictEqual(m.ev.filter((e) => e[0] === 'connClose'), [['connClose', 'permission denied']])
            assert.strictEqual(ft.pending(), 0)
        })

        it('F4: onDenied重複呼叫: 只發一次error、不改原因', async() => {
            let t = await inflightClient()
            t.cs.onDenied()
            t.cs.onDenied()
            t.cs.onDenied()
            assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'error'), [['error', 'permission denied']])
            assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'connClose'), [['connClose', 'permission denied']])
            assert.deepStrictEqual(await out(t.cs.execute('c', 3)), { ok: false, v: 'permission denied' })
        })

        it('F4: error監聽者內再呼叫onDenied: 不遞迴(error只發一次), 原因不變', async() => {
            let t = await inflightClient()
            let depth = 0
            let maxDepth = 0
            t.wo.on('error', () => {
                depth += 1
                maxDepth = Math.max(maxDepth, depth)
                if (depth < 50) {
                    t.cs.onDenied()
                }
                depth -= 1
            })
            t.cs.onDenied()
            assert.strictEqual(maxDepth, 1, '監聽者未被重入')
            assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'error'), [['error', 'permission denied']])
            assert.deepStrictEqual(await t.a, { ok: false, v: 'permission denied' })
        })

        it('F4: error監聽者內累計3次畸形片(終態原因已記下而連線尚未收尾): 不發第二個error、不改原因', async() => {
            let t = await inflightClient()
            t.wo.on('error', () => {
                for (let i = 0; i < 3; i++) {
                    t.cs.onChunk({ id: 'a1', seq: 0, total: 1 }, new Uint8Array([1]), undefined) //ack非函數: 計違規
                }
            })
            t.cs.onDenied()
            assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'error'), [['error', 'permission denied']])
            assert.deepStrictEqual(await t.a, { ok: false, v: 'permission denied' })
            assert.deepStrictEqual(await t.b, { ok: false, v: 'permission denied' })
            assert.deepStrictEqual(t.fc.closes, ['permission denied'])
        })

        for (let [how, fire, why] of [
            ['cs.close()', (cs) => cs.close(), 'closed'],
            ['cs.shutdown(timeout)', (cs) => cs.shutdown('timeout'), 'timeout'],
            ['3次協定違規', (cs) => {
                cs.onViolation()
                cs.onViolation()
                cs.onViolation()
            }, 'protocol error'],
        ]) {
            it(`F4: ${how}之後才到之onDenied: 無作用(不發error、不改原因、不重複關閉)`, async() => {
                let t = await inflightClient()
                fire(t.cs)
                let before = t.ev.filter((e) => e[0] === 'error').length
                t.cs.onDenied()
                t.cs.onDenied()
                assert.strictEqual(t.ev.filter((e) => e[0] === 'error').length, before, '不另發error')
                assert.deepStrictEqual(await t.a, { ok: false, v: why })
                assert.deepStrictEqual(await t.b, { ok: false, v: why })
                assert.deepStrictEqual(t.fc.closes, [why])
                assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'connClose'), [['connClose', why]])
                assert.deepStrictEqual(await out(t.cs.execute('c', 3)), { ok: false, v: why })
            })
        }

        it('F4: 永久關閉後之版本不合與hello逾時: 不發error、不改原因', async() => {
            let m = mkClient()
            let fc = createFakeConn()
            m.cs.onConnect(fc.conn)
            m.cs.onDenied()
            m.cs.onHello({ v: 1, chunkBytes: 16384, maxMessageBytes: 1048576 })
            m.timer.advance(m.po.ackTimeoutMs * 2)
            assert.deepStrictEqual(m.ev.filter((e) => e[0] === 'error'), [['error', 'permission denied']])
            assert.deepStrictEqual(fc.closes, ['permission denied'])
            assert.deepStrictEqual(await out(m.cs.execute('f', 1)), { ok: false, v: 'permission denied' })
        })
    })

    describe('onViolation(傳輸層收到無法解成片段之訊框)', function() {

        it('伺服端: 累計3次以protocol error結束連線(一次error事件), 與組裝層之違規共用同一計數, 結束後無作用', async() => {
            let { ss, ev, tr } = mkServer()
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn, { verified: true })
            hnd.onViolation()
            hnd.onChunk({ id: 'a1', seq: 0, total: 1 }, new Uint8Array([1]), undefined) //ack非函數: 組裝層之違規
            assert.deepStrictEqual(fc.closes, [])
            hnd.onViolation()
            assert.deepStrictEqual(fc.closes, ['protocol error'])
            hnd.onViolation()
            hnd.onViolation()
            assert.deepStrictEqual(fc.closes, ['protocol error'])
            assert.deepStrictEqual(ev.filter((e) => e[0] === 'error'), [['error', 'protocol error']])
            assert.deepStrictEqual(tr.filter((x) => x.type === 'protocol-violation').map((x) => x.count), [1, 2, 3])
            assert.deepStrictEqual(ss.connIds(), [])
        })

        for (let [name, call] of [['pushAll', (ss, v) => ss.pushAll(v)], ['pushTo', (ss, v) => ss.pushTo(ss.connIds()[0], v)]]) {

            it(`伺服端: ${name}之資料於編碼期間(toJSON)同步stopSessions, 以disconnected拒絕且不送出`, async() => {
                let { ss } = mkServer()
                let fc = createFakeConn()
                ss.attach(fc.conn, { verified: true })
                assert.strictEqual(ss.connIds().length, 1)
                let r = await out(call(ss, {
                    toJSON: () => {
                        ss.stopSessions()
                        return 1
                    },
                }))
                assert.deepStrictEqual(r, { ok: false, v: 'disconnected' })
                assert.strictEqual(fc.sent.length, 0)
            })
        }

        for (let [name, call] of [['pushAll', (ss, v) => ss.pushAll(v)], ['pushTo', (ss, v) => ss.pushTo(ss.connIds()[0], v)]]) {
            for (let how of ['stopSessions', 'onClose']) {
                if (name === 'pushAll' && how === 'onClose') {
                    continue //對全部連線之推送不因一條連線結束而拒絕
                }

                it(`伺服端: ${name}之資料於編碼期間${how}而資料又不可序列化或過大者, 以disconnected拒絕, 不發error; 未結束者仍為資料之錯誤`, async() => {
                    for (let [bad, code] of [[1n, 'invalid output: must be serializable'], ['x'.repeat(3000000), 'message too large']]) {
                        for (let end of [true, false]) {
                            let { ss, ev } = mkServer({ opt: { maxMessageBytes: 2097152 } })
                            let fc = createFakeConn()
                            let hnd = ss.attach(fc.conn, { verified: true })
                            let r = await out(call(ss, {
                                get a() {
                                    if (end) {
                                        how === 'onClose' ? hnd.onClose() : ss.stopSessions()
                                    }
                                    return bad
                                },
                            }))
                            assert.deepStrictEqual(r, { ok: false, v: end ? 'disconnected' : code }, code)
                            assert.deepStrictEqual(ev.filter((x) => x[0] === 'error').map((x) => x[1]), !end && typeof bad === 'bigint' ? [code] : [], code)
                            assert.strictEqual(fc.sent.length, 0)
                        }
                    }
                })
            }
        }

        it('伺服端: 停止後與連線結束後無作用', async() => {
            let { ss, tr } = mkServer()
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn, { verified: true })
            ss.stopSessions()
            for (let i = 0; i < 5; i++) {
                hnd.onViolation()
            }
            assert.deepStrictEqual(fc.closes, [])
            assert.strictEqual(tr.filter((x) => x.type === 'protocol-violation').length, 0)
        })

        it('伺服端: 停止中被拒之連線所得之處理器為空操作(含onViolation)', async() => {
            let { ss } = mkServer()
            ss.stopSessions()
            let fc = createFakeConn()
            let hnd = ss.attach(fc.conn)
            assert.deepStrictEqual(Object.keys(hnd).sort(), ['onChunk', 'onClose', 'onHello', 'onViolation'])
            hnd.onViolation()
            assert.deepStrictEqual(fc.closes, ['disconnected by server'])
        })

        it('客戶端: 累計3次發error並永久關閉(呼叫以protocol error落定), 之後無作用', async() => {
            let t = readyClient()
            t.cs.onViolation()
            t.cs.onViolation()
            assert.deepStrictEqual(t.fc.closes, [])
            let p = out(t.cs.execute('f', 1))
            await idle()
            t.cs.onViolation()
            assert.deepStrictEqual(await p, { ok: false, v: 'protocol error' })
            assert.deepStrictEqual(t.fc.closes, ['protocol error'])
            t.cs.onViolation()
            assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'error'), [['error', 'protocol error']])
            assert.deepStrictEqual(await out(t.cs.execute('g', 1)), { ok: false, v: 'protocol error' })
        })

        it('客戶端: 未連線(含已斷線)時無作用', async() => {
            let m = mkClient()
            for (let i = 0; i < 5; i++) {
                m.cs.onViolation()
            }
            let p = null
            let settled = false
            p = out(m.cs.execute('f', 1)).then((x) => {
                settled = true
                return x
            })
            await idle()
            assert.strictEqual(settled, false) //仍排隊等待
            assert.strictEqual(m.ev.filter((e) => e[0] === 'error').length, 0)
            m.cs.shutdown('closed')
            assert.deepStrictEqual(await p, { ok: false, v: 'closed' })
        })

        it('客戶端: 連線違規計數於每次連線重新起算', async() => {
            let m = mkClient()
            let fc1 = createFakeConn()
            m.cs.onConnect(fc1.conn)
            m.cs.onViolation()
            m.cs.onViolation()
            m.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
            let fc2 = createFakeConn()
            m.cs.onConnect(fc2.conn)
            m.cs.onViolation()
            m.cs.onViolation()
            assert.deepStrictEqual(fc2.closes, [])
            assert.deepStrictEqual(fc1.closes, [])
        })

        it('meta之id取值器每次回不同值: 組裝與關聯用同一份快照, 該呼叫仍以其回覆落定且不計違規', async() => {
            let t = readyClient()
            let p = out(t.cs.execute('f', 1))
            await idle()
            let id = decodeEnvelope(t.fc.sent[0].bytes).id
            let [c] = chunksOf({ t: 'res', id, state: 'success', output: 'ok' })
            let n = 0
            let meta = {
                get id() {
                    n += 1
                    return n === 1 ? id : 'zz9'
                },
                seq: c.meta.seq,
                total: c.meta.total,
            }
            let acks = []
            t.cs.onChunk(meta, c.bytes, (r) => acks.push(r))
            assert.deepStrictEqual(await p, { ok: true, v: 'ok' })
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.strictEqual(t.tr.filter((x) => x.type === 'protocol-violation').length, 0)
        })
    })

    //G6: 外送之控制物件須先登記、再送第一片: 第一片送出(conn.sendChunk、trace之send-chunk)時同步重入者, 所見之名額與取消對象皆已含該外送
    describe('G6: 外送之控制物件先登記再送第一片', function() {

        //取得第一次send-chunk之trace時執行 fn 之會期(mkServer之extra.trace)
        function onFirstSendChunk(fn) {
            let first = true
            return (type) => {
                if (type === 'send-chunk' && first) {
                    first = false
                    fn()
                }
            }
        }

        it('伺服端pushTo: onTrace之send-chunk事件內再pushTo(maxInflightPerConn為1) → 第二則得server busy, 只送出一片', async() => {
            let inner = null
            let m = null
            let again = () => {
                out(m.ss.pushTo('k1', 'b')).then((r) => {
                    inner = r
                })
            }
            m = mkServer({
                opt: { maxInflightPerConn: 1 },
                extra: { trace: onFirstSendChunk(again) },
            })
            let fc = createFakeConn()
            m.ss.attach(fc.conn, { verified: true })
            let p1 = out(m.ss.pushTo('k1', 'a'))
            await idle()
            assert.deepStrictEqual(inner, { ok: false, v: 'server busy' })
            assert.strictEqual(fc.sent.length, 1)
            fc.sent[0].ackCb({ ok: true })
            assert.deepStrictEqual(await p1, { ok: true, v: undefined })
            assert.strictEqual(m.timer.pending(), 0)
        })

        it('伺服端pushTo: conn.sendChunk內再pushTo(maxInflightPerConn為1) → 第二則得server busy, 只送出一片', async() => {
            let inner = null
            let m = mkServer({ opt: { maxInflightPerConn: 1 } })
            let first = true
            let fc = createFakeConn({
                sendChunk: () => {
                    if (first) {
                        first = false
                        out(m.ss.pushTo('k1', 'b')).then((r) => {
                            inner = r
                        })
                    }
                    return true
                },
            })
            m.ss.attach(fc.conn, { verified: true })
            let p1 = out(m.ss.pushTo('k1', 'a'))
            await idle()
            assert.deepStrictEqual(inner, { ok: false, v: 'server busy' })
            assert.strictEqual(fc.sent.length, 1)
            fc.sent[0].ackCb({ ok: true })
            assert.deepStrictEqual(await p1, { ok: true, v: undefined })
            assert.strictEqual(m.timer.pending(), 0)
        })

        it('伺服端pushTo: conn.sendChunk內再pushAll(maxInflightPerConn為1) → 該連線計入failed, 只送出一片', async() => {
            let inner = null
            let m = mkServer({ opt: { maxInflightPerConn: 1 } })
            let first = true
            let fc = createFakeConn({
                sendChunk: () => {
                    if (first) {
                        first = false
                        out(m.ss.pushAll('b')).then((r) => {
                            inner = r
                        })
                    }
                    return true
                },
            })
            m.ss.attach(fc.conn, { verified: true })
            let p1 = out(m.ss.pushTo('k1', 'a'))
            await idle()
            assert.deepStrictEqual(inner, { ok: true, v: { total: 1, ok: 0, failed: 1 } })
            assert.strictEqual(fc.sent.length, 1)
            fc.sent[0].ackCb({ ok: true })
            await p1
            assert.strictEqual(m.timer.pending(), 0)
        })

        it('伺服端回覆: 第一片送出時同步交付該請求之cancel → 回覆停止送出後續片(其後之片不再送出), trace reply-dropped一次', async() => {
            let m = mkServer({ opt: { chunkBytes: 16384 } })
            m.wo.on('execute', (func, input, pm) => pm.resolve('x'.repeat(40000))) //回覆至少3片
            let hnd = null
            let first = true
            let fc = createFakeConn({
                sendChunk: () => {
                    if (first) {
                        first = false
                        let [cc] = chunksOf({ t: 'cancel', id: 'r1' }, 16384, 'c1')
                        hnd.onChunk(cc.meta, cc.bytes, () => {})
                    }
                    return true
                },
            })
            hnd = m.ss.attach(fc.conn, { verified: true })
            let acks = feed(hnd.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: '' })
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.strictEqual(fc.sent.length, 1) //第一片送出時即被cancel, 其餘片不送
            assert.strictEqual(m.tr.filter((x) => x.type === 'reply-dropped').length, 1)
            assert.strictEqual(m.timer.pending(), 0)
        })

        it('伺服端回覆(名額交棒之對照): 第一片送出時同步再來一則請求 → 名額仍計該回覆(maxInflightPerConn為1時得too many pending)', async() => {
            let m = mkServer({ opt: { maxInflightPerConn: 1 } })
            m.wo.on('execute', (func, input, pm) => pm.resolve(input))
            let hnd = null
            let first = true
            let inner = null
            let fc = createFakeConn({
                sendChunk: () => {
                    if (first) {
                        first = false
                        inner = feed(hnd.onChunk, { t: 'req', id: 'r2', func: 'f', input: 2, authorization: '' })
                    }
                    return true
                },
            })
            hnd = m.ss.attach(fc.conn, { verified: true })
            let acks = feed(hnd.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: '' })
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.strictEqual(fc.sent.length, 1)
            assert.deepStrictEqual(inner, [{ ok: false, code: 'too many pending' }]) //admit同步回應
        })

        it('伺服端pushTo: sendChunk內同步結束連線(onClose) → 當下即無殘留ack計時器, 以disconnected落定', async() => {
            let m = mkServer()
            let hnd = null
            let inside = null
            let fc = createFakeConn({
                sendChunk: () => {
                    hnd.onClose()
                    inside = m.timer.pending()
                    return true
                },
            })
            hnd = m.ss.attach(fc.conn, { verified: true })
            let p = out(m.ss.pushTo('k1', 'x'))
            await idle()
            assert.strictEqual(inside, 0) //重入當下(尚未返回送出者之前)已清除
            assert.deepStrictEqual(await p, { ok: false, v: 'disconnected' })
            assert.strictEqual(m.timer.pending(), 0)
        })

        it('伺服端回覆: sendChunk內同步結束連線(onClose) → 當下即無殘留ack計時器', async() => {
            let m = mkServer()
            m.wo.on('execute', (func, input, pm) => pm.resolve(input))
            let hnd = null
            let inside = null
            let fc = createFakeConn({
                sendChunk: () => {
                    hnd.onClose()
                    inside = m.timer.pending()
                    return true
                },
            })
            hnd = m.ss.attach(fc.conn, { verified: true })
            feed(hnd.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: '' })
            await idle()
            assert.strictEqual(fc.sent.length, 1)
            assert.strictEqual(inside, 0)
            assert.strictEqual(m.timer.pending(), 0)
        })

        it('客戶端execute: sendChunk內同步落定該呼叫(cs.close()) → 當下即無殘留ack計時器', async() => {
            let inside = null
            let t = readyClient((cs) => {
                cs.close()
                inside = t.timer.pending()
                return true
            })
            let p = out(t.cs.execute('f', 1))
            await idle()
            assert.strictEqual(t.fc.sent.length, 1)
            assert.strictEqual(inside, 0)
            assert.deepStrictEqual(await p, { ok: false, v: 'closed' })
            assert.strictEqual(t.timer.pending(), 0)
        })

        it('客戶端execute: sendChunk內signal中止 → 以signal.reason落定, 當下只剩cancel之ack計時器(該呼叫第一片之ack計時器已清)', async() => {
            let ac = new AbortController()
            let inside = null
            let t = readyClient((cs, meta, bytes, ackCb, r) => {
                if (r.sent.length === 1) {
                    ac.abort('stop') //同步落定並送cancel(第2次sendChunk)
                    inside = t.timer.pending()
                }
                return true
            })
            let p = out(t.cs.execute('f', 1, null, { signal: ac.signal }))
            await idle()
            assert.deepStrictEqual(await p, { ok: false, v: 'stop' })
            assert.strictEqual(inside, 1) //cancel之ack計時器; 第一片者(舊版尚未登記而取消不到)已清
            assert.strictEqual(t.fc.sent.length, 2)
            await t.cs.close()
            assert.strictEqual(t.timer.pending(), 0)
        })

        it('伺服端pushTo: 序列化資料(使用端之getter)內同步結束連線 → 以disconnected落定, 不送出任何片、不建任何ack計時器', async() => {
            let timer = createFakeTimer()
            let made = 0
            let orig = timer.setTimeout
            timer.setTimeout = (...a) => {
                made += 1
                return orig(...a)
            }
            let m = mkServer({ timer })
            let fc = createFakeConn()
            let hnd = m.ss.attach(fc.conn, { verified: true })
            let before = made
            let data = {
                get x() {
                    hnd.onClose() //資料序列化之中連線已結束(pushTo已通過存活檢查)
                    return 1
                },
            }
            let r = await out(m.ss.pushTo('k1', data))
            assert.deepStrictEqual(r, { ok: false, v: 'disconnected' })
            assert.strictEqual(fc.sent.length, 0)
            assert.strictEqual(made, before, '連線已結束者不建ack計時器(登記時即以disconnected取消, 不進送出流程)')
            assert.strictEqual(timer.pending(), 0)
        })

        //客戶端cancel之外送於ack(ok或拒收)落定後須自連線之登記簿(outs)移除: 否則每個cancel留一筆至連線結束
        //登記簿為內部集合, 以暫時包裝Set.prototype.add取得其收下之控制物件(形如{ promise, cancel, isSettled}), 落定後逐一核對已不在其集合內
        for (let ackR of [{ ok: true }, { ok: false, code: 'server busy' }]) {
            it(`客戶端cancel: cancel之外送獲${ackR.ok ? 'ok' : '拒收'}之ack而落定後, 即自連線之登記簿移除`, async() => {
                let origAdd = Set.prototype.add
                let origHas = Set.prototype.has
                let added = []
                Set.prototype.add = function(v) { // eslint-disable-line no-extend-native
                    if (v !== null && typeof v === 'object' && typeof v.cancel === 'function' && typeof v.isSettled === 'function' && v.promise instanceof Promise) {
                        added.push([this, v])
                    }
                    return Reflect.apply(origAdd, this, [v])
                }
                let t = null
                try {
                    t = readyClient()
                    let ac = new AbortController()
                    let p = out(t.cs.execute('f', 1, null, { signal: ac.signal }))
                    await idle()
                    ac.abort('stop')
                    assert.deepStrictEqual(await p, { ok: false, v: 'stop' })
                    assert.strictEqual(t.fc.sent.length, 2) //呼叫之req與cancel
                    assert.strictEqual(added.length, 1, '連線登記簿收下cancel之控制物件(非空洞斷言)')
                    assert.strictEqual(Reflect.apply(origHas, added[0][0], [added[0][1]]), true, '落定前仍在登記簿內')
                    t.fc.sent[1].ackCb(ackR)
                    await idle()
                }
                finally {
                    Set.prototype.add = origAdd // eslint-disable-line no-extend-native
                }
                assert.strictEqual(added[0][1].isSettled(), true)
                assert.strictEqual(Reflect.apply(origHas, added[0][0], [added[0][1]]), false, '落定後已自登記簿移除')
                assert.strictEqual(t.timer.pending(), 0)
            })
        }

        it('客戶端cancel: 送cancel之第一片時同步onDisconnect → 當下即無殘留ack計時器', async() => {
            let inside = null
            let t = readyClient((cs, meta, bytes, ackCb, r) => {
                if (r.sent.length === 2) {
                    cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
                    inside = t.timer.pending()
                }
                return true
            })
            let ac = new AbortController()
            let p = out(t.cs.execute('f', 1, null, { signal: ac.signal }))
            await idle()
            ac.abort('stop')
            assert.deepStrictEqual(await p, { ok: false, v: 'stop' })
            assert.strictEqual(t.fc.sent.length, 2)
            assert.strictEqual(inside, 0)
            assert.strictEqual(t.timer.pending(), 0)
        })
    })
})
