import assert from 'assert/strict'
import { mkServer, mkClient, createFakeConn, feed, idle, useViolationCheck } from './tools/fakeConn.mjs'
import { encodeEnvelope, decodeEnvelope } from '../src/WConvercr.mjs'
import { withAuthorization } from '../src/envelope.mjs'


//資料於呼叫當下編碼: execute之input、push之data、pm.resolve與pm.reject之值, 呼叫返回後改動原物件不影響送出之內容; 不可序列化者當下即拒收
//(pushAll、pushTo原即如此, 於此一併對照)


const HELLO = { v: 2, chunkBytes: 1048576, maxMessageBytes: 100 * 1024 * 1024 }
const INVALID_INPUT = 'invalid input: must be serializable'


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


//envOf, 一條假連線所收之第i則單片訊息之封套
function envOf(fc, i = 0) {
    return decodeEnvelope(fc.sent[i].bytes)
}


//sends, 兩種用戶端呼叫: [名稱, 呼叫, 封套內資料之鍵]
let sends = [
    ['execute', (cs, v, ropt) => cs.execute('f', v, null, ropt), 'input'],
    ['push', (cs, v, ropt) => cs.push(v, null, ropt), 'data'],
]


describe('unit-snapshot', function() {

    useViolationCheck()

    describe('客戶端: 輸入於呼叫當下編碼', function() {

        for (let [name, call, key] of sends) {

            it(`${name}: 已連線時呼叫後隨即改動輸入, 送出者為呼叫當下之內容`, async() => {
                let m = mkClient({ opt: { getToken: () => 'tk' } })
                let fc = createFakeConn()
                m.cs.onConnect(fc.conn)
                m.cs.onHello(HELLO)
                let data = { a: 1, list: [1, 2], u8: new Uint8Array([1, 2, 3]) }
                track(call(m.cs, data))
                data.a = 2
                data.list.push(3)
                data.u8[0] = 9
                await idle()
                assert.equal(fc.sent.length, 1)
                let v = envOf(fc)[key]
                assert.deepEqual({ a: v.a, list: v.list, u8: [...v.u8] }, { a: 1, list: [1, 2], u8: [1, 2, 3] })
            })

            it(`${name}: 尚未連線時呼叫, 其後改動輸入再連上, 送出者為呼叫當下之內容且帶連線後取得之權杖`, async() => {
                let m = mkClient({ opt: { getToken: () => 'tk' } })
                let data = { a: 1 }
                track(call(m.cs, data))
                data.a = 2
                await idle()
                data.a = 3
                let fc = createFakeConn()
                m.cs.onConnect(fc.conn)
                m.cs.onHello(HELLO)
                await idle()
                assert.equal(fc.sent.length, 1)
                assert.deepEqual(envOf(fc)[key], { a: 1 })
                assert.equal(envOf(fc).authorization, 'Bearer tk')
            })

            it(`${name}: 不可序列化之輸入於呼叫當下即拒收(未連線亦然), 不起計時器、不取權杖、不送出`, async() => {
                let nTk = 0
                let m = mkClient({
                    opt: {
                        getToken: () => {
                            nTk += 1
                            return 'tk'
                        }
                    }
                })
                let circ = {}
                circ.me = circ
                for (let bad of [1n, { n: 1n }, circ]) {
                    let st = track(call(m.cs, bad))
                    assert.equal(m.timer.pending(), 0)
                    await idle()
                    assert.deepEqual(st, { state: 'rejected', v: INVALID_INPUT })
                }
                let fc = createFakeConn()
                m.cs.onConnect(fc.conn)
                m.cs.onHello(HELLO)
                await idle()
                assert.equal(fc.sent.length, 0)
                assert.equal(nTk, 0)
            })

            it(`${name}: 永久關閉後以不可序列化之輸入呼叫, 仍以永久關閉之原因落定`, async() => {
                let m = mkClient()
                await m.cs.close()
                let st = track(call(m.cs, 1n))
                await idle()
                assert.deepEqual(st, { state: 'rejected', v: 'closed' })
            })

            it(`${name}: 編碼輸入時(toJSON)同步關閉會期, 以closed落定, 不殘留計時器`, async() => {
                let m = mkClient()
                let st = track(call(m.cs, {
                    toJSON: () => {
                        m.cs.close()
                        return 1
                    }
                }))
                assert.equal(m.timer.pending(), 0)
                await idle()
                assert.deepEqual(st, { state: 'rejected', v: 'closed' })
            })

            it(`${name}: 編碼輸入時(toJSON)同步中止signal, 以signal.reason落定, 不殘留計時器, 不送出`, async() => {
                let m = mkClient()
                let fc = createFakeConn()
                m.cs.onConnect(fc.conn)
                m.cs.onHello(HELLO)
                let ac = new AbortController()
                let st = track(call(m.cs, {
                    toJSON: () => {
                        ac.abort('stop')
                        return 1
                    }
                }, { signal: ac.signal }))
                assert.equal(m.timer.pending(), 0)
                await idle()
                assert.deepEqual(st, { state: 'rejected', v: 'stop' })
                assert.equal(fc.sent.length, 0)
            })
        }

        it('權杖於兩次呼叫間換新: 各則所帶者為該呼叫自己取得之權杖, 位元組與以該權杖直接編碼者相同', async() => {
            let n = 0
            let m = mkClient({ opt: { getToken: () => `tk-${++n}` } })
            let fc = createFakeConn()
            m.cs.onConnect(fc.conn)
            m.cs.onHello(HELLO)
            //涵蓋封套值之各種往返語意: 重編碼(權杖已換)與直接編碼須逐位元組相同
            let input = {
                's': 'x',
                'e': '',
                'z': 0,
                'neg': -0,
                'f': false,
                'nul': null,
                'nan': NaN,
                'u': undefined,
                'o': {},
                'arr': [1, undefined, [], {}, new Uint8Array([5, 6])],
                'd': new Date(0),
                'err': new Error('boom'),
                'u8': new Uint8Array([1, 2, 3]),
                'u8e': new Uint8Array(0),
                'big': new Uint8Array(3000).fill(7),
                '1': 'int key',
                '': 'empty key',
                'mark': ['[BlazeForUint8Array]::0', '[BlazeForPreventEscape][BlazeForArrayBuffer]::1'], //與序列化格式之標記同形之字串
                'u16': new Uint16Array([300, 1]),
                'ab': new Uint8Array([4, 5]).buffer,
                'ctl': '\u0000\ud83d\ude00',
            }
            for (let i = 1; i <= 3; i++) {
                track(m.cs.execute('f', input))
                await idle()
                let { id } = envOf(fc, i - 1)
                let exp = encodeEnvelope({ t: 'req', id, func: 'f', input, authorization: `Bearer tk-${i}` }).bytes
                assert.equal(n, i, '每呼叫取一次權杖')
                assert.ok(Buffer.from(fc.sent[i - 1].bytes).equals(Buffer.from(exp)), `第${i}則`)
            }
        })

        it('權杖未換者不重新編碼: 使用端輸入之toJSON每呼叫只執行一次, 換新者亦同(以已編碼之內容換權杖)', async() => {
            for (let rotate of [false, true]) {
                let nTk = 0
                let m = mkClient({ opt: { getToken: () => (rotate ? `tk-${++nTk}` : 'tk') } })
                let fc = createFakeConn()
                m.cs.onConnect(fc.conn)
                m.cs.onHello(HELLO)
                await m.cs.getAuthorization()
                let n = 0
                track(m.cs.push({ v: { toJSON: () => ++n } }))
                await idle()
                assert.deepEqual(envOf(fc).data, { v: n })
                let n1 = n
                track(m.cs.push({ v: { toJSON: () => ++n } }))
                assert.equal(n - n1, n1, '呼叫當下已編碼')
                await idle()
                assert.equal(n - n1, n1, '送出時不再執行')
            }
        })

        it('withAuthorization: 位元組無法解回封套者回傳{ ok: false }, 不拋錯', () => {
            assert.deepEqual(withAuthorization(new Uint8Array([1, 2, 3]), 'Bearer x'), { ok: false })
        })

        it('換權杖時已編碼之內容無法解回: 以invalid input落定, 不懸置, 不送出', async() => {
            //封套解碼失敗以替換JSON.parse重現(正常編碼所得者必可解回); 自取權杖起替換, 斷言前還原
            let parse = JSON.parse
            let m = mkClient({
                opt: {
                    getToken: () => {
                        JSON.parse = () => {
                            throw new Error('x')
                        }
                        return 'tk'
                    }
                }
            })
            let fc = createFakeConn()
            m.cs.onConnect(fc.conn)
            m.cs.onHello(HELLO)
            let r = null
            try {
                r = track(m.cs.execute('f', 1))
                await idle()
            }
            finally {
                JSON.parse = parse
            }
            assert.deepEqual(r, { state: 'rejected', v: INVALID_INPUT })
            assert.equal(fc.sent.length, 0)
            assert.equal(m.timer.pending(), 0)
        })

        it('呼叫時尚無權杖而getToken回空字串: 所帶之authorization與直接編碼者相同', async() => {
            let m = mkClient()
            track(m.cs.push('x'))
            let fc = createFakeConn()
            m.cs.onConnect(fc.conn)
            m.cs.onHello(HELLO)
            await idle()
            assert.equal(envOf(fc).authorization, 'Bearer ')
        })
    })

    describe('伺服端: 輸出於呼叫當下編碼', function() {

        //reqOf, 已驗證連線收一則execute請求, fn(pm)為監聽者之行為; 回傳{ fc, m }
        async function reqOf(fn, opt) {
            let m = mkServer({ opt })
            let fc = createFakeConn()
            let h = m.ss.attach(fc.conn, { verified: true })
            m.wo.on('execute', (func, input, pm) => fn(pm, m, h))
            feed(h.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: 'Bearer tk' })
            await idle()
            return { fc, m, h }
        }

        it('pm.resolve(物件)後隨即改動, 送回者為呼叫當下之內容', async() => {
            let { fc } = await reqOf((pm) => {
                let o = { a: 1 }
                pm.resolve(o)
                o.a = 2
            })
            assert.deepEqual(envOf(fc), { t: 'res', id: 'r1', state: 'success', output: { a: 1 } })
        })

        it('pm.reject(物件)後隨即改動, 送回者為呼叫當下之內容', async() => {
            let { fc } = await reqOf((pm) => {
                let o = { a: 1 }
                pm.reject(o)
                o.a = 2
            })
            assert.deepEqual(envOf(fc), { t: 'res', id: 'r1', state: 'error', msg: { a: 1 } })
        })

        it('pm.resolve(Promise)以其落定值回覆; 被拒絕者以其拒絕值回覆', async() => {
            let a = await reqOf((pm) => pm.resolve(new Promise((resolve) => setImmediate(() => resolve({ a: 1 })))))
            await idle()
            await idle()
            assert.deepEqual(envOf(a.fc), { t: 'res', id: 'r1', state: 'success', output: { a: 1 } })
            let b = await reqOf((pm) => pm.resolve(Promise.reject('no')))
            await idle()
            assert.deepEqual(envOf(b.fc), { t: 'res', id: 'r1', state: 'error', msg: 'no' })
        })

        it('pm.resolve(物件)之then每次讀取結果不同者: 只依第一次讀取回覆恰一次, 內容為呼叫當下者', async() => {
            //reads: 依序為各次讀取之結果(字串'throw'為拋錯), 第三次起同第二次
            let mkv = (reads) => {
                let n = 0
                let o = { a: 1 }
                return Object.defineProperty(o, 'then', {
                    get: () => {
                        let r = reads[Math.min(n, reads.length - 1)]
                        n += 1
                        if (r === 'throw') {
                            throw 'boom' // eslint-disable-line no-throw-literal
                        }
                        return r
                    },
                })
            }
            let ok = { t: 'res', id: 'r1', state: 'success', output: { a: 1 } }
            let bad = { t: 'res', id: 'r1', state: 'error', msg: 'boom' }
            let th = (res) => res({ b: 1 })
            let never = () => {}
            for (let [name, reads, exp] of [
                ['非函數 → 拋錯', [undefined, 'throw'], ok],
                ['非函數 → 函數', [undefined, th], ok],
                ['非函數 → 永不落定之函數', [1, never], ok],
                ['函數 → 非函數', [th, undefined], { ...ok, output: { b: 1 } }],
                ['函數 → 拋錯', [th, 'throw'], { ...ok, output: { b: 1 } }],
                ['拋錯 → 非函數', ['throw', undefined], bad],
                ['拋錯 → 函數', ['throw', th], bad],
            ]) {
                let { fc, m } = await reqOf((pm) => {
                    let v = mkv(reads)
                    pm.resolve(v)
                    v.a = 2
                })
                await idle()
                await idle()
                assert.equal(fc.sent.length, 1, name)
                assert.deepEqual(envOf(fc), exp, name)
                assert.deepEqual(m.ev.filter((x) => x[0] === 'error'), [], name)
            }
        })

        it('pm.resolve(thenable)之then以該物件為this呼叫, 其內拋錯者以該錯誤回覆; 監聽者等候pm者仍得其值', async() => {
            let self = null
            let v = {
                then(res) {
                    self = this
                    res('x')
                },
            }
            let got = null
            let a = await reqOf(async(pm) => {
                pm.resolve(v)
                got = await pm
            })
            await idle()
            assert.ok(self === v)
            assert.equal(got, 'x')
            assert.deepEqual(envOf(a.fc), { t: 'res', id: 'r1', state: 'success', output: 'x' })
            let b = await reqOf((pm) => pm.resolve({
                then: () => {
                    throw 'boom' // eslint-disable-line no-throw-literal
                },
            }))
            await idle()
            assert.deepEqual(envOf(b.fc), { t: 'res', id: 'r1', state: 'error', msg: 'boom' })
        })

        it('重複落定者以第一次為準: 其後之pm.resolve、pm.reject不讀取、不編碼', async() => {
            let n = 0
            let v = Object.defineProperty({}, 'then', {
                get: () => {
                    n += 1
                },
            })
            for (let [first, exp] of [
                [(pm) => pm.resolve('a'), { t: 'res', id: 'r1', state: 'success', output: 'a' }],
                [(pm) => pm.reject('a'), { t: 'res', id: 'r1', state: 'error', msg: 'a' }],
            ]) {
                let { fc } = await reqOf((pm) => {
                    first(pm)
                    pm.resolve(v)
                    pm.reject('b')
                })
                assert.deepEqual([fc.sent.length, envOf(fc)], [1, exp])
            }
            assert.equal(n, 0)
        })

        it('pm.resolve(帶then之函數)同Promise: 以其落定值回覆', async() => {
            let { fc } = await reqOf((pm) => pm.resolve(Object.assign(() => {}, { then: (res) => res({ a: 1 }) })))
            await idle()
            assert.deepEqual(envOf(fc), { t: 'res', id: 'r1', state: 'success', output: { a: 1 } })
        })

        it('pm.resolve(被拒絕之Promise): 其拒絕值與pm.reject之值同樣遮罩該請求之權杖', async() => {
            for (let give of [(pm, v) => pm.reject(v), (pm, v) => pm.resolve(Promise.reject(v))]) {
                let m = mkServer()
                let fc = createFakeConn()
                let h = m.ss.attach(fc.conn, { verified: true })
                m.wo.on('execute', (func, input, pm) => give(pm, 'denied for demo-token-1 only'))
                feed(h.onChunk, { t: 'req', id: 'r1', func: 'f', input: 1, authorization: 'Bearer demo-token-1' })
                await idle()
                await idle()
                let { state, msg } = envOf(fc)
                assert.equal(state, 'error')
                assert.match(msg, /^denied for .+ only$/)
                assert.ok(!msg.includes('demo-token-1'))
            }
        })

        it('pm.resolve(then之取值器拋錯者)以該錯誤回覆(同Promise之規則), 不懸置', async() => {
            let { fc } = await reqOf((pm) => pm.resolve(Object.defineProperty({}, 'then', {
                get: () => {
                    throw new Error('boom')
                }
            })))
            assert.equal(fc.sent.length, 1)
            assert.equal(envOf(fc).state, 'error')
        })

        for (let key of ['resolve', 'reject']) {
            it(`pm.${key}於請求已取消後: 不編碼輸出、不發error, 該回覆丟棄`, async() => {
                let n = 0
                let { fc, m } = await reqOf((pm, _, h) => {
                    feed(h.onChunk, { t: 'cancel', id: 'r1' })
                    pm[key]({
                        toJSON: () => {
                            n += 1
                            return 1n
                        }
                    })
                })
                assert.equal(fc.sent.length, 0)
                assert.equal(n, 0)
                assert.deepEqual(m.ev.filter((e) => e[0] === 'error'), [])
                assert.equal(m.tr.filter((x) => x.type === 'reply-dropped').length, 1)
            })
        }

        it('輸出不可序列化: 只發一則error並回覆invalid output; error監聽者內同步結束連線者不送出, reply-dropped恰一次', async() => {
            let a = await reqOf((pm) => pm.resolve(1n))
            assert.deepEqual(a.m.ev.filter((e) => e[0] === 'error'), [['error', 'invalid output: must be serializable']])
            assert.deepEqual(envOf(a.fc), { t: 'res', id: 'r1', state: 'error', msg: 'invalid output: must be serializable' })
            for (let how of ['onClose', 'cancel']) {
                let b = await reqOf((pm, m, h) => {
                    m.wo.on('error', () => {
                        if (how === 'onClose') {
                            h.onClose()
                        }
                        else {
                            feed(h.onChunk, { t: 'cancel', id: 'r1' })
                        }
                    })
                    pm.resolve(1n)
                })
                assert.equal(b.fc.sent.length, 0, how)
                assert.deepEqual(b.m.tr.filter((x) => x.type === 'reply-dropped').map((x) => x.id), ['r1'], how)
                assert.equal(b.m.timer.pending(), 0, how)
            }
        })

        //規格: R-CR-25「重查先於資料之錯誤，已結束者…不發error」, 回覆只記reply-dropped
        for (let [name, wrap] of [['物件', (v) => v], ['以物件落定之Promise', (v) => Promise.resolve(v)]]) {
            it(`pm.resolve(${name})之輸出於編碼途中(toJSON)請求被取消或連線結束: 不論可否序列化皆不發error、不送出, reply-dropped恰一次; 未結束者照舊`, async() => {
                for (let how of ['cancel', 'onClose', 'none']) {
                    for (let v of [1, 1n]) {
                        let n = 0
                        let { fc, m } = await reqOf((pm, _, h) => {
                            pm.resolve(wrap({
                                toJSON: () => {
                                    n += 1
                                    if (how === 'cancel') {
                                        feed(h.onChunk, { t: 'cancel', id: 'r1' })
                                    }
                                    if (how === 'onClose') {
                                        h.onClose()
                                    }
                                    return v
                                }
                            }))
                        })
                        let label = `${how} ${typeof v}`
                        let ended = how !== 'none'
                        let bad = typeof v === 'bigint'
                        assert.equal(n, 1, label)
                        assert.deepEqual(m.ev.filter((e) => e[0] === 'error'), ended || !bad ? [] : [['error', 'invalid output: must be serializable']], label)
                        assert.deepEqual(m.tr.filter((x) => x.type === 'reply-dropped').map((x) => x.id), ended ? ['r1'] : [], label)
                        assert.deepEqual(fc.sent.map((_, i) => envOf(fc, i).state), ended ? [] : [bad ? 'error' : 'success'], label)
                        assert.equal(m.timer.pending() > 0, !ended, label) //未結束者之回覆尚待ack
                    }
                }
            })
        }

        it('pushAll、pushTo後隨即改動資料, 送出者為呼叫當下之內容', async() => {
            let m = mkServer()
            let fc = createFakeConn()
            m.ss.attach(fc.conn, { verified: true })
            let o = { a: 1 }
            track(m.ss.pushAll(o))
            o.a = 2
            track(m.ss.pushTo('k1', o))
            o.a = 3
            await idle()
            assert.deepEqual([envOf(fc, 0).data, envOf(fc, 1).data], [{ a: 1 }, { a: 2 }])
        })
    })
})
