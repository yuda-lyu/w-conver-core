import assert from 'assert'
import { ERR_CODES, ACK_CODES, createClientSession, decodeEnvelope } from '../src/WConvercr.mjs'
import { mkPo, mkClient, createFakeConn, createLink, idle, chunksOf, feed, useViolationCheck } from './tools/fakeConn.mjs'
import createFakeTimer from './tools/fakeTimer.mjs'
import dumpAll from './tools/dumpAll.mjs'
import evem from 'wsemi/src/evem.mjs'


//客戶端會期層(createClientSession)之單元測試: 全部以記憶體假連線與假時鐘驅動, 不開真埠、不依賴真實時間
//單端案例以 mkClient 取得會期並手動模擬伺服端(onHello、onChunk、onDisconnect...); 少數案例以 createLink 與真實伺服端會期相連
//每案之標註(對應行為表之列)置於 it 之上一行; 本檔另於全部案例前後掛 unhandledRejection、uncaughtException 收集器與詞彙檢查, 於收尾一併斷言


//伺服端 hello(片長取協定最小值, 使一般輸入即可跨多片)
const HELLO = { v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 }

//made, 本案建立之單端會期(供收尾之詞彙檢查)
let made = []


//lab, 案名用之值標籤(不拋錯)
function lab(v) {
    try {
        let s = JSON.stringify(v)
        return s === undefined ? String(v) : s
    }
    catch (err) {
        return '(unprintable)'
    }
}


function protoKeys() {
    return Object.getOwnPropertyNames(Object.prototype).sort().join(',')
}


function concat(parts) {
    let n = 0
    for (let p of parts) {
        n += p.length
    }
    let r = new Uint8Array(n)
    let o = 0
    for (let p of parts) {
        r.set(p, o)
        o += p.length
    }
    return r
}


//track, 追蹤Promise之落定狀態(同時掛上拒絕處理, 使未被等待之Promise不成為未處理之拒絕)
function track(p) {
    let st = { p, state: 'pending', v: undefined }
    p.then((v) => {
        st.state = 'resolved'
        st.v = v
    }, (e) => {
        st.state = 'rejected'
        st.v = e
    })
    return st
}


//drain, 讓出事件迴圈至該Promise落定(至多n輪)
async function drain(st, n = 8) {
    for (let i = 0; i < n && st.state === 'pending'; i++) {
        await idle()
    }
}


async function rejects(st, v, msg = '') {
    await drain(st)
    assert.strictEqual(st.state, 'rejected', `${msg} 應 reject, 實際 ${st.state}`)
    assert.strictEqual(st.v, v, msg)
}


async function resolves(st, v, msg = '') {
    await drain(st)
    assert.strictEqual(st.state, 'resolved', `${msg} 應 resolve, 實際 ${st.state}(${String(st.v)})`)
    assert.deepStrictEqual(st.v, v, msg)
}


//setup, 建單端客戶端會期; o: opt(readSessionOpt之opt)、extra、conn(createFakeConn之over)、connect(false則不連線)、hello(false則不送hello, 物件則覆寫伺服端hello)
function setup(o = {}) {
    let logs = []
    let opt = { funLog: (label, safe, detail) => logs.push({ label, safe, detail }), ...(o.opt || {}) }
    let c = mkClient({ opt, extra: o.extra, timer: o.timer })
    let fc = createFakeConn(o.conn || {})
    let t = { ...c, fc, fcs: [fc], logs }
    made.push(t)
    if (o.connect !== false) {
        t.cs.onConnect(fc.conn)
        if (o.hello !== false) {
            t.cs.onHello({ ...HELLO, ...(o.hello || {}) })
        }
    }
    return t
}


//reconnect, 以新的假連線再次連上(傳輸重連): 先前之連線由呼叫端先以onDisconnect通報
function reconnect(t, over = {}, hello = true) {
    let fc = createFakeConn(over)
    t.fcs.push(fc)
    t.fc = fc
    t.cs.onConnect(fc.conn)
    if (hello) {
        t.cs.onHello({ ...HELLO })
    }
    return fc
}


function disc(t, code = 'disconnected', reason = 'disconnected') {
    t.cs.onDisconnect({ reason, code })
}


function evOf(t, name) {
    return t.ev.filter((e) => e[0] === name).map((e) => e.slice(1))
}


function trOf(t, type) {
    return t.tr.filter((x) => x.type === type)
}


function call(t, func, input, cbProgress, ropt) {
    return track(t.cs.execute(func, input, cbProgress, ropt))
}


function callPush(t, data, cbProgress, ropt) {
    return track(t.cs.push(data, cbProgress, ropt))
}


//msgsOf, 把假連線上記錄之片依訊息id分組(已送出全部片者解出封套)
function msgsOf(fc) {
    let order = []
    let map = new Map()
    for (let s of fc.sent) {
        let id = s.meta.id
        if (!map.has(id)) {
            map.set(id, [])
            order.push(id)
        }
        map.get(id).push(s)
    }
    return order.map((id) => {
        let chunks = map.get(id)
        let total = chunks[0].meta.total
        let complete = chunks.length === total
        let bytes = complete ? concat(chunks.map((c) => c.bytes)) : null
        return { id, chunks, total, complete, size: bytes ? bytes.length : null, env: complete ? decodeEnvelope(bytes) : null }
    })
}


function envsOf(fc, type) {
    return msgsOf(fc).filter((m) => m.env !== null && m.env.t === type).map((m) => m.env)
}


function lastReq(t) {
    return envsOf(t.fc, 'req').at(-1)
}


//ackAll, 對假連線上尚未ack之片依序回ack(ack會觸發續送, 故迴圈至無新片)
let ackedSet = new WeakSet()
function ackAll(fc, r = { ok: true }) {
    for (;;) {
        let todo = fc.sent.filter((s) => !ackedSet.has(s))
        if (todo.length === 0) {
            return
        }
        for (let s of todo) {
            ackedSet.add(s)
            s.ackCb(r)
        }
    }
}


//伺服端封套
let sidN = 0
function sid() {
    sidN += 1
    return `srv${sidN}`
}
function resEnv(id, output) {
    return { t: 'res', id, state: 'success', output }
}
function resErrEnv(id, msg) {
    return { t: 'res', id, state: 'error', msg }
}
function errEnv(id, code) {
    return { t: 'err', id, code }
}
function pushEnv(id, data, mode) {
    return { t: 'push', id, mode, data }
}


//push1, 直接對onChunk送一片並收ack
function push1(t, meta, bytes = new Uint8Array([1, 2, 3])) {
    let acks = []
    t.cs.onChunk(meta, bytes, (r) => acks.push(r))
    return acks
}


//startCall, 建立呼叫並完成送出與全部ack, 回傳{ st, req }
async function startCall(t, func = 'f', input = 1, cbProgress, ropt) {
    let st = call(t, func, input, cbProgress, ropt)
    await idle()
    ackAll(t.fc)
    return { st, req: lastReq(t) }
}


//vocabIssues, 詞彙檢查: error事件、connClose之reason、conn.close/terminate之reason一律屬ERR_CODES(固定詞彙表)
function vocabIssues(t) {
    let bad = []
    if (t.noVocab) {
        return bad
    }
    for (let e of t.ev) {
        if (e[0] === 'error' && (e.length !== 2 || ERR_CODES.indexOf(e[1]) < 0)) {
            bad.push(`error事件之參數不屬ERR_CODES: ${String(e[1])}`)
        }
        if (e[0] === 'connClose' && (ERR_CODES.indexOf(e[1]) < 0 || e[1] === 'can not connect')) {
            bad.push(`connClose之reason不屬ERR_CODES: ${String(e[1])}`)
        }
    }
    for (let fc of t.fcs) {
        for (let r of [...fc.closes, ...fc.terminates]) {
            if (ERR_CODES.indexOf(r) < 0 || r === 'can not connect') {
                bad.push(`conn.close/terminate之reason不屬ERR_CODES: ${String(r)}`)
            }
        }
    }
    return bad
}


describe('unit-session-client', function() {

    useViolationCheck()

    let leaks = []
    let vocabBad = []
    let cur = ''
    let hRej = null
    let hExc = null

    //每案前後掛 unhandledRejection、uncaughtException 收集器(測後還原); 收集之結果於全部案例後斷言(列出肇事案例)
    beforeEach(function() {
        cur = this.currentTest.fullTitle()
        made = []
        hRej = (e) => leaks.push({ title: cur, kind: 'unhandledRejection', msg: String(e && e.message !== undefined ? e.message : e) })
        hExc = (e) => leaks.push({ title: cur, kind: 'uncaughtException', msg: String(e && e.message !== undefined ? e.message : e) })
        process.on('unhandledRejection', hRej)
        process.on('uncaughtException', hExc)
    })

    afterEach(async function() {
        await idle()
        await idle()
        process.off('unhandledRejection', hRej)
        process.off('uncaughtException', hExc)
        for (let t of made) {
            for (let s of vocabIssues(t)) {
                vocabBad.push(`${cur}: ${s}`)
            }
        }
    })

    after(function() {
        assert.deepStrictEqual(leaks, [], '全部案例之執行期間不得有 unhandled rejection 或 uncaught exception')
        assert.deepStrictEqual(vocabBad, [], 'error 事件、connClose 與 conn.close/terminate 之 reason 一律屬固定詞彙表')
    })

    //collectLeaks, 執行fn後讓出事件迴圈兩次, 回傳其間收集到之未處理拒絕與未捕捉例外(並自全域收集中移除, 由本案自行斷言)
    async function collectLeaks(fn) {
        let n = leaks.length
        await fn()
        await idle()
        await idle()
        return leaks.splice(n)
    }


    describe('onConnect', function() {

        //§7.3(11) 第 1 列
        it('起 hello 計時: 逾時前不動作, 逾時發 error(protocol version mismatch)並永久關閉(視同 hello 不合), 計時事件可由 trace 觀察', async() => {
            let t = setup({ hello: false, opt: { ackTimeoutMs: 5000 } })
            assert.strictEqual(t.timer.pending(), 1, 'onConnect 起一個 hello 計時')
            t.timer.advance(4999)
            assert.strictEqual(trOf(t, 'hello-timeout').length, 0)
            assert.deepStrictEqual(t.fc.closes, [])
            assert.deepStrictEqual(evOf(t, 'error'), [])
            t.timer.advance(1)
            assert.strictEqual(trOf(t, 'hello-timeout').length, 1, '逾時時 trace hello-timeout')
            assert.deepStrictEqual(evOf(t, 'error'), [['protocol version mismatch']], '視同 hello 不合')
            assert.deepStrictEqual(t.fc.closes, ['protocol version mismatch'], '永久關閉並以固定詞彙關閉該連線')
            assert.deepStrictEqual(evOf(t, 'connClose'), [['protocol version mismatch']])
            assert.strictEqual(t.timer.pending(), 0)
            await rejects(call(t, 'f', 1), 'protocol version mismatch', '其後之呼叫以該碼 reject')
        })

        //§7.3(11) 第 1 列
        it('hello 逾時時, 等待 hello 之排隊呼叫亦以 protocol version mismatch 落定', async() => {
            let t = setup({ connect: false, opt: { ackTimeoutMs: 2000 } })
            let a = call(t, 'f', 1)
            await idle()
            t.cs.onConnect(t.fc.conn)
            t.timer.advance(2000)
            await rejects(a, 'protocol version mismatch')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 1 列
        it('hello 到達即取消 hello 計時; 傳輸中斷亦清除之(連線已斷者不殘留計時器)', function() {
            let t = setup({ hello: false })
            assert.strictEqual(t.timer.pending(), 1)
            t.cs.onHello({ ...HELLO })
            assert.strictEqual(t.timer.pending(), 0, 'hello 到達後無計時器')
            t.timer.advance(1e7)
            assert.deepStrictEqual(t.fc.closes, [])
            assert.strictEqual(trOf(t, 'hello-timeout').length, 0)

            let fc2 = reconnect(t, {}, false)
            assert.strictEqual(t.timer.pending(), 1)
            disc(t)
            assert.strictEqual(t.timer.pending(), 0, '連線已斷之 hello 計時器亦須清除')
            t.timer.advance(1e7)
            assert.deepStrictEqual(fc2.closes, [], '中斷為暫時, 不因舊連線之 hello 計時而永久關閉')
            assert.deepStrictEqual(evOf(t, 'error'), [])
        })

        //§7.3(11) 第 1 列
        it('onConnect 之連線物件不合: 同步拋錯 invalid conn, 且不改變狀態(不起計時、不關閉)', function() {
            let t = setup({ connect: false })
            let bads = [
                null, undefined, 'x', 5, true, [], {},
                { sendChunk: () => true },
                { close: () => {} },
                { sendChunk: 1, close: () => {} },
                { sendChunk: () => true, close: 'x' },
            ]
            for (let c of bads) {
                assert.throws(() => t.cs.onConnect(c), (e) => e instanceof Error && e.message === 'invalid conn: must have sendChunk and close functions')
            }
            assert.strictEqual(t.timer.pending(), 0)
            //只需 sendChunk 與 close(terminate、sendControl 非必要)
            t.cs.onConnect({ sendChunk: () => true, close: () => {} })
            assert.strictEqual(t.timer.pending(), 1)
        })

        //§7.3(11) 第 1 列
        it('已永久關閉後再連上: 立即以關閉碼關閉該連線, 不起計時、hello 被忽略(不發 connOpen)', function() {
            let makers = [
                ['closed', (t) => t.cs.close()],
                ['permission denied', (t) => t.cs.onDenied()],
                ['timeout', (t) => t.cs.shutdown('timeout')],
            ]
            for (let [code, fn] of makers) {
                let t = setup({ connect: false })
                fn(t)
                t.cs.onConnect(t.fc.conn)
                assert.deepStrictEqual(t.fc.closes, [code], `${code}: 新連線立即被關閉`)
                assert.strictEqual(t.timer.pending(), 0)
                t.cs.onHello({ ...HELLO })
                assert.deepStrictEqual(evOf(t, 'connOpen'), [], 'hello 被忽略')
            }
        })

        //§7.3(11) 第 1 列
        it('先前之連線未通報中斷即再次 onConnect: 視為已中斷(在途 disconnected), 本次連線須重新握手後才送出', async() => {
            let t = setup()
            let a = call(t, 'f', 1)
            await idle()
            ackAll(t.fc)
            let fc1 = t.fc
            let fc2 = reconnect(t, {}, false)
            await rejects(a, 'disconnected', '舊連線之在途呼叫')
            assert.deepStrictEqual(evOf(t, 'connClose'), [['disconnected']])
            let b = call(t, 'g', 2)
            await idle()
            assert.strictEqual(b.state, 'pending')
            assert.strictEqual(fc2.sent.length, 0, '本次連線尚未收 hello, 不得送出')
            t.cs.onHello({ ...HELLO })
            await idle()
            ackAll(fc2)
            assert.strictEqual(envsOf(fc2, 'req').length, 1)
            assert.strictEqual(envsOf(fc2, 'req')[0].func, 'g')
            assert.strictEqual(fc1.sent.length, 1, '舊連線不再送出')
            t.cs.shutdown('closed')
            await rejects(b, 'closed')
            assert.strictEqual(t.timer.pending(), 0)
        })

    })


    describe('onHello', function() {

        //§7.3(11) 第 2 列
        it('合法 hello: 發 connOpen(hello 前不發), 喚醒等待 hello 之呼叫使其送出', async() => {
            let t = setup({ hello: false })
            let a = call(t, 'f', 1)
            await idle()
            assert.deepStrictEqual(evOf(t, 'connOpen'), [], 'hello 通過前不發 connOpen')
            assert.strictEqual(t.fc.sent.length, 0, 'hello 前不得送出')
            t.cs.onHello({ ...HELLO })
            assert.deepStrictEqual(evOf(t, 'connOpen'), [[]], 'hello 通過後發 connOpen 一次')
            await idle()
            ackAll(t.fc)
            let req = lastReq(t)
            assert.strictEqual(req.func, 'f')
            feed(t.cs.onChunk, resEnv(req.id, 'ok'))
            await resolves(a, 'ok')
        })

        //§7.3(11) 第 2 列
        it('合法 hello 之邊界與附加鍵: 片長 16384 與 1048576、maxMessageBytes 等於 chunkBytes 或極大、含傳輸層附加鍵皆接受', function() {
            let oks = [
                { v: 2, chunkBytes: 16384, maxMessageBytes: 16384 },
                { v: 2, chunkBytes: 1048576, maxMessageBytes: 1048576 },
                { v: 2, chunkBytes: 16384, maxMessageBytes: Number.MAX_SAFE_INTEGER },
                { ...HELLO, t: 'hello', heartbeatMs: 25000 },
            ]
            for (let h of oks) {
                let t = setup({ hello: false })
                t.cs.onHello(h)
                assert.deepStrictEqual(evOf(t, 'error'), [], JSON.stringify(h))
                assert.deepStrictEqual(evOf(t, 'connOpen'), [[]], JSON.stringify(h))
                assert.deepStrictEqual(t.fc.closes, [])
            }
        })

        //§7.3(11) 第 2 列
        it('不合之 hello(型別、版本、片長、訊息上限、讀取拋錯、已撤銷之 Proxy): 不拋出, 發 error(protocol version mismatch)並永久關閉', async() => {
            let throwing = {}
            Object.defineProperty(throwing, 'v', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            throwing.chunkBytes = 16384
            throwing.maxMessageBytes = 16384
            let rv = Proxy.revocable({}, {})
            rv.revoke()
            class H {
                constructor() {
                    this.v = 2
                    this.chunkBytes = 16384
                    this.maxMessageBytes = 16384
                }
            }
            let bads = [
                ['undefined', undefined], ['null', null], ['字串', 'hello'], ['數字', 2], ['陣列', [2, 16384, 1048576]], ['函數', () => {}], ['class 實例', new H()],
                ['空物件', {}],
                ['缺 chunkBytes', { v: 2, maxMessageBytes: 1048576 }],
                ['缺 maxMessageBytes', { v: 2, chunkBytes: 16384 }],
                ['缺 v', { chunkBytes: 16384, maxMessageBytes: 1048576 }],
                ['v 為 1', { ...HELLO, v: 1 }], ['v 為 3', { ...HELLO, v: 3 }], ['v 為字串 2', { ...HELLO, v: '2' }], ['v 為 2.5', { ...HELLO, v: 2.5 }], ['v 為 null', { ...HELLO, v: null }],
                ['chunkBytes 為 0', { ...HELLO, chunkBytes: 0 }],
                ['chunkBytes 為負', { ...HELLO, chunkBytes: -16384 }],
                ['chunkBytes 為 16383(小於 16384)', { ...HELLO, chunkBytes: 16383 }],
                ['chunkBytes 為 1048577(超過 1048576)', { ...HELLO, chunkBytes: 1048577 }],
                ['chunkBytes 為小數', { ...HELLO, chunkBytes: 16384.5 }],
                ['chunkBytes 為 NaN', { ...HELLO, chunkBytes: NaN }],
                ['chunkBytes 為 Infinity', { ...HELLO, chunkBytes: Infinity }],
                ['chunkBytes 為數字字串', { ...HELLO, chunkBytes: '16384' }],
                ['chunkBytes 為 null', { ...HELLO, chunkBytes: null }],
                ['chunkBytes 為非安全整數', { ...HELLO, chunkBytes: 2 ** 53 }],
                ['maxMessageBytes 小於 chunkBytes', { v: 2, chunkBytes: 65536, maxMessageBytes: 65535 }],
                ['maxMessageBytes 為 0', { ...HELLO, maxMessageBytes: 0 }],
                ['maxMessageBytes 為負', { ...HELLO, maxMessageBytes: -1 }],
                ['maxMessageBytes 為小數', { ...HELLO, maxMessageBytes: 1048576.5 }],
                ['maxMessageBytes 為 NaN', { ...HELLO, maxMessageBytes: NaN }],
                ['maxMessageBytes 為 Infinity', { ...HELLO, maxMessageBytes: Infinity }],
                ['maxMessageBytes 為數字字串', { ...HELLO, maxMessageBytes: '1048576' }],
                ['maxMessageBytes 為 null', { ...HELLO, maxMessageBytes: null }],
                ['maxMessageBytes 為非安全整數', { ...HELLO, maxMessageBytes: 2 ** 53 }],
                ['欄位讀取拋錯', throwing],
                ['已撤銷之 Proxy', rv.proxy],
            ]
            for (let [name, h] of bads) {
                let t = setup({ hello: false })
                let a = call(t, 'f', 1)
                await idle()
                assert.doesNotThrow(() => t.cs.onHello(h), name)
                assert.deepStrictEqual(evOf(t, 'error'), [['protocol version mismatch']], name)
                assert.deepStrictEqual(evOf(t, 'connOpen'), [], name)
                assert.deepStrictEqual(t.fc.closes, ['protocol version mismatch'], name)
                await rejects(a, 'protocol version mismatch', `${name}: 排隊呼叫以該碼落定`)
                await rejects(call(t, 'g', 1), 'protocol version mismatch', `${name}: 其後之呼叫`)
                assert.strictEqual(t.timer.pending(), 0, name)
                assert.strictEqual(t.fc.sent.length, 0, name)
            }
        })

        //§7.3(11) 第 2 列
        it('已收 hello、尚未連線、已永久關閉時之 hello 一律忽略(不改變狀態、不發事件)', async() => {
            //已收 hello: 其後之不合 hello 與不同片長之 hello 皆忽略
            let t = setup()
            t.cs.onHello({ v: 1 })
            t.cs.onHello({ ...HELLO, chunkBytes: 32768 })
            assert.deepStrictEqual(evOf(t, 'error'), [])
            assert.deepStrictEqual(evOf(t, 'connOpen'), [[]], 'connOpen 只發一次')
            assert.deepStrictEqual(t.fc.closes, [])
            let a = call(t, 'f', 'x'.repeat(40000))
            await idle()
            ackAll(t.fc)
            let m = msgsOf(t.fc)[0]
            assert.ok(m.chunks.every((c) => c.bytes.length <= 16384), '外送片長仍依第一個 hello(16384)')

            //尚未連線
            let t2 = setup({ connect: false })
            t2.cs.onHello({ ...HELLO })
            t2.cs.onHello(null)
            assert.deepStrictEqual(t2.ev, [])
            //已永久關閉
            let t3 = setup({ hello: false })
            t3.cs.close()
            t3.ev.length = 0
            t3.cs.onHello({ ...HELLO })
            t3.cs.onHello(null)
            assert.deepStrictEqual(t3.ev, [])
            t.cs.close()
            await rejects(a, 'closed')
        })

        //§7.3(11) 第 2 列
        it('hello 帶 __proto__ 等鍵: 只取 v、chunkBytes、maxMessageBytes, 不汙染原型', function() {
            let before = protoKeys()
            let h = JSON.parse('{"v":2,"chunkBytes":16384,"maxMessageBytes":1048576,"__proto__":{"polluted":true},"constructor":{"prototype":{"polluted2":true}}}')
            let t = setup({ hello: false })
            t.cs.onHello(h)
            assert.deepStrictEqual(evOf(t, 'connOpen'), [[]])
            assert.strictEqual(({}).polluted, undefined)
            assert.strictEqual(({}).polluted2, undefined)
            assert.strictEqual(protoKeys(), before)
        })

        //§7.3(11) 第 2 列
        it('每次連線須各自 hello: 重連後 hello 再發 connOpen', function() {
            let t = setup()
            disc(t)
            reconnect(t, {}, true)
            assert.deepStrictEqual(evOf(t, 'connOpen'), [[], []])
            assert.deepStrictEqual(evOf(t, 'connClose'), [['disconnected']])
        })

    })


    describe('onChunk', function() {

        //§7.3(11) 第 3 列
        it('res(success): 單片回覆以 output resolve 並回 ack ok', async() => {
            let t = setup()
            let { st, req } = await startCall(t, 'f', 1)
            let acks = feed(t.cs.onChunk, resEnv(req.id, { a: [1, 2] }))
            assert.deepStrictEqual(acks, [{ ok: true }])
            await resolves(st, { a: [1, 2] })
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 3 列
        it('res 多片: 中途片回 ack ok 且尚未落定, 末片完成後 resolve 原值', async() => {
            let t = setup()
            let { st, req } = await startCall(t)
            let out = 'y'.repeat(40000)
            let cs = chunksOf(resEnv(req.id, out), 16384)
            assert.ok(cs.length >= 3)
            let acks = []
            for (let c of cs.slice(0, -1)) {
                t.cs.onChunk(c.meta, c.bytes, (r) => acks.push(r))
            }
            await idle()
            assert.strictEqual(st.state, 'pending', '末片未到前不得落定')
            let last = cs.at(-1)
            t.cs.onChunk(last.meta, last.bytes, (r) => acks.push(r))
            assert.deepStrictEqual(acks, cs.map(() => ({ ok: true })))
            await resolves(st, out)
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 3 列
        it('res(error): 伺服端 pm.reject 之值(msg)原樣 reject', async() => {
            let vals = ['boom', '', 'handler error', { code: 7, list: [1, 2] }, undefined]
            for (let v of vals) {
                let t = setup()
                let { st, req } = await startCall(t)
                feed(t.cs.onChunk, resErrEnv(req.id, v))
                await drain(st)
                assert.strictEqual(st.state, 'rejected')
                assert.deepStrictEqual(st.v, v)
            }
        })

        //§7.3(11) 第 3 列
        it('err 封套: code 屬 ACK_CODES 者以該碼 reject; 不屬者(含非字串、原型鍵名)以 protocol error 落定', async() => {
            for (let code of ACK_CODES) {
                let t = setup()
                let { st, req } = await startCall(t)
                assert.deepStrictEqual(feed(t.cs.onChunk, errEnv(req.id, code)), [{ ok: true }])
                await rejects(st, code, code)
            }
            let others = ['disconnected', 'closed', 'timeout', 'whatever', '', '__proto__', 'constructor', 123, null, { a: 1 }, ['protocol error']]
            for (let code of others) {
                let t = setup()
                let { st, req } = await startCall(t)
                feed(t.cs.onChunk, errEnv(req.id, code))
                await rejects(st, 'protocol error', `code=${JSON.stringify(code)}`)
            }
        })

        //§7.3(11) 第 3 列
        it('res 之 state 非 success、error: 以 protocol error 落定並計違規', async() => {
            let t = setup()
            let { st, req } = await startCall(t)
            let acks = feed(t.cs.onChunk, { t: 'res', id: req.id, state: '__proto__', output: 1 })
            assert.deepStrictEqual(acks, [{ ok: true }])
            await rejects(st, 'protocol error')
            assert.strictEqual(trOf(t, 'protocol-violation').length, 1)
        })

        //§7.3(11) 第 3 列, §7.3(11) 第 8 列
        it('未知 id 之 res、err 靜默丟棄(ack ok, 非違規): 含已落定(逾時)呼叫之遲到回覆, 重複多次亦不致關閉連線', async() => {
            let t = setup({ opt: { timeout: 1000 } })
            let { st, req } = await startCall(t)
            t.timer.advance(1000)
            await rejects(st, 'timeout')
            let late = [resEnv(req.id, 'late'), errEnv(req.id, 'handler error'), resEnv('nobody', 1), errEnv('nobody2', 'server busy'), resEnv('__proto__', 1), resEnv('constructor', 1)]
            for (let i = 0; i < 3; i++) {
                for (let env of late) {
                    assert.deepStrictEqual(feed(t.cs.onChunk, env), [{ ok: true }])
                }
            }
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0, '不計違規')
            assert.deepStrictEqual(t.fc.closes, [])
            assert.deepStrictEqual(evOf(t, 'error'), [])
            //連線仍可用
            let b = await startCall(t, 'g', 2)
            feed(t.cs.onChunk, resEnv(b.req.id, 'ok'))
            await resolves(b.st, 'ok')
        })

        //§7.3(11) 第 3 列
        it('伺服端對 push 之 id 回 res: 不是 execute, 視同未知回覆而丟棄(ack ok), 該 push 不因此落定、不計違規', async() => {
            let t = setup()
            let st = callPush(t, 'x'.repeat(100000))
            await idle()
            let id = t.fc.sent[0].meta.id
            assert.deepStrictEqual(feed(t.cs.onChunk, resEnv(id, 'oops')), [{ ok: true }])
            assert.deepStrictEqual(feed(t.cs.onChunk, errEnv(id, 'server busy')), [{ ok: true }])
            await idle()
            assert.strictEqual(st.state, 'pending')
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0)
            ackAll(t.fc)
            await resolves(st, undefined)
        })

        //§7.3(11) 第 3 列
        it('push 封套: 發 serverPush(data, { mode }) 且 ctx 為凍結物件; mode 不合或缺者為 deliver', async() => {
            let t = setup()
            let cases = [
                ['broadcast', 'broadcast'], ['deliver', 'deliver'],
                [undefined, 'deliver'], ['BROADCAST', 'deliver'], ['x', 'deliver'], [5, 'deliver'], [null, 'deliver'], ['', 'deliver'], ['__proto__', 'deliver'],
            ]
            for (let [mode, exp] of cases) {
                let acks = feed(t.cs.onChunk, pushEnv(sid(), { n: 1 }, mode))
                assert.deepStrictEqual(acks, [{ ok: true }])
                let e = evOf(t, 'serverPush').at(-1)
                assert.deepStrictEqual(e[0], { n: 1 })
                assert.deepStrictEqual(e[1], { mode: exp }, `mode=${String(mode)}`)
                assert.ok(Object.isFrozen(e[1]), 'ctx 為凍結物件')
            }
            //假值之 data 原樣
            for (let d of [0, false, '', null]) {
                feed(t.cs.onChunk, pushEnv(sid(), d, 'deliver'))
                assert.deepStrictEqual(evOf(t, 'serverPush').at(-1)[0], d)
            }
            //多片 push
            let big = 'z'.repeat(40000)
            let acks = feed(t.cs.onChunk, pushEnv(sid(), big, 'broadcast'), 16384)
            assert.ok(acks.length >= 3 && acks.every((a) => a.ok === true))
            assert.strictEqual(evOf(t, 'serverPush').at(-1)[0], big)
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0)
        })

        //§7.3(11) 第 3 列
        it('封套 id 與片 id 不同、封套種類不是 res/push/err、位元組解不開: ack protocol error, 該 execute 以 protocol error 落定, 並計違規', async() => {
            let cases = [
                ['封套 id 與片 id 不同', (id) => chunksOf(resEnv('otherid', 1), 16384, id)],
                ['伺服端不得送 req', (id) => chunksOf({ t: 'req', id, func: 'f', input: 1 }, 16384, id)],
                ['伺服端不得送 cancel', (id) => chunksOf({ t: 'cancel', id }, 16384, id)],
                ['位元組解不開', (id) => [{ meta: { id, seq: 0, total: 1 }, bytes: new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8, 9]) }]],
            ]
            for (let [name, mk] of cases) {
                let t = setup()
                let { st, req } = await startCall(t)
                let acks = []
                for (let c of mk(req.id)) {
                    t.cs.onChunk(c.meta, c.bytes, (r) => acks.push(r))
                }
                assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }], name)
                await rejects(st, 'protocol error', name)
                assert.strictEqual(trOf(t, 'protocol-violation').length, 1, name)
            }
        })

        //§7.3(11) 第 3 列, §7.3(11) 第 8 列
        it('未收 hello 即收到資料片: ack protocol error 並計違規, 累計 3 次永久關閉', function() {
            let t = setup({ hello: false })
            let env = resEnv('abc', 1)
            for (let i = 1; i <= 2; i++) {
                assert.deepStrictEqual(feed(t.cs.onChunk, env), [{ ok: false, code: 'protocol error' }])
                assert.deepStrictEqual(t.fc.closes, [], `第 ${i} 次違規尚不關閉`)
            }
            assert.deepStrictEqual(feed(t.cs.onChunk, env), [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(t.fc.closes, ['protocol error'])
            assert.deepStrictEqual(evOf(t, 'error'), [['protocol error']])
        })

        //§7.3(11) 第 3 列, §7.3(11) 第 8 列
        it('每片須帶 ack 函數, 缺或非函數者計違規(不拋出)', function() {
            let t = setup()
            let env = resEnv('abc', 1)
            let c = chunksOf(env, 16384)[0]
            for (let ack of [undefined, null, 'x', 5, {}]) {
                let t2 = setup()
                assert.doesNotThrow(() => t2.cs.onChunk(c.meta, c.bytes, ack))
                assert.strictEqual(trOf(t2, 'protocol-violation').length, 1)
            }
            t.cs.onChunk(c.meta, c.bytes)
            t.cs.onChunk(c.meta, c.bytes)
            assert.deepStrictEqual(t.fc.closes, [])
            t.cs.onChunk(c.meta, c.bytes)
            assert.deepStrictEqual(t.fc.closes, ['protocol error'])
        })

        //§7.3(11) 第 3 列
        it('ack 函數本身拋錯或回傳被拒絕之 Promise: 不外洩, 且不影響落定', async() => {
            let t = setup()
            let { st, req } = await startCall(t)
            let c = chunksOf(resEnv(req.id, 'ok'), 16384)[0]
            let leakList = await collectLeaks(async() => {
                t.cs.onChunk(c.meta, c.bytes, () => {
                    throw new Error('ack boom')
                })
                await idle()
            })
            assert.deepStrictEqual(leakList, [])
            await resolves(st, 'ok')

            let t2 = setup()
            let b = await startCall(t2)
            let c2 = chunksOf(resEnv(b.req.id, 'ok2'), 16384)[0]
            let leakList2 = await collectLeaks(async() => {
                t2.cs.onChunk(c2.meta, c2.bytes, () => Promise.reject(new Error('ack reject')))
                await idle()
            })
            assert.deepStrictEqual(leakList2, [])
            await resolves(b.st, 'ok2')
        })

        //§7.3(11) 第 3 列
        it('回覆被拒收(超量)者該 execute 以拒收碼 message too large 落定, 回 ack 拒收碼, 且不計違規(伺服端不知客戶端上限)', async() => {
            //client 之 maxMessageBytes 20000 → 片數上限 2; 回覆 3 片
            let t = setup({ opt: { chunkBytes: 16384, maxMessageBytes: 20000 } })
            for (let i = 0; i < 4; i++) {
                let { st, req } = await startCall(t, 'f', i)
                let cs = chunksOf(resEnv(req.id, 'q'.repeat(40000)), 16384)
                assert.strictEqual(cs.length, 3)
                let acks = []
                t.cs.onChunk(cs[0].meta, cs[0].bytes, (r) => acks.push(r))
                assert.deepStrictEqual(acks, [{ ok: false, code: 'message too large' }])
                await rejects(st, 'message too large', '不等閒置逾時, 即以拒收碼落定')
                //其後之片(送端視窗內已送出者)回原碼且不計違規
                for (let c of cs.slice(1)) {
                    t.cs.onChunk(c.meta, c.bytes, (r) => acks.push(r))
                }
                assert.ok(acks.slice(1).every((a) => a.ok === false && a.code === 'message too large'))
            }
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0, 'message too large 不計違規')
            assert.deepStrictEqual(t.fc.closes, [], '連線不因此關閉')
            let ok = await startCall(t, 'g', 1)
            feed(t.cs.onChunk, resEnv(ok.req.id, 1))
            await resolves(ok.st, 1)
        })

        //§7.3(11) 第 3 列
        it('回覆被拒收(畸形首片、組裝中則數超量)者該 execute 以拒收碼落定: protocol error 計違規, too many pending 不計', async() => {
            let t = setup()
            let a = await startCall(t)
            let acks = push1(t, { id: a.req.id, seq: 1, total: 3 })
            assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }], '首片 seq 須為 0')
            await rejects(a.st, 'protocol error')
            assert.strictEqual(trOf(t, 'protocol-violation').length, 1)

            //maxPendingPerConn=1: 第二筆多片回覆之首片被拒(too many pending), 非違規
            let t2 = setup({ opt: { maxPendingPerConn: 1 } })
            let c1 = await startCall(t2, 'f', 1)
            let c2 = await startCall(t2, 'g', 2)
            let r1 = chunksOf(resEnv(c1.req.id, 'a'.repeat(40000)), 16384)
            let r2 = chunksOf(resEnv(c2.req.id, 'b'.repeat(40000)), 16384)
            assert.deepStrictEqual(push1(t2, r1[0].meta, r1[0].bytes), [{ ok: true }])
            let acks2 = push1(t2, r2[0].meta, r2[0].bytes)
            assert.deepStrictEqual(acks2, [{ ok: false, code: 'too many pending' }])
            await rejects(c2.st, 'too many pending')
            assert.strictEqual(c1.st.state, 'pending', '另一筆不受影響')
            assert.strictEqual(trOf(t2, 'protocol-violation').length, 0)
        })

        //§7.3(11) 第 3 列
        it('回覆組裝中該呼叫已落定(abort): 其後之回覆片回拒收碼 protocol error 且不計違規', async() => {
            let t = setup()
            let ac = new AbortController()
            let { st, req } = await startCall(t, 'f', 1, undefined, { signal: ac.signal })
            let cs = chunksOf(resEnv(req.id, 'w'.repeat(60000)), 16384)
            assert.ok(cs.length >= 4)
            assert.deepStrictEqual(push1(t, cs[0].meta, cs[0].bytes), [{ ok: true }])
            ac.abort('stop')
            await rejects(st, 'stop')
            ackAll(t.fc) //取消封套之 ack
            for (let i = 0; i < 2; i++) {
                for (let c of cs.slice(1)) {
                    let acks = push1(t, c.meta, c.bytes)
                    assert.strictEqual(acks.length, 1)
                    assert.strictEqual(acks[0].ok, false)
                }
            }
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0, '其視窗內之後續片不計違規')
            assert.deepStrictEqual(t.fc.closes, [])
        })

        //§7.3(11) 第 3 列, §7.3(11) 第 8 列
        it('惡意片標頭(id、seq、total、讀取拋錯、非物件): 回拒收碼, 不拋出、不汙染原型, 單次違規不關閉連線', function() {
            let getterId = {}
            Object.defineProperty(getterId, 'id', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            getterId.seq = 0
            getterId.total = 1
            let rv = Proxy.revocable({}, {})
            rv.revoke()
            let PE = 'protocol error'
            let TL = 'message too large'
            let bads = [
                ['meta 為 null', null, PE], ['meta 為字串', 'x', PE], ['meta 為陣列', [], PE], ['meta 為數字', 7, PE], ['meta 為已撤銷之 Proxy', rv.proxy, PE],
                ['id 讀取拋錯', getterId, PE],
                ['id 缺', { seq: 0, total: 1 }, PE], ['id 為空字串', { id: '', seq: 0, total: 1 }, PE],
                ['id 65 字', { id: 'a'.repeat(65), seq: 0, total: 1 }, PE], ['id 十萬字', { id: 'a'.repeat(100000), seq: 0, total: 1 }, PE],
                ['id 含空白', { id: 'a b', seq: 0, total: 1 }, PE], ['id 路徑字樣', { id: '../x', seq: 0, total: 1 }, PE],
                ['id 為數字', { id: 123, seq: 0, total: 1 }, PE], ['id 為物件', { id: {}, seq: 0, total: 1 }, PE],
                ['seq 為 -1', { id: 'a1', seq: -1, total: 1 }, PE], ['seq 為小數', { id: 'a1', seq: 0.5, total: 1 }, PE], ['seq 為 NaN', { id: 'a1', seq: NaN, total: 1 }, PE],
                ['seq 為 Infinity', { id: 'a1', seq: Infinity, total: 1 }, PE], ['seq 為字串', { id: 'a1', seq: '0', total: 1 }, PE], ['seq 缺', { id: 'a1', total: 1 }, PE],
                ['seq 等於 total', { id: 'a1', seq: 1, total: 1 }, PE], ['seq 大於 total', { id: 'a1', seq: 5, total: 2 }, PE],
                ['total 為 0', { id: 'a1', seq: 0, total: 0 }, PE], ['total 為負', { id: 'a1', seq: 0, total: -3 }, PE], ['total 為小數', { id: 'a1', seq: 0, total: 1.5 }, PE],
                ['total 為 NaN', { id: 'a1', seq: 0, total: NaN }, PE], ['total 為 Infinity', { id: 'a1', seq: 0, total: Infinity }, PE], ['total 為 -Infinity', { id: 'a1', seq: 0, total: -Infinity }, PE],
                ['total 為字串', { id: 'a1', seq: 0, total: '1' }, PE], ['total 缺', { id: 'a1', seq: 0 }, PE], ['total 為非安全整數', { id: 'a1', seq: 0, total: 2 ** 53 }, PE],
                ['total 為最大安全整數', { id: 'a1', seq: 0, total: Number.MAX_SAFE_INTEGER }, TL], ['total 為 2^31', { id: 'a1', seq: 0, total: 2 ** 31 }, TL], ['total 為 1e9', { id: 'a1', seq: 0, total: 1e9 }, TL],
                ['首片 seq 非 0', { id: 'a1', seq: 1, total: 3 }, PE],
            ]
            for (let [name, meta, code] of bads) {
                let t = setup()
                let before = protoKeys()
                let acks
                assert.doesNotThrow(() => {
                    acks = push1(t, meta)
                }, name)
                assert.deepStrictEqual(acks, [{ ok: false, code }], name)
                assert.strictEqual(protoKeys(), before, name)
                assert.strictEqual(({}).polluted, undefined)
                assert.deepStrictEqual(t.fc.closes, [], `${name}: 單次違規不關閉`)
                assert.strictEqual(trOf(t, 'protocol-violation').length, code === TL ? 0 : 1, `${name}: 過大屬容量差異不計違規, 其餘計違規`)
            }
        })

        //§7.3(11) 第 3 列
        it('惡意酬載(型別不合、空、超過 chunkBytes、已撤銷之 Proxy): ack protocol error, 不拋出', function() {
            let rv = Proxy.revocable({}, {})
            rv.revoke()
            let ab = new ArrayBuffer(8)
            let bads = [
                ['null', null], ['字串', 'abc'], ['陣列', [1, 2, 3]], ['物件', { length: 3 }], ['數字', 5], ['空 Uint8Array', new Uint8Array(0)],
                ['已撤銷之 Proxy', rv.proxy], ['超過 chunkBytes', new Uint8Array(16385)],
            ]
            for (let [name, payload] of bads) {
                let t = setup({ opt: { chunkBytes: 16384 } })
                let acks
                assert.doesNotThrow(() => {
                    acks = push1(t, { id: 'okid', seq: 0, total: 1 }, payload)
                }, name)
                assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }], name)
            }
            //ArrayBuffer 為合法酬載之型別之一(內容解不開者仍為 protocol error 而非拋錯)
            let t = setup()
            assert.deepStrictEqual(push1(t, { id: 'okid', seq: 0, total: 1 }, ab), [{ ok: false, code: 'protocol error' }])
        })

        //§7.3(11) 第 3 列
        it('惡意 id(__proto__、constructor 等合 id 格式者)之 res 與 push: 靜默丟棄或正常投遞, 不汙染原型、不拋出', async() => {
            let t = setup()
            let before = protoKeys()
            for (let id of ['__proto__', 'constructor', 'toString', 'hasOwnProperty', 'valueOf', 'prototype']) {
                assert.deepStrictEqual(feed(t.cs.onChunk, resEnv(id, 1)), [{ ok: true }], id)
                assert.deepStrictEqual(feed(t.cs.onChunk, errEnv(id, 'server busy')), [{ ok: true }], id)
                assert.deepStrictEqual(feed(t.cs.onChunk, pushEnv(id, { id }, 'deliver')), [{ ok: true }], id)
                assert.deepStrictEqual(evOf(t, 'serverPush').at(-1)[0], { id })
                //多片
                let cs = chunksOf(pushEnv(id, 'm'.repeat(40000), 'deliver'), 16384)
                for (let c of cs) {
                    assert.deepStrictEqual(push1(t, c.meta, c.bytes), [{ ok: true }], id)
                }
            }
            assert.strictEqual(protoKeys(), before)
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0)
            assert.deepStrictEqual(t.fc.closes, [])
            //回覆內容帶 __proto__ 自有鍵: 原樣交給呼叫端, 不汙染原型
            let { st, req } = await startCall(t)
            let out = JSON.parse('{"__proto__":{"polluted":true},"a":1}')
            feed(t.cs.onChunk, resEnv(req.id, out))
            await drain(st)
            assert.strictEqual(st.state, 'resolved')
            assert.strictEqual(st.v.a, 1)
            assert.strictEqual(({}).polluted, undefined)
            assert.strictEqual(protoKeys(), before)
        })

    })


    describe('onPartialExpired', function() {

        //§7.3(11) 第 4 列
        it('伺服端通知某請求組裝逾時: 該呼叫以 partial expired reject, 並停止續送其後片段', async() => {
            let t = setup()
            let a = call(t, 'f', 'x'.repeat(200000))
            await idle()
            let id = t.fc.sent[0].meta.id
            let total = t.fc.sent[0].meta.total
            assert.ok(total > 4, '大訊息, 視窗內只送出部分片')
            let n0 = t.fc.sent.length
            t.cs.onPartialExpired(id)
            await rejects(a, 'partial expired')
            ackAll(t.fc)
            assert.strictEqual(t.fc.sent.length, n0, '已落定之呼叫不再送出其後片段')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 4 列
        it('onPartialExpired 之 id 未知或型別不合(含 __proto__、constructor): 不拋出、不影響進行中之呼叫', async() => {
            let t = setup()
            let { st } = await startCall(t)
            let before = protoKeys()
            for (let id of ['nope', '', '__proto__', 'constructor', 'toString', 123, null, undefined, {}, [], Symbol('x'), true]) {
                assert.doesNotThrow(() => t.cs.onPartialExpired(id))
            }
            await idle()
            assert.strictEqual(st.state, 'pending')
            assert.strictEqual(protoKeys(), before)
        })

        //§7.3(11) 第 4 列
        it('回覆組裝逾時(partialTtlMs 未組完): 該呼叫以 partial expired reject, trace partial-expired, 遲到之片回 ack partial expired 且不計違規', async() => {
            let t = setup({ opt: { partialTtlMs: 1000, timeout: 0 } })
            let { st, req } = await startCall(t)
            let cs = chunksOf(resEnv(req.id, 'p'.repeat(40000)), 16384)
            assert.deepStrictEqual(push1(t, cs[0].meta, cs[0].bytes), [{ ok: true }])
            assert.strictEqual(t.timer.pending(), 1, '組裝逾時計時器經注入之 timer')
            t.timer.advance(999)
            await idle() //落定經微任務才反映於 state, 須讓出後再斷言「尚未落定」
            assert.strictEqual(st.state, 'pending')
            t.timer.advance(1)
            await rejects(st, 'partial expired')
            assert.deepStrictEqual(trOf(t, 'partial-expired'), [{ type: 'partial-expired', id: req.id }])
            assert.deepStrictEqual(push1(t, cs[1].meta, cs[1].bytes), [{ ok: false, code: 'partial expired' }])
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0)
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 4 列
        it('回覆於 partialTtlMs 內組完: 組裝逾時計時器清除, 不殘留', async() => {
            let t = setup({ opt: { partialTtlMs: 1000, timeout: 0 } })
            let { st, req } = await startCall(t)
            let cs = chunksOf(resEnv(req.id, 'p'.repeat(40000)), 16384)
            for (let c of cs) {
                push1(t, c.meta, c.bytes)
            }
            await resolves(st, 'p'.repeat(40000))
            assert.strictEqual(t.timer.pending(), 0)
            t.timer.advance(1e7)
            assert.deepStrictEqual(trOf(t, 'partial-expired'), [])
        })

    })

    describe('onDisconnect', function() {

        //§7.3(11) 第 5 列
        it('在途呼叫(已送出任一片)以 code 落定: disconnected 與 disconnected by server 取原值, 其他值一律視為 disconnected; 僅 by server 另發 error', async() => {
            let cases = [
                ['disconnected', 'disconnected'], ['disconnected by server', 'disconnected by server'],
                ['timeout', 'disconnected'], ['closed', 'disconnected'], ['permission denied', 'disconnected'], ['protocol error', 'disconnected'],
                ['x', 'disconnected'], ['', 'disconnected'], [undefined, 'disconnected'], [null, 'disconnected'], [123, 'disconnected'], [{}, 'disconnected'],
                [['disconnected by server'], 'disconnected'], ['__proto__', 'disconnected'],
            ]
            for (let [code, exp] of cases) {
                let name = lab(code)
                let t = setup()
                let a = await startCall(t, 'a', 1) //全部片已 ack, 等回覆
                let b = call(t, 'b', 'x'.repeat(200000)) //多片, 僅部分片已送出
                await idle()
                assert.ok(t.fc.sent.length > 1, name)
                t.cs.onDisconnect({ reason: 'disconnected', code })
                await rejects(a.st, exp, name)
                await rejects(b, exp, name)
                assert.deepStrictEqual(evOf(t, 'error'), exp === 'disconnected by server' ? [['disconnected by server']] : [], name)
                assert.strictEqual(t.timer.pending(), 0, `${name}: 在途呼叫落定後不殘留計時器`)
            }
        })

        //§7.3(11) 第 5 列
        it('connClose 之 reason 限固定詞彙表: 屬 ERR_CODES 者取原值, 其餘取 code(disconnected 或 disconnected by server)', function() {
            let cases = [
                [{ reason: 'timeout', code: 'disconnected' }, 'timeout'],
                [{ reason: 'protocol error', code: 'disconnected by server' }, 'protocol error'],
                [{ reason: 'disconnected', code: 'disconnected by server' }, 'disconnected'], //詞彙表之首項亦原樣通過(code不同時才分得出取reason或取code)
                [{ reason: 'weird', code: 'disconnected' }, 'disconnected'],
                [{ reason: 'weird', code: 'disconnected by server' }, 'disconnected by server'],
                [{ reason: undefined, code: 'disconnected by server' }, 'disconnected by server'],
                [{ reason: 5, code: 'disconnected' }, 'disconnected'],
                [{ reason: {}, code: 'disconnected' }, 'disconnected'],
                [{ reason: '__proto__', code: 'disconnected' }, 'disconnected'],
                [{ reason: 'a'.repeat(1000), code: 'disconnected' }, 'disconnected'],
                [{}, 'disconnected'], [null, 'disconnected'], [undefined, 'disconnected'], ['x', 'disconnected'], [5, 'disconnected'], [[], 'disconnected'],
            ]
            for (let [info, exp] of cases) {
                let t = setup()
                assert.doesNotThrow(() => t.cs.onDisconnect(info), lab(info))
                assert.deepStrictEqual(evOf(t, 'connClose'), [[exp]], lab(info))
            }
            //固定詞彙表之每個值皆原樣通過(只供通知之can not connect除外, 取code)
            for (let code of ERR_CODES) {
                let t = setup()
                t.cs.onDisconnect({ reason: code, code: 'disconnected by server' })
                assert.deepStrictEqual(evOf(t, 'connClose'), [[code === 'can not connect' ? 'disconnected by server' : code]])
            }
        })

        //§7.3(11) 第 5 列
        it('onDisconnect 之 info 讀取拋錯或為已撤銷之 Proxy: 不拋出, 視為 disconnected', function() {
            let throwingCode = { reason: 'timeout' }
            Object.defineProperty(throwingCode, 'code', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            let throwingReason = { code: 'disconnected by server' }
            Object.defineProperty(throwingReason, 'reason', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            let rv = Proxy.revocable({}, {})
            rv.revoke()
            let cases = [[throwingCode, 'timeout'], [throwingReason, 'disconnected by server'], [rv.proxy, 'disconnected']]
            for (let [info, exp] of cases) {
                let t = setup()
                assert.doesNotThrow(() => t.cs.onDisconnect(info))
                assert.deepStrictEqual(evOf(t, 'connClose'), [[exp]])
            }
        })

        //§7.3(11) 第 5 列
        it('恆為暫時中斷: 其後之呼叫等待下次連線, 重連 hello 後續行並可完成; 即使 code 為 disconnected by server 亦然', async() => {
            for (let code of ['disconnected', 'disconnected by server']) {
                let t = setup()
                let a = await startCall(t)
                disc(t, code)
                await rejects(a.st, code)
                assert.deepStrictEqual(t.fc.closes, [], '傳輸已斷, 會期不再關閉該連線')
                let b = call(t, 'g', 2)
                await idle()
                assert.strictEqual(b.state, 'pending', '中斷後之呼叫排隊, 不以關閉碼 reject')
                let fc2 = reconnect(t)
                await idle()
                ackAll(fc2)
                feed(t.cs.onChunk, resEnv(envsOf(fc2, 'req')[0].id, 'ok'))
                await resolves(b, 'ok')
                assert.strictEqual(t.timer.pending(), 0)
            }
        })

        //§7.3(11) 第 5 列
        it('無連線(尚未連上、重複通報)時 onDisconnect 為空操作: 不發 connClose', function() {
            let t = setup({ connect: false })
            t.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
            assert.deepStrictEqual(evOf(t, 'connClose'), [])
            t.cs.onConnect(t.fc.conn)
            disc(t)
            disc(t)
            disc(t, 'disconnected by server')
            assert.deepStrictEqual(evOf(t, 'connClose'), [['disconnected']], '同一連線只發一次')
            assert.deepStrictEqual(evOf(t, 'error'), [], '第二次通報無連線, 不發 disconnected by server')
        })

        //§7.3(11) 第 5 列
        it('中斷清空本次連線狀態: 計時器全清; 組裝中之回覆片不帶入新連線(重連後舊訊息之後續片視為畸形片)', async() => {
            let t = setup()
            let { st, req } = await startCall(t)
            let cs = chunksOf(resEnv(req.id, 'k'.repeat(40000)), 16384)
            assert.deepStrictEqual(push1(t, cs[0].meta, cs[0].bytes), [{ ok: true }])
            assert.ok(t.timer.pending() >= 2, '閒置逾時與組裝逾時計時中')
            disc(t)
            await rejects(st, 'disconnected')
            assert.strictEqual(t.timer.pending(), 0)
            reconnect(t)
            assert.deepStrictEqual(push1(t, cs[1].meta, cs[1].bytes), [{ ok: false, code: 'protocol error' }])
            assert.strictEqual(trOf(t, 'protocol-violation').length, 1)
        })

        //§7.3(11) 第 5 列, §7.3(11) 第 9 列
        it('ack 逾時(每片 ackTimeoutMs 內無 ack): 該呼叫 reject timeout, 以 terminate 強制中斷連線, 同連線之其他在途呼叫以 disconnected 落定, 發 connClose(timeout)', async() => {
            let t = setup()
            let a = call(t, 'a', 1)
            let b = call(t, 'b', 2)
            await idle()
            assert.strictEqual(t.fc.sent.length, 2)
            let [sa, sb] = t.fc.sent
            sb.ackCb({ ok: true }) //只確認 b 之片
            t.timer.advance(29999)
            await idle()
            assert.strictEqual(a.state, 'pending')
            assert.deepStrictEqual(trOf(t, 'ack-timeout'), [])
            t.timer.advance(1)
            assert.deepStrictEqual(trOf(t, 'ack-timeout'), [{ type: 'ack-timeout', id: sa.meta.id, seq: 0 }], '逾時事件可由 trace 觀察')
            await rejects(a, 'timeout')
            await rejects(b, 'disconnected')
            assert.deepStrictEqual(t.fc.terminates, ['timeout'], '已交給傳輸之位元組無從收回: 用 terminate')
            assert.deepStrictEqual(t.fc.closes, [])
            assert.deepStrictEqual(evOf(t, 'connClose'), [['timeout']])
            disc(t) //傳輸隨後之中斷通報不再重複
            assert.deepStrictEqual(evOf(t, 'connClose'), [['timeout']])
            assert.strictEqual(t.timer.pending(), 0)
            //其後之呼叫排隊等重連
            let c = call(t, 'c', 3)
            await idle()
            assert.strictEqual(c.state, 'pending')
            t.cs.close()
            await rejects(c, 'closed')
        })

        //§7.3(11) 第 5 列, §7.3(11) 第 9 列
        it('ack 逾時而傳輸未提供 terminate: 改用 close(reason 仍為固定詞彙)', async() => {
            let t = setup({ conn: { noTerminate: true } })
            let a = call(t, 'a', 1)
            await idle()
            t.timer.advance(30000)
            await rejects(a, 'timeout')
            assert.deepStrictEqual(t.fc.closes, ['timeout'])
            assert.deepStrictEqual(t.fc.terminates, [])
        })

    })


    describe('onConnectFail', function() {

        //fail, 通報一次建立傳輸失敗
        let fail = (t, info) => t.cs.onConnectFail(info)
        let notes = (t) => t.logs.filter((l) => l.label === 'can not connect')
        let failed = (t) => trOf(t, 'connect-failed').map(({ type, ...x }) => x)

        it('每次失敗發connect-failed(attempt自1遞增), 同一段連不上期間只發一次error(can not connect)與一則診斷; 握手通過後重新計', async() => {
            let t = setup({ connect: false })
            for (let i = 0; i < 4; i++) {
                assert.strictEqual(fail(t, { retry: true }), undefined)
            }
            assert.deepStrictEqual(failed(t), [{ attempt: 1 }, { attempt: 2 }, { attempt: 3 }, { attempt: 4 }])
            assert.deepStrictEqual(evOf(t, 'error'), [['can not connect']])
            assert.strictEqual(notes(t).length, 1)
            assert.strictEqual(t.timer.pending(), 0, '不留計時器')
            //通過握手即結束該期間
            reconnect(t)
            assert.deepStrictEqual(evOf(t, 'connOpen'), [[]])
            disc(t)
            assert.deepStrictEqual(evOf(t, 'error'), [['can not connect']], '中斷當下不發')
            fail(t, { retry: true })
            fail(t, { retry: true })
            assert.deepStrictEqual(failed(t).slice(4), [{ attempt: 1 }, { attempt: 2 }])
            assert.deepStrictEqual(evOf(t, 'error'), [['can not connect'], ['can not connect']])
            assert.strictEqual(notes(t).length, 2)
            await t.cs.close()
        })

        it('傳輸已連上而未通過握手即中斷者仍屬同一段期間: 計次延續、不重發error', async() => {
            let t = setup({ connect: false })
            fail(t, { retry: true })
            for (let i = 0; i < 3; i++) {
                reconnect(t, {}, false)
                disc(t)
                fail(t, { retry: true })
            }
            assert.deepStrictEqual(failed(t).map((x) => x.attempt), [1, 2, 3, 4])
            assert.deepStrictEqual(evOf(t, 'error'), [['can not connect']])
            await t.cs.close()
        })

        it('status限100～599之整數, 其餘(含讀取即拋錯、非一般物件之info)視為取不到而無此鍵; 觀察事件不含其他欄位', async() => {
            let t = setup({ connect: false })
            let boom = Object.defineProperty({ retry: true }, 'status', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true,
            })
            let rows = [
                [{ status: 100 }, 100], [{ status: 401 }, 401], [{ status: 503 }, 503], [{ status: 599 }, 599],
                [{ status: 99 }], [{ status: 600 }], [{ status: 0 }], [{ status: -1 }], [{ status: 401.5 }], [{ status: NaN }], [{ status: Infinity }], [{ status: '503' }], [{ status: null }], [{ status: [503] }],
                [{}], [undefined], [null], [5], ['x'], [[]], [new Date(0)], [new Map([['status', 503]])], [boom],
            ]
            for (let [info] of rows) {
                assert.doesNotThrow(() => fail(t, info), lab(info))
            }
            assert.deepStrictEqual(failed(t), rows.map(([, status], i) => status === undefined ? { attempt: i + 1 } : { attempt: i + 1, status }))
            assert.deepStrictEqual(evOf(t, 'error'), [['can not connect']])
            await t.cs.close()
        })

        it('先診斷後事件; 診斷之識別文字為該詞, 原錯誤只在細節且其內之權杖已遮罩; getDetail只於通知時呼叫一次', async() => {
            let order = []
            let n = 0
            let t = setup({ connect: false, opt: { logDetail: true, getToken: () => 'tok-zz-secret', funLog: (label, safe, detail) => order.push(['log', label, safe, detail]) } })
            t.wo.on('error', (m) => order.push(['error', m]))
            await t.cs.getAuthorization()
            let getDetail = () => {
                n += 1
                return 'connect ECONNREFUSED 127.0.0.1:1 authorization=Bearer tok-zz-secret, echoed tok-zz-secret back' //後者無可辨識之前文, 須以已知之權杖遮罩
            }
            fail(t, { status: 503, retry: true, getDetail })
            fail(t, { status: 503, retry: true, getDetail })
            assert.strictEqual(n, 1)
            assert.deepStrictEqual(order.map((x) => x.slice(0, 2)), [['log', 'can not connect'], ['error', 'can not connect']])
            assert.strictEqual(JSON.stringify(order[0][2] === undefined ? null : order[0][2]).includes('ECONNREFUSED'), false, '安全欄不含原錯誤')
            let detail = dumpAll(order[0][3])
            assert.ok(detail.includes('ECONNREFUSED'), detail)
            assert.ok(!detail.includes('tok-zz-secret'), detail)
            await t.cs.close()
        })

        it('預設出口(未給funLog與logDetail)只印固定詞彙而不含原錯誤; getDetail非函數或拋錯者不影響通知', async() => {
            let calls = []
            let orig = { warn: console.warn, log: console.log, error: console.error }
            for (let k of Object.keys(orig)) {
                console[k] = (...a) => calls.push([k, ...a])
            }
            try {
                let t = setup({ connect: false, opt: { funLog: undefined } })
                fail(t, { retry: true, getDetail: () => 'connect ECONNREFUSED 127.0.0.1:1' })
                await t.cs.close()
            }
            finally {
                Object.assign(console, orig)
            }
            assert.strictEqual(calls.length, 1)
            assert.deepStrictEqual(calls[0].slice(0, 2), ['error', 'can not connect'])
            assert.ok(!dumpAll(calls).includes('ECONNREFUSED'))
            for (let getDetail of [undefined, null, 'x', 5, {}, () => {
                throw new Error('boom')
            }]) {
                let c = setup({ connect: false, opt: { logDetail: true } })
                assert.doesNotThrow(() => fail(c, { retry: true, getDetail }))
                assert.deepStrictEqual(evOf(c, 'error'), [['can not connect']])
                assert.strictEqual(notes(c).length, 1)
                await c.cs.close()
            }
        })

        it('retry為false(不再重試): 只發觀察事件, 不發error與診斷; 非false之值一律視為會重試', async() => {
            let t = setup({ connect: false })
            fail(t, { status: 503, retry: false })
            assert.deepStrictEqual(failed(t), [{ attempt: 1, status: 503 }])
            assert.deepStrictEqual(t.ev, [])
            assert.deepStrictEqual(t.logs, [])
            t.cs.shutdown('disconnected')
            for (let retry of [true, undefined, null, 0, '', 'false']) {
                let c = setup({ connect: false })
                fail(c, { retry })
                assert.deepStrictEqual(evOf(c, 'error'), [['can not connect']], lab(retry))
                await c.cs.close()
            }
        })

        it('已永久關閉者(close、各種shutdown原因、onDenied、握手不合)無作用: 不計次、不發觀察事件與error', async() => {
            let ends = {
                close: (t) => t.cs.close(),
                denied: (t) => t.cs.onDenied(),
                mismatch: (t) => {
                    reconnect(t, {}, false)
                    t.cs.onHello({ v: 999 })
                },
                ...Object.fromEntries(['disconnected', 'protocol error', 'getToken failed', 'timeout'].map((code) => [code, (t) => t.cs.shutdown(code)])),
            }
            for (let [name, end] of Object.entries(ends)) {
                let t = setup({ connect: false })
                await end(t)
                let ev = t.ev.slice()
                let logs = t.logs.length
                fail(t, { status: 503, retry: true })
                assert.deepStrictEqual(failed(t), [], name)
                assert.deepStrictEqual(t.ev, ev, name)
                assert.strictEqual(t.logs.length, logs, name)
            }
        })

        it('通知途中同步close(): 其後之通知不再發出, 終態為closed且不殘留計時器', async() => {
            let rows = {
                trace: [[], 0],
                log: [[], 1],
                error: [[['can not connect']], 1],
            }
            for (let [at, [errors, logs]] of Object.entries(rows)) {
                let t
                let cut = (x) => x === at && t.cs.close()
                t = setup({
                    connect: false,
                    opt: {
                        funLog: (label) => {
                            t.seen.push(label)
                            cut('log')
                        },
                    },
                    extra: {
                        trace: (type, info) => {
                            t.tr.push({ type, ...info })
                            cut('trace')
                        },
                    },
                })
                t.seen = []
                t.wo.on('error', () => cut('error'))
                let a = call(t, 'f', 1)
                fail(t, { retry: true })
                fail(t, { retry: true })
                assert.deepStrictEqual(failed(t), [{ attempt: 1 }], at)
                assert.deepStrictEqual(evOf(t, 'error'), errors, at)
                assert.strictEqual(t.seen.length, logs, at)
                await rejects(a, 'closed', at)
                await rejects(call(t, 'f', 1), 'closed', at)
                assert.strictEqual(t.timer.pending(), 0, at)
            }
        })

        it('通知途中同步execute()與再入onConnectFail(): 呼叫照排隊政策於其後連上時送出, 通知不多發', async() => {
            let calls = []
            let t = setup({ connect: false })
            t.wo.on('error', () => {
                calls.push(call(t, 'f', calls.length))
                if (calls.length === 1) {
                    fail(t, { retry: true })
                }
            })
            fail(t, { retry: true })
            assert.deepStrictEqual(failed(t), [{ attempt: 1 }, { attempt: 2 }])
            assert.deepStrictEqual(evOf(t, 'error'), [['can not connect']])
            assert.strictEqual(calls.length, 1)
            reconnect(t)
            await idle()
            assert.strictEqual(lastReq(t).func, 'f')
            assert.strictEqual(calls[0].state, 'pending')
            await t.cs.close()
            await rejects(calls[0], 'closed')
        })

        it('連不上期間之排隊呼叫不因通知而落定: 直到自身逾時、signal或永久關閉', async() => {
            let t = setup({ connect: false, opt: { timeout: 5000 } })
            let ac = new AbortController()
            let why = { why: 'stop' }
            let a = call(t, 'a', 1)
            let b = call(t, 'b', 1, undefined, { signal: ac.signal })
            await idle()
            for (let i = 0; i < 3; i++) {
                fail(t, { retry: true })
            }
            await idle()
            assert.deepStrictEqual([a.state, b.state], ['pending', 'pending'])
            ac.abort(why)
            await rejects(b, why)
            t.timer.advance(3000)
            let c = callPush(t, 1)
            await idle()
            t.timer.advance(2000)
            await rejects(a, 'timeout')
            assert.strictEqual(c.state, 'pending')
            t.cs.shutdown('disconnected')
            await rejects(c, 'disconnected')
            assert.strictEqual(t.timer.pending(), 0)
        })

        it('監聽者、觀察函數拋錯不外洩; 未給觀察函數者照常通知', async() => {
            let t = setup({ connect: false })
            t.wo.on('error', () => {
                throw new Error('boom')
            })
            assert.doesNotThrow(() => fail(t, { retry: true }))
            await t.cs.close()
            let c = setup({ connect: false, extra: { trace: undefined } })
            fail(c, { retry: true })
            assert.deepStrictEqual(evOf(c, 'error'), [['can not connect']])
            await c.cs.close()
        })

        it('onHello回傳本次呼叫是否使連線通過握手', async() => {
            let t = setup({ hello: false })
            assert.strictEqual(t.cs.onHello({ ...HELLO }), true)
            assert.strictEqual(t.cs.onHello({ ...HELLO }), false, '重複之hello')
            disc(t)
            assert.strictEqual(t.cs.onHello({ ...HELLO }), false, '已無連線')
            let bad = setup({ hello: false })
            assert.strictEqual(bad.cs.onHello({ ...HELLO, v: 1 }), false, '不合者')
            let closed = setup({ hello: false })
            await closed.cs.close()
            assert.strictEqual(closed.cs.onHello({ ...HELLO }), false, '已關閉')
            await t.cs.close()
        })

    })


    describe('onDenied', function() {

        //§7.3(11) 第 6 列
        it('握手被拒: 發 error(permission denied), 在途與排隊之呼叫皆以 permission denied 落定, 連線以該詞彙關閉, 其後之呼叫亦同', async() => {
            let n = 0
            let t = setup({ opt: { getToken: () => (++n === 2 ? new Promise(() => {}) : 'tok') } })
            let a = await startCall(t, 'a', 1) //在途
            let b = call(t, 'b', 2) //getToken 未回: 尚未送出
            await idle()
            assert.strictEqual(b.state, 'pending')
            t.cs.onDenied()
            await rejects(a.st, 'permission denied', '在途')
            await rejects(b, 'permission denied', '排隊')
            assert.deepStrictEqual(evOf(t, 'error'), [['permission denied']])
            assert.deepStrictEqual(t.fc.closes, ['permission denied'])
            assert.deepStrictEqual(evOf(t, 'connClose'), [['permission denied']])
            await rejects(call(t, 'c', 3), 'permission denied', '其後之呼叫')
            await rejects(callPush(t, 1), 'permission denied', '其後之 push')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 6 列
        it('尚未連線即被拒: 排隊之呼叫以 permission denied 落定, 不發 connClose; 其後重連之連線被立即關閉(不再重連)', async() => {
            let t = setup({ connect: false })
            let a = call(t, 'a', 1)
            await idle()
            t.cs.onDenied()
            await rejects(a, 'permission denied')
            assert.deepStrictEqual(evOf(t, 'connClose'), [])
            assert.deepStrictEqual(evOf(t, 'error'), [['permission denied']])
            t.cs.onConnect(t.fc.conn)
            t.cs.onHello({ ...HELLO })
            assert.deepStrictEqual(t.fc.closes, ['permission denied'])
            assert.deepStrictEqual(evOf(t, 'connOpen'), [])
            await rejects(call(t, 'b', 1), 'permission denied')
            assert.strictEqual(t.timer.pending(), 0)
        })

    })


    describe('shutdown', function() {

        //§7.3(11) 第 7 列
        it('冪等且首個 code 為準: 其後之 shutdown、close、onDenied 不改變關閉碼, 連線只關閉一次、connClose 只發一次', async() => {
            let t = setup()
            t.cs.shutdown('timeout')
            t.cs.shutdown('closed')
            t.cs.shutdown('permission denied')
            await t.cs.close()
            t.cs.onDenied()
            assert.deepStrictEqual(t.fc.closes, ['timeout'])
            assert.deepStrictEqual(evOf(t, 'connClose'), [['timeout']])
            await rejects(call(t, 'f', 1), 'timeout')
            await rejects(callPush(t, 1), 'timeout')
        })

        //§7.3(11) 第 7 列
        it('固定詞彙表之每個 code: 在途、排隊與其後之呼叫皆以該 code reject, 連線以該 code 關閉', async() => {
            for (let code of ERR_CODES.filter((c) => c !== 'can not connect')) { //該詞只供通知, 見下一案
                let n = 0
                let t = setup({ opt: { getToken: () => (++n === 2 ? new Promise(() => {}) : 'tok') } })
                let a = await startCall(t, 'a', 1)
                let b = call(t, 'b', 2)
                await idle()
                t.cs.shutdown(code)
                await rejects(a.st, code, `在途 ${code}`)
                await rejects(b, code, `排隊 ${code}`)
                await rejects(call(t, 'c', 3), code, `其後 ${code}`)
                assert.deepStrictEqual(t.fc.closes, [code])
                assert.deepStrictEqual(evOf(t, 'connClose'), [[code]])
                assert.strictEqual(t.timer.pending(), 0, code)
            }
        })

        //§7.3(11) 第 7 列
        it('code 不屬固定詞彙表(或型別不合)者以 disconnected 關閉, conn.close 之 reason 恆屬 ERR_CODES', async() => {
            for (let code of [undefined, null, 5, {}, [], 'weird', '', '__proto__', ['closed'], 'closed '.repeat(3), 'can not connect']) {
                let t = setup()
                t.cs.shutdown(code)
                await rejects(call(t, 'f', 1), 'disconnected', lab(code))
                assert.deepStrictEqual(t.fc.closes, ['disconnected'], lab(code))
            }
        })

        //§7.3(11) 第 7 列
        it('無連線時 shutdown: 排隊呼叫以 code 落定、不發 connClose; 之後再連上之連線被立即關閉', async() => {
            let t = setup({ connect: false })
            let a = call(t, 'a', 1)
            await idle()
            t.cs.shutdown('disconnected')
            await rejects(a, 'disconnected')
            assert.deepStrictEqual(evOf(t, 'connClose'), [])
            await rejects(call(t, 'b', 1), 'disconnected')
            t.cs.onConnect(t.fc.conn)
            assert.deepStrictEqual(t.fc.closes, ['disconnected'])
        })

    })


    describe('違規計數', function() {

        //bad, 一個畸形片頭(首片 seq 非 0)計一次違規; 每次用不同之 id(同一 id 被拒後之後續片屬已拒收訊息之視窗內片段, 不計違規)
        let badN = 0
        function bad() {
            badN += 1
            return { id: `bad${badN}`, seq: 1, total: 2 }
        }

        //§7.3(11) 第 8 列
        it('累計 3 次協定違規永久關閉: 第 1、2 次不關閉(連線仍可用), 第 3 次發 error(protocol error), 在途與其後之呼叫以 protocol error 落定, 連線以該詞彙關閉', async() => {
            let t = setup()
            let a = await startCall(t, 'a', 1)
            push1(t, bad())
            push1(t, bad())
            assert.deepStrictEqual(t.fc.closes, [])
            assert.deepStrictEqual(evOf(t, 'error'), [])
            //連線仍可用
            let b = await startCall(t, 'b', 2)
            feed(t.cs.onChunk, resEnv(b.req.id, 'ok'))
            await resolves(b.st, 'ok')
            assert.strictEqual(a.st.state, 'pending')
            push1(t, bad())
            assert.deepStrictEqual(evOf(t, 'error'), [['protocol error']])
            assert.deepStrictEqual(t.fc.closes, ['protocol error'])
            await rejects(a.st, 'protocol error', '在途')
            await rejects(call(t, 'c', 3), 'protocol error', '其後之呼叫')
            assert.deepStrictEqual(trOf(t, 'protocol-violation').map((x) => [x.code, x.count]), [['protocol error', 1], ['protocol error', 2], ['protocol error', 3]])
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 8 列
        it('各種違規混合累計: 缺 ack、畸形片頭、封套 id 不符 各計一次, 共 3 次關閉', async() => {
            let t = setup()
            let { st, req } = await startCall(t)
            t.cs.onChunk(bad(), new Uint8Array([1]), undefined)
            push1(t, null)
            assert.deepStrictEqual(t.fc.closes, [])
            let c = chunksOf(resEnv('otherid', 1), 16384, req.id)[0]
            push1(t, c.meta, c.bytes)
            assert.deepStrictEqual(t.fc.closes, ['protocol error'])
            await rejects(st, 'protocol error')
        })

        //§7.3(11) 第 8 列
        it('違規計數以連線為單位: 重連後歸零(2 次 + 重連 + 2 次仍不關閉, 再 1 次才關閉)', function() {
            let t = setup()
            push1(t, bad())
            push1(t, bad())
            disc(t)
            let fc2 = reconnect(t)
            push1(t, bad())
            push1(t, bad())
            assert.deepStrictEqual(fc2.closes, [])
            push1(t, bad())
            assert.deepStrictEqual(fc2.closes, ['protocol error'])
        })

        //§7.3(11) 第 8 列
        it('非違規不計次: 未知 id 之回覆、message too large 之回覆、too many pending、已落定呼叫之後續片、合法 push 各重複多次, 連線不關閉', async() => {
            let t = setup({ opt: { chunkBytes: 16384, maxMessageBytes: 20000, maxPendingPerConn: 1 } })
            for (let i = 0; i < 10; i++) {
                feed(t.cs.onChunk, resEnv(`nobody${i}`, i))
                feed(t.cs.onChunk, pushEnv(sid(), i, 'deliver'))
            }
            for (let i = 0; i < 5; i++) {
                //過大
                let a = await startCall(t, 'f', i)
                let big = chunksOf(resEnv(a.req.id, 'q'.repeat(40000)), 16384)
                assert.deepStrictEqual(push1(t, big[0].meta, big[0].bytes), [{ ok: false, code: 'message too large' }])
                await rejects(a.st, 'message too large')
            }
            //too many pending: 兩筆呼叫各送回覆首片
            let c1 = await startCall(t, 'f', 1)
            let c2 = await startCall(t, 'g', 2)
            let r1 = chunksOf(resEnv(c1.req.id, 'a'.repeat(17000)), 16384) //非末片須 ≥ 協定最小片長(G2): 首片16384位元組, 全訊息仍小於maxMessageBytes
            let r2 = chunksOf(resEnv(c2.req.id, 'b'.repeat(17000)), 16384)
            push1(t, r1[0].meta, r1[0].bytes)
            for (let i = 0; i < 4; i++) {
                assert.deepStrictEqual(push1(t, r2[0].meta, r2[0].bytes).length, 1)
            }
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0)
            assert.deepStrictEqual(t.fc.closes, [])
            assert.deepStrictEqual(evOf(t, 'error'), [])
            //此時 2 次違規仍不關閉(證明前列皆未計次)
            push1(t, bad())
            push1(t, bad())
            assert.deepStrictEqual(t.fc.closes, [])
            push1(t, bad())
            assert.deepStrictEqual(t.fc.closes, ['protocol error'])
        })

    })

    describe('execute', function() {

        //§7.3(11) 第 9 列
        it('func 非字串或為空字串: reject invalid func(固定詞彙), 不送出、不起計時器', async() => {
            let t = setup()
            for (let f of [undefined, null, 1, 0, true, {}, [], ['f'], () => {}, Symbol('f'), '']) {
                await rejects(call(t, f, 1), 'invalid func: must be a non-empty string', lab(f))
            }
            assert.strictEqual(t.fc.sent.length, 0)
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 9 列
        it('signal 不是 AbortSignal(含 ropt 讀取拋錯): reject invalid opt.signal 並發 error 事件, 不送出', async() => {
            let throwing = {}
            Object.defineProperty(throwing, 'signal', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            let rv = Proxy.revocable({}, {})
            rv.revoke()
            let bads = [
                { signal: {} }, { signal: 'x' }, { signal: 5 }, { signal: true }, { signal: [] },
                { signal: { aborted: false, addEventListener() {} } }, //鴨子型別不算
                { signal: new AbortController() }, //控制器不是 signal
                { signal: Object.create(AbortSignal.prototype) },
                throwing, rv.proxy,
            ]
            for (let ropt of bads) {
                let t = setup()
                await rejects(call(t, 'f', 1, undefined, ropt), 'invalid opt.signal: must be an AbortSignal')
                assert.deepStrictEqual(evOf(t, 'error'), [['invalid opt.signal: must be an AbortSignal']])
                let t2 = setup()
                await rejects(callPush(t2, 1, undefined, ropt), 'invalid opt.signal: must be an AbortSignal')
                assert.deepStrictEqual(evOf(t2, 'error'), [['invalid opt.signal: must be an AbortSignal']])
                assert.strictEqual(t.fc.sent.length + t2.fc.sent.length, 0)
                assert.strictEqual(t.timer.pending(), 0)
            }
            //未給 signal 之各種形態皆合法
            for (let ropt of [undefined, null, {}, { signal: undefined }, { signal: null }, 'x', 5]) {
                let t = setup()
                let st = call(t, 'f', 1, undefined, ropt)
                await idle()
                assert.strictEqual(st.state, 'pending', lab(ropt))
                assert.strictEqual(t.fc.sent.length, 1, lab(ropt))
                assert.deepStrictEqual(evOf(t, 'error'), [])
                t.cs.close()
                await rejects(st, 'closed')
            }
        })

        //§7.3(11) 第 9 列
        it('signal 已 aborted: reject signal.reason(原值), 不送出、不起計時器', async() => {
            let err = new Error('custom')
            for (let reason of ['why', err, 0, null, undefined]) {
                let ac = new AbortController()
                ac.abort(reason)
                let t = setup()
                let st = call(t, 'f', 1, undefined, { signal: ac.signal })
                await rejects(st, ac.signal.reason, lab(reason))
                if (reason !== undefined) {
                    assert.strictEqual(ac.signal.reason, reason)
                }
                else {
                    assert.strictEqual(ac.signal.reason.name, 'AbortError', '未給 reason 者為預設之 AbortError')
                }
                let st2 = callPush(t, 1, undefined, { signal: ac.signal })
                await rejects(st2, ac.signal.reason)
                assert.strictEqual(t.fc.sent.length, 0)
                assert.strictEqual(t.timer.pending(), 0)
                assert.deepStrictEqual(evOf(t, 'error'), [])
            }
        })

        //§7.3(11) 第 9 列
        it('getToken 拋錯或 reject(含 reject(undefined)、非 Error 值): reject getToken failed 並發 error 事件, 不送出; error 與 reject 值不含原錯誤內容', async() => {
            let makers = [
                ['同步拋錯', () => {
                    throw new Error('SECRET-boom')
                }],
                ['拋非 Error 值', () => {
                    throw 'SECRET-str' // eslint-disable-line no-throw-literal
                }],
                ['回傳被拒絕之 Promise', () => Promise.reject(new Error('SECRET-rej'))],
                ['reject(undefined)', () => Promise.reject(undefined)],
                ['reject(null)', () => Promise.reject(null)],
                ['async 函數拋錯', async() => {
                    throw new Error('SECRET-async')
                }],
            ]
            for (let [name, getToken] of makers) {
                let t = setup({ opt: { getToken } })
                let st = call(t, 'f', 1)
                await rejects(st, 'getToken failed', name)
                assert.deepStrictEqual(evOf(t, 'error'), [['getToken failed']], name)
                assert.ok(!String(st.v).includes('SECRET'), name)
                assert.strictEqual(t.fc.sent.length, 0, name)
                assert.strictEqual(t.timer.pending(), 0, name)
                assert.ok(t.logs.some((l) => l.label === 'getToken failed'), `${name}: 診斷輸出固定詞彙`)
                assert.ok(t.logs.every((l) => !String(l.label).includes('SECRET') && !dumpAll(l.safe || {}).includes('SECRET')), `${name}: 診斷之詞彙與摘要不含原值`)
            }
        })

        //§7.3(11) 第 9 列
        it('getToken 之結果組成 authorization(tokenType、空白、token); 非字串者以空字串組; 同步或非同步皆可; 每個呼叫各取一次', async() => {
            let cases = [
                [() => 'abc', undefined, 'Bearer abc'],
                [async() => 'abc', undefined, 'Bearer abc'],
                [() => 'abc', 'Basic', 'Basic abc'],
                [() => '', undefined, 'Bearer '],
                [() => undefined, undefined, 'Bearer '],
                [() => null, undefined, 'Bearer '],
                [() => 123, undefined, 'Bearer '],
                [() => ({ a: 1 }), undefined, 'Bearer '],
                [async() => undefined, undefined, 'Bearer '],
            ]
            for (let [getToken, tokenType, exp] of cases) {
                let opt = tokenType === undefined ? { getToken } : { getToken, tokenType }
                let t = setup({ opt })
                let a = await startCall(t)
                assert.strictEqual(a.req.authorization, exp)
                feed(t.cs.onChunk, resEnv(a.req.id, 1))
                await resolves(a.st, 1)
            }
            let n = 0
            let t = setup({ opt: { getToken: () => `tk${++n}` } })
            let a = await startCall(t)
            let b = await startCall(t)
            assert.strictEqual(n, 2)
            assert.deepStrictEqual([a.req.authorization, b.req.authorization], ['Bearer tk1', 'Bearer tk2'])
            t.cs.close()
            await rejects(a.st, 'closed')
            await rejects(b.st, 'closed')
        })

        //§7.3(11) 第 9 列
        it('F6: tokenType 為空字串或只有空白者視為未給(用 Bearer), authorization 不為開頭帶空白之字串; 有效之 tokenType 原值', async() => {
            for (let tokenType of ['', ' ', '   ', '\t', ' \t\n ']) {
                let t = setup({ opt: { getToken: () => 'abc', tokenType } })
                let a = await startCall(t)
                assert.strictEqual(a.req.authorization, 'Bearer abc', `tokenType=${lab(tokenType)}`)
                feed(t.cs.onChunk, resEnv(a.req.id, 1))
                await resolves(a.st, 1)
                let t2 = setup({ connect: false, opt: { getToken: () => 'abc', tokenType } })
                await resolves(track(t2.cs.getAuthorization()), 'Bearer abc', `getAuthorization tokenType=${lab(tokenType)}`)
            }
            let t = setup({ opt: { getToken: () => 'abc', tokenType: 'Basic' } })
            let a = await startCall(t)
            assert.strictEqual(a.req.authorization, 'Basic abc')
            t.cs.close()
            await rejects(a.st, 'closed')
        })

        //§7.3(11) 第 9 列
        it('getToken 永不回傳: 該呼叫以閒置逾時 timeout 落定(未送出故不送 cancel)', async() => {
            let t = setup({ opt: { getToken: () => new Promise(() => {}), timeout: 1000 } })
            let st = call(t, 'f', 1)
            await idle()
            t.timer.advance(999)
            await idle()
            assert.strictEqual(st.state, 'pending')
            t.timer.advance(1)
            await rejects(st, 'timeout')
            assert.strictEqual(trOf(t, 'execute-timeout').length, 1)
            assert.strictEqual(t.fc.sent.length, 0, '尚未送出, 不送 cancel')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 9 列, §7.3(11) 第 13 列
        it('getToken 每呼叫只取一次: 取權杖期間連線中斷, 該呼叫(尚未送出)續等下次連線之 hello, 仍用同一權杖送出', async() => {
            let gates = []
            let n = 0
            let t = setup({
                opt: {
                    getToken: () => {
                        n++
                        return new Promise((resolve) => gates.push(resolve))
                    }
                }
            })
            let a = call(t, 'f', 1)
            await idle()
            assert.strictEqual(n, 1)
            disc(t)
            gates[0]('tok1')
            await idle()
            assert.strictEqual(a.state, 'pending', '尚未送出任何片者不以 disconnected 落定')
            assert.strictEqual(t.fc.sent.length, 0)
            let fc2 = reconnect(t)
            await idle()
            ackAll(fc2)
            let req = envsOf(fc2, 'req')[0]
            assert.strictEqual(req.authorization, 'Bearer tok1')
            assert.strictEqual(n, 1, '同一呼叫之權杖只取一次')
            feed(t.cs.onChunk, resEnv(req.id, 'ok'))
            await resolves(a, 'ok')
        })

        //§7.3(11) 第 9 列
        it('輸入不可序列化(BigInt、循環參照、拋錯之存取器與 toJSON、已撤銷之 Proxy): reject invalid input, 不送出, 不拋出', async() => {
            let circ = { a: 1 }
            circ.self = circ
            let getterThrow = {}
            Object.defineProperty(getterThrow, 'x', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            let rv = Proxy.revocable({}, {})
            rv.revoke()
            let inputs = [
                ['BigInt', 1n], ['巢狀 BigInt', { a: [1, { b: 2n }] }], ['循環參照', circ], ['存取器拋錯', getterThrow],
                ['toJSON 拋錯', {
                    toJSON() {
                        throw new Error('boom')
                    }
                }], ['已撤銷之 Proxy', rv.proxy],
            ]
            for (let [name, input] of inputs) {
                let t = setup()
                await rejects(call(t, 'f', input), 'invalid input: must be serializable', name)
                await rejects(callPush(t, input), 'invalid input: must be serializable', `${name}(push)`)
                assert.strictEqual(t.fc.sent.length, 0, name)
                assert.strictEqual(t.timer.pending(), 0, name)
            }
        })

        //§7.3(11) 第 9 列
        it('訊息超過伺服端 hello 之 maxMessageBytes: reject message too large(恰等於者可送出, 差一位元組則拒), 不送出', async() => {
            let probe = setup()
            let pr = await startCall(probe, 'f', 'x'.repeat(20000))
            let size = msgsOf(probe.fc)[0].size
            assert.ok(size > 16384)
            assert.ok(pr.req)
            let ok = setup({ hello: { maxMessageBytes: size } })
            let a = await startCall(ok, 'f', 'x'.repeat(20000))
            assert.ok(a.req, '恰等於上限者可送出')
            let over = setup({ hello: { maxMessageBytes: size - 1 } })
            await rejects(call(over, 'f', 'x'.repeat(20000)), 'message too large')
            await rejects(callPush(over, 'x'.repeat(20000)), 'message too large')
            assert.strictEqual(over.fc.sent.length, 0)
            assert.strictEqual(over.timer.pending(), 0)
        })

        //§7.3(11) 第 9 列
        it('conn.sendChunk 回傳 false 或拋錯: 以 disconnected 落定; 多片中途失敗時已送出片之 release 亦呼叫', async() => {
            let t = setup({ conn: { sendChunk: () => false } })
            await rejects(call(t, 'f', 1), 'disconnected')
            let t2 = setup({
                conn: {
                    sendChunk: () => {
                        throw new Error('boom')
                    }
                }
            })
            await rejects(call(t2, 'f', 1), 'disconnected')
            assert.strictEqual(t.timer.pending(), 0)
            assert.strictEqual(t2.timer.pending(), 0)

            //第二片才失敗
            let rel = 0
            let t3 = setup({
                conn: {
                    sendChunk: (m, b, a, r) => (r.sent.length === 1
                        ? {
                            release: () => {
                                rel += 1
                            }
                        }
                        : false)
                }
            })
            await rejects(call(t3, 'f', 'x'.repeat(40000)), 'disconnected')
            assert.strictEqual(rel, 1, '已送出之第一片於落定時 release')
            assert.strictEqual(t3.timer.pending(), 0)
        })

        //§7.3(11) 第 9 列
        it('conn.sendChunk 之其他回傳值(undefined、true、null、0、字串、物件、release 非函數或拋錯、被拒絕之 Promise)視為已送出, 不外洩、不影響完成', async() => {
            let values = [
                () => undefined, () => true, () => null, () => 0, () => '', () => 'x', () => 5, () => ({}), () => ({ release: 'not a function' }),
                () => ({
                    release: () => {
                        throw new Error('rel boom')
                    }
                }),
                () => Promise.reject(new Error('send rejected')),
            ]
            for (let mk of values) {
                let leakList = await collectLeaks(async() => {
                    let t = setup({ conn: { sendChunk: mk } })
                    let a = await startCall(t)
                    assert.strictEqual(a.st.state, 'pending', '視為已送出, 等回覆')
                    feed(t.cs.onChunk, resEnv(a.req.id, 'ok'))
                    await resolves(a.st, 'ok')
                    assert.strictEqual(t.timer.pending(), 0)
                })
                assert.deepStrictEqual(leakList, [])
            }
        })

        //§7.3(11) 第 9 列
        it('sendChunk 回傳 { release() }: 該訊息全部片段 ack 後每片各呼叫一次 release; 中途取消者於落定時對已送出之片呼叫', async() => {
            let relMap = new Map()
            let conn = { sendChunk: (meta) => ({ release: () => relMap.set(meta.id, (relMap.get(meta.id) || 0) + 1) }) }
            let t = setup({ conn })
            let a = call(t, 'f', 'x'.repeat(40000))
            await idle()
            let id = t.fc.sent[0].meta.id
            let total = t.fc.sent[0].meta.total
            assert.ok(total >= 3)
            assert.strictEqual(relMap.get(id), undefined, '尚未落定不 release')
            ackAll(t.fc)
            await idle()
            assert.strictEqual(relMap.get(id), total)
            feed(t.cs.onChunk, resEnv(id, 1))
            await resolves(a, 1)

            //中途 abort: 視窗內已送出 4 片, 全部 release
            let ac = new AbortController()
            let b = call(t, 'g', 'x'.repeat(200000), undefined, { signal: ac.signal })
            await idle()
            let id2 = t.fc.sent.at(-1).meta.id
            let sentN = t.fc.sent.filter((s) => s.meta.id === id2).length
            assert.ok(sentN >= 1 && sentN < t.fc.sent.at(-1).meta.total)
            assert.strictEqual(relMap.get(id2), undefined)
            ac.abort('stop')
            await rejects(b, 'stop')
            await idle()
            assert.strictEqual(relMap.get(id2), sentN)
        })

        //§7.3(11) 第 9 列
        it('中途 abort(已送出): 送 cancel 封套(id 為該請求之 id)給伺服端並以 signal.reason reject; 不再續送其後片段、不殘留計時器; 遲到之回覆靜默丟棄', async() => {
            let t = setup()
            let ac = new AbortController()
            let big = call(t, 'g', 'x'.repeat(200000), undefined, { signal: ac.signal })
            await idle()
            let bigId = t.fc.sent[0].meta.id
            ackedSet.add(t.fc.sent[0])
            t.fc.sent[0].ackCb({ ok: true }) //確認首片, 使其續送
            let n0 = t.fc.sent.filter((s) => s.meta.id === bigId).length
            assert.ok(n0 >= 4 && n0 < t.fc.sent[0].meta.total, '尚有片未送出')
            ac.abort('stop')
            await rejects(big, 'stop')
            let cancels = envsOf(t.fc, 'cancel')
            assert.strictEqual(cancels.length, 1)
            assert.strictEqual(cancels[0].id, bigId, 'cancel 封套之 id 為被取消之請求 id')
            let cm = msgsOf(t.fc).find((m) => m.env && m.env.t === 'cancel')
            assert.notStrictEqual(cm.id, bigId, 'cancel 為獨立之一則訊息')
            ackAll(t.fc)
            assert.strictEqual(t.fc.sent.filter((s) => s.meta.id === bigId).length, n0, '取消後不再續送請求之其後片段')
            assert.strictEqual(t.timer.pending(), 0)

            //單片已確認而等回覆時 abort
            let ac2 = new AbortController()
            let a = await startCall(t, 'f', 1, undefined, { signal: ac2.signal })
            let sentBefore = t.fc.sent.length
            ac2.abort(new Error('custom'))
            await drain(a.st)
            assert.strictEqual(a.st.state, 'rejected')
            assert.strictEqual(a.st.v.message, 'custom')
            assert.strictEqual(t.fc.sent.length, sentBefore + 1, '只多一則 cancel')
            assert.deepStrictEqual(envsOf(t.fc, 'cancel').at(-1).id, a.req.id)
            ackAll(t.fc)
            //遲到之回覆: 靜默丟棄
            assert.deepStrictEqual(feed(t.cs.onChunk, resEnv(a.req.id, 'late')), [{ ok: true }])
            assert.strictEqual(trOf(t, 'protocol-violation').length, 0)
            assert.strictEqual(t.timer.pending(), 0)
            //落定後再 abort 不再有動作
            let n1 = t.fc.sent.length
            ac2.abort()
            ac.abort()
            assert.strictEqual(t.fc.sent.length, n1)
        })

        //§7.3(11) 第 9 列
        it('閒置逾時(po.timeout): reject timeout, 已送出者送 cancel; 逾時事件可由 trace(execute-timeout)觀察; 遲到之回覆丟棄', async() => {
            let t = setup({ opt: { timeout: 1000 } })
            let { st, req } = await startCall(t)
            t.timer.advance(999)
            await idle()
            assert.strictEqual(st.state, 'pending')
            assert.strictEqual(trOf(t, 'execute-timeout').length, 0)
            t.timer.advance(1)
            await rejects(st, 'timeout')
            assert.deepStrictEqual(trOf(t, 'execute-timeout'), [{ type: 'execute-timeout', id: req.id }])
            let cancels = envsOf(t.fc, 'cancel')
            assert.strictEqual(cancels.length, 1)
            assert.strictEqual(cancels[0].id, req.id)
            ackAll(t.fc)
            assert.deepStrictEqual(feed(t.cs.onChunk, resEnv(req.id, 'late')), [{ ok: true }])
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 9 列
        it('閒置計時於上行 ack 與回覆片到達時重設; timeout 為 0 表不限(不起計時器)', async() => {
            //上行: 多片請求, 逐片 ack 使計時重設
            let t = setup({ opt: { timeout: 1000 } })
            let a = call(t, 'f', 'x'.repeat(100000))
            await idle()
            t.timer.advance(900)
            ackedSet.add(t.fc.sent[0])
            t.fc.sent[0].ackCb({ ok: true })
            t.timer.advance(900) //距首次 ack 900ms: 若未重設, 此時已逾 1000
            await idle()
            assert.strictEqual(a.state, 'pending', 'ack 使閒置計時重設')
            t.timer.advance(100)
            await rejects(a, 'timeout')

            //下行: 回覆片到達使計時重設
            let t2 = setup({ opt: { timeout: 1000 } })
            let { st, req } = await startCall(t2)
            let cs = chunksOf(resEnv(req.id, 'p'.repeat(40000)), 16384)
            t2.timer.advance(900)
            push1(t2, cs[0].meta, cs[0].bytes)
            t2.timer.advance(900)
            await idle()
            assert.strictEqual(st.state, 'pending', '回覆片使閒置計時重設')
            push1(t2, cs[1].meta, cs[1].bytes)
            t2.timer.advance(999)
            await idle()
            assert.strictEqual(st.state, 'pending')
            t2.timer.advance(1)
            await rejects(st, 'timeout', '回覆始終未完整: 仍逾時')

            //timeout 為 0: 不限
            let t3 = setup({ opt: { timeout: 0 } })
            let b = await startCall(t3)
            assert.strictEqual(t3.timer.pending(), 0, '不起閒置計時器')
            t3.timer.advance(2 ** 31 - 1)
            await idle()
            assert.strictEqual(b.st.state, 'pending')
            feed(t3.cs.onChunk, resEnv(b.req.id, 'ok'))
            await resolves(b.st, 'ok')

            //timeout 為 1(最小之正值): 仍起計時器, 1ms 後逾時(只有 0 表不限)
            let t4 = setup({ opt: { timeout: 1 } })
            let c4 = await startCall(t4)
            assert.strictEqual(t4.timer.pending(), 1, 'timeout=1 仍起閒置計時器')
            t4.timer.advance(1)
            await rejects(c4.st, 'timeout')
        })

        //§7.3(11) 第 9 列
        it('成功值: 0、false、空字串、null 原值, undefined 為 undefined, NaN 為 null, -0 為 0, 其餘結構原樣', async() => {
            let cases = [
                [0, 0], [false, false], ['', ''], [null, null], [undefined, undefined], [NaN, null], [-0, 0], [Infinity, null],
                ['text', 'text'], [[1, [2, 3]], [1, [2, 3]]], [{ a: { b: [1, 2] } }, { a: { b: [1, 2] } }],
            ]
            for (let [out, exp] of cases) {
                let t = setup()
                let { st, req } = await startCall(t)
                feed(t.cs.onChunk, resEnv(req.id, out))
                await resolves(st, exp, lab(out))
            }
        })

        //§7.3(11) 第 9 列
        it('請求封套: { t: req, id(合 id 格式), func, input, authorization }, 全部片之 id 皆為該 id, 同時多個呼叫以各自之 id 對應回覆(可亂序)', async() => {
            let t = setup({ opt: { getToken: () => 'tk' } })
            let a = await startCall(t, 'fa', { n: 1 })
            let b = await startCall(t, 'fb', { n: 2 })
            let c = await startCall(t, 'fc', { n: 3 })
            let reqs = envsOf(t.fc, 'req')
            assert.deepStrictEqual(reqs.map((r) => [r.func, r.input, r.authorization]), [['fa', { n: 1 }, 'Bearer tk'], ['fb', { n: 2 }, 'Bearer tk'], ['fc', { n: 3 }, 'Bearer tk']])
            assert.ok(reqs.every((r) => /^[A-Za-z0-9_-]{1,64}$/.test(r.id)))
            assert.strictEqual(new Set(reqs.map((r) => r.id)).size, 3, '每個呼叫各有不同之 id')
            for (let m of msgsOf(t.fc)) {
                assert.ok(m.chunks.every((s) => s.meta.id === m.env.id))
            }
            //亂序回覆
            feed(t.cs.onChunk, resEnv(c.req.id, 'C'))
            feed(t.cs.onChunk, resErrEnv(a.req.id, 'A-err'))
            feed(t.cs.onChunk, resEnv(b.req.id, 'B'))
            await resolves(c.st, 'C')
            await rejects(a.st, 'A-err')
            await resolves(b.st, 'B')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 9 列
        it('多片大訊息之片長取己方 chunkBytes 與對端 hello 之 chunkBytes 之較小者', async() => {
            let cases = [
                [524288, 16384, 16384], [16384, 524288, 16384], [65536, 32768, 32768], [32768, 65536, 32768], [16384, 16384, 16384],
            ]
            for (let [own, peer, exp] of cases) {
                let t = setup({ opt: { chunkBytes: own }, hello: { chunkBytes: peer } })
                let a = call(t, 'f', 'x'.repeat(100000))
                await idle()
                ackAll(t.fc)
                let m = msgsOf(t.fc)[0]
                assert.strictEqual(m.total, Math.ceil(m.size / exp), `own=${own} peer=${peer}`)
                assert.ok(m.chunks.slice(0, -1).every((s) => s.bytes.length === exp), '除末片外每片恰為較小之片長')
                assert.ok(m.chunks.at(-1).bytes.length <= exp)
                t.cs.close()
                await rejects(a, 'closed')
            }
        })

        //§7.3(11) 第 9 列
        it('ack 帶拒絕碼: 屬 ACK_CODES 者以該碼 reject, 不屬者與畸形 ack 以 protocol error reject(推送與 execute 同)', async() => {
            for (let code of ACK_CODES) {
                let t = setup()
                let st = call(t, 'f', 1)
                await idle()
                ackAll(t.fc, { ok: false, code })
                await rejects(st, code, code)
                assert.strictEqual(t.timer.pending(), 0)
            }
            let getterThrow = {}
            Object.defineProperty(getterThrow, 'ok', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            let others = [
                { ok: false, code: 'weird' }, { ok: false, code: 'timeout' }, { ok: false }, { ok: 'yes' }, { ok: false, code: 123 },
                null, 'x', 5, [], getterThrow,
            ]
            for (let r of others) {
                let t = setup()
                let st = call(t, 'f', 1)
                await idle()
                assert.doesNotThrow(() => ackAll(t.fc, r))
                await rejects(st, 'protocol error', lab(r))
                let t2 = setup()
                let st2 = callPush(t2, 1)
                await idle()
                ackAll(t2.fc, r)
                await rejects(st2, 'protocol error', `${lab(r)}(push)`)
            }
        })

    })


    describe('push', function() {

        //§7.3(11) 第 10 列
        it('單片: 送出 push 封套並於全部片段 ack 後 resolve undefined(不等伺服端回覆), 不殘留計時器', async() => {
            let t = setup({ opt: { getToken: () => 'tk' } })
            let st = callPush(t, { a: [1, 2] })
            await idle()
            assert.strictEqual(st.state, 'pending', 'ack 前不得 resolve')
            let env = envsOf(t.fc, 'push')[0]
            assert.ok(env, '送出 t 為 push 之封套')
            assert.deepStrictEqual({ ...env, id: 'x' }, { t: 'push', id: 'x', mode: 'deliver', data: { a: [1, 2] }, authorization: 'Bearer tk' })
            assert.ok(/^[A-Za-z0-9_-]{1,64}$/.test(env.id))
            ackAll(t.fc)
            await resolves(st, undefined)
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 10 列
        it('多片: 最後一片 ack 前不得 resolve; 全部 ack 後才 resolve; 假值 data 原樣送出', async() => {
            let t = setup()
            let st = callPush(t, 'x'.repeat(100000))
            await idle()
            let total = t.fc.sent[0].meta.total
            assert.ok(total > 4)
            for (let i = 0; i < total - 1; i++) {
                let todo = t.fc.sent.filter((s) => !ackedSet.has(s))
                ackedSet.add(todo[0])
                todo[0].ackCb({ ok: true })
                await idle()
                assert.strictEqual(st.state, 'pending', `第 ${i + 1} 片 ack 後仍未全部確認`)
            }
            ackAll(t.fc)
            await resolves(st, undefined)

            for (let d of [0, false, '', null]) {
                let t2 = setup()
                let s2 = callPush(t2, d)
                await idle()
                ackAll(t2.fc)
                await resolves(s2, undefined)
                let env = envsOf(t2.fc, 'push')[0]
                assert.ok(Object.hasOwn(env, 'data'), lab(d))
                assert.deepStrictEqual(env.data, d, lab(d))
            }
        })

        //§7.3(11) 第 10 列
        it('ropt.mode: broadcast、deliver 取原值, 其他值(大小寫不同、非字串、讀取拋錯、ropt 非物件)一律為 deliver, 且只讀取一次', async() => {
            let throwing = {}
            Object.defineProperty(throwing, 'mode', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })
            let cases = [
                [{ mode: 'broadcast' }, 'broadcast'], [{ mode: 'deliver' }, 'deliver'], [{}, 'deliver'], [undefined, 'deliver'], [null, 'deliver'],
                [{ mode: 'BROADCAST' }, 'deliver'], [{ mode: 'x' }, 'deliver'], [{ mode: '' }, 'deliver'], [{ mode: 1 }, 'deliver'], [{ mode: null }, 'deliver'], [{ mode: ['broadcast'] }, 'deliver'],
                [{ mode: '__proto__' }, 'deliver'], ['broadcast', 'deliver'], [throwing, 'deliver'],
            ]
            for (let [ropt, exp] of cases) {
                let t = setup()
                let st = callPush(t, 1, undefined, ropt)
                await idle()
                ackAll(t.fc)
                await resolves(st, undefined)
                assert.strictEqual(envsOf(t.fc, 'push')[0].mode, exp, lab(ropt))
            }
            let reads = 0
            let ropt = {
                get mode() {
                    reads += 1
                    return reads === 1 ? 'broadcast' : 'deliver'
                }
            }
            let t = setup()
            let st = callPush(t, 1, undefined, ropt)
            await idle()
            ackAll(t.fc)
            await resolves(st, undefined)
            assert.strictEqual(reads, 1, 'mode 只讀一次')
            assert.strictEqual(envsOf(t.fc, 'push')[0].mode, 'broadcast')
        })

        //§7.3(11) 第 10 列
        it('push 之 getToken 失敗、輸入不可序列化、過大、送出失敗、ack 拒絕碼: 與 execute 同以固定詞彙 reject', async() => {
            let t = setup({ opt: { getToken: () => Promise.reject(new Error('x')) } })
            await rejects(callPush(t, 1), 'getToken failed')
            assert.deepStrictEqual(evOf(t, 'error'), [['getToken failed']])

            let t2 = setup()
            await rejects(callPush(t2, 1n), 'invalid input: must be serializable')
            let t3 = setup({ hello: { maxMessageBytes: 16384 } })
            await rejects(callPush(t3, 'x'.repeat(20000)), 'message too large')
            let t4 = setup({ conn: { sendChunk: () => false } })
            await rejects(callPush(t4, 1), 'disconnected')
            let t5 = setup()
            let st5 = callPush(t5, 1)
            await idle()
            ackAll(t5.fc, { ok: false, code: 'permission denied' })
            await rejects(st5, 'permission denied')
            for (let x of [t, t2, t3, t4, t5]) {
                assert.strictEqual(x.timer.pending(), 0)
            }
        })

        //§7.3(11) 第 10 列
        it('push 中途 abort(尚有片未 ack): 送 cancel 並以 signal.reason reject; 全部 ack 而已 resolve 者不受其後 abort 影響(不送 cancel)', async() => {
            let t = setup()
            let ac = new AbortController()
            let st = callPush(t, 'x'.repeat(100000), undefined, { signal: ac.signal })
            await idle()
            let id = t.fc.sent[0].meta.id
            ac.abort('stop')
            await rejects(st, 'stop')
            let cancels = envsOf(t.fc, 'cancel')
            assert.strictEqual(cancels.length, 1)
            assert.strictEqual(cancels[0].id, id)
            ackAll(t.fc)
            assert.strictEqual(t.timer.pending(), 0)

            let ac2 = new AbortController()
            let st2 = callPush(t, 1, undefined, { signal: ac2.signal })
            await idle()
            ackAll(t.fc)
            await resolves(st2, undefined)
            let n = t.fc.sent.length
            ac2.abort('late')
            assert.strictEqual(t.fc.sent.length, n, '已完成者 abort 不再送 cancel')
        })

        //§7.3(11) 第 10 列
        it('push 於傳輸中斷時: 尚有片未 ack 者以 disconnected 落定; ack 逾時以 timeout 落定', async() => {
            let t = setup()
            let st = callPush(t, 'x'.repeat(100000))
            await idle()
            disc(t)
            await rejects(st, 'disconnected')

            let t2 = setup()
            let st2 = callPush(t2, 1)
            await idle()
            t2.timer.advance(30000)
            await rejects(st2, 'timeout')
            assert.deepStrictEqual(t2.fc.terminates, ['timeout'])
            assert.strictEqual(t2.timer.pending(), 0)
        })

    })

    describe('cbProgress', function() {

        //§7.3(11) 第 11 列
        it('上行進度: 每片 ack 回呼一次 { prog, p, m: upload }; prog 為 0~100 整數且不倒退, p 為已確認之位元組數, 末次為 100', async() => {
            let t = setup()
            let evs = []
            let st = call(t, 'f', 'x'.repeat(100000), (e) => evs.push(e))
            await idle()
            let total = t.fc.sent[0].meta.total
            assert.ok(total >= 6)
            let acked = 0
            let steps = 0
            for (;;) {
                let s = t.fc.sent.find((x) => !ackedSet.has(x))
                if (!s) {
                    break
                }
                ackedSet.add(s)
                acked += s.bytes.length
                let n0 = evs.length
                s.ackCb({ ok: true })
                assert.strictEqual(evs.length, n0 + 1, '每片 ack 回呼一次')
                let e = evs.at(-1)
                assert.deepStrictEqual(Object.keys(e).sort(), ['m', 'p', 'prog'])
                assert.strictEqual(e.m, 'upload')
                assert.strictEqual(e.p, acked, 'p 為已確認之位元組數')
                steps++
            }
            assert.strictEqual(steps, total)
            let progs = evs.map((e) => e.prog)
            assert.ok(progs.every((p) => Number.isInteger(p) && p >= 0 && p <= 100), 'prog 為 0~100 整數')
            for (let i = 1; i < progs.length; i++) {
                assert.ok(progs[i] >= progs[i - 1], `prog 不倒退(第 ${i} 次)`)
            }
            assert.ok(progs[0] < 100, '首片 ack 時尚未完成')
            assert.strictEqual(progs.at(-1), 100)
            assert.strictEqual(evs.at(-1).p, msgsOf(t.fc)[0].size)
            t.cs.close()
            await rejects(st, 'closed')
        })

        //§7.3(11) 第 11 列
        it('下行進度: 每收一片回呼 { prog, p, m: download }, p 為已收之位元組數, prog 不倒退, 末片(封套解碼成功後)才為 100', async() => {
            let t = setup()
            let evs = []
            let { st, req } = await startCall(t, 'f', 1, (e) => evs.push(e))
            let up = evs.filter((e) => e.m === 'upload')
            assert.strictEqual(up.length, 1)
            assert.strictEqual(up[0].prog, 100, '單片請求 ack 後即 100')
            let dl = () => evs.filter((e) => e.m === 'download')
            let cs = chunksOf(resEnv(req.id, 'q'.repeat(60000)), 16384)
            assert.ok(cs.length >= 4)
            let got = 0
            for (let i = 0; i < cs.length; i++) {
                got += cs[i].bytes.length
                push1(t, cs[i].meta, cs[i].bytes)
                assert.strictEqual(dl().length, i + 1)
                assert.strictEqual(dl().at(-1).p, got, 'p 為已收位元組數')
                if (i < cs.length - 1) {
                    assert.ok(dl().at(-1).prog < 100)
                }
            }
            let progs = dl().map((e) => e.prog)
            for (let i = 1; i < progs.length; i++) {
                assert.ok(progs[i] >= progs[i - 1])
            }
            assert.strictEqual(progs.at(-1), 100)
            await resolves(st, 'q'.repeat(60000))
        })

        //§7.3(11) 第 11 列
        it('cbProgress 同步拋錯: 不外洩、不中斷呼叫, 且全程只記一次診斷', async() => {
            let t = setup()
            let n = 0
            let cb = () => {
                n++
                throw new Error('cb boom')
            }
            let leakList = await collectLeaks(async() => {
                let { st, req } = await startCall(t, 'f', 'x'.repeat(100000), cb)
                for (let c of chunksOf(resEnv(req.id, 'q'.repeat(60000)), 16384)) {
                    push1(t, c.meta, c.bytes)
                }
                await resolves(st, 'q'.repeat(60000))
            })
            assert.deepStrictEqual(leakList, [])
            assert.ok(n >= 8, '每個進度事件皆呼叫(拋錯後仍續呼叫)')
            assert.strictEqual(t.logs.filter((l) => l.label === 'cbProgress threw').length, 1, '只記一次')
            assert.deepStrictEqual(evOf(t, 'error'), [], '不發 error 事件')
        })

        //§7.3(11) 第 11 列
        it('cbProgress 回傳被拒絕之 Promise(含 async 函數拋錯): 不成為未處理之拒絕, 不中斷呼叫, 只記一次診斷; 先拋錯後拒絕亦合計一次', async() => {
            let makers = [
                () => Promise.reject(new Error('rej')),
                async() => {
                    throw new Error('async boom')
                },
                () => ({ then: (f, r) => r(new Error('thenable')) }),
            ]
            for (let mk of makers) {
                let t = setup()
                let leakList = await collectLeaks(async() => {
                    let { st, req } = await startCall(t, 'f', 'x'.repeat(100000), mk)
                    for (let c of chunksOf(resEnv(req.id, 'q'.repeat(60000)), 16384)) {
                        push1(t, c.meta, c.bytes)
                    }
                    await resolves(st, 'q'.repeat(60000))
                })
                assert.deepStrictEqual(leakList, [])
                assert.strictEqual(t.logs.filter((l) => l.label === 'cbProgress threw').length, 1)
            }
            let t2 = setup()
            let k = 0
            let mixed = () => {
                k++
                if (k === 1) {
                    throw new Error('first sync')
                }
                return Promise.reject(new Error('later async'))
            }
            let leakList2 = await collectLeaks(async() => {
                let { st, req } = await startCall(t2, 'f', 'x'.repeat(100000), mixed)
                feed(t2.cs.onChunk, resEnv(req.id, 1))
                await resolves(st, 1)
            })
            assert.deepStrictEqual(leakList2, [])
            assert.strictEqual(t2.logs.filter((l) => l.label === 'cbProgress threw').length, 1, '先拋錯後拒絕共只記一次')
        })

        //§7.3(11) 第 11 列
        it('cbProgress 非可用回呼(字串、數字、null、物件、陣列): 不呼叫、不影響呼叫', async() => {
            for (let cb of ['x', 5, null, {}, [], true]) {
                let t = setup()
                let { st, req } = await startCall(t, 'f', 1, cb)
                feed(t.cs.onChunk, resEnv(req.id, 'ok'))
                await resolves(st, 'ok', lab(cb))
                assert.deepStrictEqual(t.logs.filter((l) => l.label === 'cbProgress threw'), [])
            }
        })

        //§7.3(11) 第 11 列
        it('cbProgress 內重入: 呼叫 cs.close() 者該呼叫以 closed 落定; 中止 signal 者送 cancel 並以 signal.reason 落定; 皆不拋出', async() => {
            let t = setup()
            let st = call(t, 'f', 'x'.repeat(100000), () => {
                t.cs.close()
            })
            await idle()
            assert.doesNotThrow(() => ackAll(t.fc))
            await rejects(st, 'closed')
            assert.deepStrictEqual(t.fc.closes, ['closed'])
            assert.strictEqual(t.timer.pending(), 0)

            let t2 = setup()
            let ac = new AbortController()
            let st2 = call(t2, 'f', 'x'.repeat(100000), () => ac.abort('why'), { signal: ac.signal })
            await idle()
            assert.doesNotThrow(() => ackAll(t2.fc))
            await rejects(st2, 'why')
            assert.strictEqual(envsOf(t2.fc, 'cancel').length, 1)
            ackAll(t2.fc)
            assert.strictEqual(t2.timer.pending(), 0)
        })

    })


    describe('close', function() {

        //§7.3(11) 第 12 列
        it('close 恆 resolve(undefined): 無連線、重複呼叫、已被拒或已 shutdown 後亦然', async() => {
            let t = setup({ connect: false })
            let p = t.cs.close()
            assert.ok(p instanceof Promise)
            assert.strictEqual(await p, undefined)
            assert.strictEqual(await t.cs.close(), undefined)
            let t2 = setup()
            t2.cs.onDenied()
            assert.strictEqual(await t2.cs.close(), undefined)
            let t3 = setup()
            t3.cs.shutdown('timeout')
            assert.strictEqual(await t3.cs.close(), undefined)
            await rejects(call(t3, 'f', 1), 'timeout', '首個關閉碼不因 close 改變')
        })

        //§7.3(11) 第 12 列
        it('close 後: 排隊與在途呼叫以 closed 落定, 連線以 closed 關閉並發 connClose(closed), 其後之 execute 與 push 立即 reject closed, 不殘留計時器', async() => {
            let n = 0
            let t = setup({ opt: { getToken: () => (++n === 2 ? new Promise(() => {}) : 'tok') } })
            let a = await startCall(t, 'a', 1)
            let b = call(t, 'b', 2)
            let c = callPush(t, 'x'.repeat(100000))
            await idle()
            assert.strictEqual(b.state, 'pending')
            await t.cs.close()
            await rejects(a.st, 'closed', '在途')
            await rejects(b, 'closed', '排隊')
            await rejects(c, 'closed', '推送中')
            assert.deepStrictEqual(t.fc.closes, ['closed'])
            assert.deepStrictEqual(evOf(t, 'connClose'), [['closed']])
            await rejects(call(t, 'd', 4), 'closed')
            await rejects(callPush(t, 5), 'closed')
            assert.strictEqual(t.timer.pending(), 0)
            //不再重連: 之後之連線被立即關閉
            let fc2 = reconnect(t)
            assert.deepStrictEqual(fc2.closes, ['closed'])
            assert.deepStrictEqual(evOf(t, 'connOpen'), [[]], 'close 前之那次 connOpen 之外無新增')
        })

        //§7.3(11) 第 12 列
        it('conn.close 拋錯或回傳被拒絕之 Promise: close 仍 resolve, 不外洩', async() => {
            for (let over of [{
                close: () => {
                    throw new Error('boom')
                }
            }, { close: () => Promise.reject(new Error('rej')) }]) {
                let leakList = await collectLeaks(async() => {
                    let t = setup({ conn: over })
                    let a = await startCall(t)
                    assert.strictEqual(await t.cs.close(), undefined)
                    await rejects(a.st, 'closed')
                })
                assert.deepStrictEqual(leakList, [])
            }
        })

        //§7.3(11) 第 12 列
        it('close 後中止 signal 不再有動作(監聽已移除, 不送 cancel)', async() => {
            let t = setup()
            let ac = new AbortController()
            let a = await startCall(t, 'a', 1, undefined, { signal: ac.signal })
            await t.cs.close()
            await rejects(a.st, 'closed')
            let n = t.fc.sent.length
            ac.abort('late')
            assert.strictEqual(t.fc.sent.length, n)
        })

    })


    describe('排隊政策', function() {

        //§7.3(11) 第 13 列
        it('hello 前之呼叫(含尚未連線、已連線未 hello、連線後又中斷)皆不送出, 於連線 → 中斷 → 重連之後才於新連線送出, 舊連線從未收到', async() => {
            let t = setup({ connect: false })
            let a = call(t, 'qa', 1)
            await idle()
            assert.strictEqual(a.state, 'pending', '尚未連線')
            let fc1 = t.fc
            t.cs.onConnect(fc1.conn)
            await idle()
            assert.strictEqual(fc1.sent.length, 0, '已連線但未 hello')
            disc(t)
            await idle()
            assert.strictEqual(a.state, 'pending', '中斷不使排隊者落定')
            let fc2 = reconnect(t, {}, false)
            await idle()
            assert.strictEqual(fc2.sent.length, 0, '重連後仍須等 hello')
            t.cs.onHello({ ...HELLO })
            await idle()
            ackAll(fc2)
            assert.strictEqual(fc1.sent.length, 0)
            let reqs = envsOf(fc2, 'req')
            assert.deepStrictEqual(reqs.map((r) => r.func), ['qa'])
            feed(t.cs.onChunk, resEnv(reqs[0].id, 'done'))
            await resolves(a, 'done')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 13 列
        it('已送出任一片者於 onDisconnect 以 disconnected 落定, 同時排隊者保留並於下次連線之 hello 後送出', async() => {
            let t = setup()
            let a = await startCall(t, 'sent', 1) //在途
            let big = call(t, 'bigsent', 'x'.repeat(200000)) //部分片已送出亦屬在途
            await idle()
            disc(t)
            await rejects(a.st, 'disconnected')
            await rejects(big, 'disconnected')
            let fc2 = reconnect(t, {}, false)
            let w = call(t, 'queued', 2) //於 hello 前呼叫
            await idle()
            assert.strictEqual(w.state, 'pending')
            disc(t) //hello 前再次中斷
            await idle()
            assert.strictEqual(w.state, 'pending', '多次中斷仍保留')
            let fc3 = reconnect(t)
            await idle()
            ackAll(fc3)
            assert.strictEqual(fc2.sent.length, 0)
            assert.deepStrictEqual(envsOf(fc3, 'req').map((r) => r.func), ['queued'])
            feed(t.cs.onChunk, resEnv(envsOf(fc3, 'req')[0].id, 'ok'))
            await resolves(w, 'ok')
        })

        //§7.3(11) 第 13 列
        it('多個排隊者於 hello 後各送出恰一次(以 id 區分), 不重送、不遺漏', async() => {
            let t = setup({ hello: false })
            let sts = []
            for (let i = 0; i < 5; i++) {
                sts.push(call(t, `w${i}`, i))
            }
            await idle()
            assert.strictEqual(t.fc.sent.length, 0)
            t.cs.onHello({ ...HELLO })
            await idle()
            ackAll(t.fc)
            let reqs = envsOf(t.fc, 'req')
            assert.deepStrictEqual(reqs.map((r) => r.func).sort(), ['w0', 'w1', 'w2', 'w3', 'w4'])
            assert.strictEqual(new Set(reqs.map((r) => r.id)).size, 5)
            for (let r of reqs) {
                feed(t.cs.onChunk, resEnv(r.id, r.func))
            }
            for (let i = 0; i < 5; i++) {
                await resolves(sts[i], `w${i}`)
            }
        })

        //§7.3(11) 第 13 列
        it('等待者逾時後不殘留: 以 timeout 落定(不送 cancel), 不殘留計時器, 其後之 hello 不再送出該呼叫之片段', async() => {
            let t = setup({ connect: false, opt: { timeout: 1000 } })
            let w = call(t, 'late', 'x'.repeat(100000))
            await idle()
            assert.strictEqual(t.timer.pending(), 1)
            t.timer.advance(1000)
            await rejects(w, 'timeout')
            assert.deepStrictEqual(trOf(t, 'execute-timeout').length, 1)
            assert.strictEqual(t.timer.pending(), 0)
            t.cs.onConnect(t.fc.conn)
            t.cs.onHello({ ...HELLO })
            await idle()
            assert.strictEqual(t.fc.sent.length, 0, '已逾時之等待者不得於 hello 後送出, 亦無 cancel')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 13 列
        it('等待者 abort 後不殘留: 以 signal.reason 落定(不送 cancel), 不殘留計時器, 其後之 hello 不再送出該呼叫之片段; 其他等待者不受影響', async() => {
            let t = setup({ connect: false })
            let ac = new AbortController()
            let w = call(t, 'gone', 1, undefined, { signal: ac.signal })
            let keep = call(t, 'keep', 2)
            await idle()
            ac.abort('bye')
            await rejects(w, 'bye')
            assert.strictEqual(keep.state, 'pending')
            t.cs.onConnect(t.fc.conn)
            t.cs.onHello({ ...HELLO })
            await idle()
            ackAll(t.fc)
            assert.deepStrictEqual(envsOf(t.fc, 'req').map((r) => r.func), ['keep'])
            assert.strictEqual(envsOf(t.fc, 'cancel').length, 0)
            feed(t.cs.onChunk, resEnv(envsOf(t.fc, 'req')[0].id, 'ok'))
            await resolves(keep, 'ok')
            assert.strictEqual(t.timer.pending(), 0)
        })

        //§7.3(11) 第 13 列
        it('舊連線遲到之 ack 不影響新連線之呼叫', async() => {
            let t = setup()
            let a = call(t, 'a', 'x'.repeat(100000))
            await idle()
            let fc1 = t.fc
            let late = fc1.sent.slice()
            disc(t)
            await rejects(a, 'disconnected')
            let fc2 = reconnect(t)
            let b = await startCall(t, 'b', 2)
            let n2 = fc2.sent.length
            for (let s of late) {
                s.ackCb({ ok: true })
                s.ackCb({ ok: false, code: 'permission denied' })
            }
            await idle()
            assert.strictEqual(b.st.state, 'pending')
            assert.strictEqual(fc2.sent.length, n2)
            feed(t.cs.onChunk, resEnv(b.req.id, 'ok'))
            await resolves(b.st, 'ok')
            assert.strictEqual(t.timer.pending(), 0)
        })

    })


    describe('hello、getAuthorization 與 emit', function() {

        //§7.3(11) 第 14 列
        it('hello(): 客戶端 hello 之內容為 { v: 2, chunkBytes: 己方片長 }(不含 authorization)', function() {
            assert.deepStrictEqual(setup({ connect: false }).cs.hello(), { v: 2, chunkBytes: 524288 })
            assert.deepStrictEqual(setup({ connect: false, opt: { chunkBytes: 65536 } }).cs.hello(), { v: 2, chunkBytes: 65536 })
            assert.deepStrictEqual(setup({ connect: false, opt: { chunkBytes: 16384 } }).cs.hello(), { v: 2, chunkBytes: 16384 })
        })

        //§7.3(11) 第 14 列
        it('getAuthorization(): resolve 以 tokenType、空白、token 組成之字串, 非字串之 token 以空字串組, 同步或非同步 getToken 皆可', async() => {
            let cases = [
                [() => 'abc', undefined, 'Bearer abc'], [async() => 'abc', undefined, 'Bearer abc'], [() => 'abc', 'Basic', 'Basic abc'],
                [() => '', undefined, 'Bearer '], [() => undefined, undefined, 'Bearer '], [() => 123, undefined, 'Bearer '], [() => null, undefined, 'Bearer '],
            ]
            for (let [getToken, tokenType, exp] of cases) {
                let t = setup({ connect: false, opt: tokenType === undefined ? { getToken } : { getToken, tokenType } })
                let p = t.cs.getAuthorization()
                assert.ok(p instanceof Promise)
                await resolves(track(p), exp)
                assert.deepStrictEqual(evOf(t, 'error'), [])
            }
            //預設 getToken 回空字串
            let t = setup({ connect: false })
            await resolves(track(t.cs.getAuthorization()), 'Bearer ')
        })

        //§7.3(11) 第 14 列
        it('getAuthorization() 之 getToken 拋錯或 reject(含 reject(undefined)): reject getToken failed 並發 error(getToken failed)一次', async() => {
            let makers = [
                () => {
                    throw new Error('SECRET-x')
                },
                () => Promise.reject(new Error('SECRET-y')),
                () => Promise.reject(undefined),
                async() => {
                    throw new Error('SECRET-z')
                },
            ]
            for (let getToken of makers) {
                let t = setup({ connect: false, opt: { getToken } })
                await rejects(track(t.cs.getAuthorization()), 'getToken failed')
                assert.deepStrictEqual(evOf(t, 'error'), [['getToken failed']])
            }
        })

        //§7.3(11) 第 14 列(R-CR-18: 已發生之終止原因先定案再通知)
        it('getAuthorization() 失敗後, 於通知中(error 監聽者、funLog)或其後才呼叫 close()、shutdown(任一原因)者, 終態皆為 getToken failed(不改寫已發生之原因)', async() => {
            let boom = () => {
                throw new Error('x')
            }
            for (let how of ['close', 'shutdown']) {
                for (let where of ['error', 'funLog', 'after']) {
                    let t = null
                    let end = () => how === 'close' ? t.cs.close() : t.cs.shutdown('disconnected')
                    let funLog = (label) => {
                        if (where === 'funLog' && label === 'getToken failed') {
                            end()
                        }
                    }
                    t = setup({ connect: false, opt: { getToken: boom, funLog } })
                    if (where === 'error') {
                        t.wo.on('error', end)
                    }
                    let waiting = track(t.cs.execute('f', 1)) //等候hello
                    await rejects(track(t.cs.getAuthorization()), 'getToken failed')
                    if (where === 'after') {
                        assert.strictEqual(waiting.state, 'pending') //失敗本身不關閉會期: 由轉接層決定
                        end()
                    }
                    await rejects(waiting, 'getToken failed', `${how} ${where} 等候中`)
                    await rejects(track(t.cs.execute('g', 1)), 'getToken failed', `${how} ${where} 其後`)
                    assert.deepStrictEqual(evOf(t, 'error'), [['getToken failed']])
                }
            }
        })

        //§7.3(11) 第 14 列
        it('getAuthorization() 失敗後再次呼叫(轉接層重試)者, 先前之失敗不再決定終態: 其後 close() 之終態為 closed', async() => {
            for (let when of ['resolved', 'pending']) {
                let bad = true
                let t = setup({
                    connect: false,
                    opt: {
                        getToken: () => {
                            if (bad) {
                                throw new Error('x')
                            }
                            return 'tk'
                        }
                    }
                })
                await rejects(track(t.cs.getAuthorization()), 'getToken failed')
                bad = false
                let again = track(t.cs.getAuthorization())
                if (when === 'resolved') {
                    await resolves(again, 'Bearer tk')
                }
                t.cs.close()
                await rejects(track(t.cs.execute('g', 1)), 'closed', when)
                await resolves(again, 'Bearer tk')
            }
        })

        //§7.3(11) 第 14 列
        it('getAuthorization() 重疊呼叫: 只有最近一次之結果決定「取權杖失敗」之狀態; 較舊者晚到之失敗只 reject 並發 trace(token-late), 不發 error, 不改寫其後之終態', async() => {
            //newer: 較新一次於舊者落定前之狀態; older: 較舊一次之結果
            let cases = ['resolved', 'pending', 'rejected'].flatMap((newer) => ['rejected', 'resolved'].map((older) => [newer, older]))
            assert.strictEqual(cases.length, 6)
            for (let [newer, older] of cases) {
                let lb = `${newer} ${older}`
                let gs = []
                let getToken = () => new Promise((resolve, reject) => {
                    gs.push({ resolve, reject })
                })
                let t = setup({ hello: false, opt: { getToken } })
                let waiting = track(t.cs.execute('f', 1)) //等候hello
                let p1 = track(t.cs.getAuthorization())
                let p2 = track(t.cs.getAuthorization())
                await idle()
                assert.strictEqual(gs.length, 2, lb)
                if (newer === 'resolved') {
                    gs[1].resolve('new')
                    await resolves(p2, 'Bearer new', lb)
                }
                else if (newer === 'rejected') {
                    gs[1].reject(new Error('x'))
                    await rejects(p2, 'getToken failed', lb)
                }
                let n = evOf(t, 'error').length
                assert.strictEqual(n, newer === 'rejected' ? 1 : 0, lb)
                assert.strictEqual(trOf(t, 'token-late').length, 0, lb) //最近一次之結果不屬晚到
                if (older === 'rejected') {
                    gs[0].reject(new Error('x'))
                    await rejects(p1, 'getToken failed', lb)
                }
                else {
                    gs[0].resolve('old')
                    await resolves(p1, 'Bearer old', lb)
                }
                assert.strictEqual(evOf(t, 'error').length, n, lb)
                assert.deepStrictEqual(trOf(t, 'token-late'), older === 'rejected' ? [{ type: 'token-late' }] : [], lb)
                assert.strictEqual(waiting.state, 'pending', lb)
                t.cs.close()
                let code = newer === 'rejected' ? 'getToken failed' : 'closed'
                await rejects(waiting, code, lb)
                await rejects(track(t.cs.execute('g', 1)), code, lb)
                assert.deepStrictEqual(t.fc.closes, [code], lb) //終態原因即交給conn.close者
                assert.deepStrictEqual(evOf(t, 'connClose'), [[code]], lb)
            }
        })

        //§7.3(11) 第 14 列
        it('getAuthorization() 之失敗晚於永久關閉: 只 reject 並發 trace(token-late), 不發 error, 終態仍為先前之原因; 關閉前即失敗者照發 error', async() => {
            //how: 關閉之途徑; code: 其終態; errs: 該途徑自己所發之error
            let ways = [
                ['close', (t) => t.cs.close(), 'closed', []],
                ['shutdown', (t) => t.cs.shutdown('disconnected'), 'disconnected', []],
                ['denied', (t) => t.cs.onDenied(), 'permission denied', [['permission denied']]],
            ]
            for (let [how, end, code, errs] of ways) {
                for (let bad of [new Error('x'), undefined]) {
                    let lb = `${how} ${lab(bad)}`
                    let fail = null
                    let t = setup({
                        hello: false,
                        opt: {
                            getToken: () => new Promise((resolve, reject) => {
                                fail = () => reject(bad)
                            })
                        }
                    })
                    let p = track(t.cs.getAuthorization())
                    await idle()
                    end(t)
                    assert.deepStrictEqual(evOf(t, 'error'), errs, lb)
                    fail()
                    await rejects(p, 'getToken failed', lb)
                    assert.deepStrictEqual(evOf(t, 'error'), errs, lb)
                    assert.deepStrictEqual(trOf(t, 'token-late'), [{ type: 'token-late' }], lb)
                    await rejects(track(t.cs.execute('g', 1)), code, lb)
                }
            }

            //對照: 未關閉時同一失敗照發error, 不發token-late
            let t = setup({ hello: false, opt: { getToken: () => Promise.reject(new Error('x')) } })
            await rejects(track(t.cs.getAuthorization()), 'getToken failed')
            assert.deepStrictEqual(evOf(t, 'error'), [['getToken failed']])
            assert.strictEqual(trOf(t, 'token-late').length, 0)
        })

        //§7.3(11) 第 14 列
        it('逐則請求之 getToken 失敗: 該呼叫先落定再通知, error 監聽者內同步 close() 者該呼叫仍為 getToken failed, 其他呼叫為 closed', async() => {
            for (let kind of ['execute', 'push']) {
                let n = 0
                let t = setup({
                    opt: {
                        getToken: () => {
                            n += 1
                            if (n === 1) {
                                throw new Error('x')
                            }
                            return new Promise(() => {}) //其他呼叫: 等權杖中
                        }
                    }
                })
                t.wo.on('error', () => t.cs.close())
                let a = track(kind === 'execute' ? t.cs.execute('f', 1) : t.cs.push(1))
                let b = track(t.cs.execute('g', 1))
                await rejects(a, 'getToken failed', kind)
                await rejects(b, 'closed', kind)
                assert.deepStrictEqual(evOf(t, 'error'), [['getToken failed']])
                await rejects(track(t.cs.execute('h', 1)), 'closed', kind) //逐則請求之失敗不是會期之終止原因
            }
        })

        //§7.3(11) 第 14 列
        it('emit(name, ...args): 轉接層發事件, 監聽者收到全部參數; name 非字串或空字串者同步拋錯 invalid name', function() {
            let t = setup({ connect: false })
            let got = []
            t.wo.on('custom', (...a) => got.push(a))
            assert.strictEqual(t.cs.emit('custom', 1, 'two', { three: 3 }), undefined)
            assert.deepStrictEqual(got, [[1, 'two', { three: 3 }]])
            t.cs.emit('connReconnect')
            assert.deepStrictEqual(evOf(t, 'connReconnect'), [[]])
            t.cs.emit('noListener', 1) //無監聽者亦可
            for (let bad of ['', undefined, null, 5, {}, [], Symbol('x')]) {
                assert.throws(() => t.cs.emit(bad), (e) => e instanceof Error && e.message === 'invalid name: must be a non-empty string', lab(bad))
            }
        })

        //§7.3(11) 第 14 列
        it('emit 之監聽者隔離: 同步拋錯與回傳被拒絕之 Promise 皆不外洩, 其餘監聽者照常呼叫, 並發 error(listener threw); 診斷為固定詞彙', async() => {
            let t = setup({ connect: false })
            t.wo.on('connReconnect', () => {
                throw new Error('SECRET-listener')
            })
            t.wo.on('connReconnect', async() => {
                throw new Error('SECRET-async-listener')
            })
            let leakList = await collectLeaks(async() => {
                assert.doesNotThrow(() => t.cs.emit('connReconnect', 'arg'))
                await idle()
            })
            assert.deepStrictEqual(leakList, [])
            assert.deepStrictEqual(evOf(t, 'connReconnect'), [['arg']], '先掛之監聽者照常收到')
            assert.deepStrictEqual(evOf(t, 'error'), [['listener threw'], ['listener threw']], '每個失敗之監聽者各通報一次')
            assert.ok(t.logs.some((l) => l.label === 'listener threw'))
            assert.ok(t.logs.every((l) => !dumpAll([l.label, l.safe]).includes('SECRET')))
        })

        //§7.3(11) 第 14 列
        it('error 事件之監聽者拋錯不再發 error(防遞迴)', async() => {
            let t = setup({ connect: false })
            t.noVocab = true
            t.wo.on('error', () => {
                throw new Error('boom')
            })
            let leakList = await collectLeaks(async() => {
                assert.doesNotThrow(() => t.cs.emit('error', 'disconnected'))
            })
            assert.deepStrictEqual(leakList, [])
            assert.deepStrictEqual(evOf(t, 'error'), [['disconnected']], '只有原事件, 無 listener threw')
        })

    })


    describe('隔離、計時器與詞彙', function() {

        //§7.3(11) 第 1 列, §7.3(11) 第 4 列, §7.3(11) 第 9 列
        it('全部計時器(hello 逾時、閒置逾時、ack 逾時、組裝逾時)皆經注入之 timer, 不呼叫全域 setTimeout 與 clearTimeout', async() => {
            let sets = []
            let base = createFakeTimer()
            let timer = {
                setTimeout: (fn, ms) => {
                    sets.push(ms)
                    return base.setTimeout(fn, ms)
                },
                clearTimeout: (id) => base.clearTimeout(id),
                advance: base.advance,
                pending: base.pending,
            }
            let used = []
            let st0 = globalThis.setTimeout
            let ct0 = globalThis.clearTimeout
            let here = (kind) => {
                if (/[\\/]src[\\/](sessionClient|_kit|_util|assembler|chunks)\.mjs/.test(new Error().stack || '')) {
                    used.push(kind)
                }
            }
            globalThis.setTimeout = (...a) => {
                here('set')
                return st0(...a)
            }
            globalThis.clearTimeout = (...a) => {
                here('clear')
                return ct0(...a)
            }
            try {
                let t = setup({ timer, hello: false })
                t.cs.onHello({ ...HELLO })
                let a = await startCall(t, 'f', 1) //閒置逾時與 ack 計時
                let cs = chunksOf(resEnv(a.req.id, 'p'.repeat(40000)), 16384)
                push1(t, cs[0].meta, cs[0].bytes) //組裝逾時
                for (let c of cs.slice(1)) {
                    push1(t, c.meta, c.bytes)
                }
                await resolves(a.st, 'p'.repeat(40000))
                let b = call(t, 'g', 2)
                await idle()
                t.timer.advance(30000) //ack 逾時
                await rejects(b, 'timeout')
                reconnect(t, {}, false) //hello 計時
                disc(t)
                t.cs.close()
            }
            finally {
                globalThis.setTimeout = st0
                globalThis.clearTimeout = ct0
            }
            assert.deepStrictEqual(used, [], '會期層不得使用全域計時器')
            for (let ms of [30000, 300000, 60000]) {
                assert.ok(sets.includes(ms), `注入之 timer 收到 ${ms}ms 之計時(ackTimeoutMs、timeout、partialTtlMs)`)
            }
        })

        //§7.3(11) 第 1 列, §7.3(11) 第 3 列, §7.3(11) 第 9 列, §7.3(11) 第 11 列, §7.3(11) 第 14 列
        it('外部成員(監聽者、getToken、cbProgress、onTrace、funLog、conn)皆拋錯或回傳被拒絕之 Promise: 不產生 unhandled rejection 與 uncaught exception, 會期照常運作', async() => {
            let leakList = await collectLeaks(async() => {
                let timer = createFakeTimer()
                let traced = []
                let n = 0
                let po = mkPo('client', {
                    onTrace: (e) => {
                        traced.push(e)
                        return Promise.reject(new Error('trace rej'))
                    },
                    funLog: () => Promise.reject(new Error('log rej')),
                    getToken: () => {
                        n++
                        if (n === 1) {
                            return Promise.reject(new Error('token rej'))
                        }
                        if (n === 2) {
                            throw new Error('token boom')
                        }
                        return 'tok'
                    },
                })
                let wo = evem()
                let ev = []
                for (let name of ['error', 'connOpen', 'connClose', 'serverPush', 'connReconnect']) {
                    wo.on(name, (...a) => ev.push([name, ...a]))
                    wo.on(name, () => {
                        throw new Error('l1')
                    })
                    wo.on(name, async() => {
                        throw new Error('l2')
                    })
                }
                let cs = createClientSession({ po, wo, timer })
                let hostile = () => createFakeConn({
                    sendChunk: () => Promise.reject(new Error('send rej')),
                    close: () => Promise.reject(new Error('close rej')),
                    terminate: () => {
                        throw new Error('term boom')
                    },
                })
                let fc = hostile()
                cs.onConnect(fc.conn)
                cs.onHello({ ...HELLO })
                let a = track(cs.execute('f', 1)) //getToken reject
                let b = track(cs.execute('f', 1)) //getToken throw
                await idle()
                assert.strictEqual(a.state, 'rejected')
                assert.strictEqual(a.v, 'getToken failed')
                assert.strictEqual(b.v, 'getToken failed')
                let cbThrow = () => {
                    throw new Error('cb boom')
                }
                let c = track(cs.execute('g', 'x'.repeat(40000), cbThrow))
                await idle()
                ackAll(fc)
                let req = envsOf(fc, 'req').at(-1)
                for (let k of chunksOf(resEnv(req.id, 'ok'), 16384)) {
                    cs.onChunk(k.meta, k.bytes, () => Promise.reject(new Error('ack rej')))
                }
                await idle()
                assert.strictEqual(c.state, 'resolved')
                assert.strictEqual(c.v, 'ok')
                for (let k of chunksOf(pushEnv('sp1', 1, 'deliver'), 16384)) {
                    cs.onChunk(k.meta, k.bytes, () => {
                        throw new Error('ack boom')
                    })
                }
                cs.emit('connReconnect')
                cs.onDisconnect({ reason: 'disconnected', code: 'disconnected by server' })
                let fc2 = hostile()
                cs.onConnect(fc2.conn)
                timer.advance(30000) //hello 逾時
                await cs.close()
                assert.ok(traced.length > 0 && traced.every((e) => Object.isFrozen(e) && typeof e.type === 'string'))
                assert.ok(ev.some((e) => e[0] === 'connOpen') && ev.some((e) => e[0] === 'serverPush'))
            })
            assert.deepStrictEqual(leakList, [])

            //以 trace 參數注入之觀察函數拋錯或回傳被拒絕之 Promise 亦被隔離
            for (let trace of [() => {
                throw new Error('trace boom')
            }, () => Promise.reject(new Error('trace rej'))]) {
                let leak2 = await collectLeaks(async() => {
                    let t = setup({ extra: { trace } })
                    let a = await startCall(t)
                    feed(t.cs.onChunk, resEnv(a.req.id, 1))
                    await resolves(a.st, 1)
                    t.timer.advance(30000)
                })
                assert.deepStrictEqual(leak2, [])
            }
        })

        //§7.3(11) 第 1 列
        it('onTrace 以凍結之 { type, ... } 事件通知計時器事件(hello-timeout 等)', function() {
            let timer = createFakeTimer()
            let evs = []
            let po = mkPo('client', { onTrace: (e) => evs.push(e), funLog: () => {} })
            let cs = createClientSession({ po, wo: evem(), timer })
            cs.onConnect(createFakeConn().conn)
            timer.advance(30000)
            assert.strictEqual(evs.length, 1)
            assert.strictEqual(evs[0].type, 'hello-timeout')
            assert.ok(Object.isFrozen(evs[0]))
        })

        //§7.3(11) 第 3 列, §7.3(11) 第 5 列, §7.3(11) 第 9 列
        it('遠端不可信之值不進入 error 事件、connClose、conn.close 之 reason 與診斷: 一律改為固定詞彙', async() => {
            let secret = 'SECRET-remote'
            let scenarios = [
                ['err 封套之 code', async(t) => {
                    let a = await startCall(t)
                    feed(t.cs.onChunk, errEnv(a.req.id, secret))
                    await rejects(a.st, 'protocol error')
                }],
                ['ack 之 code', async(t) => {
                    let st = call(t, 'f', 1)
                    await idle()
                    ackAll(t.fc, { ok: false, code: secret })
                    await rejects(st, 'protocol error')
                }],
                ['onDisconnect 之 reason 與 code', async(t) => {
                    let a = await startCall(t)
                    t.cs.onDisconnect({ reason: secret, code: secret })
                    await rejects(a.st, 'disconnected')
                }],
                ['hello 之欄位', async(t) => {
                    let t2 = t
                    t2.cs.onDisconnect({})
                    reconnect(t2, {}, false)
                    t2.cs.onHello({ v: secret, chunkBytes: secret, maxMessageBytes: secret })
                }],
                ['push 之 mode', async(t) => {
                    feed(t.cs.onChunk, pushEnv(sid(), 1, secret))
                    assert.strictEqual(evOf(t, 'serverPush').at(-1)[1].mode, 'deliver')
                }],
                ['片頭之 id 與其他欄位', async(t) => {
                    push1(t, { id: `${secret}!`, seq: secret, total: secret })
                }],
                ['res 之 state', async(t) => {
                    let a = await startCall(t)
                    feed(t.cs.onChunk, { t: 'res', id: a.req.id, state: secret })
                    await rejects(a.st, 'protocol error')
                }],
            ]
            for (let [name, run] of scenarios) {
                let t = setup()
                await run(t)
                await idle()
                let blob = dumpAll([t.ev, t.fcs.map((f) => [f.closes, f.terminates]), t.logs]) //診斷細節可為Error: 以dumpAll序列化(JSON.stringify對Error得{})
                assert.ok(!blob.includes('SECRET'), `${name}: 遠端原值不得出現在事件、關閉原因或診斷`)
                assert.deepStrictEqual(vocabIssues(t), [], name)
            }
        })

        //§7.3(11) 第 2 列, §7.3(11) 第 3 列, §7.3(11) 第 12 列
        it('重入: 事件監聽者內呼叫 close、shutdown 或 execute 皆不拋出, 落定一致(首個關閉碼為準)', async() => {
            //serverPush 監聽者內 close: 該片 ack 照回, 其後之呼叫以 closed 落定
            let t = setup()
            t.wo.on('serverPush', () => {
                t.cs.close()
            })
            assert.deepStrictEqual(feed(t.cs.onChunk, pushEnv(sid(), 1, 'deliver')), [{ ok: true }])
            await rejects(call(t, 'f', 1), 'closed')
            assert.deepStrictEqual(t.fc.closes, ['closed'])

            //connOpen 監聽者內 shutdown: 等待者落定為該碼
            let t2 = setup({ hello: false })
            let w = call(t2, 'f', 1)
            t2.wo.on('connOpen', () => {
                t2.cs.shutdown('timeout')
            })
            await idle()
            assert.doesNotThrow(() => t2.cs.onHello({ ...HELLO }))
            await rejects(w, 'timeout')
            assert.deepStrictEqual(t2.fc.closes, ['timeout'])

            //connClose 監聽者內再呼叫 execute: 排隊, 不拋出
            let t3 = setup()
            let inner = null
            t3.wo.on('connClose', () => {
                inner = call(t3, 'inner', 1)
            })
            assert.doesNotThrow(() => disc(t3))
            await idle()
            assert.strictEqual(inner.state, 'pending')
            let fc2 = reconnect(t3)
            await idle()
            ackAll(fc2)
            assert.deepStrictEqual(envsOf(fc2, 'req').map((r) => r.func), ['inner'])
            t3.cs.close()
            await rejects(inner, 'closed')

            //error 監聽者內 close(hello 不合時): 全程只關閉一次, 呼叫之落定碼與關閉碼一致
            let t4 = setup({ hello: false })
            t4.noVocab = false
            let w4 = call(t4, 'f', 1)
            t4.wo.on('error', () => {
                t4.cs.close()
            })
            await idle()
            assert.doesNotThrow(() => t4.cs.onHello({ v: 1 }))
            await drain(w4)
            assert.strictEqual(w4.state, 'rejected')
            assert.strictEqual(t4.fc.closes.length, 1)
            assert.strictEqual(w4.v, t4.fc.closes[0])
        })

    })


    for (let sync of [true, false]) {

        describe(`與真實伺服端會期相連(${sync ? 'sync' : 'microtask'})`, function() {

            function handler(link) {
                link.wsrv.on('execute', (func, input, pm) => {
                    pm.resolve(typeof input === 'string' ? input.length : input)
                })
            }

            //§7.3(11) 第 9 列
            it('多片大訊息之片長取兩端 chunkBytes 之較小者(伺服端較小、客戶端較小各一)', async() => {
                for (let [server, client] of [[{ chunkBytes: 16384 }, {}], [{}, { chunkBytes: 16384 }]]) {
                    let link = createLink({ sync, server, client })
                    handler(link)
                    link.connect()
                    await link.settle()
                    let st = track(link.cs.execute('f', 'x'.repeat(100000)))
                    await link.settle()
                    await resolves(st, 100000)
                    assert.ok(link.c2s.length >= 6)
                    assert.ok(link.c2s.every((r) => r.bytes.length <= 16384), '外送片長不超過較小者')
                    assert.strictEqual(link.timer.pending(), 0)
                }
            })

            //§7.3(11) 第 13 列
            it('排隊者跨重連保留: 中斷期間之呼叫於重連 hello 後送出並完成; 在途者於中斷時以 disconnected 落定', async() => {
                let link = createLink({ sync })
                handler(link)
                link.connect()
                await link.settle()
                link.drop()
                await link.settle()
                let queued = track(link.cs.execute('f', 7))
                await link.settle()
                assert.strictEqual(queued.state, 'pending')
                link.connect()
                await link.settle()
                await resolves(queued, 7)

                //在途: 伺服端不回覆, 中斷即以 disconnected 落定
                let link2 = createLink({ sync })
                link2.wsrv.on('execute', () => {})
                link2.connect()
                await link2.settle()
                let inflight = track(link2.cs.execute('f', 1))
                await link2.settle()
                assert.strictEqual(inflight.state, 'pending')
                link2.drop()
                await link2.settle()
                await rejects(inflight, 'disconnected')
            })

            //§7.3(11) 第 5 列
            it('伺服端主動斷線: 在途呼叫以 disconnected by server 落定並發 error 事件, 重連後可繼續使用', async() => {
                let link = createLink({ sync })
                let answer = false
                link.wsrv.on('execute', (func, input, pm) => {
                    if (answer) {
                        pm.resolve('ok')
                    }
                })
                link.connect()
                await link.settle()
                let st = track(link.cs.execute('f', 1))
                await link.settle()
                assert.strictEqual(st.state, 'pending')
                link.sc.close('server stopped')
                await link.settle()
                await rejects(st, 'disconnected by server')
                assert.ok(link.ev.c.some((e) => e[0] === 'error' && e[1] === 'disconnected by server'))
                answer = true
                link.connect()
                await link.settle()
                await resolves(track(link.cs.execute('f', 2)), 'ok')
            })

        })

    }

    //G1: 進行中之execute(以其id為片段id)收到封套t為push者為協定違規, 不得重設該呼叫之閒置計時(否則伺服端反覆送出可使呼叫永不落定)
    describe('G1: 進行中之execute收到id相同之push封套', function() {

        function open(opt = { timeout: 1000 }) {
            return setup({ opt })
        }

        //取得進行中之execute之id(自其首片之封套)
        async function startExec(t, input = 1) {
            let st = track(t.cs.execute('f', input))
            await idle()
            return { st, id: decodeEnvelope(t.fc.sent[0].bytes).id }
        }

        it('片段id與封套id皆為該execute之id、封套t為push: 負ack(protocol error)、呼叫以protocol error落定、計一次違規、不發serverPush', async() => {
            let t = open()
            let { st, id } = await startExec(t)
            let acks = feed(t.cs.onChunk, { t: 'push', id, mode: 'deliver', data: 'x' })
            await idle()
            assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }])
            assert.strictEqual(st.state, 'rejected')
            assert.strictEqual(st.v, 'protocol error')
            assert.deepStrictEqual(t.tr.filter((x) => x.type === 'protocol-violation'), [{ type: 'protocol-violation', code: 'protocol error', count: 1 }])
            assert.strictEqual(t.ev.filter((e) => e[0] === 'serverPush').length, 0)
        })

        it('多片之push封套(片段id為execute之id): 首片起之閒置重設受組裝逾時約束, 末片到齊後以protocol error落定(不發serverPush)', async() => {
            let t = open()
            let { st, id } = await startExec(t)
            let cs = chunksOf({ t: 'push', id, mode: 'deliver', data: 'y'.repeat(40000) })
            assert.ok(cs.length >= 3)
            let acks = []
            for (let c of cs.slice(0, -1)) {
                t.cs.onChunk(c.meta, c.bytes, (r) => acks.push(r))
            }
            assert.deepStrictEqual(acks, cs.slice(0, -1).map(() => ({ ok: true })))
            assert.strictEqual(st.state, 'pending')
            let last = cs[cs.length - 1]
            t.cs.onChunk(last.meta, last.bytes, (r) => acks.push(r))
            await idle()
            assert.deepStrictEqual(acks[acks.length - 1], { ok: false, code: 'protocol error' })
            assert.strictEqual(st.state, 'rejected')
            assert.strictEqual(st.v, 'protocol error')
            assert.strictEqual(t.ev.filter((e) => e[0] === 'serverPush').length, 0)
        })

        it('反覆送出(閒置逾時之一半為間隔): 第一則即落定, 不使呼叫活過閒置逾時', async() => {
            let t = open({ timeout: 1000 })
            let { st, id } = await startExec(t)
            for (let i = 0; i < 6; i++) {
                t.timer.advance(500)
                feed(t.cs.onChunk, { t: 'push', id, mode: 'deliver', data: i })
            }
            await idle()
            //1.0.1: 每則皆重設閒置計時, 6則(共3000ms)後呼叫仍未落定; 修正後第一則即以protocol error落定
            assert.strictEqual(st.state, 'rejected')
            assert.strictEqual(st.v, 'protocol error')
        })

        it('一般推送(自產id, 與進行中之呼叫無關): 照常送達(serverPush), 不影響該呼叫(其閒置逾時不被延長, 其後之回覆照常落定)', async() => {
            let t = open({ timeout: 1000 })
            let { st } = await startExec(t)
            t.timer.advance(900)
            let acks = feed(t.cs.onChunk, { t: 'push', id: 'srv-push-1', mode: 'broadcast', data: 'hello' })
            await idle()
            assert.deepStrictEqual(acks, [{ ok: true }])
            assert.deepStrictEqual(t.ev.filter((e) => e[0] === 'serverPush'), [['serverPush', 'hello', { mode: 'broadcast' }]])
            assert.strictEqual(st.state, 'pending')
            assert.strictEqual(t.tr.filter((x) => x.type === 'protocol-violation').length, 0)
            //推送不重設閒置計時: 再過150ms(自呼叫起共1050ms)呼叫以timeout落定
            t.timer.advance(150)
            await idle()
            assert.strictEqual(st.state, 'rejected')
            assert.strictEqual(st.v, 'timeout')
            //另一呼叫: 推送之後其回覆照常落定
            let t2 = open({ timeout: 1000 })
            let r2 = await startExec(t2, 2)
            feed(t2.cs.onChunk, { t: 'push', id: 'srv-push-2', mode: 'deliver', data: 'x' })
            feed(t2.cs.onChunk, { t: 'res', id: r2.id, state: 'success', output: 'ok' })
            await idle()
            assert.strictEqual(r2.st.state, 'resolved')
            assert.strictEqual(r2.st.v, 'ok')
        })

        it('進行中者為客戶端之push(kind為push)時, 同id之push封套視為未知關聯: 不重設閒置、照常發serverPush(非execute)', async() => {
            let t = open({ timeout: 1000 })
            let pst = track(t.cs.push('data'))
            await idle()
            let id = decodeEnvelope(t.fc.sent[0].bytes).id
            feed(t.cs.onChunk, { t: 'push', id, mode: 'deliver', data: 'x' })
            await idle()
            assert.strictEqual(t.tr.filter((x) => x.type === 'protocol-violation').length, 0)
            assert.strictEqual(t.ev.filter((e) => e[0] === 'serverPush').length, 1)
            assert.strictEqual(pst.state, 'pending') //等待自身之ack
        })
    })

})
