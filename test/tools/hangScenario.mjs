//===== 目的檔: test/tools/hangScenario.mjs (草稿; 掃完變異後再移入 test/tools/) =====
//子行程內之限時情境: 會期層之等待迴圈(排隊中之呼叫等hello、取權杖、編碼、送出)若被改成不讓出事件迴圈之同步無窮迴圈, 主行程之mocha會被凍住而無法以紅案現形;
//故於子行程跑情境, 由主測試以spawnSync之timeout判懸置(unit-hang-guard.test.mjs)
//輸出: 每個情境一行 `OK <名稱>`, 全部完成印 `DONE`; 情境內之斷言失敗則 throw(離開碼非0)
import assert from 'assert'
import { mkClient, createFakeConn, idle, feed } from './fakeConn.mjs'

const HELLO = { v: 2, chunkBytes: 16384, maxMessageBytes: 1048576 }

//ackAll, 對假連線上尚未ack之片依序回ack(至無新片)
let acked = new WeakSet()
function ackAll(fc) {
    for (;;) {
        let todo = fc.sent.filter((s) => !acked.has(s))
        if (todo.length === 0) {
            return
        }
        for (let s of todo) {
            acked.add(s)
            s.ackCb({ ok: true })
        }
    }
}

function reqOf(fc) {
    //取最後一則完整之req封套之id(由第一片之meta.id)
    return fc.sent.length === 0 ? null : fc.sent[fc.sent.length - 1].meta.id
}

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

async function drain(st) {
    for (let i = 0; i < 8 && st.state === 'pending'; i++) {
        await idle()
    }
}

let scenarios = {
    //hello前呼叫, 其後hello: 呼叫被送出
    async 'queued-then-hello'() {
        let c = mkClient()
        let fc = createFakeConn()
        c.cs.onConnect(fc.conn)
        let st = track(c.cs.execute('f', 1))
        await idle()
        assert.strictEqual(fc.sent.length, 0)
        c.cs.onHello({ ...HELLO })
        await idle()
        assert.ok(fc.sent.length >= 1)
        ackAll(fc)
        let id = reqOf(fc)
        feed(c.cs.onChunk, { t: 'res', id, state: 'success', output: 'ok' })
        await drain(st)
        assert.strictEqual(st.state, 'resolved')
        assert.strictEqual(st.v, 'ok')
        await c.cs.close()
    },
    //排隊中連線中斷再重連: 於第二條連線之hello後送出
    async 'queued-across-reconnect'() {
        let c = mkClient()
        let fc = createFakeConn()
        c.cs.onConnect(fc.conn)
        let st = track(c.cs.execute('f', 1))
        await idle()
        c.cs.onDisconnect({ reason: 'disconnected', code: 'disconnected' })
        await idle()
        assert.strictEqual(st.state, 'pending')
        let fc2 = createFakeConn()
        c.cs.onConnect(fc2.conn)
        c.cs.onHello({ ...HELLO })
        await idle()
        assert.ok(fc2.sent.length >= 1)
        assert.strictEqual(fc.sent.length, 0)
        await c.cs.close()
        await drain(st)
        assert.strictEqual(st.state, 'rejected')
        assert.strictEqual(st.v, 'closed')
    },
    //取權杖失敗: 以getToken failed落定
    async 'getToken-fails'() {
        let c = mkClient({ opt: { getToken: () => Promise.reject(new Error('x')) } })
        let fc = createFakeConn()
        c.cs.onConnect(fc.conn)
        c.cs.onHello({ ...HELLO })
        let st = track(c.cs.execute('f', 1))
        await drain(st)
        assert.strictEqual(st.state, 'rejected')
        assert.strictEqual(st.v, 'getToken failed')
        await c.cs.close()
    },
    //取權杖之等待中呼叫被永久關閉
    async 'closed-while-getting-token'() {
        let c = mkClient({ opt: { getToken: () => new Promise(() => {}) } })
        let fc = createFakeConn()
        c.cs.onConnect(fc.conn)
        c.cs.onHello({ ...HELLO })
        let st = track(c.cs.execute('f', 1))
        await idle()
        await c.cs.close()
        await drain(st)
        assert.strictEqual(st.state, 'rejected')
        assert.strictEqual(st.v, 'closed')
    },
    //輸入不可序列化: 於送出前落定
    async 'unserializable-input'() {
        let c = mkClient()
        let fc = createFakeConn()
        c.cs.onConnect(fc.conn)
        c.cs.onHello({ ...HELLO })
        let st = track(c.cs.execute('f', 10n))
        await drain(st)
        assert.strictEqual(st.state, 'rejected')
        assert.strictEqual(st.v, 'invalid input: must be serializable')
        await c.cs.close()
    },
    //hello前已中止之訊號與等候中中止
    async 'abort-while-queued'() {
        let c = mkClient()
        let fc = createFakeConn()
        c.cs.onConnect(fc.conn)
        let ac = new AbortController()
        let st = track(c.cs.execute('f', 1, undefined, { signal: ac.signal }))
        await idle()
        ac.abort('stop')
        await drain(st)
        assert.strictEqual(st.state, 'rejected')
        assert.strictEqual(st.v, 'stop')
        await c.cs.close()
    },
    //伺服端hello不合: 排隊呼叫以protocol version mismatch落定
    async 'bad-hello-settles-queue'() {
        let c = mkClient()
        let fc = createFakeConn()
        c.cs.onConnect(fc.conn)
        let st = track(c.cs.execute('f', 1))
        await idle()
        c.cs.onHello({ v: 1, chunkBytes: 16384, maxMessageBytes: 1048576 })
        await drain(st)
        assert.strictEqual(st.state, 'rejected')
        assert.strictEqual(st.v, 'protocol version mismatch')
    },
}

for (let [name, fn] of Object.entries(scenarios)) {
    await fn()
    console.log(`OK ${name}`)
}
console.log('DONE')
