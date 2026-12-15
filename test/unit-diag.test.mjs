import assert from 'assert'
import { createLink, createFakeConn, mkServer, idle, useViolationCheck } from './tools/fakeConn.mjs'
import dumpAll from './tools/dumpAll.mjs'


//診斷與秘密: 權杖(authorization)與遠端值不得出現於落定值、error事件、診斷輸出(funLog)與觀察輸出(onTrace)
//診斷輸出經funLog(label, safe, detail): detail為經遮罩之細節(已知權杖被遮罩)


const TK = 'SECRET-TOKEN-abc12345'
const SF = 'SECRET-FUNC-xyz789'


function out(p) {
    return p.then((v) => ({ ok: true, v }), (v) => ({ ok: false, v }))
}

//probe, 兩端皆掛funLog與onTrace之連線(onTrace走po.onTrace路徑); logs/traces為收集結果
function probe(opt = {}) {
    let logs = []
    let traces = []
    let link = createLink({
        sync: true,
        noTrace: true,
        server: { funLog: (...a) => logs.push(['s', ...a]), onTrace: (e) => traces.push(['s', e.type, e]), ...(opt.server || {}) },
        client: { funLog: (...a) => logs.push(['c', ...a]), onTrace: (e) => traces.push(['c', e.type, e]), getToken: () => TK, ...(opt.client || {}) },
    })
    return { link, logs, traces }
}

//dump, 「不得出現某文字」類斷言之序列化: 不用JSON.stringify(對Error得{}, 使「不含權杖」對含Error之診斷細節恆真), 見test/tools/dumpAll.mjs
function dump(x) {
    return dumpAll(x)
}


describe('unit-diag', function() {

    useViolationCheck()

    //§7.3(10) 第 6 列
    it('監聽者拋錯(訊息含權杖): 客戶端得handler error, 診斷細節與error事件不含權杖', async() => {
        let { link, logs, traces } = probe()
        link.wsrv.on('execute', () => {
            throw `failure with ${TK}` // eslint-disable-line no-throw-literal
        })
        link.connect()
        await link.settle()
        let r = await out(link.cs.execute('f', 1))
        assert.deepStrictEqual(r, { ok: false, v: 'handler error' })
        let l = logs.filter((x) => x[1] === 'listener threw')
        assert.ok(l.length > 0, '應有診斷輸出')
        assert.ok(l.some((x) => x.length === 4 && dump(x[3]).includes('failure with')), '細節應保留非秘密之文字')
        assert.ok(l.every((x) => x[0] === 's' && JSON.stringify(x[2]) === JSON.stringify({ code: 'execute' })), '安全欄位(safe)為{ code: "execute" }, 指出失敗者為execute監聽者')
        assert.ok(!dump(logs).includes(TK), '診斷含權杖')
        assert.ok(!dump(link.ev).includes(TK), '事件含權杖')
        assert.ok(!dump(traces).includes(TK), 'trace含權杖')
    })

    //§7.3(10) 第 7 列
    it('pm.reject之值含權杖(字串、Error、物件): 回給客戶端之值已遮罩且仍有內容', async() => {
        let { link, logs } = probe()
        link.wsrv.on('execute', (func, input, pm) => {
            if (func === 'str') {
                pm.reject(`denied for Bearer ${TK}`)
            }
            else if (func === 'err') {
                pm.reject(new Error(`denied for ${TK}`))
            }
            else {
                pm.reject({ note: `denied for ${TK}`, nested: { token: TK } })
            }
        })
        link.connect()
        await link.settle()
        for (let f of ['str', 'err', 'obj']) {
            let r = await out(link.cs.execute(f, 1))
            assert.strictEqual(r.ok, false)
            assert.ok(!dump(r.v).includes(TK), `${f}: 回給客戶端之值含權杖`)
            assert.ok(dump(r.v).includes('denied'), `${f}: 遮罩後仍應有非秘密之內容`)
        }
        assert.ok(!dump(logs).includes(TK))
        assert.ok(!dump(link.ev).includes(TK))
    })

    //§7.3(10) 第 1 列
    it('verifyConn拋錯(訊息含權杖): 客戶端得permission denied, 診斷不含權杖', async() => {
        let { link, logs } = probe({
            server: {
                verifyConn: (s) => {
                    throw `cannot verify ${s.authorization}` // eslint-disable-line no-throw-literal
                }
            },
        })
        link.connect()
        await link.settle()
        let r = await out(link.cs.execute('f', 1))
        assert.deepStrictEqual(r, { ok: false, v: 'permission denied' })
        let l = logs.filter((x) => x[1] === 'verifyConn threw')
        assert.ok(l.length > 0)
        assert.ok(l.some((x) => x.length === 4 && dump(x[3]).includes('cannot verify')), '細節應保留非秘密之文字')
        assert.ok(!dump(logs).includes(TK))
        assert.ok(!dump(link.ev).includes(TK))
    })

    //§7.3(11) 第 14 列
    it('getToken後來拋錯(訊息含先前之權杖): error事件與診斷不含權杖', async() => {
        let n = 0
        let { link, logs } = probe({
            client: {
                getToken: () => {
                    n += 1
                    if (n <= 2) { //握手取一次、第一個呼叫取一次
                        return TK
                    }
                    throw `expired ${TK}` // eslint-disable-line no-throw-literal
                }
            },
        })
        link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
        link.connect()
        await link.settle()
        assert.deepStrictEqual(await out(link.cs.execute('f', 1)), { ok: true, v: 1 })
        let r = await out(link.cs.execute('f', 2))
        assert.deepStrictEqual(r, { ok: false, v: 'getToken failed' })
        assert.ok(link.ev.c.some((e) => e[0] === 'error' && e[1] === 'getToken failed'))
        let l = logs.filter((x) => x[1] === 'getToken failed')
        assert.ok(l.length > 0)
        assert.ok(l.some((x) => x.length === 4 && dump(x[3]).includes('expired')), '細節應保留非秘密之文字')
        assert.ok(!dump(logs).includes(TK))
        assert.ok(!dump(link.ev).includes(TK))
    })

    //§7.3(10) 第 5 列
    it('遠端之func名稱不進error事件與診斷(僅派發給監聽者)', async() => {
        let { link, logs, traces } = probe()
        let seen = []
        link.wsrv.on('execute', (func) => {
            seen.push(func)
            throw new Error('boom')
        })
        link.connect()
        await link.settle()
        await out(link.cs.execute(SF, 1))
        assert.deepStrictEqual(seen, [SF], '監聽者應收到func')
        assert.ok(!dump(link.ev).includes(SF), '事件含遠端func')
        assert.ok(!dump(logs).includes(SF), '診斷含遠端func')
        assert.ok(!dump(traces).includes(SF), 'trace含遠端func')
    })

    it('觀察輸出(onTrace)之info只含基本值(字串、數字、布林), 不含權杖', async() => {
        let { link, traces } = probe()
        link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
        link.connect()
        await link.settle()
        await link.cs.execute('f', { big: 'x'.repeat(40000) })
        assert.ok(traces.length > 0, '應經po.onTrace收到觀察通知')
        assert.ok(traces.some((t) => t[1] === 'send-chunk'))
        for (let [side, type, info] of traces) {
            assert.ok(typeof type === 'string' && type !== '', side)
            for (let v of Object.values(info || {})) {
                assert.ok(['string', 'number', 'boolean'].includes(typeof v), `${type}: ${typeof v}`)
            }
        }
        assert.ok(!dump(traces).includes(TK))
    })

    it('onTrace與funLog拋錯或回傳被拒絕之Promise: 不外洩, 流程照常', async() => {
        for (let mode of ['throw', 'reject']) {
            let bad = mode === 'throw'
                ? () => {
                    throw new Error('bad hook')
                }
                : () => Promise.reject(new Error('bad hook'))
            let link = createLink({ sync: true, noTrace: true, server: { onTrace: bad, funLog: bad }, client: { onTrace: bad, funLog: bad } })
            link.wsrv.on('execute', () => {
                throw new Error('boom') //使funLog被呼叫
            })
            link.connect()
            await link.settle()
            assert.deepStrictEqual(await out(link.cs.execute('f', bigTextLong())), { ok: false, v: 'handler error' }, mode)
        }
    })

    it('自訂o.diag: 監聽者拋錯時以(label, safe, detail, level)呼叫, safe為{ code: 事件名 }', async() => {
        let calls = []
        let diag = (...a) => calls.push(a)
        let s = mkServer({ extra: { diag } })
        s.wo.on('connChange', () => {
            throw new Error('boom')
        })
        let c = createFakeConn({ id: 'k1' })
        s.ss.attach(c.conn, { verified: true })
        await idle()
        let hit = calls.filter((a) => a[0] === 'listener threw')
        assert.strictEqual(hit.length >= 1, true)
        assert.deepStrictEqual(hit[0][1], { code: 'connChange' })
        assert.strictEqual(hit[0][3], 'error')
    })

    //G5: 監聽者(execute以外)與cbProgress拋錯時, 診斷細節為錯誤本身(使用端之funLog取得), 遮罩與execute路徑同等
    describe('G5: 監聽者與cbProgress失敗之診斷細節', function() {

        //取該類診斷中帶細節者
        let withDetail = (logs, label) => logs.filter((x) => x[1] === label && x.length === 4 && x[3] !== undefined)

        it('伺服端connChange監聽者拋錯: funLog之細節為該錯誤(保留訊息), 安全欄位為事件名', async() => {
            let { link, logs } = probe()
            link.wsrv.on('connChange', () => {
                throw new Error('boom in connChange')
            })
            link.connect()
            await link.settle()
            let l = withDetail(logs, 'listener threw')
            assert.ok(l.some((x) => x[0] === 's' && JSON.stringify(x[2]) === JSON.stringify({ code: 'connChange' }) && dump(x[3]).includes('boom in connChange')), JSON.stringify(logs.map((x) => x[1])))
        })

        it('客戶端connOpen監聽者拋錯(訊息含最近一次之權杖): 細節為該錯誤, 已遮罩權杖(與execute路徑同等)', async() => {
            let { link, logs } = probe()
            link.wcli.on('connOpen', () => {
                throw new Error(`boom in connOpen with ${TK}`)
            })
            link.connect()
            await link.settle()
            let l = withDetail(logs, 'listener threw')
            let hit = l.filter((x) => x[0] === 'c' && JSON.stringify(x[2]) === JSON.stringify({ code: 'connOpen' }))
            assert.ok(hit.length >= 1, '應有帶細節之診斷')
            assert.ok(hit.some((x) => dump(x[3]).includes('boom in connOpen')), '細節保留非秘密之文字')
            assert.ok(!dump(logs).includes(TK), '診斷含權杖')
            assert.ok(!dump(link.ev).includes(TK), '事件含權杖')
        })

        it('客戶端serverPush監聽者拋錯: 細節為該錯誤且已遮罩權杖', async() => {
            let { link, logs } = probe()
            link.wcli.on('serverPush', () => {
                throw new Error(`boom in serverPush with ${TK}`)
            })
            link.connect()
            await link.settle()
            await out(link.ss.pushTo(link.ss.connIds()[0], 'hi'))
            let l = withDetail(logs, 'listener threw').filter((x) => x[0] === 'c' && JSON.stringify(x[2]) === JSON.stringify({ code: 'serverPush' }))
            assert.ok(l.length >= 1)
            assert.ok(l.some((x) => dump(x[3]).includes('boom in serverPush')))
            assert.ok(!dump(logs).includes(TK))
        })

        it('客戶端cbProgress拋錯(訊息含權杖)與回傳被拒絕之Promise: 只記一次診斷, 細節為該錯誤且已遮罩權杖, 呼叫照常完成', async() => {
            for (let mode of ['throw', 'reject']) {
                let { link, logs } = probe()
                link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                let cb = mode === 'throw'
                    ? () => {
                        throw new Error(`boom in cbProgress with ${TK}`)
                    }
                    : () => Promise.reject(new Error(`boom in cbProgress with ${TK}`))
                let r = await out(link.cs.execute('f', 'y'.repeat(40000), cb))
                assert.strictEqual(r.ok, true, mode)
                await link.settle()
                let l = withDetail(logs, 'cbProgress threw')
                assert.strictEqual(logs.filter((x) => x[1] === 'cbProgress threw').length, 1, `${mode}: 只記一次`)
                assert.strictEqual(l.length, 1, `${mode}: 細節應有`)
                assert.ok(dump(l[0][3]).includes('boom in cbProgress'), mode)
                assert.ok(!dump(logs).includes(TK), `${mode}: 診斷含權杖`)
            }
        })

        it('客戶端cbProgress拋錯時權杖已輪換: 該呼叫自己之權杖與最近一次之權杖皆遮罩', async() => {
            let n = 0
            let tks = []
            let { link, logs } = probe({
                client: {
                    getToken: () => {
                        n += 1
                        let tk = `ROTATE-TOKEN-${n}-qwerty`
                        tks.push(tk)
                        return tk
                    }
                },
            })
            let pms = []
            link.wsrv.on('execute', (func, input, pm) => {
                if (func === 'slow') {
                    pms.push(pm)
                    return
                }
                pm.resolve(input)
            })
            link.connect()
            await link.settle()
            let tkSlow = null
            let p1 = out(link.cs.execute('slow', 1, ({ m }) => {
                if (m === 'download') {
                    throw new Error(`boom in rotated cbProgress with ${tkSlow} and ${tks[tks.length - 1]}`)
                }
            }))
            await link.settle()
            tkSlow = tks[tks.length - 1]
            assert.deepStrictEqual(await out(link.cs.execute('fast', 2)), { ok: true, v: 2 }) //另一呼叫取新權杖
            let tkLast = tks[tks.length - 1]
            assert.notStrictEqual(tkSlow, tkLast, '前提: 權杖已輪換')
            assert.strictEqual(pms.length, 1)
            pms[0].resolve('done')
            assert.deepStrictEqual(await p1, { ok: true, v: 'done' })
            await link.settle()
            let l = withDetail(logs, 'cbProgress threw')
            assert.strictEqual(l.length, 1)
            assert.ok(dump(l[0][3]).includes('boom in rotated cbProgress'))
            assert.strictEqual(dump(logs).includes(tkSlow), false, '診斷含該呼叫自己之權杖')
            assert.strictEqual(dump(logs).includes(tkLast), false, '診斷含最近一次之權杖')
        })

        it('客戶端cbProgress拋錯於預設出口(未給funLog): 走console.warn一次(不走console.log與console.error)', async() => {
            let calls = []
            let orig = { warn: console.warn, log: console.log, error: console.error }
            for (let k of ['warn', 'log', 'error']) {
                console[k] = (...a) => calls.push([k, ...a])
            }
            try {
                let link = createLink({ sync: true, client: { funLog: undefined, getToken: () => TK } })
                link.wsrv.on('execute', (func, input, pm) => pm.resolve(input))
                link.connect()
                await link.settle()
                let r = await out(link.cs.execute('f', 'y'.repeat(40000), () => {
                    throw new Error('boom in cbProgress')
                }))
                assert.strictEqual(r.ok, true)
                await link.settle()
            }
            finally {
                Object.assign(console, orig)
            }
            let c = calls.filter((a) => a[1] === 'cbProgress threw')
            assert.strictEqual(c.length, 1, '預設出口有輸出且只一次(非空洞斷言)')
            assert.strictEqual(c[0][0], 'warn')
        })

        it('伺服端pushTo之cbProgress拋錯: 細節為該錯誤', async() => {
            let { link, logs } = probe()
            link.connect()
            await link.settle()
            let r = await out(link.ss.pushTo(link.ss.connIds()[0], 'z'.repeat(40000), () => {
                throw new Error('boom in push cbProgress')
            }))
            assert.strictEqual(r.ok, true)
            let l = withDetail(logs, 'cbProgress threw')
            assert.strictEqual(l.length, 1)
            assert.strictEqual(l[0][0], 's')
            assert.ok(dump(l[0][3]).includes('boom in push cbProgress'))
        })

        it('error事件之監聽者拋錯: 只隔離不記錄(不發listener threw, 不遞迴)', async() => {
            let { link, logs } = probe()
            link.wcli.on('error', () => {
                throw new Error('boom in error listener')
            })
            link.connect()
            await link.settle()
            link.cs.onDenied() //發error('permission denied')
            await link.settle()
            assert.ok(logs.filter((x) => x[1] === 'permission denied').length >= 1, '對照: error事件本身之診斷仍記錄')
            assert.strictEqual(logs.filter((x) => x[1] === 'listener threw').length, 0)
        })
    })

    //G3: tokenType內含空白(如My Scheme)時, 單獨出現之權杖亦被遮罩
    it('G3: tokenType含空白(My Scheme): 伺服端監聽者拋出含裸權杖之訊息 → 回給客戶端之值與診斷皆不含該權杖', async() => {
        let bare = 'tok-BARE-9f8e7d6c'
        let { link, logs } = probe({ client: { tokenType: 'My Scheme', getToken: () => bare } })
        link.wsrv.on('execute', (func, input, pm) => pm.reject(new Error(`denied for ${bare} here`)))
        link.connect()
        await link.settle()
        let r = await out(link.cs.execute('f', 1))
        assert.strictEqual(r.ok, false)
        assert.ok(dump(r.v).includes('denied'), '遮罩後仍有非秘密之內容')
        assert.ok(!dump(r.v).includes(bare), '回給客戶端之值含裸權杖')
        assert.ok(!dump(logs).includes(bare), '診斷含裸權杖')
    })

})


function bigTextLong() {
    return 'y'.repeat(40000)
}
