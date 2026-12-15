import assert from 'assert'
import { ACK_CODES, ERR_CODES } from '../src/WConvercr.mjs'
import { createLink, createFakeConn, mkServer, mkClient, chunksOf, feed, useViolationCheck } from './tools/fakeConn.mjs'
import dumpAll from './tools/dumpAll.mjs'


//遠端輸入不可信: 惡意之片標頭、片序、id、hello、回覆封套與原型汙染; 任何惡意輸入皆不得拋出、不得汙染原型、不得把遠端值帶進error事件、違規累計3次即關閉連線


const SID = 'SECRET-ID-7f3a' //遠端id之哨兵: 不得出現於error事件


function out(p) {
    return p.then((v) => ({ ok: true, v }), (v) => ({ ok: false, v }))
}

function bigText(n) {
    return Array.from({ length: n }, (v, i) => i).join(',')
}

//attachedLink, 已握手之兩端(同步投遞), 回傳link
async function attachedLink(opt = {}) {
    let link = createLink({ sync: true, ...opt })
    link.connect()
    await link.settle()
    return link
}

//inject, 對伺服端連線處理器直接餵一片(惡意者自行組之meta與bytes), 回傳收到之ack陣列
function inject(link, meta, bytes = new Uint8Array(10)) {
    let acks = []
    link.sh.onChunk(meta, bytes, (r) => acks.push(r))
    return acks
}

function polluted() {
    return Object.keys(Object.prototype).length > 0 || ({}).polluted !== undefined || ([]).polluted !== undefined
}

function throwingMeta() {
    return Object.defineProperty({ seq: 0, total: 1 }, 'id', {
        get() {
            throw new Error('boom')
        },
        enumerable: true
    })
}

const BAD_METAS = [
    ['total為Infinity', { id: SID, seq: 0, total: Infinity }],
    ['total為1e308', { id: SID, seq: 0, total: 1e308 }],
    ['total為最大安全整數', { id: SID, seq: 0, total: Number.MAX_SAFE_INTEGER }],
    ['total為不安全整數', { id: SID, seq: 0, total: 2 ** 53 }],
    ['total為小數', { id: SID, seq: 0, total: 1.5 }],
    ['total為負數', { id: SID, seq: 0, total: -1 }],
    ['total為0', { id: SID, seq: 0, total: 0 }],
    ['total為NaN', { id: SID, seq: 0, total: NaN }],
    ['total為字串', { id: SID, seq: 0, total: '3' }],
    ['total超過上限', { id: SID, seq: 0, total: 100000 }],
    ['seq為負數', { id: SID, seq: -1, total: 3 }],
    ['seq為小數', { id: SID, seq: 0.5, total: 3 }],
    ['seq為Infinity', { id: SID, seq: Infinity, total: 3 }],
    ['seq超過total', { id: SID, seq: 3, total: 3 }],
    ['首片seq不為0', { id: SID, seq: 1, total: 3 }],
    ['id過長', { id: 'x'.repeat(10000), seq: 0, total: 1 }],
    ['id為空字串', { id: '', seq: 0, total: 1 }],
    ['id含不合字元', { id: 'a b/c', seq: 0, total: 1 }],
    ['id為數字', { id: 42, seq: 0, total: 1 }],
    ['id為物件', { id: { toString: () => SID }, seq: 0, total: 1 }],
    ['meta為null', null],
    ['meta為陣列', [SID, 0, 1]],
    ['meta為字串', SID],
    ['meta之id讀取拋錯', throwingMeta()],
]


describe('unit-malicious', function() {

    useViolationCheck()

    let leaks = []
    let onRej = (e) => leaks.push(['unhandledRejection', e])
    let onExc = (e) => leaks.push(['uncaughtException', e])

    before(() => {
        process.on('unhandledRejection', onRej)
        process.on('uncaughtException', onExc)
    })

    after(async() => {
        await new Promise((resolve) => setImmediate(resolve))
        await new Promise((resolve) => setImmediate(resolve))
        process.off('unhandledRejection', onRej)
        process.off('uncaughtException', onExc)
        assert.deepStrictEqual(leaks, [])
        assert.strictEqual(polluted(), false, '原型不得被汙染')
    })

    describe('伺服端收到惡意之片', function() {

        for (let [name, meta] of BAD_METAS) {

            //§7.3(10) 第 4 列
            it(`${name}: 回拒收ack(屬ACK_CODES)、不拋出、不派發、error事件不含遠端值`, async() => {
                let link = await attachedLink()
                let ran = 0
                link.wsrv.on('execute', () => {
                    ran += 1
                })
                let acks = inject(link, meta)
                assert.strictEqual(acks.length, 1)
                assert.strictEqual(acks[0].ok, false)
                assert.ok(ACK_CODES.includes(acks[0].code), `ack碼不在固定表: ${String(acks[0].code)}`)
                assert.strictEqual(ran, 0)
                assert.ok(!dumpAll(link.ev.s).includes(SID))
                assert.strictEqual(link.timer.pending(), 0, '被拒之片不得留下計時器')
            })

        }

        //§7.3(10) 第 11 列
        it('同一惡意片累計3次違規 → 伺服端以protocol error關閉連線並發error, 連線狀態與計時器清空', async() => {
            let link = await attachedLink()
            inject(link, BAD_METAS[0][1])
            inject(link, BAD_METAS[1][1])
            assert.strictEqual(link.up, true, '2次違規仍在線')
            inject(link, BAD_METAS[2][1])
            assert.strictEqual(link.up, false)
            assert.deepStrictEqual(link.closed[link.closed.length - 1], { by: 'server', reason: 'protocol error', hard: false })
            assert.ok(link.ev.s.some((e) => e[0] === 'error' && e[1] === 'protocol error'))
            assert.strictEqual(link.tr.s.filter((t) => t.type === 'protocol-violation').length, 3)
            assert.strictEqual(link.ss.connIds().length, 0)
            assert.strictEqual(link.timer.pending(), 0)
            assert.ok(!dumpAll(link.ev.s).includes(SID))
        })

        //§7.3(7) 第 5 列
        it('缺片(跳號)與其後補送之片: 跳號片回protocol error計違規, 補送之片為已拒收訊息之後續(同碼、不再計違規)', async() => {
            let link = await attachedLink()
            let cs = chunksOf({ t: 'req', id: 'miss1', func: 'f', input: bigText(30000), authorization: '' }, 16384)
            assert.ok(cs.length >= 3)
            assert.deepStrictEqual(inject(link, cs[0].meta, cs[0].bytes), [{ ok: true }])
            let a2 = inject(link, cs[2].meta, cs[2].bytes)
            assert.strictEqual(a2[0].ok, false)
            assert.strictEqual(a2[0].code, 'protocol error')
            let a1 = inject(link, cs[1].meta, cs[1].bytes)
            assert.strictEqual(a1[0].ok, false)
            assert.strictEqual(a1[0].code, 'protocol error')
            assert.strictEqual(link.tr.s.filter((t) => t.type === 'protocol-violation').length, 1)
            assert.strictEqual(link.up, true)
        })

        //§7.3(7) 第 5 列
        it('完成後重送末片: 視為不合序之新訊息(protocol error、計違規); 同id之完整請求重送於在途時回protocol error且不重複派發', async() => {
            let link = await attachedLink()
            let ran = []
            link.wsrv.on('execute', (func, input, pm) => ran.push(pm)) //不落定: 保持在途
            let cs = chunksOf({ t: 'req', id: 'rep1', func: 'f', input: bigText(30000), authorization: '' }, 16384)
            let accepted = cs.map((c) => inject(link, c.meta, c.bytes))
            await link.settle() //完成片之ack於驗證後才回
            assert.deepStrictEqual(accepted, cs.map(() => [{ ok: true }]))
            assert.strictEqual(ran.length, 1)
            let last = cs[cs.length - 1]
            let a = inject(link, last.meta, last.bytes)
            assert.strictEqual(a[0].ok, false)
            assert.strictEqual(a[0].code, 'protocol error')
            //同id之單片請求於在途時重送
            let one = chunksOf({ t: 'req', id: 'rep2', func: 'f', input: 1, authorization: '' })
            let first = inject(link, one[0].meta, one[0].bytes)
            await link.settle()
            assert.deepStrictEqual(first, [{ ok: true }])
            assert.strictEqual(ran.length, 2)
            let dup = inject(link, one[0].meta, one[0].bytes)
            await link.settle()
            assert.strictEqual(dup[0].ok, false)
            assert.strictEqual(dup[0].code, 'protocol error')
            assert.strictEqual(ran.length, 2, '重送不得重複派發')
        })

        it('__proto__、constructor、prototype 為id: 以Map存放, 照常往返且不汙染原型', async() => {
            let link = await attachedLink()
            let seen = []
            link.wsrv.on('execute', (func, input, pm) => {
                seen.push(func)
                pm.resolve({ func })
            })
            for (let id of ['__proto__', 'constructor', 'prototype', 'hasOwnProperty', 'toString']) {
                let acks = []
                for (let c of chunksOf({ t: 'req', id, func: `f-${id}`, input: 1, authorization: '' })) {
                    link.sh.onChunk(c.meta, c.bytes, (r) => acks.push(r))
                }
                await link.settle()
                assert.deepStrictEqual(acks, [{ ok: true }], id)
            }
            assert.deepStrictEqual(seen, ['f-__proto__', 'f-constructor', 'f-prototype', 'f-hasOwnProperty', 'f-toString'])
            assert.strictEqual(polluted(), false)
            assert.strictEqual(link.up, true)
        })

        it('輸入含__proto__之JSON: 往返後為自有鍵, 不汙染原型', async() => {
            let link = await attachedLink()
            let got = null
            link.wsrv.on('execute', (func, input, pm) => {
                got = input
                pm.resolve(JSON.parse('{"__proto__":{"polluted":2},"b":1}'))
            })
            let r = await link.cs.execute('f', JSON.parse('{"__proto__":{"polluted":1},"a":1}'))
            assert.strictEqual(Object.getPrototypeOf(got), Object.prototype)
            assert.strictEqual(Object.getPrototypeOf(r), Object.prototype)
            assert.strictEqual(got.polluted, undefined)
            assert.strictEqual(r.polluted, undefined)
            assert.strictEqual(polluted(), false)
        })

        //§7.3(10) 第 3 列
        it('hello前即送資料片: 回protocol error並以protocol error關閉(不派發)', async() => {
            let { ss, tr, ev, timer } = mkServer()
            let c = createFakeConn({ id: 'h0' })
            let h = ss.attach(c.conn)
            let acks = []
            let [one] = chunksOf({ t: 'req', id: 'early', func: 'f', input: 1, authorization: '' })
            h.onChunk(one.meta, one.bytes, (r) => acks.push(r))
            assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }])
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.strictEqual(timer.pending(), 0)
            assert.ok(!tr.some((t) => t.type === 'execute'))
            assert.ok(ev.some((e) => e[0] === 'error' && e[1] === 'protocol error'))
        })

        //§7.3(10) 第 3 列
        it('惡意之客戶端hello(v不合、chunkBytes不合、非物件、讀取拋錯)皆以protocol version mismatch關閉, 不拋出', async() => {
            let bads = [
                ['v不合', { v: 3, chunkBytes: 16384 }],
                ['v為字串', { v: '2', chunkBytes: 16384 }],
                ['chunkBytes為0', { v: 2, chunkBytes: 0 }],
                ['chunkBytes為1', { v: 2, chunkBytes: 1 }],
                ['chunkBytes為Infinity', { v: 2, chunkBytes: Infinity }],
                ['chunkBytes為小數', { v: 2, chunkBytes: 1.5 }],
                ['chunkBytes過大', { v: 2, chunkBytes: 2 ** 31 }],
                ['chunkBytes為字串', { v: 2, chunkBytes: '16384' }],
                ['null', null],
                ['陣列', []],
                ['字串', 'hello'],
                ['v讀取拋錯', Object.defineProperty({}, 'v', {
                    get() {
                        throw new Error('boom')
                    },
                    enumerable: true
                })],
            ]
            for (let [name, bad] of bads) {
                let { ss, timer, ev } = mkServer()
                let c = createFakeConn({ id: 'hh' })
                let h = ss.attach(c.conn)
                h.onHello(bad)
                await new Promise((resolve) => setImmediate(resolve))
                assert.deepStrictEqual(c.closes, ['protocol version mismatch'], name)
                assert.strictEqual(timer.pending(), 0)
                assert.ok(ev.some((e) => e[0] === 'error' && e[1] === 'protocol version mismatch'))
            }
        })

        //§7.3(7) 第 7 列
        it('大量未完成之訊息後斷線: 組裝配額全部釋放(單連線與全體), 不殘留計時器; 同id之新連線可再用滿配額', async() => {
            let { ss, timer } = mkServer({ opt: { chunkBytes: 16384, maxMessageBytes: 65536, maxPendingBytesPerConn: 65536, maxPendingBytesTotal: 131072 } })
            let first = (id) => chunksOf({ t: 'req', id, func: 'f', input: bigText(6000), authorization: '' }, 16384)[0]
            let conns = {}
            for (let k of ['A', 'B', 'C']) {
                let c = createFakeConn({ id: k })
                conns[k] = { c, h: ss.attach(c.conn, { verified: true }) }
            }
            let push = (k, id) => {
                let acks = []
                let f = first(id)
                conns[k].h.onChunk(f.meta, f.bytes, (r) => acks.push(r))
                return acks[0]
            }
            for (let i = 0; i < 4; i++) {
                assert.deepStrictEqual(push('A', `a${i}`), { ok: true })
                assert.deepStrictEqual(push('B', `b${i}`), { ok: true })
            }
            assert.deepStrictEqual(push('A', 'a4'), { ok: false, code: 'too many pending' }, '單連線位元組已滿')
            assert.deepStrictEqual(push('C', 'c0'), { ok: false, code: 'server busy' }, '全體位元組已滿')
            conns.A.h.onClose() //斷線: 其佔用全數釋放
            assert.deepStrictEqual(push('C', 'c1'), { ok: true })
            let a2 = createFakeConn({ id: 'A' })
            let h2 = ss.attach(a2.conn, { verified: true })
            let acks = []
            let f = first('a9')
            h2.onChunk(f.meta, f.bytes, (r) => acks.push(r))
            assert.deepStrictEqual(acks, [{ ok: true }], '同id之新連線不繼承舊配額')
            conns.B.h.onClose()
            conns.C.h.onClose()
            h2.onClose()
            assert.strictEqual(timer.pending(), 0)
        })

    })

    describe('客戶端收到惡意之伺服端', function() {

        const BAD_HELLOS = [
            ['v不合', { v: 3, chunkBytes: 16384, maxMessageBytes: 1 << 20 }],
            ['v為字串', { v: '2', chunkBytes: 16384, maxMessageBytes: 1 << 20 }],
            ['chunkBytes為0', { v: 2, chunkBytes: 0, maxMessageBytes: 1 << 20 }],
            ['chunkBytes為負數', { v: 2, chunkBytes: -16384, maxMessageBytes: 1 << 20 }],
            ['chunkBytes為Infinity', { v: 2, chunkBytes: Infinity, maxMessageBytes: 1 << 20 }],
            ['chunkBytes為小數', { v: 2, chunkBytes: 16384.5, maxMessageBytes: 1 << 20 }],
            ['chunkBytes為字串', { v: 2, chunkBytes: '16384', maxMessageBytes: 1 << 20 }],
            ['chunkBytes小於下限', { v: 2, chunkBytes: 100, maxMessageBytes: 1 << 20 }],
            ['chunkBytes超過上限', { v: 2, chunkBytes: 2 ** 40, maxMessageBytes: 2 ** 41 }],
            ['maxMessageBytes小於chunkBytes', { v: 2, chunkBytes: 65536, maxMessageBytes: 1000 }],
            ['maxMessageBytes為NaN', { v: 2, chunkBytes: 16384, maxMessageBytes: NaN }],
            ['maxMessageBytes缺', { v: 2, chunkBytes: 16384 }],
            ['hello為null', null],
            ['hello為陣列', [2, 16384]],
            ['hello為字串', 'hello'],
            ['hello之v讀取拋錯', Object.defineProperty({ chunkBytes: 16384, maxMessageBytes: 1 << 20 }, 'v', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true
            })],
        ]

        for (let [name, bad] of BAD_HELLOS) {

            //§7.3(11) 第 2 列
            it(`${name}: error('protocol version mismatch')並永久關閉, 其後之呼叫以同碼reject, 不拋出`, async() => {
                let { cs, ev, timer } = mkClient()
                let c = createFakeConn()
                cs.onConnect(c.conn)
                let o = out(cs.execute('f', 1)) //排隊中之呼叫
                cs.onHello(bad)
                assert.deepStrictEqual(await o, { ok: false, v: 'protocol version mismatch' })
                assert.deepStrictEqual(await out(cs.execute('g', 1)), { ok: false, v: 'protocol version mismatch' })
                assert.deepStrictEqual(c.closes, ['protocol version mismatch'])
                assert.ok(ev.some((e) => e[0] === 'error' && e[1] === 'protocol version mismatch'))
                assert.ok(!ev.some((e) => e[0] === 'connOpen'))
                assert.strictEqual(timer.pending(), 0)
            })

        }

        async function openClient(opt) {
            let m = mkClient(opt)
            let c = createFakeConn()
            m.cs.onConnect(c.conn)
            m.cs.onHello({ v: 2, chunkBytes: 16384, maxMessageBytes: 1 << 20 })
            return { ...m, c }
        }

        //§7.3(11) 第 3 列
        it('惡意之回覆片(畸形meta)回拒收ack(屬ACK_CODES)、不拋出; 累計3次違規永久關閉(protocol error)', async() => {
            for (let [name, meta] of BAD_METAS) {
                let { cs, ev } = await openClient()
                let acks = []
                cs.onChunk(meta, new Uint8Array(10), (r) => acks.push(r))
                assert.strictEqual(acks.length, 1, name)
                assert.strictEqual(acks[0].ok, false, name)
                assert.ok(ACK_CODES.includes(acks[0].code), name)
                assert.ok(!dumpAll(ev).includes(SID), name)
            }
            let { cs, c, ev, timer } = await openClient()
            let o = out(cs.execute('f', 1))
            for (let i = 0; i < 3; i++) {
                cs.onChunk(BAD_METAS[0][1], new Uint8Array(10), () => {})
            }
            assert.deepStrictEqual(await o, { ok: false, v: 'protocol error' })
            assert.deepStrictEqual(c.closes, ['protocol error'])
            assert.ok(ev.some((e) => e[0] === 'error' && e[1] === 'protocol error'))
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(11) 第 3 列
        it('惡意之回覆封套: state不合、封套id與片id不同、err碼不在固定表、未知id之res — 前三者以protocol error落定(不外洩遠端值), 未知id靜默丟棄', async() => {
            let { cs, c, ev } = await openClient()
            let ask = async() => {
                let o = out(cs.execute('f', 1))
                await new Promise((resolve) => setImmediate(resolve))
                return { o, id: c.sent[c.sent.length - 1].meta.id }
            }
            let reply = (env, chunkId) => feed(cs.onChunk, chunksOf(env, 16384, chunkId))

            let a = await ask()
            reply({ t: 'res', id: a.id, state: 'weird' })
            assert.deepStrictEqual(await a.o, { ok: false, v: 'protocol error' })

            let b = await ask()
            reply({ t: 'err', id: b.id, code: SID })
            assert.deepStrictEqual(await b.o, { ok: false, v: 'protocol error' })

            let d = await ask()
            let acks = reply({ t: 'res', id: 'other-id', state: 'success', output: 1 }, d.id) //封套id與片id不同
            assert.strictEqual(acks[acks.length - 1].ok, false)
            assert.deepStrictEqual(await d.o, { ok: false, v: 'protocol error' })

            //未知id之res: 靜默丟棄、不計違規、連線續用
            let e = await ask()
            let acks2 = reply({ t: 'res', id: 'unknown-id', state: 'success', output: 1 })
            assert.deepStrictEqual(acks2, [{ ok: true }])
            reply({ t: 'res', id: e.id, state: 'success', output: 7 })
            assert.deepStrictEqual(await e.o, { ok: true, v: 7 })
            assert.ok(!dumpAll(ev).includes(SID))
            assert.deepStrictEqual(c.closes, [], '三次違規之內不得關閉連線')
        })

        it('伺服端回覆之output含__proto__之JSON: 自有鍵, 不汙染原型', async() => {
            let { cs, c } = await openClient()
            let o = out(cs.execute('f', 1))
            await new Promise((resolve) => setImmediate(resolve))
            let id = c.sent[c.sent.length - 1].meta.id
            let output = JSON.parse('{"__proto__":{"polluted":3},"a":1}') //__proto__為自有鍵
            feed(cs.onChunk, { t: 'res', id, state: 'success', output })
            let r = await o
            assert.strictEqual(r.ok, true)
            assert.strictEqual(Object.getPrototypeOf(r.v), Object.prototype)
            assert.strictEqual(r.v.polluted, undefined)
            assert.strictEqual(polluted(), false)
        })

        it('錯誤詞彙: 兩端全部落定值與error事件值皆屬ERR_CODES', async() => {
            let link = await attachedLink()
            let outs = []
            link.wsrv.on('execute', (func, input, pm) => {
                if (func === 'ok') {
                    pm.resolve(1)
                }
            })
            for (let [, meta] of BAD_METAS.slice(0, 5)) {
                inject(link, meta)
            }
            for (let e of link.ev.s.filter((x) => x[0] === 'error')) {
                outs.push(e[1])
            }
            for (let e of link.ev.c.filter((x) => x[0] === 'error')) {
                outs.push(e[1])
            }
            assert.ok(outs.length > 0)
            for (let v of outs) {
                assert.ok(ERR_CODES.includes(v), `error事件值不在固定詞彙: ${String(v)}`)
            }
        })

    })

})
