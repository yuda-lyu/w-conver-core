import assert from 'assert'
import fs from 'fs'
import path from 'path'
import { fileURLToPath } from 'url'
import evem from 'wsemi/src/evem.mjs'
import * as W from '../src/WConvercr.mjs'
import { createKit } from '../src/_kit.mjs'
import { mkPo, createFakeConn } from './tools/fakeConn.mjs'
import createFakeTimer from './tools/fakeTimer.mjs'


//入口之匯出集合、createServerSession與createClientSession之輸入檢查、src之依賴界線(掃描原始碼)


const SRC_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'src')

const FUNCS = ['toU8', 'encodeEnvelope', 'decodeEnvelope', 'splitBytes', 'maxChunks', 'sendChunks', 'createAssembler', 'authSecrets', 'readSessionOpt', 'createServerSession', 'createClientSession']
const VALUES = ['PROTOCOL_VERSION', 'RE_ID', 'MIN_CHUNK_BYTES', 'ENVELOPE_TYPES', 'ERR_CODES', 'ACK_CODES', 'SESSION_OPT_KEYS']


//stripComments, 去除區塊與行註解(src內無含雙斜線之字串)
function stripComments(text) {
    return text.replace(/\/\*[\s\S]*?\*\//g, '').replace(/(^|[^:])\/\/.*$/gm, '$1')
}

function srcFiles() {
    return fs.readdirSync(SRC_DIR).filter((n) => n.endsWith('.mjs')).sort()
}


describe('unit-entry', function() {

    it('入口只有具名匯出, 集合恰為既定之18項(函數11項、值7項), 無預設匯出', () => {
        assert.deepStrictEqual(Object.keys(W).sort(), [...FUNCS, ...VALUES].sort())
        assert.strictEqual(Object.keys(W).length, 18)
        assert.strictEqual('default' in W, false)
        for (let k of FUNCS) {
            assert.strictEqual(typeof W[k], 'function', k)
        }
        for (let k of VALUES) {
            assert.notStrictEqual(typeof W[k], 'function', k)
        }
    })

    it('src內之模組檔皆以WConvercr.mjs為唯一入口之內部模組(入口以W開頭), 其餘檔不以W開頭', () => {
        let names = srcFiles()
        assert.deepStrictEqual(names.filter((n) => n.startsWith('W')), ['WConvercr.mjs'])
    })

    it('src之依賴界線: 只引用wsemi深層路徑與相對模組; 不含events、ws、socket.io、Node內建與瀏覽器專屬全域', () => {
        for (let n of srcFiles()) {
            let code = stripComments(fs.readFileSync(path.join(SRC_DIR, n), 'utf8'))
            for (let m of code.matchAll(/(?:from|import)\s*\(?\s*['"]([^'"]+)['"]/g)) {
                let spec = m[1]
                assert.ok(spec.startsWith('./') || /^wsemi\/src\/[A-Za-z0-9_]+\.mjs$/.test(spec), `${n}: 不允許之引用 ${spec}`)
            }
            assert.ok(!/\brequire\s*\(/.test(code), `${n}: 不得用require`)
            //window為視窗大小之選項名, 故瀏覽器全域只認屬性存取之寫法
            assert.ok(!/\b(window|document|navigator)\s*[.[]/.test(code), `${n}: 不得用瀏覽器專屬全域`)
            assert.ok(!/\b(Buffer|process|__dirname|__filename)\b/.test(code), `${n}: 不得用Node專屬全域`)
            assert.ok(!/\b(EventEmitter|socket\.io|WebSocket)\b/.test(code), `${n}: 不得含傳輸專屬字樣`)
        }
    })

    for (let side of ['server', 'client']) {

        let create = side === 'server' ? W.createServerSession : W.createClientSession

        describe(`create${side === 'server' ? 'Server' : 'Client'}Session之輸入檢查`, function() {

            let good = () => ({ po: mkPo(side, { funLog: () => {} }), wo: evem() })

            it('o非一般物件 → 同步拋錯invalid o', () => {
                for (let bad of [undefined, null, 1, 'x', [], () => 1]) {
                    assert.throws(() => create(bad), /^Error: invalid o: must be a plain object$/)
                }
            })

            it('po缺或不是本端之readSessionOpt結果 → 同步拋錯invalid o.po(含他端之po)', () => {
                let msg = new RegExp(`^Error: invalid o\\.po: must be the result of readSessionOpt\\(rd, '${side}'\\)$`)
                assert.throws(() => create({ wo: evem() }), msg)
                assert.throws(() => create({ po: {}, wo: evem() }), msg)
                assert.throws(() => create({ po: mkPo(side === 'server' ? 'client' : 'server'), wo: evem() }), msg)
                assert.throws(() => create({ po: { ...good().po, chunkBytes: 1 }, wo: evem() }), msg)
            })

            it('po之各鍵逐一單獨不合(其餘俱合) → 同步拋錯invalid o.po', () => {
                let msg = new RegExp(`^Error: invalid o\\.po: must be the result of readSessionOpt\\(rd, '${side}'\\)$`)
                let own = {
                    server: [
                        ['maxPendingBytesTotal', 0], ['maxInflightPerConn', 0], ['maxConns', 0], ['maxConns', 1.5], ['maxConns', '5'], ['maxConns', undefined],
                        ['verifyConn', 'x'], ['verifyDenyAll', 1], ['errs', null],
                    ],
                    client: [['timeout', -1], ['getToken', null], ['tokenType', 1]],
                }
                let bads = [
                    ['maxMessageBytes', 0], ['maxPendingPerConn', 0], ['maxPendingBytesPerConn', 0], ['window', 0], ['ackTimeoutMs', -1], ['partialTtlMs', -1],
                    ...own[side],
                ]
                for (let [k, v] of bads) {
                    assert.throws(() => create({ po: { ...good().po, [k]: v }, wo: evem() }), msg, `${k}=${String(v)}`)
                }
                assert.doesNotThrow(() => create({ po: { ...good().po }, wo: evem() }), '基準: 各鍵俱合者可建構')
            })

            it('wo缺或不是evem實例 → 同步拋錯invalid o.wo', () => {
                for (let wo of [undefined, null, {}, { emit() {}, on() {} }, 'x']) {
                    assert.throws(() => create({ po: good().po, wo }), /^Error: invalid o\.wo: must be an evem instance$/)
                }
            })

            it('wo之emit、on、listenerCount逐一單獨缺漏或非函數(其餘俱備) → 同步拋錯invalid o.wo; 三者俱備之物件可建構', () => {
                let full = () => ({ emit() {}, on() {}, listenerCount() {} })
                assert.doesNotThrow(() => create({ po: good().po, wo: full() }), '基準: 三成員俱備者可建構')
                for (let k of ['emit', 'on', 'listenerCount']) {
                    let a = full()
                    delete a[k]
                    assert.throws(() => create({ po: good().po, wo: a }), /^Error: invalid o\.wo: must be an evem instance$/, `缺${k}`)
                    for (let v of [1, 'x', null, {}]) {
                        let b = full()
                        b[k] = v
                        assert.throws(() => create({ po: good().po, wo: b }), /^Error: invalid o\.wo: must be an evem instance$/, `${k}非函數(${typeof v})`)
                    }
                }
            })

            it('po之maxMessageBytes恰等於chunkBytes可建構, 少1則拋invalid o.po(手組之po邊界)', () => {
                let msg = new RegExp(`^Error: invalid o\\.po: must be the result of readSessionOpt\\(rd, '${side}'\\)$`)
                let base = good().po
                let eq = { ...base, chunkBytes: 16384, maxMessageBytes: 16384, maxPendingBytesPerConn: 16384 }
                if (side === 'server') {
                    eq.maxPendingBytesTotal = 16384
                }
                assert.doesNotThrow(() => create({ po: eq, wo: evem() }), 'maxMessageBytes === chunkBytes')
                assert.throws(() => create({ po: { ...eq, chunkBytes: 20000, maxMessageBytes: 19999 }, wo: evem() }), msg, 'maxMessageBytes = chunkBytes - 1')
            })

            it('diag、trace、timer給了而不合 → 同步拋錯; 未給或null則用預設', () => {
                assert.throws(() => create({ ...good(), diag: 1 }), /^Error: invalid o\.diag: must be a function$/)
                assert.throws(() => create({ ...good(), trace: 'x' }), /^Error: invalid o\.trace: must be a function$/)
                assert.throws(() => create({ ...good(), timer: {} }), /^Error: invalid o\.timer: must have setTimeout and clearTimeout functions$/)
                assert.throws(() => create({ ...good(), timer: { setTimeout() {} } }), /invalid o\.timer/)
                let ok = create({ ...good(), diag: null, trace: null, timer: null })
                assert.strictEqual(typeof ok, 'object')
            })

            it('o之鍵只讀取一次(存取器計次)', () => {
                let n = { po: 0, wo: 0, diag: 0, trace: 0, timer: 0 }
                let g = good()
                let o = {}
                for (let k of Object.keys(n)) {
                    Object.defineProperty(o, k, {
                        enumerable: true,
                        get() {
                            n[k] += 1
                            return k === 'po' ? g.po : (k === 'wo' ? g.wo : undefined)
                        }
                    })
                }
                create(o)
                assert.deepStrictEqual(n, { po: 1, wo: 1, diag: 1, trace: 1, timer: 1 })
            })

        })

    }

    describe('轉接層呼叫之輸入檢查', function() {

        it('ss.attach: conn缺成員或id不合 → 同步拋錯', () => {
            let ss = W.createServerSession({ po: mkPo('server', { funLog: () => {} }), wo: evem() })
            let ok = createFakeConn({ id: 'a' }).conn
            assert.throws(() => ss.attach(null), /^Error: invalid conn: must have sendChunk, sendControl and close functions$/)
            assert.throws(() => ss.attach({ ...ok, sendControl: undefined }), /^Error: invalid conn: /)
            assert.throws(() => ss.attach({ ...ok, close: 1 }), /^Error: invalid conn: /)
            for (let id of [undefined, '', 5, {}]) {
                assert.throws(() => ss.attach({ ...ok, id }), /^Error: invalid conn\.id: must be a non-empty string$/)
            }
        })

        it('ss.attach: opt給了而非一般物件、或opt.verified給了而非布林 → 同步拋錯(verified為true會略過握手驗證, 不得靜默回退); 未給(undefined、null)或合格者不拋', () => {
            let ss = W.createServerSession({ po: mkPo('server', { funLog: () => {} }), wo: evem() })
            for (let opt of ['x', 5, true, [], [1], new Date(0), () => {}]) {
                let c = createFakeConn({ id: 'o' + String(Math.random()).slice(2, 8) }).conn
                assert.throws(() => ss.attach(c, opt), /^Error: invalid opt: must be a readable object$/)
            }
            for (let v of ['true', 1, 0, NaN, {}, [], new Date(0), () => true]) {
                let c = createFakeConn({ id: 'v' + String(Math.random()).slice(2, 8) }).conn
                assert.throws(() => ss.attach(c, { verified: v }), /^Error: invalid opt\.verified: must be a boolean$/)
            }
            let boom = Object.defineProperty({}, 'verified', {
                get() {
                    throw new Error('boom')
                },
                enumerable: true,
            })
            assert.throws(() => ss.attach(createFakeConn({ id: 'boom' }).conn, boom), /^Error: invalid opt\.verified: must be a boolean$/)
            //null與未給相同: 仍須通過握手(送出之片以protocol error拒絕), 不視為已驗證
            for (let verified of [null, undefined, false]) {
                let acks = []
                ss.attach(createFakeConn({ id: `n${String(verified)}` }).conn, { verified }).onChunk({ id: 'a', seq: 0, total: 1 }, new Uint8Array(1), (r) => acks.push(r))
                assert.deepStrictEqual(acks, [{ ok: false, code: 'protocol error' }])
            }
            for (let opt of [undefined, null, {}, { verified: undefined }, { verified: null }, { verified: false }, { verified: true }]) {
                let c = createFakeConn({ id: 'g' + String(Math.random()).slice(2, 8) }).conn
                assert.doesNotThrow(() => ss.attach(c, opt))
            }
            ss.stopSessions()
        })

        it('建構時取po快照: 建構後改動原po物件(含被凍結者)不影響會期', async() => {
            let po = mkPo('server', { funLog: () => {} })
            let ss = W.createServerSession({ po, wo: evem() })
            try {
                po.window = 0
                po.chunkBytes = 1
            }
            catch (err) {}
            let r = await ss.pushAll({ a: 1 })
            assert.deepStrictEqual(r, { total: 0, ok: 0, failed: 0 })
            ss.stopSessions()
        })

        it('F5: 快照內之po.errs為副本並凍結: 建構後呼叫端改動原errs陣列不影響會期(建構期error事件)', async() => {
            for (let how of ['push', 'unshift', 'clear', 'replace', 'splice']) {
                let po = mkPo('server', { funLog: () => {}, verifyConn: 'not a function' })
                let orig = [...po.errs]
                assert.strictEqual(orig.length, 1, '給了而無效之verifyConn有一則建構期訊息')
                let wo = evem()
                let got = []
                wo.on('error', (m) => got.push(m))
                let ss = W.createServerSession({ po, wo })
                if (how === 'push') {
                    po.errs.push('forged by caller')
                }
                else if (how === 'unshift') {
                    po.errs.unshift('forged by caller')
                }
                else if (how === 'clear') {
                    po.errs.length = 0
                }
                else if (how === 'replace') {
                    po.errs[0] = 'forged by caller'
                }
                else {
                    po.errs.splice(0, 1, 'forged by caller', 'forged 2')
                }
                await Promise.resolve()
                await Promise.resolve()
                await new Promise((resolve) => setImmediate(resolve))
                assert.deepStrictEqual(got, orig, how)
                ss.stopSessions()
            }
        })

        it('F5: createKit之快照: po與po.errs皆凍結且不與原物件共用(伺服端); 客戶端之po無errs', () => {
            let po = mkPo('server', { funLog: () => {}, verifyConn: 'not a function' })
            let kit = createKit({ po, wo: evem() }, 'server')
            assert.ok(Object.isFrozen(kit.po))
            assert.ok(Array.isArray(kit.po.errs))
            assert.notStrictEqual(kit.po.errs, po.errs, '不共用原陣列')
            assert.ok(Object.isFrozen(kit.po.errs), 'errs凍結')
            assert.deepStrictEqual([...kit.po.errs], [...po.errs])
            po.errs.push('forged by caller')
            assert.strictEqual(kit.po.errs.length, 1)
            assert.throws(() => kit.po.errs.push('x'), TypeError)
            let kc = createKit({ po: mkPo('client', { funLog: () => {} }), wo: evem() }, 'client')
            assert.ok(Object.isFrozen(kc.po))
            assert.strictEqual('errs' in kc.po, false)
        })

        it('G6: createKit之startSend: register先於第一片之送出, 以控制物件{ promise, cancel, isSettled }呼叫; 回傳同一形狀; 未給register者照送', async() => {
            let timer = createFakeTimer()
            let kit = createKit({ po: mkPo('server', { funLog: () => {} }), wo: evem(), timer }, 'server')
            let order = []
            let conn = {
                sendChunk: () => {
                    order.push('send')
                    return true
                },
            }
            let regCtl = null
            let ctl = kit.startSend({
                conn,
                alive: () => true,
                id: 'a1',
                bytes: new Uint8Array(5),
                chunkBytes: 16384,
                register: (c) => {
                    order.push('register')
                    regCtl = c
                },
            })
            assert.deepStrictEqual(order, ['register', 'send'])
            assert.deepStrictEqual(Object.keys(ctl).sort(), ['cancel', 'isSettled', 'promise'])
            assert.deepStrictEqual(Object.keys(regCtl).sort(), ['cancel', 'isSettled', 'promise'])
            assert.strictEqual(regCtl.promise, ctl.promise)
            assert.strictEqual(ctl.isSettled(), false)
            assert.strictEqual(timer.pending(), 1)
            ctl.cancel('closed')
            assert.strictEqual(ctl.isSettled(), true)
            assert.strictEqual(timer.pending(), 0)
            await ctl.promise.then(() => assert.fail('應以closed拒絕'), (v) => assert.strictEqual(v, 'closed'))
            order.length = 0
            let c2 = kit.startSend({ conn, alive: () => true, id: 'a2', bytes: new Uint8Array(5), chunkBytes: 16384 })
            assert.deepStrictEqual(order, ['send'])
            c2.cancel('closed')
            await c2.promise.catch(() => {})
            assert.strictEqual(timer.pending(), 0)
        })

        it('cs.onConnect: conn缺成員 → 同步拋錯; emit之name不合 → 同步拋錯(兩端)', () => {
            let cs = W.createClientSession({ po: mkPo('client', { funLog: () => {} }), wo: evem() })
            let ss = W.createServerSession({ po: mkPo('server', { funLog: () => {} }), wo: evem() })
            assert.throws(() => cs.onConnect({}), /^Error: invalid conn: must have sendChunk and close functions$/)
            assert.throws(() => cs.onConnect(null), /^Error: invalid conn: /)
            for (let name of ['', 5, null, undefined]) {
                assert.throws(() => cs.emit(name), /^Error: invalid name: must be a non-empty string$/)
                assert.throws(() => ss.emit(name), /^Error: invalid name: must be a non-empty string$/)
            }
        })

    })

})
