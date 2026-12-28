import assert from 'assert'
import v8 from 'v8'
import vm from 'vm'
import obj2u8arr from 'wsemi/src/obj2u8arr.mjs'
import * as WConvercr from '../src/WConvercr.mjs'
import {
    PROTOCOL_VERSION, RE_ID, MIN_CHUNK_BYTES, ENVELOPE_TYPES, ERR_CODES, encodeEnvelope, decodeEnvelope, splitBytes, maxChunks, createAssembler, sendChunks, ACK_CODES, authSecrets, toU8,
    SESSION_OPT_KEYS, readSessionOpt, createServerSession, createClientSession
} from '../src/WConvercr.mjs'
import createFakeTimer from './tools/fakeTimer.mjs'
import { CFG, VECTORS, PROTO_NAMES, snapshotProto, judge } from './tools/chunkVectors.mjs'


//本檔對應 README〈協定〉組裝檢查與切片送出(與傳輸無關, 以假時鐘驅動)


function newAsm(over = {}) {
    let timer = createFakeTimer()
    let expired = []
    let traces = []
    let asm = createAssembler({
        ...CFG,
        ...over,
        timer,
        onExpire: (connKey, id) => expired.push([connKey, id]),
        trace: (type, info) => traces.push({ type, ...info }),
    })
    return { asm, timer, expired, traces }
}


//runVector, 依向量送片, 回傳 outcome(同 tools/chunkVectors.mjs 之 judge 所需)
function runVector(v) {
    let { asm } = newAsm()
    let conns = new Map()
    let getConn = (k) => {
        if (!conns.has(k)) {
            conns.set(k, asm.open(k))
        }
        return conns.get(k)
    }
    let before = snapshotProto()
    let delivered = 0
    let codes = []
    let threw = false
    for (let fd of v.feeds) {
        if (fd.close) {
            getConn(fd.conn).clear()
            conns.delete(fd.conn)
            continue
        }
        try {
            let r = getConn(fd.conn).push(fd.meta, fd.payload)
            if (r.ok && r.done) {
                delivered += 1
            }
            codes.push(r.ok ? null : r.code)
        }
        catch (err) {
            threw = true
        }
    }
    return { delivered, codes, threw, polluted: snapshotProto() !== before, pendingAfter: asm.size(), bytesAfter: asm.bytes() }
}


describe('unit-assembler', function() {

    //G2: 非末片(seq < total - 1)之長度須 ≥ min(chunkBytes, MIN_CHUNK_BYTES)(協定之最小片長; 送端之非末片恆為兩端chunkBytes之較小者,
    //  兩端chunkBytes皆 ≥ MIN_CHUNK_BYTES), 末片不限; 片數上限與此下限共用同一個值, 故每連線可留之片段物件數有界
    describe('G2: 非末片之長度下限(片段物件數之開銷計入預算)', function() {

        let U = MIN_CHUNK_BYTES

        function bigAsm(over = {}) {
            return newAsm({ chunkBytes: 524288, maxMessageBytes: 4 * 1048576, maxPendingPerConn: 16, maxPendingBytesPerConn: 8 * 1048576, maxPendingBytesTotal: 64 * 1048576, ...over })
        }

        it('chunkBytes大於協定最小片長: 非末片為1位元組、MIN_CHUNK_BYTES減1 → protocol error(違規)並丟棄該訊息; 恰為MIN_CHUNK_BYTES者收下', function() {
            for (let n of [1, 2, U - 1]) {
                let { asm } = bigAsm()
                let c = asm.open('A')
                let r = c.push({ id: 'm', seq: 0, total: 3 }, new Uint8Array(n))
                assert.deepStrictEqual(r, { ok: false, code: 'protocol error', violation: true })
                assert.strictEqual(asm.size(), 0)
                assert.strictEqual(asm.bytes(), 0)
            }
            let { asm } = bigAsm()
            let c = asm.open('A')
            assert.deepStrictEqual(c.push({ id: 'm', seq: 0, total: 3 }, new Uint8Array(U)), { ok: true, done: false })
            assert.deepStrictEqual(c.push({ id: 'm', seq: 1, total: 3 }, new Uint8Array(U + 5)), { ok: true, done: false }) //大於下限之非末片亦可(送端片長為兩端較小者, 收端之chunkBytes為上限)
            let r = c.push({ id: 'm', seq: 2, total: 3 }, new Uint8Array(1)) //末片不限(1位元組)
            assert.strictEqual(r.ok && r.done, true)
            assert.strictEqual(r.bytes.length, U + U + 5 + 1)
        })

        it('中途之非末片過短: 已收之片一併丟棄(位元組計帳歸零), 其後之片依已拒收規則回protocol error(不另計違規)', function() {
            let { asm } = bigAsm()
            let c = asm.open('A')
            assert.strictEqual(c.push({ id: 'm', seq: 0, total: 4 }, new Uint8Array(U)).ok, true)
            let r = c.push({ id: 'm', seq: 1, total: 4 }, new Uint8Array(7))
            assert.deepStrictEqual(r, { ok: false, code: 'protocol error', violation: true })
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.deepStrictEqual(c.push({ id: 'm', seq: 2, total: 4 }, new Uint8Array(U)), { ok: false, code: 'protocol error', violation: false })
        })

        it('緊鄰末片之非末片(seq為total減2)亦受下限約束(total為2、3、4): 過短者protocol error(違規)並丟棄該訊息', function() {
            for (let total of [2, 3, 4]) {
                let { asm } = bigAsm()
                let c = asm.open('A')
                for (let seq = 0; seq < total - 2; seq++) {
                    assert.strictEqual(c.push({ id: 'm', seq, total }, new Uint8Array(U)).ok, true, `total=${total} seq=${seq}`)
                }
                let r = c.push({ id: 'm', seq: total - 2, total }, new Uint8Array(U - 1))
                assert.deepStrictEqual(r, { ok: false, code: 'protocol error', violation: true }, `total=${total}`)
                assert.strictEqual(asm.size(), 0, `total=${total}`)
                assert.strictEqual(asm.bytes(), 0, `total=${total}`)
            }
        })

        it('單片訊息(total為1)與末片不受下限約束', function() {
            let { asm } = bigAsm()
            let c = asm.open('A')
            let r1 = c.push({ id: 'a', seq: 0, total: 1 }, new Uint8Array(1))
            assert.strictEqual(r1.ok && r1.done, true)
            c.push({ id: 'b', seq: 0, total: 2 }, new Uint8Array(U))
            let r2 = c.push({ id: 'b', seq: 1, total: 2 }, new Uint8Array(1))
            assert.strictEqual(r2.ok && r2.done, true)
        })

        it('chunkBytes小於協定最小片長(低階入口之小片長): 下限隨chunkBytes而小 → 非末片須恰為chunkBytes, 末片1～chunkBytes', function() {
            let { asm } = newAsm() //chunkBytes為4
            let c = asm.open('A')
            assert.deepStrictEqual(c.push({ id: 'm', seq: 0, total: 3 }, new Uint8Array(3)), { ok: false, code: 'protocol error', violation: true })
            assert.deepStrictEqual(c.push({ id: 'n', seq: 0, total: 3 }, new Uint8Array(4)), { ok: true, done: false })
            assert.deepStrictEqual(c.push({ id: 'n', seq: 1, total: 3 }, new Uint8Array(4)), { ok: true, done: false })
            let r = c.push({ id: 'n', seq: 2, total: 3 }, new Uint8Array(1))
            assert.strictEqual(r.ok && r.done, true)
            assert.strictEqual(r.bytes.length, 9)
        })

        it('片數上限與下限共用同一個值(min(chunkBytes, MIN_CHUNK_BYTES)): total超過ceil(maxMessageBytes / 下限) → message too large', function() {
            let { asm } = bigAsm({ maxMessageBytes: 10 * U })
            let c = asm.open('A')
            assert.deepStrictEqual(c.push({ id: 'm', seq: 0, total: 11 }, new Uint8Array(U)), { ok: false, code: 'message too large', violation: true })
            assert.strictEqual(c.push({ id: 'n', seq: 0, total: 10 }, new Uint8Array(U)).ok, true)
        })

        it('每連線可留之片段物件數: 組裝中者每片 ≥ 下限(末片尚未到), 故 ≤ floor(maxPendingBytesPerConn / 下限); 敵意送端之1位元組片一片也留不下', function() {
            let perConn = 8 * U
            let { asm } = bigAsm({ maxPendingBytesPerConn: perConn, maxPendingPerConn: 100, maxMessageBytes: 64 * U })
            let c = asm.open('A')
            //敵意: 以1位元組之非末片反覆送出(每則至多maxTotal片), 全數被拒收, 留下之物件數為0
            for (let i = 0; i < 50; i++) {
                let r = c.push({ id: `h${i}`, seq: 0, total: 64 }, new Uint8Array(1))
                assert.strictEqual(r.ok, false)
            }
            assert.strictEqual(c.size(), 0)
            assert.strictEqual(c.bytes(), 0)
            //合法: 每片恰為下限, 收到超額為止, 留下之片段數(= 已收且未組完之片數)不超過perConn / U
            let kept = 0
            for (let i = 0; i < 100; i++) {
                let r = c.push({ id: `g${i}`, seq: 0, total: 64 }, new Uint8Array(U))
                if (!r.ok) {
                    assert.strictEqual(r.code, 'too many pending')
                    break
                }
                kept += 1
            }
            assert.strictEqual(kept, perConn / U)
            assert.strictEqual(c.bytes(), perConn)
        })
    })

    describe('畸形片段向量', function() {
        for (let v of VECTORS) {
            //§7.3(7) 第 1 列
            //§7.3(7) 第 2 列
            //§7.3(7) 第 3 列
            //§7.3(7) 第 4 列
            //§7.3(7) 第 5 列
            //§7.3(7) 第 11 列
            //§7.3(7) 第 12 列
            it(v.name, function() {
                let o = runVector(v)
                //述語: 不拋錯、組成數依規格、內建原型無新鍵、組裝中為空、拒絕碼為固定詞彙
                assert.deepStrictEqual(judge(v, o), [])
                //述語: 位元組計帳歸零
                assert.strictEqual(o.bytesAfter, 0)
            })
        }
    })

    //§7.3(7) 第 11 列
    //§7.3(7) 第 12 列
    it('原型鏈成員名之id組出之位元組與送入者相同(以Map存放)', function() {
        let { asm } = newAsm()
        let c = asm.open('A')
        for (let id of PROTO_NAMES) {
            assert.strictEqual(RE_ID.test(id), true)
            let r0 = c.push({ id, seq: 0, total: 2 }, new Uint8Array([1, 2, 3, 4])) //非末片須恰為chunkBytes(4)
            let r1 = c.push({ id, seq: 1, total: 2 }, new Uint8Array([5]))
            assert.strictEqual(r0.ok && !r0.done, true)
            assert.deepStrictEqual(Array.from(r1.bytes), [1, 2, 3, 4, 5])
        }
        assert.strictEqual(asm.size(), 0)
    })

    it('片數上限以除法求得: ceil(maxMessageBytes / chunkBytes)', function() {
        assert.strictEqual(maxChunks(16, 4), 4)
        assert.strictEqual(maxChunks(17, 4), 5)
        assert.strictEqual(maxChunks(100 * 1024 * 1024, 512 * 1024), 200)
    })

    //§7.3(7) 第 6 列
    it('累計位元組超過maxMessageBytes → message too large(違規)並丟棄', function() {
        let { asm } = newAsm({ maxMessageBytes: 10 }) //片數上限 3, 位元組上限 10
        let c = asm.open('A')
        assert.strictEqual(c.push({ id: 'm', seq: 0, total: 3 }, new Uint8Array(4)).ok, true)
        assert.strictEqual(c.push({ id: 'm', seq: 1, total: 3 }, new Uint8Array(4)).ok, true)
        let r = c.push({ id: 'm', seq: 2, total: 3 }, new Uint8Array(4))
        assert.deepStrictEqual(r, { ok: false, code: 'message too large', violation: true })
        assert.strictEqual(asm.size(), 0)
        assert.strictEqual(asm.bytes(), 0)
    })

    //§7.3(7) 第 7 列
    it('每連線組裝中訊息數上限 → too many pending(不計違規), 他連線不受影響', function() {
        let { asm, traces } = newAsm()
        let a = asm.open('A')
        let bConn = asm.open('B')
        a.push({ id: 'm1', seq: 0, total: 2 }, new Uint8Array(4)) //多片之首片為非末片, 須恰為chunkBytes(4)
        a.push({ id: 'm2', seq: 0, total: 2 }, new Uint8Array(4))
        let r = a.push({ id: 'm3', seq: 0, total: 2 }, new Uint8Array(4))
        assert.deepStrictEqual(r, { ok: false, code: 'too many pending', violation: false })
        assert.strictEqual(bConn.push({ id: 'm3', seq: 0, total: 2 }, new Uint8Array(4)).ok, true)
        assert.strictEqual(traces.some((e) => e.type === 'over-budget' && e.scope === 'conn'), true)
    })

    //§7.3(7) 第 7 列
    //§7.3(7) 第 10 列
    it('單片訊息不進入組裝中 → 組裝中訊息數或位元組已達上限時仍即收即交', function() {
        //規格: 上限只約束組裝中(多片)之訊息; 單片訊息不入Map, 不受maxPendingPerConn與位元組預算約束(仍受maxMessageBytes約束)
        let { asm } = newAsm({ maxPendingPerConn: 1, maxPendingBytesPerConn: 4, maxPendingBytesTotal: 4 })
        let a = asm.open('A')
        assert.strictEqual(a.push({ id: 'm1', seq: 0, total: 2 }, new Uint8Array(4)).ok, true)
        //訊息數已滿, 位元組亦滿
        assert.deepStrictEqual(a.push({ id: 'm2', seq: 0, total: 2 }, new Uint8Array(4)), { ok: false, code: 'too many pending', violation: false })
        let r = a.push({ id: 's1', seq: 0, total: 1 }, new Uint8Array([5, 6, 7]))
        assert.strictEqual(r.ok, true)
        assert.strictEqual(r.done, true)
        assert.deepStrictEqual(Array.from(r.bytes), [5, 6, 7])
        //單片不入帳
        assert.strictEqual(asm.size(), 1)
        assert.strictEqual(asm.bytes(), 4)
    })

    //§7.3(7) 第 7 列
    //§7.3(7) 第 8 列
    it('每連線位元組上限 → too many pending; 全部連線位元組上限 → server busy', function() {
        let { asm, traces } = newAsm({ maxPendingPerConn: 10, maxPendingBytesPerConn: 8, maxPendingBytesTotal: 12 })
        let a = asm.open('A')
        let bConn = asm.open('B')
        assert.strictEqual(a.push({ id: 'x', seq: 0, total: 4 }, new Uint8Array(4)).ok, true)
        assert.strictEqual(a.push({ id: 'x', seq: 1, total: 4 }, new Uint8Array(4)).ok, true)
        //新訊息之首片為非末片(須恰4位元組): 連線8 + 4 > 8
        assert.deepStrictEqual(a.push({ id: 'y', seq: 0, total: 4 }, new Uint8Array(4)), { ok: false, code: 'too many pending', violation: false })
        assert.strictEqual(bConn.push({ id: 'z', seq: 0, total: 2 }, new Uint8Array(4)).ok, true) //全部12, 恰等於上限
        //z之末片(1位元組, 末片不限): 連線B 5 ≤ 8, 全部13 > 12(多1位元組)
        assert.deepStrictEqual(bConn.push({ id: 'z', seq: 1, total: 2 }, new Uint8Array(1)), { ok: false, code: 'server busy', violation: false })
        //觀察通知: 每連線位元組超量為scope conn, 全部連線位元組超量為scope total
        assert.deepStrictEqual(traces.filter((e) => e.type === 'over-budget'), [{ type: 'over-budget', scope: 'conn' }, { type: 'over-budget', scope: 'total' }])
        //被拒之訊息已丟棄、計帳一致
        assert.strictEqual(asm.bytes(), 8)
    })

    //§7.3(7) 第 13 列
    //§7.3(7) 第 9 列
    it('首片起算partialTtlMs未組完 → 丟棄、onExpire、trace partial-expired; 未到期不丟', function() {
        let { asm, timer, expired, traces } = newAsm()
        let a = asm.open('A')
        a.push({ id: 'p', seq: 0, total: 2 }, new Uint8Array(4)) //非末片須恰為chunkBytes(4)
        timer.advance(CFG.partialTtlMs - 1)
        assert.strictEqual(asm.size(), 1)
        timer.advance(1)
        assert.strictEqual(asm.size(), 0)
        assert.strictEqual(asm.bytes(), 0)
        assert.deepStrictEqual(expired, [['A', 'p']])
        assert.deepStrictEqual(traces.filter((e) => e.type === 'partial-expired'), [{ type: 'partial-expired', id: 'p' }])
        //逾時後才到之後半 → 回partial expired、不計違規(送端視窗內之後續片)
        assert.deepStrictEqual(a.push({ id: 'p', seq: 1, total: 2 }, new Uint8Array(1)), { ok: false, code: 'partial expired', violation: false })
    })

    //§7.3(7) 第 9 列
    it('拒收後之後續片(送端視窗內已送出者): 回原碼、不計違規, 至多16片; 同id自seq 0重新開始可組; 取消(drop)後亦同', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        //too many pending(非違規)之後續片(非末片之酬載恆為chunkBytes之4位元組, 末片1位元組)
        a.push({ id: 'k1', seq: 0, total: 3 }, new Uint8Array(4))
        a.push({ id: 'k2', seq: 0, total: 3 }, new Uint8Array(4))
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 0, total: 3 }, new Uint8Array(4)), { ok: false, code: 'too many pending', violation: false })
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 1, total: 3 }, new Uint8Array(4)), { ok: false, code: 'too many pending', violation: false })
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 2, total: 3 }, new Uint8Array(1)), { ok: false, code: 'too many pending', violation: false })
        a.drop('k1')
        a.drop('k2')
        //違規(total前後不一)之後續片: 首次計違規, 後續16片不計, 第17片起計違規
        a.push({ id: 'v', seq: 0, total: 4 }, new Uint8Array(4))
        assert.deepStrictEqual(a.push({ id: 'v', seq: 1, total: 3 }, new Uint8Array(4)), { ok: false, code: 'protocol error', violation: true })
        for (let k = 0; k < 16; k++) {
            assert.deepStrictEqual(a.push({ id: 'v', seq: 2, total: 4 }, new Uint8Array(4)), { ok: false, code: 'protocol error', violation: false }, `follow ${k}`)
        }
        assert.deepStrictEqual(a.push({ id: 'v', seq: 2, total: 4 }, new Uint8Array(4)), { ok: false, code: 'protocol error', violation: true })
        //同id自seq 0重新開始 → 可組完
        assert.strictEqual(a.push({ id: 'k3', seq: 0, total: 2 }, new Uint8Array(4)).ok, true)
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 1, total: 2 }, new Uint8Array([9])), { ok: true, done: true, bytes: new Uint8Array([0, 0, 0, 0, 9]) })
        //取消(drop)組裝中者之後續片不計違規; drop不存在之id不記(其後之非0片仍為違規)
        a.push({ id: 'c1', seq: 0, total: 3 }, new Uint8Array(4))
        a.drop('c1')
        assert.strictEqual(a.push({ id: 'c1', seq: 1, total: 3 }, new Uint8Array(4)).violation, false)
        a.drop('never')
        assert.strictEqual(a.push({ id: 'never', seq: 1, total: 3 }, new Uint8Array(4)).violation, true)
        //他連線不繼承已拒收之記錄(跨連線續接仍為違規)
        let b = asm.open('B')
        assert.strictEqual(b.push({ id: 'k3', seq: 1, total: 3 }, new Uint8Array(4)).violation, true)
        assert.strictEqual(asm.size(), 0)
    })

    //§7.3(7) 第 9 列
    it('已拒收id之後續片須與原片數一致且seq < total才不計違規(畸形之後續片照常計違規)', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        a.push({ id: 'k1', seq: 0, total: 3 }, new Uint8Array(4)) //非末片須恰為chunkBytes(4)
        a.push({ id: 'k2', seq: 0, total: 3 }, new Uint8Array(4))
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 0, total: 3 }, new Uint8Array(4)), { ok: false, code: 'too many pending', violation: false })
        //total 無效、與原片數不同、seq ≥ total → 不視為視窗內之後續片
        assert.strictEqual(a.push({ id: 'k3', seq: 1, total: 'x' }, new Uint8Array(1)).violation, true)
        assert.strictEqual(a.push({ id: 'k3', seq: 1, total: 4 }, new Uint8Array(4)).violation, true)
        assert.strictEqual(a.push({ id: 'k3', seq: 5, total: 3 }, new Uint8Array(1)).violation, true)
    })

    //§7.3(7) 第 3 列
    //§7.3(7) 第 12 列
    it('片數上限以協定最小片長16384計: 收端chunkBytes較大時, 以較小片長切片之送端仍可送達', function() {
        let { asm } = newAsm({ chunkBytes: 64 * 1024, maxMessageBytes: 64 * 1024, maxPendingBytesPerConn: 64 * 1024, maxPendingBytesTotal: 64 * 1024 })
        let a = asm.open('A')
        //ceil(65536 / 16384) = 4 片可收, 5 片拒
        assert.deepStrictEqual(a.push({ id: 'm', seq: 0, total: 2 }, new Uint8Array(16 * 1024)), { ok: true, done: false })
        assert.strictEqual(a.push({ id: 'm', seq: 1, total: 2 }, new Uint8Array(4 * 1024)).done, true)
        assert.deepStrictEqual(a.push({ id: 'n', seq: 0, total: 5 }, new Uint8Array(1)), { ok: false, code: 'message too large', violation: true })
    })

    //§7.3(7) 第 9 列
    it('已拒收id之記錄每連線至多64個(去最舊)', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        for (let k = 0; k < 65; k++) {
            a.push({ id: 'r' + k, seq: 0, total: 9 }, new Uint8Array(1)) //total 9 > 上限4 → message too large(違規)
        }
        assert.strictEqual(a.push({ id: 'r0', seq: 1, total: 9 }, new Uint8Array(1)).violation, true) //最舊者已去
        assert.strictEqual(a.push({ id: 'r64', seq: 1, total: 9 }, new Uint8Array(1)).violation, false)
    })

    //§7.3(7) 第 12 列
    it('組完後計時器即清除(不殘留)', function() {
        let { asm, timer } = newAsm()
        let a = asm.open('A')
        a.push({ id: 'q', seq: 0, total: 2 }, new Uint8Array(4)) //非末片須恰為chunkBytes(4)
        assert.strictEqual(timer.pending(), 1)
        a.push({ id: 'q', seq: 1, total: 2 }, new Uint8Array(2))
        assert.strictEqual(timer.pending(), 0)
    })

    //§7.3(7) 第 14 列
    it('連線clear → 該連線之Map、位元組與計時器清空, 其後之片一律拒絕', function() {
        let { asm, timer } = newAsm()
        let a = asm.open('A')
        assert.strictEqual(a.push({ id: 'r', seq: 0, total: 3 }, new Uint8Array(4)).ok, true) //非末片須恰為chunkBytes(4); 先確認確已入帳(clear才有東西可清)
        assert.strictEqual(asm.size(), 1)
        assert.strictEqual(asm.bytes(), 4)
        assert.strictEqual(timer.pending(), 1)
        a.clear()
        assert.strictEqual(asm.size(), 0)
        assert.strictEqual(asm.bytes(), 0)
        assert.strictEqual(timer.pending(), 0)
        assert.strictEqual(asm.connCount(), 0)
        //已關閉之連線: 一律拒絕且不計違規(連線已不存在, 無從累計)
        assert.deepStrictEqual(a.push({ id: 'r', seq: 0, total: 1 }, new Uint8Array(1)), { ok: false, code: 'protocol error', violation: false })
    })

    //§7.3(7) 第 1 列
    //§7.3(7) 第 10 列
    it('meta須為一般物件: 原型為null者可收; 類別實例(欄位齊全亦然)為違規', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        let m = Object.create(null)
        m.id = 'n'
        m.seq = 0
        m.total = 1
        assert.deepStrictEqual(Array.from(a.push(m, new Uint8Array([3])).bytes), [3])
        class Meta {
            constructor() {
                this.id = 'c'
                this.seq = 0
                this.total = 1
            }
        }
        assert.deepStrictEqual(a.push(new Meta(), new Uint8Array([3])), { ok: false, code: 'protocol error', violation: true })
    })

    //§7.3(7) 第 2 列
    it('seq合法而total非安全整數、total < 1、seq < 0 → protocol error(違規)', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        let pe = { ok: false, code: 'protocol error', violation: true }
        assert.deepStrictEqual(a.push({ id: 't1', seq: 0, total: 1.5 }, new Uint8Array(1)), pe)
        assert.deepStrictEqual(a.push({ id: 't2', seq: 0, total: '2' }, new Uint8Array(1)), pe)
        assert.deepStrictEqual(a.push({ id: 't3', seq: 0, total: 0 }, new Uint8Array(1)), pe)
        assert.deepStrictEqual(a.push({ id: 't4', seq: 0, total: -1 }, new Uint8Array(1)), pe)
        assert.deepStrictEqual(a.push({ id: 't5', seq: -1, total: 2 }, new Uint8Array(1)), pe)
        assert.strictEqual(asm.size(), 0)
    })

    //§7.3(7) 第 2 列
    //§7.3(7) 第 9 列
    it('total非安全整數之拒收不留豁免: 其後續片照常計違規', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        for (let total of [1.5, Infinity]) {
            let id = 'f' + String(total).replace(/\W/g, '')
            assert.strictEqual(a.push({ id, seq: 0, total }, new Uint8Array(1)).violation, true)
            assert.deepStrictEqual(a.push({ id, seq: 1, total }, new Uint8Array(1)), { ok: false, code: 'protocol error', violation: true }, `total ${total}`)
        }
    })

    //§7.3(7) 第 9 列
    it('已拒收id之後續片: seq非整數或seq等於total → 違規', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        a.push({ id: 'k1', seq: 0, total: 3 }, new Uint8Array(4)) //非末片須恰為chunkBytes(4)
        a.push({ id: 'k2', seq: 0, total: 3 }, new Uint8Array(4))
        assert.strictEqual(a.push({ id: 'k3', seq: 0, total: 3 }, new Uint8Array(4)).code, 'too many pending')
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 1.5, total: 3 }, new Uint8Array(4)), { ok: false, code: 'protocol error', violation: true })
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 3, total: 3 }, new Uint8Array(1)), { ok: false, code: 'protocol error', violation: true })
        //seq < total 之後續片仍不計違規(記錄仍在; 每次拒絕皆以當次之碼重記)
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 2, total: 3 }, new Uint8Array(1)), { ok: false, code: 'protocol error', violation: false })
    })

    //§7.3(7) 第 9 列
    //§7.3(7) 第 10 列
    it('已拒收id以單片重新送達後, 舊之拒收記錄即失效(其後之非0片計違規)', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        a.push({ id: 'k1', seq: 0, total: 3 }, new Uint8Array(4)) //非末片須恰為chunkBytes(4)
        a.push({ id: 'k2', seq: 0, total: 3 }, new Uint8Array(4))
        assert.strictEqual(a.push({ id: 'k3', seq: 0, total: 3 }, new Uint8Array(4)).code, 'too many pending')
        assert.strictEqual(a.push({ id: 'k3', seq: 0, total: 1 }, new Uint8Array([4])).done, true)
        assert.deepStrictEqual(a.push({ id: 'k3', seq: 1, total: 3 }, new Uint8Array(4)), { ok: false, code: 'protocol error', violation: true })
    })

    //§7.3(7) 第 9 列
    it('已拒收id之記錄恰64個時最舊者仍保留', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        for (let k = 0; k < 64; k++) {
            a.push({ id: 'r' + k, seq: 0, total: 9 }, new Uint8Array(1)) //total 9 > 上限4 → message too large(違規)
        }
        assert.strictEqual(a.push({ id: 'r0', seq: 1, total: 9 }, new Uint8Array(1)).violation, false)
    })

    //§7.3(7) 第 6 列
    //§7.3(7) 第 10 列
    it('單片恰為maxMessageBytes可收, 多1位元組即message too large', function() {
        let { asm } = newAsm({ chunkBytes: 16, maxMessageBytes: 10 }) //片數上限 ceil(10 / 16) = 1
        let a = asm.open('A')
        assert.strictEqual(a.push({ id: 'e', seq: 0, total: 1 }, new Uint8Array(10)).done, true)
        assert.deepStrictEqual(a.push({ id: 'f', seq: 0, total: 1 }, new Uint8Array(11)), { ok: false, code: 'message too large', violation: true })
    })

    //§7.3(7) 第 11 列
    it('連線之size、bytes、has反映組裝中之狀態', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        a.push({ id: 'h', seq: 0, total: 3 }, new Uint8Array(4)) //非末片須恰為chunkBytes(4)
        assert.strictEqual(a.size(), 1)
        assert.strictEqual(a.bytes(), 4)
        assert.strictEqual(a.has('h'), true)
        assert.strictEqual(a.has('x'), false)
        a.drop('h')
        assert.strictEqual(a.size(), 0)
        assert.strictEqual(a.bytes(), 0)
        assert.strictEqual(a.has('h'), false)
    })

    //§7.3(7) 第 11 列
    it('未給timer時使用全域計時器(組裝器與sendChunks)', async function() {
        //規格: opt.timer 為選配, 預設為全域計時器
        let asm = createAssembler({ ...CFG })
        let a = asm.open('A')
        assert.deepStrictEqual(a.push({ id: 'g', seq: 0, total: 2 }, new Uint8Array(4)), { ok: true, done: false }) //非末片須恰為chunkBytes(4)
        a.clear()
        let s = sendChunks({
            id: 'g',
            bytes: new Uint8Array(6),
            chunkBytes: 4,
            window: 2,
            ackTimeoutMs: 1000,
            emit: (meta, chunk, ack) => {
                ack({ ok: true })
                return true
            },
        })
        assert.deepStrictEqual(await s.promise, { total: 2, bytes: 6 })
    })

    //§7.3(7) 第 4 列
    //§7.3(7) 第 12 列
    it('酬載接受Uint8Array、Buffer、ArrayBuffer, 組出之位元組為複本(不持有傳輸層緩衝)', function() {
        let { asm } = newAsm()
        let a = asm.open('A')
        let src = Buffer.from([7, 8, 9, 10]) //非末片須恰為chunkBytes(4)
        assert.strictEqual(a.push({ id: 's', seq: 0, total: 3 }, src).ok, true)
        src[0] = 99
        assert.strictEqual(a.push({ id: 's', seq: 1, total: 3 }, new Uint8Array([11, 12, 13, 14]).buffer).ok, true)
        let r = a.push({ id: 's', seq: 2, total: 3 }, new Uint8Array([15]))
        assert.deepStrictEqual(Array.from(r.bytes), [7, 8, 9, 10, 11, 12, 13, 14, 15])
    })

    describe('封套與切片', function() {

        it('協定版本為2', function() {
            assert.strictEqual(PROTOCOL_VERSION, 2)
        })

        it('encodeEnvelope/decodeEnvelope往返; 不可序列化(BigInt、循環參照) → ok:false 不拋錯', function() {
            let e = encodeEnvelope({ t: 'req', id: 'abc', func: 'f', input: { a: new Uint8Array([1, 2]) } })
            assert.strictEqual(e.ok, true)
            let o = decodeEnvelope(e.bytes)
            assert.strictEqual(o.t, 'req')
            assert.deepStrictEqual(Array.from(o.input.a), [1, 2])
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'a', input: 1n }), { ok: false })
            let cyc = { t: 'req', id: 'a' }
            cyc.self = cyc
            assert.deepStrictEqual(encodeEnvelope(cyc), { ok: false })
        })

        it('decodeEnvelope: 非物件、t不在列舉、id不合 → null', function() {
            let enc = (o) => encodeEnvelope(o).bytes
            assert.strictEqual(decodeEnvelope(enc({ t: 'zzz', id: 'a' })), null)
            assert.strictEqual(decodeEnvelope(enc({ t: 'req', id: 'a|b' })), null)
            assert.strictEqual(decodeEnvelope(enc({ t: 'req' })), null)
            //§7.3(3): encodeEnvelope對非一般物件改為拋錯, 非物件之位元組改以obj2u8arr造
            assert.strictEqual(decodeEnvelope(obj2u8arr([1, 2])), null)
            assert.throws(() => encodeEnvelope([1, 2]), { message: 'invalid env: must be a plain object' })
            assert.strictEqual(decodeEnvelope(new Uint8Array([1, 2, 3])), null)
            assert.strictEqual(decodeEnvelope(new Uint8Array(0)), null)
        })

        it('splitBytes依chunkBytes切片, 片長1～chunkBytes且串接還原', function() {
            let u = new Uint8Array(10).map((x, i) => i)
            let ps = splitBytes(u, 4)
            assert.deepStrictEqual(ps.map((p) => p.length), [4, 4, 2])
            assert.deepStrictEqual(ps.flatMap((p) => Array.from(p)), Array.from(u))
            //長度為片長之整數倍: 不多出空片; 空位元組: 0片
            assert.deepStrictEqual(splitBytes(new Uint8Array(8), 4).map((p) => p.length), [4, 4])
            assert.deepStrictEqual(splitBytes(new Uint8Array(0), 4), [])
        })

        it('authSecrets: 權杖(第一個空白之後)至少4字元才列秘密(全文與權杖); 非字串、過短 → 空陣列', function() {
            assert.deepStrictEqual(authSecrets('Bearer abcd'), ['Bearer abcd', 'abcd'])
            assert.deepStrictEqual(authSecrets('Bearer abc'), [])
            assert.deepStrictEqual(authSecrets('Bearer '), [])
            assert.deepStrictEqual(authSecrets('abcd'), ['abcd'])
            assert.deepStrictEqual(authSecrets('abc'), [])
            assert.deepStrictEqual(authSecrets(' abcd'), [' abcd', 'abcd'])
            assert.deepStrictEqual(authSecrets(12345678), [])
            assert.deepStrictEqual(authSecrets(undefined), [])
        })

        it('整組(import * as)之成員恰為上列具名匯出(18 個, 含ERR_CODES、SESSION_OPT_KEYS與會期層), 無 default', function() {
            let named = { PROTOCOL_VERSION, RE_ID, MIN_CHUNK_BYTES, ENVELOPE_TYPES, ACK_CODES, ERR_CODES, SESSION_OPT_KEYS, authSecrets, toU8, encodeEnvelope, decodeEnvelope, splitBytes, maxChunks, createAssembler, sendChunks, readSessionOpt, createServerSession, createClientSession }
            assert.deepStrictEqual(Object.keys(WConvercr).sort(), Object.keys(named).sort())
            for (let k of Object.keys(named)) {
                assert.strictEqual(WConvercr[k], named[k], k)
            }
        })

    })

    describe('sendChunks(視窗、自有ack計時器、進度)', function() {

        function setup(bytesLen, over = {}) {
            let timer = createFakeTimer()
            let sent = []
            let acks = []
            let traces = []
            let prog = []
            let s = sendChunks({
                id: 'm',
                bytes: new Uint8Array(bytesLen).map((x, i) => i % 251),
                chunkBytes: 4,
                window: 2,
                ackTimeoutMs: 1000,
                timer,
                emit: (meta, chunk, ack) => {
                    sent.push({ ...meta, len: chunk.length })
                    acks.push(ack)
                    return true
                },
                onAck: (p, t) => prog.push([p, t]),
                trace: (type, info) => traces.push({ type, ...info }),
                ...over,
            })
            return { s, timer, sent, acks, traces, prog }
        }

        it('同時未ack之片數 ≤ window; 依ack推進; 全部ack即resolve', async function() {
            let { s, timer, sent, acks, prog } = setup(10)
            assert.deepStrictEqual(sent.map((x) => x.seq), [0, 1])
            assert.strictEqual(s.isSettled(), false)
            acks[0]({ ok: true })
            assert.deepStrictEqual(sent.map((x) => x.seq), [0, 1, 2])
            acks[1]({ ok: true })
            acks[2]({ ok: true })
            let r = await s.promise
            assert.deepStrictEqual(r, { total: 3, bytes: 10 })
            assert.strictEqual(s.isSettled(), true)
            //每片ack即清其計時器(全部ack後無殘留)
            assert.strictEqual(timer.pending(), 0)
            //進度依ack計且單調至全部位元組
            assert.deepStrictEqual(prog, [[4, 10], [8, 10], [10, 10]])
            assert.deepStrictEqual(sent.map((x) => x.total), [3, 3, 3])
        })

        it('ack逾時 → reject timeout, trace ack-timeout, 計時器清空', async function() {
            let { s, timer, traces } = setup(10)
            timer.advance(1000)
            await assert.rejects(s.promise, (e) => e === 'timeout')
            assert.deepStrictEqual(traces.filter((e) => e.type === 'ack-timeout'), [{ type: 'ack-timeout', id: 'm', seq: 0 }])
            assert.strictEqual(timer.pending(), 0)
        })

        it('ack回拒絕碼 → reject該碼; 詞彙外之碼與非物件 → protocol error', async function() {
            let a = setup(4)
            a.acks[0]({ ok: false, code: 'too many pending' })
            await assert.rejects(a.s.promise, (e) => e === 'too many pending')
            let b = setup(4)
            b.acks[0]({ ok: false, code: 'SECRET-x' })
            await assert.rejects(b.s.promise, (e) => e === 'protocol error')
            let c = setup(4)
            c.acks[0]('ok')
            await assert.rejects(c.s.promise, (e) => e === 'protocol error')
            assert.strictEqual(ACK_CODES.indexOf('SECRET-x'), -1)
        })

        it('emit回傳false(連線已斷) → reject disconnected', async function() {
            let { s } = setup(10, { emit: () => false })
            await assert.rejects(s.promise, (e) => e === 'disconnected')
        })

        it('emit拋錯視同連線已斷 → 立即reject disconnected', async function() {
            let n = 0
            let { s } = setup(10, {
                emit: () => {
                    n += 1
                    throw new Error('boom')
                }
            })
            assert.strictEqual(s.isSettled(), true)
            assert.strictEqual(n, 1)
            await assert.rejects(s.promise, (e) => e === 'disconnected')
        })

        it('空位元組(0片) → 立即reject protocol error, 不送任何片', async function() {
            let { s, sent, timer } = setup(0)
            assert.strictEqual(s.isSettled(), true)
            assert.strictEqual(sent.length, 0)
            assert.strictEqual(timer.pending(), 0)
            await assert.rejects(s.promise, (e) => e === 'protocol error')
        })

        it('cancel(code) → reject該code, 其後之ack忽略, 計時器清空', async function() {
            let { s, acks, timer } = setup(10)
            s.cancel('disconnected')
            acks[0]({ ok: true })
            await assert.rejects(s.promise, (e) => e === 'disconnected')
            assert.strictEqual(timer.pending(), 0)
        })

        it('ack逾時後, 傳輸層仍持有之ack回呼不再持有訊息位元組(可被回收)', async function() {
            //對端漏回ack時, 傳輸層之ack登錄於斷線前不移除; 送端落定後須釋放訊息位元組
            v8.setFlagsFromString('--expose-gc')
            let gc = vm.runInNewContext('gc')
            let timer = createFakeTimer()
            let kept = []
            let ref = null
            let start = () => {
                let bytes = new Uint8Array(1024 * 1024)
                ref = new WeakRef(bytes.buffer)
                let s = sendChunks({
                    id: 'g',
                    bytes,
                    chunkBytes: 4096,
                    window: 2,
                    ackTimeoutMs: 1000,
                    timer,
                    emit: (meta, chunk, ack) => {
                        kept.push(ack)
                        return true
                    },
                })
                return s.promise.then(() => 'resolved', (e) => e)
            }
            let p = start()
            timer.advance(1000)
            assert.strictEqual(await p, 'timeout')
            for (let k = 0; k < 3; k++) {
                await new Promise((resolve) => setImmediate(resolve))
                gc()
            }
            assert.strictEqual(kept.length, 2)
            assert.strictEqual(ref.deref(), undefined)
        })

        it('同一片之ack重複呼叫只計一次', async function() {
            let { s, acks, prog } = setup(4)
            acks[0]({ ok: true })
            acks[0]({ ok: true })
            await s.promise
            assert.strictEqual(prog.length, 1)
        })

        it('onAck拋錯不中斷傳送', async function() {
            let { s, acks } = setup(8, {
                onAck: () => {
                    throw new Error('boom')
                }
            })
            acks[0]({ ok: true })
            acks[1]({ ok: true })
            assert.deepStrictEqual(await s.promise, { total: 2, bytes: 8 })
        })

    })

    describe('createAssembler 補充(行為表(7))', function() {

        //本區補上既有案尚未涵蓋之行為表(7)列與界線; 輔助函數為本區專用(以假時鐘驅動, 不等待真實時間)

        let PE = { ok: false, code: 'protocol error', violation: true } //違規之protocol error
        let NV = { ok: false, code: 'protocol error', violation: false } //已關閉連線之拒絕(不計違規)
        let TMP = { ok: false, code: 'too many pending', violation: false }
        let MTL = { ok: false, code: 'message too large', violation: true }
        let unhandledAll = []
        let onUnhandled = (reason) => unhandledAll.push(reason)

        before(function() {
            process.on('unhandledRejection', onUnhandled)
        })

        after(function() {
            process.off('unhandledRejection', onUnhandled)
            //本區執行期間不得有未處理之拒絕(onExpire回傳之拒絕須被隔離)
            assert.deepStrictEqual(unhandledAll, [])
        })

        //mkp, 逐筆相異之酬載(取 (i*7+salt+3) % 251)
        function mkp(n, salt = 0) {
            return new Uint8Array(n).map((x, i) => (i * 7 + salt + 3) % 251)
        }

        //cat, 串接多段位元組
        function cat(...parts) {
            return Uint8Array.from(parts.flatMap((p) => Array.from(p)))
        }

        //lab, 斷言訊息用之值標籤(不展開值, 已撤銷之Proxy亦不拋錯)
        function lab(v) {
            try {
                if (typeof v === 'bigint') {
                    return `${v}n`
                }
                if (typeof v === 'string') {
                    return JSON.stringify(v.length > 20 ? v.slice(0, 20) + '...' : v)
                }
                if (typeof v === 'object' && v !== null) {
                    return Object.prototype.toString.call(v)
                }
                return String(v)
            }
            catch (e) {
                return '(unreadable)'
            }
        }

        //revokedProxy, 已撤銷之Proxy(讀取即拋錯)
        function revokedProxy(target = {}) {
            let r = Proxy.revocable(target, {})
            r.revoke()
            return r.proxy
        }

        //tick, 讓出事件迴圈一輪
        function tick() {
            return new Promise((resolve) => setImmediate(resolve))
        }

        //collectUnhandled, 於fn執行期間收集unhandledRejection(結束後讓出兩輪事件迴圈再取)
        async function collectUnhandled(fn) {
            let got = []
            let h = (reason) => got.push(reason)
            process.on('unhandledRejection', h)
            try {
                await fn()
                await tick()
                await tick()
            }
            finally {
                process.off('unhandledRejection', h)
            }
            return got
        }

        //recTimer, 假時鐘之記錄版(記錄每次setTimeout之毫秒數)
        function recTimer() {
            let t = createFakeTimer()
            let sets = []
            return {
                setTimeout: (fn, ms) => {
                    sets.push(ms)
                    return t.setTimeout(fn, ms)
                },
                clearTimeout: (id) => t.clearTimeout(id),
                advance: (ms) => t.advance(ms),
                pending: () => t.pending(),
                sets,
            }
        }

        //withGlobalTimer, 於fn(同步)執行期間以假時鐘取代全域setTimeout與clearTimeout(不起真實計時器)
        function withGlobalTimer(fn) {
            let ft = createFakeTimer()
            let st = globalThis.setTimeout
            let ct = globalThis.clearTimeout
            globalThis.setTimeout = ft.setTimeout
            globalThis.clearTimeout = ft.clearTimeout
            try {
                return fn(ft)
            }
            finally {
                globalThis.setTimeout = st
                globalThis.clearTimeout = ct
            }
        }

        //§7.3(7) 第 1 列
        it('meta非一般物件或id不合RE_ID → protocol error(違規), 不入帳、不留拒收記錄; id為1～64字元之英數、底線、連字號者可收', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            let metas = [null, undefined, 'x', 5, true, [], [{ id: 'a', seq: 0, total: 1 }], () => 1, new Map(), new Date(), revokedProxy({ id: 'a', seq: 0, total: 1 })]
            for (let m of metas) {
                assert.deepStrictEqual(a.push(m, mkp(1)), PE, lab(m))
            }
            let ids = [undefined, null, '', 'a|b', 'a b', 'a.b', 'a/b', '中', 'x'.repeat(65), 5, {}, ['a'], true]
            for (let id of ids) {
                assert.deepStrictEqual(a.push({ id, seq: 0, total: 1 }, mkp(1)), PE, lab(id))
                //id不合者不留拒收記錄: 其後續片仍為違規
                assert.deepStrictEqual(a.push({ id, seq: 1, total: 2 }, mkp(1)), PE, lab(id))
            }
            assert.deepStrictEqual(a.push({ seq: 0, total: 1 }, mkp(1)), PE) //缺id
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
            //合法之id: 1字元、64字元、各類字元
            for (let id of ['a', 'Z', '0', '_', '-', 'x'.repeat(64), 'A_b-9']) {
                assert.deepStrictEqual(a.push({ id, seq: 0, total: 1 }, mkp(2)), { ok: true, done: true, bytes: mkp(2) }, id)
            }
            //meta之多餘鍵被忽略
            assert.deepStrictEqual(a.push({ id: 'ex', seq: 0, total: 1, extra: 1, t: 'req' }, mkp(2)), { ok: true, done: true, bytes: mkp(2) })
        })

        //§7.3(7) 第 2 列
        it('seq/total非安全整數(小數、NaN、±Infinity、2^53、字串、null、undefined、布林、BigInt、物件、陣列)、total < 1、seq < 0、seq ≥ total → protocol error(違規); 末片seq=total-1合法', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            let bad = [1.5, NaN, Infinity, -Infinity, Number.MAX_SAFE_INTEGER + 1, '0', '1', null, undefined, true, 1n, {}, [0]]
            let k = 0
            for (let v of bad) {
                k += 1
                assert.deepStrictEqual(a.push({ id: 's' + k, seq: v, total: 2 }, mkp(1)), PE, `seq=${lab(v)}`)
                assert.deepStrictEqual(a.push({ id: 't' + k, seq: 0, total: v }, mkp(1)), PE, `total=${lab(v)}`)
            }
            //範圍: [seq, total]
            for (let [seq, total] of [[0, 0], [0, -1], [0, -4], [-1, 2], [-2, 2], [1, 1], [2, 2], [3, 2], [4, 4], [9, 4]]) {
                k += 1
                assert.deepStrictEqual(a.push({ id: 'r' + k, seq, total }, mkp(1)), PE, `seq=${seq} total=${total}`)
            }
            assert.strictEqual(asm.size(), 0)
            //邊界之內: total=1之seq 0; total=4之末片seq 3
            assert.strictEqual(a.push({ id: 'ok1', seq: 0, total: 1 }, mkp(1)).done, true)
            for (let seq = 0; seq < 3; seq++) {
                assert.deepStrictEqual(a.push({ id: 'ok4', seq, total: 4 }, mkp(4, seq)), { ok: true, done: false }) //非末片須恰為chunkBytes(4)
            }
            let last = a.push({ id: 'ok4', seq: 3, total: 4 }, mkp(1, 3)) //末片1位元組
            assert.deepStrictEqual(last, { ok: true, done: true, bytes: cat(mkp(4, 0), mkp(4, 1), mkp(4, 2), mkp(1, 3)) })
        })

        //§7.3(7) 第 3 列
        it('total恰等於片數上限可收、上限+1即message too large(違規): 上限以 min(chunkBytes, 16384) 計(收端片長大於、小於協定最小片長兩側)', function() {
            let big = { maxPendingBytesPerConn: 1e6, maxPendingBytesTotal: 1e6, maxPendingPerConn: 10 }
            //[over, 上限T]: chunkBytes 4 → ceil(16/4)=4; chunkBytes 16384 → ceil(16385/16384)=2; chunkBytes 100000 > 16384 → ceil(40000/16384)=3; chunkBytes 1 → 3; chunkBytes 5 → ceil(17/5)=4
            //非末片須 ≥ min(chunkBytes, 16384)(下稱mc, 逐片取mc位元組), 末片1位元組: 組出之位元組數為 (T - 1) * mc + 1, 皆不超過maxMessageBytes(16385之案恰等於)
            let cfgs = [
                [{ chunkBytes: 4, maxMessageBytes: 16 }, 4],
                [{ chunkBytes: 16384, maxMessageBytes: 16385 }, 2],
                [{ chunkBytes: 100000, maxMessageBytes: 40000 }, 3],
                [{ chunkBytes: 1, maxMessageBytes: 3 }, 3],
                [{ chunkBytes: 5, maxMessageBytes: 17 }, 4]
            ]
            for (let [over, T] of cfgs) {
                let label = `chunkBytes=${over.chunkBytes} maxMessageBytes=${over.maxMessageBytes}`
                let mc = Math.min(over.chunkBytes, MIN_CHUNK_BYTES)
                let { asm } = newAsm({ ...big, ...over })
                let a = asm.open('A')
                //total = T: 可收, 逐片組完
                for (let seq = 0; seq < T - 1; seq++) {
                    assert.deepStrictEqual(a.push({ id: 'in', seq, total: T }, mkp(mc, seq)), { ok: true, done: false }, `${label} seq=${seq}`)
                }
                let r = a.push({ id: 'in', seq: T - 1, total: T }, mkp(1, T - 1))
                assert.strictEqual(r.done, true, label)
                assert.strictEqual(r.bytes.length, (T - 1) * mc + 1, label)
                //total = T + 1: 拒收(違規)(首片本身合法, 只因片數超過上限)
                assert.deepStrictEqual(a.push({ id: 'out', seq: 0, total: T + 1 }, mkp(mc)), MTL, label)
                assert.strictEqual(asm.size(), 0, label)
            }
            //極大之total亦為message too large(不拋錯、不配置)
            let { asm } = newAsm()
            let a = asm.open('A')
            assert.deepStrictEqual(a.push({ id: 'huge', seq: 0, total: Number.MAX_SAFE_INTEGER }, mkp(1)), MTL)
            //total之判定先於酬載檢查
            assert.deepStrictEqual(a.push({ id: 'huge2', seq: 0, total: 5 }, new Uint8Array(0)), MTL)
        })

        //§7.3(7) 第 4 列
        it('酬載須為Uint8Array/ArrayBuffer(含Buffer、他realm者、byteOffset ≠ 0之視圖), 長度1～chunkBytes: 型別不合、長度0、長度 > chunkBytes → protocol error(違規)', function() {
            let { asm } = newAsm() //chunkBytes 4
            let a = asm.open('A')
            let big = mkp(10, 30)
            let accepted = [
                [new Uint8Array([1, 2, 3, 4]), [1, 2, 3, 4]],
                [new Uint8Array([9]), [9]],
                [Buffer.from([5, 6]), [5, 6]],
                [new Uint8Array([6, 7, 8]).buffer, [6, 7, 8]],
                [vm.runInNewContext('new Uint8Array([1, 3, 5])'), [1, 3, 5]],
                [vm.runInNewContext('new Uint8Array([2, 4, 6]).buffer'), [2, 4, 6]],
                [new Uint8Array(big.buffer, 3, 4), Array.from(big.subarray(3, 7))],
            ]
            let k = 0
            for (let [p, vals] of accepted) {
                k += 1
                let r = a.push({ id: 'a' + k, seq: 0, total: 1 }, p)
                assert.deepStrictEqual(r, { ok: true, done: true, bytes: new Uint8Array(vals) }, `第${k}種`)
            }
            let hostileLen = {}
            Object.defineProperty(hostileLen, 'byteLength', {
                get() {
                    throw new Error('byteLength-boom')
                }
            })
            let rejected = [
                'x', '', [1], null, undefined, 5, true, {}, { length: 1, byteLength: 1 }, () => 1,
                new Uint16Array(2), new Int8Array(1), new Uint8ClampedArray(1), new Float32Array(1), new DataView(new ArrayBuffer(2)),
                revokedProxy(), hostileLen,
                new Uint8Array(0), new ArrayBuffer(0), new Uint8Array(mkp(8).buffer, 2, 0), Buffer.alloc(0), //長度0
                new Uint8Array(5), new ArrayBuffer(5), Buffer.alloc(5), new Uint8Array(mkp(10).buffer, 1, 5), new Uint8Array(100) //長度 > chunkBytes(4)
            ]
            for (let p of rejected) {
                k += 1
                assert.deepStrictEqual(a.push({ id: 'b' + k, seq: 0, total: 1 }, p), PE, lab(p))
                assert.deepStrictEqual(a.push({ id: 'c' + k, seq: 0, total: 3 }, p), PE, lab(p))
            }
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
        })

        //§7.3(7) 第 4 列
        it('組裝途中某片之酬載不合 → protocol error(違規)並丟棄整則(含已收之片段與計時器)', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            assert.deepStrictEqual(a.push({ id: 'm', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false })
            assert.strictEqual(timer.pending(), 1)
            assert.deepStrictEqual(a.push({ id: 'm', seq: 1, total: 3 }, mkp(5)), PE) //超過chunkBytes
            assert.strictEqual(a.has('m'), false)
            assert.strictEqual(a.size(), 0)
            assert.strictEqual(a.bytes(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 5 列
        it('首片seq ≠ 0、後續片之total與首片不同、seq ≠ 下一序號(重複、跳號、回頭) → protocol error(違規)並丟棄已收之片段; 同id可自seq 0重新開始', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            //酬載長度: 非末片(seq < total - 1)須恰為chunkBytes(4)位元組, 末片2位元組(使被拒之原因只在片序而非片長)
            let plen = (seq, total) => seq < total - 1 ? 4 : 2
            //首片非0
            for (let [seq, total] of [[1, 2], [1, 4], [3, 4], [2, 3]]) {
                let fid = `f${seq}-${total}` //各案用不同之id(先前之拒收記錄不影響本案)
                assert.deepStrictEqual(a.push({ id: fid, seq, total }, mkp(plen(seq, total))), PE, `首片 seq=${seq} total=${total}`)
                assert.strictEqual(a.has(fid), false)
            }
            //後續片: [名稱, 依序送入之 [seq, total]]; 前面各片皆通過, 末片為違規
            let cases = [
                ['重複首片', [[0, 3], [0, 3]]],
                ['重複第二片', [[0, 3], [1, 3], [1, 3]]],
                ['跳號', [[0, 3], [2, 3]]],
                ['回頭', [[0, 3], [1, 3], [0, 3]]],
                ['total變大', [[0, 3], [1, 4]]],
                ['total變小', [[0, 3], [1, 2]]],
                ['末片之total不同', [[0, 4], [1, 4], [2, 4], [3, 3]]],
            ]
            cases.forEach(([name, feeds], i) => {
                let id = 'c' + i
                feeds.forEach(([seq, total], j) => {
                    let r = a.push({ id, seq, total }, mkp(plen(seq, total), j))
                    if (j < feeds.length - 1) {
                        assert.deepStrictEqual(r, { ok: true, done: false }, `${name} 第${j}片`)
                    }
                    else {
                        assert.deepStrictEqual(r, PE, `${name} 末片`)
                    }
                })
                assert.strictEqual(a.has(id), false, name)
                assert.strictEqual(a.size(), 0, name)
                assert.strictEqual(a.bytes(), 0, name)
                assert.strictEqual(timer.pending(), 0, name)
            })
            //丟棄後同id自seq 0重新開始, 可完整組成(內容不含被丟棄之片段)
            assert.deepStrictEqual(a.push({ id: 'c0', seq: 0, total: 2 }, mkp(4, 50)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'c0', seq: 1, total: 2 }, mkp(2, 60)), { ok: true, done: true, bytes: cat(mkp(4, 50), mkp(2, 60)) })
        })

        //§7.3(7) 第 6 列
        it('累計位元組恰等於maxMessageBytes可收, 多1位元組即message too large(違規)並丟棄整則', function() {
            let { asm, timer } = newAsm({ maxMessageBytes: 10 }) //chunkBytes 4, 片數上限 ceil(10/4)=3
            let a = asm.open('A')
            assert.deepStrictEqual(a.push({ id: 'eq', seq: 0, total: 3 }, mkp(4, 0)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'eq', seq: 1, total: 3 }, mkp(4, 4)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'eq', seq: 2, total: 3 }, mkp(2, 8)), { ok: true, done: true, bytes: cat(mkp(4, 0), mkp(4, 4), mkp(2, 8)) }) //4+4+2=10
            assert.deepStrictEqual(a.push({ id: 'over', seq: 0, total: 3 }, mkp(4, 0)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'over', seq: 1, total: 3 }, mkp(4, 4)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'over', seq: 2, total: 3 }, mkp(3, 8)), MTL) //4+4+3=11
            assert.strictEqual(a.has('over'), false)
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 7 列
        it('組裝中則數: 恰達maxPendingPerConn時再一則多片訊息之首片 → too many pending(不計違規、不入帳); 續收既有訊息、單片、完成、drop、逾時之後額度即釋出', function() {
            let { asm, timer, traces } = newAsm() //maxPendingPerConn 2
            let a = asm.open('A')
            //多片之非末片須恰為chunkBytes(4)位元組, 末片2位元組
            assert.deepStrictEqual(a.push({ id: 'm1', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'm2', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false }) //恰達上限
            assert.deepStrictEqual(a.push({ id: 'm3', seq: 0, total: 3 }, mkp(4)), TMP)
            assert.strictEqual(a.size(), 2)
            assert.strictEqual(a.bytes(), 8)
            assert.strictEqual(a.has('m3'), false)
            //續收既有訊息不受則數上限約束
            assert.deepStrictEqual(a.push({ id: 'm1', seq: 1, total: 3 }, mkp(4)), { ok: true, done: false })
            //單片不占額度
            assert.strictEqual(a.push({ id: 's1', seq: 0, total: 1 }, mkp(1)).done, true)
            assert.strictEqual(a.size(), 2)
            //完成者讓出額度
            assert.strictEqual(a.push({ id: 'm1', seq: 2, total: 3 }, mkp(2)).done, true)
            assert.deepStrictEqual(a.push({ id: 'm3', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false }) //被拒過之id自seq 0重新開始
            assert.deepStrictEqual(a.push({ id: 'm4', seq: 0, total: 3 }, mkp(4)), TMP)
            //drop讓出額度
            a.drop('m2')
            assert.deepStrictEqual(a.push({ id: 'm4', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'm5', seq: 0, total: 3 }, mkp(4)), TMP)
            //逾時讓出額度
            timer.advance(CFG.partialTtlMs)
            assert.strictEqual(a.size(), 0)
            assert.deepStrictEqual(a.push({ id: 'm5', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false })
            //每次被拒皆有一筆觀察通知(scope conn)
            assert.deepStrictEqual(traces.filter((e) => e.type === 'over-budget'), [
                { type: 'over-budget', scope: 'conn' }, { type: 'over-budget', scope: 'conn' }, { type: 'over-budget', scope: 'conn' }
            ])
            //上限為1: 恰1則可入
            let one = newAsm({ maxPendingPerConn: 1 })
            let b = one.asm.open('B')
            assert.deepStrictEqual(b.push({ id: 'x', seq: 0, total: 2 }, mkp(4)), { ok: true, done: false })
            assert.deepStrictEqual(b.push({ id: 'y', seq: 0, total: 2 }, mkp(4)), TMP)
        })

        //§7.3(7) 第 7 列
        it('組裝中位元組: 恰等於maxPendingBytesPerConn可收、多1位元組 → too many pending(不計違規), 被拒之訊息整則丟棄, 位元組計帳歸還', function() {
            let { asm, traces } = newAsm({ maxPendingBytesPerConn: 8, maxPendingBytesTotal: 1000, maxPendingPerConn: 10 })
            let a = asm.open('A')
            //非末片須恰為chunkBytes(4)位元組, 末片1～4位元組: 「多1位元組」只能由末片(1位元組)達成, 新訊息之首片(非末片)至少多4位元組
            assert.deepStrictEqual(a.push({ id: 'x', seq: 0, total: 2 }, mkp(4)), { ok: true, done: false }) //連線4
            assert.deepStrictEqual(a.push({ id: 'y', seq: 0, total: 4 }, mkp(4)), { ok: true, done: false }) //連線8, 恰等於上限
            assert.strictEqual(a.bytes(), 8)
            //x之末片1位元組多1位元組(9 > 8): 拒絕, x整則丟棄
            assert.deepStrictEqual(a.push({ id: 'x', seq: 1, total: 2 }, mkp(1)), TMP)
            assert.strictEqual(a.has('x'), false)
            assert.strictEqual(a.bytes(), 4)
            assert.strictEqual(asm.bytes(), 4)
            //y續收4位元組: 4+4=8 恰等於上限, 可收
            assert.deepStrictEqual(a.push({ id: 'y', seq: 1, total: 4 }, mkp(4, 4)), { ok: true, done: false })
            assert.strictEqual(a.bytes(), 8)
            //新訊息之首片4位元組(12 > 8): 拒絕
            assert.deepStrictEqual(a.push({ id: 'z', seq: 0, total: 2 }, mkp(4)), TMP)
            assert.strictEqual(a.size(), 1)
            assert.deepStrictEqual(traces.filter((e) => e.type === 'over-budget'), [{ type: 'over-budget', scope: 'conn' }, { type: 'over-budget', scope: 'conn' }])
        })

        //§7.3(7) 第 7 列
        //§7.3(7) 第 8 列
        it('全體組裝中位元組: 恰等於maxPendingBytesTotal可收、多1位元組 → server busy(不計違規), 被拒之訊息整則丟棄; 每連線之額度另計(連線未超限時回server busy而非too many pending)', function() {
            let { asm, traces } = newAsm({ maxPendingBytesTotal: 12, maxPendingBytesPerConn: 100, maxPendingPerConn: 10 })
            let a = asm.open('A')
            let b = asm.open('B')
            let c = asm.open('C')
            //非末片須恰為chunkBytes(4)位元組, 末片1～4位元組: 「多1位元組」由末片(1位元組)達成(z、w皆為2片之訊息)
            assert.deepStrictEqual(a.push({ id: 'x', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false }) //全體4
            assert.deepStrictEqual(a.push({ id: 'y', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false }) //8
            assert.deepStrictEqual(b.push({ id: 'z', seq: 0, total: 2 }, mkp(4)), { ok: true, done: false }) //12, 恰等於上限
            assert.strictEqual(asm.bytes(), 12)
            assert.deepStrictEqual(b.push({ id: 'z', seq: 1, total: 2 }, mkp(1)), { ok: false, code: 'server busy', violation: false }) //13 > 12
            assert.strictEqual(b.has('z'), false)
            assert.strictEqual(asm.bytes(), 8)
            //歸還後他連線可補到恰等於上限
            assert.deepStrictEqual(c.push({ id: 'w', seq: 0, total: 2 }, mkp(4)), { ok: true, done: false })
            assert.strictEqual(asm.bytes(), 12)
            assert.deepStrictEqual(c.push({ id: 'w', seq: 1, total: 2 }, mkp(1)), { ok: false, code: 'server busy', violation: false })
            assert.strictEqual(asm.bytes(), 8)
            assert.deepStrictEqual(traces.filter((e) => e.type === 'over-budget'), [{ type: 'over-budget', scope: 'total' }, { type: 'over-budget', scope: 'total' }])
        })

        //§7.3(7) 第 9 列
        it('已拒收訊息之後續片回原碼且非違規: message too large、too many pending、server busy、partial expired、protocol error(取消與違規)各碼', function() {
            //多片之非末片須恰為chunkBytes(4)位元組, 末片1位元組
            let kinds = [
                ['message too large', 9, () => {
                    let a = newAsm().asm.open('A')
                    assert.strictEqual(a.push({ id: 'k', seq: 0, total: 9 }, mkp(4)).code, 'message too large')
                    return a
                }],
                ['too many pending', 3, () => {
                    let a = newAsm({ maxPendingPerConn: 1 }).asm.open('A')
                    a.push({ id: 'f', seq: 0, total: 3 }, mkp(4))
                    assert.strictEqual(a.push({ id: 'k', seq: 0, total: 3 }, mkp(4)).code, 'too many pending')
                    return a
                }],
                ['server busy', 3, () => {
                    let a = newAsm({ maxPendingBytesTotal: 4, maxPendingBytesPerConn: 100 }).asm.open('A')
                    a.push({ id: 'f', seq: 0, total: 3 }, mkp(4))
                    assert.strictEqual(a.push({ id: 'k', seq: 0, total: 3 }, mkp(4)).code, 'server busy')
                    return a
                }],
                ['partial expired', 3, () => {
                    let h = newAsm()
                    let a = h.asm.open('A')
                    a.push({ id: 'k', seq: 0, total: 3 }, mkp(4))
                    h.timer.advance(CFG.partialTtlMs)
                    return a
                }],
                ['protocol error', 3, () => { //取消(drop)
                    let a = newAsm().asm.open('A')
                    a.push({ id: 'k', seq: 0, total: 3 }, mkp(4))
                    a.drop('k')
                    return a
                }],
                ['protocol error', 3, () => { //違規(跳號)
                    let a = newAsm().asm.open('A')
                    a.push({ id: 'k', seq: 0, total: 3 }, mkp(4))
                    assert.deepStrictEqual(a.push({ id: 'k', seq: 2, total: 3 }, mkp(1)), PE)
                    return a
                }]
            ]
            kinds.forEach(([code, total, setup], i) => {
                let a = setup()
                let size0 = a.size()
                let bytes0 = a.bytes()
                for (let seq of [1, total - 1]) {
                    assert.deepStrictEqual(a.push({ id: 'k', seq, total }, mkp(seq < total - 1 ? 4 : 1)), { ok: false, code, violation: false }, `案${i} ${code} seq=${seq}`)
                }
                //後續片不入帳(組裝中之則數與位元組不變)
                assert.strictEqual(a.size(), size0, `案${i}`)
                assert.strictEqual(a.bytes(), bytes0, `案${i}`)
                assert.strictEqual(a.has('k'), false, `案${i}`)
            })
        })

        //§7.3(7) 第 9 列
        it('已拒收訊息之後續片: 判定先於酬載檢查(酬載為空、過長、非二進位、null、已撤銷之Proxy、存取器拋錯者仍回原碼, violation:false); 無拒收記錄者同樣之酬載則為違規', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            let hostile = {}
            Object.defineProperty(hostile, 'byteLength', {
                get() {
                    throw new Error('byteLength-boom')
                }
            })
            let bads = [new Uint8Array(0), mkp(5), 'str', null, undefined, revokedProxy(), hostile, new ArrayBuffer(0)]
            bads.forEach((p, i) => {
                let id = 'z' + i
                assert.deepStrictEqual(a.push({ id, seq: 0, total: 9 }, mkp(1)), MTL)
                assert.deepStrictEqual(a.push({ id, seq: 1, total: 9 }, p), { ok: false, code: 'message too large', violation: false }, lab(p))
                //對照: 無拒收記錄之id, 同樣之酬載為違規
                assert.deepStrictEqual(a.push({ id: 'n' + i, seq: 0, total: 1 }, p), PE, lab(p))
            })
        })

        //§7.3(7) 第 9 列
        it('已拒收訊息之後續片之條件: seq須為安全整數且 > 0(0、負、小數、NaN、字串皆重新檢查)、total須與拒收記錄相同、seq < total', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            assert.deepStrictEqual(a.push({ id: 'k', seq: 0, total: 9 }, mkp(1)), MTL)
            //seq = 0: 視為新首片而重新檢查(total 9 仍超限 → 違規), 不回記錄之碼
            assert.deepStrictEqual(a.push({ id: 'k', seq: 0, total: 9 }, mkp(1)), MTL)
            //seq非安全整數或 ≤ 0: 皆不適用拒收記錄 → 違規
            for (let seq of [-1, -5, 1.5, NaN, Infinity, '1', null, undefined, true, 1n, Number.MAX_SAFE_INTEGER + 1]) {
                assert.strictEqual(a.push({ id: 'k', seq, total: 9 }, mkp(1)).violation, true, `seq=${lab(seq)}`)
            }
            //(上列之違規皆重記拒收記錄, 其碼隨當次之拒絕而變) 重新以total 9之首片取得message too large之記錄
            assert.deepStrictEqual(a.push({ id: 'k', seq: 0, total: 9 }, mkp(1)), MTL)
            //記錄在, 條件皆符: 不計違規
            assert.deepStrictEqual(a.push({ id: 'k', seq: 1, total: 9 }, mkp(1)), { ok: false, code: 'message too large', violation: false })
            assert.deepStrictEqual(a.push({ id: 'k', seq: 8, total: 9 }, mkp(1)), { ok: false, code: 'message too large', violation: false })
            //total不同(含小於、大於、型別不同)、seq ≥ total: 違規
            for (let [seq, total] of [[1, 8], [1, 10], [1, '9'], [1, null], [9, 9], [10, 9]]) {
                assert.strictEqual(a.push({ id: 'k', seq, total }, mkp(1)).violation, true, `seq=${seq} total=${lab(total)}`)
            }
        })

        //§7.3(7) 第 9 列
        it('拒收記錄之total不合(null、undefined、NaN、字串、0、負數、小數)記為null: 其後續片(同樣不合之total)照常檢查而計違規(含total為null之後續片)', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            let bads = [null, undefined, NaN, '3', 0, -1, 1.5, Infinity, true]
            bads.forEach((t, i) => {
                let id = 'b' + i
                assert.deepStrictEqual(a.push({ id, seq: 0, total: t }, mkp(1)), PE, `首片 total=${lab(t)}`)
                assert.deepStrictEqual(a.push({ id, seq: 1, total: t }, mkp(1)), PE, `後續片 total=${lab(t)}`)
            })
        })

        //§7.3(7) 第 9 列
        it('每筆拒收記錄至多承認16片(逐筆獨立計數): 第16片仍不計違規, 第17片起重新檢查而計違規', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            for (let id of ['x', 'y']) {
                assert.deepStrictEqual(a.push({ id, seq: 0, total: 9 }, mkp(1)), MTL)
            }
            let fol = (id) => a.push({ id, seq: 1, total: 9 }, mkp(1))
            for (let k = 0; k < 10; k++) {
                assert.strictEqual(fol('x').violation, false, `x第${k + 1}片`)
            }
            for (let k = 0; k < 16; k++) {
                assert.strictEqual(fol('y').violation, false, `y第${k + 1}片`)
            }
            for (let k = 10; k < 16; k++) {
                assert.strictEqual(fol('x').violation, false, `x第${k + 1}片`)
            }
            assert.strictEqual(fol('y').violation, true, 'y第17片')
            assert.strictEqual(fol('x').violation, true, 'x第17片')
        })

        //§7.3(7) 第 9 列
        it('每連線至多記64筆拒收: 重複拒收同一id使其成為最新(去最舊者為次舊之id, 不是被重記者)', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            for (let k = 0; k < 64; k++) {
                assert.strictEqual(a.push({ id: 'r' + k, seq: 0, total: 9 }, mkp(1)).violation, true)
            }
            //r0再次被拒 → 成為最新; r64加入後去最舊者應為r1
            assert.strictEqual(a.push({ id: 'r0', seq: 0, total: 9 }, mkp(1)).violation, true)
            assert.strictEqual(a.push({ id: 'r64', seq: 0, total: 9 }, mkp(1)).violation, true)
            //仍保留者(不改變記錄次序): r0、r2、r63、r64
            for (let id of ['r0', 'r2', 'r63', 'r64']) {
                assert.strictEqual(a.push({ id, seq: 1, total: 9 }, mkp(1)).violation, false, id)
            }
            //已去除者: r1(其後續片重新檢查, 計違規)
            assert.strictEqual(a.push({ id: 'r1', seq: 1, total: 9 }, mkp(1)).violation, true)
        })

        //§7.3(7) 第 9 列
        it('每連線之拒收記錄各自獨立: 他連線不繼承, 一方之64筆上限不擠掉另一方之記錄', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            let b = asm.open('B')
            assert.strictEqual(a.push({ id: 'keep', seq: 0, total: 9 }, mkp(1)).violation, true)
            for (let k = 0; k < 70; k++) {
                assert.strictEqual(b.push({ id: 'b' + k, seq: 0, total: 9 }, mkp(1)).violation, true)
            }
            assert.deepStrictEqual(a.push({ id: 'keep', seq: 1, total: 9 }, mkp(1)), { ok: false, code: 'message too large', violation: false })
            assert.strictEqual(b.push({ id: 'keep', seq: 1, total: 9 }, mkp(1)).violation, true)
        })

        //§7.3(7) 第 9 列
        it('同id之新首片(seq 0)通過檢查即刪其拒收記錄(多片、單片皆然); 組完後之遲到片因無記錄而計違規; 未通過之seq 0片不被當成後續片', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            //多片: 拒收(total 9) → 新首片(total 3)通過 → 依序組完
            assert.deepStrictEqual(a.push({ id: 'k', seq: 0, total: 9 }, mkp(1)), MTL)
            assert.deepStrictEqual(a.push({ id: 'k', seq: 0, total: 3 }, mkp(4, 0)), { ok: true, done: false }) //非末片須恰為chunkBytes(4)位元組
            assert.deepStrictEqual(a.push({ id: 'k', seq: 1, total: 3 }, mkp(4, 10)), { ok: true, done: false }) //組裝中之後續片依組裝檢查, 不回舊記錄之碼
            assert.deepStrictEqual(a.push({ id: 'k', seq: 2, total: 3 }, mkp(2, 20)), { ok: true, done: true, bytes: cat(mkp(4, 0), mkp(4, 10), mkp(2, 20)) })
            //記錄已刪: 以舊記錄之total 9送來之遲到片重新檢查而計違規(記錄若仍在會回舊碼、不計違規)
            assert.deepStrictEqual(a.push({ id: 'k', seq: 1, total: 9 }, mkp(1)), MTL)
            //單片: 同樣
            assert.deepStrictEqual(a.push({ id: 's', seq: 0, total: 9 }, mkp(1)), MTL)
            assert.strictEqual(a.push({ id: 's', seq: 0, total: 1 }, mkp(1)).done, true)
            assert.deepStrictEqual(a.push({ id: 's', seq: 1, total: 9 }, mkp(1)), MTL)
        })

        //§7.3(7) 第 9 列
        it('drop(id): 組裝中者以protocol error記一筆(其後續片回該碼且不計違規, total須相同), 並釋放位元組與計時器; 無此組裝項(未知、已完成)者不記', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            //多片之非末片須恰為chunkBytes(4)位元組, 末片1～4位元組
            a.push({ id: 'c', seq: 0, total: 3 }, mkp(4))
            assert.strictEqual(timer.pending(), 1)
            assert.strictEqual(a.bytes(), 4) //確已入帳(drop才有東西可釋放)
            a.drop('c')
            assert.strictEqual(a.size(), 0)
            assert.strictEqual(a.bytes(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
            assert.deepStrictEqual(a.push({ id: 'c', seq: 1, total: 3 }, mkp(4)), NV)
            assert.deepStrictEqual(a.push({ id: 'c', seq: 1, total: 4 }, mkp(4)), PE) //total不同 → 重新檢查
            //未知之id: 不記
            a.drop('never')
            assert.deepStrictEqual(a.push({ id: 'never', seq: 1, total: 3 }, mkp(4)), PE)
            //已完成者: 已無組裝項, drop不記
            a.push({ id: 'd', seq: 0, total: 2 }, mkp(4))
            assert.strictEqual(a.push({ id: 'd', seq: 1, total: 2 }, mkp(2)).done, true)
            a.drop('d')
            assert.deepStrictEqual(a.push({ id: 'd', seq: 1, total: 2 }, mkp(1)), PE)
        })

        //§7.3(7) 第 10 列
        it('單片合法 → { ok:true, done:true, bytes } 恰此三鍵; bytes為複本(改原緩衝不影響、不共用ArrayBuffer); 視圖(byteOffset ≠ 0)只複製視圖範圍; 單片不進入組裝中、不起計時器', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            let src = mkp(4, 20)
            let r = a.push({ id: 's', seq: 0, total: 1 }, src)
            assert.deepStrictEqual(Object.keys(r).sort(), ['bytes', 'done', 'ok'])
            assert.strictEqual(r.ok, true)
            assert.strictEqual(r.done, true)
            assert.deepStrictEqual(r.bytes, mkp(4, 20))
            assert.notStrictEqual(r.bytes.buffer, src.buffer)
            assert.strictEqual(r.bytes.buffer.byteLength, 4)
            src[0] = 255
            assert.strictEqual(r.bytes[0], mkp(4, 20)[0])
            r.bytes[1] = 254
            assert.strictEqual(src[1], mkp(4, 20)[1])
            //ArrayBuffer酬載亦複製
            let ab = mkp(3, 70).buffer
            let r2 = a.push({ id: 's2', seq: 0, total: 1 }, ab)
            new Uint8Array(ab)[0] = 200
            assert.deepStrictEqual(r2.bytes, mkp(3, 70))
            //視圖: 只複製視圖範圍
            let big = mkp(12, 3)
            let v = a.push({ id: 'v', seq: 0, total: 1 }, new Uint8Array(big.buffer, 5, 3))
            assert.deepStrictEqual(v.bytes, big.slice(5, 8))
            assert.strictEqual(v.bytes.buffer.byteLength, 3)
            //單片不進入組裝中
            assert.strictEqual(a.size(), 0)
            assert.strictEqual(a.bytes(), 0)
            assert.strictEqual(a.has('s'), false)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 11 列
        it('多片中途 → { ok:true, done:false } 恰此二鍵(不交出位元組); 該項進入組裝中且位元組入帳; 只於首片起一個計時器(時長partialTtlMs), 後續片不再起', function() {
            let rec = recTimer()
            let asm = createAssembler({ ...CFG, timer: rec })
            let a = asm.open('A')
            let r = a.push({ id: 'm', seq: 0, total: 4 }, mkp(4))
            assert.deepStrictEqual(r, { ok: true, done: false })
            assert.deepStrictEqual(Object.keys(r).sort(), ['done', 'ok'])
            assert.deepStrictEqual(rec.sets, [CFG.partialTtlMs])
            assert.deepStrictEqual(a.push({ id: 'm', seq: 1, total: 4 }, mkp(4, 1)), { ok: true, done: false }) //非末片須恰為chunkBytes(4)位元組
            assert.deepStrictEqual(a.push({ id: 'm', seq: 2, total: 4 }, mkp(4, 2)), { ok: true, done: false })
            assert.deepStrictEqual(rec.sets, [CFG.partialTtlMs])
            assert.strictEqual(rec.pending(), 1)
            assert.strictEqual(a.has('m'), true)
            assert.strictEqual(a.size(), 1)
            assert.strictEqual(a.bytes(), 12)
            assert.strictEqual(asm.size(), 1)
            assert.strictEqual(asm.bytes(), 12)
            //他則訊息之首片各起自己之計時器(連線12 + 4 = 16, 恰等於maxPendingBytesPerConn)
            a.push({ id: 'n', seq: 0, total: 2 }, mkp(4))
            assert.deepStrictEqual(rec.sets, [CFG.partialTtlMs, CFG.partialTtlMs])
            assert.strictEqual(rec.pending(), 2)
        })

        //§7.3(7) 第 12 列
        it('末片 → { ok:true, done:true, bytes } 恰此三鍵: bytes為各片依序串接(片長不一、內容逐筆相異)之複本; 該項移除(has、size、bytes、計時器歸零); 同id可再送一則新訊息', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            let pieces = [mkp(4, 0), mkp(4, 40), mkp(4, 80), mkp(1, 120)] //非末片須恰為chunkBytes(4)位元組, 末片1位元組(片長仍不一)
            let want = cat(...pieces)
            for (let i = 0; i < 3; i++) {
                assert.deepStrictEqual(a.push({ id: 'f', seq: i, total: 4 }, pieces[i]), { ok: true, done: false })
            }
            pieces.forEach((p) => p.fill(0)) //已收之片段為複本: 改原緩衝不影響組出者
            let last = pieces[3]
            last.set(mkp(1, 120)) //末片以原內容送入
            let r = a.push({ id: 'f', seq: 3, total: 4 }, last)
            assert.deepStrictEqual(Object.keys(r).sort(), ['bytes', 'done', 'ok'])
            assert.deepStrictEqual(r, { ok: true, done: true, bytes: want })
            assert.strictEqual(r.bytes.length, 13)
            assert.strictEqual(a.has('f'), false)
            assert.strictEqual(a.size(), 0)
            assert.strictEqual(a.bytes(), 0)
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
            //同id再送一則新訊息: 內容不混入前一則
            assert.deepStrictEqual(a.push({ id: 'f', seq: 0, total: 2 }, mkp(4, 5)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'f', seq: 1, total: 2 }, mkp(1, 9)), { ok: true, done: true, bytes: cat(mkp(4, 5), mkp(1, 9)) })
        })

        //§7.3(7) 第 13 列
        it('逾時丟棄: onExpire收到(connKey原值, id)恰一次且呼叫時該項已移除; 自首片起算不因後續片重置; 各則各自計時; 逾時後計時器清空、位元組歸還', function() {
            let timer = createFakeTimer()
            let calls = []
            let keyA = { name: 'conn-A' }
            let a = null
            let asm = createAssembler({
                ...CFG,
                timer,
                onExpire: (k, id) => calls.push({ k, id, has: a.has(id), size: asm.size(), bytes: asm.bytes() })
            })
            a = asm.open(keyA)
            let b = asm.open(7)
            a.push({ id: 'x', seq: 0, total: 3 }, mkp(4)) //t=0(非末片須恰為chunkBytes(4)位元組)
            timer.advance(900)
            assert.deepStrictEqual(a.push({ id: 'x', seq: 1, total: 3 }, mkp(4)), { ok: true, done: false }) //t=900之後續片不重置計時
            b.push({ id: 'y', seq: 0, total: 3 }, mkp(4)) //t=900, 到期於1900
            timer.advance(99) //t=999
            assert.strictEqual(a.has('x'), true)
            assert.deepStrictEqual(calls, [])
            timer.advance(1) //t=1000: x到期
            assert.strictEqual(calls.length, 1)
            assert.strictEqual(calls[0].k, keyA) //connKey原值(同一個物件)
            assert.strictEqual(calls[0].id, 'x')
            assert.strictEqual(calls[0].has, false) //呼叫時已移除
            assert.strictEqual(calls[0].size, 1) //僅餘y
            assert.strictEqual(calls[0].bytes, 4)
            assert.strictEqual(b.has('y'), true)
            assert.strictEqual(asm.bytes(), 4)
            timer.advance(899) //t=1899
            assert.strictEqual(calls.length, 1)
            timer.advance(1) //t=1900: y到期
            assert.deepStrictEqual(calls.map((c) => [c.k, c.id]), [[keyA, 'x'], [7, 'y']])
            assert.strictEqual(timer.pending(), 0)
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            timer.advance(100000)
            assert.strictEqual(calls.length, 2) //不重複呼叫
        })

        //§7.3(7) 第 13 列
        it('逾時丟棄後記為已拒收(partial expired): 其後之後續片回partial expired且不計違規; trace partial-expired之欄位恰為 { id }', function() {
            let { asm, timer, traces, expired } = newAsm()
            let a = asm.open('A')
            a.push({ id: 'p', seq: 0, total: 3 }, mkp(4)) //非末片須恰為chunkBytes(4)位元組
            a.push({ id: 'q', seq: 0, total: 3 }, mkp(4))
            timer.advance(CFG.partialTtlMs)
            assert.deepStrictEqual(expired, [['A', 'p'], ['A', 'q']])
            assert.deepStrictEqual(traces.filter((e) => e.type === 'partial-expired'), [{ type: 'partial-expired', id: 'p' }, { type: 'partial-expired', id: 'q' }])
            for (let id of ['p', 'q']) {
                assert.deepStrictEqual(a.push({ id, seq: 1, total: 3 }, mkp(4)), { ok: false, code: 'partial expired', violation: false })
                assert.deepStrictEqual(a.push({ id, seq: 1, total: 4 }, mkp(4)), PE) //total不同: 重新檢查
            }
            //逾時後同id自seq 0重新開始, 另起計時器且可組完
            assert.deepStrictEqual(a.push({ id: 'p', seq: 0, total: 2 }, mkp(4, 5)), { ok: true, done: false })
            assert.strictEqual(timer.pending(), 1)
            assert.strictEqual(a.push({ id: 'p', seq: 1, total: 2 }, mkp(1, 6)).done, true)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 13 列
        it('partialTtlMs: 計時器毫秒數為設定值(1與2147483647亦可); 單片訊息不起計時器; 被拒之首片、完成、drop、clear皆清其計時器', function() {
            for (let ms of [1, 1000, 2147483647]) {
                let rec = recTimer()
                let asm = createAssembler({ ...CFG, partialTtlMs: ms, timer: rec })
                let a = asm.open('A')
                a.push({ id: 's', seq: 0, total: 1 }, mkp(1))
                assert.deepStrictEqual(rec.sets, [], `ms=${ms} 單片不起計時器`)
                //多片之非末片須恰為chunkBytes(4)位元組, 末片1位元組
                a.push({ id: 'm', seq: 0, total: 2 }, mkp(4))
                assert.deepStrictEqual(rec.sets, [ms])
                assert.strictEqual(rec.pending(), 1)
                a.push({ id: 'm', seq: 1, total: 2 }, mkp(1))
                assert.strictEqual(rec.pending(), 0, '完成後清除')
                a.push({ id: 'd', seq: 0, total: 2 }, mkp(4))
                a.drop('d')
                assert.strictEqual(rec.pending(), 0, 'drop後清除')
                a.push({ id: 'e', seq: 0, total: 3 }, mkp(4))
                a.push({ id: 'e', seq: 2, total: 3 }, mkp(1)) //違規丟棄
                assert.strictEqual(rec.pending(), 0, '違規丟棄後清除')
                a.push({ id: 'c1', seq: 0, total: 2 }, mkp(4))
                a.push({ id: 'c2', seq: 0, total: 2 }, mkp(4))
                assert.strictEqual(rec.pending(), 2)
                a.clear()
                assert.strictEqual(rec.pending(), 0, 'clear後清除')
            }
        })

        //§7.3(7) 第 13 列
        it('onExpire拋錯(各種拋出值)被隔離: 逾時處理照常完成(丟棄、記拒收、trace), 不影響其他訊息之逾時; onExpire非函數視為未給', function() {
            for (let v of [new Error('boom'), 'str', 0, null, undefined]) {
                let timer = createFakeTimer()
                let traces = []
                let n = 0
                let asm = createAssembler({
                    ...CFG,
                    timer,
                    trace: (type, info) => traces.push({ type, ...info }),
                    onExpire: () => {
                        n += 1
                        throw v
                    }
                })
                let a = asm.open('A')
                a.push({ id: 'x', seq: 0, total: 3 }, mkp(4)) //非末片須恰為chunkBytes(4)位元組
                a.push({ id: 'y', seq: 0, total: 3 }, mkp(4))
                timer.advance(CFG.partialTtlMs) //拋錯不得外洩至計時器之呼叫端
                assert.strictEqual(n, 2, lab(v))
                assert.strictEqual(asm.size(), 0, lab(v))
                assert.deepStrictEqual(traces, [{ type: 'partial-expired', id: 'x' }, { type: 'partial-expired', id: 'y' }], lab(v))
                assert.deepStrictEqual(a.push({ id: 'x', seq: 1, total: 3 }, mkp(4)), { ok: false, code: 'partial expired', violation: false }, lab(v))
                assert.strictEqual(timer.pending(), 0)
            }
            for (let v of ['x', {}, 5, null, true]) {
                let timer = createFakeTimer()
                let asm = createAssembler({ ...CFG, timer, onExpire: v })
                let a = asm.open('A')
                a.push({ id: 'x', seq: 0, total: 3 }, mkp(4))
                timer.advance(CFG.partialTtlMs)
                assert.strictEqual(asm.size(), 0, lab(v))
                assert.deepStrictEqual(a.push({ id: 'x', seq: 1, total: 3 }, mkp(4)), { ok: false, code: 'partial expired', violation: false }, lab(v))
            }
        })

        //§7.3(7) 第 13 列
        it('onExpire回傳rejected promise(Promise.reject、async拋錯、thenable、then拋錯)被隔離: 無unhandled rejection, 逾時處理照常', async function() {
            let thenableRej = {
                then(onF, onR) {
                    onR(new Error('r3'))
                }
            }
            let thenThrows = {
                then() {
                    throw new Error('r4')
                }
            }
            let makers = [
                () => Promise.reject(new Error('r1')),
                async() => {
                    throw new Error('r2')
                },
                () => thenableRej,
                () => thenThrows,
                () => new Promise(() => {}), //永不落定
            ]
            let got = await collectUnhandled(async() => {
                for (let mkRet of makers) {
                    let timer = createFakeTimer()
                    let n = 0
                    let asm = createAssembler({
                        ...CFG,
                        timer,
                        onExpire: () => {
                            n += 1
                            return mkRet()
                        }
                    })
                    let a = asm.open('A')
                    a.push({ id: 'x', seq: 0, total: 3 }, mkp(4)) //非末片須恰為chunkBytes(4)位元組
                    timer.advance(CFG.partialTtlMs)
                    assert.strictEqual(n, 1)
                    assert.strictEqual(asm.size(), 0)
                    assert.deepStrictEqual(a.push({ id: 'x', seq: 1, total: 3 }, mkp(4)), { ok: false, code: 'partial expired', violation: false })
                }
            })
            assert.deepStrictEqual(got, [])
        })

        //§7.3(7) 第 14 列
        it('clear之後再push一律 { ok:false, code:protocol error, violation:false }(合法與畸形輸入皆然、不計違規、不入帳、不起計時器); 重複clear、clear後drop無妨', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            assert.strictEqual(a.push({ id: 'p', seq: 0, total: 3 }, mkp(4)).ok, true) //非末片須恰為chunkBytes(4)位元組; 先確認確已入帳(clear才有東西可清)
            assert.strictEqual(asm.bytes(), 4)
            assert.strictEqual(timer.pending(), 1)
            a.clear()
            let feeds = [
                [{ id: 'q', seq: 0, total: 1 }, mkp(2)], //單片
                [{ id: 'q', seq: 0, total: 3 }, mkp(4)], //多片首片(合法)
                [{ id: 'p', seq: 1, total: 3 }, mkp(4)], //清掉之訊息之後續片(合法)
                [null, mkp(1)],
                [{ id: 'a|b', seq: 0, total: 1 }, mkp(1)],
                [{ id: 'q', seq: 0, total: 1 }, 'x'],
                [{ id: 'q', seq: 0, total: 99 }, mkp(1)],
                [revokedProxy(), revokedProxy()],
            ]
            feeds.forEach(([meta, payload], i) => {
                assert.deepStrictEqual(a.push(meta, payload), NV, `第${i}筆`)
            })
            assert.strictEqual(a.size(), 0)
            assert.strictEqual(a.bytes(), 0)
            assert.strictEqual(a.has('p'), false)
            assert.strictEqual(a.has('q'), false)
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
            a.clear()
            a.clear()
            a.drop('p')
            assert.strictEqual(asm.connCount(), 0)
            assert.deepStrictEqual(a.push({ id: 'q', seq: 0, total: 1 }, mkp(2)), NV)
        })

        //§7.3(7) 第 14 列
        it('已關閉連線之asm.open再用: 得到新的連線槽並可正常組裝(不承接舊槽之組裝項、拒收記錄與關閉狀態), 舊槽仍被拒絕; connCount隨之增減', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            a.push({ id: 'p', seq: 0, total: 9 }, mkp(1)) //拒收記錄(舊槽)
            a.push({ id: 'q', seq: 0, total: 3 }, mkp(4)) //組裝項(舊槽; 非末片須恰為chunkBytes(4)位元組)
            assert.strictEqual(a.has('q'), true)
            assert.strictEqual(asm.connCount(), 1)
            a.clear()
            assert.strictEqual(asm.connCount(), 0)
            let b = asm.open('A') //同一個connKey
            assert.strictEqual(asm.connCount(), 1)
            assert.notStrictEqual(b, a)
            //新槽乾淨
            assert.strictEqual(b.has('q'), false)
            assert.strictEqual(b.size(), 0)
            assert.deepStrictEqual(b.push({ id: 'q', seq: 1, total: 3 }, mkp(4)), PE) //舊槽之組裝項不延續
            assert.deepStrictEqual(b.push({ id: 'p', seq: 1, total: 9 }, mkp(1)), MTL) //舊槽之拒收記錄不延續(重新檢查而計違規)
            //新槽可完整組裝
            assert.deepStrictEqual(b.push({ id: 'r', seq: 0, total: 2 }, mkp(4, 1)), { ok: true, done: false })
            assert.strictEqual(asm.bytes(), 4)
            assert.deepStrictEqual(b.push({ id: 'r', seq: 1, total: 2 }, mkp(2, 2)), { ok: true, done: true, bytes: cat(mkp(4, 1), mkp(2, 2)) })
            //舊槽仍關閉
            assert.deepStrictEqual(a.push({ id: 'r2', seq: 0, total: 1 }, mkp(1)), NV)
            assert.strictEqual(asm.size(), 0)
            //新槽自己clear後再open亦然
            b.clear()
            assert.strictEqual(asm.connCount(), 0)
            let c = asm.open('A')
            assert.strictEqual(c.push({ id: 's', seq: 0, total: 1 }, mkp(1)).done, true)
            assert.strictEqual(asm.connCount(), 1)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 15 列
        it('meta之id/seq/total為拋錯之getter、get陷阱拋錯之Proxy、已撤銷之Proxy → { ok:false, code:protocol error, violation:true }, push永不拋出、不入帳', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            let thrower = (key) => {
                let m = { id: 'g', seq: 0, total: 1 }
                Object.defineProperty(m, key, {
                    enumerable: true,
                    get() {
                        throw new Error(`${key}-getter`)
                    }
                })
                return m
            }
            let allThrow = {}
            for (let key of ['id', 'seq', 'total']) {
                Object.defineProperty(allThrow, key, {
                    enumerable: true,
                    get() {
                        throw new Error(`${key}-getter`)
                    }
                })
            }
            let trap = new Proxy({ id: 'g', seq: 0, total: 1 }, {
                get() {
                    throw new Error('trap')
                }
            })
            let metas = [thrower('id'), thrower('seq'), thrower('total'), allThrow, trap, revokedProxy({ id: 'g', seq: 0, total: 1 })]
            metas.forEach((m, i) => {
                let r = null
                assert.doesNotThrow(() => {
                    r = a.push(m, mkp(1))
                }, `第${i}種meta: push不得拋出`)
                assert.deepStrictEqual(r, PE, `第${i}種meta`)
            })
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
            //id讀得到而seq讀取拋錯之片, 遇同id組裝中之訊息: 與其他違規相同, 該則整則丟棄(含計時器與位元組)
            assert.deepStrictEqual(a.push({ id: 'g', seq: 0, total: 3 }, mkp(4)), { ok: true, done: false }) //非末片須恰為chunkBytes(4)位元組
            assert.strictEqual(timer.pending(), 1)
            assert.strictEqual(a.bytes(), 4) //確已入帳(其後之丟棄才有位元組可歸還)
            assert.deepStrictEqual(a.push(thrower('seq'), mkp(1)), PE)
            assert.strictEqual(a.has('g'), false)
            assert.strictEqual(a.bytes(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 15 列
        it('push只讀meta之id、seq、total各一次(取快照): 存取器之回傳值於讀取後改變或再讀即拋錯, 結果亦不受影響', function() {
            let { asm } = newAsm()
            let a = asm.open('A')
            let mkMeta = (vals) => {
                let reads = { id: 0, seq: 0, total: 0 }
                let m = {}
                for (let key of ['id', 'seq', 'total']) {
                    Object.defineProperty(m, key, {
                        enumerable: true,
                        get() {
                            reads[key] += 1
                            if (reads[key] > 1) {
                                throw new Error(`${key}-read-twice`)
                            }
                            return vals[key]
                        }
                    })
                }
                return { m, reads }
            }
            //合法之單片
            let ok = mkMeta({ id: 'snap', seq: 0, total: 1 })
            assert.deepStrictEqual(a.push(ok.m, mkp(2)), { ok: true, done: true, bytes: mkp(2) })
            assert.deepStrictEqual(ok.reads, { id: 1, seq: 1, total: 1 })
            //被拒(total超限)
            let big = mkMeta({ id: 'snap2', seq: 0, total: 99 })
            assert.deepStrictEqual(a.push(big.m, mkp(2)), MTL)
            assert.deepStrictEqual(big.reads, { id: 1, seq: 1, total: 1 })
            //被拒(seq非0之首片): 拒收記錄之total亦取自快照
            let late = mkMeta({ id: 'snap3', seq: 2, total: 3 })
            assert.deepStrictEqual(a.push(late.m, mkp(2)), PE)
            assert.deepStrictEqual(late.reads, { id: 1, seq: 1, total: 1 })
        })

        //§7.3(7) 第 15 列
        it('酬載判型時拋錯(已撤銷之Proxy、byteLength或toStringTag存取器拋錯之物件、get陷阱拋錯之Proxy) → protocol error(違規), push永不拋出; 搭配畸形meta之組合亦不拋出', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            let byteLen = {}
            Object.defineProperty(byteLen, 'byteLength', {
                get() {
                    throw new Error('byteLength-boom')
                }
            })
            let tag = {}
            Object.defineProperty(tag, Symbol.toStringTag, {
                get() {
                    throw new Error('tag-boom')
                }
            })
            let trapU8 = new Proxy(new Uint8Array(2), {
                get() {
                    throw new Error('trap')
                },
                getPrototypeOf() {
                    throw new Error('trap-proto')
                }
            })
            let payloads = [revokedProxy(new Uint8Array(2)), revokedProxy(new ArrayBuffer(2)), byteLen, tag, trapU8]
            let throwMeta = {}
            Object.defineProperty(throwMeta, 'id', {
                get() {
                    throw new Error('id-getter')
                }
            })
            payloads.forEach((p, i) => {
                let r = null
                assert.doesNotThrow(() => {
                    r = a.push({ id: 'h' + i, seq: 0, total: 1 }, p)
                }, `第${i}種酬載: 單片`)
                assert.deepStrictEqual(r, PE, `第${i}種酬載: 單片`)
                assert.doesNotThrow(() => {
                    r = a.push({ id: 'k' + i, seq: 0, total: 3 }, p)
                }, `第${i}種酬載: 多片首片`)
                assert.deepStrictEqual(r, PE, `第${i}種酬載: 多片首片`)
                assert.doesNotThrow(() => {
                    r = a.push(throwMeta, p)
                }, `第${i}種酬載: 搭配畸形meta`)
                assert.deepStrictEqual(r, PE, `第${i}種酬載: 搭配畸形meta`)
            })
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 15 列
        it('酬載為length存取器拋錯之Uint8Array(型別為Uint8Array、讀長度時拋錯) → protocol error(違規), push永不拋出', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            let u = new Uint8Array(3)
            Object.defineProperty(u, 'length', {
                get() {
                    throw new Error('length-boom')
                }
            })
            let r = null
            assert.doesNotThrow(() => {
                r = a.push({ id: 'u', seq: 0, total: 1 }, u)
            }, 'push不得拋出(酬載之讀取拋錯視為畸形)')
            assert.deepStrictEqual(r, PE)
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(timer.pending(), 0)
        })

        //§7.3(7) 第 7 列
        //§7.3(7) 第 9 列
        //§7.3(7) 第 11 列
        //§7.3(7) 第 12 列
        it('跨連線隔離: 兩連線同名id各自組裝互不混雜; 一方之違規丟棄、拒收記錄、clear不影響另一方; 每連線上限各自計; asm.size/bytes/connCount為各連線之總和', function() {
            let { asm, timer } = newAsm()
            let a = asm.open('A')
            let b = asm.open('B')
            assert.strictEqual(asm.connCount(), 2)
            //多片之非末片須恰為chunkBytes(4)位元組, 末片1～4位元組
            assert.deepStrictEqual(a.push({ id: 'x', seq: 0, total: 3 }, mkp(4, 0)), { ok: true, done: false })
            assert.deepStrictEqual(b.push({ id: 'x', seq: 0, total: 2 }, mkp(4, 100)), { ok: true, done: false }) //total與A之x不同亦互不檢查
            assert.strictEqual(asm.size(), 2)
            assert.strictEqual(asm.bytes(), 8)
            assert.deepStrictEqual(a.push({ id: 'x', seq: 1, total: 3 }, mkp(4, 10)), { ok: true, done: false })
            //B完成其x: 內容只含B之片段
            let rb = b.push({ id: 'x', seq: 1, total: 2 }, mkp(1, 120))
            assert.deepStrictEqual(rb, { ok: true, done: true, bytes: cat(mkp(4, 100), mkp(1, 120)) })
            assert.strictEqual(a.has('x'), true)
            assert.strictEqual(b.has('x'), false)
            //B再開一則x; A之x因重複片被違規丟棄, 不影響B之x
            assert.deepStrictEqual(b.push({ id: 'x', seq: 0, total: 2 }, mkp(4, 7)), { ok: true, done: false })
            assert.deepStrictEqual(a.push({ id: 'x', seq: 1, total: 3 }, mkp(4)), PE)
            assert.strictEqual(a.has('x'), false)
            assert.strictEqual(b.has('x'), true)
            //A之拒收記錄不使B之x之後續片被誤判: B之x繼續組裝
            assert.deepStrictEqual(a.push({ id: 'x', seq: 2, total: 3 }, mkp(1)), NV) //A之拒收記錄: 後續片不計違規
            assert.deepStrictEqual(b.push({ id: 'x', seq: 1, total: 2 }, mkp(1, 9)), { ok: true, done: true, bytes: cat(mkp(4, 7), mkp(1, 9)) })
            //每連線上限各自計(maxPendingPerConn 2)
            for (let id of ['m1', 'm2']) {
                assert.strictEqual(a.push({ id, seq: 0, total: 3 }, mkp(4)).ok, true)
            }
            assert.deepStrictEqual(a.push({ id: 'm3', seq: 0, total: 3 }, mkp(4)), TMP)
            for (let id of ['m1', 'm2']) {
                assert.strictEqual(b.push({ id, seq: 0, total: 3 }, mkp(4)).ok, true) //B不受A之額度影響
            }
            assert.strictEqual(asm.size(), 4)
            assert.strictEqual(asm.bytes(), 16)
            //A clear: 只清A; B之項、位元組與計時器仍在
            a.clear()
            assert.strictEqual(asm.connCount(), 1)
            assert.strictEqual(asm.size(), 2)
            assert.strictEqual(asm.bytes(), 8)
            assert.strictEqual(b.size(), 2)
            assert.strictEqual(timer.pending(), 2)
            assert.deepStrictEqual(b.push({ id: 'm1', seq: 1, total: 3 }, mkp(4, 1)), { ok: true, done: false })
            b.clear()
            assert.strictEqual(asm.connCount(), 0)
            assert.strictEqual(asm.size(), 0)
            assert.strictEqual(asm.bytes(), 0)
            assert.strictEqual(timer.pending(), 0)
        })

        it('createAssembler(opt): opt非一般物件 → 同步throw invalid opt: must be a readable object', function() {
            let ok = { ...CFG }
            class Opt {
                constructor() {
                    Object.assign(this, ok)
                }
            }
            for (let v of [null, undefined, 'x', 5, true, [], [ok], () => 1, new Map(), new Opt(), revokedProxy({ ...ok })]) {
                assert.throws(() => createAssembler(v), (e) => e instanceof Error && e.message === 'invalid opt: must be a readable object', lab(v))
            }
            assert.throws(() => createAssembler(), { message: 'invalid opt: must be a readable object' })
        })

        it('createAssembler(opt): chunkBytes、maxMessageBytes、maxPendingPerConn、maxPendingBytesPerConn非正安全整數 → 同步throw invalid opt.<鍵>: must be a positive integer; 1與最大安全整數為有效', function() {
            let bad = [undefined, null, 0, -1, -4, 1.5, NaN, Infinity, -Infinity, '4', '', true, 4n, [4], {}, Number.MAX_SAFE_INTEGER + 1]
            for (let k of ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn']) {
                for (let v of bad) {
                    assert.throws(() => createAssembler({ ...CFG, [k]: v }), (e) => e instanceof Error && e.message === `invalid opt.${k}: must be a positive integer`, `${k}=${lab(v)}`)
                }
                for (let v of [1, Number.MAX_SAFE_INTEGER]) {
                    assert.doesNotThrow(() => createAssembler({ ...CFG, [k]: v }), `${k}=${v}`)
                }
            }
        })

        it('createAssembler(opt): partialTtlMs非1～2147483647之整數(0、負、小數、NaN、字串、2147483648)→ 同步throw invalid opt.partialTtlMs; 1與2147483647為有效', function() {
            let bad = [undefined, null, 0, -1, 1.5, NaN, Infinity, '1000', '', true, [1000], {}, 2147483648, 4294967296, Number.MAX_SAFE_INTEGER + 1]
            for (let v of bad) {
                assert.throws(() => createAssembler({ ...CFG, partialTtlMs: v }), (e) => e instanceof Error && e.message.startsWith('invalid opt.partialTtlMs: '), lab(v))
            }
            for (let v of [1, 2147483647]) {
                assert.doesNotThrow(() => createAssembler({ ...CFG, partialTtlMs: v }), `partialTtlMs=${v}`)
            }
        })

        it('createAssembler(opt): 必要鍵之存取器拋錯 → 視為不合而throw invalid opt.<鍵>(不外洩存取器之錯誤); 選配鍵之存取器拋錯 → 視為未給', function() {
            for (let k of ['chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'partialTtlMs']) {
                let o = { ...CFG }
                Object.defineProperty(o, k, {
                    enumerable: true,
                    get() {
                        throw new Error('getter-boom')
                    }
                })
                assert.throws(() => createAssembler(o), (e) => e instanceof Error && e.message.startsWith(`invalid opt.${k}: `), k)
            }
            withGlobalTimer((ft) => {
                let o = { ...CFG }
                for (let k of ['maxPendingBytesTotal', 'timer', 'onExpire', 'trace']) {
                    Object.defineProperty(o, k, {
                        enumerable: true,
                        get() {
                            throw new Error('getter-boom')
                        }
                    })
                }
                let asm = createAssembler(o)
                let a = asm.open('A')
                assert.deepStrictEqual(a.push({ id: 'x', seq: 0, total: 2 }, mkp(4)), { ok: true, done: false }) //非末片須恰為chunkBytes(4)位元組
                assert.strictEqual(ft.pending(), 1) //timer讀不到 → 全域計時器
                ft.advance(CFG.partialTtlMs)
                assert.strictEqual(asm.size(), 0) //onExpire、trace讀不到 → 未給, 逾時處理仍完成
            })
        })

        it('createAssembler(opt): maxPendingBytesTotal未給或無效(0、負、小數、NaN、字串、null、Infinity) → 視為不限; 有效值為全體上限', function() {
            let cfg = { maxPendingPerConn: 10, maxPendingBytesPerConn: 1000 }
            for (let v of [undefined, null, 0, -1, -24, 1.5, NaN, Infinity, '24', '', true, [24], {}, Number.MAX_SAFE_INTEGER + 1]) {
                let { asm } = newAsm({ ...cfg, maxPendingBytesTotal: v })
                for (let k = 0; k < 10; k++) { //10連線 × 4位元組 = 40 > CFG原本之24
                    let r = asm.open('C' + k).push({ id: 'm', seq: 0, total: 2 }, mkp(4))
                    assert.deepStrictEqual(r, { ok: true, done: false }, `maxPendingBytesTotal=${lab(v)} 第${k}連線`)
                }
                assert.strictEqual(asm.bytes(), 40, lab(v))
            }
            //有效值(含1與最大安全整數)為全體上限: 恰等於可收, 多1位元組即server busy
            //(chunkBytes 4: 非末片須恰4位元組, 新訊息之首片至少多4位元組; 「多1位元組」由末片(1位元組)達成)
            let { asm } = newAsm({ ...cfg, maxPendingBytesTotal: 8 })
            let ca = asm.open('A')
            assert.strictEqual(ca.push({ id: 'm', seq: 0, total: 2 }, mkp(4)).ok, true)
            assert.strictEqual(asm.open('B').push({ id: 'm', seq: 0, total: 2 }, mkp(4)).ok, true)
            assert.deepStrictEqual(asm.open('C').push({ id: 'm', seq: 0, total: 2 }, mkp(4)), { ok: false, code: 'server busy', violation: false }) //8 + 4 > 8
            assert.deepStrictEqual(ca.push({ id: 'm', seq: 1, total: 2 }, mkp(1)), { ok: false, code: 'server busy', violation: false }) //A之末片: 8 + 1 > 8(多1位元組)
            //chunkBytes 1(此時非末片恰1位元組): 上限1恰等於可收, 多1位元組即server busy
            let one = newAsm({ ...cfg, chunkBytes: 1, maxPendingBytesTotal: 1 })
            assert.strictEqual(one.asm.open('A').push({ id: 'm', seq: 0, total: 2 }, mkp(1)).ok, true)
            assert.strictEqual(one.asm.open('B').push({ id: 'm', seq: 0, total: 2 }, mkp(1)).code, 'server busy')
            let mx = newAsm({ ...cfg, maxPendingBytesTotal: Number.MAX_SAFE_INTEGER })
            assert.strictEqual(mx.asm.open('A').push({ id: 'm', seq: 0, total: 2 }, mkp(4)).ok, true)
        })

        it('createAssembler(opt): timer未給或無效 → 用全域計時器; 有效之timer只用它', function() {
            let bad = [undefined, null, 'x', 5, {}, { setTimeout: () => 1 }, { clearTimeout: () => 1 }, { setTimeout: 'a', clearTimeout: 'b' }, Object.assign(() => 1, { setTimeout: () => 1, clearTimeout: () => 1 }), revokedProxy()]
            for (let t of bad) {
                withGlobalTimer((ft) => {
                    let asm = createAssembler({ ...CFG, timer: t })
                    let a = asm.open('A')
                    a.push({ id: 'g', seq: 0, total: 2 }, mkp(4)) //非末片須恰為chunkBytes(4)位元組
                    assert.strictEqual(ft.pending(), 1, `timer=${lab(t)}`)
                    ft.advance(CFG.partialTtlMs - 1)
                    assert.strictEqual(a.size(), 1)
                    ft.advance(1)
                    assert.strictEqual(a.size(), 0)
                    a.push({ id: 'h', seq: 0, total: 2 }, mkp(4))
                    assert.strictEqual(ft.pending(), 1)
                    a.clear()
                    assert.strictEqual(ft.pending(), 0, `timer=${lab(t)} clear後以全域clearTimeout清除`)
                })
            }
            withGlobalTimer((ft) => {
                let own = recTimer()
                let asm = createAssembler({ ...CFG, timer: own })
                asm.open('A').push({ id: 'g', seq: 0, total: 2 }, mkp(4))
                assert.strictEqual(own.pending(), 1)
                assert.strictEqual(ft.pending(), 0)
            })
        })

        it('createAssembler(opt): trace非函數(字串、物件、數字、null)視為未給: 被拒與逾時之路徑不拋錯; 凍結之opt可用且不被改寫', function() {
            for (let v of ['x', {}, 5, null, true]) {
                let timer = createFakeTimer()
                let asm = createAssembler({ ...CFG, timer, trace: v, maxPendingPerConn: 1, maxPendingBytesTotal: 4 })
                let a = asm.open('A')
                assert.strictEqual(a.push({ id: 'x', seq: 0, total: 3 }, mkp(4)).ok, true) //非末片須恰為chunkBytes(4)位元組; 全體4 恰等於maxPendingBytesTotal
                assert.strictEqual(a.push({ id: 'y', seq: 0, total: 3 }, mkp(4)).code, 'too many pending', lab(v)) //over-budget conn
                let b = asm.open('B')
                assert.strictEqual(b.push({ id: 'z', seq: 0, total: 3 }, mkp(4)).code, 'server busy', lab(v)) //over-budget total(4 + 4 > 4)
                timer.advance(CFG.partialTtlMs) //partial-expired
                assert.strictEqual(asm.size(), 0, lab(v))
            }
            let o = Object.freeze({ ...CFG, timer: createFakeTimer() })
            let keys = Object.keys(o)
            let vals = keys.map((k) => o[k])
            let asm = createAssembler(o)
            assert.strictEqual(asm.open('A').push({ id: 'x', seq: 0, total: 1 }, mkp(1)).done, true)
            assert.deepStrictEqual(Object.keys(o), keys)
            assert.deepStrictEqual(keys.map((k) => o[k]), vals)
        })

    })

})
