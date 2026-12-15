import assert from 'assert'
import vm from 'vm'
import obj2u8arr from 'wsemi/src/obj2u8arr.mjs'
import { ENVELOPE_TYPES, RE_ID, toU8, encodeEnvelope, decodeEnvelope } from '../src/WConvercr.mjs'


//本檔涵蓋公開函數行為表(2) toU8、(3) encodeEnvelope、(4) decodeEnvelope(與傳輸無關, 不開埠, 無計時器)


//craft, 手造封包位元組: 標頭8位元組(大端雙精度, 為分塊資訊區之位元組數)＋分塊資訊區(JSON陣列, 只含主區塊之位元組數)＋主區塊(JSON文字)
//用於造出無法經encodeEnvelope產生之內容(t或id為任意型別、頂層非物件); 下方自檢案確認其產物與obj2u8arr逐位元組相同
function craft(text) {
    let main = new TextEncoder().encode(text)
    let lens = new TextEncoder().encode(JSON.stringify([main.length]))
    let r = new Uint8Array(8 + lens.length + main.length)
    new DataView(r.buffer).setFloat64(0, lens.length, false)
    r.set(lens, 8)
    r.set(main, 8 + lens.length)
    return r
}


//rndBytes, 以固定種子之線性同餘產生偽隨機位元組(結果固定, 不依賴亂數來源)
function rndBytes(seed, n) {
    let x = seed >>> 0
    let r = new Uint8Array(n)
    for (let i = 0; i < n; i++) {
        x = (Math.imul(x, 1664525) + 1013904223) >>> 0
        r[i] = x >>> 24
    }
    return r
}


//enc, 編碼並要求成功, 回傳位元組
function enc(env) {
    let r = encodeEnvelope(env)
    assert.strictEqual(r.ok, true)
    return r.bytes
}


//roundTrip, 編碼後再解碼(env須含合法之t與id), 回傳還原之物件
function roundTrip(env) {
    let d = decodeEnvelope(enc(env))
    assert.notStrictEqual(d, null)
    return d
}


//revoked, 已撤銷之Proxy
function revoked() {
    let p = Proxy.revocable({}, {})
    p.revoke()
    return p.proxy
}


//detachedAb, 已分離(detached)之ArrayBuffer: 轉移所有權後原物件即分離
function detachedAb(n) {
    let ab = new ArrayBuffer(n)
    new Uint8Array(ab).fill(5)
    structuredClone(ab, { transfer: [ab] })
    assert.strictEqual(ab.byteLength, 0)
    assert.strictEqual(ab.detached, true)
    return ab
}


//五種封套, 各欄之值逐筆相異
let ENVS = {
    req: { t: 'req', id: 'req-0001', func: 'sum', input: { a: 3, b: [4, 5, { c: '六' }] } },
    res: { t: 'res', id: 'res_0002', output: { total: 12, items: [1.5, 2.5, 8] }, note: 'done' },
    push: { t: 'push', id: 'Push-3', func: 'tick', input: { n: 17, tag: 'z' }, mode: 'all' },
    err: { t: 'err', id: 'e4', code: 'handler error', msg: 'bad thing' },
    cancel: { t: 'cancel', id: 'C5_x', code: 'aborted' }
}


class A {}


describe('unit-envelope', function() {

    describe('craft自檢(手造位元組之鑑別力前提)', function() {

        it('手造位元組與obj2u8arr之產物逐位元組相同, 且decodeEnvelope可解', function() {
            let x = { t: 'req', id: 'abc', input: { a: [1, 2, '中文'] } }
            assert.deepStrictEqual(craft(JSON.stringify(x)), obj2u8arr(x))
            assert.deepStrictEqual(decodeEnvelope(craft(JSON.stringify(x))), x)
        })

        it('手造之合法封套為對照: t與id皆合法者解得該物件', function() {
            assert.deepStrictEqual(decodeEnvelope(craft('{"t":"cancel","id":"ctl-9"}')), { t: 'cancel', id: 'ctl-9' })
        })

    })

    describe('toU8(行為表(2))', function() {

        //§7.3(2) 第 1 列
        it('Uint8Array回傳原物件(同一參考, 不複製)', function() {
            let u = new Uint8Array([7, 8, 9, 10])
            assert.strictEqual(toU8(u), u)
        })

        //§7.3(2) 第 1 列
        it('Node之Buffer回傳原物件(同一參考)', function() {
            let b = Buffer.from([21, 22, 23])
            assert.strictEqual(toU8(b), b)
        })

        //§7.3(2) 第 1 列
        it('有位移之Uint8Array子視圖回傳原物件(位移與長度不變)', function() {
            let base = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7])
            let sub = base.subarray(2, 5)
            let r = toU8(sub)
            assert.strictEqual(r, sub)
            assert.strictEqual(r.byteOffset, 2)
            assert.strictEqual(r.length, 3)
            assert.deepStrictEqual(Array.from(r), [2, 3, 4])
        })

        //§7.3(2) 第 1 列
        it('空之Uint8Array回傳原物件(不視為無效)', function() {
            let e = new Uint8Array(0)
            assert.strictEqual(toU8(e), e)
        })

        //§7.3(2) 第 2 列
        it('ArrayBuffer回傳其Uint8Array視圖: 同一個ArrayBuffer、長度與內容相同', function() {
            let ab = new ArrayBuffer(6)
            let src = new Uint8Array(ab)
            src.set([11, 22, 33, 44, 55, 66])
            let r = toU8(ab)
            assert.strictEqual(r instanceof Uint8Array, true)
            assert.notStrictEqual(r, src)
            assert.strictEqual(r.buffer, ab)
            assert.strictEqual(r.byteOffset, 0)
            assert.strictEqual(r.byteLength, 6)
            assert.deepStrictEqual(Array.from(r), [11, 22, 33, 44, 55, 66])
        })

        //§7.3(2) 第 2 列
        it('ArrayBuffer之視圖不複製: 經視圖寫入即反映於原ArrayBuffer', function() {
            let ab = new ArrayBuffer(5)
            new Uint8Array(ab).set([9, 8, 7, 6, 5])
            let r = toU8(ab)
            assert.strictEqual(r.length, 5)
            r[2] = 200
            assert.deepStrictEqual(Array.from(new Uint8Array(ab)), [9, 8, 200, 6, 5])
        })

        //§7.3(2) 第 2 列
        it('長度0之ArrayBuffer回傳長度0之視圖(非null, 與已分離者不同)', function() {
            let ab = new ArrayBuffer(0)
            let r = toU8(ab)
            assert.notStrictEqual(r, null)
            assert.strictEqual(r instanceof Uint8Array, true)
            assert.strictEqual(r.buffer, ab)
            assert.strictEqual(r.length, 0)
        })

        let others = [
            ['字串', 'abc'],
            ['空字串', ''],
            ['陣列', [1, 2, 3]],
            ['內含位元組之陣列', [new Uint8Array([4, 5])]],
            ['null', null],
            ['undefined', undefined],
            ['數字', 42],
            ['NaN', NaN],
            ['布林', true],
            ['bigint', 7n],
            ['Symbol', Symbol('s')],
            ['函數', function() {
                return 1
            }],
            ['一般物件', { a: 1 }],
            ['類陣列物件', { 0: 1, 1: 2, length: 2 }],
            ['帶byteLength之一般物件', { byteLength: 4 }],
            ['偽造標籤為Uint8Array之一般物件', { [Symbol.toStringTag]: 'Uint8Array', length: 2 }],
            ['偽造標籤為ArrayBuffer之一般物件', { [Symbol.toStringTag]: 'ArrayBuffer', byteLength: 2 }],
            ['原型為真Uint8Array之物件(無內部槽)', Object.create(new Uint8Array([1, 2]))],
            ['原型為Uint8Array.prototype之物件(無內部槽)', Object.create(Uint8Array.prototype)],
            ['String包裝物件', Object('abc')],
            ['Date', new Date(0)],
            ['Map', new Map([[1, 2]])]
        ]
        for (let [name, v] of others) {
            //§7.3(2) 第 3 列
            it(`其他值回傳null且不拋錯: ${name}`, function() {
                assert.strictEqual(toU8(v), null)
            })
        }

        //§7.3(2) 第 3 列
        it('已撤銷之Proxy回傳null且不拋錯', function() {
            let r = toU8(revoked())
            assert.ok(r === null, '已撤銷之Proxy須回傳null')
        })

        //§7.3(2) 第 3 列
        it('讀取即拋錯之Proxy(各陷阱皆拋)回傳null且不拋錯', function() {
            let trap = () => {
                throw new Error('trap')
            }
            let px = new Proxy({}, { get: trap, has: trap, getPrototypeOf: trap, ownKeys: trap, getOwnPropertyDescriptor: trap })
            let r = toU8(px)
            assert.ok(r === null, '陷阱拋錯之Proxy須回傳null')
        })

        let otherTyped = [
            ['Uint16Array', new Uint16Array([300, 2])],
            ['Int8Array', new Int8Array([1, 2])],
            ['Uint8ClampedArray', new Uint8ClampedArray([3, 4])],
            ['Int16Array', new Int16Array([5, 6])],
            ['Uint32Array', new Uint32Array([7])],
            ['Float32Array', new Float32Array([1.5])],
            ['Float64Array', new Float64Array([2.5])],
            ['BigUint64Array', new BigUint64Array([9n])],
            ['DataView', new DataView(new ArrayBuffer(4))],
            ['SharedArrayBuffer', new SharedArrayBuffer(4)]
        ]
        for (let [name, v] of otherTyped) {
            //§7.3(2) 第 3 列
            it(`其他型別化陣列與視圖回傳null: ${name}`, function() {
                assert.strictEqual(toU8(v), null)
            })
        }

        //§7.3(2) 第 4 列
        it('他realm之Uint8Array(instanceof不成立)接受: 回傳非null且內容正確', function() {
            let fu = vm.runInNewContext('new Uint8Array([1, 2])')
            assert.strictEqual(fu instanceof Uint8Array, false)
            let r = toU8(fu)
            assert.notStrictEqual(r, null)
            assert.strictEqual(r, fu)
            assert.deepStrictEqual(Array.from(r), [1, 2])
        })

        //§7.3(2) 第 4 列
        it('他realm之ArrayBuffer(instanceof不成立)接受: 回傳其視圖, 內容正確', function() {
            let fab = vm.runInNewContext('(function() { let a = new ArrayBuffer(4); new Uint8Array(a).set([4, 3, 2, 1]); return a })()')
            assert.strictEqual(fab instanceof ArrayBuffer, false)
            let r = toU8(fab)
            assert.notStrictEqual(r, null)
            assert.strictEqual(r.buffer, fab)
            assert.strictEqual(r.byteLength, 4)
            assert.deepStrictEqual(Array.from(r), [4, 3, 2, 1])
        })

        //§7.3(2) 第 4 列
        it('已分離(detached)之ArrayBuffer回傳null且不拋錯', function() {
            let ab = detachedAb(8)
            assert.strictEqual(toU8(ab), null)
        })

        //§7.3(2) 第 4 列
        it('已分離之Uint8Array本身仍回原物件(長度0)', function() {
            let ab = new ArrayBuffer(8)
            let u = new Uint8Array(ab)
            structuredClone(ab, { transfer: [ab] })
            assert.strictEqual(u.length, 0)
            assert.strictEqual(toU8(u), u)
        })

    })

    describe('encodeEnvelope(行為表(3))', function() {

        //§7.3(3) 第 1 列
        it('非空一般物件可序列化: 回傳{ ok: true, bytes }, 鍵恰為ok與bytes, bytes為長度大於0之Uint8Array', function() {
            let r = encodeEnvelope(ENVS.req)
            assert.deepStrictEqual(Object.keys(r), ['ok', 'bytes'])
            assert.strictEqual(r.ok, true)
            assert.strictEqual(r.bytes instanceof Uint8Array, true)
            assert.strictEqual(r.bytes.length > 0, true)
        })

        //§7.3(3) 第 1 列
        it('五種封套皆可往返還原為相同內容', function() {
            for (let t of ENVELOPE_TYPES) {
                assert.deepStrictEqual(roundTrip(ENVS[t]), ENVS[t], t)
            }
        })

        //§7.3(3) 第 1 列
        it('不要求t或id: 非空一般物件即可序列化', function() {
            let r = encodeEnvelope({ x: 1 })
            assert.strictEqual(r.ok, true)
            assert.strictEqual(r.bytes.length > 0, true)
        })

        //§7.3(3) 第 1 列
        it('無原型之物件與他realm之一般物件皆視為一般物件而可序列化', function() {
            let np = Object.assign(Object.create(null), { t: 'req', id: 'np-1', k: 5 })
            assert.deepStrictEqual(roundTrip(np), { t: 'req', id: 'np-1', k: 5 })
            let fo = vm.runInNewContext('({ t: "res", id: "vm-2", n: 7 })')
            assert.deepStrictEqual(roundTrip(fo), { t: 'res', id: 'vm-2', n: 7 })
        })

        //§7.3(3) 第 1 列
        it('往返規則: 0、false、空字串、null、空物件、空陣列原值還原', function() {
            let d = roundTrip({ t: 'res', id: 'f1', z: 0, f: false, s: '', n: null, o: {}, a: [] })
            assert.deepStrictEqual(d, { t: 'res', id: 'f1', z: 0, f: false, s: '', n: null, o: {}, a: [] })
        })

        //§7.3(3) 第 1 列
        it('往返規則: undefined之鍵消失(含巢狀), 其餘鍵不受影響', function() {
            let d = roundTrip({ t: 'res', id: 'u1', gone: undefined, keep: 3, input: { p: undefined, q: 8, deep: { r: undefined, s: 9 } } })
            assert.deepStrictEqual(d, { t: 'res', id: 'u1', keep: 3, input: { q: 8, deep: { s: 9 } } })
            assert.strictEqual(Object.hasOwn(d, 'gone'), false)
            assert.strictEqual(Object.hasOwn(d.input, 'p'), false)
            assert.strictEqual(Object.hasOwn(d.input.deep, 'r'), false)
        })

        //§7.3(3) 第 1 列
        it('往返規則: NaN、Infinity、-Infinity皆轉為null(各位置逐一對應)', function() {
            let d = roundTrip({ t: 'res', id: 'n1', a: NaN, b: Infinity, c: -Infinity, d: 7, list: [Infinity, 5, NaN, -Infinity, 6] })
            assert.deepStrictEqual(d, { t: 'res', id: 'n1', a: null, b: null, c: null, d: 7, list: [null, 5, null, null, 6] })
        })

        //§7.3(3) 第 1 列
        it('往返規則: -0轉為0(不保留負號), 0維持0', function() {
            let d = roundTrip({ t: 'res', id: 'z1', a: -0, b: 0, list: [-0, 3, 0] })
            assert.strictEqual(Object.is(d.a, 0), true)
            assert.strictEqual(Object.is(d.b, 0), true)
            assert.strictEqual(Object.is(d.list[0], 0), true)
            assert.strictEqual(d.list[1], 3)
            assert.strictEqual(Object.is(d.list[2], 0), true)
        })

        //§7.3(3) 第 1 列
        it('往返規則: Date轉為ISO字串', function() {
            let a = new Date(Date.UTC(2026, 11, 8, 17, 9, 11, 123))
            let b = new Date(Date.UTC(1999, 0, 2, 3, 4, 5, 6))
            let d = roundTrip({ t: 'res', id: 'd1', a, b, list: [b] })
            assert.strictEqual(d.a, '2026-12-08T17:09:11.123Z')
            assert.strictEqual(d.b, '1999-01-02T03:04:05.006Z')
            assert.deepStrictEqual(d.list, ['1999-01-02T03:04:05.006Z'])
        })

        //§7.3(3) 第 1 列
        it('往返規則: Error轉為字串(名稱與訊息)', function() {
            let d = roundTrip({ t: 'err', id: 'x1', a: new Error('boom'), b: new RangeError('bad range'), c: new TypeError('bad type') })
            assert.strictEqual(d.a, 'Error: boom')
            assert.strictEqual(d.b, 'RangeError: bad range')
            assert.strictEqual(d.c, 'TypeError: bad type')
        })

        //§7.3(3) 第 1 列
        it('Uint8Array可往返: 作為屬性值、陣列元素與巢狀值, 還原為位元組相同之Uint8Array', function() {
            let big = rndBytes(11, 3000)
            let d = roundTrip({
                t: 'req',
                id: 'b1',
                data: new Uint8Array([9, 8, 7]),
                list: [new Uint8Array([1]), new Uint8Array([2, 3])],
                deep: { inner: { v: big } },
                empty: new Uint8Array(0)
            })
            for (let v of [d.data, d.list[0], d.list[1], d.deep.inner.v, d.empty]) {
                assert.strictEqual(v instanceof Uint8Array, true)
            }
            assert.deepStrictEqual(Array.from(d.data), [9, 8, 7])
            assert.deepStrictEqual(Array.from(d.list[0]), [1])
            assert.deepStrictEqual(Array.from(d.list[1]), [2, 3])
            assert.strictEqual(d.deep.inner.v.length, 3000)
            assert.strictEqual(Buffer.from(d.deep.inner.v).equals(Buffer.from(big)), true)
            assert.strictEqual(d.empty.length, 0)
        })

        //§7.3(3) 第 1 列
        it('中文、引號、換行與跳脫字元之字串可往返', function() {
            let s = '中文 "q" \\ \n\t \u0001 末'
            let d = roundTrip({ t: 'res', id: 's1', s, list: [s + '2'] })
            assert.strictEqual(d.s, s)
            assert.strictEqual(d.list[0], s + '2')
        })

        //§7.3(3) 第 1 列
        it('編碼不改寫呼叫端物件(undefined鍵、-0、NaN、Date、巢狀陣列皆維持原樣)', function() {
            let make = () => ({ t: 'req', id: 'm1', gone: undefined, z: -0, n: NaN, d: new Date(86400000), nested: { arr: [1, undefined, Infinity, new Uint8Array([4, 5])] } })
            let env = make()
            enc(env)
            assert.deepStrictEqual(env, make())
            assert.strictEqual(Object.hasOwn(env, 'gone'), true)
        })

        //§7.3(3) 第 1 列
        it('大型陣列(超過100萬個元素)不被誤判為不可讀, 可往返', function() {
            this.timeout(120000)
            let n = 1000003
            let arr = new Array(n)
            for (let i = 0; i < n; i++) {
                arr[i] = i
            }
            let d = roundTrip({ t: 'req', id: 'big', input: arr })
            assert.strictEqual(d.input.length, n)
            assert.strictEqual(d.input[0], 0)
            assert.strictEqual(d.input[1000000], 1000000)
            assert.strictEqual(d.input[n - 1], n - 1)
        })

        //§7.3(3) 第 2 列
        it('空物件回傳{ ok: false }(恰此一鍵)', function() {
            assert.deepStrictEqual(encodeEnvelope({}), { ok: false })
        })

        //§7.3(3) 第 2 列
        it('無原型之空物件回傳{ ok: false }', function() {
            assert.deepStrictEqual(encodeEnvelope(Object.create(null)), { ok: false })
        })

        //§7.3(3) 第 3 列
        it('含BigInt(頂層屬性、巢狀物件、陣列元素)回傳{ ok: false }', function() {
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'a', v: 1n }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'b', input: { deep: { n: 12345678901234567890n } } }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'c', input: [1, 2n, 3] }), { ok: false })
        })

        //§7.3(3) 第 3 列
        it('含循環參照(自指、間接、經陣列)回傳{ ok: false }', function() {
            let a = { t: 'req', id: 'cy1' }
            a.self = a
            assert.deepStrictEqual(encodeEnvelope(a), { ok: false })
            let b = { t: 'req', id: 'cy2', input: { x: { y: {} } } }
            b.input.x.y.back = b.input
            assert.deepStrictEqual(encodeEnvelope(b), { ok: false })
            let c = { t: 'req', id: 'cy3', list: [] }
            c.list.push(1, c.list)
            assert.deepStrictEqual(encodeEnvelope(c), { ok: false })
        })

        //§7.3(3) 第 3 列
        it('同一物件被多處引用(非循環)可序列化', function() {
            let shared = { k: 5 }
            let d = roundTrip({ t: 'req', id: 'sh1', a: shared, b: shared, list: [shared, shared] })
            assert.deepStrictEqual(d, { t: 'req', id: 'sh1', a: { k: 5 }, b: { k: 5 }, list: [{ k: 5 }, { k: 5 }] })
        })

        //§7.3(3) 第 4 列
        it('含拋錯之getter(頂層、巢狀、陣列內物件)回傳{ ok: false }', function() {
            assert.deepStrictEqual(encodeEnvelope({
                t: 'req',
                id: 'g1',
                get x() {
                    throw new Error('boom')
                }
            }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({
                t: 'req',
                id: 'g2',
                input: {
                    get y() {
                        throw new Error('boom2')
                    }
                }
            }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({
                t: 'req',
                id: 'g3',
                input: [{ ok: 1 }, {
                    get z() {
                        throw new Error('boom3')
                    }
                }]
            }), { ok: false })
        })

        //§7.3(3) 第 4 列
        it('含已撤銷之Proxy作為內層值(屬性值、巢狀、陣列元素)回傳{ ok: false }', function() {
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'p1', v: revoked() }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'p2', input: { deep: { v: revoked() } } }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'p3', input: [1, revoked()] }), { ok: false })
        })

        //§7.3(3) 第 4 列
        it('含get陷阱拋錯之Proxy作為內層值(屬性值、巢狀、陣列元素)回傳{ ok: false }', function() {
            let mk = () => new Proxy({ k: 1 }, {
                get() {
                    throw new Error('trap')
                }
            })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 't1', v: mk() }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 't2', input: { deep: { v: mk() } } }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 't3', input: [mk(), 2] }), { ok: false })
        })

        //§7.3(3) 第 4 列
        it('含讀取陷阱(get、ownKeys、getPrototypeOf、getOwnPropertyDescriptor)拋錯之Proxy作為內層值回傳{ ok: false }', function() {
            //序列化不經過has陷阱, 故不列入
            let trap = () => {
                throw new Error('trap')
            }
            for (let name of ['get', 'ownKeys', 'getPrototypeOf', 'getOwnPropertyDescriptor']) {
                let px = new Proxy({ k: 1 }, { [name]: trap })
                assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'tp', v: px }), { ok: false }, name)
            }
        })

        //§7.3(3) 第 4 列
        it('含Symbol.toStringTag讀取即拋錯之物件作為內層值(屬性值、巢狀、陣列元素)回傳{ ok: false }(序列化本身不讀標籤, 須經探測才拒絕)', function() {
            let mk = () => Object.defineProperty({ b: 'x' }, Symbol.toStringTag, {
                get() {
                    throw new Error('tag boom')
                }
            })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'tg1', v: mk(), a: 1 }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'tg2', input: { deep: mk() } }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'tg3', input: [1, mk()] }), { ok: false })
        })

        //§7.3(3) 第 4 列
        it('封套本身之Symbol.toStringTag讀取即拋錯回傳{ ok: false }', function() {
            let env = Object.defineProperty({ t: 'req', id: 'tg4', k: 5 }, Symbol.toStringTag, {
                get() {
                    throw new Error('tag boom')
                }
            })
            assert.deepStrictEqual(encodeEnvelope(env), { ok: false })
        })

        //§7.3(3) 第 4 列
        it('僅對Symbol.toStringTag鍵拋錯之get陷阱Proxy作為內層值(屬性值、巢狀、陣列元素)回傳{ ok: false }', function() {
            let mk = () => new Proxy({ a: 1 }, {
                get(target, key) {
                    if (key === Symbol.toStringTag) {
                        throw new Error('trap boom')
                    }
                    return target[key]
                }
            })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'tt1', v: mk() }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'tt2', input: { deep: mk() } }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'tt3', input: [mk(), 2] }), { ok: false })
        })

        //§7.3(3) 第 4 列
        //§7.3(3) 第 6 列
        it('讀取陷阱於第n次讀取起才拋錯之Proxy: 不論n皆不拋錯, 回傳{ ok: false }或{ ok: true, bytes }(n小者必為{ ok: false })', function() {
            let flaky = (n) => {
                let calls = 0
                let tick = () => {
                    calls += 1
                    if (calls >= n) {
                        throw new Error('late boom')
                    }
                }
                return new Proxy({ t: 'req', id: 'fl', v: 1, w: { z: [1, 2] } }, {
                    get(t, k, r) {
                        tick()
                        return Reflect.get(t, k, r)
                    },
                    ownKeys(t) {
                        tick()
                        return Reflect.ownKeys(t)
                    },
                    getOwnPropertyDescriptor(t, k) {
                        tick()
                        return Reflect.getOwnPropertyDescriptor(t, k)
                    }
                })
            }
            let oks = []
            for (let n = 1; n <= 300; n++) {
                let r = encodeEnvelope(flaky(n))
                assert.strictEqual(r.ok === true || r.ok === false, true, `n=${n}`)
                oks.push(r.ok)
            }
            //前提: n=1(首次讀取即拋)必為ok:false, n=300(讀取總次數未達)必為ok:true, 使掃描涵蓋兩端
            assert.strictEqual(oks[0], false)
            assert.strictEqual(oks[299], true)
            //ok:false者必為{ ok: false }(不帶其他鍵)
            assert.deepStrictEqual(encodeEnvelope(flaky(1)), { ok: false })
        })

        //§7.3(3) 第 5 列
        it('env為非空陣列同步拋錯', function() {
            assert.throws(() => encodeEnvelope([1, 2]), { name: 'Error', message: 'invalid env: must be a plain object' })
            assert.throws(() => encodeEnvelope([{ t: 'req', id: 'a' }]), { name: 'Error', message: 'invalid env: must be a plain object' })
        })

        let badEnvs = [
            ['空陣列', []],
            ['null', null],
            ['undefined', undefined],
            ['字串', 'req'],
            ['空字串', ''],
            ['數字', 42],
            ['NaN', NaN],
            ['布林', true],
            ['bigint', 3n],
            ['Symbol', Symbol('e')],
            ['函數', function() {
                return { t: 'req', id: 'a' }
            }],
            ['類別實例', new A()],
            ['有欄位之類別實例', Object.assign(new A(), { t: 'req', id: 'a' })],
            ['Map', new Map([['t', 'req']])],
            ['Date', new Date(0)],
            ['Uint8Array', new Uint8Array([1, 2, 3])],
            ['原型為一般物件之物件', Object.create({ t: 'req', id: 'a' })],
            ['String包裝物件', Object('abc')]
        ]
        for (let [name, v] of badEnvs) {
            //§7.3(3) 第 5 列
            it(`env非一般物件同步拋錯: ${name}`, function() {
                assert.throws(() => encodeEnvelope(v), { name: 'Error', message: 'invalid env: must be a plain object' })
            })
        }

        //§7.3(3) 第 5 列
        it('env為已撤銷之Proxy同步拋錯', function() {
            let p = revoked()
            assert.throws(() => encodeEnvelope(p), { name: 'Error', message: 'invalid env: must be a plain object' })
        })

        //§7.3(3) 第 6 列
        it('巢狀值之toJSON拋錯回傳{ ok: false }', function() {
            assert.deepStrictEqual(encodeEnvelope({
                t: 'req',
                id: 'j1',
                v: {
                    toJSON() {
                        throw new Error('boom')
                    }
                }
            }), { ok: false })
            assert.deepStrictEqual(encodeEnvelope({
                t: 'req',
                id: 'j2',
                input: {
                    deep: [{
                        toJSON() {
                            throw new TypeError('boom2')
                        }
                    }]
                }
            }), { ok: false })
        })

        //§7.3(3) 第 6 列
        it('封套本身之toJSON拋錯回傳{ ok: false }', function() {
            assert.deepStrictEqual(encodeEnvelope({
                t: 'req',
                id: 'j3',
                toJSON() {
                    throw new Error('boom3')
                }
            }), { ok: false })
        })

        //§7.3(3) 第 6 列
        it('toJSON回傳BigInt使序列化失敗回傳{ ok: false }', function() {
            assert.deepStrictEqual(encodeEnvelope({
                t: 'req',
                id: 'j4',
                v: {
                    toJSON() {
                        return 5n
                    }
                }
            }), { ok: false })
        })

        //§7.3(3) 第 6 列
        it('toJSON正常者以其回傳值序列化(對照: 拋錯與否為唯一差異)', function() {
            let d = roundTrip({
                t: 'req',
                id: 'j5',
                v: {
                    toJSON() {
                        return 'as-json'
                    }
                },
                w: {
                    toJSON() {
                        return { k: 6 }
                    }
                }
            })
            assert.deepStrictEqual(d, { t: 'req', id: 'j5', v: 'as-json', w: { k: 6 } })
        })

        //§7.3(3) 第 6 列
        it('巢狀物件之存取器於序列化期間拋錯回傳{ ok: false }(可列舉存取器於物件與陣列元素內)', function() {
            let o1 = { t: 'req', id: 'a1', input: { a: { b: {} } } }
            Object.defineProperty(o1.input.a.b, 'x', {
                enumerable: true,
                get() {
                    throw new Error('deep boom')
                }
            })
            assert.deepStrictEqual(encodeEnvelope(o1), { ok: false })
            let o2 = { t: 'req', id: 'a2', list: [[{}]] }
            Object.defineProperty(o2.list[0][0], 'y', {
                enumerable: true,
                get() {
                    throw new Error('deep boom2')
                }
            })
            assert.deepStrictEqual(encodeEnvelope(o2), { ok: false })
        })

        //§7.3(3) 第 6 列
        it('以Proxy之get陷阱僅對toJSON鍵拋錯者回傳{ ok: false }', function() {
            let px = new Proxy({ k: 1 }, {
                get(target, key) {
                    if (key === 'toJSON') {
                        throw new Error('toJSON trap')
                    } return target[key]
                }
            })
            assert.deepStrictEqual(encodeEnvelope({ t: 'req', id: 'j6', v: px }), { ok: false })
        })

    })

    describe('decodeEnvelope(行為表(4))', function() {

        for (let t of ENVELOPE_TYPES) {
            //§7.3(4) 第 1 列
            it(`合法封套解得該物件: t為${t}`, function() {
                let bytes = enc(ENVS[t])
                let d = decodeEnvelope(bytes)
                assert.deepStrictEqual(d, ENVS[t])
                assert.strictEqual(Object.getPrototypeOf(d), Object.prototype)
            })
        }

        //§7.3(4) 第 1 列
        it('五種封套之解碼結果互不相同(t與id各依輸入還原)', function() {
            let seen = []
            for (let t of ENVELOPE_TYPES) {
                let d = decodeEnvelope(enc(ENVS[t]))
                assert.strictEqual(d.t, t)
                assert.strictEqual(d.id, ENVS[t].id)
                seen.push(d.id)
            }
            assert.strictEqual(new Set(seen).size, 5)
        })

        //§7.3(4) 第 1 列
        it('id長度邊界: 64字元可解、1字元可解', function() {
            let id64 = 'k'.repeat(63) + '9'
            assert.strictEqual(decodeEnvelope(craft(JSON.stringify({ t: 'req', id: id64 }))).id, id64)
            assert.strictEqual(decodeEnvelope(craft(JSON.stringify({ t: 'res', id: '-' }))).id, '-')
        })

        //§7.3(4) 第 1 列
        it('id為原型名稱(格式合法)可解且id為字串本身', function() {
            for (let id of ['__proto__', 'constructor', 'toString']) {
                let d = decodeEnvelope(craft(JSON.stringify({ t: 'push', id })))
                assert.notStrictEqual(d, null, id)
                assert.strictEqual(d.id, id)
                assert.strictEqual(Object.getPrototypeOf(d), Object.prototype)
            }
        })

        //§7.3(4) 第 1 列
        it('封套內之額外欄位照原樣保留(只檢查t與id)', function() {
            let d = decodeEnvelope(craft(JSON.stringify({ t: 'err', id: 'x-1', code: 'timeout', extra: { a: [1, 2] }, n: null })))
            assert.deepStrictEqual(d, { t: 'err', id: 'x-1', code: 'timeout', extra: { a: [1, 2] }, n: null })
        })

        //§7.3(4) 第 1 列
        it('Node之Buffer(為Uint8Array之子類)可解', function() {
            let d = decodeEnvelope(Buffer.from(enc(ENVS.push)))
            assert.deepStrictEqual(d, ENVS.push)
        })

        //§7.3(4) 第 1 列
        it('他realm之Uint8Array(以內部槽判定)可解', function() {
            let bytes = enc(ENVS.res)
            let fu = vm.runInNewContext(`new Uint8Array(${bytes.length})`)
            fu.set(bytes)
            assert.strictEqual(fu instanceof Uint8Array, false)
            assert.deepStrictEqual(decodeEnvelope(fu), ENVS.res)
        })

        //§7.3(4) 第 1 列
        it('有位移之Uint8Array子視圖可解(只讀視圖範圍)', function() {
            let bytes = enc(ENVS.cancel)
            let pad = new Uint8Array(bytes.length + 9)
            pad.fill(255)
            pad.set(bytes, 4)
            assert.deepStrictEqual(decodeEnvelope(pad.subarray(4, 4 + bytes.length)), ENVS.cancel)
        })

        let junk = [
            ['1位元組', rndBytes(1, 1)],
            ['3位元組', rndBytes(2, 3)],
            ['8位元組', rndBytes(3, 8)],
            ['16位元組', rndBytes(4, 16)],
            ['64位元組', rndBytes(5, 64)],
            ['200位元組', rndBytes(6, 200)],
            ['全0之8位元組', new Uint8Array(8)],
            ['全0之32位元組', new Uint8Array(32)],
            ['全255之16位元組', new Uint8Array(16).fill(255)],
            ['不含封包標頭之JSON文字', new TextEncoder().encode('{"t":"req","id":"a"}')],
            ['一般文字', new TextEncoder().encode('hello world')]
        ]
        for (let [name, v] of junk) {
            //§7.3(4) 第 2 列
            it(`解不開之位元組回傳null且不拋錯: ${name}`, function() {
                assert.strictEqual(decodeEnvelope(v), null)
            })
        }

        //§7.3(4) 第 2 列
        it('合法封包被截斷(少1位元組、少一半、只剩標頭)回傳null', function() {
            let bytes = enc(ENVS.req)
            assert.notStrictEqual(decodeEnvelope(bytes), null)
            assert.strictEqual(decodeEnvelope(bytes.slice(0, bytes.length - 1)), null)
            assert.strictEqual(decodeEnvelope(bytes.slice(0, bytes.length >> 1)), null)
            assert.strictEqual(decodeEnvelope(bytes.slice(0, 8)), null)
        })

        //§7.3(4) 第 2 列
        it('空Uint8Array回傳null', function() {
            assert.strictEqual(decodeEnvelope(new Uint8Array(0)), null)
        })

        //§7.3(4) 第 2 列
        it('解得非物件: 位元組為[1, 2]之陣列回傳null', function() {
            assert.strictEqual(decodeEnvelope(obj2u8arr([1, 2])), null)
        })

        //§7.3(4) 第 2 列
        it('解得非物件: 頂層為陣列(即使其元素為合法封套)回傳null', function() {
            assert.strictEqual(decodeEnvelope(obj2u8arr([{ t: 'req', id: 'arr-1' }])), null)
            assert.strictEqual(decodeEnvelope(craft('[{"t":"req","id":"arr-2"}]')), null)
        })

        let scalars = [
            ['字串', '"req"'],
            ['數字', '42'],
            ['null', 'null'],
            ['true', 'true'],
            ['空陣列', '[]']
        ]
        for (let [name, text] of scalars) {
            //§7.3(4) 第 2 列
            it(`解得非物件: 頂層為${name}回傳null`, function() {
                assert.strictEqual(decodeEnvelope(craft(text)), null)
            })
        }

        //§7.3(4) 第 2 列
        it('解得空物件(缺t與id)回傳null', function() {
            assert.strictEqual(decodeEnvelope(craft('{}')), null)
        })

        let badT = [
            ['t缺', { id: 'bt-1' }],
            ['t為null', { t: null, id: 'bt-2' }],
            ['t為數字', { t: 1, id: 'bt-3' }],
            ['t為布林', { t: true, id: 'bt-4' }],
            ['t為空字串', { t: '', id: 'bt-5' }],
            ['t為陣列', { t: ['req'], id: 'bt-6' }],
            ['t為物件', { t: { v: 'req' }, id: 'bt-7' }],
            ['t為大寫REQ', { t: 'REQ', id: 'bt-8' }],
            ['t尾端多空白', { t: 'req ', id: 'bt-9' }],
            ['t前端多空白', { t: ' res', id: 'bt-10' }],
            ['t為request', { t: 'request', id: 'bt-11' }],
            ['t為原型名稱toString', { t: 'toString', id: 'bt-12' }],
            ['t為__proto__', { t: '__proto__', id: 'bt-13' }],
            ['t為ack(不在表內之種類)', { t: 'ack', id: 'bt-14' }]
        ]
        for (let [name, env] of badT) {
            //§7.3(4) 第 2 列
            it(`t不在表內或缺回傳null: ${name}`, function() {
                assert.strictEqual(decodeEnvelope(craft(JSON.stringify(env))), null)
            })
        }

        //§7.3(4) 第 2 列
        it('t非自有鍵(繼承自原型)回傳null: 對照同一位元組在t為自有鍵時可解', function() {
            //位元組內無t, 解得之一般物件之t只能自原型鏈取得; 以原型汙染模擬繼承
            let noT = obj2u8arr({ id: 'inh-1', k: 3 })
            let withT = obj2u8arr({ t: 'req', id: 'inh-1', k: 3 })
            let r = null
            let polluted = false
            Reflect.defineProperty(Object.prototype, 't', { value: 'req', configurable: true, writable: true, enumerable: false })
            try {
                polluted = ({}).t === 'req'
                r = decodeEnvelope(noT)
            }
            finally {
                Reflect.deleteProperty(Object.prototype, 't')
            }
            assert.strictEqual(polluted, true, '前提: 原型汙染須生效(空物件之t取得req)')
            assert.strictEqual(Object.hasOwn(Object.prototype, 't'), false, '汙染須已清除')
            assert.strictEqual(r, null)
            //對照: t為自有鍵者可解(證明null係因t非自有鍵, 而非id或其他欄位)
            assert.deepStrictEqual(decodeEnvelope(withT), { t: 'req', id: 'inh-1', k: 3 })
        })

        //§7.3(4) 第 2 列
        it('JSON鍵為__proto__而非t者回傳null(__proto__為自有鍵, 不使t可經原型取得)', function() {
            assert.strictEqual(decodeEnvelope(craft('{"__proto__":{"t":"req"},"id":"pr-1"}')), null)
        })

        let badId = [
            ['id缺', { t: 'req' }],
            ['id為空字串', { t: 'req', id: '' }],
            ['id為65字元', { t: 'req', id: 'a'.repeat(65) }],
            ['id為100字元', { t: 'res', id: 'b'.repeat(100) }],
            ['id含|', { t: 'push', id: 'a|b' }],
            ['id含空白', { t: 'err', id: 'a b' }],
            ['id前端空白', { t: 'cancel', id: ' abc' }],
            ['id尾端換行', { t: 'req', id: 'abc\n' }],
            ['id含點', { t: 'req', id: 'a.b' }],
            ['id含中文', { t: 'req', id: '編號' }],
            ['id為數字(1)', { t: 'req', id: 1 }],
            ['id為數字(0)', { t: 'res', id: 0 }],
            ['id為null', { t: 'push', id: null }],
            ['id為布林', { t: 'err', id: true }],
            ['id為陣列', { t: 'cancel', id: ['abc'] }],
            ['id為物件', { t: 'req', id: { v: 'abc' } }]
        ]
        for (let [name, env] of badId) {
            //§7.3(4) 第 2 列
            it(`id非字串或不合RE_ID回傳null: ${name}`, function() {
                assert.strictEqual(decodeEnvelope(craft(JSON.stringify(env))), null)
            })
        }

        //§7.3(4) 第 2 列
        it('id判定與RE_ID一致(對照: 64字元之合法id可解, 65字元不可)', function() {
            let ok = 'z'.repeat(64)
            let bad = 'z'.repeat(65)
            assert.strictEqual(RE_ID.test(ok), true)
            assert.strictEqual(RE_ID.test(bad), false)
            assert.notStrictEqual(decodeEnvelope(craft(JSON.stringify({ t: 'req', id: ok }))), null)
            assert.strictEqual(decodeEnvelope(craft(JSON.stringify({ t: 'req', id: bad }))), null)
        })

        //§7.3(4) 第 2 列
        it('t與id皆缺或皆不合回傳null', function() {
            assert.strictEqual(decodeEnvelope(craft('{"x":1}')), null)
            assert.strictEqual(decodeEnvelope(craft('{"t":"zzz","id":"a|b"}')), null)
        })

        let notU8 = [
            ['字串', 'hello'],
            ['空字串', ''],
            ['陣列(位元組值)', [1, 2, 3]],
            ['null', null],
            ['undefined', undefined],
            ['數字', 5],
            ['布林', true],
            ['bigint', 9n],
            ['Symbol', Symbol('b')],
            ['函數', function() {
                return 1
            }],
            ['一般物件', { t: 'req', id: 'a' }],
            ['類陣列物件', { 0: 1, 1: 2, length: 2 }],
            ['空ArrayBuffer', new ArrayBuffer(0)],
            ['Uint16Array', new Uint16Array(4)],
            ['Int8Array', new Int8Array(8)],
            ['Float64Array', new Float64Array(2)],
            ['DataView', new DataView(new ArrayBuffer(8))],
            ['偽造標籤為Uint8Array之物件', { [Symbol.toStringTag]: 'Uint8Array', length: 8 }]
        ]
        for (let [name, v] of notU8) {
            //§7.3(4) 第 3 列
            it(`bytes非Uint8Array回傳null且不拋錯: ${name}`, function() {
                assert.strictEqual(decodeEnvelope(v), null)
            })
        }

        //§7.3(4) 第 3 列
        it('合法封包位元組放進其他容器(陣列、ArrayBuffer、DataView、Uint16Array、字串)皆回傳null', function() {
            let bytes = enc(ENVS.req)
            assert.notStrictEqual(decodeEnvelope(bytes), null)
            assert.strictEqual(decodeEnvelope(Array.from(bytes)), null)
            let ab = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)
            assert.strictEqual(decodeEnvelope(ab), null)
            assert.strictEqual(decodeEnvelope(new DataView(ab)), null)
            assert.strictEqual(decodeEnvelope(new Uint16Array(ab.slice(0, ab.byteLength - (ab.byteLength % 2)))), null)
            assert.strictEqual(decodeEnvelope(Buffer.from(bytes).toString('latin1')), null)
            assert.strictEqual(decodeEnvelope(Buffer.from(bytes).toString('base64')), null)
        })

        //§7.3(4) 第 3 列
        it('原型為合法封包位元組之物件(無內部槽)回傳null', function() {
            let bytes = enc(ENVS.err)
            assert.strictEqual(decodeEnvelope(Object.create(bytes)), null)
        })

        //§7.3(4) 第 3 列
        it('已撤銷之Proxy回傳null且不拋錯', function() {
            let r = decodeEnvelope(revoked())
            assert.ok(r === null, '已撤銷之Proxy須回傳null')
        })

        //§7.3(4) 第 3 列
        it('讀取即拋錯之Proxy回傳null且不拋錯', function() {
            let trap = () => {
                throw new Error('trap')
            }
            let px = new Proxy({}, { get: trap, has: trap, getPrototypeOf: trap, ownKeys: trap })
            let r = decodeEnvelope(px)
            assert.ok(r === null, '陷阱拋錯之Proxy須回傳null')
        })

    })

})
