//畸形片段向量與其述語(unit-assembler 與兩端會期層之惡意輸入測試共用同一份; 對應 README〈協定〉組裝檢查)
//
//每個向量: feeds 為依序送入之片段(conn 為連線代號、close 為該連線斷線), expect 為規格之觀察值:
//  delivered: 組成之訊息數(畸形者須為 0); codes: 各片之拒絕代碼(省略者不比對); legacy: false 代表舊版字串協定無法表達此輸入


//設定(單元測試用之小值, 使上限可被觸及)
let CFG = {
    chunkBytes: 4,
    maxMessageBytes: 16, //片數上限 ceil(16 / 4) = 4
    maxPendingPerConn: 2,
    maxPendingBytesPerConn: 16,
    maxPendingBytesTotal: 24,
    partialTtlMs: 1000,
}


//b, 位元組(注意: 於CFG之下, 非末片之酬載須恰為4位元組(min(chunkBytes, MIN_CHUNK_BYTES)為下限、chunkBytes為上限), 作為合法前置之非末片須給4個值; 末片1～4位元組)
let b = (...ns) => new Uint8Array(ns)


//f, 片段
let f = (id, seq, total, payload, conn = 'A') => ({ conn, meta: { id, seq, total }, payload })


let PROTO_NAMES = ['__proto__', 'constructor', 'prototype', 'toString', 'valueOf', 'hasOwnProperty']


let VECTORS = [
    //seq、total 之數值檢查(高1、N13)
    { name: 'seq與total為Infinity', feeds: [f('a', Infinity, Infinity, b(120))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: 'seq為NaN', feeds: [f('a', NaN, 2, b(120))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: 'seq為-1', feeds: [f('a', -1, 2, b(120))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: 'seq為1.5', feeds: [f('a', 1.5, 2, b(120))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: 'seq為空字串(1.x之toNumber為0)', feeds: [f('a', '', 1, b(123, 125))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: 'total為0', feeds: [f('a', 0, 0, b(120))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: 'total超過片數上限', feeds: [f('a', 0, 5, b(120, 120, 120, 120))], expect: { delivered: 0, codes: ['message too large'] } },
    { name: 'total近2^32', feeds: [f('a', 4294967294, 4294967295, b(120))], expect: { delivered: 0, codes: ['message too large'] } },
    { name: 'seq大於等於total', feeds: [f('a', 2, 2, b(120))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: '同一id之total前後不一', feeds: [f('a', 0, 3, b(1, 2, 3, 4)), f('a', 1, 2, b(2))], expect: { delivered: 0, codes: [null, 'protocol error'] } },
    { name: '重複片段', feeds: [f('a', 0, 3, b(1, 2, 3, 4)), f('a', 0, 3, b(1, 2, 3, 4))], expect: { delivered: 0, codes: [null, 'protocol error'] } },
    { name: '重複最後一片', feeds: [f('a', 0, 2, b(123, 1, 2, 3)), f('a', 1, 2, b(125)), f('a', 1, 2, b(125))], expect: { delivered: 1, codes: [null, null, 'protocol error'] } },
    { name: '亂序', feeds: [f('a', 0, 3, b(1, 2, 3, 4)), f('a', 2, 3, b(3))], expect: { delivered: 0, codes: [null, 'protocol error'] } },
    { name: '缺片(只送最後一片)', feeds: [f('a', 1, 2, b(125))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: '酬載為空', feeds: [f('a', 0, 1, b())], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: '酬載超過chunkBytes', feeds: [f('a', 0, 1, b(1, 2, 3, 4, 5))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: '酬載非二進位', feeds: [f('a', 0, 1, 'x')], expect: { delivered: 0, codes: ['protocol error'] }, legacy: false },
    { name: 'meta非物件', feeds: [{ conn: 'A', meta: null, payload: b(1) }], expect: { delivered: 0, codes: ['protocol error'] }, legacy: false },
    //id 之檢查(中1、N31)
    { name: 'id超長(65字元)', feeds: [f('x'.repeat(65), 0, 1, b(123, 125))], expect: { delivered: 0, codes: ['protocol error'] } },
    { name: 'id含|', feeds: [f('a|b', 0, 1, b(123, 125))], expect: { delivered: 0, codes: ['protocol error'] } },
    ...PROTO_NAMES.map((id) => ({
        name: `id為${id}(原型鏈成員名)`,
        feeds: [f(id, 0, 2, b(123, 1, 2, 3)), f(id, 1, 2, b(125))],
        expect: { delivered: 1, codes: [null, null] },
    })),
    //跨連線拼接(中1、N12)
    { name: '連線A送前半後斷線、連線B送後半', feeds: [f('k', 0, 2, b(123, 1, 2, 3), 'A'), { conn: 'A', close: true }, f('k', 1, 2, b(125), 'B')], expect: { delivered: 0, codes: [null, 'protocol error'] } },
]


//snapshotProto, 內建原型、建構子與 Object.prototype 上各內建函數物件之自有鍵名(判斷是否被寫入; N31: toString 等成員名會寫到內建函數物件上)
function snapshotProto() {
    let ks = (o) => Object.getOwnPropertyNames(o).sort().join(',')
    let fns = Object.getOwnPropertyNames(Object.prototype)
        .map((k) => Object.getOwnPropertyDescriptor(Object.prototype, k))
        .filter((d) => d && typeof d.value === 'function')
        .map((d) => ks(d.value))
    return [ks(Object.prototype), ks(Object), ks(Function.prototype), ks(Array.prototype), ...fns].join('|')
}


//judge, 向量之述語(兩邊共用): outcome = { delivered, codes, threw, polluted, pendingAfter }; 回傳未通過之述語名稱陣列
function judge(v, outcome, { checkCodes = true, checkPending = true } = {}) {
    let fails = []
    if (outcome.threw) {
        fails.push('不拋錯(行程存活)')
    }
    if (outcome.delivered !== v.expect.delivered) {
        fails.push(`組成數為${v.expect.delivered}`)
    }
    if (outcome.polluted) {
        fails.push('內建原型無新鍵')
    }
    if (checkPending && outcome.pendingAfter !== 0) {
        fails.push('組裝中為空')
    }
    if (checkCodes && Array.isArray(v.expect.codes)) {
        v.expect.codes.forEach((c, i) => {
            if (c !== null && (outcome.codes || [])[i] !== c) {
                fails.push(`第${i}片拒絕碼為${c}`)
            }
        })
    }
    return fails
}


export { CFG, VECTORS, PROTO_NAMES, snapshotProto, judge }
