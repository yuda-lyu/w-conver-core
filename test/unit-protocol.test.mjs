import assert from 'assert'
import * as WConvercr from '../src/WConvercr.mjs'
import * as protocolFile from '../src/protocol.mjs'
import { authSecrets as authSecretsFile } from '../src/authSecrets.mjs'


//本檔涵蓋協定常數與固定詞彙(protocol.mjs)及公開函數行為表(1) authSecrets(與傳輸無關, 不開埠)
//常數一律自入口匯入, 並另與原檔之匯出比對為同一個參考


let { PROTOCOL_VERSION, RE_ID, MIN_CHUNK_BYTES, ENVELOPE_TYPES, ERR_CODES, ACK_CODES, authSecrets } = WConvercr


//期望之固定詞彙(逐字): 線上詞彙ACK_CODES(順序固定)與本地詞彙ERR_CODES(集合)
let EXPECT_ACK = [
    'protocol error',
    'message too large',
    'too many pending',
    'server busy',
    'partial expired',
    'permission denied',
    'no handler',
    'handler error',
    'invalid func: must be a non-empty string',
    'invalid output: must be serializable'
]
let EXPECT_ERR = [
    'disconnected',
    'disconnected by server',
    'closed',
    'permission denied',
    'protocol error',
    'protocol version mismatch',
    'timeout',
    'aborted',
    'message too large',
    'too many pending',
    'server busy',
    'no handler',
    'handler error',
    'getToken failed',
    'invalid func: must be a non-empty string',
    'invalid input: must be serializable',
    'invalid output: must be serializable',
    'listen failed',
    'can not connect',
    'listener threw',
    'partial expired',
    'stop failed',
    'invalid opt.signal: must be an AbortSignal',
    'invalid verifyConn: must be a function, all connections will be denied'
]


//label, 字串之簡短標籤(長字串只留前段與長度)
function label(s) {
    return s.length > 24 ? `${s.slice(0, 12)}...(len ${s.length})` : JSON.stringify(s)
}


describe('unit-protocol', function() {

    describe('入口轉匯出與原檔為同一個參考', function() {

        it('常數與固定詞彙表自入口取得之值與protocol.mjs之匯出嚴格相等(同一參考)', function() {
            assert.strictEqual(WConvercr.PROTOCOL_VERSION, protocolFile.PROTOCOL_VERSION)
            assert.strictEqual(WConvercr.RE_ID, protocolFile.RE_ID)
            assert.strictEqual(WConvercr.MIN_CHUNK_BYTES, protocolFile.MIN_CHUNK_BYTES)
            assert.strictEqual(WConvercr.ENVELOPE_TYPES, protocolFile.ENVELOPE_TYPES)
            assert.strictEqual(WConvercr.ERR_CODES, protocolFile.ERR_CODES)
            assert.strictEqual(WConvercr.ACK_CODES, protocolFile.ACK_CODES)
        })

        it('authSecrets自入口取得者與authSecrets.mjs之匯出為同一個函數', function() {
            assert.strictEqual(WConvercr.authSecrets, authSecretsFile)
        })

    })

    describe('PROTOCOL_VERSION與MIN_CHUNK_BYTES', function() {

        it('PROTOCOL_VERSION為number型別之2', function() {
            assert.strictEqual(PROTOCOL_VERSION, 2)
        })

        it('MIN_CHUNK_BYTES為16384(16 KiB)', function() {
            assert.strictEqual(MIN_CHUNK_BYTES, 16384)
            assert.strictEqual(MIN_CHUNK_BYTES, 16 * 1024)
        })

    })

    describe('RE_ID訊息id格式', function() {

        it('RE_ID為RegExp且不帶g或y旗標(test不帶狀態, 連續判定結果不互相影響)', function() {
            assert.strictEqual(RE_ID instanceof RegExp, true)
            assert.strictEqual(RE_ID.global, false)
            assert.strictEqual(RE_ID.sticky, false)
            assert.strictEqual(RE_ID.test('abc'), true)
            assert.strictEqual(RE_ID.test('abc'), true)
            assert.strictEqual(RE_ID.test('abc'), true)
        })

        let okIds = [
            'a', 'Z', '7', '_', '-',
            'req-1', 'Req_2', 'a1B2c3', '-_-', '0',
            'a'.repeat(63), 'b'.repeat(64), '0'.repeat(64), '_'.repeat(64), '-'.repeat(64)
        ]
        for (let s of okIds) {
            it(`接受1～64個英數字、底線或連字號: ${label(s)}`, function() {
                assert.strictEqual(RE_ID.test(s), true)
            })
        }

        it('長度邊界: 64字元可、65字元不可、1字元可、0字元不可', function() {
            assert.strictEqual(RE_ID.test('x'.repeat(64)), true)
            assert.strictEqual(RE_ID.test('x'.repeat(65)), false)
            assert.strictEqual(RE_ID.test('x'), true)
            assert.strictEqual(RE_ID.test(''), false)
        })

        it('合法之64字元其尾端再多1個合法字元即不可(兩側皆為錨定)', function() {
            let s = 'q'.repeat(64)
            assert.strictEqual(RE_ID.test(s), true)
            assert.strictEqual(RE_ID.test(s + 'q'), false)
            assert.strictEqual(RE_ID.test('q' + s), false)
        })

        let badIds = [
            '', 'a'.repeat(65), 'a'.repeat(100),
            'a|b', '|', 'a b', ' a', 'a ', ' ', 'a\tb',
            'a\n', '\na', 'a\r\nb',
            'a.b', 'a/b', 'a:b', 'a,b', 'a=b', 'a+b', 'a#b', 'a@b',
            '中文', 'é', 'a中', '０', 'ａ'
        ]
        for (let s of badIds) {
            it(`拒絕空字串、過長或含其他字元: ${JSON.stringify(s.length > 24 ? s.slice(0, 12) : s)}(len ${s.length})`, function() {
                assert.strictEqual(RE_ID.test(s), false)
            })
        }

        it('字元範圍之邊界: 範圍外相鄰之字元(@ [ ` { / :)不可, 範圍內之端點(A Z a z 0 9)可', function() {
            for (let c of ['@', '[', '`', '{', '/', ':']) {
                assert.strictEqual(RE_ID.test(c), false, `char code ${c.charCodeAt(0)}`)
            }
            for (let c of ['A', 'Z', 'a', 'z', '0', '9']) {
                assert.strictEqual(RE_ID.test(c), true, `char code ${c.charCodeAt(0)}`)
            }
        })

        let protoNames = ['__proto__', 'constructor', 'prototype', 'toString', 'hasOwnProperty', 'valueOf']
        for (let s of protoNames) {
            it(`原型名稱可接受(格式合法即可, 不另排除): ${s}`, function() {
                assert.strictEqual(RE_ID.test(s), true)
            })
        }

    })

    describe('ENVELOPE_TYPES封套種類', function() {

        it('恰為req、res、push、err、cancel五種且順序固定', function() {
            assert.strictEqual(Array.isArray(ENVELOPE_TYPES), true)
            assert.deepStrictEqual([...ENVELOPE_TYPES], ['req', 'res', 'push', 'err', 'cancel'])
        })

        it('已凍結: 不可增刪或改值(嚴格模式下拋TypeError且內容不變)', function() {
            assert.strictEqual(Object.isFrozen(ENVELOPE_TYPES), true)
            assert.throws(() => {
                ENVELOPE_TYPES.push('extra')
            }, TypeError)
            assert.throws(() => {
                ENVELOPE_TYPES.pop()
            }, TypeError)
            assert.throws(() => {
                ENVELOPE_TYPES[0] = 'other'
            }, TypeError)
            assert.deepStrictEqual([...ENVELOPE_TYPES], ['req', 'res', 'push', 'err', 'cancel'])
        })

    })

    describe('ACK_CODES線上詞彙', function() {

        it('恰為10碼且逐字、順序皆同', function() {
            assert.strictEqual(Array.isArray(ACK_CODES), true)
            assert.strictEqual(ACK_CODES.length, 10)
            assert.deepStrictEqual([...ACK_CODES], EXPECT_ACK)
        })

        it('10碼互不重複', function() {
            assert.strictEqual(new Set(ACK_CODES).size, 10)
        })

        it('已凍結: 不可增刪或改值(嚴格模式下拋TypeError且內容不變)', function() {
            assert.strictEqual(Object.isFrozen(ACK_CODES), true)
            assert.throws(() => {
                ACK_CODES.push('extra')
            }, TypeError)
            assert.throws(() => {
                ACK_CODES[3] = 'other'
            }, TypeError)
            assert.deepStrictEqual([...ACK_CODES], EXPECT_ACK)
        })

        it('不含僅供本地使用之詞彙(timeout、disconnected、closed、invalid input等不在線上詞彙內)', function() {
            for (let c of ['timeout', 'disconnected', 'disconnected by server', 'closed', 'aborted', 'invalid input: must be serializable', 'protocol version mismatch', 'getToken failed']) {
                assert.strictEqual(ACK_CODES.includes(c), false, c)
            }
        })

    })

    describe('ERR_CODES本地固定詞彙', function() {

        it('恰為24個固定詞彙(集合相等)', function() {
            assert.strictEqual(Array.isArray(ERR_CODES), true)
            assert.strictEqual(ERR_CODES.length, 24)
            assert.deepStrictEqual([...ERR_CODES].sort(), [...EXPECT_ERR].sort())
        })

        it('24個詞彙互不重複', function() {
            assert.strictEqual(new Set(ERR_CODES).size, 24)
            assert.strictEqual(new Set(EXPECT_ERR).size, 24)
        })

        it('每個詞彙皆為非空字串', function() {
            for (let c of ERR_CODES) {
                assert.strictEqual(typeof c, 'string')
                assert.strictEqual(c.length > 0, true)
            }
        })

        it('已凍結: 不可增刪或改值(嚴格模式下拋TypeError且內容不變)', function() {
            assert.strictEqual(Object.isFrozen(ERR_CODES), true)
            assert.throws(() => {
                ERR_CODES.push('extra')
            }, TypeError)
            assert.throws(() => {
                ERR_CODES.shift()
            }, TypeError)
            assert.throws(() => {
                ERR_CODES[5] = 'other'
            }, TypeError)
            assert.deepStrictEqual([...ERR_CODES].sort(), [...EXPECT_ERR].sort())
        })

        it('ACK_CODES之每一碼皆在ERR_CODES內(子集), 且為真子集', function() {
            for (let c of ACK_CODES) {
                assert.strictEqual(ERR_CODES.includes(c), true, c)
            }
            assert.strictEqual(ACK_CODES.length < ERR_CODES.length, true)
            //ERR_CODES內不屬線上詞彙者恰14個
            assert.deepStrictEqual(
                [...ERR_CODES].filter((c) => !ACK_CODES.includes(c)).sort(),
                [
                    'disconnected', 'disconnected by server', 'closed', 'protocol version mismatch', 'timeout', 'aborted', 'getToken failed',
                    'invalid input: must be serializable', 'listen failed', 'can not connect', 'listener threw', 'stop failed',
                    'invalid opt.signal: must be an AbortSignal',
                    'invalid verifyConn: must be a function, all connections will be denied'
                ].sort()
            )
        })

    })

    describe('authSecrets(行為表(1))', function() {

        //§7.3(1) 第 1 列
        it('Bearer abcd 回傳[全文, 權杖]', function() {
            assert.deepStrictEqual(authSecrets('Bearer abcd'), ['Bearer abcd', 'abcd'])
        })

        //§7.3(1) 第 1 列
        it('權杖為第一個空白之後之全部: 前導空白與多個空白', function() {
            //前導空白: 第一個空白在索引0, 權杖為其後全部
            assert.deepStrictEqual(authSecrets(' abcd'), [' abcd', 'abcd'])
            //連續空白: 權杖含其後之空白(不把連續空白視為單一分隔)
            //(另列最後一個空白之後者, G3: 'abcd'; 見下方〈權杖內含空白〉)
            assert.deepStrictEqual(authSecrets('Bearer  abcd'), ['Bearer  abcd', ' abcd', 'abcd'])
            assert.deepStrictEqual(authSecrets('Bearer  xy78'), ['Bearer  xy78', ' xy78', 'xy78'])
            //權杖含前導空白而其餘僅3字元: 權杖(含該空白)為4字元, 仍列為秘密
            assert.deepStrictEqual(authSecrets('Bearer  abc'), ['Bearer  abc', ' abc'])
            //權杖內含空白: 不再切分
            assert.deepStrictEqual(authSecrets('Basic ab cd ef'), ['Basic ab cd ef', 'ab cd ef'])
        })

        //§7.3(1) 第 5 列
        it('G3: tokenType內含空白(如My Scheme): 另列最後一個空白之後者(單獨出現之權杖亦遮罩), 至少4字元, 回傳值去重', function() {
            //全文、第一個空白之後者、最後一個空白之後者
            assert.deepStrictEqual(authSecrets('My Scheme tok12345'), ['My Scheme tok12345', 'Scheme tok12345', 'tok12345'])
            assert.deepStrictEqual(authSecrets('A B C D wxyz'), ['A B C D wxyz', 'B C D wxyz', 'wxyz'])
            //最後一個空白之後不足4字元者不列(其餘照舊)
            assert.deepStrictEqual(authSecrets('My Scheme abc'), ['My Scheme abc', 'Scheme abc'])
            assert.deepStrictEqual(authSecrets('Basic ab cd ef'), ['Basic ab cd ef', 'ab cd ef'])
            assert.deepStrictEqual(authSecrets('Basic abcd ef'), ['Basic abcd ef', 'abcd ef'])
            //只有一個空白: 第一個與最後一個空白為同一處, 去重
            assert.deepStrictEqual(authSecrets('Bearer abcd'), ['Bearer abcd', 'abcd'])
            assert.deepStrictEqual(authSecrets(' abcd'), [' abcd', 'abcd'])
            //無空白: 只有全文
            assert.deepStrictEqual(authSecrets('abcdef'), ['abcdef'])
            //結果不含重複項(全文、第一個空白之後者、最後一個空白之後者互異時才各列一次)
            for (let s of ['My Scheme tok12345', 'Bearer  abcd', 'a b cdef', 'x  yyyy', 'Bearer abcd']) {
                let r = authSecrets(s)
                assert.strictEqual(new Set(r).size, r.length)
            }
            //前提(鑑別力): 此組輸入之最後一個空白之後者與第一個空白之後者確實不同
            assert.notStrictEqual('Scheme tok12345', 'tok12345')
        })

        //§7.3(1) 第 1 列
        it('其他前綴與較長之權杖皆回傳[全文, 權杖]', function() {
            assert.deepStrictEqual(authSecrets('Basic dXNlcjpwYXNz'), ['Basic dXNlcjpwYXNz', 'dXNlcjpwYXNz'])
            assert.deepStrictEqual(authSecrets('Token k9Q2-x_7'), ['Token k9Q2-x_7', 'k9Q2-x_7'])
            assert.deepStrictEqual(authSecrets('X 12345'), ['X 12345', '12345'])
        })

        //§7.3(1) 第 1 列
        //§7.3(1) 第 3 列
        it('權杖長度邊界: 恰4字元列為秘密、3字元不列(有前綴)', function() {
            assert.deepStrictEqual(authSecrets('Bearer wxyz'), ['Bearer wxyz', 'wxyz'])
            assert.deepStrictEqual(authSecrets('Bearer wxy'), [])
            assert.deepStrictEqual(authSecrets('B 1234'), ['B 1234', '1234'])
            assert.deepStrictEqual(authSecrets('B 123'), [])
            //前導空白之邊界: 其後恰4字元列為秘密、3字元不列
            assert.deepStrictEqual(authSecrets(' abc'), [])
        })

        //§7.3(1) 第 2 列
        it('無空白之全文(至少4字元)回傳[全文]', function() {
            assert.deepStrictEqual(authSecrets('abcdef'), ['abcdef'])
            assert.deepStrictEqual(authSecrets('Zq83-k_Tn'), ['Zq83-k_Tn'])
            //前綴字樣本身不含空白時視為全文(不因像前綴而丟棄)
            assert.deepStrictEqual(authSecrets('Bearer'), ['Bearer'])
        })

        //§7.3(1) 第 2 列
        //§7.3(1) 第 3 列
        it('無空白之全文長度邊界: 恰4字元列為秘密、3字元不列', function() {
            assert.deepStrictEqual(authSecrets('abcd'), ['abcd'])
            assert.deepStrictEqual(authSecrets('p4s5'), ['p4s5'])
            assert.deepStrictEqual(authSecrets('abc'), [])
            assert.deepStrictEqual(authSecrets('p4s'), [])
            assert.deepStrictEqual(authSecrets('a'), [])
        })

        //§7.3(1) 第 3 列
        it('Bearer abc(權杖3字元)回傳[]', function() {
            assert.deepStrictEqual(authSecrets('Bearer abc'), [])
        })

        //§7.3(1) 第 3 列
        it('空字串回傳[]', function() {
            assert.deepStrictEqual(authSecrets(''), [])
        })

        //§7.3(1) 第 3 列
        it('只有前綴與空白(權杖為空)回傳[]: 不把前綴當秘密', function() {
            assert.deepStrictEqual(authSecrets('Bearer '), [])
            assert.deepStrictEqual(authSecrets(' '), [])
            assert.deepStrictEqual(authSecrets('Basic  '), [])
        })

        //§7.3(1) 第 3 列
        it('權杖不足4字元者(權杖內之空白計入長度)回傳[]', function() {
            //權杖 'a b' 為3字元(含空白)
            assert.deepStrictEqual(authSecrets('Bearer a b'), [])
            //權杖 'a b c' 為5字元
            assert.deepStrictEqual(authSecrets('Bearer a b c'), ['Bearer a b c', 'a b c'])
            //權杖為2個或3個空白
            assert.deepStrictEqual(authSecrets('Bearer   '), [])
            assert.deepStrictEqual(authSecrets('Bearer    '), [])
        })

        let nonStrings = [
            ['undefined', undefined],
            ['null', null],
            ['數字(8位)', 12345678],
            ['數字0', 0],
            ['NaN', NaN],
            ['布林true', true],
            ['布林false', false],
            ['bigint', 123456789n],
            ['空物件', {}],
            ['帶authorization鍵之物件', { authorization: 'Bearer abcd' }],
            ['空陣列', []],
            ['內含合法字串之陣列', ['Bearer abcd']],
            ['函數', function() {
                return 'Bearer abcd'
            }],
            ['Symbol(有描述)', Symbol('Bearer abcd')],
            ['Symbol(無描述)', Symbol('')],
            ['Symbol.iterator', Symbol.iterator],
            ['String包裝物件', Object('Bearer abcd')],
            ['toString回傳合法字串之物件', {
                toString() {
                    return 'Bearer abcd'
                }
            }],
            ['toString拋錯之物件', {
                toString() {
                    throw new Error('no string')
                }
            }],
            ['valueOf回傳合法字串之物件', {
                valueOf() {
                    return 'Bearer abcd'
                },
                toString: null
            }],
            ['Symbol.toPrimitive回傳合法字串之物件', {
                [Symbol.toPrimitive]() {
                    return 'Bearer abcd'
                }
            }],
            ['Symbol.toPrimitive拋錯之物件', {
                [Symbol.toPrimitive]() {
                    throw new Error('no prim')
                }
            }],
            ['無原型之物件(不可呼叫toString)', Object.assign(Object.create(null), { a: 'Bearer abcd' })],
            ['Uint8Array', new Uint8Array([66, 101, 97, 114, 101, 114, 32, 97, 98, 99, 100])],
            ['Date', new Date(0)]
        ]
        for (let [name, v] of nonStrings) {
            //§7.3(1) 第 4 列
            it(`非字串視為空字串回傳[]且不拋錯: ${name}`, function() {
                assert.deepStrictEqual(authSecrets(v), [])
            })
        }

        //§7.3(1) 第 4 列
        it('非字串: 已撤銷之Proxy回傳[]且不拋錯', function() {
            let pr = Proxy.revocable({}, {})
            pr.revoke()
            let r = authSecrets(pr.proxy)
            //實際值為陣列, 可安全比對; 比對不經Proxy本身
            assert.deepStrictEqual(r, [])
        })

        //§7.3(1) 第 4 列
        it('非字串: 讀取即拋錯之Proxy(任何陷阱皆拋)回傳[]且不拋錯', function() {
            let trap = () => {
                throw new Error('trap')
            }
            let px = new Proxy({}, { get: trap, has: trap, getPrototypeOf: trap, ownKeys: trap })
            let r = authSecrets(px)
            assert.deepStrictEqual(r, [])
        })

        it('回傳值為新陣列: 兩次呼叫之結果不共用同一個陣列, 更動其一不影響另一', function() {
            let a = authSecrets('Bearer abcd')
            let b = authSecrets('Bearer abcd')
            assert.notStrictEqual(a, b)
            a.push('x')
            assert.deepStrictEqual(authSecrets('Bearer abcd'), ['Bearer abcd', 'abcd'])
            assert.deepStrictEqual(b, ['Bearer abcd', 'abcd'])
        })

    })

})
