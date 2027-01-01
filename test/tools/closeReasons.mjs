//核心自行傳給conn.close、conn.terminate之原因: 由src之語法樹推導, 供與README所列比對
//  用法: node test/tools/closeReasons.mjs  (印出兩組原因; 有推導不出之站點者離開碼1)
//  作法: 自closeConn(conn, reason, hard)之呼叫起, 沿reason之來源(ERR.<名>、條件式、變數之各次指定、函數參數←其各呼叫處)往回收集
//    hard為true者屬terminate(轉接層未提供terminate時改用close, 故其原因同時計入close); 位於if (參數)之內之呼叫, 只計有給該參數之呼叫處
//    公開函數由轉接層所給之值(如cs.shutdown(code))不在其內: 只收集src內之呼叫處
//  推導不出者(ERR以外之來源、把上列函數當成值傳遞、繞過closeConn直接呼叫conn.close)一律列入unknown, 不靜默略過
//  盲點: 以括號存取呼叫conn['close']、在別的模組另立同名函數
import fs from 'fs'
import path from 'path'
import { fileURLToPath } from 'url'
import { parse } from 'acorn'
import { ERR } from '../../src/protocol.mjs'


const isFn = (n) => ['FunctionDeclaration', 'FunctionExpression', 'ArrowFunctionExpression'].includes(n.type)


//walk, 走訪語法樹並記父節點
function walk(node, parent, fn) {
    if (node === null || typeof node !== 'object') {
        return
    }
    if (Array.isArray(node)) {
        node.forEach((n) => walk(n, parent, fn))
        return
    }
    if (typeof node.type === 'string') {
        node.parent = parent
        fn(node)
        for (let k of Object.keys(node)) {
            if (k !== 'parent') {
                walk(node[k], node, fn)
            }
        }
    }
}


//closeReasons, files為[{ name, text }]; 回傳{ close, terminate, unknown }, 前二者為排序後之原因陣列, unknown為推導不出之站點
function closeReasons(files) {
    let close = new Set()
    let terminate = new Set()
    let unknown = []

    for (let { name, text } of files) {
        let nodes = []
        walk(parse(text, { ecmaVersion: 'latest', sourceType: 'module', locations: true }), null, (n) => nodes.push(n))
        let miss = (n, why) => unknown.push(`${name}:${n.loc.start.line} ${why}`)
        let owner = (n) => { //所在之函數
            let p = n.parent
            while (p !== null && !isFn(p)) {
                p = p.parent
            }
            return p
        }
        let paramAt = (f, v) => f.params.findIndex((p) => p.type === 'Identifier' && p.name === v)

        //scopeOf, 識別字之宣告處: { fn, index }為參數, { exprs }為變數之初值與各次指定
        let scopeOf = (id) => {
            for (let f = owner(id); ; f = owner(f)) {
                if (f !== null && paramAt(f, id.name) >= 0) {
                    return { fn: f, index: paramAt(f, id.name) }
                }
                let decls = nodes.filter((n) => n.type === 'VariableDeclarator' && n.id.type === 'Identifier' && n.id.name === id.name && owner(n) === f)
                if (decls.length > 0) {
                    let sets = nodes.filter((n) => n.type === 'AssignmentExpression' && n.left.type === 'Identifier' && n.left.name === id.name)
                    return { exprs: [...decls.map((n) => n.init), ...sets.map((n) => n.right)].filter((n) => n !== null) }
                }
                if (f === null) {
                    return null
                }
            }
        }

        let done = new Set()

        //trace, 收集一個表達式可能之值; hard為是否terminate
        let trace = (e, hard) => {
            if (e.type === 'MemberExpression' && e.object.name === 'ERR' && !e.computed && e.property.name in ERR) {
                close.add(ERR[e.property.name])
                if (hard) {
                    terminate.add(ERR[e.property.name])
                }
                return
            }
            if (e.type === 'ConditionalExpression') {
                trace(e.consequent, hard)
                trace(e.alternate, hard)
                return
            }
            if (e.type === 'Literal' && e.value === null) {
                return //尚未有原因之初值
            }
            let s = e.type === 'Identifier' ? scopeOf(e) : null
            if (s === null) {
                miss(e, `來源不是ERR之成員: ${text.slice(e.start, e.end)}`)
                return
            }
            if (s.exprs) {
                let key = `${e.name}@${s.exprs.map((n) => n.start).join()}:${hard}`
                if (!done.has(key)) {
                    done.add(key)
                    s.exprs.forEach((n) => trace(n, hard))
                }
                return
            }
            callsOf(s.fn, e).forEach((c) => {
                sink(c, s.index, hard)
            })
        }

        //callsOf, 具名函數f之各呼叫處; at(f內之節點)位於if (參數)之內者, 只取有給該參數之呼叫處
        let callsOf = (f, at) => {
            if (f.type !== 'FunctionDeclaration') {
                miss(at, '來源為無名函數之參數')
                return []
            }
            let need = -1
            for (let n = at; n !== f; n = n.parent) {
                if (n.parent.type === 'IfStatement' && n.parent.consequent === n && n.parent.test.type === 'Identifier') {
                    need = Math.max(need, paramAt(f, n.parent.test.name))
                }
            }
            return usesOf(f.id.name).filter((c) => c.arguments.length > need)
        }

        //usesOf, 以名稱呼叫之各處; 當成值傳遞者(非呼叫、非宣告、非物件之簡寫成員)列入unknown
        let usesOf = (fnName) => {
            let r = []
            for (let n of nodes) {
                if (n.type !== 'Identifier' || n.name !== fnName || isFn(n.parent) || n.parent.type === 'Property' || n.parent.type === 'MemberExpression') {
                    continue
                }
                if (n.parent.type === 'CallExpression' && n.parent.callee === n) {
                    r.push(n.parent)
                }
                else {
                    miss(n, `${fnName}被當成值傳遞`)
                }
            }
            return r
        }

        //sink, 呼叫處c之第index個引數為原因; hard: true、false, 或數字(由c之該序引數決定)
        let sink = (c, index, hard) => {
            let key = `${c.start}:${index}:${hard}`
            if (done.has(key)) {
                return
            }
            done.add(key)
            if (c.arguments.length <= index) {
                miss(c, '未給原因')
                return
            }
            if (typeof hard !== 'number') {
                trace(c.arguments[index], hard)
                return
            }
            let h = c.arguments[hard]
            if (h === undefined || (h.type === 'Literal' && typeof h.value === 'boolean')) {
                trace(c.arguments[index], h !== undefined && h.value)
                return
            }
            //hard與原因皆為所在函數之參數者, 一併由其各呼叫處決定
            let sh = h.type === 'Identifier' ? scopeOf(h) : null
            let e = c.arguments[index]
            let se = e.type === 'Identifier' ? scopeOf(e) : null
            if (sh === null || se === null || sh.fn === undefined || sh.fn !== se.fn) {
                miss(c, 'hard之來源不明')
                return
            }
            callsOf(sh.fn, c).forEach((x) => sink(x, se.index, sh.index))
        }

        usesOf('closeConn').forEach((c) => sink(c, 1, 2))
        for (let n of nodes) {
            if (n.type === 'MemberExpression' && !n.computed && ['close', 'terminate'].includes(n.property.name)) {
                let f = owner(n)
                while (f !== null && f.type === 'ArrowFunctionExpression') { //closeConn內以箭頭函數包住者(交由pm2resolve呼叫)仍屬closeConn
                    f = owner(f)
                }
                if (f === null || f.id === null || f.id === undefined || f.id.name !== 'closeConn') {
                    miss(n, `繞過closeConn: ${text.slice(n.start, n.end)}`)
                }
            }
        }
    }

    return { close: [...close].sort(), terminate: [...terminate].sort(), unknown }
}


//srcFiles, 讀取src之全部模組
function srcFiles() {
    let dir = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '..', 'src')
    return fs.readdirSync(dir).filter((n) => n.endsWith('.mjs')).map((n) => ({ name: n, text: fs.readFileSync(path.join(dir, n), 'utf8') }))
}


if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    let r = closeReasons(srcFiles())
    console.log(JSON.stringify(r, null, 2))
    process.exitCode = r.unknown.length > 0 ? 1 : 0
}


export { closeReasons, srcFiles }
