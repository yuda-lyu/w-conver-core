//行為表逐列盤點: 核對 test/tools/rows.txt 之每一列皆有測試標註、且測試之標註皆在清單內
//  標註格式(寫在測試檔之註解): §7.3(n) 第 k 列    (n為行為表編號, k為該表之列序)
//  清單格式(rows.txt): 行為表(n)-k <Tab> 說明
//  用法: node test/tools/checkRows.mjs  (離開碼0為全部對上, 1為有缺漏或多餘之標註)
import fs from 'fs'
import path from 'path'
import { fileURLToPath } from 'url'


const ROW_LINE = /^行為表\((\d+)\)-(\d+)\t(.+)$/
const TAG = /§7\.3\((\d+)\)\s*第\s*(\d+)\s*列/g


//parseRows, 解析清單文字, 回傳 { rows: Map(鍵 'n-k' → 說明), bad: 不合格式之非註解行 }
function parseRows(text) {
    let rows = new Map()
    let bad = []
    for (let line of String(text).split(/\r?\n/)) {
        if (line.trim() === '' || line.startsWith('#')) {
            continue
        }
        let m = ROW_LINE.exec(line)
        if (m === null) {
            bad.push(line)
            continue
        }
        let key = `${Number(m[1])}-${Number(m[2])}`
        if (rows.has(key)) {
            bad.push(line)
            continue
        }
        rows.set(key, m[3])
    }
    return { rows, bad }
}


//scanTags, 掃描一份測試檔文字, 回傳其標註之鍵(去重)
function scanTags(text) {
    let r = new Set()
    for (let m of String(text).matchAll(TAG)) {
        r.add(`${Number(m[1])}-${Number(m[2])}`)
    }
    return r
}


//diffRows, 比對: files為[{ name, text }]; 回傳 { missing: 清單內而無測試者, unknown: 測試標註而不在清單者(含檔名), covered: Map(鍵 → 檔名陣列) }
function diffRows(rowsText, files) {
    let { rows, bad } = parseRows(rowsText)
    let covered = new Map()
    let unknown = []
    for (let f of files) {
        for (let key of scanTags(f.text)) {
            if (!rows.has(key)) {
                unknown.push({ key, file: f.name })
                continue
            }
            if (!covered.has(key)) {
                covered.set(key, [])
            }
            covered.get(key).push(f.name)
        }
    }
    let missing = [...rows.keys()].filter((k) => !covered.has(k))
    return { total: rows.size, missing, unknown, covered, bad }
}


//checkDir, 讀 testDir 下之 rows.txt(tools/rows.txt)與全部 *.test.mjs 後比對
function checkDir(testDir) {
    let rowsText = fs.readFileSync(path.join(testDir, 'tools', 'rows.txt'), 'utf8')
    let files = fs.readdirSync(testDir)
        .filter((n) => n.endsWith('.test.mjs'))
        .sort()
        .map((n) => ({ name: n, text: fs.readFileSync(path.join(testDir, n), 'utf8') }))
    return diffRows(rowsText, files)
}


function main() {
    let testDir = path.join(path.dirname(fileURLToPath(import.meta.url)), '..')
    let r = checkDir(testDir)
    console.log(`rows=${r.total} covered=${r.covered.size} missing=${r.missing.length} unknown=${r.unknown.length} bad=${r.bad.length}`)
    for (let k of r.missing) {
        console.log(`missing: 行為表(${k.split('-')[0]})-${k.split('-')[1]}`)
    }
    for (let u of r.unknown) {
        console.log(`unknown: ${u.key} in ${u.file}`)
    }
    for (let b of r.bad) {
        console.log(`bad: ${b}`)
    }
    process.exitCode = r.missing.length + r.unknown.length + r.bad.length > 0 ? 1 : 0
}


if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    main()
}


export { parseRows, scanTags, diffRows, checkDir }
