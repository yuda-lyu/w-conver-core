//核對建置產物(dist之UMD)以require載入後之具名匯出與src入口完全相同(只比名稱與型別)
//  用法: node toolg/gDistRollup.mjs && node test/tools/checkDist.mjs  (離開碼0為相同, 1為不同, 2為dist不存在)
import fs from 'fs'
import path from 'path'
import { createRequire } from 'module'
import { fileURLToPath } from 'url'
import * as S from '../../src/WConvercr.mjs'


const root = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '..')
const file = path.join(root, 'dist', 'w-convercr.umd.js')

if (!fs.existsSync(file)) {
    console.log('dist不存在, 請先執行 node toolg/gDistRollup.mjs')
    process.exit(2)
}

const D = createRequire(import.meta.url)(file)
const want = Object.keys(S).sort()
const got = Object.keys(D).sort()
const missing = want.filter((k) => !got.includes(k))
const extra = got.filter((k) => !want.includes(k))
const kinds = want.filter((k) => got.includes(k) && typeof S[k] !== typeof D[k])
console.log(`src=${want.length} dist=${got.length} missing=${JSON.stringify(missing)} extra=${JSON.stringify(extra)} typeDiff=${JSON.stringify(kinds)}`)
process.exitCode = missing.length + extra.length + kinds.length > 0 ? 1 : 0
