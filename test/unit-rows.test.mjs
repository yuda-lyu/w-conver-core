import assert from 'assert'
import path from 'path'
import { fileURLToPath } from 'url'
import { parseRows, scanTags, diffRows, checkDir } from './tools/checkRows.mjs'


//行為表逐列盤點: 清單內之每一列皆有測試標註, 測試之標註皆在清單內; 並以植入之缺漏/多餘驗盤點工具本身有鑑別力
//本檔以tag()組出標註字串, 使本檔之原始碼不含字面標註(否則會被盤點掃到)

const TEST_DIR = path.dirname(fileURLToPath(import.meta.url))
const ROWS = '#註解\n行為表(1)-1\t甲\n行為表(1)-2\t乙\n行為表(2)-1\t丙\n'


function tag(n, k) {
    return `§7.3(${n}) 第 ${k} 列`
}


describe('unit-rows', function() {

    it('parseRows: 註解與空行略過, 鍵為 n-k, 重複與壞行列入bad', () => {
        let r = parseRows(`${ROWS}\n行為表(1)-1\t重複\n亂寫\n`)
        assert.deepStrictEqual([...r.rows.keys()], ['1-1', '1-2', '2-1'])
        assert.deepStrictEqual(r.bad, ['行為表(1)-1\t重複', '亂寫'])
    })

    it('scanTags: 容許空白寬窄, 去重, 只認標註格式', () => {
        let s = scanTags(`//${tag(1, 1)}\n// §7.3(2)第3列 and ${tag(1, 1)}\n// 7.3(9) 第 9 列\n// §7.3(x) 第 1 列`)
        assert.deepStrictEqual([...s].sort(), ['1-1', '2-3'])
    })

    it('diffRows: 全部對上 → 無缺漏無多餘', () => {
        let r = diffRows(ROWS, [{ name: 'a', text: `${tag(1, 1)} ${tag(1, 2)}` }, { name: 'b', text: tag(2, 1) }])
        assert.deepStrictEqual(r.missing, [])
        assert.deepStrictEqual(r.unknown, [])
        assert.strictEqual(r.total, 3)
        assert.deepStrictEqual(r.covered.get('2-1'), ['b'])
    })

    it('diffRows: 植入缺漏(少一列)與多餘(不在清單之標註)皆被抓到', () => {
        let r = diffRows(ROWS, [{ name: 'a', text: `${tag(1, 1)} ${tag(3, 1)}` }])
        assert.deepStrictEqual(r.missing, ['1-2', '2-1'])
        assert.deepStrictEqual(r.unknown, [{ key: '3-1', file: 'a' }])
    })

    it('diffRows: 同一列由多檔標註時全部列出', () => {
        let r = diffRows(ROWS, [{ name: 'a', text: tag(1, 1) }, { name: 'b', text: tag(1, 1) }])
        assert.deepStrictEqual(r.covered.get('1-1'), ['a', 'b'])
    })

    it('checkDir: 本套件之行為表每一列皆有測試, 無多餘之標註, 清單無壞行', () => {
        let r = checkDir(TEST_DIR)
        assert.strictEqual(r.total, 95, '清單列數(各表列數之和)')
        assert.deepStrictEqual(r.missing, [], '缺測試之列')
        assert.deepStrictEqual(r.unknown, [], '不在清單之標註')
        assert.deepStrictEqual(r.bad, [], '清單壞行')
    })

})
