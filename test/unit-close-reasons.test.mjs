import assert from 'assert/strict'
import fs from 'fs'
import path from 'path'
import { fileURLToPath } from 'url'
import { closeReasons, srcFiles } from './tools/closeReasons.mjs'


//守門: README〈匯出之常數〉所列「核心自己會傳給conn.close、conn.terminate之原因」與src實際會傳者相同


const README = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'README.md')


//listOf, 取README內兩個標記之間以`'...'`列出之詞彙(排序)
function listOf(text, from, to) {
    let i = text.indexOf(from)
    let j = text.indexOf(to, i)
    assert.ok(i >= 0 && j > i, `README須有「${from}」至「${to}」之列舉`)
    assert.equal(text.indexOf(from, i + 1), -1, `「${from}」須只有一處`)
    return [...text.slice(i, j).matchAll(/`'([^'`]+)'`/g)].map((m) => m[1]).sort()
}


//edit, 改寫一個原始檔之文字(錨點須恰一處), 其餘照舊
function edit(name, from, to) {
    return srcFiles().map((f) => {
        if (f.name !== name) {
            return f
        }
        assert.equal(f.text.split(from).length, 2, `錨點須恰一處: ${from}`)
        return { name, text: f.text.replace(from, () => to) }
    })
}


describe('unit-close-reasons', function() {

    it('README所列之原因與src實際會傳者相同(conn.close、conn.terminate), 且src無推導不出之站點', () => {
        let files = srcFiles()
        assert.ok(files.some((f) => f.name === 'sessionServer.mjs') && files.some((f) => f.name === 'sessionClient.mjs'))
        let r = closeReasons(files)
        assert.deepEqual(r.unknown, [])
        let text = fs.readFileSync(README, 'utf8')
        assert.deepEqual(listOf(text, '核心自己會傳者為', '另外`cs.shutdown(code)`'), r.close)
        assert.deepEqual(listOf(text, '傳給`conn.terminate`者為', '。'), r.terminate)
        //換行為CRLF者結果相同
        assert.deepEqual(closeReasons(files.map((f) => ({ name: f.name, text: f.text.replace(/\r?\n/g, '\r\n') }))), r)
    })

    it('推導之鑑別力: 於src植入或移除一個原因者結果隨之改變', () => {
        let base = closeReasons(srcFiles())
        let add = (list, v) => [...list, v].sort()
        //直接呼叫
        let r = closeReasons(edit('sessionServer.mjs', 'closeConn(conn, ERR.DISCONNECTED_BY_SERVER)', 'closeConn(conn, ERR.SERVER_BUSY)'))
        assert.deepEqual(r.close, add(base.close.filter((v) => v !== 'disconnected by server'), 'server busy'))
        assert.deepEqual(r.unknown, [])
        //經函數參數, 且為terminate
        r = closeReasons(edit('sessionServer.mjs', 'dropConn(st, ERR.TIMEOUT, true)', 'dropConn(st, ERR.ABORTED, true)'))
        assert.deepEqual([r.close, r.terminate, r.unknown], [add(base.close, 'aborted'), add(base.terminate, 'aborted'), []])
        //經變數之條件式
        r = closeReasons(edit('sessionClient.mjs', 'authFailed ? ERR.GET_TOKEN_FAILED : code', 'code'))
        assert.deepEqual(r.close, base.close.filter((v) => v !== 'getToken failed'))
        //位於if (參數)之內者, 只計有給該參數之呼叫處
        r = closeReasons(edit('sessionClient.mjs', 'disconnectCore(reason, code)', 'disconnectCore(ERR.ABORTED, code)'))
        assert.deepEqual(r, base)
        r = closeReasons(edit('sessionClient.mjs', 'disconnectCore(reason, code)', 'disconnectCore(ERR.ABORTED, code, true)'))
        assert.deepEqual([r.close, r.terminate], [add(base.close, 'aborted'), add(base.terminate, 'aborted')])
    })

    it('推導不出者列入unknown而不略過: 字面值、外來值、函數當成值傳遞、繞過closeConn', () => {
        for (let to of [
            `closeConn(conn, 'closed')`,
            'closeConn(conn, c.reason)',
            'closeConn(conn, outside)',
            'closeConn(conn)',
            'closeConn(conn, ERR.CLOSED, c.hard)',
            'run(closeConn)',
            `conn.close('closed')`,
            `run(() => conn.close('closed'))`,
        ]) {
            let r = closeReasons(edit('sessionServer.mjs', 'closeConn(conn, ERR.DISCONNECTED_BY_SERVER)', to))
            assert.equal(r.unknown.length, 1, `${to}: ${r.unknown.join('; ')}`)
            assert.match(r.unknown[0], /^sessionServer\.mjs:\d+ /)
        }
    })

})
