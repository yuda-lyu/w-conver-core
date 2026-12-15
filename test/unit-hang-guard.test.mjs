import assert from 'assert'
import path from 'path'
import { spawnSync } from 'child_process'
import { fileURLToPath } from 'url'


//限時情境之守門: 客戶端會期之等待迴圈(排隊中之呼叫等hello、取權杖、編碼、送出)若被改成不讓出事件迴圈之同步無窮迴圈,
//同行程之mocha會被凍住而無從以紅案現形(只剩逾時); 故情境(test/tools/hangScenario.mjs)於子行程執行, 以spawnSync之限時判懸置


const SCENARIO = path.join(path.dirname(fileURLToPath(import.meta.url)), 'tools', 'hangScenario.mjs')
const NAMES = [
    'queued-then-hello', 'queued-across-reconnect', 'getToken-fails', 'closed-while-getting-token',
    'unserializable-input', 'abort-while-queued', 'bad-hello-settles-queue',
]


describe('unit-hang-guard', function() {

    it('排隊、取權杖、編碼、送出之情境於子行程限時內完成(不得同步懸置), 且各情境之落定值正確', function() {
        this.timeout(60000)
        let r = spawnSync(process.execPath, [SCENARIO], { encoding: 'utf8', timeout: 15000, windowsHide: true })
        assert.strictEqual(r.error, undefined, `子行程未於限時內結束(同步懸置?): ${String(r.error)}`)
        assert.strictEqual(r.status, 0, `子行程離開碼: ${r.status}\n${r.stderr}`)
        assert.deepStrictEqual(r.stdout.trim().split(/\r?\n/), [...NAMES.map((n) => `OK ${n}`), 'DONE'])
    })

})
