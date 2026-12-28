//廣播工作量之計數: 以精確涵蓋(node:inspector)計pushAll(給cbProgress)期間全部模組各程式區塊之執行次數, 不以耗時判斷
//  用法: node test/tools/pushAllCost.mjs <連線數> ...  (標準輸出為JSON陣列, 每元素{ conns, chunks, progress, count })
//  涵蓋須於受測函數第一次執行之前啟動(執行過才啟動者次數不準), 故須於獨立子行程執行, 且受測模組於啟動後才載入
//  盲點: 內建函數自身之走訪(如indexOf、陣列展開)不計入; 交給內建函數之回呼(如reduce)計入
import { Session } from 'node:inspector'


let session = new Session()
session.connect()
let post = (method, params) => new Promise((resolve, reject) => {
    session.post(method, params, (err, r) => err ? reject(err) : resolve(r))
})
await post('Profiler.enable')
await post('Profiler.startPreciseCoverage', { callCount: true, detailed: true })

let { default: evem } = await import('wsemi/src/evem.mjs')
let { default: getOptReader } = await import('wsemi/src/getOptReader.mjs')
let { readSessionOpt, createServerSession } = await import('../../src/WConvercr.mjs')


//take, 取出並歸零計數, 回傳本工具以外各模組之區塊執行次數合計
async function take() {
    let { result } = await post('Profiler.takePreciseCoverage')
    let n = 0
    for (let s of result) {
        if (s.url.startsWith('file:') && s.url !== import.meta.url) {
            for (let f of s.functions) {
                for (let r of f.ranges) {
                    n += r.count
                }
            }
        }
    }
    return n
}


async function run(conns) {
    let po = readSessionOpt(getOptReader('s', { chunkBytes: 16384, funLog: () => {} }), 'server')
    let ss = createServerSession({ po, wo: evem() })
    let sent = 0
    for (let i = 0; i < conns; i++) {
        ss.attach({
            id: `c${i}`,
            sendChunk: (meta, bytes, ackCb) => {
                sent += 1
                queueMicrotask(() => ackCb({ ok: true }))
            },
            sendControl: () => {},
            close: () => {},
        }, { verified: true })
    }
    let progress = 0
    await take() //歸零: 不計登錄連線之工作量
    await ss.pushAll('x'.repeat(16384 * 5), () => {
        progress += 1
    })
    let count = await take()
    ss.stopSessions()
    return { conns, chunks: sent / conns, progress, count }
}


let r = []
for (let v of process.argv.slice(2)) {
    r.push(await run(Number(v)))
}
console.log(JSON.stringify(r))
session.disconnect()
