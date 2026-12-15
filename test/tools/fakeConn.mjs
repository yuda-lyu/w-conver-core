//假傳輸: 供會期層(createServerSession、createClientSession)之單元測試; 全部以記憶體與假時鐘驅動, 不開真埠
//  mkPo: 以wsemi getOptReader讀opt並經readSessionOpt取得po
//  idle: 讓出事件迴圈一輪(排空全部微任務; 測試不依賴真實時間)
//  chunksOf: 把封套切片為依序之{ meta, bytes }(供手動餵片)
//  mkServer、mkClient: 單獨建一端會期(附事件與trace紀錄、假時鐘); feed: 把封套依序餵給onChunk並收集ack
//  createFakeConn: 單端假連線(記錄會期層對conn之全部呼叫, 可注入行為)
//  createLink: 一對以記憶體相連之兩端會期(伺服端與客戶端), 可同步或非同步投遞、攔截、斷線與重連
//  useViolationCheck: 於測試檔(describe內)呼叫一次, 每案之後檢查經本夾具建立之會期所發出之 protocol-violation trace 皆帶屬 ERR_CODES 之 code 與正整數 count
import assert from 'node:assert'
import evem from 'wsemi/src/evem.mjs'
import getOptReader from 'wsemi/src/getOptReader.mjs'
import { readSessionOpt, createServerSession, createClientSession, encodeEnvelope, splitBytes, ERR_CODES } from '../../src/WConvercr.mjs'
import createFakeTimer from './fakeTimer.mjs'


//經本夾具建立之會期所發出之全部 protocol-violation trace(同一程序內), 供 useViolationCheck 於每案之後統一檢查
let violations = []


//tap, 夾具之 trace 函數: 照常記入陣列 arr(元素為 { type, ...info }), 並另記 protocol-violation 之內容
function tap(arr) {
    return (type, info) => {
        if (type === 'protocol-violation') {
            violations.push(info)
        }
        arr.push({ type, ...info })
    }
}


//useViolationCheck, 於測試檔頂層呼叫一次: 每案之後檢查該案內發出之每一筆 protocol-violation trace 皆帶屬 ERR_CODES 之 code 與正整數 count
//  (計違規之站點共 13 處, 其 code 由各站點傳入; 任一站點誤傳 undefined 或非詞彙之值者, 於觸發它之任一案現形, 不必每站點各補一案逐字斷言)
function useViolationCheck() {
    beforeEach(function() {
        violations = []
    })
    afterEach(function() {
        let vs = violations
        violations = []
        for (let v of vs) {
            assert.ok(v !== null && typeof v === 'object' && ERR_CODES.includes(v.code) && Number.isInteger(v.count) && v.count >= 1, `protocol-violation 之 trace 須帶屬 ERR_CODES 之 code 與正整數 count: ${String(JSON.stringify(v))}`)
        }
    })
}


function mkPo(side, opt = {}) {
    return readSessionOpt(getOptReader('test', opt), side)
}


function idle() {
    return new Promise((resolve) => setImmediate(resolve))
}


function chunksOf(env, chunkBytes = 16384, id = env.id) {
    let enc = encodeEnvelope(env)
    let ps = splitBytes(enc.bytes, chunkBytes)
    return ps.map((p, seq) => ({ meta: { id, seq, total: ps.length }, bytes: p }))
}


//mkServer, 單獨建伺服端會期(不含客戶端), o可含: opt(readSessionOpt之opt)、po、timer、extra(併入createServerSession之o, 如diag、trace)
//  回傳 { ss, wo, timer, po, ev, tr }: ev為事件紀錄([名稱, ...參數]), tr為trace紀錄({ type, ...info })
function mkServer(o = {}) {
    let timer = o.timer || createFakeTimer()
    let po = o.po || mkPo('server', { funLog: () => {}, ...(o.opt || {}) })
    let wo = evem()
    let ev = []
    let tr = []
    for (let n of ['error', 'connChange', 'clientPush']) {
        wo.on(n, (...a) => ev.push([n, ...a]))
    }
    let ss = createServerSession({ po, wo, timer, trace: tap(tr), ...(o.extra || {}) })
    return { ss, wo, timer, po, ev, tr }
}


//mkClient, 單獨建客戶端會期(不含伺服端), o同mkServer(extra併入createClientSession之o)
function mkClient(o = {}) {
    let timer = o.timer || createFakeTimer()
    let po = o.po || mkPo('client', { funLog: () => {}, ...(o.opt || {}) })
    let wo = evem()
    let ev = []
    let tr = []
    for (let n of ['error', 'connOpen', 'connClose', 'serverPush', 'connReconnect']) {
        wo.on(n, (...a) => ev.push([n, ...a]))
    }
    let cs = createClientSession({ po, wo, timer, trace: tap(tr), ...(o.extra || {}) })
    return { cs, wo, timer, po, ev, tr }
}


//feed, 把封套(或已切好之片陣列)依序餵給處理器之onChunk(meta, bytes, ack), 回傳收到之ack陣列; chunkBytes預設16384
function feed(onChunk, envOrChunks, chunkBytes = 16384) {
    let cs = Array.isArray(envOrChunks) ? envOrChunks : chunksOf(envOrChunks, chunkBytes)
    let acks = []
    for (let c of cs) {
        onChunk(c.meta, c.bytes, (r) => acks.push(r))
    }
    return acks
}


//createFakeConn, over可含: id、address、query、headers、peerChunkBytes(連線屬性), sendChunk/sendControl/close/terminate(注入之行為, 回傳值即conn之回傳值), noTerminate(不提供terminate)
function createFakeConn(over = {}) {
    let r = { sent: [], controls: [], closes: [], terminates: [], conn: null }
    let conn = {
        id: over.id === undefined ? 'k1' : over.id,
        sendChunk: (meta, bytes, ackCb) => {
            r.sent.push({ meta, bytes, ackCb })
            return over.sendChunk ? over.sendChunk(meta, bytes, ackCb, r) : true
        },
        sendControl: (obj) => {
            r.controls.push(obj)
            return over.sendControl ? over.sendControl(obj, r) : undefined
        },
        close: (reason) => {
            r.closes.push(reason)
            return over.close ? over.close(reason, r) : undefined
        },
    }
    if (over.noTerminate !== true) {
        conn.terminate = (reason) => {
            r.terminates.push(reason)
            return over.terminate ? over.terminate(reason, r) : undefined
        }
    }
    for (let k of ['address', 'query', 'headers', 'peerChunkBytes']) {
        if (over[k] !== undefined) {
            conn[k] = over[k]
        }
    }
    r.conn = conn
    return r
}


//createLink, o可含: server、client(readSessionOpt之opt)、sPo、cPo(直接給po)、noTrace、timer、sync(true為同步投遞: 片與ack於呼叫內即抵達對端, 否則以微任務投遞)、handle(sendChunk之回傳: 'release'(預設, 回{ release })、'undefined'、'true'、'nonfn'(release非函數))、noTerminate
function createLink(o = {}) {
    let timer = o.timer || createFakeTimer()
    let sync = o.sync === true
    let handle = o.handle === undefined ? 'release' : o.handle
    //片長預設取最小值(16384), 使稍大之訊息即為多片; 診斷預設靜音
    let sPo = o.sPo || mkPo('server', { chunkBytes: 16384, funLog: () => {}, ...(o.server || {}) })
    let cPo = o.cPo || mkPo('client', { chunkBytes: 16384, funLog: () => {}, ...(o.client || {}) })
    let wsrv = evem()
    let wcli = evem()
    let ev = { s: [], c: [] }
    let tr = { s: [], c: [] }
    for (let n of ['error', 'connChange', 'clientPush']) {
        wsrv.on(n, (...a) => ev.s.push([n, ...a]))
    }
    for (let n of ['error', 'connOpen', 'connClose', 'serverPush', 'connReconnect']) {
        wcli.on(n, (...a) => ev.c.push([n, ...a]))
    }
    //o.noTrace為true時不注入trace(改走po.onTrace), 供驗證onTrace路徑
    let ss = createServerSession({ po: sPo, wo: wsrv, timer, ...(o.noTrace === true ? {} : { trace: tap(tr.s) }) })
    let cs = createClientSession({ po: cPo, wo: wcli, timer, ...(o.noTrace === true ? {} : { trace: tap(tr.c) }) })
    let link = {
        timer,
        ss,
        cs,
        wsrv,
        wcli,
        sPo,
        cPo,
        ev,
        tr,
        up: false,
        gen: 0,
        sh: null,
        n: 0,
        c2s: [], //客戶端送往伺服端之片(依序)
        s2c: [], //伺服端送往客戶端之片
        hook: { c2s: null, s2c: null }, //攔截: (rec) => true 表示已自行處置(不投遞)
        closed: [], //連線被本端關閉之紀錄 { by, reason, hard }
        released: 0,
        idle,
    }

    let later = (fn) => {
        if (sync) {
            fn()
        }
        else {
            queueMicrotask(fn)
        }
    }

    let mkHandle = () => {
        if (handle === 'release') {
            return {
                release: () => {
                    link.released += 1
                }
            }
        }
        if (handle === 'undefined') {
            return undefined
        }
        if (handle === 'true') {
            return true
        }
        return { release: 'not a function' }
    }

    let send = (dir, gen, meta, bytes, ackCb) => {
        if (!link.up || gen !== link.gen) {
            return false
        }
        let rec = { meta, bytes, ackCb }
        link[dir].push(rec)
        let hook = link.hook[dir]
        if (hook && hook(rec) === true) {
            return mkHandle()
        }
        later(() => {
            if (!link.up || gen !== link.gen) {
                return
            }
            let ack = (r) => later(() => {
                if (link.up && gen === link.gen) {
                    ackCb(r)
                }
            })
            if (dir === 'c2s') {
                link.sh.onChunk(meta, bytes, ack)
            }
            else {
                cs.onChunk(meta, bytes, ack)
            }
        })
        return mkHandle()
    }

    let down = (by, gen, reason, hard) => {
        if (!link.up || gen !== link.gen) {
            return
        }
        link.up = false
        link.closed.push({ by, reason, hard })
        let sh = link.sh
        later(() => {
            sh.onClose()
            if (gen !== link.gen) {
                return
            }
            if (by === 'server' && reason === 'permission denied') {
                cs.onDenied() //握手被拒: 轉接層通報客戶端永久關閉
            }
            else {
                cs.onDisconnect({ reason, code: by === 'server' ? 'disconnected by server' : 'disconnected' })
            }
        })
    }

    //connect, 傳輸連上(verified為true者伺服端以已驗證模式登錄, 不經客戶端hello)
    link.connect = (opt = {}) => {
        link.gen += 1
        link.n += 1
        let gen = link.gen
        link.up = true
        let sc = {
            id: opt.id || `c${link.n}`,
            address: '10.0.0.1',
            query: { q: 1 },
            headers: { h: 1 },
            sendChunk: (meta, bytes, ackCb) => send('s2c', gen, meta, bytes, ackCb),
            sendControl: (obj) => {
                later(() => {
                    if (!link.up || gen !== link.gen) {
                        return
                    }
                    if (obj.t === 'hello') {
                        cs.onHello(obj)
                    }
                    else if (obj.t === 'partial expired') {
                        cs.onPartialExpired(obj.id)
                    }
                })
            },
            close: (reason) => down('server', gen, reason, false),
        }
        if (o.noTerminate !== true) {
            sc.terminate = (reason) => down('server', gen, reason, true)
        }
        let cc = {
            sendChunk: (meta, bytes, ackCb) => send('c2s', gen, meta, bytes, ackCb),
            close: (reason) => down('client', gen, reason, false),
        }
        if (o.noTerminate !== true) {
            cc.terminate = (reason) => down('client', gen, reason, true)
        }
        link.sc = sc
        link.cc = cc
        cs.onConnect(cc)
        link.sh = ss.attach(sc, { verified: opt.verified === true })
        if (opt.verified !== true) {
            cs.getAuthorization().then((authorization) => {
                if (link.up && gen === link.gen) {
                    link.sh.onHello({ ...cs.hello(), authorization })
                }
            }, () => {})
        }
    }

    //drop, 傳輸中斷(非任一端主動關閉): 兩端各得onClose與onDisconnect
    link.drop = (code = 'disconnected') => {
        if (!link.up) {
            return
        }
        link.up = false
        link.sh.onClose()
        cs.onDisconnect({ reason: 'disconnected', code })
    }

    //settle, 讓出事件迴圈n輪(排空微任務與非同步續行)
    link.settle = async(n = 10) => {
        for (let i = 0; i < n; i++) {
            await idle()
        }
    }

    return link
}


export { mkPo, idle, chunksOf, mkServer, mkClient, feed, createFakeConn, createLink, useViolationCheck }
