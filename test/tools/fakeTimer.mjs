//假時鐘: 供單元測試注入(opt.timer、o.timer), 以advance(ms)推進虛擬時間並依到期時刻順序觸發
function createFakeTimer() {
    let now = 0
    let seq = 0
    let tasks = new Map() //id -> { at, fn, seq }

    function setTimeout(fn, ms) {
        seq += 1
        let id = seq
        tasks.set(id, { at: now + Math.max(0, ms), fn, seq: id })
        return id
    }

    function clearTimeout(id) {
        tasks.delete(id)
    }

    function advance(ms) {
        let end = now + ms
        while (true) {
            let due = [...tasks.entries()].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at || a[1].seq - b[1].seq)
            if (due.length === 0) {
                break
            }
            let [id, t] = due[0]
            tasks.delete(id)
            now = t.at
            t.fn()
        }
        now = end
    }

    return {
        setTimeout,
        clearTimeout,
        advance,
        now: () => now,
        pending: () => tasks.size,
    }
}


export default createFakeTimer
