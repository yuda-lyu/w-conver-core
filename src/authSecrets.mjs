/**
 * 由authorization(`${tokenType} ${token}`)取得應列為秘密之字串陣列(全文、第一個空白之後者與最後一個空白之後者)
 *
 * 權杖部分(第一個空白之後; 無空白者為全文)至少4字元者才列; 權杖過短或為空時回傳空陣列(不把「Bearer 」等前綴當秘密, 以免一般文字被誤遮); tokenType內含空白(如'My Scheme')時, 第一個空白之後者為'Scheme <權杖>', 故另列最後一個空白之後者(單獨出現之權杖, 同樣至少4字元); 回傳值去重; 對任何輸入皆不拋錯
 *
 * @memberof WConvercr
 * @param {*} authorization 輸入authorization, 非字串視為空字串
 * @returns {Array} 回傳秘密字串陣列(0～3項)
 */
function authSecrets(authorization) {
    let tk = typeof authorization === 'string' ? authorization : ''
    let sp = tk.indexOf(' ')
    let tok = sp >= 0 ? tk.slice(sp + 1) : tk
    if (tok.length < 4) {
        return []
    }
    let r = tok !== tk ? [tk, tok] : [tk]
    let last = tk.slice(tk.lastIndexOf(' ') + 1)
    if (last.length >= 4 && r.indexOf(last) < 0) {
        r.push(last)
    }
    return r
}


export {
    authSecrets
}
