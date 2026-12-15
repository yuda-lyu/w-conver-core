/**
 * 由authorization(`${tokenType} ${token}`)取得應列為秘密之字串陣列(全文與權杖)
 *
 * 權杖部分(第一個空白之後; 無空白者為全文)至少4字元者才列; 權杖過短或為空時回傳空陣列(不把「Bearer 」等前綴當秘密, 以免一般文字被誤遮); 對任何輸入皆不拋錯
 *
 * @memberof WConvercr
 * @param {*} authorization 輸入authorization, 非字串視為空字串
 * @returns {Array} 回傳秘密字串陣列(0～2項)
 */
function authSecrets(authorization) {
    let tk = typeof authorization === 'string' ? authorization : ''
    let sp = tk.indexOf(' ')
    let tok = sp >= 0 ? tk.slice(sp + 1) : tk
    if (tok.length < 4) {
        return []
    }
    return tok !== tk ? [tk, tok] : [tk]
}


export {
    authSecrets
}
