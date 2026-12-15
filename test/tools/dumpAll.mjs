//dumpAll: 供「某段文字不得出現於診斷、事件或紀錄」類斷言之序列化(測試輔助, 同一份只定義一次)
//  JSON.stringify對Error只印自有可列舉屬性(message、stack為不可列舉, 得{}), 對Symbol、undefined、函數、Map、Set亦省略或印成空,
//  故「JSON.stringify(x).includes(文字)為false」對含Error之物恆真, 斷言形同不存在;
//  此處改以util.inspect(不限深度、陣列長度與字串長度): Error印其stack(含message與cause)、Map與Set印其內容
import { inspect } from 'node:util'


function dumpAll(x) {
    return inspect(x, { depth: null, maxArrayLength: null, maxStringLength: null, breakLength: Infinity, showHidden: false })
}


export default dumpAll
