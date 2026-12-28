//入口: 只有具名匯出(使用端可由'w-conver-core/src/WConvercr.mjs'或各模組檔取用)
//ERR(具名表)為內部使用, 對外只匯出值陣列ERR_CODES
import { PROTOCOL_VERSION, RE_ID, MIN_CHUNK_BYTES, ENVELOPE_TYPES, ERR_CODES, ACK_CODES } from './protocol.mjs'
import { toU8, encodeEnvelope, decodeEnvelope } from './envelope.mjs'
import { splitBytes, maxChunks, sendChunks } from './chunks.mjs'
import { createAssembler } from './assembler.mjs'
import { authSecrets } from './authSecrets.mjs'
import { SESSION_OPT_KEYS, readSessionOpt } from './readSessionOpt.mjs'
import { createServerSession } from './sessionServer.mjs'
import { createClientSession } from './sessionClient.mjs'


export {
    PROTOCOL_VERSION,
    RE_ID,
    MIN_CHUNK_BYTES,
    ENVELOPE_TYPES,
    ERR_CODES,
    ACK_CODES,
    SESSION_OPT_KEYS,
    toU8,
    encodeEnvelope,
    decodeEnvelope,
    splitBytes,
    maxChunks,
    sendChunks,
    createAssembler,
    authSecrets,
    readSessionOpt,
    createServerSession,
    createClientSession
}
