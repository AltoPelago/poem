/** Explicit per-route binding. Never infer a version from bytes or retry another codec. */
import { AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, type TelexRecord } from '@altopelago/aeon-aes';
import {
    decodeMessage, decodeEnvelope, encodeMessage, envelopeRecords, InvalidMessage,
    checkValueLengths, limits, ONE_WAY_POLICY, type BodyRecord, type DecodedMessage, type EncodableMessage,
} from './poem.js';
import { MEDIA_TYPE } from './http.js';
import { WEBSOCKET_SUBPROTOCOL } from './websocket.js';

export const MEDIA_TYPE_V2 = 'application/vnd.aeon.poem-experiment.v2+telex';
export const WEBSOCKET_SUBPROTOCOL_V2 = 'poem.telex.v2';
const options = Object.freeze({ ...limits, nodes: 'indexed' as const });
const context = Object.freeze({ profile: COMPLETE_AES_PROFILE, projection: AEON_DOCUMENT_PROJECTION });
type Document = {
    readonly context: { readonly profile?: string; readonly projection?: string };
    readonly events: readonly TelexRecord[];
};

/** Supply the candidate AES module explicitly until a version with Telex 2 is published. */
export interface Telex2 {
    decodeTelex2(bytes: Uint8Array, configuration: typeof options): Document;
    encodeTelex2(stream: Document, configuration: typeof options): Uint8Array;
}

type Transport = 'http' | 'websocket';
type Application = 'fifo' | 'article';
export class Rejected extends Error {
    constructor(readonly code: 'binding' | 'carrier' | 'envelope' | 'application', cause?: unknown) {
        super(code, { cause });
    }
}

function rejected(cause: unknown): Rejected {
    if (cause instanceof Rejected) return cause;
    return new Rejected(cause instanceof InvalidMessage && cause.reason !== 'representation'
        ? 'envelope' : 'carrier', cause);
}

export class Binding {
    private constructor(private readonly transport: Transport, private readonly codec: Telex2 | undefined) {}

    /** HTTP callers must pass the single media type and reject any content coding. */
    static select(transport: Transport, version: 1 | 2, selected: string, provider?: Telex2): Binding {
        if ((version !== 1 && version !== 2) || (transport !== 'http' && transport !== 'websocket')) {
            throw new Rejected('binding');
        }
        const matches = transport === 'http'
            ? selected.toLowerCase() === (version === 1 ? MEDIA_TYPE : MEDIA_TYPE_V2)
            : selected === (version === 1 ? WEBSOCKET_SUBPROTOCOL : WEBSOCKET_SUBPROTOCOL_V2);
        if (!matches || (version === 2 && (!provider?.decodeTelex2 || !provider.encodeTelex2))) {
            throw new Rejected('binding');
        }
        return new Binding(transport, version === 2 ? provider : undefined);
    }

    decode(bytes: Uint8Array): DecodedMessage {
        if (bytes.length > limits.maxInputBytes) throw new Rejected('carrier');
        let message: DecodedMessage;
        try {
            if (this.codec) {
                const stream = this.codec.decodeTelex2(bytes, options);
                if (stream.context.profile !== context.profile || stream.context.projection !== context.projection
                    || !Buffer.from(this.codec.encodeTelex2(stream, options)).equals(bytes)) {
                    throw new Rejected('carrier');
                }
                message = decodeEnvelope(stream.events);
            } else {
                message = decodeMessage(bytes);
            }
        } catch (cause) {
            throw rejected(cause);
        }
        if (this.transport === 'websocket' && message.interactionId === undefined) throw new Rejected('envelope');
        return message;
    }

    encode(message: EncodableMessage): Uint8Array {
        const headerCount = message.interactionId === undefined ? 4 : 5;
        if (message.role !== 'protocol-error' && message.body.length > limits.maxEvents - headerCount) {
            throw new Rejected('carrier');
        }
        if (message.role !== 'protocol-error' && message.body.some(record => record.header !== undefined)) {
            throw new Rejected('envelope');
        }
        try {
            if (this.codec) return this.encodeDocument(envelopeRecords(message));
            const bytes = Buffer.from(encodeMessage(message));
            this.decode(bytes);
            return bytes;
        } catch (cause) {
            throw rejected(cause);
        }
    }

    /** Preserve the ordered document, including omitted descriptors. No AEON round trip. */
    encodeDocument(events: readonly TelexRecord[], check?: Application): Uint8Array {
        if (!this.codec) throw new Rejected('binding');
        if (events.length > limits.maxEvents) throw new Rejected('carrier');
        let bytes: Uint8Array;
        try {
            checkValueLengths(events);
            bytes = this.codec.encodeTelex2({ context, events }, options);
        } catch (cause) {
            throw new Rejected('carrier', cause);
        }
        if (check === undefined) this.decode(bytes);
        else this.receive(bytes, check);
        return bytes;
    }

    /** Return an eligible delivery only after all checks. Queue admission is separate. */
    receive(bytes: Uint8Array, application: Application): BodyRecord {
        const message = this.decode(bytes);
        if (message.policy !== ONE_WAY_POLICY) throw new Rejected('envelope');
        const [record] = message.body;
        if (message.body.length !== 1 || typeof record?.value !== 'string') throw new Rejected('application');
        if (application === 'fifo' && record.path === '$.message' && record.kind === 'StringLiteral') return record;
        if (application === 'article' && record.path === '$.article' && record.kind === 'ProseLiteral') return record;
        throw new Rejected('application');
    }
}
