import {
    AEON_DOCUMENT_PROJECTION,
    COMPLETE_AES_PROFILE,
    encodeTelex,
    parseTelex,
    validateTelex,
    type ParsedTelex,
    type TelexRecord,
} from '@altopelago/aeon-aes';

const HEADER = '$.["aeon:poem"]';
const PROTOCOL = 'poem.v1';
const POLICY = 'poem.single.v1';
const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u;
const ERROR_ID = /^[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*$/u;

export const MAX_BODY_BYTES = 16_384;
const limits = {
    maxInputBytes: MAX_BODY_BYTES,
    maxDecodedPayloadBytes: 8_192,
    maxLineBytes: 4_096,
    maxEvents: 64,
    maxPathDepth: 16,
};
const wireOptions = {
    profile: COMPLETE_AES_PROFILE,
    projection: AEON_DOCUMENT_PROJECTION,
    limits,
};

export type BodyRecord = TelexRecord & { readonly path: string; readonly header?: never };
type Content = {
    readonly role: 'initiation' | 'application-response';
    readonly body: readonly BodyRecord[];
};
type Failure = { readonly role: 'protocol-error'; readonly errorId: string };
type PoemMessage = (Content | Failure) & { readonly interactionId: string };

export type Rejection = 'representation' | 'metadata' | 'protocol' | 'policy' | 'role' | 'correlation';

export class InvalidMessage extends Error {
    constructor(readonly reason: Rejection) {
        super(reason);
    }
}

export class InvalidInitiationMetadata extends InvalidMessage {
    constructor(readonly interactionId: string) {
        super('metadata');
    }
}

export function encodeMessage(message: PoemMessage): string {
    const records: TelexRecord[] = [
        { header: HEADER, kind: 'ObjectNode' },
        { header: HEADER + '.protocol', kind: 'StringLiteral', value: PROTOCOL },
        { header: HEADER + '.policy', kind: 'StringLiteral', value: POLICY },
        { header: HEADER + '.role', kind: 'StringLiteral', value: message.role },
        { header: HEADER + '.interaction', kind: 'StringLiteral', value: message.interactionId },
    ];
    if (message.role === 'protocol-error') {
        records.push({ header: HEADER + '.error', kind: 'StringLiteral', value: message.errorId });
    } else {
        records.push(...message.body);
    }
    for (const record of records) {
        // UTF-8 and Telex escaping cannot make a value shorter than its UTF-16 length.
        // Bound the input before the codec counts code points or allocates encoded bytes.
        if (record.value !== undefined && record.value.length > limits.maxLineBytes - 'value='.length) {
            throw new RangeError('POEM value exceeds the maximum Telex line length');
        }
    }
    const text = encodeTelex(records, wireOptions);
    decodeMessage(Buffer.from(text));
    return text;
}

export function decodeMessage(bytes: Uint8Array): PoemMessage {
    let parsed: ParsedTelex;
    try {
        const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes);
        parsed = parseTelex(text, { limits });
        // The pinned reader can mark numeric escapes of printable scalars canonical.
        if (!parsed.canonical || parsed.profile !== COMPLETE_AES_PROFILE || !parsed.profileExplicit
            || parsed.projection !== AEON_DOCUMENT_PROJECTION || !parsed.projectionExplicit
            || !validateTelex(parsed, { limits }).valid
            || encodeTelex(parsed.records, wireOptions) !== text) {
            throw new InvalidMessage('representation');
        }
    } catch {
        throw new InvalidMessage('representation');
    }

    const headers = parsed.records.filter(record => record.header !== undefined);
    const [root, protocol, policy, roleField, interaction, error] = headers;
    if (root?.header !== HEADER || root.kind !== 'ObjectNode' || Object.keys(root).length !== 2) {
        throw new InvalidMessage('metadata');
    }
    if (headerValue(protocol, 'protocol') !== PROTOCOL) {
        throw new InvalidMessage('protocol');
    }
    if (headerValue(policy, 'policy') !== POLICY) {
        throw new InvalidMessage('policy');
    }
    const role = headerValue(roleField, 'role');
    if (role !== 'initiation' && role !== 'application-response' && role !== 'protocol-error') {
        throw new InvalidMessage('role');
    }
    const interactionId = headerValue(interaction, 'interaction');
    if (!UUID_V4.test(interactionId)) {
        throw new InvalidMessage('correlation');
    }

    const body = parsed.records.filter((record): record is BodyRecord => record.path !== undefined);
    if (role === 'protocol-error') {
        const errorId = headerValue(error, 'error');
        if (headers.length !== 6 || body.length !== 0 || errorId.length > 64 || !ERROR_ID.test(errorId)) {
            throw new InvalidMessage('metadata');
        }
        return { role, interactionId, errorId };
    }
    if (headers.length !== 5) {
        // Only a validated initiation prefix can scope a reply to extra metadata.
        if (role === 'initiation') {
            throw new InvalidInitiationMetadata(interactionId);
        }
        throw new InvalidMessage('metadata');
    }
    return { role, interactionId, body };
}

function headerValue(record: TelexRecord | undefined, field: string): string {
    if (record?.header !== HEADER + '.' + field || record.kind !== 'StringLiteral'
        || typeof record.value !== 'string' || Object.keys(record).length !== 3) {
        throw new InvalidMessage('metadata');
    }
    return record.value;
}
