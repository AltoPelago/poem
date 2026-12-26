import {
    AEON_DOCUMENT_PROJECTION,
    COMPLETE_AES_PROFILE,
    encodeTelex,
    CANONICAL_HEADER_MAPPING_REVISION,
    readHeaderCutoverTelex,
    type ParsedTelex,
    type TelexRecord,
} from '@altopelago/aeon-aes';

const HEADER = '$.poem';
const PROTOCOL = 'poem.v1';
export const SINGLE_POLICY = 'poem.single.v1';
export const ONE_WAY_POLICY = 'poem.oneway.v1';
const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u;
const ERROR_ID = /^[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*$/u;

export const MAX_BODY_BYTES = 16_384;
export const limits = Object.freeze({
    maxInputBytes: MAX_BODY_BYTES,
    maxDecodedPayloadBytes: 8_192,
    maxLineBytes: 4_096,
    maxEvents: 64,
    maxPathDepth: 16,
});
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
type SingleMessage = (Content | Failure) & { readonly interactionId: string };
type OneWayInitiation = {
    readonly policy: typeof ONE_WAY_POLICY;
    readonly role: 'initiation';
    readonly interactionId?: string;
    readonly body: readonly BodyRecord[];
};
export type EncodableMessage = (SingleMessage & { readonly policy?: typeof SINGLE_POLICY }) | OneWayInitiation;
export type DecodedMessage = (SingleMessage & { readonly policy: typeof SINGLE_POLICY }) | OneWayInitiation;
type Policy = DecodedMessage['policy'];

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

export function checkValueLengths(records: readonly TelexRecord[]): void {
    for (const record of records) {
        // UTF-8 and Telex escaping cannot make a value shorter than its UTF-16 length.
        // Bound the input before the codec counts code points or allocates encoded bytes.
        if (record.value !== undefined && record.value.length > limits.maxLineBytes - 'value='.length) {
            throw new RangeError('POEM value exceeds the maximum Telex line length');
        }
    }
}

export function envelopeRecords(message: EncodableMessage): TelexRecord[] {
    const records: TelexRecord[] = [
        { header: HEADER, kind: 'ObjectNode' },
        { header: HEADER + '.protocol', kind: 'StringLiteral', value: PROTOCOL },
        { header: HEADER + '.policy', kind: 'StringLiteral', value: message.policy ?? SINGLE_POLICY },
        { header: HEADER + '.role', kind: 'StringLiteral', value: message.role },
    ];
    if (message.interactionId !== undefined) {
        records.push({ header: HEADER + '.interaction', kind: 'StringLiteral', value: message.interactionId });
    }
    if (message.role === 'protocol-error') {
        records.push({ header: HEADER + '.error', kind: 'StringLiteral', value: message.errorId });
    } else {
        records.push(...message.body);
    }
    checkValueLengths(records);
    return records;
}

export function encodeMessage(message: EncodableMessage): string {
    const text = encodeTelex(envelopeRecords(message), wireOptions);
    decodeMessage(Buffer.from(text));
    return text;
}

export function decodeMessage(bytes: Uint8Array, expectedPolicy?: Policy): DecodedMessage {
    let parsed: ParsedTelex;
    try {
        const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes);
        // Both transports bind this POEM revision to the same AES mapping.
        parsed = readHeaderCutoverTelex(text, {
            inputMappingRevision: CANONICAL_HEADER_MAPPING_REVISION,
            routeMappingRevision: CANONICAL_HEADER_MAPPING_REVISION,
            requireDocumentProjection: true,
        }, { limits }).stream;
        // The pinned reader can mark numeric escapes of printable scalars canonical.
        if (!parsed.canonical || parsed.profile !== COMPLETE_AES_PROFILE || !parsed.profileExplicit
            || parsed.projection !== AEON_DOCUMENT_PROJECTION || !parsed.projectionExplicit
            || encodeTelex(parsed.records, wireOptions) !== text) {
            throw new InvalidMessage('representation');
        }
    } catch {
        throw new InvalidMessage('representation');
    }

    return decodeEnvelope(parsed.records, expectedPolicy);
}

/** Metadata check only. Call after validating the complete canonical carrier. */
export function decodeEnvelope(records: readonly TelexRecord[], expectedPolicy?: Policy): DecodedMessage {
    const headers = records.filter(record => record.header !== undefined);
    const [root, protocol, policy, roleField, interaction, error] = headers;
    if (root?.header !== HEADER || root.kind !== 'ObjectNode' || Object.keys(root).length !== 2) {
        throw new InvalidMessage('metadata');
    }
    if (headerValue(protocol, 'protocol') !== PROTOCOL) {
        throw new InvalidMessage('protocol');
    }
    const selectedPolicy = headerValue(policy, 'policy');
    if ((selectedPolicy !== SINGLE_POLICY && selectedPolicy !== ONE_WAY_POLICY)
        || (expectedPolicy !== undefined && selectedPolicy !== expectedPolicy)) {
        throw new InvalidMessage('policy');
    }
    const role = headerValue(roleField, 'role');
    if (role !== 'initiation' && role !== 'application-response' && role !== 'protocol-error') {
        throw new InvalidMessage('role');
    }
    const body = records.filter((record): record is BodyRecord => record.path !== undefined);
    if (selectedPolicy === ONE_WAY_POLICY) {
        if (role !== 'initiation') {
            throw new InvalidMessage('role');
        }
        if (headers.length > 5) {
            throw new InvalidMessage('metadata');
        }
        return interaction === undefined
            ? { policy: selectedPolicy, role, body }
            : { policy: selectedPolicy, role, interactionId: decodeInteraction(interaction), body };
    }

    const interactionId = decodeInteraction(interaction);
    if (role === 'protocol-error') {
        const errorId = headerValue(error, 'error');
        if (headers.length !== 6 || body.length !== 0 || errorId.length > 64 || !ERROR_ID.test(errorId)) {
            throw new InvalidMessage('metadata');
        }
        return { policy: selectedPolicy, role, interactionId, errorId };
    }
    if (headers.length !== 5) {
        // Only a validated initiation prefix can scope a reply to extra metadata.
        if (role === 'initiation') {
            throw new InvalidInitiationMetadata(interactionId);
        }
        throw new InvalidMessage('metadata');
    }
    return { policy: selectedPolicy, role, interactionId, body };
}

function decodeInteraction(record: TelexRecord | undefined): string {
    const id = headerValue(record, 'interaction');
    if (!UUID_V4.test(id)) {
        throw new InvalidMessage('correlation');
    }
    return id;
}

function headerValue(record: TelexRecord | undefined, field: string): string {
    if (record?.header !== HEADER + '.' + field || record.kind !== 'StringLiteral'
        || typeof record.value !== 'string' || Object.keys(record).length !== 3) {
        throw new InvalidMessage('metadata');
    }
    return record.value;
}
