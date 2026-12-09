import type { BodyRecord } from './poem.js';

const READ_KEY = /^[a-z][a-z0-9-]{0,63}$/u;

export function readKeyFromBody(body: readonly BodyRecord[]): string | undefined {
    const [key] = body;
    if (body.length === 1 && key?.path === '$.key' && key.kind === 'StringLiteral'
        && typeof key.value === 'string' && READ_KEY.test(key.value)) {
        return key.value;
    }
    return undefined;
}

export function invalidRead(): BodyRecord {
    return { path: '$.error', kind: 'StringLiteral', value: 'invalid-read' };
}

export function readResult(value: string | undefined): BodyRecord {
    return value === undefined
        ? { path: '$.error', kind: 'StringLiteral', value: 'not-found' }
        : { path: '$.value', kind: 'StringLiteral', value };
}

export function serveRead(body: readonly BodyRecord[], lookup: (key: string) => string | undefined): BodyRecord {
    const key = readKeyFromBody(body);
    return key === undefined ? invalidRead() : readResult(lookup(key));
}
