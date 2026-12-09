import type { CounterStore } from './counter-store.js';
import type { BodyRecord } from './poem.js';
import { serveRead } from './read-service.js';

export function serveCounter(body: readonly BodyRecord[], store: CounterStore): readonly BodyRecord[] {
    const [operation] = body;
    if (operation?.path === '$.key') {
        return [serveRead(body, key => key === 'counter' ? store.read().toString() : undefined)];
    }
    if (body.length !== 1 || operation?.path !== '$.operation' || operation.kind !== 'StringLiteral'
        || operation.value !== 'increment') {
        return [{ path: '$.error', kind: 'StringLiteral', value: 'invalid-mutation' }];
    }
    const revision = store.increment();
    return [
        { path: '$.status', kind: 'StringLiteral', value: 'committed' },
        { path: '$.revision', kind: 'NumberLiteral', value: revision.toString() },
    ];
}
