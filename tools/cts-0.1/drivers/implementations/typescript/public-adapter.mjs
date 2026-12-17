import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { CounterStore } from './dist/counter-store.js';
import { listenMutationServer, listenOneWayServer, listenReadServer, sendOneWay } from './dist/http.js';
import { decodeMessage, InvalidInitiationMetadata, InvalidMessage } from './dist/poem.js';

const reader = createInterface({input: process.stdin, crlfDelay: Infinity})[Symbol.asyncIterator]();
const read = async () => JSON.parse((await reader.next()).value);
const emit = result => console.log(JSON.stringify({ok:true,errors:[],warnings:[],result}));
const first = await read();
assert.equal(first.lane, 'poem');
if (first.operation === 'decode') {
    assert.equal((await reader.next()).done, true);
    let result;
    try {
        result = {message: decodeMessage(Buffer.from(first.fixture.bytes, 'base64'))};
    } catch (error) {
        if (!(error instanceof InvalidMessage)) throw error;
        const rejection = {reason: error.reason};
        if (error instanceof InvalidInitiationMetadata) rejection.interactionId = error.interactionId;
        result = {rejection};
    }
    if (process.env.POEM_CTS_CONTROL === 'decoder' && result.rejection) result.rejection.reason = 'unexpected';
    emit(result);
} else {
    assert.equal(first.operation, 'listen');
    const {listener, discloseProtocolErrors} = first.fixture;
    const options = {discloseProtocolErrors};
    const effects = {lookups: [], jobs: [], revision: null, jobsBeforeResume: null};
    const progress = new EventEmitter();
    const marker = 'public CTS queue marker';
    let server, fifo, store, scratch, db;
    try {
        if (listener === 'read') {
            server = await listenReadServer(key => {
                effects.lookups.push(key);
                return key === 'welcome' ? 'café' : undefined;
            }, options);
        } else if (listener === 'mutation') {
            scratch = await mkdtemp(join(tmpdir(), 'poem-cts-counter-'));
            db = join(scratch, 'case.sqlite');
            store = new CounterStore(db);
            assert.equal(store.read(), 0n);
            server = await listenMutationServer(store, options);
        } else {
            assert.equal(listener, 'one-way');
            assert.equal(discloseProtocolErrors, false);
            fifo = await listenOneWayServer(job => {
                if (job === marker) return progress.emit('marker');
                effects.jobs.push(job);
                progress.emit('job');
            }, {capacity: 1, startPaused: true});
            server = fifo.server;
        }
        const port = server.address().port;
        emit({port});
        const observe = await read();
        assert.equal(observe.operation, 'observe');
        assert.equal(observe.case_id, first.case_id);
        assert.equal((await reader.next()).done, true);
        if (fifo) {
            effects.jobsBeforeResume = effects.jobs.slice();
            if (observe.fixture.status === 204 && effects.jobs.length === 0) {
                const delivered = once(progress, 'job');
                fifo.resume();
                await delivered;
            }
            const markerDone = once(progress, 'marker');
            assert.deepEqual(await sendOneWay(port, marker), {kind: 'handed-off'});
            fifo.resume();
            await markerDone;
        }
        await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
        server = undefined;
        if (store) {
            store.close();
            store = new CounterStore(db);
            effects.revision = store.read().toString();
        }
        if (process.env.POEM_CTS_CONTROL === 'revision' && store) effects.revision = '2';
        emit({...effects, observationId: observe.fixture.observationId});
    } finally {
        server?.close();
        store?.close();
        if (scratch) await rm(scratch, {recursive:true,force:true});
    }
}
