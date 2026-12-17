import assert from 'node:assert/strict';
import {EventEmitter, once} from 'node:events';
import {mkdtemp, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {createInterface} from 'node:readline';

import {CounterStore} from './dist/counter-store.js';
import {
    connectWebSocketPeer, listenWebSocketMutationServer, listenWebSocketOneWayServer,
    listenWebSocketReadServer,
} from './dist/websocket.js';

const reader = createInterface({input: process.stdin, crlfDelay: Infinity})[Symbol.asyncIterator]();
const read = async () => JSON.parse((await reader.next()).value);
const emit = result => console.log(JSON.stringify({ok:true,errors:[],warnings:[],result}));
const first = await read();
const {service} = first.fixture;
const lookups = [];
const lookup = key => {
    lookups.push(key);
    return key === 'welcome' ? 'café' : undefined;
};
const receiveObservation = async () => {
    const next = await read();
    assert.equal(next.operation, 'ws-observe');
    assert.equal(next.case_id, first.case_id);
    assert.equal((await reader.next()).done, true);
    return next.fixture.observationId;
};

if (first.operation === 'ws-connect') {
    const {port, interactionId} = first.fixture;
    const peer = await connectWebSocketPeer(port, lookup, {createInteractionId: () => interactionId});
    try {
        const outcome = service === 'read' ? peer.readKey('welcome', 5000)
            : service === 'mutation' ? peer.incrementCounter(5000) : peer.sendOneWay('café', 5000);
        const observationId = await receiveObservation();
        emit({observationId, outcome: await outcome, lookups});
    } finally {
        await peer.close();
    }
} else {
    assert.equal(first.operation, 'ws-listen');
    const marker = 'websocket CTS marker';
    const progress = new EventEmitter();
    const effects = {lookups, jobs:[], revision:null, jobsBeforeResume:null};
    let server, store, scratch, path;
    try {
        if (service === 'read') {
            server = await listenWebSocketReadServer(lookup, () => {});
        } else if (service === 'mutation') {
            scratch = await mkdtemp(join(tmpdir(),'ws-cts-counter-'));
            path = join(scratch,'counter.db');
            store = new CounterStore(path);
            assert.equal(store.read(),0n);
            server = await listenWebSocketMutationServer(store);
        } else {
            server = await listenWebSocketOneWayServer(message => {
                if (message === marker) return progress.emit('marker');
                effects.jobs.push(message);
                progress.emit('job');
            }, {capacity:first.fixture.capacity,startPaused:first.fixture.startPaused});
        }
        emit({port: server.port});
        const observationId = await receiveObservation();
        if (service === 'one-way') {
            effects.jobsBeforeResume = effects.jobs.slice();
            const delivered = once(progress,'job');
            server.resume();
            await delivered;
            const markerDone = once(progress,'marker');
            const peer = await connectWebSocketPeer(server.port, () => undefined);
            try {
                assert.deepEqual(await peer.sendOneWay(marker),{kind:'handed-off'});
                await markerDone;
            } finally {
                await peer.close();
            }
        }
        await server.close();
        server = undefined;
        if (store) {
            store.close();
            store = new CounterStore(path);
            effects.revision = store.read().toString();
        }
        emit({...effects, observationId});
    } finally {
        await server?.close();
        store?.close();
        if (scratch) await rm(scratch,{recursive:true,force:true});
    }
}
