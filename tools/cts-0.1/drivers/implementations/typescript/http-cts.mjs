import {once, EventEmitter} from 'node:events';
import {mkdtemp, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {createInterface} from 'node:readline';
import {CounterStore} from './dist/counter-store.js';
import {readKey, incrementCounter, sendOneWay, listenMutationServer, listenOneWayServer} from './dist/http.js';

const lines = createInterface({input: process.stdin});
let outcome = null, task, dbPath, directory, store, fifo, server, gate, elapsed = 0, expiry;
const jobs = [];
const events = new EventEmitter();
function revision() {
    if (!dbPath) return null;
    const observer = new CounterStore(dbPath);
    try { return String(observer.read()); } finally { observer.close(); }
}
async function stop() {
    if (server) {
        const closing = once(server, 'close');
        server.close();
        await closing;
        server = undefined;
    }
    if (store) { store.close(); store = undefined; }
}
try {
    for await (const line of lines) {
        const {operation, fixture} = JSON.parse(line);
        let result = {};
        if (operation === 'http-stage-start') {
            if (fixture.clock === 'manual') {
                Object.defineProperty(performance, 'now', {value: () => elapsed});
                gate = new AbortController();
                AbortSignal.timeout = () => gate.signal;
                expiry = fixture.expiry;
            }
            const {port, service, timeoutMs} = fixture;
            const native = service === 'read' ? readKey(port, 'welcome', timeoutMs)
                : service === 'mutation' ? incrementCounter(port, timeoutMs) : sendOneWay(port, 'café', timeoutMs);
            task = native.then(value => outcome = value);
        } else if (operation === 'http-stage-clock') {
            elapsed = fixture.elapsedMs;
            if (expiry === 'enabled' && elapsed >= 30000) gate.abort();
        } else if (operation === 'http-stage-inspect') {
            result = {outcome, revision: revision(), jobs: [...jobs]};
        } else if (operation === 'http-stage-result') {
            result = {outcome: await task};
        } else if (operation === 'http-stage-listen') {
            if (fixture.service === 'mutation') {
                directory = await mkdtemp(join(tmpdir(), 'poem-http-peer-'));
                dbPath = join(directory, 'counter.sqlite');
                store = new CounterStore(dbPath);
                server = await listenMutationServer(store);
            } else {
                fifo = await listenOneWayServer(job => {
                    jobs.push(job);
                    events.emit('job');
                }, {capacity: fixture.capacity, startPaused: fixture.startPaused});
                server = fifo.server;
            }
            result = {port: server.address().port};
        } else if (operation === 'http-stage-release') {
            fifo.resume();
            while (!jobs.includes('café')) await once(events, 'job');
            result = {jobs: [...jobs]};
        } else if (operation === 'http-stage-finish') {
            await stop();
            result = {outcome, revision: revision(), jobs: [...jobs]};
        } else {
            throw Error(operation);
        }
        console.log(JSON.stringify({ok:true,errors:[],warnings:[],result:{stageId:fixture.stageId,...result}}));
    }
} finally {
    await stop();
    if (directory) await rm(directory, {recursive:true, force:true});
}
