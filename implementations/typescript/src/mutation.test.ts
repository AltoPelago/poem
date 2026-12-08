import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { request, type Server } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { incrementCounter, listenMutationServer, MEDIA_TYPE, readKey } from './http.js';

// The existing transport proofs also run on Node releases without node:sqlite.
const mutationTest = Number(process.versions.node.split('.')[0]) >= 24 ? test : test.skip;
const requestFixture = readVector('increment-request.telex');
const terminalFixture = readVector('increment-committed-response.telex');

mutationTest('the server returns the exact committed terminal', { timeout: 5000 }, async t => {
    const { port, store } = await startFixture(t);
    const response = await post(port, requestFixture);
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('content-type'), MEDIA_TYPE);
    assert.deepEqual(Buffer.from(await response.arrayBuffer()), Buffer.from(terminalFixture));
    assert.equal(store.read(), 1n);
    assert.deepEqual(await readKey(port, 'counter'), counterValue('1'));
});

mutationTest('losing the response after commit leaves the client unknown and the store advanced once', { timeout: 5000 }, async t => {
    const { CounterStore } = await import('./counter-store.js');
    const { path, port, server, store } = await startFixture(t);
    const observer = new CounterStore(path);
    let requests = 0;
    let emittedStatus: number | undefined;
    let observedAtDrop: bigint | undefined;
    try {
        assert.equal(observer.read(), 0n);
        server.prependListener('request', (_incoming, response) => {
            requests += 1;
            response.writeHead = status => {
                observedAtDrop = observer.read();
                emittedStatus = status;
                // The transaction is already visible on a separate connection. Drop the connection before writing headers.
                return response.destroy();
            };
        });

        assert.deepEqual(await incrementCounter(port), { kind: 'unknown', reason: 'transport' });
        await closeServer(server);
        assert.equal(emittedStatus, 200);
        assert.equal(observedAtDrop, 1n);
        assert.equal(requests, 1);
    } finally {
        observer.close();
    }
    store.close();

    const reopened = new CounterStore(path);
    try {
        const reader = await listenMutationServer(reopened);
        try {
            assert.equal(reopened.read(), 1n);
            assert.deepEqual(await readKey(portOf(reader), 'counter'), counterValue('1'));
        } finally {
            await closeServer(reader);
        }
    } finally {
        reopened.close();
    }
});

mutationTest('concurrent increments report their own durable revisions', { timeout: 5000 }, async t => {
    const { port, store } = await startFixture(t);
    const outcomes = await Promise.all([incrementCounter(port), incrementCounter(port)]);
    assert.deepEqual(outcomes.map(outcome => {
        assert.equal(outcome.kind, 'application');
        assert.deepEqual(outcome.body[0], { path: '$.status', kind: 'StringLiteral', value: 'committed' });
        assert.equal(outcome.body[1]?.path, '$.revision');
        return outcome.body[1]?.value;
    }).sort(), ['1', '2']);
    assert.equal(store.read(), 2n);
});

mutationTest('a failed commit rolls back and produces no committed terminal', { timeout: 5000 }, async t => {
    const { DatabaseSync } = await import('node:sqlite');
    const { path, port, store } = await startFixture(t);
    const reader = new DatabaseSync(path);
    try {
        // A rollback-journal reader allows BEGIN IMMEDIATE and UPDATE but prevents COMMIT.
        reader.exec('BEGIN');
        assert.equal(reader.prepare('SELECT revision FROM poem_counter WHERE id = 1').get()?.revision, 0);
        assert.deepEqual(await incrementCounter(port), { kind: 'unknown', reason: 'http-status', status: 500 });
        reader.exec('COMMIT');
    } finally {
        reader.close();
    }
    assert.equal(store.read(), 0n);
    assert.deepEqual(await incrementCounter(port), committed('1'));
    assert.equal(store.read(), 1n);
});

mutationTest('the maximum revision stays exact and overflow does not commit', { timeout: 5000 }, async t => {
    const { DatabaseSync } = await import('node:sqlite');
    const { path, port, store } = await startFixture(t);
    const seed = new DatabaseSync(path);
    try {
        seed.exec('UPDATE poem_counter SET revision = 9223372036854775806 WHERE id = 1');
    } finally {
        seed.close();
    }
    const maximum = '9223372036854775807';
    assert.deepEqual(await incrementCounter(port), committed(maximum));
    assert.deepEqual(await incrementCounter(port), { kind: 'unknown', reason: 'http-status', status: 500 });
    assert.equal(store.read().toString(), maximum);
    assert.deepEqual(await readKey(port, 'counter'), counterValue(maximum));
});

mutationTest('application and protocol rejections leave the counter unchanged', { timeout: 5000 }, async t => {
    const { port, store } = await startFixture(t);
    const badOperation = await post(port, requestFixture.replace('value=increment', 'value=reset'));
    assert.equal(badOperation.status, 200);
    assert.match(await badOperation.text(), /path=\$\.error\nkind=StringLiteral\nvalue=invalid-mutation\n/u);
    const policy = await post(port, requestFixture.replace('value=poem.single.v1', 'value=poem.oneway.v1'));
    assert.equal(policy.status, 400);
    assert.equal(await policy.text(), '');
    assert.equal(store.read(), 0n);
});

mutationTest('disconnecting an incomplete HTTP upload cannot apply its complete Telex operation', { timeout: 5000 }, async t => {
    const { port, server, store } = await startFixture(t);
    const bytes = Buffer.from(requestFixture);
    const prefix = new Promise<void>(resolve => {
        server.prependOnceListener('request', incoming => {
            let received = 0;
            incoming.on('data', chunk => {
                received += chunk.length;
                if (received === bytes.length) resolve();
            });
        });
    });
    const upload = request({
        host: '127.0.0.1', port, path: '/poem', method: 'POST', agent: false,
        headers: { 'content-type': MEDIA_TYPE, 'content-length': bytes.length + 1 },
        signal: AbortSignal.timeout(2000),
    });
    const closed = new Promise<{ code: string | undefined }>(resolve => {
        upload.once('error', (error: NodeJS.ErrnoException) => resolve({ code: error.code }));
        upload.once('response', response => {
            response.resume();
            resolve({ code: `HTTP ${response.statusCode}` });
        });
    });
    upload.write(bytes);
    const received = await Promise.race([prefix.then(() => 'prefix'), closed]);
    assert.equal(received, 'prefix');
    assert.equal(store.read(), 0n);
    upload.destroy();
    assert.deepEqual(await closed, { code: 'ECONNRESET' });
    await closeServer(server);
    assert.equal(store.read(), 0n);
});

mutationTest('the store refuses volatile SQLite databases', { timeout: 5000 }, async () => {
    const { CounterStore } = await import('./counter-store.js');
    for (const path of [':memory:', '']) {
        assert.throws(() => new CounterStore(path), /file-backed SQLite database/u);
    }
});

function committed(revision: string) {
    return { kind: 'application', body: [
        { path: '$.status', kind: 'StringLiteral', value: 'committed' },
        { path: '$.revision', kind: 'NumberLiteral', value: revision },
    ] };
}

function counterValue(value: string) {
    return { kind: 'application', body: [{ path: '$.value', kind: 'StringLiteral', value }] };
}

async function startFixture(t: TestContext) {
    const { CounterStore } = await import('./counter-store.js');
    const directory = await mkdtemp(join(tmpdir(), 'poem-counter-'));
    const path = join(directory, 'counter.sqlite');
    let store: InstanceType<typeof CounterStore> | undefined;
    let server: Server | undefined;
    t.after(async () => {
        if (server?.listening) await closeServer(server);
        store?.close();
        await rm(directory, { recursive: true, force: true });
    });
    store = new CounterStore(path);
    server = await listenMutationServer(store);
    return { path, store, server, port: portOf(server) };
}

function portOf(server: Server): number {
    const address = server.address();
    assert.ok(address && typeof address === 'object');
    return address.port;
}

function closeServer(server: Server): Promise<void> {
    return new Promise((resolve, reject) => {
        server.close(error => error ? reject(error) : resolve());
        server.closeAllConnections();
    });
}

function post(port: number, body: string): Promise<Response> {
    return fetch(`http://127.0.0.1:${port}/poem`, {
        method: 'POST',
        headers: { 'content-type': MEDIA_TYPE },
        body,
        signal: AbortSignal.timeout(3000),
    });
}

function readVector(name: string): string {
    return readFileSync(new URL(`../../../vectors/http/${name}`, import.meta.url), 'utf8');
}
