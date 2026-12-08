import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, type Server, type ServerResponse } from 'node:http';
import { createConnection, createServer as createTcpServer, type Socket } from 'node:net';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { test, type TestContext } from 'node:test';
import { listenOneWayServer, listenReadServer, MEDIA_TYPE, sendOneWay } from './http.js';

const fixture = readVector('one-way-request.telex');
const singleRequest = readVector('read-request.telex');
const protocolError = readVector('read-invalid-metadata-error.telex');
const idRecord = 'header=$.["aeon:poem"].interaction\nkind=StringLiteral\nvalue=574f9552-ccce-4611-a742-5adaed4acb9f\n\n';
const withId = fixture.replace('path=$.message', idRecord + 'path=$.message');

test('HTTP 204 acknowledges admission while the worker is paused', { timeout: 5000 }, async t => {
    const events = new EventEmitter();
    const consumed: string[] = [];
    const { server, resume } = await listenOneWayServer(message => {
        consumed.push(message);
        events.emit('consumed', message);
    }, { startPaused: true });
    const port = serverPort(t, server);

    assert.deepEqual(await sendOneWay(port, 'first'), { kind: 'handed-off' });
    const response = await post(port, withId);
    assert.equal(response.status, 204);
    for (const field of ['content-length', 'content-type', 'transfer-encoding']) {
        assert.equal(response.headers.get(field), null);
    }
    assert.equal((await response.arrayBuffer()).byteLength, 0);
    assert.deepEqual(consumed, []);

    const next = once(events, 'consumed');
    resume();
    assert.deepEqual(await next, ['first']);
    assert.deepEqual(await once(events, 'consumed'), ['café']);
    assert.deepEqual(consumed, ['first', 'café']);
});

test('queue capacity covers waiting and active work', { timeout: 5000 }, async t => {
    const events = new EventEmitter();
    let release = () => {};
    const held = new Promise<void>(resolve => { release = resolve; });
    t.after(() => release());
    const consumed: string[] = [];
    const { server, pause, resume } = await listenOneWayServer(async message => {
        consumed.push(message);
        events.emit('started', message);
        if (message === 'first') await held;
    }, { capacity: 2, startPaused: true });
    const port = serverPort(t, server);
    const busy = { kind: 'unknown', reason: 'http-status', status: 503 };

    assert.deepEqual(await sendOneWay(port, 'first'), { kind: 'handed-off' });
    assert.deepEqual(await sendOneWay(port, 'second'), { kind: 'handed-off' });
    const rejected = await post(port, fixture);
    assert.equal(rejected.status, 503);
    assert.equal(await rejected.text(), '');

    const first = once(events, 'started');
    resume();
    assert.deepEqual(await first, ['first']);
    assert.deepEqual(await sendOneWay(port, 'while full'), busy);
    pause();
    release();
    await nextTurn();
    assert.deepEqual(consumed, ['first']);
    assert.deepEqual(await sendOneWay(port, 'third'), { kind: 'handed-off' });

    const second = once(events, 'started');
    resume();
    assert.deepEqual(await second, ['second']);
    assert.deepEqual(await once(events, 'started'), ['third']);
    assert.deepEqual(consumed, ['first', 'second', 'third']);
});

test('invalid UTF-8 does not occupy a paused queue slot', { timeout: 5000 }, async t => {
    const events = new EventEmitter();
    const consumed: string[] = [];
    const { server, resume } = await listenOneWayServer(message => {
        consumed.push(message);
        events.emit('consumed', message);
    }, { capacity: 1, startPaused: true });
    const port = serverPort(t, server);
    const malformed = Buffer.from(fixture);
    const scalar = malformed.indexOf(Buffer.from('é'));
    assert.ok(scalar >= 0);
    // A replacement decoder could accept the resulting string as an ordinary message.
    malformed[scalar + 1] = 0x28;
    const invalid = await fetch(`http://127.0.0.1:${port}/poem`, {
        method: 'POST', headers: { 'content-type': MEDIA_TYPE }, body: malformed,
        signal: AbortSignal.timeout(3000),
    });
    assert.equal(invalid.status, 400);
    assert.equal(invalid.headers.get('content-type'), null);
    assert.equal((await invalid.arrayBuffer()).byteLength, 0);
    assert.deepEqual(await sendOneWay(port, 'valid'), { kind: 'handed-off' });
    assert.deepEqual(consumed, []);
    const full = await post(port, fixture);
    assert.equal(full.status, 503);
    assert.equal(await full.text(), '');
    const first = once(events, 'consumed');
    resume();
    assert.deepEqual(await first, ['valid']);
    assert.deepEqual(consumed, ['valid']);
});

test('a worker rejection releases capacity and does not stop later jobs', { timeout: 5000 }, async t => {
    const events = new EventEmitter();
    const { server, resume } = await listenOneWayServer(async message => {
        events.emit('attempt', message);
        if (message === 'fail') throw new Error('worker failed after handoff');
    }, { capacity: 2, startPaused: true });
    const port = serverPort(t, server);
    assert.deepEqual(await sendOneWay(port, 'fail'), { kind: 'handed-off' });
    assert.deepEqual(await sendOneWay(port, 'next'), { kind: 'handed-off' });
    const first = once(events, 'attempt');
    resume();
    assert.deepEqual(await first, ['fail']);
    assert.deepEqual(await once(events, 'attempt'), ['next']);
    await nextTurn();
    const receipt = once(events, 'attempt');
    assert.deepEqual(await sendOneWay(port, ''), { kind: 'handed-off' });
    assert.deepEqual(await receipt, ['']);
});

test('a closed listener discards waiting jobs', async () => {
    const consumed: string[] = [];
    const { server, resume } = await listenOneWayServer(message => { consumed.push(message); }, { startPaused: true });
    try {
        assert.deepEqual(await sendOneWay(portOf(server), 'waiting'), { kind: 'handed-off' });
    } finally {
        await new Promise<void>(resolve => server.close(() => resolve()));
    }
    resume();
    await nextTurn();
    assert.deepEqual(consumed, []);
});

test('shutdown rejects new admissions and discards waiting jobs while an upload drains', async () => {
    const consumed: string[] = [];
    const { server, resume } = await listenOneWayServer(message => { consumed.push(message); }, { startPaused: true });
    const port = portOf(server);
    let socket: Socket | undefined;
    let shutdown: Promise<void> | undefined;
    const closeServer = () => new Promise<void>(resolve => server.close(() => resolve()));
    try {
        assert.deepEqual(await sendOneWay(port, 'waiting'), { kind: 'handed-off' });
        const started = once(server, 'request');
        const replies: Buffer[] = [];
        socket = createConnection(port, '127.0.0.1');
        socket.setTimeout(2000, () => socket?.destroy(new Error('Upload control timed out')));
        socket.on('data', chunk => replies.push(chunk));
        const drained = once(socket, 'end');
        await once(socket, 'connect');
        socket.write('POST /poem HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Type: '
            + MEDIA_TYPE + '\r\nContent-Length: ' + Buffer.byteLength(fixture) + '\r\n\r\n');
        await started;
        resume();
        shutdown = closeServer();
        await nextTurn();
        assert.deepEqual(consumed, []);
        socket.write(fixture);
        await drained;
        assert.match(Buffer.concat(replies).toString('utf8'), /^HTTP\/1\.1 503 /u);
        await shutdown;
        assert.deepEqual(consumed, []);
    } finally {
        socket?.destroy();
        await (shutdown ?? closeServer());
    }
});

test('one-way admission failures return only HTTP rejection', async t => {
    const events = new EventEmitter();
    const consumed: string[] = [];
    const { server } = await listenOneWayServer(message => {
        consumed.push(message);
        events.emit('consumed', message);
    }, { capacity: 1 });
    const port = serverPort(t, server);
    const invalidInputs = [
        singleRequest,
        protocolError,
        fixture.replace('value=initiation', 'value=application-response'),
        fixture.replace('path=$.message', 'path=$.unknown'),
        withId.replace('574f9552-ccce-4611-a742-5adaed4acb9f', 'invalid'),
        fixture.replace('path=$.message', 'header=$.["aeon:poem"].extra\nkind=StringLiteral\nvalue=unexpected\n\npath=$.message'),
    ];
    for (const body of invalidInputs) {
        const response = await post(port, body);
        assert.equal(response.status, 400);
        assert.equal(await response.text(), '');
    }
    const accepted = once(events, 'consumed');
    assert.deepEqual(await sendOneWay(port, 'still admitted'), { kind: 'handed-off' });
    await accepted;
    assert.deepEqual(consumed, ['still admitted']);
});

test('one-way initiations on a read listener cannot solicit a POEM error', async t => {
    const seen: string[] = [];
    const server = await listenReadServer(key => { seen.push(key); }, { discloseProtocolErrors: true });
    const port = serverPort(t, server);
    for (const body of [withId, withId.replace('path=$.message', 'header=$.["aeon:poem"].extra\nkind=StringLiteral\nvalue=unexpected\n\npath=$.message')]) {
        const response = await post(port, body);
        assert.equal(response.status, 400);
        assert.equal(await response.text(), '');
    }
    assert.deepEqual(seen, []);
});

test('sender writes the exact one-way fixture and accepts a bodyless 204', async t => {
    const seen: Buffer[] = [];
    const port = await replyServer(t, (body, reply) => {
        seen.push(body);
        reply.writeHead(204).end();
    });
    assert.deepEqual(await sendOneWay(port, 'café'), { kind: 'handed-off' });
    assert.deepEqual(seen, [Buffer.from(fixture)]);
});

test('sender does not treat POEM content or invalid 204 framing as handoff', async t => {
    const poemed = await replyServer(t, (_body, reply) => {
        reply.writeHead(200, { 'content-type': MEDIA_TYPE }).end(protocolError);
    });
    const wrongLength = await replyServer(t, (_body, reply) => {
        reply.writeHead(204, { 'content-length': 0 }).end();
    });
    const withType = await replyServer(t, (_body, reply) => {
        reply.writeHead(204, { 'content-type': MEDIA_TYPE }).end();
    });
    assert.deepEqual(await sendOneWay(poemed, 'café'), { kind: 'unknown', reason: 'http-status', status: 200 });
    assert.deepEqual(await sendOneWay(wrongLength, 'café'), { kind: 'unknown', reason: 'representation' });
    assert.deepEqual(await sendOneWay(withType, 'café'), { kind: 'unknown', reason: 'representation' });
});

test('an HTTP parser error after the acknowledgement headers prevents handoff', async t => {
    const server = createTcpServer(socket => {
        socket.once('data', () => {
            socket.end('HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\nunexpected bytes');
        });
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
    const address = server.address();
    assert.ok(address && typeof address === 'object');
    assert.deepEqual(await sendOneWay(address.port, 'café'), { kind: 'unknown', reason: 'transport' });
});

test('a missing acknowledgement times out without a retry', async t => {
    let requests = 0;
    const port = await replyServer(t, () => { requests++; });
    assert.deepEqual(await sendOneWay(port, 'café', 250), { kind: 'unknown', reason: 'timeout' });
    assert.equal(requests, 1);
});

function readVector(name: string): string {
    return readFileSync(new URL(`../../../vectors/http/${name}`, import.meta.url), 'utf8');
}

function post(port: number, body: string): Promise<Response> {
    return fetch(`http://127.0.0.1:${port}/poem`, {
        method: 'POST',
        headers: { 'content-type': MEDIA_TYPE },
        body,
        signal: AbortSignal.timeout(3000),
    });
}

async function replyServer(t: TestContext, reply: (body: Buffer, response: ServerResponse) => void): Promise<number> {
    const server = createServer(async (incoming, response) => {
        const pieces: Buffer[] = [];
        for await (const chunk of incoming as AsyncIterable<Buffer>) pieces.push(chunk);
        reply(Buffer.concat(pieces), response);
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    return serverPort(t, server);
}

function serverPort(t: TestContext, server: Server): number {
    t.after(() => {
        server.closeAllConnections();
        return new Promise<void>(resolve => server.close(() => resolve()));
    });
    return portOf(server);
}

function portOf(server: Server): number {
    const address = server.address();
    assert.ok(address && typeof address === 'object');
    return address.port;
}
