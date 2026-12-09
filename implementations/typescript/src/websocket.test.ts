import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import type { Socket } from 'node:net';
import { test, type TestContext } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import WebSocket, { WebSocketServer } from 'ws';

import { decodeMessage, encodeMessage, MAX_BODY_BYTES, ONE_WAY_POLICY } from './poem.js';
import {
    connectWebSocketReadPeer, listenWebSocketReadServer, WEBSOCKET_SUBPROTOCOL,
    type WebSocketReadOutcome, type WebSocketReadPeer,
} from './websocket.js';

const FIRST = '574f9552-ccce-4611-a742-5adaed4acb9f';
const SECOND = '75eca596-4268-43eb-8c48-55ca3a12a950';
const OTHER = 'a48f5dbb-6f02-4bb0-8f3c-6f977750a51f';
const MARKER = 'ee8b7e71-e35a-46b0-a0af-a6b1a2c4e33d';
const ERROR_ID = 'poem.message.invalid-metadata';
const FIXTURES = new URL('../../../vectors/http/', import.meta.url);
const TIMEOUT = { timeout: 6_000 };

test('both peers overlap reads with the same IDs and settle out of issue order', TIMEOUT, async t => {
    const wire = traceWire(t);
    const inbound = controlled('server-slow', 'server-fast');
    const outbound = controlled('client-slow', 'client-fast');
    const accepted = inbox<WebSocketReadPeer>();
    const listener = await listenWebSocketReadServer(inbound.lookup, accepted.push, sameIds());
    t.after(() => listener.close());
    const client = await connectWebSocketReadPeer(listener.port, outbound.lookup, sameIds());
    const server = await accepted.next();

    const clientSlow = observe(client.readKey('server-slow'));
    const serverSlow = observe(server.readKey('client-slow'));
    const clientFast = client.readKey('server-fast');
    const serverFast = server.readKey('client-fast');
    await Promise.all([inbound.started, outbound.started]);
    assert.deepEqual(inbound.calls, ['server-slow', 'server-fast']);
    assert.deepEqual(outbound.calls, ['client-slow', 'client-fast']);
    assert.equal(wire.size, 2, 'two endpoints on one connection');
    assert.deepEqual([...wire.values()].map(messages => messages.map(message => message.interactionId)), [
        [FIRST, SECOND], [FIRST, SECOND],
    ]);

    outbound.release('client-fast', 'from client fast');
    inbound.release('server-fast', 'from server fast');
    assert.deepEqual(await serverFast, value('from client fast'));
    assert.deepEqual(await clientFast, value('from server fast'));
    assert.equal(clientSlow.settled(), false);
    assert.equal(serverSlow.settled(), false);

    inbound.release('server-slow', 'from server slow');
    outbound.release('client-slow', 'from client slow');
    assert.deepEqual(await clientSlow.result, value('from server slow'));
    assert.deepEqual(await serverSlow.result, value('from client slow'));
});

test('silent rejection preserves pending reads on this socket and on a second live socket', TIMEOUT, async t => {
    const accepted = inbox<WebSocketReadPeer>();
    const lookups: string[] = [];
    const listener = await listenWebSocketReadServer(key => {
        lookups.push(key);
        return key;
    }, accepted.push, sameIds());
    t.after(() => listener.close());
    const first = await rawPeer(t, listener.port);
    const server = await accepted.next();
    const second = await rawPeer(t, listener.port);
    const otherServer = await accepted.next();
    assert.notEqual(server, otherServer);

    const slow = observe(server.readKey('remote'));
    assert.deepEqual(await first.messages.next(), request(FIRST, 'remote'));

    // A terminal on the wrong socket is observed before a valid marker round trip on that socket.
    second.socket.send(terminal(FIRST, 'wrong connection'));
    second.socket.send(request(MARKER, 'other-marker'));
    assert.deepEqual(await second.messages.next(), terminal(MARKER, 'other-marker'));
    assert.equal(slow.settled(), false);

    first.socket.send(terminal(OTHER, 'wrong id'));
    first.socket.send(terminal(FIRST, 'text frame').toString());
    first.socket.send(Buffer.from(encodeMessage({
        policy: ONE_WAY_POLICY,
        role: 'initiation',
        interactionId: FIRST,
        body: [{ path: '$.message', kind: 'StringLiteral', value: 'wrong policy' }],
    })));
    first.socket.send(Buffer.concat([terminal(FIRST, 'trailing bytes'), Buffer.from([0xff])]));
    first.socket.send(request(MARKER, 'this-marker'));
    assert.deepEqual(await first.messages.next(), terminal(MARKER, 'this-marker'));
    assert.equal(slow.settled(), false);

    first.socket.send(terminal(FIRST, 'correct'));
    assert.deepEqual(await slow.result, value('correct'));

    const next = observe(server.readKey('another'));
    assert.deepEqual(await first.messages.next(), request(SECOND, 'another'));
    first.socket.send(terminal(FIRST, 'old result'));
    first.socket.send(request(OTHER, 'replay-marker'));
    assert.deepEqual(await first.messages.next(), terminal(OTHER, 'replay-marker'));
    assert.equal(next.settled(), false);
    first.socket.send(Buffer.from(encodeMessage({
        role: 'protocol-error', interactionId: SECOND, errorId: ERROR_ID,
    })));
    assert.deepEqual(await next.result, { kind: 'protocol-error', errorId: ERROR_ID });
    first.socket.send(request(FIRST, 'error-marker'));
    assert.deepEqual(await first.messages.next(), terminal(FIRST, 'error-marker'));
    assert.deepEqual(lookups, ['other-marker', 'this-marker', 'replay-marker', 'error-marker']);
});

test('reassembles one binary Telex message and ignores duplicate initiations before and after settlement', TIMEOUT, async t => {
    const lookup = controlled('welcome', 'before', 'after');
    const listener = await listenWebSocketReadServer(lookup.lookup, () => {});
    t.after(() => listener.close());
    const { socket, messages } = await rawPeer(t, listener.port);
    const bytes = readFileSync(new URL('read-request.telex', FIXTURES));
    const response = readFileSync(new URL('read-response.telex', FIXTURES));

    socket.send(bytes.subarray(0, 80), { binary: true, fin: false });
    const pong = once(socket, 'pong');
    socket.ping('fragment seen');
    const [ping] = await pong;
    assert.deepEqual(ping, Buffer.from('fragment seen'));
    assert.deepEqual(lookup.calls, []);
    socket.send(bytes.subarray(80), { binary: true, fin: true });
    await lookup.wait('welcome');
    assert.deepEqual(lookup.calls, ['welcome'], 'the completed fragmented message reaches the lookup');

    socket.send(bytes);
    socket.send(request(SECOND, 'before'));
    lookup.release('before', 'marker while pending');
    assert.deepEqual(await messages.next(), terminal(SECOND, 'marker while pending'));
    assert.deepEqual(lookup.calls, ['welcome', 'before']);

    lookup.release('welcome', 'café');
    assert.deepEqual(await messages.next(), response);
    socket.send(bytes);
    socket.send(request(OTHER, 'after'));
    lookup.release('after', 'marker after settlement');
    assert.deepEqual(await messages.next(), terminal(OTHER, 'marker after settlement'));
    assert.deepEqual(lookup.calls, ['welcome', 'before', 'after']);
});

test('disconnect settles overlapping local reads once and reconnect starts a fresh correlation scope', TIMEOUT, async t => {
    const wire = traceWire(t);
    const inbound = controlled('old-server', 'new-server');
    const outbound = controlled('old-client', 'new-client');
    const accepted = inbox<WebSocketReadPeer>();
    const listener = await listenWebSocketReadServer(inbound.lookup, accepted.push, { createInteractionId: () => FIRST });
    t.after(() => listener.close());

    const oldClient = await connectWebSocketReadPeer(listener.port, outbound.lookup, { createInteractionId: () => FIRST });
    const oldServer = await accepted.next();
    const oldLeft = oldClient.readKey('old-server');
    const oldRight = oldServer.readKey('old-client');
    await Promise.all([inbound.wait('old-server'), outbound.wait('old-client')]);
    await oldClient.close();
    await oldServer.closed;
    assert.deepEqual(await Promise.all([oldLeft, oldRight]), [unknown('transport'), unknown('transport')]);
    assert.deepEqual(await oldServer.readKey('closed'), unknown('transport'));

    const newClient = await connectWebSocketReadPeer(listener.port, outbound.lookup, { createInteractionId: () => FIRST });
    const newServer = await accepted.next();
    const newLeft = observe(newClient.readKey('new-server'));
    const newRight = observe(newServer.readKey('new-client'));
    await Promise.all([inbound.wait('new-server'), outbound.wait('new-client')]);
    inbound.release('old-server', 'old server result');
    outbound.release('old-client', 'old client result');
    await setImmediate();
    assert.equal(newLeft.settled(), false);
    assert.equal(newRight.settled(), false);
    assert.equal(wire.size, 4, 'each connection has its own two endpoints');
    for (const messages of wire.values()) {
        assert.deepEqual(messages.map(message => [message.role, message.interactionId]), [['initiation', FIRST]]);
    }
    assert.deepEqual(inbound.calls, ['old-server', 'new-server']);
    assert.deepEqual(outbound.calls, ['old-client', 'new-client']);

    outbound.release('new-client', 'new client result');
    inbound.release('new-server', 'new server result');
    assert.deepEqual(await newLeft.result, value('new server result'));
    assert.deepEqual(await newRight.result, value('new client result'));
    assert.deepEqual(await Promise.all([oldLeft, oldRight]), [unknown('transport'), unknown('transport')]);
});

test('listener shutdown aborts active channels and waits for their closed notification', TIMEOUT, async () => {
    const inbound = controlled('held-by-server');
    const outbound = controlled('held-by-client');
    const accepted = inbox<WebSocketReadPeer>();
    const listener = await listenWebSocketReadServer(inbound.lookup, accepted.push);
    try {
        const client = await connectWebSocketReadPeer(listener.port, outbound.lookup);
        const server = await accepted.next();
        const left = observe(client.readKey('held-by-server'));
        const right = observe(server.readKey('held-by-client'));
        await Promise.all([inbound.started, outbound.started]);
        await listener.close();
        assert.equal(right.settled(), true);
        await client.closed;
        assert.deepEqual(await Promise.all([left.result, right.result]), [unknown('transport'), unknown('transport')]);
        inbound.release('held-by-server', 'unused');
        outbound.release('held-by-client', 'unused');
    } finally {
        await listener.close();
    }
});

test('listener shutdown settles pending reads before the carrier can deliver deferred data', TIMEOUT, async t => {
    const accepted = inbox<WebSocketReadPeer>();
    const listener = await listenWebSocketReadServer(key => key, accepted.push, { createInteractionId: () => FIRST });
    t.after(() => listener.close());
    const raw = await rawPeer(t, listener.port);
    const server = await accepted.next();
    const pending = server.readKey('pending');
    assert.deepEqual(await raw.messages.next(), request(FIRST, 'pending'));

    const terminate = WebSocket.prototype.terminate;
    t.mock.method(WebSocket.prototype, 'terminate', function (this: WebSocket) {
        terminate.call(this);
        if (this !== raw.socket) {
            // Model the receiver delivering a complete message while its close notification is still queued.
            this.emit('message', terminal(FIRST, 'late'), true);
        }
    });
    await listener.close();
    assert.deepEqual(await pending, unknown('transport'));
});

test('timeout frees pending state and the same live connection never reuses an issued ID', TIMEOUT, async t => {
    const accepted = inbox<WebSocketReadPeer>();
    const ids = [FIRST, FIRST, SECOND];
    const listener = await listenWebSocketReadServer(key => key, accepted.push, {
        createInteractionId: () => ids.shift()!,
    });
    t.after(() => listener.close());
    const { socket, messages } = await rawPeer(t, listener.port);
    const server = await accepted.next();

    const expired = server.readKey('expired', 50);
    assert.deepEqual(await messages.next(), request(FIRST, 'expired'));
    assert.deepEqual(await expired, unknown('timeout'));
    await assert.rejects(server.readKey('reuse'), /already been used/);

    const fresh = observe(server.readKey('fresh'));
    assert.deepEqual(await messages.next(), request(SECOND, 'fresh'));
    socket.send(terminal(FIRST, 'never settle'));
    socket.send(request(MARKER, 'marker'));
    assert.deepEqual(await messages.next(), terminal(MARKER, 'marker'));
    assert.equal(fresh.settled(), false);
    socket.send(terminal(SECOND, 'fresh'));
    assert.deepEqual(await fresh.result, value('fresh'));
});

test('outbound reads and server callbacks stay bounded during reconnect', TIMEOUT, async t => {
    const wire = traceWire(t);
    const keys = Array.from({ length: 16 }, (_, index) => 'held-' + index);
    const lookup = controlled(...keys, 'after-release');
    const listener = await listenWebSocketReadServer(lookup.lookup, () => {});
    t.after(() => listener.close());

    let allocated = 0;
    const first = await connectWebSocketReadPeer(listener.port, () => undefined, {
        createInteractionId() {
            assert.ok(allocated < keys.length, 'saturated peer skips its ID factory');
            allocated++;
            return randomUUID();
        },
    });
    const pending = keys.map(key => first.readKey(key));
    await lookup.startedFor(keys);
    assert.deepEqual(await first.readKey('local-limit'), unknown('capacity'));
    assert.equal(allocated, keys.length);
    assert.deepEqual([...wire.values()].map(messages => messages.length), [keys.length]);
    assert.deepEqual(lookup.calls, keys);
    await first.close();
    assert.deepEqual(await Promise.all(pending), keys.map(() => unknown('transport')));

    const second = await connectWebSocketReadPeer(listener.port, () => undefined);
    assert.deepEqual(await second.readKey('remote-limit', 50), unknown('timeout'));
    assert.deepEqual(lookup.calls, keys);
    for (const key of keys) {
        lookup.release(key, 'closed peer work');
    }
    await setImmediate();
    const resumed = second.readKey('after-release');
    lookup.release('after-release', 'now admitted');
    assert.deepEqual(await resumed, value('now admitted'));
});

test('application validation and lookup misses retain the HTTP read payload semantics', TIMEOUT, async t => {
    const calls: string[] = [];
    const listener = await listenWebSocketReadServer(key => {
        calls.push(key);
        return undefined;
    }, () => {});
    t.after(() => listener.close());
    const client = await connectWebSocketReadPeer(listener.port, () => undefined);
    assert.deepEqual(await client.readKey('bad key'), application('$.error', 'invalid-read'));
    assert.deepEqual(await client.readKey('absent'), application('$.error', 'not-found'));
    assert.deepEqual(calls, ['absent']);
});

test('a live connection keeps a bounded history of allocated IDs', TIMEOUT, async t => {
    const wire = traceWire(t);
    const listener = await listenWebSocketReadServer(key => key, () => {});
    t.after(() => listener.close());
    const client = await connectWebSocketReadPeer(listener.port, () => undefined);
    for (let index = 0; index < 256; index++) {
        assert.deepEqual(await client.readKey('accepted'), value('accepted'));
    }
    assert.deepEqual(await client.readKey('id-limit'), unknown('capacity'));
    assert.deepEqual([...wire.values()].map(messages => messages.length), [256, 256]);
    await client.close();
    const reconnected = await connectWebSocketReadPeer(listener.port, () => undefined);
    assert.deepEqual(await reconnected.readKey('fresh-scope'), value('fresh-scope'));
});

test('requires the exact upgrade path and subprotocol and bounds complete message bytes', TIMEOUT, async t => {
    const lookups: string[] = [];
    let connections = 0;
    const listener = await listenWebSocketReadServer(key => {
        lookups.push(key);
        return key;
    }, () => { connections++; });
    t.after(() => listener.close());
    for (const [path, protocol] of [
        ['/elsewhere', WEBSOCKET_SUBPROTOCOL],
        ['/poem?query', WEBSOCKET_SUBPROTOCOL],
        ['/poem', 'other.protocol'],
    ] as const) {
        const socket = new WebSocket('ws://127.0.0.1:' + listener.port + path, protocol);
        socket.on('error', () => {});
        await assert.rejects(once(socket, 'open'));
    }
    const legacy = await probeUpgrade(listener.port, '8', true);
    assert.equal(legacy.statusCode, 426);
    assert.equal(legacy.headers.upgrade, 'websocket');
    assert.equal(legacy.headers['sec-websocket-version'], '13');
    const missingHost = await probeUpgrade(listener.port, '13', false);
    assert.equal(missingHost.statusCode, 400);
    assert.equal(connections, 0);
    const { socket } = await rawPeer(t, listener.port);
    const closed = once(socket, 'close');
    socket.send(Buffer.alloc(MAX_BODY_BYTES + 1));
    await closed;
    assert.equal(connections, 1);
    assert.deepEqual(lookups, []);
});

test('the connector rejects an HTTP/1.0 upgrade', TIMEOUT, async t => {
    const http = createServer();
    http.on('upgrade', (incoming, socket) => {
        const key = incoming.headers['sec-websocket-key'];
        assert.equal(typeof key, 'string');
        const accept = createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
        socket.end([
            'HTTP/1.0 101 Switching Protocols', 'Connection: Upgrade', 'Upgrade: websocket',
            'Sec-WebSocket-Accept: ' + accept, 'Sec-WebSocket-Protocol: ' + WEBSOCKET_SUBPROTOCOL, '', '',
        ].join('\r\n'));
    });
    const port = await listenHttp(t, http);
    await assert.rejects(connectWebSocketReadPeer(port, () => undefined));
});

test('a failed option lookup leaves the listener without an extra connection', TIMEOUT, async t => {
    const failure = new Error('unavailable ID factory');
    let connections = 0;
    const listener = await listenWebSocketReadServer(key => key, () => { connections++; });
    t.after(() => listener.close());
    await assert.rejects(connectWebSocketReadPeer(listener.port, () => undefined, {
        get createInteractionId(): () => string { throw failure; },
    }), error => error === failure);
    const peer = await connectWebSocketReadPeer(listener.port, () => undefined);
    assert.deepEqual(await peer.readKey('healthy'), value('healthy'));
    assert.equal(connections, 1);
});

test('a complete terminal delivered before disconnect settles the read', TIMEOUT, async t => {
    const http = createServer();
    const carrier = new WebSocketServer({ noServer: true, clientTracking: false });
    t.after(() => carrier.close());
    http.on('upgrade', (incoming, transport, head) => {
        carrier.handleUpgrade(incoming, transport, head, socket => {
            socket.on('message', () => {
                socket.send(terminal(FIRST, 'received before loss'));
                transport.end();
            });
        });
    });
    const port = await listenHttp(t, http);
    const peer = await connectWebSocketReadPeer(port, () => undefined, { createInteractionId: () => FIRST });
    assert.deepEqual(await peer.readKey('read-before-fin'), value('received before loss'));
    await peer.closed;
});

test('detached connection notifications are bounded across repeated connections', TIMEOUT, async t => {
    const hold = deferred<void>();
    const ready = inbox<void>();
    const listener = await listenWebSocketReadServer(() => undefined, () => {
        ready.push();
        return hold.promise;
    });
    t.after(() => listener.close());
    for (let index = 0; index < 16; index++) {
        const peer = await connectWebSocketReadPeer(listener.port, () => undefined);
        await ready.next();
        await peer.close();
    }
    await assert.rejects(connectWebSocketReadPeer(listener.port, () => undefined), /503/);
    hold.resolve();
    await setImmediate();
    const peer = await connectWebSocketReadPeer(listener.port, () => undefined);
    await ready.next();
    await peer.close();
});

async function listenHttp(t: TestContext, server: Server) {
    const sockets = new Set<Socket>();
    server.on('connection', socket => {
        sockets.add(socket);
        socket.once('close', () => sockets.delete(socket));
    });
    server.listen(0, '127.0.0.1');
    t.after(() => new Promise<void>(resolve => {
        server.close(() => resolve());
        for (const socket of sockets) {
            socket.destroy();
        }
    }));
    await once(server, 'listening');
    const address = server.address();
    assert.ok(address && typeof address !== 'string');
    return address.port;
}

async function probeUpgrade(port: number, version: string, setHost: boolean) {
    return new Promise<IncomingMessage>((resolve, reject) => {
        const outgoing = httpRequest({
            host: '127.0.0.1', port, path: '/poem', setHost, agent: false,
            headers: {
                connection: 'Upgrade', upgrade: 'websocket',
                'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==',
                'sec-websocket-version': version, 'sec-websocket-protocol': WEBSOCKET_SUBPROTOCOL,
            },
        }, response => {
            response.resume();
            resolve(response);
        });
        outgoing.on('upgrade', (response, socket) => {
            socket.destroy();
            resolve(response);
        });
        outgoing.on('error', reject);
        outgoing.end();
    });
}

function sameIds() {
    const ids = [FIRST, SECOND];
    return { createInteractionId: () => ids.shift()! };
}

function traceWire(t: TestContext) {
    const bySocket = new Map<WebSocket, ReturnType<typeof decodeMessage>[]>();
    const send = WebSocket.prototype.send;
    t.mock.method(WebSocket.prototype, 'send', function (this: WebSocket, ...args: Parameters<typeof send>) {
        const bytes = args[0];
        assert.ok(Buffer.isBuffer(bytes), 'native peer emits binary Telex');
        let messages = bySocket.get(this);
        if (messages === undefined) {
            messages = [];
            bySocket.set(this, messages);
        }
        messages.push(decodeMessage(bytes));
        send.apply(this, args);
    });
    return bySocket;
}

async function rawPeer(t: TestContext, port: number) {
    const socket = new WebSocket('ws://127.0.0.1:' + port + '/poem', WEBSOCKET_SUBPROTOCOL, {
        perMessageDeflate: false,
    });
    t.after(() => socket.terminate());
    const messages = inbox<Buffer>();
    socket.on('message', (data, binary) => {
        assert.ok(binary && Buffer.isBuffer(data), 'peer sends binary Telex');
        const decoded = decodeMessage(data);
        assert.ok(decoded);
        messages.push(data);
    });
    await once(socket, 'open');
    return { socket, messages };
}

function request(id: string, key: string): Buffer {
    return Buffer.from(encodeMessage({
        role: 'initiation', interactionId: id,
        body: [{ path: '$.key', kind: 'StringLiteral', value: key }],
    }));
}

function terminal(id: string, text: string): Buffer {
    return Buffer.from(encodeMessage({
        role: 'application-response', interactionId: id,
        body: [{ path: '$.value', kind: 'StringLiteral', value: text }],
    }));
}

function controlled(...keys: string[]) {
    const calls: string[] = [];
    const slots = new Map(keys.map(key => [key, {
        called: deferred<void>(), reply: deferred<string>(),
    }]));
    const slot = (key: string) => {
        const entry = slots.get(key);
        assert.ok(entry, 'unexpected lookup: ' + key);
        return entry;
    };
    return {
        calls,
        started: Promise.all(keys.map(key => slot(key).called.promise)),
        startedFor: (names: string[]) => Promise.all(names.map(key => slot(key).called.promise)),
        wait: (key: string) => slot(key).called.promise,
        lookup(key: string) {
            calls.push(key);
            const entry = slot(key);
            entry.called.resolve();
            return entry.reply.promise;
        },
        release(key: string, result: string) {
            slot(key).reply.resolve(result);
        },
    };
}

function inbox<T>() {
    const queued: T[] = [];
    const waiting: ((item: T) => void)[] = [];
    return {
        push(item: T) {
            const reader = waiting.shift();
            if (reader === undefined) {
                queued.push(item);
            } else {
                reader(item);
            }
        },
        async next(): Promise<T> {
            if (queued.length > 0) {
                return queued.shift()!;
            }
            return new Promise(resolve => waiting.push(resolve));
        },
    };
}

function deferred<T>() {
    let resolve!: (value: T) => void;
    const promise = new Promise<T>(done => { resolve = done; });
    return { promise, resolve };
}

function observe(result: Promise<WebSocketReadOutcome>) {
    let settled = false;
    void result.then(() => { settled = true; });
    return { result, settled: () => settled };
}

function value(text: string) {
    return application('$.value', text);
}

function application(path: string, text: string) {
    return { kind: 'application', body: [{ path, kind: 'StringLiteral', value: text }] };
}

function unknown(reason: string) {
    return { kind: 'unknown', reason };
}
