import assert from 'node:assert/strict';
import { once } from 'node:events';
import { request } from 'node:http';
import { createConnection } from 'node:net';
import { PassThrough } from 'node:stream';
import { before, describe, test } from 'node:test';

import {
    checkRustWebSocketPeer, openEndpoint, rawClient, rawListener, readPeerLines,
} from './support/websocket-interop.mjs';
import { vectors } from './support/websocket-vectors.mjs';

const languages = ['TypeScript', 'Rust'];
const options = { timeout: 25_000 };
const fixtureId = '574f9552-ccce-4611-a742-5adaed4acb9f';
const secondId = '75eca596-4268-43eb-8c48-55ca3a12a950';
const lossId = 'ee8b7e71-e35a-46b0-a0af-a6b1a2c4e33d';
const otherId = 'a48f5dbb-6f02-4bb0-8f3c-6f977750a51f';
const readFixture = vectors['http/read-request.telex'].toString('utf8');
const replyFixture = vectors['http/read-response.telex'].toString('utf8');
const errorFixture = vectors['http/read-invalid-metadata-error.telex'].toString('utf8');
const oneWayFixture = vectors['http/one-way-request.telex'];
const readBytes = (id, key) => Buffer.from(readFixture.replace(fixtureId, id).replace('value=welcome\n', 'value=' + key + '\n'));
const replyBytes = (id, value) => Buffer.from(replyFixture.replace(fixtureId, id).replace('value=café\n', 'value=' + value + '\n'));
const application = value => ({ kind: 'application', body: [{ path: '$.value', kind: 'StringLiteral', value }] });
const lost = { kind: 'unknown', reason: 'transport' };
const protocolError = { kind: 'protocol-error', errorId: 'poem.message.invalid-metadata' };

before(checkRustWebSocketPeer);

for (const listenerLanguage of languages) {
    for (const connectorLanguage of languages) {
        describe(connectorLanguage + ' connector ↔ ' + listenerLanguage + ' listener', () => {
            test('both native peers overlap reads with shared IDs and complete out of order', options, async t => {
                const listener = await openEndpoint(t, listenerLanguage);
                const connector = await openEndpoint(t, connectorLanguage, listener.port);
                await listener.accepted(1);

                const slowAtListener = connector.read(1, 'slow-listener', fixtureId);
                const slowAtConnector = listener.read(1, 'slow-connector', fixtureId);
                const fastAtListener = connector.read(1, 'fast-listener', secondId);
                const fastAtConnector = listener.read(1, 'fast-connector', secondId);
                await Promise.all([
                    listener.lookup('fast-listener'),
                    listener.lookup('slow-listener'),
                    connector.lookup('fast-connector'),
                    connector.lookup('slow-connector'),
                ]);

                await listener.release('fast-listener', 'rapide côté écoute');
                await connector.release('fast-connector', 'rapide côté connexion');
                assert.deepEqual(await fastAtListener.result(), application('rapide côté écoute'));
                assert.deepEqual(await fastAtConnector.result(), application('rapide côté connexion'));
                assert.equal(slowAtListener.settled, false);
                assert.equal(slowAtConnector.settled, false);

                await listener.release('slow-listener', 'lent côté écoute');
                await connector.release('slow-connector', 'lent côté connexion');
                assert.deepEqual(await slowAtListener.result(), application('lent côté écoute'));
                assert.deepEqual(await slowAtConnector.result(), application('lent côté connexion'));

                await connector.close(1);
                await listener.closed(1);
                assert.deepEqual(listener.connections(), [1]);
                assert.deepEqual(connector.connections(), [1]);
                assert.deepEqual(listener.lookups().sort(), ['fast-listener', 'slow-listener']);
                assert.deepEqual(connector.lookups().sort(), ['fast-connector', 'slow-connector']);
            });

            test('disconnect ends both live reads and reconnect isolates reused IDs', options, async t => {
                const listener = await openEndpoint(t, listenerLanguage);
                const connector = await openEndpoint(t, connectorLanguage, listener.port);
                await listener.accepted(1);
                const reads = [
                    connector.read(1, 'old-listener', lossId),
                    listener.read(1, 'old-connector', lossId),
                ];
                await Promise.all([listener.lookup('old-listener'), connector.lookup('old-connector')]);

                await connector.close(1);
                await listener.closed(1);
                assert.deepEqual(await Promise.all(reads.map(read => read.result())), [lost, lost]);
                assert.deepEqual(listener.connections(), [1]);

                await connector.reconnect(2);
                await listener.accepted(2);
                const atListener = connector.read(2, 'new-listener', lossId);
                const atConnector = listener.read(2, 'new-connector', lossId);
                await Promise.all([listener.lookup('new-listener'), connector.lookup('new-connector')]);

                await listener.release('old-listener', 'old listener result');
                await connector.release('old-connector', 'old connector result');
                assert.equal(atListener.settled, false);
                assert.equal(atConnector.settled, false);

                await listener.release('new-listener', 'new listener result');
                await connector.release('new-connector', 'new connector result');
                assert.deepEqual(await atListener.result(), application('new listener result'));
                assert.deepEqual(await atConnector.result(), application('new connector result'));

                await connector.close(2);
                await listener.closed(2);
                assert.deepEqual(listener.connections(), [1, 2]);
                assert.deepEqual(listener.lookups(), ['old-listener', 'new-listener']);
                assert.deepEqual(connector.lookups(), ['old-connector', 'new-connector']);
                assert.deepEqual(connector.connections(), [1, 2]);
            });
        });
    }
}

for (const language of languages) {
    test(language + ' listener requires the exact upgrade authority and sole protocol offer', options, async t => {
        const listener = await openEndpoint(t, language);
        assert.deepEqual(await probeUpgrade(listener.port, { 'Sec-WebSocket-Extensions': 'permessage-deflate' }), {
            status: 101, protocol: 'poem.telex.v1', extensions: undefined,
        });
        await listener.accepted(1);
        for (const headers of [
            { Host: `localhost:${listener.port}` },
            { 'Sec-WebSocket-Protocol': 'poem.telex.v1, other.v1' },
            { 'Sec-WebSocket-Protocol': ['poem.telex.v1', 'other.v1'] },
            { 'Sec-WebSocket-Protocol': 'poem.telex.v1, poem.telex.v1' },
            { 'Sec-WebSocket-Protocol': ['poem.telex.v1', 'poem.telex.v1'] },
        ]) {
            const response = await probeUpgrade(listener.port, headers);
            assert.equal(response.status, 400, JSON.stringify(headers));
        }
        await listener.stop();
        assert.deepEqual(listener.connections(), [1]);
        assert.deepEqual(listener.lookups(), []);
    });

    for (const role of ['listener', 'connector']) {
        test(language + ' ' + role + ' matches fixture bytes and rejects stale or unrelated messages', options, async t => {
            const { endpoint, wire } = await openRawPair(t, language, role);
            const first = endpoint.read(1, 'welcome', fixtureId);
            assert.deepEqual(await wire.receive(), readBytes(fixtureId, 'welcome'));

            if (role === 'listener') {
                const other = await rawClient(t, endpoint.port);
                await endpoint.accepted(2);
                await other.send(replyBytes(fixtureId, 'wrong socket'));
                await other.send(readBytes(otherId, 'other-socket'));
                await endpoint.lookup('other-socket');
                await endpoint.release('other-socket', 'marker');
                assert.deepEqual(await other.receive(), replyBytes(otherId, 'marker'));
                assert.equal(first.settled, false);
                other.terminate();
                await endpoint.closed(2);
            }

            await wire.send(replyBytes(otherId, 'wrong interaction'));
            await wire.send(replyBytes(fixtureId, 'wrong mode').toString());
            const wrongPolicy = replyBytes(fixtureId, 'wrong policy').toString().replace('poem.single.v1', 'poem.oneway.v1');
            await wire.send(Buffer.from(wrongPolicy));
            const wrongInitiation = readBytes(otherId, 'wrong-policy').toString().replace('poem.single.v1', 'poem.oneway.v1');
            await wire.send(Buffer.from(wrongInitiation));
            await wire.send(oneWayFixture);

            const input = readBytes(fixtureId, 'welcome');
            await wire.send(input.subarray(0, 80), { fin: false });
            await wire.ping(Buffer.from('first fragment'));
            assert.ok(!endpoint.lookups().includes('welcome'), 'incomplete fixture did not dispatch');
            await wire.send(input.subarray(80), { fin: true });
            await endpoint.lookup('welcome');
            assert.equal(first.settled, false);

            await endpoint.release('welcome', 'café');
            assert.deepEqual(await wire.receive(), replyBytes(fixtureId, 'café'));
            await wire.send(replyBytes(fixtureId, 'café'));
            assert.deepEqual(await first.result(), application('café'));

            const next = endpoint.read(1, 'next', secondId);
            assert.deepEqual(await wire.receive(), readBytes(secondId, 'next'));
            await wire.send(replyBytes(fixtureId, 'stale terminal'));
            await wire.send(Buffer.from(errorFixture.replace(fixtureId, secondId)));
            assert.deepEqual(await next.result(), protocolError);

            const pending = endpoint.read(1, 'lost', lossId);
            assert.deepEqual(await wire.receive(), readBytes(lossId, 'lost'));
            await wire.send(readBytes(secondId, 'incomplete'), { fin: false });
            await wire.ping(Buffer.from('truncated input'));
            wire.terminate();
            await endpoint.closed(1);
            assert.deepEqual(await pending.result(), lost);
            assert.deepEqual(endpoint.lookups(), role === 'listener' ? ['other-socket', 'welcome'] : ['welcome']);
        });
    }
}

test('the harness bounds an incomplete event before the next line break', () => {
    const stream = new PassThrough();
    const received = [];
    const failures = [];
    readPeerLines(stream, line => received.push(line), error => failures.push(error));
    stream.write(Buffer.from('fir'));
    stream.write(Buffer.from('st\nsecond\n'));
    assert.deepEqual(received, ['first', 'second']);
    stream.write(Buffer.alloc(32_768, 97));
    assert.deepEqual(failures, []);
    stream.write(Buffer.from('a'));
    assert.match(failures[0]?.message ?? '', /bounded peer event/);
    assert.deepEqual(received, ['first', 'second']);
    stream.end();
});

test('the scripted listener closes a socket before a stalled upgrade completes', options, async t => {
    const partialHead = Buffer.from('GET /poem HTTP/1.1\r\nHost: 127.0.0.1');
    const received = Promise.withResolvers();
    const chunks = [];
    let bytes = 0;
    const server = await rawListener(t, chunk => {
        chunks.push(chunk);
        bytes += chunk.length;
        if (bytes >= partialHead.length) received.resolve(Buffer.concat(chunks, bytes));
    });
    const client = createConnection({ host: '127.0.0.1', port: server.port });
    t.after(() => client.destroy());
    const errors = [];
    client.on('error', error => errors.push(error));
    const closed = new Promise(resolve => client.once('close', resolve));
    await once(client, 'connect');
    client.write(partialHead);
    assert.deepEqual(await received.promise, partialHead);
    await server.stop();
    await closed;
    assert.ok(errors.every(error => error.code === 'ECONNRESET'));
});

async function openRawPair(t, language, role) {
    if (role === 'listener') {
        const endpoint = await openEndpoint(t, language);
        const wire = await rawClient(t, endpoint.port);
        await endpoint.accepted(1);
        return { endpoint, wire };
    }
    const raw = await rawListener(t);
    const endpoint = await openEndpoint(t, language, raw.port);
    return { endpoint, wire: await raw.accepted() };
}

function probeUpgrade(port, overrides) {
    return new Promise((resolve, reject) => {
        const outgoing = request({
            host: '127.0.0.1', port, path: '/poem', agent: false,
            signal: AbortSignal.timeout(5_000),
            headers: {
                Host: `127.0.0.1:${port}`, Connection: 'Upgrade', Upgrade: 'websocket',
                'Sec-WebSocket-Version': '13', 'Sec-WebSocket-Protocol': 'poem.telex.v1',
                'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==', ...overrides,
            },
        });
        outgoing.once('upgrade', (response, socket) => {
            socket.destroy();
            resolve({
                status: response.statusCode,
                protocol: response.headers['sec-websocket-protocol'],
                extensions: response.headers['sec-websocket-extensions'],
            });
        });
        outgoing.once('response', response => {
            response.once('error', reject);
            response.once('end', () => resolve({ status: response.statusCode }));
            response.resume();
        });
        outgoing.once('error', reject);
        outgoing.end();
    });
}
