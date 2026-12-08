import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { EventEmitter, once } from 'node:events';
import { readFileSync } from 'node:fs';
import http, { createServer, request, type IncomingMessage, type RequestOptions, type Server, type ServerResponse } from 'node:http';
import { syncBuiltinESMExports } from 'node:module';
import type { Socket } from 'node:net';
import { test, type TestContext } from 'node:test';
import timers from 'node:timers';
import promiseTimers from 'node:timers/promises';
import { AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, encodeTelex, parseTelex, type TelexRecord } from '@altopelago/aeon-aes';
import { listenReadServer, MEDIA_TYPE, readKey } from './http.js';
import { decodeMessage, encodeMessage, InvalidInitiationMetadata, SINGLE_POLICY } from './poem.js';

const readFixture = readFileSync(new URL('../../../vectors/http/read-request.telex', import.meta.url), 'utf8');
const terminalFixture = readFileSync(new URL('../../../vectors/http/read-response.telex', import.meta.url), 'utf8');
const missingProjection = readFileSync(new URL('../../../vectors/http/read-missing-projection.telex', import.meta.url), 'utf8');
const extraMetadata = readFileSync(new URL('../../../vectors/http/read-extra-metadata.telex', import.meta.url), 'utf8');
const metadataError = readFileSync(new URL('../../../vectors/http/read-invalid-metadata-error.telex', import.meta.url), 'utf8');
const fixtureId = '574f9552-ccce-4611-a742-5adaed4acb9f';
const valueRecord = { path: '$.value', kind: 'StringLiteral', value: 'café' };
const scheduleTimeout = timers.setTimeout;
const wait = promiseTimers.setTimeout;

test('exchanges the checked-in Telex vectors over HTTP', async t => {
    const seen: string[] = [];
    const port = serverPort(t, await listenReadServer(key => {
        seen.push(key);
        return 'café';
    }));
    const response = await post(port, readFixture);
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('content-type'), MEDIA_TYPE);
    assert.deepEqual(Buffer.from(await response.arrayBuffer()), Buffer.from(terminalFixture));
    assert.deepEqual(seen, ['welcome']);
});

test('the client and server agree on application success and failure', async t => {
    const seen: string[] = [];
    const port = serverPort(t, await listenReadServer(key => {
        seen.push(key);
        return key === 'welcome' ? 'café' : undefined;
    }));
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'application', body: [valueRecord] });
    assert.deepEqual(await readKey(port, 'missing'), {
        kind: 'application',
        body: [{ path: '$.error', kind: 'StringLiteral', value: 'not-found' }],
    });
    assert.deepEqual(await readKey(port, 'invalid key'), {
        kind: 'application',
        body: [{ path: '$.error', kind: 'StringLiteral', value: 'invalid-read' }],
    });
    assert.deepEqual(seen, ['welcome', 'missing']);
});

test('valid AES provenance on a read key does not affect lookup', async t => {
    const seen: string[] = [];
    const port = serverPort(t, await listenReadServer(key => {
        seen.push(key);
        return 'café';
    }));
    const withOrigin = readFixture.replace('value=welcome\n', `value=welcome\norigin=sha256:${'a'.repeat(64)}\n`);
    const response = await post(port, withOrigin);
    assert.equal(response.status, 200);
    assert.deepEqual(Buffer.from(await response.arrayBuffer()), Buffer.from(terminalFixture));
    assert.deepEqual(seen, ['welcome']);
});

test('errors raised by the lookup remain server failures', async t => {
    const port = serverPort(t, await listenReadServer(() => {
        throw new InvalidInitiationMetadata(fixtureId);
    }, { discloseProtocolErrors: true }));
    const response = await post(port, readFixture);
    assert.equal(response.status, 500);
    assert.equal(await response.text(), '');
});

test('oversized outbound application values are rejected at the representation boundary', async t => {
    const oversizedValue = 'é'.repeat(8192);
    const seen: string[] = [];
    const port = serverPort(t, await listenReadServer(key => {
        seen.push(key);
        return oversizedValue;
    }));
    await assert.rejects(readKey(port, oversizedValue), {
        name: 'RangeError',
        message: 'POEM value exceeds the maximum Telex line length',
    });
    const response = await post(port, readFixture);
    assert.equal(response.status, 500);
    assert.equal(await response.text(), '');
    assert.deepEqual(seen, ['welcome']);
});

const rejectedRequests = [
    ['unsupported protocol', extraMetadata.replace('value=poem.v1', 'value=poem.v2')],
    ['unsupported policy', extraMetadata.replace('value=poem.single.v1', 'value=poem.oneway.v1')],
    ['terminal role in a request', terminalFixture],
    ['terminal role with extra metadata', extraMetadata.replace('value=initiation', 'value=application-response')],
    ['unknown role', extraMetadata.replace('value=initiation', 'value=unknown')],
    ['invalid interaction ID', extraMetadata.replace(fixtureId, 'invalid')],
    ['missing required field', extraMetadata.replace(/header=.*\.interaction\nkind=StringLiteral\nvalue=.*\n\n/u, '')],
    ['ambiguous interaction ID', extraMetadata.replace('path=$.key', 'header=$.["aeon:poem"].interaction\nkind=StringLiteral\nvalue=2b315105-b55d-4d9a-870d-df96d45c588b\n\npath=$.key')],
    ['missing projection', missingProjection],
    ['body-only stream', 'telex.aes=1\n\npath=$.key\nkind=StringLiteral\nvalue=welcome\n'],
    ['defaulted profile', readFixture.replace('profile=aes.complete.v1\n', '')],
    ['partial profile', readFixture.replace('profile=aes.complete.v1', 'profile=aes.partial.v1')],
    ['wrong projection', readFixture.replace('projection=aeon.document.v1', 'projection=aeon.other.v1')],
    ['truncated Telex field', readFixture.slice(0, readFixture.indexOf('value=welcome') + 'value'.length)],
    ['trailing Telex garbage', readFixture + '\ntrailing garbage\n'],
    ['noncanonical escape in a read key', readFixture.replace('value=welcome', 'value=\\u{77}elcome')],
    ['noncanonical escape in protocol metadata', readFixture.replace('value=poem.v1', 'value=\\u{70}oem.v1')],
] as const;

for (const [name, body] of rejectedRequests) {
    test(`server rejects ${name} before dispatch`, async t => {
        let dispatches = 0;
        const port = serverPort(t, await listenReadServer(() => {
            dispatches += 1;
            return 'unexpected';
        }, { discloseProtocolErrors: true }));
        const response = await post(port, body);
        assert.equal(response.status, 400);
        assert.equal(await response.text(), '');
        assert.equal(dispatches, 0);
    });
}

test('default disclosure leaves an otherwise correlatable rejection HTTP-only', async t => {
    let dispatches = 0;
    const port = serverPort(t, await listenReadServer(() => { dispatches += 1; }));
    const response = await post(port, extraMetadata);
    assert.equal(response.status, 400);
    assert.equal(await response.text(), '');
    assert.equal(dispatches, 0);
});

test('opt-in returns the exact correlated protocol-error terminal without dispatch', async t => {
    let dispatches = 0;
    const port = serverPort(t, await listenReadServer(() => {
        dispatches += 1;
        return 'café';
    }, { discloseProtocolErrors: true }));
    const anotherId = '2b315105-b55d-4d9a-870d-df96d45c588b';
    const expectError = async (id: string): Promise<void> => {
        const response = await post(port, extraMetadata.replace(fixtureId, id));
        assert.equal(response.status, 200);
        assert.equal(response.headers.get('content-type'), MEDIA_TYPE);
        const bytes = Buffer.from(await response.arrayBuffer());
        assert.deepEqual(bytes, Buffer.from(metadataError.replace(fixtureId, id)));
        assert.deepEqual(decodeMessage(bytes), {
            policy: SINGLE_POLICY,
            role: 'protocol-error',
            interactionId: id,
            errorId: 'poem.message.invalid-metadata',
        });
    };
    await Promise.all([expectError(fixtureId), expectError(anotherId)]);
    assert.equal(dispatches, 0);
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'application', body: [valueRecord] });
    assert.equal(dispatches, 1);
});

test('echoing a server-generated protocol error cannot elicit another POEM terminal', { timeout: 5000 }, async t => {
    let dispatches = 0;
    const port = serverPort(t, await listenReadServer(() => { dispatches += 1; }, {
        discloseProtocolErrors: true,
    }));
    const first = await post(port, extraMetadata);
    assert.equal(first.status, 200);
    const emittedError = await first.text();
    assert.equal(emittedError, metadataError);
    const unexpectedHeader = extraMetadata.split('\n\n').find(record => record.includes('.unexpected'));
    assert.ok(unexpectedHeader);
    for (const body of [emittedError, emittedError + '\n' + unexpectedHeader + '\n']) {
        const response = await post(port, body);
        assert.equal(response.status, 400);
        assert.equal(response.headers.get('content-type'), null);
        assert.equal(await response.text(), '');
    }
    assert.equal(dispatches, 0);
});

test('server rejects a transport-only media type before dispatch', async t => {
    const port = serverPort(t, await listenReadServer(() => assert.fail('unexpected dispatch'), {
        discloseProtocolErrors: true,
    }));
    const response = await post(port, extraMetadata, 'text/plain');
    assert.equal(response.status, 415);
    assert.equal(await response.text(), '');
});

test('HTTP metadata and header size are checked before dispatch', { timeout: 5000 }, async t => {
    const seen: string[] = [];
    const port = serverPort(t, await listenReadServer(key => { seen.push(key); return 'café'; }, {
        discloseProtocolErrors: true,
    }));
    const cases: [RequestOptions, number][] = [
        [{ headers: ['content-type', MEDIA_TYPE, 'content-type', MEDIA_TYPE] }, 415],
        [{ headers: { 'content-type': MEDIA_TYPE, 'content-encoding': 'identity' } }, 415],
        [{ headers: { 'content-type': MEDIA_TYPE, 'x-padding': 'x'.repeat(4096) } }, 431],
    ];
    for (const [options, status] of cases) {
        const upload = rawUpload(port, Buffer.byteLength(readFixture), options);
        upload.outgoing.end(readFixture);
        const received = await upload.result;
        assert.ok('status' in received, JSON.stringify(received));
        assert.equal(received.status, status);
        assert.equal(received.bytes.length, 0);
        assert.deepEqual(seen, []);
    }
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'application', body: [valueRecord] });
    assert.deepEqual(seen, ['welcome']);
});

test('a body-only digest does not bind POEM metadata or satisfy admission', { timeout: 5000 }, async t => {
    const seen: string[] = [];
    const port = serverPort(t, await listenReadServer(key => { seen.push(key); return 'café'; }, {
        discloseProtocolErrors: true,
    }));
    const body = bodyOnly(readFixture);
    const digest = sha256(body);
    assert.notEqual(sha256(bodyOnly(readFixture.replace('value=welcome', 'value=another'))), digest);
    for (const altered of [
        readFixture.replace('value=poem.v1', 'value=poem.v2'),
        readFixture.replace('value=poem.single.v1', 'value=poem.oneway.v1'),
        readFixture.replace('value=initiation', 'value=application-response'),
    ]) {
        assert.equal(bodyOnly(altered), body);
        assert.equal(sha256(bodyOnly(altered)), digest);
        assert.notEqual(sha256(altered), sha256(readFixture));
        await assertHttpOnlyRejection(await post(port, altered));
    }
    await assertHttpOnlyRejection(await post(port, body));
    const headerlessDocument = encodeTelex(parseTelex(body).records, {
        profile: COMPLETE_AES_PROFILE, projection: AEON_DOCUMENT_PROJECTION,
    });
    assert.throws(() => decodeMessage(Buffer.from(headerlessDocument)), { reason: 'metadata' });
    await assertHttpOnlyRejection(await post(port, headerlessDocument));
    assert.deepEqual(seen, []);
    const good = await post(port, readFixture);
    assert.equal(good.status, 200);
    assert.equal(await good.text(), terminalFixture);
    assert.deepEqual(seen, ['welcome']);

    const peer = await replyServer(t, (interactionId, response) => {
        const correct = terminalFixture.replace(fixtureId, interactionId);
        assert.notEqual(interactionId, fixtureId);
        assert.equal(sha256(bodyOnly(correct)), sha256(bodyOnly(terminalFixture)));
        assert.notEqual(sha256(correct), sha256(terminalFixture));
        send(response, terminalFixture);
    });
    assert.deepEqual(await readKey(peer, 'welcome'), { kind: 'unknown', reason: 'correlation' });
});

test('line, decoded byte, record and path depth limits precede application dispatch', { timeout: 5000 }, async t => {
    const seen: string[] = [];
    const port = serverPort(t, await listenReadServer(key => { seen.push(key); return 'café'; }, {
        discloseProtocolErrors: true,
    }));
    const lineBoundary = extraMetadata.replace('value=unrecognized-extension', `value=${'é'.repeat(2045)}`);
    const beyondLine = lineBoundary.replace('value=é', 'value=xé');
    const reply = await post(port, lineBoundary);
    assert.equal(reply.status, 200);
    assert.equal(await reply.text(), metadataError);
    await assertHttpOnlyRejection(await post(port, beyondLine));

    for (const [atLimit, aboveLimit] of [
        [decodedPayload(8192), decodedPayload(8193)],
        [recordCount(64), recordCount(65)],
        [pathDepth(16), pathDepth(17)],
    ] as const) {
        assert.ok(Buffer.byteLength(aboveLimit) < 16_384);
        const below = await post(port, atLimit);
        assert.equal(below.status, 200);
        assert.deepEqual(decodeMessage(new Uint8Array(await below.arrayBuffer())), {
            policy: SINGLE_POLICY, role: 'application-response', interactionId: fixtureId,
            body: [{ path: '$.error', kind: 'StringLiteral', value: 'invalid-read' }],
        });
        await assertHttpOnlyRejection(await post(port, aboveLimit));
    }
    assert.deepEqual(seen, []);
});

test('wire byte limit rejects an over-limit upload before its final byte', { timeout: 5000 }, async t => {
    const seen: string[] = [];
    const server = await listenReadServer(key => { seen.push(key); return 'café'; });
    const port = serverPort(t, server);
    const exact = wireSizedRequest(16_384);
    const accepted = await post(port, exact);
    assert.equal(accepted.status, 200);
    assert.match(await accepted.text(), /value=invalid-read\n/u);

    const receiving = once(server, 'request');
    const upload = rawUpload(port, 16_386);
    upload.outgoing.write(exact + 'x');
    const [incoming] = await receiving;
    assertEmptyRejection(await upload.result, 400);
    assert.equal(incoming.complete, false);
    assert.deepEqual(seen, []);
});

test('a held upload times out without dispatching a complete Telex prefix', { timeout: 6000 }, async t => {
    const seen: string[] = [];
    const server = await listenReadServer(key => { seen.push(key); return 'café'; });
    const port = serverPort(t, server);
    // Isolate POEM's admission timer from the Node parser and socket timers.
    server.headersTimeout = 0;
    server.requestTimeout = 0;
    server.setTimeout(0);
    const timersScheduled = t.mock.method(globalThis, 'setTimeout');
    let timersBeforeAdmission = 0;
    let admissionDelays: unknown[] = [];
    const prefix = Buffer.from(readFixture);
    const delivered = new Promise<{ incoming: IncomingMessage; started: number; bytes: Buffer }>(resolve => {
        server.prependOnceListener('request', incoming => {
            const started = performance.now();
            timersBeforeAdmission = timersScheduled.mock.callCount();
            const chunks: Buffer[] = [];
            let size = 0;
            incoming.on('data', (chunk: Buffer) => {
                chunks.push(chunk);
                size += chunk.length;
                if (size >= prefix.length) resolve({ incoming, started, bytes: Buffer.concat(chunks) });
            });
        });
    });
    server.once('request', () => {
        admissionDelays = timersScheduled.mock.calls.slice(timersBeforeAdmission).map(call => call.arguments[1]);
    });
    const upload = rawUpload(port, prefix.length + 1, {}, 5_000);
    upload.outgoing.write(prefix);
    const observed = await Promise.race([delivered, upload.result]);
    assert.ok('incoming' in observed, 'the exchange closed before the server received the Telex prefix');
    assert.deepEqual(observed.bytes, prefix);
    assert.deepEqual(admissionDelays, [3_000]);
    assertEmptyRejection(await upload.result, 408);
    // Allow for Node's timer granularity. An early socket reset is not an admission timeout.
    assert.ok(performance.now() - observed.started >= 2_990);
    assert.equal(observed.incoming.complete, false);
    assert.deepEqual(seen, []);
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'application', body: [valueRecord] });
    assert.deepEqual(seen, ['welcome']);
});

test('the connection cap denies another upload until an in-flight slot is free', { timeout: 5000 }, async t => {
    const seen: string[] = [];
    const server = await listenReadServer(key => { seen.push(key); return 'café'; });
    const port = serverPort(t, server);
    const held: ReturnType<typeof rawUpload>[] = [];
    const sockets: Socket[] = [];
    const ready = new Promise<void>(resolve => {
        server.on('request', incoming => {
            sockets.push(incoming.socket);
            if (sockets.length === 16) resolve();
        });
    });
    t.after(() => { for (const { outgoing } of held) outgoing.destroy(); });
    for (let i = 0; i < 16; i++) {
        const upload = rawUpload(port, Buffer.byteLength(readFixture) + 1, {}, 2500);
        upload.outgoing.write(readFixture);
        held.push(upload);
    }
    await ready;
    const extra = rawUpload(port, Buffer.byteLength(readFixture));
    extra.outgoing.end(readFixture);
    assert.deepEqual(await extra.result, { error: 'ECONNRESET' });
    assert.equal(sockets.length, 16);
    assert.deepEqual(seen, []);

    const firstSocket = sockets[0];
    assert.ok(firstSocket);
    // Close an admitted socket and await the receiver observing the freed slot.
    const socketClosed = once(firstSocket, 'close');
    firstSocket.destroy();
    await socketClosed;
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'application', body: [valueRecord] });
    assert.deepEqual(seen, ['welcome']);
});

const rejectedTerminals = [
    ['protocol', (body: string) => body.replace('value=poem.v1', 'value=poem.v2')],
    ['policy', (body: string) => body.replace('value=poem.single.v1', 'value=poem.oneway.v1')],
    ['role', (body: string) => body.replace('value=application-response', 'value=initiation')],
    ['correlation', () => terminalFixture],
    ['metadata', (body: string) => body.replace(/header=.*\.interaction\nkind=StringLiteral\nvalue=.*\n\n/u, '')],
    ['representation', () => ''],
] as const;

for (const [reason, change] of rejectedTerminals) {
    test(`client rejects terminal with invalid ${reason} even under HTTP 200`, async t => {
        let requests = 0;
        const port = await replyServer(t, (interactionId, response) => {
            requests += 1;
            send(response, change(terminalFixture.replace(fixtureId, interactionId)));
        });
        assert.deepEqual(await readKey(port, 'welcome'), { kind: 'unknown', reason });
        assert.equal(requests, 1);
    });
}

test('invalid UTF-8 cannot complete a read', async t => {
    const port = await replyServer(t, (interactionId, response) => {
        const terminal = Buffer.from(terminalFixture.replace(fixtureId, interactionId));
        const scalar = terminal.indexOf(Buffer.from('é'));
        assert.ok(scalar >= 0);
        terminal[scalar + 1] = 0x28;
        send(response, terminal);
    });
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'unknown', reason: 'representation' });
});

test('a complete Telex terminal cannot settle an incomplete HTTP response', { timeout: 5000 }, async t => {
    const port = await replyServer(t, (interactionId, response) => {
        const terminal = terminalFixture.replace(fixtureId, interactionId);
        response.writeHead(200, {
            'content-type': MEDIA_TYPE,
            'content-length': Buffer.byteLength(terminal) + 1,
            connection: 'close',
        }).end(terminal);
    });
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'unknown', reason: 'transport' });
});

test('noncanonical escapes cannot complete a read', async t => {
    const port = await replyServer(t, (interactionId, response) => {
        const terminal = terminalFixture.replace(fixtureId, interactionId).replace('value=café', 'value=caf\\u{E9}');
        send(response, terminal);
    });
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'unknown', reason: 'representation' });
});

test('an empty application body and a protocol error are distinct terminals', async t => {
    const empty = await replyServer(t, (interactionId, response) => {
        send(response, encodeMessage({ interactionId, role: 'application-response', body: [] }));
    });
    const failure = await replyServer(t, (interactionId, response) => {
        send(response, encodeMessage({ interactionId, role: 'protocol-error', errorId: 'poem.resource.busy' }));
    });
    assert.deepEqual(await readKey(empty, 'welcome'), { kind: 'application', body: [] });
    assert.deepEqual(await readKey(failure, 'welcome'), { kind: 'protocol-error', errorId: 'poem.resource.busy' });
});

test('two live requests cannot accept each other’s response', async t => {
    const waiting: { interactionId: string; response: ServerResponse }[] = [];
    const port = await replyServer(t, (interactionId, response) => {
        waiting.push({ interactionId, response });
        const [first, second] = waiting;
        if (first && second) {
            assert.notEqual(first.interactionId, second.interactionId);
            send(first.response, terminalFixture.replace(fixtureId, second.interactionId));
            send(second.response, terminalFixture.replace(fixtureId, first.interactionId));
        }
    });
    const outcomes = await Promise.all([readKey(port, 'welcome'), readKey(port, 'welcome')]);
    assert.deepEqual(outcomes, [
        { kind: 'unknown', reason: 'correlation' },
        { kind: 'unknown', reason: 'correlation' },
    ]);
});

test('HTTP status and redirects cannot supply a POEM terminal', async t => {
    let alternateRequests = 0;
    const alternate = await replyServer(t, (_id, response) => {
        alternateRequests += 1;
        response.writeHead(500).end();
    });
    const port = await replyServer(t, (interactionId, response) => {
        response.writeHead(307, {
            location: `http://127.0.0.1:${alternate}/poem`,
            'content-type': MEDIA_TYPE,
        }).end(terminalFixture.replace(fixtureId, interactionId));
    });
    assert.deepEqual(await readKey(port, 'welcome'), {
        kind: 'unknown', reason: 'http-status', status: 307,
    });
    assert.equal(alternateRequests, 0);
});

test('an HTTP upgrade settles the read without accepting the switched protocol', async t => {
    const port = await replyServer(t, (_interactionId, response) => {
        response.writeHead(101, { connection: 'Upgrade', upgrade: 'other-protocol' }).end();
    });
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    try {
        const outcome = await Promise.race([
            readKey(port, 'welcome', 250),
            new Promise(resolve => { watchdog = setTimeout(() => resolve('pending'), 500); }),
        ]);
        assert.deepEqual(outcome, { kind: 'unknown', reason: 'http-status', status: 101 });
    } finally {
        clearTimeout(watchdog);
    }
});

test('a deadline abort wins while the peer holds its terminal', { timeout: 5000 }, async t => {
    const deadline = new AbortController();
    const progress = new EventEmitter();
    t.mock.method(AbortSignal, 'timeout', () => deadline.signal);
    const assertNoFollowUp = watchOutboundRequests(t);
    let reply: (() => void) | undefined;
    const port = await replyServer(t, (interactionId, response) => {
        reply = () => send(response, terminalFixture.replace(fixtureId, interactionId));
        progress.emit('request-held');
    });
    const requestHeld = once(progress, 'request-held');
    const pending = readKey(port, 'welcome');
    await requestHeld;
    assert.ok(reply);
    deadline.abort();
    const outcome = await pending;
    assert.deepEqual(outcome, { kind: 'unknown', reason: 'timeout' });
    reply();
    await assertNoFollowUp();
    assert.deepEqual(outcome, { kind: 'unknown', reason: 'timeout' });
});

const clockOffsets = [[-1, 'before'], [0, 'at'], [1, 'after']] as const;
const completedRead = { kind: 'application', body: [valueRecord] };
const timedOut = { kind: 'unknown', reason: 'timeout' };

for (const [offset, boundary] of clockOffsets) {
    test(`a terminal completing ${boundary} the client deadline settles once`, { timeout: 5000 }, async t => {
        const progress = new EventEmitter();
        const timeoutMs = 10_000;
        const start = 20_000;
        let now = start;
        let sampleHeader = false;
        let requests = 0;
        let finish: (() => void) | undefined;
        t.mock.method(performance, 'now', () => {
            if (sampleHeader) {
                sampleHeader = false;
                progress.emit('headers-checked');
            }
            return now;
        });

        const port = await replyServer(t, (interactionId, response) => {
            requests++;
            const bytes = Buffer.from(terminalFixture.replace(fixtureId, interactionId));
            finish = () => { response.end(bytes.subarray(-1)); };
            response.writeHead(200, { 'content-type': MEDIA_TYPE, 'content-length': bytes.length });
            response.write(bytes.subarray(0, -1));
            sampleHeader = true;
        });
        const headersChecked = once(progress, 'headers-checked');
        const pending = readKey(port, 'welcome', timeoutMs);
        await headersChecked;
        assert.ok(finish);
        now = start + timeoutMs + offset;
        finish();
        assert.deepEqual(await pending, offset < 0 ? completedRead : timedOut);
        assert.equal(requests, 1);
    });

    test(`a request completing ${boundary} the receiver deadline respects admission`, { timeout: 5000 }, async t => {
        const seen: string[] = [];
        const server = await listenReadServer(key => {
            seen.push(key);
            return 'café';
        });
        const port = serverPort(t, server);
        const start = 20_000;
        let now = start;
        t.mock.method(performance, 'now', () => now);

        // The server's request handler captures its deadline before this listener runs.
        const receiving = once(server, 'request');
        const bytes = Buffer.from(readFixture);
        let finish: (() => void) | undefined;
        const pending = new Promise<{ status: number | undefined; bytes: Buffer }>((resolve, reject) => {
            const outgoing = request({
                host: '127.0.0.1', port, path: '/poem', method: 'POST', agent: false,
                headers: { 'content-type': MEDIA_TYPE, 'content-length': bytes.length },
            }, incoming => {
                const chunks: Buffer[] = [];
                incoming.on('data', chunk => chunks.push(chunk));
                incoming.once('error', reject);
                incoming.once('end', () => resolve({ status: incoming.statusCode, bytes: Buffer.concat(chunks) }));
            });
            outgoing.once('error', reject);
            finish = () => { outgoing.end(bytes.subarray(-1)); };
            outgoing.write(bytes.subarray(0, -1));
        });
        await receiving;
        assert.ok(finish);
        now = start + 3000 + offset;
        finish();
        const received = await pending;
        assert.equal(received.status, offset < 0 ? 200 : 408);
        assert.deepEqual(received.bytes, offset < 0 ? Buffer.from(terminalFixture) : Buffer.alloc(0));
        assert.deepEqual(seen, offset < 0 ? ['welcome'] : []);
    });
}

for (const [description, secondTerminal] of [['duplicate', terminalFixture], ['conflicting', metadataError]] as const) {
    test(`rejects a ${description} terminal appended within the same HTTP body`, { timeout: 5000 }, async t => {
        let requests = 0;
        const port = await replyServer(t, (interactionId, response) => {
            requests++;
            send(response, (terminalFixture + '\n' + secondTerminal).replaceAll(fixtureId, interactionId));
        });
        assert.deepEqual(await readKey(port, 'welcome'), { kind: 'unknown', reason: 'representation' });
        assert.equal(requests, 1);
    });
}

test('replaying an accepted terminal on another exchange does not settle it or alter the first result', { timeout: 5000 }, async t => {
    const ids: string[] = [];
    const port = await replyServer(t, (interactionId, response) => {
        const originalId = ids[0] ?? interactionId;
        ids.push(interactionId);
        send(response, terminalFixture.replace(fixtureId, originalId));
    });
    const first = await readKey(port, 'welcome');
    assert.deepEqual(first, completedRead);
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'unknown', reason: 'correlation' });
    assert.deepEqual(first, completedRead);
    assert.equal(ids.length, 2);
    assert.notEqual(ids[0], ids[1]);
});

for (const [name, alter, expected] of [
    ['valid correlation', (id: string) => metadataError.replace(fixtureId, id),
        { kind: 'protocol-error', errorId: 'poem.message.invalid-metadata' }],
    ['the wrong interaction ID', (_id: string) => metadataError, { kind: 'unknown', reason: 'correlation' }],
    ['an invalid error identity', (id: string) => metadataError.replace(fixtureId, id)
        .replace('value=poem.message.invalid-metadata', 'value=not a valid error identifier'),
        { kind: 'unknown', reason: 'metadata' }],
] as const) {
    test(`a protocol-error terminal with ${name} triggers no follow-up request`, { timeout: 5000 }, async t => {
        const assertNoFollowUp = watchOutboundRequests(t);
        const port = await replyServer(t, (interactionId, response) => {
            send(response, alter(interactionId));
        });
        assert.deepEqual(await readKey(port, 'welcome'), expected);
        await assertNoFollowUp();
    });
}

function watchOutboundRequests(t: TestContext): () => Promise<void> {
    const callbackTimeout = t.mock.method(globalThis, 'setTimeout',
        (...[callback, _delay, ...args]: Parameters<typeof scheduleTimeout>) => {
            return scheduleTimeout(callback, 0, ...args);
        });
    const moduleTimeout = t.mock.method(timers, 'setTimeout', globalThis.setTimeout);
    const promiseTimeout = t.mock.method(promiseTimers, 'setTimeout', (...[, value, options]: Parameters<typeof wait>) => {
        return wait(0, value, options);
    });
    const outbound = t.mock.method(http, 'request');
    syncBuiltinESMExports();
    t.after(() => {
        callbackTimeout.mock.restore();
        moduleTimeout.mock.restore();
        promiseTimeout.mock.restore();
        outbound.mock.restore();
        syncBuiltinESMExports();
    });
    const scheduledTimeouts = () => callbackTimeout.mock.callCount() + promiseTimeout.mock.callCount();
    return async () => {
        // Shorten timeout delays, then drain successive timer turns until no new timeout was registered.
        let scheduled: number;
        do {
            scheduled = scheduledTimeouts();
            await wait(0);
            await new Promise<void>(resolve => setImmediate(resolve));
            assert.equal(outbound.mock.callCount(), 1);
        } while (scheduledTimeouts() !== scheduled);
    };
}

function post(port: number, body: string, contentType = MEDIA_TYPE): Promise<Response> {
    return fetch(`http://127.0.0.1:${port}/poem`, {
        method: 'POST',
        headers: { 'content-type': contentType },
        body,
        signal: AbortSignal.timeout(3_000),
    });
}

function bodyOnly(input: string): string {
    return encodeTelex(parseTelex(input).records.filter(record => record.path !== undefined), {
        profile: COMPLETE_AES_PROFILE,
    });
}

function sha256(text: string): string {
    return createHash('sha256').update(text).digest('hex');
}

async function assertHttpOnlyRejection(response: Response): Promise<void> {
    assert.equal(response.status, 400);
    assert.equal(response.headers.get('content-type'), null);
    assert.equal(response.headers.get('content-length'), '0');
    assert.equal((await response.arrayBuffer()).byteLength, 0);
}

function encodeReadWith(records: readonly TelexRecord[]): string {
    return encodeTelex([...parseTelex(readFixture).records, ...records], {
        profile: COMPLETE_AES_PROFILE,
        projection: AEON_DOCUMENT_PROJECTION,
    });
}

function paddingRecords(values: readonly string[]): TelexRecord[] {
    return values.map((value, i) => ({ path: `$.padding${i}`, kind: 'StringLiteral', value }));
}

function wireSizedRequest(bytes: number): string {
    const prefix = encodeReadWith(paddingRecords(['', '', '', '', '']));
    // The canonical Telex spelling of U+0001 is five ASCII bytes.
    const remaining = bytes - Buffer.byteLength(prefix);
    const padding = '\x01'.repeat(Math.floor(remaining / 25));
    const body = encodeReadWith(paddingRecords([padding, padding, padding, padding, padding + 'x'.repeat(remaining % 25)]));
    assert.equal(Buffer.byteLength(body), bytes);
    return body;
}

function decodedPayload(bytes: number): string {
    const empty = encodeReadWith(paddingRecords(['', '', '']));
    // These records contain plain ASCII field values. The version marker is outside the decoded payload budget.
    const fixedBytes = empty.split('\n').slice(1).reduce((total, line) => {
        return line ? total + line.length - line.indexOf('=') - 1 : total;
    }, 0);
    return encodeReadWith(paddingRecords(['x'.repeat(3000), 'x'.repeat(3000), 'x'.repeat(bytes - fixedBytes - 6000)]));
}

function recordCount(count: number): string {
    const base = parseTelex(readFixture).records.length;
    return encodeReadWith(paddingRecords(Array.from({ length: count - base }, () => 'x')));
}

function pathDepth(depth: number): string {
    const records: TelexRecord[] = [];
    let path = '$';
    for (let i = 0; i < depth; i++) {
        path += '.nested';
        records.push({ path, kind: 'ObjectNode' });
    }
    return encodeReadWith(records);
}

type RawResult = { status: number; bytes: Buffer } | { error: string };

function assertEmptyRejection(result: RawResult, status: number): void {
    if ('error' in result) {
        assert.equal(result.error, 'ECONNRESET');
    } else {
        assert.equal(result.status, status);
        assert.equal(result.bytes.length, 0);
    }
}

function rawUpload(port: number, length: number, options: RequestOptions = {}, timeout = 1500) {
    const headers = Array.isArray(options.headers)
        ? ['host', `127.0.0.1:${port}`, 'content-length', String(length), ...options.headers]
        : { 'content-type': MEDIA_TYPE, 'content-length': length, ...options.headers };
    const outgoing = request({
        host: '127.0.0.1', port, path: '/poem', method: 'POST', agent: false,
        signal: AbortSignal.timeout(timeout), ...options, headers,
    });
    const result = new Promise<RawResult>(resolve => {
        const failed = (error: NodeJS.ErrnoException) => resolve({ error: error.code ?? error.message });
        outgoing.once('error', failed);
        outgoing.once('response', incoming => {
            const chunks: Buffer[] = [];
            incoming.on('data', chunk => chunks.push(chunk));
            incoming.once('error', failed);
            incoming.once('end', () => {
                if (incoming.statusCode === undefined) resolve({ error: 'missing HTTP response status' });
                else resolve({ status: incoming.statusCode, bytes: Buffer.concat(chunks) });
            });
        });
    });
    return { outgoing, result };
}

async function replyServer(
    t: TestContext,
    respond: (interactionId: string, response: ServerResponse) => void,
): Promise<number> {
    const server = createServer(async (incoming, response) => {
        try {
            const chunks: Buffer[] = [];
            for await (const chunk of incoming as AsyncIterable<Buffer>) {
                chunks.push(chunk);
            }
            const initiation = decodeMessage(Buffer.concat(chunks));
            assert.equal(initiation.policy, SINGLE_POLICY);
            assert.equal(initiation.role, 'initiation');
            respond(initiation.interactionId, response);
        } catch (error) {
            response.destroy();
            throw error;
        }
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    return serverPort(t, server);
}

function send(response: ServerResponse, body: string | Buffer): void {
    response.writeHead(200, { 'content-type': MEDIA_TYPE, 'content-length': Buffer.byteLength(body) }).end(body);
}

function serverPort(t: TestContext, server: Server): number {
    t.after(() => {
        server.closeAllConnections();
        return new Promise<void>(resolve => server.close(() => resolve()));
    });
    const address = server.address();
    assert.ok(address && typeof address === 'object');
    return address.port;
}
