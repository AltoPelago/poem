import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import { readFileSync } from 'node:fs';
import http, { createServer, request, type Server, type ServerResponse } from 'node:http';
import { syncBuiltinESMExports } from 'node:module';
import { test, type TestContext } from 'node:test';
import timers from 'node:timers';
import promiseTimers from 'node:timers/promises';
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
    const port = await replyServer(t, (_id, response) => send(response, Buffer.from([0xff])));
    assert.deepEqual(await readKey(port, 'welcome'), { kind: 'unknown', reason: 'representation' });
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
