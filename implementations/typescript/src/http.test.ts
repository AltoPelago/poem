import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, type Server, type ServerResponse } from 'node:http';
import { test, type TestContext } from 'node:test';
import { listenReadServer, MEDIA_TYPE, readKey } from './http.js';
import { decodeMessage, encodeMessage, InvalidMessage } from './poem.js';

const readFixture = readFileSync(new URL('../../../vectors/http/read-request.telex', import.meta.url), 'utf8');
const terminalFixture = readFileSync(new URL('../../../vectors/http/read-response.telex', import.meta.url), 'utf8');
const missingProjection = readFileSync(new URL('../../../vectors/http/read-missing-projection.telex', import.meta.url), 'utf8');
const fixtureId = '574f9552-ccce-4611-a742-5adaed4acb9f';
const valueRecord = { path: '$.value', kind: 'StringLiteral', value: 'café' };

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
        throw new InvalidMessage('metadata');
    }));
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
    ['unsupported protocol', readFixture.replace('value=poem.v1', 'value=poem.v2')],
    ['unsupported policy', readFixture.replace('value=poem.single.v1', 'value=poem.oneway.v1')],
    ['terminal role in a request', terminalFixture],
    ['unknown role', readFixture.replace('value=initiation', 'value=unknown')],
    ['invalid interaction ID', readFixture.replace(fixtureId, 'invalid')],
    ['missing required field', readFixture.replace(/header=.*\.interaction\nkind=StringLiteral\nvalue=.*\n\n/u, '')],
    ['duplicate metadata', readFixture.replace('path=$.key', 'header=$.["aeon:poem"].role\nkind=StringLiteral\nvalue=initiation\n\npath=$.key')],
    ['unknown header', readFixture.replace('path=$.key', 'header=$.["aeon:poem"].future\nkind=StringLiteral\nvalue=1\n\npath=$.key')],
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
        }));
        const response = await post(port, body);
        assert.equal(response.status, 400);
        assert.equal(await response.text(), '');
        assert.equal(dispatches, 0);
    });
}

test('server rejects a transport-only media type before dispatch', async t => {
    const port = serverPort(t, await listenReadServer(() => assert.fail('unexpected dispatch')));
    const response = await post(port, readFixture, 'text/plain');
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

test('a late terminal cannot replace a timeout or trigger another request', async t => {
    let requests = 0;
    let reply: (() => void) | undefined;
    const port = await replyServer(t, (interactionId, response) => {
        requests += 1;
        reply = () => send(response, terminalFixture.replace(fixtureId, interactionId));
    });
    const outcome = await readKey(port, 'welcome', 250);
    assert.deepEqual(outcome, { kind: 'unknown', reason: 'timeout' });
    assert.ok(reply);
    reply();
    assert.equal(requests, 1);
    assert.deepEqual(outcome, { kind: 'unknown', reason: 'timeout' });
});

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
