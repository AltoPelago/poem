import assert from 'node:assert/strict';
import test from 'node:test';
import { Binding, MEDIA_TYPE_V2, WEBSOCKET_SUBPROTOCOL_V2 } from '../typescript/dist/binding.js';
import { ONE_WAY_POLICY, SINGLE_POLICY, limits } from '../typescript/dist/poem.js';
import { aes, project } from './provider.mjs';

const http = Binding.select('http', 2, MEDIA_TYPE_V2, aes);
const ws = Binding.select('websocket', 2, WEBSOCKET_SUBPROTOCOL_V2, aes);
const article = { path: '$.article', kind: 'ProseLiteral', value: 'one\n  two  ' };
const initiation = { policy: ONE_WAY_POLICY, role: 'initiation', body: [article] };
const interactionId = '574f9552-ccce-4611-a742-5adaed4acb9f';

test('binding 2 is explicit and a WebSocket one-way message requires an interaction', () => {
    assert.throws(() => Binding.select('http', 2, MEDIA_TYPE_V2), { code: 'binding' });
    assert.throws(() => Binding.select('http', 2, MEDIA_TYPE_V2 + '; charset=utf-8', aes), { code: 'binding' });
    assert.throws(() => Binding.select('websocket', 2, WEBSOCKET_SUBPROTOCOL_V2.toUpperCase(), aes), { code: 'binding' });
    assert.throws(() => ws.decode(http.encode(initiation)), { code: 'envelope' });
    assert.deepEqual(ws.receive(ws.encode({ ...initiation, interactionId }), 'article'), article);
});

test('both transports preserve prose in single-response roles and restrict one-way delivery', () => {
    for (const route of [http, ws]) {
        for (const role of ['initiation', 'application-response', 'protocol-error']) {
            const message = { policy: SINGLE_POLICY, role, interactionId,
                ...(role === 'protocol-error' ? { errorId: 'service.invalid' } : { body: [article] }) };
            const wire = route.encode(message);
            assert.deepEqual(route.decode(wire), message);
            assert.throws(() => route.receive(wire, 'article'), { code: 'envelope' });
        }
    }
});

test('noncanonical, oversized or unestablished input cannot be delivered', () => {
    const wire = Buffer.from(http.encode(initiation)).toString();
    assert.throws(() => http.decode(Buffer.from(wire.replaceAll('\n', '\r\n'))), { code: 'carrier' });
    assert.throws(() => http.decode(new Uint8Array(limits.maxInputBytes + 1)), { code: 'carrier' });
    assert.throws(() => http.encode({ ...initiation, body: [{ ...article, value: '  bad' }] }), { code: 'carrier' });
    assert.throws(() => http.encode({ ...initiation, body: [{ header: '$.poem.interaction', kind: 'StringLiteral',
        value: interactionId }] }), { code: 'envelope' });
});

test('the candidate folds both header spellings and retains authored body datatypes', () => {
    const fields = '{protocol="poem.v1", policy="poem.oneway.v1", role="initiation"}';
    const body = '\narticle:prose = >`  first\n    second  `';
    const short = http.encodeDocument(project(':poem=' + fields + body), 'article');
    const full = http.encodeDocument(project(':aeon={poem=' + fields + '}' + body), 'article');
    assert.deepEqual(short, full);
    assert.deepEqual(http.receive(short, 'article'), { ...article, value: 'first\n  second  ', datatype: 'prose', generics: [], clarifiers: [] });
    assert.throws(() => http.encodeDocument(project(':poem=' + fields + '\nmessage = >`Hello`'), 'fifo'),
        { code: 'application' });
});

test('native send rejects an oversized count before walking slots or calling the carrier', () => {
    let reads = 0;
    const body = Array.from({ length: limits.maxEvents - 3 }, () => article);
    Object.defineProperty(body, 0, { get() { reads++; return article; } });
    assert.throws(() => http.encode({ ...initiation, body }), { code: 'carrier' });
    assert.equal(reads, 0);
    let calls = 0;
    const binding = Binding.select('http', 2, MEDIA_TYPE_V2, {
        ...aes, encodeTelex2() { calls++; throw new Error('oversize reached codec'); },
    });
    assert.throws(() => binding.encodeDocument([{ ...article, value: 'x'.repeat(limits.maxLineBytes) }]), { code: 'carrier' });
    assert.equal(calls, 0);
});
