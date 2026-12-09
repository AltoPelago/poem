import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { before, describe, test } from 'node:test';
import { setImmediate } from 'node:timers/promises';

import {
    MEDIA_TYPE, checkRustPeer, clientFor, listenPeer, post, relay, sendIncomplete,
} from './support/http-interop.mjs';

const fixtures = new URL('../vectors/http/', import.meta.url);
const fixture = name => readFile(new URL(name, fixtures));
const vectors = {
    read: await fixture('read-request.telex'),
    terminal: await fixture('read-response.telex'),
    extra: await fixture('read-extra-metadata.telex'),
    error: await fixture('read-invalid-metadata-error.telex'),
    missingProjection: await fixture('read-missing-projection.telex'),
    oneWay: await fixture('one-way-request.telex'),
    invalidUtf8: await fixture('one-way-invalid-utf8.bin'),
    increment: await fixture('increment-request.telex'),
    committed: await fixture('increment-committed-response.telex'),
};
const fixtureId = '574f9552-ccce-4611-a742-5adaed4acb9f';
const interaction = /^header=\$\.\["aeon:poem"\]\.interaction\nkind=StringLiteral\nvalue=([\da-f]{8}-[\da-f]{4}-4[\da-f]{3}-[89ab][\da-f]{3}-[\da-f]{12})$/m;
const errorId = 'poem.message.invalid-metadata';
const one = { path: '$.revision', kind: 'NumberLiteral', value: '1' };
const string = (path, value) => ({ path, kind: 'StringLiteral', value });
const application = (...body) => ({ kind: 'application', body });
const unknown = reason => ({ kind: 'unknown', reason });
const http = status => ({ kind: 'unknown', reason: 'http-status', status });
const handedOff = { kind: 'handed-off' };

before(checkRustPeer);

for (const initiator of ['TypeScript', 'Rust']) {
    for (const responder of ['TypeScript', 'Rust']) {
        describe(initiator + ' client → ' + responder + ' server', () => {
            const options = { timeout: 20_000 };
            const client = () => clientFor(initiator);

            test('reads return exact correlated bytes and application outcomes', options, async t => {
                const peer = await listenPeer(t, responder, 'read', false);
                const via = await relay(t, peer.port);
                const read = client().read;
                assert.deepEqual(await read(peer.port, 'welcome'), application(string('$.value', 'café')));
                assert.deepEqual(await read(via.port, 'welcome'), application(string('$.value', 'café')));
                assert.equal(via.exchanges.length, 1);
                assertSingle(via.exchanges[0], vectors.read, vectors.terminal);
                assert.deepEqual(await read(peer.port, 'absent'), application(string('$.error', 'not-found')));
                assert.deepEqual(await read(peer.port, 'bad key'), application(string('$.error', 'invalid-read')));
                await peer.stop();
                assert.deepEqual(peer.lookups, ['welcome', 'welcome', 'absent']);
            });

            test('initiator rejects replay, wrong policy, wrong role and multiple terminals', options, async t => {
                const peer = await listenPeer(t, responder, 'read', false);
                const direct = await relay(t, peer.port);
                const read = client().read;
                assert.deepEqual(await read(direct.port, 'welcome'), application(string('$.value', 'café')));
                assert.equal(direct.exchanges.length, 1);
                const first = direct.exchanges[0];
                const firstId = assertSingle(first, vectors.read, vectors.terminal);
                const variants = [
                    ['correlation', () => first.reply.body],
                    ['policy', () => vectors.oneWay],
                    ['role', exchange => exchange.request],
                    ['representation', exchange => Buffer.concat([exchange.reply.body, Buffer.from('\n'), exchange.reply.body])],
                    ['representation', exchange => Buffer.concat([
                        exchange.reply.body, Buffer.from('\n'), correlate(vectors.error, exchange.request),
                    ])],
                ];
                const seen = new Set([firstId]);
                for (const [reason, replyBody] of variants) {
                    const via = await relay(t, peer.port, { replyBody });
                    assert.deepEqual(await read(via.port, 'welcome'), unknown(reason));
                    assert.equal(via.exchanges.length, 1);
                    const id = assertSingle(via.exchanges[0], vectors.read, vectors.terminal);
                    assert.equal(seen.has(id), false, 'new exchange ID');
                    seen.add(id);
                    await via.stop();
                }
                await peer.stop();
                assert.equal(peer.lookups.length, 1 + variants.length);
            });

            test('listener rejects pre-dispatch input and only discloses a correlated protocol error', options, async t => {
                const protectedPeer = await listenPeer(t, responder, 'read', false);
                const disclosure = await listenPeer(t, responder, 'read', true);
                const read = client().read;
                for (const [peer, changes, status] of [
                    [protectedPeer, { requestBody: incoming => correlate(vectors.extra, incoming) }, 400],
                    [disclosure, { requestBody: incoming => correlate(vectors.missingProjection, incoming) }, 400],
                    [disclosure, { requestBody: () => vectors.oneWay }, 400],
                    [disclosure, { requestBody: () => vectors.invalidUtf8 }, 400],
                    [disclosure, { requestType: 'text/plain' }, 415],
                ]) {
                    const via = await relay(t, peer.port, changes);
                    assert.deepEqual(await read(via.port, 'welcome'), http(status));
                    assert.equal(via.exchanges.length, 1);
                    assertReply(via.exchanges[0].reply, status);
                    await via.stop();
                }
                const via = await relay(t, disclosure.port, {
                    requestBody: incoming => correlate(vectors.extra, incoming),
                });
                assert.deepEqual(await read(via.port, 'welcome'), { kind: 'protocol-error', errorId });
                assert.equal(via.exchanges.length, 1, 'protocol error has no follow-up');
                assertSingle(via.exchanges[0], vectors.read, vectors.error);
                assertReply(await post(disclosure.port, via.exchanges[0].reply.body), 400);
                await protectedPeer.stop();
                await disclosure.stop();
                assert.deepEqual(protectedPeer.lookups, []);
                assert.deepEqual(disclosure.lookups, []);
            });

            test('truncated upload leaves revision zero and complete mutation commits once', options, async t => {
                const db = await counter(t);
                const peer = await db.listen(responder);
                const { read, increment } = client();
                assert.equal(revision(db.path), 0);
                await sendIncomplete(peer.port, vectors.increment);
                assert.deepEqual(await read(peer.port, 'counter'), application(string('$.value', '0')));
                assert.deepEqual(await increment(peer.port), application(string('$.status', 'committed'), one));
                await peer.stop();
                assert.equal(revision(db.path), 1);
            });

            test('response lost after visible commit leaves one durable increment', options, async t => {
                const db = await counter(t);
                const peer = await db.listen(responder);
                const { read, increment } = client();
                assert.equal(revision(db.path), 0);
                const via = await relay(t, peer.port, {
                    dropReply: true,
                    afterReply(exchange) {
                        assertSingle(exchange, vectors.increment, vectors.committed);
                        assert.equal(revision(db.path), 1, 'separate SQLite connection sees commit before disconnect');
                    },
                });
                assert.deepEqual(await increment(via.port), unknown('transport'));
                await via.stop();
                assert.equal(via.exchanges.length, 1, 'no retry after reply loss');
                assert.equal(via.connections, 1);
                await peer.stop();
                const reopened = await db.listen(responder);
                assert.deepEqual(await read(reopened.port, 'counter'), application(string('$.value', '1')));
                await reopened.stop();
                assert.equal(revision(db.path), 1);
            });

            for (const dropReply of [false, true]) {
                const title = dropReply ? 'lost acknowledgement still admits one job' : 'bodyless handoff admits one job';
                test(title, options, async t => {
                    const peer = await listenPeer(t, responder, 'one-way', 1);
                    const { handoff } = client();
                    assertReply(await post(peer.port, vectors.invalidUtf8), 400);
                    const full = await relay(t, peer.port);
                    const checkFull = async () => {
                        assert.deepEqual(peer.jobs, [], 'paused worker has not run');
                        assert.deepEqual(await handoff(full.port, 'full'), http(503));
                        assert.equal(full.exchanges.length, 1);
                        assertReply(full.exchanges[0].reply, 503);
                    };
                    if (dropReply) {
                        const via = await relay(t, peer.port, {
                            dropReply,
                            async afterReply(exchange) {
                                assert.deepEqual(exchange.request, vectors.oneWay);
                                assertReply(exchange.reply, 204);
                                await checkFull();
                            },
                        });
                        assert.deepEqual(await handoff(via.port, 'café'), unknown('transport'));
                        await via.stop();
                        assert.equal(via.exchanges.length, 1, 'one handoff request');
                        assert.equal(via.connections, 1);
                    } else {
                        assert.deepEqual(await handoff(peer.port, 'café'), handedOff);
                        await checkFull();
                    }
                    await full.stop();
                    peer.resume();
                    await peer.waitForJob('café');
                    const marker = 'end of handoff proof';
                    await admitMarker(handoff, peer.port, marker);
                    await peer.waitForJob(marker);
                    await peer.stop();
                    assert.deepEqual(peer.jobs, ['café', marker]);
                });
            }
        });
    }
}

async function admitMarker(handoff, port, marker) {
    // The first callback can still occupy the single slot when its observation arrives.
    // Offer the marker again only after a definite HTTP 503 rejection.
    for (let attempt = 0; attempt < 16; attempt++) {
        const outcome = await handoff(port, marker);
        if (outcome.kind === 'handed-off') {
            assert.deepEqual(outcome, handedOff);
            return;
        }
        assert.deepEqual(outcome, http(503));
        await setImmediate();
    }
    assert.fail('FIFO marker did not get a free queue slot');
}

function requestId(incoming) {
    const id = incoming.toString('utf8').match(interaction)?.[1];
    assert.ok(id, 'request carries a UUIDv4 interaction ID');
    return id;
}

function correlate(bytes, incoming) {
    return Buffer.from(bytes.toString('utf8').replace(fixtureId, requestId(incoming)));
}

function assertSingle(exchange, request, reply) {
    assert.deepEqual(exchange.request, correlate(request, exchange.request), 'exact outgoing Telex');
    assertReply(exchange.reply, 200, correlate(reply, exchange.request));
    return requestId(exchange.request);
}

function assertReply(reply, status, payload = Buffer.alloc(0)) {
    assert.equal(reply.status, status);
    assert.deepEqual(reply.body, payload);
    assert.deepEqual(reply.headers['content-type'], status === 200 ? [MEDIA_TYPE] : undefined);
    assert.equal(reply.headers['content-encoding'], undefined);
    if (status === 204) {
        assert.equal(reply.headers['content-length'], undefined);
        assert.equal(reply.headers['transfer-encoding'], undefined);
    }
}

async function counter(t) {
    const dir = await mkdtemp(join(tmpdir(), 'poem-interop-'));
    const path = join(dir, 'counter.db');
    const peers = [];
    t.after(async () => {
        try {
            await Promise.allSettled(peers.map(peer => peer.stop()));
        } finally {
            await rm(dir, { recursive: true });
        }
    });
    return {
        path,
        async listen(language) {
            const peer = await listenPeer(t, language, 'mutation', path);
            peers.push(peer);
            return peer;
        },
    };
}

function revision(path) {
    const database = new DatabaseSync(path, { readOnly: true });
    try {
        return database.prepare('SELECT revision FROM poem_counter WHERE id = 1').get().revision;
    } finally {
        database.close();
    }
}
