import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { before, describe, test } from 'node:test';

import {
    checkRustWebSocketPeer, openCounterEndpoint, openEndpoint, rawClient, rawListener,
} from './support/websocket-interop.mjs';

const languages = ['TypeScript', 'Rust'];
const options = { timeout: 25_000 };
const fixtureId = '574f9552-ccce-4611-a742-5adaed4acb9f';
const secondId = '75eca596-4268-43eb-8c48-55ca3a12a950';
const markerId = 'ee8b7e71-e35a-46b0-a0af-a6b1a2c4e33d';
const rejectedId = 'a48f5dbb-6f02-4bb0-8f3c-6f977750a51f';
const unfinishedId = 'e4a65152-6195-453b-a685-fd0443d16d18';
const fixture = name => readFile(new URL('../vectors/http/' + name + '.telex', import.meta.url));
const [increment, committed, readRequest, readResponse] = await Promise.all([
    fixture('increment-request'), fixture('increment-committed-response'), fixture('read-request'), fixture('read-response'),
]);
const field = (path, kind, value) => ({ path, kind, value });
const text = (path, value) => field(path, 'StringLiteral', value);
const application = (...body) => ({ kind: 'application', body });
const counter = value => application(text('$.value', value));
const committedAt = revision => application(text('$.status', 'committed'), field('$.revision', 'NumberLiteral', revision));

before(checkRustWebSocketPeer);

for (const listenerLanguage of languages) {
    for (const connectorLanguage of languages) {
        describe(connectorLanguage + ' connector → ' + listenerLanguage + ' counter', () => {
            test('overlapping mutations each return a distinct persisted revision', options, async t => {
                const { path, listen } = await counterFixture(t);
                const listener = await listen(listenerLanguage);
                const connector = await openEndpoint(t, connectorLanguage, listener.port);
                assert.equal(revision(path), 0);
                assert.deepEqual(await connector.read(1, 'counter', markerId).result(), counter('0'));

                const first = connector.increment(1, fixtureId);
                const second = connector.increment(1, secondId);
                const results = await Promise.all([first.result(), second.result()]);
                results.sort((left, right) => Number(left.body?.[1]?.value) - Number(right.body?.[1]?.value));
                assert.deepEqual(results, [committedAt('1'), committedAt('2')]);
                assert.equal(revision(path), 2);
                assert.deepEqual(await connector.read(1, 'counter', rejectedId).result(), counter('2'));
                await connector.close(1);
                await listener.closed(1);
                assert.deepEqual(listener.connections(), [1]);
                await listener.stop();
                assert.equal(revision(path), 2);
            });

            test('reversed terminals settle the mutation that returned each revision', options, async t => {
                const { path, listen } = await counterFixture(t);
                const listener = await listen(listenerLanguage);
                const { connector, wireFromConnector, wireToCounter } = await intercept(t, connectorLanguage, listener);
                const first = connector.increment(1, fixtureId);
                const second = connector.increment(1, secondId);
                const secondRequest = replace(increment, [fixtureId, secondId]);
                const requests = [await wireFromConnector.receive(), await wireFromConnector.receive()];
                assert.deepEqual(requests.map(bytes => bytes.toString('hex')).sort(),
                    [increment, secondRequest].map(bytes => bytes.toString('hex')).sort());

                await wireToCounter.send(requests.find(bytes => bytes.equals(increment)));
                const firstReply = await wireToCounter.receive();
                assert.deepEqual(firstReply, committed);
                await wireToCounter.send(requests.find(bytes => bytes.equals(secondRequest)));
                const secondReply = await wireToCounter.receive();
                assert.deepEqual(secondReply, replace(committed, [fixtureId, secondId], ['value=1\n', 'value=2\n']));

                await wireFromConnector.send(secondReply);
                assert.deepEqual(await second.result(), committedAt('2'));
                assert.equal(first.settled, false);
                await wireFromConnector.send(firstReply);
                assert.deepEqual(await first.result(), committedAt('1'));
                assert.equal(revision(path), 2);

                await connector.close(1);
                wireToCounter.terminate();
                await listener.closed(1);
                await listener.stop();
            });

            test('reply loss after visible commit leaves exactly one increment after reopening', options, async t => {
                const { path, listen } = await counterFixture(t);
                const listener = await listen(listenerLanguage);
                const { connector, interceptor, wireFromConnector, wireToCounter } =
                    await intercept(t, connectorLanguage, listener);
                assert.equal(revision(path), 0);

                const pending = connector.increment(1, fixtureId);
                const request = await wireFromConnector.receive();
                assert.deepEqual(request, increment);
                await wireToCounter.send(request);
                assert.deepEqual(await wireToCounter.receive(), committed);
                assert.equal(revision(path), 1, 'an independent SQLite connection sees commit before disconnect');
                assert.equal(pending.settled, false, 'connector has received no reply');

                wireFromConnector.terminate();
                await connector.closed(1);
                assert.deepEqual(await pending.result(), { kind: 'unknown', reason: 'transport' });
                wireToCounter.terminate();
                await listener.closed(1);
                await listener.stop();

                const reopened = await listen(listenerLanguage);
                const reader = await openEndpoint(t, connectorLanguage, reopened.port);
                assert.deepEqual(await reader.read(1, 'counter', secondId).result(), counter('1'));
                assert.equal(revision(path), 1);
                assert.equal(wireFromConnector.messages(), 1, 'one mutation initiation on the old connection');
                assert.equal(interceptor.connections(), 1, 'no automatic reconnect attempt');
                assert.deepEqual(listener.connections(), [1], 'one counter connection before reopening');

                await reader.close(1);
                await reopened.stop();
                await connector.stop();
                assert.equal(revision(path), 1);
            });
        });
    }

    test(listenerLanguage + ' counter rejects invalid input and applies a repeated session ID once', options, async t => {
        const { path, listen } = await counterFixture(t);
        const listener = await listen(listenerLanguage);
        const wire = await rawClient(t, listener.port);
        await listener.accepted(1);
        await wire.send(replace(increment, ['poem.single.v1', 'poem.oneway.v1']));
        await wire.send(replace(increment, ['projection=aeon.document.v1', 'projection=unsupported']));
        await wire.send(committed);
        await wire.send(replace(increment, [fixtureId, rejectedId], ['value=increment\n', 'value=decrement\n']));
        const invalid = replace(readResponse, [fixtureId, rejectedId], ['path=$.value', 'path=$.error'], ['value=café', 'value=invalid-mutation']);
        assert.deepEqual(await wire.receive(), invalid);
        await checkWireCounter(wire, markerId, '0');
        assert.equal(revision(path), 0);

        await wire.send(increment);
        await wire.send(increment);
        assert.deepEqual(await wire.receive(), committed);
        await checkWireCounter(wire, secondId, '1');
        assert.equal(revision(path), 1);
        await wire.send(replace(increment, [fixtureId, unfinishedId]), { fin: false });
        await wire.ping(Buffer.from('unfinished mutation'));
        wire.terminate();
        await listener.closed(1);
        await listener.stop();
        assert.equal(revision(path), 1);
    });

    test(listenerLanguage + ' counter rolls back a failed commit without a committed terminal', options, async t => {
        const { path, listen } = await counterFixture(t);
        const listener = await listen(listenerLanguage);
        const connector = await openEndpoint(t, listenerLanguage, listener.port);
        const reader = new DatabaseSync(path, { readOnly: true });
        try {
            // An active rollback-journal reader prevents COMMIT after BEGIN IMMEDIATE.
            reader.exec('BEGIN');
            assert.equal(reader.prepare('SELECT revision FROM poem_counter WHERE id = 1').get().revision, 0);
            const attempt = connector.increment(1, fixtureId);
            assert.deepEqual(await attempt.result(), { kind: 'unknown', reason: 'transport' });
            await connector.closed(1);
            reader.exec('COMMIT');
        } finally {
            reader.close();
        }

        await listener.closed(1);
        assert.equal(revision(path), 0);
        await connector.reconnect(2);
        assert.deepEqual(await connector.increment(2, fixtureId).result(), committedAt('1'));
        await connector.close(2);
        await listener.stop();
        assert.equal(revision(path), 1);
    });
}

async function intercept(t, language, listener) {
    const interceptor = await rawListener(t);
    const wireToCounter = await rawClient(t, listener.port);
    const connector = await openEndpoint(t, language, interceptor.port);
    const wireFromConnector = await interceptor.accepted();
    await listener.accepted(1);
    return { interceptor, wireToCounter, connector, wireFromConnector };
}

async function counterFixture(t) {
    const directory = await mkdtemp(join(tmpdir(), 'poem-ws-counter-'));
    const path = join(directory, 'counter.sqlite');
    const cleanups = [];
    const scope = { after: stop => cleanups.push(stop) };
    t.after(async () => {
        try {
            // Startup registers shutdown before waiting for readiness.
            const outcomes = await Promise.allSettled(cleanups.map(stop => stop()));
            const failures = outcomes.flatMap(outcome => outcome.status === 'rejected' ? [outcome.reason] : []);
            if (failures.length) throw new AggregateError(failures, 'Counter listener cleanup failed');
        } finally {
            await rm(directory, { recursive: true, force: true });
        }
    });
    return { path, listen: language => openCounterEndpoint(scope, language, path) };
}

function revision(path) {
    const database = new DatabaseSync(path, { readOnly: true, timeout: 100 });
    try {
        return database.prepare('SELECT revision FROM poem_counter WHERE id = 1').get().revision;
    } finally {
        database.close();
    }
}

function replace(fixtureBytes, ...fields) {
    let input = fixtureBytes.toString('utf8');
    for (const [expected, replacement] of fields) {
        assert.ok(input.includes(expected), 'expected fixture field ' + expected);
        input = input.replace(expected, replacement);
    }
    return Buffer.from(input);
}

async function checkWireCounter(wire, id, expected) {
    await wire.send(replace(readRequest, [fixtureId, id], ['value=welcome', 'value=counter']));
    assert.deepEqual(await wire.receive(), replace(readResponse, [fixtureId, id], ['value=café', 'value=' + expected]));
}
