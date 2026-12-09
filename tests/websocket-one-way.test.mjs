import assert from 'node:assert/strict';
import { before, describe, test } from 'node:test';

import {
    checkRustWebSocketPeer, openEndpoint, openQueueEndpoint, rawClient, rawListener,
} from './support/websocket-interop.mjs';
import { vectors } from './support/websocket-vectors.mjs';

const languages = ['TypeScript', 'Rust'];
const options = { timeout: 20_000 };
const firstId = '574f9552-ccce-4611-a742-5adaed4acb9f';
const secondId = '75eca596-4268-43eb-8c48-55ca3a12a950';
const thirdId = 'ee8b7e71-e35a-46b0-a0af-a6b1a2c4e33d';
const fourthId = 'a48f5dbb-6f02-4bb0-8f3c-6f977750a51f';
const fifthId = 'e4a65152-6195-453b-a685-fd0443d16d18';
const noId = vectors['http/one-way-request.telex'];
const oneWay = vectors['websocket/one-way-request.telex'].toString('utf8');
const read = vectors['http/read-request.telex'].toString('utf8');
const terminal = vectors['http/read-response.telex'].toString('utf8');
const acceptedAck = vectors['websocket/handoff-accepted.txt'].toString('utf8');
const fullAck = vectors['websocket/handoff-full.txt'].toString('utf8');
const trailingLfAck = vectors['websocket/handoff-full-trailing-lf.txt'].toString('utf8');
const handedOff = { kind: 'handed-off' };
const full = { kind: 'rejected', reason: 'full' };
const lost = { kind: 'unknown', reason: 'transport' };
const application = { kind: 'application', body: [{ path: '$.value', kind: 'StringLiteral', value: 'café' }] };

before(checkRustWebSocketPeer);

for (const listenerLanguage of languages) {
    for (const connectorLanguage of languages) {
        describe(connectorLanguage + ' sender → ' + listenerLanguage + ' one-way queue', () => {
            test('concurrent sends share capacity with an active FIFO job', options, async t => {
                const queue = await openQueueEndpoint(t, listenerLanguage, 2);
                const connector = await openEndpoint(t, connectorLanguage, queue.port);
                assert.deepEqual(await connector.handoff(1, 'head', firstId).result(), handedOff);

                const left = connector.handoff(1, 'left', secondId);
                const right = connector.handoff(1, 'right', thirdId);
                const outcomes = await Promise.all([left.result(), right.result()]);
                const waiting = outcomes[0].kind === 'handed-off' ? 'left' : 'right';
                assert.deepEqual(outcomes, waiting === 'left' ? [handedOff, full] : [full, handedOff]);
                assert.deepEqual(queue.jobs(), [], 'paused jobs are admitted but not executed');

                queue.resume();
                assert.equal(await queue.job(0), 'head');
                assert.deepEqual(await connector.handoff(1, 'while-full', fourthId).result(), full);
                await queue.release('head');
                assert.equal(await queue.job(1), waiting);
                assert.deepEqual(await connector.handoff(1, 'marker', fifthId).result(), handedOff);
                await queue.release(waiting);
                assert.equal(await queue.job(2), 'marker');
                await queue.release('marker');

                await connector.close(1);
                await queue.stop();
                assert.deepEqual(queue.jobs(), ['head', waiting, 'marker']);
            });

            test('a lost admission acknowledgement leaves exactly one admitted job', options, async t => {
                const queue = await openQueueEndpoint(t, listenerLanguage, 2);
                const relay = await rawListener(t);
                const upstream = await rawClient(t, queue.port);
                const connector = await openEndpoint(t, connectorLanguage, relay.port);
                const downstream = await relay.accepted();

                const pending = connector.handoff(1, 'café', firstId);
                const bytes = await downstream.receive();
                assert.deepEqual(bytes, initiation(firstId, 'café'));
                await upstream.send(bytes);
                await expectAck(upstream, firstId, 'accepted');
                await upstream.send(initiation(secondId, 'marker'));
                await expectAck(upstream, secondId, 'accepted');
                await upstream.send(initiation(thirdId, 'overflow'));
                await expectAck(upstream, thirdId, 'full');
                assert.equal(pending.settled, false, 'transport send and the unforwarded acknowledgement do not settle');
                assert.deepEqual(queue.jobs(), []);

                downstream.terminate();
                await connector.closed(1);
                assert.deepEqual(await pending.result(), lost);
                upstream.terminate();
                queue.resume();
                assert.equal(await queue.job(0), 'café');
                await queue.release('café');
                assert.equal(await queue.job(1), 'marker');
                await queue.release('marker');
                await queue.stop();
                assert.deepEqual(queue.jobs(), ['café', 'marker']);
                assert.equal(downstream.messages(), 1, 'one initiation from the native connector');
                assert.equal(relay.connections(), 1, 'no automatic reconnect');
            });
        });
    }

    test(listenerLanguage + ' queue ignores invalid, replayed and incomplete initiations', options, async t => {
        const queue = await openQueueEndpoint(t, listenerLanguage, 1);
        const wire = await rawClient(t, queue.port);
        await wire.send(noId);
        await wire.send(Buffer.from(read));
        await wire.send(initiation(secondId, 'wrong-body').toString().replace('path=$.message', 'path=$.key'), { binary: true });
        await wire.send(initiation(thirdId, 'wrong-projection').toString().replace('projection=aeon.document.v1', 'projection=wrong'), { binary: true });
        await wire.send(ack(firstId, 'accepted'));

        await wire.send(initiation(firstId, 'café'));
        await expectAck(wire, firstId, 'accepted');
        await wire.send(initiation(firstId, 'replayed'));
        await wire.send(initiation(secondId, 'while-full'));
        await expectAck(wire, secondId, 'full');

        queue.resume();
        assert.equal(await queue.job(0), 'café');
        await wire.send(initiation(thirdId, 'while-active'));
        await expectAck(wire, thirdId, 'full');
        await queue.release('café');

        wire.terminate();
        await queue.stop();
        assert.deepEqual(queue.jobs(), ['café']);

        const empty = await openQueueEndpoint(t, listenerLanguage, 1);
        const partial = await rawClient(t, empty.port);
        // A complete Telex document in an unfinished message must leave the only slot free.
        await partial.send(initiation(fourthId, 'unfinished'), { fin: false });
        await partial.ping(Buffer.from('before continuation'));
        partial.terminate();
        const probe = await rawClient(t, empty.port);
        await probe.send(initiation(fifthId, 'control'));
        await expectAck(probe, fifthId, 'accepted');
        empty.resume();
        assert.equal(await empty.job(0), 'control');
        await empty.release('control');
        await empty.stop();
        assert.deepEqual(empty.jobs(), ['control']);
    });

    test(listenerLanguage + ' sender checks acknowledgement kind, socket and interaction before settlement', options, async t => {
        const listener = await openEndpoint(t, listenerLanguage);
        const wire = await rawClient(t, listener.port);
        await listener.accepted(1);
        const otherWire = await rawClient(t, listener.port);
        await listener.accepted(2);

        const first = listener.handoff(1, 'first', firstId);
        const second = listener.handoff(1, 'second', secondId);
        const reading = listener.read(1, 'welcome', thirdId);
        const actual = [await wire.receive(), await wire.receive(), await wire.receive()];
        const expected = [initiation(firstId, 'first'), initiation(secondId, 'second'), Buffer.from(read.replace(firstId, thirdId))];
        assert.deepEqual(actual.map(bytes => bytes.toString('hex')).sort(), expected.map(bytes => bytes.toString('hex')).sort());

        const barrier = listener.handoff(2, 'other-socket', fourthId);
        assert.deepEqual(await otherWire.receive(), initiation(fourthId, 'other-socket'));
        await otherWire.send(ack(firstId, 'full'));
        await otherWire.send(ack(fourthId, 'accepted'));
        assert.deepEqual(await barrier.result(), handedOff);

        await wire.send(ack(thirdId, 'full'));
        await wire.send(Buffer.from(terminal));
        await wire.send(Buffer.from(ack(firstId, 'full')));
        await wire.send(trailingLfAck);
        await wire.send(ack(fifthId, 'full'));
        await wire.send(ack(secondId, 'full'));
        assert.deepEqual(await second.result(), full);
        assert.equal(first.settled, false);
        assert.equal(reading.settled, false);

        await wire.send(ack(firstId, 'accepted'));
        await wire.send(Buffer.from(terminal.replace(firstId, thirdId)));
        assert.deepEqual(await first.result(), handedOff);
        assert.deepEqual(await reading.result(), application);

        const later = listener.handoff(1, 'later', fifthId);
        assert.deepEqual(await wire.receive(), initiation(fifthId, 'later'));
        await wire.send(ack(firstId, 'full'));
        await wire.send(ack(fifthId, 'accepted'));
        assert.deepEqual(await later.result(), handedOff);
        await listener.close(1);
        await listener.close(2);
    });
}

function initiation(id, message) {
    return Buffer.from(oneWay.replace(firstId, id).replace('value=café\n', 'value=' + message + '\n'));
}

function ack(id, status) {
    return (status === 'accepted' ? acceptedAck : fullAck).replace(firstId, id);
}

async function expectAck(wire, id, status) {
    assert.deepEqual(await wire.receive(false), Buffer.from(ack(id, status)));
}
