import assert from 'node:assert/strict';
import { request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { startPlayground } from './server.mjs';

async function start(t) {
    const playground = await startPlayground();
    t.after(() => playground.close());
    async function act(binding, action, value) {
        const response = await fetch(playground.url + '/action', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Origin: playground.url },
            body: JSON.stringify({ binding, action, value }),
        });
        assert.equal(response.status, 200);
        return response.json();
    }
    async function state() {
        const response = await fetch(playground.url + '/state');
        assert.equal(response.status, 200);
        return response.json();
    }
    return { ...playground, act, state };
}

test('reads, application errors and shared commits use both POEM bindings', async t => {
    const { act, state, close, url } = await start(t);
    for (const [binding, revision] of [['http', '1'], ['websocket', '2']]) {
        const read = await act(binding, 'read', 'welcome');
        assert.equal(read.outcome.kind, 'application');
        assert.deepEqual(read.outcome.body, [{ path: '$.value', kind: 'StringLiteral', value: 'café' }]);
        const missing = await act(binding, 'read', 'absent');
        assert.equal(missing.outcome.body[0].value, 'not-found');
        const committed = await act(binding, 'increment');
        assert.equal(committed.outcome.kind, 'application');
        assert.deepEqual(committed.outcome.body.map(row => [row.path, row.value]), [
            ['$.status', 'committed'], ['$.revision', revision],
        ]);
        assert.equal(committed.state.counter, revision);
    }
    for (const binding of ['http', 'websocket']) {
        const read = await act(binding, 'read', 'counter');
        assert.equal(read.outcome.body[0].value, '2');
    }
    assert.equal((await state()).counter, '2');
    await Promise.all([close(), close()]);
    await assert.rejects(fetch(url));
});

test('paused one-way queues admit two handoffs independently and report saturation', async t => {
    const { act, state } = await start(t);
    for (const binding of ['http', 'websocket']) {
        const paused = await act(binding, 'pause');
        assert.equal(paused.state.queues[binding].paused, true);
        for (const value of ['first', 'second']) {
            const admitted = await act(binding, 'send', value);
            assert.deepEqual(admitted.outcome, { kind: 'handed-off' });
            assert.deepEqual(admitted.state.queues[binding].recent, []);
        }
        const third = await act(binding, 'send', 'third');
        assert.deepEqual(third.outcome, binding === 'http' ?
            { kind: 'unknown', reason: 'http-status', status: 503 } : { kind: 'rejected', reason: 'full' });
    }
    const resumed = await act('http', 'resume');
    assert.equal(resumed.state.queues.http.paused, false);
    assert.equal(resumed.state.queues.websocket.paused, true);
    await act('websocket', 'resume');
    const deadline = Date.now() + 2000;
    let observations;
    do {
        observations = (await state()).queues;
        if (observations.http.recent.length >= 2 && observations.websocket.recent.length >= 2) break;
        await delay(10);
    } while (Date.now() < deadline);
    assert.deepEqual(observations.http.recent, ['first', 'second']);
    assert.deepEqual(observations.websocket.recent, ['first', 'second']);
});

test('the local gateway serves its assets and rejects invalid commands before dispatch', async t => {
    const { url, state } = await start(t);
    for (const [path, type] of [['/', 'text/html'], ['/app.js', 'text/javascript'], ['/style.css', 'text/css']]) {
        const response = await fetch(url + path);
        assert.equal(response.status, 200);
        assert.equal(response.headers.get('content-type'), type + '; charset=utf-8');
        assert.match(response.headers.get('content-security-policy'), /frame-ancestors 'none'/);
        assert.ok((await response.text()).length > 0);
    }
    assert.equal((await fetch(url + '/server.mjs')).status, 404);
    const valid = JSON.stringify({ binding: 'http', action: 'increment' });
    async function post(body, headers = {}) {
        return (await fetch(url + '/action', {
            method: 'POST', body,
            headers: { 'Content-Type': 'application/json', ...headers },
        })).status;
    }
    assert.equal(await post(valid, { Origin: 'https://example.test' }), 403);
    assert.equal(await post(valid, { 'Content-Type': 'text/plain' }), 400);
    assert.equal(await post('0'.repeat(4097)), 400);
    assert.equal(await post('{"binding":"http","action":'), 400);
    assert.equal(await post('{"binding":"__proto__","action":"increment"}'), 400);
    assert.equal(await post('{"binding":"http","action":"read","value":null}'), 400);
    const status = await new Promise((resolve, reject) => {
        request(url + '/state', { headers: { Host: 'example.test' } }, response => {
            response.resume();
            resolve(response.statusCode);
        }).on('error', reject).end();
    });
    assert.equal(status, 403);
    assert.equal((await state()).counter, '0');
});

test('reconnecting starts fresh WebSocket sessions without resetting services', async t => {
    const { act } = await start(t);
    const outcomes = {};
    for (let id = 0; id < 256; id++) {
        const [read, increment, send] = await Promise.all([
            act('websocket', 'read', 'welcome'),
            act('websocket', 'increment'),
            act('websocket', 'send', 'queued'),
        ]);
        assert.equal(read.outcome.kind, 'application');
        assert.equal(increment.outcome.kind, 'application');
        assert.deepEqual(send.outcome, { kind: 'handed-off' });
    }
    for (const [action, value] of [['read', 'counter'], ['increment'], ['send', 'after limit']]) {
        outcomes[action] = (await act('websocket', action, value)).outcome;
    }
    assert.deepEqual(Object.values(outcomes), Array(3).fill({ kind: 'unknown', reason: 'capacity' }));
    await act('websocket', 'pause');
    const reopened = await act('websocket', 'reconnect');
    assert.equal(reopened.state.queues.websocket.paused, true);
    assert.equal(reopened.state.counter, '256');
    assert.equal((await act('websocket', 'read', 'counter')).outcome.body[0].value, '256');
    assert.equal((await act('websocket', 'increment')).state.counter, '257');
    assert.deepEqual((await act('websocket', 'send', 'new session')).outcome, { kind: 'handed-off' });
});
