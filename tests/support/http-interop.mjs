import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { EventEmitter, once } from 'node:events';
import { constants } from 'node:fs';
import { access, stat } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { createConnection } from 'node:net';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

import { CounterStore } from '../../implementations/typescript/dist/counter-store.js';
import {
    MEDIA_TYPE, incrementCounter, listenMutationServer, listenOneWayServer, listenReadServer,
    readKey, sendOneWay,
} from '../../implementations/typescript/dist/http.js';

export { MEDIA_TYPE };

const exec = promisify(execFile);
const HOST = '127.0.0.1';
const IO_MS = 5_000;
const MAX_WIRE_BYTES = 32_768;
const filename = process.platform === 'win32' ? 'http_interop.exe' : 'http_interop';
const rust = resolve(process.env.POEM_RUST_PEER ?? fileURLToPath(
    new URL('../../implementations/rust/target/debug/examples/' + filename, import.meta.url),
));

export async function checkRustPeer() {
    try {
        assert.ok((await stat(rust)).isFile(), 'Rust peer path must name a file');
        await access(rust, constants.X_OK);
    } catch (cause) {
        throw new Error('Build the Rust http_interop example first. See the interoperability commands in README.md.', { cause });
    }
}

export function clientFor(language) {
    if (language === 'TypeScript') {
        return { read: readKey, increment: incrementCounter, handoff: sendOneWay };
    }
    async function call(operation, port, value = '') {
        const { stdout } = await exec(rust, ['send', operation, String(port), value], {
            timeout: IO_MS,
            maxBuffer: MAX_WIRE_BYTES,
        });
        return JSON.parse(stdout);
    }
    return {
        read: (port, key) => call('read', port, key),
        increment: port => call('increment', port),
        handoff: (port, value) => call('handoff', port, value),
    };
}

export async function listenPeer(t, language, kind, setting) {
    const lookups = [];
    const jobs = [];
    const events = new EventEmitter();
    function record(event, value) {
        (event === 'lookup' ? lookups : jobs).push(value);
        if (event === 'job') {
            events.emit('job:' + value);
        }
    }

    const peer = language === 'Rust'
        ? await listenRust(t, kind, setting, record)
        : await listenTypeScript(t, kind, setting, record);

    return {
        ...peer,
        lookups,
        jobs,
        async waitForJob(value) {
            if (!jobs.includes(value)) {
                await once(events, 'job:' + value, { signal: AbortSignal.timeout(IO_MS) });
            }
        },
    };
}

async function listenTypeScript(t, kind, setting, record) {
    let server, queue, store;
    if (kind === 'read') {
        server = await listenReadServer(key => {
            record('lookup', key);
            return key === 'welcome' ? 'café' : undefined;
        }, { discloseProtocolErrors: setting });
    } else if (kind === 'mutation') {
        store = new CounterStore(setting);
        try {
            server = await listenMutationServer(store);
        } catch (error) {
            store.close();
            throw error;
        }
    } else {
        assert.equal(kind, 'one-way');
        queue = await listenOneWayServer(job => record('job', job), { capacity: setting, startPaused: true });
        server = queue.server;
    }
    const stop = stopOnce(async () => {
        try {
            await closeServer(server);
        } finally {
            store?.close();
        }
    });
    t.after(stop);
    return { port: server.address().port, resume: () => queue.resume(), stop };
}

async function listenRust(t, kind, setting, record) {
    const child = spawn(rust, ['listen', kind, String(setting)], { stdio: ['pipe', 'pipe', 'inherit'] });
    let port;
    let failure;
    const finished = once(child, 'close');
    // Spawn errors can happen before the readiness promise is awaited.
    void finished.catch(() => {});
    child.stdin.on('error', error => { failure ??= error; });
    const lines = createInterface({ input: child.stdout });
    const [ready, notifyReady] = deferred();
    lines.on('line', line => {
        try {
            const { event, value, port: announced } = JSON.parse(line);
            if (event === 'ready') {
                assert.equal(port, undefined, 'Rust announced readiness once');
                assert.ok(Number.isInteger(announced) && announced > 0 && announced <= 65_535);
                port = announced;
                notifyReady(port);
            } else {
                assert.ok(event === 'lookup' || event === 'job', 'Rust observation type');
                assert.equal(typeof value, 'string');
                record(event, value);
            }
        } catch (error) {
            failure ??= error;
        }
    });
    const stop = stopOnce(async () => {
        child.stdin.end();
        try {
            const [code, signal] = await within(finished, 'Rust peer exit');
            assert.equal(code, 0, 'Rust peer exit signal ' + signal);
            if (failure) {
                throw failure;
            }
        } catch (error) {
            if (child.exitCode === null && child.signalCode === null) {
                child.kill('SIGKILL');
                await within(finished, 'killed Rust peer exit');
            }
            throw error;
        }
    });
    t.after(stop);
    const closedEarly = finished.then(([code, signal]) => {
        throw new Error('Rust peer exited before readiness (' + code + ', ' + signal + ')');
    });
    const bound = await within(Promise.race([ready, closedEarly]), 'Rust peer readiness');
    return { port: bound, resume: () => child.stdin.write('resume\n'), stop };
}

function deferred() {
    let resolve;
    const promise = new Promise(done => { resolve = done; });
    return [promise, resolve];
}

function stopOnce(stop) {
    let stopping;
    return () => stopping ??= stop();
}

function within(task, label) {
    let timer;
    const timeout = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(label + ' timed out')), IO_MS);
    });
    return Promise.race([task, timeout]).finally(() => clearTimeout(timer));
}

async function closeServer(server) {
    const closed = new Promise((resolve, reject) => {
        server.close(error => error ? reject(error) : resolve());
    });
    try {
        await within(closed, 'HTTP server close');
    } catch (error) {
        server.closeAllConnections();
        await within(closed, 'forced HTTP server close');
        throw error;
    }
}

async function collect(message) {
    const chunks = [];
    let size = 0;
    for await (const chunk of message) {
        size += chunk.length;
        assert.ok(size <= MAX_WIRE_BYTES, 'bounded harness message');
        chunks.push(chunk);
    }
    assert.equal(message.complete, true, 'complete harness message');
    return Buffer.concat(chunks);
}

export async function post(port, body, contentType = MEDIA_TYPE) {
    return await new Promise((resolve, reject) => {
        const outgoing = request({
            host: HOST,
            port,
            path: '/poem',
            method: 'POST',
            agent: false,
            signal: AbortSignal.timeout(IO_MS),
            headers: { 'content-type': contentType, 'content-length': body.length },
        }, async response => {
            try {
                assert.equal(response.httpVersion, '1.1');
                resolve({ status: response.statusCode, headers: response.headersDistinct, body: await collect(response) });
            } catch (error) {
                reject(error);
            }
        });
        outgoing.once('error', reject);
        outgoing.end(body);
    });
}

export async function relay(t, targetPort, { requestBody, requestType, replyBody, afterReply, dropReply = false } = {}) {
    const exchanges = [];
    const failures = [];
    const forwarding = new Set();
    let connections = 0;
    const server = createServer((incoming, outgoing) => {
        const forward = async () => {
            const exchange = { request: await collect(incoming) };
            exchanges.push(exchange);
            assert.equal(incoming.httpVersion, '1.1');
            assert.equal(incoming.method, 'POST');
            assert.equal(incoming.url, '/poem');
            assert.deepEqual(incoming.headersDistinct['content-type'], [MEDIA_TYPE]);
            assert.equal(incoming.headersDistinct['content-encoding'], undefined);
            exchange.reply = await post(
                targetPort,
                requestBody ? requestBody(exchange.request) : exchange.request,
                requestType,
            );
            await afterReply?.(exchange);
            if (dropReply) {
                assert.ok(!outgoing.destroyed && outgoing.socket?.writable,
                    'initiator remained connected until the relay dropped the reply');
                outgoing.destroy();
                return;
            }
            const { status, headers, body } = exchange.reply;
            const changed = replyBody ? replyBody(exchange) : body;
            const forwarded = { ...headers };
            if (replyBody) {
                delete forwarded['transfer-encoding'];
                forwarded['content-length'] = [String(changed.length)];
            }
            outgoing.writeHead(status, forwarded).end(changed);
        };
        const pending = forward().catch(error => {
            failures.push(error);
            outgoing.destroy();
        }).finally(() => forwarding.delete(pending));
        forwarding.add(pending);
    });
    const stop = stopOnce(async () => {
        await closeServer(server);
        await within(Promise.all(forwarding), 'relay forwarding');
        assert.deepEqual(failures, [], 'relay completed each upstream exchange');
    });
    server.on('connection', () => { connections++; });
    server.listen(0, HOST);
    await once(server, 'listening');
    t.after(stop);
    return { port: server.address().port, exchanges, get connections() { return connections; }, stop };
}

export async function sendIncomplete(port, body) {
    // The interim reply confirms the service received the header and is ready for the body.
    const expected = 'HTTP/1.1 100 Continue\r\n\r\n';
    const socket = createConnection({ host: HOST, port });
    const closed = once(socket, 'close');
    void closed.catch(() => {});
    let transcript = '';
    let sent = false;
    socket.on('data', bytes => {
        if (sent) {
            return;
        }
        transcript += bytes.toString('ascii');
        if (transcript.length >= expected.length) {
            sent = transcript.startsWith(expected);
            if (sent) {
                socket.end(body);
            } else {
                socket.destroy(new Error('expected an HTTP 100 interim response'));
            }
        }
    });
    try {
        await within(once(socket, 'connect'), 'partial upload connect');
        socket.write([
            'POST /poem HTTP/1.1', 'Host: 127.0.0.1', 'Connection: close', 'Expect: 100-continue',
            'Content-Type: ' + MEDIA_TYPE, 'Content-Length: ' + (body.length + 1), '', '',
        ].join('\r\n'));
        await within(closed, 'incomplete upload settled');
        assert.ok(sent, 'partial body was sent after HTTP 100 Continue');
    } finally {
        socket.destroy();
    }
}
