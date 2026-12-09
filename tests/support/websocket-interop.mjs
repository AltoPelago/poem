import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { EventEmitter, once } from 'node:events';
import { constants } from 'node:fs';
import { access } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';

import {
    connectWebSocketPeer, listenWebSocketMutationServer, listenWebSocketOneWayServer, listenWebSocketReadServer, WEBSOCKET_SUBPROTOCOL,
} from '../../implementations/typescript/dist/websocket.js';

const require = createRequire(new URL('../../implementations/typescript/package.json', import.meta.url));
const { WebSocket, WebSocketServer } = require('ws');
const IO_MS = 7_000;
const MAX_EVENTS = 64;
const MAX_EVENT_BYTES = 32_768;
const HOST = '127.0.0.1';
const executable = process.platform === 'win32' ? 'websocket_interop.exe' : 'websocket_interop';
const rust = resolve(process.env.POEM_RUST_WS_PEER ?? fileURLToPath(
    new URL('../../implementations/rust/target/debug/examples/' + executable, import.meta.url),
));

export async function checkRustWebSocketPeer() {
    try {
        await access(rust, constants.X_OK);
    } catch (cause) {
        throw new Error('Build the Rust websocket_interop example first. See docs/websocket-interop.md.', { cause });
    }
}

class Observations {
    entries = [];
    nextJob = 0;
    signal = new EventEmitter();
    error;

    push(entry) {
        if (this.entries.length === MAX_EVENTS) {
            this.fail(new Error('WebSocket harness event limit exceeded'));
        } else {
            this.entries.push(entry.event === 'job' ? { ...entry, index: this.nextJob++ } : entry);
            this.signal.emit('change');
        }
    }

    fail(error) {
        this.error ??= error;
        this.signal.emit('change');
    }

    async wait(predicate, label) {
        const signal = AbortSignal.timeout(IO_MS);
        for (;;) {
            if (this.error) throw this.error;
            const event = this.entries.find(predicate);
            if (event !== undefined) return event;
            try {
                await once(this.signal, 'change', { signal });
            } catch (cause) {
                throw new Error('Timed out waiting for ' + label, { cause });
            }
        }
    }
}

export function openEndpoint(t, language, port) {
    return open(t, language, { port });
}

export function openCounterEndpoint(t, language, counterPath) {
    return open(t, language, { counterPath });
}

export function openQueueEndpoint(t, language, capacity) {
    return open(t, language, { capacity });
}

async function open(t, language, { port, counterPath, capacity }) {
    const events = new Observations();
    const binding = language === 'Rust'
        ? startRust(t, port, counterPath, capacity, events)
        : await startTypeScript(t, port, counterPath, capacity, events);
    let nextTag = 1;
    const event = (kind, fields) => events.wait(
        entry => entry.event === kind && Object.entries(fields).every(([key, value]) => entry[key] === value),
        kind + ' ' + JSON.stringify(fields),
    );
    function request(message) {
        const tag = nextTag++;
        binding.command({ ...message, tag });
        return {
            get settled() {
                return events.entries.some(entry => entry.tag === tag);
            },
            async result() {
                const reply = await events.wait(entry => entry.tag === tag, 'interaction outcome ' + tag);
                assert.equal(reply.event, 'outcome', reply.error);
                return reply.outcome;
            },
        };
    }
    const result = {
        port: port === undefined ? (await event('ready', {})).port : undefined,
        accepted: peer => event('peer', { peer }),
        closed: peer => event('closed', { peer }),
        lookup: key => event('lookup', { key }),
        lookups: () => events.entries.filter(entry => entry.event === 'lookup').map(entry => entry.key),
        connections: () => events.entries.filter(entry => entry.event === 'peer').map(entry => entry.peer),
        read: (peer, key, id) => request({ command: 'read', peer, key, id }),
        jobs: () => events.entries.filter(entry => entry.event === 'job').map(entry => entry.key),
        job: async index => (await event('job', { index })).key,
        resume: () => binding.command({ command: 'resume' }),
        handoff: (peer, message, id) => request({ command: 'handoff', peer, message, id }),
        increment: (peer, id) => request({ command: 'increment', peer, id }),
        release(key, value) {
            binding.command({ command: 'release', key, value: value ?? null });
            return event('released', { key });
        },
        reconnect(peer) {
            binding.command({ command: 'reconnect' });
            return event('peer', { peer });
        },
        close(peer) {
            binding.command({ command: 'close', peer });
            return event('closed', { peer });
        },
        stop: binding.stop,
    };
    if (port !== undefined) await result.accepted(1);
    return result;
}

async function startTypeScript(t, port, counterPath, capacity, events) {
    const releases = new Map();
    async function held(key, event) {
        assert.equal(releases.has(key), false, 'duplicate lookup for ' + key);
        const reply = new Promise(resolve => releases.set(key, resolve));
        events.push({ event, key });
        const value = await reply;
        events.push({ event: 'released', key });
        return value;
    }
    const lookup = key => held(key, 'lookup');
    const peers = new Map();
    let nextPeer = 1;
    function attach(peer) {
        const number = nextPeer++;
        peers.set(number, peer);
        events.push({ event: 'peer', peer: number });
        void peer.closed.then(() => {
            peers.delete(number);
            events.push({ event: 'closed', peer: number });
        });
    }
    let nextId;
    const options = {
        createInteractionId() {
            assert.ok(nextId, 'expected an explicit harness interaction ID');
            const id = nextId;
            nextId = undefined;
            return id;
        },
    };
    let stop;
    let connecting;
    let queue;
    if (capacity !== undefined) {
        queue = await listenWebSocketOneWayServer(message => held(message, 'job'), { capacity, startPaused: true });
        events.push({ event: 'ready', port: queue.port });
        stop = () => queue.close();
    } else if (counterPath !== undefined) {
        const { CounterStore } = await import('../../implementations/typescript/dist/counter-store.js');
        const store = new CounterStore(counterPath);
        try {
            const server = await listenWebSocketMutationServer(store, attach, options);
            events.push({ event: 'ready', port: server.port });
            stop = async () => {
                try {
                    await server.close();
                } finally {
                    store.close();
                }
            };
        } catch (error) {
            store.close();
            throw error;
        }
    } else if (port === undefined) {
        const server = await listenWebSocketReadServer(lookup, attach, options);
        events.push({ event: 'ready', port: server.port });
        stop = () => server.close();
    } else {
        attach(await connectWebSocketPeer(port, lookup, options));
        stop = async () => {
            await connecting;
            await Promise.all([...peers.values()].map(peer => peer.close()));
        };
    }
    let stopped;
    const close = () => stopped ??= (async () => {
        await stop();
        for (const release of releases.values()) release(undefined);
        releases.clear();
        if (events.error) throw events.error;
    })();
    t.after(close);
    return {
        stop: close,
        command(command) {
            if (command.command === 'release') {
                const release = releases.get(command.key);
                assert.ok(release, 'expected lookup to be waiting');
                releases.delete(command.key);
                release(command.value ?? undefined);
                return;
            }
            if (command.command === 'resume') {
                assert.ok(queue, 'expected one-way queue');
                queue.resume();
                return;
            }
            if (command.command === 'reconnect') {
                assert.ok(port !== undefined && peers.size === 0 && connecting === undefined, 'expected a closed connector');
                connecting = connectWebSocketPeer(port, lookup, options)
                    .then(attach, error => events.fail(error))
                    .finally(() => { connecting = undefined; });
                return;
            }
            const peer = peers.get(command.peer);
            assert.ok(peer, 'expected a live peer');
            if (command.command === 'close') {
                void peer.close().catch(error => events.fail(error));
                return;
            }
            nextId = command.id;
            const { tag } = command;
            const result = command.command === 'increment' ? peer.incrementCounter(5_000)
                : command.command === 'handoff' ? peer.sendOneWay(command.message, 5_000)
                    : peer.readKey(command.key, 5_000);
            nextId = undefined;
            void result.then(
                outcome => events.push({ event: 'outcome', tag, outcome }),
                error => events.push({ event: 'input-error', tag, error: String(error) }),
            );
        },
    };
}

function startRust(t, port, counterPath, capacity, events) {
    const args = capacity !== undefined ? ['one-way', String(capacity)]
        : counterPath !== undefined ? ['counter', counterPath]
        : port === undefined ? ['listen'] : ['connect', String(port)];
    const child = spawn(rust, args, { stdio: ['pipe', 'pipe', 'inherit'] });
    let stopping;
    const finished = once(child, 'close');
    void finished.then(([code, signal]) => {
        if (!stopping || code !== 0 || signal !== null) {
            events.fail(new Error('Rust WebSocket peer exited (' + code + ', ' + signal + ')'));
        }
    }, error => events.fail(error));
    child.stdin.on('error', error => events.fail(error));
    readPeerLines(child.stdout, line => {
        const event = JSON.parse(line);
        assert.ok(['ready', 'peer', 'lookup', 'job', 'released', 'outcome', 'input-error', 'closed'].includes(event.event));
        events.push(event);
        if (events.error) throw events.error;
    }, error => events.fail(error));
    const stop = () => stopping ??= (async () => {
        child.stdin.end();
        try {
            const [code, signal] = await within(finished, 'Rust WebSocket peer exit');
            assert.equal(code, 0, 'Rust WebSocket peer exit signal ' + signal);
            if (events.error) throw events.error;
        } finally {
            if (child.exitCode === null && child.signalCode === null) {
                child.kill('SIGKILL');
                await within(finished, 'killed Rust WebSocket peer exit');
            }
        }
    })();
    t.after(stop);
    return {
        stop,
        command(command) {
            assert.equal(stopping, undefined, 'expected a running Rust peer');
            const line = JSON.stringify(command) + '\n';
            assert.ok(Buffer.byteLength(line) <= 1024, 'bounded harness command');
            child.stdin.write(line);
        },
    };
}

// Cap event bytes while scanning the pipe, including unterminated lines.
export function readPeerLines(stream, line, report) {
    const buffer = Buffer.alloc(MAX_EVENT_BYTES);
    const decode = new TextDecoder('utf-8', { fatal: true });
    let filled = 0;
    let failed = false;
    function fail(error) {
        if (failed) return;
        failed = true;
        report(error);
    }
    stream.on('data', chunk => {
        if (failed) return;
        try {
            for (let start = 0; start < chunk.length;) {
                const scanEnd = Math.min(chunk.length, start + buffer.length - filled + 1);
                const newline = chunk.subarray(start, scanEnd).indexOf(10);
                const end = newline < 0 ? scanEnd : start + newline;
                const count = end - start;
                assert.ok(count <= buffer.length - filled, 'bounded peer event');
                chunk.copy(buffer, filled, start, end);
                filled += count;
                if (newline < 0) break;
                line(decode.decode(buffer.subarray(0, filled)));
                filled = 0;
                start = end + 1;
            }
        } catch (error) {
            fail(error);
        }
    });
    stream.once('end', () => {
        if (filled !== 0) fail(new Error('incomplete peer event'));
    });
    stream.on('error', fail);
}

export async function rawClient(t, port) {
    const socket = new WebSocket('ws://' + HOST + ':' + port + '/poem', WEBSOCKET_SUBPROTOCOL, {
        handshakeTimeout: IO_MS,
        maxPayload: 16_384,
        perMessageDeflate: false,
    });
    const wire = observeWire(t, socket);
    await within(once(socket, 'open'), 'raw WebSocket open');
    assert.equal(socket.protocol, WEBSOCKET_SUBPROTOCOL);
    return wire;
}

export async function rawListener(t, onInput) {
    const http = createServer();
    http.maxConnections = 16;
    const sockets = new Set();
    http.on('connection', socket => {
        sockets.add(socket);
        socket.once('close', () => sockets.delete(socket));
        if (onInput !== undefined) socket.on('data', onInput);
    });
    const server = new WebSocketServer({
        server: http,
        path: '/poem',
        maxPayload: 16_384,
        perMessageDeflate: false,
    });
    let connections = 0;
    server.on('connection', () => { connections++; });
    const accepted = once(server, 'connection').then(([socket]) => {
        const wire = observeWire(t, socket);
        assert.equal(socket.protocol, WEBSOCKET_SUBPROTOCOL);
        return wire;
    });
    void accepted.catch(() => {});
    let closing;
    const stop = () => closing ??= (async () => {
        const closed = Promise.all([
            new Promise((done, fail) => http.close(error => error ? fail(error) : done())),
            new Promise((done, fail) => server.close(error => error ? fail(error) : done())),
        ]);
        for (const socket of sockets) socket.destroy();
        await within(closed, 'raw listener close');
    })();
    t.after(stop);
    http.listen(0, HOST);
    await within(once(http, 'listening'), 'raw listener readiness');
    return {
        port: http.address().port,
        accepted: () => within(accepted, 'raw listener accept'),
        connections: () => connections,
        stop,
    };
}

function observeWire(t, socket) {
    const events = new Observations();
    let next = 0;
    socket.on('message', (bytes, binary) => events.push({ event: 'message', index: events.entries.length, bytes, binary }));
    socket.on('error', error => events.fail(error));
    socket.on('close', () => events.fail(new Error('raw WebSocket closed')));
    t.after(() => socket.terminate());
    return {
        messages: () => events.entries.length,
        async receive(binary = true) {
            const index = next++;
            const message = await events.wait(entry => entry.index === index, 'raw message ' + index);
            assert.equal(message.binary, binary, 'WebSocket carrier message type');
            return message.bytes;
        },
        send(data, options) {
            return within(new Promise((done, fail) => socket.send(data, options, error => error ? fail(error) : done())), 'raw send');
        },
        ping(bytes) {
            const pong = once(socket, 'pong');
            socket.ping(bytes);
            return within(pong, 'raw pong').then(([actual]) => assert.deepEqual(actual, bytes));
        },
        terminate: () => socket.terminate(),
    };
}

function within(task, label) {
    let timer;
    const timeout = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(label + ' timed out')), IO_MS);
    });
    return Promise.race([task, timeout]).finally(() => clearTimeout(timer));
}
