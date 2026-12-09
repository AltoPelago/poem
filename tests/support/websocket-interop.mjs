import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { EventEmitter, once } from 'node:events';
import { constants } from 'node:fs';
import { access } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

import {
    connectWebSocketReadPeer, listenWebSocketReadServer, WEBSOCKET_SUBPROTOCOL,
} from '../../implementations/typescript/dist/websocket.js';

const require = createRequire(new URL('../../implementations/typescript/package.json', import.meta.url));
const { WebSocket, WebSocketServer } = require('ws');
const IO_MS = 7_000;
const MAX_EVENTS = 64;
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
    signal = new EventEmitter();
    error;

    push(entry) {
        if (this.entries.length === MAX_EVENTS) {
            this.fail(new Error('WebSocket harness event limit exceeded'));
        } else {
            this.entries.push(entry);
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

export async function openEndpoint(t, language, port) {
    const events = new Observations();
    const binding = language === 'Rust'
        ? startRust(t, port, events)
        : await startTypeScript(t, port, events);
    let nextTag = 1;
    const event = (kind, fields) => events.wait(
        entry => entry.event === kind && Object.entries(fields).every(([key, value]) => entry[key] === value),
        kind + ' ' + JSON.stringify(fields),
    );
    const result = {
        port: port === undefined ? (await event('ready', {})).port : undefined,
        accepted: peer => event('peer', { peer }),
        closed: peer => event('closed', { peer }),
        lookup: key => event('lookup', { key }),
        lookups: () => events.entries.filter(entry => entry.event === 'lookup').map(entry => entry.key),
        connections: () => events.entries.filter(entry => entry.event === 'peer').map(entry => entry.peer),
        read(peer, key, id) {
            const tag = nextTag++;
            binding.command({ command: 'read', peer, tag, key, id });
            return {
                get settled() {
                    return events.entries.some(entry => entry.tag === tag);
                },
                async result() {
                    const reply = await events.wait(entry => entry.tag === tag, 'read outcome ' + tag);
                    assert.equal(reply.event, 'outcome', reply.error);
                    return reply.outcome;
                },
            };
        },
        release(key, value) {
            binding.command({ command: 'release', key, value: value ?? null });
            return event('released', { key });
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

async function startTypeScript(t, port, events) {
    const releases = new Map();
    async function lookup(key) {
        assert.equal(releases.has(key), false, 'duplicate lookup for ' + key);
        const reply = new Promise(resolve => releases.set(key, resolve));
        events.push({ event: 'lookup', key });
        const value = await reply;
        events.push({ event: 'released', key });
        return value;
    }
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
    if (port === undefined) {
        const server = await listenWebSocketReadServer(lookup, attach, options);
        events.push({ event: 'ready', port: server.port });
        stop = () => server.close();
    } else {
        const peer = await connectWebSocketReadPeer(port, lookup, options);
        attach(peer);
        stop = () => peer.close();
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
            const peer = peers.get(command.peer);
            assert.ok(peer, 'expected a live peer');
            if (command.command === 'close') {
                void peer.close().catch(error => events.fail(error));
                return;
            }
            nextId = command.id;
            const { tag } = command;
            const reading = peer.readKey(command.key, 5_000);
            nextId = undefined;
            void reading.then(
                outcome => events.push({ event: 'outcome', tag, outcome }),
                error => events.push({ event: 'input-error', tag, error: String(error) }),
            );
        },
    };
}

function startRust(t, port, events) {
    const args = port === undefined ? ['listen'] : ['connect', String(port)];
    const child = spawn(rust, args, { stdio: ['pipe', 'pipe', 'inherit'] });
    const lines = createInterface({ input: child.stdout });
    let stopping;
    const finished = once(child, 'close');
    void finished.then(([code, signal]) => {
        if (!stopping || code !== 0 || signal !== null) {
            events.fail(new Error('Rust WebSocket peer exited (' + code + ', ' + signal + ')'));
        }
    }, error => events.fail(error));
    child.stdin.on('error', error => events.fail(error));
    lines.on('line', line => {
        try {
            assert.ok(line.length <= 32_768, 'bounded peer event');
            const event = JSON.parse(line);
            assert.ok(['ready', 'peer', 'lookup', 'released', 'outcome', 'input-error', 'closed'].includes(event.event));
            events.push(event);
        } catch (error) {
            events.fail(error);
        }
    });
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

export async function rawListener(t) {
    const server = new WebSocketServer({
        host: HOST,
        port: 0,
        path: '/poem',
        maxPayload: 16_384,
        perMessageDeflate: false,
    });
    const accepted = once(server, 'connection').then(([socket]) => {
        const wire = observeWire(t, socket);
        assert.equal(socket.protocol, WEBSOCKET_SUBPROTOCOL);
        return wire;
    });
    void accepted.catch(() => {});
    t.after(async () => {
        for (const socket of server.clients) socket.terminate();
        await within(new Promise((done, fail) => server.close(error => error ? fail(error) : done())), 'raw listener close');
    });
    await within(once(server, 'listening'), 'raw listener readiness');
    return { port: server.address().port, accepted: () => within(accepted, 'raw listener accept') };
}

function observeWire(t, socket) {
    const events = new Observations();
    let next = 0;
    socket.on('message', (bytes, binary) => events.push({ event: 'message', index: events.entries.length, bytes, binary }));
    socket.on('error', error => events.fail(error));
    socket.on('close', () => events.fail(new Error('raw WebSocket closed')));
    t.after(() => socket.terminate());
    return {
        async receive() {
            const index = next++;
            const message = await events.wait(entry => entry.index === index, 'raw message ' + index);
            assert.equal(message.binary, true, 'POEM carrier sends a binary message');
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
