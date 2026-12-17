import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { CounterStore } from '../../implementations/typescript/dist/counter-store.js';
import * as http from '../../implementations/typescript/dist/http.js';
import * as ws from '../../implementations/typescript/dist/websocket.js';

const HOST = '127.0.0.1';
const CAPACITY = 2;
const MAX_BODY = 4096;
const ASSETS = new Map([
    ['/', ['index.html', 'text/html; charset=utf-8']],
    ['/app.js', ['app.js', 'text/javascript; charset=utf-8']],
    ['/style.css', ['style.css', 'text/css; charset=utf-8']],
]);

function closeHttp(server) {
    return new Promise((resolve, reject) => {
        server.close(error => error ? reject(error) : resolve());
    });
}

function reply(response, status, value) {
    response.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
    response.end(JSON.stringify(value));
}

async function readCommand(request) {
    const length = Number(request.headers['content-length']);
    if (request.headers['content-type'] !== 'application/json' ||
        !Number.isSafeInteger(length) || length < 1 || length > MAX_BODY) {
        return;
    }
    const chunks = [];
    for await (const chunk of request) {
        chunks.push(chunk);
    }
    try {
        const command = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(chunks)));
        if (command && typeof command === 'object' && !Array.isArray(command)) {
            return command;
        }
    } catch {
        // The gateway reports malformed commands without dispatching them.
    }
}

async function openPeer(server, stop) {
    const connect = () => ws.connectWebSocketPeer(server.port, () => undefined);
    let peer = await connect();
    let pending;
    stop.push(async () => {
        await pending?.catch(() => {}); // A failed reconnect leaves the previous peer closed.
        await peer.close();
    });
    return {
        async run(operation) {
            await pending;
            return operation(peer);
        },
        reconnect() {
            pending ??= (async () => {
                await peer.close();
                peer = await connect();
            })().finally(() => { pending = undefined; });
            return pending;
        },
    };
}

function createBinding(queue, read, increment, send, recent, reconnect) {
    let paused = false;
    return {
        state: () => ({ paused, recent }),
        async run(action, value) {
            switch (action) {
                case 'reconnect': return reconnect();
                case 'read': return read(value);
                case 'increment': return increment();
                case 'send': return send(value);
                case 'pause':
                    queue.pause();
                    paused = true;
                    return;
                case 'resume':
                    queue.resume();
                    paused = false;
                    return;
            }
        },
    };
}

function recordDelivery(recent, message) {
    recent.push(message);
    if (recent.length > 8) recent.shift();
}

export async function startPlayground() {
    const directory = await mkdtemp(join(tmpdir(), 'poem-playground-'));
    const stop = [() => rm(directory, { recursive: true, force: true })];
    let closing;
    const close = () => closing ??= (async () => {
        const errors = [];
        for (const release of stop.reverse()) {
            try {
                await release();
            } catch (error) {
                errors.push(error);
            }
        }
        if (errors.length) throw new AggregateError(errors, 'Playground shutdown failed');
    })();

    try {
        const assets = new Map();
        for (const [route, [file, type]] of ASSETS) {
            assets.set(route, [await readFile(new URL(file, import.meta.url)), type]);
        }
        const store = new CounterStore(join(directory, 'counter.sqlite'));
        stop.push(() => store.close());
        const entries = new Map([['welcome', 'café'], ['poem', 'POEM over Telex']]);
        const lookup = key => key === 'counter' ? store.read().toString() : entries.get(key);
        const httpRecent = [];
        const wsRecent = [];

        const httpRead = await http.listenReadServer(lookup);
        stop.push(() => closeHttp(httpRead));
        const httpMutation = await http.listenMutationServer(store);
        stop.push(() => closeHttp(httpMutation));
        const httpQueue = await http.listenOneWayServer(message => recordDelivery(httpRecent, message), { capacity: CAPACITY });
        stop.push(() => closeHttp(httpQueue.server));

        const wsRead = await ws.listenWebSocketReadServer(lookup, () => {});
        stop.push(() => wsRead.close());
        const wsMutation = await ws.listenWebSocketMutationServer(store);
        stop.push(() => wsMutation.close());
        const wsQueue = await ws.listenWebSocketOneWayServer(message => recordDelivery(wsRecent, message), { capacity: CAPACITY });
        stop.push(() => wsQueue.close());
        const readPeer = await openPeer(wsRead, stop);
        const mutationPeer = await openPeer(wsMutation, stop);
        const queuePeer = await openPeer(wsQueue, stop);
        const readPort = httpRead.address().port;
        const mutationPort = httpMutation.address().port;
        const queuePort = httpQueue.server.address().port;
        const bindings = new Map([
            ['http', createBinding(httpQueue, key => http.readKey(readPort, key),
                () => http.incrementCounter(mutationPort), message => http.sendOneWay(queuePort, message), httpRecent)],
            ['websocket', createBinding(wsQueue, key => readPeer.run(peer => peer.readKey(key)),
                () => mutationPeer.run(peer => peer.incrementCounter()),
                message => queuePeer.run(peer => peer.sendOneWay(message)), wsRecent, async () => {
                    await Promise.all([readPeer.reconnect(), mutationPeer.reconnect(), queuePeer.reconnect()]);
                })],
        ]);
        const state = () => ({
            counter: store.read().toString(),
            capacity: CAPACITY,
            queues: Object.fromEntries([...bindings].map(([name, binding]) => [name, binding.state()])),
        });

        const gateway = createServer({
            maxHeaderSize: 4096, headersTimeout: 3000, requestTimeout: 5000, connectionsCheckingInterval: 1000,
        }, (request, response) => {
            response.setHeader('Cache-Control', 'no-store');
            response.setHeader('X-Content-Type-Options', 'nosniff');
            response.setHeader('Content-Security-Policy',
                "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'");
            response.setHeader('Connection', 'close');
            handle(request, response).catch(error => {
                if (response.destroyed) return;
                if (error instanceof RangeError || error instanceof TypeError) {
                    reply(response, 400, { error: 'The reference client rejected this input.' });
                } else {
                    reply(response, 500, { error: 'Playground request failed.' });
                }
            });
        });
        gateway.maxConnections = 16;
        gateway.setTimeout(5000, socket => socket.destroy());
        gateway.listen(0, HOST);
        await once(gateway, 'listening');
        stop.push(() => closeHttp(gateway));

        const host = HOST + ':' + gateway.address().port;
        const url = 'http://' + host;

        async function handle(request, response) {
            if (request.headers.host !== host || (request.headers.origin && request.headers.origin !== url)) {
                reply(response, 403, { error: 'Use the loopback URL printed by the playground.' });
                return;
            }
            if (request.method === 'GET') {
                const asset = assets.get(request.url);
                if (asset) {
                    const [data, type] = asset;
                    response.writeHead(200, { 'Content-Type': type });
                    response.end(data);
                    return;
                }
                if (request.url === '/state') {
                    reply(response, 200, state());
                    return;
                }
            }
            if (request.method === 'POST' && request.url === '/action') {
                const command = await readCommand(request);
                const binding = bindings.get(command?.binding);
                const action = command?.action;
                const allowed = ['read', 'increment', 'send', 'pause', 'resume'].includes(action) ||
                    (action === 'reconnect' && command?.binding === 'websocket');
                if (binding && allowed && (!['read', 'send'].includes(action) || typeof command.value === 'string')) {
                    const outcome = await binding.run(action, command.value);
                    reply(response, 200, { outcome, state: state() });
                    return;
                }
                reply(response, 400, { error: 'Expected a small JSON command with a binding, action and any required text.' });
                return;
            }
            reply(response, 404, { error: 'Unknown playground route.' });
        }
        return { url, close };
    } catch (error) {
        try {
            await close();
        } catch (cleanupError) {
            throw new AggregateError([error, cleanupError], 'Playground startup failed');
        }
        throw error;
    }
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
    const playground = await startPlayground();
    console.log('Open ' + playground.url);
    for (const signal of ['SIGINT', 'SIGTERM']) {
        process.once(signal, () => {
            playground.close().catch(error => {
                console.error(error);
                process.exitCode = 1;
            });
        });
    }
}
