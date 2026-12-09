import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import type { Duplex } from 'node:stream';
import WebSocket, { WebSocketServer, type RawData } from 'ws';

import { serveCounter } from './counter-service.js';
import type { CounterStore } from './counter-store.js';
import { decodeMessage, encodeMessage, MAX_BODY_BYTES, SINGLE_POLICY, type BodyRecord } from './poem.js';
import { invalidRead, readKeyFromBody, readResult } from './read-service.js';

const HOST = '127.0.0.1';
const PATH = '/poem';
export const WEBSOCKET_SUBPROTOCOL = 'poem.telex.v1';
const WEBSOCKET_VERSION = 13;
const DEADLINE_MS = 3_000;
const MAX_SESSIONS = 16;
const MAX_PENDING = 16;
const MAX_WORK = 16;
const MAX_IDS = 256;
const MAX_OUTBOUND_BYTES = 65_536;
const MAX_FRAME_HEADER_BYTES = 14;

const wireOptions = {
    allowSynchronousEvents: false,
    autoPong: false,
    closeTimeout: 1_000,
    maxBufferedChunks: 64,
    maxFragments: 64,
    maxPayload: MAX_BODY_BYTES,
    perMessageDeflate: false,
};

export type WebSocketReadOutcome =
    | { readonly kind: 'application'; readonly body: readonly BodyRecord[] }
    | { readonly kind: 'protocol-error'; readonly errorId: string }
    | { readonly kind: 'unknown'; readonly reason: 'capacity' | 'timeout' | 'transport' };

export interface WebSocketReadPeer {
    readonly closed: Promise<void>;
    readKey(key: string, timeoutMs?: number): Promise<WebSocketReadOutcome>;
    close(): Promise<void>;
}

export interface WebSocketPeer extends WebSocketReadPeer {
    incrementCounter(timeoutMs?: number): Promise<WebSocketReadOutcome>;
}

export interface WebSocketReadServer {
    readonly port: number;
    close(): Promise<void>;
}

export interface WebSocketReadOptions {
    readonly createInteractionId?: () => string;
}

type Lookup = (key: string) => string | undefined | Promise<string | undefined>;
type Service = { readonly lookup: Lookup } | { readonly store: CounterStore };
type WorkBudget = { active: number };
type Pending = {
    readonly deadline: number;
    timer: ReturnType<typeof setTimeout>;
    readonly resolve: (outcome: WebSocketReadOutcome) => void;
};

class SessionPeer implements WebSocketPeer {
    readonly closed: Promise<void>;
    // Each peer instance belongs to one socket. The two ID sets track opposite initiator directions.
    readonly #issued = new Set<string>();
    readonly #received = new Set<string>();
    readonly #pending = new Map<string, Pending>();
    #stopped = false;

    constructor(
        private readonly socket: WebSocket,
        private readonly service: Service,
        private readonly budget: WorkBudget,
        private readonly createInteractionId: () => string,
    ) {
        this.closed = new Promise(resolve => {
            socket.once('close', () => {
                this.#stop();
                resolve();
            });
        });
        socket.on('error', () => this.abort());
        socket.on('message', (bytes: RawData, binary: boolean) => this.#onMessage(bytes, binary));
        socket.on('ping', bytes => this.#send(bytes, true));
    }

    readKey(key: string, timeoutMs = DEADLINE_MS): Promise<WebSocketReadOutcome> {
        return this.#sendSingle({ path: '$.key', kind: 'StringLiteral', value: key }, timeoutMs);
    }

    incrementCounter(timeoutMs = DEADLINE_MS): Promise<WebSocketReadOutcome> {
        return this.#sendSingle({ path: '$.operation', kind: 'StringLiteral', value: 'increment' }, timeoutMs);
    }

    async #sendSingle(body: BodyRecord, timeoutMs: number): Promise<WebSocketReadOutcome> {
        if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 60_000) {
            throw new RangeError('Expected a deadline from 1 to 60000 ms');
        }
        if (!this.#isOpen()) {
            return { kind: 'unknown', reason: 'transport' };
        }
        if (this.#atCapacity()) {
            return { kind: 'unknown', reason: 'capacity' };
        }
        const id = this.createInteractionId();
        // The caller-supplied factory can close the peer or start another read.
        if (!this.#isOpen()) {
            return { kind: 'unknown', reason: 'transport' };
        }
        if (this.#atCapacity()) {
            return { kind: 'unknown', reason: 'capacity' };
        }
        if (this.#issued.has(id)) {
            throw new RangeError('The interaction ID has already been used in this direction on this connection');
        }
        const bytes = Buffer.from(encodeMessage({
            role: 'initiation',
            interactionId: id,
            body: [body],
        }));
        if (!this.#isOpen()) {
            return { kind: 'unknown', reason: 'transport' };
        }
        this.#issued.add(id);
        const deadline = performance.now() + timeoutMs;
        return new Promise(resolve => {
            const timer = setTimeout(() => this.#expire(id), timeoutMs);
            this.#pending.set(id, { deadline, timer, resolve });
            this.#send(bytes);
        });
    }

    close(): Promise<void> {
        this.#stop();
        this.socket.close(1000);
        return this.closed;
    }

    abort(): void {
        this.#stop();
        this.socket.terminate();
    }

    #isOpen(): boolean {
        return !this.#stopped && this.socket.readyState === WebSocket.OPEN;
    }

    #atCapacity(): boolean {
        return this.#pending.size >= MAX_PENDING || this.#issued.size >= MAX_IDS;
    }

    #stop(): void {
        this.#stopped = true;
        for (const id of this.#pending.keys()) {
            this.#settle(id, { kind: 'unknown', reason: 'transport' });
        }
        this.#issued.clear();
        this.#received.clear();
    }

    #settle(id: string, outcome: WebSocketReadOutcome): void {
        const pending = this.#pending.get(id);
        if (pending !== undefined) {
            this.#pending.delete(id);
            clearTimeout(pending.timer);
            pending.resolve(outcome);
        }
    }

    #expire(id: string): void {
        const pending = this.#pending.get(id);
        if (pending === undefined) {
            return;
        }
        const remaining = pending.deadline - performance.now();
        if (remaining > 0) {
            pending.timer = setTimeout(() => this.#expire(id), Math.ceil(remaining));
        } else {
            this.#settle(id, { kind: 'unknown', reason: 'timeout' });
        }
    }

    #send(bytes: Buffer, pong = false): void {
        if (!this.#isOpen()) {
            return;
        }
        if (this.socket.bufferedAmount + bytes.length + MAX_FRAME_HEADER_BYTES > MAX_OUTBOUND_BYTES) {
            this.abort();
            return;
        }
        const sent = (error?: Error) => {
            if (error) {
                this.abort();
            }
        };
        try {
            if (pong) {
                this.socket.pong(bytes, undefined, sent);
            } else {
                this.socket.send(bytes, { binary: true }, sent);
            }
        } catch {
            this.abort();
        }
    }

    #onMessage(bytes: RawData, binary: boolean): void {
        if (this.#stopped || !binary || !Buffer.isBuffer(bytes)) {
            return;
        }
        let message: ReturnType<typeof decodeMessage>;
        try {
            message = decodeMessage(bytes, SINGLE_POLICY);
        } catch {
            // Invalid messages have no effect on valid pending reads and receive no reply.
            return;
        }
        if (message.policy !== SINGLE_POLICY) {
            return;
        }
        const { interactionId } = message;
        if (message.role === 'initiation') {
            if (!this.#isOpen() || this.#received.has(interactionId)) {
                return;
            }
            if (this.#received.size >= MAX_IDS) {
                void this.close();
                return;
            }
            this.#received.add(interactionId);
            if (this.budget.active < MAX_WORK) {
                void this.#respond(interactionId, message.body);
            }
            return;
        }

        const pending = this.#pending.get(interactionId);
        if (pending !== undefined) {
            if (performance.now() >= pending.deadline) {
                this.#settle(interactionId, { kind: 'unknown', reason: 'timeout' });
            } else {
                this.#settle(interactionId, message.role === 'protocol-error'
                    ? { kind: 'protocol-error', errorId: message.errorId }
                    : { kind: 'application', body: message.body });
            }
        }
    }

    async #respond(id: string, body: readonly BodyRecord[]): Promise<void> {
        this.budget.active++;
        try {
            let result: readonly BodyRecord[];
            if ('lookup' in this.service) {
                const key = readKeyFromBody(body);
                result = [key === undefined ? invalidRead() : readResult(await this.service.lookup(key))];
            } else {
                result = serveCounter(body, this.service.store);
            }
            if (this.#isOpen()) {
                this.#send(Buffer.from(encodeMessage({
                    role: 'application-response',
                    interactionId: id,
                    body: result,
                })));
            }
        } catch {
            this.abort();
        } finally {
            this.budget.active--;
        }
    }
}

export { connectWebSocketPeer as connectWebSocketReadPeer };

export async function connectWebSocketPeer(
    port: number,
    lookup: Lookup,
    options: WebSocketReadOptions = {},
): Promise<WebSocketPeer> {
    if (!Number.isInteger(port) || port < 1 || port > 65_535) {
        throw new RangeError('Expected a valid loopback port');
    }
    const createId = options.createInteractionId ?? randomUUID;
    const socket = new WebSocket('ws://' + HOST + ':' + port + PATH, WEBSOCKET_SUBPROTOCOL,
        { ...wireOptions, followRedirects: false, handshakeTimeout: DEADLINE_MS, protocolVersion: WEBSOCKET_VERSION });
    const peer = new SessionPeer(socket, { lookup }, { active: 0 }, createId);
    socket.once('upgrade', response => {
        if (response.httpVersion !== '1.1') {
            peer.abort();
        }
    });
    await once(socket, 'open');
    return peer;
}

export function listenWebSocketReadServer(
    lookup: Lookup,
    onPeer: (peer: WebSocketReadPeer) => void | Promise<void>,
    options: WebSocketReadOptions = {},
): Promise<WebSocketReadServer> {
    return listenWebSocketServer({ lookup }, onPeer, options);
}

export function listenWebSocketMutationServer(
    store: CounterStore,
    onPeer: (peer: WebSocketPeer) => void | Promise<void> = () => {},
    options: WebSocketReadOptions = {},
): Promise<WebSocketReadServer> {
    return listenWebSocketServer({ store }, onPeer, options);
}

async function listenWebSocketServer(
    service: Service,
    onPeer: (peer: WebSocketPeer) => void | Promise<void>,
    options: WebSocketReadOptions,
): Promise<WebSocketReadServer> {
    const http = createServer({
        maxHeaderSize: 4_096,
        headersTimeout: DEADLINE_MS,
        requestTimeout: DEADLINE_MS,
        connectionsCheckingInterval: 1_000,
    }, (_request, response) => response.writeHead(404, { connection: 'close' }).end());
    http.maxConnections = MAX_SESSIONS;
    const server = new WebSocketServer({ ...wireOptions, noServer: true, clientTracking: false });
    const peers = new Set<SessionPeer>();
    const budget = { active: 0 };
    const createId = options.createInteractionId ?? randomUUID;
    let notifying = 0;
    let stopping: Promise<void> | undefined;

    http.on('upgrade', (request, socket, head) => {
        if (stopping !== undefined || peers.size >= MAX_SESSIONS || notifying >= MAX_SESSIONS) {
            rejectUpgrade(socket, '503 Service Unavailable');
            return;
        }
        if (request.url !== PATH) {
            rejectUpgrade(socket, '404 Not Found');
            return;
        }
        const headers = request.headersDistinct;
        const [host] = headers.host ?? [];
        const versions = headers['sec-websocket-version'];
        const protocols = headers['sec-websocket-protocol'];
        if (request.httpVersion !== '1.1' || headers.host?.length !== 1
            || host !== HOST + ':' + request.socket.localPort
            || versions?.length !== 1 || protocols?.length !== 1 || protocols[0] !== WEBSOCKET_SUBPROTOCOL) {
            rejectUpgrade(socket, '400 Bad Request');
            return;
        }
        if (versions[0] !== String(WEBSOCKET_VERSION)) {
            rejectUpgrade(socket, '426 Upgrade Required', WEBSOCKET_VERSION);
            return;
        }
        server.handleUpgrade(request, socket, head, upgraded => {
            const peer = new SessionPeer(upgraded, service, budget, createId);
            peers.add(peer);
            void peer.closed.then(() => peers.delete(peer));
            notifying++;
            void Promise.resolve().then(() => onPeer(peer)).catch(() => peer.abort()).finally(() => { notifying--; });
        });
    });

    http.listen(0, HOST);
    await once(http, 'listening');
    const address = http.address();
    if (address === null || typeof address === 'string') {
        throw new Error('Expected an IPv4 WebSocket listener');
    }
    return {
        port: address.port,
        close() {
            stopping ??= (async () => {
                const websocketClosed = new Promise<void>(resolve => server.close(() => resolve()));
                const httpClosed = new Promise<void>((resolve, reject) => {
                    http.close(error => error === undefined ? resolve() : reject(error));
                });
                http.closeAllConnections();
                const peerClosures = [];
                for (const peer of peers) {
                    peer.abort();
                    peerClosures.push(peer.closed);
                }
                await Promise.all([websocketClosed, httpClosed, ...peerClosures]);
            })();
            return stopping;
        },
    };
}

function rejectUpgrade(socket: Duplex, status: string, version?: number): void {
    const headers = version === undefined
        ? 'Connection: close\r\n'
        : 'Connection: Upgrade, close\r\nUpgrade: websocket\r\nSec-WebSocket-Version: ' + version + '\r\n';
    socket.once('error', () => socket.destroy());
    socket.end('HTTP/1.1 ' + status + '\r\n' + headers + 'Content-Length: 0\r\n\r\n',
        () => socket.destroy());
}
