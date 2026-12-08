import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer, request, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { CounterStore } from './counter-store.js';
import {
    decodeMessage,
    encodeMessage,
    InvalidInitiationMetadata,
    InvalidMessage,
    MAX_BODY_BYTES,
    ONE_WAY_POLICY,
    SINGLE_POLICY,
    type BodyRecord,
    type Rejection,
} from './poem.js';
import { OneWayQueue } from './one-way-queue.js';

const HOST = '127.0.0.1';
const PATH = '/poem';
export const MEDIA_TYPE = 'application/vnd.aeon.poem-experiment+telex';
const DEADLINE_MS = 3_000;
const READ_KEY = /^[a-z][a-z0-9-]{0,63}$/u;
const INVALID_METADATA = 'poem.message.invalid-metadata';

interface ReadServerOptions {
    readonly discloseProtocolErrors?: boolean;
}

interface OneWayServerOptions {
    readonly capacity?: number;
    readonly startPaused?: boolean;
}

type SingleListener = {
    readonly policy: typeof SINGLE_POLICY;
    readonly execute: (body: readonly BodyRecord[]) => readonly BodyRecord[];
    readonly discloseProtocolErrors: boolean;
};
type OneWayListener = {
    readonly policy: typeof ONE_WAY_POLICY;
    readonly queue: OneWayQueue;
};
type Listener = SingleListener | OneWayListener;

type ReadTerminal =
    | { readonly kind: 'application'; readonly body: readonly BodyRecord[] }
    | { readonly kind: 'protocol-error'; readonly errorId: string };
type UnknownOutcome =
    | { readonly kind: 'unknown'; readonly reason: Rejection | 'transport' | 'timeout' }
    | { readonly kind: 'unknown'; readonly reason: 'http-status'; readonly status: number };
type Handoff = { readonly kind: 'handed-off' };
export type ReadOutcome = ReadTerminal | UnknownOutcome;
export type OneWayOutcome = Handoff | UnknownOutcome;

export async function readKey(port: number, key: string, timeoutMs = DEADLINE_MS): Promise<ReadOutcome> {
    return await sendSingle(port, { path: '$.key', kind: 'StringLiteral', value: key }, timeoutMs);
}

export async function incrementCounter(port: number, timeoutMs = DEADLINE_MS): Promise<ReadOutcome> {
    return await sendSingle(port, { path: '$.operation', kind: 'StringLiteral', value: 'increment' }, timeoutMs);
}

async function sendSingle(port: number, record: BodyRecord, timeoutMs: number): Promise<ReadOutcome> {
    const interactionId = randomUUID();
    return await exchange<ReadTerminal>(port, timeoutMs, 200, {
        role: 'initiation',
        interactionId,
        body: [record],
    }, async response => {
        if (!hasRepresentation(response)) {
            response.destroy();
            throw new InvalidMessage('representation');
        }
        const terminal = decodeMessage(await readBody(response), SINGLE_POLICY);
        if (terminal.role === 'initiation') {
            throw new InvalidMessage('role');
        }
        if (terminal.interactionId !== interactionId) {
            throw new InvalidMessage('correlation');
        }
        return terminal.role === 'protocol-error'
            ? { kind: 'protocol-error', errorId: terminal.errorId }
            : { kind: 'application', body: terminal.body };
    });
}

export async function sendOneWay(port: number, message: string, timeoutMs = DEADLINE_MS): Promise<OneWayOutcome> {
    return await exchange<Handoff>(port, timeoutMs, 204, {
        policy: ONE_WAY_POLICY,
        role: 'initiation',
        body: [{ path: '$.message', kind: 'StringLiteral', value: message }],
    }, async response => {
        const headers = response.headersDistinct;
        if (headers['content-length'] !== undefined || headers['transfer-encoding'] !== undefined
            || headers['content-type'] !== undefined || headers['content-encoding'] !== undefined) {
            response.destroy();
            throw new InvalidMessage('representation');
        }
        if ((await readBody(response)).length !== 0) {
            throw new InvalidMessage('representation');
        }
        return { kind: 'handed-off' };
    });
}

async function exchange<T>(
    port: number,
    timeoutMs: number,
    expectedStatus: number,
    message: Parameters<typeof encodeMessage>[0],
    complete: (response: IncomingMessage) => Promise<T>,
): Promise<T | UnknownOutcome> {
    if (!Number.isInteger(port) || port < 1 || port > 65_535
        || !Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 60_000) {
        throw new RangeError('Expected a valid loopback port and a deadline from 1 to 60000 ms');
    }
    const body = encodeMessage(message);
    const deadline = performance.now() + timeoutMs;
    const signal = AbortSignal.timeout(timeoutMs);
    let requestFailure: Error | undefined;

    try {
        const response = await new Promise<IncomingMessage>((resolve, reject) => {
            // Node routes the response to this specific outbound exchange.
            const outgoing = request({
                host: HOST,
                port,
                path: PATH,
                method: 'POST',
                agent: false,
                signal,
                headers: { 'content-type': MEDIA_TYPE, 'content-length': Buffer.byteLength(body) },
            }, resolve);
            outgoing.once('error', error => {
                requestFailure = error;
                reject(error);
            });
            outgoing.once('upgrade', (response, socket) => {
                socket.destroy();
                resolve(response);
            });
            outgoing.once('close', () => reject(new Error('HTTP request closed before a response')));
            outgoing.end(body);
        });
        if (performance.now() >= deadline) {
            response.destroy();
            return { kind: 'unknown', reason: 'timeout' };
        }
        if (response.statusCode !== expectedStatus || response.httpVersion !== '1.1') {
            response.destroy();
            if (response.statusCode !== undefined && response.statusCode !== expectedStatus) {
                return { kind: 'unknown', reason: 'http-status', status: response.statusCode };
            }
            return { kind: 'unknown', reason: 'representation' };
        }
        const result = await complete(response);
        if (requestFailure !== undefined) {
            // Headers can arrive before the parser reports an error on the same exchange.
            throw requestFailure;
        }
        if (performance.now() >= deadline) {
            return { kind: 'unknown', reason: 'timeout' };
        }
        return result;
    } catch (error) {
        if (signal.aborted || performance.now() >= deadline) {
            return { kind: 'unknown', reason: 'timeout' };
        }
        if (error instanceof InvalidMessage) {
            return { kind: 'unknown', reason: error.reason };
        }
        return { kind: 'unknown', reason: 'transport' };
    }
}

export async function listenReadServer(
    lookup: (key: string) => string | undefined,
    options: ReadServerOptions = {},
): Promise<Server> {
    return await listenSingle(body => [serveRead(body, lookup)], options);
}

export async function listenMutationServer(store: CounterStore, options: ReadServerOptions = {}): Promise<Server> {
    return await listenSingle(body => serveCounter(body, store), options);
}

async function listenSingle(execute: SingleListener['execute'], options: ReadServerOptions): Promise<Server> {
    return await listen(createHttpServer({
        policy: SINGLE_POLICY,
        execute,
        discloseProtocolErrors: options.discloseProtocolErrors === true,
    }));
}

export interface OneWayServer {
    readonly server: Server;
    pause(): void;
    resume(): void;
}

export async function listenOneWayServer(
    consume: (message: string) => void | Promise<void>,
    options: OneWayServerOptions = {},
): Promise<OneWayServer> {
    const capacity = options.capacity ?? 16;
    if (!Number.isInteger(capacity) || capacity < 1 || capacity > 64) {
        throw new RangeError('Expected a one-way queue capacity from 1 to 64');
    }
    const queue = new OneWayQueue(consume, capacity, options.startPaused === true, () => server.listening);
    const server = createHttpServer({ policy: ONE_WAY_POLICY, queue });
    server.once('close', () => queue.close());
    await listen(server);
    return { server, pause: () => queue.pause(), resume: () => queue.resume() };
}

function createHttpServer(listener: Listener): Server {
    const server = createServer({
        headersTimeout: DEADLINE_MS,
        requestTimeout: DEADLINE_MS,
        connectionsCheckingInterval: 1_000,
        maxHeaderSize: 4_096,
    }, (incoming, response) => {
        void handleRequest(incoming, response, listener);
    });
    server.maxConnections = 16;
    server.setTimeout(DEADLINE_MS, socket => socket.destroy());
    return server;
}

async function listen(server: Server): Promise<Server> {
    server.listen(0, HOST);
    await once(server, 'listening');
    return server;
}

async function handleRequest(
    incoming: IncomingMessage,
    response: ServerResponse,
    listener: Listener,
): Promise<void> {
    if (incoming.httpVersion !== '1.1') {
        rejectHttp(response, 505);
        return;
    }
    if (incoming.url !== PATH) {
        rejectHttp(response, 404);
        return;
    }
    if (incoming.method !== 'POST') {
        response.setHeader('allow', 'POST');
        rejectHttp(response, 405);
        return;
    }
    if (!hasRepresentation(incoming)) {
        rejectHttp(response, 415);
        return;
    }

    const deadline = performance.now() + DEADLINE_MS;
    const timer = setTimeout(() => incoming.destroy(), DEADLINE_MS);
    let initiation: ReturnType<typeof decodeMessage>;
    try {
        initiation = decodeMessage(await readBody(incoming), listener.policy);
        if (initiation.role !== 'initiation') {
            throw new InvalidMessage('role');
        }
    } catch (error) {
        if (listener.policy === SINGLE_POLICY && listener.discloseProtocolErrors
            && error instanceof InvalidInitiationMetadata) {
            if (performance.now() >= deadline) {
                rejectHttp(response, 408);
            } else {
                sendTerminal(response, {
                    role: 'protocol-error',
                    interactionId: error.interactionId,
                    errorId: INVALID_METADATA,
                });
            }
        } else {
            rejectHttp(response, error instanceof InvalidMessage ? 400 : 500);
        }
        return;
    } finally {
        clearTimeout(timer);
    }
    if (performance.now() >= deadline) {
        rejectHttp(response, 408);
        return;
    }
    try {
        if (initiation.policy === ONE_WAY_POLICY && listener.policy === ONE_WAY_POLICY) {
            acceptOneWay(initiation.body, listener.queue, response);
        } else if (initiation.policy === SINGLE_POLICY && listener.policy === SINGLE_POLICY) {
            const body = listener.execute(initiation.body);
            sendTerminal(response, {
                role: 'application-response',
                interactionId: initiation.interactionId,
                body,
            });
        }
    } catch {
        if (response.headersSent) {
            response.destroy();
        } else {
            rejectHttp(response, 500);
        }
    }
}

function acceptOneWay(body: readonly BodyRecord[], queue: OneWayQueue, response: ServerResponse): void {
    const [message] = body;
    if (message?.path !== '$.message' || message.kind !== 'StringLiteral' || typeof message.value !== 'string'
        || body.length !== 1) {
        rejectHttp(response, 400);
        return;
    }
    if (response.destroyed) {
        return;
    }
    if (!queue.admit(message.value)) {
        rejectHttp(response, 503);
        return;
    }
    response.writeHead(204, { 'cache-control': 'no-store', connection: 'close' }).end();
}

function serveRead(body: readonly BodyRecord[], lookup: (key: string) => string | undefined): BodyRecord {
    const [key] = body;
    if (body.length !== 1 || key?.path !== '$.key' || key.kind !== 'StringLiteral'
        || typeof key.value !== 'string' || !READ_KEY.test(key.value)) {
        return { path: '$.error', kind: 'StringLiteral', value: 'invalid-read' };
    }
    const value = lookup(key.value);
    return value === undefined
        ? { path: '$.error', kind: 'StringLiteral', value: 'not-found' }
        : { path: '$.value', kind: 'StringLiteral', value };
}

function serveCounter(body: readonly BodyRecord[], store: CounterStore): readonly BodyRecord[] {
    const [operation] = body;
    if (operation?.path === '$.key') {
        return [serveRead(body, key => key === 'counter' ? store.read().toString() : undefined)];
    }
    if (body.length !== 1 || operation?.path !== '$.operation' || operation.kind !== 'StringLiteral'
        || operation.value !== 'increment') {
        return [{ path: '$.error', kind: 'StringLiteral', value: 'invalid-mutation' }];
    }
    const revision = store.increment();
    return [
        { path: '$.status', kind: 'StringLiteral', value: 'committed' },
        { path: '$.revision', kind: 'NumberLiteral', value: revision.toString() },
    ];
}

function hasRepresentation(message: IncomingMessage): boolean {
    const type = message.headersDistinct['content-type'];
    return type?.length === 1 && type[0]?.toLowerCase() === MEDIA_TYPE
        && message.headersDistinct['content-encoding'] === undefined;
}

async function readBody(message: IncomingMessage): Promise<Buffer> {
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of message as AsyncIterable<Buffer>) {
        size += chunk.length;
        if (size > MAX_BODY_BYTES) {
            throw new InvalidMessage('representation');
        }
        chunks.push(chunk);
    }
    if (!message.complete) {
        throw new InvalidMessage('representation');
    }
    return Buffer.concat(chunks, size);
}

function rejectHttp(response: ServerResponse, status: number): void {
    if (!response.destroyed) {
        response.writeHead(status, { 'content-length': 0, 'cache-control': 'no-store', connection: 'close' }).end();
    }
}

function sendTerminal(response: ServerResponse, message: Parameters<typeof encodeMessage>[0]): void {
    if (response.destroyed) {
        return;
    }
    try {
        const terminal = encodeMessage(message);
        response.writeHead(200, {
            'content-type': MEDIA_TYPE,
            'content-length': Buffer.byteLength(terminal),
            'cache-control': 'no-store',
            connection: 'close',
        }).end(terminal);
    } catch {
        if (response.headersSent) {
            response.destroy();
        } else {
            rejectHttp(response, 500);
        }
    }
}
