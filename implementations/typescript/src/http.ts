import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createServer, request, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import {
    decodeMessage,
    encodeMessage,
    InvalidInitiationMetadata,
    InvalidMessage,
    MAX_BODY_BYTES,
    type BodyRecord,
    type Rejection,
} from './poem.js';

const HOST = '127.0.0.1';
const PATH = '/poem';
export const MEDIA_TYPE = 'application/vnd.aeon.poem-experiment+telex';
const DEADLINE_MS = 3_000;
const READ_KEY = /^[a-z][a-z0-9-]{0,63}$/u;
const INVALID_METADATA = 'poem.message.invalid-metadata';

interface ReadServerOptions {
    readonly discloseProtocolErrors?: boolean;
}

export type ReadOutcome =
    | { readonly kind: 'application'; readonly body: readonly BodyRecord[] }
    | { readonly kind: 'protocol-error'; readonly errorId: string }
    | { readonly kind: 'unknown'; readonly reason: Rejection | 'transport' | 'timeout' }
    | { readonly kind: 'unknown'; readonly reason: 'http-status'; readonly status: number };

export async function readKey(port: number, key: string, timeoutMs = DEADLINE_MS): Promise<ReadOutcome> {
    if (!Number.isInteger(port) || port < 1 || port > 65_535
        || !Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 60_000) {
        throw new RangeError('Expected a valid loopback port and a deadline from 1 to 60000 ms');
    }
    const interactionId = randomUUID();
    const body = encodeMessage({
        role: 'initiation',
        interactionId,
        body: [{ path: '$.key', kind: 'StringLiteral', value: key }],
    });
    const deadline = performance.now() + timeoutMs;
    const signal = AbortSignal.timeout(timeoutMs);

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
            outgoing.once('error', reject);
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
        if (response.statusCode !== 200 || response.httpVersion !== '1.1' || !hasRepresentation(response)) {
            response.destroy();
            if (response.statusCode !== undefined && response.statusCode !== 200) {
                return { kind: 'unknown', reason: 'http-status', status: response.statusCode };
            }
            return { kind: 'unknown', reason: 'representation' };
        }
        const terminal = decodeMessage(await readBody(response));
        if (terminal.role === 'initiation') {
            throw new InvalidMessage('role');
        }
        if (terminal.interactionId !== interactionId) {
            throw new InvalidMessage('correlation');
        }
        if (performance.now() >= deadline) {
            return { kind: 'unknown', reason: 'timeout' };
        }
        if (terminal.role === 'protocol-error') {
            return { kind: 'protocol-error', errorId: terminal.errorId };
        }
        return { kind: 'application', body: terminal.body };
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
    const discloseProtocolErrors = options.discloseProtocolErrors === true;
    const server = createServer({
        headersTimeout: DEADLINE_MS,
        requestTimeout: DEADLINE_MS,
        connectionsCheckingInterval: 1_000,
        maxHeaderSize: 4_096,
    }, (incoming, response) => {
        void handleRead(incoming, response, lookup, discloseProtocolErrors);
    });
    server.maxConnections = 16;
    server.setTimeout(DEADLINE_MS, socket => socket.destroy());
    server.listen(0, HOST);
    await once(server, 'listening');
    return server;
}

async function handleRead(
    incoming: IncomingMessage,
    response: ServerResponse,
    lookup: (key: string) => string | undefined,
    discloseProtocolErrors: boolean,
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
        initiation = decodeMessage(await readBody(incoming));
        if (initiation.role !== 'initiation') {
            throw new InvalidMessage('role');
        }
    } catch (error) {
        if (discloseProtocolErrors && error instanceof InvalidInitiationMetadata) {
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
        const result = serveRead(initiation.body, lookup);
        sendTerminal(response, {
            role: 'application-response',
            interactionId: initiation.interactionId,
            body: [result],
        });
    } catch {
        rejectHttp(response, 500);
    }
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
