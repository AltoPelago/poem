import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { EventEmitter, once } from 'node:events';
import { readdirSync, readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { request as httpRequest, type IncomingMessage, type Server } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, TELEX_VERSION } from '@altopelago/aeon-aes';
import type { CounterStore } from './counter-store.js';
import { listenMutationServer, listenOneWayServer, listenReadServer, MEDIA_TYPE, sendOneWay } from './http.js';
import { decodeMessage, InvalidInitiationMetadata, InvalidMessage, MAX_BODY_BYTES } from './poem.js';

interface Manifest {
    version: number;
    binding: {
        httpVersion: string;
        method: string;
        path: string;
        mediaType: string;
        telexVersion: string;
        profile: string;
        projection: string;
    };
    files: Record<string, { bytes: number; sha256: string; decoder: unknown }>;
    cases: {
        id: string;
        listener: 'read' | 'mutation' | 'one-way';
        discloseProtocolErrors: boolean;
        request: string;
        response: { status: number; contentType: string | null; body: string | null };
        effects: { lookups: string[]; jobs: string[]; revision: string | null };
    }[];
}

const vectorDirectory = new URL('../../../vectors/http/', import.meta.url);
const manifest = JSON.parse(readFileSync(new URL('manifest.json', vectorDirectory), 'utf8')) as Manifest;
const supportsSqlite = Number(process.versions.node.split('.')[0]) >= 24;

test('shared HTTP vectors pin the binding and inventory', () => {
    assert.equal(manifest.version, 1);
    assert.deepEqual(manifest.binding, {
        httpVersion: '1.1', method: 'POST', path: '/poem', mediaType: MEDIA_TYPE,
        telexVersion: TELEX_VERSION, profile: COMPLETE_AES_PROFILE, projection: AEON_DOCUMENT_PROJECTION,
    });
    const names = readdirSync(vectorDirectory).filter(name => /\.(telex|bin)$/u.test(name)).sort();
    assert.deepEqual(Object.keys(manifest.files).sort(), names);
    const referenced = new Set(manifest.cases.flatMap(vector => [vector.request, vector.response.body]));
    referenced.delete(null);
    assert.deepEqual([...referenced].sort(), names);
    assert.equal(new Set(manifest.cases.map(vector => vector.id)).size, manifest.cases.length);
});

for (const [file, expected] of Object.entries(manifest.files)) {
    test(`shared codec vector ${file}`, () => {
        const bytes = readFileSync(new URL(file, vectorDirectory));
        assert.equal(bytes.length, expected.bytes);
        assert.equal(createHash('sha256').update(bytes).digest('hex'), expected.sha256);
        let decoded: unknown;
        try {
            decoded = { message: decodeMessage(bytes) };
        } catch (error) {
            if (!(error instanceof InvalidMessage)) throw error;
            decoded = { rejection: error instanceof InvalidInitiationMetadata
                ? { reason: error.reason, interactionId: error.interactionId }
                : { reason: error.reason } };
        }
        assert.deepEqual(decoded, expected.decoder);
    });
}

for (const vector of manifest.cases) {
    const skip = vector.listener === 'mutation' && !supportsSqlite;
    test(`shared HTTP vector ${vector.id}`, { timeout: 5000, skip }, async t => {
        let server: Server | undefined;
        let store: CounterStore | undefined;
        let directory: string | undefined;
        let storePath: string | undefined;
        let resume: (() => void) | undefined;
        const lookups: string[] = [];
        const jobs: string[] = [];
        const consumed = new EventEmitter();
        const marker = 'shared-vector queue marker';
        const options = { discloseProtocolErrors: vector.discloseProtocolErrors };
        try {
            switch (vector.listener) {
                case 'read':
                    server = await listenReadServer(key => {
                        lookups.push(key);
                        return key === 'welcome' ? 'café' : undefined;
                    }, options);
                    break;
                case 'one-way': {
                    assert.equal(vector.discloseProtocolErrors, false);
                    const listener = await listenOneWayServer(job => {
                        if (job === marker) {
                            consumed.emit('marker');
                            return;
                        }
                        jobs.push(job);
                        consumed.emit('job');
                    }, { capacity: 1, startPaused: true });
                    server = listener.server;
                    resume = listener.resume;
                    break;
                }
                case 'mutation': {
                    const { CounterStore } = await import('./counter-store.js');
                    directory = await mkdtemp(join(tmpdir(), 'poem-shared-vector-'));
                    storePath = join(directory, 'counter.sqlite');
                    store = new CounterStore(storePath);
                    assert.equal(store.read(), 0n);
                    server = await listenMutationServer(store, options);
                    break;
                }
            }
            const address = server?.address();
            assert.ok(address && typeof address === 'object');
            const request = readFileSync(new URL(vector.request, vectorDirectory));
            const response = await postVector(address.port, request);
            assert.equal(response.status, vector.response.status);
            assert.equal(response.version, manifest.binding.httpVersion);
            const contentType = vector.response.contentType;
            assert.deepEqual(response.headers['content-type'], contentType === null ? undefined : [contentType]);
            assert.equal(response.headers['content-encoding'], undefined);
            const expected = vector.response.body === null ? Buffer.alloc(0)
                : readFileSync(new URL(vector.response.body, vectorDirectory));
            assert.deepEqual(response.body, expected);

            if (resume) {
                assert.deepEqual(jobs, []);
                if (response.status === 204) {
                    for (const header of ['content-length', 'transfer-encoding']) {
                        assert.equal(response.headers[header], undefined);
                    }
                    const observed = once(consumed, 'job', { signal: t.signal });
                    resume();
                    await observed;
                }
                // Wait for a later FIFO item so a second delivery of the tested job cannot hide at teardown.
                const release = resume;
                const drained = once(consumed, 'marker', { signal: t.signal });
                const markerAdmission = sendOneWay(address.port, marker).then(outcome => {
                    assert.deepEqual(outcome, { kind: 'handed-off' });
                    if (response.status !== 204) release();
                });
                await Promise.all([markerAdmission, drained]);
            }
            if (store && storePath && server) {
                await closeListener(server);
                server = undefined;
                store.close();
                const { CounterStore } = await import('./counter-store.js');
                store = new CounterStore(storePath);
            }
            assert.deepEqual({ lookups, jobs, revision: store?.read().toString() ?? null }, vector.effects);
        } finally {
            try {
                if (server) await closeListener(server);
            } finally {
                store?.close();
                if (directory) await rm(directory, { recursive: true, force: true });
            }
        }
    });
}

function closeListener(server: Server): Promise<void> {
    return new Promise(resolve => {
        server.close(() => resolve());
        server.closeAllConnections();
    });
}

interface VectorResponse {
    status: number | undefined;
    version: string;
    headers: IncomingMessage['headersDistinct'];
    body: Buffer;
}

function postVector(port: number, body: Buffer): Promise<VectorResponse> {
    return new Promise((resolve, reject) => {
        let completed: VectorResponse | undefined;
        const outgoing = httpRequest({
            host: '127.0.0.1', port, agent: false, signal: AbortSignal.timeout(3000),
            method: manifest.binding.method, path: manifest.binding.path,
            headers: { 'content-type': manifest.binding.mediaType, 'content-length': body.byteLength },
        }, incoming => {
            const chunks: Buffer[] = [];
            let size = 0;
            incoming.on('data', (chunk: Buffer) => {
                if (size + chunk.length > MAX_BODY_BYTES) {
                    reject(new Error('HTTP vector response exceeds wire limit'));
                    incoming.destroy();
                    return;
                }
                size += chunk.length;
                chunks.push(chunk);
            });
            incoming.once('error', reject);
            incoming.once('end', () => {
                if (incoming.complete) {
                    completed = { status: incoming.statusCode, version: incoming.httpVersion,
                        headers: incoming.headersDistinct, body: Buffer.concat(chunks, size) };
                }
            });
        });
        outgoing.once('error', reject);
        // Wait for the parser on the originating request, including errors reported after response headers.
        outgoing.once('close', () => {
            if (completed) resolve(completed);
            else reject(new Error('HTTP vector exchange closed before a complete response'));
        });
        outgoing.end(body);
    });
}
