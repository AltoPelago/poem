import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { EventEmitter, once } from 'node:events';
import { readdirSync, readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import type { Server } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE, TELEX_VERSION } from '@altopelago/aeon-aes';
import type { CounterStore } from './counter-store.js';
import { listenMutationServer, listenOneWayServer, listenReadServer, MEDIA_TYPE, sendOneWay } from './http.js';
import { decodeMessage, InvalidInitiationMetadata, InvalidMessage } from './poem.js';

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
    const testCase = vector.listener === 'mutation' && !supportsSqlite ? test.skip : test;
    testCase(`shared HTTP vector ${vector.id}`, { timeout: 5000 }, async t => {
        let server: Server | undefined;
        let store: CounterStore | undefined;
        let directory: string | undefined;
        let resume: (() => void) | undefined;
        const lookups: string[] = [];
        const jobs: string[] = [];
        const consumed = new EventEmitter();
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
                    store = new CounterStore(join(directory, 'counter.sqlite'));
                    assert.equal(store.read(), 0n);
                    server = await listenMutationServer(store, options);
                    break;
                }
            }
            const address = server?.address();
            assert.ok(address && typeof address === 'object');
            const request = readFileSync(new URL(vector.request, vectorDirectory));
            const response = await fetch(`http://127.0.0.1:${address.port}${manifest.binding.path}`, {
                method: manifest.binding.method,
                headers: { 'content-type': manifest.binding.mediaType },
                body: request,
                signal: AbortSignal.timeout(3000),
            });
            assert.equal(response.status, vector.response.status);
            assert.equal(response.headers.get('content-type'), vector.response.contentType);
            const expected = vector.response.body === null ? Buffer.alloc(0)
                : readFileSync(new URL(vector.response.body, vectorDirectory));
            assert.deepEqual(Buffer.from(await response.arrayBuffer()), expected);

            if (resume) {
                assert.deepEqual(jobs, []);
                if (response.status === 204) {
                    for (const header of ['content-length', 'transfer-encoding', 'content-encoding']) {
                        assert.equal(response.headers.get(header), null);
                    }
                    const observed = once(consumed, 'job', { signal: t.signal });
                    resume();
                    await observed;
                } else {
                    // A valid probe can occupy the only slot if rejection left the queue empty.
                    assert.deepEqual(await sendOneWay(address.port, 'probe'), { kind: 'handed-off' });
                }
            }
            assert.deepEqual({ lookups, jobs, revision: store?.read().toString() ?? null }, vector.effects);
        } finally {
            try {
                if (server) {
                    const listener = server;
                    await new Promise<void>(resolve => {
                        listener.close(() => resolve());
                        listener.closeAllConnections();
                    });
                }
            } finally {
                store?.close();
                if (directory) await rm(directory, { recursive: true, force: true });
            }
        }
    });
}
