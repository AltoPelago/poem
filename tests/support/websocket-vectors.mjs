import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';

const root = new URL('../../vectors/', import.meta.url);
const manifest = JSON.parse(await readFile(new URL('websocket/manifest.json', root), 'utf8'));
const names = [
    'http/increment-committed-response.telex',
    'http/increment-request.telex',
    'http/one-way-request.telex',
    'http/read-invalid-metadata-error.telex',
    'http/read-request.telex',
    'http/read-response.telex',
    'websocket/handoff-accepted.txt',
    'websocket/handoff-full-trailing-lf.txt',
    'websocket/handoff-full.txt',
    'websocket/one-way-request.telex',
];

assert.deepEqual(Object.keys(manifest).sort(), ['files', 'version']);
assert.equal(manifest.version, 1);
assert.deepEqual(Object.keys(manifest.files).sort(), names);

export const vectors = Object.fromEntries(await Promise.all(names.map(async name => {
    const bytes = await readFile(new URL(name, root));
    assert.deepEqual({
        bytes: bytes.length,
        sha256: createHash('sha256').update(bytes).digest('hex'),
    }, manifest.files[name], 'wire fixture ' + name);
    return [name, bytes];
})));
