import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { buffer } from 'node:stream/consumers';

const vectors = new URL('../vectors/', import.meta.url);
const packages = [
    {
        name: 'http/manifest.json', directory: new URL('http/', vectors), bytes: 8637,
        sha256: '3a55af2de1da1de09dd427d7de13ec7ba0aeb562d123c5c6266c5928ff0c4dd1',
    },
    {
        name: 'websocket/manifest.json', directory: vectors, bytes: 1536,
        sha256: '04ce78c8922123fac44cde3c1e24b48dba25cc5d372d292c866caf9c2daecd1e',
    },
];

async function verifiedBytes(file, expected) {
    // Read at most one byte past the pinned length to detect trailing data.
    const bytes = await buffer(createReadStream(file, { start: 0, end: expected.bytes }));
    assert.equal(bytes.length, expected.bytes, `${file.pathname}: pinned byte length`);
    assert.equal(createHash('sha256').update(bytes).digest('hex'), expected.sha256, `${file.pathname}: pinned SHA-256`);
    return bytes;
}

for (const manifest of packages) {
    const contents = await verifiedBytes(new URL(manifest.name, vectors), manifest);
    // Check the manifest pin before using any fixture paths or lengths from it.
    const { files } = JSON.parse(contents.toString('utf8'));
    for (const [name, expected] of Object.entries(files)) {
        await verifiedBytes(new URL(name, manifest.directory), expected);
    }
    console.log(`${manifest.name}: ${Object.keys(files).length} fixture entries verified`);
}
