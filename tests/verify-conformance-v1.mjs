import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { buffer } from 'node:stream/consumers';

const vectors = new URL('../vectors/', import.meta.url);
const packages = [
    {
        name: 'http/manifest.json', directory: new URL('http/', vectors), bytes: 8637,
        sha256: 'f4d97933ef7c9dde41c92be6dc52147a00b0b387639840ebed0061ea26e17345',
    },
    {
        name: 'websocket/manifest.json', directory: vectors, bytes: 1536,
        sha256: '18ae10c301e208a4305f66ddd98c9f5e3f261a6c3550342d3f4a3bf7a3be06a8',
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
