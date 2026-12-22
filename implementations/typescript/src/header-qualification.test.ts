import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import {
    AEON_DOCUMENT_PROJECTION, COMPLETE_AES_PROFILE,
    adaptTypeScriptAssignmentEventsToPortableAes, emitEvents, encodeTelex,
    resolvePaths, readHeaderCutoverTelex, projectHeaderCutoverSource,
    CANONICAL_HEADER_MAPPING_REVISION, REVISED_HEADER_MAPPING_REVISION,
} from '@altopelago/aeon-aes';
import { Lexer } from '@altopelago/aeon-lexer';
import { parse } from '@altopelago/aeon-parser';

import { InvalidInitiationMetadata, InvalidMessage, decodeMessage } from './poem.js';

const root = '$.poem';
const pins = {
    inputMappingRevision: CANONICAL_HEADER_MAPPING_REVISION,
    routeMappingRevision: CANONICAL_HEADER_MAPPING_REVISION,
};
const id = '574f9552-ccce-4611-a742-5adaed4acb9f';
const fields = `{ protocol = "poem.v1", policy = "poem.single.v1", role = "initiation", interaction = "${id}" }`;
const shorthand = 'aeon:poem = ' + fields;
const structured = 'aeon:header = { poem = ' + fields + ' }';
const body = 'key = "welcome"';
const fixture = (name: string) =>
    readFileSync(new URL(`../../../vectors/http/${name}.telex`, import.meta.url), 'utf8');

function parseSource(source: string) {
    const lexed = new Lexer(source).tokenize();
    assert.deepEqual(lexed.errors, []);
    return parse(lexed.tokens);
}

function emitSource(source: string) {
    const parsed = parseSource(source);
    assert.deepEqual(parsed.errors, []);
    assert.ok(parsed.document);
    return emitEvents(resolvePaths(parsed.document));
}

function project(source: string, includeHeaders: boolean) {
    const events = includeHeaders
        ? projectHeaderCutoverSource(source, {
            coreRevision: REVISED_HEADER_MAPPING_REVISION,
            outputMappingRevision: CANONICAL_HEADER_MAPPING_REVISION,
        }).records
        : adaptTypeScriptAssignmentEventsToPortableAes(emitSource(source).events).events;
    const context = includeHeaders
        ? { profile: COMPLETE_AES_PROFILE, projection: AEON_DOCUMENT_PROJECTION }
        : { profile: COMPLETE_AES_PROFILE };
    const telex = encodeTelex(events.map(event => ({ ...event })), context);
    readHeaderCutoverTelex(telex, pins);
    return { events, telex };
}

test('TS-02 both initial AEON header spellings project to the byte-pinned POEM initiation', () => {
    const expected = fixture('read-request');
    for (const header of [shorthand, structured]) {
        const { telex } = project(header + '\n' + body, true);
        assert.equal(telex, expected);
        assert.deepEqual(decodeMessage(Buffer.from(telex)), {
            policy: 'poem.single.v1', role: 'initiation', interactionId: id,
            body: [{ path: '$.key', kind: 'StringLiteral', value: 'welcome' }],
        });
    }
});

test('TS-02 projection and source plane determine which fields can be POEM metadata', () => {
    const quotedBody = '"aeon:poem" = ' + fields;
    const bodyOnly = project(shorthand + '\n' + body, false);
    assert.deepEqual(bodyOnly.events, [{ path: '$.key', kind: 'StringLiteral', value: 'welcome' }]);
    assert.throws(() => decodeMessage(Buffer.from(bodyOnly.telex)), { reason: 'representation' });

    const lookalike = project(quotedBody + '\n' + body, true);
    assert.ok(lookalike.events.some(event => event.path === '$.["aeon:poem"]'));
    assert.ok(lookalike.events.every(event => event.header === undefined));
    assert.throws(() => decodeMessage(Buffer.from(lookalike.telex)), { reason: 'metadata' });

    const both = project(shorthand + '\n"aeon:poem" = "application value"', true);
    assert.deepEqual(both.events.filter(event => event.header === root || event.path === '$.["aeon:poem"]'), [
        { header: root, kind: 'ObjectNode' },
        { path: '$.["aeon:poem"]', kind: 'StringLiteral', value: 'application value' },
    ]);
});

test('TS-02 source parsing and resolution reject late structured and duplicate normalized headers', () => {
    const late = parseSource(body + '\n' + structured);
    assert.equal(late.errors.length, 1);
    assert.equal(late.errors[0]?.message, 'Structured headers must precede body bindings');
    const duplicate = emitSource(shorthand + '\n' + structured + '\n' + body);
    assert.deepEqual(duplicate.events, []);
    assert.deepEqual(duplicate.errors.map(error => error.code), ['DUPLICATE_CANONICAL_PATH']);
});

test('TS-02 AES validation and POEM admission apply different header rules', () => {
    const historical = fixture('read-request').replaceAll('header=$.poem', 'header=$.["aeon:poem"]');
    assert.doesNotThrow(() => readHeaderCutoverTelex(historical, pins));
    assert.throws(() => decodeMessage(Buffer.from(historical)), { reason: 'metadata' });

    const extra = fixture('read-extra-metadata');
    assert.doesNotThrow(() => readHeaderCutoverTelex(extra, pins));
    assert.throws(() => decodeMessage(Buffer.from(extra)),
        (error: unknown) => error instanceof InvalidInitiationMetadata && error.interactionId === id);

    const missingProjection = fixture('read-missing-projection');
    assert.throws(() => readHeaderCutoverTelex(missingProjection, pins));
    assert.throws(() => decodeMessage(Buffer.from(missingProjection)),
        (error: unknown) => error instanceof InvalidMessage && error.reason === 'representation');
});
