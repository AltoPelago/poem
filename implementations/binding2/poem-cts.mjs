import { readFileSync } from 'node:fs';
import { Binding, MEDIA_TYPE_V2, WEBSOCKET_SUBPROTOCOL_V2, Rejected } from '../typescript/dist/binding.js';
import { aes, project } from './provider.mjs';

const { protocol, case_id, capability, lane, operation, fixture } = JSON.parse(readFileSync(0, 'utf8'));
if (protocol !== 'cts.protocol.v2' || lane !== 'poem') throw new Error('Expected cts.protocol.v2 POEM');
const reply = { protocol, case_id, capability, ok: true, errors: [], warnings: [], result: null };

try {
    const { transport, binding, selected, bytes_hex, application, source } = fixture;
    if (operation === 'receive') {
        const route = Binding.select(transport, binding, selected, aes);
        const delivery = route.receive(Buffer.from(bytes_hex, 'hex'), application);
        reply.result = { deliveries: [delivery] };
    } else if (operation === 'encode') {
        const route = Binding.select(transport, binding, transport === 'websocket' ? WEBSOCKET_SUBPROTOCOL_V2 : MEDIA_TYPE_V2, aes);
        const encoded = route.encodeDocument(project(source), application);
        reply.result = { bytes_hex: Buffer.from(encoded).toString('hex') };
    } else {
        throw new Error('Unknown operation');
    }
} catch (error) {
    if (!(error instanceof Rejected)) throw error;
    reply.ok = false;
    reply.errors.push({ code: error.code });
    if (operation === 'receive') reply.result = { deliveries: [] };
}
process.stdout.write(JSON.stringify(reply));
