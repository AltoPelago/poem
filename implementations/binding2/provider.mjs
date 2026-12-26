// Explicit opt-in for an unpublished candidate. Do not fall back to the frozen provider.
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { Rejected } from '../typescript/dist/binding.js';

function candidate(name) {
    if (process.env.POEM_PROVIDER === 'installed') return import('@altopelago/aeon-' + name);
    if (!process.env.AEON_ROOT) throw new Error('Set AEON_ROOT or explicitly select POEM_PROVIDER=installed');
    return import(pathToFileURL(resolve(process.env.AEON_ROOT, 'implementations/typescript/packages', name, 'dist/index.js')));
}
export const aes = await candidate('aes');
const core = await candidate('core');

export function project(source) {
    const document = core.inspectAeon(source);
    if (core.checkDocumentConformance(document)) throw new Rejected('carrier');
    return aes.adaptTypeScriptAssignmentEventsToPortableAes(document.events, {
        includeHeaders: true, headerMapping: 'revised',
    }).events;
}
