import { EventEmitter, once } from 'node:events';
import { createInterface } from 'node:readline';
import { connectWebSocketPeer, listenWebSocketOneWayServer } from './dist/websocket.js';

const inputs = createInterface({ input: process.stdin });
const sessions = new Map();
const calls = new Map();
const outcomes = {};
const jobs = [];
const gates = [];
const events = new EventEmitter();
let listener;

async function stop() {
    await Promise.all([...sessions.values()].map(({ peer }) => peer.close()));
    sessions.clear();
    if (listener) {
        await listener.close();
        listener = undefined;
    }
}

try {
    for await (const line of inputs) {
        const { operation, fixture } = JSON.parse(line);
        let result = {};
        switch (operation) {
            case 'ws-stage-connect': {
                const session = {};
                session.peer = await connectWebSocketPeer(fixture.port, key => key === 'welcome' ? 'café' : undefined,
                    { createInteractionId: () => session.id });
                sessions.set(fixture.connectionId, session);
                break;
            }
            case 'ws-stage-begin': {
                const { connectionId, interactionId, operationId, service, timeoutMs } = fixture;
                const session = sessions.get(connectionId);
                session.id = interactionId;
                outcomes[operationId] = null;
                const native = service === 'read' ? session.peer.readKey('welcome', timeoutMs)
                    : session.peer.sendOneWay('café', timeoutMs);
                calls.set(operationId, native.catch(error => {
                    if (!(error instanceof RangeError) || !error.message.includes('already been used')) throw error;
                    return { kind: 'refused', reason: 'reused-id' };
                }).then(value => outcomes[operationId] = value));
                break;
            }
            case 'ws-stage-listen':
                listener = await listenWebSocketOneWayServer(job => new Promise(resolve => {
                    jobs.push(job);
                    gates.push(resolve);
                    events.emit('job');
                }), { capacity: fixture.capacity, startPaused: fixture.startPaused });
                result = { port: listener.port };
                break;
            case 'ws-stage-resume':
                listener.resume();
                break;
            case 'ws-stage-job':
                while (jobs.length <= fixture.index) await once(events, 'job');
                result = { job: jobs[fixture.index] };
                break;
            case 'ws-stage-complete':
                gates[fixture.index]();
                break;
            case 'ws-stage-result':
                result = { outcome: await calls.get(fixture.operationId) };
                break;
            case 'ws-stage-inspect':
                result = { outcomes, jobs };
                break;
            case 'ws-stage-finish':
                await Promise.all(calls.values());
                await stop();
                result = { outcomes, jobs };
                break;
            default:
                throw Error(operation);
        }
        console.log(JSON.stringify({ok:true,errors:[],warnings:[],result:{stageId:fixture.stageId,...result}}));
    }
} finally {
    await stop();
}
