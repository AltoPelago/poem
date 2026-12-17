import {EventEmitter, once} from 'node:events';
import {mkdtemp, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {createInterface} from 'node:readline';
import {CounterStore} from './dist/counter-store.js';
import {
  connectWebSocketPeer, listenWebSocketMutationServer, listenWebSocketOneWayServer,
} from './dist/websocket.js';

const reader=createInterface({input:process.stdin,crlfDelay:Infinity});
const jobs=[];
const signal=new EventEmitter();
let elapsed=0;
let permitExpiry=false, expire;
const actualSetTimeout=globalThis.setTimeout;
let peer, service, operation, outcome, server, store, folder, path;
function revision() {
  if (!path) return null;
  const observer = new CounterStore(path);
  try { return observer.read().toString(); } finally { observer.close(); }
}
try {
  for await (const line of reader) {
    const {operation: command,fixture} = JSON.parse(line);
    let value = {};
    if (command === 'ws-stage-listen') {
      if (fixture.service === 'mutation') {
        folder = await mkdtemp(join(tmpdir(),'poem-staged-ws-'));
        path = join(folder,'counter.sqlite');
        store = new CounterStore(path);
        server = await listenWebSocketMutationServer(store);
      } else {
        server = await listenWebSocketOneWayServer(message => {
          jobs.push(message);
          signal.emit('job');
        }, {capacity:fixture.capacity,startPaused:fixture.startPaused});
      }
      value = {port:server.port};
    } else if (command === 'ws-stage-start') {
      if (peer) await peer.close();
      peer = await connectWebSocketPeer(fixture.port, () => undefined, {createInteractionId: () => fixture.interactionId});
      if (fixture.clock === 'manual') {
        Object.defineProperty(performance,'now',{configurable:true,value:() => elapsed});
        permitExpiry = fixture.expiry === 'enabled';
        globalThis.setTimeout = (callback, delay, ...args) => {
          const timer = actualSetTimeout(callback, delay, ...args);
          if (delay === fixture.timeoutMs) expire = () => { clearTimeout(timer); callback(...args); };
          return timer;
        };
      }
      service = fixture.service;
      outcome = null;
      const method = service === 'mutation' ? () => peer.incrementCounter(fixture.timeoutMs)
        : service === 'one-way' ? () => peer.sendOneWay('café',fixture.timeoutMs)
        : () => peer.readKey('welcome',fixture.timeoutMs);
      operation = method().then(result => { outcome=result; return result; });
    } else if (command === 'ws-stage-clock') {
      elapsed=fixture.elapsedMs;
      if (permitExpiry && elapsed >= 30000) expire();
    } else if (command === 'ws-stage-inspect') {
      value={outcome, revision:revision(), jobs:[...jobs]};
    } else if (command === 'ws-stage-result') {
      value={outcome:await operation};
    } else if (command === 'ws-stage-release') {
      server.resume();
      while (!jobs.includes('café')) await once(signal,'job');
      value={jobs:[...jobs]};
    } else if (command === 'ws-stage-finish') {
      await server?.close();
      server=undefined;
      store?.close();
      store=undefined;
      await peer?.close();
      peer=undefined;
      value={revision:revision(),jobs:[...jobs]};
    } else {
      throw new Error('unsupported stage');
    }
    console.log(JSON.stringify({ok:true,errors:[],warnings:[],result:{...value, stageId:fixture.stageId}}));
  }
} finally {
  await peer?.close();
  await server?.close();
  store?.close();
  if (folder) await rm(folder,{recursive:true,force:true});
}
