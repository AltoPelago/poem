# POEM Playground

From the repository root, use Node.js 24 and npm.

```sh
npm --prefix implementations/typescript ci
npm --prefix implementations/typescript run playground
```

Open the printed URL. The server selects a free IPv4 loopback port. Use
Ctrl-C to stop it.

1. Select HTTP/1.1 and read `welcome`. The reply contains `café`.
2. Increment the counter. Switch to WebSocket and read `counter` to see the
   same committed revision through the other binding.
3. Pause a queue and send three messages. The first two are admitted. A
   saturated HTTP queue returns HTTP `503`, which the sender reports as
   unknown. A saturated WebSocket queue returns a correlated `full` rejection.
4. Resume the queue, then click **Refresh** to see the messages the worker
   processed. Refresh also picks up deliveries that completed after a send.

The page calls a local gateway. The gateway uses the TypeScript reference
clients and servers for actual POEM traffic. It opens separate persistent
WebSocket connections for the read, mutation and handoff services. Each
connection has a lifetime limit of 256 interaction IDs. Use **Reconnect
WebSocket** to start fresh sessions without resetting the counter or queues.
Reconnect does not retry prior interactions. The counter
uses temporary SQLite storage, shared across transports and discarded when the
playground stops. Each transport has its own queue with two slots and displays
the eight most recent deliveries. A handoff confirms admission to the queue.

Run `npm --prefix implementations/typescript run test:playground` to check
the example end to end. For both languages, including deadline and disconnect
cases, see the [reference conformance suite](../../docs/conformance-v1.md)
and the [public CTS](../../docs/public-cts.md).
