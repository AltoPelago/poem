# POEM

POEM exchanges canonical AEON data over HTTP/1.1 and WebSocket. Each
interaction uses one of two policies: **single-response** for a correlated
reply or **one-way** for queue handoff. This repository contains TypeScript
and Rust reference implementations for trusted IPv4 loopback.

The active [wire contract](docs/wire-v1.md) requires `header=$.poem` on both
transports. Upgrade both peers together. The released CTS 0.1 binding uses
the historical address and is incompatible with these peers.

The opt-in [binding 2 candidate](implementations/binding2/README.md) adds
Telex 2 message readers and writers for the revised AEON header and prose.
The existing network examples continue to use binding 1.

## Try it locally

Clone this repository, then run these commands from its root with Node.js 24
and npm.

```sh
npm --prefix implementations/typescript ci
npm --prefix implementations/typescript run playground
```

Open the loopback URL printed in the terminal. Switch between HTTP/1.1 and
WebSocket to try a read, commit a counter increment, or hand a message to a
queue. Stop the server with Ctrl-C. [Playground guide](examples/playground/README.md)

## Use the reference implementation

The playground command builds the TypeScript modules. To build them separately,
run `npm --prefix implementations/typescript run build`. Save this example as
`read-example.mjs` in the repository root and run `node read-example.mjs`.

```js
import { listenReadServer, readKey } from './implementations/typescript/dist/http.js';

const entries = new Map([['welcome', 'café']]);
const server = await listenReadServer(key => entries.get(key));
try {
    const result = await readKey(server.address().port, 'welcome');
    console.log(result);
} finally {
    server.close();
}
```

For the other TypeScript and Rust entry points, see the [implementation guide](docs/reference-implementation.md),
[TypeScript WebSocket guide](docs/typescript-websocket.md), and [Rust WebSocket guide](docs/rust-websocket.md).
The [wire contract](docs/wire-v1.md) describes envelopes, correlation, deadlines,
and what the different outcomes guarantee.

## Verify an implementation

Run the [reference conformance suite](docs/conformance-v1.md) for the two
implementations and their mixed-language pairings. The
[public CTS snapshot 0.1 guide](docs/public-cts.md) reproduces the 59-case qualification
results and links to the runner for independent implementations.

[MIT license](LICENSE) · [Contributing](CONTRIBUTING.md)
