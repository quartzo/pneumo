# Pneumo v0

An isolated-actor runtime and control plane in Go. The goal is to externalize Erlang's actor model: typed Protobuf fire-and-forget `Tell`, supervisors that are themselves actors with a TOML-declared hierarchy, monitors, an in-memory fast path, and transparent QUIC transport between nodes.

There is no separate admin/control port or RPC service. The Tower is a system actor reachable through the node's normal actor transport and name registry; the CLI is a temporary actor node using that same transport.

## Semantics

- **`Tell` is pure fire-and-forget.** It returns no error, status, ACK, or admission confirmation. It never waits for mailbox space, processing, or the network.
- **The mailbox is FIFO, dynamic, and unbounded.** There is no capacity, admission rejection, load shedding, or `ErrMailboxFull`. Memory grows while production outpaces consumption; rate limiting belongs to the application.
- **The QUIC outbound queue is also unbounded per session.** The writer waits on QUIC; `Tell` only enqueues. Messages can be lost when there is no route, a session drops, the actor is draining, the node Epoch changed, or the ActorID no longer exists. There is no retry or replay.
- **`Ask` is a helper on top of `Tell`.** It sends a normal request with a `correlation_id` and waits for an application response or for `ctx` timeout/cancellation. It is not an ACK: a lost request, a dead actor, or a lost reply end only in a timeout.
- **A crash belongs to the actor, not the process.** A handler panic is recovered by the actor loop; the incarnation, its ActorID, and its mailbox are retired. The supervisor actor receives `DOWN` and decides whether to restart. The node Epoch does not change; the new actor receives a new numeric ActorID. The QUIC connection between nodes is unaffected.

## Supervision hierarchy and monitors

The runtime provides an Erlang-style monitor primitive:

```go
ref, ok := rt.Monitor(observerID, targetID)
rt.Demonitor(ref)
```

When the monitored incarnation is removed, the runtime delivers a system message `MonitorDown{Ref, Target, Reason}` to the observer's mailbox. A monitor is one-way, fires once for that `ActorID`, and is removed automatically when the observer dies; `Demonitor` cancels it. A restart creates another `ActorID`, so the old monitor does not follow the new incarnation. In v0 both observer and target are local actors on the same node; supervisors use monitors to detect child death.

Every supervisor is an actor with its own mailbox and loop (`pkg/supervisor`). Each root supervisor (empty `parent`) is an independent application; one host runtime can run several roots:

```text
host runtime
├── application pipeline
│   └── pipeline (one_for_one root supervisor)
│       ├── aggregator
│       ├── workers (rest_for_one)
│       │   ├── worker-0
│       │   ├── worker-1
│       │   └── worker-2
│       └── ingest (one_for_one)
│           ├── router
│           └── source
└── application billing
    └── billing (root supervisor)
        └── ...
```

- A supervisor starts its children in order, monitors each one, and receives `MonitorDown` in its own mailbox.
- `one_for_one` restarts only the failed child; `rest_for_one` restarts the failed child and every later sibling; `one_for_all` restarts every child of that supervisor.
- Each supervisor has its own `max_restarts`/`window`. When its restart intensity is exhausted, the supervisor terminates (stopping and removing its children) and its parent supervisor receives `DOWN` and decides whether to restart that subtree using the parent's strategy and intensity.
- If an application's root supervisor exhausts its intensity, that application's tree ceases to exist. Other root supervisors/applications in the same host runtime are unaffected. The Tower actor remains available.
- Applications are independent: local `depends_on` cannot cross root supervisors; remote name dependencies are allowed. There is no remote supervision across nodes.
- The Tower does not make restart decisions. The node manager (`pkg/tower`) starts/stops every application root; the Tower actor only serves control/observability.

## Identity, names, and registry

- **`node_id`** is the node's name in the cluster.
- **`Epoch`** is the node process incarnation, fixed for one boot. A new process gets another Epoch.
- **`ActorID`** is a `uint64` allocated by a local monotonic counter and never reused during that boot. It is not a name.
- **`ActorRef`** is immutable: `(NodeID, Epoch, ActorID)`. It is what travels in an envelope and what `Tell` uses.
- **Well-known name** (`worker-0`, `router`, `aggregator`, or the reserved system name `__tower`) exists only in TOML, the supervisor tree, and the name service. It is not identity and never travels in an envelope.
- **Registry** is a system actor with its own mailbox and loop. It keeps `name → current ActorRef`; bind/unbind operations are messages processed by that loop, and lookups read an immutable snapshot. Bindings of running actors are replicated to peer nodes through `ActorRegister`/`ActorDown`, so any node can resolve a name to the current ActorRef.

When `worker-0` restarts:

```text
before: "worker-0" → (node-b, epoch 7, ActorID 12)
after:  "worker-0" → (node-b, epoch 7, ActorID 13)
```

The old ActorRef is dead. The PoC Router uses a **name target**: before each send it resolves the name in the registry snapshot and the message goes to the current ActorRef. That is name resolution, not a self-updating ActorRef. If the name is unbound during the restart window, the message is lost; if someone holds the old ActorRef, it remains dead even after the rebind.

## Layout

```text
proto/                      Protobuf contracts
cmd/pneumo/                 CLI: up and tree
cmd/protoc-gen-pneumo/      generator for typed handlers and clients
pkg/actor/                  Runtime, immutable numeric ActorRef, Target/name, unbounded Mailbox, Tell, Ask, Loop, Monitor/DOWN
pkg/supervisor/             actor supervisors: children, strategies, intensity, hierarchy, observable ViewStore
pkg/registry/               system actor resolving well-known names -> current ActorRef
pkg/transport/              Transport interface + QUIC implementation (server nodes and dial-only actor clients)
pkg/tower/                  TOML, node/application manager, Tower system actor, temporary CLI actor node
pkg/observability/          low-cardinality Prometheus metrics and event bus
examples/pipeline/          Source -> Router -> Workers -> Aggregator PoC + TOMLs
```

`protoc-gen-pneumo` reads unary services. A method returning `google.protobuf.Empty` generates `Tell` only; a method with its own response generates `Tell` and `Ask`. Generated code lives in `pkg/pb/*/*.pneumo.pb.go` and is checked in. To regenerate it you need `protoc` and `protoc-gen-go`:

```bash
make proto
```

## Running the PoC

Requirement: Go 1.27.5+ (the version declared in `go.mod`).

```bash
make build
```

### 1. Monolith, everything in memory

```bash
./bin/pneumo up -c examples/pipeline/pneumo.monolith.toml
```

All actors run on node `monolith`. `listen_addr` is omitted and defaults to `127.0.0.1:9000`. Source sends 120 `TaskEvent` messages; every 17th has `should_panic=true`. There are 7 panics and typically 113 completed results — messages sent exactly during the window in which a Worker name is being rebound may be lost. Aggregator logs a summary once per second:

```text
msg="aggregator summary" actor_name=aggregator ... received=113 completed=113
```

Stop with `Ctrl-C`; the root supervisor stops its children in reverse order, draining actors before shutdown.

### 2. Distributed across two terminals over QUIC

Terminal A (uses the default listen address `127.0.0.1:9000`):

```bash
./bin/pneumo up -c examples/pipeline/pneumo.node-a.toml
```

Terminal B (listens on `127.0.0.1:9002`):

```bash
./bin/pneumo up -c examples/pipeline/pneumo.node-b.toml
```

`Source`, `Router`, and `Aggregator` run on A; the three `Workers` run on B. The Router uses the same typed clients as in the monolith; to the Router, Workers are just actors. The path is selected by the actor's `node`:

- same node: `in_memory` fast path, no Protobuf serialization;
- another node: `quic`, with a Protobuf `Envelope` on one unidirectional stream per message.

Startup order of the terminals does not matter within `boot_timeout`. A depends on remote Worker names and B depends on the remote Aggregator name; `ActorRegister(running)` control messages feed the replicated name registry, and a dependent starts only after all its names resolve. Workers keep restarting through `rest_for_one`; when a Worker name is rebound, the registry points it to the new ActorID. Aggregator should again reach close to 113 completed results.

`peers` must be symmetric. To avoid simultaneous-dial races, only the node with the lexicographically smaller `node_id` initiates cluster dialing; the other accepts.

### 3. Live tree, events, and metrics

With the nodes running, in another terminal:

```bash
./bin/pneumo tree                               # default 127.0.0.1:9000 (node A / monolith)
./bin/pneumo tree --addr 127.0.0.1:9002         # node B
```

`--addr` is the node's normal actor-transport address, not a dedicated control endpoint. The CLI creates a temporary actor node, dials that address, resolves the well-known name `__tower` through the normal replicated name registry, and sends `GetTreeRequest` to the Tower actor with its own `ActorRef` as `reply_to`.

Typical node B output after the burst:

```text
node node-b
APP      SUPERVISOR  ACTOR     MAILBOX_ID  TYPE    STATE    EPOCH                DEPTH  RESTARTS
workers  workers     worker-0  13          worker  running  2367409114791023642  0      2
                     worker-1  14          worker  running  2367409114791023642  0      4
                     worker-2  16          worker  running  2367409114791023642  0      7
```

`APP` is the root supervisor ID (the application); `ACTOR` is the well-known name; `MAILBOX_ID` is the current incarnation's numeric ActorID. All actors on the same node share the node `EPOCH`; an actor restart changes only `MAILBOX_ID` and restarts. `GetTree` shows the local actors of the queried node; there is no cluster-wide aggregation in v0.

### Tower and CLI as actor messages

The Tower is a system actor separate from supervisors, with its own mailbox and loop, registered under the well-known name `__tower` in the node's ordinary name registry. It exposes no RPC service and makes no restart decisions:

- `GetTreeRequest` is an ordinary message whose `reply_to` is the requester's `ActorRef`. The Tower actor replies with `GetTreeResponse` via `Tell`.
- `WatchEventsRequest` is an ordinary message carrying the observer's `ActorRef`. The Tower stores that address in application state; each event (`ActorStarted`, `ActorDown`, `TransportMode`) is sent with `Tell` to the observer's mailbox.
- `UnwatchEventsRequest` removes the observer. Disconnecting the observer's node session also removes its watchers through a runtime peer-down hook.
- There is no subscription stream, opcode, bidirectional stream, dedicated control port, or runtime `subscribe` primitive. Observation is just the Tower actor's behavior when it processes a message.

The CLI does not open a UDP listener. It starts a dial-only QUIC actor node, connects to the host node's normal transport listener, and receives replies/events as ordinary envelopes in its local observer mailbox. The host accepts this ephemeral peer on its normal listener and routes responses back over the same QUIC connection. If the CLI goes away, its session closes and its watchers are removed.

## Configuration

Complete examples are in `examples/pipeline/*.toml`. Main fields:

```toml
node_id = "host-a"
# listen_addr defaults to 127.0.0.1:9000 when omitted
metrics_addr = "127.0.0.1:9101"  # Prometheus
drain_timeout = "5s"
boot_timeout = "20s"

[[peers]]
node_id = "node-b"
addr = "127.0.0.1:9002"

# Each root supervisor (empty parent) is an independent application.
[[supervisor]]
id = "pipeline"
strategy = "one_for_one"         # or rest_for_one | one_for_all
max_restarts = 50                # default: 5
window = "60s"                   # default: 30s

[[supervisor]]
id = "workers"
parent = "pipeline"
order = 20                       # ordering among children of the same supervisor
strategy = "rest_for_one"
max_restarts = 50
window = "60s"

[[actor]]
id = "aggregator"
type = "aggregator"
supervisor = "pipeline"
order = 10
instances = 1
node = "host-a"

[[actor]]
id = "worker"
type = "worker"
supervisor = "workers"
order = 10
depends_on = ["aggregator"]
instances = 3                    # names worker-0, worker-1, worker-2
node = "host-a"
```

- A node configuration may have one or more root supervisors; each root is an independent application with its own restart budget and lifecycle. There is no `tower_addr` and no per-application control port.
- Children of the same supervisor are ordered by `order`, then by name. Local dependencies must point to actors that start earlier in the same application; cross-application local dependencies are rejected. Remote dependencies are awaited by name in the registry.
- In a multi-node configuration, each file declares its own local supervisors/tree; a declaration whose `node` is not local is not started and only provides remote dependency names.
- `[actor.params]` is passed to the actor factory without interpretation by the Tower.
- The actor name `__tower` is reserved for the Tower system actor.

Supervision:

- `one_for_one` restarts only the failed child;
- `rest_for_one` restarts the failed child and later siblings of the same supervisor in start order; affected siblings are stopped in reverse order before restart;
- `one_for_all` stops and restarts every child of the supervisor;
- `max_restarts` counts recoveries within `window`; when exhausted, the supervisor terminates and failure escalates to its parent;
- when a supervisor shuts down, children stop in reverse order; actors enter `draining`, stop accepting new deliveries, consume the existing queue in FIFO order, and terminate. After `drain_timeout`, the remainder is discarded.

### TLS

Without TLS configuration, each node generates an in-memory self-signed certificate with `CN = node_id`. This development mode encrypts QUIC but does not authenticate identities. The node's normal transport listener also accepts an ephemeral actor-client node (such as the CLI) whose CN is not in `peers`.

For mTLS, configure files with CA-signed certificates, `CN = node_id`, and a DNS SAN equal to `node_id`:

```toml
[tls]
cert_file = "/path/node-a.crt"
key_file = "/path/node-a.key"
ca_file = "/path/ca.crt"
```

## Tests

```bash
make test
# equivalent to: go test -race ./...
```

Main coverage:

- unbounded FIFO mailbox, draining, Epoch drops, and `Tell` without a consumer;
- numeric monotonic ActorID, immutable ActorRef, name rebinding, and registry actor;
- `Monitor`/`DOWN`: single delivery, `Demonitor`, cleanup on observer death, and no propagation to a new ActorID;
- non-blocking `Tell` without confirmation; `Ask` with reply, timeout, and late reply;
- panic isolation, `one_for_one` / `rest_for_one` / `one_for_all`, and nested supervisors;
- child-supervisor budget exhaustion: it terminates, the parent receives `DOWN`, and the subtree restarts without affecting healthy siblings;
- multiple independent root applications in one host runtime: one root exhausting its budget does not affect the other;
- restart limit and sliding window, including an injected clock;
- `depends_on` boot order, `starting` state during `Init`, and reverse-order shutdown;
- real loopback QUIC with envelopes and control stream;
- low-cardinality metrics, Tower as a system actor, and CLI receiving `GetTreeResponse`/`TowerEvent` in its own mailbox over the normal actor transport;
- complete PoC in monolith mode and across two nodes using the same actor code.

## Out of scope for v0

Runtime backpressure, delivery guarantees, persistence of actor state, replay, cross-node shutdown coordination, actor scheduling/rebalancing, per-actor process/VM isolation, manual non-persistent application start via CLI, HTTP/ASGI, and external brokers.
