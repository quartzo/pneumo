# Pneumo v0

An isolated-actor runtime and control plane in Go. The goal is to externalize Erlang's actor model: fire-and-forget `Tell` with self-contained CBOR payloads, monitors, supervisors that are themselves actors with a TOML-declared hierarchy, a node-local name registry, and numeric mailboxes transported over **Redis Pub/Sub**.

There is no QUIC, no TLS certificate management, and no dedicated RPC/control port. Each machine normally has its own Redis realm and independent Tower/runtime; nodes in the same realm use its Redis, and messages between realms are published directly to the destination realm's Redis. Same-node deliveries use an in-memory fast path.

## Semantics

- **`Tell` is pure fire-and-forget.** It returns no error, status, ACK, or admission confirmation. It never waits for mailbox space, processing, Redis, or the network.
- **The mailbox is FIFO, dynamic, and unbounded.** There is no capacity, admission rejection, load shedding, or `ErrMailboxFull`. Memory grows while production outpaces consumption.
- **Each node process has one unbounded outbound publish queue and a single writer.** The writer waits on Redis; `Tell` only enqueues. Messages can be lost when there is no subscriber, Redis is unavailable, the actor is draining, or the target ActorID no longer exists. There is no retry or replay.
- **The core has only `Tell`.** There is no generic `Ask`/RPC layer and no reply metadata in the transport envelope. An actor protocol that needs a response defines its own reply mailbox/request fields in the message payload and sends the response as another ordinary `Tell` message.
- **Actors are behavior loops, not per-message callbacks.** A behavior calls `ActorContext.Next(ctx)` to get the next candidate (without removing it), inspects the payload with its own Go `switch`/convention, and calls `Consume(msg)` to remove it. If it calls `Next` again without consuming, the previous message remains in the mailbox as an implicit saved prefix; consuming resets the receive cursor so saved older messages are reconsidered before newer ones. `TryNext` is the non-blocking `after 0` variant; a context timeout resets the cursor and preserves the saved messages.
- **A crash belongs to the actor, not the process.** A panic in the behavior loop is recovered by the actor loop; the incarnation, its ActorID, and its mailbox are retired. The supervisor actor receives `DOWN` and decides whether to restart. The node instance identity does not change; the new actor receives a new numeric ActorID.

## Identity and addressing

```text
ActorRef = (realm, node_instance, actor_id)
```

- **`realm`**: `uint64` derived from the **advertised Redis identity** (`redis_identity`, canonical `host:port`, lower-case, explicit port) using SHA-256 truncated to 64 bits. Scheme, credentials, and DB number are connection details and do not change the realm. `redis_identity` defaults from `redis_url`; for the local `localhost/loopback:6379` endpoint it defaults to `<hostname>:6379` so different machines do not all hash to the same realm. `0` is reserved/invalid.
- **`node_instance`**: random non-zero `uint64` issued by the local Tower on every node launch. The node process cannot choose it; it is never reused by design, even if Redis is flushed.
- **`actor_id`**: monotonic local `uint64`, never reused during that node instance. ID `1` is reserved for the node-local registry; response mailboxes used by protocol-level request/reply are ordinary actor mailboxes.
- **Node alias**: operator-facing name (`node_id` in TOML, e.g. `node-a`). It is **not** part of the mailbox identity. Each node registers `alias -> node_instance` in a small Redis hash used for boot-time dependency resolution and CLI discovery.
- **Well-known actor names** (`worker-0`, `router`, `aggregator`, `__tower`) exist only in the node-local registry and never travel in envelopes.

Examples:

```text
realm=4f3c... node_instance=00ab... actor=7
```

### Local and remote delivery

1. `target.realm == local.realm && target.node == local.node_instance`: direct in-memory delivery to the local mailbox; Redis is not involved.
2. Same realm, different node instance: encode the payload as CBOR, prefix the target actor id (8 bytes big-endian) and publish on the target node's single Redis channel.
3. Different realm: the runtime looks up `realm -> redis://host:port` in its append-only realm route table and publishes directly on the destination Redis node channel. Configured peers and realm discovery populate routes; replies are ordinary messages routed the same way (the application protocol carries any reply mailbox address).

### Remote name resolution

Each node has exactly one local registry system actor (reserved ActorID `1`) with its own mailbox and loop. There is **no replicated registry and no remote cache**.

- Local names are bound by the runtime when an actor starts and unbound on crash/stop.
- To resolve a name on another node, a node maps the node alias to `(realm, node_instance)` through its local Redis directory or a configured peer's Redis directory, then sends `LookupNameRequest` directly to that node's registry actor and waits for `LookupNameResponse`.
- Boot dependencies and per-send remote name targets use this direct lookup. If the owner node is unreachable or the name is unbound, the lookup fails and the message is dropped.

When `worker-0` restarts:

```text
before: "worker-0" -> (realm, node-b-instance, ActorID 12)
after:  "worker-0" -> (realm, node-b-instance, ActorID 13)
```

The old ActorRef is dead. The PoC Router resolves the remote Worker name before sending; this is name resolution, not a self-updating ActorRef.

## Supervision hierarchy and monitors

```go
ref, ok := rt.Monitor(observerID, targetID)
rt.Demonitor(ref)
```

When the monitored incarnation is removed, the runtime delivers `MonitorDown{Ref, Target, Reason}` to the observer's mailbox. A monitor is one-way, fires once for that ActorID, and is removed automatically when the observer dies. In v0 both sides are local actors on the same node; supervisors use monitors to detect child death.

Every supervisor is an actor with its own mailbox and loop (`pkg/supervisor`). Each root supervisor (empty `parent`) is an independent application; one node runtime can run several roots:

```text
node runtime
├── application pipeline
│   └── pipeline (one_for_one root supervisor)
│       ├── aggregator
│       ├── workers (rest_for_one)
│       └── ingest (one_for_one)
└── application billing
    └── billing (root supervisor)
```

- A supervisor starts children in order, monitors each one, and receives `MonitorDown` in its mailbox.
- `one_for_one` restarts only the failed child; `rest_for_one` restarts the failed child and later siblings; `one_for_all` restarts every child.
- Each supervisor has its own `max_restarts`/`window`. Exhaustion terminates the supervisor, stops/removes its children, and sends `DOWN` to its parent supervisor, which applies its own strategy/budget.
- Root exhaustion affects that application; the node process observes the unexpected root termination, exits non-zero, and the local Tower applies the node restart policy (with a fresh process and `node_instance_id`).
- Local `depends_on` cannot cross root applications. Remote dependencies are awaited by node alias + actor name lookup.
- Inside the node process, the node manager (`pkg/tower`) starts/stops application roots; the node-local Tower actor (`__tower`) only serves control/observability. The realm Tower daemon supervises the node executable process.

## Transport: Redis Pub/Sub

```text
Redis channel = pneumo:<realm-hex>:<node-instance-hex>
message       = [actor_id: 8 bytes big-endian uint64][payload: one CBOR item]
```

- The node channel identifies the destination node; the 8-byte binary prefix identifies the destination actor mailbox inside that node. There is **no CBOR envelope**, no `type`/`msg_type` field, no sender, and no RPC metadata on the wire.
- The payload is an open CBOR value (usually a map) and is self-contained: any language can decode it without a schema or `.proto` file. Message meaning/type is a convention of the target actor/protocol (field shapes, an `op` key, or separate actors/mailboxes).
- Local intra-node delivery is a direct in-memory fast path with native payloads and **zero serialization**; CBOR framing is only used at the remote Redis boundary.
- Each node has one Redis Pub/Sub channel and one subscriber connection; there are no per-actor channels or `SUBSCRIBE`/`UNSUBSCRIBE` operations per mailbox. The realm system namespace (`node-instance = 0`) has its own channel on the Tower host.
- `Send(realm, node, actor, payload)` selects the route/channel from the target node address and enqueues into the node's single unbounded outbound FIFO queue. One writer goroutine publishes sequentially; there are no per-actor-pair queues or writers.
- A node keeps an append-only `realm -> remoteRoute{redis_url, client}` table; publishing to another realm uses that realm's Redis client and channel. Received frames are decoded once and dispatched to the target actor's FIFO mailbox as CBOR bytes; the actor behavior decodes/converts according to its convention (`wire.DecodePayload` in Go or direct CBOR decoding in other languages).
- Users/protocols that need replies carry reply mailbox addresses inside their own CBOR payload (for example `pkg/towerapi.TowerRequest`, the per-operation `pkg/nodecontrol` payloads, `pkg/registryapi.LookupNameRequest`). Replies are ordinary `Tell` messages.
- Redis Pub/Sub is at-most-once: messages published while no subscriber exists are lost; Redis restart/reconnect or output-buffer limits can drop messages. There is no persistence or replay.
- Redis connection handling, memory, CPU, and the publish client are shared by the node.

## Realm discovery

Every realm host registers a realm-level `DirectoryActor` at the reserved system mailbox:

```text
(realm, 0, SystemDirectoryActorID=3)
```

It is also registered under the local name `__directory`. Node instance `0` is a reserved realm-system namespace and does not collide with random node instances. Discovery messages are ordinary actor messages (`DirectoryState`) delivered to this mailbox; there is no special Redis channel or transport subscription.

- `DirectoryState` contains the complete set of known `{realm, redis_url}` records (no deltas).
- Each URL is canonicalized and its realm hash recomputed; mismatches are rejected.
- An actor can register multiple well-known names for the same mailbox (`Runtime.BindName` / `UnbindName`); removing the actor unbinds all of them.
- `discovery_seeds` lists bootstrap Redis URLs. On startup, when a new record is learned, and periodically, the directory actor publishes its complete state to known peers.
- Peers that have not been heard from are retried (fast retry until first contact, then daily). After 7 days without any sign of life a peer is marked dormant; the identity mapping is never removed and is revived by any incoming directory message.
- A receiving peer interns URLs into its append-only route table and, if it learned something new, sends its full state to all known peers. Without new records it does not republish, which stops gossip loops without version numbers.

## Layout

```text
cmd/pneumo/                     CLI: tower, node policy/status, up (ad-hoc request), tree
pkg/actor/                      Runtime, numeric ActorRef, Target/name, Mailbox, Tell, Loop, Monitor/DOWN
pkg/wire/                       Binary actor frame + CBOR payload codec helpers
pkg/supervisor/                 actor supervisors, strategies, hierarchy, observable ViewStore
pkg/registry/                   node-local registry system actor
pkg/registryapi/                CBOR registry message convention
pkg/transport/                  Transport interface + Redis Pub/Sub implementation
pkg/tower/                      TOML, node runtime manager, Tower actor, realm daemon/process supervisor, CLI client
pkg/towerapi/                   CBOR Tower actor message convention
pkg/nodecontrol/                CBOR node-control message convention
pkg/observability/              low-cardinality Prometheus metrics and event bus
examples/pipeline/              Source -> Router -> Workers -> Aggregator PoC + TOMLs
examples/pipeline/cmd/node/     pipeline-node executable (registers example factories)
```

## Tower host: launch authority

A realm Tower runs as a daemon (`pneumo tower -c host.toml`). It is the only component allowed to launch nodes, and it launches each node as a separate OS process:

- allocates a fresh random `node_instance_id` for each launch (the node process receives it but cannot choose it);
- enforces that the node config belongs to the Tower realm and passes the host Redis endpoint/identity to the child;
- launches the node executable with `os/exec`, setting the process `work_dir`, environment, arguments, credentials (`user`/`group`), and a materialized config path;
- waits until the new process registers its `node_instance_id` under the node alias in the realm Redis directory;
- stops nodes with `SIGTERM` to the process group, falling back to `SIGKILL` after the drain timeout;
- runs the reserved realm system actors at `(realm, 0, SystemDirectoryActorID=3)` and `(realm, 0, SystemTowerControllerActorID=4)`;
- owns the persistent boot policy (`[[node]] config=... auto_start=...`) including restart policy and exponential backoff;
- supervises node processes: process exit (including an application root supervisor terminating), kill, or failed boot start is treated as a node failure and restarted with a new `node_instance_id` according to policy;
- accepts the CBOR node-control operations (`start`, `stop`, `enable`, `disable`, `list`) at the reserved controller mailbox.

### Node executable contract

A node TOML names the executable (`executable`, plus optional `args`). The executable can be any language/program that speaks the Pneumo actor wire protocol. The Tower passes the Tower-issued identity and realm endpoint through environment variables:

```text
PNEUMO_NODE_CONFIG     path to the materialized node TOML
PNEUMO_NODE_ID         node alias (must match config node_id)
PNEUMO_NODE_INSTANCE   Tower-issued node_instance_id
PNEUMO_REALM           realm id (decimal check)
PNEUMO_REDIS_URL       realm Redis URL
PNEUMO_REDIS_IDENTITY  realm advertised Redis identity
```

The Go runtime helper `tower.RunNode` (used by `examples/pipeline/cmd/node`) parses the config, connects to Redis, starts the actor runtime/registry/metrics/supervisor tree, and exits non-zero if an application root terminates. A node executable registers its own factories; the Tower binary does not embed them. Changing node code means replacing the executable and restarting that node, not restarting the Tower.

### Per-node user and group

When a node config sets `user` (and optionally `group`), the Tower launches the child process with dropped Unix credentials:

```toml
user = "nodea"    # username or numeric uid
group = "nodea"   # group name or numeric gid; defaults to user's primary group
```

- The Tower must be running as root (`euid 0`); otherwise launch is rejected. The Tower process itself keeps its privileges to supervise children.
- The child's supplementary groups are cleared, and it runs with the configured real/effective UID/GID.
- The materialized node config file is chowned to the target user/group with mode `0600` so the child can read it.
- The node's `work_dir` and executable must be accessible by the target user; privileged metrics ports (<1024) cannot be bound after dropping.
- The same `user`/`group` overrides are available in ad-hoc requests (`--user`, `--group`), persistent policy (`pneumo node enable --user --group`), host `[[node]]`, and the CBOR node-control messages.

### Node commands (systemd-like)

```bash
./bin/pneumo node enable  -c node-b.toml --now   # define/enable persistent auto-start and start now
./bin/pneumo node enable  --node node-b          # enable an already stored node definition
./bin/pneumo node enable  --node node-b --restart on_failure --max-restarts 5 \
  --window 60s --backoff 1s --max-backoff 60s    # configure restart policy
./bin/pneumo node enable  --node node-b --workdir /srv/node-b --env MODE=prod --env DEBUG=0 \
  --user nodeb --group nodeb
./bin/pneumo node disable --node node-b --now    # disable persistent auto-start and stop now
./bin/pneumo node start   --node node-b          # start a configured node without changing policy
./bin/pneumo node stop    --node node-b          # stop a running node without changing policy
./bin/pneumo node status                         # state, policy, failures, next backoff and instance
```

`node status` shows `running`, `backoff` (with `NEXT`), `crash_loop`, `failed` or `stopped`, plus restart policy, consecutive failures and completed automatic restarts.

### Node restart policy and backoff

```toml
[[node]]
config = "pneumo.node-b.toml"
auto_start = true
restart = "on_failure"    # never | on_failure | always (default on_failure)
max_restarts = 5          # max consecutive automatic restarts before crash_loop
window = "60s"            # stable running time that resets the failure counter
backoff = "1s"            # first retry delay
max_backoff = "60s"       # exponential backoff cap
```

- A node unit fails when its process exits non-zero/is killed, when any application root supervisor terminates (for example after its actor restart intensity is exhausted), or when its automatic boot attempt fails. `on_failure` restarts failures; `always` also restarts an unexpected clean exit; `never` does not restart. Explicit stop always cancels restarts.
- Retries use exponential backoff: `backoff * 2^(failures-1)`, capped at `max_backoff`.
- Once failures exceed `max_restarts`, the node enters `crash_loop` and stops retrying until a manual `node start` (which resets the failure counter) or policy change.
- After the node runs without failure for `window`, the consecutive failure counter resets.
- Every relaunch spawns a fresh process with a fresh `node_instance_id`; the old process is terminated and its node alias removed before retry.
- Explicit `node stop` or `node disable --now` cancels a pending backoff restart; `disable` alone only changes boot enablement. Ad-hoc `pneumo up` nodes have no stored policy and therefore do not restart automatically.

`node` commands accept `--redis` and `--redis-identity` (default `redis://127.0.0.1:6379` derived identity). `enable`/`disable` write a `<host.toml>.policy.json` sidecar (override with `policy_file = "..."`), atomically, so enabled state, restart policy and dynamically added node definitions survive Tower restarts. Static `[[node]]` entries in the host TOML remain the authoritative unit definition; the sidecar persists enable/disable and restart-policy overrides.

Ad-hoc CLI:

```bash
./bin/pneumo up -c node.toml          # asks the realm Tower to start ephemerally; waits for Ctrl-C, then asks it to stop
./bin/pneumo up -c node.toml --workdir /srv/node --env MODE=ad-hoc --env TRACE=1 --user nodea --group nodea
```

`--workdir`, `--user`, `--group`, and repeatable `--env KEY=VALUE` are per-launch overrides over the node TOML for ad-hoc requests; on `node enable` they are persisted as policy overrides across restarts. Request/policy overrides win over node TOML values; env maps are merged key by key over the inherited daemon environment.

`pneumo up` does not execute the node itself. If the realm Tower is not running, it fails. Directory/registry state and all node names are written only after the Tower authorizes and launches the executable. Ad-hoc `up` does not alter persistent policy.

### Management from actors

The controller is an ordinary realm system actor mailbox, so application actors can manage nodes using the same protocol messages the CLI uses. Each operation has its own CBOR payload shape with an `op` convention field; requests that expect a response carry a reply mailbox address as a compact CBOR array `[realm, node, actor]`:

```go
reply := &wire.Address{Realm: rt.Realm(), Node: rt.NodeInstance(), Actor: uint64(myMailboxID)}
req := nodecontrol.NewDisableNode("node-b", true, reply)
actor.Tell(rt.Target(actor.SystemControllerRef(rt.Realm())), req)
// response (*nodecontrol.PolicyResponse) arrives in myMailboxID as a normal Tell.
```

On the wire the request is a map like `{"op":"disable","node_id":"node-b","stop_now":true,"reply_to":[realm,node,actor]}`. The controller decodes the `op` convention and then the operation-specific fields. Request/reply metadata lives in that protocol, not in the transport wire format. Access control is currently all-or-nothing within the realm.

## Running the PoC

Requirements: Go 1.27.5+ and Redis reachable at `redis://127.0.0.1:6379` (or configured `redis_url`).

```bash
make build
```

Start Redis if needed, for example:

```bash
redis-server --port 6379
```

### 1. Monolith, one node process

Start the realm Tower (policy with no auto-start nodes):

```bash
./bin/pneumo tower -c examples/pipeline/tower.monolith.toml
```

In another terminal, send an ad-hoc start request and keep it attached until `Ctrl-C`:

```bash
./bin/pneumo up -c examples/pipeline/pneumo.monolith.toml
```

`make build` builds both `bin/pneumo` and `bin/pipeline-node`. The Tower allocates `node_instance_id`, launches `bin/pipeline-node` as a separate OS process, and stops that process when `pneumo up` receives `Ctrl-C`. All actors run inside the node process and same-node application traffic uses the in-memory fast path. Source sends 120 tasks, every 17th with `should_panic=true`: 7 panics and typically 113 completed results. Run commands from the repository root so the relative `executable = "./bin/pipeline-node"` resolves against the Tower cwd.

### 2. Distributed cold start across two realms via Tower policy

Start one Redis per machine/realm:

```bash
redis-server --port 6379 --save '' --appendonly no --daemonize yes
redis-server --port 6380 --save '' --appendonly no --daemonize yes
```

Terminal A (realm A, auto-starts `pneumo.node-a.toml`):

```bash
./bin/pneumo tower -c examples/pipeline/tower.node-a.toml
```

Terminal B (realm B, auto-starts `pneumo.node-b.toml`):

```bash
./bin/pneumo tower -c examples/pipeline/tower.node-b.toml
```

Each Tower loads its persistent `[[node]]` policy, allocates the node instance, and launches its node executable process. The host configs also declare each other under `discovery_seeds`. There is no shared Redis: A uses `6379`, B uses `6380`; cross-realm envelopes are published directly on the destination Redis using configured peers and verified route hints.

### 3. Live tree and metrics

```bash
./bin/pneumo tree                                            # nodes in the local realm (6379)
./bin/pneumo tree --node node-a                              # one node in the local realm
./bin/pneumo tree --redis redis://127.0.0.1:6380 --node node-b
```

Example discovery seed in a node TOML:

```toml
discovery_seeds = ["redis://127.0.0.1:6380"]
```

The CLI is itself a temporary actor node in the realm. It resolves the node alias through the Redis node directory, looks up `__tower` in that node's local registry, and sends CBOR `TowerRequest` payloads (`op = get_tree/watch/unwatch`) as ordinary actor messages. `GetTreeResponse` and `TowerEvent` CBOR payloads arrive in its observer mailbox.

```text
node node-b
APP      SUPERVISOR  ACTOR     MAILBOX_ID  TYPE    STATE    NODE_INSTANCE     DEPTH  RESTARTS
workers  workers     worker-0  13          worker  running  a91f0c2d4e5b6789  0      2
```

Metrics:

```bash
curl -s http://127.0.0.1:9101/metrics | grep '^pneumo_'   # node A
curl -s http://127.0.0.1:9102/metrics | grep '^pneumo_'   # node B
```

- `pneumo_mailbox_depth{node_id,actor_type}` (Gauge)
- `pneumo_messages_processed_total{node_id,actor_type}` (Counter)
- `pneumo_message_processing_seconds{node_id,actor_type}` (Histogram)
- `pneumo_actor_restarts_total{node_id,actor_type,reason}` (Counter; `panic`, `init`, `rest_for_one`, `one_for_all`)
- `pneumo_transport_messages_sent_total{node_id,mode}` (Counter; `in_memory` or `redis`)

`node_id` in metrics is the operator-facing node alias. Actor IDs, node instances, and realms are never metric labels.

## Configuration

Examples are in `examples/pipeline/*.toml`:

```toml
node_id = "host-a"               # operator-facing alias, not part of ActorRef
executable = "./bin/pipeline-node" # node process executable (absolute, relative to Tower cwd, or PATH)
# args = ["--flag", "value"]       # optional executable arguments
# redis_url defaults to redis://127.0.0.1:6379
# redis_identity defaults from redis_url (loopback:6379 -> <hostname>:6379)
# redis_identity = "host-a.internal:6379"
metrics_addr = "127.0.0.1:9101"
drain_timeout = "5s"
boot_timeout = "20s"
# work_dir = "/srv/pneumo/node-a"   # real process cwd; must exist; relative resolves against Tower cwd
# user = "nodea"                    # run node process as this user/group (Tower must be root)
# group = "nodea"                   # optional; defaults to user's primary group
# [env]                             # node-specific environment overrides
# MODE = "prod"
# TRACE = "1"

[[supervisor]]
id = "pipeline"
strategy = "one_for_one"          # or rest_for_one | one_for_all
max_restarts = 50
window = "60s"

[[supervisor]]
id = "workers"
parent = "pipeline"
order = 20
strategy = "rest_for_one"
max_restarts = 50
window = "60s"

[[actor]]
id = "aggregator"
type = "aggregator"
supervisor = "pipeline"
order = 10
node = "host-a"

[[actor]]
id = "worker"
type = "worker"
supervisor = "workers"
order = 10
depends_on = ["aggregator"]
instances = 3                     # names worker-0, worker-1, worker-2
node = "host-a"
```

- Each root supervisor (empty `parent`) is an independent application. A node may host several roots.
- Children of the same supervisor are ordered by `order`, then name. Local dependencies must start earlier in the same application; cross-application local dependencies are rejected.
- Across machines/realms, add `[[peers]]` with `node_id` and the peer's reachable `redis_url`; each file declares local actors and remote declarations used as dependency aliases. `node` values refer to the `node_id` alias of the owning runtime.
- Route hints on cross-realm envelopes carry only foreign realm URLs; the receiver recomputes the hash, rejects mismatches, and interns valid routes into its append-only table.
- `[actor.params]` is passed to the actor factory without interpretation.
- `work_dir` and `[env]` configure the node process itself (`cmd.Dir` and `cmd.Env`); actor factories see the effective values in `actor.BuildContext.WorkDir` (absolute, validated directory) and `actor.BuildContext.Env` (environment snapshot including Tower-injected `PNEUMO_*` variables).
- Ad-hoc requests and persistent policy can override `work_dir`/`env`/`user`/`group` (`pneumo up --workdir --env --user --group`, `pneumo node enable ...`, or host `[[node]]` fields).
- The actor name `__tower` is reserved for the Tower system actor.

### Tower host config

```toml
redis_url = "redis://127.0.0.1:6380"
# redis_identity defaults from redis_url; loopback:6379 -> <hostname>:6379
discovery_seeds = ["redis://127.0.0.1:6379"]

[[node]]
config = "pneumo.node-b.toml"   # path relative to this host TOML
auto_start = true               # false = only ad-hoc start requests
restart = "on_failure"          # never | on_failure | always
max_restarts = 5
window = "60s"
backoff = "1s"
max_backoff = "60s"
work_dir = "/srv/pneumo/node-b" # optional override over node TOML
env = { MODE = "prod", DEBUG = "0" }  # optional env overrides over node TOML (inline table)
user = "nodeb"                  # optional process user/group overrides
group = "nodeb"
```

The host endpoint (`redis_url`/`redis_identity`) always wins: a node config cannot point its runtime at another Redis or choose another advertised realm identity.

## Tests

```bash
make test
# equivalent to: go test -race ./...
```

Coverage includes: unbounded FIFO mailbox with implicit-save receive cursor, Next/Consume and TryNext after-0, timeout cursor reset, numeric ActorRef, multiple names per actor, Monitor/DOWN, panic isolation, supervisor strategies and escalation, multiple independent root applications, Redis Pub/Sub delivery over one node channel and single outbound queue, realm identity/hash canonicalization, node alias directory, cross-realm routing, remote registry lookup with protocol-level reply mailbox, full-state DirectoryActor discovery, Tower-authoritative executable node launch/stop, real OS process supervision and exit detection, node restart/death with new process and `node_instance_id`, exponential backoff and stability-window reset, crash_loop limit, stop canceling pending restarts, persistent enable/disable/restart and workdir/env/user policy across Tower restarts, ad-hoc overrides, credential resolution/root-required check, actor-initiated management via protocol reply targets, duplicate-launch rejection, Tower control messages, and the distributed PoC using two independent miniredis realms.

## Out of scope for v0

Per-actor access control for management, distributed/replicated registry, runtime backpressure, delivery guarantees, persistence/replay, cross-node actor supervision/shutdown, hot code upgrade, HTTP/ASGI, and external brokers other than Redis.
