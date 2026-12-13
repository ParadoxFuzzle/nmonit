# Architecture

**Status:** pre-alpha. This document describes the code that exists today, not the target system.

For capabilities that are defined in protobuf or discussed as future work, see [docs/ROADMAP.md](docs/ROADMAP.md). The rule for this document is simple: if a component is not wired into the running binaries, it does not belong here.

## Runtime topology

```
CLI / Prometheus
      │  REST (HTTP or HTTPS)
      ▼
┌─────────────────────────────────────────────┐
│ Go control plane                             │
│  - net/http REST API                         │
│  - gRPC AgentService (agents + clients)      │
│  - in-memory node registry                   │
│  - resource pool: capacity, leases, scheduler│
│  - Prometheus collectors                     │
│  - TLS certificate reloader                  │
└──────▲─────────────────────────┬────────────┘
       │ gRPC Register+Heartbeat │ gRPC NodeService
       │                         │ (run task, alloc RAM/VRAM)
  ┌────┴───────┐          ┌──────▼──────┐        ┌─────────────┐
  │ Rust agent │          │ Rust agent  │        │ Rust agent  │
  │ CPU/RAM/GPU│          │ CPU/RAM/GPU │        │ CPU/RAM/GPU │
  └────────────┘          └─────────────┘        └─────────────┘
```

Each agent maintains one bidirectional `Heartbeat` stream to the control plane
for state, and listens on a `NodeService` address so the control plane can come
back and *use* the machine. There is one control-plane process; it is not
clustered or replicated.

## Control plane

Language: Go. Entry point: `control-plane/cmd/control-plane/main.go`.

### Startup

- Parses flags for gRPC/HTTP addresses, logging, TLS, auth, and certificate reload.
- Creates an in-memory `registry.NodeRegistry`.
- Starts stale-node cleanup in a goroutine (30-second interval).
- Serves gRPC on `--grpc-addr` (default `:9000`).
- Serves REST on `--http-addr` (default `:8080`).
- With TLS configured, both listeners use the same certificate; gRPC uses TLS 1.3. REST uses TLS 1.3 but does not enforce client certificates.
- `SIGINT`/`SIGTERM` trigger bounded gRPC shutdown and HTTP shutdown; `SIGHUP` forces a certificate reload.

`--bootstrap` currently only affects the generated cluster ID. It does not initialize consensus, persistence, or a multi-node control plane.

### Resource pool

Package: `control-plane/internal/pool`.

The pool turns the registry into a cluster:

- **Capacity** (`Pool.Capacity`) combines each node's static inventory with its
  latest heartbeat (free cores, available RAM, free VRAM per device) and the
  leases this control plane holds.
- **Placement** (`Pool.Candidates`) filters nodes by the requested CPU/RAM/VRAM,
  skips nodes that did not advertise a `NodeService` address, and orders the
  rest by free capacity.
- **Allocations** (`AllocateRAM`, `AllocateVRAM`) ask candidate nodes in order;
  the agent is the authority that refuses an allocation it cannot back, so an
  overbooked node is skipped rather than failing the request.
- **Tasks** (`SubmitTask`) place work by requirements and start it on the node.

Leases are kept in memory. They are not lost silently: agents hold the real
memory, and a control-plane restart leaves their pages in use (visible in the
next heartbeat's utilization) until they are freed or the agent exits.

### Node registry

Package: `control-plane/internal/registry`.

The registry is entirely in memory. It stores:

- Node identity, hostname, and address.
- CPU, memory, GPU, storage, and network inventory reported at registration.
- The latest utilization snapshot from heartbeats.
- Last heartbeat time and the active stream/connection ID.
- Per-node task state used by the current registry model.

Heartbeats update utilization and the last-seen timestamp. A background cleanup removes nodes that have not heartbeat within the stale threshold. Registry contents are lost on control-plane restart; agents re-register when they reconnect.

### gRPC AgentService

Package: `control-plane/internal/agent`.

`Register` and `Heartbeat` are the functional RPCs:

- `Register` validates and stores the node inventory and returns cluster metadata and heartbeat settings.
- `Heartbeat` is a bidirectional stream. The agent sends periodic updates; the server sends pending-task and cancellation instructions.

`ExecuteTask`, `GetTaskStatus`, `TaskOutput`, `CancelTask`, `AllocateMemory`, `AllocateGPUMemory`, `ReadMemory`, `WriteMemory`, `FreeMemory`, and `FreeGPUMemory` are cluster-facing entry points. Each one schedules onto a node through `internal/pool` and proxies the call to that node's `NodeService`; an accepted task is running on a real machine, and an accepted allocation is holding real memory. They are not acknowledgements.

The reverse direction is `NodeService` (see [Node service](#node-service)), which every agent serves and the control plane dials.

Authentication is a shared `--agent-token` sent as a bearer token. If no token is configured, agent auth is disabled. Input validation lives in `internal/validator`; rejected requests are logged.

The other protobuf services (`JobService`, `MemoryService`, `StorageService`, `ControlService`) are defined in `proto/` but are not registered on the gRPC server.

### REST API

Package: `control-plane/internal/restapi`.

Routes currently served:

| Route | Auth | Purpose |
|---|---|---|
| `GET /health` | None | Liveness response |
| `GET /api/v1/nodes` | API key if configured | Registered-node snapshot with live utilization |
| `GET /metrics` | API key if configured | Prometheus metrics |

The API key can be supplied through `X-API-Key` or `Authorization: Bearer`. A legacy `api_key` query parameter is also accepted. Comparison is constant-time. When no API key is configured, these routes are open.

Responses include security headers; HSTS is added when TLS is enabled. See [docs/API.md](docs/API.md) for schemas.

### Metrics

Package: `control-plane/internal/metrics`.

Prometheus metrics cover node counts, registrations, heartbeat activity, stale removals, gRPC request counts/latency/streams, and TLS certificate loads. gRPC method names are validated against known methods before being used as labels.

The development Compose stack scrapes `/metrics` without auth. The production overlay sends the API key via a Docker secret and verifies the control-plane certificate against the configured CA.

### TLS reload

Package: `control-plane/internal/tlsreload`.

The reloader loads the configured certificate, key, and optional CA. It polls file modification times at `--tls-reload-interval` and also reloads on `SIGHUP`. A failed reload keeps the previous certificate serving.

## Agent

Language: Rust (tokio). Entry point: `agent/src/main.rs`.

Responsibilities:

- Discover CPU, memory, GPU, storage, and network inventory at startup (`resources.rs`, `gpu.rs`).
- Register with the control plane, advertising the `NodeService` address (`--listen-addr`/`--advertise-addr`).
- Open a heartbeat stream and send utilization plus live task state every server-provided interval.
- Collect CPU/memory usage and NVIDIA GPU utilization through NVML, falling back to the CUDA driver where NVML has no values (unified-memory Jetsons report `memory.total = [N/A]`).
- Serve `NodeService`: execute tasks, reserve/release RAM and VRAM, read/write both.
- Reconnect with exponential backoff after stream or connection failures.
- Shut down cleanly on `SIGINT` or `SIGTERM`, including while connecting or sleeping in backoff.

### Node service

Module: `agent/src/node_service.rs`, with `exec.rs`, `pool.rs`, and `vram.rs`.

| Concern | Implementation |
|---|---|
| CPU | `exec.rs` spawns the requested command as a child process, captures stdout/stderr (1 MiB per stream, then truncates), records the exit code, and kills the process on cancellation. Tasks see only their reserved GPUs via `CUDA_VISIBLE_DEVICES`. |
| RAM | `pool.rs` allocates anonymous `mmap` regions and writes them to fault in every page, so the allocation is backed by physical memory before it is acknowledged. `write`/`read` copy into and out of the mapping. The agent enforces `--pool-max-ram` (default: half of installed RAM). |
| VRAM | `vram.rs` loads `libcuda.so` at runtime and uses the driver API (`cuMemAlloc_v2`, `cuMemcpyHtoD_v2`, …) against each device's primary context. No build-time CUDA dependency: without a driver, VRAM pooling is disabled with a clear error. |

Tasks run as **native processes**. `container_image` is accepted but ignored, and that is logged; there is no container runtime in this build. Child processes of a task are not in a process group, so cancellation kills the direct child only.

### Task limits (cgroups)

Module: `agent/src/limits.rs`, wired in from `exec.rs`.

A task that requests CPU or RAM is placed in its own cgroup v2 directory under
`--cgroup-root` (default `/sys/fs/cgroup/nmonit`) before it runs:

| File | Value |
|---|---|
| `cpu.max` | `<cpu_cores × 100ms> 100ms` |
| `memory.max` | the scheduled `memory_bytes` |
| `memory.swap.max` | `0`, so the budget cannot be exceeded through swap |

The agent enables the `cpu` and `memory` controllers on its own root
(`cgroup.subtree_control`) so task cgroups get those files, moves the child into
its cgroup with `cgroup.procs`, and removes the cgroup after the process exits.
`TaskStatus.limits_enforced` reports whether this really happened.

Creating cgroups needs a delegated subtree. The shipped systemd unit sets
`Delegate=yes`, which hands the unit's cgroup to the agent. Without delegation
(a plain unprivileged process) the writes fail, the task still runs, and the
agent logs a warning naming the cause — unless `--require-limits` is set, in
which case the task is refused instead of running unthrottled.

`NodeService` authenticates with a **per-node credential** issued at
registration (`RegisterResponse.node_token`), sent as a bearer token; the shared
`--agent-token` is only a fallback for nodes the control plane has no token for.

Credentials carry a lifetime (`--node-token-ttl`, default 24 h, `0` = never)
and can be revoked one node at a time (`POST /api/v1/nodes/{id}/revoke`, or
`compute revoke <node-id>`). Both work the same way: the control plane stops
presenting the credential and detaches the node's heartbeat stream, so the
agent's existing reconnect loop re-registers and installs a fresh credential in
place — no agent restart, no manual step. Calls that target a node whose
credential is unusable fail with `401`/`Unauthenticated` instead of retrying
unauthenticated.

The listener is plaintext unless `--listen-tls-cert`/`--listen-tls-key` are set,
and requires a client certificate when `--listen-tls-client-ca` is also set. The
control plane verifies nodes with `--node-ca-cert` and can present its own
certificate with `--node-client-cert`/`--node-client-key`. See
[docs/API.md](docs/API.md) for the flags and the failure modes.

The agent does not register RDMA memory, run containers, replicate allocations, or discover peers via mDNS. Those modules do not exist.

TLS is optional. Supplying all three of `--tls-ca-cert`, `--tls-cert`, and `--tls-key` enables mTLS and requires an `https://` control-plane URL. Supplying only part of that set is a startup error.

## Data flow

### Registration

1. Agent detects hardware and node ID.
2. Agent calls `AgentService.Register` with its inventory and bearer token.
3. Control plane validates the request and inserts the node into the in-memory registry.
4. Control plane returns cluster metadata and heartbeat settings.

### Heartbeats and utilization

1. Agent opens the `Heartbeat` stream.
2. Agent sends a heartbeat on each interval with a sequence number and a utilization snapshot.
3. Control plane verifies the node and connection ID, updates the registry, and updates Prometheus state.
4. REST and CLI readers see the latest inventory and utilization immediately.
5. If the stream fails, the agent reconnects with backoff; if the control plane sees no heartbeat for the stale threshold, it removes the node.

### Pooling

1. `compute run -- ...` (or any AgentService client) calls `ExecuteTask` on the control plane.
2. `internal/pool` computes candidate nodes from the registry and the latest heartbeats, and orders them by free capacity.
3. The control plane dials the chosen node's `NodeService` and starts the task there.
4. The agent runs it, captures output, and reports state in its next heartbeat; `GetTaskStatus`/`TaskOutput` read the live state directly.
5. Memory leases follow the same path: `AllocateMemory` reserves pages on a node, `WriteMemory`/`ReadMemory` move bytes to and from that machine, and `FreeMemory` returns the pages to its OS.
6. The node gives the task its own cgroup with the requested CPU and RAM before it starts, so what was scheduled is what it gets; `limits_enforced` in the task status records whether that succeeded.

### Shutdown

- Control plane: stop accepting new work, bound gRPC graceful shutdown to five seconds, then force-stop and shut down HTTP. Node-side leases survive a control-plane restart.
- Agent: the shared SIGINT/SIGTERM future is polled during connect, stream handling, and reconnect backoff, so shutdown is not limited to an active stream.

## Deployment

- `docker-compose.yml` is the development stack. All services use the `dev` profile and run without auth or TLS.
- `docker-compose.prod.yml` is an overlay. It requires secrets from `.env`, enables TLS, API-key and agent-token auth, and HTTPS metrics scraping, and removes the default Grafana credentials.
- Dockerfiles live in `deploy/docker/`.
- systemd units live in `deploy/systemd/`.
- Prometheus development config: `deploy/prometheus/prometheus.yml`.
- Prometheus production config: `deploy/prometheus/prometheus.prod.yml`.
- Grafana dashboards and datasources: `deploy/grafana/`.

## Design constraints today

1. **Single control-plane process.** No consensus, replication, or failover.
2. **Ephemeral state.** The registry lives in memory and is rebuilt from agent registrations.
3. **Native execution and direct-to-node pooling.** Tasks run as native processes (no containers), memory is lent per allocation (no RDMA, no replication, no migration), and each control-plane→agent call is one gRPC round trip.
4. **Authentication is shared-secret based.** There is no user account system, RBAC, or certificate-based REST identity.
5. **Linux-first.** Hardware discovery depends on Linux interfaces and optional NVIDIA NVML.

## Directory map

```
nmonit/
├── agent/                 Rust agent (heartbeats + NodeService)
├── cli/                   Go compute CLI
├── control-plane/         Go control plane (registry, pool, REST, gRPC)
├── proto/                 Protobuf contracts
├── deploy/                Docker, Compose, Prometheus, Grafana, systemd
├── docs/                  API, development, roadmap
├── scripts/               Cert generation and repository checks
├── docker-compose.yml     Development stack
└── docker-compose.prod.yml Production overlay
```
