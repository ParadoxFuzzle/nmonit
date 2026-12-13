# API Reference

The control plane exposes a REST API for inventory, pooled capacity,
cross-node memory and cluster tasks, plus two gRPC services: `AgentService`
(agents and clients call the control plane) and `NodeService` (the control
plane calls each agent to use that machine). There are no storage or dataset
endpoints yet.

## Base URL

Development: `http://localhost:8080`

Production: `https://localhost:8080` with the deployed certificate.

## Authentication

`/health` is unauthenticated.

`/api/v1/nodes` and `/metrics` require the configured `--api-key`. Supply it as either:

```http
X-API-Key: <key>
```

or:

```http
Authorization: Bearer <key>
```

If the control plane was started without `--api-key`, these routes are open. The legacy `api_key` query parameter is still accepted but should not be used for new integrations.

## GET /health

Liveness probe. Always returns HTTP 200 when the process is serving.

```bash
curl http://localhost:8080/health
```

```json
{"status":"ok"}
```

## GET /api/v1/nodes

Returns the current in-memory node registry.

```bash
curl -H "X-API-Key: dev-key" http://localhost:8080/api/v1/nodes
```

```json
[
  {
    "node_id": "node-1",
    "hostname": "worker-1",
    "address": "192.168.1.21:9000",
    "cpu": {
      "physical_cores": 8,
      "logical_cores": 16,
      "architecture": "x86_64",
      "model": "AMD Ryzen 7 5800X"
    },
    "memory": {
      "total_gb": 31.25
    },
    "gpus": [
      {
        "index": 0,
        "vendor": "nvidia",
        "model": "NVIDIA GeForce RTX 4070",
        "vram_gb": 12
      }
    ],
    "utilization": {
      "timestamp": "2026-11-07T12:34:56.789Z",
      "cpu": {
        "overall_percent": 33.2,
        "per_core_percent": [30.1, 36.4],
        "load_1m": 2.1,
        "load_5m": 1.9,
        "load_15m": 1.7
      },
      "memory": {
        "used_gb": 7.3,
        "available_gb": 23.9,
        "total_gb": 31.2
      },
      "gpus": [
        {
          "index": 0,
          "gpu_percent": 29,
          "memory_percent": 6.25,
          "vram_used_gb": 0.75,
          "vram_total_gb": 12,
          "temperature_c": 48,
          "power_draw_w": 72,
          "power_limit_w": 200,
          "clock_mhz": 2100,
          "memory_clock_mhz": 10501
        }
      ]
    },
    "last_beat": "2026-11-07T12:34:56Z"
  }
]
```

`utilization` is omitted until the first heartbeat carrying usage data arrives. `gpus` in the static resource section reflects discovery; `utilization.gpus` reflects the latest heartbeat.

## GET /metrics

Prometheus exposition format.

```bash
curl -H "X-API-Key: dev-key" http://localhost:8080/metrics
```

In the production Compose overlay, Prometheus authenticates with a Docker secret and scrapes over HTTPS. See `deploy/prometheus/prometheus.prod.yml`.

## GET /api/v1/pool

Pooled capacity for the whole cluster: totals, per-node free CPU/RAM/VRAM,
current leases, and scheduled tasks.

```bash
curl -H "X-API-Key: dev-key" http://localhost:8080/api/v1/pool
```

```json
{
  "totals": {
    "nodes": 2,
    "cpu_cores": 14,
    "cpu_free_cores": 11.4,
    "ram_total_bytes": 39191576576,
    "ram_free_bytes": 24481313587,
    "vram_total_bytes": 8589934592,
    "vram_free_bytes": 7767388160,
    "leased_ram_bytes": 1073741824,
    "leased_vram_bytes": 0,
    "allocations": 1,
    "running_tasks": 0
  },
  "nodes": [
    {
      "node_id": "noodlypanda-desktop",
      "hostname": "noodlypanda-desktop",
      "address": "192.168.1.150:9100",
      "reachable": true,
      "cpu_cores": 6,
      "cpu_free_cores": 5.1,
      "ram_total_bytes": 7990013952,
      "ram_free_bytes": 7396339712,
      "gpus": [
        { "index": 0, "vendor": "nvidia", "model": "Orin (nvgpu)",
          "vram_total_bytes": 7990013952, "vram_free_bytes": 7396339712 }
      ],
      "vram_total_bytes": 7990013952,
      "vram_free_bytes": 7396339712,
      "leased_ram_bytes": 0,
      "leased_vram_bytes": 0,
      "leases": 0
    }
  ],
  "allocations": [],
  "tasks": []
}
```

`reachable` is false for a node that registered without a `NodeService`
address; such a node is monitored but is never a placement target.

## Allocations

| Route | Purpose |
|---|---|
| `POST /api/v1/allocations/memory` | Reserve real RAM on a node |
| `POST /api/v1/allocations/gpu` | Reserve real VRAM on a node's GPU |
| `GET /api/v1/allocations` | List leases |
| `DELETE /api/v1/allocations/{id}` | Release a lease |
| `POST /api/v1/allocations/{id}/write` | Copy bytes into the lease |
| `POST /api/v1/allocations/{id}/read` | Copy bytes out of the lease |

```bash
# Reserve 512 MB of the cluster's RAM ("size" accepts 512M / 1G / plain bytes)
curl -s -X POST -H "X-API-Key: dev-key" -H 'Content-Type: application/json' \
  -d '{"size":"512M"}' http://localhost:8080/api/v1/allocations/memory

# {"allocation_id":"9f6…","node_id":"noodlypanda-desktop","kind":"ram",
#  "size_bytes":536870912,"created_at":"2026-12-13T15:36:24Z"}

# Move bytes into it (data is base64 in JSON)
curl -s -X POST -H "X-API-Key: dev-key" -H 'Content-Type: application/json' \
  -d '{"offset":0,"data":"aGVsbG8="}' \
  http://localhost:8080/api/v1/allocations/9f6…/write

# {"allocation_id":"9f6…","bytes_written":5}
```

`POST /api/v1/allocations/gpu` takes `size`/`size_bytes`, an optional
`node_id`, and an optional `gpu_index` (omit it and the scheduler picks a
device with room).

When the cluster cannot satisfy a request the status code says why: `507` for
no capacity, `404` for an unknown allocation, `409` for an unknown node, `400`
for a bad request, `502` when the node's RPC fails.

## Tasks

| Route | Purpose |
|---|---|
| `POST /api/v1/tasks` | Run a command on a node with the free resources |
| `GET /api/v1/tasks` | List scheduled tasks |
| `GET /api/v1/tasks/{id}` | Live state (state, exit code, timestamps) |
| `GET /api/v1/tasks/{id}/output` | Captured stdout/stderr (`?max_bytes=`) |
| `DELETE /api/v1/tasks/{id}` | Cancel a running task |

```bash
curl -s -X POST -H "X-API-Key: dev-key" -H 'Content-Type: application/json' \
  -d '{"command":["uname","-m"],"memory_bytes":1048576}' \
  http://localhost:8080/api/v1/tasks
```

```json
{"task_id":"273ecc16-…","node_id":"noodlypanda-desktop",
 "command":["uname","-m"],"created_at":"2026-12-13T15:36:34Z"}
```

```bash
curl -s -H "X-API-Key: dev-key" http://localhost:8080/api/v1/tasks/273ecc16-…
# {"task_id":"273ecc16-…","node_id":"noodlypanda-desktop","state":"completed",
#  "exit_code":0,"started_at":"…","finished_at":"…"}
```

`state` is one of `pending`, `running`, `completed`, `failed`, `preempted`,
`cancelled`, `unknown`. Optional request fields: `env`, `cpu_cores`,
`memory_bytes`, `vram_bytes`, `gpu_index`, `node_id`, `job_id`, `priority`.

`limits_enforced` reports whether the node is actually holding the task to the
`cpu_cores`/`memory_bytes` it was scheduled with (cgroup `cpu.max`,
`memory.max`, `memory.swap.max = 0`). A task that asked for no CPU or RAM, or
one whose node could not create its cgroup, reports `false` and runs unthrottled;
the agent logs why. A process killed by a signal — including the kernel OOM
killer inside the task's cgroup — reports `exit_code` as `128 + signal` (137 for
`SIGKILL`), the same convention a shell uses.

## gRPC AgentService

Defined in `proto/compute/v1/agent.proto`. Called by agents and by cluster
clients.

- `Register` — register a node, its hardware inventory and its `NodeService` address.
- `Heartbeat` — bidirectional stream for utilization, live task state, pending tasks, and cancellations.
- `ExecuteTask`, `GetTaskStatus`, `TaskOutput`, `CancelTask` — schedule and follow work on a cluster node.
- `AllocateMemory`, `AllocateGPUMemory`, `ReadMemory`, `WriteMemory`, `FreeMemory`, `FreeGPUMemory` — reserve, use and release real RAM/VRAM on a cluster node.

Every one of these performs the requested operation by proxying to the node
agent; none of them are stubs.

Agent authentication uses `--agent-token`, sent as a gRPC bearer token. If the control plane has no agent token configured, authentication is disabled.

## gRPC NodeService

Defined in `proto/compute/v1/node.proto` and served by every agent on
`--listen-addr` (default `0.0.0.0:9100`), advertised to the control plane as
`RegisterRequest.address`. It is the direction that uses a machine: run a
command, reserve RAM, reserve VRAM, read/write either, free either.

### Authentication

Each node is issued its own credential by the control plane at registration:
`Register` returns `RegisterResponse.node_token`, the agent stores it, and the
control plane sends it as a gRPC bearer token on every `NodeService` call. The
token is a 256-bit value, re-issued on every re-registration (which invalidates
the previous one), and it is stored per node in the registry — a credential
leaked from one node does not open the others.

If the control plane has no token for a node (an agent older than this
mechanism, or a node registered through the gRPC API without one), the agent
falls back to the cluster-wide `--agent-token` it was started with, so rolling
upgrades keep working. An agent started with no token at all accepts
unauthenticated `NodeService` calls and logs a warning.

### Expiry and revocation

Credentials can carry a lifetime: the control plane's `--node-token-ttl`
(default `24h`, `0` = never) is announced to the agent as
`RegisterResponse.node_token_ttl_seconds`. One node's credential can also be
invalidated on demand, without touching the node:

```
POST /api/v1/nodes/{node_id}/revoke     # or: compute revoke <node-id>
```

Expiry and revocation take effect the same way. The control plane stops
presenting the credential, and the node's live heartbeat stream is detached and
rejected with `Unauthenticated`. The agent treats that as a lost stream, which it
already handles: it reconnects with backoff and calls `Register` again.
Registration mints a fresh credential and the agent installs it in place, so the
node is pooled again within about one heartbeat interval (5 s by default) and
**is never restarted**. Until it re-registers, scheduler calls that target the
node report `401` over REST and `Unauthenticated` over gRPC rather than silently
calling the node without a credential.

An expired credential is therefore unusable from the moment it expires until the
node's next heartbeat renews it — at most one heartbeat interval. A TTL well
above the heartbeat interval (the default is 24 h against a 5 s interval) keeps
that window negligible; a TTL below the interval makes the node cycle through
re-registration continuously, which is allowed but pointless.

The node stays registered while this happens, so its inventory keeps showing.
Revoking an unknown node returns `404`.

### TLS

The listener is plaintext unless TLS is configured. Enable it on the agent:

```
--listen-tls-cert=/etc/compute-fabric/node.crt   # certificate, SAN must include the advertised address
--listen-tls-key=/etc/compute-fabric/node.key
--listen-tls-client-ca=/etc/compute-fabric/ca.crt  # optional: require a client certificate (mTLS)
```

and point the control plane at the CA:

```
--node-ca-cert=/etc/compute-fabric/ca.crt
--node-client-cert=/etc/compute-fabric/node-client.crt   # optional, for mTLS
--node-client-key=/etc/compute-fabric/node-client.key
--node-tls-server-name=compute-node                      # optional override
```

The control plane verifies the node certificate against `--node-ca-cert`, using
the host part of the node's advertised address as the server name unless
`--node-tls-server-name` is set. When the node also requires a client
certificate, a control plane without `--node-client-cert`/`--node-client-key`
fails the handshake (`tls: certificate required`), and a plaintext client gets a
TLS alert rather than a gRPC response. `scripts/gen-certs.sh` generates all of
these certificates; set `NODE_SAN` to the node's name and IP.

A node that has TLS enabled but registers with an address the control plane
dials without TLS (or vice versa) is unreachable, and scheduling to it reports
the handshake error. That is intentional: there is no silent fallback to
plaintext.

`JobService`, `MemoryService`, `StorageService` and `ControlService` are
present as future contracts and are not registered.

## Errors

REST auth failures return HTTP 401 with a JSON body:

```json
{"error":"unauthorized"}
```

Connection, TLS, and decode failures are reported by the CLI on stderr with a non-zero exit status.

## TLS

When TLS is configured, REST is served over HTTPS with TLS 1.3 and includes HSTS. gRPC uses TLS 1.3 and requires client certificates when `--tls-ca-cert` is configured.

The CLI accepts `--ca-cert` (or `NMONIT_CA_CERT`) to trust a private CA. It refuses to combine `--ca-cert` with an `http://` server URL.
