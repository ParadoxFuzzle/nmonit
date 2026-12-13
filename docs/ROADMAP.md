# Roadmap

This page records what is **not** implemented. It is not a release commitment.

The current working surface is documented in [README.md](../README.md),
[ARCHITECTURE.md](../ARCHITECTURE.md), and [docs/API.md](API.md).

## Shipped: pooling and execution

These were roadmap items and now exist:

- Real task execution on remote nodes (`NodeService.ExecuteTask`), with live
  status, captured output, cancellation and exit codes.
- Cluster-wide RAM allocation backed by real pages, remotely readable and
  writable (`AllocateMemory`, `ReadMemory`, `WriteMemory`, `FreeMemory`).
- Cluster-wide VRAM allocation through the CUDA driver, remotely readable and
  writable (`AllocateGPUMemory`, `FreeGPUMemory`).
- Placement by free CPU, RAM and VRAM, exposed through `GET /api/v1/pool` and
  the `compute` CLI.
- CPU and RAM enforcement for tasks: each task runs in its own cgroup v2 with
  `cpu.max`, `memory.max`, and `memory.swap.max = 0`. `TaskStatus.limits_enforced`
  reports whether the node could enforce them.
- TLS and mTLS for `NodeService` (`--listen-tls-*` on the agent, `--node-ca-cert`
  and optional client certificate on the control plane).
- Per-node credentials: `Register` returns a `node_token` per node, and
  `NodeService` calls carry it instead of the cluster-wide `--agent-token`.
- Credential lifetime and revocation: `--node-token-ttl` expires node
  credentials, `POST /api/v1/nodes/{id}/revoke` (`compute revoke`) invalidates
  one node, and both renew through the agent's existing re-registration, so no
  node is restarted.
- A Go SDK (`sdk/go/nmonit`) for using pooled RAM through `io.Reader`/`io.Writer`,
  plus a runnable end-to-end example (`sdk/go/examples/remote-memory`).

## Execution and scheduling

- Container execution and OCI hooks. `container_image` is currently ignored;
  tasks run as native processes.
- Job objects: submission, lookup, cancellation and log streaming as a `Job`
  resource with retries and a DAG/gang scheduler. Today's tasks are one-shot
  commands with plain placement.
- Quotas and tenants. Limits are per task, not per user or job: there is no
  accounting of who used what, and no reservation that survives a task exit.
- IO, pids, and GPU memory limits inside the cgroup. A task is limited in CPU
  bandwidth and RAM, not in disk throughput, process count, or GPU memory.
- `memory.high` (throttle before OOM) and per-task CPU shares/weights. Tasks
  currently get `cpu.max` and `memory.max` only.
- Process-group cancellation: killing a task kills the direct child, not its
  descendants.
- Task history: task records live in memory on the control plane.

## Distributed memory

- RDMA registration and remote memory mapping (`remote_key`/`address` in
  `MemoryHandle` are still 0).
- Replication, consistency modes, and memory migration.
- Hugepage-backed regions (`use_hugepages` is accepted and unused).
- Transparent use: applications still reach pooled memory through
  `read`/`write` (or their own client), not through their own allocator. Network
  RAM is not a swap device and adds network latency.

## GPU pooling

- Model sharding and GPU peer-to-peer transfers.
- GPUDirect RDMA.
- Multi-GPU-per-task reservations; a task currently gets the devices it was
  placed on, not a VRAM share across nodes.
- Non-NVIDIA backends.

## Transport and security

- Encrypted payloads inside the TLS session. RAM and VRAM contents are
  protected in transit by TLS, but not encrypted at rest on the node.

## Storage and networking

- Distributed storage with FUSE and S3-compatible interfaces.
- RDMA/RoCE transport and TCP fallback for bulk transfers.
- Multi-node data paths and zero-copy transfers.

There are no storage or network crates in the repository.

## Control-plane resilience

- Raft consensus, replication, and leader election.
- Persistent registry and lease state.
- Multi-control-plane membership and failover.
- `ControlService` registration and cluster join APIs.

The current control plane is a single in-memory process. Nodes and leases must
be re-established by agents after a restart; memory held by an agent stays
allocated until it is freed or the agent exits, and shows up as used in
utilization until then.

## Clients and UI

- C, Go, Python, and Rust SDKs.
- Web dashboard.
- User accounts, RBAC, and quota management.

The only client shipped today is the Go `compute` CLI (plus the REST API).
