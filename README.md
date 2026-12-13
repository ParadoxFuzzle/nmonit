# nmonit

> Pre-alpha resource pooling for a LAN compute cluster: run work on, and
> allocate real memory from, machines other than the one you are sitting at.

[![Rust](https://img.shields.io/badge/agent-Rust-orange)](agent/)
[![Go](https://img.shields.io/badge/control__plane-Go-00ADD8)](control-plane/)
[![Status](https://img.shields.io/badge/status-pre--alpha-red)]()
[![CI](https://github.com/ParadoxFuzzle/nmonit/actions/workflows/ci.yml/badge.svg)](https://github.com/ParadoxFuzzle/nmonit/actions/workflows/ci.yml)

---

## What works today

nmonit is a working LAN inventory, monitoring **and pooling** plane:

- A Rust agent discovers CPU, RAM, GPU, storage, and network hardware, registers with the control plane, and streams heartbeats.
- Heartbeats carry live CPU, memory, and NVIDIA GPU utilization (percentage, VRAM, temperature, power, clocks).
- **The agent lends its resources to the cluster.** It serves a `NodeService` that the control plane dials to run commands on that machine, reserve real page-backed RAM, and reserve real VRAM through the CUDA driver.
- **RAM and VRAM allocations are real and remotely readable**: `compute write` / `compute read` move bytes into and out of another machine's memory over gRPC.
- **Tasks execute on the node that has the capacity.** The control plane places work by free CPU/RAM/VRAM and the agent runs it, capturing output, exit codes and cancellation.
- A Go control plane keeps an in-memory node registry, removes stale nodes, aggregates pooled capacity, schedules work, exposes Prometheus metrics, and serves a REST API.
- The `compute` CLI provides `pool`, `alloc`, `gpu-alloc`, `free`, `write`, `read`, `run`, `tasks`, `task`, `logs`, `cancel`, plus `health`, `status`/`nodes`, `watch`, and `version`.
- **Apps can use pooled RAM directly.** The Go SDK (`sdk/go/nmonit`) hands an application a `Segment` that implements `io.Reader`, `io.Writer`, `io.Seeker` and `io.Closer` over another machine's memory, so code writes and reads `[]byte` instead of shelling out to the CLI.
- **Tasks are held to the CPU and RAM they were scheduled with.** A task that asks for CPU or RAM runs in its own cgroup (`cpu.max`, `memory.max`, `memory.swap.max = 0`); `limits_enforced` in the task status reports whether that actually held.
- **The agent's node port is encrypted and per-node authenticated.** `NodeService` serves TLS/mTLS, and each node is issued its own credential at registration instead of sharing one cluster-wide token.
- Optional TLS/mTLS, API-key and agent-token authentication, and certificate hot reload are implemented for the control plane.
- Docker Compose development and production overlays plus systemd units are included.

What is **not** implemented: containers (tasks run as native processes),
RDMA/GPUDirect transfers, replication of allocations, memory migration, and a
multi-node control plane. See [docs/ROADMAP.md](docs/ROADMAP.md).

## Architecture

```
          compute CLI ────── REST / HTTPS ──────┐
                                                │
          Prometheus ─────── /metrics ──────────┤
                                                ▼
                                   ┌──────────────────────────┐
                                   │ Go control plane         │
                                   │ in-memory node registry  │
                                   │ REST + gRPC + metrics    │
                                   └────────────▲─────────────┘
                                                │
                                  gRPC Register / Heartbeat
                                                │
                     ┌──────────────────────────┼──────────────────────────┐
                     │                          │                          │
              ┌──────▼──────┐           ┌───────▼─────┐            ┌───────▼─────┐
              │ Rust agent  │           │ Rust agent  │            │ Rust agent  │
              │ CPU/RAM/GPU │           │ CPU/RAM/GPU │            │ CPU/RAM/GPU │
              └─────────────┘           └─────────────┘            └─────────────┘
```

The control plane is a single process. There is no scheduler, persistence layer, Raft consensus, or distributed execution yet.

## Getting Started

### Prerequisites

- **Go 1.25+** — control plane and CLI
- **Rust 1.95+** — node agent
- **Linux** — the agent probes Linux sysfs/procfs and NVIDIA NVML
- **NVIDIA drivers + NVML** — only for GPU utilization; CPU/memory monitoring works without a GPU
- **Docker + Docker Compose** — optional containerised stack
- **buf** — only when regenerating protobuf code

### Install a release

Every tag publishes prebuilt binaries, so a node only needs a Rust toolchain if
you build from source:

```bash
tag=v0.3.0
base="https://github.com/ParadoxFuzzle/nmonit/releases/download/${tag}"
curl -LO "${base}/nmonit-agent-${tag}-linux-amd64.tar.gz"
curl -LO "${base}/SHA256SUMS.txt"
sha256sum -c SHA256SUMS.txt --ignore-missing
tar -xzf "nmonit-agent-${tag}-linux-amd64.tar.gz"
sudo install -m755 "nmonit-agent-${tag}-linux-amd64/compute-agent" /usr/local/bin/
```

The same pattern covers `nmonit-cli-${tag}-<os>-<arch>.tar.gz` (linux and macOS,
amd64 and arm64) and `nmonit-agent` for linux `arm64`, which is what a Jetson
runs.

### Build and run locally

```bash
make

# Start the control plane (first node, local development)
./bin/control-plane --bootstrap --api-key dev-key --agent-token dev-agent-token

# Start an agent on this machine
./target/release/compute-agent \
  --control-plane http://localhost:9000 \
  --agent-token dev-agent-token

# Inspect the cluster
./bin/compute --server http://localhost:8080 --api-key dev-key health
./bin/compute --server http://localhost:8080 --api-key dev-key status
./bin/compute --server http://localhost:8080 --api-key dev-key watch
```

The plaintext/no-TLS setup above is for local development only. The agent logs a warning when TLS is not configured.

### Pooling resources across the cluster

Every agent advertises a `--listen-addr` to the control plane, which is how the
cluster borrows that machine's hardware:

```bash
# What the cluster can lend right now (CPU, RAM, VRAM per node)
./bin/compute --server http://localhost:8080 --api-key dev-key pool

# Reserve 2 GB of *that machine's* RAM and write to it over the network
ALLOC=$(./bin/compute --api-key dev-key --json alloc --size 2G | jq -r .allocation_id)
./bin/compute --api-key dev-key write "$ALLOC" --offset 0 --data 'hello from the master'
./bin/compute --api-key dev-key read  "$ALLOC" --offset 0 --length 19
./bin/compute --api-key dev-key free  "$ALLOC"

# Reserve 4 GB of VRAM on a node's GPU
./bin/compute --api-key dev-key gpu-alloc --size 4G

# Run a command on whichever node has the free resources
./bin/compute --api-key dev-key run -- memory-hungry-benchmark --trials 3

# Pin GPU work to the node with enough VRAM
./bin/compute --api-key dev-key run --vram 6G -- ./inference-cuda
```

`compute run` returns the remote process's exit code, so it drops into scripts
and Makefiles. Add `--listen-addr`/`--advertise-addr` to the agent when the
default (`0.0.0.0:9100`, LAN IP auto-detected) is not right, and
`--pool-max-ram`/`--pool-max-vram` to cap what a node lends.

`--cpu` and `--memory` on `compute run` are the resources the task is scheduled
with, and the agent holds it to them in a cgroup: CPU via `cpu.max`, RAM via
`memory.max` with swap disabled. `compute task <id>` prints whether that held.
The agent puts task cgroups under `--cgroup-root` (default
`/sys/fs/cgroup/nmonit`), which needs a delegated cgroup subtree — the shipped
systemd unit sets `Delegate=yes`. Add `--require-limits` to refuse tasks that
cannot be limited instead of running them unthrottled.

### Use pooled RAM from Go

The SDK is a standalone module, so there is no `replace` directive to add:

```bash
go get github.com/ParadoxFuzzle/nmonit/sdk/go/nmonit@v0.1.0
```

```go
import "github.com/ParadoxFuzzle/nmonit/sdk/go/nmonit"

client, err := nmonit.New(nmonit.Config{
    Server: "https://control-plane:8443",
    APIKey: os.Getenv("NMONIT_API_KEY"),
})

// Reserve 512 MiB on whichever node has room (VRAM: AllocateVRAM).
seg, err := client.AllocateRAM(ctx, 512<<20, nil)
defer seg.Free(ctx)

seg.Write([]byte("hello from another machine's RAM"))
seg.Seek(0, io.SeekStart)   // also ReadAt/WriteAt for random access
buf := make([]byte, 29)
io.ReadFull(seg, buf)
```

`Segment` implements `io.Reader`, `io.Writer`, `io.ReaderAt`, `io.WriterAt`,
`io.Seeker` and `io.Closer`; writes are chunked and reads are range-limited, so
large buffers never ride in one request. The pages are real and live on the
remote node until `Free`. See `sdk/go/nmonit` for the full API and
`docs/API.md` for the underlying endpoints.

The SDK ships with a runnable end-to-end example that exercises a live cluster —
it reads capacity, allocates RAM on a node, writes at two offsets, reads the
bytes back, verifies them and frees the allocation:

```bash
cd sdk/go/examples/remote-memory
go run . --server http://localhost:8080 --api-key dev-key --size 1M
# or: make sdk-example && bin/nmonit-example --server http://localhost:8080 --api-key dev-key
```

It also takes a file across processes. `stream` copies a file into pooled RAM
with `io.Copy`, keeps the allocation and prints its ID and SHA-256; `read` runs
in a different process, attaches to that allocation by ID only, streams the bytes
back out with `io.Copy` and verifies the digest:

```bash
bin/nmonit-example stream --file big.bin            # prints allocation ID + sha256
bin/nmonit-example read --allocation <id> --length <bytes> --sha256 <hex>
compute free <id>                                    # when you are done with it
```

`--keep` leaves a roundtrip allocation in place and prints its ID, so
`compute read` can look at the same remote memory from the CLI.

The example's own `go.mod` pins the SDK with a `replace` to `../../nmonit`, so it
builds against the source in this repository rather than the tagged release.

The CLI also accepts `NMONIT_SERVER`, `NMONIT_API_KEY`, and `NMONIT_CA_CERT`, and supports `--json` for scripting.

### Docker development stack

```bash
docker compose --profile dev up -d
```

This starts the control plane, Prometheus, and Grafana with development defaults. Grafana uses `admin / admin` in this profile only.

### Production stack

```bash
cp .env.example .env
# Replace every value in .env. Generate secrets with: openssl rand -hex 32

bash scripts/gen-certs.sh deploy/certs

docker compose \
  -f docker-compose.yml \
  -f docker-compose.prod.yml \
  --profile prod up -d
```

The production overlay requires `NMONIT_API_KEY`, `NMONIT_AGENT_TOKEN`, `GRAFANA_ADMIN_USER`, and `GRAFANA_ADMIN_PASSWORD`. It enables TLS, agent-token and REST API-key auth, authenticated HTTPS Prometheus scraping, and has no default Grafana password. See [CONTRIBUTING.md](CONTRIBUTING.md) for details.

## Project Structure

| Directory | Language | Purpose |
|---|---|---|
| `proto/` | Protobuf | Wire protocol definitions |
| `sdk/go/nmonit` | Go | SDK: use pooled RAM/VRAM from an application through `io.Reader`/`io.Writer` |
| `sdk/go/examples/remote-memory` | Go | End-to-end SDK example: allocate, write, verify and free remote RAM |
| `agent/` | Rust | Node agent: discovery, heartbeats, NodeService (task execution, RAM/VRAM allocation) |
| `control-plane/` | Go | Node registry, resource pool and scheduler, gRPC services, REST API, Prometheus metrics |
| `cli/` | Go | `compute` CLI |
| `deploy/` | YAML / Docker | Dockerfiles, Compose, Prometheus, Grafana, systemd |
| `scripts/` | Shell | Development certificate generation and repository checks |
| `docs/` | Markdown | API, development, and roadmap documentation |

## Implemented API surface

- REST: `GET /health`, `GET /api/v1/nodes`, `POST /api/v1/nodes/{id}/revoke`, `GET /metrics`, `GET /api/v1/pool`, allocation endpoints (`POST /api/v1/allocations/memory`, `POST /api/v1/allocations/gpu`, `DELETE /api/v1/allocations/{id}`, `POST /api/v1/allocations/{id}/read|write`), and task endpoints (`POST /api/v1/tasks`, `GET /api/v1/tasks/{id}`, `GET /api/v1/tasks/{id}/output`, `DELETE /api/v1/tasks/{id}`)
- gRPC: `AgentService` (agents → control plane: `Register`, `Heartbeat`; clients → cluster: `ExecuteTask`, `GetTaskStatus`, `TaskOutput`, `CancelTask`, `AllocateMemory`, `AllocateGPUMemory`, `ReadMemory`, `WriteMemory`, `FreeMemory`, `FreeGPUMemory`), and `NodeService` (control plane → agent, the same operations performed on that machine)
- CLI: `pool`, `alloc`, `gpu-alloc`, `free`, `write`, `read`, `run`, `tasks`, `task`, `logs`, `cancel`, `revoke`, `health`, `status`/`nodes`, `watch`, `version`

See [docs/API.md](docs/API.md) for request and response details.

## Documentation

- [Architecture](ARCHITECTURE.md)
- [API Reference](docs/API.md)
- [Development Guide](docs/DEVELOPMENT.md)
- [Roadmap](docs/ROADMAP.md)
- [Contributing](CONTRIBUTING.md)
- [Changelog](CHANGELOG.md)

## License

Intended license: MIT OR Apache-2.0. License files have not been added to the repository yet.
