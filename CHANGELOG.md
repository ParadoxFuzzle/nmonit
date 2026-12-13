# Changelog

All notable changes to the NMonit project.

---

## [Unreleased]

## [0.3.0] — 2026-12-13

First release with resource pooling. Prebuilt agent and `compute` CLI binaries
are attached to the release page, with `SHA256SUMS.txt`.

### Added

- **Resource pooling — the agent now lends its hardware instead of only reporting it.** New `NodeService` (`proto/compute/v1/node.proto`) is served by every agent on `--listen-addr` and advertised to the control plane in `RegisterRequest.address`.
- **Real RAM allocation** — `AllocateMemory` maps anonymous pages and faults them in, so the memory exists before the allocation is acknowledged. `ReadMemory`/`WriteMemory` move bytes into and out of another machine's RAM over gRPC.
- **Real VRAM allocation** — `AllocateGPUMemory` loads `libcuda.so` at runtime and allocates device memory through the driver API (`cuMemAlloc_v2`, `cuMemcpyHtoD_v2`, …). No build-time CUDA dependency; nodes without a driver report that VRAM pooling is unavailable.
- **Remote task execution** — `ExecuteTask` runs a command on a scheduled node, captures stdout/stderr (1 MiB per stream), records exit codes, and kills the process on `CancelTask`. Reserved GPUs are exposed through `CUDA_VISIBLE_DEVICES`.
- **Scheduler and capacity accounting** — `control-plane/internal/pool` places work and allocations by free CPU/RAM/VRAM, skips nodes that advertise no `NodeService` address, and falls through to the next node when an agent refuses an allocation.
- **REST API** — `GET /api/v1/pool`, `POST /api/v1/allocations/memory`, `POST /api/v1/allocations/gpu`, `DELETE /api/v1/allocations/{id}`, `POST /api/v1/allocations/{id}/read|write`, `POST /api/v1/tasks`, `GET /api/v1/tasks`, `GET /api/v1/tasks/{id}`, `GET /api/v1/tasks/{id}/output`, `DELETE /api/v1/tasks/{id}`.
- **CLI** — `pool`, `alloc`, `gpu-alloc`, `free`, `write`, `read`, `run`, `tasks`, `task`, `logs`, `cancel`. `compute run` propagates the remote process's exit code.
- **Agent flags** — `--listen-addr`, `--advertise-addr`, `--pool-max-ram`, `--pool-max-vram`.
- **Go SDK** (`sdk/go/nmonit`) — apps use pooled RAM through a normal `io` API instead of the CLI: `New(Config)` → `AllocateRAM`/`AllocateVRAM`/`Attach` → a `Segment` that implements `io.Reader`, `io.Writer`, `io.ReaderAt`, `io.WriterAt`, `io.Seeker` and `io.Closer`. Writes are chunked (default 8 MiB, configurable), reads are range-limited, and the API's error codes map to sentinel errors (`ErrNoCapacity`, `ErrUnknownAllocation`, `ErrOutOfRange`, `ErrClosed`).
- **Release artifacts** — pushing a `vX.Y.Z` tag runs `.github/workflows/release.yml`, which builds `compute-agent` for linux amd64/arm64 and the `compute` CLI for linux/darwin on amd64/arm64, checksums them, and attaches the tarballs to a GitHub Release. The agent now reports its version with `--version`.
- **CI exercises the pool end to end** — the `pooled-memory-e2e` job builds the agent, control plane and example on the runner, starts both processes, streams a 16 MiB file into pooled RAM with `stream`, reads it back from a second process by allocation ID, checks the lease is visible while held and gone after `free`, and fails if a wrong SHA-256 is accepted. `make e2e-pooled-memory` runs the same check locally (`scripts/e2e-pooled-memory.sh`).
- **The Go SDK is installable** — it is a standalone module tagged on its own path (`sdk/go/nmonit/v0.1.0`), so `go get github.com/ParadoxFuzzle/nmonit/sdk/go/nmonit@v0.1.0` resolves the published code with no `replace` directive. It depends on nothing outside the standard library.
- **TLS and per-node credentials for `NodeService`** — agents serve the node port over TLS with `--listen-tls-cert`/`--listen-tls-key`, and require a client certificate with `--listen-tls-client-ca` (mTLS). The control plane dials with `--node-ca-cert` (`--node-client-cert`/`--node-client-key` for mTLS, `--node-tls-server-name` to override the name checked). Plaintext clients get a TLS alert instead of a response.
- **Per-node credentials** — `Register` returns a 256-bit `node_token` per node, stored in the registry and re-issued on re-registration; `NodeService` calls carry it as a bearer token, so one node's credential does not open the cluster. The shared `--agent-token` remains the fallback for nodes without one.
- **Credential expiry and revocation** — per-node credentials now carry a lifetime (`--node-token-ttl`, default 24 h, `0` = never) and one node's credential can be invalidated with `POST /api/v1/nodes/{id}/revoke` or `compute revoke <node-id>`. Both stop the control plane from presenting the credential and end that node's heartbeat stream; the agent reconnects, re-registers and installs a fresh credential in place, so the node is pooled again within about one heartbeat interval and never restarts. `RegisterResponse.node_token_ttl_seconds` tells the agent the lifetime, and calls that target an unusable credential report `401`/`Unauthenticated` instead of retrying without one.
- **Go SDK end-to-end example** — `sdk/go/examples/remote-memory` is a runnable command that reads cluster capacity, allocates RAM on a node, writes bytes at two offsets, reads and verifies them, and frees the allocation (`--keep` leaves the lease in place). Its `stream` mode copies a file into pooled RAM with `io.Copy` and keeps the allocation, and its `read` mode attaches to that allocation **from another process** by ID and streams it back out, checking the SHA-256. `make sdk-example` builds it.
- **CPU and RAM enforcement for tasks** — every task that requests CPU or RAM runs in its own cgroup v2 (`agent/src/limits.rs`): `cpu.max`, `memory.max`, and `memory.swap.max = 0`. New flags `--cgroup-root` and `--require-limits` (refuse tasks that cannot be limited). `TaskStatus.limits_enforced` reports whether enforcement actually happened; the systemd unit sets `Delegate=yes` so the agent owns its subtree.

### Fixed

- **Jetson/subject GPUs disappeared from the inventory.** NVML reports `memory.total = [N/A]` on unified-memory devices, which made the agent skip the device entirely. The agent now falls back to the CUDA driver for the VRAM size and keeps the GPU.
- **Unified-memory VRAM utilization was always 0%.** When NVML has no memory figures, utilization is now derived from CUDA free/total bytes.
- **Heartbeats now carry live task state**, so the control plane sees work running on each node without polling it.
- **Signal deaths were reported as exit code -1.** A task killed by a signal (including the kernel OOM killer inside its cgroup) now reports `128 + signal`, so an OOM kill shows up as 137 like it does in a shell.

### Changed

- `AgentService.ExecuteTask`, `AllocateMemory`, `AllocateGPUMemory`, `FreeMemory` and `FreeGPUMemory` now dispatch to a node and perform real work; they previously acknowledged without doing anything. `GetTaskStatus`, `TaskOutput`, `CancelTask`, `ReadMemory` and `WriteMemory` were added.
- Generated Go protobuf stubs now include `node.proto`. `node.proto`'s codegen also required the RPC to be named `GetTaskStatus` (the message `TaskStatus` would otherwise collide).
- `registry.Register` keeps its three-argument form for credential-less callers; `RegisterWithToken` stores a non-expiring per-node credential, and the new `RegisterWithCredential` also records its expiry and revocation state.

---

## [0.2.0] — 2026-06-09

### Security

- **TLS/mTLS for gRPC server and agent** — all traffic encrypted; `--tls-cert`, `--tls-key`, `--tls-ca-cert` flags on both sides; TLS 1.3 enforced; mTLS when CA cert is provided
- **REST API TLS** — HTTP server uses same certs as gRPC when TLS is configured; `Strict-Transport-Security` (HSTS) header sent on all responses with 1-year max-age
- **`--require-tls` flag** — refuses startup unless TLS credentials are configured (production safety)
- **Timing-attack-resistant token comparison** — gRPC bearer token and REST API key use `crypto/subtle.ConstantTimeCompare`
- **Security headers on all REST responses** — `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: strict-origin-when-cross-origin`
- **HTTP server timeouts** — `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`, `IdleTimeout` prevent Slowloris and resource exhaustion
- **Exposed `/metrics` endpoint now requires API key auth** — wrapped with `requireAPIKey` middleware
- **Input validation on all 7 RPC handlers** — node/task/job/allocation IDs, container image format, memory size bounds, env vars, commands, heartbeat task count; null byte detection; `internal/validator/` package
- **Audit logging for rejected inputs** — logs remote IP, method, and field on every validation failure

### Fixed

- **Unbounded metric cardinality DoS vector** — gRPC method names validated against known service methods before use as Prometheus labels
- **Mutex poisoning panic loop in agent** — `std::sync::Mutex::lock().expect()` replaced with `unwrap_or_else(|e| e.into_inner())`
- **Unbounded mpsc channel in agent heartbeat** — bounded to 256 to prevent OOM
- **Dead code in TLS flag validation** — restructured to three-way switch covering all cases (both empty / one empty / both set)

### Added

- **Certificate hot-reload** — `internal/tlsreload/` package with `CertReloader`; polling-based file watcher (`--tls-reload-interval`); `SIGHUP` triggers immediate reload; old cert continues serving on failure — zero-downtime rotation
- **Prometheus metric `nmonit_tls_cert_load_total`** — labeled by `result` (success/failure), tracks all cert load attempts
- **Grafana dashboard** — `deploy/grafana/nmonit-dashboard.json` covering all metrics: nodes, tasks, heartbeats, gRPC rates/latency/streams, node lifecycle, TLS cert health
- **Docker Compose dev stack** — Prometheus + Grafana + control-plane; dev profile (plaintext) and prod profile (TLS + mTLS + HSTS); single `docker compose up -d` starts everything
- **Multi-stage Dockerfile** for control-plane — `golang:1.25-alpine` builder, `alpine:3.21` runtime, non-root user, static binary
- **`.dockerignore`** — excludes non-control-plane source from Docker build context
- **`scripts/gen-certs.sh`** — generates self-signed CA, server, and agent certs for development
- **`CONTRIBUTING.md`** — development setup, running the stack, tests, certs, monitoring

### Changed

- **Flattened project layout** — removed extra `nmonit/` nesting; all source at project root
- **Prometheus target** — scrape target changed from `host.docker.internal` to `control-plane:8080` (Docker network)
- **HTTP server startup** — conditionally uses `ListenAndServeTLS` when TLS is configured

---

## [Unreleased]

### Added

- **GitHub Actions CI** — `.github/workflows/ci.yml` now runs Go race tests and vet, builds the CLI, runs the Rust tests, and runs `clippy -D warnings`.
- **`compute` CLI** — `status`, `watch`, `health`, and `version` commands with API-key auth, optional CA certificate, JSON output, and a node utilization table. Buildable with `make cli` and `deploy/docker/Dockerfile.cli`.
- **Live node utilization in REST** — `/api/v1/nodes` now includes a `utilization` object with CPU load/percentages, memory usage, and GPU/VRAM/temperature/power/clock data from heartbeats.

### Security

- **Production Compose now requires secrets** — the prod overlay refuses to start without `NMONIT_API_KEY`, `NMONIT_AGENT_TOKEN`, `GRAFANA_ADMIN_USER`, and `GRAFANA_ADMIN_PASSWORD`. The Grafana default `admin/admin` credentials are development-only.
- **Prometheus metrics scraping is authenticated in production** — the control plane accepts `Authorization: Bearer` API keys, and the prod Prometheus overlay reads the key from a Docker secret and verifies the control-plane CA.

### Removed

- **Placeholder SDK, dashboard, network, and storage trees** — removed empty scaffolding that advertised capabilities not present in the codebase. Future work is tracked in `docs/ROADMAP.md`.

### Fixed

- **CLI `watch` leaked HTTP connections** — the CLI now lazily builds one HTTP client per invocation and reuses its transport across refreshes instead of creating a new client for every request.
- **Agent ignored SIGTERM and could miss shutdown during reconnect** — one SIGINT/SIGTERM future is now polled around connection attempts, backoff, and the live heartbeat stream.
- **Heartbeat stream never opened** — the agent awaited the bidirectional `Heartbeat` call before sending its first message, while the server waited for that message before returning response headers. The stream timed out after 10s and no heartbeats were delivered. The initial request is now queued before opening the stream.
- **mTLS panicked during startup** — `tonic` was compiled with native roots but no rustls crypto provider. Enabled the `tls-ring` feature so the agent can install a provider.
- **Control-plane crash on nil registration resources** — `Register` now rejects a nil `NodeResources` with `InvalidArgument` before it reaches the registry.
- **Heartbeat streams could outlive registration state** — unregistered nodes, mismatched node IDs, and stale connection IDs are now rejected, and a removed node receives `NotFound` instead of silently accepting updates.
- **TLS hot-reload race and missing ALPN** — reload work is serialized, and `GetConfigForClient` advertises `h2` so gRPC handshakes continue to work after reload.
- **SIGTERM could hang on active heartbeat streams** — gRPC graceful shutdown is bounded to 5s, then forced to stop.
- **Development certificates failed hostname verification** — generated server certs now carry SANs for `control-plane`, `localhost`, `127.0.0.1`, and `::1`, plus server/client EKU and CA constraints.
- **Agent could panic on a poisoned resource mutex** — `discover_resources` now recovers the poisoned guard like `collect_utilization` already did.
- **Agent Docker build used Rust 1.78** — bumped to Rust 1.95, matching edition 2024 and the `sysinfo` MSRV.
- **CLI silently ignored `--ca-cert` over HTTP** — it now rejects a CA certificate unless the server URL is `https://`, preventing an API key from being sent in plaintext while TLS was expected.
- **SIGHUP did not always reload certificates** — the forced reload path now bypasses the unchanged-mtime optimization, so an explicit signal always re-reads the configured files.
- **CLI hid GPU utilization without static GPU metadata** — utilization rows are now shown even when the resources list is empty.
- **Heartbeat handler left nodes registered on early returns** — cleanup now runs on every stream exit path, while connection-ID matching protects re-registered nodes.
- **A wedged heartbeat stream could block the agent loop** — sends are bounded by the heartbeat interval, and missed ticks are skipped instead of bursting afterward.
- **REST summaries panicked on nil GPU entries** — nil repeated-message entries are skipped in both static and utilization mappings.
- **Stale cleanup logged while holding the registry write lock** — logging now happens after unlock so a slow log sink cannot stall heartbeats.

### Changed

- **Docs now describe the implemented surface** — README, architecture, contributing, and API docs distinguish current inventory/heartbeat/metrics behavior from the roadmap. Added `docs/API.md`, `docs/DEVELOPMENT.md`, and `docs/ROADMAP.md`.
- **`make` and `make dev` no longer require `buf`** — protobuf generation remains an explicit `make proto` target.
- **Production Compose moved to an overlay** — `docker-compose.yml` is the development stack; `docker-compose.prod.yml` adds the hardened production services. This keeps required prod secrets from blocking dev startup.
- **CI now cancels superseded runs and has per-job timeouts** — Rust formatting is checked, clippy covers all targets, and checkout/setup-go use their Node 24 releases.
- **Docker Compose dev profile documented correctly** — the development control plane requires `--profile dev`; plain `docker compose up` only starts monitoring.
- **Proto Go package paths and Cargo repository now match the real module** — `go_package`/`go_package_prefix` point at `github.com/ParadoxFuzzle/control-plane`, and the workspace repository points at `ParadoxFuzzle/nmonit`.
- **`ClusterId` wire format: hand-rolled v7 → real v4 UUID** — control-plane's prefix `cluster-<id>` is now produced by `github.com/google/uuid.NewString()` (v4). The old hand-rolled `uuid7()` bit layout placed a `7` at `ClusterId[14]` (the UUID version nibble); v4 places a `4` there. Any client that parses the version digit at index 14 to detect UUID variant should be updated accordingly. Same-millisecond ClusterId collisions (the documented bug the v7 helper fell back on) are eliminated.

---

## [0.1.0] — Initial

### Core

- Go control-plane with gRPC server (AgentService: Register, Heartbeat, ExecuteTask, AllocateMemory, AllocateGPUMemory, FreeMemory, FreeGPUMemory) and REST API gateway
- Rust compute agent with hardware discovery, heartbeat streaming, and task execution stubs
- Node registry with stale-node cleanup
- Prometheus metrics: nodes, registrations, heartbeats, stale removals, tasks running, gRPC requests/latency/streams
- Shared protobuf definitions (`proto/`)
- SDK scaffolding (Rust, Go, Python, C)
- Systemd service units, Dockerfiles, Makefile

### Monitoring

- `internal/metrics/` package — Prometheus counters, gauges, histograms; gRPC unary/stream interceptors; method name sanitization to prevent cardinality explosion
- `/metrics` HTTP endpoint via `promhttp.Handler()`
- `/health` and `/api/v1/nodes` REST endpoints
