# Development Guide

## Prerequisites

- Go 1.25+
- Rust 1.95+
- Docker + Docker Compose (optional)
- OpenSSL (development certificates)
- buf (only when changing protobuf definitions)

## Build

```bash
make                 # agent, control plane, CLI
make agent           # Rust agent only
make control-plane   # Go control plane only
make cli             # Go CLI only
```

Generated Go protobuf code is checked in under `control-plane/gen/`; the Rust build generates its own bindings through `agent/build.rs`. Run `make proto` after changing a `.proto` file.

Without `buf`, the same Go stubs can be regenerated with `protoc` and the
`protoc-gen-go` / `protoc-gen-go-grpc` plugins:

```bash
cd control-plane
protoc -I ../proto \
  --go_out=. --go_opt=module=github.com/ParadoxFuzzle/control-plane \
  --go-grpc_out=. --go-grpc_opt=module=github.com/ParadoxFuzzle/control-plane \
  ../proto/compute/v1/*.proto
```

### Building the agent for another machine

A cross-built binary is linked against the build host's glibc, which is often
newer than the node's. If the agent fails with `version 'GLIBC_2.39' not found`,
build it on the node itself (Rust 1.95+, `gcc`):

```bash
rsync -a Cargo.toml Cargo.lock agent proto <node>:~/nmonit-build/
ssh <node> 'cd ~/nmonit-build && ~/.cargo/bin/cargo build --release -p compute-agent'
```

## Test and lint

```bash
make test
make lint
```

`make test` runs:

```bash
cd control-plane && go test -race -count=1 ./...
cd cli && go test -race -count=1 ./...
cargo test -p compute-agent
```

## End-to-end check

```bash
make e2e-pooled-memory
```

This builds the agent, the control plane and the SDK example, starts a control
plane and an agent on ephemeral ports, streams a 16 MiB file into pooled RAM with
the example's `stream` mode, attaches to that allocation from a second process,
verifies the SHA-256, checks that the lease is held while the writer is gone and
released after `free`, and asserts that a wrong digest is rejected. CI runs the
same script in the `pooled-memory-e2e` job, so a change that breaks remote
allocation or streaming fails there too. `SIZE=67108864 make e2e-pooled-memory`
uses a larger file; `scripts/e2e-pooled-memory.sh` takes the ports and binary
paths as environment variables.

## Local run

```bash
./bin/control-plane --bootstrap --api-key dev-key --agent-token dev-agent-token
./target/release/compute-agent --control-plane http://localhost:9000 --agent-token dev-agent-token
./bin/compute --server http://localhost:8080 --api-key dev-key status
./bin/compute --server http://localhost:8080 --api-key dev-key pool
```

With the defaults the agent also listens on `0.0.0.0:9100` and advertises its
LAN address, so the control plane can run tasks on it and reserve its RAM/VRAM.
Use `--listen-addr`, `--advertise-addr`, `--pool-max-ram` and `--pool-max-vram`
to change that. `scripts/start-cluster.sh` starts a control plane on the host
plus an agent on a remote node over SSH.

## Development Compose stack

```bash
docker compose --profile dev up -d
```

Services:

- control plane: `http://localhost:8080`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (`admin / admin`, development only)

The development profile is plaintext and unauthenticated.

## Production Compose overlay

```bash
cp .env.example .env
# Replace NMONIT_API_KEY, NMONIT_AGENT_TOKEN, GRAFANA_ADMIN_USER,
# and GRAFANA_ADMIN_PASSWORD with non-placeholder values.
openssl rand -hex 32   # use for the API key and agent token

bash scripts/gen-certs.sh deploy/certs

docker compose \
  -f docker-compose.yml \
  -f docker-compose.prod.yml \
  --profile prod up -d
```

The overlay:

- Requires all four values above; Compose refuses to start if any are missing.
- Enables TLS and `--require-tls`.
- Requires the REST API key and agent token.
- Scrapes metrics over HTTPS with the API key supplied as a Docker secret.
- Requires explicit Grafana admin credentials; there is no default password.
- Binds Prometheus and Grafana to `127.0.0.1`.

## Certificates

```bash
bash scripts/gen-certs.sh [output_dir]
```

The default output is `deploy/certs/`. The script creates a CA, a control-plane server certificate, and an agent client certificate for mTLS. Production deployments should use certificates from their own CA rather than the development script.

## CLI environment variables

- `NMONIT_SERVER` — REST base URL
- `NMONIT_API_KEY` — REST API key
- `NMONIT_CA_CERT` — CA certificate for HTTPS

Flags override the environment.

## Releasing the binaries

```bash
git tag -a v0.3.0 -m "nmonit v0.3.0"
git push origin v0.3.0
```

`.github/workflows/release.yml` builds `compute-agent` for linux amd64 and arm64
and `compute` for linux/darwin on amd64/arm64, writes `SHA256SUMS.txt`, and
attaches all of it to the GitHub Release for the tag. Pushing a tag again (or
running the workflow by hand with an existing tag) replaces the assets in place
instead of failing.

Bump the versions before tagging, since the binaries report them:
`[workspace.package] version` and `agent/Cargo.toml` for the agent, and the
`version` variable in `cli/cmd/compute/main.go` for the CLI (the release build
also passes `-X main.version`, but the default should match).

## Releasing the Go SDK

The SDK is its own module (`sdk/go/nmonit`), so it is versioned with a
path-prefixed tag, separate from the repo's own `v0.x.y` release tags:

```bash
git tag -a sdk/go/nmonit/v0.1.0 -m "nmonit Go SDK v0.1.0"
git push origin sdk/go/nmonit/v0.1.0
```

The tag must be semver and must point at a commit whose
`sdk/go/nmonit/go.mod` declares the module path, otherwise `go get` cannot
resolve the prefix to that directory. `proxy.golang.org` serves the tag on the
first request; check what consumers will see with:

```bash
go list -m -versions github.com/ParadoxFuzzle/nmonit/sdk/go/nmonit
```

Bump the module version for SDK changes — a breaking API change needs a new
major (`sdk/go/nmonit/v2.0.0`), while the binaries keep their own repo tags.

## Useful commands

```bash
# Dev logs
docker compose --profile dev logs -f control-plane

# Prod logs
docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile prod logs -f control-plane-prod

# Rebuild dev stack
docker compose --profile dev up -d --build

# Tear down
docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile prod down

# Check metrics
curl -H "X-API-Key: $NMONIT_API_KEY" -k https://localhost:8080/metrics
```
