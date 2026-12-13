#!/usr/bin/env bash
# End-to-end check of pooled memory against real processes:
# start a control plane and an agent on this machine, stream a file into pooled
# RAM from one process with the SDK example, attach to that allocation from a
# second process, verify the digest, and release the lease.
#
# Used by CI; also runs locally after `make agent-dev control-plane sdk-example`.
#
#   ./scripts/e2e-pooled-memory.sh
#   SIZE=67108864 ./scripts/e2e-pooled-memory.sh   # bigger file
set -u -o pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

CP_BIN=${CP_BIN:-$ROOT/bin/control-plane}
AGENT_BIN=${AGENT_BIN:-$ROOT/target/debug/compute-agent}
EXAMPLE_BIN=${EXAMPLE_BIN:-$ROOT/bin/nmonit-example}

HTTP_ADDR=${HTTP_ADDR:-127.0.0.1:19080}
GRPC_ADDR=${GRPC_ADDR:-127.0.0.1:19000}
NODE_ADDR=${NODE_ADDR:-127.0.0.1:19101}
NODE_ID=${NODE_ID:-e2e-node}
API_KEY=${API_KEY:-e2e-key}
AGENT_TOKEN=${AGENT_TOKEN:-e2e-agent-token}
POOL_MAX_RAM=${POOL_MAX_RAM:-512M}
SIZE=${SIZE:-16777216}
BASE="http://${HTTP_ADDR}"

WORK=$(mktemp -d)
# Logs stay outside WORK when the caller wants to keep them (CI uploads them).
LOG_DIR=${E2E_LOG_DIR:-$WORK}
mkdir -p "${LOG_DIR}"
CP_LOG=$LOG_DIR/control-plane.log
AGENT_LOG=$LOG_DIR/agent.log
FILE=$WORK/payload.bin
CP_PID=""
AGENT_PID=""

cleanup() {
  [ -n "${AGENT_PID}" ] && kill "${AGENT_PID}" 2>/dev/null
  [ -n "${CP_PID}" ] && kill "${CP_PID}" 2>/dev/null
  wait 2>/dev/null
  rm -rf "${WORK}"
}
trap cleanup EXIT

fail() {
  echo "::error::$*"
  echo "--- control plane log ---"
  tail -30 "${CP_LOG}" 2>/dev/null
  echo "--- agent log ---"
  tail -30 "${AGENT_LOG}" 2>/dev/null
  exit 1
}

pass() { echo "ok - $*"; }
api() { curl -fsS -H "X-API-Key: ${API_KEY}" "$@"; }
leased() { api "${BASE}/api/v1/pool" | grep -o '"leased_ram_bytes":[0-9]*' | head -1 | cut -d: -f2; }

for bin in "${CP_BIN}" "${AGENT_BIN}" "${EXAMPLE_BIN}"; do
  [ -x "${bin}" ] || fail "missing ${bin} — run: make agent-dev control-plane sdk-example"
done

echo "### starting the control plane on ${HTTP_ADDR}"
"${CP_BIN}" \
  --http-addr "${HTTP_ADDR}" \
  --grpc-addr "${GRPC_ADDR}" \
  --api-key "${API_KEY}" \
  --agent-token "${AGENT_TOKEN}" \
  --log-level info >"${CP_LOG}" 2>&1 &
CP_PID=$!
for _ in $(seq 1 100); do
  curl -fsS "${BASE}/health" >/dev/null 2>&1 && break
  kill -0 "${CP_PID}" 2>/dev/null || fail "control plane exited during startup"
  sleep 0.2
done

echo "### starting the agent on ${NODE_ADDR}"
"${AGENT_BIN}" \
  --control-plane "http://${GRPC_ADDR}" \
  --node-id "${NODE_ID}" \
  --listen-addr "${NODE_ADDR}" \
  --advertise-addr "${NODE_ADDR}" \
  --agent-token "${AGENT_TOKEN}" \
  --pool-max-ram "${POOL_MAX_RAM}" \
  --cgroup-root "${WORK}/cgroups" \
  --log-level info >"${AGENT_LOG}" 2>&1 &
AGENT_PID=$!

# Placement reads free RAM from heartbeats, so wait until the node advertises room.
ready=""
for _ in $(seq 1 200); do
  free=$(api "${BASE}/api/v1/pool" 2>/dev/null | grep -o '"ram_free_bytes":[0-9]*' | head -1 | cut -d: -f2)
  if [ -n "${free}" ] && [ "${free}" -gt 1048576 ]; then ready=yes; break; fi
  kill -0 "${AGENT_PID}" 2>/dev/null || fail "agent exited before it was poolable"
  sleep 0.3
done
[ -n "${ready}" ] || fail "node never advertised pooled RAM"
pass "control plane and agent are up, node ${NODE_ID} has ${free} bytes to lend"

head -c "${SIZE}" /dev/urandom >"${FILE}"
FILE_SUM=$(sha256sum "${FILE}" | awk '{print $1}')

echo "### streaming ${SIZE} bytes into pooled RAM (process 1)"
"${EXAMPLE_BIN}" stream --server "${BASE}" --api-key "${API_KEY}" --file "${FILE}" >"${WORK}/stream.log" 2>&1 \
  || { cat "${WORK}/stream.log"; fail "stream failed"; }
cat "${WORK}/stream.log"
ALLOC=$(sed -n 's/.*--allocation \([0-9a-f-]*\) --length.*/\1/p' "${WORK}/stream.log")
STREAM_SUM=$(sed -n 's/^sha256 \(.*\)$/\1/p' "${WORK}/stream.log")
[ -n "${ALLOC}" ] || fail "stream did not report an allocation ID"
[ "${STREAM_SUM}" = "${FILE_SUM}" ] || fail "stream digest ${STREAM_SUM} != source ${FILE_SUM}"
pass "the file streamed into node ${NODE_ID}'s RAM as allocation ${ALLOC}"

held=$(leased)
[ "${held}" = "${SIZE}" ] || fail "expected ${SIZE} bytes leased, cluster reports ${held}"
pass "the writer exited and the ${SIZE}-byte lease is still held"

echo "### reading it back in a separate process"
"${EXAMPLE_BIN}" read --server "${BASE}" --api-key "${API_KEY}" \
  --allocation "${ALLOC}" --length "${SIZE}" --sha256 "${STREAM_SUM}" >"${WORK}/read.log" 2>&1 \
  || { cat "${WORK}/read.log"; fail "read from the second process failed"; }
cat "${WORK}/read.log"
grep -q "contents match" "${WORK}/read.log" || fail "read did not confirm the digest"
pass "a second process attached by ID and the bytes matched"

echo "### a wrong digest must fail"
if "${EXAMPLE_BIN}" read --server "${BASE}" --api-key "${API_KEY}" \
  --allocation "${ALLOC}" --length "${SIZE}" --sha256 deadbeef >"${WORK}/read-bad.log" 2>&1; then
  fail "read with a wrong sha256 exited 0"
fi
grep -q "sha256 mismatch" "${WORK}/read-bad.log" || { cat "${WORK}/read-bad.log"; fail "no mismatch reported"; }
pass "a wrong sha256 is reported and exits non-zero"

echo "### releasing the lease"
api -X DELETE "${BASE}/api/v1/allocations/${ALLOC}" >/dev/null || fail "could not free ${ALLOC}"
held=$(leased)
[ "${held}" = "0" ] || fail "lease still held after free: ${held} bytes"
pass "allocation freed, cluster holds no leases"

echo
echo "POOLED-MEMORY E2E PASSED"
