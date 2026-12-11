#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: nfs4_clientid_allocator_test_wrapper.sh <chimera_binary> <pynfs_dir> <test_script>
#
# NFSv4 client ID allocator, end to end: runs one daemon per scenario in a
# network namespace and drives it with pynfs's NFSv4.0 client
# (src/server/nfs/tests/nfs4_clientid_allocator_e2e.py):
#
#   default     no grant and no allocator config   -> NFSv4 not offered
#   type1       CHIMERA_NODE_ID=42 INSTANCE=0 GENERATION=105 -> Type 1 IDs
#   coalesce    "test" backend, 400 ms per allocation -> retransmit coalescing
#   disconnect  "test" backend: the client dies while its allocation (and a
#               coalesced retransmission) is pending -> owner served after
#   shutdown    "test" backend, 2 s per allocation: SIGTERM while a request
#               and a coalesced retransmission are pending -> clean exit
#
# Each scenario also checks the portmapper's NFS v4 entry and the
# chimera_nfs4_offered / client ID allocator metrics.
#
# Then a grant that was configured but is unusable must stop the daemon at
# startup (exit 1, the reason logged), never leave it running without NFSv4:
# an incomplete or non-decimal set of variables, a config the allocator
# rejects (Node ID 0, a typo'd key), config and variables together, the
# "test" backend without the test suite's CHIMERA_CLIENTID_TEST_BACKEND=1, and
# a Type 2 allocator when no loaded VFS module supplies an epoch source.
#
# Unlike the other wrappers this one does not use chimera_clientid_test_env:
# each scenario sets (or withholds) the grant itself.

set -u

SAVED_LD_PRELOAD="${LD_PRELOAD:-}"
unset LD_PRELOAD

CHIMERA_BINARY=$1; shift
PYNFS_DIR=$1; shift
TEST_SCRIPT=$1; shift

NETNS_NAME="clidalloc_$$_$(date +%s%N)"
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/clidalloc_session_XXXXXX")
PYCOMPAT_DIR="${SESSION_DIR}/pycompat"
CHIMERA_PID=""
TEST_TIMEOUT="${CLIDALLOC_TIMEOUT:-120}"

stop_chimera() {
    if [ -n "$CHIMERA_PID" ]; then
        kill -TERM "$CHIMERA_PID" 2>/dev/null || true
        for i in $(seq 1 150); do
            kill -0 "$CHIMERA_PID" 2>/dev/null || break
            sleep 0.02
        done
        kill -9 "$CHIMERA_PID" 2>/dev/null || true
        wait "$CHIMERA_PID" 2>/dev/null || true
        CHIMERA_PID=""
    fi
}

cleanup() {
    stop_chimera
    ip netns delete "${NETNS_NAME}" 2>/dev/null || true
    rm -rf "$SESSION_DIR"
}
trap cleanup EXIT

if [ ! -f "${PYNFS_DIR}/nfs4.0/nfs4lib.py" ]; then
    echo "pynfs not found at ${PYNFS_DIR}; skipping"
    exit 77
fi

# write_config <file> <extra members of server.protocols.nfs.versions.4, may be empty>
write_config() {
    cat > "$1" << EOF
{
    "common": { "rcu_reclaim_threads": 4 },
    "server": {
        "threads": 4,
        "protocols": {
            "nfs": {
                "enabled": true,
                "versions": {
                    "3": { "external_portmap": false },
                    "4": { "grace_time": 1$2 }
                }
            }
        }
    },
    "filesystems": { "fs0": { "module": "memfs" } },
    "mounts": { "share": { "module": "memfs", "path": "fs0" } },
    "exports": { "/share": { "path": "/share" } }
}
EOF
}

ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up
ulimit -l unlimited

mkdir -p "${PYCOMPAT_DIR}"
cat > "${PYCOMPAT_DIR}/sitecustomize.py" <<'EOF'
try:
    from xdrlib3 import Packer
except ImportError:
    Packer = None

if Packer is not None:
    _pack_string = Packer.pack_string

    def _chimera_pack_string(self, s):
        if isinstance(s, str):
            s = s.encode()
        return _pack_string(self, s)

    Packer.pack_string = _chimera_pack_string
EOF
export PYTHONPATH="${PYCOMPAT_DIR}:${PYNFS_DIR}:${PYTHONPATH:-}"
export PYNFS_DIR

# run_scenario <name> <extra versions.4 members> <log line that must appear> [env...]
run_scenario() {
    local scenario=$1 extra=$2 must=$3; shift 3
    local config="${SESSION_DIR}/${scenario}.json"
    local log="${SESSION_DIR}/chimera.${scenario}.log"

    write_config "$config" "$extra"
    if [ -n "${SAVED_LD_PRELOAD}" ]; then
        ip netns exec "${NETNS_NAME}" env "$@" LD_PRELOAD="${SAVED_LD_PRELOAD}" \
            "$CHIMERA_BINARY" -c "$config" > "$log" 2>&1 &
    else
        ip netns exec "${NETNS_NAME}" env "$@" \
            "$CHIMERA_BINARY" -c "$config" > "$log" 2>&1 &
    fi
    CHIMERA_PID=$!

    for i in $(seq 1 1500); do
        if grep -q "Server is ready." "$log" &&
           ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/127.0.0.1/2049" 2>/dev/null; then
            break
        fi
        if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
            echo "chimera daemon exited prematurely (${scenario})"
            cat "$log"
            exit 1
        fi
        sleep 0.02
    done
    sleep 2

    if ! grep -q "$must" "$log"; then
        echo "FAIL (${scenario}): log line not found: ${must}"
        cat "$log"
        exit 1
    fi

    local expect=0x0
    [ "$scenario" = "type1" ] && expect=0x102a000069000001

    ip netns exec "${NETNS_NAME}" timeout "${TEST_TIMEOUT}" \
        python3 "$TEST_SCRIPT" --host 127.0.0.1 --port 2049 --export share \
            --scenario "$scenario" --expect "$expect"
    local rc=$?

    # Metrics: chimera_nfs4_offered says whether NFSv4 is offered, and once
    # the lease sweeper (1 Hz) has run, the allocator counters show the IDs
    # this scenario was issued.
    if [ "$rc" = "0" ]; then
        local offered=1 issued=""
        case "$scenario" in
            default) offered=0 ;;
            type1) issued=2 ;;
        esac
        sleep 2
        local metrics
        metrics=$(ip netns exec "${NETNS_NAME}" curl -s "http://127.0.0.1:9000/metrics")
        if ! echo "$metrics" | grep -qxE "chimera_nfs4_offered(\{\})? ${offered}"; then
            echo "FAIL (${scenario}): expected chimera_nfs4_offered ${offered}"
            echo "$metrics" | grep "chimera_nfs4" || true
            rc=1
        elif [ -n "$issued" ] &&
             ! echo "$metrics" | grep -qx "chimera_nfs4_clientid_allocator{stat=\"issued\"} ${issued}"; then
            echo "FAIL (${scenario}): expected ${issued} issued client IDs in metrics"
            echo "$metrics" | grep "chimera_nfs4" || true
            rc=1
        else
            echo "    metrics: chimera_nfs4_offered ${offered}${issued:+, issued ${issued}}  ok"
        fi
    fi

    stop_chimera
    if [ "$rc" != "0" ]; then
        echo "=== ${scenario} failed (rc ${rc}) ==="
        cat "$log"
        exit 1
    fi
}

run_scenario default "" "No NFSv4 client ID namespace"
run_scenario type1 "" "Type 1 (supervisor grant) node 42 instance 0" \
    CHIMERA_NODE_ID=42 CHIMERA_INSTANCE=0 CHIMERA_GENERATION=105
run_scenario coalesce ',
        "clientid_allocator": { "schema": 1, "backend": "test", "type": 1,
            "kwargs": { "version": 0, "node_id": 7, "instance": 0, "generation": 3,
                        "delay_us": 400000 } }' "Type 1 (supervisor grant) node 7" \
    CHIMERA_CLIENTID_TEST_BACKEND=1

run_scenario disconnect ',
        "clientid_allocator": { "schema": 1, "backend": "test", "type": 1,
            "kwargs": { "version": 0, "node_id": 8, "instance": 0, "generation": 3,
                        "delay_us": 400000 } }' "Type 1 (supervisor grant) node 8" \
    CHIMERA_CLIENTID_TEST_BACKEND=1

# Shutdown while allocations are pending: a SETCLIENTID and a coalesced
# retransmission wait in a slow allocator when the daemon is told to stop.
# Shutdown must stop admissions, complete what was admitted, and exit cleanly
# (under ASan: no use-after-free, no leak report, no "still pending").
echo "scenario shutdown"
SHUT_CONFIG="${SESSION_DIR}/shutdown.json"
SHUT_LOG="${SESSION_DIR}/chimera.shutdown.log"
write_config "$SHUT_CONFIG" ',
        "clientid_allocator": { "schema": 1, "backend": "test", "type": 1,
            "kwargs": { "version": 0, "node_id": 9, "instance": 0, "generation": 3,
                        "delay_us": 2000000 } }'
if [ -n "${SAVED_LD_PRELOAD}" ]; then
    ip netns exec "${NETNS_NAME}" env CHIMERA_CLIENTID_TEST_BACKEND=1 \
        LD_PRELOAD="${SAVED_LD_PRELOAD}" \
        "$CHIMERA_BINARY" -c "$SHUT_CONFIG" > "$SHUT_LOG" 2>&1 &
else
    ip netns exec "${NETNS_NAME}" env CHIMERA_CLIENTID_TEST_BACKEND=1 \
        "$CHIMERA_BINARY" -c "$SHUT_CONFIG" > "$SHUT_LOG" 2>&1 &
fi
CHIMERA_PID=$!
for i in $(seq 1 1500); do
    if grep -q "Server is ready." "$SHUT_LOG" &&
       ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/127.0.0.1/2049" 2>/dev/null; then
        break
    fi
    kill -0 "$CHIMERA_PID" 2>/dev/null || { echo "chimera exited prematurely (shutdown)"; cat "$SHUT_LOG"; exit 1; }
    sleep 0.02
done
HANG_OUT="${SESSION_DIR}/hang.out"
ip netns exec "${NETNS_NAME}" timeout 30 python3 "$TEST_SCRIPT" --host 127.0.0.1 \
    --port 2049 --export share --scenario hang > "$HANG_OUT" 2>&1 &
HANG_PID=$!
for i in $(seq 1 250); do
    grep -q "requests sent" "$HANG_OUT" 2>/dev/null && break
    sleep 0.02
done
sleep 0.2
grep -q "requests sent" "$HANG_OUT" || { echo "FAIL (shutdown): requests not sent"; cat "$HANG_OUT"; exit 1; }
kill -TERM "$CHIMERA_PID"
SHUT_RC=124
for i in $(seq 1 1000); do
    if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
        wait "$CHIMERA_PID"; SHUT_RC=$?
        break
    fi
    sleep 0.02
done
[ "$SHUT_RC" = "124" ] || CHIMERA_PID=""
kill "$HANG_PID" 2>/dev/null; wait "$HANG_PID" 2>/dev/null
if [ "$SHUT_RC" != "0" ] ||
   ! grep -q "Server shutdown complete." "$SHUT_LOG" ||
   grep -qE "AddressSanitizer|LeakSanitizer|still pending" "$SHUT_LOG"; then
    echo "FAIL (shutdown): daemon did not shut down cleanly with allocations pending (rc ${SHUT_RC})"
    cat "$SHUT_LOG"
    exit 1
fi
echo "    clean shutdown with a pending allocation and a coalesced waiter  ok"

# expect_refusal <name> <extra versions.4 members> <log line that must appear> [env...]
# The daemon must exit 1 at startup with the reason logged, and never report
# itself ready.
expect_refusal() {
    local name=$1 extra=$2 must=$3; shift 3
    local config="${SESSION_DIR}/refuse_${name}.json"
    local log="${SESSION_DIR}/chimera.refuse_${name}.log"
    local pid rc=124

    write_config "$config" "$extra"
    if [ -n "${SAVED_LD_PRELOAD}" ]; then
        ip netns exec "${NETNS_NAME}" env "$@" LD_PRELOAD="${SAVED_LD_PRELOAD}" \
            "$CHIMERA_BINARY" -c "$config" > "$log" 2>&1 &
    else
        ip netns exec "${NETNS_NAME}" env "$@" \
            "$CHIMERA_BINARY" -c "$config" > "$log" 2>&1 &
    fi
    pid=$!
    for i in $(seq 1 1500); do
        if ! kill -0 "$pid" 2>/dev/null; then
            wait "$pid"; rc=$?
            break
        fi
        sleep 0.02
    done
    if [ "$rc" = "124" ]; then
        kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
    fi
    if [ "$rc" != "1" ] || ! grep -q "$must" "$log" ||
       grep -q "Server is ready." "$log"; then
        echo "FAIL (refuse ${name}): expected exit 1 and \"${must}\" (rc ${rc})"
        cat "$log"
        exit 1
    fi
    echo "    refuses to start: ${name}  ok"
}

echo "scenario refusals"
GOOD_T1=',
        "clientid_allocator": { "schema": 1, "backend": "local", "type": 1,
            "kwargs": { "version": 0, "node_id": 7, "instance": 0, "generation": 3 } }'
expect_refusal partial_env "" "must all be set to decimal" CHIMERA_NODE_ID=42
expect_refusal non_decimal "" "must all be set to decimal" \
    CHIMERA_NODE_ID=42 CHIMERA_INSTANCE=0 CHIMERA_GENERATION=12a
expect_refusal node_zero ',
        "clientid_allocator": { "schema": 1, "backend": "local", "type": 1,
            "kwargs": { "version": 0, "node_id": 0, "instance": 0, "generation": 3 } }' \
    "configuration rejected"
expect_refusal typo_key ',
        "clientid_allocator": { "schema": 1, "backend": "local", "type": 1,
            "kwargs": { "version": 0, "node_id": 7, "instnce": 0, "generation": 3 } }' \
    "configuration rejected"
expect_refusal config_and_env "$GOOD_T1" "are both set" \
    CHIMERA_NODE_ID=42 CHIMERA_INSTANCE=0 CHIMERA_GENERATION=105
expect_refusal test_backend_no_optin ',
        "clientid_allocator": { "schema": 1, "backend": "test", "type": 1,
            "kwargs": { "version": 0, "node_id": 7, "instance": 0, "generation": 3 } }' \
    "for the test suite only"
# Type 2 takes its epoch from a VFS module; memfs supplies none.
expect_refusal type2_no_epoch_source ',
        "clientid_allocator": { "schema": 1, "backend": "local", "type": 2,
            "kwargs": { "node_id": 7 } }' \
    "supplies an epoch source"

echo "all allocator scenarios passed"
exit 0
