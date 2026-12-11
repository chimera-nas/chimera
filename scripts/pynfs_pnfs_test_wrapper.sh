#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: pynfs_pnfs_test_wrapper.sh <chimera_binary> <pynfs_dir> <flag_args...>
#        PNFS_TEST_SCRIPT=<script.py> pynfs_pnfs_test_wrapper.sh <chimera_binary> <pynfs_dir>
#
# Runs the pynfs NFSv4.1 flex-files (pNFS) suite against a chimera pNFS setup:
#   1. A chimera *data server* (plain memfs, data_server mode) on 127.0.0.1:2050
#   2. A chimera *metadata server* (pNFS enabled) on 127.0.0.1:2049 that
#      nfs-mounts the data server and steers file data to it.
#   3. pynfs testserver.py (minorversion 1) in the netns, with the given flags,
#      or, when PNFS_TEST_SCRIPT is set, that standalone pynfs-based script
#      (run as: <script> --host 127.0.0.1 --port 2049 --export share).

set -u

source "$(dirname "${BASH_SOURCE[0]}")/chimera_clientid_test_env.sh"

SAVED_LD_PRELOAD="${LD_PRELOAD:-}"
unset LD_PRELOAD

CHIMERA_BINARY=$1; shift
PYNFS_DIR=$1; shift
FLAG_ARGS="$*"

NETNS_NAME="pnfs_$$_$(date +%s%N)"
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/pnfs_session_XXXXXX")
DS_CONFIG="${SESSION_DIR}/ds.json"
MDS_CONFIG="${SESSION_DIR}/mds.json"
RESULTS_FILE="${SESSION_DIR}/results.json"
DS_LOG="${SESSION_DIR}/ds.log"
MDS_LOG="${SESSION_DIR}/mds.log"
DS_PID=""
MDS_PID=""

MDS_PORT=2049
DS_PORT=2050
PYNFS_TIMEOUT="${PYNFS_TIMEOUT:-60}"
PYNFS_NFS4_LEASE_TIME="${PYNFS_NFS4_LEASE_TIME:-5}"
PYNFS_NFS4_GRACE_TIME="${PYNFS_NFS4_GRACE_TIME:-10}"

# run_chimera <config> <log> <instance>: each daemon gets its own
# (Node ID, Instance), as the design requires of a pNFS data server.
run_chimera() {
    local cfg="$1" log="$2" instance="$3"
    chimera_clientid_test_env "$instance"   # a fresh supervisor grant per start
    if [ -n "${SAVED_LD_PRELOAD}" ]; then
        ip netns exec "${NETNS_NAME}" env LD_PRELOAD="${SAVED_LD_PRELOAD}" \
            "$CHIMERA_BINARY" -c "$cfg" >"$log" 2>&1 &
    else
        ip netns exec "${NETNS_NAME}" "$CHIMERA_BINARY" -c "$cfg" >"$log" 2>&1 &
    fi
    echo $!
}

cleanup() {
    for pid in "$MDS_PID" "$DS_PID"; do
        if [ -n "$pid" ]; then
            kill "$pid" 2>/dev/null || true
            for i in $(seq 1 150); do kill -0 "$pid" 2>/dev/null || break; sleep 0.02; done
            kill -9 "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    [ -f "$DS_LOG" ]  && { echo "=== Data server log (tail) ===";     tail -25 "$DS_LOG"; }
    [ -f "$MDS_LOG" ] && { echo "=== Metadata server log (tail) ==="; tail -40 "$MDS_LOG"; }
    ip netns delete "${NETNS_NAME}" 2>/dev/null || true
    rm -rf "$SESSION_DIR"
}
trap cleanup EXIT

cat > "$DS_CONFIG" << EOF
{
    "common": { "rcu_reclaim_threads": 4 },
    "server": { "threads": 2, "metrics_port": 9001,
                "protocols": { "nfs": { "enabled": true, "port": ${DS_PORT}, "data_server": true,
                    "versions": {
                        "3": { "external_portmap": true },
                        "4": { "lease_time": ${PYNFS_NFS4_LEASE_TIME},
                               "grace_time": ${PYNFS_NFS4_GRACE_TIME} } } } } },
    "filesystems": { "fs0": { "module": "memfs" } },
    "mounts": { "ds_data": { "module": "memfs", "path": "fs0" } },
    "exports": { "/ds_export": { "path": "/ds_data" } }
}
EOF

cat > "$MDS_CONFIG" << EOF
{
    "common": { "rcu_reclaim_threads": 4 },
    "server": {
        "threads": 4,
        "protocols": {
            "nfs": {
                "enabled": true,
                "versions": {
                    "3": { "external_portmap": false },
                    "4": {
                        "lease_time": ${PYNFS_NFS4_LEASE_TIME},
                        "grace_time": ${PYNFS_NFS4_GRACE_TIME},
                        "pnfs": { "enabled": true,
                                  "data_servers": [ { "tcp": "127.0.0.1:${DS_PORT}", "backing_path": "/ds0" } ] }
                    }
                }
            }
        }
    },
    "filesystems": { "fs0": { "module": "memfs" } },
    "mounts": {
        "share": { "module": "memfs", "path": "fs0" },
        "ds0":   { "module": "nfs", "path": "127.0.0.1:/ds_export", "options": "vers=4,port=${DS_PORT}" }
    },
    "exports": { "/share": { "path": "/share" } }
}
EOF

# Wait until a chimera daemon is genuinely ready: both its log says so and the
# NFS port accepts.  The port can start listening during protocol init -- before
# a metadata server has mounted the data server and resolved its backing root --
# so gating on the port alone races under load (the MDS appears "up" while it is
# still resolving /ds0).  Requiring "Server is ready." (logged only after the
# mount + backing-root resolution complete) closes that window.
wait_for_ready() {
    local port="$1" pid="$2" log="$3"
    for i in $(seq 1 500); do
        if grep -q "Server is ready." "$log" 2>/dev/null &&
           ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/127.0.0.1/${port}" 2>/dev/null; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || { echo "chimera (pid $pid) exited early" >&2; return 1; }
        sleep 0.02
    done
    echo "timed out waiting for 127.0.0.1:${port} to become ready" >&2; return 1
}

ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up

# The data server must be fully ready before the metadata server starts, since
# the MDS nfs-mounts it during its own startup.
DS_PID=$(run_chimera "$DS_CONFIG" "$DS_LOG" 1)
wait_for_ready "$DS_PORT" "$DS_PID" "$DS_LOG" || exit 1
echo "=== pNFS data server up on 127.0.0.1:${DS_PORT} ==="

# The MDS logs "backing root resolved" before "Server is ready.", so once it is
# ready the backing root is guaranteed resolved -- the grep below is then a hard
# confirmation rather than a racy probe.
MDS_PID=$(run_chimera "$MDS_CONFIG" "$MDS_LOG" 0)
wait_for_ready "$MDS_PORT" "$MDS_PID" "$MDS_LOG" || exit 1
grep -q "backing root resolved" "$MDS_LOG" || {
    echo "MDS did not resolve its data-server backing root:" >&2
    grep -iE "pNFS|backing|nfs|error" "$MDS_LOG" | tail -10 >&2; exit 1
}
echo "=== pNFS metadata server up on 127.0.0.1:${MDS_PORT} ==="

# PYTHONPATH includes pynfs root for shared modules (rpc, xdr).
export PYTHONPATH="${PYNFS_DIR}:${PYTHONPATH:-}"

if [ -n "${PNFS_TEST_SCRIPT:-}" ]; then
    timeout --foreground -k 5 "${PYNFS_TIMEOUT}" \
        ip netns exec "${NETNS_NAME}" env PYNFS_DIR="${PYNFS_DIR}" \
        python3 "${PNFS_TEST_SCRIPT}" --host 127.0.0.1 --port "${MDS_PORT}" --export share
    exit $?
fi

TESTSERVER="${PYNFS_DIR}/nfs4.1/testserver.py"
PYNFS_DEP_ARGS=(--force)
if [ "${PYNFS_RUNDEPS:-0}" = "1" ]; then
    PYNFS_DEP_ARGS=(--rundeps --force)
fi

timeout --foreground -k 5 "${PYNFS_TIMEOUT}" \
    ip netns exec "${NETNS_NAME}" python3 "${TESTSERVER}" 127.0.0.1:/share \
    --minorversion=1 --maketree "${PYNFS_DEP_ARGS[@]}" -v --json="${RESULTS_FILE}" $FLAG_ARGS
RC=$?

# Propagate a pynfs crash / connection error directly.
if [ "$RC" -ne 0 ]; then
    echo "=== pynfs exited non-zero (${RC}) ==="
    exit "$RC"
fi

# Otherwise fail iff the JSON results report any test failures.
if [ -f "$RESULTS_FILE" ]; then
    FAILURES=$(jq '.failures' "$RESULTS_FILE" 2>/dev/null)
    if [ "$FAILURES" != "0" ] && [ -n "$FAILURES" ]; then
        echo "=== pynfs reported ${FAILURES} flex test failure(s) ==="
        exit 1
    fi
else
    echo "=== pynfs results file not found ==="
    exit 1
fi

exit 0
