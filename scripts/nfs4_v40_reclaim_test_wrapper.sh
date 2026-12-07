#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: nfs4_v40_reclaim_test_wrapper.sh <chimera_binary> <pynfs_dir> <test.py>
#
# NFSv4.0 reclaim across a server crash (#1919): a reclaim (CLAIM_PREVIOUS)
# OPEN must not require OPEN_CONFIRM, and the reclaimed lock must hold.
#
# Two boots of one daemon over one persistent cairn store, in a network
# namespace: the store keeps both the file and the client's recovery record,
# so boot 2 opens grace for the client that was alive at the crash.  The
# client is driven by src/server/nfs/tests/nfs4_v40_reclaim.py on top of
# pynfs's nfs4.0 library.

set -u

source "$(dirname "${BASH_SOURCE[0]}")/chimera_clientid_test_env.sh"

SAVED_LD_PRELOAD="${LD_PRELOAD:-}"
unset LD_PRELOAD

CHIMERA_BINARY=$1; shift
PYNFS_DIR=$1; shift
TEST_PY=$1; shift

# lease 10 s: long enough that client A, renewed by the driver while it waits,
# never lapses into courtesy (B's conflicting LOCK would then cancel A's lease
# and the test would pass for the wrong reason).  grace 6 s: A has to get
# through netns exec, Python start-up and four round trips before the window
# closes, which a loaded CI runner can stretch to a couple of seconds.
LEASE_S=10
GRACE_S=6

NETNS_NAME="v40reclaim_$$_$(date +%s%N)"
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/v40reclaim_XXXXXX")
CONFIG_FILE="${SESSION_DIR}/chimera.json"
CAIRN_DIR="${SESSION_DIR}/cairn"
STATE_FILE="${SESSION_DIR}/client.json"
SCRIPT_DIR="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
CHIMERA_PID=""
CHIMERA_LOG=""
BOOT_N=0

cleanup() {
    if [ -n "$CHIMERA_PID" ]; then
        kill -9 "$CHIMERA_PID" 2>/dev/null || true
        wait "$CHIMERA_PID" 2>/dev/null || true
    fi
    for f in "${SESSION_DIR}"/chimera_*.log; do
        [ -f "$f" ] || continue
        echo "=== $(basename "$f") (last 60 lines) ==="
        tail -60 "$f"
    done
    ip netns delete "${NETNS_NAME}" 2>/dev/null || true
    rm -rf "$SESSION_DIR"
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*"
    exit 1
}

if [ ! -f "${PYNFS_DIR}/nfs4.0/nfs4lib.py" ]; then
    echo "pynfs not found at ${PYNFS_DIR}; skipping"
    exit 77
fi

# $1 = cairn initialize flag (true on the first boot, false afterwards).
generate_config() {
    cat > "$CONFIG_FILE" << EOF
{
    "common": {
        "rcu_reclaim_threads": 4
    },
    "server": {
        "threads": 4,
        "kv_module": "cairn",
        "vfs": {
            "cairn": {
                "config": {"initialize":$1,"path":"${CAIRN_DIR}"}
            }
        },
        "protocols": {
            "nfs": {
                "enabled": true,
                "versions": {
                    "3": { "external_portmap": false },
                    "4": { "lease_time": ${LEASE_S}, "grace_time": ${GRACE_S} }
                }
            }
        }
    },
    "filesystems": {
        "fs0": { "module": "cairn" }
    },
    "mounts": {
        "share": { "module": "cairn", "path": "fs0" }
    },
    "exports": {
        "/share": { "path": "/share" }
    }
}
EOF
}

start_chimera() {
    BOOT_N=$((BOOT_N + 1))
    CHIMERA_LOG="${SESSION_DIR}/chimera_${BOOT_N}.log"
    chimera_clientid_test_env   # a fresh supervisor grant per start
    if [ -n "${SAVED_LD_PRELOAD}" ]; then
        ip netns exec "${NETNS_NAME}" env LD_PRELOAD="${SAVED_LD_PRELOAD}" \
            "$CHIMERA_BINARY" -c "$CONFIG_FILE" >"$CHIMERA_LOG" 2>&1 &
    else
        ip netns exec "${NETNS_NAME}" "$CHIMERA_BINARY" -c "$CONFIG_FILE" \
            >"$CHIMERA_LOG" 2>&1 &
    fi
    CHIMERA_PID=$!
    for _ in $(seq 1 1500); do
        if grep -q "Server is ready." "$CHIMERA_LOG" &&
           ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/127.0.0.1/2049" 2>/dev/null; then
            return 0
        fi
        kill -0 "$CHIMERA_PID" 2>/dev/null || fail "boot ${BOOT_N}: daemon exited during startup"
        sleep 0.02
    done
    fail "boot ${BOOT_N}: NFS port never became ready"
}

# A crash, not a shutdown: the client state must be abandoned, not torn down.
crash_chimera() {
    kill -9 "$CHIMERA_PID" 2>/dev/null || true
    wait "$CHIMERA_PID" 2>/dev/null || true
    CHIMERA_PID=""
}

run_client() {
    local phase=$1
    timeout --foreground -k 5 120 \
        ip netns exec "${NETNS_NAME}" env PYNFS_DIR="${PYNFS_DIR}" \
        python3 "${TEST_PY}" --host 127.0.0.1 --export share \
        --phase "$phase" --state "$STATE_FILE"
    local rc=$?
    [ "$rc" -eq 0 ] || fail "client phase ${phase} exited ${rc}"
}

expect_log() {
    grep -qE "$1" "$CHIMERA_LOG" || fail "boot ${BOOT_N}: log lacks /$1/"
}

export PYTHONPATH="${SCRIPT_DIR}/pynfs_pycompat:${PYNFS_DIR}:${PYTHONPATH:-}"

ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up
ulimit -l unlimited
mkdir -p "$CAIRN_DIR"

# --- boot 1: A opens and locks reclaim.dat, then the server crashes under it.
generate_config true
start_chimera
run_client before
crash_chimera

# --- boot 2: A's record is reloaded and grace opens for it; A reclaims.
generate_config false
start_chimera
expect_log "cold-start load complete: 1 client record\(s\) reloaded, 0 stale record\(s\) purged, grace active"
run_client after
crash_chimera

echo "PASS: NFSv4.0 reclaim without OPEN_CONFIRM"
exit 0
