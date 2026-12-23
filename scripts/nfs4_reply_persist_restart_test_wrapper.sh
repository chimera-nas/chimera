#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: nfs4_reply_persist_restart_test_wrapper.sh <chimera_binary> <pynfs_dir> <client.py> [create|write|pending|deadline_late_put|deadline_late_put_after_advance|backchan]
#
# A cachethis reply on a persistent NFSv4.1 session must be durable before the
# client can see it.  One daemon (server.kv_module = cairn, nfs4_drc = true) is
# SIGKILLed the instant the client has the reply, restarted over the same
# store, and the client retransmits the same slot / seqid on a new connection.
# A correct server replays the reply byte for byte; one that sent the reply
# before its reply-cache write was durable re-executes the operation.
#
# The daemon logs are scanned after every phase for sanitizer reports, and the
# preload shim's marker line is required in each boot's log when it is in use.
#
# Mode "pending" is one boot with no kill, run with the reply-record put delayed
# (CHIMERA_TEST_DRC_PUT_DELAY_MS): a retransmit that arrives while the reply is
# held for its write must be answered NFS4ERR_DELAY, and replayed afterwards.
#
# Mode "deadline_late_put" delays the put past the persist deadline: the reply
# goes out at the deadline, the put lands late, the client's next request must
# delete that record, and after a SIGKILL and restart a request at seqid+2 must
# not be answered NFS4ERR_SEQ_MISORDERED by a stale record.  Takes about 15 s.
#
# Mode "deadline_late_put_after_advance" is the same, but the client advances the
# slot right after the deadline reply, before the put lands, so the advance's
# delete runs before the record exists; the late put must be deleted by its own
# completion.  Takes about 15 s.
#
# Mode "backchan" restarts the daemon between a session created with
# CONN_BACK_CHAN and one created without: after the restart the first must be
# told its back channel is down (SEQ4_STATUS_CB_PATH_DOWN_SESSION) until a
# back channel is bound again, the second must not be told.
#
# The race is real: the kill lands after the reply is read but the put may
# already have completed, so on a server without the fix a single run can pass.

set -u

source "$(dirname "${BASH_SOURCE[0]}")/chimera_clientid_test_env.sh"

SAVED_LD_PRELOAD="${LD_PRELOAD:-}"
unset LD_PRELOAD

CHIMERA_BINARY=$1; shift
PYNFS_DIR=$1; shift
CLIENT_PY=$1; shift
MODE=${1:-create}

NETNS_NAME="replay_persist_$$_$(date +%s%N)"
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/replay_persist_XXXXXX")
CONFIG_FILE="${SESSION_DIR}/chimera.json"
CAIRN_DIR="${SESSION_DIR}/cairn"
STATE_FILE="${SESSION_DIR}/client_state.json"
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
        echo "=== $(basename "$f") (last 15 lines) ==="
        tail -15 "$f"
    done
    ip netns delete "${NETNS_NAME}" 2>/dev/null || true
    rm -rf "$SESSION_DIR"
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*"
    exit 1
}

# A daemon that crashed or hit a sanitizer report passes a test that only looks
# at the store, so every boot's log is scanned.
check_logs() {
    local f
    for f in "${SESSION_DIR}"/chimera_*.log; do
        [ -f "$f" ] || continue
        if grep -qE 'AddressSanitizer|LeakSanitizer|runtime error' "$f"; then
            grep -E -m5 'AddressSanitizer|LeakSanitizer|runtime error' "$f"
            fail "$(basename "$f"): the daemon reported a sanitizer error"
        fi
    done
}

# $1 = the daemon's status after it was SIGKILLed: 137 and nothing else.
check_killed() {
    [ "$1" -eq 137 ] || fail "the daemon ended with status $1, not by the test's SIGKILL"
}

# $1 = cairn initialize flag (true on the first boot, false afterwards).
generate_config() {
    cat > "$CONFIG_FILE" << EOT
{
    "common": {
        "rcu_reclaim_threads": 4
    },
    "server": {
        "threads": 4,
        "delegation_threads": 4,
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
                    "4": { "drc": true }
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
EOT
}

start_chimera() {
    BOOT_N=$((BOOT_N + 1))
    CHIMERA_LOG="${SESSION_DIR}/chimera_${BOOT_N}.log"
    chimera_clientid_test_env   # a fresh supervisor grant per start
    # CHIMERA_TEST_DRC_HOOKS_PRELOAD: the shim that arms the DRC test hooks
    # from CHIMERA_TEST_DRC_PUT_* (src/server/nfs/tests/nfs4_drc_hooks_preload.c).
    local preload="${SAVED_LD_PRELOAD}"
    if [ -n "${CHIMERA_TEST_DRC_HOOKS_PRELOAD:-}" ]; then
        # The ASan runtime must be first in the initial library list.
        local asan
        asan=$(ldd "$CHIMERA_BINARY" | awk '/libasan/ {print $3; exit}')
        preload="${asan}${asan:+:}${preload:+${preload}:}${CHIMERA_TEST_DRC_HOOKS_PRELOAD}"
    fi
    if [ -n "${preload}" ]; then
        ip netns exec "${NETNS_NAME}" env LD_PRELOAD="${preload}" \
            "$CHIMERA_BINARY" -c "$CONFIG_FILE" >"$CHIMERA_LOG" 2>&1 &
    else
        ip netns exec "${NETNS_NAME}" "$CHIMERA_BINARY" -c "$CONFIG_FILE" \
            >"$CHIMERA_LOG" 2>&1 &
    fi
    CHIMERA_PID=$!
    for _ in $(seq 1 500); do
        if grep -q "Server is ready." "$CHIMERA_LOG" &&
           ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/127.0.0.1/2049" 2>/dev/null; then
            if [ -n "${CHIMERA_TEST_DRC_HOOKS_PRELOAD:-}" ]; then
                grep -q "^nfs4_drc_hooks_preload: " "$CHIMERA_LOG" ||
                    fail "boot ${BOOT_N}: the DRC test hooks shim did not load"
            fi
            return 0
        fi
        kill -0 "$CHIMERA_PID" 2>/dev/null || fail "boot ${BOOT_N}: daemon exited during startup"
        sleep 0.02
    done
    fail "boot ${BOOT_N}: NFS port never became ready"
}

run_client() {
    timeout --foreground -k 5 60 \
        ip netns exec "${NETNS_NAME}" env PYNFS_DIR="${PYNFS_DIR}" \
        python3 "${CLIENT_PY}" --host 127.0.0.1 --export share \
        --mode "$(case $MODE in pending|deadline_late_put|deadline_late_put_after_advance|backchan) echo create;; *) echo $MODE;; esac)" --state "$STATE_FILE" "$@"
}

export PYTHONPATH="${SCRIPT_DIR}/pynfs_pycompat:${PYNFS_DIR}:${PYTHONPATH:-}"

case "$MODE" in create|write|pending|deadline_late_put|deadline_late_put_after_advance|backchan) ;; *) fail "mode must be create, write, pending, deadline_late_put, deadline_late_put_after_advance or backchan" ;; esac

ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up
ulimit -l unlimited
mkdir -p "$CAIRN_DIR"

if [ "$MODE" = pending ]; then
    generate_config true
    start_chimera
    run_client --phase pending --pause 1 || fail "retransmit during the record write"
    kill -0 "$CHIMERA_PID" 2>/dev/null || fail "the daemon is not running after the pending phase"
    check_logs
    echo "PASS: reply persist pending (${MODE})"
    exit 0
fi

if [ "$MODE" = backchan ]; then
    generate_config true
    start_chimera
    run_client --phase backchan_send --kill-pid "$CHIMERA_PID" || fail "backchan send phase failed"
    wait "$CHIMERA_PID" 2>/dev/null
    check_killed $?
    CHIMERA_PID=""
    check_logs
    generate_config false
    start_chimera
    run_client --phase backchan_check || fail "restored back channel state is wrong"
    kill -0 "$CHIMERA_PID" 2>/dev/null || fail "the daemon is not running after the backchan check"
    check_logs
    echo "PASS: reply persist backchan"
    exit 0
fi

if [ "$MODE" = deadline_late_put ] || [ "$MODE" = deadline_late_put_after_advance ]; then
    EARLY=""
    [ "$MODE" = deadline_late_put_after_advance ] && EARLY="--advance-early"
    generate_config true
    start_chimera
    run_client --phase deadline $EARLY --kill-pid "$CHIMERA_PID" || fail "deadline phase failed"
    wait "$CHIMERA_PID" 2>/dev/null
    check_killed $?
    CHIMERA_PID=""
    check_logs
    generate_config false
    start_chimera
    run_client --phase resync || fail "stale reply record after the restart"
    kill -0 "$CHIMERA_PID" 2>/dev/null || fail "the daemon is not running after the resync phase"
    check_logs
    echo "PASS: reply persist deadline (${MODE})"
    exit 0
fi

# --- boot 1: the client kills the daemon (SIGKILL, no shutdown) the instant it
# has read the cachethis reply -------------------------------------------
generate_config true
start_chimera
run_client --phase send --kill-pid "$CHIMERA_PID" || fail "send phase failed"
wait "$CHIMERA_PID" 2>/dev/null
check_killed $?
CHIMERA_PID=""
check_logs

# --- boot 2: same store; the retransmit must be replayed ---------------------
generate_config false
start_chimera
run_client --phase retransmit || fail "retransmit was not replayed (mode ${MODE})"
kill -0 "$CHIMERA_PID" 2>/dev/null || fail "the daemon is not running after the retransmit phase"
check_logs

echo "PASS: reply persist restart (${MODE})"
exit 0
