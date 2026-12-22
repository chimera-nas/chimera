#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: kvm_nfs_trunking_test_wrapper.sh <vmlinuz> <rootfs.qcow2> <chimera_binary>
#
# Server identity and session trunking, against the real Linux NFS client.  The
# client treats two server addresses as one server (shared client ID state,
# eligible for session trunking) when EXCHANGE_ID returns the same server owner
# major ID and server scope (RFC 8881 sec 2.10.5).  Two cases:
#
#   1. Two chimera instances with DIFFERENT owner major IDs and scopes, at two
#      server addresses (10.0.0.1:2049 and 10.0.0.1:2050), mounted by one
#      client: the client must NOT coalesce them -- two distinct servers.
#   2. ONE chimera instance reachable at two addresses (10.0.0.1 and 10.0.0.3,
#      same port): the client must trunk them -- one server.
#
# The Linux client coalesces two mounts only when the client IDs the servers
# return are equal as well as the server owner (nfs4_match_client), and a
# mount's first EXCHANGE_ID is followed by a second one that sets the client ID
# it keeps.  Case 1 therefore starts both instances with the same client ID
# allocator settings, and primes the second one with a throwaway NFSv4.0 mount
# so that its first EXCHANGE_ID returns the ID the first mount ended up with.
# With identical identities the client then trunks the two instances, which this
# test would report as a failure (a mutant run in December 2026 confirmed it).
# The identity fields themselves are also asserted at the wire in
# nfs4_identity_limits_probe.
#
# The client's view comes from /proc/fs/nfsfs/servers, which lists the
# nfs_client behind each mount.  A trunked second mount shares the first's
# client, so the distinct (server, port) pairs there number 1; two unrelated
# servers number 2.

set -u

# NFSv4 is offered only with a supervisor grant; the tests stand in for the
# supervisor (see the helper).
source "$(dirname "${BASH_SOURCE[0]}")/../scripts/chimera_clientid_test_env.sh"

ARCH=$(uname -m)
if [ "$ARCH" = "aarch64" ]; then
    QEMU_BIN="qemu-system-aarch64"
    QEMU_MACHINE="-machine virt"
    QEMU_CONSOLE="ttyAMA0"
else
    QEMU_BIN="qemu-system-x86_64"
    QEMU_MACHINE="-M microvm,acpi=on,rtc=on,pit=on,pcie=on"
    QEMU_CONSOLE="ttyS0"
fi

# Upper bound on a single guest, enforced by a process that is not this shell
# (see kvm_nfs_multinode_test_wrapper.sh for why).
KVM_QEMU_DEADLINE="${KVM_QEMU_DEADLINE:-2400}"

VMLINUZ=$1; shift
ROOTFS=$1; shift
CHIMERA_BINARY=$1; shift

NETNS_NAME="kvm_nfstr_$$_$(date +%s%N)"
TAP_NAME="tapt_$$"
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/kvm_nfstr_session_XXXXXX")
CHIMERA_PIDS=""

stop_chimera() {
    local pid
    for pid in $CHIMERA_PIDS; do
        kill "$pid" 2>/dev/null || true
    done
    for pid in $CHIMERA_PIDS; do
        for i in $(seq 1 200); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.02
        done
        kill -9 "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    CHIMERA_PIDS=""
}

cleanup() {
    stop_chimera
    ip netns delete "${NETNS_NAME}" 2>/dev/null || true
    rm -rf "$SESSION_DIR"
    # Reclaim the guest: walk this shell's own descendants (qemu sits under
    # timeout(1)) and collect the whole tree before killing any of it.
    kvm_tree=""
    kvm_frontier="$(pgrep -P $$ 2>/dev/null)"
    while [ -n "${kvm_frontier}" ]; do
        kvm_tree="${kvm_tree} ${kvm_frontier}"
        kvm_next=""
        for kvm_p in ${kvm_frontier}; do
            kvm_next="${kvm_next} $(pgrep -P "${kvm_p}" 2>/dev/null)"
        done
        kvm_frontier="${kvm_next}"
    done
    for kvm_p in ${kvm_tree}; do
        kill -TERM "${kvm_p}" 2>/dev/null || true
    done
}
trap cleanup EXIT

# Write a memfs, NFSv4-only config.  $1 = file, $2 = NFS port, $3 = server scope,
# $4 = owner major id.  The metrics port follows the NFS port so two instances
# do not collide on the default 9000.  NFSv3 is off so a second instance needs no portmap, MOUNT,
# NLM or NSM ports.
generate_config() {
    cat > "$1" << EOF
{
    "common": { "rcu_reclaim_threads": 4 },
    "server": {
        "threads": 4,
        "metrics_port": $(( $2 + 7000 )),
        "protocols": {
            "nfs": {
                "enabled": true,
                "port": $2,
                "server_scope": $3,
                "owner_major": $4,
                "versions": { "3": { "enabled": false } }
            }
        }
    },
    "filesystems": { "fs0": { "module": "memfs" } },
    "mounts": { "share": { "module": "memfs", "path": "fs0" } },
    "exports": { "/share": { "path": "/share" } }
}
EOF
}

# Start one chimera.  $1 = config, $2 = log label, $3 = NFS port, $4 = instance.
# Every chimera process running at the same time needs its own client ID grant
# (Node ID, Instance).
start_chimera() {
    local log="${SESSION_DIR}/chimera_$2.log"
    if [ -z "${KEEP_CLIENTID_ENV:-}" ]; then
        chimera_clientid_test_env "$4"
    fi
    ip netns exec "${NETNS_NAME}" "$CHIMERA_BINARY" -c "$1" > "$log" 2>&1 &
    local pid=$!
    CHIMERA_PIDS="$CHIMERA_PIDS $pid"
    for i in $(seq 1 200); do
        if ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/10.0.0.1/$3" 2>/dev/null; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "chimera ($2) exited prematurely"
            cat "$log"
            return 1
        fi
        sleep 0.02
    done
    echo "chimera ($2) NFS port $3 never came up"
    return 1
}

# Boot a guest that runs $1.  $2 = log label.  Prints the guest log path.
run_guest() {
    local guest_cmd="$1"
    local log="${SESSION_DIR}/guest_$2.log"

    ip netns exec "${NETNS_NAME}" timeout --foreground --kill-after=10s "${KVM_QEMU_DEADLINE}" "$QEMU_BIN" \
        -enable-kvm -smp 4 -m 1G -cpu host \
        -kernel "$VMLINUZ" \
        $QEMU_MACHINE \
        -nodefaults \
        -drive file="$ROOTFS",if=virtio,format=qcow2,snapshot=on \
        -netdev tap,id=net0,ifname="${TAP_NAME}",script=no,downscript=no \
        -device virtio-net-pci,netdev=net0,romfile="" \
        -serial stdio \
        -nographic \
        -no-reboot \
        -append "root=/dev/vda rw console=${QEMU_CONSOLE} net.ifnames=0 biosdevname=0 quiet mitigations=off tsc=reliable panic=-1 test_cmd=\"${guest_cmd}\" init=/init.sh" \
        > "$log" 2>/dev/null
    echo "$log"
}

# Distinct (server, port) pairs the client lists in /proc/fs/nfsfs/servers, taken
# from a guest log.
distinct_servers() {
    # Listing rows only ("v4 <addr> <port> <use> <host>"): the guest also echoes
    # its own command line and prints kernel messages around the listing.
    tr -d '\r' < "$1" | grep -aE '^v[0-9]+ +[0-9a-f]+ +[0-9a-f]+ ' \
        | awk '{ print $2 ":" $3 }' | sort -u | wc -l
}

guest_exit() {
    grep -oaP 'CHIMERA_KVM_EXIT_CODE=\K[0-9]+' "$1" | tail -1
}

# --- network namespace + TAP; 10.0.0.1 and 10.0.0.3 are both the server ---
ulimit -l unlimited
ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up
ip netns exec "${NETNS_NAME}" ip tuntap add dev "${TAP_NAME}" mode tap
ip netns exec "${NETNS_NAME}" ip addr add 10.0.0.1/24 dev "${TAP_NAME}"
ip netns exec "${NETNS_NAME}" ip addr add 10.0.0.3/24 dev "${TAP_NAME}"
ip netns exec "${NETNS_NAME}" ip link set "${TAP_NAME}" up

LIST='echo NFSFS_BEGIN; cat /proc/fs/nfsfs/servers; echo NFSFS_END'
FAIL=0

# --- case 1: two instances, different owners: NOT trunked ---
generate_config "${SESSION_DIR}/a.json" 2049 1001 2001
generate_config "${SESSION_DIR}/b.json" 2050 1002 2002
# Both instances mint the same client IDs (same node, instance and generation).
chimera_clientid_test_env 0
KEEP_CLIENTID_ENV=1
start_chimera "${SESSION_DIR}/a.json" a 2049 0 || exit 1
start_chimera "${SESSION_DIR}/b.json" b 2050 0 || exit 1
KEEP_CLIENTID_ENV=

# The NFSv4.0 mount of the second instance takes one client ID from it first.
G1=$(run_guest "mkdir -p /mnt2 /mnt3 && mount -t nfs -o vers=4.0,tcp,port=2050 10.0.0.1:/share /mnt3 && umount /mnt3 && mount -t nfs -o vers=4.1,tcp 10.0.0.1:/share /mnt && mount -t nfs -o vers=4.1,tcp,port=2050 10.0.0.1:/share /mnt2 && ${LIST}" two_instances)
RC1=$(guest_exit "$G1")
N1=$(distinct_servers "$G1")
echo "=== case 1 (two instances, different owners): guest exit ${RC1:-<none>}, distinct servers ${N1} (want 2) ==="
if [ "${RC1:-1}" != "0" ]; then
    echo "FAIL: case 1 guest did not mount both instances"; FAIL=1
elif [ "$N1" != "2" ]; then
    echo "FAIL: client coalesced two servers with different owner major IDs"; FAIL=1
fi
stop_chimera

# --- case 2: one instance, two addresses: trunked ---
generate_config "${SESSION_DIR}/c.json" 2049 1001 2001
start_chimera "${SESSION_DIR}/c.json" c 2049 0 || exit 1

G2=$(run_guest "mkdir -p /mnt2 && mount -t nfs -o vers=4.1,tcp 10.0.0.1:/share /mnt && mount -t nfs -o vers=4.1,tcp 10.0.0.3:/share /mnt2 && ${LIST}" one_instance)
RC2=$(guest_exit "$G2")
N2=$(distinct_servers "$G2")
echo "=== case 2 (one instance, two addresses): guest exit ${RC2:-<none>}, distinct servers ${N2} (want 1) ==="
if [ "${RC2:-1}" != "0" ]; then
    echo "FAIL: case 2 guest did not mount both addresses"; FAIL=1
elif [ "$N2" != "1" ]; then
    echo "FAIL: client did not trunk two addresses of one server"; FAIL=1
fi
stop_chimera

if [ "$FAIL" != "0" ]; then
    for f in "$G1" "$G2"; do echo "=== $f ==="; grep -aE '^(NV|v[0-9]+) ' "$f"; done
    for f in "${SESSION_DIR}"/chimera_*.log; do echo "=== $f ==="; tail -40 "$f"; done
    exit 1
fi

echo "PASS: different owners are not trunked; one server on two addresses is"
exit 0
