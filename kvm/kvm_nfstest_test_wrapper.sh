#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: kvm_nfstest_test_wrapper.sh <vmlinuz> <rootfs.qcow2> <chimera_binary> <backend> <nfsver> <nfstest_program>
#
# Orchestrates a chimera NFS server + QEMU VM to run the Linux nfstest suite
# (https://wiki.linux-nfs.org/wiki/index.php/NFStest) over NFS.
#
# Unlike the cthon04/xfstests harness (kvm_nfs_test_wrapper.sh), nfstest mounts
# the share itself: it is handed --server/--export/--nfsversion/--mtpoint and
# drives the real kernel NFS client, capturing the traffic with tcpdump and
# verifying the server's on-the-wire behavior against its own RPC/NFS dissector.
# So this wrapper does NOT pre-mount; it builds the nfstest invocation as the
# guest test command.  The nfstest tree + its in-guest deps (python3, tcpdump, a
# default route for nfstest's source-IP probe) ship in the kvm-test-base image.

set -u

# NFSv4 is offered only with a supervisor grant; the tests stand in for the
# supervisor (see the helper).
source "$(dirname "${BASH_SOURCE[0]}")/../scripts/chimera_clientid_test_env.sh"

# Detect architecture for QEMU configuration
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

# Upper bound on a single guest, enforced by a process that is not this shell.
#
# ctest kills this wrapper when a test times out, and bash does run the EXIT
# trap on SIGTERM -- but not on SIGKILL, and a foreground qemu is not a job bash
# tears down either way.  An orphaned qemu keeps the stdout pipe open, ctest
# blocks forever waiting for EOF on it, and the whole shard wedges until the
# six-hour job limit: that is how one hung guest has been costing twelve runner
# hours a night while reporting nothing.
#
# timeout(1) is a separate process, so it keeps enforcing after this shell is
# gone, whatever killed it.  Generous by design -- it is a backstop, not a test
# budget; ctest's own per-test TIMEOUT is what should normally fire first.
KVM_QEMU_DEADLINE="${KVM_QEMU_DEADLINE:-2400}"

VMLINUZ=$1; shift
ROOTFS=$1; shift
CHIMERA_BINARY=$1; shift
BACKEND=$1; shift
NFS_VERSION=$1; shift
NFSTEST_PROGRAM=$1; shift

# Boot with no initrd (virtio root mounted directly); see kvm_nfs_test_wrapper.sh.
QEMU_INITRD=""

NETNS_NAME="kvm_nfstest_$$_$(date +%s%N)"
TAP_NAME="tap_$$"
LOG_FILE=$(mktemp /tmp/kvm_nfstest_test_XXXXXX.log)
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/kvm_nfstest_session_XXXXXX")
CONFIG_FILE="${SESSION_DIR}/chimera.json"
CHIMERA_PID=""
TCPDUMP_PID=""
PCAP_DIR="${KVM_PCAP_DIR:-}"
if [ -n "$PCAP_DIR" ]; then
    PCAP_FILE="${PCAP_DIR}/${NFSTEST_PROGRAM}_${BACKEND}_nfs${NFS_VERSION}_$$.pcap"
else
    PCAP_FILE="${KVM_PCAP_FILE:-}"
fi

cleanup() {
    if [ -n "$TCPDUMP_PID" ]; then
        kill -INT "$TCPDUMP_PID" 2>/dev/null || true
        wait "$TCPDUMP_PID" 2>/dev/null || true
    fi
    if [ -n "$CHIMERA_PID" ]; then
        kill "$CHIMERA_PID" 2>/dev/null || true
        for i in $(seq 1 150); do
            kill -0 "$CHIMERA_PID" 2>/dev/null || break
            sleep 0.02
        done
        if kill -0 "$CHIMERA_PID" 2>/dev/null; then
            echo "=== Chimera shutdown hung, force killing ===" >&2
            kill -9 "$CHIMERA_PID" 2>/dev/null || true
        fi
        wait "$CHIMERA_PID" 2>/dev/null || true
    fi
    if [ -f "$LOG_FILE" ]; then
        echo "=== Guest serial log ==="
        cat "$LOG_FILE"
    fi
    ip netns delete "${NETNS_NAME}" 2>/dev/null || true
    rm -f "$LOG_FILE"
    rm -rf "$SESSION_DIR"
    # Reclaim the guest.  Everything above kills what this shell started by
    # PID; qemu runs in the foreground -- and in a pipeline, so $! never named
    # it -- and nothing was killing it at all.
    #
    # Walk our own descendants rather than signalling direct children only:
    # qemu sits under timeout(1) now, so it is a grandchild, and reaching it
    # that way would depend on timeout forwarding the signal.  It does, but a
    # reclaim that silently degrades to a 40-minute wait if that ever changes
    # is not worth the two saved lines.  Scoped to this shell's own tree, so a
    # sibling test's guest is never touched -- these run under ctest -j.
    #
    # Collect the whole tree before killing any of it: killing a parent first
    # reparents its children away and loses them.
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

# Generate chimera config based on backend
generate_config() {
    local mount_path="/"
    local vfs_section=""
    local fs_section=""

    case "$BACKEND" in
        linux|io_uring)
            mount_path="$SESSION_DIR/data"
            mkdir -p "$SESSION_DIR/data"
            ;;
        memfs)
            mount_path="fs0"
            # nfstest_alloc fills the device and expects ENOSPC, so give memfs a
            # bounded capacity for it; by default memfs reports unlimited space.
            # 16 MiB: large enough for the test's working set, small enough that
            # the fill-the-device / ENOSPC assertions trigger quickly.
            if [ "$NFSTEST_PROGRAM" = "nfstest_alloc" ]; then
                vfs_section="\"vfs\": { \"memfs\": { \"config\": {\"size\": 16777216} } },"
            fi
            ;;
        diskfs_io_uring|diskfs_aio)
            local device_type="io_uring"
            if [ "$BACKEND" = "diskfs_aio" ]; then
                device_type="libaio"
            fi
            # nfstest_alloc fills the device to exercise ENOSPC, so give it a
            # small bounded backing (a local device's capacity is its file size);
            # other tools get the usual 10x1 GiB.  Device 0 must hold the AG 0
            # metadata reservation: intent_log_size (64 MiB below) + the per-AG
            # log (8 MiB) + bootstrap -- so 128 MiB leaves room to fill.
            local dev_count=10
            local dev_bytes="1G"
            if [ "$NFSTEST_PROGRAM" = "nfstest_alloc" ]; then
                dev_count=2
                dev_bytes="128M"
            fi
            local devices_json=""
            for i in $(seq 0 $((dev_count - 1))); do
                local device_path="${SESSION_DIR}/device-${i}.img"
                truncate -s "$dev_bytes" "$device_path"
                if [ $i -gt 0 ]; then
                    devices_json="${devices_json},"
                fi
                devices_json="${devices_json}{\"type\":\"$device_type\",\"size\":1,\"path\":\"$device_path\"}"
            done
            mount_path="fs0"
            BACKEND="diskfs"
            vfs_section="\"vfs\": {
                \"diskfs\": {
                    \"config\": {\"initialize\":true,\"devices\":[$devices_json],\"unsafe_async\":true,\"intent_log_size\":67108864}
                }
            },"
            ;;
        cairn)
            mount_path="fs0"
            vfs_section="\"vfs\": {
                \"cairn\": {
                    \"config\": {\"initialize\":true,\"path\":\"$SESSION_DIR\"}
                }
            },"
            ;;
    esac

    # memfs/diskfs/cairn mounts reference a named filesystem: declare fs0 so
    # the daemon creates it (ensure-exists) before processing the mounts.
    case "$BACKEND" in
        memfs|diskfs|cairn)
            fs_section="\"filesystems\": {
        \"fs0\": { \"module\": \"$BACKEND\" }
    },"
            ;;
    esac

    cat > "$CONFIG_FILE" << EOF
{
    "common": {
        "rcu_reclaim_threads": 4
    },
    "server": {
        "threads": 4,
        $vfs_section
        "protocols": {
            "nfs": {
                "enabled": true,
                "versions": {
                    "3": { "external_portmap": false }
                }
            }
        }
    },
    $fs_section
    "mounts": {
        "share": {
            "module": "$BACKEND",
            "path": "$mount_path"
        }
    },
    "exports": {
        "/share": {
            "path": "/share"
        }
    }
}
EOF
}

generate_config

ulimit -l unlimited
echo 16777216 > /proc/sys/fs/aio-max-nr

# Network namespace + TAP (server side of the link, 10.0.0.1)
ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up
ip netns exec "${NETNS_NAME}" ip tuntap add dev "${TAP_NAME}" mode tap
ip netns exec "${NETNS_NAME}" ip addr add 10.0.0.1/24 dev "${TAP_NAME}"
ip netns exec "${NETNS_NAME}" ip link set "${TAP_NAME}" up

if [ -n "$PCAP_FILE" ]; then
    ip netns exec "${NETNS_NAME}" tcpdump -U -i "${TAP_NAME}" -w "$PCAP_FILE" -s 0 &
    TCPDUMP_PID=$!
    sleep 0.5
fi

# Start chimera daemon in the netns (stderr flows to ctest)
chimera_clientid_test_env   # a fresh supervisor grant per start
ip netns exec "${NETNS_NAME}" "$CHIMERA_BINARY" -c "$CONFIG_FILE" &
CHIMERA_PID=$!

# Wait for the NFS port to be ready
for i in $(seq 1 150); do
    if ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/10.0.0.1/2049" 2>/dev/null; then
        break
    fi
    if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
        echo "chimera daemon exited prematurely"
        exit 1
    fi
    sleep 0.02
done

# Map the harness NFS version to nfstest's --nfsversion (it expresses NFSv4.0 as
# plain "4").  NFSv3 needs nolock: the guest runs no rpc.statd, so the kernel's
# NLM locking would hang -- the same nolock the cthon/xfstests wrapper uses.
NFSTEST_MTOPTS="hard,rsize=4096,wsize=4096"
case "$NFS_VERSION" in
    4.0) NFSTEST_VERSION="4" ;;
    3)   NFSTEST_VERSION="3"; NFSTEST_MTOPTS="${NFSTEST_MTOPTS},nolock" ;;
    *)   NFSTEST_VERSION="$NFS_VERSION" ;;
esac

# nfstest_dio rejects a mount whose rsize/wsize is smaller than 3x its own
# I/O size, so the default rsize=4096,wsize=4096 aborts it; give dio a large
# transfer size instead.
if [ "$NFSTEST_PROGRAM" = "nfstest_dio" ]; then
    NFSTEST_MTOPTS="hard,rsize=1048576,wsize=1048576"
fi

# nfstest_interop drives its own mounts at several NFS versions (including v3),
# so force nolock for it regardless of the top-level version.
if [ "$NFSTEST_PROGRAM" = "nfstest_interop" ]; then
    case ",${NFSTEST_MTOPTS}," in
        *,nolock,*) ;;
        *) NFSTEST_MTOPTS="${NFSTEST_MTOPTS},nolock" ;;
    esac
fi

# Capture tuning applied to every nfstest program.  nfstest brackets short
# operations with a fresh tcpdump per trace window; its default capture buffer
# is 192 MiB (--tbsize 192k -> tcpdump -B 196608) and the pcap dump file is
# fully (stdio) buffered.  Both bite in the microvm:
#   - a fresh 192 MiB-buffered tcpdump per window starves the guest -- the
#     nfstest_alloc shard OOM-kills tcpdump repeatedly -- so shrink it to 4 MiB
#     (a capture is a handful of packets; the on-disk trace size is unaffected).
#   - the stdio buffer never fills for a tiny capture, so stopping the trace can
#     drop the unflushed header+packets ("Packet trace file is empty").  Run
#     tcpdump packet-buffered (-U) so every packet -- and the pcap header -- is
#     written to disk as captured, surviving the stop regardless of kill signal.
NFSTEST_EXTRA=" --tcpdump '/usr/bin/tcpdump -U' --tbsize 4k"

# Skip the perf01 group of nfstest_alloc: it is a performance benchmark
# (ALLOCATE must beat zero-init by some margin), environment-sensitive and not a
# correctness gate.
if [ "$NFSTEST_PROGRAM" = "nfstest_alloc" ]; then
    NFSTEST_EXTRA="${NFSTEST_EXTRA} --runtest ^perf01"
fi

# nfstest_ssc: chimera implements NFSv4.2 COPY (intra-server), and every COPY
# mechanic the suite checks -- handles, stateids, offsets, byte count, sync
# reply, committed level, and that the copied data is correct -- passes.  But
# each *data-copying* test then asserts "READs should not be sent to the server
# after the COPY", i.e. that the client serves the post-copy verify read from
# cache.  The Linux client's copy_file_range unconditionally invalidates the
# destination page cache (nfs42_copy_dest_done -> truncate_pagecache_range), so
# that read always goes to the wire -- against any server, knfsd included.  That
# assertion tests client behaviour, not the server, so restrict the suite to the
# subset that does not make it: the COPY error/edge cases (bad opens, offsets at
# or beyond EOF) plus the zero-byte copy, which still exercise the COPY op path
# and its error handling.  Inter-server tests need a second server and are
# excluded by selecting only the intra cases.
if [ "$NFSTEST_PROGRAM" = "nfstest_ssc" ]; then
    NFSTEST_EXTRA="${NFSTEST_EXTRA} --runtest intra06,intra09,intra10,intra11,intra13"
fi

# nfstest_xattr's delegation tests (the d* group: dgetxattr/dsetxattr/
# dremovexattr/dlistxattr) take a read delegation on a *second* client and
# assert a CB_RECALL fires when the first client mutates an xattr.  That needs a
# second NFS client host (which this single-guest harness has not got) plus
# protocol delegations; without them nfstest dereferences a missing recall
# packet and aborts.  Skip those groups; the base + negative (n*) xattr tests
# still run.  (--runtest negation is a single leading '^' on a comma list of
# names; group names are expanded to their member tests.)
if [ "$NFSTEST_PROGRAM" = "nfstest_xattr" ]; then
    NFSTEST_EXTRA="${NFSTEST_EXTRA} --runtest ^dgetxattr,dsetxattr,dremovexattr,dlistxattr"
fi

# nfstest_sparse's per-lseek trace windows are the tightest (one SEEK each), so
# give tcpdump extra time to flush before the trace is stopped.
if [ "$NFSTEST_PROGRAM" = "nfstest_sparse" ]; then
    NFSTEST_EXTRA="${NFSTEST_EXTRA} --trcdelay 3"
fi

# nfstest runs as root inside the guest, mounts the share itself, and finds its
# package tree via PYTHONPATH (no install step needed beyond the cloned tree).
TEST_CMD="mkdir -p /mnt/t && PYTHONPATH=/opt/nfstest /opt/nfstest/test/${NFSTEST_PROGRAM} \
--server 10.0.0.1 --export /share --nfsversion ${NFSTEST_VERSION} \
--mtpoint /mnt/t --mtopts ${NFSTEST_MTOPTS} --datadir nfstest_data${NFSTEST_EXTRA}"

# Guest RAM.  Most tools fit in 1 GiB; nfstest_alloc needs more because nfstest
# analyses the whole packet trace in memory and its fill/dealloc subtests
# generate large traces.
QEMU_MEM="1G"
case "$NFSTEST_PROGRAM" in
    # nfstest_alloc analyses the whole packet trace in memory; nfstest_dio drives
    # 1 MiB direct-I/O transfers whose traces and buffers blow past 1 GiB.
    nfstest_alloc | nfstest_dio) QEMU_MEM="8G" ;;
    # nfstest_delegation / nfstest_cache bracket every subtest with a fresh
    # in-guest tcpdump trace window whose AF_PACKET ring is ~192 MiB and is not
    # reliably reaped before the next window opens.  Several live rings have
    # OOM-killed tcpdump in a 1 GiB guest (8 x 192 MiB observed under -j32 load),
    # which then fails the trace-based assertions ("OPEN should be sent", "WRITE
    # delegation should be granted") even though the functional sub-asserts pass.
    # The -m value is only a ceiling -- KVM guest RAM is demand-paged -- so the
    # extra headroom costs no host memory unless the guest actually touches it.
    nfstest_delegation | nfstest_cache) QEMU_MEM="4G" ;;
esac

# Boot QEMU inside the netns; the guest's /init.sh runs test_cmd (no pre-mount).
ip netns exec "${NETNS_NAME}" timeout --foreground --kill-after=10s "${KVM_QEMU_DEADLINE}" "$QEMU_BIN" \
    -enable-kvm -smp 4 -m "${QEMU_MEM}" -cpu host \
    -kernel "$VMLINUZ" \
    $QEMU_INITRD \
    $QEMU_MACHINE \
    -nodefaults \
    -drive file="$ROOTFS",if=virtio,format=qcow2,snapshot=on \
    -netdev tap,id=net0,ifname="${TAP_NAME}",script=no,downscript=no \
    -device virtio-net-pci,netdev=net0,romfile="" \
    -serial stdio \
    -nographic \
    -no-reboot \
    -append "root=/dev/vda rw console=${QEMU_CONSOLE} net.ifnames=0 biosdevname=0 quiet mitigations=off tsc=reliable panic=-1 test_cmd=\"${TEST_CMD}\" init=/init.sh" \
    2>/dev/null | tee "$LOG_FILE"

if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
    wait "$CHIMERA_PID" 2>/dev/null
    CHIMERA_EXIT=$?
    echo "=== Chimera daemon DIED during test (exit code: $CHIMERA_EXIT) ==="
    CHIMERA_PID=""
fi

EXIT_CODE=$(grep -oP 'CHIMERA_KVM_EXIT_CODE=\K[0-9]+' "$LOG_FILE" | tail -1)
exit ${EXIT_CODE:-1}
