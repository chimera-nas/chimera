#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: kvm_pnfs_block_test_wrapper.sh <vmlinuz> <rootfs.qcow2> <chimera_binary> <backend> <test_cmd>
#
# Orchestrates a pNFS *block* layout (RFC 5663) setup and a QEMU VM to exercise
# it.  Unlike flex-files there is no data server: the file data lives on a block
# device the *client* can reach directly.
#
# 1. A raw "data" disk image is created and a SIMPLE-volume signature is written
#    at a fixed offset.  diskfs is told about this device as a "remote" data
#    device (size + deviceid + signature) -- the chimera daemon NEVER opens it;
#    it only tracks free space on it and hands out block extents.  The disk is
#    attached to the VM as a virtio-SCSI disk (/dev/sda).  It MUST be SCSI
#    (not virtio-blk): blkmapd identifies candidate disks via an SG_IO SCSI
#    INQUIRY, which virtio-blk does not support.
# 2. A block-mode chimera metadata server (diskfs, block_layout=true) runs on
#    10.0.0.1:2049 with a local metadata device.
# 3. The VM boots, starts blkmapd (which matches the advertised signature to
#    /dev/sda), mounts the MDS vers=4.1, and runs the workload.  On LAYOUTGET
#    the MDS allocates extents on the remote volume and returns a block layout;
#    the client reads/writes the data directly to /dev/sda.  Because the MDS has
#    no access to the data device it rejects inline READ/WRITE with EINVAL, so a
#    drop-caches re-read that still matches proves the block layout was used.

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
    # microvm machine: skips legacy PCI/ACPI device probing for a faster boot
    # (~0.1s/test).  pcie=on keeps a PCIe bus so the existing virtio-pci and
    # virtio-scsi-pci devices attach unchanged; rtc/pit on so the guest kernel
    # uses normal timers (without them it falls back to slow calibration paths).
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
TEST_CMD_ARG="$*"

# Boot with no initrd: every kernel in the KVM image matrix builds the virtio
# block/net drivers in, so the kernel mounts the virtio root disk directly.
# Skipping the ~63MB initrd unpack saves ~0.9s/test.  (See kvm/CMakeLists.txt:
# the 22.04 generic kernel, which needs an initrd, was dropped from the matrix
# in favor of its HWE kernel for exactly this reason.)
QEMU_INITRD=""

NETNS_NAME="kvm_pnfsblk_$$_$(date +%s%N)"
TAP_NAME="tapb_$$"
LOG_FILE=$(mktemp /tmp/kvm_pnfsblk_test_XXXXXX.log)
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/kvm_pnfsblk_session_XXXXXX")
MDS_CONFIG="${SESSION_DIR}/mds.json"
MDS_LOG="${SESSION_DIR}/mds.log"
DATA_IMG="${SESSION_DIR}/data.img"
MDS_PID=""

# Stall watchdog: ctest hard-kills this test at its 300s global timeout with no
# chance to inspect the server, so a hang only ever captured CLIENT stacks.  We
# fire our own dump at WATCHDOG_SECS (< 300) to record the MDS thread state +
# log in the test output before ctest's SIGKILL.  Override via env if the global
# ctest timeout changes.
WATCHDOG_SECS="${CHIMERA_PNFS_WATCHDOG_SECS:-240}"
WATCHDOG_PID=""

MDS_IP="10.0.0.1"
MDS_PORT=2049

# Data volume: size, stable deviceid, and a SIMPLE-volume content signature at
# offset 0 that blkmapd matches against /dev/sda.
DATA_SIZE=2147483648
DEVICEID="00112233445566778899aabbccddeeff"
SIG_OFFSET=0
SIG_MAGIC="CHIMERAPNFSBLK01"
SIG_HEX=$(printf '%s' "$SIG_MAGIC" | od -An -v -tx1 | tr -d ' \n')

# Dump the chimera MDS daemon's state for a hang post-mortem: per-thread kernel
# wait-channel/run-state (always available, from /proc) plus best-effort
# userspace backtraces of every thread, then the full MDS log.  Goes to our
# stdout, which ctest captures into the test output.
dump_mds_state() {
    local reason="$1" t tid comm state wchan
    [ -n "$MDS_PID" ] || return 0
    # If the MDS already exited, its thread state is gone -- but its log still
    # holds the exit reason (assertion/abort, or a clean exit), so dump that.
    kill -0 "$MDS_PID" 2>/dev/null || {
        echo "=== MDS (pid ${MDS_PID:-?}) already exited; dumping its log for post-mortem (${reason}) ==="
        echo "=== MDS log (full) ==="
        cat "$MDS_LOG" 2>/dev/null
        echo "=== end MDS log ==="
        return 0
    }

    echo "=== MDS STATE DUMP (${reason}) pid=$MDS_PID ==="
    echo "--- per-thread comm / state / wchan (from /proc) ---"
    for t in /proc/"$MDS_PID"/task/*; do
        [ -d "$t" ] || continue
        tid=$(basename "$t")
        comm=$(cat "$t/comm" 2>/dev/null)
        state=$(awk '{print $3}' "$t/stat" 2>/dev/null)
        wchan=$(cat "$t/wchan" 2>/dev/null)
        echo "  tid=$tid comm=${comm:-?} state=${state:-?} wchan=${wchan:-?}"
    done

    echo "--- userspace backtraces, all threads (best effort) ---"
    if command -v eu-stack >/dev/null 2>&1; then
        eu-stack -p "$MDS_PID" 2>&1
    elif command -v gstack >/dev/null 2>&1; then
        gstack "$MDS_PID" 2>&1
    elif command -v gdb >/dev/null 2>&1; then
        gdb -batch -p "$MDS_PID" -ex 'thread apply all bt' 2>&1
    else
        echo "  (no eu-stack/gstack/gdb; /proc wchan above is the only thread state)"
    fi

    echo "=== MDS log (full) ==="
    cat "$MDS_LOG" 2>/dev/null
    echo "=== end MDS STATE DUMP ==="
}

cleanup() {
    # Re-entrancy guard: we trap EXIT *and* INT/TERM, so a signal-driven cleanup
    # would otherwise run again on the subsequent shell exit.
    [ -n "${CLEANED_UP:-}" ] && return 0
    CLEANED_UP=1
    if [ -n "$WATCHDOG_PID" ]; then
        kill "$WATCHDOG_PID" 2>/dev/null || true
        wait "$WATCHDOG_PID" 2>/dev/null || true
    fi
    if [ -n "$MDS_PID" ]; then
        kill "$MDS_PID" 2>/dev/null || true
        for i in $(seq 1 150); do
            kill -0 "$MDS_PID" 2>/dev/null || break
            sleep 0.02
        done
        kill -9 "$MDS_PID" 2>/dev/null || true
        wait "$MDS_PID" 2>/dev/null || true
    fi
    if [ -f "$LOG_FILE" ]; then
        echo "=== Guest serial log ==="
        cat "$LOG_FILE"
    fi
    if [ -f "$MDS_LOG" ]; then
        echo "=== Metadata server log (tail) ==="
        tail -30 "$MDS_LOG"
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
# Trap TERM/INT as well as EXIT so a ctest-issued SIGTERM still tears down the
# netns, the MDS, and the watchdog instead of orphaning them.
trap cleanup EXIT INT TERM

# The block-mode metadata server: a local metadata device (device 0) plus the
# remote data device (device 1) described purely by config.
generate_mds_config() {
    local device_type="io_uring"
    [ "$BACKEND" = "diskfs_aio" ] && device_type="libaio"
    local meta="${SESSION_DIR}/mds-meta.img"
    truncate -s 4G "$meta"

    cat > "$MDS_CONFIG" << EOF
{
    "common": {
        "rcu_reclaim_threads": 4
    },
    "server": {
        "threads": 4,
        "vfs": {
            "diskfs": {
                "config": {
                    "initialize": true,
                    "unsafe_async": true,
                    "block_layout": true,
                    "intent_log_size": 67108864,
                    "devices": [
                        { "type": "${device_type}", "size": 4294967296, "path": "${meta}" },
                        { "role": "remote", "size": ${DATA_SIZE}, "deviceid": "${DEVICEID}",
                          "signature": { "offset": ${SIG_OFFSET}, "bytes": "${SIG_HEX}" } }
                    ]
                }
            }
        },
        "protocols": {
            "nfs": {
                "enabled": true,
                "versions": {
                    "3": { "external_portmap": false },
                    "4": { "pnfs": { "enabled": true } }
                }
            }
        }
    },
    "filesystems": { "fs0": { "module": "diskfs" } },
    "mounts": { "share": { "module": "diskfs", "path": "fs0" } },
    "exports": { "/share": { "path": "/share" } }
}
EOF
}

wait_for_port() {
    local ip="$1" port="$2" pid="$3"
    for i in $(seq 1 250); do
        if ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/${ip}/${port}" 2>/dev/null; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "chimera daemon (pid $pid) exited prematurely" >&2
            return 1
        fi
        sleep 0.02
    done
    echo "timed out waiting for ${ip}:${port}" >&2
    return 1
}

ulimit -l unlimited
echo 16777216 > /proc/sys/fs/aio-max-nr 2>/dev/null || true

# The signed data disk the client will reach as /dev/sda (virtio-SCSI).
truncate -s "$DATA_SIZE" "$DATA_IMG"
printf '%s' "$SIG_MAGIC" | dd of="$DATA_IMG" bs=1 conv=notrunc 2>/dev/null

# Network namespace + TAP for the VM.
ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up
ip netns exec "${NETNS_NAME}" ip tuntap add dev "${TAP_NAME}" mode tap
ip netns exec "${NETNS_NAME}" ip addr add 10.0.0.1/24 dev "${TAP_NAME}"
# A second server address: a guest mounting both 10.0.0.1 and 10.0.0.5 acts
# as two distinct pNFS clients (cross-client layout recall).
ip netns exec "${NETNS_NAME}" ip addr add 10.0.0.5/24 dev "${TAP_NAME}"
ip netns exec "${NETNS_NAME}" ip link set "${TAP_NAME}" up

generate_mds_config
chimera_clientid_test_env   # a fresh supervisor grant per start
ip netns exec "${NETNS_NAME}" "$CHIMERA_BINARY" -c "$MDS_CONFIG" > "$MDS_LOG" 2>&1 &
MDS_PID=$!
wait_for_port "$MDS_IP" "$MDS_PORT" "$MDS_PID" || exit 1
echo "=== pNFS block metadata server up on ${MDS_IP}:${MDS_PORT} (pid $MDS_PID) ==="

# Arm the stall watchdog now that the MDS PID is known.  If the workload hangs,
# this fires before ctest's 300s kill and captures the MDS thread state + log.
# A normal (fast) test reaches cleanup() in seconds and kills it unused.
( watchdog_sleep=""
  # Killing the watchdog shell must also reap its timer. Otherwise an orphaned
  # sleep retains CTest's output pipe for 240 seconds after a successful test.
  trap 'if [ -n "$watchdog_sleep" ]; then
            kill "$watchdog_sleep" 2>/dev/null || true
            wait "$watchdog_sleep" 2>/dev/null || true
        fi
        exit 0' TERM INT
  sleep "$WATCHDOG_SECS" &
  watchdog_sleep=$!
  wait "$watchdog_sleep" || exit 0
  echo "=== WATCHDOG: test still running after ${WATCHDOG_SECS}s; dumping MDS state ==="
  dump_mds_state "watchdog ${WATCHDOG_SECS}s" ) &
WATCHDOG_PID=$!

# Boot the VM: rootfs as vda (virtio-blk), the signed data volume as /dev/sda
# (virtio-SCSI, so blkmapd can SG_IO-identify it).  The test command
# (see kvm/tests/CMakeLists.txt PNFS_BLOCK_CMD_*) starts blkmapd, mounts the MDS
# and runs the workload -- it owns ordering because blkmapd must be up before
# the first LAYOUTGET.
TEST_CMD="${TEST_CMD_ARG}"

ip netns exec "${NETNS_NAME}" timeout --foreground --kill-after=10s "${KVM_QEMU_DEADLINE}" "$QEMU_BIN" \
    -enable-kvm -smp 4 -m 1G -cpu host \
    -kernel "$VMLINUZ" \
    $QEMU_INITRD \
    $QEMU_MACHINE \
    -nodefaults \
    -drive file="$ROOTFS",if=virtio,format=qcow2,snapshot=on \
    -device virtio-scsi-pci,id=scsi0 \
    -drive file="$DATA_IMG",if=none,id=dd0,format=raw,snapshot=on \
    -device scsi-hd,drive=dd0,bus=scsi0.0,serial=CHIMERADATA01 \
    -netdev tap,id=net0,ifname="${TAP_NAME}",script=no,downscript=no \
    -device virtio-net-pci,netdev=net0,romfile="" \
    -serial stdio \
    -nographic \
    -no-reboot \
    -append "root=/dev/vda rw console=${QEMU_CONSOLE} net.ifnames=0 biosdevname=0 quiet mitigations=off tsc=reliable panic=-1 test_cmd=\"${TEST_CMD}\" init=/init.sh" \
    2>/dev/null | tee "$LOG_FILE"

if ! kill -0 "$MDS_PID" 2>/dev/null; then
    wait "$MDS_PID" 2>/dev/null
    echo "=== chimera MDS (pid $MDS_PID) DIED during the test (exit $?) ==="
    MDS_PID=""
fi

EXIT_CODE=$(grep -oP 'CHIMERA_KVM_EXIT_CODE=\K[0-9]+' "$LOG_FILE" | tail -1)
if [ "${EXIT_CODE:-1}" = 0 ]; then
    . "$(dirname "${BASH_SOURCE[0]}")/kvm_pnfs_deferred_delete_check.sh"
    pnfs_deferred_delete_check "$TEST_CMD_ARG" "$MDS_LOG" "$NETNS_NAME" "$MDS_IP" || exit 1
fi
exit ${EXIT_CODE:-1}
