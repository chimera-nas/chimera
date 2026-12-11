#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: kvm_smb_test_wrapper.sh <vmlinuz> <rootfs.qcow2> <chimera_binary> \
#            <backend> <dialect> <secmode> <test_cmd>
#
#   <dialect>  SMB protocol version the guest mounts with and the server's
#              dialect floor: one of 2.0.2 | 2.1 | 3.0 | 3.0.2 | 3.1.1.
#   <secmode>  per-mount security mode: none | sign | seal.  "sign" forces SMB
#              signing on the mount; "seal" forces SMB3 transport encryption.
#
# Orchestrates a chimera SMB server + QEMU VM to run tests over CIFS.
# 1. Generates chimera config for the given backend (dialect floor = <dialect>)
# 2. Creates a network namespace with TAP device
# 3. Starts chimera daemon in the netns (SMB on 10.0.0.1:445)
# 4. Boots QEMU VM which mounts CIFS (vers=<dialect>, <secmode>) and runs the
#    test command
# 5. Captures exit code and cleans up

set -u

# Detect architecture for QEMU configuration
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
DIALECT=$1; shift
SECMODE=$1; shift
TEST_CMD_ARG="$*"

case "$DIALECT" in
    2.0.2|2.1|3.0|3.0.2|3.1.1) ;;
    *) echo "invalid dialect '$DIALECT' (expected 2.0.2|2.1|3.0|3.0.2|3.1.1)" >&2; exit 1 ;;
esac
case "$SECMODE" in
    none|sign|seal) ;;
    *) echo "invalid secmode '$SECMODE' (expected none|sign|seal)" >&2; exit 1 ;;
esac

# Boot with no initrd: every kernel in the KVM image matrix builds the virtio
# block/net drivers in, so the kernel mounts the virtio root disk directly.
# Skipping the ~63MB initrd unpack saves ~0.9s/test.  (See kvm/CMakeLists.txt:
# the 22.04 generic kernel, which needs an initrd, was dropped from the matrix
# in favor of its HWE kernel for exactly this reason.)
QEMU_INITRD=""

NETNS_NAME="kvm_smb_$$_$(date +%s%N)"
TAP_NAME="tap_$$"
LOG_FILE=$(mktemp /tmp/kvm_smb_test_XXXXXX.log)
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/kvm_smb_session_XXXXXX")
CONFIG_FILE="${SESSION_DIR}/chimera.json"
CHIMERA_PID=""
TCPDUMP_PID=""
PCAP_FILE="${KVM_PCAP_FILE:-}"

cleanup() {
    if [ -n "$TCPDUMP_PID" ]; then
        # Use SIGINT so tcpdump flushes its capture buffer before exiting
        kill -INT "$TCPDUMP_PID" 2>/dev/null || true
        wait "$TCPDUMP_PID" 2>/dev/null || true
    fi
    if [ -n "$CHIMERA_PID" ]; then
        kill "$CHIMERA_PID" 2>/dev/null || true
        # Give chimera up to 3 seconds to shut down cleanly
        for i in $(seq 1 150); do
            kill -0 "$CHIMERA_PID" 2>/dev/null || break
            sleep 0.02
        done
        # Force kill if still alive
        if kill -0 "$CHIMERA_PID" 2>/dev/null; then
            echo "=== Chimera shutdown hung, force killing ===" >&2
            kill -9 "$CHIMERA_PID" 2>/dev/null || true
        fi
        wait "$CHIMERA_PID" 2>/dev/null || true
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
            ;;
        diskfs_io_uring|diskfs_aio)
            local device_type="io_uring"
            if [ "$BACKEND" = "diskfs_aio" ]; then
                device_type="libaio"
            fi
            local devices_json=""
            for i in $(seq 0 9); do
                local device_path="${SESSION_DIR}/device-${i}.img"
                truncate -s 1G "$device_path"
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
            "smb": {
                "enabled": true,
                "min_dialect": "$DIALECT"
            },
            "nfs": {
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
    "shares": {
        "share": {
            "path": "/share"
        }
    },
    "users": [
        {
            "username": "root",
            "smbpasswd": "secret",
            "uid": 0,
            "gid": 0
        }
    ]
}
EOF
}

generate_config

# Raise system limits for high-parallelism testing
ulimit -l unlimited
echo 16777216 > /proc/sys/fs/aio-max-nr

# Create network namespace
ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up

# Create TAP device inside the netns
ip netns exec "${NETNS_NAME}" ip tuntap add dev "${TAP_NAME}" mode tap
ip netns exec "${NETNS_NAME}" ip addr add 10.0.0.1/24 dev "${TAP_NAME}"
ip netns exec "${NETNS_NAME}" ip link set "${TAP_NAME}" up

# Optionally start tcpdump to capture traffic (set KVM_PCAP_FILE to enable)
if [ -n "$PCAP_FILE" ]; then
    ip netns exec "${NETNS_NAME}" tcpdump -U -i "${TAP_NAME}" -w "$PCAP_FILE" -s 0 &
    TCPDUMP_PID=$!
    sleep 0.5
fi

# Start chimera daemon in the netns
CHIMERA_LOG="${SESSION_DIR}/chimera_stderr.log"
ip netns exec "${NETNS_NAME}" env \
    ASAN_OPTIONS="detect_leaks=0:handle_abort=2:print_cmdline=1" \
    "$CHIMERA_BINARY" ${CHIMERA_DEBUG:+-d} -c "$CONFIG_FILE" \
    2>"$CHIMERA_LOG" &
CHIMERA_PID=$!

# Wait for SMB port to be ready.  Diskfs initialization can take more than the
# old three-second polling window on a loaded hosted runner.  The old loop also
# fell through after its last attempt and booted the guest anyway, turning slow
# startup into a racy CIFS ECONNREFUSED failure.
SMB_READY=0
for i in $(seq 1 1500); do
    if ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/10.0.0.1/445" 2>/dev/null; then
        SMB_READY=1
        break
    fi
    if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
        echo "chimera daemon exited prematurely"
        exit 1
    fi
    sleep 0.02
done
if [ "$SMB_READY" -ne 1 ]; then
    echo "timed out waiting for SMB port 10.0.0.1:445"
    tail -100 "$CHIMERA_LOG" 2>/dev/null || true
    exit 1
fi

# Translate the server-side dialect string into the kernel cifs `vers=` token.
# They are NOT identical: SMB 2.0.2 mounts as vers=2.0 (there is no "2.0.2"
# token) and 3.0.2 canonically as vers=3.02.  2.1 / 3.0 / 3.1.1 match as-is.
case "$DIALECT" in
    2.0.2) VERS="2.0"   ;;
    2.1)   VERS="2.1"   ;;
    3.0)   VERS="3.0"   ;;
    3.0.2) VERS="3.02"  ;;
    3.1.1) VERS="3.1.1" ;;
esac

# Build the mount options for the CIFS mount.  vers= pins the dialect; seal/sign
# add SMB3 transport encryption / signing for the secmode variants.
SMB_MOUNT_OPTS="username=root,password=secret,vers=${VERS},nobrl,modefromsid,cache=loose"
case "$SECMODE" in
    seal) SMB_MOUNT_OPTS="${SMB_MOUNT_OPTS},seal" ;;
    sign) SMB_MOUNT_OPTS="${SMB_MOUNT_OPTS},sign" ;;
esac

# Build the test command to run inside the VM
TEST_CMD="mount -t cifs //10.0.0.1/share /mnt -o ${SMB_MOUNT_OPTS} && ${TEST_CMD_ARG}"

# Boot QEMU inside the netns
# Use -serial stdio so serial output goes to stdout in real-time (captured by ctest).
# Pipe through tee to also write to LOG_FILE for exit code parsing.
# This ensures guest output is visible even when ctest kills the process on timeout.
ip netns exec "${NETNS_NAME}" timeout --foreground --kill-after=10s "${KVM_QEMU_DEADLINE}" "$QEMU_BIN" \
    -enable-kvm -smp 4 -m 1G -cpu host \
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

# Check if chimera is still alive after QEMU exits
if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
    wait "$CHIMERA_PID" 2>/dev/null
    CHIMERA_EXIT=$?
    echo "=== Chimera daemon DIED during test (exit code: $CHIMERA_EXIT) ==="
    CHIMERA_PID=""
fi

# Show chimera debug output if present
if [ -f "$CHIMERA_LOG" ]; then
    echo "=== Chimera stderr (last 100 lines) ==="
    tail -100 "$CHIMERA_LOG"
    cp "$CHIMERA_LOG" /tmp/chimera_stderr_last.log 2>/dev/null || true
fi

EXIT_CODE=$(grep -oP 'CHIMERA_KVM_EXIT_CODE=\K[0-9]+' "$LOG_FILE" | tail -1)
exit ${EXIT_CODE:-1}
