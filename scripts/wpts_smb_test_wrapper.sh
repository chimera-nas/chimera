#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: wpts_smb_test_wrapper.sh <chimera_binary> <backend> <test_list>
#
#   <test_list>  comma-separated vstest test-name list (passed to `--Tests`).
#                A whole config-group's allowlist is run in ONE vstest
#                invocation against a single chimera server -- the per-case
#                .NET host + daemon bringup dominated, so batching is ~10x
#                faster.  (`--Tests` scales past the `--TestCaseFilter` OR-chain
#                grammar limit that trips on long `Name=A|Name=B|...` filters.)
#
# Runs Microsoft's Windows Protocol Test Suites (WPTS) File Server / MS-SMB2
# server test suite against a standalone chimera SMB server. Unlike the KVM
# tests, WPTS speaks SMB2 from its own managed (.NET) stack, so no VM / kernel
# CIFS client is needed -- the driver and the daemon both live in an isolated
# network namespace and talk over TCP/445.
#
# 1. Generates a chimera config exposing the share names WPTS expects
# 2. Creates a network namespace with the SUT IP (10.0.0.1)
# 3. Starts the chimera daemon in the netns (SMB on 10.0.0.1:445)
# 4. Stages our pinned .ptfconfig files into the WPTS Bin dir
# 5. Runs `dotnet vstest --Tests:<list>` to execute the requested test names
# 6. Captures the TRX result + vstest exit code and cleans up
#
# Required environment:
#   WPTS_BIN_DIR  Path to the extracted WPTS FileServer "Bin" directory
#   DOTNET        Path to the dotnet executable
# Optional:
#   WPTS_PTFCONFIG_DIR  Dir holding our *.deployment.ptfconfig fixtures
#                       (defaults to <repo>/src/server/smb/tests/wpts)
#   WPTS_RESULT_DIR     Where to copy the TRX result (defaults to session dir)

set -u

CHIMERA_BINARY=$1; shift
BACKEND=$1; shift
TEST_FILTER="$1"; shift || true

: "${WPTS_BIN_DIR:?WPTS_BIN_DIR must point at the WPTS FileServer Bin dir}"
: "${DOTNET:?DOTNET must point at the dotnet executable}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WPTS_PTFCONFIG_DIR="${WPTS_PTFCONFIG_DIR:-${SCRIPT_DIR}/../src/server/smb/tests/wpts}"

# Which WPTS suite to drive.  Defaults to MS-SMB2 (the original behavior); set
# WPTS_SUITE=MS-FSA to run the File System Algorithms suite, or MS-FSAModel for
# its model-based variant, against the same daemon.  The suite DLL, its
# deployment ptfconfig, and the TRX name follow.
WPTS_SUITE="${WPTS_SUITE:-MS-SMB2}"
case "$WPTS_SUITE" in
    MS-SMB2)     WPTS_SUITE_DLL="MS-SMB2_ServerTestSuite.dll";     WPTS_TRX="SMB2TestResult.trx" ;;
    MS-FSA)      WPTS_SUITE_DLL="MS-FSA_ServerTestSuite.dll";      WPTS_TRX="FSATestResult.trx" ;;
    MS-FSAModel) WPTS_SUITE_DLL="MS-FSAModel_ServerTestSuite.dll"; WPTS_TRX="FSAModelTestResult.trx" ;;
    MS-SMB2Model) WPTS_SUITE_DLL="MS-SMB2Model_ServerTestSuite.dll"; WPTS_TRX="SMB2ModelTestResult.trx" ;;
    *) echo "unknown WPTS_SUITE: $WPTS_SUITE" >&2; exit 2 ;;
esac
WPTS_SUITE_PTFCONFIG="${WPTS_SUITE}_ServerTestSuite.deployment.ptfconfig"

SUT_IP="10.0.0.1"
# Second SUT IP for SMB3 multichannel (a redundant "NIC"). Only wired up when
# CHIMERA_SMB_MULTICHANNEL=1; the WPTS MultipleChannel cases establish the
# alternative channel against it (and the main channel queries it back via
# FSCTL_QUERY_NETWORK_INTERFACE_INFO).
SUT_IP2="10.0.0.2"
# IPv6 SUT address for SMB3 multichannel. Only wired up when
# CHIMERA_SMB_MULTICHANNEL=1; the NetworkInterfaceInfo_Query_ReturnsIPv4IPv6
# case requires the server to advertise both an IPv4 and an IPv6 interface over
# FSCTL_QUERY_NETWORK_INTERFACE_INFO. ULA address (RFC 4193).
SUT_IPV6="fd00::1"
NETNS_NAME="wpts_smb_$$_$(date +%s%N)"
DUMMY_IF="wpts0"
BUILD_DIR=$(dirname "$(dirname "$CHIMERA_BINARY")")
SESSION_DIR=$(mktemp -d "${BUILD_DIR}/wpts_smb_session_XXXXXX")
CONFIG_FILE="${SESSION_DIR}/chimera.json"
CHIMERA_LOG="${SESSION_DIR}/chimera_stderr.log"
RESULT_DIR="${WPTS_RESULT_DIR:-${SESSION_DIR}/results}"
CHIMERA_PID=""

# WPTS-required share names. Each gets its own VFS mount so the share root
# exists and is isolated (mirrors how the KVM config mounts at /share).
SHARES=(SMBBasic SMBEncrypted FileShare ShareForceLevel2)

# The MS-SMB2Model AppInstanceId model needs two extra shares: one whose local
# path DIFFERS from SMBBasic (its own mount) and one whose local path is the
# SAME as SMBBasic (a second share name over the SMBBasic mount, added in
# generate_config below).
if [ "$WPTS_SUITE" = "MS-SMB2Model" ]; then
    SHARES+=(DifferentFromSMBBasic)
fi

cleanup() {
    if [ -n "$CHIMERA_PID" ]; then
        kill "$CHIMERA_PID" 2>/dev/null || true
        for _ in $(seq 1 20); do
            if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
                break
            fi
            sleep 0.1
        done
        if kill -0 "$CHIMERA_PID" 2>/dev/null; then
            kill -9 "$CHIMERA_PID" 2>/dev/null || true
        fi
        wait "$CHIMERA_PID" 2>/dev/null || true
    fi
    for pid in $(ip netns pids "${NETNS_NAME}" 2>/dev/null); do
        kill "$pid" 2>/dev/null || true
    done
    sleep 0.1
    for pid in $(ip netns pids "${NETNS_NAME}" 2>/dev/null); do
        kill -9 "$pid" 2>/dev/null || true
    done
    timeout 2s ip netns delete "${NETNS_NAME}" 2>/dev/null || true
    rm -rf "$SESSION_DIR"
    # The Bin-dir shadow may live outside SESSION_DIR (on the Bin dir's own
    # filesystem, so it can be hardlinked); clean it up explicitly.
    [ -n "${WPTS_STAGE_DIR:-}" ] && rm -rf "$WPTS_STAGE_DIR"
}
trap cleanup EXIT

generate_config() {
    local mounts="" shares="" sep=""

    # The mkfs-capable backends (memfs/diskfs/cairn) mount a named filesystem
    # "fs0" (shared by every share, matching the old shared "/" root); declare
    # it so the daemon ensures it exists before processing the mounts.
    local filesystems_line=""
    case "$BACKEND" in
        memfs|diskfs|cairn)
            filesystems_line="\"filesystems\": {
        \"fs0\": {\"module\": \"${BACKEND}\"}
    },"
            ;;
    esac

    # The seeded WPTS fixtures (symlink + MS-FSA) must land on the same
    # filesystem the shares mount.
    case "$BACKEND" in
        memfs|diskfs|cairn)
            export CHIMERA_SMB_SEED_PATH="fs0"
            ;;
    esac

    for share in "${SHARES[@]}"; do
        local mpath="/"
        case "$BACKEND" in
            linux|io_uring)
                mpath="${SESSION_DIR}/data/${share}"
                mkdir -p "$mpath"
                ;;
            memfs|diskfs|cairn)
                mpath="fs0"
                ;;
        esac
        mounts="${mounts}${sep}\"${share}\": {\"module\": \"${BACKEND}\", \"path\": \"${mpath}\"}"
        # FileShare is the designated continuous-availability share (matches
        # CAShareName in the ptfconfig); mark it CA so persistent handles are
        # granted there but not on the other (non-CA) shares.
        local share_ca=""
        if [ "${CHIMERA_SMB_PERSISTENT:-0}" = "1" ] && [ "$share" = "FileShare" ]; then
            share_ca=', "continuous_availability": true'
        fi
        # When persistent + (any) encryption are both on, the encrypted share
        # must ALSO be continuous-availability: the AppInstanceId_Encryption
        # failover cases open a persistent/DurableV2 handle on EncryptedFileShare
        # (= SMBEncrypted) and reclaim it across a failover, which a CA share
        # grants.  CA and encrypt_data are independent share flags, so the share
        # is both.
        if [ "${CHIMERA_SMB_PERSISTENT:-0}" = "1" ] && \
           { [ "${CHIMERA_SMB_ENCRYPTION:-0}" = "1" ] || \
             [ "${CHIMERA_SMB_PERSHARE_ENCRYPTION:-0}" = "1" ]; } && \
           [ "$share" = "SMBEncrypted" ]; then
            share_ca=', "continuous_availability": true'
        fi
        # SMBEncrypted is the designated per-share-encrypted share (matches
        # EncryptedFileShare in the ptfconfig); flag it so TREE_CONNECT
        # advertises SMB2_SHAREFLAG_ENCRYPT_DATA and its traffic is encrypted.
        # Set under global encryption (whole-session) OR per-share-only
        # encryption (CHIMERA_SMB_PERSHARE_ENCRYPTION: the share requires
        # encryption while the session stays cleartext, so unencrypted access to
        # it is rejected -- exercises the AppInstanceId encryption negatives).
        local share_enc=""
        if { [ "${CHIMERA_SMB_ENCRYPTION:-0}" = "1" ] || \
             [ "${CHIMERA_SMB_PERSHARE_ENCRYPTION:-0}" = "1" ]; } && \
           [ "$share" = "SMBEncrypted" ]; then
            share_enc=', "encrypt_data": true'
        fi
        # ShareForceLevel2 is the designated FORCE_LEVELII_OPLOCK share (matches
        # the ForceLevel2 share name in the ptfconfig): flag it so TREE_CONNECT
        # advertises SMB2_SHAREFLAG_FORCE_LEVELII_OPLOCK and oplock/lease grants
        # there are capped to LEVEL_II (WPTS OplockOnShareWithForceLevel2).
        local share_fl2=""
        if [ "$share" = "ShareForceLevel2" ]; then
            share_fl2=', "force_level2_oplock": true'
        fi
        shares="${shares}${sep}\"${share}\": {\"path\": \"/${share}\"${share_ca}${share_enc}${share_fl2}}"
        sep=",
        "
    done

    # AppInstanceId model (MS-SMB2Model): a second share NAME mapping to the SAME
    # local path as SMBBasic.  It shares SMBBasic's mount, so it is a share entry
    # only (no extra mount).
    if [ "$WPTS_SUITE" = "MS-SMB2Model" ]; then
        shares="${shares}${sep}\"SameWithSMBBasic\": {\"path\": \"/SMBBasic\"}"
    fi

    # Enable SMB3 durable/persistent handles when requested (the durable/
    # persistent WPTS cases need the feature on; default off keeps the rest of
    # the suite exercising the baseline path).
    local persistent_line=""
    if [ "${CHIMERA_SMB_PERSISTENT:-0}" = "1" ]; then
        persistent_line='"persistent_handles": true,'
    fi

    # Enable SMB3 transport compression when requested (the SMB2Compression
    # WPTS cases need the feature on; default off keeps the rest of the suite
    # exercising the uncompressed path).
    local compression_line=""
    if [ "${CHIMERA_SMB_COMPRESSION:-0}" = "1" ]; then
        compression_line='"compression": true,'
    fi

    # Advertise two NICs for SMB3 multichannel when requested.  The daemon
    # reports these back over FSCTL_QUERY_NETWORK_INTERFACE_INFO so the WPTS
    # MultipleChannel cases can discover the alternative server address.
    local multichannel_line=""
    if [ "${CHIMERA_SMB_MULTICHANNEL:-0}" = "1" ]; then
        # The first NIC is RSS-capable so the interface query returns a
        # non-zero Capability sample (RSS_CAPABLE, 0x1); the others keep 0.
        multichannel_line="\"multichannel\": [{\"address\": \"${SUT_IP}\", \"speed\": 10, \"rss\": true, \"rdma\": false}, {\"address\": \"${SUT_IP2}\", \"speed\": 10, \"rdma\": false}, {\"address\": \"${SUT_IPV6}\", \"speed\": 10, \"rdma\": false}],"
        # The MultipleChannel_Negative_SMB2002 case establishes its main channel
        # with the original SMB 2.0.2 dialect (then verifies the bind is refused),
        # so the multichannel harness lowers the dialect floor to 2.0.2.
        multichannel_line="${multichannel_line}
        \"min_dialect\": \"2.0.2\","
    fi

    # Enable SMB3 transport encryption when requested. "enabled" turns on global
    # (whole-session) encryption AND lets the per-share SMBEncrypted share opt in;
    # default off keeps the rest of the suite on the cleartext path.
    local encryption_line=""
    if [ "${CHIMERA_SMB_ENCRYPTION:-0}" = "1" ]; then
        encryption_line='"encryption": "enabled",'
    fi

    # Enable SMB3 directory leases when requested (the DirectoryLeasing WPTS
    # cases need the feature on; default off keeps the rest of the suite on the
    # baseline path where directory opens take no lease).
    local dirlease_line=""
    if [ "${CHIMERA_SMB_DIRLEASE:-0}" = "1" ]; then
        dirlease_line='"directory_leases": true,'
    fi

    cat > "$CONFIG_FILE" << EOF
{
    "server": {
        "named_streams": true,
        "threads": 4,
        "protocols": {
            "smb": {
                "enabled": true,
                ${persistent_line}
                ${compression_line}
                ${multichannel_line}
                ${encryption_line}
                ${dirlease_line}
                "leases": true,
                "oplocks": true
            },
            "nfs": {
                "versions": {
                    "3": { "external_portmap": false }
                }
            }
        }
    },
    ${filesystems_line}
    "mounts": {
        ${mounts}
    },
    "shares": {
        ${shares}
    },
    "users": [
        {
            "username": "administrator",
            "smbpasswd": "Password01!",
            "uid": 0,
            "gid": 0
        },
        {
            "username": "nonadmin",
            "smbpasswd": "Password01!",
            "uid": 1000,
            "gid": 1000
        }
    ]
}
EOF
}

generate_config

ulimit -l unlimited 2>/dev/null || true

# Network namespace with the SUT IP on a dummy interface. The driver connects
# to 10.0.0.1 from inside the same netns (locally routed).
ip netns add "${NETNS_NAME}"
ip netns exec "${NETNS_NAME}" ip link set lo up
ip netns exec "${NETNS_NAME}" ip link add "${DUMMY_IF}" type dummy
ip netns exec "${NETNS_NAME}" ip addr add "${SUT_IP}/24" dev "${DUMMY_IF}"
# Second address on the same dummy interface for multichannel: both the SUT's
# alternative NIC and the driver's second client NIC live here (loopback-routed
# within the netns, so a single device carrying both addresses is sufficient).
if [ "${CHIMERA_SMB_MULTICHANNEL:-0}" = "1" ]; then
    ip netns exec "${NETNS_NAME}" ip addr add "${SUT_IP2}/24" dev "${DUMMY_IF}"
    # IPv6 address so the daemon can advertise an AF_INET6 interface over
    # FSCTL_QUERY_NETWORK_INTERFACE_INFO (NetworkInterfaceInfo_Query_ReturnsIPv4IPv6).
    ip netns exec "${NETNS_NAME}" ip -6 addr add "${SUT_IPV6}/64" dev "${DUMMY_IF}"
fi
ip netns exec "${NETNS_NAME}" ip link set "${DUMMY_IF}" up

# When the symlink config is active, tell the daemon to seed the symbolic-link
# fixtures (a directory holding an in-path link + a dangling root-level link) on
# this run's backend module -- no SMB client can create a reparse-point symlink
# on an empty share, so the daemon seeds them at startup.  The daemon inherits
# this through `ip netns exec env` below; the matching ptfconfig paths are set
# in the staging section.
if [ "${CHIMERA_SMB_SYMLINK:-0}" = "1" ]; then
    export CHIMERA_SMB_SEED_SYMLINKS="$BACKEND"
fi

# The MS-FSA / MS-FSAModel suites open fixtures (ExistingFolder + ExistingFile.txt)
# they expect to pre-exist on the share; have the daemon seed them at startup.
if [ "$WPTS_SUITE" = "MS-FSA" ] || [ "$WPTS_SUITE" = "MS-FSAModel" ]; then
    export CHIMERA_SMB_SEED_FSA="$BACKEND"
fi

# Start the chimera daemon inside the netns
ip netns exec "${NETNS_NAME}" env \
    ASAN_OPTIONS="detect_leaks=0:handle_abort=2:print_cmdline=1" \
    "$CHIMERA_BINARY" ${CHIMERA_DEBUG:+-d} -c "$CONFIG_FILE" \
    >"$CHIMERA_LOG" 2>&1 &
CHIMERA_PID=$!

# Wait for SMB port to be ready
ready=0
for i in $(seq 1 50); do
    if ip netns exec "${NETNS_NAME}" bash -c "echo > /dev/tcp/${SUT_IP}/445" 2>/dev/null; then
        ready=1
        break
    fi
    if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
        echo "chimera daemon exited prematurely"
        echo "=== Chimera stderr ==="
        cat "$CHIMERA_LOG"
        exit 1
    fi
    sleep 0.1
done
if [ "$ready" != "1" ]; then
    echo "chimera SMB port ${SUT_IP}:445 never became ready"
    cat "$CHIMERA_LOG"
    exit 1
fi

# Stage a per-session shadow of the WPTS Bin dir.  PTF auto-loads the
# *.deployment.ptfconfig files sitting next to the test DLL and also writes its
# logs there, so running the suite straight out of the shared Bin dir would
# force every WPTS test to serialize on it.  Each session instead gets its own
# materialised copy of the Bin dir and runs vstest out of that.
#
# It must be a *real* directory of files, NOT a symlink farm: .NET resolves a
# symlinked assembly back to its real path, so PTF would look for the
# ptfconfig next to the original DLL (in the shared Bin dir) and the per-config
# overrides would never take effect.  Hardlinks (and copies) have no such
# resolution, so the staged DLL's real path is the shadow and PTF reads our
# staged ptfconfig.  Hardlinking is near-free but only works within a single
# filesystem, so the shadow is created on the Bin dir's own filesystem when a
# writable same-device location exists, falling back to a full copy otherwise.
WPTS_BIN_ABS=$(cd "${WPTS_BIN_DIR}" && pwd)
_bin_dev=$(stat -c %d "${WPTS_BIN_ABS}")
_shadow_parent="${SESSION_DIR}"
for _cand in "${WPTS_SHADOW_ROOT:-}" "$(dirname "${WPTS_BIN_ABS}")" "${TMPDIR:-/tmp}" /var/tmp; do
    [ -n "${_cand}" ] && [ -d "${_cand}" ] && [ -w "${_cand}" ] || continue
    if [ "$(stat -c %d "${_cand}" 2>/dev/null)" = "${_bin_dev}" ]; then
        _shadow_parent="${_cand}"
        break
    fi
done
WPTS_STAGE_DIR=$(mktemp -d "${_shadow_parent}/wpts_bin_XXXXXX")
if [ "$(stat -c %d "${WPTS_STAGE_DIR}")" = "${_bin_dev}" ]; then
    cp -al "${WPTS_BIN_ABS}/." "${WPTS_STAGE_DIR}/"
else
    cp -a "${WPTS_BIN_ABS}/." "${WPTS_STAGE_DIR}/"
fi

# Swap in our per-config ptfconfig fixtures as PRIVATE copies.  rm first: in
# the hardlink case the staged file still shares the shared Bin dir's inode, so
# editing it in place would corrupt the original.  Likewise drop any PTF/vstest
# scratch outputs carried over from the source so each session writes its own
# (the '.\TestLog' dir name is a literal backslash on Linux).
rm -f "${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig" \
      "${WPTS_STAGE_DIR}/${WPTS_SUITE_PTFCONFIG}" \
      "${WPTS_STAGE_DIR}/PTFApplicationLog.txt"
rm -rf "${WPTS_STAGE_DIR}/TestResults" "${WPTS_STAGE_DIR}/.\\TestLog"
cp "${WPTS_PTFCONFIG_DIR}/CommonTestSuite.deployment.ptfconfig" \
   "${WPTS_PTFCONFIG_DIR}/${WPTS_SUITE_PTFCONFIG}" \
   "${WPTS_STAGE_DIR}/"

# Advertise the second (non-administrator) local account the daemon serves
# (uid 1000, same PasswordForAllUsers). Cases that reconnect a durable/resilient
# handle as a different user (MS-SMB2 3.3.5.9.7 step 9 -> STATUS_ACCESS_DENIED)
# need a NonAdminUserName; without it the driver reports them Inconclusive.
sed -i \
    -e 's#<Property name="NonAdminUserName" value=""/>#<Property name="NonAdminUserName" value="nonadmin"/>#' \
    "${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig"

# When persistent handles are enabled, advertise the matching capability +
# CA-share to the test driver so the DurableHandleV2 / PersistentHandle cases
# become applicable (otherwise they are Inconclusive/skipped).
if [ "${CHIMERA_SMB_PERSISTENT:-0}" = "1" ]; then
    staged="${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig"
    sed -i \
        -e 's#<Property name="IsPersistentHandlesSupported" value="false"/>#<Property name="IsPersistentHandlesSupported" value="true"/>#' \
        -e 's#<Property name="CAShareName" value=""/>#<Property name="CAShareName" value="FileShare"/>#' \
        -e "s#<Property name=\"CAShareServerName\" value=\"\"/>#<Property name=\"CAShareServerName\" value=\"${SUT_IP}\"/>#" \
        "$staged"
fi

# When transport compression is enabled, advertise the supported algorithms and
# a compressed share so the SMB2Compression cases become applicable. Chimera
# implements Plain LZ77 and the chained Pattern_V1 run-length payload.
if [ "${CHIMERA_SMB_COMPRESSION:-0}" = "1" ]; then
    staged="${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig"
    sed -i \
        -e 's#<Property name="CompressedFileShare" value=""/>#<Property name="CompressedFileShare" value="SMBBasic"/>#' \
        -e 's#<Property name="IsChainedCompressionSupported" value="false"/>#<Property name="IsChainedCompressionSupported" value="true"/>#' \
        -e 's#<Property name="SupportedCompressionAlgorithms" value=""/>#<Property name="SupportedCompressionAlgorithms" value="LZ77;LZ77Huffman;LZNT1;Pattern_V1"/>#' \
        "$staged"
fi

# When multichannel is enabled, advertise the capability and the second
# server/client NIC addresses so the WPTS MultipleChannel cases become
# applicable (they assert serverIps.Count > 1 and the IsMultiChannelCapable
# capability; otherwise they are Inconclusive/skipped).
if [ "${CHIMERA_SMB_MULTICHANNEL:-0}" = "1" ]; then
    staged_common="${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig"
    staged_smb2="${WPTS_STAGE_DIR}/MS-SMB2_ServerTestSuite.deployment.ptfconfig"
    sed -i \
        -e 's#<Property name="IsMultiChannelCapable" value="false"/>#<Property name="IsMultiChannelCapable" value="true"/>#' \
        -e "s#<Property name=\"ClientNic2IPAddress\" value=\"\"/>#<Property name=\"ClientNic2IPAddress\" value=\"${SUT_IP2}\"/>#" \
        "$staged_common"
    sed -i \
        -e "s#<Property name=\"SutAlternativeIPAddress\" value=\"\"/>#<Property name=\"SutAlternativeIPAddress\" value=\"${SUT_IP2}\"/>#" \
        "$staged_smb2"
fi

# When encryption is enabled, advertise it to the driver so the Encryption cases
# become applicable: declare support, the per-share encrypted share, and that
# global encrypt-data is on. SutSupportedEncryptionAlgorithms is set
# unconditionally in the fixture: whenever a case offers ciphers, the driver
# checks the CipherId the server selected against it. A server with encryption
# off selects none (MS-SMB2 3.3.5.4), so cases that offer ciphers and check the
# selection (BVT_Negotiate_SMB311, Negotiate_SMB311_WithAllContexts) run in the
# encryption config.
if [ "${CHIMERA_SMB_ENCRYPTION:-0}" = "1" ]; then
    staged="${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig"
    sed -i \
        -e 's#<Property name="IsEncryptionSupported" value="false"/>#<Property name="IsEncryptionSupported" value="true"/>#' \
        -e 's#<Property name="IsGlobalEncryptDataEnabled" value="false"/>#<Property name="IsGlobalEncryptDataEnabled" value="true"/>#' \
        -e 's#<Property name="EncryptedFileShare" value=""/>#<Property name="EncryptedFileShare" value="SMBEncrypted"/>#' \
        "$staged"
fi

# Per-share-only encryption (CHIMERA_SMB_PERSHARE_ENCRYPTION): the SMBEncrypted
# share requires encryption while global encrypt-data stays OFF, so the server
# advertises encryption support and rejects unencrypted access to the encrypted
# share -- but unencrypted sessions to other shares are allowed.  This is what
# the AppInstanceId encryption cases need: the positive operates encrypted on
# the encrypted share, and the negatives (which call CheckServerEncrypt, only
# applicable when IsGlobalEncryptDataEnabled is FALSE) verify that an
# unencrypted open of the encrypted share is denied.  Declare support and the
# encrypted share, but leave IsGlobalEncryptDataEnabled false.
if [ "${CHIMERA_SMB_PERSHARE_ENCRYPTION:-0}" = "1" ]; then
    staged="${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig"
    sed -i \
        -e 's#<Property name="IsEncryptionSupported" value="false"/>#<Property name="IsEncryptionSupported" value="true"/>#' \
        -e 's#<Property name="EncryptedFileShare" value=""/>#<Property name="EncryptedFileShare" value="SMBEncrypted"/>#' \
        "$staged"
fi

# When directory leases are enabled, advertise the capability to the driver so
# the DirectoryLeasing cases become applicable (otherwise they are
# Inconclusive/skipped).
if [ "${CHIMERA_SMB_DIRLEASE:-0}" = "1" ]; then
    staged="${WPTS_STAGE_DIR}/CommonTestSuite.deployment.ptfconfig"
    sed -i \
        -e 's#<Property name="IsDirectoryLeasingSupported" value="false"/>#<Property name="IsDirectoryLeasingSupported" value="true"/>#' \
        "$staged"
fi

# When the symlink config is active, point the driver at the seeded fixtures so
# the CreateClose symlink cases become applicable: Symboliclink is the dangling
# root-level link, SymboliclinkInSubFolder is the link living inside a directory
# (so it is reached both as a path component and as the leaf).  The daemon
# created these at startup (CHIMERA_SMB_SEED_SYMLINKS above).
if [ "${CHIMERA_SMB_SYMLINK:-0}" = "1" ]; then
    staged="${WPTS_STAGE_DIR}/MS-SMB2_ServerTestSuite.deployment.ptfconfig"
    sed -i \
        -e 's#<Property name="Symboliclink" value=""/>#<Property name="Symboliclink" value="badlink"/>#' \
        -e 's#<Property name="SymboliclinkInSubFolder" value=""/>#<Property name="SymboliclinkInSubFolder" value="SymlinkTest\\link"/>#' \
        "$staged"
fi

mkdir -p "$RESULT_DIR"

FILTER_ARGS=()
if [ -n "${TEST_FILTER}" ]; then
    # TEST_FILTER is a comma-separated test-name list (a whole config-group's
    # allowlist).  Build an exact-match --TestCaseFilter ("Name=A|Name=B|...") so
    # we run EXACTLY the curated allowlist: vstest --Tests does *substring*
    # matching and would pull in non-allowlisted name variants.
    _wpts_filter=""
    IFS=',' read -ra _wpts_names <<< "${TEST_FILTER}"
    for _wpts_name in "${_wpts_names[@]}"; do
        [ -n "${_wpts_filter}" ] && _wpts_filter="${_wpts_filter}|"
        _wpts_filter="${_wpts_filter}Name=${_wpts_name}"
    done
    FILTER_ARGS=(--TestCaseFilter:"${_wpts_filter}")
fi

# Pre-seed the NuGet first-run "migration" marker so vstest never runs it.
#
# On its first startup NuGet performs a one-time migration; to make it run only
# once across processes it grabs a *global named mutex* "NuGet-Migrations". The
# .NET runtime backs a named mutex with a shared-memory file under the hardcoded
# /tmp/.dotnet/shm/session<SID>/ directory (NOT relocatable via TMPDIR/HOME --
# dotnet/runtime#49822). Under `ctest -j N` many wrapper invocations cold-start
# vstest at once and race on creating/acquiring that mutex; the loser aborts in
# ~2s with
#   System.IO.IOException: The system cannot open the device or file specified.
#                          : 'NuGet-Migrations'
# before any test body runs, and passes on --rerun-failed (tracker #733).
#
# The migration -- and therefore the mutex -- is taken ONLY when its completion
# marker is absent. The marker is a single empty file at
#   $HOME/.local/share/NuGet/Migrations/1
# (strace-confirmed). Once present, NuGet skips the migration entirely and never
# touches the NuGet-Migrations mutex -- so no mutex means no race, regardless of
# where the runtime decides to put the mutex's shm.
#
# Because we deliberately point HOME at the fresh per-session SESSION_DIR (to
# keep each run's NuGet/.NET state isolated), that marker is missing on EVERY
# run -- which is exactly why every run cold-starts the migration and races.
# The previous fix (#837) gave each vstest its own POSIX session id via
# `setsid` so it got a private shm dir; that did not work, because the migration
# still runs on every cold HOME and the NuGet-Migrations mutex is not actually
# scoped by the POSIX session id `setsid` changes. Seeding the marker removes
# the migration step itself, so the mutex is never created and the race cannot
# happen -- independent of where the shm lives.
NUGET_MIGRATIONS_DIR="${SESSION_DIR}/.local/share/NuGet/Migrations"
mkdir -p "${NUGET_MIGRATIONS_DIR}"
: > "${NUGET_MIGRATIONS_DIR}/1"

# Run the suite from inside the netns so it can reach the SUT IP.
# Suppress the .NET first-run experience (telemetry notice + dev-cert
# generation): it pollutes output and writes to HOME, which may be unset or
# read-only under ctest/CI.
ip netns exec "${NETNS_NAME}" env \
    DOTNET_CLI_TELEMETRY_OPTOUT=1 \
    DOTNET_NOLOGO=1 \
    DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1 \
    HOME="${SESSION_DIR}" \
    "$DOTNET" vstest "${WPTS_STAGE_DIR}/${WPTS_SUITE_DLL}" \
        "${FILTER_ARGS[@]}" \
        --logger:"trx;LogFileName=${WPTS_TRX}" \
        --ResultsDirectory:"${RESULT_DIR}"
VSTEST_RC=$?

echo "=== vstest exit code: ${VSTEST_RC} ==="

# Per-case JUnit for the CI report: a consolidated entry is one CTest test, so
# convert the TRX into a per-case JUnit (the smbtorture-style hook) when the
# caller asks.  Non-fatal -- a conversion failure must not fail the run.
if [ -n "${WPTS_JUNIT_FILE:-}" ] && [ -n "${WPTS_JUNIT_CONVERTER:-}" ]; then
    python3 "${WPTS_JUNIT_CONVERTER}" "${RESULT_DIR}/${WPTS_TRX}" \
        "${WPTS_JUNIT_FILE}" 2>/dev/null \
        || echo "WPTS JUnit conversion failed (non-fatal)"
fi

# Persist the daemon log alongside the TRX so a crash/abort is recoverable
# after the session dir is cleaned up.
cp -f "$CHIMERA_LOG" "${RESULT_DIR}/chimera_stderr.log" 2>/dev/null || true

# A daemon that died during the run is a finding in its own right: fail the
# test even if vstest itself reported success.
if ! kill -0 "$CHIMERA_PID" 2>/dev/null; then
    wait "$CHIMERA_PID" 2>/dev/null
    DAEMON_RC=$?
    echo "=== chimera daemon exited during run (rc=${DAEMON_RC}) ==="
    tail -80 "$CHIMERA_LOG" 2>/dev/null || true
    CHIMERA_PID=""
    [ "$VSTEST_RC" = "0" ] && VSTEST_RC=70
elif [ "$VSTEST_RC" != "0" ]; then
    echo "=== Chimera stderr (last 80 lines) ==="
    tail -80 "$CHIMERA_LOG" 2>/dev/null || true
fi

exit ${VSTEST_RC}
