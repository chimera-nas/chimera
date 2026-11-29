#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense

# Usage: pynfs_test_wrapper_flags_test.sh <path to pynfs_test_wrapper.sh>
#
# Checks how pynfs_test_wrapper.sh turns its flag/code arguments into server
# configuration: NFSv4 delegations are on only when a whole word of the
# arguments selects them (deleg, delegations, or a DELEG* code, or
# PYNFS_FORCE_DELEG), never because of a no<flag> deselection such as nodeleg
# or nodelegations; and the test-only REST debug endpoint is configured, on
# loopback, only for the NFSv4.0 delegation runs that use the pynfs serverhelper.
# The wrapper stops after writing its configuration when
# PYNFS_WRAPPER_PRINT_CONFIG is set, so nothing here needs a daemon, a network
# namespace or pynfs.

set -u

WRAPPER=$1
failures=0
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# The wrapper derives its session directory from the daemon path, two levels up.
mkdir -p "$scratch/build/src/daemon"
BINARY="$scratch/build/src/daemon/chimera"

# The arguments pynfs/CMakeLists.txt builds for the combined memfs runs.
COMBINED_0="access acl commit compound create getattr getfh link lookup lookupp nverify open openconfirm opendowngrade putfh putpubfh putrootfh read readdir readlink releaselockowner remove rename restorefh savefh secinfo setattr setclientid setclientidconfirm verify write noclose nodelegations nolock nolockt nolocku norenew noreplay noSEC7"
COMBINED_1="bind_conn_to_session compound create_session currentstateid destroy_clientid getfh lookup lookupp open putfh reclaim_complete rename sequence verify xattr nocourteous nopnfs nodeleg nodestroy_session noexchange_id"
COMBINED_2="bind_conn_to_session compound create_session currentstateid destroy_clientid getfh lookup lookupp open putfh reclaim_complete rename sequence verify xattr copy sparse nocourteous nopnfs nodeleg nodestroy_session noexchange_id"

# check <name> <minor> <flags> <want deleg: true|false> <want rest: true|false> [ENV=VALUE]
check() {
    local name=$1 minor=$2 flags=$3 want_deleg=$4 want_rest=$5 envset=${6:-}
    local config got_deleg=false got_rest=false got_host=false

    # shellcheck disable=SC2086
    config=$(env PYNFS_WRAPPER_PRINT_CONFIG=1 $envset bash "$WRAPPER" "$BINARY" memfs "$minor" /nonexistent $flags 2>&1)

    grep -q '"nfs4_delegations": true' <<<"$config" && got_deleg=true
    grep -q '"rest_debug_fsops": true' <<<"$config" && got_rest=true
    grep -q '"rest_hostname": "127.0.0.1"' <<<"$config" && got_host=true

    if [ "$got_deleg" != "$want_deleg" ]; then
        echo "FAIL: $name: delegations $got_deleg, want $want_deleg"
        failures=$((failures + 1))
    elif [ "$got_rest" != "$want_rest" ]; then
        echo "FAIL: $name: REST debug endpoint $got_rest, want $want_rest"
        failures=$((failures + 1))
    elif [ "$got_rest" = "true" ] && [ "$got_host" != "true" ]; then
        echo "FAIL: $name: REST debug endpoint is not bound to loopback"
        failures=$((failures + 1))
    else
        echo "ok:   $name"
    fi
}

check "deleg selects delegations (4.1)"           1 "deleg"                  true  false
check "nodeleg deselects, delegations stay off"   1 "open nodeleg"           false false
check "delegations selects delegations (4.0)"     0 "delegations"            true  true
check "nodelegations deselects, delegations off"  0 "open nodelegations"     false false
check "DELEG code selects delegations (4.0)"      0 "DELEG16"                true  true
check "DELEG code selects delegations (4.1)"      1 "DELEG8"                 true  false
check "no delegation word"                        0 "open"                   false false
check "PYNFS_FORCE_DELEG selects delegations"     1 "DSESS9002"              true  false PYNFS_FORCE_DELEG=1
check "combined 4.0 run has delegations off"      0 "$COMBINED_0"            false false
check "combined 4.1 run has delegations off"      1 "$COMBINED_1"            false false
check "combined 4.2 run has delegations off"      2 "$COMBINED_2"            false false

if [ "$failures" -ne 0 ]; then
    echo "$failures check(s) failed"
    exit 1
fi
echo "all checks passed"
