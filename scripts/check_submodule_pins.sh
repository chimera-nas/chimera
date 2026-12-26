#!/bin/bash
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense
#
# Fail when a change moves a submodule pin backwards.
#
# usage: check_submodule_pins.sh <base-rev> <head-rev>
#
# A submodule line is a single hash, so when two branches both advance it git
# can only show a conflict, and resolving it in favour of the older hash quietly
# drops whatever the newer pin carried.  For every submodule whose pin differs
# between <base-rev> (the tip of the branch being merged into) and <head-rev>
# (the change), require the new pin to descend from the old one.
#
# A rollback that is meant is allowed by a line of its own in a commit message
# of the change:
#
#     Allow-submodule-rollback: ext/libevpl
#
# Only submodules whose pin changed are initialised, with their history, so a
# change that touches none costs nothing.

set -u

base=$1
head=$2
status=0

changed=$(git diff --raw "$base" "$head" | awk '$1 == ":160000" && $2 == "160000" {print $6}')

for path in $changed; do
    old=$(git rev-parse "$base:$path")
    new=$(git rev-parse "$head:$path")

    git submodule update --init --filter=blob:none -- "$path" > /dev/null 2>&1
    if [ "$(git -C "$path" rev-parse --is-shallow-repository)" = true ]; then
        git -C "$path" fetch -q --unshallow --filter=blob:none origin
    fi
    git -C "$path" fetch -q origin "$old" "$new" 2> /dev/null

    if git -C "$path" merge-base --is-ancestor "$old" "$new"; then
        echo "ok: $path ${old:0:7} -> ${new:0:7} moves forward"
    elif git log --format=%B "$base..$head" | grep -qxF "Allow-submodule-rollback: $path"; then
        echo "allowed: $path ${old:0:7} -> ${new:0:7} is not a forward move, but the change says so"
    else
        echo "::error file=$path::$path moves from ${old:0:7} to ${new:0:7}, which does not contain ${old:0:7}. If another change advanced this pin first, keep the newer commit. If going back is intended, add the line 'Allow-submodule-rollback: $path' to a commit message."
        status=1
    fi
done

exit $status
