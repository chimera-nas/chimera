// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * Unit test for the DCE/RPC context (policy) handle set a session holds:
 * issuing, validating and closing handles, the 16-handle limit, the isolation
 * of one session from another, and the reset a recycled session gets.
 */

#include <stdio.h>
#include <string.h>

#include "smb_session.h"
#include "smb_rpc_handles.h"

static int failures;

static void
report(
    const char *name,
    int         ok)
{
    if (ok) {
        printf("PASS: %s\n", name);
    } else {
        printf("FAIL: %s\n", name);
        failures++;
    }
} /* report */

static int
is_zero(const uint8_t uuid[16])
{
    static const uint8_t zero[16];

    return memcmp(uuid, zero, 16) == 0;
} /* is_zero */

/* Open every slot of a session's set; returns how many opens succeeded. */
static int
fill(
    struct chimera_smb_session *s,
    uint8_t                     ids[CHIMERA_SMB_RPC_MAX_HANDLES][16])
{
    int n = 0;

    for (int i = 0; i < CHIMERA_SMB_RPC_MAX_HANDLES; i++) {
        n += chimera_smb_rpc_handle_open(s, ids[i]) == 0;
    }
    return n;
} /* fill */

static int
all_valid(
    struct chimera_smb_session *s,
    uint8_t                     ids[CHIMERA_SMB_RPC_MAX_HANDLES][16])
{
    for (int i = 0; i < CHIMERA_SMB_RPC_MAX_HANDLES; i++) {
        if (!chimera_smb_rpc_handle_valid(s, ids[i])) {
            return 0;
        }
    }
    return 1;
} /* all_valid */

int
main(void)
{
    struct chimera_smb_session *s     = chimera_smb_session_create();
    struct chimera_smb_session *other = chimera_smb_session_create();
    uint8_t                     a[16], b[16], extra[16], zero[16] = { 0 };
    uint8_t                     never[16], untouched[16];
    uint8_t                     ids[CHIMERA_SMB_RPC_MAX_HANDLES][16];
    int                         rc, n, any;

    memset(a, 0, sizeof(a));
    rc = chimera_smb_rpc_handle_open(s, a);
    report("open returns a non-zero id with bit 0 of byte 0 set",
           rc == 0 && !is_zero(a) && (a[0] & 1));

    report("an open handle is valid", chimera_smb_rpc_handle_valid(s, a) == 1);

    rc = chimera_smb_rpc_handle_open(s, b);
    report("two opens return different ids", rc == 0 && memcmp(a, b, 16) != 0);

    report("the all-zero id is never valid",
           chimera_smb_rpc_handle_valid(s, zero) == 0 &&
           chimera_smb_rpc_handle_close(s, zero) == 0);

    memset(never, 0x5a, sizeof(never));
    report("an id never issued is not valid",
           chimera_smb_rpc_handle_valid(s, never) == 0);

    report("a handle of one session is not valid in another",
           chimera_smb_rpc_handle_valid(other, a) == 0 &&
           chimera_smb_rpc_handle_close(other, a) == 0 &&
           chimera_smb_rpc_handle_valid(s, a) == 1);

    rc = chimera_smb_rpc_handle_close(s, a);
    report("close frees the handle",
           rc == 1 && chimera_smb_rpc_handle_valid(s, a) == 0 &&
           chimera_smb_rpc_handle_valid(s, b) == 1);

    report("a second close returns 0", chimera_smb_rpc_handle_close(s, a) == 0);

    chimera_smb_rpc_handle_close(s, b);
    n = fill(s, ids);
    memset(untouched, 0xaa, sizeof(untouched));
    memcpy(extra, untouched, sizeof(extra));
    rc = chimera_smb_rpc_handle_open(s, extra);
    report("a 17th open fails and leaves the id untouched",
           n == CHIMERA_SMB_RPC_MAX_HANDLES && rc == -1 &&
           memcmp(extra, untouched, 16) == 0 && all_valid(s, ids));

    rc  = chimera_smb_rpc_handle_close(s, ids[7]);
    rc += chimera_smb_rpc_handle_open(s, extra) == 0;
    report("closing one of 16 makes room for one more",
           rc == 2 && chimera_smb_rpc_handle_valid(s, extra) == 1 &&
           chimera_smb_rpc_handle_valid(s, ids[7]) == 0 &&
           chimera_smb_rpc_handle_open(s, a) == -1);

    chimera_smb_rpc_handles_reset(s);
    any = chimera_smb_rpc_handle_valid(s, extra);
    for (int i = 0; i < CHIMERA_SMB_RPC_MAX_HANDLES; i++) {
        any |= chimera_smb_rpc_handle_valid(s, ids[i]);
    }
    report("reset clears every handle",
           !any && chimera_smb_rpc_handle_open(s, a) == 0);

    chimera_smb_session_destroy(other);
    chimera_smb_session_destroy(s);

    if (failures) {
        printf("%d check(s) FAILED\n", failures);
        return 1;
    }
    printf("all RPC handle checks passed\n");
    return 0;
} /* main */
