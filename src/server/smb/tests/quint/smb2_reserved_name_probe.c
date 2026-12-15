/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * Reserved DOS device name probe.  MS-SMB2 3.3.5.9 has the server "verify the
 * file name in an implementation-specific manner", and the Windows behavior
 * note on that sentence says a Windows SMB2 server fails a CREATE with
 * STATUS_ACCESS_DENIED when the file name is LPT1-LPT9, COM1-COM9, PRN, AUX,
 * NUL, CON or CLOCK$.  Measured against Windows the refusal covers the bare
 * name only, in any case, for a file and for a directory; the same name with
 * an extension is created.
 *
 * The server must not make an entry under one of those names: a Windows
 * client reaches such an entry only through a path form that bypasses its own
 * name parsing, so to its user the entry is listed and cannot be opened or
 * removed.  The refusal is for a CREATE that may make the entry.  An open that
 * never creates is left to the lookup, so an entry made another way (another
 * protocol) stays reachable.
 */

#include "smb2_mbt_common.h"

static int failures = 0;

#define CHECK(cond, ...)                             \
        do {                                         \
            if (cond) {                              \
                printf("ok   - " __VA_ARGS__);       \
                printf("\n");                        \
            } else {                                 \
                printf("FAIL - " __VA_ARGS__);       \
                printf("\n");                        \
                failures++;                          \
            }                                        \
        } while (0)

#define NELEM(a) (sizeof(a) / sizeof((a)[0]))

/* The Windows list, as the behavior note gives it. */
static const char *const reserved[] = {
    "CON",  "PRN",  "AUX",    "NUL",
    "COM1", "COM2", "COM3",   "COM4",
    "COM5", "COM6", "COM7",   "COM8",
    "COM9", "LPT1", "LPT2",   "LPT3",
    "LPT4", "LPT5", "LPT6",   "LPT7",
    "LPT8", "LPT9", "CLOCK$",
};

/* The match is case-insensitive. */
static const char *const mixed_case[] = {
    "Con", "prn", "aUx", "nul", "Clock$", "com1", "Com9", "lpt1", "lPT9",
};

/* Names that only resemble a reserved one, and a reserved one carrying an
 * extension.  All of these are ordinary names. */
static const char *const ordinary[] = {
    "CON.txt",
    "nul.tar.gz",
    "LPT1.txt",
    "COM9.log",
    "CLOCK$.txt",
    "CONSOLE",
    "CON1",
    "NULL",
    "AUXX",
    "PRN_",
    "COM",
    "COM0",
    "COM10",
    "LPT",
    "LPT0",
    "LPT10",
    "xCON",
    "CLOCK",
    "CLOCK$$",
};

/* Send one CREATE and close the handle if the server granted one, so a wrong
 * success does not leave an open behind for the next case. */
static uint32_t
try_create(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          disp,
    uint32_t          create_options,
    uint32_t         *r_action)
{
    struct smb2_create_out out;
    uint32_t               st;

    st = smb2_create_opts(c, name, disp, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, create_options, NULL, &out);

    if (r_action) {
        *r_action = out.action;
    }

    if (st == ST_SUCCESS) {
        smb2_close(c, out.file_id);
    }

    return st;
} /* try_create */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env   env;
    struct smb2_conn *c;
    uint32_t          st, action;
    size_t            i;

    smb2_env_start(&env);
    c = smb2_conn_open(&env);
    smb2_handshake(c);

    /* A bare reserved name is refused as a new file... */
    for (i = 0; i < NELEM(reserved); i++) {
        st = try_create(c, reserved[i], MBT_FILE_CREATE,
                        MBT_FILE_NON_DIRECTORY_FILE, NULL);
        CHECK(st == ST_ACCESS_DENIED,
              "CREATE file '%s' -> 0x%08x (want ACCESS_DENIED)",
              reserved[i], st);
    }

    /* ...in any case... */
    for (i = 0; i < NELEM(mixed_case); i++) {
        st = try_create(c, mixed_case[i], MBT_FILE_CREATE,
                        MBT_FILE_NON_DIRECTORY_FILE, NULL);
        CHECK(st == ST_ACCESS_DENIED,
              "CREATE file '%s' -> 0x%08x (want ACCESS_DENIED)",
              mixed_case[i], st);
    }

    /* ...and as a new directory. */
    for (i = 0; i < NELEM(reserved); i++) {
        st = try_create(c, reserved[i], MBT_FILE_CREATE,
                        MBT_FILE_DIRECTORY_FILE, NULL);
        CHECK(st == ST_ACCESS_DENIED,
              "CREATE directory '%s' -> 0x%08x (want ACCESS_DENIED)",
              reserved[i], st);
    }

    /* Every disposition that can make the entry is refused, not only
     * FILE_CREATE. */
    st = try_create(c, "PRN", MBT_FILE_OPEN_IF,
                    MBT_FILE_NON_DIRECTORY_FILE, NULL);
    CHECK(st == ST_ACCESS_DENIED,
          "CREATE 'PRN' OPEN_IF -> 0x%08x (want ACCESS_DENIED)", st);

    st = try_create(c, "PRN", MBT_FILE_OVERWRITE_IF,
                    MBT_FILE_NON_DIRECTORY_FILE, NULL);
    CHECK(st == ST_ACCESS_DENIED,
          "CREATE 'PRN' OVERWRITE_IF -> 0x%08x (want ACCESS_DENIED)", st);

    st = try_create(c, "PRN", MBT_FILE_SUPERSEDE,
                    MBT_FILE_NON_DIRECTORY_FILE, NULL);
    CHECK(st == ST_ACCESS_DENIED,
          "CREATE 'PRN' SUPERSEDE -> 0x%08x (want ACCESS_DENIED)", st);

    st = try_create(c, "PRN", MBT_FILE_OPEN_IF,
                    MBT_FILE_DIRECTORY_FILE, NULL);
    CHECK(st == ST_ACCESS_DENIED,
          "CREATE directory 'PRN' OPEN_IF -> 0x%08x (want ACCESS_DENIED)", st);

    /* The name is matched as the final path component, wherever it sits. */
    st = try_create(c, "sub", MBT_FILE_CREATE, MBT_FILE_DIRECTORY_FILE,
                    &action);
    CHECK(st == ST_SUCCESS && action == MBT_FILE_ACT_CREATED,
          "CREATE directory 'sub' -> 0x%08x action=%u", st, action);

    st = try_create(c, "sub\\AUX", MBT_FILE_CREATE,
                    MBT_FILE_NON_DIRECTORY_FILE, NULL);
    CHECK(st == ST_ACCESS_DENIED,
          "CREATE file 'sub\\AUX' -> 0x%08x (want ACCESS_DENIED)", st);

    st = try_create(c, "sub\\nul", MBT_FILE_CREATE,
                    MBT_FILE_DIRECTORY_FILE, NULL);
    CHECK(st == ST_ACCESS_DENIED,
          "CREATE directory 'sub\\nul' -> 0x%08x (want ACCESS_DENIED)", st);

    st = try_create(c, "sub\\AUX.log", MBT_FILE_CREATE,
                    MBT_FILE_NON_DIRECTORY_FILE, &action);
    CHECK(st == ST_SUCCESS && action == MBT_FILE_ACT_CREATED,
          "CREATE file 'sub\\AUX.log' -> 0x%08x action=%u", st, action);

    /* No refused CREATE left an entry behind, and an open that cannot create
     * is answered by the lookup, not by the name check. */
    for (i = 0; i < NELEM(reserved); i++) {
        st = try_create(c, reserved[i], MBT_FILE_OPEN, 0, NULL);
        CHECK(st == ST_OBJECT_NAME_NOT_FOUND,
              "OPEN '%s' -> 0x%08x (want OBJECT_NAME_NOT_FOUND)",
              reserved[i], st);
    }

    st = try_create(c, "CON", MBT_FILE_OVERWRITE, 0, NULL);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND,
          "OVERWRITE 'CON' -> 0x%08x (want OBJECT_NAME_NOT_FOUND)", st);

    /* An entry that already carries a reserved name -- made by another route
     * (another protocol, or, as here, an SMB rename, which this check does not
     * gate) -- stays reachable and removable over SMB: the refusal is only for
     * a CREATE that would make the entry.  Seed one with a rename, then open,
     * overwrite and delete it. */
    {
        struct smb2_create_out seed;

        st = smb2_create_opts(c, "seed", MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                              MBT_FILE_SHARE_RWD, MBT_FILE_NON_DIRECTORY_FILE,
                              NULL, &seed);
        CHECK(st == ST_SUCCESS, "CREATE 'seed' -> 0x%08x", st);

        st = smb2_rename(c, seed.file_id, "AUX", 0);
        CHECK(st == ST_SUCCESS, "RENAME 'seed' -> 'AUX' -> 0x%08x", st);

        smb2_close(c, seed.file_id);
    }

    /* FILE_OPEN never creates, so it reaches the existing entry... */
    st = try_create(c, "AUX", MBT_FILE_OPEN, 0, &action);
    CHECK(st == ST_SUCCESS && action == MBT_FILE_ACT_OPENED,
          "OPEN existing 'AUX' -> 0x%08x action=%u (want opened)", st, action);

    /* ...in any case... */
    st = try_create(c, "aux", MBT_FILE_OPEN, 0, &action);
    CHECK(st == ST_SUCCESS && action == MBT_FILE_ACT_OPENED,
          "OPEN existing 'aux' (other case) -> 0x%08x action=%u (want opened)",
          st, action);

    /* ...and FILE_OVERWRITE never creates either, so it reaches and truncates
     * the existing entry. */
    st = try_create(c, "AUX", MBT_FILE_OVERWRITE, MBT_FILE_NON_DIRECTORY_FILE,
                    &action);
    CHECK(st == ST_SUCCESS && action == MBT_FILE_ACT_OVERWRITTEN,
          "OVERWRITE existing 'AUX' -> 0x%08x action=%u (want overwritten)",
          st, action);

    /* A disposition that could create is still refused on the existing entry,
    * never looking it up (the create would otherwise be a name collision). */
    st = try_create(c, "AUX", MBT_FILE_OPEN_IF, MBT_FILE_NON_DIRECTORY_FILE,
                    NULL);
    CHECK(st == ST_ACCESS_DENIED,
          "OPEN_IF existing 'AUX' -> 0x%08x (want ACCESS_DENIED)", st);

    /* FILE_OPEN with delete-on-close removes it, so it can be cleaned up over
     * SMB; afterwards it is gone. */
    st = try_create(c, "AUX", MBT_FILE_OPEN,
                    MBT_FILE_NON_DIRECTORY_FILE | MBT_FILE_DELETE_ON_CLOSE,
                    NULL);
    CHECK(st == ST_SUCCESS,
          "OPEN+DELETE_ON_CLOSE existing 'AUX' -> 0x%08x (want success)", st);

    st = try_create(c, "AUX", MBT_FILE_OPEN, 0, NULL);
    CHECK(st == ST_OBJECT_NAME_NOT_FOUND,
          "OPEN removed 'AUX' -> 0x%08x (want OBJECT_NAME_NOT_FOUND)", st);

    /* An extension, or any other difference, makes it an ordinary name. */
    for (i = 0; i < NELEM(ordinary); i++) {
        st = try_create(c, ordinary[i], MBT_FILE_CREATE,
                        MBT_FILE_NON_DIRECTORY_FILE, &action);
        CHECK(st == ST_SUCCESS && action == MBT_FILE_ACT_CREATED,
              "CREATE file '%s' -> 0x%08x action=%u (want created)",
              ordinary[i], st, action);
    }

    smb2_env_stop(&env);

    if (failures) {
        fprintf(stderr, "%d reserved-name check(s) FAILED\n", failures);
        return 1;
    }
    printf("all reserved-name checks passed\n");
    return 0;
} /* main */
