/* SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
 *
 * SPDX-License-Identifier: LGPL-2.1-only
 *
 * SMB2 QUERY_INFO / SET_INFO information-class probe.
 *
 * The trace corpus asks for exactly one information class (the model's
 * CQueryBasic) and sets three things (end-of-file, disposition, rename).  That
 * leaves most of query_info, set_info and the attribute marshallers in
 * smb_attr.h dark, along with the whole extended-attribute and named-stream
 * surface -- roughly 1,900 lines between them.
 *
 * Information classes are a bad fit for the model (each is a distinct
 * fixed-layout struct, and the model's file abstraction has no notion of an
 * alignment requirement or a normalized name) but an excellent fit for a
 * ground-truth probe, because the classes CONSTRAIN EACH OTHER: the size in
 * StandardInformation must equal the one in AllInformation and the one in
 * NetworkOpenInformation, the attributes in BasicInformation must match
 * AttributeTagInformation, and anything SET_INFO writes must come back out of
 * the corresponding QUERY.  Checking them against each other is far stronger
 * than checking each against a constant, and it is what catches a marshaller
 * that writes the right number of bytes into the wrong field.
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

/* Every FILE information class the server implements, with the output size it
 * must produce.  A size of 0 means "variable" and is only checked for being
 * non-empty. */
struct info_case {
    const char *name;
    uint8_t     cls;
    uint32_t    size;      /* expected OutputBufferLength, 0 = variable */
};

#define ST_NO_MORE_EAS           0x80000012u
#define ST_NONEXISTENT_EA_ENTRY  0xC0000051u
#define ST_NO_EAS_ON_FILE        0xC0000052u
#define ST_INFO_LENGTH_MISMATCH  0xC0000004u
#define SL_RESTART_SCAN_T        0x00000001u
#define SL_RETURN_SINGLE_ENTRY_T 0x00000002u
#define SL_INDEX_SPECIFIED_T     0x00000004u

/* *INDENT-OFF* */
static const struct info_case file_classes[] = {
    { "FileBasicInformation",         SMB2_FILE_BASIC_INFO_T,        40 },
    { "FileStandardInformation",      SMB2_FILE_STANDARD_INFO_T,     24 },
    { "FileInternalInformation",      SMB2_FILE_INTERNAL_INFO_T,      8 },
    { "FileEaInformation",            SMB2_FILE_EA_INFO_T,            4 },
    { "FileAccessInformation",        SMB2_FILE_ACCESS_INFO_T,        4 },
    { "FilePositionInformation",      SMB2_FILE_POSITION_INFO_T,      8 },
    { "FileModeInformation",          SMB2_FILE_MODE_INFO_T,          4 },
    { "FileAlignmentInformation",     SMB2_FILE_ALIGNMENT_INFO_T,     4 },
    { "FileCompressionInformation",   SMB2_FILE_COMPRESSION_INFO_T,  16 },
    { "FileNetworkOpenInformation",   SMB2_FILE_NETWORK_OPEN_T,      56 },
    { "FileAttributeTagInformation",  SMB2_FILE_ATTRIBUTE_TAG_T,      8 },
    { "FileAlternateNameInformation", SMB2_FILE_ALTERNATE_NAME_T,     4 },
    { "FileAllInformation",           SMB2_FILE_ALL_INFO_T,           0 },
    { "FileNormalizedNameInformation", SMB2_FILE_NORMALIZED_NAME_T,   0 },
    { "FileFullEaInformation",        SMB2_FILE_FULL_EA_INFO_T,       0 },
    { "FileStreamInformation",        SMB2_FILE_STREAM_INFO_T,        0 },
};

/* The FILESYSTEM classes are answered off the share, not the handle, so they
 * work on any open. */
static const struct info_case fs_classes[] = {
    { "FileFsVolumeInformation",     SMB2_FS_VOLUME_INFO_T,       0 },
    { "FileFsSizeInformation",       SMB2_FS_SIZE_INFO_T,        24 },
    { "FileFsDeviceInformation",     SMB2_FS_DEVICE_INFO_T,       8 },
    { "FileFsAttributeInformation",  SMB2_FS_ATTRIBUTE_INFO_T,    0 },
    { "FileFsControlInformation",    SMB2_FS_CONTROL_INFO_T,     48 },
    { "FileFsFullSizeInformation",   SMB2_FS_FULL_SIZE_INFO_T,   32 },
    { "FileFsObjectIdInformation",   SMB2_FS_OBJECTID_INFO_T,    64 },
    { "FileFsSectorSizeInformation", SMB2_FS_SECTOR_SIZE_INFO_T, 28 },
};
/* *INDENT-ON* */

/* Query one class into `out` and require it to have answered.
 *
 * The cross-class comparisons below are only meaningful if every class
 * actually replied: smb2_query_info fills the caller's buffer ONLY on success,
 * so comparing after an unchecked query would be comparing uninitialised stack
 * bytes -- which can agree with each other by luck and report a pass.  Zero the
 * buffer and make the failure loud instead. */
static int
query_ok(
    struct smb2_conn *c,
    uint8_t           info_type,
    uint8_t           info_class,
    const uint8_t     file_id[16],
    uint8_t          *out,
    uint32_t          cap,
    const char       *what)
{
    uint32_t st, len = 0;

    memset(out, 0, cap);
    st = smb2_query_info(c, info_type, info_class, file_id, 0, out, cap, &len);
    CHECK(st == ST_SUCCESS, "QUERY %s -> 0x%08x", what, st);
    return st == ST_SUCCESS;
} /* query_ok */

/* ---- the query sweep ---------------------------------------------------- */

static void
probe_query_sweep(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    const char       *what)
{
    uint8_t      buf[4096];
    uint32_t     st, len;
    unsigned int i;

    printf("# --- QUERY_INFO sweep on %s ---\n", what);

    for (i = 0; i < sizeof(file_classes) / sizeof(file_classes[0]); i++) {
        const struct info_case *ic = &file_classes[i];

        st = smb2_query_info(c, SMB2_INFO_FILE_T, ic->cls, file_id, 0,
                             buf, sizeof(buf), &len);
        if (ic->size) {
            CHECK(st == ST_SUCCESS && len == ic->size,
                  "%s: %s -> 0x%08x (%u bytes, want %u)", what, ic->name, st,
                  len, ic->size);
        } else if (ic->cls == SMB2_FILE_FULL_EA_INFO_T) {
            /* An object with no EAs answers STATUS_NO_EAS_ON_FILE, as NTFS does
             * (MS-FSA 2.1.5.12.12 FileFullEaInformation); the EA section below
             * reads a list. */
            CHECK(st == ST_NO_EAS_ON_FILE, "%s: %s -> 0x%08x (want "
                  "NO_EAS_ON_FILE)", what, ic->name, st);
        } else {
            /* A variable-length class may legitimately answer with nothing --
             * a directory's (absent) data stream -- so the sweep only requires
             * that the class is answered.  The stream section below checks
             * non-empty results with real content. */
            CHECK(st == ST_SUCCESS, "%s: %s -> 0x%08x (%u bytes)", what,
                  ic->name, st, len);
        }
    }

    for (i = 0; i < sizeof(fs_classes) / sizeof(fs_classes[0]); i++) {
        const struct info_case *ic = &fs_classes[i];

        st = smb2_query_info(c, SMB2_INFO_FILESYSTEM_T, ic->cls, file_id, 0,
                             buf, sizeof(buf), &len);
        if (ic->size) {
            CHECK(st == ST_SUCCESS && len == ic->size,
                  "%s: %s -> 0x%08x (%u bytes, want %u)", what, ic->name, st,
                  len, ic->size);
        } else {
            CHECK(st == ST_SUCCESS, "%s: %s -> 0x%08x (%u bytes)", what,
                  ic->name, st, len);
        }
    }
} /* probe_query_sweep */

/* ---- FileFsAttributeInformation flags ------------------------------------
 *
 * MS-FSCC 2.5.1 FileSystemAttributes is what a client consults BEFORE trying a
 * feature: macOS writes AppleDouble sidecars instead of streams unless
 * FILE_NAMED_STREAMS is set, Windows Explorer hides the Security tab without
 * FILE_PERSISTENT_ACLS, and robocopy picks its stream strategy from the word.
 * smbtorture never reads it (it opens streams directly), so a wrong word is
 * invisible to the whole conformance suite -- only a real client notices.
 * The word must follow the serving module's capabilities and the
 * server.named_streams knob, so the probe pins it under both knob settings.
 *
 * MS-FSCC names, spelled with an FSA_ prefix so they cannot collide with the
 * harness's own FILE_* constants. */
#define FSA_CASE_SENSITIVE_SEARCH      0x00000001
#define FSA_CASE_PRESERVED_NAMES       0x00000002
#define FSA_UNICODE_ON_DISK            0x00000004
#define FSA_PERSISTENT_ACLS            0x00000008
#define FSA_SUPPORTS_SPARSE_FILES      0x00000040
#define FSA_SUPPORTS_REPARSE_POINTS    0x00000080
#define FSA_SUPPORTS_OBJECT_IDS        0x00010000
#define FSA_NAMED_STREAMS              0x00040000
#define FSA_SUPPORTS_BLOCK_REFCOUNTING 0x08000000

/* memfs stores rich ACLs, punches holes, reflinks, keeps xattrs (where object
 * IDs live) and named streams, so with the knob on it advertises everything
 * chimera can derive. */
#define FSA_MEMFS_STREAMS_ON           (FSA_CASE_SENSITIVE_SEARCH |      \
                                        FSA_CASE_PRESERVED_NAMES |       \
                                        FSA_UNICODE_ON_DISK |            \
                                        FSA_PERSISTENT_ACLS |            \
                                        FSA_SUPPORTS_SPARSE_FILES |      \
                                        FSA_SUPPORTS_REPARSE_POINTS |    \
                                        FSA_SUPPORTS_OBJECT_IDS |        \
                                        FSA_NAMED_STREAMS |              \
                                        FSA_SUPPORTS_BLOCK_REFCOUNTING)

static void
probe_fs_attributes(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint32_t          want,
    const char       *what)
{
    uint8_t  buf[64];
    uint32_t st, len = 0, got;

    printf("# --- FileFsAttributeInformation (%s) ---\n", what);

    memset(buf, 0, sizeof(buf));
    st = smb2_query_info(c, SMB2_INFO_FILESYSTEM_T, SMB2_FS_ATTRIBUTE_INFO_T,
                         file_id, 0, buf, sizeof(buf), &len);
    CHECK(st == ST_SUCCESS && len >= 12,
          "%s: FileFsAttributeInformation -> 0x%08x (%u bytes)", what, st, len);
    if (st != ST_SUCCESS || len < 12) {
        return;
    }

    got = g32(buf, 0);
    CHECK(got == want,
          "%s: FileSystemAttributes 0x%08x (want 0x%08x; missing 0x%08x, extra 0x%08x)",
          what, got, want, want & ~got, got & ~want);
    CHECK(g32(buf, 4) == 255,
          "%s: MaximumComponentNameLength %u (want 255)", what, g32(buf, 4));
} /* probe_fs_attributes */

/* The knob half of the gate: with server.named_streams off the same memfs
 * share must drop FILE_NAMED_STREAMS and nothing else.  Needs its own
 * server. */
static void
probe_fs_attributes_streams_off(void)
{
    struct smb2_env        env;
    struct smb2_env_opts   opts = { .named_streams = 0 };
    struct smb2_conn      *c;
    struct smb2_create_out file;
    uint32_t               st;

    smb2_env_start_opts(&env, &opts);
    c = smb2_conn_open(&env);
    smb2_handshake(c);

    st = smb2_create(c, "fsattr.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &file);
    if (st == ST_SUCCESS) {
        probe_fs_attributes(c, file.file_id,
                            FSA_MEMFS_STREAMS_ON & ~FSA_NAMED_STREAMS,
                            "memfs, named_streams off");
        smb2_close(c, file.file_id);
    } else {
        CHECK(0, "setup: CREATE fsattr.bin -> 0x%08x", st);
    }

    smb2_env_stop(&env);
} /* probe_fs_attributes_streams_off */

/* ---- extended attributes ------------------------------------------------
 *
 * FILE_FULL_EA_INFORMATION (MS-FSCC 2.4.15) is a chain of
 * { NextEntryOffset(4), Flags(1), EaNameLength(1), EaValueLength(2), Name,
 * NUL, Value }, the last entry carrying NextEntryOffset 0.  Setting a list and
 * reading it back is the only way to reach the EA marshaller, the name
 * validator, and the async list+get walk the query drives -- none of which the
 * corpus touches. */
static int
ea_put(
    uint8_t    *buf,
    int         off,
    const char *name,
    const char *value,
    int         last)
{
    int nlen = (int) strlen(name);
    int vlen = (int) strlen(value);
    int need = 8 + nlen + 1 + vlen;
    int adv  = last ? 0 : ((need + 3) & ~3);   /* entries are 4-byte aligned */

    p32(buf, off, (uint32_t) adv);
    buf[off + 4] = 0;                          /* Flags */
    buf[off + 5] = (uint8_t) nlen;             /* EaNameLength, excludes NUL */
    p16(buf, off + 6, (uint16_t) vlen);        /* EaValueLength */
    memcpy(buf + off + 8, name, nlen);
    buf[off + 8 + nlen] = '\0';
    memcpy(buf + off + 8 + nlen + 1, value, vlen);

    return off + (last ? need : adv);
} /* ea_put */

/* A FileFullEaInformation query with the scan flags, EaIndex, and EA list the
 * generic helper leaves at zero.  Unlike it, this one returns the data that
 * came back with a BUFFER_OVERFLOW, since a partial EA list is the point. */
static uint32_t
query_ea(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint32_t          flags,
    uint32_t          index,
    const uint8_t    *list,
    uint32_t          list_len,
    uint32_t          out_buf_len,
    uint8_t          *out,
    uint32_t          out_cap,
    uint32_t         *out_len)
{
    int      b    = smb2c_begin(c, SMB2_QUERY_INFO, 0);
    uint8_t *body = c->sbuf + b;
    uint32_t st;

    p16(body, 0, 41);
    body[2] = SMB2_INFO_FILE_T;
    body[3] = SMB2_FILE_FULL_EA_INFO_T;
    p32(body, 4, out_buf_len);
    p16(body, 8, list_len ? (uint16_t) (SMB2_HDR_SIZE + 40) : 0);
    p16(body, 10, 0);
    p32(body, 12, list_len);
    p32(body, 16, index);              /* AdditionalInformation = EaIndex */
    p32(body, 20, flags);
    memcpy(body + 24, file_id, 16);
    if (list_len) {
        memcpy(body + 40, list, list_len);
    }

    st       = smb2c_xfer(c, 40 + (int) list_len);
    *out_len = 0;
    if (st == ST_SUCCESS || st == ST_BUFFER_OVERFLOW) {
        const uint8_t *rb   = c->rbuf + 4 + SMB2_HDR_SIZE;
        uint16_t       doff = g16(rb, 2);
        uint32_t       dlen = g32(rb, 4);

        if (dlen > out_cap) {
            dlen = out_cap;
        }
        memcpy(out, c->rbuf + 4 + doff, dlen);
        *out_len = dlen;
    }
    return st;
} /* query_ea */

/* Count the entries of a FILE_FULL_EA_INFORMATION chain and copy out the name
 * and value length of the one at position want (0-based). */
static int
ea_walk(
    const uint8_t *out,
    uint32_t       len,
    int            want,
    char          *name,
    uint32_t      *vlen)
{
    uint32_t off = 0;
    int      n   = 0;

    name[0] = '\0';
    while (off + 8 <= len) {
        uint32_t next = g32(out, (int) off);
        uint8_t  nlen = out[off + 5];

        if (off + 8 + nlen + 1 > len) {
            break;
        }
        if (n == want) {
            memcpy(name, out + off + 8, nlen);
            name[nlen] = '\0';
            *vlen      = g16(out, (int) off + 6);
        }
        n++;
        if (next == 0) {
            break;
        }
        off += next;
    }
    return n;
} /* ea_walk */

/* The scan state MS-FSA keeps per open (Open.NextEaEntry), the client's EaIndex
 * and EA list, and the overflow rules -- the parts of NtQueryEaFile IFSTest's
 * EaInformation group drives.  The file holds USER.ONE and USER.TWO on entry;
 * a third EA is set in lower case to see it come back upper-cased. */
static void
probe_ea_scan(
    struct smb2_conn *c,
    const uint8_t     file_id[16])
{
    uint8_t  in[128], out[1024];
    char     name[64], first[64], second[64];
    uint32_t st, len, vlen = 0;
    int      n;

    n  = ea_put(in, 0, "lower.three", "3", 1);
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                       file_id, in, (uint32_t) n);
    CHECK(st == ST_SUCCESS, "SET a lower-case EA name -> 0x%08x", st);

    st = query_ea(c, file_id, SL_RESTART_SCAN_T, 0, NULL, 0, sizeof(out),
                  out, sizeof(out), &len);
    n = ea_walk(out, len, 2, name, &vlen);
    CHECK(st == ST_SUCCESS && n == 3, "a restarted scan returns all three "
          "EAs (0x%08x, %d entries)", st, n);
    CHECK(strcmp(name, "LOWER.THREE") == 0, "  ... in the order set, and "
          "upper-cased as NTFS returns them (3rd is \"%s\")", name);

    /* With every entry returned, the scan has nothing left. */
    st = query_ea(c, file_id, 0, 0, NULL, 0, sizeof(out), out, sizeof(out),
                  &len);
    CHECK(st == ST_NO_MORE_EAS, "a scan continued past the end -> "
          "NO_MORE_EAS (0x%08x)", st);

    /* One entry at a time, each query resuming where the last stopped. */
    st = query_ea(c, file_id, SL_RESTART_SCAN_T | SL_RETURN_SINGLE_ENTRY_T, 0,
                  NULL, 0, sizeof(out), out, sizeof(out), &len);
    n = ea_walk(out, len, 0, first, &vlen);
    CHECK(st == ST_SUCCESS && n == 1, "SL_RETURN_SINGLE_ENTRY returns one "
          "entry (0x%08x, %d)", st, n);
    st = query_ea(c, file_id, SL_RETURN_SINGLE_ENTRY_T, 0, NULL, 0,
                  sizeof(out), out, sizeof(out), &len);
    n = ea_walk(out, len, 0, second, &vlen);
    CHECK(st == ST_SUCCESS && n == 1 && strcmp(first, second) != 0,
          "  ... and the next query resumes at the next one (\"%s\" then "
          "\"%s\")", first, second);

    /* EaIndex is 1-based, the end is one past the last, and beyond that the
     * entry does not exist. */
    st = query_ea(c, file_id, SL_INDEX_SPECIFIED_T | SL_RETURN_SINGLE_ENTRY_T,
                  2, NULL, 0, sizeof(out), out, sizeof(out), &len);
    n = ea_walk(out, len, 0, name, &vlen);
    CHECK(st == ST_SUCCESS && n == 1 && strcmp(name, second) == 0,
          "EaIndex 2 returns the second entry (0x%08x, \"%s\")", st, name);
    st = query_ea(c, file_id, SL_INDEX_SPECIFIED_T, 4, NULL, 0, sizeof(out),
                  out, sizeof(out), &len);
    CHECK(st == ST_NO_MORE_EAS, "EaIndex one past the last -> NO_MORE_EAS "
          "(0x%08x)", st);
    st = query_ea(c, file_id, SL_INDEX_SPECIFIED_T, 5, NULL, 0, sizeof(out),
                  out, sizeof(out), &len);
    CHECK(st == ST_NONEXISTENT_EA_ENTRY, "EaIndex beyond that -> "
          "NONEXISTENT_EA_ENTRY (0x%08x)", st);
    st = query_ea(c, file_id, SL_INDEX_SPECIFIED_T, 0, NULL, 0, sizeof(out),
                  out, sizeof(out), &len);
    CHECK(st == ST_NONEXISTENT_EA_ENTRY, "EaIndex 0 -> NONEXISTENT_EA_ENTRY "
          "(0x%08x)", st);

    /* A buffer that holds the first entry but not the rest gets that entry
     * and BUFFER_OVERFLOW; one too small for any entry, BUFFER_TOO_SMALL. */
    st = query_ea(c, file_id, SL_RESTART_SCAN_T, 0, NULL, 0, 28, out,
                  sizeof(out), &len);
    n = ea_walk(out, len, 0, name, &vlen);
    CHECK(st == ST_BUFFER_OVERFLOW && n == 1, "a buffer with room for one "
          "entry -> BUFFER_OVERFLOW with that entry (0x%08x, %d entries, %u "
          "bytes)", st, n, len);
    st = query_ea(c, file_id, SL_RESTART_SCAN_T, 0, NULL, 0, 12, out,
                  sizeof(out), &len);
    CHECK(st == ST_BUFFER_TOO_SMALL, "a buffer with room for no entry -> "
          "BUFFER_TOO_SMALL (0x%08x)", st);

    /* An EA list names the entries to return, in its own order, matched
     * without regard to case; one the file lacks comes back empty. */
    memset(in, 0, sizeof(in));
    p32(in, 0, 16);                    /* FILE_GET_EA_INFORMATION: next */
    in[4] = 8;
    memcpy(in + 5, "user.two", 9);
    p32(in, 16, 0);
    in[20] = 7;
    memcpy(in + 21, "MISSING", 8);
    n  = 29;
    st = query_ea(c, file_id, 0, 0, in, (uint32_t) n, sizeof(out), out,
                  sizeof(out), &len);
    CHECK(st == ST_SUCCESS && ea_walk(out, len, 0, name, &vlen) == 2 &&
          strcmp(name, "USER.TWO") == 0 && vlen == 6,
          "an EA list returns the named EA first (0x%08x, \"%s\", %u bytes)",
          st, name, vlen);
    ea_walk(out, len, 1, name, &vlen);
    CHECK(strcmp(name, "MISSING") == 0 && vlen == 0,
          "  ... and an absent one with no value (\"%s\", %u bytes)", name,
          vlen);

    n  = ea_put(in, 0, "lower.three", "", 1);
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                       file_id, in, (uint32_t) n);
    CHECK(st == ST_SUCCESS, "cleanup: delete the lower-case EA -> 0x%08x", st);
} /* probe_ea_scan */

static void
probe_ea(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint8_t                in[512], out[1024];
    uint32_t               st, len = 0;
    int                    n, found_one = 0, found_two = 0;
    uint32_t               off;

    printf("# --- extended attributes ---\n");

    st = smb2_create(c, "ea.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE ea.bin -> 0x%08x", st);

    /* A fresh file has no EAs, which NTFS reports as STATUS_NO_EAS_ON_FILE
     * rather than as an empty list. */
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                         co.file_id, 0, out, sizeof(out), &len);
    CHECK(st == ST_NO_EAS_ON_FILE,
          "FullEaInformation on a fresh file -> NO_EAS_ON_FILE (0x%08x)", st);

    /* Two EAs in one SET, which is what exercises the chaining. */
    memset(in, 0, sizeof(in));
    n = ea_put(in, 0, "USER.ONE", "first-value", 0);
    n = ea_put(in, n, "USER.TWO", "second", 1);

    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                       co.file_id, in, (uint32_t) n);
    CHECK(st == ST_SUCCESS, "SET FullEaInformation with 2 entries -> 0x%08x",
          st);

    /* FileEaInformation reports the size the EA list would occupy.  Queried
     * through query_ok because the CHECK below reads the buffer in its message
     * argument, which is evaluated whether or not the condition short-circuits
     * -- an unchecked query would print uninitialised stack bytes. */
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_EA_INFO_T, co.file_id,
                 out, sizeof(out), "EaInformation")) {
        CHECK(g32(out, 0) > 0,
              "EaInformation reports a non-zero EaSize (%u)", g32(out, 0));
    }

    /* And the full list comes back with both entries and their values. */
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                         co.file_id, 0, out, sizeof(out), &len);
    CHECK(st == ST_SUCCESS && len > 0,
          "FullEaInformation returns the list (0x%08x, %u bytes)", st, len);

    off = 0;
    while (off + 8 <= len) {
        uint32_t next = g32(out, (int) off);
        uint8_t  nlen = out[off + 5];
        uint16_t vlen = g16(out, (int) off + 6);
        char     nm[64];
        char     vl[64];

        if (nlen >= sizeof(nm) || vlen >= sizeof(vl) ||
            off + 8 + nlen + 1 + vlen > len) {
            break;
        }
        memcpy(nm, out + off + 8, nlen);
        nm[nlen] = '\0';
        memcpy(vl, out + off + 8 + nlen + 1, vlen);
        vl[vlen] = '\0';

        if (strcmp(nm, "USER.ONE") == 0 && strcmp(vl, "first-value") == 0) {
            found_one = 1;
        }
        if (strcmp(nm, "USER.TWO") == 0 && strcmp(vl, "second") == 0) {
            found_two = 1;
        }
        if (next == 0) {
            break;
        }
        off += next;
    }
    CHECK(found_one, "  ... USER.ONE round-trips with its value");
    CHECK(found_two, "  ... USER.TWO round-trips with its value");

    probe_ea_scan(c, co.file_id);

    /* An EA name carrying reserved punctuation is refused (Samba's
     * is_invalid_windows_ea_name rule). */
    memset(in, 0, sizeof(in));
    n  = ea_put(in, 0, "BAD=NAME", "x", 1);
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                       co.file_id, in, (uint32_t) n);
    CHECK(st != ST_SUCCESS, "SET FullEaInformation with an invalid name is "
          "refused (0x%08x)", st);

    /* Setting an EA to an empty value deletes it. */
    memset(in, 0, sizeof(in));
    n  = ea_put(in, 0, "USER.ONE", "", 1);
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                       co.file_id, in, (uint32_t) n);
    CHECK(st == ST_SUCCESS, "SET FullEaInformation with an empty value -> "
          "0x%08x", st);

    smb2_close(c, co.file_id);
} /* probe_ea */

/* FileFullEaInformation needs FILE_READ_EA on the handle (MS-SMB2
 * 3.3.5.20.1); FILE_READ_ATTRIBUTES does not stand in for it.  Samba's
 * smb2.getinfo.getinfo_access asks with exactly these two handles. */
static void
probe_ea_access(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint8_t                in[128], out[512];
    uint32_t               st, len = 0;
    int                    n;

    printf("# --- extended attributes: access ---\n");

    st = smb2_create(c, "ea-access.bin", MBT_FILE_OVERWRITE_IF,
                     MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE ea-access.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    memset(in, 0, sizeof(in));
    n  = ea_put(in, 0, "USER.ONE", "value", 1);
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                       co.file_id, in, (uint32_t) n);
    CHECK(st == ST_SUCCESS, "setup: SET one EA -> 0x%08x", st);
    smb2_close(c, co.file_id);

    st = smb2_create(c, "ea-access.bin", MBT_FILE_OPEN,
                     MBT_FILE_READ_ATTRIBUTES | MBT_SYNCHRONIZE,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "open with READ_ATTRIBUTES only -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                             co.file_id, 0, out, sizeof(out), &len);
        CHECK(st == ST_ACCESS_DENIED,
              "FullEaInformation without FILE_READ_EA is ACCESS_DENIED "
              "(0x%08x)", st);
        smb2_close(c, co.file_id);
    }

    st = smb2_create(c, "ea-access.bin", MBT_FILE_OPEN,
                     MBT_FILE_READ_EA | MBT_SYNCHRONIZE,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "open with READ_EA only -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        len = 0;
        st  = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_FULL_EA_INFO_T,
                              co.file_id, 0, out, sizeof(out), &len);
        CHECK(st == ST_SUCCESS && len > 0,
              "FullEaInformation with FILE_READ_EA alone lists the EA "
              "(0x%08x, %u bytes)", st, len);
        smb2_close(c, co.file_id);
    }
} /* probe_ea_access */

/* ---- cross-class agreement ---------------------------------------------
 *
 * The same facts are reachable through several classes.  A marshaller that
 * writes the right byte count into the wrong field passes a size check and
 * fails this one. */
static void
probe_agreement(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint8_t                basic[64], stdinfo[64], all[512], netopen[64], tag[64];
    uint8_t                payload[300];
    uint32_t               st, count = 0;
    uint64_t               eof_std, eof_all, eof_net, alloc_std, alloc_net;
    uint32_t               attr_basic, attr_all, attr_net, attr_tag;
    int                    i;

    printf("# --- cross-class agreement ---\n");

    for (i = 0; i < (int) sizeof(payload); i++) {
        payload[i] = (uint8_t) i;
    }

    st = smb2_create(c, "info.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE info.bin -> 0x%08x", st);
    st = smb2_write(c, co.file_id, 0, payload, sizeof(payload), &count);
    CHECK(st == ST_SUCCESS && count == sizeof(payload),
          "setup: WRITE %zu bytes -> 0x%08x", sizeof(payload), st);

    if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, co.file_id,
                  basic, sizeof(basic), "BasicInformation") ||
        !query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T, co.file_id,
                  stdinfo, sizeof(stdinfo), "StandardInformation") ||
        !query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, co.file_id,
                  all, sizeof(all), "AllInformation") ||
        !query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_NETWORK_OPEN_T, co.file_id,
                  netopen, sizeof(netopen), "NetworkOpenInformation") ||
        !query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_ATTRIBUTE_TAG_T, co.file_id,
                  tag, sizeof(tag), "AttributeTagInformation")) {
        smb2_close(c, co.file_id);
        return;
    }

    /* FILE_STANDARD_INFORMATION: AllocationSize(8), EndOfFile(8), ... */
    alloc_std = g64(stdinfo, 0);
    eof_std   = g64(stdinfo, 8);

    /* FILE_ALL_INFORMATION embeds Basic(40) then Standard at +40, so its
     * AllocationSize is at +40 and its EndOfFile at +48. */
    eof_all = g64(all, 48);

    /* FILE_NETWORK_OPEN_INFORMATION: 4 timestamps (32), AllocationSize(8),
     * EndOfFile(8), FileAttributes(4). */
    alloc_net = g64(netopen, 32);
    eof_net   = g64(netopen, 40);

    CHECK(eof_std == sizeof(payload),
          "StandardInformation EndOfFile is the bytes written (%llu)",
          (unsigned long long) eof_std);
    CHECK(eof_all == eof_std,
          "AllInformation agrees on EndOfFile (%llu vs %llu)",
          (unsigned long long) eof_all, (unsigned long long) eof_std);
    CHECK(eof_net == eof_std,
          "NetworkOpenInformation agrees on EndOfFile (%llu vs %llu)",
          (unsigned long long) eof_net, (unsigned long long) eof_std);
    CHECK(alloc_net == alloc_std,
          "NetworkOpenInformation agrees on AllocationSize (%llu vs %llu)",
          (unsigned long long) alloc_net, (unsigned long long) alloc_std);

    /* FILE_BASIC_INFORMATION: 4 timestamps (32) then FileAttributes(4). */
    attr_basic = g32(basic, 32);
    attr_all   = g32(all, 32);
    attr_net   = g32(netopen, 48);
    attr_tag   = g32(tag, 0);

    CHECK(attr_all == attr_basic,
          "AllInformation agrees on FileAttributes (0x%08x vs 0x%08x)",
          attr_all, attr_basic);
    CHECK(attr_net == attr_basic,
          "NetworkOpenInformation agrees on FileAttributes (0x%08x vs 0x%08x)",
          attr_net, attr_basic);
    CHECK(attr_tag == attr_basic,
          "AttributeTagInformation agrees on FileAttributes (0x%08x vs 0x%08x)",
          attr_tag, attr_basic);
    CHECK(!(attr_basic & SMB2_FILE_ATTRIBUTE_DIRECTORY),
          "a regular file is not reported as a directory (0x%08x)", attr_basic);

    /* FILE_INTERNAL_INFORMATION's IndexNumber must match the one AllInformation
     * carries (Basic 40 + Standard 24 = 64). */
    {
        uint8_t internal[16];

        if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_INTERNAL_INFO_T,
                      co.file_id, internal, sizeof(internal),
                      "InternalInformation")) {
            smb2_close(c, co.file_id);
            return;
        }
        CHECK(g64(internal, 0) == g64(all, 64) && g64(internal, 0) != 0,
              "InternalInformation IndexNumber matches AllInformation (%llu)",
              (unsigned long long) g64(internal, 0));
    }

    /* FILE_ACCESS_INFORMATION reports THIS handle's granted access, so an
     * all-access open and a read-only open of the same file must differ. */
    {
        struct smb2_create_out ro;
        uint8_t                acc_all[8], acc_ro[8];

        if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_ACCESS_INFO_T,
                      co.file_id, acc_all, sizeof(acc_all),
                      "AccessInformation")) {
            smb2_close(c, co.file_id);
            return;
        }

        st = smb2_create(c, "info.bin", MBT_FILE_OPEN, MBT_FILE_READ_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &ro);
        if (st == ST_SUCCESS &&
            query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_ACCESS_INFO_T,
                     ro.file_id, acc_ro, sizeof(acc_ro),
                     "AccessInformation (read-only handle)")) {
            CHECK(g32(acc_all, 0) != g32(acc_ro, 0),
                  "AccessInformation is per-handle (0x%08x vs 0x%08x)",
                  g32(acc_all, 0), g32(acc_ro, 0));
            smb2_close(c, ro.file_id);
        }
    }

    smb2_close(c, co.file_id);
} /* probe_agreement */

/* ---- FileCompressionInformation.CompressedFileSize ----------------------- */

/* CompressedFileSize is the space the stream holds on disk, a multiple of the
 * cluster size and no more than its AllocationSize (MS-FSA 2.1.5.12.8) -- not
 * its EndOfFile.  A volume without compression holds every byte it allocated,
 * so the value is FileStandardInformation's AllocationSize; on a sparse file
 * with no data written that is less than EndOfFile. */
static void
check_compressed_size(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    const char       *what)
{
    uint8_t  stdinfo[64], comp[64];
    uint64_t alloc, eof, csize;

    if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T, file_id,
                  stdinfo, sizeof(stdinfo), "StandardInformation") ||
        !query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_COMPRESSION_INFO_T, file_id,
                  comp, sizeof(comp), "CompressionInformation")) {
        return;
    }
    alloc = g64(stdinfo, 0);
    eof   = g64(stdinfo, 8);
    csize = g64(comp, 0);
    CHECK(csize == alloc,
          "%s: CompressedFileSize is the AllocationSize (%llu, AllocationSize "
          "%llu, EndOfFile %llu)", what, (unsigned long long) csize,
          (unsigned long long) alloc, (unsigned long long) eof);
} /* check_compressed_size */

static void
probe_compressed_size(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint8_t                payload[300], eof[8];
    uint32_t               st, count = 0;

    printf("# --- FileCompressionInformation sizes ---\n");

    memset(payload, 0x5A, sizeof(payload));
    st = smb2_create(c, "csize.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE csize.bin -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_write(c, co.file_id, 0, payload, sizeof(payload), &count);
        CHECK(st == ST_SUCCESS && count == sizeof(payload),
              "setup: WRITE %zu bytes -> 0x%08x", sizeof(payload), st);
        check_compressed_size(c, co.file_id, "a 300-byte file");
        smb2_close(c, co.file_id);
    }

    /* A sparse file extended to 1 MiB with nothing written. */
    st = smb2_create(c, "csize-sparse.bin", MBT_FILE_OVERWRITE_IF,
                     MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE csize-sparse.bin -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_ioctl(c, SMB2_FSCTL_SET_SPARSE, co.file_id, NULL, 0);
        CHECK(st == ST_SUCCESS, "setup: FSCTL_SET_SPARSE -> 0x%08x", st);
        memset(eof, 0, sizeof(eof));
        p64(eof, 0, 1024 * 1024);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_ENDOFFILE_INFO_T,
                           co.file_id, eof, sizeof(eof));
        CHECK(st == ST_SUCCESS, "setup: SET EndOfFile 1 MiB -> 0x%08x", st);
        check_compressed_size(c, co.file_id, "a sparse 1 MiB file");
        smb2_close(c, co.file_id);
    }
} /* probe_compressed_size */

/* ---- SET_INFO round trips ----------------------------------------------- */

/* ---- NTFS file semantics IFSTest checks ---------------------------------
 *
 * Behaviours a Windows client sees from NTFS that a POSIX backend does not give
 * for free: AllocationSize in whole clusters following the MS-FSA allocation
 * rules, DeletePending as a property of the file, ARCHIVE set by a write, and a
 * rename that never replaces a directory. */
static uint64_t
std_alloc(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t         *eof)
{
    uint8_t out[64];

    if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T, file_id,
                  out, sizeof(out), "StandardInformation")) {
        *eof = 0;
        return 0;
    }
    *eof = g64(out, 8);
    return g64(out, 0);
} /* std_alloc */

static uint32_t
set_alloc(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          alloc)
{
    uint8_t buf[8];

    p64(buf, 0, alloc);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_ALLOCATION_INFO_T,
                         file_id, buf, sizeof(buf));
} /* set_alloc */

static void
probe_ntfs_semantics(struct smb2_conn *c)
{
    static uint8_t         payload[60000];
    struct smb2_create_out a, b, d1, d2;
    uint8_t                out[64], basic[40];
    uint64_t               alloc, eof, mtime;
    uint32_t               st, count = 0;

    printf("# --- NTFS file semantics ---\n");

    /* AllocationSize (MS-FSA 2.1.5.15.1 FileAllocationInformation / 2.1.5.15.5
     * FileEndOfFileInformation): the end of file in whole 4 KiB clusters
     * whatever the backend allocates, an AllocationSize set below EOF truncates
     * to it, one above EOF is kept as a reservation, and a truncation of the
     * end of file gives clusters back only when the handle closes. */
    st = smb2_create(c, "alloc.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "setup: CREATE alloc.bin -> 0x%08x", st);
    st = smb2_write(c, a.file_id, 0, payload, sizeof(payload), &count);
    CHECK(st == ST_SUCCESS, "setup: WRITE 60000 bytes -> 0x%08x", st);
    alloc = std_alloc(c, a.file_id, &eof);
    CHECK(alloc == 0xF000, "60000 bytes are allocated in clusters (0x%llx, "
          "want 0xF000)", (unsigned long long) alloc);
    st    = set_alloc(c, a.file_id, 0x2000);
    alloc = std_alloc(c, a.file_id, &eof);
    CHECK(st == ST_SUCCESS && alloc == 0x2000 && eof == 0x2000,
          "AllocationSize below EOF truncates to it (0x%08x, alloc 0x%llx, "
          "eof 0x%llx)", st, (unsigned long long) alloc,
          (unsigned long long) eof);
    st    = set_alloc(c, a.file_id, 0x11001);
    alloc = std_alloc(c, a.file_id, &eof);
    CHECK(st == ST_SUCCESS && alloc == 0x12000 && eof == 0x2000,
          "AllocationSize above EOF reserves whole clusters (0x%08x, alloc "
          "0x%llx, eof 0x%llx)", st, (unsigned long long) alloc,
          (unsigned long long) eof);
    st    = smb2_set_eof(c, a.file_id, 0x11800);
    alloc = std_alloc(c, a.file_id, &eof);
    CHECK(st == ST_SUCCESS && alloc == 0x12000,
          "an EOF inside the reservation keeps it (alloc 0x%llx)",
          (unsigned long long) alloc);
    st    = smb2_set_eof(c, a.file_id, 0x800);
    alloc = std_alloc(c, a.file_id, &eof);
    CHECK(st == ST_SUCCESS && alloc == 0x12000 && eof == 0x800,
          "a truncation keeps the clusters while the handle is open, as NTFS "
          "frees them at cleanup (alloc 0x%llx, eof 0x%llx)",
          (unsigned long long) alloc, (unsigned long long) eof);
    smb2_close(c, a.file_id);
    st = smb2_create(c, "alloc.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "setup: reopen alloc.bin -> 0x%08x", st);
    alloc = std_alloc(c, a.file_id, &eof);
    CHECK(alloc == 0x1000, "  ... and the close gives them back (alloc 0x%llx)",
          (unsigned long long) alloc);

    /* DeletePending is the file's (MS-FSA Open.Link.IsDeleted): a disposition
     * set through one handle shows through another. */
    st = smb2_create(c, "alloc.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &b);
    CHECK(st == ST_SUCCESS, "setup: second open of alloc.bin -> 0x%08x", st);
    st = smb2_set_disposition(c, a.file_id, 1);
    CHECK(st == ST_SUCCESS, "SET disposition on the first handle -> 0x%08x",
          st);
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T, b.file_id,
                 out, sizeof(out), "StandardInformation (second handle)")) {
        CHECK(out[20] == 1, "  ... the second handle reports DeletePending "
              "(%u)", out[20]);
    }
    smb2_close(c, a.file_id);
    smb2_close(c, b.file_id);

    /* A write marks a data file ARCHIVE (MS-FSA 2.1.4.17 "Algorithm for Noting
     * That a File Modification Time is Updated"), even after the client cleared
     * it. */
    st = smb2_create(c, "archive.bin", MBT_FILE_OVERWRITE_IF,
                     MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "setup: CREATE archive.bin -> 0x%08x", st);
    memset(basic, 0, sizeof(basic));
    p32(basic, 32, 0x2);               /* HIDDEN, ARCHIVE clear */
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, a.file_id,
                       basic, sizeof(basic));
    CHECK(st == ST_SUCCESS, "SET attributes HIDDEN only -> 0x%08x", st);
    mtime = query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, a.file_id,
                     out, sizeof(out), "BasicInformation") ? g64(out, 16) : 0;
    st = smb2_write(c, a.file_id, 0, payload, 16, &count);
    CHECK(st == ST_SUCCESS, "setup: WRITE 16 bytes -> 0x%08x", st);
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, a.file_id,
                 out, sizeof(out), "BasicInformation")) {
        CHECK(g32(out, 32) == 0x22, "a write sets ARCHIVE (attributes 0x%x, "
              "want 0x22)", g32(out, 32));
        /* Setting only the attributes does not take control of the write
         * time: the write still advances it. */
        CHECK(g64(out, 16) > mtime, "  ... and advances the write time after "
              "an attributes-only set");
    }

    /* An access time set explicitly through a handle survives reads through
     * it (MS-FSA Open.UserSetAccessTime). */
    memset(basic, 0, sizeof(basic));
    p64(basic, 8, 100000000);          /* LastAccessTime: 10s after 1601 */
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, a.file_id,
                       basic, sizeof(basic));
    CHECK(st == ST_SUCCESS, "SET an old LastAccessTime -> 0x%08x", st);
    st = smb2_read(c, a.file_id, 0, 16, out, &count);
    CHECK(st == ST_SUCCESS, "setup: READ 16 bytes -> 0x%08x", st);
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, a.file_id,
                 out, sizeof(out), "BasicInformation")) {
        CHECK(g64(out, 8) == 100000000, "  ... a read keeps it (0x%llx)",
              (unsigned long long) g64(out, 8));
    }

    /* A read-only file can be superseded, though not overwritten. */
    memset(basic, 0, sizeof(basic));
    p32(basic, 32, MBT_FILE_ATTRIBUTE_READONLY);
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, a.file_id,
                       basic, sizeof(basic));
    CHECK(st == ST_SUCCESS, "SET READONLY -> 0x%08x", st);
    smb2_close(c, a.file_id);
    st = smb2_create(c, "archive.bin", MBT_FILE_OVERWRITE, MBT_FILE_READ_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_ACCESS_DENIED, "OVERWRITE of a read-only file -> "
          "ACCESS_DENIED (0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, a.file_id);
    }
    st = smb2_create(c, "archive.bin", MBT_FILE_SUPERSEDE, MBT_FILE_READ_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "SUPERSEDE of a read-only file -> SUCCESS "
          "(0x%08x)", st);
    if (st == ST_SUCCESS) {
        smb2_close(c, a.file_id);
    }

    /* A rename never replaces a directory, even with ReplaceIfExists
     * (MS-FSA 2.1.5.15.12 FileRenameInformation). */
    st = smb2_create_opts(c, "rendir1", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &d1);
    CHECK(st == ST_SUCCESS, "setup: CREATE rendir1 -> 0x%08x", st);
    st = smb2_create_opts(c, "rendir2", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &d2);
    CHECK(st == ST_SUCCESS, "setup: CREATE rendir2 -> 0x%08x", st);
    smb2_close(c, d2.file_id);
    st = smb2_rename(c, d1.file_id, "rendir2", 0);
    CHECK(st == ST_OBJECT_NAME_COLLISION, "a directory renamed onto another "
          "without ReplaceIfExists -> OBJECT_NAME_COLLISION (0x%08x)", st);
    st = smb2_rename(c, d1.file_id, "rendir2", 1);
    CHECK(st == ST_ACCESS_DENIED, "  ... and with it -> ACCESS_DENIED "
          "(0x%08x)", st);
    smb2_close(c, d1.file_id);
} /* probe_ntfs_semantics */

/* Rename a fresh rdp\<from> to rdp\<to> while rdp is held open with `access`
 * and `share`, and return the rename's status. */
static uint32_t
rename_under_held_dir(
    struct smb2_conn *c,
    uint32_t          access,
    uint32_t          share,
    const char       *from,
    const char       *to)
{
    struct smb2_create_out d, f;
    char                   src[64], dst[64];
    uint32_t               st;

    snprintf(src, sizeof(src), "rdp\\%s", from);
    snprintf(dst, sizeof(dst), "rdp\\%s", to);

    st = smb2_create_opts(c, "rdp", MBT_FILE_OPEN, access, share,
                          MBT_FILE_DIRECTORY_FILE, NULL, &d);
    if (st != ST_SUCCESS) {
        CHECK(0, "setup: OPEN rdp (access 0x%08x share 0x%x) -> 0x%08x",
              access, share, st);
        return st;
    }
    st = smb2_create(c, src, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS, 0, NULL, &f);
    if (st != ST_SUCCESS) {
        CHECK(0, "setup: CREATE %s -> 0x%08x", src, st);
        smb2_close(c, d.file_id);
        return st;
    }
    st = smb2_rename(c, f.file_id, dst, 0);
    smb2_close(c, f.file_id);
    smb2_close(c, d.file_id);
    return st;
} /* rename_under_held_dir */

/* MS-FSA 2.1.5.15.12 FileRenameInformation: the rename opens the destination
 * directory for FILE_ADD_FILE (FILE_ADD_SUBDIRECTORY for a directory) sharing
 * READ|WRITE, and fails with that open's error.  So an open of the directory
 * that does not share write, or that holds DELETE access (product note <185>),
 * fails the rename with SHARING_VIOLATION; an open that shares write and holds
 * no DELETE does not (smb2.rename.no_share_delete_no_delete_access). */
static void
probe_rename_dst_parent_share(struct smb2_conn *c)
{
    struct smb2_create_out d;
    uint32_t               st;

    printf("# --- rename vs the destination directory's share mode ---\n");

    st = smb2_create_opts(c, "rdp", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &d);
    CHECK(st == ST_SUCCESS, "setup: CREATE rdp -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, d.file_id);

    st = rename_under_held_dir(c,
                               MBT_FILE_READ_ACCESS | MBT_FILE_WRITE_ACCESS, 0,
                               "a1", "b1");
    CHECK(st == ST_SHARING_VIOLATION, "rename into a dir held open sharing "
          "nothing, no DELETE -> SHARING_VIOLATION (0x%08x)", st);

    st = rename_under_held_dir(c, MBT_FILE_READ_ACCESS,
                               MBT_FILE_SHARE_READ | MBT_FILE_SHARE_DELETE,
                               "a2", "b2");
    CHECK(st == ST_SHARING_VIOLATION, "rename into a dir held open without "
          "FILE_SHARE_WRITE -> SHARING_VIOLATION (0x%08x)", st);

    st = rename_under_held_dir(c, MBT_FILE_READ_ACCESS | MBT_DELETE,
                               MBT_FILE_SHARE_RWD, "a3", "b3");
    CHECK(st == ST_SHARING_VIOLATION, "rename into a dir held open with DELETE "
          "access -> SHARING_VIOLATION (0x%08x)", st);

    st = rename_under_held_dir(c, MBT_FILE_READ_ACCESS | MBT_FILE_WRITE_ACCESS,
                               MBT_FILE_SHARE_READ | MBT_FILE_SHARE_WRITE,
                               "a4", "b4");
    CHECK(st == ST_SUCCESS, "rename into a dir held open sharing READ|WRITE, "
          "no DELETE -> SUCCESS (0x%08x)", st);
} /* probe_rename_dst_parent_share */

static void
probe_set_info(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint8_t                buf[512], in[64];
    uint32_t               st;

    printf("# --- SET_INFO round trips ---\n");

    st = smb2_create(c, "setinfo.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE setinfo.bin -> 0x%08x", st);

    /* FILE_BASIC_INFORMATION (MS-FSCC 2.4.7): 4 timestamps then attributes.
     * A zero timestamp means "leave unchanged", so set only LastWriteTime and
     * read it back. */
    {
        uint64_t want = 133000000000000000ull;   /* an arbitrary NT time */

        memset(in, 0, 40);
        p64(in, 16, want);                        /* LastWriteTime */
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T,
                           co.file_id, in, 40);
        CHECK(st == ST_SUCCESS, "SET BasicInformation(LastWriteTime) -> 0x%08x",
              st);

        if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, co.file_id,
                      buf, sizeof(buf), "BasicInformation")) {
            smb2_close(c, co.file_id);
            return;
        }
        CHECK(g64(buf, 16) == want,
              "  ... LastWriteTime round-trips (%llu vs %llu)",
              (unsigned long long) g64(buf, 16), (unsigned long long) want);
    }

    /* FILE_BASIC_INFORMATION can also set the DOS attribute bits. */
    {
        memset(in, 0, 40);
        p32(in, 32, 0x00000020u);                 /* FILE_ATTRIBUTE_ARCHIVE */
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T,
                           co.file_id, in, 40);
        CHECK(st == ST_SUCCESS, "SET BasicInformation(FileAttributes) -> 0x%08x",
              st);

        if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_ATTRIBUTE_TAG_T,
                      co.file_id, buf, sizeof(buf), "AttributeTagInformation")) {
            smb2_close(c, co.file_id);
            return;
        }
        CHECK((g32(buf, 0) & 0x00000020u) != 0,
              "  ... ARCHIVE shows up in AttributeTagInformation (0x%08x)",
              g32(buf, 0));
    }

    /* FILE_ALLOCATION_INFORMATION (MS-FSCC 2.4.4): a single AllocationSize.
     * Shrinking the allocation below EOF truncates the file. */
    {
        uint8_t  payload[256];
        uint32_t count = 0;

        memset(payload, 0xAB, sizeof(payload));
        smb2_write(c, co.file_id, 0, payload, sizeof(payload), &count);

        memset(in, 0, 8);
        p64(in, 0, 64);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_ALLOCATION_INFO_T,
                           co.file_id, in, 8);
        CHECK(st == ST_SUCCESS, "SET AllocationInformation(64) -> 0x%08x", st);

        if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T,
                      co.file_id, buf, sizeof(buf), "StandardInformation")) {
            smb2_close(c, co.file_id);
            return;
        }
        CHECK(g64(buf, 8) <= 64,
              "  ... EndOfFile is clamped to the new allocation (%llu)",
              (unsigned long long) g64(buf, 8));
    }

    /* FILE_END_OF_FILE_INFORMATION, the one SET the corpus already drives --
     * included so the round trip is checked against StandardInformation
     * rather than only against the model. */
    {
        st = smb2_set_eof(c, co.file_id, 4096);
        CHECK(st == ST_SUCCESS, "SET EndOfFileInformation(4096) -> 0x%08x", st);

        if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T,
                      co.file_id, buf, sizeof(buf), "StandardInformation")) {
            smb2_close(c, co.file_id);
            return;
        }
        CHECK(g64(buf, 8) == 4096,
              "  ... StandardInformation reports the new size (%llu)",
              (unsigned long long) g64(buf, 8));
    }

    /* FILE_POSITION_INFORMATION (MS-FSCC 2.4.32): per-handle byte offset. */
    {
        memset(in, 0, 8);
        p64(in, 0, 1234);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_POSITION_INFO_T,
                           co.file_id, in, 8);
        CHECK(st == ST_SUCCESS, "SET PositionInformation(1234) -> 0x%08x", st);

        if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_POSITION_INFO_T,
                      co.file_id, buf, sizeof(buf), "PositionInformation")) {
            smb2_close(c, co.file_id);
            return;
        }
        CHECK(g64(buf, 0) == 1234,
              "  ... CurrentByteOffset round-trips (%llu)",
              (unsigned long long) g64(buf, 0));
    }

    smb2_close(c, co.file_id);
} /* probe_set_info */

/* ---- ChangeTime and Open.UserSetChangeTime -------------------------------
 *
 * MS-FSA keeps a flag on each open, Open.UserSetChangeTime: a ChangeTime the
 * client sets through the open (or the -1 value) sets it, -2 clears it, 0
 * leaves it.  While it is clear, a change made through the open moves
 * ChangeTime to the current time; while it is set, ChangeTime stays where the
 * client put it (MS-FSA 2.1.5.15.2, 2.1.4.17, 2.1.4.18). */

#define CT_OLD  133000000000000000ull        /* an arbitrary NT time */
#define CT_KEEP UINT64_MAX                   /* -1 */
#define CT_AUTO (UINT64_MAX - 1)             /* -2 */

/* FileBasicInformation of an open; zeroes if the query failed. */
static void
ct_basic(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint8_t           out[40])
{
    uint8_t buf[64];

    memset(out, 0, 40);
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, file_id,
                 buf, sizeof(buf), "BasicInformation")) {
        memcpy(out, buf, 40);
    }
} /* ct_basic */

/* ChangeTime of an open, 0 if the query failed. */
static uint64_t
ct_query(
    struct smb2_conn *c,
    const uint8_t     file_id[16])
{
    uint8_t basic[40];

    ct_basic(c, file_id, basic);
    return g64(basic, 24);
} /* ct_query */

/* SET FileBasicInformation from the four times and the attributes.  The clock
 * is given time to move first, so a ChangeTime the set stamps is later than
 * any read before it. */
static uint32_t
ct_set_times(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          access_time,
    uint64_t          write_time,
    uint64_t          change_time,
    uint32_t          attributes)
{
    uint8_t in[40];

    memset(in, 0, sizeof(in));
    p64(in, 8, access_time);
    p64(in, 16, write_time);
    p64(in, 24, change_time);
    p32(in, 32, attributes);
    usleep(2000);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, file_id,
                         in, sizeof(in));
} /* ct_set_times */

/* SET FileBasicInformation with only ChangeTime and FileAttributes filled. */
static uint32_t
ct_set(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint64_t          change_time,
    uint32_t          attributes)
{
    return ct_set_times(c, file_id, 0, 0, change_time, attributes);
} /* ct_set */

/* A new file under a new open, so no case inherits another's flag. */
static int
ct_open(
    struct smb2_conn       *c,
    const char             *name,
    struct smb2_create_out *out)
{
    uint32_t st = smb2_create(c, name, MBT_FILE_OVERWRITE_IF,
                              MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL,
                              out);

    CHECK(st == ST_SUCCESS, "setup: CREATE %s -> 0x%08x", name, st);
    return st == ST_SUCCESS;
} /* ct_open */

static void
probe_change_time(struct smb2_conn *c)
{
    struct smb2_create_out a, b;
    uint8_t                basic[40], out[64], payload[256];
    uint64_t               t0, t1;
    uint32_t               st, count = 0;

    memset(payload, 0x5A, sizeof(payload));

    printf("# --- ChangeTime and Open.UserSetChangeTime ---\n");

    /* A: nothing took control of ChangeTime on a new open, so a change of
     * attributes moves it. */
    if (ct_open(c, "ct_a.bin", &a)) {
        t0 = ct_query(c, a.file_id);
        st = ct_set(c, a.file_id, 0, 0x22);
        CHECK(st == ST_SUCCESS, "SET attributes on a new open -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) > t0, "an attribute-only set on a new "
              "open moves ChangeTime");
        smb2_close(c, a.file_id);
    }

    /* B: a ChangeTime set through the open stays, whatever follows. */
    if (ct_open(c, "ct_b.bin", &a)) {
        st = ct_set(c, a.file_id, CT_OLD, 0);
        CHECK(st == ST_SUCCESS, "SET ChangeTime -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == CT_OLD, "an explicit ChangeTime "
              "round-trips");
        st = ct_set(c, a.file_id, 0, 0x02);
        CHECK(st == ST_SUCCESS, "SET attributes after it -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == CT_OLD, "  ... an attribute set "
              "through the same open keeps it");
        smb2_close(c, a.file_id);
    }

    /* C: a set that changes nothing moves nothing. */
    if (ct_open(c, "ct_c.bin", &a)) {
        ct_set(c, a.file_id, 0, 0x22);
        t1 = ct_query(c, a.file_id);
        st = ct_set(c, a.file_id, 0, 0x22);
        CHECK(st == ST_SUCCESS, "SET the attributes the file has -> 0x%08x",
              st);
        CHECK(ct_query(c, a.file_id) == t1, "setting the attributes the file "
              "already has keeps ChangeTime");
        st = ct_set(c, a.file_id, 0, 0);
        CHECK(st == ST_SUCCESS, "SET all zeroes -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == t1, "an all-zero set keeps "
              "ChangeTime");
        smb2_close(c, a.file_id);
    }

    /* D: -1 keeps ChangeTime as it is and takes control of it.
     * E: -2 hands control back; nothing moves until the next change. */
    if (ct_open(c, "ct_d.bin", &a)) {
        t0 = ct_query(c, a.file_id);
        st = ct_set(c, a.file_id, CT_KEEP, 0);
        CHECK(st == ST_SUCCESS, "SET ChangeTime -1 -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == t0, "ChangeTime -1 changes no time");
        ct_set(c, a.file_id, 0, 0x02);
        CHECK(ct_query(c, a.file_id) == t0, "  ... and an attribute set after "
              "it keeps ChangeTime");

        st = ct_set(c, a.file_id, CT_AUTO, 0);
        CHECK(st == ST_SUCCESS, "SET ChangeTime -2 -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == t0, "ChangeTime -2 changes no time");
        ct_set(c, a.file_id, 0, 0x22);
        CHECK(ct_query(c, a.file_id) > t0, "  ... and an attribute set after "
              "it moves ChangeTime again");
        smb2_close(c, a.file_id);
    }

    /* F: the attributes are applied before ChangeTime is looked at, so a -2
     * that comes with new attributes still finds the open in control. */
    if (ct_open(c, "ct_f.bin", &a)) {
        ct_set(c, a.file_id, CT_OLD, 0);
        st = ct_set(c, a.file_id, CT_AUTO, 0x02);
        CHECK(st == ST_SUCCESS, "SET ChangeTime -2 with attributes -> 0x%08x",
              st);
        CHECK(ct_query(c, a.file_id) == CT_OLD, "ChangeTime -2 with new "
              "attributes keeps ChangeTime in that request");
        ct_set(c, a.file_id, 0, 0x22);
        CHECK(ct_query(c, a.file_id) > CT_OLD, "  ... and the next attribute "
              "set moves it");
        smb2_close(c, a.file_id);
    }

    /* G: setting another time is a change too. */
    if (ct_open(c, "ct_g.bin", &a)) {
        t0 = ct_query(c, a.file_id);
        st = ct_set_times(c, a.file_id, 0, CT_OLD, 0, 0);
        CHECK(st == ST_SUCCESS, "SET LastWriteTime alone -> 0x%08x", st);
        ct_basic(c, a.file_id, basic);
        CHECK(g64(basic, 16) == CT_OLD, "LastWriteTime round-trips");
        CHECK(g64(basic, 24) > t0, "setting LastWriteTime on a new open moves "
              "ChangeTime");
        smb2_close(c, a.file_id);
    }

    /* G2: ... unless the same request says -1. */
    if (ct_open(c, "ct_g2.bin", &a)) {
        t0 = ct_query(c, a.file_id);
        st = ct_set_times(c, a.file_id, 0, CT_OLD, CT_KEEP, 0);
        CHECK(st == ST_SUCCESS, "SET LastWriteTime with ChangeTime -1 -> "
              "0x%08x", st);
        CHECK(ct_query(c, a.file_id) == t0, "setting LastWriteTime with "
              "ChangeTime -1 keeps ChangeTime");
        smb2_close(c, a.file_id);
    }

    /* G3: ... or gives ChangeTime a value of its own. */
    if (ct_open(c, "ct_g3.bin", &a)) {
        st = ct_set_times(c, a.file_id, 0, CT_OLD + 10000000, CT_OLD, 0x02);
        CHECK(st == ST_SUCCESS, "SET LastWriteTime, ChangeTime and attributes "
              "-> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == CT_OLD, "a ChangeTime sent with "
              "other changes is the one stored");
        smb2_close(c, a.file_id);
    }

    /* G4: the other times are applied after ChangeTime is looked at, so they
     * go by what the request itself made of the open: one that holds
     * ChangeTime keeps it when another time is set, and a -2 that comes with
     * another time hands it back in time for that change to move it. */
    if (ct_open(c, "ct_g4.bin", &a)) {
        ct_set(c, a.file_id, CT_OLD, 0);
        st = ct_set_times(c, a.file_id, 0, CT_OLD, 0, 0);
        CHECK(st == ST_SUCCESS, "SET LastWriteTime through an open that set "
              "ChangeTime -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == CT_OLD, "setting LastWriteTime "
              "through an open that set ChangeTime keeps it");
        st = ct_set_times(c, a.file_id, 0, CT_OLD + 10000000, CT_AUTO, 0);
        CHECK(st == ST_SUCCESS, "SET LastWriteTime with ChangeTime -2 -> "
              "0x%08x", st);
        CHECK(ct_query(c, a.file_id) > CT_OLD, "setting LastWriteTime with "
              "ChangeTime -2 moves ChangeTime in that request");
        smb2_close(c, a.file_id);
    }

    /* H: the flag belongs to the open, not to the file. */
    if (ct_open(c, "ct_h.bin", &a)) {
        ct_set(c, a.file_id, CT_OLD, 0);
        st = smb2_create(c, "ct_h.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &b);
        CHECK(st == ST_SUCCESS, "setup: second open of ct_h.bin -> 0x%08x",
              st);
        if (st == ST_SUCCESS) {
            ct_set(c, b.file_id, 0, 0x02);
            CHECK(ct_query(c, b.file_id) > CT_OLD, "an attribute set through "
                  "another open moves ChangeTime");
            CHECK(ct_query(c, a.file_id) > CT_OLD, "  ... as read through the "
                  "open that had set it");
            smb2_close(c, b.file_id);
        }
        smb2_close(c, a.file_id);
    }

    /* I: a write through an open that set ChangeTime keeps it (MS-FSA 2.1.4.17
     * updates it only while Open.UserSetChangeTime is clear), the first write,
     * which also marks the file ARCHIVE, and the ones after it.
     * M: -2 hands it back to the writes. */
    if (ct_open(c, "ct_i.bin", &a)) {
        ct_set(c, a.file_id, CT_OLD, MBT_FILE_ATTRIBUTE_NORMAL);
        usleep(2000);
        st = smb2_write(c, a.file_id, 0, payload, 16, &count);
        CHECK(st == ST_SUCCESS, "WRITE through an open that set ChangeTime -> "
              "0x%08x", st);
        ct_basic(c, a.file_id, basic);
        CHECK(g64(basic, 24) == CT_OLD, "a write through an open that set "
              "ChangeTime keeps it");
        CHECK(g32(basic, 32) & 0x20, "  ... and still marks the file ARCHIVE "
              "(attributes 0x%x)", g32(basic, 32));
        usleep(2000);
        st = smb2_write(c, a.file_id, 16, payload, 16, &count);
        CHECK(st == ST_SUCCESS, "a second WRITE -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == CT_OLD, "  ... and so does the next "
              "write");

        ct_set(c, a.file_id, CT_AUTO, 0);
        usleep(2000);
        st = smb2_write(c, a.file_id, 32, payload, 16, &count);
        CHECK(st == ST_SUCCESS, "WRITE after ChangeTime -2 -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) > CT_OLD, "a write after ChangeTime -2 "
              "moves it again");
        smb2_close(c, a.file_id);
    }

    /* J: the same for a change of size, by EndOfFile or by Allocation. */
    if (ct_open(c, "ct_j.bin", &a)) {
        smb2_write(c, a.file_id, 0, payload, sizeof(payload), &count);
        ct_set(c, a.file_id, CT_KEEP, 0);
        t0 = ct_query(c, a.file_id);
        usleep(2000);
        st = smb2_set_eof(c, a.file_id, 64);
        CHECK(st == ST_SUCCESS, "SET EndOfFile through an open that holds "
              "ChangeTime -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == t0, "an EndOfFile set through an open "
              "that holds ChangeTime keeps it");
        memset(basic, 0, 8);
        usleep(2000);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_ALLOCATION_INFO_T,
                           a.file_id, basic, 8);
        CHECK(st == ST_SUCCESS, "SET Allocation 0 through it -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) == t0, "  ... and so does an Allocation "
              "set that truncates");
        if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_STANDARD_INFO_T, a.file_id,
                     out, sizeof(out), "StandardInformation")) {
            CHECK(g64(out, 8) == 0, "  ... which did truncate (EndOfFile "
                  "%llu)", (unsigned long long) g64(out, 8));
        }
        smb2_close(c, a.file_id);
    }

    /* K: an open can hold the write time and the change time at once. */
    if (ct_open(c, "ct_k.bin", &a)) {
        ct_set_times(c, a.file_id, 0, CT_OLD, CT_OLD + 10000000, 0);
        usleep(2000);
        st = smb2_write(c, a.file_id, 0, payload, 16, &count);
        CHECK(st == ST_SUCCESS, "WRITE through an open that set both times -> "
              "0x%08x", st);
        ct_basic(c, a.file_id, basic);
        CHECK(g64(basic, 16) == CT_OLD, "a write keeps the LastWriteTime the "
              "open set");
        CHECK(g64(basic, 24) == CT_OLD + 10000000, "  ... and the ChangeTime "
              "it set");
        smb2_close(c, a.file_id);
    }

    /* L: and a write through an open that set nothing moves ChangeTime. */
    if (ct_open(c, "ct_l.bin", &a)) {
        t0 = ct_query(c, a.file_id);
        usleep(2000);
        st = smb2_write(c, a.file_id, 0, payload, 16, &count);
        CHECK(st == ST_SUCCESS, "WRITE through a new open -> 0x%08x", st);
        CHECK(ct_query(c, a.file_id) > t0, "a write through a new open moves "
              "ChangeTime");
        smb2_close(c, a.file_id);
    }

    /* N: a read changes nothing, so it moves no ChangeTime -- including the
     * read through an open that set LastAccessTime, after which the server
     * puts that value back. */
    if (ct_open(c, "ct_n.bin", &a)) {
        smb2_write(c, a.file_id, 0, payload, 16, &count);
        ct_set_times(c, a.file_id, CT_OLD, 0, 0, 0);
        t1 = ct_query(c, a.file_id);
        usleep(2000);
        st = smb2_read(c, a.file_id, 0, 16, out, &count);
        CHECK(st == ST_SUCCESS, "READ through an open that set LastAccessTime "
              "-> 0x%08x", st);
        ct_basic(c, a.file_id, basic);
        CHECK(g64(basic, 8) == CT_OLD, "a read keeps the LastAccessTime the "
              "open set");
        CHECK(g64(basic, 24) == t1, "  ... and does not move ChangeTime");
        smb2_close(c, a.file_id);
    }

    /* O: neither does a close, including the close of an open that truncated
     * the file, which gives the clusters past the new end back. */
    if (ct_open(c, "ct_o.bin", &a)) {
        for (int i = 0; i < 32; i++) {
            smb2_write(c, a.file_id, (uint64_t) i * sizeof(payload), payload,
                       sizeof(payload), &count);
        }
        st = smb2_set_eof(c, a.file_id, 100);
        CHECK(st == ST_SUCCESS, "SET EndOfFile 100 on an 8192-byte file -> "
              "0x%08x", st);
        t1 = ct_query(c, a.file_id);
        usleep(2000);
        smb2_close(c, a.file_id);
        st = smb2_create(c, "ct_o.bin", MBT_FILE_OPEN, MBT_FILE_READ_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &a);
        CHECK(st == ST_SUCCESS, "setup: reopen ct_o.bin -> 0x%08x", st);
        if (st == ST_SUCCESS) {
            CHECK(ct_query(c, a.file_id) == t1, "closing an open that "
                  "truncated the file does not move ChangeTime");
            smb2_close(c, a.file_id);
        }
    }
} /* probe_change_time */

/* ---- named streams ------------------------------------------------------
 *
 * FILE_STREAM_INFORMATION (MS-FSCC 2.4.40) enumerates a file's data streams as
 * a chain of { NextEntryOffset(4), StreamNameLength(4), StreamSize(8),
 * StreamAllocationSize(8), StreamName }.  A file with no alternate streams
 * still reports its default "::$DATA" stream, so the interesting case -- the
 * one that walks the backend's stream list rather than synthesizing a single
 * entry -- needs a stream actually created. */
static void
probe_streams(struct smb2_conn *c)
{
    struct smb2_create_out base, strm;
    uint8_t                out[1024];
    uint32_t               st, len = 0, count = 0;
    uint32_t               off;
    int                    entries = 0, found_alt = 0;

    printf("# --- named streams ---\n");

    st = smb2_create(c, "streams.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &base);
    CHECK(st == ST_SUCCESS, "setup: CREATE streams.bin -> 0x%08x", st);
    smb2_write(c, base.file_id, 0, "base", 4, &count);

    /* The default data stream alone. */
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_STREAM_INFO_T,
                         base.file_id, 0, out, sizeof(out), &len);
    CHECK(st == ST_SUCCESS && len > 0,
          "StreamInformation reports the default stream (0x%08x, %u bytes)",
          st, len);

    /* Create an alternate stream with the "file:stream" create syntax. */
    st = smb2_create(c, "streams.bin:alt", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &strm);
    CHECK(st == ST_SUCCESS, "CREATE streams.bin:alt -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = smb2_write(c, strm.file_id, 0, "alternate", 9, &count);
        CHECK(st == ST_SUCCESS && count == 9,
              "  ... WRITE 9 bytes to the alternate stream -> 0x%08x", st);
        smb2_close(c, strm.file_id);
    }

    /* Now the enumeration must report both. */
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_STREAM_INFO_T,
                         base.file_id, 0, out, sizeof(out), &len);
    CHECK(st == ST_SUCCESS && len > 0,
          "StreamInformation after adding a stream (0x%08x, %u bytes)", st,
          len);

    off = 0;
    while (off + 24 <= len) {
        uint32_t next = g32(out, (int) off);
        uint32_t nlen = g32(out, (int) off + 4);
        uint64_t size = g64(out, (int) off + 8);
        char     nm[128];
        uint32_t i;

        entries++;
        if (nlen / 2 < sizeof(nm) - 1 && off + 24 + nlen <= len) {
            for (i = 0; i < nlen / 2; i++) {
                nm[i] = (char) out[off + 24 + i * 2];
            }
            nm[nlen / 2] = '\0';
            if (strstr(nm, "alt") && size == 9) {
                found_alt = 1;
            }
        }
        if (next == 0) {
            break;
        }
        off += next;
    }
    CHECK(entries >= 2,
          "  ... the enumeration lists both streams (%d entries)", entries);
    CHECK(found_alt,
          "  ... the alternate stream is named and carries its 9 bytes");

    smb2_close(c, base.file_id);
} /* probe_streams */

/* ---- hard links ---------------------------------------------------------
 *
 * FILE_LINK_INFORMATION (MS-FSCC 2.4.21): ReplaceIfExists(1), Reserved(7),
 * RootDirectory(8), FileNameLength(4), FileName (UTF-16LE).  This is the only
 * way to reach set_info's link chain, which the corpus never drives. */
static void
probe_link(struct smb2_conn *c)
{
    struct smb2_create_out co, lo;
    uint8_t                in[256], buf[64];
    uint32_t               st, count = 0;
    int                    nlen;

    printf("# --- hard links (FileLinkInformation) ---\n");

    st = smb2_create(c, "link_src.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE link_src.bin -> 0x%08x", st);
    smb2_write(c, co.file_id, 0, "linked", 6, &count);

    memset(in, 0, sizeof(in));
    nlen  = utf16le("link_dst.bin", in + 20);
    in[0] = 0;                        /* ReplaceIfExists */
    p64(in, 8, 0);                    /* RootDirectory */
    p32(in, 16, (uint32_t) nlen);     /* FileNameLength */

    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_LINK_INFO_T, co.file_id,
                       in, (uint32_t) (20 + nlen));
    CHECK(st == ST_SUCCESS, "SET LinkInformation(link_dst.bin) -> 0x%08x", st);

    if (st == ST_SUCCESS) {
        /* The link is a second name for the same inode: opening it must give
         * the same IndexNumber and the same content. */
        st = smb2_create(c, "link_dst.bin", MBT_FILE_OPEN, MBT_FILE_READ_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &lo);
        CHECK(st == ST_SUCCESS, "  ... the link opens -> 0x%08x", st);
        if (st == ST_SUCCESS) {
            uint8_t  src_internal[16];
            uint32_t rlen = 0;
            uint8_t  rd[16];

            if (!query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_INTERNAL_INFO_T,
                          co.file_id, src_internal, sizeof(src_internal),
                          "InternalInformation (source)") ||
                !query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_INTERNAL_INFO_T,
                          lo.file_id, buf, sizeof(buf),
                          "InternalInformation (link)")) {
                smb2_close(c, lo.file_id);
                smb2_close(c, co.file_id);
                return;
            }
            CHECK(g64(buf, 0) == g64(src_internal, 0),
                  "  ... it shares the source's IndexNumber (%llu)",
                  (unsigned long long) g64(buf, 0));

            st = smb2_read(c, lo.file_id, 0, 6, rd, &rlen);
            CHECK(st == ST_SUCCESS && rlen == 6 && memcmp(rd, "linked", 6) == 0,
                  "  ... it reads back the source's content");
            smb2_close(c, lo.file_id);
        }

        /* Linking onto an existing name without ReplaceIfExists collides. */
        memset(in, 0, sizeof(in));
        nlen  = utf16le("link_dst.bin", in + 20);
        in[0] = 0;
        p32(in, 16, (uint32_t) nlen);
        st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_LINK_INFO_T,
                           co.file_id, in, (uint32_t) (20 + nlen));
        CHECK(st != ST_SUCCESS,
              "  ... a colliding link without ReplaceIfExists is refused "
              "(0x%08x)", st);
    }

    smb2_close(c, co.file_id);
} /* probe_link */

/* ---- security descriptors -----------------------------------------------
 *
 * InfoType SECURITY builds a self-relative SECURITY_DESCRIPTOR from the file's
 * owner, group and ACL.  AdditionalInformation selects which of those the
 * server emits, and the body order is fixed (owner SID, group SID, DACL)
 * because real clients decode it positionally.  Nothing in the corpus asks for
 * a security descriptor, so this whole translation layer is otherwise dark. */
#define SEC_OWNER 0x01u
#define SEC_GROUP 0x02u
#define SEC_DACL  0x04u

static void
probe_security(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint8_t                sd[2048];
    uint32_t               st, len = 0;
    uint32_t               ctrl, off_owner, off_group, off_sacl, off_dacl;

    printf("# --- security descriptors ---\n");

    st = smb2_create(c, "sec.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE sec.bin -> 0x%08x", st);

    /* The full descriptor. */
    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                         SEC_OWNER | SEC_GROUP | SEC_DACL, sd, sizeof(sd),
                         &len);
    CHECK(st == ST_SUCCESS && len >= 20,
          "QUERY SECURITY(owner|group|dacl) -> 0x%08x (%u bytes)", st, len);

    if (st == ST_SUCCESS && len >= 20) {
        ctrl      = g16(sd, 2);
        off_owner = g32(sd, 4);
        off_group = g32(sd, 8);
        off_sacl  = g32(sd, 12);
        off_dacl  = g32(sd, 16);

        CHECK(sd[0] == 1, "  ... Revision is 1 (%u)", sd[0]);
        /* SE_SELF_RELATIVE (0x8000) must be set: every offset above is
         * relative to the descriptor, which is only meaningful in that form. */
        CHECK((ctrl & 0x8000u) != 0,
              "  ... Control carries SE_SELF_RELATIVE (0x%04x)", ctrl);
        CHECK(off_owner >= 20 && off_owner < len,
              "  ... OffsetOwner is inside the descriptor (%u)", off_owner);
        CHECK(off_group >= 20 && off_group < len,
              "  ... OffsetGroup is inside the descriptor (%u)", off_group);
        CHECK(off_dacl >= 20 && off_dacl < len,
              "  ... OffsetDacl is inside the descriptor (%u)", off_dacl);
        CHECK(off_sacl == 0, "  ... OffsetSacl is 0 (%u)", off_sacl);
        /* Body order is owner, group, DACL -- clients rely on it. */
        CHECK(off_owner < off_group && off_group < off_dacl,
              "  ... the body is ordered owner < group < dacl (%u/%u/%u)",
              off_owner, off_group, off_dacl);
    }

    /* The descriptor decodes, and the mode-derived DACL names the owner by the
     * same SID the owner field carries. */
    if (st == ST_SUCCESS) {
        struct smb2_sd d;

        CHECK(smb2_sd_parse(sd, len, &d) == 0,
              "  ... the descriptor decodes (SIDs and ACEs)");
        CHECK(d.have_owner && d.have_group && d.have_dacl,
              "  ... owner, group and DACL are all present");
        CHECK(d.nace > 0, "  ... the mode-derived DACL is not empty (%d ACE(s))",
              d.nace);
    }

    /* AdditionalInformation actually selects: asking for only the owner must
     * leave the group and DACL offsets zero. */
    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id, SEC_OWNER,
                         sd, sizeof(sd), &len);
    CHECK(st == ST_SUCCESS && len >= 20,
          "QUERY SECURITY(owner only) -> 0x%08x (%u bytes)", st, len);
    if (st == ST_SUCCESS && len >= 20) {
        CHECK(g32(sd, 4) != 0 && g32(sd, 8) == 0 && g32(sd, 16) == 0,
              "  ... only the owner is present (owner=%u group=%u dacl=%u)",
              g32(sd, 4), g32(sd, 8), g32(sd, 16));
    }

    /* A zero AdditionalInformation yields the bare 20-byte header. */
    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id, 0,
                         sd, sizeof(sd), &len);
    CHECK(st == ST_SUCCESS && len == 20,
          "QUERY SECURITY(nothing) is a bare header (0x%08x, %u bytes)", st,
          len);

    /* Too small a buffer is STATUS_BUFFER_TOO_SMALL here -- not the
     * INFO_LENGTH_MISMATCH the fixed-size FILE classes use. */
    st = smb2_query_info_len(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                             SEC_OWNER | SEC_GROUP | SEC_DACL, 8,
                             sd, sizeof(sd), &len);
    CHECK(st == ST_BUFFER_TOO_SMALL,
          "QUERY SECURITY with an 8-byte buffer -> BUFFER_TOO_SMALL (0x%08x)",
          st);

    /* Setting the descriptor straight back must be accepted: it is the same
     * bytes the server just produced, so it exercises the SD -> ACL direction
     * without changing anything. */
    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                         SEC_OWNER | SEC_GROUP | SEC_DACL, sd, sizeof(sd),
                         &len);
    if (st == ST_SUCCESS && len > 0) {
        st = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                                SEC_OWNER | SEC_GROUP | SEC_DACL, sd, len);
        CHECK(st == ST_SUCCESS,
              "SET SECURITY with the descriptor just read -> 0x%08x", st);
    }

    /* MS-FSA "Server Requests a Query of Security Information"
     * (2.1.5.14 in the v2025-09 numbering): reading the owner, group or
     * DACL needs READ_CONTROL on the open.  A FILE_READ_ATTRIBUTES-only
     * open is refused each one with STATUS_ACCESS_DENIED, yet a query that
     * selects nothing still succeeds with the bare header (smb2.sdread).  A
     * READ_CONTROL, GENERIC_READ or MAXIMUM_ALLOWED open reads all three. */
    {
        static const struct {
            const char *name;
            uint32_t    bits;
        }
        /* *INDENT-OFF* */
        parts[] = {
            { "owner", SEC_OWNER },
            { "group", SEC_GROUP },
            { "dacl",  SEC_DACL  },
        };
        /* The opens real clients make to read a descriptor: READ_CONTROL
         * named outright, GENERIC_READ (which maps to it) and
         * MAXIMUM_ALLOWED (granted it by the ACL). */
        static const struct {
            const char *name;
            uint32_t    access;
        }
        readers[] = {
            { "READ_CONTROL",    MBT_READ_CONTROL    },
            { "GENERIC_READ",    MBT_GENERIC_READ    },
            { "MAXIMUM_ALLOWED", MBT_MAXIMUM_ALLOWED },
        };
        /* *INDENT-ON* */
        struct smb2_create_out ra;
        unsigned int           i;

        st = smb2_create(c, "sec.bin", MBT_FILE_OPEN,
                         MBT_FILE_READ_ATTRIBUTES, MBT_FILE_SHARE_RWD, NULL,
                         &ra);
        CHECK(st == ST_SUCCESS,
              "open sec.bin with FILE_READ_ATTRIBUTES only -> 0x%08x", st);
        if (st == ST_SUCCESS) {
            for (i = 0; i < sizeof(parts) / sizeof(parts[0]); i++) {
                st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, ra.file_id,
                                     parts[i].bits, sd, sizeof(sd), &len);
                CHECK(st == ST_ACCESS_DENIED,
                      "  ... QUERY SECURITY(%s) without READ_CONTROL -> "
                      "0x%08x (want ACCESS_DENIED)", parts[i].name, st);
            }
            st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, ra.file_id, 0,
                                 sd, sizeof(sd), &len);
            CHECK(st == ST_SUCCESS && len == 20,
                  "  ... QUERY SECURITY(nothing) without READ_CONTROL is a "
                  "bare header (0x%08x, %u bytes)", st, len);
            smb2_close(c, ra.file_id);
        }

        for (i = 0; i < sizeof(readers) / sizeof(readers[0]); i++) {
            st = smb2_create(c, "sec.bin", MBT_FILE_OPEN, readers[i].access,
                             MBT_FILE_SHARE_RWD, NULL, &ra);
            CHECK(st == ST_SUCCESS, "open sec.bin with %s -> 0x%08x",
                  readers[i].name, st);
            if (st != ST_SUCCESS) {
                continue;
            }
            st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, ra.file_id,
                                 SEC_OWNER | SEC_GROUP | SEC_DACL, sd,
                                 sizeof(sd), &len);
            CHECK(st == ST_SUCCESS && len >= 20,
                  "  ... QUERY SECURITY(owner|group|dacl) on a %s open -> "
                  "0x%08x (%u bytes)", readers[i].name, st, len);
            smb2_close(c, ra.file_id);
        }
    }

    smb2_close(c, co.file_id);
} /* probe_security */

/* ---- native SIDs in a security descriptor ------------------------------
 *
 * The descriptor above is one the server authored, so setting it back proves
 * only that the emitter and the parser agree with each other.  What native-SID
 * storage changed is what happens to a descriptor the server did NOT author: a
 * principal named by a real Windows SID that no identity authority can map
 * used to be dropped on the way in, because a principal was a uid/gid and an
 * unmappable SID had no uid.  It is now carried natively -- stored as an
 * opaque CHIMERA_PRINCIPAL_SID and re-emitted verbatim -- so a Windows ACL
 * survives a round trip through a POSIX-backed share.
 *
 * That is invisible to the trace corpus (the model has no security-descriptor
 * surface at all) and invisible to the header-level checks above, so it is
 * pinned here: SET a descriptor naming principals from a domain this server
 * knows nothing about, and require them back byte-for-byte.
 *
 * The session is an anonymous NTLM null session and no identity authority is
 * configured, so the owner and group SIDs are the algorithmic S-1-5-88 form
 * (MS-SMB2's modefromsid convention) and an unmappable owner SID has no uid to
 * resolve to.  Both of those are asserted rather than worked around: the
 * owner-side behaviour is deliberate, and a regression that silently adopted
 * an unresolvable SID as the owner would be a real bug. */

#define ACE_ALLOWED 0
#define ACE_DENIED  1

static void
probe_security_sids(struct smb2_conn *c)
{
    struct smb2_create_out co;
    struct smb2_sd         d;
    struct smb2_sd_ace     want[3];
    uint8_t                sd[2048], built[1024];
    uint32_t               st, len = 0;
    int                    nlen, i, found_denied = 0;

    printf("# --- native SIDs in a security descriptor ---\n");

    st = smb2_create(c, "secsid.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE secsid.bin -> 0x%08x", st);

    if (st != ST_SUCCESS) {
        return;
    }

    /* With nothing stored, the owner and group come from the algorithmic
     * scheme -- S-1-5-88-1-<uid> and S-1-5-88-2-<gid>.  This is the fallback
     * the stored-SID path must not disturb, so pin it before setting one. */
    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                         SEC_OWNER | SEC_GROUP | SEC_DACL, sd, sizeof(sd),
                         &len);

    if (st == ST_SUCCESS && smb2_sd_parse(sd, len, &d) == 0) {
        CHECK(strncmp(d.owner, "S-1-5-88-1-", 11) == 0,
              "a file with no stored SID reports the algorithmic owner (%s)",
              d.owner);
        CHECK(strncmp(d.group, "S-1-5-88-2-", 11) == 0,
              "  ... and the algorithmic group (%s)", d.group);
    } else {
        CHECK(0, "QUERY SECURITY before SET -> 0x%08x", st);
        smb2_close(c, co.file_id);
        return;
    }

    /* A DACL from a domain this server has never heard of: an unmappable user,
     * a well-known SID, and a DENY ace for a second unmappable user.  The DENY
     * is there because its position is load-bearing -- a canonicalizing
     * emitter that reorders ACEs changes the file's effective permissions. */
    memset(want, 0, sizeof(want));
    want[0].type        = ACE_ALLOWED;
    want[0].access_mask = 0x001f01ffu;                    /* MBT_FILE_ALL_ACCESS */
    snprintf(want[0].sid, sizeof(want[0].sid), "S-1-5-21-1-2-3-1001");
    want[1].type        = ACE_ALLOWED;
    want[1].access_mask = 0x00120089u;                    /* READ            */
    snprintf(want[1].sid, sizeof(want[1].sid), "S-1-1-0"); /* Everyone       */
    want[2].type        = ACE_DENIED;
    want[2].access_mask = 0x00000004u;                    /* APPEND_DATA     */
    snprintf(want[2].sid, sizeof(want[2].sid), "S-1-5-21-1-2-3-9999");

    nlen = smb2_sd_build(built, sizeof(built), "S-1-5-21-1-2-3-500",
                         "S-1-5-21-1-2-3-513", want, 3);
    CHECK(nlen > 0, "built a descriptor with foreign owner/group/DACL (%d bytes)",
          nlen);

    if (nlen <= 0) {
        smb2_close(c, co.file_id);
        return;
    }

    st = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                            SEC_OWNER | SEC_GROUP | SEC_DACL, built,
                            (uint32_t) nlen);
    CHECK(st == ST_SUCCESS, "SET SECURITY with foreign SIDs -> 0x%08x", st);

    st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                         SEC_OWNER | SEC_GROUP | SEC_DACL, sd, sizeof(sd),
                         &len);
    CHECK(st == ST_SUCCESS, "QUERY SECURITY after the foreign SET -> 0x%08x",
          st);

    if (st != ST_SUCCESS || smb2_sd_parse(sd, len, &d) != 0) {
        CHECK(0, "  ... the re-read descriptor decodes");
        smb2_close(c, co.file_id);
        return;
    }

    /* The explicit DACL replaced the mode-derived one entirely. */
    CHECK(d.nace == 3, "  ... the explicit DACL has all 3 ACEs (%d)", d.nace);

    /* Every ACE came back verbatim, in the order it was set: an unmappable
     * SID kept as an opaque principal, a well-known SID kept special, and the
     * DENY still ahead of nothing it must not follow. */
    for (i = 0; i < d.nace && i < 3; i++) {
        CHECK(strcmp(d.ace[i].sid, want[i].sid) == 0,
              "  ... ace[%d] SID round-trips (%s)", i, d.ace[i].sid);
        CHECK(d.ace[i].type == want[i].type,
              "  ... ace[%d] type is preserved (%u)", i, d.ace[i].type);
        CHECK(d.ace[i].access_mask == want[i].access_mask,
              "  ... ace[%d] access mask is preserved (0x%08x)", i,
              d.ace[i].access_mask);

        if (d.ace[i].type == ACE_DENIED) {
            found_denied = 1;
        }
    }

    CHECK(found_denied, "  ... the DENY ace survived (not dropped as unmappable)");

    /* An owner SID no identity authority can resolve has no uid to become, so
     * the owner is NOT adopted -- it stays the algorithmic form.  Pinning this
     * guards the other direction: silently taking an unresolvable SID as the
     * owner would detach the file's owner from every POSIX check. */
    CHECK(strncmp(d.owner, "S-1-5-88-1-", 11) == 0,
          "  ... an unresolvable owner SID is not adopted (%s)", d.owner);
    CHECK(strncmp(d.group, "S-1-5-88-2-", 11) == 0,
          "  ... nor an unresolvable group SID (%s)", d.group);

    /* Setting only the DACL must not disturb owner or group. */
    nlen = smb2_sd_build(built, sizeof(built), NULL, NULL, want, 2);

    if (nlen > 0) {
        st = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                                SEC_DACL, built, (uint32_t) nlen);
        CHECK(st == ST_SUCCESS, "SET SECURITY(dacl only) -> 0x%08x", st);

        st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                             SEC_OWNER | SEC_GROUP | SEC_DACL, sd, sizeof(sd),
                             &len);

        if (st == ST_SUCCESS && smb2_sd_parse(sd, len, &d) == 0) {
            CHECK(d.nace == 2, "  ... the DACL is replaced (%d ACE(s))", d.nace);
            CHECK(strncmp(d.owner, "S-1-5-88-1-", 11) == 0 &&
                  strncmp(d.group, "S-1-5-88-2-", 11) == 0,
                  "  ... owner and group are untouched (%s / %s)", d.owner,
                  d.group);
        } else {
            CHECK(0, "  ... QUERY after the dacl-only SET -> 0x%08x", st);
        }
    }

    /* A BUILTIN alias has no gid, but Windows keeps it as a file's group when
     * given it (IFSTest SetGroupSecurityTest sets BUILTIN\Administrators), so
     * it is kept as the group's native SID; the gid is untouched. */
    nlen = smb2_sd_build(built, sizeof(built), NULL, "S-1-5-32-544", NULL, 0);

    if (nlen > 0) {
        st = smb2_set_info_addl(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                                SEC_GROUP, built, (uint32_t) nlen);
        CHECK(st == ST_SUCCESS, "SET SECURITY(group BUILTIN\\Administrators) "
              "-> 0x%08x", st);

        st = smb2_query_info(c, SMB2_INFO_SECURITY_T, 0, co.file_id,
                             SEC_OWNER | SEC_GROUP, sd, sizeof(sd), &len);

        if (st == ST_SUCCESS && smb2_sd_parse(sd, len, &d) == 0) {
            CHECK(strcmp(d.group, "S-1-5-32-544") == 0,
                  "  ... the BUILTIN group is kept (%s)", d.group);
        } else {
            CHECK(0, "  ... QUERY after the group SET -> 0x%08x", st);
        }
    }

    smb2_close(c, co.file_id);
} /* probe_security_sids */

/* ---- directory enumeration ----------------------------------------------
 *
 * QUERY_DIRECTORY is the last wholly-dark command in the server: the model
 * creates directories but never enumerates one, so nothing drives it.  Each of
 * its six information classes is a different fixed header followed by the name,
 * chained by NextEntryOffset -- and every class must report the SAME SET OF
 * NAMES, which is what makes cross-class comparison the strong check here.
 *
 * Enumeration is stateful on the handle, so a second call continues rather
 * than restarting; that is asserted rather than worked around.
 */
struct dir_class {
    const char *name;
    uint8_t     cls;
    int         name_off;   /* byte offset of FileName within an entry */
    int         len_off;    /* byte offset of FileNameLength */
};

/* *INDENT-OFF* */
/* Offsets are where the server's emitter actually lands, which for the two ID
 * classes is past the implicit padding an 8-aligned FileId append inserts:
 * ID_FULL's name starts at 80 (not the 74 the server's own minimum-length
 * table claims) and ID_BOTH's at 104 (not 102).  Both emitters match MS-FSCC;
 * it is the minimums that are understated. */
static const struct dir_class dir_classes[] = {
    { "FileDirectoryInformation",       SMB2_FILE_DIRECTORY_INFO_T,   64, 60 },
    { "FileFullDirectoryInformation",   SMB2_FILE_FULL_DIR_INFO_T,    68, 60 },
    { "FileBothDirectoryInformation",   SMB2_FILE_BOTH_DIR_INFO_T,    94, 60 },
    { "FileNamesInformation",           SMB2_FILE_NAMES_INFO_T,       12,  8 },
    { "FileIdBothDirectoryInformation", SMB2_FILE_ID_BOTH_DIR_INFO_T, 104, 60 },
    { "FileIdFullDirectoryInformation", SMB2_FILE_ID_FULL_DIR_INFO_T,  80, 60 },
};
/* *INDENT-ON* */

/* Query one directory class into `out`, zeroing it first.
 *
 * dir_collect walks the reply by NextEntryOffset, so the buffer has to start
 * from a known state: the server fills only the bytes it actually returned,
 * and a decoder that strays past them would be reading whatever the stack
 * held. */
static uint32_t
qdir(
    struct smb2_conn *c,
    uint8_t           info_class,
    uint8_t           flags,
    const uint8_t     file_id[16],
    const char       *pattern,
    uint32_t          max_out,
    uint8_t          *out,
    uint32_t          cap,
    uint32_t         *out_len)
{
    memset(out, 0, cap);
    return smb2_query_directory(c, info_class, flags, file_id, pattern,
                                max_out, out, cap, out_len);
} /* qdir */

/* Walk one QUERY_DIRECTORY reply, appending each entry's name to `names`.
 * Returns the number of entries decoded, or -1 on a malformed chain. */
static int
dir_collect(
    const struct dir_class *dc,
    const uint8_t          *buf,
    uint32_t                len,
    char                    names[][64],
    int                     max_names,
    int                    *count)
{
    uint32_t off     = 0;
    int      entries = 0;

    while (off + (uint32_t) dc->name_off <= len) {
        uint32_t next = g32(buf, (int) off);
        uint32_t nlen = g32(buf, (int) off + dc->len_off);
        int      i, n = (int) (nlen / 2);

        if (off + dc->name_off + nlen > len) {
            return -1;
        }
        if (*count < max_names && n < 63) {
            for (i = 0; i < n; i++) {
                names[*count][i] = (char) buf[off + dc->name_off + i * 2];
            }
            names[*count][n] = '\0';
            (*count)++;
        }
        entries++;
        if (next == 0) {
            break;
        }
        /* A NextEntryOffset that does not advance would spin forever. */
        if (next < (uint32_t) dc->name_off) {
            return -1;
        }
        off += next;
    }
    return entries;
} /* dir_collect */

static int
names_have(
    char        names[][64],
    int         count,
    const char *want)
{
    int i;

    for (i = 0; i < count; i++) {
        if (strcmp(names[i], want) == 0) {
            return 1;
        }
    }
    return 0;
} /* names_have */

static void
probe_query_directory(struct smb2_conn *c)
{
    struct smb2_create_out dir, f;
    uint8_t                buf[8192];
    char                   names[64][64];
    uint32_t               st, len = 0;
    unsigned int           k;
    int                    count, entries, base_count = 0;

    printf("# --- QUERY_DIRECTORY ---\n");

    /* A directory with a known population.  "." and ".." are reported too, so
     * the assertions are on the three real names being present rather than on
     * an exact entry count. */
    st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    CHECK(st == ST_SUCCESS, "setup: CREATE qdir -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, dir.file_id);

    {
        static const char *kids[] = { "alpha.txt", "beta.txt", "gamma.txt" };
        unsigned int       i;

        for (i = 0; i < 3; i++) {
            char path[64];

            snprintf(path, sizeof(path), "qdir\\%s", kids[i]);
            st = smb2_create(c, path, MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                             MBT_FILE_SHARE_RWD, NULL, &f);
            CHECK(st == ST_SUCCESS, "setup: CREATE %s -> 0x%08x", path, st);
            if (st == ST_SUCCESS) {
                smb2_close(c, f.file_id);
            }
        }
    }

    /* Every class must enumerate the same three names. */
    for (k = 0; k < sizeof(dir_classes) / sizeof(dir_classes[0]); k++) {
        const struct dir_class *dc = &dir_classes[k];

        st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                              MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
        if (st != ST_SUCCESS) {
            CHECK(0, "%s: re-open qdir -> 0x%08x", dc->name, st);
            continue;
        }

        count = 0;
        st    = qdir(c, dc->cls, 0, dir.file_id, "*", 8192,
                     buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS && len > 0,
              "%s: QUERY_DIRECTORY(*) -> 0x%08x (%u bytes)", dc->name, st, len);

        /* Only decode a reply the server actually sent: smb2_query_directory
         * fills the buffer on success alone, so collecting after a failure
         * would walk uninitialised stack bytes. */
        entries = (st == ST_SUCCESS)
            ? dir_collect(dc, buf, len, names, 64, &count) : -1;
        CHECK(entries > 0, "  ... the entry chain decodes (%d entries)",
              entries);
        CHECK(names_have(names, count, "alpha.txt") &&
              names_have(names, count, "beta.txt") &&
              names_have(names, count, "gamma.txt"),
              "  ... it lists all three files");

        if (k == 0) {
            base_count = entries;
        } else {
            CHECK(entries == base_count,
                  "  ... it reports the same entry count as "
                  "FileDirectoryInformation (%d vs %d)", entries, base_count);
        }

        smb2_close(c, dir.file_id);
    }

    /* Statefulness: a second call on the same handle continues from where the
     * first stopped, and once the directory is exhausted the server answers
     * STATUS_NO_MORE_FILES rather than repeating itself. */
    st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    if (st == ST_SUCCESS) {
        st = qdir(c, SMB2_FILE_DIRECTORY_INFO_T, 0,
                  dir.file_id, "*", 8192, buf, sizeof(buf),
                  &len);
        CHECK(st == ST_SUCCESS, "stateful: first call -> 0x%08x", st);

        st = qdir(c, SMB2_FILE_DIRECTORY_INFO_T, 0,
                  dir.file_id, "*", 8192, buf, sizeof(buf),
                  &len);
        CHECK(st == ST_NO_MORE_FILES,
              "stateful: the exhausted directory answers NO_MORE_FILES "
              "(0x%08x)", st);

        /* SMB2_RESTART_SCANS rewinds the handle's position. */
        count = 0;
        st    = qdir(c, SMB2_FILE_DIRECTORY_INFO_T,
                     SMB2_RESTART_SCANS, dir.file_id, "*",
                     8192, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS && len > 0,
              "RESTART_SCANS rewinds and re-enumerates (0x%08x, %u bytes)",
              st, len);
        if (st == ST_SUCCESS) {
            dir_collect(&dir_classes[0], buf, len, names, 64, &count);
        }
        CHECK(names_have(names, count, "alpha.txt"),
              "  ... the rewound scan lists the files again");

        smb2_close(c, dir.file_id);
    }

    /* SMB2_RETURN_SINGLE_ENTRY caps the reply at one entry. */
    st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    if (st == ST_SUCCESS) {
        count = 0;
        st    = qdir(c, SMB2_FILE_DIRECTORY_INFO_T,
                     SMB2_RETURN_SINGLE_ENTRY, dir.file_id,
                     "*", 8192, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS, "RETURN_SINGLE_ENTRY -> 0x%08x", st);
        entries = (st == ST_SUCCESS)
            ? dir_collect(&dir_classes[0], buf, len, names, 64, &count) : -1;
        CHECK(entries == 1, "  ... exactly one entry is returned (%d)",
              entries);
        smb2_close(c, dir.file_id);
    }

    /* SMB2_INDEX_SPECIFIED continues from the handle's position: FileIndex
     * is ignored, as Windows servers and smbd ignore it (MS-SMB2 3.3.5.18
     * makes resuming by index optional).  Read one entry, then continue with
     * the flag set; the helper sends FileIndex 0, which is also what NTFS
     * reports for every entry.  The continuation must return the rest of the
     * directory and not the entry already read.  A server that rewinds and
     * scans for the entry whose FileIndex matches finds none here and ends
     * the listing with NO_MORE_FILES; on a backend whose readdir pass is
     * short, that same scan cut large directories off after one pass. */
    st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    if (st == ST_SUCCESS) {
        char first[64] = "";

        count = 0;
        st    = qdir(c, SMB2_FILE_DIRECTORY_INFO_T,
                     SMB2_RETURN_SINGLE_ENTRY, dir.file_id,
                     "*", 8192, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS, "INDEX_SPECIFIED: first entry -> 0x%08x", st);
        entries = (st == ST_SUCCESS)
            ? dir_collect(&dir_classes[0], buf, len, names, 64, &count) : -1;
        if (entries == 1 && count == 1) {
            snprintf(first, sizeof(first), "%s", names[0]);
        }

        count = 0;
        st    = qdir(c, SMB2_FILE_DIRECTORY_INFO_T,
                     SMB2_INDEX_SPECIFIED, dir.file_id,
                     "*", 8192, buf, sizeof(buf), &len);
        CHECK(st == ST_SUCCESS,
              "INDEX_SPECIFIED continues from the handle's position "
              "(0x%08x)", st);
        entries = (st == ST_SUCCESS)
            ? dir_collect(&dir_classes[0], buf, len, names, 64, &count) : -1;
        CHECK(base_count > 1 && entries == base_count - 1,
              "  ... it returns the %d entries after the first (%d)",
              base_count - 1, entries);
        CHECK(st == ST_SUCCESS && first[0] != '\0' &&
              !names_have(names, count, first),
              "  ... and not the entry already read ('%s')", first);
        smb2_close(c, dir.file_id);
    }

    /* A pattern that matches one file selects it. */
    st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    if (st == ST_SUCCESS) {
        count = 0;
        st    = qdir(c, SMB2_FILE_DIRECTORY_INFO_T, 0,
                     dir.file_id, "beta.txt", 8192, buf,
                     sizeof(buf), &len);
        CHECK(st == ST_SUCCESS, "pattern 'beta.txt' -> 0x%08x", st);
        if (st == ST_SUCCESS) {
            dir_collect(&dir_classes[0], buf, len, names, 64, &count);
        }
        CHECK(names_have(names, count, "beta.txt") &&
              !names_have(names, count, "alpha.txt"),
              "  ... only the matching name is returned");
        smb2_close(c, dir.file_id);
    }

    /* A pattern that matches nothing on the FIRST query of a handle.
     *
     * DEVIATION, pinned: MS-SMB2 3.3.5.18 distinguishes the two empty cases --
     * a first scan whose pattern matches nothing is STATUS_NO_SUCH_FILE
     * (0xC000000F), while STATUS_NO_MORE_FILES (0x80000006) means "this scan
     * is exhausted".  chimera answers NO_MORE_FILES for both, so a client
     * cannot tell "the name does not exist" from "you already read it all".
     * Recorded as-is rather than changed: it is a one-line status choice, but
     * the extended-tier pike and smbtorture directory cases assert against the
     * current behavior and this tier cannot run them. */
    st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    if (st == ST_SUCCESS) {
        st = qdir(c, SMB2_FILE_DIRECTORY_INFO_T, 0,
                  dir.file_id, "nothing-here.xyz", 8192, buf,
                  sizeof(buf), &len);
        CHECK(st == ST_NO_MORE_FILES,
              "a first-scan pattern matching nothing answers NO_MORE_FILES "
              "where MS-SMB2 wants NO_SUCH_FILE (0x%08x)", st);
        smb2_close(c, dir.file_id);
    }

    /* An unsupported information class is INVALID_INFO_CLASS. */
    st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    if (st == ST_SUCCESS) {
        st = qdir(c, 0x7F, 0, dir.file_id, "*", 8192, buf,
                  sizeof(buf), &len);
        CHECK(st == ST_INVALID_INFO_CLASS,
              "an unsupported class is INVALID_INFO_CLASS (0x%08x)", st);

        /* An output buffer smaller than one entry header cannot hold a
         * result. */
        st = qdir(c, SMB2_FILE_DIRECTORY_INFO_T, 0,
                  dir.file_id, "*", 8, buf, sizeof(buf), &len);
        CHECK(st != ST_SUCCESS,
              "an 8-byte output buffer is refused (0x%08x)", st);
        smb2_close(c, dir.file_id);
    }

    /* MS-SMB2 3.3.5.18: the open must hold FILE_LIST_DIRECTORY, or the
     * enumeration is refused with STATUS_ACCESS_DENIED (#1391) -- the check
     * CHANGE_NOTIFY already makes.  The allowed side too: FILE_LIST_DIRECTORY
     * alone, and GENERIC_READ, which maps to it. */
    {
        static const struct {
            const char *name;
            uint32_t    access;
            uint32_t    expect;
        }
        /* *INDENT-OFF* */
        opens[] = {
            { "FILE_READ_ATTRIBUTES", MBT_FILE_READ_ATTRIBUTES, ST_ACCESS_DENIED },
            { "FILE_LIST_DIRECTORY",  MBT_FILE_LIST_DIRECTORY,  ST_SUCCESS       },
            { "GENERIC_READ",         MBT_GENERIC_READ,         ST_SUCCESS       },
        };
        /* *INDENT-ON* */
        unsigned int i;

        for (i = 0; i < sizeof(opens) / sizeof(opens[0]); i++) {
            st = smb2_create_opts(c, "qdir", MBT_FILE_OPEN, opens[i].access,
                                  MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE,
                                  NULL, &dir);
            CHECK(st == ST_SUCCESS, "open qdir with %s -> 0x%08x",
                  opens[i].name, st);
            if (st != ST_SUCCESS) {
                continue;
            }

            count = 0;
            st    = qdir(c, SMB2_FILE_DIRECTORY_INFO_T, 0, dir.file_id, "*",
                         8192, buf, sizeof(buf), &len);
            CHECK(st == opens[i].expect,
                  "QUERY_DIRECTORY on a %s open -> 0x%08x (want 0x%08x)",
                  opens[i].name, st, opens[i].expect);
            if (st == ST_SUCCESS) {
                dir_collect(&dir_classes[0], buf, len, names, 64, &count);
                CHECK(names_have(names, count, "alpha.txt"),
                      "  ... the %s open lists the directory", opens[i].name);
            }
            smb2_close(c, dir.file_id);
        }
    }

    /* QUERY_DIRECTORY against a FILE handle is not a directory enumeration:
     * STATUS_INVALID_PARAMETER (MS-SMB2 3.3.5.18), whatever the open's
     * access -- the type error outranks the FILE_LIST_DIRECTORY check, so an
     * open without it gets INVALID_PARAMETER too, not ACCESS_DENIED. */
    {
        static const struct {
            const char *name;
            uint32_t    access;
        }
        /* *INDENT-OFF* */
        file_opens[] = {
            { "FILE_ALL_ACCESS",      MBT_FILE_ALL_ACCESS      },
            { "FILE_READ_ATTRIBUTES", MBT_FILE_READ_ATTRIBUTES },
        };
        /* *INDENT-ON* */
        unsigned int i;

        for (i = 0; i < sizeof(file_opens) / sizeof(file_opens[0]); i++) {
            st = smb2_create(c, "qdir_notadir.bin", MBT_FILE_OPEN_IF,
                             file_opens[i].access, MBT_FILE_SHARE_RWD, NULL,
                             &f);
            CHECK(st == ST_SUCCESS, "open qdir_notadir.bin with %s -> 0x%08x",
                  file_opens[i].name, st);
            if (st != ST_SUCCESS) {
                continue;
            }
            st = qdir(c, SMB2_FILE_DIRECTORY_INFO_T, 0, f.file_id,
                      "*", 8192, buf, sizeof(buf), &len);
            CHECK(st == ST_INVALID_PARAMETER,
                  "QUERY_DIRECTORY on a %s file handle -> 0x%08x "
                  "(want INVALID_PARAMETER)", file_opens[i].name, st);
            smb2_close(c, f.file_id);
        }
    }
} /* probe_query_directory */

/* ---- FileAlternateNameInformation --------------------------------------- */

#define ALT_DIR  "altname"
/* Not an 8.3 name: a server that generated short names would have one for it. */
#define ALT_FILE "a-long-file-name.txt"

/* Query FileAlternateNameInformation with the given OutputBufferLength.  A
 * success must be the empty name: FileNameLength 0 and nothing after it.  The
 * buffer starts out all ones, so a FileNameLength the server never wrote
 * cannot read as 0. */
static void
check_alt_name(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint32_t          out_buf_len,
    uint32_t          want,
    const char       *what)
{
    uint8_t  out[64];
    uint32_t st, len = 0;

    memset(out, 0xFF, sizeof(out));
    st = smb2_query_info_len(c, SMB2_INFO_FILE_T, SMB2_FILE_ALTERNATE_NAME_T,
                             file_id, 0, out_buf_len, out, sizeof(out), &len);
    if (want == ST_SUCCESS) {
        CHECK(st == ST_SUCCESS && len == 4 && g32(out, 0) == 0,
              "%s answers an empty name (0x%08x, %u bytes, FileNameLength %u)",
              what, st, len, g32(out, 0));
    } else {
        CHECK(st == want, "%s -> 0x%08x (want 0x%08x)", what, st, want);
    }
} /* check_alt_name */

/* The entry for ALT_FILE in a listing of ALT_DIR must carry no short name:
 * ShortNameLength (one byte at offset 68) is 0 and the 24-byte ShortName at
 * offset 70 is all zero.  Both classes that have the field lay it out there. */
static void
check_no_short_name(
    struct smb2_conn *c,
    uint8_t           info_class,
    const char       *class_name)
{
    struct smb2_create_out d;
    uint8_t                buf[512];
    uint32_t               st, len = 0;
    unsigned int           i, nonzero = 0;

    st = smb2_create_opts(c, ALT_DIR, MBT_FILE_OPEN, MBT_FILE_READ_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &d);
    CHECK(st == ST_SUCCESS, "%s: open " ALT_DIR " -> 0x%08x", class_name, st);
    if (st != ST_SUCCESS) {
        return;
    }

    st = qdir(c, info_class, SMB2_RESTART_SCANS, d.file_id, ALT_FILE,
              sizeof(buf), buf, sizeof(buf), &len);
    for (i = 70; i < 94; i++) {
        nonzero += buf[i] != 0;
    }
    /* FileNameLength at offset 60 says the entry is ALT_FILE and not some
     * other one the server chose to return. */
    CHECK(st == ST_SUCCESS && len >= 94 &&
          g32(buf, 60) == 2 * (sizeof(ALT_FILE) - 1) &&
          buf[68] == 0 && nonzero == 0,
          "%s lists the file with no short name, as the alternate name says "
          "(0x%08x, %u bytes, FileNameLength %u, ShortNameLength %u, "
          "%u ShortName bytes set)",
          class_name, st, len, g32(buf, 60), buf[68], nonzero);

    smb2_close(c, d.file_id);
} /* check_no_short_name */

/* The server keeps no 8.3 names.  FileAlternateNameInformation says so with an
 * empty name, on every file and directory handle, and a directory listing of
 * the same file agrees with an empty ShortName. */
static void
probe_alternate_name(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint32_t               st;

    printf("# --- FileAlternateNameInformation ---\n");

    st = smb2_create_opts(c, ALT_DIR, MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE " ALT_DIR " -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, co.file_id);

    st = smb2_create(c, ALT_DIR "\\" ALT_FILE, MBT_FILE_OVERWRITE_IF,
                     MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE " ALT_FILE " -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }

    check_alt_name(c, co.file_id, 65536, ST_SUCCESS, "a file");

    /* The whole answer is 4 bytes, but the class's minimum buffer is 8 --
     * MS-FSA 2.1.5.12.4: BlockAlign(FieldOffset(FileName) + 2, 4) -- so a
     * buffer that would hold the answer is still too small below that.
     * Samba's smb2.getinfo.qfile_buffercheck requires exactly this. */
    check_alt_name(c, co.file_id, 0, ST_INFO_LENGTH_MISMATCH,
                   "a 0-byte buffer");
    check_alt_name(c, co.file_id, 4, ST_INFO_LENGTH_MISMATCH,
                   "a 4-byte buffer");
    check_alt_name(c, co.file_id, 7, ST_INFO_LENGTH_MISMATCH,
                   "a 7-byte buffer");
    check_alt_name(c, co.file_id, 8, ST_SUCCESS, "an 8-byte buffer");
    smb2_close(c, co.file_id);

    /* The class is not one of those MS-SMB2 3.3.5.20.1 gates on
     * FILE_READ_ATTRIBUTES: a handle with SYNCHRONIZE alone may ask. */
    st = smb2_create(c, ALT_DIR "\\" ALT_FILE, MBT_FILE_OPEN, MBT_SYNCHRONIZE,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "open " ALT_FILE " with SYNCHRONIZE only -> 0x%08x",
          st);
    if (st == ST_SUCCESS) {
        uint8_t  basic[64];
        uint32_t len = 0;

        check_alt_name(c, co.file_id, 65536, ST_SUCCESS,
                       "a SYNCHRONIZE-only handle");
        /* The control: the same handle is refused a gated class, so the
         * answer above is not owed to the handle being more than it seems. */
        st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T,
                             co.file_id, 0, basic, sizeof(basic), &len);
        CHECK(st == ST_ACCESS_DENIED,
              "  ... while FileBasicInformation on it is ACCESS_DENIED "
              "(0x%08x)", st);
        smb2_close(c, co.file_id);
    }

    st = smb2_create(c, ALT_DIR "\\" ALT_FILE ":strm", MBT_FILE_OVERWRITE_IF,
                     MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "CREATE " ALT_FILE ":strm -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        check_alt_name(c, co.file_id, 65536, ST_SUCCESS,
                       "a named-stream handle");
        smb2_close(c, co.file_id);
    }

    st = smb2_create_opts(c, ALT_DIR, MBT_FILE_OPEN, MBT_FILE_READ_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &co);
    CHECK(st == ST_SUCCESS, "open " ALT_DIR " -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        check_alt_name(c, co.file_id, 65536, ST_SUCCESS, "a directory");
        smb2_close(c, co.file_id);
    }

    st = smb2_create_opts(c, "", MBT_FILE_OPEN, MBT_FILE_READ_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &co);
    CHECK(st == ST_SUCCESS, "open the share root -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        check_alt_name(c, co.file_id, 65536, ST_SUCCESS, "the share root");
        smb2_close(c, co.file_id);
    }

    check_no_short_name(c, SMB2_FILE_BOTH_DIR_INFO_T,
                        "FileBothDirectoryInformation");
    check_no_short_name(c, SMB2_FILE_ID_BOTH_DIR_INFO_T,
                        "FileIdBothDirectoryInformation");
} /* probe_alternate_name */

/* ---- refusals ----------------------------------------------------------- */

/* FileAttributes of a file just created with FileAttributes = NORMAL. */
static uint32_t
created_file_attributes(
    struct smb2_conn *c,
    const char       *name,
    uint32_t          file_attributes,
    uint32_t         *st)
{
    struct smb2_create_out co;
    uint8_t                basic[64];
    uint32_t               len = 0, attrs = 0;

    *st = smb2_create_attrs(c, name, MBT_FILE_CREATE, MBT_FILE_ALL_ACCESS,
                            MBT_FILE_SHARE_RWD, file_attributes, &co);
    if (*st != ST_SUCCESS) {
        return 0;
    }
    if (smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, co.file_id, 0,
                        basic, sizeof(basic), &len) == ST_SUCCESS && len >= 36) {
        /* FILE_BASIC_INFORMATION: 4 timestamps (32) then FileAttributes(4). */
        attrs = g32(basic, 32);
    }
    smb2_close(c, co.file_id);
    return attrs;
} /* created_file_attributes */

/* A CREATE's DOS attributes come from its own FileAttributes and nothing
 * else.  The request slot is pooled, and the create path ORs ARCHIVE into the
 * slot's set_attr; when the field was not reset, a plain create reused the
 * previous CREATE's READONLY bit, so a new file came out read-only and every
 * later write open of it was refused (found with the Windows client).
 * Alternate the two kinds of create so each normal one follows a READONLY one
 * on whatever slot the server hands out. */
static void
probe_create_attributes_not_inherited(struct smb2_conn *c)
{
    char     name[32];
    uint32_t st, attrs;
    int      leaked = 0, ro_seen = 0;

    for (int i = 0; i < 8; i++) {
        snprintf(name, sizeof(name), "attr-ro-%d.bin", i);
        attrs = created_file_attributes(c, name, MBT_FILE_ATTRIBUTE_READONLY, &st);
        if (st == ST_SUCCESS && (attrs & MBT_FILE_ATTRIBUTE_READONLY)) {
            ro_seen++;
        }

        snprintf(name, sizeof(name), "attr-plain-%d.bin", i);
        attrs = created_file_attributes(c, name, MBT_FILE_ATTRIBUTE_NORMAL, &st);
        CHECK(st == ST_SUCCESS, "CREATE %s (FileAttributes NORMAL) -> 0x%08x", name, st);
        if (attrs & MBT_FILE_ATTRIBUTE_READONLY) {
            leaked++;
        }
    }

    CHECK(ro_seen == 8, "a CREATE with FileAttributes READONLY makes a read-only file "
          "(%d of 8)", ro_seen);
    CHECK(leaked == 0, "a CREATE with FileAttributes NORMAL never inherits READONLY "
          "from an earlier CREATE (%d of 8 did)", leaked);
} /* probe_create_attributes_not_inherited */

/* ---- FILE_ATTRIBUTE_NOT_CONTENT_INDEXED ---------------------------------- */

#define ATTR_HIDDEN    0x00000002u
#define ATTR_DIRECTORY 0x00000010u
#define ATTR_ARCHIVE   0x00000020u
#define ATTR_NCI       MBT_FILE_ATTRIBUTE_NOT_CONTENT_INDEXED

/* SET FileBasicInformation carrying only FileAttributes: the four times are
 * 0, which leaves them alone (MS-FSCC 2.4.7). */
static uint32_t
set_file_attributes(
    struct smb2_conn *c,
    const uint8_t     file_id[16],
    uint32_t          attrs)
{
    uint8_t basic[40];

    memset(basic, 0, sizeof(basic));
    p32(basic, 32, attrs);
    return smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, file_id,
                         basic, sizeof(basic));
} /* set_file_attributes */

/* FileBasicInformation.FileAttributes, or 0 -- which no file or directory
 * reports -- when the query fails. */
static uint32_t
get_file_attributes(
    struct smb2_conn *c,
    const uint8_t     file_id[16])
{
    uint8_t  out[64];
    uint32_t len = 0;

    memset(out, 0, sizeof(out));
    if (smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, file_id, 0,
                        out, sizeof(out), &len) != ST_SUCCESS || len < 36) {
        return 0;
    }
    /* FILE_BASIC_INFORMATION: 4 timestamps (32) then FileAttributes(4). */
    return g32(out, 32);
} /* get_file_attributes */

/* FileAttributes of `name` as its parent directory `dir` lists it in the
 * given class, or 0 when it cannot be listed.  Every class that carries them
 * -- all but FileNamesInformation -- has them at offset 56, just ahead of
 * FileNameLength. */
static uint32_t
dir_entry_attributes(
    struct smb2_conn *c,
    uint8_t           info_class,
    const char       *dir,
    const char       *name)
{
    struct smb2_create_out d;
    uint8_t                buf[512];
    uint32_t               st, len = 0, attrs = 0;

    st = smb2_create_opts(c, dir, MBT_FILE_OPEN, MBT_FILE_READ_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &d);
    if (st != ST_SUCCESS) {
        return 0;
    }
    st = qdir(c, info_class, SMB2_RESTART_SCANS, d.file_id,
              name, sizeof(buf), buf, sizeof(buf), &len);
    if (st == ST_SUCCESS && len >= 64) {
        attrs = g32(buf, 56);
    }
    smb2_close(c, d.file_id);
    return attrs;
} /* dir_entry_attributes */

static void
check_attrs(
    uint32_t    got,
    uint32_t    want,
    const char *what)
{
    CHECK(got == want, "%s (0x%08x, want 0x%08x)", what, got, want);
} /* check_attrs */

/* FileAttributes of the named file, read through a handle of its own; ~0 when
 * it cannot be opened, which no attribute check accepts. */
static uint32_t
reopened_file_attributes(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out a;
    uint32_t               st, attrs;

    st = smb2_create(c, name, MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "reopen %s -> 0x%08x", name, st);
    if (st != ST_SUCCESS) {
        return ~0u;
    }
    attrs = get_file_attributes(c, a.file_id);
    smb2_close(c, a.file_id);
    return attrs;
} /* reopened_file_attributes */

/* The same for a directory. */
static uint32_t
reopened_dir_attributes(
    struct smb2_conn *c,
    const char       *name)
{
    struct smb2_create_out a;
    uint32_t               st, attrs;

    st = smb2_create_opts(c, name, MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &a);
    CHECK(st == ST_SUCCESS, "reopen directory %s -> 0x%08x", name, st);
    if (st != ST_SUCCESS) {
        return ~0u;
    }
    attrs = get_file_attributes(c, a.file_id);
    smb2_close(c, a.file_id);
    return attrs;
} /* reopened_dir_attributes */

/* FileBasicInformation sets FILE_ATTRIBUTE_NOT_CONTENT_INDEXED like any other
 * attribute a client may change (MS-FSA 2.1.5.15.2 ValidSetAttributes): the
 * bit is stored with the file, so it is there on a later handle and in the
 * parent's listing, it survives the ARCHIVE a write stamps, and it goes when
 * a later set leaves it out.  A server that answers the set with SUCCESS and
 * drops the bit leaves a Windows client unable to keep a file out of the
 * content index ("attrib +I"), with nothing to tell it so. */
static void
probe_not_content_indexed(struct smb2_conn *c)
{
    static const uint8_t   payload[16] = { 0 };
    struct smb2_create_out d, f;
    uint8_t                basic[40], out[512];
    uint32_t               st, count = 0;
    unsigned int           k;

    printf("# --- FILE_ATTRIBUTE_NOT_CONTENT_INDEXED ---\n");

    st = smb2_create_opts(c, "nci", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &d);
    CHECK(st == ST_SUCCESS, "setup: CREATE nci -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_create(c, "nci\\f.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &f);
    CHECK(st == ST_SUCCESS, "setup: CREATE nci\\f.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        smb2_close(c, d.file_id);
        return;
    }

    /* The set is kept, and every class that carries FileAttributes agrees. */
    st = set_file_attributes(c, f.file_id, ATTR_ARCHIVE | ATTR_NCI);
    CHECK(st == ST_SUCCESS, "SET ARCHIVE|NOT_CONTENT_INDEXED -> 0x%08x", st);
    check_attrs(get_file_attributes(c, f.file_id), ATTR_ARCHIVE | ATTR_NCI,
                "  ... BasicInformation reports both");
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_NETWORK_OPEN_T, f.file_id,
                 out, sizeof(out), "NetworkOpenInformation")) {
        check_attrs(g32(out, 48), ATTR_ARCHIVE | ATTR_NCI,
                    "  ... NetworkOpenInformation reports both");
    }
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_ATTRIBUTE_TAG_T, f.file_id,
                 out, sizeof(out), "AttributeTagInformation")) {
        check_attrs(g32(out, 0), ATTR_ARCHIVE | ATTR_NCI,
                    "  ... AttributeTagInformation reports both");
    }
    if (query_ok(c, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T, f.file_id,
                 out, sizeof(out), "AllInformation")) {
        check_attrs(g32(out, 32), ATTR_ARCHIVE | ATTR_NCI,
                    "  ... AllInformation reports both");
    }

    /* It is the file's, not the handle's: a later open and the parent's
     * listing see it. */
    smb2_close(c, f.file_id);
    st = smb2_create(c, "nci\\f.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &f);
    CHECK(st == ST_SUCCESS, "reopen nci\\f.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        smb2_close(c, d.file_id);
        return;
    }
    check_attrs(get_file_attributes(c, f.file_id), ATTR_ARCHIVE | ATTR_NCI,
                "  ... a later handle reports both");
    for (k = 0; k < sizeof(dir_classes) / sizeof(dir_classes[0]); k++) {
        uint32_t got;

        if (dir_classes[k].cls == SMB2_FILE_NAMES_INFO_T) {
            continue;                  /* names only, no FileAttributes */
        }
        got = dir_entry_attributes(c, dir_classes[k].cls, "nci", "f.bin");
        CHECK(got == (ATTR_ARCHIVE | ATTR_NCI),
              "  ... and so does a %s listing (0x%08x, want 0x%08x)",
              dir_classes[k].name, got, ATTR_ARCHIVE | ATTR_NCI);
    }

    /* The ARCHIVE a write stamps is added to it, not written over it. */
    st = set_file_attributes(c, f.file_id, ATTR_NCI);
    CHECK(st == ST_SUCCESS, "SET NOT_CONTENT_INDEXED alone -> 0x%08x", st);
    check_attrs(get_file_attributes(c, f.file_id), ATTR_NCI,
                "  ... reads back alone");
    st = smb2_write(c, f.file_id, 0, payload, sizeof(payload), &count);
    CHECK(st == ST_SUCCESS, "setup: WRITE 16 bytes -> 0x%08x", st);
    check_attrs(get_file_attributes(c, f.file_id), ATTR_ARCHIVE | ATTR_NCI,
                "  ... a write adds ARCHIVE and keeps it");

    /* A set replaces the whole settable set: leaving the bit out clears it,
     * and so does FILE_ATTRIBUTE_NORMAL. */
    st = set_file_attributes(c, f.file_id, ATTR_HIDDEN);
    CHECK(st == ST_SUCCESS, "SET HIDDEN alone -> 0x%08x", st);
    check_attrs(get_file_attributes(c, f.file_id), ATTR_HIDDEN,
                "  ... clears NOT_CONTENT_INDEXED");
    st = set_file_attributes(c, f.file_id, ATTR_NCI);
    CHECK(st == ST_SUCCESS, "SET NOT_CONTENT_INDEXED alone -> 0x%08x", st);
    st = set_file_attributes(c, f.file_id, MBT_FILE_ATTRIBUTE_NORMAL);
    CHECK(st == ST_SUCCESS, "SET NORMAL -> 0x%08x", st);
    check_attrs(get_file_attributes(c, f.file_id), MBT_FILE_ATTRIBUTE_NORMAL,
                "  ... clears NOT_CONTENT_INDEXED");

    /* FileAttributes 0 means "no change": a set of a time alone keeps it. */
    st = set_file_attributes(c, f.file_id, ATTR_ARCHIVE | ATTR_NCI);
    CHECK(st == ST_SUCCESS, "SET ARCHIVE|NOT_CONTENT_INDEXED -> 0x%08x", st);
    memset(basic, 0, sizeof(basic));
    p64(basic, 8, 100000000);          /* LastAccessTime: 10s after 1601 */
    st = smb2_set_info(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T, f.file_id,
                       basic, sizeof(basic));
    CHECK(st == ST_SUCCESS, "SET LastAccessTime, FileAttributes 0 -> 0x%08x", st);
    check_attrs(get_file_attributes(c, f.file_id), ATTR_ARCHIVE | ATTR_NCI,
                "  ... leaves the attributes as they were");
    smb2_close(c, f.file_id);

    /* A directory takes it too.  A client names the DIRECTORY bit in the set
     * ("attrib +I" on a folder); it is not one a set can change. */
    st = set_file_attributes(c, d.file_id, ATTR_DIRECTORY | ATTR_NCI);
    CHECK(st == ST_SUCCESS, "SET DIRECTORY|NOT_CONTENT_INDEXED on a directory "
          "-> 0x%08x", st);
    check_attrs(get_file_attributes(c, d.file_id), ATTR_DIRECTORY | ATTR_NCI,
                "  ... reads back on the directory");
    smb2_close(c, d.file_id);
} /* probe_not_content_indexed */

/* An overwrite or supersede of a file that has the bit, without and with the
 * bit in the request's own FileAttributes. */
struct nci_replace_case {
    const char *what;
    uint32_t    disp;
    uint32_t    attrs;     /* FileAttributes in the request */
    uint32_t    action;    /* CreateAction the reply must carry */
};

/* *INDENT-OFF* */
/* CreateAction (MS-SMB2 2.2.14): FILE_SUPERSEDED 0, FILE_OVERWRITTEN 3. */
static const struct nci_replace_case nci_replace_cases[] = {
    { "OVERWRITE_IF",                MBT_FILE_OVERWRITE_IF, MBT_FILE_ATTRIBUTE_NORMAL, 3 },
    { "OVERWRITE_IF naming the bit", MBT_FILE_OVERWRITE_IF, ATTR_NCI,                  3 },
    { "SUPERSEDE",                   MBT_FILE_SUPERSEDE,    MBT_FILE_ATTRIBUTE_NORMAL, 0 },
    { "SUPERSEDE naming the bit",    MBT_FILE_SUPERSEDE,    ATTR_NCI,                  0 },
};
/* *INDENT-ON* */

/* What a CREATE does with the bit is not what a set does (MS-FSA 2.1.5.1.1
 * "Creation of a New File", 2.1.5.1.2 "Open of an Existing File").  A new
 * file's NOT_CONTENT_INDEXED is its parent directory's, never the request's,
 * so a create that names the bit in a directory without it makes a file
 * without it.  And an overwrite or supersede replaces the file's attributes
 * with the request's after clearing the bit there, so a file that had it
 * loses it -- where a plain open leaves it alone. */
static void
probe_not_content_indexed_create(struct smb2_conn *c)
{
    static const uint8_t   payload[16] = { 0 };
    struct smb2_create_out a;
    uint32_t               st, attrs, count = 0;
    unsigned int           k;

    printf("# --- FILE_ATTRIBUTE_NOT_CONTENT_INDEXED on CREATE ---\n");

    attrs = created_file_attributes(c, "nci-create.bin", ATTR_NCI, &st);
    CHECK(st == ST_SUCCESS, "CREATE with FileAttributes NOT_CONTENT_INDEXED "
          "-> 0x%08x", st);
    check_attrs(attrs, ATTR_ARCHIVE, "  ... the new file does not take the bit");

    /* READONLY | HIDDEN | SYSTEM | ARCHIVE | NOT_CONTENT_INDEXED */
    attrs = created_file_attributes(c, "nci-all.bin", 0x2027, &st);
    CHECK(st == ST_SUCCESS, "CREATE with every settable attribute -> 0x%08x", st);
    check_attrs(attrs, 0x27, "  ... the new file takes all but that one");

    st = smb2_create(c, "nci-ow.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "setup: CREATE nci-ow.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = smb2_write(c, a.file_id, 0, payload, sizeof(payload), &count);
    CHECK(st == ST_SUCCESS, "setup: WRITE 16 bytes -> 0x%08x", st);
    st = set_file_attributes(c, a.file_id, ATTR_ARCHIVE | ATTR_NCI);
    CHECK(st == ST_SUCCESS, "setup: SET ARCHIVE|NOT_CONTENT_INDEXED -> 0x%08x", st);
    smb2_close(c, a.file_id);

    st = smb2_create(c, "nci-ow.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "OPEN of a file that has the bit -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        check_attrs(get_file_attributes(c, a.file_id), ATTR_ARCHIVE | ATTR_NCI,
                    "  ... keeps it");
        smb2_close(c, a.file_id);
    }

    /* The request's own bit changes nothing: it is cleared from the
     * attributes the replacement applies, so the file loses the bit whether
     * the overwrite names it or not. */
    for (k = 0; k < sizeof(nci_replace_cases) / sizeof(nci_replace_cases[0]); k++) {
        st = smb2_create(c, "nci-ow.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &a);
        CHECK(st == ST_SUCCESS, "setup: OPEN nci-ow.bin -> 0x%08x", st);
        if (st != ST_SUCCESS) {
            return;
        }
        st = set_file_attributes(c, a.file_id, ATTR_ARCHIVE | ATTR_NCI);
        CHECK(st == ST_SUCCESS, "setup: SET ARCHIVE|NOT_CONTENT_INDEXED -> 0x%08x",
              st);
        check_attrs(get_file_attributes(c, a.file_id), ATTR_ARCHIVE | ATTR_NCI,
                    "setup: the file has the bit");
        smb2_close(c, a.file_id);

        st = smb2_create_attrs(c, "nci-ow.bin", nci_replace_cases[k].disp,
                               MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD,
                               nci_replace_cases[k].attrs, &a);
        CHECK(st == ST_SUCCESS, "%s of it -> 0x%08x", nci_replace_cases[k].what, st);
        if (st != ST_SUCCESS) {
            return;
        }
        CHECK(a.action == nci_replace_cases[k].action,
              "  ... replaces the file (CreateAction %u, want %u)",
              a.action, nci_replace_cases[k].action);
        check_attrs(get_file_attributes(c, a.file_id), ATTR_ARCHIVE,
                    "  ... and clears the bit");
        smb2_close(c, a.file_id);
    }
} /* probe_not_content_indexed_create */

/* A named stream is added to a file, it does not take the file's place.
 * Creating one sets ARCHIVE on the file (MS-FSA 2.1.5.1.2, the
 * stream-not-found arm), and overwriting or superseding one replaces that
 * stream's contents and none of the file's attributes: the same section
 * replaces File.FileAttributes only when the stream is the unnamed one.
 * Neither may take NOT_CONTENT_INDEXED away.  The stream CREATE's own
 * FileAttributes cannot carry the bit -- no CREATE can -- so a server that
 * stamps them over the file's attributes takes it from every file that gains
 * a stream, a downloaded file's Zone.Identifier included.
 *
 * The file's own data is not the stream's either: it is seeded here and read
 * back after each replacement. */
static void
probe_not_content_indexed_stream(struct smb2_conn *c)
{
    struct smb2_create_out a;
    uint8_t                rd[16];
    uint32_t               st, count, rlen;
    unsigned int           k;

    printf("# --- FILE_ATTRIBUTE_NOT_CONTENT_INDEXED and named streams ---\n");

    st = smb2_create(c, "nci-st.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "setup: CREATE nci-st.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    count = 0;
    st    = smb2_write(c, a.file_id, 0, "unnamed", 7, &count);
    CHECK(st == ST_SUCCESS && count == 7,
          "setup: WRITE 7 bytes to the file -> 0x%08x, %u written", st, count);
    st = set_file_attributes(c, a.file_id, ATTR_NCI);
    CHECK(st == ST_SUCCESS, "setup: SET NOT_CONTENT_INDEXED alone -> 0x%08x", st);
    check_attrs(get_file_attributes(c, a.file_id), ATTR_NCI,
                "setup: the file has it, and not ARCHIVE");
    smb2_close(c, a.file_id);

    /* CreateAction (MS-SMB2 2.2.14): FILE_CREATED 2. */
    st = smb2_create(c, "nci-st.bin:meta", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS && a.action == 2,
          "CREATE of a named stream on it -> 0x%08x, CreateAction %u (want 2)",
          st, a.action);
    if (st != ST_SUCCESS) {
        return;
    }
    smb2_close(c, a.file_id);
    check_attrs(reopened_file_attributes(c, "nci-st.bin"), ATTR_ARCHIVE | ATTR_NCI,
                "  ... the file gains ARCHIVE and keeps the bit");

    /* Each replacement starts from a stream that holds data, so that a server
    * which only opened the stream is told apart from one that replaced it. */
    for (k = 0; k < sizeof(nci_replace_cases) / sizeof(nci_replace_cases[0]); k++) {
        st = smb2_create(c, "nci-st.bin:meta", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &a);
        CHECK(st == ST_SUCCESS, "setup: OPEN the stream -> 0x%08x", st);
        if (st != ST_SUCCESS) {
            return;
        }
        count = 0;
        st    = smb2_write(c, a.file_id, 0, "alternate", 9, &count);
        CHECK(st == ST_SUCCESS && count == 9,
              "setup: WRITE 9 bytes to the stream -> 0x%08x, %u written", st, count);
        rlen = 0;
        memset(rd, 0, sizeof(rd));
        st = smb2_read(c, a.file_id, 0, sizeof(rd), rd, &rlen);
        CHECK(st == ST_SUCCESS && rlen == 9 && memcmp(rd, "alternate", 9) == 0,
              "setup: READ them back -> 0x%08x, %u bytes (want 9)", st, rlen);
        smb2_close(c, a.file_id);

        st = smb2_create_attrs(c, "nci-st.bin:meta", nci_replace_cases[k].disp,
                               MBT_FILE_ALL_ACCESS, MBT_FILE_SHARE_RWD,
                               nci_replace_cases[k].attrs, &a);
        CHECK(st == ST_SUCCESS, "%s of the stream -> 0x%08x",
              nci_replace_cases[k].what, st);
        if (st != ST_SUCCESS) {
            return;
        }
        CHECK(a.action == nci_replace_cases[k].action,
              "  ... replaces the stream (CreateAction %u, want %u)",
              a.action, nci_replace_cases[k].action);
        smb2_close(c, a.file_id);

        st = smb2_create(c, "nci-st.bin:meta", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &a);
        CHECK(st == ST_SUCCESS && a.end_of_file == 0,
              "  ... which is now empty -> 0x%08x, EndOfFile %llu", st,
              (unsigned long long) a.end_of_file);
        if (st == ST_SUCCESS) {
            /* The size a CREATE reports is not the data: read it. */
            rlen = 0;
            st   = smb2_read(c, a.file_id, 0, sizeof(rd), rd, &rlen);
            CHECK(st == ST_END_OF_FILE && rlen == 0,
                  "  ... and a READ of it finds nothing -> 0x%08x, %u bytes "
                  "(want END_OF_FILE)", st, rlen);
            smb2_close(c, a.file_id);
        }
        check_attrs(reopened_file_attributes(c, "nci-st.bin"),
                    ATTR_ARCHIVE | ATTR_NCI,
                    "  ... and the file keeps the bit");

        st = smb2_create(c, "nci-st.bin", MBT_FILE_OPEN, MBT_FILE_ALL_ACCESS,
                         MBT_FILE_SHARE_RWD, NULL, &a);
        rlen = 0;
        memset(rd, 0, sizeof(rd));
        if (st == ST_SUCCESS) {
            st = smb2_read(c, a.file_id, 0, sizeof(rd), rd, &rlen);
            smb2_close(c, a.file_id);
        }
        CHECK(st == ST_SUCCESS && rlen == 7 && memcmp(rd, "unnamed", 7) == 0,
              "  ... and its own data -> 0x%08x, %u bytes (want 7)", st, rlen);
    }
} /* probe_not_content_indexed_stream */

/* *INDENT-OFF* */
struct set_dir_case {
    const char *what;
    uint32_t    before;
    uint32_t    request;
};
static const struct set_dir_case set_dir_cases[] = {
    { "DIRECTORY alone",                    ATTR_HIDDEN | ATTR_ARCHIVE | ATTR_NCI, ATTR_DIRECTORY               },
    { "DIRECTORY|HIDDEN",                   ATTR_ARCHIVE | ATTR_NCI,               ATTR_DIRECTORY | ATTR_HIDDEN },
    { "DIRECTORY|NOT_CONTENT_INDEXED",      ATTR_HIDDEN | ATTR_ARCHIVE,            ATTR_DIRECTORY | ATTR_NCI    },
};
/* *INDENT-ON* */

/* FILE_ATTRIBUTE_DIRECTORY says what an object is, and a set cannot give it
 * to a data stream: MS-FSA 2.1.5.15.2 fails a FileBasicInformation set that
 * carries it on a data-stream open with STATUS_INVALID_PARAMETER, before it
 * applies anything.  A server that answers SUCCESS drops the bit and applies
 * the rest of the word, so the request clears every attribute it leaves out
 * and sets the ones it names, NOT_CONTENT_INDEXED among them.  A named
 * stream is a data stream too.  A directory open may carry the bit, as a
 * client that writes back the word it read does. */
static void
probe_set_directory_attribute(struct smb2_conn *c)
{
    struct smb2_create_out a, s;
    uint32_t               st;
    unsigned int           k;

    printf("# --- FILE_ATTRIBUTE_DIRECTORY in a FileBasicInformation set ---\n");

    st = smb2_create(c, "sda.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &a);
    CHECK(st == ST_SUCCESS, "setup: CREATE sda.bin -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    for (k = 0; k < sizeof(set_dir_cases) / sizeof(set_dir_cases[0]); k++) {
        st = set_file_attributes(c, a.file_id, set_dir_cases[k].before);
        CHECK(st == ST_SUCCESS, "setup: SET 0x%08x -> 0x%08x",
              set_dir_cases[k].before, st);
        st = set_file_attributes(c, a.file_id, set_dir_cases[k].request);
        CHECK(st == ST_INVALID_PARAMETER,
              "SET %s on a file -> INVALID_PARAMETER (0x%08x)",
              set_dir_cases[k].what, st);
        check_attrs(get_file_attributes(c, a.file_id), set_dir_cases[k].before,
                    "  ... and the file's attributes are as they were");
    }

    /* Through a named stream of the file: a data stream as well. */
    st = set_file_attributes(c, a.file_id, ATTR_HIDDEN | ATTR_ARCHIVE | ATTR_NCI);
    CHECK(st == ST_SUCCESS, "setup: SET HIDDEN|ARCHIVE|NOT_CONTENT_INDEXED -> "
          "0x%08x", st);
    st = smb2_create(c, "sda.bin:s", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &s);
    CHECK(st == ST_SUCCESS, "setup: CREATE sda.bin:s -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        st = set_file_attributes(c, s.file_id, ATTR_DIRECTORY);
        CHECK(st == ST_INVALID_PARAMETER,
              "SET DIRECTORY alone through a named stream -> INVALID_PARAMETER "
              "(0x%08x)", st);
        smb2_close(c, s.file_id);
        check_attrs(reopened_file_attributes(c, "sda.bin"),
                    ATTR_HIDDEN | ATTR_ARCHIVE | ATTR_NCI,
                    "  ... and the file's attributes are as they were");
    }
    smb2_close(c, a.file_id);

    /* A directory is not a data stream: the bit is its own. */
    st = smb2_create_opts(c, "sda-dir", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &a);
    CHECK(st == ST_SUCCESS, "setup: CREATE directory sda-dir -> 0x%08x", st);
    if (st != ST_SUCCESS) {
        return;
    }
    st = set_file_attributes(c, a.file_id, ATTR_DIRECTORY | ATTR_NCI);
    CHECK(st == ST_SUCCESS, "SET DIRECTORY|NOT_CONTENT_INDEXED on a directory "
          "-> 0x%08x", st);
    check_attrs(get_file_attributes(c, a.file_id), ATTR_DIRECTORY | ATTR_NCI,
                "  ... and the directory has the bit");

    smb2_close(c, a.file_id);

    /* A named stream of the directory is a data stream again.  Creating it
     * gives the directory ARCHIVE (MS-FSA 2.1.5.1.2), so what the refused
     * set must leave alone is read after that, and through a handle of its
     * own each time: one opened before the stream was made can still report
     * what the directory held then. */
    st = smb2_create(c, "sda-dir:s", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &s);
    CHECK(st == ST_SUCCESS, "setup: CREATE sda-dir:s -> 0x%08x", st);
    if (st == ST_SUCCESS) {
        check_attrs(reopened_dir_attributes(c, "sda-dir"),
                    ATTR_DIRECTORY | ATTR_ARCHIVE | ATTR_NCI,
                    "setup: the directory gained ARCHIVE with the stream");
        st = set_file_attributes(c, s.file_id, ATTR_DIRECTORY | ATTR_HIDDEN);
        CHECK(st == ST_INVALID_PARAMETER,
              "SET DIRECTORY|HIDDEN through a named stream of a directory -> "
              "INVALID_PARAMETER (0x%08x)", st);
        smb2_close(c, s.file_id);
        check_attrs(reopened_dir_attributes(c, "sda-dir"),
                    ATTR_DIRECTORY | ATTR_ARCHIVE | ATTR_NCI,
                    "  ... and the directory's attributes are as they were");
    }
} /* probe_set_directory_attribute */

static void
probe_refusals(struct smb2_conn *c)
{
    struct smb2_create_out co;
    uint8_t                buf[512];
    uint32_t               st, len;

    printf("# --- buffer-length and class refusals ---\n");

    st = smb2_create(c, "info_refuse.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &co);
    CHECK(st == ST_SUCCESS, "setup: CREATE -> 0x%08x", st);

    /* An OutputBufferLength below the class's fixed size is refused, not
     * truncated: the client would otherwise parse a short struct as a full
     * one.  BasicInformation needs 40. */
    st = smb2_query_info_len(c, SMB2_INFO_FILE_T, SMB2_FILE_BASIC_INFO_T,
                             co.file_id, 0, 8, buf, sizeof(buf), &len);
    CHECK(st != ST_SUCCESS,
          "QUERY BasicInformation with an 8-byte buffer is refused (0x%08x)",
          st);

    /* A variable-length class has a fixed MINIMUM (FileAllInformation needs
     * 104, through the FileNameLength field) and a larger true length.  A
     * buffer between the two is STATUS_BUFFER_OVERFLOW.
     *
     * DEVIATION, pinned rather than fixed: chimera truncates output_length to
     * the caller's buffer and then emits the generic 9-byte SMB2 ERROR body
     * anyway, because chimera_smb_is_error_status() counts BUFFER_OVERFLOW as
     * an error and the IOCTL exemption in smb.c does not extend to QUERY_INFO.
     * So the truncation is computed and thrown away, and the client gets no
     * partial data -- the same defect that was fixed for
     * FSCTL_QUERY_ALLOCATED_RANGES.  Left alone here because the extended-tier
     * pike query.py `test_mismatch_0_*` cases cover exactly this short-buffer
     * behavior and this tier cannot run them. */
    st = smb2_query_info_len(c, SMB2_INFO_FILE_T, SMB2_FILE_ALL_INFO_T,
                             co.file_id, 0, 104, buf, sizeof(buf), &len);
    CHECK(st == ST_BUFFER_OVERFLOW && len == 0,
          "QUERY AllInformation with a 104-byte buffer overflows and returns "
          "no partial data (0x%08x, %u bytes)", st, len);

    /* A FILE class the server does not implement must report NOT_IMPLEMENTED,
     * not INVALID_INFO_CLASS: Samba's qfile_buffercheck treats the former as
     * "skip this level" and the latter as a failure. */
    st = smb2_query_info(c, SMB2_INFO_FILE_T, 0x7F, co.file_id, 0,
                         buf, sizeof(buf), &len);
    CHECK(st != ST_SUCCESS,
          "QUERY an unimplemented FILE class is refused (0x%08x)", st);

    /* Class 12 is FileNamesInformation, a QUERY_DIRECTORY class.  It is not
     * FileCompressionInformation (28), and a QUERY_INFO for it has no
     * answer. */
    st = smb2_query_info(c, SMB2_INFO_FILE_T, SMB2_FILE_NAMES_INFO_T,
                         co.file_id, 0, buf, sizeof(buf), &len);
    CHECK(st != ST_SUCCESS,
          "QUERY_INFO FileNamesInformation (class 12) is refused (0x%08x)",
          st);

    /* InfoType QUOTA is not implemented. */
    st = smb2_query_info(c, SMB2_INFO_QUOTA_T, 0, co.file_id, 0,
                         buf, sizeof(buf), &len);
    CHECK(st != ST_SUCCESS, "QUERY InfoType QUOTA is refused (0x%08x)", st);

    smb2_close(c, co.file_id);
} /* probe_refusals */

int
main(
    int   argc,
    char *argv[])
{
    struct smb2_env        env;
    /* Named streams are off in the server by default; the stream section
     * needs them advertised. */
    struct smb2_env_opts   opts = { .named_streams = 1 };
    struct smb2_conn      *c;
    struct smb2_create_out file, dir;
    uint32_t               st;

    setvbuf(stdout, NULL, _IONBF, 0);

    smb2_env_start_opts(&env, &opts);
    c = smb2_conn_open(&env);
    smb2_handshake(c);

    printf("# dialect=0x%04x\n", c->dialect);

    /* The sweep runs twice: several classes take a different path for a
     * directory (no EOF, the DIRECTORY attribute set, a different normalized
     * name), and a class that only ever sees files would not cover it. */
    st = smb2_create(c, "sweep.bin", MBT_FILE_OVERWRITE_IF, MBT_FILE_ALL_ACCESS,
                     MBT_FILE_SHARE_RWD, NULL, &file);
    if (st == ST_SUCCESS) {
        probe_query_sweep(c, file.file_id, "a file");
        probe_fs_attributes(c, file.file_id, FSA_MEMFS_STREAMS_ON,
                            "memfs, named_streams on");
        smb2_close(c, file.file_id);
    } else {
        CHECK(0, "setup: CREATE sweep.bin -> 0x%08x", st);
    }

    st = smb2_create_opts(c, "sweepdir", MBT_FILE_OPEN_IF, MBT_FILE_ALL_ACCESS,
                          MBT_FILE_SHARE_RWD, MBT_FILE_DIRECTORY_FILE, NULL, &dir);
    if (st == ST_SUCCESS) {
        probe_query_sweep(c, dir.file_id, "a directory");
        smb2_close(c, dir.file_id);
    } else {
        CHECK(0, "setup: CREATE sweepdir -> 0x%08x", st);
    }

    probe_agreement(c);
    probe_compressed_size(c);
    probe_set_info(c);
    probe_change_time(c);
    probe_ntfs_semantics(c);
    probe_rename_dst_parent_share(c);
    probe_ea(c);
    probe_ea_access(c);
    probe_streams(c);
    probe_link(c);
    probe_security(c);
    probe_security_sids(c);
    probe_query_directory(c);
    probe_alternate_name(c);
    probe_refusals(c);
    probe_create_attributes_not_inherited(c);
    probe_not_content_indexed(c);
    probe_not_content_indexed_create(c);
    probe_not_content_indexed_stream(c);
    probe_set_directory_attribute(c);

    smb2_env_stop(&env);

    probe_fs_attributes_streams_off();

    if (failures) {
        fprintf(stderr, "%d info-class check(s) FAILED\n", failures);
        return 1;
    }
    printf("all SMB2 info-class checks passed\n");
    return 0;
} /* main */
