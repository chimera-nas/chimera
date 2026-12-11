// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * chimera_vfs_find_epoch_source(): the NFS server uses it to find the one
 * loaded VFS module that supplies the client ID epoch.  It must report no
 * source when no module has one, return the module's own global state with
 * the hook, refuse a source that failed to initialize, and refuse to pick
 * between two modules.
 */

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#undef NDEBUG
#include <assert.h>

#include "vfs/vfs.h"
#include "vfs/sdk/vfs_module.h"

static int
epoch_a(
    void     *private_data,
    uint64_t *epoch)
{
    (void) private_data;
    *epoch = 1;
    return 0;
} /* epoch_a */

static int
epoch_b(
    void     *private_data,
    uint64_t *epoch)
{
    (void) private_data;
    *epoch = 2;
    return 0;
} /* epoch_b */

int
main(void)
{
    struct chimera_vfs       *vfs    = calloc(1, sizeof(*vfs));
    struct chimera_vfs_module plain  = { .name = "plain", .fh_magic = 10 };
    struct chimera_vfs_module with_a = { .name = "with_a", .fh_magic = 11, .get_epoch = epoch_a };
    struct chimera_vfs_module with_b = { .name = "with_b", .fh_magic = 12, .get_epoch = epoch_b };
    int                       state_a, state_b;

    int                       (*source)(
        void *,
        uint64_t *);
    void                     *source_private;

    assert(vfs);

    /* No module registered at all. */
    source         = epoch_b;
    source_private = &state_b;
    assert(chimera_vfs_find_epoch_source(vfs, &source, &source_private) == 0);
    assert(source == NULL && source_private == NULL);

    /* Modules registered, none supplying an epoch. */
    vfs->modules[plain.fh_magic] = &plain;
    assert(chimera_vfs_find_epoch_source(vfs, &source, &source_private) == 0);
    assert(source == NULL && source_private == NULL);

    /* Exactly one: its hook, and its own global state, not another module's. */
    vfs->modules[with_a.fh_magic]        = &with_a;
    vfs->module_private[plain.fh_magic]  = &state_b;
    vfs->module_private[with_a.fh_magic] = &state_a;
    assert(chimera_vfs_find_epoch_source(vfs, &source, &source_private) == 0);
    assert(source == epoch_a && source_private == &state_a);

    /* The one that supplies it failed to initialize (NULL global state): refused. */
    vfs->module_private[with_a.fh_magic] = NULL;
    assert(chimera_vfs_find_epoch_source(vfs, &source, &source_private) == EIO);
    assert(source == NULL && source_private == NULL);
    vfs->module_private[with_a.fh_magic] = &state_a;

    /* Two: refused, and nothing is left in the outputs to be used by mistake. */
    vfs->modules[with_b.fh_magic]        = &with_b;
    vfs->module_private[with_b.fh_magic] = &state_b;
    assert(chimera_vfs_find_epoch_source(vfs, &source, &source_private) == EINVAL);
    assert(source == NULL && source_private == NULL);

    free(vfs);
    printf("vfs_epoch_source_test: ok\n");
    return 0;
} /* main */
