// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The two settings that bound the table of established Kerberos contexts:
 * their defaults, and that a set value is read back.
 */

#include <stdio.h>
#include <stdlib.h>

#include "server/server.h"

#define CHECK(cond) \
        do { \
            if (!(cond)) { \
                fprintf(stderr, "FAILED: %s (line %d)\n", #cond, __LINE__); \
                exit(1); \
            } \
        } while (0)

int
main(void)
{
    struct chimera_server_config *config = chimera_server_config_init();

    CHECK(chimera_server_config_get_nfs_kerberos_context_idle_s(config) == 3600);
    CHECK(chimera_server_config_get_nfs_kerberos_context_max(config) == 65536);

    chimera_server_config_set_nfs_kerberos_context_idle_s(config, 7);
    chimera_server_config_set_nfs_kerberos_context_max(config, 9);

    CHECK(chimera_server_config_get_nfs_kerberos_context_idle_s(config) == 7);
    CHECK(chimera_server_config_get_nfs_kerberos_context_max(config) == 9);

    free(config);
    return 0;
} /* main */
