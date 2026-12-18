// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * The acceptor name chimera's Kerberos provider reports for a context.
 *
 * The server registers one keytab and accepts with no credential of its own,
 * so any key in the keytab may accept a ticket.  The name it reports for the
 * accepting side must be the principal of the key that decrypted the ticket,
 * not the server name the ticket carries in the clear: the sender chose the
 * latter.  A ticket naming service A but encrypted with service B's key is
 * either refused or reported as B.
 *
 * Hermetic: krb5_local mints the tickets in-process against a MEMORY: keytab,
 * which the provider registers by name.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "evpl/evpl.h"
#include "evpl/evpl_rpc2_gss.h"
#include "nfs_gss.h"
#include "krb5_local.h"

#define KEYTAB "MEMORY:evpl_krb5_local"

static int failures;

/* Run one context establishment from `id` against chimera's provider.
 * Returns 0 and fills `acceptor` on success, -1 when the provider refused. */
static int
establish(
    struct krb5_local_identity *id,
    char                       *acceptor,
    size_t                      acceptor_sz)
{
    const struct evpl_rpc2_gss_provider *ip = krb5_local_initiator_provider();
    void                                *ictx = NULL, *actx = NULL;
    void                                *tok = NULL, *out = NULL;
    size_t                               tok_len = 0, out_len = 0;
    int                                  icomplete = 0, acomplete = 0;
    char                                 principal[256] = "";
    int                                  rc;

    acceptor[0] = '\0';

    if (ip->init(krb5_local_identity_arg(id), &ictx, "nfs@localhost", NULL,
                 0, &tok, &tok_len, &icomplete)) {
        fprintf(stderr, "initiator failed to build a token\n");
        exit(1);
    }

    rc = chimera_nfs_gss_provider.accept(NULL, &actx, tok, tok_len, &out,
                                         &out_len, &acomplete, principal,
                                         sizeof(principal));

    /* libevpl asks for the acceptor once accept() completes, and refuses the
     * context when the provider cannot name it. */
    if (!rc && acomplete) {
        rc = chimera_nfs_gss_provider.acceptor_name(NULL, actx, acceptor,
                                                    acceptor_sz);
    }

    free(tok);
    free(out);
    if (actx) {
        chimera_nfs_gss_provider.destroy(NULL, actx);
    }
    ip->destroy(krb5_local_identity_arg(id), ictx);

    if (rc || !acomplete) {
        return -1;
    }
    return 0;
} /* establish */

static void
expect_acceptor(
    const char *label,
    int         rc,
    const char *got,
    const char *want,
    int         may_refuse)
{
    if (rc && may_refuse) {
        printf("  ok  %s: refused\n", label);
    } else if (rc) {
        printf("  FAIL %s: refused, expected acceptor %s\n", label, want);
        failures++;
    } else if (strcmp(got, want)) {
        printf("  FAIL %s: acceptor '%s', expected '%s'\n", label, got, want);
        failures++;
    } else {
        printf("  ok  %s: acceptor '%s'\n", label, got);
    }
} /* expect_acceptor */

int
main(void)
{
    struct krb5_local          *kl;
    struct krb5_local_service  *a, *b;
    struct krb5_local_identity *id;
    const char                 *why = NULL;
    char                        acceptor[256];
    int                         rc;

    kl = krb5_local_create_as("u1000", &why);
    if (!kl) {
        printf("skipping: %s\n", why ? why : "krb5 unavailable");
        return 77;
    }

    if (chimera_nfs_gss_init(KEYTAB) != 0) {
        fprintf(stderr, "chimera_nfs_gss_init(%s) failed\n", KEYTAB);
        return 1;
    }

    a = krb5_local_default_service(kl);
    b = krb5_local_service_add(kl, "nfs/b.example");
    if (!a || !b) {
        fprintf(stderr, "could not set up two service keys\n");
        return 1;
    }

    id = krb5_local_identity_create_for(kl, "u1000", a, a);
    rc = establish(id, acceptor, sizeof(acceptor));
    expect_acceptor("ticket for A", rc, acceptor,
                    krb5_local_service_name(a), 0);
    krb5_local_identity_destroy(id);

    id = krb5_local_identity_create_for(kl, "u1001", b, b);
    rc = establish(id, acceptor, sizeof(acceptor));
    expect_acceptor("ticket for B", rc, acceptor,
                    krb5_local_service_name(b), 0);
    krb5_local_identity_destroy(id);

    id = krb5_local_identity_create_for(kl, "u1002", a, b);
    rc = establish(id, acceptor, sizeof(acceptor));
    expect_acceptor("ticket naming A sealed with B's key", rc, acceptor,
                    krb5_local_service_name(b), 1);
    krb5_local_identity_destroy(id);

    id = krb5_local_identity_create_for(kl, "u1003", b, a);
    rc = establish(id, acceptor, sizeof(acceptor));
    expect_acceptor("ticket naming B sealed with A's key", rc, acceptor,
                    krb5_local_service_name(a), 1);
    krb5_local_identity_destroy(id);

    /* A name that does not fit is refused, never cut short. */
    id = krb5_local_identity_create_for(kl, "u1004", a, a);
    rc = establish(id, acceptor, 8);
    if (rc == 0) {
        printf("  FAIL acceptor longer than the buffer: accepted as '%s'\n",
               acceptor);
        failures++;
    } else {
        printf("  ok  acceptor longer than the buffer: refused\n");
    }
    krb5_local_identity_destroy(id);

    krb5_local_destroy(kl);

    if (failures) {
        printf("%d failure(s)\n", failures);
        return 1;
    }
    printf("GSS acceptor name: PASS\n");
    return 0;
} /* main */
