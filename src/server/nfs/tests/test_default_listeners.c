// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
//
// SPDX-License-Identifier: LGPL-2.1-only

/*
 * default_listeners off: the NFS server starts and opens none of the
 * listeners it opens by default -- NFS, TCP-RDMA, MOUNT, NLM, NSM and the
 * built-in portmapper -- while the REST listener, which is not an NFS
 * listener, still opens.  A control run of the same harness with the default
 * listeners on accepts on every one of those ports, so the refusals cannot
 * come from a server that never started.  external_portmap together with
 * default_listeners off stops the server at init (SIGABRT).
 *
 * Each case runs in a child process forked from a single-threaded parent,
 * so every server starts from a fresh process.  CTest runs it in a network
 * namespace of its own, so the well-known ports it probes touch no other
 * network.
 */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "common/logging.h"
#include "prometheus-c.h"
#include "server/server.h"
#include "common/test_clientid_env.h"

#define REST_PORT     18093
#define TCP_RDMA_PORT 20050

#define CHECK(cond) \
        do { \
            if (!(cond)) { \
                fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
                exit(1); \
            } \
        } while (0)

struct probe {
    const char *name;
    int         port;
};

/* The listeners an NFS server opens by default, with the ports this config
 * gives them. */
static int
default_ports(
    const struct chimera_server_config *config,
    struct probe                       *probes)
{
    int n = 0;

    probes[n++] = (struct probe) { "NFS", chimera_server_config_get_nfs_port(config) };
    probes[n++] = (struct probe) { "TCP-RDMA", chimera_server_config_get_nfs_tcp_rdma_port(config) };
    probes[n++] = (struct probe) { "MOUNT", chimera_server_config_get_nfs_mount_port(config) };
    probes[n++] = (struct probe) { "NLM", chimera_server_config_get_nfs_lockmgr_port(config) };
    probes[n++] = (struct probe) { "NSM", chimera_server_config_get_nfs_nsm_port(config) };
    probes[n++] = (struct probe) { "portmap", chimera_server_config_get_nfs_portmap_port(config) };
    return n;
} /* default_ports */

static struct chimera_server_config *
make_config(
    int default_listeners,
    int external_portmap)
{
    struct chimera_server_config *config = chimera_server_config_init();

    chimera_server_config_set_nfs_enabled(config, 1);
    chimera_server_config_set_core_threads(config, 2);
    chimera_server_config_set_rest_http_port(config, REST_PORT);
    chimera_server_config_set_rest_auth_enabled(config, 0);
    chimera_server_config_set_nfs_tcp_rdma_port(config, TCP_RDMA_PORT);
    chimera_server_config_set_external_portmap(config, external_portmap);
    chimera_server_config_set_nfs_default_listeners(config, default_listeners);
    return config;
} /* make_config */

/* Connect to 127.0.0.1:port.  Returns the socket, or -errno of the connect. */
static int
connect_loopback(int port)
{
    struct sockaddr_in sin = { 0 };
    int                fd, err;

    fd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(fd >= 0);

    sin.sin_family      = AF_INET;
    sin.sin_port        = htons(port);
    sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (connect(fd, (struct sockaddr *) &sin, sizeof(sin)) != 0) {
        err = errno;
        close(fd);
        return -err;
    }
    return fd;
} /* connect_loopback */

static void
wait_for_rest(void)
{
    struct timespec ts = { 0, 50 * 1000 * 1000 };
    int             fd;

    /* The REST listener answers once chimera_server_start has run: the
     * positive signal that the server under test is up before any refusal
     * is believed. */

    for (int i = 0; i < 200; i++) {
        fd = connect_loopback(REST_PORT);
        if (fd >= 0) {
            close(fd);
            return;
        }
        nanosleep(&ts, NULL);
    }
    fprintf(stderr, "the REST listener on %d never accepted\n", REST_PORT);
    exit(1);
} /* wait_for_rest */

/* Start a server and probe every default NFS port: each must be refused
 * when default_listeners is 0 and accept when it is 1. */
static int
run_server(int default_listeners)
{
    struct chimera_server_config *config;
    struct chimera_server        *server;
    struct prometheus_metrics    *metrics;
    struct probe                  probes[8];
    int                           nprobes, fd, failures = 0;

    alarm(60);

    ChimeraLogLevel = CHIMERA_LOG_INFO;
    evpl_set_log_fn(chimera_vlog, chimera_log_flush);

    metrics = prometheus_metrics_create(NULL, NULL, 0);
    CHECK(metrics);

    chimera_test_clientid_env();
    config  = make_config(default_listeners, 0);
    nprobes = default_ports(config, probes);

    server = chimera_server_init(config, metrics);
    CHECK(server);
    chimera_server_start(server);

    wait_for_rest();

    for (int i = 0; i < nprobes; i++) {
        fd = connect_loopback(probes[i].port);
        if (default_listeners) {
            if (fd < 0) {
                fprintf(stderr, "FAIL: default listeners on: %s port %d: %s\n",
                        probes[i].name, probes[i].port, strerror(-fd));
                failures++;
            } else {
                fprintf(stderr, "  ok: default listeners on: %s port %d accepts\n",
                        probes[i].name, probes[i].port);
            }
        } else {
            if (fd != -ECONNREFUSED) {
                fprintf(stderr, "FAIL: default listeners off: %s port %d %s\n",
                        probes[i].name, probes[i].port,
                        fd >= 0 ? "accepted" : strerror(-fd));
                failures++;
            } else {
                fprintf(stderr, "  ok: default listeners off: %s port %d refused\n",
                        probes[i].name, probes[i].port);
            }
        }
        if (fd >= 0) {
            close(fd);
        }
    }

    chimera_server_destroy(server);
    prometheus_metrics_destroy(metrics);

    return failures ? 1 : 0;
} /* run_server */

/* external_portmap registers the default listeners' ports with the host's
 * rpcbind, so without them it is a configuration error: init aborts. */
static int
run_external_portmap(void)
{
    struct chimera_server_config *config;
    struct prometheus_metrics    *metrics;

    alarm(60);

    ChimeraLogLevel = CHIMERA_LOG_INFO;
    evpl_set_log_fn(chimera_vlog, chimera_log_flush);

    metrics = prometheus_metrics_create(NULL, NULL, 0);
    CHECK(metrics);

    chimera_test_clientid_env();
    config = make_config(0, 1);

    (void) chimera_server_init(config, metrics);

    /* _exit, not exit: libevpl's exit handlers abort under the live server
     * threads, and a SIGABRT from them would pass for the refusal. */
    fprintf(stderr, "FAIL: external_portmap with the default listeners off was accepted\n");
    fflush(stderr);
    _exit(1);
} /* run_external_portmap */

enum test_case {
    CASE_DEFAULTS_OFF,
    CASE_DEFAULTS_ON,
    CASE_EXTERNAL_PORTMAP,
};

/* Run one case in a child and return its wait status. */
static int
run_child(enum test_case which)
{
    pid_t pid;
    int   status;

    fflush(NULL);
    pid = fork();
    CHECK(pid >= 0);

    if (pid == 0) {
        switch (which) {
            case CASE_DEFAULTS_OFF:
                exit(run_server(0));
            case CASE_DEFAULTS_ON:
                exit(run_server(1));
            case CASE_EXTERNAL_PORTMAP:
                exit(run_external_portmap());
        } /* switch */
        exit(2);
    }

    CHECK(waitpid(pid, &status, 0) == pid);
    return status;
} /* run_child */

int
main(void)
{
    int status, failures = 0;

    status = run_child(CASE_DEFAULTS_ON);
    if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
        fprintf(stderr, "PASS: control: the default listeners accept\n");
    } else {
        fprintf(stderr, "FAIL: control: status 0x%x\n", status);
        failures++;
    }

    status = run_child(CASE_DEFAULTS_OFF);
    if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
        fprintf(stderr, "PASS: default_listeners off opens no NFS listener\n");
    } else {
        fprintf(stderr, "FAIL: default listeners off: status 0x%x\n", status);
        failures++;
    }

    status = run_child(CASE_EXTERNAL_PORTMAP);
    if (WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT) {
        fprintf(stderr, "PASS: external_portmap with the default listeners off aborts\n");
    } else {
        fprintf(stderr, "FAIL: external_portmap with the default listeners off: status 0x%x\n",
                status);
        failures++;
    }

    return failures ? 1 : 0;
} /* main */
