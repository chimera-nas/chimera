# SPDX-FileCopyrightText: 2026-2027 Chimera-NAS Project Contributors
# SPDX-License-Identifier: LGPL-2.1-only
"""connection_placement decides which worker each NFS connection lands on.

One daemon with several workers, and several connections from one client
address, opened one at a time.  GET /api/v1/connections gives each one's
worker_id.  Under client_balanced (the default) they land on distinct workers,
and a connection made after one is dropped takes the freed worker.  Under
round_robin, selected by the NFS override of a server-wide client_balanced, the
reconnection takes the next worker in turn instead.
"""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

HOST = "127.0.0.1"
WORKERS = 4


def unused_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind((HOST, 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def run(daemon, server_policy, nfs_policy, expected):
    rest_port, nfs_port = unused_ports(2)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def workers_by_port():
        url = f"http://{HOST}:{rest_port}/api/v1/connections"
        with opener.open(url, timeout=10) as response:
            body = json.load(response)
        assert body["complete"] and not body["truncated"], body
        return {c["remote"]["port"]: c["worker_id"] for c in body["connections"]}

    def wait_for(predicate, what):
        deadline = time.monotonic() + 10
        while True:
            listed = workers_by_port()
            if predicate(listed):
                return listed
            assert time.monotonic() < deadline, f"{what}: {listed}"
            time.sleep(0.05)

    with tempfile.TemporaryDirectory(prefix="chimera-daemon-placement-") as scratch:
        root = Path(scratch)
        nfs = {
            "enabled": True, "port": nfs_port, "data_server": True,
            "versions": {"3": {"enabled": False, "external_portmap": True}},
        }
        server = {
            "threads": WORKERS,
            "protocols": {"nfs": nfs, "smb": {"enabled": False}, "s3": {"enabled": False}},
            "rest_http_port": rest_port, "rest_auth_enabled": False,
            "metrics_port": 0, "state_dir": root.as_posix(),
        }
        if server_policy:
            server["connection_placement"] = server_policy
        if nfs_policy:
            nfs["connection_placement"] = nfs_policy
        config = {
            "common": {"huge_pages": False, "sync_delegation_threads": 1},
            "server": server,
            "filesystems": {"fs0": {"module": "memfs"}},
            "mounts": {"data": {"module": "memfs", "path": "fs0"}},
            "exports": {"/e": {"path": "/data"}},
        }
        config_path = root / "config.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        log_path = root / "daemon.log"
        sockets = []

        def connect():
            """One connection, returned once a worker has accepted it."""
            sock = socket.create_connection((HOST, nfs_port), timeout=10)
            sockets.append(sock)
            port = sock.getsockname()[1]
            listed = wait_for(lambda seen: port in seen, f"port {port} never listed")
            return sock, port, listed[port]

        with log_path.open("w+b") as log:
            env = dict(os.environ)
            # NFSv4 is offered only with a client ID namespace.
            env.update({"CHIMERA_NODE_ID": "1", "CHIMERA_INSTANCE": "0",
                        "CHIMERA_GENERATION": str(int(time.time() * 1000) % 1048575 + 1)})
            proc = subprocess.Popen([daemon, "-c", str(config_path)], stdout=log, stderr=log,
                                    env=env)
            try:
                deadline = time.monotonic() + 60
                while b"Server is ready." not in log_path.read_bytes():
                    if proc.poll() is not None:
                        raise RuntimeError(f"daemon exited during startup: {proc.returncode}")
                    if time.monotonic() >= deadline:
                        raise RuntimeError("daemon did not become ready")
                    time.sleep(0.1)

                connections = [connect() for _ in range(WORKERS)]
                workers = [worker for _, _, worker in connections]
                assert len(set(workers)) == WORKERS, f"{expected}: workers {workers}"

                # Drop the third, and wait for the server to drop it too.
                sock, port, freed = connections[2]
                sock.close()
                wait_for(lambda seen: port not in seen, f"port {port} still listed")

                _, _, again = connect()
                # round_robin has come full circle, to the first one's worker.
                wanted = freed if expected == "client_balanced" else workers[0]
                assert again == wanted, f"{expected}: {workers}, freed {freed}, then {again}"

                for sock in sockets:
                    sock.close()
                proc.send_signal(signal.SIGTERM)
                assert proc.wait(timeout=30) == 0, "daemon shutdown failed"
                assert f"NFS connection placement: {expected}".encode() in log_path.read_bytes()
                print(f"PASS {expected}: {workers}, freed {freed}, then {again}")
            finally:
                for sock in sockets:
                    sock.close()
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
                log.seek(0)
                print(log.read().decode("utf-8", errors="replace"))


def main(daemon):
    run(daemon, None, None, "client_balanced")
    run(daemon, "client_balanced", "round_robin", "round_robin")


main(sys.argv[1])
