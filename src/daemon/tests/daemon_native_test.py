# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
# SPDX-License-Identifier: LGPL-2.1-only
"""Exercise the real daemon's startup, certificate creation and orderly shutdown."""
import json
import os
from pathlib import Path
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request


def _clientid_test_env():
    """A stand-in supervisor grant for the daemon under test: NFSv4 is offered
    only with a client ID namespace (scripts/chimera_clientid_test_env.sh is
    the shell counterpart).  Generation comes from the millisecond clock."""
    import time
    return {"CHIMERA_NODE_ID": "1", "CHIMERA_INSTANCE": "0",
            "CHIMERA_GENERATION": str(int(time.time() * 1000) % 1048575 + 1)}


def ports(count):
    listeners = [socket.socket() for _ in range(count)]
    try:
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in listeners]
    finally:
        for listener in listeners:
            listener.close()


with tempfile.TemporaryDirectory(prefix="chimera-daemon-") as scratch:
    root = Path(scratch)
    http_port, https_port, metrics_port = ports(3)
    config = {
        "common": {"huge_pages": False, "sync_delegation_threads": 2,
                   "tls_verify_peer": False},
        "server": {
            "threads": 2,
            "protocols": {"nfs": {"enabled": False}, "smb": {"enabled": False},
                          "s3": {"enabled": False}},
            "state_dir": root.as_posix(),
            "rest_http_port": http_port, "rest_https_port": https_port,
            "metrics_port": metrics_port, "rest_auth_enabled": False,
        },
    }
    config_path = root / "config.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    env = os.environ.copy()
    env.update(_clientid_test_env())
    env.update(TEMP=scratch, TMP=scratch)
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with (root / "daemon.log").open("w+b") as log:
        proc = subprocess.Popen(
            [sys.argv[1], "-c", str(config_path)], stdout=log, stderr=log,
            env=env, creationflags=flags,
        )
        try:
            deadline = time.monotonic() + 60

            def open_when_ready(client, url):
                """Wait for one listener; HTTP can accept before HTTPS starts."""
                while True:
                    if proc.poll() is not None:
                        raise RuntimeError(
                            f"daemon exited during startup: {proc.returncode}"
                        )
                    try:
                        return client.open(url, timeout=2)
                    except (OSError, urllib.error.URLError):
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(0.1)

            with open_when_ready(
                opener, f"http://127.0.0.1:{http_port}/api/v1/exports"
            ) as response:
                assert response.status == 200
                json.load(response)
            with open_when_ready(
                opener, f"http://127.0.0.1:{metrics_port}/metrics"
            ) as response:
                assert response.status == 200
                response.read()
            # Exercise HTTPS itself; the default identity is intentionally self-signed.
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            tls.check_hostname = False
            tls.verify_mode = ssl.CERT_NONE
            https = urllib.request.build_opener(
                urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=tls)
            )
            with open_when_ready(
                https, f"https://127.0.0.1:{https_port}/api/v1/exports"
            ) as response:
                assert response.status == 200
                json.load(response)
            if os.name == "nt":
                # The native libevpl identity never exports its private key to PEM.
                assert not list(root.glob("chimera-rest-*"))
            else:
                for suffix in ("crt", "key"):
                    assert Path(f"/tmp/chimera-rest-{proc.pid}.{suffix}").stat().st_size > 0
            proc.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
            assert proc.wait(timeout=30) == 0, "daemon shutdown failed"
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            log.seek(0)
            print(log.read().decode("utf-8", errors="replace"))
            # Unix uses /tmp; Windows uses the per-test TEMP directory above.
            if os.name != "nt":
                for suffix in ("crt", "key"):
                    Path(f"/tmp/chimera-rest-{proc.pid}.{suffix}").unlink(missing_ok=True)
