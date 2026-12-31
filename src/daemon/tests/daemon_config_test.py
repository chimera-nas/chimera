# SPDX-FileCopyrightText: 2025-2026 Chimera-NAS Project Contributors
# SPDX-License-Identifier: LGPL-2.1-only
"""Validate daemon export configuration and its REST representation on every host."""
import json
import os
from pathlib import Path
import signal
import socket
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


def unused_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def deep_merge(base, extra):
    """Merge extra into base in place: a dict merges into a dict key by key,
    any other value replaces what base holds."""
    for key, value in extra.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            deep_merge(base[key], value)
        else:
            base[key] = value
    return base


# Logged once at startup when no protocol is enabled.
NO_PROTOCOL = "No protocol is enabled: set server.protocols.<nfs|smb|s3|fuse>.enabled to serve"


def protocol(name, settings):
    """A fragment that sets settings in server.protocols.<name>."""
    return {"server": {"protocols": {name: settings}}}


def main():
    daemon = sys.argv[1]
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    http_port, nfs_port, smb_port = unused_ports(3)

    with tempfile.TemporaryDirectory(prefix="chimera-config-") as scratch:
        root = Path(scratch)
        state = root / "state"
        state.mkdir()
        env = os.environ.copy()
        env.update(_clientid_test_env())
        env.update(TEMP=scratch, TMP=scratch)
        config_path = root / "config.json"

        def write_config(exports, extra=None, sections=None, edit=None):
            config = {
                "common": {"huge_pages": False, "sync_delegation_threads": 2},
                "server": {
                    "threads": 2,
                    "protocols": {
                        "nfs": {
                            "enabled": True, "port": nfs_port, "data_server": True,
                            "versions": {"3": {"external_portmap": True}},
                        },
                    },
                    "rest_http_port": http_port, "rest_auth_enabled": False,
                    "metrics_port": 0, "state_dir": state.as_posix(),
                },
                "filesystems": {"fs0": {"module": "memfs"}},
                "mounts": {"data": {"module": "memfs", "path": "fs0"}},
                "exports": exports,
            }
            # A case's fragment, merged into the whole document.
            deep_merge(config, extra or {})
            # Whole top-level sections (filesystems, mounts) replaced by a case.
            config.update(sections or {})
            text = json.dumps(config)
            # A case may edit the text, to write what json.dumps cannot (a
            # key given twice).
            if edit:
                edited = edit(text)
                assert edited != text, "the edit did not apply"
                text = edited
            config_path.write_text(text, encoding="utf-8")

        def remove_certificates(pid):
            # On Windows TEMP points inside the test's temporary directory.
            if os.name != "nt":
                for suffix in ("crt", "key"):
                    Path(f"/tmp/chimera-rest-{pid}.{suffix}").unlink(missing_ok=True)

        def wait_for_rest(proc):
            """Poll GET /api/v1/exports until it answers 200; return the body."""
            deadline = time.monotonic() + 60
            while True:
                if proc.poll() is not None:
                    raise RuntimeError(f"daemon exited during startup: {proc.returncode}")
                try:
                    with opener.open(
                        f"http://127.0.0.1:{http_port}/api/v1/exports", timeout=2
                    ) as response:
                        assert response.status == 200, response.status
                        return json.load(response)
                except (OSError, urllib.error.URLError):
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.1)

        def shutdown(proc):
            proc.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
            assert proc.wait(timeout=30) == 0, "daemon shutdown failed"
            print("PASS: orderly daemon shutdown", flush=True)

        # Preserve every malformed-config case from the original shell test.
        # The old squash spellings and the old "options" key are refused, not
        # ignored: ignoring them would serve the export unsquashed or
        # read-write.
        bad_exports = [
            ("legacy options", {"path": "/data", "options": "ro"},
             "config: exports./e.options: unknown parameter"),
            ("invalid access", {"path": "/data", "access": "readonly"}, None),
            ("invalid squash", {"path": "/data", "squash": "rootsquash"},
             "Invalid export '/e' squash value"),
            ("squash synonym", {"path": "/data", "squash": "root_squash"},
             "Invalid export '/e' squash value"),
            ("root_squash key", {"path": "/data", "root_squash": True},
             "config: exports./e.root_squash: unknown parameter"),
            ("all_squash key", {"path": "/data", "all_squash": True},
             "config: exports./e.all_squash: unknown parameter"),
            ("no_root_squash key", {"path": "/data", "no_root_squash": True},
             "config: exports./e.no_root_squash: unknown parameter"),
            ("unknown export key", {"path": "/data", "acess": "ro"},
             "config: exports./e.acess: unknown parameter"),
            ("export_id zero", {"path": "/data", "export_id": 0}, None),
            ("export_id overflow", {"path": "/data", "export_id": 65536}, None),
            ("non-integer export_id", {"path": "/data", "export_id": "abc"}, None),
            ("unknown sec flavor", {"path": "/data", "sec": ["krb5x"]}, None),
            ("non-array sec", {"path": "/data", "sec": "krb5"}, None),
            ("non-string sec entry", {"path": "/data", "sec": [5]}, None),
            ("missing path", {}, None),
            ("negative anonuid", {"path": "/data", "anonuid": -1}, None),
            # A bad acceptor is fatal: skipping it would open the export to
            # every acceptor.
            ("non-string acceptor", {"path": "/data", "acceptor": 5},
             "Export '/e': \"acceptor\" must be a string shorter than 256 bytes"),
            ("256-byte acceptor", {"path": "/data", "acceptor": "a" * 256},
             "Export '/e': \"acceptor\" must be a string shorter than 256 bytes"),
            ("acceptor with sec sys",
             {"path": "/data", "sec": ["sys", "krb5"],
              "acceptor": "nfs/a.example@EXAMPLE.COM"},
             "Export '/e': \"acceptor\" cannot be combined with the \"sec\" "
             "flavor sys"),
        ]
        # Each case: name, exports, a fragment merged into the document,
        # replaced top-level sections, and the error line (or lines) the
        # rejection must log (None for the export cases that only check the
        # exit status).
        cases = [(name, {"/e": export}, None, None, expect)
                 for name, export, expect in bad_exports]
        multichannel = "config: server.protocols.smb.multichannel: "
        cases.extend([
            ("duplicate export_id", {
                "/e1": {"path": "/data", "export_id": 7},
                "/e2": {"path": "/data", "export_id": 7},
            }, None, None, None),
            ("max_exports zero", {"/e": {"path": "/data"}},
             protocol("nfs", {"max_exports": 0}), None,
             "config: server.protocols.nfs.max_exports: expected an integer 1..65535"),
            # The mount names a memfs filesystem that was never declared, so
            # it fails; serving /e over the missing root must not be the
            # fallback.
            ("failed mount", {"/e": {"path": "/data"}}, None,
             {"mounts": {"data": {"module": "memfs", "path": "fs_missing"}}},
             "Failed to mount memfs://fs_missing to /data"),
            # Rejected before the mount is attempted, which would otherwise
            # dereference the missing string.
            ("mount without module", {"/e": {"path": "/data"}}, None,
             {"mounts": {"data": {"path": "fs0"}}},
             "Mount data missing module"),
            ("mount without path", {"/e": {"path": "/data"}}, None,
             {"mounts": {"data": {"module": "memfs"}}},
             "Mount data missing path"),
            # A filesystem that cannot be created is fatal, and the exit must
            # be a clean 1: plain exit() here runs libevpl's atexit cleanup
            # under live service threads and aborts (134).
            ("mkfs unknown module", {"/e": {"path": "/data"}}, None,
             {"filesystems": {"fs0": {"module": "memfs"}, "bad": {"module": "memf"}}},
             "Failed to create filesystem bad in module memf"),
            # nfs is registered on every platform and holds no named
            # filesystems (linux, the obvious choice, exists only on Linux).
            ("mkfs unsupported by module", {"/e": {"path": "/data"}}, None,
             {"filesystems": {"fs0": {"module": "memfs"}, "bad": {"module": "nfs"}}},
             "Failed to create filesystem bad in module nfs"),
            # Malformed even though no mount names it, so it is not caught
            # later as a failed mount.
            ("filesystem without module", {"/e": {"path": "/data"}}, None,
             {"filesystems": {"fs0": {"module": "memfs"}, "orphan": {}}},
             "Filesystem orphan missing module"),
            # multichannel must be an array of interface objects. An object
            # here used to be ignored silently, so multichannel was never
            # advertised and nothing said why.
            ("multichannel object", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": {"address": "127.0.0.1", "speed": 10}}),
             None, multichannel + "must be an array of interface objects"),
            ("multichannel non-object entry", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": ["127.0.0.1"]}), None,
             multichannel + "interface 0 is not an object"),
            # The daemon keeps the interfaces in a fixed 16-entry array.
            ("multichannel too many interfaces", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [{"address": "127.0.0.1", "speed": 10}] * 17}),
             None, multichannel + "at most 16 interfaces are supported"),
            # rss and rdma are booleans; a string would silently read as false.
            ("multichannel string rss", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [
                 {"address": "127.0.0.1", "speed": 10, "rss": "true"}]}),
             None, multichannel + "rss and rdma on interface 0 must be booleans"),
            ("multichannel integer rdma", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [
                 {"address": "127.0.0.1", "speed": 10, "rdma": 1}]}),
             None, multichannel + "rss and rdma on interface 0 must be booleans"),
            # speed is an integer in Gbps, 1..1000000. The upper bound is a
            # sanity cap rather than an overflow limit: 10 GbE typed in bps
            # (10^10) is out of range even though 10^10 * 10^9 still fits
            # the 64-bit LinkSpeed.
            ("multichannel speed in bps", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [
                 {"address": "127.0.0.1", "speed": 10000000000}]}),
             None, multichannel + "speed on interface 0 must be an integer in Gbps"),
            ("multichannel missing speed", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [{"address": "127.0.0.1"}]}),
             None, multichannel + "speed on interface 0 must be an integer in Gbps"),
        ])
        # Each side of the speed range and each non-integer form.
        for label, speed in [("zero", 0), ("above cap", 1000001), ("negative", -1),
                             ("real", 10.0), ("string", "10")]:
            cases.append((f"multichannel speed {label}", {"/e": {"path": "/data"}},
                          protocol("smb", {"multichannel": [
                              {"address": "127.0.0.1", "speed": speed}]}),
                          None, multichannel + "speed on interface 0 must be an integer in Gbps"))
        cases.extend([
            ("multichannel missing address", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [{"speed": 10}]}),
             None, multichannel + "address on interface 0 must be a string"),
            ("multichannel integer address", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [{"address": 5, "speed": 10}]}),
             None, multichannel + "address on interface 0 must be a string"),
        ])
        # encryption is a security setting: a typo must stop the daemon
        # rather than leave encryption off.  Only the four mode names are
        # accepted: a boolean, an integer and the synonyms "on" and
        # "disabled" are refused, not read as a mode.
        for label, value in [("unknown string", "requried"), ("integer 3", 3),
                             ("integer 4", 4),
                             ("integer -1", -1), ("real", 1.0),
                             ("object", {"mode": "required"}),
                             ("boolean", True), ("integer 1", 1), ("integer 0", 0),
                             ("on", "on"), ("disabled", "disabled")]:
            cases.append((f"encryption {label}", {"/e": {"path": "/data"}},
                          protocol("smb", {"encryption": value}), None,
                          "config: server.protocols.smb.encryption: invalid value"))
        # The same for the cipher list: a misspelt cipher must not quietly
        # drop out of it, and a list that leaves encryption on with no cipher
        # to encrypt with is a contradiction, not a configuration.
        ciphers = "config: server.protocols.smb.encryption_ciphers: "
        for label, value, expect in [
                ("unknown name", ["AES-128-GMC"], ciphers + "invalid entry"),
                ("non-string entry", [5], ciphers + "invalid entry"),
                ("string", "AES-128-GCM", ciphers + "expected an array of cipher names"),
                ("empty", [], ciphers + "allows no cipher")]:
            cases.append((f"encryption_ciphers {label}", {"/e": {"path": "/data"}},
                          protocol("smb", {"encryption": "required",
                                           "encryption_ciphers": value}),
                          None, expect))
        # With encryption off, a share marked encrypt_data still needs a
        # cipher: an empty list would leave it unreachable.
        cases.append(("encryption_ciphers empty, off, encrypt_data share",
                      {"/e": {"path": "/data"}},
                      protocol("smb", {"enabled": True, "encryption": "off",
                                       "encryption_ciphers": []}),
                      {"shares": {"enc": {"path": "/data", "encrypt_data": True}}},
                      ciphers + "allows no cipher"))
        # The other keys that refuse to start on a bad value.
        cases.extend([
            ("min_dialect 4.0", {"/e": {"path": "/data"}},
             protocol("smb", {"min_dialect": "4.0"}), None,
             "config: server.protocols.smb.min_dialect: invalid value"),
            ("versions.3.enabled string", {"/e": {"path": "/data"}},
             protocol("nfs", {"versions": {"3": {"enabled": "false"}}}), None,
             "config: server.protocols.nfs.versions.3.enabled: expected a boolean"),
            ("clientid_allocator string", {"/e": {"path": "/data"}},
             protocol("nfs", {"versions": {"4": {"clientid_allocator": "test"}}}), None,
             "config: server.protocols.nfs.versions.4.clientid_allocator: "
             "expected a JSON object"),
            # The walk goes on past a key that refuses to start, so one run
            # reports every problem in the file before the daemon exits.  The
            # mistyped fuse key comes after smb in the file, so it is walked
            # after the fatal one.
            ("fatal and logged-only both logged", {"/e": {"path": "/data"}},
             deep_merge(protocol("smb", {"encryption": "bogus"}),
                        protocol("fuse", {"io_uring": "yes"})), None,
             ("config: server.protocols.smb.encryption: invalid value",
              "config: server.protocols.fuse.io_uring: expected a boolean, got a string")),
            # An unknown key anywhere under server.protocols refuses to start:
            # a misspelt key would otherwise leave its setting at the default,
            # here encryption off.
            ("unknown key under protocols", {"/e": {"path": "/data"}},
             protocol("smb", {"encrytpion": "required"}), None,
             "config: server.protocols.smb.encrytpion: unknown parameter"),
            ("unknown protocol block", {"/e": {"path": "/data"}},
             protocol("nsf", {"enabled": True}), None,
             "config: server.protocols.nsf: unknown parameter"),
            ("unknown key in a multichannel interface", {"/e": {"path": "/data"}},
             protocol("smb", {"multichannel": [
                 {"address": "127.0.0.1", "speed": 10, "rmda": True}]}), None,
             "config: server.protocols.smb.multichannel.0.rmda: unknown parameter"),
            # An old-form file that declares exports: its flat keys are
            # unknown parameters, NFS stays off, and the exports refuse to
            # start rather than go unserved.
            ("old form with exports", {"/e": {"path": "/data"}}, None,
             {"server": {
                 "threads": 2, "nfs_enabled": True, "nfs_port": nfs_port,
                 "rest_http_port": http_port, "rest_auth_enabled": False,
                 "metrics_port": 0, "state_dir": state.as_posix(),
             }},
             ("config: server.nfs_enabled: unknown parameter",
              "Config declares NFS exports but server.protocols.nfs.enabled is false")),
            # The export keys are checked with the server section, before a
            # fatal problem in either stops the daemon.
            ("fatal server value and unknown export key both logged",
             {"/e": {"path": "/data", "acess": "ro"}},
             protocol("smb", {"encryption": "bogus"}), None,
             ("config: server.protocols.smb.encryption: invalid value",
              "config: exports./e.acess: unknown parameter")),
        ])
        # The anonymous-access keys close something, so a value that is not a
        # boolean must stop the daemon rather than leave anonymous logons
        # admitted.
        for label, value, got in [("string", "false", "a string"), ("integer", 0, "an integer"),
                                  ("object", {}, "an object")]:
            cases.append((f"allow_anonymous_access {label}", {"/e": {"path": "/data"}},
                          protocol("smb", {"enabled": True, "allow_anonymous_access": value}),
                          None,
                          "config: server.protocols.smb.allow_anonymous_access: "
                          f"expected a boolean, got {got}"))
        for label, value in [("string", "true"), ("integer", 1)]:
            cases.append((f"share anonymous_access {label}", {"/e": {"path": "/data"}},
                          protocol("smb", {"enabled": True}),
                          {"shares": {"guest": {"path": "/data", "anonymous_access": value}}},
                          "Share guest: \"anonymous_access\" must be a boolean"))
        # default_listeners is a security setting: anything but a boolean stops
        # the daemon.  Off, external_portmap (on in this base config) has no
        # ports to register, which is a configuration error.
        cases.extend([
            ("default_listeners string", {"/e": {"path": "/data"}},
             protocol("nfs", {"default_listeners": "false"}), None,
             "config: server.protocols.nfs.default_listeners: expected a boolean"),
            ("external_portmap without the default listeners", {"/e": {"path": "/data"}},
             protocol("nfs", {"default_listeners": False}), None,
             "config: server.protocols.nfs.versions.3.external_portmap: needs the "
             "default listeners"),
            # principal_map_only is one too: a mistyped value would leave
            # name lookup in place.
            ("principal_map_only string", {"/e": {"path": "/data"}},
             protocol("nfs", {"auth": {"principal_map_only": "true"}}), None,
             "config: server.protocols.nfs.auth.principal_map_only: expected a boolean"),
        ])
        # A key given twice in one object is ambiguous: jansson would keep the
        # last value silently.  Each case would start (or fail differently)
        # if only that last value were read, so the error line shows the
        # duplicate itself is refused.
        duplicate = "a key is given twice in one object"
        cases.extend([
            ("duplicate top-level key", {"/e": {"path": "/data"}}, {}, None,
             duplicate, lambda text: text[:-1] + ', "exports": {}}'),
            ("duplicate default_listeners", {"/e": {"path": "/data"}},
             protocol("nfs", {"default_listeners": True}), None, duplicate,
             lambda text: text.replace('"default_listeners": true',
                                       '"default_listeners": false, '
                                       '"default_listeners": true')),
        ])
        for name, exports, extra, sections, expect, *edit in cases:
            write_config(exports, extra, sections, edit[0] if edit else None)
            with subprocess.Popen(
                [daemon, "-c", str(config_path)], stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, env=env, creationflags=flags,
            ) as proc:
                try:
                    try:
                        output, _ = proc.communicate(timeout=30)
                    except subprocess.TimeoutExpired as exc:
                        raise AssertionError(
                            f"{name}: expected configuration rejection (exit 1), "
                            f"but the daemon was still running after 30s"
                        ) from exc
                    text = output.decode(errors="replace")
                    if proc.returncode != 1:
                        raise AssertionError(
                            f"{name}: expected configuration rejection (exit 1), "
                            f"got {proc.returncode}\n{text}"
                        )
                    # A sanitizer report also exits 1 in Debug builds, so the
                    # status alone does not show the config was rejected.
                    if "Sanitizer" in text:
                        raise AssertionError(f"{name}: sanitizer report\n{text}")
                    for line in (() if expect is None else
                                 (expect,) if isinstance(expect, str) else expect):
                        # "!line": the line must not be logged.
                        if line.startswith("!"):
                            if line[1:] in text:
                                raise AssertionError(
                                    f"{name}: logged {line[1:]!r}\n{text}"
                                )
                        elif line not in text:
                            raise AssertionError(
                                f"{name}: rejected without logging {line!r}\n{text}"
                            )
                    print(f"PASS: {name} rejected", flush=True)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.communicate()
                    remove_certificates(proc.pid)

        # A full multichannel list at every accepted boundary must start: 16
        # interfaces, speeds 1 and 1000000, rss both ways and one IPv6
        # address. SMB stays disabled and rdma false, so nothing listens on
        # these addresses; only the parse is exercised.
        smb_nics = [
            {"address": f"192.0.2.{n + 1}", "speed": 10, "rss": n % 2 == 0, "rdma": False}
            for n in range(16)
        ]
        smb_nics[0]["speed"] = 1
        smb_nics[1]["speed"] = 1000000
        smb_nics[15]["address"] = "2001:db8::1"

        # Lexical ordering must not let an automatic ID steal the pinned ID.
        # encryption "available" rides along: the startup line naming the
        # mode shows it was read as available.
        # So does an encryption_ciphers list without AES-128-CCM, names in
        # either case: the startup notice that SMB 3.0 and 3.0.2 cannot
        # encrypt shows the list was read.
        # So do problems that are logged without stopping the daemon: a
        # string or an integer where the row wants another type, and an
        # unknown key outside server.protocols, here a delegation key under
        # server rather than common.
        logged = [
            "config: server.protocols.nfs.versions.4.lease_time: "
            "expected an integer, got a string",
            "config: server.protocols.smb.compression: expected a boolean, got an integer",
            "config: server.sync_delegation_threads: unknown parameter",
        ]
        write_config({
            "/a_auto": {"path": "/data", "squash": "root"},
            "/b_pinned": {"path": "/data", "export_id": 1, "sec": ["krb5"],
                          "acceptor": "nfs/a.example@EXAMPLE.COM"},
            "/c_longest": {"path": "/data", "acceptor": "a" * 255},
        }, {"server": {
            "sync_delegation_threads": 2,
            "protocols": {
                "nfs": {"versions": {"4": {"lease_time": "90"}}},
                "smb": {"multichannel": smb_nics, "encryption": "available",
                        "encryption_ciphers": ["AES-256-GCM", "aes-256-ccm"],
                        "compression": 1},
            },
        }})
        with (root / "daemon.log").open("w+b") as log:
            proc = subprocess.Popen(
                [daemon, "-c", str(config_path)], stdout=log, stderr=log,
                env=env, creationflags=flags,
            )
            try:
                body = wait_for_rest(proc)
                exports = {export["name"]: export for export in body}
                assert exports["/b_pinned"]["export_id"] == 1, body
                assert exports["/a_auto"]["export_id"] == 2, body
                assert exports["/a_auto"]["squash"] == "root", body
                assert exports["/b_pinned"]["sec"] == ["krb5"], body
                assert exports["/b_pinned"]["acceptor"] == \
                    "nfs/a.example@EXAMPLE.COM", body
                assert "acceptor" not in exports["/a_auto"], body
                assert exports["/c_longest"]["acceptor"] == "a" * 255, body
                assert exports["/c_longest"]["sec"] == \
                    ["krb5", "krb5i", "krb5p"], body
                with opener.open(
                    f"http://127.0.0.1:{http_port}/api/v1/config", timeout=5
                ) as response:
                    config = json.load(response)
                assert config["exports"]["/b_pinned"]["sec"] == ["krb5"], config
                assert config["exports"]["/b_pinned"]["acceptor"] == \
                    "nfs/a.example@EXAMPLE.COM", config
                print("PASS: export IDs, squash, sec and acceptor round-trip",
                      flush=True)
                shutdown(proc)
                # Only the 1000000 Gbps interface reads like a Mbps-era value.
                log.seek(0)
                text = log.read().decode("utf-8", errors="replace")
                assert text.count("is above any current link rate") == 1, text
                assert "interface 1 speed 1000000 Gbps" in text, text
                print("PASS: multichannel boundaries accepted", flush=True)
                assert "config: server.protocols.smb.encryption:" not in text, text
                assert "SMB encryption: available" in text, text
                print("PASS: encryption \"available\" accepted", flush=True)
                assert "config: server.protocols.smb.encryption_ciphers:" not in text, text
                assert "SMB 3.0 and 3.0.2 clients cannot encrypt" in text, text
                print("PASS: encryption_ciphers accepted", flush=True)
                for line in logged:
                    assert line in text, f"{line!r} not logged\n{text}"
                assert NO_PROTOCOL not in text, text
                print("PASS: logged problems do not stop startup", flush=True)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
                log.seek(0)
                print(log.read().decode("utf-8", errors="replace"))
                remove_certificates(proc.pid)

        # A configuration in the old flat form that declares no shares,
        # exports, buckets or FUSE mounts starts, reports each flat key it no
        # longer reads, and serves no protocol: NFS is opt-in, and its switch
        # now lives in server.protocols.nfs.  (One that declares exports
        # refuses to start; see "old form with exports".)  The port is also
        # set in the new place, so any NFS listener would land on the probed
        # port: the refused connect then shows the old switch is not
        # honoured.
        config_path.write_text(json.dumps({
            "common": {"huge_pages": False},
            "server": {
                "threads": 2, "nfs_enabled": True, "nfs_port": nfs_port,
                "protocols": {"nfs": {"port": nfs_port}},
                "rest_http_port": http_port, "rest_auth_enabled": False,
                "metrics_port": 0, "state_dir": state.as_posix(),
            },
        }), encoding="utf-8")
        with (root / "old-form.log").open("w+b") as log:
            proc = subprocess.Popen(
                [daemon, "-c", str(config_path)], stdout=log, stderr=log,
                env=env, creationflags=flags,
            )
            try:
                wait_for_rest(proc)
                try:
                    socket.create_connection(("127.0.0.1", nfs_port), timeout=5).close()
                except ConnectionRefusedError:
                    pass
                else:
                    raise AssertionError(f"old-form config serves NFS on {nfs_port}")
                shutdown(proc)
                log.seek(0)
                text = log.read().decode("utf-8", errors="replace")
                for key in ("nfs_enabled", "nfs_port"):
                    line = f"config: server.{key}: unknown parameter"
                    assert line in text, f"{line!r} not logged\n{text}"
                # Serving nothing is said once, in so many words.
                assert text.count(NO_PROTOCOL) == 1, f"{NO_PROTOCOL!r} not logged once\n{text}"
                print("PASS: old form starts and serves nothing", flush=True)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
                log.seek(0)
                print(log.read().decode("utf-8", errors="replace"))
                remove_certificates(proc.pid)

        # Both anonymous-access keys are read from JSON.  SMB runs only on a
        # server that is not a pNFS data server, so this is a run of its own:
        # the server setting off is logged at startup, and each share's value
        # is reported back by the shares API and the config dump.
        write_config({"/e": {"path": "/data"}},
                     deep_merge(protocol("nfs", {"data_server": False}),
                                protocol("smb", {"enabled": True, "port": smb_port,
                                                 "allow_anonymous_access": False})),
                     {"shares": {"guest": {"path": "/data", "anonymous_access": True},
                                 "members": {"path": "/data", "anonymous_access": False},
                                 "plain": {"path": "/data"}}})
        with (root / "daemon-smb.log").open("w+b") as log:
            proc = subprocess.Popen(
                [daemon, "-c", str(config_path)], stdout=log, stderr=log,
                env=env, creationflags=flags,
            )
            try:
                deadline = time.monotonic() + 60
                while True:
                    if proc.poll() is not None:
                        raise RuntimeError(f"SMB config exited: {proc.returncode}")
                    try:
                        with opener.open(
                            f"http://127.0.0.1:{http_port}/api/v1/shares", timeout=2
                        ) as response:
                            shares = {share["name"]: share for share in json.load(response)}
                        break
                    except (OSError, urllib.error.URLError):
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(0.1)
                assert shares["guest"]["anonymous_access"] is True, shares
                assert shares["members"]["anonymous_access"] is False, shares
                assert shares["plain"]["anonymous_access"] is False, shares
                with opener.open(
                    f"http://127.0.0.1:{http_port}/api/v1/shares/guest", timeout=5
                ) as response:
                    assert json.load(response)["anonymous_access"] is True
                with opener.open(
                    f"http://127.0.0.1:{http_port}/api/v1/config", timeout=5
                ) as response:
                    config = json.load(response)
                assert config["shares"]["guest"]["anonymous_access"] is True, config
                assert config["shares"]["plain"]["anonymous_access"] is False, config
                print("PASS: share anonymous_access read and reported", flush=True)
                proc.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
                assert proc.wait(timeout=30) == 0, "daemon shutdown failed"
                log.seek(0)
                text = log.read().decode("utf-8", errors="replace")
                assert "SMB anonymous access: off" in text, text
                print("PASS: allow_anonymous_access false read and logged", flush=True)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
                log.seek(0)
                print(log.read().decode("utf-8", errors="replace"))
                remove_certificates(proc.pid)


if __name__ == "__main__":
    main()
