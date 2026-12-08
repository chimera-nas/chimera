#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense
"""
NFSv4.0 reclaim after a server restart must not require OPEN_CONFIRM.

RFC 7530 section 9.1.11: "The server MUST NOT require confirmation on a
reclaim-type open (i.e., one specifying claim type CLAIM_PREVIOUS ...)".
After a restart every open-owner is new to the server, and the server used to
answer the CLAIM_PREVIOUS reclaim with OPEN4_RESULT_CONFIRM.  The Linux client
reclaims with PUTFH, OPEN, GETATTR (no GETFH), so it then sent OPEN_CONFIRM
with an empty filehandle, got NFS4ERR_BADHANDLE and dropped its opens and
locks; another client could take the lock once grace ended.

  --phase before : client A confirms itself, creates and confirms an open of
                   reclaim.dat, takes a whole-file write lock, and walks away
                   (the wrapper then crashes the server under it).
  --phase after  : A re-registers with the same id and verifier and reclaims:
                     1. the CLAIM_PREVIOUS OPEN is NFS4_OK and its rflags do
                        not ask for OPEN_CONFIRM;
                     2. a reclaim LOCK on that open succeeds with no
                        OPEN_CONFIRM in between.
                   Then, once grace has closed, a second client B:
                     3. is refused A's lock (NFS4ERR_DENIED), so the reclaim
                        really holds it;
                     4. still gets OPEN4_RESULT_CONFIRM on its own first OPEN,
                        so confirmation was not switched off for normal opens.
                   Finally a CLAIM_PREVIOUS after grace is NFS4ERR_NO_GRACE,
                   so skipping OPEN_CONFIRM is only reachable through a real
                   reclaim.

Needs pynfs (nfs4.0 tree).  Driven by scripts/nfs4_v40_reclaim_test_wrapper.sh.
"""
import argparse
import json
import os
import sys
import time

_PYNFS = os.environ.get("PYNFS_DIR", "/opt/pynfs")
sys.path.insert(0, os.path.join(_PYNFS, "nfs4.0"))
sys.path.insert(1, os.path.join(_PYNFS, "nfs4.0", "lib"))

import nfs4lib                                          # noqa: E402
from nfs4lib import op4                                 # noqa: E402
from xdrdef.nfs4_const import *                         # noqa: E402
from xdrdef.nfs4_type import (                          # noqa: E402
    lock_owner4, locker4, open_to_lock_owner4)
import rpc.rpc as rpc                                   # noqa: E402

nfs4lib.SHOW_TRAFFIC = False

OWNER = b"v40reclaim-owner"
WHOLE = 0xffffffffffffffff


def name(status):
    return nfsstat4.get(status, str(status))


def fail(msg):
    print("FAIL: " + msg, flush=True)
    sys.stdout.flush()
    os._exit(1)


def client(args, who, ident=None):
    sec = rpc.SecAuthSys(0, b"v40reclaim", 0, 0, [])
    return nfs4lib.NFS4Client(ident or ("v40reclaim-%s" % who).encode(),
                              args.host, args.port,
                              homedir=[args.export.encode()], sec_list=[sec])


def before(args):
    a = client(args, "A")
    clientid, _ = a.init_connection()
    fh, stateid = a.create_confirm(OWNER, [args.export.encode(), b"reclaim.dat"],
                                   access=OPEN4_SHARE_ACCESS_BOTH,
                                   deny=OPEN4_SHARE_DENY_NONE, mode=UNCHECKED4)
    res = a.lock_file(OWNER, fh, stateid)
    if res.status != NFS4_OK:
        fail("boot 1: LOCK -> %s" % name(res.status))
    with open(args.state, "w") as f:
        json.dump({"id": a.id.decode(), "verifier": a.verifier.hex(),
                   "fh": fh.hex()}, f)
    print("ok: boot 1: clientid %#x holds an open and a write lock on reclaim.dat"
          % clientid, flush=True)


def after(args):
    with open(args.state) as f:
        st = json.load(f)
    fh = bytes.fromhex(st["fh"])

    # The client did not reboot: same id, same verifier, new clientid.
    a = client(args, "A", st["id"].encode())
    a.init_connection(verifier=bytes.fromhex(st["verifier"]))

    ops = [op4.putfh(fh),
           a.open(OWNER, b"", access=OPEN4_SHARE_ACCESS_BOTH,
                  deny=OPEN4_SHARE_DENY_NONE, claim_type=CLAIM_PREVIOUS,
                  deleg_type=OPEN_DELEGATE_NONE)]
    res = a.compound(ops)
    a.advance_seqid(OWNER, res)
    if res.status != NFS4_OK:
        fail("reclaim OPEN (CLAIM_PREVIOUS) -> %s" % name(res.status))
    resok = res.resarray[-1].switch.switch
    if resok.rflags & OPEN4_RESULT_CONFIRM:
        fail("reclaim OPEN (CLAIM_PREVIOUS) asked for OPEN_CONFIRM "
             "(rflags %#x); RFC 7530 9.1.11 forbids it" % resok.rflags)
    print("ok: reclaim OPEN is NFS4_OK and does not ask for OPEN_CONFIRM "
          "(rflags %#x)" % resok.rflags, flush=True)

    locker = locker4(TRUE, open_owner=open_to_lock_owner4(
        a.get_seqid(OWNER), resok.stateid, 0,
        lock_owner4(a.clientid, b"v40reclaim-lock")))
    res = a.compound([op4.putfh(fh), op4.lock(WRITE_LT, TRUE, 0, WHOLE, locker)])
    a.advance_seqid(OWNER, res)
    if res.status != NFS4_OK:
        fail("reclaim LOCK without OPEN_CONFIRM -> %s" % name(res.status))
    print("ok: reclaim LOCK is NFS4_OK with no OPEN_CONFIRM", flush=True)

    # A second client waits out grace (renewing A meanwhile, so A's lease
    # cannot lapse into courtesy and be reclaimed by B's conflict).
    b = client(args, "B")
    b.init_connection()
    path = [args.export.encode(), b"other.dat"]
    deadline = time.time() + 60
    while True:
        a.compound([op4.renew(a.clientid)])
        res = b.create_file(b"v40reclaim-owner-b", path,
                            access=OPEN4_SHARE_ACCESS_BOTH,
                            deny=OPEN4_SHARE_DENY_NONE, mode=UNCHECKED4)
        if res.status != NFS4ERR_GRACE:
            break
        if time.time() > deadline:
            fail("grace never closed")
        time.sleep(1)
    if res.status != NFS4_OK:
        fail("B's first OPEN -> %s" % name(res.status))
    rflags = res.resarray[-2].switch.switch.rflags
    if not rflags & OPEN4_RESULT_CONFIRM:
        fail("B's first OPEN of a new open-owner did not ask for OPEN_CONFIRM "
             "(rflags %#x)" % rflags)
    b.confirm(b"v40reclaim-owner-b", res)
    print("ok: a new open-owner's first OPEN still asks for OPEN_CONFIRM",
          flush=True)

    bfh, bstateid = b.open_confirm(b"v40reclaim-owner-b2",
                                   [args.export.encode(), b"reclaim.dat"],
                                   access=OPEN4_SHARE_ACCESS_BOTH,
                                   deny=OPEN4_SHARE_DENY_NONE)
    res = b.lock_file(b"v40reclaim-owner-b2", bfh, bstateid)
    if res.status != NFS4ERR_DENIED:
        fail("B's LOCK on the reclaimed range -> %s, expected NFS4ERR_DENIED"
             % name(res.status))
    print("ok: another client is refused the reclaimed lock (NFS4ERR_DENIED)",
          flush=True)

    # The confirmation shortcut is only reachable through a real reclaim: once
    # grace has closed, a CLAIM_PREVIOUS is refused before any state is made.
    res = a.compound([op4.putfh(fh),
                      a.open(b"v40reclaim-owner-late", b"",
                             access=OPEN4_SHARE_ACCESS_BOTH,
                             deny=OPEN4_SHARE_DENY_NONE,
                             claim_type=CLAIM_PREVIOUS,
                             deleg_type=OPEN_DELEGATE_NONE)])
    if res.status != NFS4ERR_NO_GRACE:
        fail("CLAIM_PREVIOUS after grace -> %s, expected NFS4ERR_NO_GRACE"
             % name(res.status))
    print("ok: a CLAIM_PREVIOUS after grace is refused (NFS4ERR_NO_GRACE)",
          flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=2049)
    ap.add_argument("--export", default="share")
    ap.add_argument("--phase", choices=["before", "after"], required=True)
    ap.add_argument("--state", required=True)
    args = ap.parse_args()
    (before if args.phase == "before" else after)(args)
    sys.stdout.flush()
    # Leave without tearing anything down: pynfs's callback threads would
    # otherwise keep the interpreter alive, and boot 1 must abandon A.
    os._exit(0)


if __name__ == "__main__":
    main()
