#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
#
# SPDX-License-Identifier: Unlicense
"""
NFSv4.1 client for the reply-persist restart test.

Two phases, run against two boots of one daemon over one persistent store:

  send        EXCHANGE_ID, CREATE_SESSION asking for CREATE_SESSION4_FLAG_PERSIST
              (asserted granted), RECLAIM_COMPLETE, then one SEQUENCE with
              sa_cachethis set carrying a non-idempotent operation (--mode
              create: CREATE of a directory; --mode write: WRITE plus a GETATTR
              of the change attribute).  The instant the raw reply is read the
              daemon is SIGKILLed (--kill-pid), before anything else runs.  The
              session, slot, sequence id, exact request bytes and exact reply
              bytes are saved to --state.

  retransmit  A new connection to the restarted daemon sends the saved request
              again: same session, slot, sequence id and bytes.  A correct
              server replays the saved reply byte for byte.  A server that lost
              the reply re-executes (NFS4ERR_EXIST for the create, a new change
              attribute for the write) and the bytes differ.

  pending     One boot, no kill, for a daemon whose reply-record put is delayed
              (CHIMERA_TEST_DRC_PUT_DELAY_MS).  The same cachethis CREATE is sent
              twice, the second time while the first reply is held for its
              write: the retransmit must be answered NFS4ERR_DELAY (a reply
              served from memory would reach the client before it is durable),
              the original reply must arrive only after the delay, and a later
              retransmit must replay it byte for byte.

  deadline    One boot, killed at the end, for a daemon whose reply-record put is
              delayed past NFS4_DRC_PERSIST_DEADLINE_MS (the environment's
              CHIMERA_TEST_DRC_PUT_DELAY_MS, 7000).  A cachethis CREATE is sent;
              the deadline sends its reply at about 5 s while the put is still
              outstanding.  The client waits until the late put has landed, then
              sends its next request on the slot (seqid+1, cachethis clear),
              which acknowledges the reply and must delete the record, and the
              daemon is SIGKILLed.

              With --advance-early the next request is sent right after the
              deadline reply, before the put lands: its delete finds no record,
              and the late put must be deleted by its own completion.

  resync      After the restart, a new request at seqid+2 on the same slot.  A
              record the advance failed to delete is hydrated as the slot's
              state at the old seqid and the request is NFS4ERR_SEQ_MISORDERED;
              with the record gone the slot has no seqid and adopts the
              client's.

  backchan_send / backchan_check
              Two persistent sessions, one created with CONN_BACK_CHAN and
              one without, then a SIGKILL.  After the restart, on a new
              connection, SEQUENCE must report CB_PATH_DOWN_SESSION for the
              first and not for the second.  That connection is now fore only
              for the first: BIND_CONN_TO_SESSION(BACK) there demands a change
              to its channels and is NFS4ERR_INVAL, and after
              BIND_CONN_TO_SESSION(FORE_OR_BOTH) the bit is gone.

Needs pynfs (nfs4.1 tree) and root.  Driven by
scripts/nfs4_reply_persist_restart_test_wrapper.sh.
"""
import argparse
import json
import os
import signal
import sys
import time

_PYNFS = os.environ.get("PYNFS_DIR", "/opt/pynfs")
sys.path.insert(0, os.path.join(_PYNFS, "nfs4.1"))
sys.path.insert(1, _PYNFS)

import nfs4client  # noqa: E402
import nfs4lib  # noqa: E402
import nfs_ops  # noqa: E402
import rpc  # noqa: E402
from xdrdef.nfs4_const import (  # noqa: E402
    CDFC4_BACK, CDFC4_FORE_OR_BOTH, CDFS4_BOTH,
    CLAIM_NULL, CREATE_SESSION4_FLAG_CONN_BACK_CHAN,
    CREATE_SESSION4_FLAG_PERSIST, FATTR4_CHANGE, FATTR4_MODE, FATTR4_SIZE,
    FILE_SYNC4, GUARDED4, NF4DIR, OPEN4_CREATE, OPEN4_SHARE_ACCESS_BOTH,
    OPEN4_SHARE_ACCESS_WANT_NO_DELEG, OPEN4_SHARE_DENY_NONE, NFS4_OK, NFS4ERR_DELAY, NFS4ERR_SEQ_MISORDERED,
    NFS4ERR_RETRY_UNCACHED_REP, NFS4ERR_INVAL)
from xdrdef.nfs4_type import (  # noqa: E402
    COMPOUND4args, createhow4, createtype4, open_claim4, open_owner4,
    openflag4)

op = nfs_ops.NFS4ops()
CRED_NAME = b"replaypersist"


def connect(host, port):
    c = nfs4client.NFS4Client(host.encode(), port, minorversion=1)
    c.set_cred(rpc.security.AuthSys().init_cred(uid=0, gid=0, name=CRED_NAME))
    return c


def pack_args(ops):
    p = nfs4lib.FancyNFS4Packer(check_enum=True, check_array=True)
    p.pack_COMPOUND4args(COMPOUND4args(b"", 1, ops))
    return p.get_buffer()


def unpack_res(data):
    return nfs4lib.FancyNFS4Unpacker(data).unpack_COMPOUND4res()


def describe(data):
    res = unpack_res(data)
    parts = []
    for r in res.resarray:
        st = getattr(r, "sr_status", None)
        if st is None:
            try:
                st = r.status
            except AttributeError:
                st = r.switch.status if hasattr(r.switch, "status") else None
        parts.append("op%s=%s" % (r.resop, nfs4lib.nfsstat4.get(st, st)))
    return "compound status %s; %s" % (
        nfs4lib.nfsstat4.get(res.status, res.status), ", ".join(parts))


def do_send(args):
    name = args.name.encode()
    c = connect(args.host, args.port)
    rec = c.new_client(name)
    flags = (CREATE_SESSION4_FLAG_CONN_BACK_CHAN |
             CREATE_SESSION4_FLAG_PERSIST)
    res = rec._create_session(flags=flags, max_retries=10)
    nfs4lib.check(res)
    csr = res.resarray[0]
    if not csr.csr_flags & CREATE_SESSION4_FLAG_PERSIST:
        print("FAIL: CREATE_SESSION did not grant CREATE_SESSION4_FLAG_PERSIST "
              "(csr_flags 0x%x)" % csr.csr_flags)
        return 1
    sess = rec._add_session(csr)
    nfs4lib.check(sess.compound([op.reclaim_complete(False)]))
    print("ok: persistent session established (csr_flags 0x%x)" % csr.csr_flags)

    state = {"mode": args.mode, "name": args.name}
    root = [op.putrootfh(), op.lookup(args.export.encode())]
    if args.mode == "create":
        body = root + [op.create(createtype4(NF4DIR),
                                 b"persist_dir_%d" % os.getpid(),
                                 {FATTR4_MODE: 0o755})]
        state["objname"] = "persist_dir_%d" % os.getpid()
    else:
        fname = b"persist_file_%d" % os.getpid()
        access = OPEN4_SHARE_ACCESS_BOTH | OPEN4_SHARE_ACCESS_WANT_NO_DELEG
        res = sess.compound(root + [
            op.open(0, access, OPEN4_SHARE_DENY_NONE, open_owner4(0, name),
                    openflag4(OPEN4_CREATE,
                              createhow4(GUARDED4, {FATTR4_MODE: 0o644})),
                    open_claim4(CLAIM_NULL, fname)),
            op.getfh()])
        nfs4lib.check(res)
        fh = res.resarray[-1].object
        sid = res.resarray[-2].stateid
        body = [op.putfh(fh),
                op.write(sid, 0, FILE_SYNC4, b"persist-before-send"),
                op.getattr(nfs4lib.list2bitmap([FATTR4_CHANGE, FATTR4_SIZE]))]
        state["objname"] = fname.decode()

    slot = sess.fore_channel.slots[0]
    seqid = slot.get_seqid(1)
    seq = op.sequence(sess.sessionid, seqid, 0, 0, True)  # cachethis
    data = pack_args([seq] + body)
    xid = c.send_call(c.c1, 1, data, c.default_cred)
    _hdr, raw = c.c1.listen(xid, 60)
    # The reply is in hand: the crash goes here, before any other work.
    if args.kill_pid:
        kill_daemon(args.kill_pid)
    print("original: " + describe(raw))
    state.update(sessionid=sess.sessionid.hex(), seqid=seqid,
                 request=data.hex(), reply=raw.hex())
    with open(args.state, "w") as f:
        json.dump(state, f)
    return 0


def do_retransmit(args):
    with open(args.state) as f:
        state = json.load(f)
    data = bytes.fromhex(state["request"])
    original = bytes.fromhex(state["reply"])
    c = connect(args.host, args.port)
    # A persistent session is hydrated from the store on first contact; until
    # that finishes SEQUENCE answers NFS4ERR_DELAY and the client retries the
    # same request, exactly as it would on the wire.
    for _ in range(100):
        xid = c.send_call(c.c1, 1, data, c.default_cred)
        _hdr, raw = c.c1.listen(xid, 60)
        if unpack_res(raw).status != NFS4ERR_DELAY:
            break
        time.sleep(0.1)
    print("original:   " + describe(original))
    print("retransmit: " + describe(raw))
    if raw != original:
        print("FAIL: retransmit of seqid %d was not replayed byte for byte "
              "(%d vs %d bytes)" % (state["seqid"], len(raw), len(original)))
        return 1
    print("ok: retransmit replayed the original reply")

    # The object must exist exactly once, seen through a fresh client.
    c2 = connect(args.host, args.port)
    sess = c2.new_client_session(b"persist_check_%d" % os.getpid())
    res = sess.compound([op.putrootfh(), op.lookup(args.export.encode()),
                         op.lookup(state["objname"].encode()), op.getfh()])
    if res.status != NFS4_OK:
        print("FAIL: %s does not exist after the replay (%s)"
              % (state["objname"], nfs4lib.nfsstat4.get(res.status)))
        return 1
    print("ok: %s exists" % state["objname"])
    return 0


def kill_daemon(pid):
    # A daemon that already died (a crash, a sanitizer abort) must fail the
    # test, not be "killed" by a signal that finds nothing.
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        print("FAIL: the daemon (pid %d) was not running at the kill" % pid)
        sys.exit(1)
    os.kill(pid, signal.SIGKILL)


def do_pending(args):
    delay_ms = int(os.environ.get("CHIMERA_TEST_DRC_PUT_DELAY_MS", "0"))
    if delay_ms < 2 * int(args.pause * 1000):
        print("FAIL: CHIMERA_TEST_DRC_PUT_DELAY_MS (%d) must be at least twice "
              "--pause (%.0f ms), or the retransmit may reach the slot before "
              "the reply is held and still be answered NFS4ERR_DELAY"
              % (delay_ms, args.pause * 1000))
        return 1
    name = args.name.encode()
    c = connect(args.host, args.port)
    rec = c.new_client(name)
    res = rec._create_session(flags=CREATE_SESSION4_FLAG_CONN_BACK_CHAN |
                              CREATE_SESSION4_FLAG_PERSIST, max_retries=10)
    nfs4lib.check(res)
    csr = res.resarray[0]
    if not csr.csr_flags & CREATE_SESSION4_FLAG_PERSIST:
        print("FAIL: CREATE_SESSION did not grant CREATE_SESSION4_FLAG_PERSIST")
        return 1
    sess = rec._add_session(csr)
    nfs4lib.check(sess.compound([op.reclaim_complete(False)]))

    objname = b"persist_pending_%d" % os.getpid()
    body = [op.putrootfh(), op.lookup(args.export.encode()),
            op.create(createtype4(NF4DIR), objname, {FATTR4_MODE: 0o755})]
    slot = sess.fore_channel.slots[0]
    seqid = slot.get_seqid(1)
    data = pack_args([op.sequence(sess.sessionid, seqid, 0, 0, True)] + body)

    t0 = time.monotonic()
    xid1 = c.send_call(c.c1, 1, data, c.default_cred)
    # Past the CREATE, inside the reply-record put's delay: the slot is
    # published but the reply is held.
    time.sleep(args.pause)
    xid2 = c.send_call(c.c1, 1, data, c.default_cred)
    _hdr, raw2 = c.c1.listen(xid2, 30)
    t_retx = time.monotonic() - t0
    st2 = unpack_res(raw2).status
    print("retransmit while held (%.0f ms): %s" % (t_retx * 1000, describe(raw2)))
    if st2 != NFS4ERR_DELAY:
        print("FAIL: a retransmit during the record write got %s, not "
              "NFS4ERR_DELAY" % nfs4lib.nfsstat4.get(st2, st2))
        return 1

    _hdr, original = c.c1.listen(xid1, 30)
    t_orig = time.monotonic() - t0
    print("original reply after %.0f ms: %s" % (t_orig * 1000, describe(original)))
    if unpack_res(original).status != NFS4_OK:
        print("FAIL: the original CREATE failed")
        return 1
    if t_orig * 1000 < delay_ms:
        print("FAIL: the original reply arrived after %.0f ms, before the "
              "%d ms record write could have completed" % (t_orig * 1000, delay_ms))
        return 1

    xid3 = c.send_call(c.c1, 1, data, c.default_cred)
    _hdr, raw3 = c.c1.listen(xid3, 30)
    print("retransmit after the reply: " + describe(raw3))
    if raw3 != original:
        print("FAIL: the retransmit after the reply was not replayed byte for byte")
        return 1
    print("ok: DELAY while held, replayed afterwards")
    return 0


def do_deadline(args):
    delay_ms = int(os.environ.get("CHIMERA_TEST_DRC_PUT_DELAY_MS", "0"))
    if delay_ms < 6500:
        print("FAIL: CHIMERA_TEST_DRC_PUT_DELAY_MS (%d) must exceed the 5000 ms "
              "persist deadline" % delay_ms)
        return 1
    name = args.name.encode()
    c = connect(args.host, args.port)
    rec = c.new_client(name)
    res = rec._create_session(flags=CREATE_SESSION4_FLAG_CONN_BACK_CHAN |
                              CREATE_SESSION4_FLAG_PERSIST, max_retries=10)
    nfs4lib.check(res)
    csr = res.resarray[0]
    if not csr.csr_flags & CREATE_SESSION4_FLAG_PERSIST:
        print("FAIL: CREATE_SESSION did not grant CREATE_SESSION4_FLAG_PERSIST")
        return 1
    sess = rec._add_session(csr)
    nfs4lib.check(sess.compound([op.reclaim_complete(False)]))

    body = [op.putrootfh(), op.lookup(args.export.encode()),
            op.create(createtype4(NF4DIR), b"persist_deadline_%d" % os.getpid(),
                      {FATTR4_MODE: 0o755})]
    slot = sess.fore_channel.slots[0]
    seqid = slot.get_seqid(1)
    data = pack_args([op.sequence(sess.sessionid, seqid, 0, 0, True)] + body)
    t0 = time.monotonic()
    xid = c.send_call(c.c1, 1, data, c.default_cred)
    _hdr, raw = c.c1.listen(xid, 60)
    t_reply = time.monotonic() - t0
    print("reply after %.0f ms: %s" % (t_reply * 1000, describe(raw)))
    if t_reply < 4.5 or unpack_res(raw).status != NFS4_OK:
        print("FAIL: expected an OK reply from the deadline at about 5 s")
        return 1

    # Default: let the late put land, then acknowledge the reply by advancing
    # the slot.  --advance-early: advance at once, while the put is still
    # outstanding, so the advance's delete runs before the record exists and
    # the late put must be deleted when it lands.
    if not args.advance_early:
        time.sleep(max(0.0, delay_ms / 1000.0 + 1.0 - (time.monotonic() - t0)))
    seqid2 = seqid + 1
    data2 = pack_args([op.sequence(sess.sessionid, seqid2, 0, 0, False),
                       op.putrootfh()])
    xid = c.send_call(c.c1, 1, data2, c.default_cred)
    _hdr, raw2 = c.c1.listen(xid, 60)
    print("next request (seqid %d, %.0f ms): %s"
          % (seqid2, (time.monotonic() - t0) * 1000, describe(raw2)))
    if unpack_res(raw2).status != NFS4_OK:
        print("FAIL: the next request on the slot failed")
        return 1
    if args.advance_early:
        # Wait for the late put, then for the delete it must issue.
        time.sleep(max(0.0, delay_ms / 1000.0 + 1.0 - (time.monotonic() - t0)))
    time.sleep(1.0)  # the delete of the acknowledged record settles
    if args.kill_pid:
        kill_daemon(args.kill_pid)
    with open(args.state, "w") as f:
        json.dump({"sessionid": sess.sessionid.hex(), "seqid": seqid2}, f)
    return 0


def do_resync(args):
    with open(args.state) as f:
        state = json.load(f)
    c = connect(args.host, args.port)
    seqid = state["seqid"] + 1
    data = pack_args([op.sequence(bytes.fromhex(state["sessionid"]), seqid, 0, 0,
                                  False), op.putrootfh()])
    # Hydration of the persistent session answers NFS4ERR_DELAY until done.
    for _ in range(100):
        xid = c.send_call(c.c1, 1, data, c.default_cred)
        _hdr, raw = c.c1.listen(xid, 60)
        print("  attempt %d: %s" % (_ + 1, describe(raw)))
        if unpack_res(raw).status != NFS4ERR_DELAY:
            break
        time.sleep(0.1)
    print("request at seqid %d after the restart: %s" % (seqid, describe(raw)))
    if unpack_res(raw).status == NFS4ERR_SEQ_MISORDERED:
        print("FAIL: NFS4ERR_SEQ_MISORDERED: a stale reply record for the "
              "acknowledged seqid survived the restart")
        return 1
    # While the session hydrates the first attempt gets DELAY; the resend then
    # gets either OK or RETRY_UNCACHED_REP (observed: the latter), both of
    # which show the slot was restored and resynchronised.  What must not pass
    # is SEQ_MISORDERED (the stale record) or a session that was not restored
    # at all (BADSESSION and the like).
    if unpack_res(raw).status not in (NFS4_OK, NFS4ERR_RETRY_UNCACHED_REP):
        print("FAIL: expected NFS4_OK or RETRY_UNCACHED_REP after the restart")
        return 1
    print("ok: no stale record pinned the slot")
    return 0


SEQ4_STATUS_CB_PATH_DOWN_SESSION = 0x200


def seq_flags(c, sessionid, slot, seqid, what):
    """SEQUENCE alone on `slot`, retried while the session hydrates.  Returns
    sr_status_flags, or None (after printing why) when it did not succeed."""
    for _ in range(100):
        res = c.compound([op.sequence(sessionid, seqid, slot, slot, False)])
        if res.status != NFS4ERR_DELAY:
            break
        time.sleep(0.1)
    if res.status != NFS4_OK:
        print("FAIL: SEQUENCE on %s got %s" % (what, nfs4lib.nfsstat4.get(res.status, res.status)))
        return None
    flags = res.resarray[0].sr_status_flags
    print("%s: SEQUENCE slot %d seqid %d sr_status_flags 0x%x" % (what, slot, seqid, flags))
    return flags


def bind(c, sessionid, direction, what):
    for _ in range(100):
        res = c.compound([op.bind_conn_to_session(sessionid, direction, False)])
        if res.status != NFS4ERR_DELAY:
            break
        time.sleep(0.1)
    st = res.status
    bd = res.resarray[0].bctsr_dir if st == NFS4_OK else None
    print("%s: BIND_CONN_TO_SESSION(dir %d) -> %s, bctsr_dir %r"
          % (what, direction, nfs4lib.nfsstat4.get(st, st), bd))
    return st, bd


def do_backchan_send(args):
    """Boot 1: one persistent session created with CONN_BACK_CHAN, one
    without, each by its own client; neither may be told its back channel is
    down while this boot runs.  Then the daemon is SIGKILLed."""
    sessions = {}
    for tag, flags in (("back", CREATE_SESSION4_FLAG_CONN_BACK_CHAN |
                        CREATE_SESSION4_FLAG_PERSIST),
                       ("noback", CREATE_SESSION4_FLAG_PERSIST)):
        c = connect(args.host, args.port)
        rec = c.new_client(("%s_%s_%d" % (args.name, tag, os.getpid())).encode())
        res = rec._create_session(flags=flags, max_retries=10)
        nfs4lib.check(res)
        csr = res.resarray[0]
        if not csr.csr_flags & CREATE_SESSION4_FLAG_PERSIST:
            print("FAIL: %s: CREATE_SESSION did not grant PERSIST (csr_flags 0x%x)"
                  % (tag, csr.csr_flags))
            return 1
        if bool(csr.csr_flags & CREATE_SESSION4_FLAG_CONN_BACK_CHAN) != (tag == "back"):
            print("FAIL: %s: csr_flags 0x%x" % (tag, csr.csr_flags))
            return 1
        sess = rec._add_session(csr)
        nfs4lib.check(sess.compound([op.reclaim_complete(False)]))
        flags = seq_flags(c, sess.sessionid, 1, 1, tag + " before the restart")
        if flags is None:
            return 1
        if flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION:
            print("FAIL: %s: CB_PATH_DOWN_SESSION before the restart" % tag)
            return 1
        sessions[tag] = sess.sessionid.hex()
    with open(args.state, "w") as f:
        json.dump(sessions, f)
    if args.kill_pid:
        kill_daemon(args.kill_pid)
    return 0


def do_backchan_check(args):
    """Boot 2: a new connection.  The restored session that had a back
    channel is told it is down, the one that never had one is not, a BACK
    bind on the connection SEQUENCE bound to the fore channel is refused, and
    a FORE_OR_BOTH bind there clears the bit."""
    with open(args.state) as f:
        state = json.load(f)
    back = bytes.fromhex(state["back"])
    noback = bytes.fromhex(state["noback"])
    c = connect(args.host, args.port)

    flags = seq_flags(c, back, 2, 1, "back after the restart")
    if flags is None:
        return 1
    if not flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION:
        print("FAIL: the restored session that had a back channel is not told "
              "it is down (sr_status_flags 0x%x)" % flags)
        return 1
    flags = seq_flags(c, noback, 2, 1, "noback after the restart")
    if flags is None:
        return 1
    if flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION:
        print("FAIL: a restored session that never had a back channel is told "
              "it is down (sr_status_flags 0x%x)" % flags)
        return 1

    # SEQUENCE has bound this connection to the fore channel: BACK asks for
    # a change to its channels, which RFC 8881 Section 18.34.3 refuses, and
    # the refused bind leaves the back channel down.  FORE_OR_BOTH adds it.
    st, _bd = bind(c, back, CDFC4_BACK, "back")
    if st != NFS4ERR_INVAL:
        print("FAIL: BIND_CONN_TO_SESSION(BACK) on the fore connection got %s"
              " (want NFS4ERR_INVAL)" % nfs4lib.nfsstat4.get(st, st))
        return 1
    flags = seq_flags(c, back, 2, 2, "back after the refused BACK bind")
    if flags is None:
        return 1
    if not flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION:
        print("FAIL: a refused bind cleared CB_PATH_DOWN_SESSION "
              "(sr_status_flags 0x%x)" % flags)
        return 1
    st, bd = bind(c, back, CDFC4_FORE_OR_BOTH, "back")
    if st != NFS4_OK or bd != CDFS4_BOTH:
        print("FAIL: BIND_CONN_TO_SESSION(FORE_OR_BOTH) got %s, bctsr_dir %r"
              % (nfs4lib.nfsstat4.get(st, st), bd))
        return 1
    flags = seq_flags(c, back, 2, 3, "back after the FORE_OR_BOTH bind")
    if flags is None:
        return 1
    if flags & SEQ4_STATUS_CB_PATH_DOWN_SESSION:
        print("FAIL: CB_PATH_DOWN_SESSION after a back channel was bound")
        return 1
    print("ok: restored back channel reported down, and cleared by a bind")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--phase", choices=["send", "retransmit", "pending", "deadline", "resync",
                                        "backchan_send", "backchan_check"],
                    required=True)
    ap.add_argument("--mode", choices=["create", "write"], default="create")
    ap.add_argument("--pause", type=float, default=1.0,
                    help="pending phase: seconds before the retransmit")
    ap.add_argument("--advance-early", action="store_true",
                    help="deadline phase: advance the slot before the late put lands")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=2049)
    ap.add_argument("--export", default="share")
    ap.add_argument("--name", default="reply_persist")
    ap.add_argument("--state", required=True)
    ap.add_argument("--kill-pid", type=int, default=0,
                    help="SIGKILL this pid the instant the reply is read")
    args = ap.parse_args()
    return {"send": do_send, "retransmit": do_retransmit,
            "pending": do_pending, "deadline": do_deadline,
            "resync": do_resync, "backchan_send": do_backchan_send,
            "backchan_check": do_backchan_check}[args.phase](args)


if __name__ == "__main__":
    sys.exit(main())
