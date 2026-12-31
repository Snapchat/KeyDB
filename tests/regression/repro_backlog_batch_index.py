#!/usr/bin/env python3
"""The start of a replication batch: its offset and its backlog index must match.

With no online replica a batch larger than the backlog moves the batch start
forward. Prior to this fix only the offset was moved, not the index. A batch of
exactly k * backlog size bytes then ended on the old start index and the server
aborted:

  ASSERTION FAILED replication.cpp 'repl_batch_idxStart != repl_backlog_idx'

  batch-*   one EVAL whose replicated stream is k * size - 1, k * size and
            k * size + 1 bytes, for a 16 KiB and a 1 MiB backlog, for a plain
            master and an active replica. Then a raw replica resumes from the
            oldest byte of the backlog and must get exactly the tail of the
            batch, and a real replica must end up with the same data.
  resize-*  CONFIG SET repl-backlog-size after a write in the same batch: the
            index restarts from 0 and must not meet the old start of the batch.
  offset-*  CONFIG SET repl-backlog-size with an attached replica keeps only the
            unsent bytes. A PSYNC right after it, before any write, must get the
            kept bytes and must be refused for the dropped ones.

Usage: repro_backlog_batch_index.py --server path/to/keydb-server [--only CASE]
Exit code 0 = pass, 1 = regression.
"""

import argparse
import os
import re
import shutil
import signal
import socket
import sys
import tempfile
import time

from repro_restart_backlog_psync import Node, Replica, expect, wait_for

SCRIPT = """
for i = 1, tonumber(ARGV[1]) do redis.call('SET', 'k:' .. i, string.rep('x', tonumber(ARGV[2]))) end
redis.call('SET', 'last', string.rep('y', tonumber(ARGV[3])) .. 'END')
"""
WRITES = 6


def node_conf(node, active, backlog, master=None):
    lines = ["port %d" % node.port, "bind 127.0.0.1", "dir %s" % node.dir,
             "logfile %s" % node.log, "daemonize no", "server-threads 2", 'save ""',
             "repl-diskless-sync yes", "repl-diskless-sync-delay 0",
             "repl-backlog-size %d" % backlog, "repl-backlog-ttl 0",
             "repl-ping-replica-period 3600"]
    if active:
        lines += ["active-replica yes", "multi-master yes"]
    if master:
        lines.append("replicaof 127.0.0.1 %d" % master)
    with open(node.conf, "w") as f:
        f.write("\n".join(lines) + "\n")


def offset(node):
    return int(node.info()["master_repl_offset"])


def lonely_master(server, workdir, active, backlog):
    """A node with a backlog whose only replica has left; returns its replid too."""
    node = Node(server, workdir, "master")
    node_conf(node, active, backlog)
    node.start()
    r = Replica(node)
    node.call("set", "warm", "WARMUP")
    expect(r.read_until(b"WARMUP"), "no replication stream")
    r.close()
    wait_for("the replica to leave", lambda: node.info()["connected_slaves"] == "0")
    node.call("set", "alone", "1")
    return node, r.replid


def alive(node, what):
    try:
        expect(node.call("ping") == "PONG", what)
    except (OSError, RuntimeError):
        lines = [x for x in node.tail(400).splitlines() if "ASSERTION" in x or "==>" in x]
        raise AssertionError("%s: the server died: %s" % (what, " ".join(lines[:2]))) from None


def batch(node, value, last):
    before = offset(node)
    try:
        node.call("eval", SCRIPT, 0, WRITES, value, last)
    except (OSError, RuntimeError):
        pass
    alive(node, "batch with a last value of %d bytes" % last)
    return offset(node) - before


def read_exactly(replica, size):
    sock, buf = replica.c.sock, b""
    sock.settimeout(10)
    while len(buf) < size:
        part = sock.recv(1 << 18)
        expect(part, "the stream ended after %d of %d bytes" % (len(buf), size))
        buf += part
    return buf


def case_batch(server, workdir, active, backlog):
    node, replid = lonely_master(server, workdir, active, backlog)
    replica = None
    try:
        value = last = backlog // 4
        size = batch(node, value, last)
        target = (size // backlog + 1) * backlog
        base = target - size + last
        for delta in (-1, 1, 0):
            for _ in range(5):  # a timestamp in RREPLAY may gain a digit
                try:
                    got = batch(node, value, base + delta)
                except AssertionError as e:
                    raise AssertionError("%d * backlog %+d: %s" % (target // backlog, delta, e)) from None
                if got == target + delta:
                    break
                base += target + delta - got
            expect(got == target + delta, "could not build a batch of the exact size")

            end = offset(node)
            info = node.info()
            hist = int(info["repl_backlog_histlen"])
            expect(hist == backlog, "the backlog is not full: %d of %d" % (hist, backlog))
            r = Replica(node, replid, end - hist + 1)
            expect(r.partial, "partial resync refused: %r" % r.reply)
            data = read_exactly(r, hist)
            r.close()
            tail = b"y" * (base + delta) + b"END"
            expect(tail in data, "the end of the batch is damaged in the backlog")
            rest = data[:data.index(tail)]
            values = re.findall(rb"x+", rest)
            expect(values and all(len(v) == value for v in values[1:]),
                   "a value in the middle of the backlog is damaged")
            wait_for("the raw replica to leave", lambda: node.info()["connected_slaves"] == "0")
            node.call("set", "alone", "1")

        replica = Node(server, workdir, "replica")
        node_conf(replica, active, backlog, node.port)
        replica.start()
        keys = ["k:%d" % (i + 1) for i in range(WRITES)] + ["last"]
        wait_for("the replica to get the data",
                 lambda: [replica.call("get", k) for k in keys] == [node.call("get", k) for k in keys]
                 and replica.call("dbsize") == node.call("dbsize"))
        node.call("set", "after", "AFTER")
        wait_for("the stream to continue", lambda: replica.call("get", "after") == b"AFTER")
        alive(node, "after the replica")
    finally:
        for n in (node, replica):
            if n:
                n.stop(signal.SIGKILL)


def case_resize(server, workdir, active):
    """EXEC is written after the resize, so the first transaction ends at index 14
    and the second one begins there and ends there."""
    node, replid = lonely_master(server, workdir, active, 16384)
    try:
        node.call("config", "set", "repl-backlog-size", 32768)
        for size in (65536, 32768):
            sock = socket.create_connection(("127.0.0.1", node.port), timeout=10)
            sock.sendall(b"MULTI\r\nSET a 1\r\nCONFIG SET repl-backlog-size %d\r\nEXEC\r\n" % size)
            time.sleep(0.3)
            sock.close()
            alive(node, "CONFIG SET repl-backlog-size %d inside a batch" % size)
        r = Replica(node, replid, offset(node) + 1)
        expect(r.partial, "partial resync refused: %r" % r.reply)
        node.call("set", "after", "AFTERRESIZE")
        expect(r.read_until(b"AFTERRESIZE"), "the stream does not continue")
        r.close()
    finally:
        node.stop(signal.SIGKILL)


def case_offset(server, workdir, active):
    node = Node(server, workdir, "master")
    node_conf(node, active, 65536)
    node.start()
    try:
        r = Replica(node)
        node.call("set", "online", "ONLINENOW")
        expect(r.read_until(b"ONLINENOW"), "no replication stream")
        for i in range(20):
            node.call("set", "k:%d" % i, "x" * 100)
        node.call("set", "last", "LASTWRITE")
        expect(r.read_until(b"LASTWRITE"), "no replication stream")
        first = int(node.info()["repl_backlog_first_byte_offset"])
        node.call("config", "set", "repl-backlog-size", 131072)
        end = offset(node)
        kept = int(node.info()["repl_backlog_histlen"])
        expect(kept < end - first, "nothing was dropped, the case proves nothing")
        wrong = []
        late = Replica(node, r.replid, end + 1)
        if not late.partial:
            wrong.append("PSYNC for the next byte got %r" % late.reply)
        late.close()
        r.close()
        # A clean start: the full copy above has changed the state.
        wait_for("the replicas to leave", lambda: node.info()["connected_slaves"] == "0")
        r = Replica(node)
        node.call("set", "again", "ONLINEAGAIN")
        expect(r.read_until(b"ONLINEAGAIN"), "no replication stream")
        node.call("set", "last", "SECONDLAST")
        expect(r.read_until(b"SECONDLAST"), "no replication stream")
        first = int(node.info()["repl_backlog_first_byte_offset"])
        node.call("config", "set", "repl-backlog-size", 65536)
        begins = offset(node) - int(node.info()["repl_backlog_histlen"]) + 1
        expect(first < begins, "nothing was dropped, the case proves nothing")
        try:
            old = Replica(node, r.replid, first)
            if old.partial:
                wrong.append("PSYNC accepted for offset %d, the backlog begins at %d" % (first, begins))
            old.close()
        except (OSError, RuntimeError) as e:
            wrong.append("PSYNC for a dropped offset: %s" % e)
        r.close()
        alive(node, "PSYNC for a dropped offset")
        expect(not wrong, "; ".join(wrong))
    finally:
        node.stop(signal.SIGKILL)


CASES = {}
for mode, is_active in (("master", False), ("active", True)):
    for label, bytes_ in (("16k", 16384), ("1m", 1 << 20)):
        CASES["batch-%s-%s" % (mode, label)] = \
            lambda s, w, a=is_active, b=bytes_: case_batch(s, w, a, b)
    CASES["resize-" + mode] = lambda s, w, a=is_active: case_resize(s, w, a)
    CASES["offset-" + mode] = lambda s, w, a=is_active: case_offset(s, w, a)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True)
    ap.add_argument("--only", choices=sorted(CASES))
    args = ap.parse_args()
    failed = 0
    for name, case in CASES.items():
        if args.only and name != args.only:
            continue
        workdir = tempfile.mkdtemp(prefix="keydb-batch-index-")
        try:
            case(os.path.abspath(args.server), workdir)
            print("PASS  " + name, flush=True)
        except (AssertionError, RuntimeError, OSError) as e:
            failed += 1
            print("FAIL  %s: %s" % (name, e), flush=True)
        finally:
            shutil.rmtree(workdir, ignore_errors=True)
    print("RESULT: " + ("FAIL" if failed else "PASS"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
