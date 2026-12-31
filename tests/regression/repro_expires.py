#!/usr/bin/env python3
"""Deterministic regression test for the KeyDB 6.3.4 expired-keys counter.

Two active-replica/multi-master nodes, 50 keys with TTL and 50 without.
In KeyDB 6.3.4, as soon as a node served an RDB to its peer, the
receiving side replayed the loaded keys through KEYDB.MVCCRESTORE with the
"no expire" sentinel, the peer marked the plain keys with FExpires, and
`INFO keyspace` reported expires=100 at 50 real TTLs.  Further churn then let
the counter and the FExpires flags drift, and the next BGSAVE died in
rdb.cpp:1372 (serverAssert(ckeysExpired == db->expireSize())).

The test fails if, after several full-sync cycles in both directions:
  * INFO keyspace expires != the number of keys that actually have PTTL >= 0;
  * a plain key has an expire (PTTL != -1);
  * a manual BGSAVE does not finish with rdb_last_bgsave_status:ok;
  * a restart from the RDB brings back a wrong expire count.

Usage: tests/regression/repro_expires.py --server path/to/keydb-server [--keep]
Exit code 0 = pass, 1 = regression.
"""

import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time


class Resp:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.f = self.sock.makefile("rb")
        self.port = port

    def cmd(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for arg in args:
            if not isinstance(arg, bytes):
                arg = str(arg).encode()
            out.append(b"$%d\r\n" % len(arg))
            out.append(arg)
            out.append(b"\r\n")
        self.sock.sendall(b"".join(out))
        return self.read()

    def read(self):
        line = self.f.readline()
        if not line:
            raise RuntimeError("connection closed")
        kind, rest = line[:1], line[1:-2]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise RuntimeError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n == -1:
                return None
            return self.f.read(n + 2)[:-2]
        if kind == b"*":
            n = int(rest)
            if n == -1:
                return None
            return [self.read() for _ in range(n)]
        raise RuntimeError("bad RESP reply %r" % line)

    def close(self):
        try:
            self.f.close()
            self.sock.close()
        except OSError:
            pass


class Node:
    def __init__(self, server, workdir, port, name):
        self.dir = os.path.join(workdir, name)
        os.makedirs(self.dir)
        self.port = port
        self.name = name
        self.conf = os.path.join(workdir, name + ".conf")
        self.log = os.path.join(workdir, name + ".log")
        with open(self.conf, "w") as f:
            f.write(
                "port {port}\n"
                "dir {dir}\n"
                "daemonize no\n"
                "server-threads 2\n"
                "active-replica yes\n"
                "multi-master yes\n"
                "save \"\"\n"
                "appendonly no\n"
                "maxmemory 512mb\n"
                "maxmemory-policy volatile-lru\n"
                "logfile {log}\n".format(port=port, dir=self.dir, log=self.log)
            )
        self.server = server
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen(
            [self.server, self.conf],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(100):
            try:
                c = Resp(self.port)
                c.cmd("ping")
                c.close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("%s did not start, log:\n%s" % (self.name, self.log_tail()))

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

    def cli(self):
        return Resp(self.port)

    def log_tail(self, lines=40):
        try:
            with open(self.log, "rb") as f:
                return b"".join(f.readlines()[-lines:]).decode(errors="replace")
        except OSError:
            return ""

    def info(self, section):
        c = self.cli()
        try:
            return c.cmd("info", section).decode()
        finally:
            c.close()


def keyspace_expires(node):
    """(keys, expires) from INFO keyspace for db0, or (0, 0)."""
    for line in node.info("keyspace").splitlines():
        if line.startswith("db0:"):
            fields = dict(kv.split("=") for kv in line.split(":", 1)[1].split(","))
            return int(fields["keys"]), int(fields["expires"])
    return 0, 0


def actual_ttls(node):
    """(total keys, keys with PTTL >= 0, keys with PTTL == -1)."""
    c = node.cli()
    try:
        cursor = "0"
        total = with_ttl = plain = 0
        while True:
            cursor, keys = c.cmd("scan", cursor, "count", "1000")
            cursor = cursor.decode() if isinstance(cursor, bytes) else cursor
            for key in keys:
                total += 1
                pttl = c.cmd("pttl", key)
                if pttl == -1:
                    plain += 1
                elif pttl >= 0:
                    with_ttl += 1
            if cursor == "0":
                return total, with_ttl, plain
    finally:
        c.close()


def bgsave_ok(node):
    c = node.cli()
    try:
        c.cmd("bgsave")
    finally:
        c.close()
    for _ in range(100):
        time.sleep(0.1)
        info = node.info("persistence")
        if "rdb_bgsave_in_progress:0" in info:
            return "rdb_last_bgsave_status:ok" in info
    return False


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def run(server, workdir, port_a, port_b):
    a = Node(server, workdir, port_a, "a")
    b = Node(server, workdir, port_b, "b")
    a.start()
    b.start()
    try:
        c = a.cli()
        now = int(time.time() * 1000)
        for i in range(50):
            c.cmd("set", "ttl:%d" % i, "v", "pxat", now + 3600_000)
        for i in range(50):
            c.cmd("set", "plain:%d" % i, "v")
        c.close()

        expect(keyspace_expires(a) == (100, 50), "seed: INFO expires != 50: %r" % (keyspace_expires(a),))

        # B gets a full copy of A; A then gets a full copy of B (mesh).
        c = b.cli()
        c.cmd("replicaof", "127.0.0.1", port_a)
        c.close()
        wait_link(b)
        expect(keyspace_expires(b) == (100, 50), "after B<-A: %r" % (keyspace_expires(b),))

        for cycle in range(4):
            c = a.cli()
            c.cmd("replicaof", "127.0.0.1", port_b)
            c.close()
            wait_link(a)
            for node, label in ((a, "A"), (b, "B")):
                keys, expires = keyspace_expires(node)
                total, with_ttl, plain = actual_ttls(node)
                expect(
                    expires == with_ttl,
                    "cycle %d %s: INFO expires=%d but %d keys have a TTL"
                    % (cycle, label, expires, with_ttl),
                )
                expect(
                    total == 100 and with_ttl == 50 and plain == 50,
                    "cycle %d %s: expected 100 keys (50 ttl/50 plain), got %d/%d/%d"
                    % (cycle, label, total, with_ttl, plain),
                )
            # Detach and let the other direction perform a full sync too.
            for node in (a, b):
                c = node.cli()
                c.cmd("replicaof", "no", "one")
                c.close()
            time.sleep(0.2)
            c = b.cli()
            c.cmd("replicaof", "127.0.0.1", port_a)
            c.close()
            wait_link(b)

        expect(bgsave_ok(a), "A: BGSAVE did not finish with status ok")
        expect(bgsave_ok(b), "B: BGSAVE did not finish with status ok")

        # Streams and pub/sub sanity: the RDB path must not break them.
        c = a.cli()
        c.cmd("select", 10)
        c.cmd("xadd", "stream:test", "*", "field", "value")
        c.cmd("xgroup", "create", "stream:test", "grp", "0")
        c.cmd("xadd", "stream:test", "*", "field", "value2")
        groups = c.cmd("xinfo", "groups", "stream:test")
        expect(isinstance(groups, list) and groups, "XINFO GROUPS returned nothing")
        c.cmd("publish", "chan:test", "hello")
        c.close()
        expect(bgsave_ok(a), "A: BGSAVE after streams failed")
        expect(bgsave_ok(b), "B: BGSAVE after streams failed")

        # Restart A from the RDB written above and verify the counters.
        a.stop()
        a.start()
        expect(keyspace_expires(a) == (100, 50), "after restart: %r" % (keyspace_expires(a),))
        total, with_ttl, plain = actual_ttls(a)
        expect((total, with_ttl, plain) == (100, 50, 50), "after restart actual: %d/%d/%d" % (total, with_ttl, plain))
    finally:
        a.stop()
        b.stop()


def wait_link(node, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if "master_link_status:up" in node.info("replication"):
            return
        time.sleep(0.1)
    raise AssertionError("%s: replication link did not come up\n%s" % (node.name, node.log_tail()))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True, help="path to keydb-server")
    ap.add_argument("--port-a", type=int, default=27201)
    ap.add_argument("--port-b", type=int, default=27202)
    ap.add_argument("--keep", action="store_true", help="keep the temporary directory")
    args = ap.parse_args()

    workdir = tempfile.mkdtemp(prefix="keydb-repro-")
    try:
        run(args.server, workdir, args.port_a, args.port_b)
    except AssertionError as exc:
        print("FAIL: %s" % exc)
        for name in ("a", "b"):
            log = os.path.join(workdir, name + ".log")
            if os.path.exists(log):
                print("---- %s.log (tail) ----" % name)
                with open(log, "rb") as f:
                    print(b"".join(f.readlines()[-40:]).decode(errors="replace"))
        return 1
    finally:
        if args.keep:
            print("kept %s" % workdir)
        else:
            shutil.rmtree(workdir, ignore_errors=True)
    print("PASS: expire counters stay consistent through full syncs, BGSAVE and restart")
    return 0


if __name__ == "__main__":
    sys.exit(main())
