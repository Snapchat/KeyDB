#!/usr/bin/env python3
"""No write is applied twice after a restart in an active-replica mesh.

Every write reaches a node directly and through the other node. The second copy
is dropped by a per-origin timestamp that was kept only in memory, so a node
that stopped between the two applied INCR, RPUSH and LPOP again after its restart.
Its own writes came back as well: the UUID of a node is new after every start.

The link from b to a has a delay of one second, so a always stops between.

  clean      a stops with SHUTDOWN: nothing twice, nothing missing
  kill       kill -9 with an older RDB: what a had and lost must be applied again

Usage: repro_restart_duplicates.py --server BIN [--old-server BIN] [--only CASE]
--old-server also checks that an older version loads the RDB of the new one.
Exit code 0 = pass, 1 = regression.
"""

import argparse
import os
import queue
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

N = 100
JOBS = 1000


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def wait_for(what, check, timeout=30.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if check():
                return
        except (OSError, RuntimeError):
            pass
        time.sleep(0.1)
    raise AssertionError("timeout: " + what)


class Conn:
    def __init__(self, port, timeout=10.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.f = self.sock.makefile("rb")

    def send(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(a), a))
        self.sock.sendall(b"".join(out))

    def read(self):
        line = self.f.readline()
        while line == b"\n":  # keepalive of a master preparing an RDB
            line = self.f.readline()
        if not line:
            raise ConnectionError("connection closed")
        kind, rest = line[:1], line[1:].rstrip(b"\r\n")
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise RuntimeError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            return None if rest == b"-1" else self.f.read(int(rest) + 2)[:-2]
        if kind == b"*":
            return None if rest == b"-1" else [self.read() for _ in range(int(rest))]
        raise RuntimeError("bad reply %r" % line)

    def cmd(self, *args):
        self.send(*args)
        return self.read()

    def close(self):
        self.f.close()
        self.sock.close()


class Node:
    def __init__(self, server, workdir, name, masters=()):
        self.server, self.name = server, name
        self.port = free_port()
        self.dir = os.path.join(workdir, name)
        os.makedirs(self.dir)
        self.log = os.path.join(workdir, name + ".log")
        self.rdb = os.path.join(self.dir, "dump.rdb")
        self.conf = os.path.join(workdir, name + ".conf")
        self.proc = None
        self.write_conf(masters)

    def write_conf(self, masters, extra=()):
        lines = [
            "port %d" % self.port, "bind 127.0.0.1", "dir %s" % self.dir,
            "logfile %s" % self.log, "daemonize no", "server-threads 2",
            "active-replica yes", "multi-master yes", "save 3600 1",
            "appendonly no", "repl-diskless-sync yes", "repl-diskless-sync-delay 0",
            "repl-backlog-size 16mb", "repl-ping-replica-period 3600",
        ] + ["replicaof 127.0.0.1 %d" % p for p in masters] + list(extra)
        with open(self.conf, "w") as f:
            f.write("\n".join(lines) + "\n")

    def start(self):
        self.proc = subprocess.Popen([self.server, self.conf],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(600):
            try:
                if self.info()["loading"] == "0":
                    return
            except (OSError, RuntimeError, KeyError):
                pass
            time.sleep(0.02)
        raise RuntimeError("%s did not start:\n%s" % (self.name, self.tail()))

    def stop(self, sig=signal.SIGTERM):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(sig)
            self.proc.wait(timeout=60)
        self.proc = None

    def call(self, *args, db=None):
        c = Conn(self.port)
        try:
            if db is not None:
                c.cmd("select", db)
            return c.cmd(*args)
        finally:
            c.close()

    def info(self):
        out = {}
        for line in self.call("info", "all").decode().splitlines():
            if ":" in line and line[0] != "#":
                k, v = line.split(":", 1)
                out.setdefault(k, v)
        return out

    def links(self):
        text = self.call("info", "replication").decode()
        up = sum(1 for line in text.splitlines()
                 if line.startswith("master") and line.endswith("link_status:up")
                 and "global" not in line)
        return up, text.count("state=online")

    def tail(self, n=30):
        try:
            with open(self.log, errors="replace") as f:
                return "".join(f.readlines()[-n:])
        except OSError:
            return ""


class SlowLink:
    """TCP proxy with a configurable one-way delay."""

    def __init__(self, port, delay=0.0):
        self.target, self.delay = port, delay
        self.srv = socket.create_server(("127.0.0.1", 0))
        self.port = self.srv.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                near = self.srv.accept()[0]
            except OSError:
                return
            try:
                far = socket.create_connection(("127.0.0.1", self.target), timeout=5)
            except OSError:
                near.close()
                continue
            far.settimeout(None)
            for a, b in ((near, far), (far, near)):
                q = queue.Queue()
                threading.Thread(target=self.read, args=(a, q), daemon=True).start()
                threading.Thread(target=self.write, args=(b, q), daemon=True).start()

    def read(self, sock, q):
        data = b"x"
        while data:
            try:
                data = sock.recv(1 << 18)
            except OSError:
                data = b""
            q.put((time.time() + self.delay, data))

    @staticmethod
    def write(sock, q):
        while True:
            at, data = q.get()
            time.sleep(max(0, at - time.time()))
            try:
                if not data:
                    sock.shutdown(socket.SHUT_RDWR)
                    sock.close()
                    return
                sock.sendall(data)
            except OSError:
                return


def write(node, prefix, count=N):
    for i in range(count):
        node.call("incr", prefix + ":counter")
        node.call("rpush", prefix + ":list", i)
        node.call("lpop", prefix + ":jobs")


def values(node, prefix):
    """How many times INCR, RPUSH and LPOP were applied; LPOP twice loses a job."""
    return (int(node.call("get", prefix + ":counter") or 0), node.call("llen", prefix + ":list"),
            JOBS - node.call("llen", prefix + ":jobs"))


def mesh(server, workdir):
    a, b, c = nodes = [Node(server, workdir, n) for n in "abc"]
    links = {(n.name, m.name): SlowLink(m.port, 1.0 if (n, m) == (a, b) else 0)
             for n in nodes for m in nodes if n is not m}
    for n in nodes:
        n.write_conf([link.port for (x, _), link in links.items() if x == n.name])
        n.start()
    wait_for("the mesh", lambda: all(n.links() == (2, 2) for n in nodes), 60)
    for prefix in ("own", "peer"):
        a.call("rpush", prefix + ":jobs", *range(JOBS))
    time.sleep(2.5)
    return nodes


def check(nodes, want):
    def same():
        return all(values(n, p) == (w,) * 3 for n in nodes for p, w in want.items())
    try:
        wait_for("equal values", same, 12)
    except AssertionError:
        raise AssertionError("; ".join("%s on %s: INCR, RPUSH, LPOP %s instead of %d" % (p, n.name, values(n, p), w)
                                       for n in nodes for p, w in want.items() if values(n, p) != (w,) * 3))
    time.sleep(1.5)  # nothing may come later
    expect(same(), "a write was applied twice after all")


def case_clean(server, workdir):
    nodes = a, b, c = mesh(server, workdir)
    try:
        write(a, "own")
        write(c, "peer")
        wait_for("the direct link", lambda: values(a, "peer") == (N,) * 3, 0.8)
        a.stop()
        a.start()
        wait_for("the mesh", lambda: all(n.links() == (2, 2) for n in nodes), 60)
        check(nodes, {"own": N, "peer": N})
        expect(all(n.info()["sync_full"] == "0" for n in [a]), "a full copy hides the result")
    finally:
        for n in nodes:
            n.stop(signal.SIGKILL)


def case_kill(server, workdir):
    nodes = a, b, c = mesh(server, workdir)
    try:
        write(a, "own")
        write(c, "peer")
        a.call("save")
        write(a, "own", 50)
        write(c, "peer", 50)
        wait_for("the direct link", lambda: values(a, "peer") == (N + 50,) * 3, 0.8)
        a.stop(signal.SIGKILL)
        a.start()
        wait_for("the mesh", lambda: all(n.links() == (2, 2) for n in nodes), 60)
        check(nodes, {"own": N + 50, "peer": N + 50})
    finally:
        for n in nodes:
            n.stop(signal.SIGKILL)


def case_old_version(server, old_server, workdir):
    a, b, c = mesh(server, workdir)
    write(c, "peer")
    wait_for("the direct link", lambda: values(a, "peer") == (N,) * 3, 5)
    for n in (b, c, a):
        n.stop()
    with open(a.rdb, "rb") as f:
        expect(b"repl-replay-marks" in f.read(4096), "no marks in the RDB")
    a.server = old_server
    try:
        a.start()
        expect(values(a, "peer") == (N,) * 3, "the old version did not load the data")
    finally:
        a.stop(signal.SIGKILL)


def old_label(path):
    parts = os.path.abspath(path).split(os.sep)
    return parts[-4] if len(parts) >= 4 else os.path.basename(path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True)
    ap.add_argument("--old-server", action="append", default=[])
    ap.add_argument("--only")
    args = ap.parse_args()
    server = os.path.abspath(args.server)
    cases = {"clean": lambda w: case_clean(server, w), "kill": lambda w: case_kill(server, w)}
    for old in args.old_server:
        old_abs = os.path.abspath(old)
        cases["loads-in-" + old_label(old_abs)] = lambda w, o=old_abs: case_old_version(server, o, w)
    failed = False
    for name, case in cases.items():
        if args.only and name != args.only:
            continue
        workdir = tempfile.mkdtemp(prefix="keydb-dup-")
        try:
            case(workdir)
            print("PASS  " + name, flush=True)
        except (AssertionError, RuntimeError, OSError) as e:
            failed = True
            print("FAIL  %s: %s" % (name, e), flush=True)
        finally:
            shutil.rmtree(workdir, ignore_errors=True)
    print("RESULT: " + ("FAIL" if failed else "PASS"))
    return failed


if __name__ == "__main__":
    sys.exit(main())
