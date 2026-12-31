#!/usr/bin/env python3
"""PSYNC after a restart of an active-replica node: backlog, replid and offset.

After loading its RDB a node has the replication ID and offset it had before,
but prior to this fix it had no replication backlog until its own PSYNC to another
master succeeded.  A replica that asked for exactly the next byte before that
moment got "lack of backlog", a new replid and a full resync, and so did every
other replica.  Writes made in the same window were not counted in the offset.

Part 1 speaks the replication protocol over a raw socket, so nothing depends
on timing: the node's only master is an unreachable port, it can never do its
own partial resync first.

  next-byte     clean restart, the replica asks for offset+1: partial resync
  early-write   a write made before the replica returns is delivered to it
  reconnect     the ID given in +CONTINUE works for the next reconnect
  stale-rdb     kill -9 after unsaved writes: the replica is ahead of the RDB,
                partial must be refused
  stale-passed  the same, but the node has meanwhile written past the offset
                of the replica: partial would silently skip data, refuse
  behind        the replica is behind the RDB, history is gone: refuse
  foreign-id    unknown replication ID: refuse
  full-copy     the node has loaded a full copy from its own master before the
                replica returns: the old ID must still work, and the loaded
                keys must come in the stream
  full-copy-alone  the same with no replica attached during the load: the loaded
                keys are not in the backlog, a partial must not hide them

Part 2 (--ring) restarts every node of a three-node multi-master ring in turn
under write load and drops the replication links after each restart: sync_full
must not grow and all stream IDs must match on all nodes.  One node is behind
a slow link, otherwise the restarted node always wins the race on localhost.

Usage: repro_restart_backlog_psync.py --server path/to/keydb-server
           [--only CASE] [--ring] [--rounds N]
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


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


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

    def write_conf(self, masters):
        lines = [
            "port %d" % self.port, "bind 127.0.0.1", "dir %s" % self.dir,
            "logfile %s" % self.log, "daemonize no", "server-threads 2",
            "active-replica yes", "multi-master yes", "save 3600 1",
            "appendonly no", "repl-diskless-sync yes", "repl-diskless-sync-delay 0",
            "repl-backlog-size 16mb", "repl-ping-replica-period 3600",
        ] + ["replicaof 127.0.0.1 %d" % p for p in masters]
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


def rdb_history(path):
    """(repl-id, repl-offset) from the AUX fields of an RDB file."""
    with open(path, "rb") as f:
        data = f.read(4096)
    pos, aux = 9, {}

    def string(pos):
        b = data[pos]
        if b >> 6 == 0:
            n = b & 63
            return data[pos + 1:pos + 1 + n], pos + 1 + n
        if b >> 6 == 1:
            n = (b & 63) << 8 | data[pos + 1]
            return data[pos + 2:pos + 2 + n], pos + 2 + n
        size = {0xC0: 1, 0xC1: 2, 0xC2: 4}[b]
        return int.from_bytes(data[pos + 1:pos + 1 + size], "little", signed=True), pos + 1 + size

    while data[pos] == 0xFA:
        key, pos = string(pos + 1)
        aux[key], pos = string(pos)
    return aux[b"repl-id"].decode(), int(aux[b"repl-offset"])


class Replica:
    """A replica of our own: handshake, PSYNC and the raw replication stream."""

    def __init__(self, node, replid="?", offset=-1):
        self.c = Conn(node.port)
        self.c.cmd("replconf", "listening-port", "1")
        self.c.cmd("replconf", "capa", "eof", "capa", "psync2")
        self.reply = self.c.cmd("psync", replid, offset)
        self.partial = self.reply.startswith("CONTINUE")
        if self.partial:
            self.replid = (self.reply.split() + [replid])[1]
            self.offset = offset - 1
        else:
            _, self.replid, off = self.reply.split()
            self.offset = int(off)
            self.skip_rdb()

    def skip_rdb(self):
        line = self.c.f.readline()
        while line == b"\n":
            line = self.c.f.readline()
        expect(line[:1] == b"$", "RDB header expected, got %r" % line)
        if line.startswith(b"$EOF:"):
            mark, buf = line[5:-2], b""
            while not buf.endswith(mark):
                buf += self.c.f.read(1)
        else:
            self.c.f.read(int(line[1:]))

    def read_until(self, needle, timeout=5.0):
        self.c.sock.settimeout(0.2)
        buf, end = b"", time.time() + timeout
        while needle not in buf and time.time() < end:
            try:
                part = self.c.sock.recv(65536)
            except socket.timeout:
                # the first ACK after a diskless sync may come too early
                self.c.send("replconf", "ack", self.offset + len(buf))
                continue
            if not part:
                break
            buf += part
        self.offset += len(buf)
        return needle in buf

    def close(self):
        self.c.close()


def seeded_node(server, workdir, name):
    node = Node(server, workdir, name, masters=[free_port()])
    node.start()
    r = Replica(node)
    expect(not r.partial, "the first sync must be full")
    for i in range(20):
        node.call("set", "seed:%d" % i, "x" * 50)
    node.call("set", "seed:last", "SEEDLAST")
    expect(r.read_until(b"SEEDLAST"), "%s: no replication stream" % name)
    return node, r


def restarted(server, workdir, name):
    """Clean restart; returns the node and the ID/offset of a fully synced replica."""
    node, r = seeded_node(server, workdir, name)
    node.stop()
    r.read_until(b"\0nothing", timeout=0.3)
    r.close()
    replid, offset = rdb_history(node.rdb)
    expect((replid, offset) == (r.replid, r.offset),
           "the replica is at %s:%d, the RDB at %s:%d" % (r.replid, r.offset, replid, offset))
    node.start()
    return node, replid, offset


def stale(server, workdir, name):
    """kill -9 after BGSAVE and more writes; the replica is ahead of the RDB."""
    node, r = seeded_node(server, workdir, name)
    node.call("save")
    saved = rdb_history(node.rdb)
    for i in range(20):
        node.call("set", "lost:%d" % i, "y" * 50)
    node.call("set", "lost:last", "LOSTLAST")
    expect(r.read_until(b"LOSTLAST"), "%s: no replication stream" % name)
    node.stop(signal.SIGKILL)
    r.close()
    expect(saved[0] == r.replid and saved[1] < r.offset, "the RDB must be behind the replica")
    node.start()
    return node, r.replid, r.offset, saved[1]


def case_next_byte(server, workdir):
    node, replid, offset = restarted(server, workdir, "next")
    try:
        r = Replica(node, replid, offset + 1)
        expect(r.partial, "PSYNC %s %d got %r\n%s" % (replid, offset + 1, r.reply, node.tail(8)))
        node.call("set", "after", "AFTERRESTART")
        expect(r.read_until(b"AFTERRESTART"), "the stream does not continue")
        expect(node.info()["sync_full"] == "0", "sync_full grew")
        r.close()
    finally:
        node.stop()


def case_early_write(server, workdir):
    node, replid, offset = restarted(server, workdir, "early")
    try:
        node.call("set", "early", "EARLYWRITE")
        r = Replica(node, replid, offset + 1)
        expect(r.partial, "PSYNC got %r" % r.reply)
        expect(r.read_until(b"EARLYWRITE"), "a write before the PSYNC is lost for the replica")
        r.close()
    finally:
        node.stop()


def case_reconnect(server, workdir):
    node, replid, offset = restarted(server, workdir, "reconnect")
    try:
        r = Replica(node, replid, offset + 1)
        expect(r.partial, "PSYNC got %r" % r.reply)
        node.call("set", "k1", "FIRSTPART")
        expect(r.read_until(b"FIRSTPART"), "no stream")
        r.close()
        node.call("set", "k2", "SECONDPART")
        r2 = Replica(node, r.replid, r.offset + 1)
        expect(r2.partial, "reconnect with %s got %r" % (r.replid, r2.reply))
        expect(r2.read_until(b"SECONDPART"), "no stream after the reconnect")
        r2.close()
    finally:
        node.stop()


def case_stale_rdb(server, workdir):
    node, replid, ahead, _ = stale(server, workdir, "stale")
    try:
        r = Replica(node, replid, ahead + 1)
        expect(not r.partial, "partial resync accepted for a replica ahead of the RDB")
        r.close()
    finally:
        node.stop()


def case_stale_passed(server, workdir):
    node, replid, ahead, saved = stale(server, workdir, "passed")
    try:
        # A partial of the node itself is what created the backlog prior to this fix.
        # Here a replica at the saved offset does it, where the server allows it.
        Replica(node, replid, saved + 1).close()
        i = 0
        while int(node.info()["master_repl_offset"]) <= ahead + 200:
            node.call("set", "new:%d" % i, "z" * 50)
            i += 1
            expect(i < 5000, "the offset does not move")
        r = Replica(node, replid, ahead + 1)
        expect(not r.partial, "partial resync skipped %d bytes the replica never had"
               % (ahead - saved))
        r.close()
    finally:
        node.stop()


def case_behind(server, workdir):
    node, replid, offset = restarted(server, workdir, "behind")
    try:
        r = Replica(node, replid, offset - 10)
        expect(not r.partial, "partial resync accepted without the history")
        r.close()
    finally:
        node.stop()


def case_foreign_id(server, workdir):
    node, _, offset = restarted(server, workdir, "foreign")
    try:
        r = Replica(node, "f" * 40, offset + 1)
        expect(not r.partial, "partial resync accepted for an unknown ID")
        r.close()
    finally:
        node.stop()


def after_full_copy(server, workdir, name, with_replica):
    """The restarted node takes a full copy, then a replica returns with the old ID."""
    port = free_port()
    node = Node(server, workdir, name, masters=[port])
    master = Node(server, workdir, name + "-master")
    master.port = port
    master.write_conf([])
    other = None
    try:
        node.start()
        r = Replica(node)
        node.call("set", "seed", "SEEDLAST")
        expect(r.read_until(b"SEEDLAST"), "no replication stream")
        node.stop()
        r.read_until(b"\0nothing", timeout=0.3)
        r.close()
        replid, offset = rdb_history(node.rdb)
        node.start()
        if with_replica:
            other = Replica(node, replid, offset + 1)
            expect(other.partial, "PSYNC got %r" % other.reply)
        master.start()
        master.call("set", "from-master", "LOADEDKEY")
        wait_for("the full copy", lambda: node.call("get", "from-master") == b"LOADEDKEY"
                 and node.links()[0] == 1)
        if not with_replica:
            expect("Loading DB in memory" in node.tail(200), "the key did not come in a full copy")
        r = Replica(node, replid, offset + 1)
        if with_replica:
            expect(r.partial, "PSYNC with the old ID got %r\n%s" % (r.reply, node.tail(4)))
        if r.partial:
            expect(r.read_until(b"LOADEDKEY", 3), "partial resync hides a key loaded from the master")
        r.close()
    finally:
        if other:
            other.close()
        node.stop(signal.SIGKILL)
        master.stop(signal.SIGKILL)


def case_full_copy(server, workdir):
    after_full_copy(server, workdir, "fullcopy", True)


def case_full_copy_alone(server, workdir):
    after_full_copy(server, workdir, "alone", False)


CASES = {
    "next-byte": case_next_byte,
    "early-write": case_early_write,
    "reconnect": case_reconnect,
    "stale-rdb": case_stale_rdb,
    "stale-passed": case_stale_passed,
    "behind": case_behind,
    "foreign-id": case_foreign_id,
    "full-copy": case_full_copy,
    "full-copy-alone": case_full_copy_alone,
}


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


class SlowLink:
    """TCP proxy with a one-way delay: the first node is far away, as in production.

    A restarted node connects to its masters one by one. With a distant first
    master its own PSYNC finishes after the near peer has already come back,
    which is exactly the order that caused unpatched servers to refuse the partial resync.
    """

    def __init__(self, port, delay=0.04):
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


def stream_ids(node, key):
    return [e[0] for e in node.call("xrange", key, "-", "+")]


def ring(servers, workdir, rounds, expect_full):
    nodes = [Node(s, workdir, "ring%d" % i) for i, s in enumerate(servers)]
    far = SlowLink(nodes[0].port)
    for n in nodes:
        n.write_conf([far.port if p is nodes[0] else p.port for p in nodes if p is not n])
    for n in nodes:
        n.start()
    converged = lambda: all(n.links() == (2, 2) for n in nodes)
    stop, acked, errors = threading.Event(), {n.name: [] for n in nodes}, []

    def writer(node):
        # Every node has a stream of its own: concurrent XADD to one stream from
        # several masters conflicts by design and would hide a lost entry.
        conn, i = None, 0
        while not stop.is_set():
            try:
                conn = conn or Conn(node.port, timeout=5)
                acked[node.name].append(conn.cmd("xadd", "s:" + node.name, "*", "n", i))
                conn.cmd("set", "k:%s:%d" % (node.name, i % 500), "v" * 100, "ex", 3600)
                i += 1
                time.sleep(0.001)
            except (OSError, RuntimeError):
                conn = None
                time.sleep(0.02)

    threads = [threading.Thread(target=writer, args=(n,), daemon=True) for n in nodes]
    try:
        wait_for("the ring", converged)
        for t in threads:
            t.start()
        time.sleep(1)
        failures = []
        for rnd in range(rounds):
            for n in nodes:
                before = {p.name: int(p.info()["sync_full"]) for p in nodes if p is not n}
                n.stop()
                time.sleep(0.2)
                n.start()
                wait_for("2+2 after the restart of " + n.name, converged)
                time.sleep(0.5)
                # a network blip: the new ID must have reached the peers
                n.call("client", "kill", "type", "replica")
                time.sleep(0.3)
                wait_for("2+2 after the blip on " + n.name, converged)
                full = {p.name: int(p.info()["sync_full"]) - before.get(p.name, 0) for p in nodes}
                print("  round %d restart %s: full resyncs served %s" % (rnd + 1, n.name, full))
                if any(full.values()):
                    failures.append((rnd + 1, n.name, full))
        stop.set()
        for t in threads:
            t.join()
        for n in nodes:
            key = "s:" + n.name
            wait_for("stream %s" % key,
                     lambda: len({tuple(stream_ids(p, key)) for p in nodes}) == 1, 20)
            ids = stream_ids(nodes[0], key)
            lost = set(acked[n.name]) - set(ids)
            print("  %s: %d entries on every node, %d acknowledged, %d lost"
                  % (key, len(ids), len(acked[n.name]), len(lost)))
            expect(not lost, "%s: acknowledged entries are missing: %d" % (key, len(lost)))
        for n in nodes:
            text = open(n.log, errors="replace").read()
            expect("ASSERTION FAILED" not in text, n.name + ": ASSERTION FAILED")
        expect(expect_full or not failures, "full resyncs after a clean restart: %s" % failures)
    except AssertionError:
        for n in nodes:
            print("--- %s\n%s" % (n.name, n.tail(12)))
        raise
    finally:
        stop.set()
        for n in nodes:
            n.stop(signal.SIGKILL)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True)
    ap.add_argument("--only", choices=sorted(CASES))
    ap.add_argument("--ring", action="store_true", help="also run the three-node ring")
    ap.add_argument("--ring-only", action="store_true")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--old-server", help="binary for the first two ring nodes (mixed versions);"
                    " full resyncs are then reported, not failed")
    args = ap.parse_args()
    server = os.path.abspath(args.server)
    failed = 0
    workdir = tempfile.mkdtemp(prefix="keydb-restart-psync-")
    try:
        for name, case in CASES.items():
            if args.ring_only or (args.only and name != args.only):
                continue
            try:
                case(server, workdir)
                print("PASS  " + name)
            except (AssertionError, RuntimeError, OSError) as e:
                failed += 1
                print("FAIL  %s: %s" % (name, e))
        if args.ring or args.ring_only:
            old = os.path.abspath(args.old_server) if args.old_server else server
            try:
                ring([old, old, server], workdir, args.rounds, bool(args.old_server))
                print("PASS  ring")
            except (AssertionError, RuntimeError, OSError) as e:
                failed += 1
                print("FAIL  ring: %s" % e)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    print("RESULT: " + ("FAIL" if failed else "PASS"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
