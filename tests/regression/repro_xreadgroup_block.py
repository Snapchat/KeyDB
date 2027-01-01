#!/usr/bin/env python3
"""Regression test for XREADGROUP ... BLOCK propagation in active-replica mode.

When a replicated write (RREPLAY XADD) wakes a client blocked on
XREADGROUP ... BLOCK, KeyDB 6.3.x up to 6.3.6 ran handleClientsBlockedOnKeys()
synchronously inside replicaReplayCommand() while FInReplicaReplay() was still
true:
  1. streamPropagateXCLAIM() returned early on FInReplicaReplay(), dropping
     both PEL (pending) entries and last-delivered-id propagation.
  2. streamPropagateGroupID() / streamPropagateConsumerCreation() (NOACK) and
     BLPOP / BZPOPMIN propagated directly inside replicaReplayCommand(), before
     the incoming RREPLAY write itself was forwarded via alsoPropagate().
  3. streamPropagateGroupID() had no FInReplicaReplay() guard, so replaying
     XCLAIM ... LASTID for a missing entry could echo XGROUP SETID.

Cases:
  block-no-noack        3-node active-replica ring: XREADGROUP BLOCK woken by
                        peer XADD replicates both PEL and last-delivered-id to
                        all nodes, and XACK from another node clears PEL.
  block-noack-order     Mock master + raw replica: RREPLAY XADD waking a NOACK
                        blocked reader emits RREPLAY XADD strictly before
                        XGROUP CREATECONSUMER and XGROUP SETID.
  xclaim-missing-echo   Mock master + raw replica: RREPLAY XCLAIM ... LASTID for
                        a missing entry updates last-delivered-id locally and
                        does not emit a locally originated XGROUP SETID.
  blpop-bzpopmin-order  Mock master + raw replica: RREPLAY RPUSH/ZADD waking
                        BLPOP/BZPOPMIN emits the origin write before LPOP/ZPOPMIN.

Usage: repro_xreadgroup_block.py --server path/to/keydb-server [--only CASE]
Exit code 0 = pass, 1 = regression.
"""

import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

EMPTY_RDB = b"REDIS0009\xff" + bytes(8)


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def encode_cmd(*args):
    parts = [b"*%d\r\n" % len(args)]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(b"$%d\r\n" % len(b) + b + b"\r\n")
    return b"".join(parts)


def read_line(f):
    line = f.readline()
    if not line:
        raise EOFError("connection closed")
    if line.endswith(b"\r\n"):
        return line[:-2]
    return line.rstrip(b"\n")


def read_resp(f):
    line = read_line(f)
    prefix = line[:1]
    body = line[1:]
    if prefix == b"+":
        return body.decode(errors="replace")
    if prefix == b"-":
        raise RuntimeError(body.decode(errors="replace"))
    if prefix == b":":
        return int(body)
    if prefix == b"$":
        n = int(body)
        if n < 0:
            return None
        data = f.read(n)
        crlf = f.read(2)
        if len(data) != n or crlf != b"\r\n":
            raise EOFError("truncated bulk string")
        return data
    if prefix == b"*":
        n = int(body)
        if n < 0:
            return None
        return [read_resp(f) for _ in range(n)]
    raise RuntimeError("unexpected RESP prefix: %r" % line)


def parse_single_resp(raw):
    import io
    return read_resp(io.BytesIO(raw))


class Conn:
    def __init__(self, port, timeout=10.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.f = self.sock.makefile("rb")

    def send(self, *args):
        self.sock.sendall(encode_cmd(*args))

    def cmd(self, *args):
        self.send(*args)
        return read_resp(self.f)

    def recv(self):
        return read_resp(self.f)

    def close(self):
        for obj in (self.f, self.sock):
            try:
                obj.close()
            except OSError:
                pass


class Node:
    def __init__(self, server, workdir, name):
        self.server = server
        self.name = name
        self.dir = os.path.join(workdir, name)
        os.makedirs(self.dir, exist_ok=True)
        self.port = free_port()
        self.conf = os.path.join(self.dir, "keydb.conf")
        self.log = os.path.join(self.dir, "keydb.log")
        self.proc = None

    def write_conf(self, masters, extra=()):
        lines = [
            "bind 127.0.0.1",
            "port %d" % self.port,
            "dir %s" % self.dir,
            "logfile %s" % self.log,
            "loglevel notice",
            "protected-mode no",
            "active-replica yes",
            "multi-master yes",
            "server-threads 1",
            "save \"\"",
            "appendonly no",
            "repl-backlog-size 16mb",
        ]
        for mp in masters:
            lines.append("replicaof 127.0.0.1 %d" % mp)
        lines.extend(extra)
        with open(self.conf, "w") as f:
            f.write("\n".join(lines) + "\n")

    def start(self):
        self.proc = subprocess.Popen(
            [self.server, self.conf],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_for("node %s ready" % self.name, lambda: self.call("PING") == "PONG", 15.0)

    def call(self, *args, timeout=5.0):
        c = Conn(self.port, timeout=timeout)
        try:
            return c.cmd(*args)
        finally:
            c.close()

    def info(self, section=None):
        raw = self.call("INFO", section) if section else self.call("INFO")
        out = {}
        for line in raw.decode(errors="replace").splitlines():
            if ":" in line and not line.startswith("#"):
                k, v = line.split(":", 1)
                out[k] = v
        return out

    def group_info(self, stream, group):
        rows = self.call("XINFO", "GROUPS", stream)
        for row in rows:
            d = {}
            for i in range(0, len(row), 2):
                k = row[i].decode() if isinstance(row[i], bytes) else row[i]
                v = row[i + 1]
                d[k] = v.decode() if isinstance(v, bytes) else v
            if d.get("name") == group:
                return d
        return None

    def stop(self):
        if self.proc is None:
            return
        try:
            self.proc.send_signal(signal.SIGTERM)
            self.proc.wait(timeout=5)
        except Exception:
            try:
                self.proc.kill()
                self.proc.wait(timeout=5)
            except Exception:
                pass
        self.proc = None

    def tail(self, n=30):
        try:
            with open(self.log, errors="replace") as f:
                return "".join(f.readlines()[-n:])
        except OSError:
            return ""


class MockMaster:
    """Minimal active-replica master that injects raw RREPLAY commands."""

    def __init__(self):
        self.uuid = str(uuid.uuid4())
        self.replid = "a" * 40
        self.mvcc = 100
        self.sock = None
        self.f = None
        self.connected = threading.Event()
        self.stop_event = threading.Event()
        self.send_lock = threading.Lock()
        self.srv = socket.create_server(("127.0.0.1", 0))
        self.srv.settimeout(0.2)
        self.port = self.srv.getsockname()[1]
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        while not self.stop_event.is_set():
            try:
                sock, _ = self.srv.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            sock.settimeout(5.0)
            f = sock.makefile("rb")
            try:
                while not self.stop_event.is_set():
                    cmd = read_resp(f)
                    op = cmd[0].decode().upper() if isinstance(cmd[0], bytes) else cmd[0].upper()
                    if op == "PING":
                        sock.sendall(b"+PONG\r\n")
                    elif op == "REPLCONF":
                        sub = cmd[1].decode().lower() if len(cmd) > 1 else ""
                        if sub == "capa":
                            sock.sendall(b"+OK active-replica\r\n")
                        elif sub == "uuid":
                            sock.sendall(("+" + self.uuid + "\r\n").encode())
                        else:
                            sock.sendall(b"+OK\r\n")
                    elif op == "CONFIG":
                        sock.sendall(b"*2\r\n$18\r\nrepl-diskless-load\r\n$8\r\ndisabled\r\n")
                    elif op == "PSYNC":
                        hdr = "+FULLRESYNC %s 0\r\n$%d\r\n" % (self.replid, len(EMPTY_RDB))
                        sock.sendall(hdr.encode() + EMPTY_RDB)
                        with self.send_lock:
                            self.sock = sock
                            self.f = f
                        self.connected.set()
                        break
                    else:
                        sock.sendall(b"+OK\r\n")
                # Keep socket open and drain REPLCONF ACK frames without invalidating BufferedReader.
                f.close()
                sock.settimeout(0.2)
                while not self.stop_event.is_set():
                    try:
                        data = sock.recv(4096)
                        if not data:
                            break
                    except socket.timeout:
                        continue
                    except OSError:
                        break
            except (EOFError, OSError, RuntimeError):
                pass
            finally:
                try:
                    f.close()
                except OSError:
                    pass
                try:
                    sock.close()
                except OSError:
                    pass

    def wait_connected(self, timeout=10.0):
        expect(self.connected.wait(timeout), "mock master did not complete PSYNC handshake")

    def inject_rreplay(self, inner_args, origin_uuid=None, db=0):
        origin = origin_uuid or str(uuid.uuid4())
        self.mvcc += 1
        payload = encode_cmd(*inner_args)
        frame = encode_cmd("RREPLAY", origin, payload, db, self.mvcc)
        with self.send_lock:
            expect(self.sock is not None, "mock master has no connected replica")
            self.sock.sendall(frame)
        return origin

    def close(self):
        self.stop_event.set()
        try:
            self.srv.close()
        except OSError:
            pass
        self.thread.join(timeout=2.0)


class RawReplica:
    """Connects to a KeyDB node as a replica and records decoded RREPLAY commands."""

    def __init__(self, node):
        self.c = Conn(node.port, timeout=5.0)
        self.c.cmd("REPLCONF", "listening-port", free_port())
        self.c.cmd("REPLCONF", "capa", "eof", "capa", "psync2", "capa", "activeExpire", "capa", "active-replica")
        self.c.cmd("REPLCONF", "uuid", str(uuid.uuid4()))
        reply = self.c.cmd("PSYNC", "?", -1)
        expect(reply.startswith("FULLRESYNC"), "unexpected PSYNC reply: %r" % reply)
        self._buf = self._skip_rdb()
        self.events = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._reader, daemon=True)
        self.thread.start()

    def _skip_rdb(self):
        line = self.c.f.readline()
        while line == b"\n":
            line = self.c.f.readline()
        if line.startswith(b"$EOF:"):
            mark = line[5:-2]
            buf = b""
            while not buf.endswith(mark):
                ch = self.c.f.read(1)
                if not ch:
                    raise EOFError("truncated EOF RDB")
                buf += ch
        else:
            n = int(line[1:])
            self.c.f.read(n)
        # Drain any bytes already buffered in BufferedReader, then switch to raw recv().
        self.c.sock.settimeout(0.05)
        try:
            buffered = self.c.f.read1(65536)
        except socket.timeout:
            buffered = b""
        self.c.f.close()
        return bytearray(buffered)

    def _try_parse_one(self, buf, pos=0):
        """Parse one RESP value starting at buf[pos]; return (val, new_pos) or None if incomplete."""
        nl = buf.find(b"\r\n", pos)
        if nl == -1:
            return None
        prefix = buf[pos:pos + 1]
        body = bytes(buf[pos + 1:nl])
        cur = nl + 2
        if prefix == b"+":
            return body.decode(errors="replace"), cur
        if prefix == b"-":
            return body.decode(errors="replace"), cur
        if prefix == b":":
            return int(body), cur
        if prefix == b"$":
            n = int(body)
            if n < 0:
                return None, cur
            if len(buf) < cur + n + 2:
                return None
            return bytes(buf[cur:cur + n]), cur + n + 2
        if prefix == b"*":
            n = int(body)
            if n < 0:
                return None, cur
            items = []
            for _ in range(n):
                parsed = self._try_parse_one(buf, cur)
                if parsed is None:
                    return None
                val, cur = parsed
                items.append(val)
            return items, cur
        raise RuntimeError("unexpected RESP prefix in replica stream: %r" % bytes(buf[pos:pos + 16]))

    def _reader(self):
        self.c.sock.settimeout(0.2)
        while not self._stop.is_set():
            while True:
                parsed = self._try_parse_one(self._buf, 0)
                if parsed is None:
                    break
                cmd, end = parsed
                del self._buf[:end]
                if not isinstance(cmd, list) or not cmd:
                    continue
                op = cmd[0].decode(errors="replace").upper() if isinstance(cmd[0], bytes) else str(cmd[0]).upper()
                if op == "RREPLAY" and len(cmd) >= 3:
                    origin = cmd[1].decode(errors="replace") if isinstance(cmd[1], bytes) else cmd[1]
                    inner = parse_single_resp(cmd[2])
                    # Active replicas forward an incoming RREPLAY wrapped inside another RREPLAY.
                    while isinstance(inner, list) and len(inner) >= 3:
                        iop = inner[0].decode(errors="replace").upper() if isinstance(inner[0], bytes) else str(inner[0]).upper()
                        if iop != "RREPLAY":
                            break
                        origin = inner[1].decode(errors="replace") if isinstance(inner[1], bytes) else str(inner[1])
                        inner = parse_single_resp(inner[2])
                    inner_decoded = [
                        x.decode(errors="replace") if isinstance(x, bytes) else x
                        for x in inner
                    ]
                    with self._lock:
                        self.events.append((origin, inner_decoded))
            try:
                chunk = self.c.sock.recv(65536)
                if not chunk:
                    return
                self._buf.extend(chunk)
            except socket.timeout:
                continue
            except OSError:
                return

    def snapshot(self):
        with self._lock:
            return list(self.events)

    def clear(self):
        with self._lock:
            self.events.clear()

    def close(self):
        self._stop.set()
        self.c.close()
        self.thread.join(timeout=2.0)


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def wait_for(what, fn, timeout=10.0, interval=0.05):
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            if fn():
                return
        except (OSError, RuntimeError, EOFError, AssertionError) as e:
            last_err = e
        time.sleep(interval)
    detail = " (%s)" % last_err if last_err else ""
    raise AssertionError("timeout waiting for %s%s" % (what, detail))


def start_blocked_reader(node, args):
    result = {}
    ready = threading.Event()

    def worker():
        c = Conn(node.port, timeout=10.0)
        try:
            c.send(*args)
            ready.set()
            result["reply"] = c.recv()
        except Exception as e:
            result["error"] = e
        finally:
            c.close()

    t = threading.Thread(target=worker, daemon=True)
    t.start()
    ready.wait(2.0)
    # Give the server a brief window to register the client in blocking_keys.
    time.sleep(0.15)
    return t, result


def case_block_no_noack(server, workdir):
    """3-node active-replica ring: peer XADD waking XREADGROUP BLOCK replicates PEL + last-delivered-id."""
    a = Node(server, workdir, "ring-a")
    b = Node(server, workdir, "ring-b")
    c = Node(server, workdir, "ring-c")
    nodes = [a, b, c]
    try:
        a.write_conf([b.port, c.port])
        b.write_conf([a.port, c.port])
        c.write_conf([a.port, b.port])
        for n in nodes:
            n.start()
        for n in nodes:
            wait_for("%s master links up" % n.name, lambda n=n: n.info("replication").get("master_link_status") == "up" or int(n.info("replication").get("connected_slaves", 0)) == 2, 15.0)
        wait_for("ring full mesh", lambda: all(int(n.info("replication").get("connected_slaves", 0)) == 2 for n in nodes), 15.0)

        a.call("XGROUP", "CREATE", "s1", "g1", "0", "MKSTREAM")
        for n in nodes:
            wait_for("group g1 on %s" % n.name, lambda n=n: n.group_info("s1", "g1") is not None, 10.0)

        # Block consumer c1 on node B.
        t, res = start_blocked_reader(b, ("XREADGROUP", "GROUP", "g1", "c1", "BLOCK", "5000", "COUNT", "10", "STREAMS", "s1", ">"))

        # Write XADD on node A -> arrives at B via RREPLAY.
        entry_id = a.call("XADD", "s1", "*", "k", "v1").decode()
        t.join(timeout=6.0)
        expect("error" not in res, "blocked reader error: %r" % res.get("error"))
        expect(res.get("reply") is not None, "blocked reader timed out on B")
        delivered_id = res["reply"][0][1][0][0].decode()
        expect(delivered_id == entry_id, "unexpected delivered ID %r != %r" % (delivered_id, entry_id))

        # Both last-delivered-id and pending (PEL) must replicate to A and C.
        for n in nodes:
            wait_for(
                "last-delivered-id and pending on %s" % n.name,
                lambda n=n: (
                    (gi := n.group_info("s1", "g1")) is not None
                    and gi["last-delivered-id"] == entry_id
                    and gi["pending"] == 1
                ),
                timeout=5.0,
            )
            pend = n.call("XPENDING", "s1", "g1")
            expect(pend[0] == 1, "%s: expected 1 pending entry, got %r" % (n.name, pend))
            expect(pend[3][0][0].decode() == "c1", "%s: expected consumer c1, got %r" % (n.name, pend))

        # XACK from node C must clear PEL on all nodes.
        expect(c.call("XACK", "s1", "g1", entry_id) == 1, "XACK on C did not ack entry")
        for n in nodes:
            wait_for(
                "pending == 0 on %s" % n.name,
                lambda n=n: n.group_info("s1", "g1")["pending"] == 0,
                timeout=5.0,
            )
    finally:
        for n in nodes:
            n.stop()


def cmd_index(events, name):
    for i, (_, inner) in enumerate(events):
        if not inner:
            continue
        op = inner[0].upper()
        if op == name:
            return i
        if name.startswith("XGROUP ") and op == "XGROUP" and len(inner) > 1:
            if (op + " " + inner[1].upper()) == name:
                return i
    return None


def case_block_noack_order(server, workdir):
    """RREPLAY XADD waking NOACK blocked XREADGROUP emits XADD before XGROUP CREATECONSUMER/SETID."""
    master = MockMaster()
    node = Node(server, workdir, "noack-order")
    replica = None
    try:
        node.write_conf([master.port])
        node.start()
        master.wait_connected()
        replica = RawReplica(node)

        node.call("XGROUP", "CREATE", "s2", "g2", "0", "MKSTREAM")
        wait_for("XGROUP CREATE forwarded", lambda: cmd_index(replica.snapshot(), "XGROUP CREATE") is not None, 5.0)
        replica.clear()

        t, res = start_blocked_reader(
            node,
            ("XREADGROUP", "GROUP", "g2", "c_noack", "NOACK", "BLOCK", "5000", "COUNT", "10", "STREAMS", "s2", ">"),
        )

        entry_id = "1700000000001-0"
        master.inject_rreplay(("XADD", "s2", entry_id, "k", "v1"))
        t.join(timeout=6.0)
        expect("error" not in res, "NOACK reader error: %r" % res.get("error"))
        expect(res.get("reply") is not None, "NOACK reader timed out")

        wait_for(
            "XADD, CREATECONSUMER and SETID on raw replica",
            lambda: (
                (ev := replica.snapshot())
                and cmd_index(ev, "XADD") is not None
                and cmd_index(ev, "XGROUP CREATECONSUMER") is not None
                and cmd_index(ev, "XGROUP SETID") is not None
            ),
            timeout=5.0,
        )
        ev = replica.snapshot()
        i_xadd = cmd_index(ev, "XADD")
        i_cc = cmd_index(ev, "XGROUP CREATECONSUMER")
        i_setid = cmd_index(ev, "XGROUP SETID")
        expect(i_xadd < i_cc, "XGROUP CREATECONSUMER emitted before RREPLAY XADD: %r" % (ev,))
        expect(i_xadd < i_setid, "XGROUP SETID emitted before RREPLAY XADD: %r" % (ev,))
    finally:
        if replica:
            replica.close()
        node.stop()
        master.close()


def case_xclaim_missing_echo(server, workdir):
    """RREPLAY XCLAIM ... LASTID for a missing entry updates last-delivered-id without echoing XGROUP SETID."""
    master = MockMaster()
    node = Node(server, workdir, "xclaim-echo")
    replica = None
    try:
        node.write_conf([master.port])
        node.start()
        master.wait_connected()
        replica = RawReplica(node)

        node.call("XGROUP", "CREATE", "s3", "g3", "0", "MKSTREAM")
        wait_for("XGROUP CREATE forwarded", lambda: cmd_index(replica.snapshot(), "XGROUP CREATE") is not None, 5.0)
        replica.clear()

        target_id = "1700000000009-0"
        origin = master.inject_rreplay((
            "XCLAIM", "s3", "g3", "c1", "0", target_id,
            "TIME", "1700000000009", "RETRYCOUNT", "1",
            "FORCE", "JUSTID", "LASTID", target_id,
        ))
        wait_for(
            "last-delivered-id updated from RREPLAY XCLAIM",
            lambda: node.group_info("s3", "g3")["last-delivered-id"] == target_id,
            timeout=5.0,
        )
        wait_for(
            "original RREPLAY XCLAIM forwarded",
            lambda: any(o == origin and inner[0].upper() == "XCLAIM" for o, inner in replica.snapshot()),
            timeout=5.0,
        )
        # Allow any spurious echo to flush.
        time.sleep(0.3)
        ev = replica.snapshot()
        echoed = [
            (o, inner) for o, inner in ev
            if inner and inner[0].upper() == "XGROUP" and len(inner) > 1 and inner[1].upper() == "SETID"
        ]
        expect(not echoed, "unexpected XGROUP SETID echo from RREPLAY XCLAIM: %r" % (echoed,))
    finally:
        if replica:
            replica.close()
        node.stop()
        master.close()


def case_blpop_bzpopmin_order(server, workdir):
    """RREPLAY RPUSH/ZADD waking BLPOP/BZPOPMIN emits the origin write before LPOP/ZPOPMIN."""
    master = MockMaster()
    node = Node(server, workdir, "list-zset-order")
    replica = None
    try:
        node.write_conf([master.port])
        node.start()
        master.wait_connected()
        replica = RawReplica(node)

        t_list, r_list = start_blocked_reader(node, ("BLPOP", "mylist", "5"))
        t_zset, r_zset = start_blocked_reader(node, ("BZPOPMIN", "myzset", "5"))

        master.inject_rreplay(("RPUSH", "mylist", "v1"))
        master.inject_rreplay(("ZADD", "myzset", "1", "m1"))

        t_list.join(timeout=6.0)
        t_zset.join(timeout=6.0)
        expect("error" not in r_list and r_list.get("reply") == [b"mylist", b"v1"], "BLPOP failed: %r" % r_list)
        expect("error" not in r_zset and r_zset.get("reply") is not None, "BZPOPMIN failed: %r" % r_zset)

        wait_for(
            "RPUSH, LPOP, ZADD and ZPOPMIN on raw replica",
            lambda: (
                (ev := replica.snapshot())
                and cmd_index(ev, "RPUSH") is not None
                and cmd_index(ev, "LPOP") is not None
                and cmd_index(ev, "ZADD") is not None
                and cmd_index(ev, "ZPOPMIN") is not None
            ),
            timeout=5.0,
        )
        ev = replica.snapshot()
        expect(cmd_index(ev, "RPUSH") < cmd_index(ev, "LPOP"), "LPOP emitted before RREPLAY RPUSH: %r" % (ev,))
        expect(cmd_index(ev, "ZADD") < cmd_index(ev, "ZPOPMIN"), "ZPOPMIN emitted before RREPLAY ZADD: %r" % (ev,))
    finally:
        if replica:
            replica.close()
        node.stop()
        master.close()


CASES = {
    "block-no-noack": case_block_no_noack,
    "block-noack-order": case_block_noack_order,
    "xclaim-missing-echo": case_xclaim_missing_echo,
    "blpop-bzpopmin-order": case_blpop_bzpopmin_order,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True, help="path to keydb-server binary")
    ap.add_argument("--only", action="append", choices=sorted(CASES), help="run only selected case(s)")
    args = ap.parse_args()

    selected = args.only or list(CASES)
    workdir = tempfile.mkdtemp(prefix="keydb-xreadgroup-block-")
    failures = []
    try:
        for name in selected:
            try:
                CASES[name](os.path.abspath(args.server), workdir)
                print("PASS: %s" % name)
            except Exception as e:
                print("FAIL: %s: %s" % (name, e))
                failures.append((name, e))
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    if failures:
        print("RESULT: FAIL (%d/%d failed)" % (len(failures), len(selected)))
        return 1
    print("RESULT: PASS (%d/%d)" % (len(selected), len(selected)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
