#!/usr/bin/env python3
"""Deterministic regression test for KeyDB 6.3.4 clients_timeout_table UAF.

Root cause in upstream KeyDB v6.3.4:
  unblockClient() (src/blocked.cpp) called unblockClientWaitingData(c) before
  removeClientFromTimeoutTable(c).  unblockClientWaitingData() cleared
  c->bpop.timeout = 0, so removeClientFromTimeoutTable() looked up [0][c]
  instead of [timeout][c] in g_pserver->clients_timeout_table, silently failing
  to remove the entry while clearing CLIENT_IN_TO_TABLE.

  Consequences:
  1. Every non-timeout unblock of XREAD/XREADGROUP BLOCK, BLPOP/BRPOP,
     BZPOPMIN/BZPOPMAX or module key-blocking leaked [timeout][c] in
     clients_timeout_table until timeout expiry (visible as
     clients_in_timeout_table >> blocked_clients in INFO clients).
  2. If the client disconnected before timeout expiry (either while blocked or
     after waking up early), freeClient() destroyed c->lock and deleted c while
     [timeout][c] stayed in clients_timeout_table.  When the timeout expired,
     handleBlockedClientsTimeout() acquired c->lock on freed/reused memory
     while holding global lock g_lock, hanging the entire server forever
     (under BOTH server-threads 1 and server-threads 2).

Usage: tests/regression/repro_timeout_table_uaf.py --server path/to/keydb-server [--keep]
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
    def __init__(self, port, timeout=5.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.f = self.sock.makefile("rb")
        self.port = port

    def send_cmd(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for arg in args:
            if not isinstance(arg, bytes):
                arg = str(arg).encode()
            out.append(b"$%d\r\n" % len(arg))
            out.append(arg)
            out.append(b"\r\n")
        self.sock.sendall(b"".join(out))

    def cmd(self, *args):
        self.send_cmd(*args)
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
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class Node:
    def __init__(self, server, workdir, port, name, threads):
        self.dir = os.path.join(workdir, name)
        os.makedirs(self.dir)
        self.port = port
        self.name = name
        self.threads = threads
        self.conf = os.path.join(workdir, name + ".conf")
        self.log = os.path.join(workdir, name + ".log")
        with open(self.conf, "w") as f:
            f.write(
                "port {port}\n"
                "dir {dir}\n"
                "daemonize no\n"
                "server-threads {threads}\n"
                "save \"\"\n"
                "appendonly no\n"
                "logfile {log}\n".format(
                    port=port, dir=self.dir, threads=threads, log=self.log
                )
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

    def cli(self, timeout=5.0):
        return Resp(self.port, timeout=timeout)

    def log_tail(self, lines=40):
        try:
            with open(self.log, "rb") as f:
                return b"".join(f.readlines()[-lines:]).decode(errors="replace")
        except OSError:
            return ""

    def log_text(self):
        try:
            with open(self.log, "rb") as f:
                return f.read().decode(errors="replace")
        except OSError:
            return ""

    def client_counts(self):
        c = self.cli()
        try:
            info = c.cmd("info", "clients").decode()
        finally:
            c.close()
        blocked = in_to = None
        for line in info.splitlines():
            if line.startswith("blocked_clients:"):
                blocked = int(line.split(":", 1)[1])
            elif line.startswith("clients_in_timeout_table:"):
                in_to = int(line.split(":", 1)[1])
        if blocked is None or in_to is None:
            raise AssertionError("missing fields in INFO clients:\n%s" % info)
        return blocked, in_to


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def wait_counts(node, want_blocked, want_in_to, timeout=3.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = node.client_counts()
        if last == (want_blocked, want_in_to):
            return
        time.sleep(0.02)
    raise AssertionError(
        "%s: expected (blocked=%d, in_timeout_table=%d), got %r"
        % (node.name, want_blocked, want_in_to, last)
    )


def scenario_xreadgroup_early_wakeup(node):
    """Verify XREADGROUP BLOCK unblocked by XADD leaves 0 entries in timeout table."""
    ctrl = node.cli()
    reader = node.cli()
    try:
        ctrl.cmd("del", "s:wake")
        ctrl.cmd("xgroup", "create", "s:wake", "grp", "$", "mkstream")

        for i in range(20):
            reader.send_cmd(
                "xreadgroup", "group", "grp", "c1",
                "block", "60000", "streams", "s:wake", ">",
            )
            wait_counts(node, 1, 1)
            ctrl.cmd("xadd", "s:wake", "*", "seq", str(i))
            reply = reader.read()
            expect(reply is not None and len(reply) == 1, "expected stream reply, got %r" % (reply,))
            wait_counts(node, 0, 0)
    finally:
        reader.close()
        ctrl.close()


def scenario_disconnect_uaf_stress(node):
    """Exact production UAF repro: block with short timeout, wakeup/disconnect,
    churn jemalloc buffers with RESP payloads, wait past timeout, verify alive."""
    ctrl = node.cli()
    try:
        ctrl.cmd("del", "s:uaf")
        ctrl.cmd("xgroup", "create", "s:uaf", "grp", "$", "mkstream")

        # Half disconnect WHILE blocked, half wake up via XADD then disconnect
        # before the 800ms timeout fires.
        for i in range(120):
            r = node.cli()
            r.send_cmd(
                "xreadgroup", "group", "grp", "c%d" % i,
                "block", "800", "streams", "s:uaf", ">",
            )
            if i % 2 == 0:
                # Wait briefly until blocked, then wake up early and drop socket
                wait_counts(node, 1, 1)
                ctrl.cmd("xadd", "s:uaf", "*", "k", str(i))
                _ = r.read()
                r.close()
            else:
                # Disconnect while still blocked in clients_timeout_table
                wait_counts(node, 1, 1)
                r.close()
            wait_counts(node, 0, 0)

        # Allocate and churn RESP buffers + new client structs to maximize
        # jemalloc reuse of freed client memory with RESP-shaped payloads.
        churners = [node.cli() for _ in range(16)]
        try:
            payload = ("\r\n$1\r\n" * 4096).encode()
            for j, ch in enumerate(churners):
                ch.cmd("set", "churn:%d" % j, payload)
                ch.cmd("get", "churn:%d" % j)
            # Wait well past the 800ms timeout so handleBlockedClientsTimeout()
            # would visit any leaked dangling client* pointers.
            time.sleep(1.3)
            for ch in churners:
                expect(ch.cmd("ping") == "PONG", "server stopped responding after timeout window")
        finally:
            for ch in churners:
                ch.close()

        wait_counts(node, 0, 0)
        expect(ctrl.cmd("ping") == "PONG", "ctrl ping failed after UAF stress")
    finally:
        ctrl.close()


def scenario_blpop_bzpop_and_real_timeout(node):
    """Check BLPOP, BZPOPMIN (early wakeup, disconnect, real timeout) and WAIT + KEYS."""
    ctrl = node.cli()
    try:
        # 1) BLPOP early wakeup
        c = node.cli()
        c.send_cmd("blpop", "list:test", "60")
        wait_counts(node, 1, 1)
        ctrl.cmd("rpush", "list:test", "item1")
        expect(c.read() == [b"list:test", b"item1"], "BLPOP reply mismatch")
        wait_counts(node, 0, 0)

        # 2) BLPOP disconnect while blocked
        c.send_cmd("blpop", "list:test", "60")
        wait_counts(node, 1, 1)
        c.close()
        wait_counts(node, 0, 0)

        # 3) BLPOP actual timeout expiry
        c = node.cli()
        c.send_cmd("blpop", "list:test", "0.2")
        wait_counts(node, 1, 1)
        expect(c.read() is None, "BLPOP timeout should return nil")
        wait_counts(node, 0, 0)

        # 4) BZPOPMIN early wakeup + disconnect while blocked
        c.send_cmd("bzpopmin", "zset:test", "60")
        wait_counts(node, 1, 1)
        ctrl.cmd("zadd", "zset:test", "1", "m1")
        expect(c.read() == [b"zset:test", b"m1", b"1"], "BZPOPMIN reply mismatch")
        wait_counts(node, 0, 0)

        c.send_cmd("bzpopmin", "zset:test", "60")
        wait_counts(node, 1, 1)
        c.close()
        wait_counts(node, 0, 0)

        # 5) WAIT (with timeout) followed by KEYS * (which may use BLOCKED_ASYNC)
        c = node.cli()
        try:
            ctrl.cmd("set", "wait:k", "v")
            c.cmd("wait", "1", "100")
            wait_counts(node, 0, 0)
            keys = c.cmd("keys", "*")
            expect(isinstance(keys, list), "KEYS * after WAIT failed: %r" % (keys,))
            wait_counts(node, 0, 0)
        finally:
            c.close()
    finally:
        ctrl.close()


def run_for_threads(server, workdir, port, threads):
    node = Node(server, workdir, port, "t%d" % threads, threads)
    node.start()
    try:
        scenario_xreadgroup_early_wakeup(node)
        scenario_disconnect_uaf_stress(node)
        scenario_blpop_bzpop_and_real_timeout(node)
        log = node.log_text()
        expect("ASSERTION FAILED" not in log, "t%d: ASSERTION FAILED in log:\n%s" % (threads, node.log_tail()))
        expect(
            "scanning clients_timeout_table" not in log,
            "t%d: defensive fallback scan triggered unexpectedly:\n%s" % (threads, node.log_tail()),
        )
    finally:
        node.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True, help="path to keydb-server")
    ap.add_argument("--base-port", type=int, default=27301)
    ap.add_argument("--keep", action="store_true", help="keep the temporary directory")
    args = ap.parse_args()

    workdir = tempfile.mkdtemp(prefix="keydb-timeout-uaf-")
    try:
        for idx, threads in enumerate((1, 2)):
            run_for_threads(args.server, workdir, args.base_port + idx, threads)
    except Exception as exc:
        print("FAIL: %s" % exc)
        for name in ("t1", "t2"):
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
    print("PASS: clients_timeout_table stays leak-free and UAF-free under server-threads 1 and 2")
    return 0


if __name__ == "__main__":
    sys.exit(main())
