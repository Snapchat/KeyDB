#!/usr/bin/env python3
"""Deterministic regression test for replication backlog full-ring bugs.

Reproduces two related defects in KeyDB's circular replication backlog:
  1. writeToClient() infinite loop under repl_backlog_lock + c->lock when a
     replica's unread bytes equal exact repl_backlog_size (repl_end_idx ==
     repl_curr_idx while repl_curr_off != repl_end_off), causing
     connWrite(..., 0) to return 0 forever.
  2. trimReplicationBacklog() premature shrink when a freshly synced replica
     starts at offset 0 (repl_lowest_off == 0 bypassed `repl_lowest_off > 0`),
     shrinking the active backlog during serverCron() even with megabytes of
     untransmitted data pending.

Usage:
  tests/regression/repro_repl_backlog_full_ring.py --server path/to/keydb-server
Exit code 0 = pass, 1 = regression.
"""

import argparse
import ctypes
import glob
import os
import resource
import shutil
import signal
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


def find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def parse_info(raw):
    text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
    res = {}
    for line in text.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            res[k.strip()] = v.strip()
    return res


def parse_slave_offset(info):
    s0 = info.get("slave0", "")
    for part in s0.split(","):
        if part.startswith("offset="):
            return int(part.split("=", 1)[1])
    return None


class Node:
    def __init__(self, server, workdir, name, extra_conf=None, enable_core=False):
        self.server = server
        self.dir = os.path.join(workdir, name)
        os.makedirs(self.dir, exist_ok=True)
        self.port = find_free_port()
        self.name = name
        self.conf = os.path.join(workdir, name + ".conf")
        self.log = os.path.join(workdir, name + ".log")
        self.enable_core = enable_core
        lines = [
            f"port {self.port}",
            "bind 127.0.0.1",
            "protected-mode no",
            f"dir {self.dir}",
            "save \"\"",
            "appendonly no",
            "server-threads 1",
            "client-output-buffer-limit replica 0 0 0",
            "repl-backlog-size 65536",
            "loglevel notice",
        ]
        if extra_conf:
            lines.extend(extra_conf)
        with open(self.conf, "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        self.proc = None
        self.log_fp = None

    def start(self):
        self.log_fp = open(self.log, "wb")

        def preexec():
            if self.enable_core:
                try:
                    resource.setrlimit(
                        resource.RLIMIT_CORE,
                        (resource.RLIM_INFINITY, resource.RLIM_INFINITY),
                    )
                except Exception:
                    pass

        self.proc = subprocess.Popen(
            [self.server, self.conf],
            cwd=self.dir,
            stdout=self.log_fp,
            stderr=subprocess.STDOUT,
            preexec_fn=preexec,
        )
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"{self.name} exited early rc={self.proc.returncode}\n"
                    + self.read_log()
                )
            try:
                c = Resp(self.port, timeout=1.0)
                if c.cmd("PING") == "PONG":
                    c.close()
                    return
                c.close()
            except Exception:
                time.sleep(0.05)
        raise RuntimeError(f"{self.name} failed to start on port {self.port}")

    def read_log(self):
        try:
            with open(self.log, "r", encoding="utf-8", errors="replace") as f:
                return f.read()
        except Exception:
            return ""

    def stop(self):
        if self.proc is not None:
            try:
                os.kill(self.proc.pid, signal.SIGCONT)
            except OSError:
                pass
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=3)
            self.proc = None
        if self.log_fp is not None:
            try:
                self.log_fp.close()
            except Exception:
                pass
            self.log_fp = None


def dump_hang_stack(master, dump_mode):
    pid = master.proc.pid
    print(f"=== HANG DETECTED on {master.name} pid={pid} ===", flush=True)
    ps_t = subprocess.run(
        ["ps", "-Lp", str(pid), "-o", "pid,tid,stat,pcpu,comm,wchan:32"],
        capture_output=True, text=True, check=False,
    )
    print(ps_t.stdout, flush=True)

    best_tid = pid
    best_cpu = -1.0
    for line in ps_t.stdout.splitlines()[1:]:
        parts = line.split()
        if len(parts) >= 4:
            try:
                cpu = float(parts[3])
                if cpu > best_cpu:
                    best_cpu = cpu
                    best_tid = int(parts[1])
            except ValueError:
                pass

    if dump_mode == "core":
        try:
            cp = open("/proc/sys/kernel/core_pattern").read().strip()
            print(f"core_pattern={cp}", flush=True)
        except Exception:
            pass
        os.kill(pid, signal.SIGQUIT)
        try:
            master.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            master.proc.kill()
            master.proc.wait(timeout=3)
        cores = sorted(glob.glob(os.path.join(master.dir, "core*")))
        print(f"cores_found={cores}", flush=True)
        if cores:
            g = subprocess.run(
                [
                    "gdb", "-batch",
                    "-ex", "set pagination off",
                    "-ex", "info threads",
                    "-ex", "thread apply all bt",
                    "-ex", "thread apply all bt full",
                    master.server, cores[0],
                ],
                capture_output=True, text=True, check=False,
            )
            print(g.stdout, flush=True)
            if g.stderr:
                print("gdb stderr:\n" + g.stderr, flush=True)
            return

    if dump_mode in ("sigsegv", "core") and master.proc.poll() is None:
        print(
            f"Sending SIGSEGV via tgkill(pid={pid}, tid={best_tid}, cpu={best_cpu})",
            flush=True,
        )
        libc = ctypes.CDLL("libc.so.6")
        sys_tgkill = 234 if os.uname().machine in ("x86_64", "amd64") else 131
        libc.syscall(sys_tgkill, pid, best_tid, signal.SIGSEGV)
        try:
            master.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            master.proc.kill()
            master.proc.wait(timeout=3)
        print("=== master log after SIGSEGV ===", flush=True)
        print(master.read_log(), flush=True)


def wait_replica_online(master, replica, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        c = Resp(replica.port, timeout=2.0)
        rinfo = parse_info(c.cmd("INFO", "replication"))
        c.close()
        if rinfo.get("role") == "slave" and rinfo.get("master_link_status") == "up":
            mc = Resp(master.port, timeout=2.0)
            minfo = parse_info(mc.cmd("INFO", "replication"))
            mc.close()
            if minfo.get("connected_slaves") == "1" and "state=online" in minfo.get("slave0", ""):
                return minfo
        time.sleep(0.05)
    raise RuntimeError("replica did not reach online state")


def run_scenario_full_ring_write(server, workdir, dump_mode=None):
    master = Node(
        server,
        workdir,
        "s1-master",
        extra_conf=["repl-backlog-size 16777216"],
        enable_core=(dump_mode == "core"),
    )
    replica = Node(server, workdir, "s1-replica")
    try:
        master.start()
        replica.start()
        rc = Resp(replica.port)
        rc.cmd("REPLICAOF", "127.0.0.1", str(master.port))
        rc.close()
        wait_replica_online(master, replica)

        # Advance offset past 0 so this test specifically exercises CONFIG SET
        # creating an exact full ring independently of offset==0.
        mc = Resp(master.port)
        mc.cmd("SET", "warmup", "ok")
        mc.close()
        time.sleep(0.2)

        # Pause replica and saturate kernel TCP send+recv buffers so
        # replica->repl_curr_off stops advancing on the master.
        os.kill(replica.proc.pid, signal.SIGSTOP)
        mc = Resp(master.port, timeout=10.0)
        payload = b"X" * (1024 * 1024)
        for i in range(12):
            mc.cmd("SET", f"big:{i}", payload)
        # Wait briefly so any partial writeToClient() hits EAGAIN and stops.
        time.sleep(0.3)
        # Now send one more small command while the socket is completely full.
        # replicationEndBatch() sets repl_lowest_off = replica->repl_curr_off
        # AFTER repl_curr_off has stopped moving, so earliest_off == repl_curr_off!
        mc.cmd("SET", "after_full", "1")
        # Shrink repl-backlog-size below pending bytes -> resizeReplicationBacklog()
        # clamps repl_backlog_size = master_repl_offset - earliest_off
        # == replica->repl_end_off - replica->repl_curr_off -> repl_end_idx == repl_curr_idx!
        mc.cmd("CONFIG", "SET", "repl-backlog-size", "16384")
        info = parse_info(mc.cmd("INFO", "replication"))
        mc.close()

        bl_size = int(info["repl_backlog_size"])
        bl_hist = int(info["repl_backlog_histlen"])
        if bl_size != bl_hist or bl_size <= 16384:
            raise RuntimeError(
                f"failed to establish exact full ring: repl_backlog_size={bl_size} "
                f"repl_backlog_histlen={bl_hist}"
            )

        # Resume replica: master writeToClient() wakes on AE_WRITABLE with
        # repl_curr_idx == 0 and repl_end_idx == 0 (full ring). Without the fix,
        # writeToClient() spins forever calling connWrite(..., 0) under
        # repl_backlog_lock + c->lock.
        os.kill(replica.proc.pid, signal.SIGCONT)

        time.sleep(0.5)
        try:
            mc = Resp(master.port, timeout=4.0)
            pong = mc.cmd("PING")
            assert pong == "PONG", f"unexpected PING reply: {pong}"
            mc.close()
        except Exception as e:
            if dump_mode:
                time.sleep(1.5)
                dump_hang_stack(master, dump_mode)
            raise RuntimeError(
                f"Scenario 1 FAILED: master hung after resuming replica on full ring "
                f"(bl_size={bl_size}, bl_hist={bl_hist}): {e}"
            )

        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            mc = Resp(master.port, timeout=3.0)
            minfo = parse_info(mc.cmd("INFO", "replication"))
            mc.close()
            if parse_slave_offset(minfo) == int(minfo["master_repl_offset"]):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("Scenario 1 FAILED: replica did not catch up after full ring")

        rc = Resp(replica.port, timeout=5.0)
        assert rc.cmd("GET", "after_full") == b"1"
        for i in range(12):
            v = rc.cmd("STRLEN", f"big:{i}")
            if v != 1024 * 1024:
                raise RuntimeError(f"Scenario 1 FAILED: replica big:{i} len={v}")
        rc.close()
        print(
            f"PASS: Scenario 1 (full-ring writeToClient drain, bl_size={bl_size}==bl_hist)",
            flush=True,
        )
    finally:
        replica.stop()
        master.stop()


def run_scenario_trim_at_zero_offset(server, workdir):
    master = Node(server, workdir, "s2-master", extra_conf=["repl-backlog-size 1048576"])
    replica = Node(server, workdir, "s2-replica")
    try:
        master.start()
        replica.start()
        rc = Resp(replica.port)
        rc.cmd("REPLICAOF", "127.0.0.1", str(master.port))
        rc.close()
        minfo = wait_replica_online(master, replica)
        assert int(minfo["master_repl_offset"]) == 0

        # Pause replica at offset 0 and send ONE large SET (16 MiB) so
        # replicationEndBatch() sets repl_lowest_off = 0 (never updated by
        # writeToClient). Sleep 0.6s across multiple serverCron ticks (hz 10):
        # without the repl_lowest_off >= 0 fix, trimReplicationBacklog()
        # bypasses `repl_lowest_off > 0` and prematurely reclaims the active
        # backlog!
        os.kill(replica.proc.pid, signal.SIGSTOP)
        mc = Resp(master.port, timeout=15.0)
        mc.cmd("SET", "zero_big", b"Z" * (16 * 1024 * 1024))
        # replicationCron() runs at 1 Hz; sleep 1.6s to guarantee at least one
        # trimReplicationBacklog() tick while repl_lowest_off == 0.
        time.sleep(1.6)
        info = parse_info(mc.cmd("INFO", "replication"))
        mc.close()

        bl_size = int(info["repl_backlog_size"])
        bl_hist = int(info["repl_backlog_histlen"])
        log_text = master.read_log()
        if "Reclaiming " in log_text:
            raise RuntimeError(
                f"Scenario 2 FAILED: trimReplicationBacklog prematurely reclaimed "
                f"active backlog at offset 0 (bl_size={bl_size}, bl_hist={bl_hist})"
            )

        os.kill(replica.proc.pid, signal.SIGCONT)
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            mc = Resp(master.port, timeout=3.0)
            minfo = parse_info(mc.cmd("INFO", "replication"))
            mc.close()
            if parse_slave_offset(minfo) == int(minfo["master_repl_offset"]):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("Scenario 2 FAILED: replica did not catch up")

        rc = Resp(replica.port, timeout=5.0)
        assert rc.cmd("STRLEN", "zero_big") == 16 * 1024 * 1024
        rc.close()
        print(
            f"PASS: Scenario 2 (trimReplicationBacklog respects repl_lowest_off == 0, "
            f"bl_size={bl_size} > bl_hist={bl_hist})",
            flush=True,
        )
    finally:
        replica.stop()
        master.stop()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--server", required=True, help="Path to keydb-server binary")
    p.add_argument("--keep", action="store_true", help="Keep temporary workdir")
    p.add_argument(
        "--dump-stack-on-hang",
        choices=["core", "sigsegv"],
        default=None,
        help="Capture stack trace if Scenario 1 hangs",
    )
    p.add_argument(
        "--scenario",
        choices=["all", "1", "2"],
        default="all",
        help="Run a specific scenario or all",
    )
    args = p.parse_args()

    workdir = tempfile.mkdtemp(prefix="keydb-repl-full-ring-")
    try:
        if args.scenario in ("all", "1"):
            run_scenario_full_ring_write(args.server, workdir, dump_mode=args.dump_stack_on_hang)
        if args.scenario in ("all", "2"):
            run_scenario_trim_at_zero_offset(args.server, workdir)
        print("PASS: replication backlog full-ring and zero-offset trim tests", flush=True)
    finally:
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)
        else:
            print(f"workdir kept at {workdir}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAIL: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
