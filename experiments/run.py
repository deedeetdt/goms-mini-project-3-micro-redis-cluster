#!/usr/bin/env python3
"""Measure the release binaries on loopback; only manages its own child processes."""
import argparse
import concurrent.futures
import contextlib
import csv
from datetime import datetime, timezone
import gzip
import hashlib
import math
import os
import platform
import random
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target" / "release"
RESULTS = ROOT / "experiments" / "results"
VNODES = 64
KEYS = 6000
VALUE = b"m" * 512


def address(port):
    return f"127.0.0.1:{port}"


class Client:
    """One persistent connection, one outstanding request, only required RESP shapes."""
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=15)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.stream = self.sock.makefile("rb")

    def close(self):
        self.stream.close()
        self.sock.close()

    def command(self, *args):
        args = [a.encode() if isinstance(a, str) else a for a in args]
        pieces = [f"*{len(args)}\r\n".encode()]
        for a in args:
            pieces.extend([f"${len(a)}\r\n".encode(), a, b"\r\n"])
        self.sock.sendall(b"".join(pieces))
        head = self.stream.readline()
        if head[:1] in (b"+", b":"):
            return head[1:-2]
        if head.startswith(b"$"):
            size = int(head[1:])
            if size == -1:
                return None
            data = self.stream.read(size)
            if self.stream.read(2) != b"\r\n":
                raise RuntimeError("truncated bulk reply")
            return data
        raise RuntimeError(f"unexpected reply {head!r}")


class Cluster:
    def __init__(self, base, log_dir):
        self.base = base
        self.log_dir = Path(log_dir)
        self.procs = []

    def launch(self, role, port, *extra):
        with (self.log_dir / f"{role}-{port}.log").open("ab") as log:
            p = subprocess.Popen([BIN / role, "--listen", address(port), *extra],
                                 stdout=log, stderr=log)
        self.procs.append(p)
        for _ in range(250):
            if p.poll() is not None:
                raise RuntimeError((self.log_dir / f"{role}-{port}.log").read_text())
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=.1):
                    return
            except OSError:
                time.sleep(.02)
        raise RuntimeError(f"{role} failed to listen on port {port}")

    def add(self, port):
        subprocess.run([BIN / "cluster-ctl", "--coordinator", address(self.base),
                        "add-node", address(port)], check=True, stdout=subprocess.DEVNULL,
                       timeout=120)

    def close(self):
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=2)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


@contextlib.contextmanager
def cluster(base):
    with tempfile.TemporaryDirectory() as d:
        cluster = Cluster(base, d)
        try:
            yield cluster
        finally:
            cluster.close()


def write_csv(name, fields, rows):
    with (RESULTS / name).open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(fields)
        writer.writerows(rows)


def quantile(values, p):
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * p) - 1]


def measure_latency(base, run):
    nodes = [base + i for i in (1, 2, 3, 4)]
    router = base + 5
    classified = subprocess.check_output(
        [BIN / "examples" / "ring_metrics", "classify", str(KEYS), str(VNODES),
         *map(address, nodes)], text=True)
    groups = {"stable": [], "moving": []}
    for line in classified.splitlines():
        key, group = line.split(",")
        groups[group].append(key.encode())
    with cluster(base) as c:
        c.launch("coordinator", base, "--vnodes", str(VNODES))
        for node in nodes:
            c.launch("storage-node", node)
        for node in nodes[:-1]:
            c.add(node)
        c.launch("router", router, "--coordinator", address(base))
        with contextlib.closing(Client(router)) as client:
            for keys in groups.values():
                for key in keys:
                    assert client.command("SET", key, VALUE) == b"OK"

        stop = threading.Event()

        def probe(i, group):
            rng = random.Random(1000 * run + i)
            samples = []
            with contextlib.closing(Client(router)) as conn:
                while not stop.is_set():
                    key = rng.choice(groups[group])
                    t0 = time.monotonic_ns()
                    value = conn.command("GET", key)
                    t1 = time.monotonic_ns()
                    if value != VALUE:
                        raise RuntimeError(f"missing/wrong value for {key!r}")
                    samples.append((group, t0, t1))
            return samples

        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            futures = [pool.submit(probe, i, "moving" if i % 2 else "stable") for i in range(8)]
            try:
                time.sleep(.5)
                begin = time.monotonic_ns()
                c.add(nodes[-1])
                end = time.monotonic_ns()
                time.sleep(.5)
            finally:
                stop.set()
            samples = [s for f in futures for s in f.result()]

    grouped = {}
    raw = []
    # Classify by interval overlap, so a long request crossing a boundary counts.
    for group, t0, t1 in samples:
        phase = "before" if t1 < begin else "after" if t0 > end else "during"
        us = (t1 - t0) / 1000
        raw.append((run, group, phase, t0 - begin, t1 - begin))
        grouped.setdefault((phase, group), []).append(us)
    records = []
    for phase in ("before", "during", "after"):
        for group in groups:
            xs = grouped[phase, group]
            records.append((run, phase, group, len(xs), f"{quantile(xs,.5):.1f}",
                            f"{quantile(xs,.99):.1f}", f"{(end-begin)/1e6:.3f}"))
    return records, raw


def measure_throughput(base, repeats):
    router, node, direct = base+1, base+2, base+3
    rows = []
    with cluster(base) as c:
        c.launch("coordinator", base, "--vnodes", str(VNODES))
        c.launch("storage-node", node)
        c.add(node)
        c.launch("router", router, "--coordinator", address(base))
        c.launch("storage-node", direct, "--standalone")
        endpoints = [("direct", direct), ("router", router)]
        for mode, port in endpoints:
            with contextlib.closing(Client(port)) as conn:
                assert conn.command("SET", "bench", b"x" * 64) == b"OK"
                assert conn.command("GET", "bench") == b"x" * 64
        for rep in range(repeats + 1):  # first run warms both paths
            for mode, port in (endpoints if rep % 2 == 0 else endpoints[::-1]):
                cmd = ["redis-benchmark", "-h", "127.0.0.1", "-p", str(port),
                       "-c", "16", "-P", "1", "-n", "10000", "--csv", "GET", "bench"]
                data = subprocess.check_output(cmd, text=True, timeout=120)
                result = list(csv.DictReader(data.splitlines()))[-1]
                if rep:
                    rows.append((rep, mode, 10000, 16, result["rps"]))
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-port", type=int, default=24360)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    # Check the entire port set before measuring so readiness cannot mistake an
    # unrelated server for a child process.
    for port in range(args.base_port, args.base_port + 6):
        with socket.socket() as check:
            check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            check.bind(("127.0.0.1", port))
    RESULTS.mkdir(exist_ok=True)
    with (RESULTS / "placement.csv").open("wb") as f:
        subprocess.run([BIN / "examples" / "ring_metrics"], stdout=f, check=True)
    summary = []
    with gzip.open(RESULTS / "latency-samples.csv.gz", "wt", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["run","group","phase","start_ns_relative_to_add","end_ns_relative_to_add"])
        for rep in range(1, args.repeats + 1):
            records, raw = measure_latency(args.base_port, rep)
            summary.extend(records)
            writer.writerows(raw)
            print(f"Migration run {rep} complete", flush=True)
    write_csv("latency.csv", ["run","phase","group","samples","p50_us","p99_us","join_ms"], summary)
    write_csv("overhead.csv", ["run","path","requests","clients","ops_per_second"],
              measure_throughput(args.base_port, args.repeats))
    environment = [datetime.now(timezone.utc).isoformat(), platform.system(), platform.release(), platform.machine(),
                   f"{os.cpu_count()} logical CPUs", f"Python {platform.python_version()}"]
    for cmd in [["rustc","--version"], ["redis-benchmark","--version"]]:
        environment.append(subprocess.check_output(cmd, text=True).strip())
    if platform.system() == "Darwin":
        environment.append(subprocess.check_output(
            ["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip())
    environment += [f"base_port={args.base_port} repeats={args.repeats}"]
    for artifact in ["coordinator", "storage-node", "cluster-ctl", "router", "examples/ring_metrics"]:
        digest = hashlib.sha256((BIN / artifact).read_bytes()).hexdigest()
        environment.append(f"{artifact} sha256={digest}")
    (RESULTS / "environment.txt").write_text("\n".join(environment) + "\n")


if __name__ == "__main__":
    main()
