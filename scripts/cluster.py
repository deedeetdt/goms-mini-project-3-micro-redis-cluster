#!/usr/bin/env python3
"""Manage only processes launched by this local demo (POSIX, Python 3)."""
import fcntl
import json
import os
from pathlib import Path
import shlex
import signal
import socket
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
RUN = Path(os.environ.get("MRC_RUN_DIR", ROOT / "run")).resolve()
BIN = Path(os.environ.get("MRC_BIN_DIR", ROOT / "target" / "release")).resolve()
HOST = "127.0.0.1"
COORD = int(os.environ.get("MRC_COORD_PORT", 7000))
FIRST_ROUTER = int(os.environ.get("MRC_ROUTER_PORT", 6379))
STATE = RUN / "processes.json"


def address(port):
    return f"{HOST}:{port}"


def stamp(pid):
    # Verify the process start time as well as the command before sending signals.
    result = subprocess.run(["ps", "-ww", "-p", str(pid), "-o", "lstart=", "-o", "command="],
                            capture_output=True, text=True)
    return result.stdout.strip() if result.returncode == 0 else ""


def save(state):
    temporary = STATE.with_suffix(".new")
    temporary.write_text(json.dumps(state))
    temporary.replace(STATE)


def owns(record):
    return bool(record["stamp"]) and stamp(record["pid"]) == record["stamp"]


def stop(state, label):
    record = state[label]
    if owns(record):
        os.kill(record["pid"], signal.SIGCONT)
        os.kill(record["pid"], signal.SIGTERM)
        until = time.monotonic() + 3
        while owns(record):
            if time.monotonic() > until:
                raise RuntimeError(f"{label} failed to stop. See {RUN}/{label}.log")
            time.sleep(.03)
    (RUN / f"{label}.pid").unlink(missing_ok=True)
    del state[label]
    save(state)


def launch(state, role, port, *options):
    label = f"{role}-{port}"
    if label in state:
        raise RuntimeError(f"{label} already recorded. Stop the previous cluster first.")
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        probe.bind((HOST, port))
    argv = [str(BIN / role), "--listen", address(port), *options]
    with (RUN / f"{label}.log").open("wb") as log:
        child = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                 close_fds=True, start_new_session=True)
    try:
        until = time.monotonic() + 8
        while time.monotonic() < until:
            if child.poll() is not None:
                raise RuntimeError(f"{label} failed to start. See {RUN}/{label}.log")
            try:
                with socket.create_connection((HOST, port), timeout=.5) as connection:
                    connection.sendall(b"*1\r\n$4\r\nPING\r\n")
                    # Coordinator returns an unknown-control-command error; every
                    # role must accept the complete frame and produce a reply.
                    if not connection.recv(1):
                        raise ConnectionError("peer closed before a RESP reply")
            except OSError:
                time.sleep(.03)
                continue
            identity = stamp(child.pid)
            if identity and child.poll() is None:
                state[label] = {"pid": child.pid, "stamp": identity}
                save(state)
                (RUN / f"{label}.pid").write_text(f"{child.pid}\n")
                return
        raise RuntimeError(f"{label} failed readiness. See {RUN}/{label}.log")
    except BaseException:
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=5)
        raise


def ctl(*args):
    return [str(BIN / "cluster-ctl"), "--coordinator", address(COORD), *args]


def main(action):
    if action == "check":
        checker = os.environ.get("MRC_CHECK", "mrc-check")
        argv = [checker, "run"]
        for port in (FIRST_ROUTER, FIRST_ROUTER + 1):
            argv.extend(["--router", address(port)])
        for port in range(COORD + 1, COORD + 4):
            argv.extend(["--node", address(port)])
        argv.extend(["--start-node", shlex.quote(str(ROOT / "scripts/start-node.sh")),
                     "--stop-node", shlex.quote(str(ROOT / "scripts/stop-node.sh")),
                     "--ctl", shlex.join(ctl()),
                     "--router-pid", f"@{RUN}/router-{FIRST_ROUTER + 1}.pid",
                     "--history", str(RUN / f"history-{time.time_ns()}.jsonl")])
        os.execvp(checker, argv + sys.argv[2:])

    RUN.mkdir(parents=True, exist_ok=True)
    with (RUN / ".lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        state = json.loads(STATE.read_text()) if STATE.exists() else {}
        if action == "stop":
            for label in reversed(list(state)):
                stop(state, label)
        elif action == "stop-node":
            host, port = os.environ["MRC_NODE_ADDR"].rsplit(":", 1)
            if host != HOST:
                raise ValueError("stop-node only manages nodes on loopback")
            stop(state, f"storage-node-{int(port)}")
        elif action == "fresh":
            # The checker resets its sequence on each new invocation. Skip ports
            # already recorded so another run can add a genuinely empty node.
            seq = int(os.environ.get("MRC_NODE_SEQ", 1))
            if seq < 1:
                raise ValueError("MRC_NODE_SEQ must be positive")
            port = COORD + 3 + seq
            while f"storage-node-{port}" in state:
                port += 1
            launch(state, "storage-node", port)
            print(address(port))
        elif action == "start":
            if state:
                raise ValueError("run directory has a previous cluster. Run stop-cluster.sh first.")
            try:
                launch(state, "coordinator", COORD, "--vnodes", os.environ.get("MRC_VNODES", "64"))
                for port in range(COORD + 1, COORD + 4):
                    launch(state, "storage-node", port)
                    subprocess.run(ctl("add-node", address(port)), check=True)
                for port in (FIRST_ROUTER, FIRST_ROUTER + 1):
                    launch(state, "router", port, "--coordinator", address(COORD))
                subprocess.run(ctl("status"), check=True)
                print(f"Routers {address(FIRST_ROUTER)} and {address(FIRST_ROUTER + 1)}")
            except BaseException:
                for label in reversed(list(state)):
                    stop(state, label)
                raise
        else:
            raise ValueError(f"unknown action {action}")


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
