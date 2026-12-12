"""Local real-process ensemble controls; each node owns its own durable log."""
import json
import os
import random
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time

from .client import server_info


class Cluster:
    def __init__(self, directory, binary=None):
        self.directory = Path(directory).expanduser().resolve()
        self.config = self.directory / "python-cluster.json"
        self.binary = binary
        self.processes = {}

    def load(self):
        return json.loads(self.config.read_text())

    def save(self, state):
        tmp = self.config.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2) + "\n")
        tmp.replace(self.config)

    def start(self, n=3, *, base_client=8000, base_peer=7000, fsync=True):
        if not 3 <= n <= 5:
            raise ValueError("cluster size must be 3 to 5")
        if self.config.exists():
            old = self.load()
            if any(self.pid_matches(row) for row in old["nodes"]):
                raise RuntimeError("cluster already running")
            if (len(old["nodes"]) != n or old["base_client"] != base_client or old["base_peer"] != base_peer):
                raise ValueError("existing data uses a different cluster configuration; use a new directory")
        elif self.directory.exists() and any(self.directory.iterdir()):
            raise ValueError("use an empty directory for a new Python cluster")
        self.directory.mkdir(parents=True, exist_ok=True)
        state = dict(base_client=base_client, base_peer=base_peer, fsync=fsync,
                     nodes=[dict(id=i, pid=0, identity="") for i in range(1, n + 1)],
                     binary=self.binary)
        self.save(state)
        try:
            for node in state["nodes"]:
                self.spawn(state, node)
                self.save(state)
            # A majority can elect a leader even if one child failed to bind.
            # Report success only once all requested processes are serving.
            deadline = time.monotonic() + 8.
            while time.monotonic() < deadline:
                rows = list(self.infos())
                for node, _, _ in rows:
                    if not self.pid_matches(node):
                        log = self.directory / str(node["id"]) / "server.log"
                        raise RuntimeError(f'server {node["id"]} exited during start, see {log}')
                if all(info and info["serving"] for _, _, info in rows):
                    for node, _, info in rows:
                        if info["role"] == "leader":
                            return node["id"]
                time.sleep(.05)
            raise TimeoutError("cluster did not finish starting")
        except BaseException:
            self.stop()
            raise

    @staticmethod
    def identity(pid):
        try:
            text = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            return text[19] if text[0] != "Z" else ""
        except (OSError, IndexError):
            return ""

    def pid_matches(self, node):
        return bool(node["pid"] and node["identity"] and self.identity(node["pid"]) == node["identity"])

    @staticmethod
    def address(state, node_id, kind="client"):
        return f'127.0.0.1:{state["base_" + kind] + node_id}'

    def spawn(self, state, node):
        def config(kind):
            return ",".join(f'{v["id"]}={self.address(state, v["id"], kind)}' for v in state["nodes"])
        i = node["id"]
        data = self.directory / str(i)
        data.mkdir(exist_ok=True)
        binary = self.binary or state.get("binary")
        cmd = [binary] if binary else [sys.executable, "-m", "zkcoord.server"]
        with (data / "server.log").open("ab") as output:
            proc = subprocess.Popen(cmd + ["-id", str(i), "-peers", config("peer"),
                                           "-client", self.address(state, i), "-data", str(data / "data"),
                                           "-fsync=" + str(state["fsync"]).lower()],
                                    stdin=subprocess.DEVNULL, stdout=output, stderr=output, start_new_session=True)
        self.processes[i] = proc
        node.update(pid=proc.pid, identity=self.identity(proc.pid))

    def node(self, state, node_id):
        for node in state["nodes"]:
            if node["id"] == node_id:
                return node
        raise ValueError(f"unknown server {node_id}")

    def terminate(self, node, sig):
        if self.pid_matches(node):
            try:
                os.kill(node["pid"], sig)
            except ProcessLookupError:
                pass
            end = time.monotonic() + 2
            while self.pid_matches(node) and time.monotonic() < end:
                time.sleep(.02)
            if self.pid_matches(node):
                if sig == signal.SIGTERM:
                    return self.terminate(node, signal.SIGKILL)
                raise TimeoutError(f'could not stop server {node["id"]}')
        if node["id"] in self.processes:
            self.processes.pop(node["id"]).wait(timeout=1.)
        node.update(pid=0, identity="")

    def kill(self, node_id):
        state = self.load()
        self.terminate(self.node(state, node_id), signal.SIGKILL)
        self.save(state)

    def restart(self, node_id):
        state = self.load()
        node = self.node(state, node_id)
        # A restart also replaces a running process, preserving its WAL.
        self.terminate(node, signal.SIGKILL)
        self.save(state)
        self.spawn(state, node)
        self.save(state)
        # A minority restart must succeed even before there is a leader.
        # The admin endpoint is available as soon as both listeners bind.
        deadline = time.monotonic() + 6.
        while self.pid_matches(node) and time.monotonic() < deadline:
            try:
                info = server_info(self.address(state, node_id), timeout=.25)
                if info.get("pid") == node["pid"] and info.get("id") == node_id:
                    return
            except (OSError, ValueError, EOFError):
                pass
            time.sleep(.025)
        self.terminate(node, signal.SIGTERM)
        self.save(state)
        log = self.directory / str(node_id) / "server.log"
        raise RuntimeError(f"server {node_id} failed to restart, see {log}")

    def stop(self):
        if self.config.exists():
            state = self.load()
            for node in state["nodes"]:
                self.terminate(node, signal.SIGTERM)
                self.save(state)

    def wipe(self):
        if not self.config.exists():
            return
        # Never recursively delete an arbitrary operator-selected directory.
        self.stop()
        for node in self.load()["nodes"]:
            path = self.directory / str(node["id"])
            if path.is_dir() and not path.is_symlink():
                for child in (path / "data", path / "server.log"):
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child)
                    elif child.exists() or child.is_symlink():
                        child.unlink()
                if not any(path.iterdir()):
                    path.rmdir()
        self.config.unlink()
        if not any(self.directory.iterdir()):
            self.directory.rmdir()

    def infos(self):
        state = self.load()
        for node in state["nodes"]:
            address = self.address(state, node["id"])
            try:
                reply = server_info(address, timeout=.5) if self.pid_matches(node) else None
                if reply and (reply.get("id") != node["id"] or reply.get("pid") != node["pid"]):
                    reply = None
            except (OSError, EOFError, ValueError):
                reply = None
            yield node, address, reply

    def leader(self, timeout=5.):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            for node, _, reply in self.infos():
                if reply and reply["role"] == "leader" and reply["serving"]:
                    return node["id"]
            time.sleep(.05)
        raise TimeoutError("no serving leader")

    def wait_converged(self, timeout=8.):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            peers = [info for row, _, info in self.infos() if row["pid"]]
            if (peers and all(p and p["serving"] and p["last_applied"] == p["commit_index"] for p in peers)
                    and len({(p["last_applied"], p["digest"]) for p in peers}) == 1):
                return
            time.sleep(.035)
        raise TimeoutError("replicas did not converge")

    def addresses(self):
        state = self.load()
        return [self.address(state, node["id"]) for node in state["nodes"]]


def local_ports(n):
    # Probe both ranges together, so client and peer ports cannot overlap.
    base = unused_base(2 * n)
    return dict(base_client=base, base_peer=base + n)


def unused_base(n):
    # While a replica is down, an outgoing TCP connection could claim its
    # port. Choose listeners outside Linux's ephemeral source-port range.
    try:
        low, high = map(int, Path("/proc/sys/net/ipv4/ip_local_port_range").read_text().split())
    except (OSError, ValueError):
        low, high = 32768, 60999
    ranges = [(1024, low - n), (high + 1, 65536 - n)]
    start, end = max(ranges, key=lambda pair: pair[1] - pair[0])
    if start > end:
        raise RuntimeError("no range for local test ports")
    for _ in range(100):
        base = random.randint(start, end) - 1
        sockets = []
        try:
            for offset in range(1, n + 1):
                s = socket.socket()
                sockets.append(s)
                s.bind(("127.0.0.1", base + offset))
            return base
        except OSError:
            pass
        finally:
            for s in sockets:
                s.close()
    raise RuntimeError("could not choose local test ports")

