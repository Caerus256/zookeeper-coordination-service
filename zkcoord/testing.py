"""In-process ensemble with real TCP, private WALs and controllable peer links."""
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from .cluster import local_ports
from .server import Service


def eq(got, want):
    if got != want:
        raise AssertionError(f"got {got!r}, want {want!r}")


def no_err(error):
    if error is not None:
        raise AssertionError(str(error))


def eventually(predicate, timeout=8., message="condition did not become true"):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if value := predicate():
            return value
        sleep(.015)
    raise TimeoutError(f"{message} in {timeout:g}s")


class InProcess:
    def __init__(self, n=3, *, fsync=False, **options):
        self.options = dict(fsync=fsync, **options)
        self.nodes = {}
        self.groups = {}
        self.clients, self.peers = {}, {}
        self.ids = range(1, n + 1)
        bases = local_ports(n)
        for i in self.ids:
            self.clients[i] = ("127.0.0.1", bases["base_client"] + i)
            self.peers[i] = ("127.0.0.1", bases["base_peer"] + i)
        self.tmp = TemporaryDirectory(prefix="zkcoord-ensemble-")
        try:
            for i in self.ids:
                self.restart(i)
            self.wait_converged()
        except BaseException:
            self.close()
            raise

    def addresses(self, first=1):
        i = first - 1
        addresses = list(self.clients.values())
        return addresses[i:] + addresses[:i]

    def leader(self):
        def unique():
            leaders = []
            for i, service in self.nodes.items():
                status = service.raft.info()
                if status["serving"] and status["role"] == "leader":
                    leaders.append(i)
            return leaders[0] if len(leaders) == 1 else None
        return eventually(unique)

    def partition(self, *groups):
        self.groups = {i: g for g, ids in enumerate(groups, 1) for i in ids}

    def heal(self):
        self.groups = {}

    def kill(self, i):
        self.nodes.pop(i).close()

    def restart(self, i):
        if i not in self.nodes:
            self.nodes[i] = Service(
                i, self.peers, self.clients, Path(self.tmp.name) / str(i),
                peer_filter=lambda j: self.groups.get(i) == self.groups.get(j),
                **self.options).start()

    def wait_converged(self):
        def equal():
            infos = [node.info() for node in self.nodes.values()]
            return (all(s["serving"] and s["last_applied"] == s["last_index"] for s in infos)
                    and len({(s["last_applied"], s["digest"]) for s in infos}) == 1)
        eventually(equal)

    def close(self):
        for i in list(self.nodes):
            self.kill(i)
        self.tmp.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
