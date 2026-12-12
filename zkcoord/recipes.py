"""Ephemeral-sequential lock and leader election with predecessor watches."""
import queue
from threading import Event, Lock, Thread
import time

from .client import CoordinationError, EPHEMERAL, SEQUENTIAL
from .state import EXPIRED


def sequence_of(name):
    suffix = name[-10:]
    if len(suffix) != 10 or not suffix.isascii() or not suffix.isdigit():
        raise ValueError(f"invalid sequential name: {name}")
    return int(suffix)


def released(exc):
    return isinstance(exc, CoordinationError) and exc.code in ("ErrNoNode", EXPIRED)


class _Queue:
    def __init__(self, client, directory, prefix, data=b""):
        self.client, self.directory, self.prefix, self.data = client, directory, prefix, data
        self.path = None
        self.guard = Lock()
        self.lost = Event()
        self.finished = Event()

    def members(self, timeout=15.):
        children, _ = self.client.children(self.directory, timeout=timeout)
        matches = [x for x in children if x.startswith(self.prefix) and len(x) >= 10
                   and x[-10:].isascii() and x[-10:].isdigit()]
        return sorted(matches, key=lambda name: name[-10:])

    def acquire(self, timeout=None):
        deadline = float("inf") if timeout is None else time.monotonic() + timeout

        def remaining():
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("waiting for predecessor")
            return min(15., left)

        with self.guard:
            if self.path is not None:
                raise RuntimeError("already acquired or waiting")
            self.client.ensure_path(self.directory, timeout=remaining())
            base = self.directory.rstrip("/") + "/"
            self.path = self.client.create(base + self.prefix, self.data, EPHEMERAL | SEQUENTIAL,
                                           timeout=remaining())
            name = self.path.rsplit("/", 1)[-1]
            try:
                while True:
                    members = self.members(remaining())
                    if name not in members:
                        raise CoordinationError(EXPIRED)
                    spot = members.index(name)
                    if spot == 0:
                        self.lost, self.finished = Event(), Event()
                        Thread(target=self.observe, args=(self.finished, self.lost), daemon=True).start()
                        return
                    exists, _, watch = self.client.exists_w(base + members[spot - 1], timeout=remaining())
                    if exists:
                        try:
                            wait = None if timeout is None else max(0., deadline - time.monotonic())
                            event = watch.get(timeout=wait)
                        except queue.Empty:
                            raise TimeoutError("waiting for predecessor") from None
                        if event is None or event["type"] == "expired":
                            raise CoordinationError(EXPIRED)
            except BaseException:
                try:
                    self.release_node(timeout=2.)
                except (CoordinationError, TimeoutError):
                    pass
                raise

    def observe(self, finished, lost):
        while not finished.wait(.05):
            if self.client.done.is_set():
                lost.set()
                return

    def release_node(self, timeout):
        if self.path is not None:
            try:
                self.client.delete(self.path, timeout=timeout)
            except CoordinationError as exc:
                if not released(exc):
                    raise
            self.path = None
            self.finished.set()

    def release(self, timeout=15.):
        with self.guard:
            if self.path is None:
                raise RuntimeError("not holding a recipe node")
            self.release_node(timeout)


class Mutex(_Queue):
    def __init__(self, client, directory):
        super().__init__(client, directory, "lock-")
        self.last_token = 0

    def lock(self, timeout=None):
        self.acquire(timeout)

    def unlock(self, timeout=15.):
        self.release(timeout)

    def acquire(self, timeout=None):
        super().acquire(timeout)
        self.last_token = sequence_of(self.path)

    def token(self):
        return self.last_token


class Candidate(_Queue):
    def __init__(self, client, directory, candidate_id):
        super().__init__(client, directory, "n-", candidate_id.encode())

    def campaign(self, timeout=None):
        self.acquire(timeout)

    def resign(self, timeout=15.):
        self.release(timeout)

    def leader(self, timeout=15.):
        members = self.members(timeout)
        if not members:
            raise CoordinationError("ErrNoNode")
        data, _ = self.client.get(self.directory.rstrip("/") + "/" + members[0], timeout=timeout)
        return data.decode()

