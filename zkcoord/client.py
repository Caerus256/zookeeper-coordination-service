"""Client API: ordered operations, write replay, heartbeat and watch resumption."""
from collections import defaultdict
from contextlib import contextmanager
import base64
import logging
import queue
import random
import socket
from threading import Event, RLock, Thread
import time

from .server import addr, stop_socket
from .state import BAD, DATA_LIMIT, EXPIRED, NOT_READY, encode_data, valid_path
from .wire import exchange, receive, send

PERSISTENT, EPHEMERAL, SEQUENTIAL = 0, 1, 2
EPHEMERAL_SEQUENTIAL = EPHEMERAL | SEQUENTIAL

MESSAGES = dict(ErrBadArguments="bad arguments", ErrNoNode="node does not exist",
                ErrNodeExists="node already exists", ErrBadVersion="version conflict",
                ErrNotEmpty="node has children", ErrNoChildrenForEphemerals="ephemeral nodes may not have children",
                ErrSessionExpired="session expired", ErrNotReady="server not ready", ErrClosed="client closed")


def error_name(code):
    """Return the symbolic name of a numeric protocol result."""
    names = ("OK", "ErrNoNode", "ErrNodeExists", "ErrBadVersion", "ErrNotEmpty",
             "ErrNoChildrenForEphemerals", BAD, EXPIRED, NOT_READY)
    return names[code] if 0 <= code < len(names) else f"ErrCode({code})"


class CoordinationError(Exception):
    def __init__(self, code):
        self.code = code
        super().__init__(MESSAGES.get(code, str(code)))


def server_info(address, timeout=2.):
    return exchange(addr(address) if isinstance(address, str) else address, {"admin": True}, timeout)


class Client:
    def __init__(self, servers, *, session_timeout=5., fixed_order=False, timeout=15., logger=None):
        self.servers = [addr(s) if isinstance(s, str) else s for s in servers]
        if not self.servers:
            raise ValueError("at least one server is required")
        if not fixed_order:
            random.shuffle(self.servers)
        self.timeout = session_timeout
        self.logger = logger or logging.getLogger(__name__)
        self.lock = RLock()
        self.expired = Event()
        self.done = Event()
        self.states = []
        self.dial_cursor = 0
        self.state = "connecting"
        self.sock = None
        self.connected_server = None
        self.session_id = self.seen_zxid = self.last_zxid = self.seq = 0
        self.watches = defaultdict(list)
        self.frozen_until = 0.
        self.last_contact = time.monotonic()
        self.next_ping = self.last_contact
        self._connect(time.monotonic() + timeout)
        Thread(target=self._background, daemon=True).start()

    def _state(self, new):
        if self.state != new:
            self.state = new
            for listener in self.states:
                try:
                    listener.put_nowait(new)
                except queue.Full:
                    pass
            self.logger.debug("session %s: %s", self.session_id, new)

    def watch_state(self):
        listener = queue.Queue(16)
        with self.lock:
            self.states.append(listener)
        return listener

    def _open(self, address, limit):
        sock = socket.create_connection(address, timeout=limit)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        reader = sock.makefile("rb")
        try:
            send(sock, dict(connect=True, sid=self.session_id, seen=self.seen_zxid, timeout=self.timeout))
            hello = receive(reader)
            if "error" in hello:
                raise CoordinationError(hello["error"])
            sock.settimeout(None)
            return sock, reader, hello
        except BaseException:
            reader.close()
            sock.close()
            raise

    @staticmethod
    def _listen(reader, inbox):
        try:
            with reader:
                while True:
                    inbox.put(receive(reader))
        except (OSError, EOFError, ValueError):
            inbox.put(None)

    def _connect(self, deadline):
        while not self.done.is_set() and time.monotonic() < deadline:
            for _ in self.servers:
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                index = self.dial_cursor
                address = self.servers[index]
                self.dial_cursor = (index + 1) % len(self.servers)
                try:
                    self.sock, reader, hello = self._open(address, min(3.2, left))
                    self.connected_server = address
                    self.session_id = hello["sid"]
                    self.timeout = hello["timeout"]
                    self.last_zxid = max(self.session_id, self.last_zxid)
                    self.seen_zxid = max(self.session_id, self.seen_zxid)
                    self.inbox = queue.Queue()
                    Thread(target=self._listen, args=(reader, self.inbox), daemon=True).start()
                    if self.watches:
                        restore = dict(zxid=self.last_zxid, data=[], child=[], exist=[])
                        for (kind, path), items in self.watches.items():
                            restore["exist" if kind == "data" and all(m for _, m in items) else kind].append(path)
                        response = self._round(dict(op="restore", watches=restore), deadline)
                        if "error" in response:
                            raise CoordinationError(response["error"])
                    self._state("connected")
                    self.last_contact = time.monotonic()
                    self.next_ping = self.last_contact + self.timeout / 3
                    return
                except CoordinationError as exc:
                    self._disconnect()
                    if exc.code == EXPIRED:
                        self._expire()
                        raise
                except (OSError, EOFError, ValueError, TimeoutError):
                    self._disconnect()
            time.sleep(min(.04, max(0, deadline - time.monotonic())))
        self._check()
        raise TimeoutError("could not connect to a serving server")

    def _disconnect(self):
        if self.sock is not None:
            stop_socket(self.sock)
            self.sock.close()
            self.sock = None
        self.connected_server = None
        if not self.done.is_set():
            self._state("disconnected")

    def _expire(self):
        self._shutdown("expired")
        self.expired.set()

    def _shutdown(self, state):
        self.done.set()
        self._disconnect()
        self._state(state)
        for (_, path), items in self.watches.items():
            for watcher, _ in items:
                watcher.put(dict(type="expired", path=path, zxid=self.seen_zxid) if state == "expired" else None)
        self.watches.clear()

    def _check(self):
        if self.expired.is_set():
            raise CoordinationError(EXPIRED)
        if self.done.is_set():
            raise CoordinationError("ErrClosed")

    def _event(self, event):
        self.seen_zxid = max(self.seen_zxid, event["zxid"])
        if event["type"] == "expired":
            self._expire()
            return
        kinds = {"deleted": ("data", "child"), "children": ("child",)}.get(event["type"], ("data",))
        for kind in kinds:
            for watcher, _ in self.watches.pop((kind, event["path"]), ()):
                watcher.put(event)

    def _round(self, req, deadline):
        if self.sock is None:
            raise EOFError
        send(self.sock, req)
        while (left := deadline - time.monotonic()) > 0:
            try:
                frame = self.inbox.get(timeout=min(left, 2 * self.timeout / 3))
            except queue.Empty:
                break
            if frame is None:
                raise EOFError
            if "event" in frame:
                self._event(frame["event"])
                if self.expired.is_set():
                    raise CoordinationError(EXPIRED)
                continue
            response = frame["response"]
            if req["op"] != "restore" or "error" not in response:
                self.last_zxid = max(self.last_zxid, response["zxid"])
            self.seen_zxid = max(self.seen_zxid, self.last_zxid)
            self.last_contact = time.monotonic()
            self.next_ping = self.last_contact + self.timeout / 3
            return response
        raise TimeoutError("coordination request timed out")

    def _background(self):
        while not self.done.wait(.035):
            if time.monotonic() < self.frozen_until:
                continue
            with self.lock:
                if self.done.is_set():
                    return
                try:
                    if self.sock is not None:
                        while not self.inbox.empty():
                            frame = self.inbox.get_nowait()
                            if frame is None:
                                self._disconnect()
                                break
                            if "event" in frame:
                                self._event(frame["event"])
                    if self.sock is None:
                        self._connect(time.monotonic() + .55)
                    elif time.monotonic() >= self.next_ping:
                        self._call(dict(op="ping"), min(.8, self.timeout / 3))
                except (TimeoutError, CoordinationError):
                    pass

    @contextmanager
    def _until(self, deadline):
        # Reconnects and other calls share the session lock. Waiting for it
        # counts against the same deadline as sending and receiving the RPC.
        if not self.lock.acquire(timeout=max(0., deadline - time.monotonic())):
            raise TimeoutError("coordination request timed out")
        try:
            yield
        finally:
            self.lock.release()

    def _call(self, request, timeout, watch_kind=None):
        if "path" in request and not valid_path(request["path"]):
            raise CoordinationError(BAD)
        deadline = time.monotonic() + timeout
        with self._until(deadline):
            self._check()
            if request["op"] in ("create", "set", "delete"):
                self.seq += 1
                request["seq"] = self.seq
            while time.monotonic() < deadline:
                if self.sock is None:
                    self._connect(deadline)
                try:
                    result = self._round(request, deadline)
                    if result.get("error") == NOT_READY:
                        self._disconnect()
                        continue
                    if result.get("error") == EXPIRED:
                        self._expire()
                    if "error" in result:
                        raise CoordinationError(result["error"])
                    if watch_kind:
                        watcher = queue.Queue(1)
                        self.watches[watch_kind, request["path"]].append(
                            (watcher, request["op"] == "exists" and not result.get("exists")))
                        result["watcher"] = watcher
                    return result
                except (OSError, EOFError, ValueError):
                    self._disconnect()
            raise TimeoutError("coordination request timed out")

    def create(self, path, data=b"", mode=PERSISTENT, *, timeout=15.):
        if len(data) > DATA_LIMIT or type(mode) is not int or mode not in range(4):
            raise CoordinationError(BAD)
        return self._call(dict(op="create", path=path, data=encode_data(data), mode=mode), timeout)["path"]

    def delete(self, path, version=-1, *, timeout=15.):
        self._call(dict(op="delete", path=path, version=version), timeout)

    def set_data(self, path, data, version=-1, *, timeout=15.):
        if len(data) > DATA_LIMIT:
            raise CoordinationError(BAD)
        return self._call(dict(op="set", path=path, data=encode_data(data), version=version), timeout)["stat"]

    def _read(self, op, path, kind, timeout):
        response = self._call(dict(op=op, path=path, watch=bool(kind)), timeout, kind)
        value = (base64.b64decode(response["data"]) if op == "get" else
                 response["children"] if op == "children" else response["exists"])
        result = value, response.get("stat")
        return (*result, response["watcher"]) if kind else result

    def get(self, path, *, timeout=15.):
        return self._read("get", path, None, timeout)

    def get_w(self, path, *, timeout=15.):
        return self._read("get", path, "data", timeout)

    def exists(self, path, *, timeout=15.):
        return self._read("exists", path, None, timeout)

    def exists_w(self, path, *, timeout=15.):
        return self._read("exists", path, "data", timeout)

    def children(self, path, *, timeout=15.):
        return self._read("children", path, None, timeout)

    def children_w(self, path, *, timeout=15.):
        return self._read("children", path, "child", timeout)

    def sync(self, path="/", *, timeout=15.):
        self._call(dict(op="sync", path=path), timeout)

    def ensure_path(self, path, *, timeout=15.):
        if not valid_path(path):
            raise CoordinationError(BAD)
        deadline = time.monotonic() + timeout
        path_so_far = ""
        for name in path[1:].split("/") if path != "/" else ():
            path_so_far += "/" + name
            try:
                self.create(path_so_far, timeout=max(0, deadline - time.monotonic()))
            except CoordinationError as exc:
                if exc.code != "ErrNodeExists":
                    raise

    def freeze(self, seconds):
        self.frozen_until = time.monotonic() + seconds

    def abandon(self):
        with self.lock:
            if not self.done.is_set():
                self._shutdown("disconnected")

    def close(self):
        with self.lock:
            if self.done.is_set():
                return
            try:
                if self.sock is not None:
                    self._round(dict(op="close"), time.monotonic() + 5.)
            except (OSError, EOFError, CoordinationError, ValueError) as exc:
                # A missing close reply must not turn a completed write into a
                # failed call. The leader expires abandoned sessions.
                self.logger.debug("close session: %s", exc)
            finally:
                self._shutdown("closed")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *_):
        self.close()

