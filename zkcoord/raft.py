"""Fixed-membership Raft over private TCP, with a checksummed crash-recovery log.

The only durable state is (term, vote, entries). A new leader commits a no-op
in its own term; the ordered applier then replays the committed prefix. Neither
a restart nor an isolated leader is allowed to serve an empty/stale tree.
"""
from __future__ import annotations

import copy
import errno
import json
from io import BytesIO
import logging
import os
from pathlib import Path
import random
import socket
import socketserver
import struct
import threading
from time import monotonic
from typing import Callable
from zlib import crc32

_LOG = logging.getLogger(__name__)
_MAGIC = b"PYZKRAFT/1\n"  # Reject unknown log formats before attempting recovery.
_HEADER = struct.Struct("!II")
_LIMIT = 64 << 20
_BATCH = 256


class RaftUnavailable(Exception):
    """The proposed command is not known to have been applied locally."""


def _json(obj) -> bytes:
    return json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()


class _Journal:
    """Record 0 saves term/vote. Record i>0 replaces the suffix starting at i."""

    def __init__(self, directory: Path | None, fsync: bool):
        self.sync = fsync
        self.term = self.vote = 0
        self.log = [[0, None]]  # sentinel: the array offset is the Raft index
        self.sizes = [0]
        if directory is None:
            if fsync:
                raise ValueError("in-memory journals cannot fsync")
            self.file = BytesIO()
            self._write(_MAGIC)
            return
        directory.mkdir(parents=True, exist_ok=True)
        self.file = (directory / "raft.wal").open("a+b")
        try:
            if os.name == "posix":
                import fcntl
                try:
                    fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    if exc.errno in (errno.ENOSYS, errno.ENOTSUP):
                        raise OSError("WAL locking unsupported here, use a native filesystem for -data") from exc
                    raise
            if self.file.tell() == 0:
                self._write(_MAGIC)
                if fsync and os.name == "posix":
                    fd = os.open(directory, os.O_RDONLY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
            self._load()
        except BaseException:
            self.file.close()
            raise

    def _load(self):
        f = self.file
        f.seek(0)
        if f.read(len(_MAGIC)) != _MAGIC:
            raise ValueError("unrecognized raft.wal; use a separate Python data directory")
        while True:
            offset = f.tell()
            head = f.read(_HEADER.size)
            if not head:
                return
            if len(head) != _HEADER.size:
                break
            size, checksum = _HEADER.unpack(head)
            if not 0 < size <= _LIMIT:
                break
            body = f.read(size)
            if len(body) != size or crc32(body) != checksum:
                break
            index, term, value = json.loads(body)
            if index == 0:
                self.term, self.vote = term, value
            elif 0 < index <= len(self.log):
                del self.log[index:]
                self.log.append([term, value])
                self.sizes[index:] = [size]
            else:
                raise ValueError("non-contiguous Raft log")
        _LOG.warning("Discarding damaged WAL tail at byte %d", offset)
        f.truncate(offset)
        f.seek(offset)
        if not isinstance(f, BytesIO):
            os.fsync(f.fileno())

    def load_state(self):
        """Replay a snapshot without sharing the node's mutable log."""
        replay = _Journal(None, False)
        try:
            offset = self.file.tell()
            self.file.seek(0)
            try:
                replay.file.seek(0)
                replay.file.write(self.file.read())
            finally:
                self.file.seek(offset)
            replay._load()
            return (replay.term, replay.vote), replay.log[1:]
        finally:
            replay.file.close()

    def _write(self, data):
        self.file.write(data)
        self.file.flush()
        if self.sync:
            os.fsync(self.file.fileno())

    def save(self, records):
        batch = bytearray()
        sizes = []
        for record in records:
            body = _json(record)
            if len(body) > _LIMIT:
                raise ValueError("Raft record too large")
            batch += _HEADER.pack(len(body), crc32(body))
            batch += body
            if record[0] > 0:
                if not sizes:
                    start = record[0]
                sizes.append(len(body))
        self._write(batch)
        if sizes:
            self.sizes[start:] = sizes


class _PeerServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class _Handler(socketserver.StreamRequestHandler):
    disable_nagle_algorithm = True

    def handle(self):
        node = self.server.node
        self.connection.settimeout(max(1.0, node.election_max * 2))
        with node._cv:
            if node._stopped:
                return
            node._incoming.add(self.connection)
        try:
            while True:
                line = self.rfile.readline(_LIMIT + 1)
                if not line or len(line) > _LIMIT or not line.endswith(b"\n"):
                    return
                req = json.loads(line)
                if (isinstance(req, dict) and req.get("op") == "forward"
                        and self.client_address[0] not in node._peer_hosts.get(req.get("id"), ())):
                    return
                answer = node._receive(req)
                if answer is None:
                    return
                self.wfile.write(_json(answer) + b"\n")
        except (OSError, KeyError, ValueError, TypeError, RecursionError, RaftUnavailable):
            return
        finally:
            with node._cv:
                node._incoming.discard(self.connection)


class Raft:
    """One replica. peers contains other members only. Timeouts are in seconds."""

    def __init__(self, node_id: int, peers: dict[int, tuple[str, int]],
                 data_dir: Path, apply: Callable[[int, dict | None], None], *,
                 listen=("127.0.0.1", 0), fsync=True, peer_filter=None,
                 prepare=None, peer_rpc=None, heartbeat=.05, election_min=.25, election_max=.5):
        if not isinstance(peers, dict) or not callable(apply):
            raise ValueError("Raft needs a peer transport map and an apply callback")
        if node_id <= 0 or node_id in peers or any(p <= 0 for p in peers):
            raise ValueError("Raft IDs must be positive, with self excluded from peers")
        if not (0 < heartbeat < election_min <= election_max):
            raise ValueError("invalid Raft timing")
        if not data_dir:
            raise ValueError("Raft requires a data directory")
        self.id, self.peers, self.address = node_id, dict(peers), listen
        self.majority = (len(peers) + 1) // 2 + 1
        self.heartbeat, self.election_min, self.election_max = heartbeat, election_min, election_max
        self._apply, self._prepare, self._filter = apply, prepare, peer_filter
        self._peer_rpc = peer_rpc
        self._peer_hosts = {i: {a[4][0] for a in socket.getaddrinfo(host, None)}
                            for i, (host, _) in peers.items()} if peer_rpc else {}
        self._wal = _Journal(Path(data_dir), fsync)
        self._term, self._vote, self._log = self._wal.term, self._wal.vote, self._wal.log
        self._role, self._leader = "follower", 0
        self._commit = self._applied = self._leader_commit = 0
        self._contact = float("-inf")
        self._caught_up = False
        self._cv = threading.Condition()
        self._halt = threading.Event()
        self._wake = {p: threading.Event() for p in peers}
        self._stopped = self._closed = False
        self._server = None
        self._threads = []
        self._incoming = set()

    def start(self):
        with self._cv:
            if self._server or self._stopped:
                return
            self._server = _PeerServer(self.address, _Handler)
            self._server.node = self
            self.address = self._server.server_address
            self._reset_deadline()
            if not self.peers:
                self._deadline = 0
            jobs = [(self._server.serve_forever, (.02,)), (self._timer, ()),
                    (self._applier, ()), *((self._worker, (p,)) for p in self.peers)]
            for fn, args in jobs:
                t = threading.Thread(target=self._run, args=(fn, *args), daemon=True,
                                     name=f"Raft-{self.id}-{fn.__name__}")
                t.start()
                self._threads.append(t)

    def _run(self, fn, *args):
        try:
            fn(*args)
        except Exception:
            _LOG.exception("Raft node %s failed; stopping service", self.id)
            with self._cv:
                self._stop()

    def _stop(self):
        self._stopped = True
        self._halt.set()
        self._wake_all()
        self._cv.notify_all()

    def close(self):
        with self._cv:
            if self._closed:
                return
            self._closed = True
            self._stop()
            incoming = list(self._incoming)
        for conn in incoming:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        if self._server:
            self._server.shutdown()
            self._server.server_close()
        for thread in self._threads:
            if thread is not threading.current_thread():
                thread.join()
        self._wal.file.close()

    def _quorum(self, now):
        return 1 + sum(now - ts <= self.election_max for ts in self._acks.values()) >= self.majority

    def info(self) -> dict:
        with self._cv:
            now = monotonic()
            leader = self._role == "leader"
            quorum = leader and self._quorum(now)
            live = self._role == "follower" and self._leader and now - self._contact <= self.election_max
            ready = self._applied >= self._noop if leader else self._caught_up
            return dict(id=self.id, role=self._role, term=self._term, leader_id=self._leader,
                        commit_index=self._commit, last_applied=self._applied,
                        last_index=len(self._log) - 1, quorum_active=quorum,
                        serving=bool(not self._stopped and ready and (quorum or live)))

    def _save(self, records):
        try:
            self._wal.save(records)
        except Exception as exc:
            # A node cannot safely vote or acknowledge a write after an I/O failure.
            self._stop()
            raise RaftUnavailable("failed to save Raft state") from exc

    def _append(self, index, entries):
        self._save((i, term, data) for i, (term, data) in enumerate(entries, index))
        self._log[index:] = entries

    def propose(self, command: dict | None, timeout: float = 2, *, expected_term=None) -> int:
        if timeout <= 0:
            raise RaftUnavailable("proposal deadline exceeded")
        deadline = monotonic() + timeout
        index, term = self.submit(command, expected_term=expected_term)
        with self._cv:
            while self._applied < index:
                left = deadline - monotonic()
                if self._stopped or self._role != "leader" or self._term != term or left <= 0:
                    raise RaftUnavailable("proposal not confirmed")
                self._cv.wait(left)
            if self._log[index][0] != term:
                raise RaftUnavailable("proposal superseded")
            return index

    def submit(self, command, *, expected_term=None):
        """Append locally and start replication. Only propose waits for commitment."""
        with self._cv:
            if self._stopped or self._role != "leader" or not self._quorum(monotonic()):
                raise RaftUnavailable("not an active leader")
            if expected_term is not None and self._term != expected_term:
                raise RaftUnavailable("leader term changed")
            if command is not None:
                command = copy.deepcopy(command)
                if self._prepare:
                    replacement = self._prepare(command)
                    if replacement is not None:
                        command = replacement
                raw = _json(command)
                if not isinstance(command, dict) or len(raw) > _LIMIT - 4096:
                    raise ValueError("invalid or oversized command")
                command = json.loads(raw)  # same value on leader, followers and replay
            index, term = len(self._log), self._term
            self._append(index, [[term, command]])
            self._advance()
            self._wake_all()
            return index, term

    def _applier(self):
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._stopped or self._commit > self._applied)
                if self._stopped:
                    return
                index = self._applied + 1
                data = self._log[index][1]
            # Never hold the Raft mutex while the state machine handles events.
            self._apply(index, copy.deepcopy(data))
            with self._cv:
                self._applied = index
                if self._role == "leader" and index >= self._noop:
                    self._caught_up = True
                if self._role == "follower" and 0 < self._leader_commit <= index:
                    self._caught_up = True
                self._cv.notify_all()

    def _reset_deadline(self):
        self._deadline = monotonic() + random.uniform(self.election_min, self.election_max)

    def _wake_all(self):
        for event in self._wake.values():
            event.set()

    def _timer(self):
        while not self._halt.is_set():
            with self._cv:
                if self._stopped:
                    return
                now = monotonic()
                if self._role == "leader":
                    if not self._quorum(now):
                        self._follow(self._term)
                elif now >= self._deadline:
                    self._term += 1
                    self._role, self._vote, self._leader = "candidate", self.id, 0
                    self._save([(0, self._term, self.id)])
                    self._votes = {self.id}
                    self._reset_deadline()
                    if self.majority == 1:
                        self._lead()
                    self._wake_all()
            self._halt.wait(min(.01, max(.001, self.heartbeat / 5)))

    def _follow(self, term):
        if term > self._term:
            self._save([(0, term, 0)])
            self._term, self._vote = term, 0
        if self._role != "follower":
            self._reset_deadline()
        self._role, self._leader = "follower", 0
        self._cv.notify_all()

    def _lead(self):
        self._role, self._leader = "leader", self.id
        self._noop = len(self._log)
        self._next = dict.fromkeys(self.peers, self._noop)
        self._match = dict.fromkeys(self.peers, 0)
        self._acks = dict.fromkeys(self.peers, monotonic())
        self._append(self._noop, [[self._term, None]])
        self._advance()
        self._wake_all()

    def _advance(self):
        # Never commit an old-term entry by counting replicas alone (Raft §5.4.2).
        copies = sorted([len(self._log) - 1, *self._match.values()], reverse=True)
        index = copies[self.majority - 1]
        if index > self._commit and self._log[index][0] == self._term:
            self._commit = index
            self._cv.notify_all()
            self._wake_all()

    def _receive(self, req):
        if not isinstance(req, dict):
            return None
        peer, op = req["id"], req["op"]
        if type(peer) is not int or peer not in self.peers or (self._filter and not self._filter(peer)):
            return None
        # Forwarded requests can wait for apply, so dispatch outside the Raft mutex.
        if op == "forward" and self._peer_rpc is not None:
            return self._peer_rpc(req)
        term = req["term"]
        if type(term) is not int or term < 1 or op not in ("vote", "append"):
            return None
        if any(type(req[k]) is not int or req[k] < 0 for k in ("index", "last_term")):
            return None
        if op == "append":
            entries, commit = req["entries"], req["commit"]
            if type(commit) is not int or commit < 0 or not isinstance(entries, list) or len(entries) > _BATCH:
                return None
            prev_term = req["last_term"]
            for item in entries:
                if not isinstance(item, list) or len(item) != 2:
                    return None
                t, data = item
                if type(t) is not int or not 0 < t <= term or t < prev_term:
                    return None
                if data is not None and not isinstance(data, dict):
                    return None
                prev_term = t
        with self._cv:
            if self._stopped:
                return None
            if term < self._term:
                return dict(term=self._term, ok=False)
            if term > self._term or (op == "append" and self._role != "follower"):
                self._follow(term)
            index, last = req["index"], req["last_term"]
            if op == "vote":
                fresh = (last, index) >= (self._log[-1][0], len(self._log) - 1)
                grant = fresh and self._vote in (0, peer)
                if grant:
                    self._save([(0, term, peer)])
                    self._vote = peer
                    self._reset_deadline()
                return dict(term=term, ok=grant)

            self._leader, self._contact, self._leader_commit = peer, monotonic(), commit
            self._reset_deadline()
            if index >= len(self._log):
                return dict(term=term, ok=False, conflict=len(self._log))
            if self._log[index][0] != last:
                clash = self._log[index][0]
                while index and self._log[index - 1][0] == clash:
                    index -= 1
                return dict(term=term, ok=False, conflict=index, clash=clash)

            for offset, item in enumerate(entries):
                i = index + 1 + offset
                if i >= len(self._log) or self._log[i][0] != item[0]:
                    if i <= self._commit:
                        return None  # a valid leader can never overwrite a committed entry
                    self._append(i, entries[offset:])
                    break
            # A delayed/shorter RPC must neither truncate nor commit an unchecked suffix.
            verified = index + len(entries)
            self._commit = max(self._commit, min(commit, verified))
            if 0 < commit <= min(self._applied, verified):
                self._caught_up = True
            self._cv.notify_all()
            return dict(term=term, ok=True)

    def _request(self, peer):
        common = dict(id=self.id, term=self._term)
        if self._role == "candidate":
            return dict(common, op="vote", index=len(self._log) - 1, last_term=self._log[-1][0])
        if self._role == "leader":
            start = self._next[peer]
            # A count-only batch can serialize hundreds of MiB and repeatedly
            # exceed the RPC deadline. Always allow at least one full entry.
            end, total = start, 0
            while end < min(len(self._log), start + _BATCH):
                total += self._wal.sizes[end]
                if end > start and total > 2 << 20:
                    break
                end += 1
            return dict(common, op="append", index=start - 1, last_term=self._log[start - 1][0],
                        commit=self._commit, entries=self._log[start:end])

    def _reply(self, peer, req, reply):
        term = reply["term"]
        if type(term) is not int or type(reply["ok"]) is not bool:
            return
        if term > self._term:
            self._follow(term)
            return
        if term != self._term or req["term"] != self._term:
            return
        if req["op"] == "vote":
            if self._role == "candidate" and reply["ok"]:
                self._votes.add(peer)
                if len(self._votes) >= self.majority:
                    self._lead()
            return
        if self._role != "leader":
            return
        self._acks[peer] = monotonic()
        if reply["ok"]:
            match = req["index"] + len(req["entries"])
            self._match[peer] = max(self._match[peer], match)
            self._next[peer] = self._match[peer] + 1
            self._advance()
            if self._next[peer] < len(self._log):
                self._wake[peer].set()
        else:
            nxt, clash = reply["conflict"], reply.get("clash")
            if type(nxt) is not int:
                return
            if clash:
                for i in range(len(self._log) - 1, 0, -1):
                    if self._log[i][0] == clash:
                        nxt = i + 1
                        break
                    if self._log[i][0] < clash:
                        break
            self._next[peer] = min(len(self._log), max(1, self._match[peer] + 1, nxt))
            self._wake[peer].set()

    def _worker(self, peer):
        """A single in-flight RPC per peer, including heartbeat and catch-up."""
        wake = self._wake[peer]
        conn = reader = None
        voted_term = 0
        try:
            while not self._halt.is_set():
                wake.wait(self.heartbeat)
                wake.clear()
                with self._cv:
                    if self._stopped:
                        return
                    req = self._request(peer)
                if req is None or (self._filter and not self._filter(peer)):
                    continue
                if req["op"] == "vote":
                    if voted_term == req["term"]:
                        continue
                    voted_term = req["term"]
                data = _json(req) + b"\n"
                try:
                    if conn is None:
                        conn = socket.create_connection(self.peers[peer], self.election_min)
                        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                        reader = conn.makefile("rb")
                    conn.sendall(data)
                    line = reader.readline(4097)
                    if not line.endswith(b"\n"):
                        raise ConnectionError("peer disconnected")
                    reply = json.loads(line)
                    with self._cv:
                        if not self._stopped:
                            self._reply(peer, req, reply)
                except (OSError, ValueError, KeyError, TypeError):
                    # An idle connection can have closed since our last election.
                    voted_term = 0
                    if reader:
                        reader.close()
                    if conn:
                        conn.close()
                    conn = reader = None
        finally:
            if reader:
                reader.close()
            if conn:
                conn.close()
