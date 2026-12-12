"""Network sessions and local reads over the replicated coordination state."""
from argparse import ArgumentParser
from pathlib import Path
import queue
import logging
import os
import re
import signal
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer
import threading
import time
import uuid

from .raft import Raft, RaftUnavailable
from .state import BAD, EXPIRED, NOT_READY, State, size, valid_path
from .wire import exchange, receive, send


def addr(text):
    host, port = text.rsplit(":", 1)
    port = int(port)
    if not 0 <= port <= 65535:
        raise ValueError("port must be between 0 and 65535")
    return host.strip("[]"), port


def duration(text):
    if isinstance(text, (int, float)):
        return float(text)
    if text == "0":
        return 0.0
    text = text.replace("µs", "us").replace("μs", "us")
    bits = re.findall(r"(\d+(?:\.\d+)?|\.\d+)(ns|us|ms|s|m|h)", text)
    if "".join(v + unit for v, unit in bits) != text or not bits:
        raise ValueError(f"invalid duration: {text}")
    scale = dict(ns=1e-9, us=1e-6, ms=.001, s=1, m=60, h=3600)
    return sum(float(v) * scale[unit] for v, unit in bits)


def stop_socket(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


class Listener(ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class Handler(BaseRequestHandler):
    def handle(self):
        sock, svc = self.request, self.server.service
        out = queue.Queue(1024)
        sid = 0
        registered = False
        closing = threading.Event()

        def push(frame):
            try:
                out.put_nowait(frame)
            except queue.Full:
                stop_socket(sock)

        def notify(event):
            push({"event": event})

        def writer():
            try:
                while (frame := out.get()) is not None:
                    send(sock, frame)
            except (OSError, ValueError):
                pass
            finally:
                stop_socket(sock)

        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(10)
        try:
            with sock.makefile("rb") as reader:
                hello = receive(reader)
                if hello.get("admin") is True:
                    send(sock, svc.info() if hello.get("op", "info") == "info" else dict(error=BAD))
                    return
                if hello.get("connect") is not True:
                    send(sock, dict(error=BAD))
                    return
                response = svc.connect(hello)
                if "error" in response:
                    send(sock, response)
                    return
                sid = response["sid"]
                with svc.state.lock:
                    if sid not in svc.state.sessions:
                        send(sock, dict(error=EXPIRED))
                        return
                    if previous := svc.links.get(sid):
                        stop_socket(previous[0])
                    svc.links[sid] = (sock, push, closing)
                    registered = True
                send(sock, response)
                sock.settimeout(None)
                with svc.connections_lock:
                    svc.connections.add(sock)
                sender = threading.Thread(target=writer, daemon=True)
                sender.start()
                while not svc.stopped.is_set():
                    req = receive(reader)
                    if not svc.raft.info()["serving"]:
                        return
                    svc.touch(sid)
                    if req.get("op") == "close":
                        closing.set()
                    svc.operate(sid, req, notify, push)
                    if closing.is_set():
                        # Flush the terminal response before closing the session's stream.
                        push(None)
                        sender.join(timeout=1.)
                        return
        except (EOFError, OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
            pass
        finally:
            if registered:
                with svc.connections_lock:
                    svc.connections.discard(sock)
                with svc.state.lock:
                    if svc.links.get(sid, (None,))[0] is sock:
                        svc.links.pop(sid, None)
                    svc.state.forget(notify)
                stop_socket(sock)
                push(None)


class Service:
    def __init__(self, node_id, peers, clients, data_dir, *, fsync=True, session_min=2.,
                 session_max=60., catch_up_wait=1., **raft_options):
        if not 0 < session_min <= session_max:
            raise ValueError("session timeouts require 0 < minimum <= maximum")
        if node_id not in peers or node_id not in clients or not data_dir:
            raise ValueError("own peer address, client address and data directory are required")
        self.catch_up_wait = catch_up_wait
        self.node_id = node_id
        self.peers = peers
        self.peer_allowed = raft_options.get("peer_filter") or (lambda _: True)
        self.session_min, self.session_max = session_min, session_max
        self.links = {}
        self.state = State()
        self.pending = {}
        self.stopped = threading.Event()
        self.connections = set()
        self.connections_lock = threading.Lock()
        self.touches_lock = threading.Lock()
        self.touches = set()
        self.alive = {}
        self.term = None
        self.raft = Raft(node_id, {i: a for i, a in peers.items() if i != node_id},
                         Path(data_dir), self.apply, listen=peers[node_id], fsync=fsync,
                         prepare=self.prepare, peer_rpc=self.internal, **raft_options)
        self.listener = Listener(clients[node_id], Handler, bind_and_activate=False)
        self.listener.service = self

    def start(self):
        try:
            self.listener.server_bind()
            self.listener.server_activate()
            self.address = self.listener.server_address
            self.raft.start()
        except BaseException:
            self.listener.server_close()
            self.raft.close()
            raise
        threading.Thread(target=self.listener.serve_forever, kwargs={"poll_interval": .05}, daemon=True).start()
        threading.Thread(target=self.maintain, daemon=True).start()
        return self

    def close(self):
        self.stopped.set()
        with self.connections_lock:
            for sock in self.connections:
                stop_socket(sock)
        self.listener.shutdown()
        self.listener.server_close()
        self.raft.close()

    def apply(self, index, cmd):
        with self.state.lock:
            result = self.state.apply(index, cmd)
            if cmd is not None and cmd["op"] == "close":
                if (link := self.links.pop(cmd["sid"], None)) and not link[2].is_set():
                    link[1](dict(event=dict(type="expired", path="", zxid=index)))
                    link[1](None)
            if cmd is not None and cmd.get("pid") in self.pending:
                waiter = self.pending[cmd["pid"]]
                waiter.put_nowait(result)

    @staticmethod
    def prepare(cmd):
        if cmd is not None:
            cmd["stamp"] = time.time_ns() // 1_000_000
        return cmd

    def info(self):
        out = self.raft.info()
        with self.state.lock:
            out.update(pid=os.getpid(), sessions=len(self.state.sessions), watches=sum(map(len, self.state.watches.values())),
                       digest=self.state.digest())
        return out

    def connect(self, hello):
        if not self.raft.info()["serving"]:
            return dict(error=NOT_READY)
        deadline = time.monotonic() + self.catch_up_wait
        sid = hello.get("sid", 0)
        if type(sid) is not int or sid < 0:
            return dict(error=BAD)
        if sid:
            seen = hello.get("seen", 0)
            if type(seen) is not int or seen < 0:
                return dict(error=BAD)
            while time.monotonic() < deadline:
                if self.raft.info()["serving"]:
                    with self.state.lock:
                        if self.state.index >= max(sid, seen):
                            session = self.state.sessions.get(sid)
                            if session is None:
                                return dict(error=EXPIRED)
                            result = dict(sid=sid, timeout=session["timeout"], server_id=self.node_id)
                            self.touch(sid)
                            return result
                time.sleep(.02)
            return dict(error=NOT_READY)
        try:
            supplied = float(hello.get("timeout", 5))
            if not -1e9 < supplied < 1e9:
                return dict(error=BAD)
            timeout = max(self.session_min, min(self.session_max, supplied))
        except (TypeError, ValueError):
            return dict(error=BAD)
        result = self.commit(dict(op="open", timeout=timeout))
        if "error" in result:
            return result
        self.touch(result["sid"])
        return dict(sid=result["sid"], timeout=timeout, server_id=self.node_id)

    def touch(self, sid):
        with self.touches_lock:
            self.touches.add(sid)

    def forward(self, peer, timeout, **fields):
        if not self.peer_allowed(peer):
            raise ConnectionError("peer is unreachable")
        return exchange(self.peers[peer], dict(op="forward", id=self.node_id, **fields), timeout=timeout)

    def internal(self, req):
        if not self.raft.info()["serving"] or self.raft.info()["role"] != "leader":
            return dict(error=NOT_READY)
        if "touches" in req:
            for sid in req["touches"]:
                if type(sid) is int and sid > 0:
                    self.touch(sid)
            return {}
        cmd = req.get("command")
        if not isinstance(cmd, dict) or not isinstance(cmd.get("pid"), str) or not self.valid_command(cmd):
            return dict(error=BAD)
        try:
            return dict(index=self.raft.propose(cmd, timeout=3))
        except RaftUnavailable:
            return dict(error=NOT_READY)

    def valid_command(self, cmd):
        op = cmd.get("op")
        try:
            if op == "open":
                return type(cmd["timeout"]) in (int, float) and self.session_min <= cmd["timeout"] <= self.session_max
            if op not in ("create", "delete", "set", "sync", "close"):
                return False
            if type(cmd["sid"]) is not int or cmd["sid"] <= 0:
                return False
            if op == "close":
                return True
            if not valid_path(cmd["path"]):
                return False
            if op in ("create", "set"):
                size(cmd["data"])
            if op == "create" and (type(cmd["mode"]) is not int or not 0 <= cmd["mode"] <= 3):
                return False
            if op in ("set", "delete") and (type(cmd["version"]) is not int or not -0x80000000 <= cmd["version"] <= 0x7fffffff):
                return False
            return type(cmd.get("seq", 0)) is int and cmd.get("seq", 0) >= 0
        except (KeyError, TypeError, ValueError):
            return False

    def commit(self, cmd):
        pid = cmd["pid"] = uuid.uuid4().hex
        wait = queue.SimpleQueue()
        with self.state.lock:
            self.pending[pid] = wait
        try:
            deadline = time.monotonic() + 3
            while not self.stopped.is_set() and (left := deadline - time.monotonic()) > 0:
                status = self.raft.info()
                try:
                    if status["role"] == "leader" and status["serving"]:
                        ix = self.raft.propose(cmd, timeout=left)
                    elif status["leader_id"] in self.peers and status["serving"]:
                        reply = self.forward(status["leader_id"], left, command=cmd)
                        ix = reply.get("index")
                    else:
                        ix = None
                    if ix is not None:
                        # A follower owes a local apply, even after a leader acknowledgement.
                        try:
                            return wait.get(timeout=max(0., deadline - time.monotonic()))
                        except queue.Empty:
                            break
                except (RaftUnavailable, OSError, EOFError, ValueError):
                    # An acknowledged or applied write may have lost its response.
                    # The client retries using the same write sequence number.
                    try:
                        return wait.get_nowait()
                    except queue.Empty:
                        break
                time.sleep(.03)
            return dict(error=NOT_READY)
        finally:
            with self.state.lock:
                self.pending.pop(pid, None)

    def operate(self, sid, req, notify, send_frame):
        op = req.get("op")
        with self.state.lock:
            if sid not in self.state.sessions:
                result = dict(error=EXPIRED)
            elif op in ("get", "exists", "children"):
                result = self.state.read(op, req.get("path"), notify if req.get("watch") else None)
            elif op == "restore":
                restored = req.get("watches")
                if (not isinstance(restored, dict) or type(restored.get("zxid")) is not int
                    or not all(isinstance(restored.get(k, []), list) and all(map(valid_path, restored.get(k, [])))
                               for k in ("data", "exist", "child"))):
                    result = dict(error=BAD)
                else:
                    self.state.restore(restored, notify)
                    result = {}
            elif op == "ping":
                result = {}
            else:
                result = None
            if result is not None:
                send_frame(dict(response={**result, "zxid": self.state.index}))
                return
        if op in ("create", "delete", "set", "sync", "close"):
            cmd = dict(op=op, sid=sid, seq=req.get("seq", 0), path=req.get("path"),
                       data=req.get("data", ""), version=req.get("version", -1), mode=req.get("mode", 0))
            result = self.commit(cmd) if self.valid_command(cmd) else dict(error=BAD)
        else:
            result = dict(error=BAD)
        with self.state.lock:
            send_frame(dict(response={**result, "zxid": self.state.index}))

    def maintain(self):
        last_flush = 0
        while not self.stopped.wait(.05):
            status = self.raft.info()
            now = time.monotonic()
            with self.state.lock:
                sessions = {sid: s["timeout"] for sid, s in self.state.sessions.items()}
            if not status["serving"]:
                with self.connections_lock:
                    for sock in self.connections:
                        stop_socket(sock)
            if status["role"] == "leader":
                if self.term != status["term"]:
                    self.alive.clear()
                    self.term = status["term"]
                with self.touches_lock:
                    for sid in self.touches:
                        if sid in sessions:
                            self.alive[sid] = now
                    self.touches.clear()
                self.alive = {sid: self.alive.get(sid, now) for sid in sessions}
                if status["serving"]:
                    for sid, last in list(self.alive.items()):
                        if now - last >= sessions[sid]:
                            # An old leader must never forward its expiry decisions to a
                            # successor. The successor owes each session a fresh timeout.
                            try:
                                self.raft.propose(dict(op="close", sid=sid), expected_term=self.term)
                            except RaftUnavailable:
                                break
            elif now - last_flush >= min(.25, self.session_min / 4) and status["leader_id"] in self.peers and self.peer_allowed(status["leader_id"]):
                with self.touches_lock:
                    touches, self.touches = self.touches, set()
                if touches:
                    try:
                        response = self.forward(status["leader_id"], .2, touches=list(touches))
                        if "error" in response:
                            raise OSError
                    except (OSError, EOFError, ValueError):
                        with self.touches_lock:
                            self.touches.update(touches)
                last_flush = now


def parse_peers(value):
    peers = {}
    for entry in value.split(","):
        node, address = entry.strip().split("=", 1)
        node = int(node)
        if node < 1 or node in peers:
            raise ValueError("peer IDs must be unique and positive")
        peers[node] = addr(address)
    return peers


def main(argv=None):
    parser = ArgumentParser(prog="zkserver")
    parser.add_argument("-id", type=int, default=1)
    parser.add_argument("-peers", type=parse_peers, default="1=127.0.0.1:7001")
    parser.add_argument("-client", type=addr, default="127.0.0.1:8001")
    parser.add_argument("-client-peers", type=parse_peers, help="optional ID=client-address list for compatibility")
    parser.add_argument("-data", "-dir", type=Path)
    parser.add_argument("-fsync", nargs="?", const="true", default="true", choices=("true", "false"))
    parser.add_argument("-session-min", type=duration, default=2.)
    parser.add_argument("-session-max", type=duration, default=60.)
    parser.add_argument("-debug", action="store_true")
    parser.add_argument("-heartbeat", type=duration, default=.05)
    parser.add_argument("-election-min", type=duration, default=.25)
    parser.add_argument("-election-max", type=duration, default=.5)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.debug else logging.INFO)
    if not 0 < args.session_min <= args.session_max or not 0 < args.heartbeat < args.election_min <= args.election_max:
        parser.error("invalid session or election timing")
    peers = args.peers
    if args.id not in peers:
        parser.error("own -id must appear in -peers")
    clients = args.client_peers or {}
    clients[args.id] = args.client
    if args.client_peers and set(clients) != set(peers):
        parser.error("-client-peers must contain the same IDs as -peers")
    svc = Service(args.id, peers, clients, args.data or Path.home() / ".zkdata-python" / str(args.id),
                  fsync=args.fsync == "true", heartbeat=args.heartbeat,
                  session_min=args.session_min, session_max=args.session_max,
                  election_min=args.election_min, election_max=args.election_max).start()
    done = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: done.set())
    print(f"zkserver {args.id} listening on {svc.address[0]}:{svc.address[1]}", flush=True)
    done.wait()
    svc.close()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as exc:
        raise SystemExit(f"zkserver: {exc}") from None

