"""Deterministic ZooKeeper-style replicated state and local one-shot watches."""
from collections import defaultdict
from hashlib import blake2b
import base64
import json
from threading import RLock

BAD = "ErrBadArguments"
MISSING = "ErrNoNode"
EXPIRED = "ErrSessionExpired"
NOT_READY = "ErrNotReady"
DATA_LIMIT = 1 << 20
PATH_LIMIT = 1024


def valid_path(path):
    return (isinstance(path, str) and path.startswith("/") and "\0" not in path
            and len(path.encode("utf-8", "surrogatepass")) <= PATH_LIMIT
            and (path == "/" or all(x not in ("", ".", "..") for x in path[1:].split("/"))))


def split(path):
    parent, _, name = path.rpartition("/")
    return parent or "/", name


def encode_data(value):
    return base64.b64encode(value).decode("ascii")


def size(data):
    if not isinstance(data, str) or len(data) > 4 * ((DATA_LIMIT + 2) // 3):
        raise ValueError("invalid data")
    n = len(base64.b64decode(data, validate=True))
    if n > DATA_LIMIT:
        raise ValueError("data too large")
    return n


class Node:
    def __init__(self, zxid=0, stamp=0, data="", length=0, owner=0):
        self.data = data
        self.children = set()
        self.stat = dict(Czxid=zxid, Mzxid=zxid, Pzxid=zxid, Ctime=stamp, Mtime=stamp,
                         Version=0, Cversion=0, EphemeralOwner=owner, DataLength=length, NumChildren=0)


class State:
    def __init__(self):
        self.lock = RLock()
        self.nodes = {"/": Node()}
        self.sessions = {}
        self.watches = defaultdict(set)
        self.index = 0

    def watch(self, kind, path, notify):
        self.watches[kind, path].add(notify)

    def forget(self, notify):
        with self.lock:
            for key, watchers in list(self.watches.items()):
                watchers.discard(notify)
                if not watchers:
                    del self.watches[key]

    def trigger(self, path, event):
        kinds = {"deleted": ("data", "child"), "children": ("child",)}.get(event, ("data",))
        callbacks = set()
        for kind in kinds:
            callbacks.update(self.watches.pop((kind, path), ()))
        for notify in callbacks:
            notify(dict(type=event, path=path, zxid=self.index))

    def restore(self, watches, notify):
        before = watches["zxid"]
        for key in ("data", "exist", "child"):
            for path in watches.get(key, []):
                node = self.nodes.get(path)
                kind = "child" if key == "child" else "data"
                if key == "exist":
                    event = "created" if node else None
                elif not node:
                    event = "deleted"
                elif kind == "child":
                    event = "children" if node.stat["Pzxid"] > before else None
                else:
                    event = "changed" if node.stat["Mzxid"] > before else None
                if event:
                    notify(dict(type=event, path=path, zxid=self.index))
                else:
                    self.watch(kind, path, notify)

    def apply(self, ix, cmd):
        with self.lock:
            return self._apply(ix, cmd)

    def _apply(self, ix, cmd):
        self.index = ix
        if cmd is None:
            return {}
        op = cmd["op"]
        sid = cmd.get("sid", 0)
        session = self.sessions.get(sid)
        if op == "open":
            self.sessions[ix] = dict(timeout=cmd["timeout"], seq=0, result={}, ephemeral=set())
            return dict(sid=ix)
        if op == "close":
            if session is not None:
                for path in sorted(session["ephemeral"]):
                    self.write("delete", path, {"version": -1}, session, sid)
                del self.sessions[sid]
                return dict(sid=sid)
            return {}
        if op == "sync":
            return {}
        if session is None:
            return dict(error=EXPIRED)
        seq = cmd.get("seq", 0)
        if 0 < seq <= session["seq"]:
            return session["result"]
        result = self.write(op, cmd.get("path"), cmd, session, sid)
        if seq > 0:
            session.update(seq=seq, result=result)
        return result

    def write(self, op, path, cmd, session, sid):
        if not valid_path(path):
            return dict(error=BAD)
        if op in ("create", "set"):
            try:
                length = size(cmd["data"])
            except (KeyError, ValueError):
                return dict(error=BAD)
        node = self.nodes.get(path)
        if op == "create":
            if path == "/":
                return dict(error="ErrNodeExists")
            parent_path, name = split(path)
            parent = self.nodes.get(parent_path)
            if not parent:
                return dict(error=MISSING)
            if parent.stat["EphemeralOwner"]:
                return dict(error="ErrNoChildrenForEphemerals")
            if cmd["mode"] & 2:
                suffix = f'{parent.stat["Cversion"]:010d}'
                path, name = path + suffix, name + suffix
                if not valid_path(path):
                    return dict(error=BAD)
            if path in self.nodes:
                return dict(error="ErrNodeExists")
            storage = self.nodes[path] = Node(self.index, cmd["stamp"], cmd["data"],
                                              length, sid if cmd["mode"] & 1 else 0)
            if cmd["mode"] & 1:
                session["ephemeral"].add(path)
            parent.children.add(name)
            self.child_change(parent)
            self.trigger(path, "created")
            self.trigger(parent_path, "children")
            return dict(path=path, stat=storage.stat.copy())
        if op == "delete" and path == "/":
            return dict(error=BAD)
        if node is None:
            return dict(error=MISSING)
        if cmd.get("version", -1) not in (-1, node.stat["Version"]):
            return dict(error="ErrBadVersion")
        if op == "delete":
            if node.children:
                return dict(error="ErrNotEmpty")
            del self.nodes[path]
            if owner := self.sessions.get(node.stat["EphemeralOwner"]):
                owner["ephemeral"].discard(path)
            parent_path, name = split(path)
            parent = self.nodes[parent_path]
            parent.children.remove(name)
            self.child_change(parent)
            self.trigger(path, "deleted")
            self.trigger(parent_path, "children")
            return {}
        if op == "set":
            node.data = cmd["data"]
            node.stat.update(Version=node.stat["Version"] + 1, Mzxid=self.index,
                             Mtime=cmd["stamp"], DataLength=length)
            self.trigger(path, "changed")
            return dict(stat=node.stat.copy())
        return dict(error=BAD)

    def child_change(self, parent):
        parent.stat.update(Cversion=parent.stat["Cversion"] + 1, Pzxid=self.index,
                           NumChildren=len(parent.children))

    def read(self, op, path, notify=None):
        with self.lock:
            return self._read(op, path, notify)

    def _read(self, op, path, notify):
        if not valid_path(path):
            return dict(error=BAD)
        node = self.nodes.get(path)
        if notify and (node is not None or op == "exists"):
            self.watch("child" if op == "children" else "data", path, notify)
        if not node:
            return dict(exists=False) if op == "exists" else dict(error=MISSING)
        result = dict(stat=node.stat.copy())
        if op == "get":
            result["data"] = node.data
        elif op == "exists":
            result["exists"] = True
        else:
            result["children"] = sorted(node.children)
        return result

    def digest(self):
        nodes = {p: [n.data, n.stat, sorted(n.children)] for p, n in self.nodes.items()}
        sessions = {i: {**s, "ephemeral": sorted(s["ephemeral"])} for i, s in self.sessions.items()}
        return int.from_bytes(blake2b(json.dumps([nodes, sessions], sort_keys=True).encode(),
                                      digest_size=8).digest(), "big")

