"""zkcli command-line client."""
import argparse
from pathlib import Path
import queue
import signal
import sys
import threading
import time

from .client import Client, CoordinationError, EPHEMERAL, SEQUENTIAL, server_info
from .cluster import Cluster
from .recipes import Candidate, Mutex
from .server import duration


DEFAULT = str(Path.home() / ".zkdata-python")
EVENT = dict(created="NodeCreated", deleted="NodeDeleted", changed="NodeDataChanged",
             children="NodeChildrenChanged", expired="SessionExpired")


def log(line):
    print(time.strftime("%H:%M:%S") + "  " + line, flush=True)


def text(data):
    sys.stdout.buffer.write(data + b"\n")
    sys.stdout.buffer.flush()


def wait_event(watchers, stop):
    while not stop.wait(.025):
        for watcher in watchers:
            try:
                return watcher.get_nowait()
            except queue.Empty:
                pass
    return None


def show_event(event):
    if event:
        print(f'event {EVENT[event["type"]]} {event["path"]}', flush=True)


def info(addresses):
    for address in addresses:
        try:
            s = server_info(address)
            serving = "serving" if s["serving"] else "not serving"
            print(f'{address:21}  server {s["id"]}  {s["role"]:9}  term {s["term"]}  leader {s["leader_id"]}'
                  f'  commit {s["commit_index"]}  applied {s["last_applied"]}  {serving}'
                  f'  sessions {s["sessions"]}  watches {s["watches"]}')
        except (OSError, EOFError, ValueError) as exc:
            print(f"{address:21}  down ({exc})")


def cluster_cmd(args):
    cluster = Cluster(args.dir, args.bin)
    op = args.cluster_op
    if op == "start":
        leader = cluster.start(args.n)
        log(f"started {args.n} servers in {args.dir}, leader is {leader}")
    elif op == "stop":
        cluster.stop()
    elif op in ("kill", "restart"):
        getattr(cluster, op)(args.id)
        log(f"server {args.id} {'killed' if op == 'kill' else 'restarted'}")
    elif op == "leader":
        print(cluster.leader())
    elif op == "wipe":
        cluster.wipe()
        log(f"wiped the cluster in {args.dir}")
    else:
        for row, address, s in cluster.infos():
            print(f'server {row["id"]}  {address:21}  ' +
                  (f'pid {row["pid"]:<7}  {s["role"]:9}  term {s["term"]}  applied {s["last_applied"]}'
                   + ("  serving" if s["serving"] else "  not serving") if s else "down"))


def connect(args):
    return Client(args.servers.split(","), session_timeout=args.timeout, fixed_order=args.fixed)


def data_cmd(args, stop):
    op = args.op
    if op == "info":
        info(args.servers.split(","))
        return
    with connect(args) as client:
        if op == "create":
            print(client.create(args.path, args.data.encode(), args.e * EPHEMERAL + args.s * SEQUENTIAL))
        elif op == "set":
            stat = client.set_data(args.path, args.data.encode(), args.v)
            print(f'version {stat["Version"]}')
        elif op == "delete":
            client.delete(args.path, args.v)
        elif op in ("get", "ls"):
            read = ((client.get_w if args.w else client.get) if op == "get" else
                    (client.children_w if args.w else client.children))
            value, _, *watch = read(args.path)
            if op == "get":
                text(value)
            else:
                for name in value:
                    print(name, flush=True)
            if watch:
                show_event(wait_event(watch, stop))
        elif op == "stat":
            exists, s = client.exists(args.path)
            if not exists:
                raise CoordinationError("ErrNoNode")
            for key in ("Czxid", "Mzxid", "Pzxid", "Version", "Cversion", "EphemeralOwner", "DataLength", "NumChildren"):
                value = f'0x{s[key]:x}' if key == "EphemeralOwner" else s[key]
                print(key[0].lower() + key[1:], value)
        elif op == "sync":
            client.sync(args.path)
        elif op == "watch":
            while not stop.is_set():
                exists, stat, watch = client.exists_w(args.path)
                watches = [watch]
                if exists:
                    try:
                        children, _, child_watch = client.children_w(args.path)
                        watches.append(child_watch)
                    except CoordinationError as exc:
                        if exc.code != "ErrNoNode":
                            raise
                        children = []
                    log(f'{args.path}  version {stat["Version"]}  children [{" ".join(children)}]')
                else:
                    log(f"{args.path}  does not exist")
                event = wait_event(watches, stop)
                show_event(event)
                if event and event["type"] == "expired":
                    raise CoordinationError("ErrSessionExpired")
        elif op == "hold":
            states = client.watch_state()
            path = client.create(args.path, args.data.encode(), EPHEMERAL)
            def address():
                return ":".join(map(str, client.connected_server or ("", ""))).strip(":")
            log(f"holding {path}  session 0x{client.session_id:x}  server {address()}")
            while not stop.is_set():
                try:
                    state = states.get(timeout=.1)
                except queue.Empty:
                    continue
                log(f"session 0x{client.session_id:x} is {state}  server {address()}")
                if state == "expired":
                    raise CoordinationError("ErrSessionExpired")
            log(f"closing the session, {path} goes away")
        elif op in ("lock", "elect"):
            command = Mutex(client, args.dir) if op == "lock" else Candidate(client, args.dir, args.id)
            what = "waiting for" if op == "lock" else "campaigning in"
            log(f"{args.id} {what} {args.dir}  session 0x{client.session_id:x}")
            result = queue.Queue()
            def acquire():
                try:
                    command.acquire()
                    result.put(None)
                except (CoordinationError, TimeoutError) as exc:
                    result.put(exc)
            threading.Thread(target=acquire, daemon=True).start()
            while not stop.is_set():
                try:
                    err = result.get(timeout=.1)
                except queue.Empty:
                    continue
                if err:
                    raise err
                break
            if stop.is_set():
                return
            if op == "lock":
                log(f"{args.id} ACQUIRED  token {command.token()}")
            else:
                log(f"{args.id} is LEADER")
            deadline = time.monotonic() + args.hold if op == "lock" and args.hold else float("inf")
            while not stop.wait(.05) and time.monotonic() < deadline:
                if command.lost.is_set():
                    log(f'{args.id} LOST {"the lock" if op == "lock" else "leadership"} (session expired)')
                    raise RuntimeError("lock lost" if op == "lock" else "leadership lost")
            if op == "elect":
                log(f"{args.id} resigning")
            command.release()
            if op == "lock":
                log(f"{args.id} RELEASED")


def main(argv=None):
    p = argparse.ArgumentParser(prog="zkcli")
    p.add_argument("-servers", default="127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003")
    p.add_argument("-timeout", type=duration, default=5.)
    p.add_argument("-fixed", action="store_true")
    cmds = p.add_subparsers(dest="op", required=True)
    for name in ("create", "get", "set", "delete", "ls", "stat", "sync", "info", "watch", "hold"):
        a = cmds.add_parser(name)
        if name != "info":
            a.add_argument("path")
        if name in ("create", "hold", "set"):
            a.add_argument("data", nargs=None if name == "set" else "?", default="")
        if name == "create":
            a.add_argument("-e", action="store_true")
            a.add_argument("-s", action="store_true")
        if name in ("get", "ls"):
            a.add_argument("-w", action="store_true")
        if name in ("set", "delete"):
            a.add_argument("-v", type=int, default=-1)
    cluster = cmds.add_parser("cluster")
    cluster.add_argument("-dir", default=DEFAULT)
    cluster.add_argument("-bin")
    sub = cluster.add_subparsers(dest="cluster_op", required=True)
    for name in ("start", "stop", "kill", "restart", "status", "leader", "wipe"):
        a = sub.add_parser(name)
        if name == "start":
            a.add_argument("-n", type=int, default=3)
        if name in ("kill", "restart"):
            a.add_argument("id", type=int)
    for name in ("lock", "elect"):
        a = cmds.add_parser(name)
        a.add_argument("-dir", default="/locks/demo" if name == "lock" else "/election/demo")
        a.add_argument("-id", required=name == "elect", default="")
        if name == "lock":
            a.add_argument("-hold", type=duration, default=5.)
    from .bench import register, run
    register(cmds.add_parser("bench"), DEFAULT)
    args = p.parse_args(argv)
    if args.op == "elect" and not args.id:
        p.error("elect requires a nonempty -id")
    stop = threading.Event()
    if args.op in ("hold", "watch", "lock", "elect", "bench") or getattr(args, "w", False):
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())
    try:
        if args.op == "cluster":
            cluster_cmd(args)
        elif args.op == "bench":
            run(args, stop, log)
        else:
            data_cmd(args, stop)
        return 0
    except (OSError, EOFError, ValueError, CoordinationError, RuntimeError) as exc:
        prefix = "zk: " if isinstance(exc, CoordinationError) else ""
        print(f"zkcli: {prefix}{exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

