"""Real-process latency and failover benchmarks with compatible CSV columns."""
from concurrent.futures import ThreadPoolExecutor
import csv
from pathlib import Path
import math
import queue
from tempfile import TemporaryDirectory
from threading import Event, Thread
import time

from .client import Client, CoordinationError, SEQUENTIAL
from .cluster import Cluster, local_ports
from .server import addr

LATENCY = "n op target clients fsync run p50_us p95_us p99_us max_us mean_us ops_per_s".split()
FAILOVER = "n trial writer_on_leader elect_ms first_write_ms unavail_ms".split()


def register(parser, default):
    commands = parser.add_subparsers(dest="benchmark", required=True)
    for name in ("latency", "failover"):
        p = commands.add_parser(name)
        p.add_argument("-n", type=int, default=3)
        p.add_argument("-dir", default=default)
        p.add_argument("-bin")
        p.add_argument("-fsync", default="true", choices=("true", "false"))
        p.add_argument("-out", default=f"results/{name}.csv")
        if name == "latency":
            p.add_argument("-op", dest="operations", default="create,set,get,exists,syncget")
            p.add_argument("-target", default="leader,follower")
            for key, default_value in (("ops", 10000), ("warmup", 1000), ("clients", 1), ("runs", 5)):
                p.add_argument("-" + key, type=int, default=default_value)
        else:
            p.add_argument("-trials", type=int, default=20)
            p.add_argument("-writer-on-leader", action="store_true")


def pinned(cluster, node):
    addresses = cluster.addresses()
    addresses = addresses[node - 1:] + addresses[:node - 1]
    client = Client(addresses, fixed_order=True)
    if client.connected_server != addr(addresses[0]):
        client.abandon()
        raise RuntimeError(f"benchmark could not connect to server {node}")
    return client


def write_csv(filename, columns, row):
    path = Path(filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists() or path.stat().st_size == 0
    with path.open("a", newline="") as out:
        writer = csv.writer(out)
        if new:
            writer.writerow(columns)
        writer.writerow(row)


def measure(clients, op, count, run, stop):
    def workload(i, client):
        rows = []
        key = f"/bench/k{i}"
        for j in range(count // len(clients) + (i < count % len(clients))):
            if stop.is_set():
                break
            begin = time.perf_counter()
            if op == "create":
                client.create(f"/bench/create/r{run}-c{i}-{j}-", mode=SEQUENTIAL)
            elif op == "set":
                client.set_data(key, b"value")
            elif op == "get":
                client.get(key)
            elif op == "exists":
                client.exists(key)
            elif op == "syncget":
                client.sync(key)
                client.get(key)
            else:
                raise ValueError(f"unknown operation {op}")
            rows.append((time.perf_counter() - begin) * 1e6)
        return rows

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=len(clients)) as pool:
        tasks = [pool.submit(workload, i, client) for i, client in enumerate(clients)]
        samples = [v for task in tasks for v in task.result()]
    if not samples or stop.is_set():
        return None
    return summarize(samples, time.perf_counter() - start)


def summarize(samples, elapsed):
    samples = sorted(samples)
    qs = [samples[max(0, math.ceil(len(samples) * p) - 1)] for p in (.50, .95, .99)]
    return qs + [samples[-1], sum(samples) / len(samples), len(samples) / elapsed]


def latency(args, cluster, stop, log):
    if min(args.ops, args.clients, args.runs) < 1 or args.warmup < 0:
        raise ValueError("invalid benchmark counts")
    leader = cluster.leader()
    for target in args.target.split(","):
        if target not in ("leader", "follower"):
            raise ValueError(f"unknown target {target}")
        node = leader if target == "leader" else leader % args.n + 1
        clients = []
        try:
            for _ in range(args.clients):
                clients.append(pinned(cluster, node))
            clients[0].ensure_path("/bench/create")
            for i in range(len(clients)):
                try:
                    clients[0].create(f"/bench/k{i}", b"value")
                except CoordinationError as exc:
                    if exc.code != "ErrNodeExists":
                        raise
            for op in args.operations.split(","):
                for run in range(1, args.runs + 1):
                    if stop.is_set():
                        return
                    if args.warmup:
                        measure(clients, op, args.warmup, -run, stop)
                    stats = measure(clients, op, args.ops, run, stop)
                    if stats:
                        write_csv(args.out, LATENCY, [args.n, op, target, args.clients, args.fsync, run,
                                                     *(f"{v:.2f}" for v in stats)])
                        log(f"n={args.n} {op} {target} clients={args.clients} run {run}: "
                            f"p50 {stats[0]:.2f} us  p95 {stats[1]:.2f} us  {stats[-1]:.0f} ops/s")
        finally:
            for client in clients:
                client.close()


def after_kill(writes, cutoff):
    first = next((done - cutoff for start, done in writes if start >= cutoff), 0.)
    from_i = max((i for i, (_, done) in enumerate(writes) if done <= cutoff), default=0)
    gap = max((writes[j][1] - writes[j-1][1] for j in range(from_i+1, len(writes))), default=0.)
    return first, gap


def failover(args, cluster, stop, log):
    if args.trials < 1:
        raise ValueError("trials must be positive")
    for trial in range(1, args.trials + 1):
        if stop.is_set():
            return
        cluster.wait_converged()
        leader = cluster.leader()
        old_term = next(info["term"] for node, _, info in cluster.infos() if node["id"] == leader)
        done = Event()
        times = queue.Queue()
        writes = []
        with pinned(cluster, leader if args.writer_on_leader else leader % args.n + 1) as client:
            key = f"/trial-{trial}"
            client.create(key)
            def writer():
                while not done.is_set() and not stop.is_set():
                    started = time.monotonic()
                    try:
                        client.set_data(key, b"value", timeout=12.)
                        times.put((started, time.monotonic()))
                    except (CoordinationError, TimeoutError) as exc:
                        times.put(exc)
                        break
            worker = Thread(target=writer, daemon=True)
            worker.start()
            try:
                first = times.get(timeout=5.)
                if isinstance(first, Exception):
                    raise first
                writes.append(first)
                if stop.wait(.3):
                    return
                killed = time.monotonic()
                cluster.kill(leader)
                until = killed + 10.
                while time.monotonic() < until:
                    if any(info and info["role"] == "leader" and info["term"] > old_term and info["serving"]
                           for _, _, info in cluster.infos()):
                        break
                    time.sleep(.01)
                else:
                    raise TimeoutError("no new leader")
                elected = time.monotonic()
                while True:
                    row = times.get(timeout=10.)
                    if isinstance(row, Exception):
                        raise row
                    writes.append(row)
                    if row[0] > elected:
                        break
                stop.wait(.2)
            finally:
                done.set()
                worker.join(13.)
                cluster.restart(leader)
            while not times.empty():
                row = times.get_nowait()
                if isinstance(row, Exception):
                    raise row
                writes.append(row)
            first, gap = after_kill(writes, killed)
            if not first:
                raise TimeoutError("no write started and finished after the crash")
            metrics = tuple(x * 1000 for x in (elected - killed, first, gap))
            write_csv(args.out, FAILOVER, [args.n, trial, str(args.writer_on_leader).lower(),
                                           *(f"{x:.1f}" for x in metrics)])
            log(f"n={args.n} trial {trial}: new leader after {metrics[0]:.1f} ms, "
                f"first write after {metrics[1]:.1f} ms, writes stopped for {metrics[2]:.1f} ms")


def run(args, stop, log):
    path = Path(args.dir).expanduser()
    path.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="bench-", dir=path) as work:
        cluster = Cluster(work, args.bin)
        cluster.start(args.n, **local_ports(args.n), fsync=args.fsync == "true")
        try:
            if args.benchmark == "latency":
                latency(args, cluster, stop, log)
            else:
                try:
                    failover(args, cluster, stop, log)
                except queue.Empty as exc:
                    raise TimeoutError("no confirmed write in failover trial") from exc
        finally:
            cluster.stop()

