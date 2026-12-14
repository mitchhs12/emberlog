#!/usr/bin/env python3
"""Capture and independently check concurrent four-partition append/read histories."""

import argparse
import copy
import http.client
import json
import random
import signal
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

from cluster_demo import Cluster, require

# One stable stream on each partition, ordered by partition number. Every batch
# updates all four. Its offset therefore witnesses its position in the total order.
STREAMS = (0, 4, 1, 5)
READ = "/v1/records?paginate=true&limit=7&direction=backward"


def batch(key, stamp):
    return [dict(labels={"demo": "crash", "source": f"proof-{i}"},
                 timestamp_ns=stamp, line=f"{key}/{p}") for p, i in enumerate(STREAMS)]


def invoke(cluster, node, key, stamp=None, drop=False):
    op = dict(key=key, stamp=stamp, node=node, start=time.monotonic_ns())
    rows = batch(key, stamp) if stamp is not None else None
    try:
        if drop:
            # Send the request once and close without learning its outcome.
            conn = http.client.HTTPConnection(cluster.members[node], timeout=5)
            try:
                conn.request("POST", "/v1/records", json.dumps({"records": rows}),
                             {"Content-Type": "application/json"})
            finally:
                conn.close()
            code, body = 0, None
        else:
            code, body = cluster.request(node, "/v1/records" if rows else READ, rows)
    except (OSError, http.client.HTTPException):
        code, body = 0, None
    op.update(stop=time.monotonic_ns(), status=code, result=body)
    return op


def capture(cluster, seed):
    rng = random.Random(seed)
    cluster.start(*cluster.nodes)
    old = cluster.converge()["id"]
    ops = [invoke(cluster, old, "initial", 1), invoke(cluster, old, "before")]
    require([o["status"] for o in ops] == [201, 200], "initial read/write failed")
    ops.append(invoke(cluster, old, "lost-reply", 2, drop=True))
    for run in range(2):
        node = old if run == 0 else cluster.converge()["id"]
        ready = Event()
        plans = [[None if rng.randrange(3) == 0 else rng.randrange(7) for _ in range(12)]
                 for _ in range(4)]

        def client(number):
            history = []
            for i, stamp in enumerate(plans[number]):
                if i == 6:
                    ready.set()
                history.append(invoke(cluster, node, f"{run}-{number}-{i}", stamp))
            return history

        with ThreadPoolExecutor(max_workers=len(plans)) as pool:
            jobs = [pool.submit(client, i) for i in range(len(plans))]
            require(ready.wait(timeout=30), "load stalled")
            if run == 0:
                cluster.crash(old)
            for job in jobs:
                ops.extend(job.result())
    cluster.start(old)
    cluster.converge(caught_up=True)
    cluster.crash(*cluster.nodes)
    cluster.start(*cluster.nodes)
    leader = cluster.converge(caught_up=True)["id"]
    ops.append(invoke(cluster, leader, "terminal"))
    require(ops[-1]["status"] == 200, "terminal read failed")
    partitions = []
    for p in range(4):
        status, page = cluster.request(leader, f"/v1/replay?partition={p}&limit=500")
        require(status == 200 and page["until"] == page["next_offset"] == page["count"]
                and page["count"] == len(page["records"]), "incomplete final replay")
        partitions.append(page["records"])
    origin = min(op["start"] for op in ops)
    for op in ops:
        op["start"] -= origin
        op["stop"] -= origin
    return dict(seed=seed, operations=ops, partitions=partitions)


def verify(history):
    # This checker consumes only the saved HTTP observations. It has no access
    # to the process manager, Raft log, dashboards, Rust code or implementation state.
    parts, ops = history["partitions"], history["operations"]
    total = len(parts[0])
    require(len(parts) == 4 and all(len(rows) == total for rows in parts), "partial batch")
    writes = {op["key"]: op for op in ops if op["stamp"] is not None}
    require(len(set(o["key"] for o in ops)) == len(ops), "reused operation id")
    order = {}
    for i, first in enumerate(parts[0]):
        key = first["line"].split("/")[0]
        require(key in writes and key not in order, "invented or duplicate batch")
        order[key] = i + 1
        for p, row in enumerate(batch(key, writes[key]["stamp"])):
            expected = dict(row, partition=p, offset=i, version=1, ingested_at_ns=first["ingested_at_ns"])
            require(parts[p][i] == expected, "changed payload, offset or batch order")

    points = []
    acks = reads = unresolved = 0
    for op in ops:
        code, body, key = op["status"], op["result"], op["key"]
        start, stop = op["start"], op["stop"]
        require(stop >= start, "invalid interval")
        if code in (0, 503, 429):
            # A lost response may correspond to one committed operation.
            if key in writes:
                require(code != 429 or key not in order, "overloaded request committed")
                unresolved += 1
                if key in order:
                    points.append((order[key], 0, start, float("inf")))
            continue
        if key in writes:
            require(code == 201 and key in order, "acknowledged batch lost")
            rank = order[key]
            positions = [dict(partition=p, offset=rank - 1) for p in range(4)]
            require(body == dict(accepted=4, durability="quorum", positions=positions), "bad ack")
            points.append((rank, 0, start, stop))
            acks += 1
        else:
            require(code == 200, "unexpected read result")
            rank = body["high_watermarks"][0]
            require(0 <= rank <= total and body["high_watermarks"] == [rank] * 4, "torn read")
            rows = [r for part in parts for r in part[:rank]]
            rows.sort(key=lambda r: (r["timestamp_ns"], r["partition"], r["offset"]), reverse=True)
            require(body["records"] == rows[:7] and body["count"] == min(7, len(rows))
                    and bool(body["next_cursor"]) == (len(rows) > 7), "wrong committed prefix")
            points.append((rank, 1, start, stop))
            reads += 1
    # A read of prefix k follows write k and precedes write k+1. For equal
    # prefixes order reads by start time. Earliest feasible placement is greedy.
    earliest = 0
    for _, _, start, stop in sorted(points):
        earliest = max(earliest, start)
        require(earliest <= stop, "real-time order violated")
    require(acks and reads and ops[-1]["result"]["high_watermarks"] == [total] * 4, "bad terminal cut")
    return dict(seed=history["seed"], acknowledged_batches=acks, successful_reads=reads,
                uncertain_writes=unresolved, uncertain_committed=total - acks,
                recovered_records=total * 4, operations=len(ops))


def negative_controls(history):
    for change in ("torn", "rewritten", "bad_ack", "impossible_read"):
        altered = copy.deepcopy(history)
        if change == "torn":
            altered["partitions"][3].pop()
        elif change == "rewritten":
            altered["partitions"][0][0]["line"] += "x"
        elif change == "bad_ack":
            altered["operations"][0]["result"]["positions"][0]["offset"] += 1
        else:
            # The first read contains the initial batch before it was invoked.
            before = altered["operations"][0]["start"] - 1
            altered["operations"][1].update(start=before, stop=before)
        try:
            verify(altered)
        except RuntimeError:
            continue
        raise RuntimeError(f"checker missed {change}")


def save(path, histories):
    # Keep each observation on one line to make the captured evidence diffable.
    blocks = []
    for history in histories:
        ops = ",\n".join(json.dumps(op, separators=(",", ":")) for op in history["operations"])
        parts = ",\n".join("[\n" + ",\n".join(json.dumps(r, separators=(",", ":"))
                                                for r in rows) + "\n]" for rows in history["partitions"])
        blocks.append('{"seed":' + str(history["seed"]) + ',"operations":[\n' + ops
                      + '\n],"partitions":[\n' + parts + '\n]}')
    path.write_text("[\n" + ",\n".join(blocks) + "\n]\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--verify", type=Path, help="check a saved capture offline")
    mode.add_argument("--save", type=Path, help="save raw histories before checking")
    parser.add_argument("--seed", type=int, default=731)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, lambda signum, _frame: sys.exit(128 + signum))
    if args.verify:
        histories = json.loads(args.verify.read_bytes())
    else:
        histories = []
        for seed in range(args.seed, args.seed + args.runs):
            with tempfile.TemporaryDirectory(prefix="emberlog-history-") as root:
                cluster = Cluster(Path(root), 3)
                try:
                    histories.append(capture(cluster, seed))
                finally:
                    for child in cluster.children.values():
                        child.kill()
                        child.wait(timeout=5)
            if args.save:
                save(args.save, histories)
    require(histories, "no histories")
    results = [verify(h) for h in histories]
    for history in histories:
        negative_controls(history)
    print(json.dumps(dict(runs=results, negative_controls_per_run=4), indent=2))


if __name__ == "__main__":
    main()
