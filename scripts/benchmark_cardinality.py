#!/usr/bin/env python3
"""Compare release binaries on copies of a closed WAL with unique request IDs."""

import argparse
import hashlib
import http.client
import json
import math
import shutil
import statistics
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from urllib.parse import urlencode

from benchmark import IN_FLIGHT, LINE_BYTES, ROOT, STREAMS, host_info, offsets, server, source_hash
from benchmark_queries import BASE_NS, INTERVAL, counters
from cluster_demo import require


def row(i, unique):
    return {"timestamp_ns": BASE_NS + max(0, i - 1000),
            "labels": {"service": f"load-{i % STREAMS}", "request_id": f"{i if unique else 0:08d}"},
            "line": f"record-{i:06d}".ljust(LINE_BYTES, "x")}


def send(conn, rows):
    body = json.dumps({"records": rows})
    start = time.perf_counter_ns()
    conn.request("POST", "/v1/records", body, {"Content-Type": "application/json"})
    response = conn.getresponse()
    ack = json.load(response)
    stop = time.perf_counter_ns()
    require(response.status == 201 and ack["durability"] == "fsync"
            and ack["accepted"] == len(ack["positions"]) == len(rows), "bad write")
    return start, stop


def query(conn, selector, expected):
    path = "/v1/records?" + urlencode(dict(selector="{" + selector + "}", direction="backward", limit=10))
    start = time.perf_counter_ns()
    conn.request("GET", path)
    response = conn.getresponse()
    data = json.load(response)
    stop = time.perf_counter_ns()
    rows = data["records"]
    require(response.status == 200 and data["count"] == len(rows) == len(expected), "wrong count")
    require(all(all(r[k] == v for k, v in e.items()) for r, e in zip(rows, expected)), "wrong result")
    return rows, start, stop


def measure(conn, unique, args, reference):
    last = args.history - 1
    last -= (last - 7) % STREAMS
    cases = {"missing": ('service="missing"', []),
             "present": ('service="load-7"', [row(last - i * STREAMS, unique) for i in range(10)])}
    if unique:
        mid = args.history // 2
        cases["request"] = (f'request_id="{mid:08d}"', [row(mid, True)])
    result = {}
    for name, (selector, expected) in cases.items():
        frozen, _, _ = query(conn, selector, expected)
        require(frozen == reference.setdefault(name, frozen), "binaries returned different records")
        before, times = counters(conn), []
        for _ in range(args.reads):
            rows, start, stop = query(conn, selector, expected)
            require(rows == frozen, "unstable read")
            times.append((stop - start) / 1e6)
        work = {k: (v - before[k]) / len(times) for k, v in counters(conn).items()}
        result[name] = dict(work, p50_ms=statistics.median(times), samples_ms=times,
                            sha256=hashlib.sha256(json.dumps(frozen, sort_keys=True).encode()).hexdigest())
    return result


def appends(address, args, mixed):
    def writer(n):
        with closing(http.client.HTTPConnection(address, timeout=30)) as conn:
            return [send(conn, [row(args.history + i, True)]) for i in range(n, args.requests, IN_FLIGHT)]

    reads = []
    with ThreadPoolExecutor(max_workers=IN_FLIGHT) as pool:
        workers = [pool.submit(writer, n) for n in range(IN_FLIGHT)]
        if mixed:
            with closing(http.client.HTTPConnection(address, timeout=30)) as conn:
                tick = time.monotonic() + INTERVAL
                while any(not f.done() for f in workers):
                    time.sleep(max(0, tick - time.monotonic()))
                    if all(f.done() for f in workers):
                        break
                    before = counters(conn)
                    _, start, stop = query(conn, 'service="missing"', [])
                    frames = counters(conn)["frames_scanned"] - before["frames_scanned"]
                    reads.append((start, stop, frames))
                    tick += INTERVAL
                    while tick < time.monotonic():
                        tick += INTERVAL
        writes = [w for worker in workers for w in worker.result()]
    require(sum(offsets(address)) == args.history + args.requests, "write count mismatch")
    first, last = min(b for _, b in writes), max(b for _, b in writes)
    # Exclude reads that straddle the first or last acknowledgement.
    reads = [((b - a) / 1e6, f) for a, b, f in reads if first <= a < b <= last]
    require(not mixed or reads, "no overlapping reads, increase --requests")
    times = sorted((b - a) / 1e6 for a, b in writes)
    return {"append_p99_ms": times[math.ceil(len(times) * .99) - 1],
            "missing_ms": [m for m, _ in reads], "missing_frames": [f for _, f in reads]}


def run(args, tmp, binaries, unique):
    seed = tmp / ("unique" if unique else "constant")
    with server(binaries[-1][1], seed) as (address, _), closing(
            http.client.HTTPConnection(address, timeout=30)) as conn:
        for i in range(0, args.history, 1000):
            send(conn, [row(j, unique) for j in range(i, min(i + 1000, args.history))])
        ends = offsets(address)
        require(sum(ends) == args.history, "seed size mismatch")
    reference, results = {}, []
    for trial in range(args.trials if unique else 1):
        for name, binary in binaries[::1 if trial % 2 == 0 else -1]:
            result = {"binary": name, "trial": trial + 1}
            modes = ("mixed", "write_only") if unique and args.requests else ("frozen",)
            for mode in modes[::1 if trial % 2 == 0 else -1]:
                with tempfile.TemporaryDirectory(dir=tmp) as directory:
                    data = shutil.copytree(seed, Path(directory) / "data")
                    with server(binary, data) as (address, _), closing(
                            http.client.HTTPConnection(address, timeout=30)) as conn:
                        require(offsets(address) == ends, "recovery mismatch")
                        if mode != "write_only":
                            result["queries"] = measure(conn, unique, args, reference)
                        if mode != "frozen":
                            result[mode] = appends(address, args, mode == "mixed")
            print(name, trial + 1, "missing frames", result["queries"]["missing"]["frames_scanned"],
                  file=sys.stderr, flush=True)
            results.append(result)
    return {"offsets": ends, "runs": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, help="previous release binary")
    parser.add_argument("--history", type=int, default=100000)
    parser.add_argument("--reads", type=int, default=15)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--requests", type=int, default=2000, help="zero skips append windows")
    args = parser.parse_args()
    require(3000 <= args.history <= 99_999_999 and min(args.reads, args.trials) > 0 and args.requests >= 0, "bad size")
    binaries = [("current", ROOT / "target/release/emberlog")]
    if args.baseline:
        binaries.insert(0, ("baseline", args.baseline.resolve()))
    result = dict(host=host_info(), source_sha256=source_hash(), history=args.history,
                  binary_sha256={k: hashlib.sha256(b.read_bytes()).hexdigest() for k, b in binaries},
                  writers=IN_FLIGHT, requests_per_window=args.requests, mixed_interval_s=INTERVAL)
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".emberlog-bench-") as tmp:
        for unique in [False, True]:
            result["unique" if unique else "constant"] = run(args, Path(tmp), binaries, unique)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
