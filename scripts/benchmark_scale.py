#!/usr/bin/env python3
"""Run ordered, time-window and label queries over identical large WALs."""

import argparse
import hashlib
import http.client
import json
import shutil
import statistics
import sys
import tempfile
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

from benchmark import (IN_FLIGHT, LINE_BYTES, PARTITIONS, ROOT, STREAMS, host_info,
                       offsets, read, server)
from benchmark_queries import (BASE_NS, INTERVAL, QUERY, append_window, build,
                               counters, seed)

SEGMENT_BYTES = 16 << 20
OPTIONS = ("--segment-max-bytes", str(SEGMENT_BYTES))


def cases(count):
    middle = count // 2
    last = count - 1 - (count - 1 - 7) % STREAMS
    yield "latest", {}, range(count - 1, count - 11, -1)
    yield "window", {"start": BASE_NS + middle, "end": BASE_NS + middle + 9}, range(
        middle + 9, middle - 1, -1)
    yield "service", {"selector": '{service="load-7"}'}, range(last, last - 10 * STREAMS, -STREAMS)
    yield "absent", {"selector": '{service="missing"}'}, []


def query(conn, path, expected):
    started = time.perf_counter_ns()
    conn.request("GET", path)
    response = conn.getresponse()
    data = json.load(response)
    rows = data["records"]
    if response.status != 200 or data["count"] != len(expected) or len(rows) != len(expected):
        raise RuntimeError("invalid response to " + path)
    for row, i in zip(rows, expected):
        if (row["timestamp_ns"] != BASE_NS + i
                or row["line"] != f"seed sequence={i}".ljust(LINE_BYTES, "x")
                or row["labels"] != {"service": f"load-{i % STREAMS}", "source": "emberlog-load"}):
            raise RuntimeError("unexpected record in " + path)
    return rows, (time.perf_counter_ns() - started) / 1e6


def measure_reads(conn, count, reads, reference):
    results = {}
    for label, params, expected in cases(count):
        path = QUERY + ("&" + urlencode(params) if params else "")
        rows, _ = query(conn, path, expected)
        if reference.setdefault(label, rows) != rows:
            raise RuntimeError("builds returned different ordered records for " + path)
        start = counters(conn)
        times = []
        for _ in range(reads):
            actual, elapsed = query(conn, path, expected)
            if actual != rows:
                raise RuntimeError("result changed on frozen WAL")
            times.append(elapsed)
        work = {key: (value - start[key]) / reads for key, value in counters(conn).items()}
        results[label] = dict(work, median_ms=statistics.median(times), samples_ms=times,
                              records_sha256=hashlib.sha256(
                                  json.dumps(rows, sort_keys=True).encode()).hexdigest())
        print(f"  {label}: {statistics.median(times):.3f} ms, "
              f"{work['frames_scanned']:,.0f} frames", file=sys.stderr, flush=True)
    return results


def run(binary, directory, count, reference, args):
    # Never append to the shared seed. Each build gets its own copy for both workloads.
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".emberlog-bench-") as tmp:
        data = shutil.copytree(directory, Path(tmp) / "data")
        start = time.monotonic()
        with server(binary, data, *OPTIONS, startup_timeout=180) as (address, env):
            ready = time.monotonic() - start
            before = offsets(address)
            if sum(before) != count or min(before) <= 0:
                raise RuntimeError("unexpected recovered offsets")
            with closing(http.client.HTTPConnection(address, timeout=180)) as conn:
                result = {"recovered_offsets": before, "ready_seconds": ready,
                          "queries": measure_reads(conn, count, args.reads, reference),
                          "windows": []}
                for trial in range(args.trials):
                    pair = {}
                    modes = ("mixed", "write_only")
                    for mode in (modes if trial % 2 == 0 else reversed(modes)):
                        before = offsets(address)
                        pair[mode] = append_window(binary, address, env, conn, before,
                                                   args.requests, mode)
                        pair[mode]["start_records"] = sum(before)
                    result["windows"].append(pair)
                    print(f"  pair {trial+1}: mixed append p99 "
                          f"{pair['mixed']['append_p99_ms']:.2f} ms", file=sys.stderr, flush=True)
                return result


def compare(work, builds, args):
    report = {"utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "host": host_info(), "rustc": read("rustc", "--version"), "profile": "release",
              "source_sha256": builds, "partitions": PARTITIONS, "segment_bytes": SEGMENT_BYTES,
              "streams": STREAMS, "line_bytes": LINE_BYTES, "reads": args.reads,
              "append_concurrency": IN_FLIGHT, "mixed_read_interval_s": INTERVAL,
              "requests_per_window": args.requests, "runs": []}
    for index, count in enumerate(args.history):
        directory = work / str(count)
        seeded_offsets = seed(work / (next(iter(builds)) + ".bin"), directory, count, OPTIONS)
        reference = {}
        for name in (builds if index % 2 == 0 else reversed(builds)):
            print(f"{count:,} records, {name[:8]}", file=sys.stderr, flush=True)
            row = run(work / (name + ".bin"), directory, count, reference, args)
            if row["recovered_offsets"] != seeded_offsets:
                raise RuntimeError("per-partition recovery differs from the original WAL")
            report["runs"].append(dict(row, history=count, build=name))
    print(json.dumps(report, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare", metavar="REV", help="trusted local baseline with scan counters")
    parser.add_argument("--history", nargs="+", type=int, default=[1_000_000, 10_000_000])
    parser.add_argument("--reads", type=int, default=5, help="samples per frozen query")
    parser.add_argument("--trials", type=int, default=3, help="paired write windows per build")
    parser.add_argument("--requests", type=int, default=2000, help="appends per window")
    args = parser.parse_args()
    if (min(args.history) < 10 * STREAMS or len(set(args.history)) != len(args.history)
            or min(args.trials, args.reads) < 1 or args.requests < STREAMS):
        parser.error("use distinct histories >= 640, positive reads and trials and >= 64 writes")
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".emberlog-bench-") as tmp:
        work = Path(tmp)
        builds = build(work, [args.compare] if args.compare else [])
        compare(work, builds, args)


if __name__ == "__main__":
    main()
