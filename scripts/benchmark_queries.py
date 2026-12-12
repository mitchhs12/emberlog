#!/usr/bin/env python3
"""Measure latest-10 HTTP reads alone and during durable single-record appends."""

import argparse
import http.client
import json
import math
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from benchmark import (IN_FLIGHT, LINE_BYTES, PARTITIONS, ROOT, STREAMS, host_info,
                       load_command, offsets, read, server, source_hash)

SEGMENT_BYTES = 1 << 20
SERVER_ARGS = ("--segment-max-bytes", str(SEGMENT_BYTES))
QUERY = "/v1/records?direction=backward&limit=10"
BASE_NS = 1_700_000_000_000_000_000
INTERVAL = 0.2
COUNTERS = ("frames_scanned", "segments_scanned", "segments_skipped")


def build(work, revisions):
    """Build each source tree in isolation without switching the checkout."""
    current_target = Path(json.loads(read("cargo", "metadata", "--locked", "--no-deps",
                                         "--format-version", "1"))["target_directory"])
    builds = {}
    for revision in revisions + [None]:
        root = ROOT
        name = "current"
        target = current_target
        if revision:
            name = read("git", "rev-parse", "--verify", "--end-of-options", revision + "^{commit}")
            root = work / name
            root.mkdir()
            # Keep Cargo's build cache separate from the disposable seed WALs.
            target = current_target / "query-bench" / name
            archive = subprocess.check_output(
                ["git", "archive", name, "Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "src"],
                cwd=ROOT)
            subprocess.run(["tar", "-xf", "-"], input=archive, cwd=root, check=True)
        subprocess.run(["cargo", "build", "--locked", "--release", "--target-dir", target],
                       cwd=root, check=True)
        shutil.copy2(target / "release" / "emberlog", work / (name + ".bin"))
        builds[name] = source_hash(root)
    return builds


def seed(binary, directory, count):
    # Serialize fixed timestamp batches so the segment boundaries are reproducible.
    with server(binary, directory, *SERVER_ARGS) as (address, _):
        with closing(http.client.HTTPConnection(address, timeout=30)) as conn:
            for first in range(0, count, 1000):
                records = [
                    {"timestamp_ns": BASE_NS + i,
                     "labels": {"service": f"load-{i % STREAMS}", "source": "emberlog-load"},
                     "line": f"seed sequence={i}".ljust(LINE_BYTES, "x")}
                    for i in range(first, min(first + 1000, count))]
                conn.request("POST", "/v1/records", json.dumps({"records": records}),
                             {"Content-Type": "application/json"})
                response = conn.getresponse()
                ack = json.load(response)
                if (response.status != 201 or ack["accepted"] != len(records)
                        or len(ack["positions"]) != len(records) or ack["durability"] != "fsync"):
                    raise RuntimeError("seed was not durably acknowledged")
        before = offsets(address)
        if sum(before) != count or min(before) <= 0:
            raise RuntimeError("incorrect seed offsets")
        return before


def counters(conn):
    conn.request("GET", "/metrics")
    response = conn.getresponse()
    lines = response.read().decode().splitlines()
    fields = dict(line.split() for line in lines if line.startswith("emberlog_query_"))
    return {k: int(fields[f"emberlog_query_{k}_total"]) for k in COUNTERS}


def latest(conn, path=QUERY, expected=None):
    start = time.perf_counter_ns()
    conn.request("GET", path)
    response = conn.getresponse()
    payload = json.load(response)
    records = payload["records"]
    keys = [(r["timestamp_ns"], r["partition"], r["offset"]) for r in records]
    if (response.status != 200 or payload["count"] != 10 or len(keys) != 10
            or keys != sorted(set(keys), reverse=True)
            or (expected is not None and records != expected)):
        raise RuntimeError("incorrect latest-10 response")
    return records, (time.perf_counter_ns() - start) / 1e6


def summarize(times, before, after):
    if not times:
        raise RuntimeError("no reads during ingestion, increase --requests")
    times.sort()
    work = {k: (after[k] - before[k]) / len(times) for k in COUNTERS}
    if work["frames_scanned"] < 10 or work["segments_scanned"] < 1:
        raise RuntimeError("invalid scan counters")
    return {"reads": len(times), **work,
            "p50_ms": times[math.ceil(len(times) * 0.50) - 1],
            "p95_ms": times[math.ceil(len(times) * 0.95) - 1]}


def frozen(conn, count, reads):
    expected, _ = latest(conn)
    if [r["timestamp_ns"] for r in expected] != [BASE_NS + count - i for i in range(1, 11)]:
        raise RuntimeError("unexpected seed results")
    recent = QUERY + "&start=" + str(expected[-1]["timestamp_ns"])
    latest(conn, recent, expected)
    result = {}
    for label, path in (("unrestricted", QUERY), ("recent", recent)):
        start = counters(conn)
        times = [latest(conn, path, expected)[1] for _ in range(reads)]
        result[label] = summarize(times, start, counters(conn))
    return result


def mixed_reads(conn, address, before, requests, process, deadline):
    # Exclude reads before the first commit or straddling the final commit.
    start = end = counters(conn)
    times = []
    final = sum(before) + requests
    tick = None
    while process.poll() is None and time.monotonic() < deadline:
        if tick is None:
            if offsets(address) == before:
                time.sleep(0.002)
                continue
            tick = time.monotonic()
        records, elapsed = latest(conn)
        if not any(r["offset"] >= before[r["partition"]] for r in records):
            raise RuntimeError("mixed query did not include a new record")
        current = counters(conn)
        if sum(offsets(address)) >= final:
            break
        times.append(elapsed)
        end = current
        tick += INTERVAL
        # Don't issue catch-up bursts if a read took longer than a period.
        tick = max(tick, time.monotonic())
        time.sleep(max(0, tick - time.monotonic()))
    return summarize(times, start, end)


def trial(binary, seed_dir, before, args):
    result = {}
    for mode in ("mixed", "write_only"):
        with tempfile.TemporaryDirectory(dir=ROOT, prefix=".emberlog-bench-") as work:
            data = shutil.copytree(seed_dir, Path(work) / "data")
            with server(binary, data, *SERVER_ARGS) as (address, env), closing(
                    http.client.HTTPConnection(address, timeout=30)) as conn:
                if offsets(address) != before:
                    raise RuntimeError("recovered offsets differ from the seed")
                if mode == "mixed":
                    result.update(frozen(conn, sum(before), args.reads))
                command = load_command(binary, address, 1, args.requests)
                deadline = time.monotonic() + 180
                with subprocess.Popen(command, stdout=subprocess.PIPE, env=env) as process:
                    try:
                        if mode == "mixed":
                            result["mixed"] = mixed_reads(
                                conn, address, before, args.requests, process, deadline)
                        report = json.loads(process.communicate(timeout=deadline - time.monotonic())[0])
                    finally:
                        if process.poll() is None:
                            process.kill()
                delta = [b - a for a, b in zip(before, offsets(address))]
                if (process.returncode or report["requests"] != args.requests
                        or report["records"] != args.requests or sum(delta) != args.requests
                        or min(delta) <= 0):
                    raise RuntimeError("unconfirmed appends or inconsistent offset growth")
                result.setdefault(mode, {}).update(
                    append_p99_ms=report["request_latency_ms"]["p99"],
                    records_per_second=report["records_per_second"], partition_growth=delta)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare", action="append", default=[], metavar="REV",
                        help="also build a trusted local revision with scan counters (repeatable)")
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--reads", type=int, default=25, help="reads per frozen query type")
    parser.add_argument("--requests", type=int, default=2000, help="single-record appends per run")
    args = parser.parse_args()
    if min(args.trials, args.reads) < 1 or args.requests < STREAMS:
        parser.error(f"use at least one trial, one read and {STREAMS} append requests")
    report = {"utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "host": host_info(), "rustc": read("rustc", "--version"), "profile": "release",
              "partitions": PARTITIONS, "segment_bytes": SEGMENT_BYTES, "streams": STREAMS,
              "line_bytes": LINE_BYTES, "append_concurrency": IN_FLIGHT, "requests": args.requests,
              "mixed_read_interval_s": INTERVAL, "trials": []}
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".emberlog-bench-") as tmp:
        work = Path(tmp)
        builds = build(work, args.compare)
        report["source_sha256"] = builds
        for count in (10_000, 100_000):
            directory = work / str(count)
            before = seed(work / "current.bin", directory, count)
            for index in range(args.trials):
                for name in (builds if index % 2 == 0 else reversed(builds)):
                    row = trial(work / (name + ".bin"), directory, before, args)
                    report["trials"].append(dict(row, history=count, build=name, trial=index + 1))
                    print(f"{count:,} #{index+1} {name[:8]}  "
                          f"read {row['unrestricted']['p50_ms']:.2f} ms  "
                          f"mixed {row['mixed']['p50_ms']:.2f} ms  "
                          f"append p99 {row['mixed']['append_p99_ms']:.2f} ms", file=sys.stderr)
        # Publish completed measurements even if temporary directory cleanup fails.
        print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
