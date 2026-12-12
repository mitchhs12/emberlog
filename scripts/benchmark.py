#!/usr/bin/env python3
"""Run paired, local release trials and print a machine-readable report to stdout."""

import argparse
import hashlib
import http.client
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PARTITIONS = 4
STREAMS = 64
IN_FLIGHT = 8
LINE_BYTES = 128
WARMUP = 100
SIZES = (1, 100)


def read(*command):
    return subprocess.check_output(command, cwd=ROOT, text=True).strip()


def source_hash(root=ROOT):
    """Identify the exact Rust inputs even when the report precedes its commit."""
    digest = hashlib.sha256()
    files = ["Cargo.toml", "Cargo.lock", "rust-toolchain.toml"]
    files.extend(sorted(str(p.relative_to(root)) for p in (root / "src").rglob("*.rs")))
    for name in files:
        digest.update(name.encode() + b"\0" + (root / name).read_bytes() + b"\0")
    return digest.hexdigest()


def host_info():
    # Only machine characteristics. Avoid hostnames, absolute paths and device identifiers.
    info = {"os": platform.system(), "arch": platform.machine(), "logical_cpus": os.cpu_count()}
    if sys.platform == "darwin":
        info.update(os="macOS " + read("sw_vers", "-productVersion"),
                    cpu=read("sysctl", "-n", "machdep.cpu.brand_string"),
                    memory_bytes=int(read("sysctl", "-n", "hw.memsize")))
        device = read("df", "-P", ".").splitlines()[-1].split()[0]
        for line in read("mount").splitlines():
            if line.startswith(device + " on "):
                info["filesystem"] = line.rsplit("(", 1)[1].split(",")[0]
    elif sys.platform.startswith("linux"):
        info["kernel"] = platform.release()
        info["memory_bytes"] = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
        info["filesystem"] = read("stat", "-f", "-c", "%T", ".")
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                info["cpu"] = line.split(":", 1)[1].strip()
                break
    return info


def listen_address(server, log, timeout=15):
    deadline = time.monotonic() + timeout
    while server.poll() is None and time.monotonic() < deadline:
        for line in log.read_text().splitlines():
            if line.startswith("{") and line.endswith("}"):
                fields = json.loads(line).get("fields", {})
                if fields.get("message") == "EmberLog is ready":
                    host, port = fields["address"].split(":")
                    if host != "127.0.0.1" or not 0 < int(port) <= 65535:
                        raise RuntimeError("expected an ephemeral loopback address")
                    return fields["address"]
        time.sleep(0.02)
    raise RuntimeError(f"server did not start: {log.read_text()[-500:]}")


def offsets(address):
    connection = http.client.HTTPConnection(address, timeout=5)
    try:
        connection.request("GET", "/v1/partitions")
        response = connection.getresponse()
        partitions = json.load(response)
        if response.status != 200 or len(partitions) != PARTITIONS or not all(
                p["healthy"] and p["partition"] == i for i, p in enumerate(partitions)):
            raise RuntimeError("bad partition status")
        return [p["next_offset"] for p in partitions]
    finally:
        connection.close()


@contextmanager
def server(binary, data_dir=None, *options, startup_timeout=15):
    """Run an isolated loopback server and reap only that process on exit."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("EMBERLOG_")}
    env.update(RUST_LOG="emberlog=info", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".emberlog-bench-") as work:
        log = Path(work) / "server.log"
        serve = [binary, "--json-logs", "serve", "--bind", "127.0.0.1:0",
                 "--data-dir", data_dir or Path(work) / "data",
                 "--partitions", str(PARTITIONS), *options]
        with log.open("wb") as output:
            process = subprocess.Popen(serve, stdout=output, stderr=subprocess.STDOUT, env=env)
        try:
            yield listen_address(process, log, startup_timeout), env
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise
        if process.returncode:
            raise RuntimeError(f"broker exited with {process.returncode}")


def load_command(binary, address, batch, requests):
    return [binary, "load", "--url", f"http://{address}", "--json",
            "--batch-size", str(batch), "--line-bytes", str(LINE_BYTES),
            "--streams", str(STREAMS), "--concurrency", str(IN_FLIGHT),
            "--records", str(requests * batch)]


def run_trial(binary, batch, requests):
    with server(binary) as (address, env):
        def measure(count):
            command = load_command(binary, address, batch, count)
            return json.loads(subprocess.check_output(command, env=env, timeout=180))

        measure(WARMUP)
        before = offsets(address)
        trial = measure(requests)
        after = offsets(address)
        delta = [end - start for start, end in zip(before, after)]
        if (trial["requests"] != requests or trial["records"] != batch * requests
                or sum(before) != WARMUP * batch or sum(delta) != trial["records"]
                or min(delta) <= 0):
            raise RuntimeError("partition offsets did not match the acknowledged writes")
        trial["partition_record_counts"] = delta
        return trial


def summary(trials):
    def stats(values):
        return {"min": min(values), "median": statistics.median(values), "max": max(values)}

    return {
        "records_per_second": stats([row["records_per_second"] for row in trials]),
        "request_latency_ms": {
            key: stats([row["request_latency_ms"][key] for row in trials])
            for key in ("p50", "p95", "p99")
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trials", type=int, default=5, help="pairs of runs")
    parser.add_argument("--requests", type=int, default=2000, help="measured requests per run")
    args = parser.parse_args()
    if args.trials < 1 or args.requests < STREAMS:
        parser.error(f"use at least one trial and {STREAMS} requests")
    subprocess.run(["cargo", "build", "--release", "--locked"], cwd=ROOT, check=True)
    target = json.loads(read("cargo", "metadata", "--locked", "--no-deps",
                             "--format-version", "1"))["target_directory"]
    binary = Path(target) / "release" / "emberlog"
    report = {
        "utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "host": host_info(),
        "rustc": read("rustc", "--version"),
        "profile": "release",
        "source_sha256": source_hash(),
        "partitions": PARTITIONS,
        "warmup_requests": WARMUP,
        "trials": [],
    }
    for i in range(args.trials):
        for batch in (SIZES if i % 2 == 0 else reversed(SIZES)):
            trial = run_trial(binary, batch, args.requests)
            report["trials"].append(trial)
            print(f"pair {i+1}, batch {batch}: {trial['records_per_second']:,.0f} records/s",
                  file=sys.stderr)
    report["summary_by_batch_size"] = {
        size: summary([row for row in report["trials"] if row["batch_size"] == size])
        for size in SIZES
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
