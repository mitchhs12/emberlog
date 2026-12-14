#!/usr/bin/env python3
"""Run a temporary three-voter dashboard with synthetic checkout traffic."""

import argparse
import math
import signal
import sys
import tempfile
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path

from cluster_demo import BINARY, Cluster, require

# Stream labels stay stable. Request-specific identifiers belong in the line.
EVENTS = (
    ("gateway", "us-east", "info", "POST /v1/orders status=201 duration_ms={ms} trace={trace}"),
    ("payments", "us-east", "info", "Authorization approved order={order} processor_ms={ms}"),
    ("inventory", "eu-central", "info", "Stock reserved sku={sku} units={qty} order={order}"),
    ("workers", "ap-south", "info", "Receipt delivered order={order} queue_ms={ms}"),
    ("inventory", "eu-central", "debug", "Cache hit sku={sku} ttl_s={ms}"),
    ("gateway", "us-east", "info", "GET /v1/catalog/{sku} status=200 duration_ms={ms}"),
    ("workers", "ap-south", "warn", "Retry scheduled job={trace} attempt=2 backoff_ms=500"),
    ("payments", "us-east", "info", "Settlement posted order={order} duration_ms={ms}"),
    ("workers", "ap-south", "info", "Shipment queued order={order} trace={trace}"),
    ("inventory", "eu-central", "info", "Stock reconciled sku={sku} available={ms}"),
    ("payments", "us-east", "debug", "Idempotency key matched trace={trace}"),
    ("gateway", "us-east", "warn", "Slow upstream route=/v1/shipping duration_ms=5{ms:02d}"),
    ("payments", "us-east", "error", "Provider timed out order={order} timeout_ms=1500"),
)


def event(i):
    service, region, level, template = EVENTS[i % len(EVENTS)]
    line = template.format(ms=8 + (i * 37) % 87, trace=f"{i * 2654435761 % 2**32:08x}",
                           sku=4000 + i % 319, order=820000 + i // 4, qty=1 + i % 3)
    return {"labels": {"service": service, "level": level, "region": region}, "line": line}


def publish(cluster, leader, first, count):
    rows = [event(i) for i in range(first, first + count)]
    code, ack = cluster.request(leader, "/v1/records", rows, timeout=6)
    if first and code == 503:
        # A timeout may already have committed. Never retry the same log lines.
        return False
    require(code == 201 and ack["accepted"] == len(ack["positions"]) == count
            and ack["durability"] == "quorum", f"unexpected acknowledgement (HTTP {code})")
    if first == 0:
        require({p["partition"] for p in ack["positions"]} == set(range(4)),
                "initial demo data did not reach all four partitions")
    return True


def stream(cluster, pool, duration):
    cluster.start(*cluster.nodes)
    leader = cluster.converge()["id"]
    publish(cluster, leader, 0, 32)
    print(f"http://{cluster.members[leader]}/dashboard", flush=True)
    print(f"Synthetic traffic for {duration}s. Press Ctrl-C to stop.", file=sys.stderr)
    started = time.monotonic()
    sent = 32
    pending = set()
    while time.monotonic() - started < duration:
        # Fixed concurrency and no catch-up bursts if the disk is slow.
        if pending:
            done, pending = wait(pending, timeout=None if len(pending) == 4 else 0,
                                 return_when=FIRST_COMPLETED)
            outcomes = [request.result() for request in done]
            if not all(outcomes):
                # Re-discover an elected leader, bounding the recovery wait.
                print("Write unavailable. Checking quorum before sending fresh events.", file=sys.stderr)
                active = cluster.converge()["id"]
                if active != leader:
                    leader = active
                    print(f"http://{cluster.members[leader]}/dashboard", flush=True)
                time.sleep(0.25)
        elapsed = time.monotonic() - started
        if elapsed >= duration:
            break
        rate = 14 + 6 * math.sin(elapsed * 0.7) + 3 * math.cos(elapsed * 0.19)
        count = 20 + int(10 * math.sin(elapsed * 1.4)) + sent % 13
        pending.add(pool.submit(publish, cluster, leader, sent, count))
        sent += count
        time.sleep(min(1 / rate, duration - elapsed))
    for request in pending:
        request.result()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=int, default=900, help="traffic duration in seconds")
    args = parser.parse_args()
    if args.duration < 1:
        parser.error("--duration must be positive")
    if not BINARY.is_file():
        parser.error("build with cargo build --release --locked --features cluster first")
    signal.signal(signal.SIGTERM, lambda signum, _frame: sys.exit(128 + signum))
    with tempfile.TemporaryDirectory(prefix="emberlog-dashboard-") as work, ThreadPoolExecutor(4) as pool:
        cluster = Cluster(Path(work), 3)
        try:
            stream(cluster, pool, args.duration)
        except KeyboardInterrupt:
            pass
        except Exception:
            for log in cluster.directory.glob("*.log"):
                print(log.name, log.read_bytes()[-1500:].decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            for child in cluster.children.values():
                child.kill()
            for child in cluster.children.values():
                child.wait(timeout=5)


if __name__ == "__main__":
    main()
