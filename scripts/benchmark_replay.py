#!/usr/bin/env python3
"""Warm, single-stream replay through two Python clients on loopback."""

import argparse
import asyncio
import http.client
import json
import platform
import re
import statistics
import subprocess
import tempfile
import time
from contextlib import closing, contextmanager
from importlib.metadata import version
from pathlib import Path

import nats
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy, StorageType

from benchmark import ROOT, host_info, server, source_hash
from cluster_demo import require
from market_replay import canonical, digest, generate

SUBJECT = "market.sim"
PAGE = 128


@contextmanager
def jetstream(binary):
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".emberlog-bench-") as tmp:
        log = Path(tmp) / "server.log"
        with log.open("wb") as output:
            child = subprocess.Popen([binary, "-js", "-sd", tmp, "-a", "127.0.0.1", "-p", "-1"],
                                     stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and child.poll() is None:
                lines = log.read_text()
                match = re.search(r"Listening for client connections on (127\.0\.0\.1:\d+)", lines)
                if match and "Server is ready" in lines:
                    yield "nats://" + match[1]
                    return
                time.sleep(.02)
            raise RuntimeError("NATS failed to start " + log.read_text()[-400:])
        finally:
            if child.poll() is None:
                child.terminate()
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise


def seed(conn, events):
    partition = None
    for start in range(0, len(events), 256):
        rows = [dict(timestamp_ns=e["exchange_ns"], labels={"feed": "synthetic_l2"},
                     line=canonical(e).decode()) for e in events[start:start + 256]]
        conn.request("POST", "/v1/records", json.dumps({"records": rows}),
                     {"Content-Type": "application/json"})
        response = conn.getresponse()
        ack = json.load(response)
        require(response.status == 201 and ack["durability"] == "fsync"
                and ack["accepted"] == len(rows), "seed write failed")
        if partition is None:
            partition = ack["positions"][0]["partition"]
        require(ack["positions"] == [dict(partition=partition, offset=start + i)
                                     for i in range(len(rows))], "wrong seed position")
    return partition


def ember_pass(conn, partition, events, start):
    pages, decoded = [], []
    begin, cpu = time.perf_counter_ns(), time.process_time_ns()
    for offset in range(start, len(events), PAGE):
        conn.request("GET", f"/v1/replay?partition={partition}&offset={offset}&until={len(events)}&limit={PAGE}")
        response = conn.getresponse()
        page = json.load(response)
        decoded.extend(json.loads(row["line"]) for row in page["records"])
        pages.append((response.status, page))
    elapsed = (time.perf_counter_ns() - begin) / 1e6, (time.process_time_ns() - cpu) / 1e6
    require(decoded == events[start:], "incorrect EmberLog replay")
    pos = start
    for status, page in pages:
        require(status == 200 and page["count"] == len(page["records"])
                and page["until"] == len(events), "invalid page")
        for row in page["records"]:
            require(row["partition"] == partition and row["offset"] == pos, "bad offset")
            pos += 1
        require(page["next_offset"] == pos, "bad continuation")
    return elapsed


async def nats_pass(js, events, start):
    config = ConsumerConfig(ack_policy=AckPolicy.NONE, deliver_policy=DeliverPolicy.BY_START_SEQUENCE,
                            opt_start_seq=start + 1)
    sub = await js.pull_subscribe(SUBJECT, stream="SIM", config=config)
    info = await sub.consumer_info()
    pages, decoded = [], []
    try:
        begin, cpu = time.perf_counter_ns(), time.process_time_ns()
        for offset in range(start, len(events), PAGE):
            messages = await sub.fetch(min(PAGE, len(events) - offset), timeout=5)
            decoded.extend(json.loads(msg.data) for msg in messages)
            pages.append(messages)
        elapsed = (time.perf_counter_ns() - begin) / 1e6, (time.process_time_ns() - cpu) / 1e6
        require(decoded == events[start:], "incorrect JetStream replay")
        for i, msg in enumerate((m for group in pages for m in group), start + 1):
            require(msg.metadata.sequence.stream == i, "bad stream sequence")
        return elapsed
    finally:
        await sub.unsubscribe()
        await js.delete_consumer("SIM", info.name)


async def push_pass(js, events, start):
    # Include consumer creation here because delivery can race subscribe().
    config = ConsumerConfig(ack_policy=AckPolicy.NONE, deliver_policy=DeliverPolicy.BY_START_SEQUENCE,
                            opt_start_seq=start + 1)
    received, decoded = [], []
    ready = asyncio.Event()

    async def receive(message):
        received.append(message)
        decoded.append(json.loads(message.data))
        if len(received) == len(events) - start:
            ready.set()

    begin, cpu = time.perf_counter_ns(), time.process_time_ns()
    sub = await js.subscribe(SUBJECT, stream="SIM", config=config, cb=receive, manual_ack=True)
    try:
        await asyncio.wait_for(ready.wait(), timeout=5)
        elapsed = (time.perf_counter_ns() - begin) / 1e6, (time.process_time_ns() - cpu) / 1e6
        require(decoded == events[start:], "incorrect push replay")
        for i, msg in enumerate(received, start + 1):
            require(msg.metadata.sequence.stream == i, "bad push sequence")
        return elapsed
    finally:
        info = await sub.consumer_info()
        await sub.unsubscribe()
        await js.delete_consumer("SIM", info.name)


async def run(args):
    events = generate()
    report = dict(host=host_info(), source_sha256=source_hash(), python=platform.python_version(),
                  nats_py=version("nats-py"), page_size=PAGE, events=len(events), event_sha256=digest(events),
                  nats_server=subprocess.check_output([args.nats_server, "-v"], text=True).strip(), runs=[])
    with server(ROOT / "target/release/emberlog") as (address, _), closing(
            http.client.HTTPConnection(address, timeout=10)) as conn, jetstream(args.nats_server) as url:
        partition = seed(conn, events)
        nc = await nats.connect(url, allow_reconnect=False)
        try:
            js = nc.jetstream()
            await js.add_stream(name="SIM", subjects=[SUBJECT], storage=StorageType.FILE, num_replicas=1)
            for seq, e in enumerate(events, 1):
                ack = await js.publish(SUBJECT, canonical(e))
                require(ack.seq == seq, "noncontiguous seed")
            for start in [0, 1001]:
                samples = {"emberlog": [], "jetstream_pull": [], "jetstream_push": []}
                client_cpu = {k: [] for k in samples}
                for trial in range(args.trials + 1):
                    order = list(samples)
                    index = trial % len(order)
                    for key in order[index:] + order[:index]:
                        if key == "emberlog":
                            ms = ember_pass(conn, partition, events, start)
                        elif key == "jetstream_pull":
                            ms = await nats_pass(js, events, start)
                        else:
                            ms = await push_pass(js, events, start)
                        if trial:
                            samples[key].append(ms[0])
                            client_cpu[key].append(ms[1])
                report["runs"].append(dict(offset=start, rows=len(events) - start, samples_ms=samples, client_cpu_ms=client_cpu,
                                            median_ms={k: statistics.median(v) for k, v in samples.items()}))
        finally:
            await nc.close()
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nats-server", default="nats-server")
    parser.add_argument("--trials", type=int, default=21)
    options = parser.parse_args()
    require(options.trials > 0, "expected positive trial count")
    print(json.dumps(asyncio.run(run(options)), indent=2))
