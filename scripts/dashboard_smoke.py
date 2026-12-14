#!/usr/bin/env python3
"""Verify live tail, dashboard accounting and SIGTERM with an open stream."""

import http.client
import json
import tempfile
import time
from contextlib import ExitStack, closing
from pathlib import Path

from benchmark import server
from cluster_demo import BINARY, Cluster, batch, require


def check(address, tail, durability):
    tail.request("GET", "/v1/tail")
    stream = tail.getresponse()
    require(stream.status == 200, f"tail returned {stream.status}")
    records = batch("console-probe", 16)
    with closing(http.client.HTTPConnection(address, timeout=10)) as client:
        client.request("POST", "/v1/records", json.dumps({"records": records}),
                       {"Content-Type": "application/json"})
        reply = client.getresponse()
        require(reply.status == 201, f"append returned {reply.status}")
        ack = json.load(reply)
        require(ack["durability"] == durability and ack["accepted"] == len(records),
                "unexpected acknowledgement")
        expected = {(p["partition"], p["offset"]): row["line"]
                    for p, row in zip(ack["positions"], records)}
        require(len(expected) == len(records), "ambiguous positions")
        while expected:
            line = stream.readline()
            require(line, "stream closed before all records arrived")
            if line.startswith(b"data:"):
                row = json.loads(line[5:])
                position = (row["partition"], row["offset"])
                require(expected.pop(position, None) == row["line"], "unexpected tail event")

        # The monitor exposes only completed one-second buckets.
        deadline = time.monotonic() + 5
        while True:
            client.request("GET", "/dashboard/data")
            response = client.getresponse()
            require(response.status == 200, "dashboard unavailable")
            data = json.load(response)
            if sum(p["requests"] for p in data["history"]):
                break
            require(time.monotonic() < deadline, "dashboard never counted the request")
            time.sleep(0.1)
        require(sum(p["offset"] for p in data["partitions"]) == 16, "offset mismatch")
        require(sum(p["records"] for p in data["history"]) == 16, "record mismatch")
        require(sum(p["requests"] for p in data["history"]) == 1, "request mismatch")
        require((data["cluster"] is not None) == (durability == "quorum"), "wrong mode")
        require("console-probe" not in json.dumps(data), "record content appeared in counters")
    return stream


def main():
    with ExitStack() as clients:
        with server(BINARY) as (address, _):
            tail = clients.enter_context(closing(http.client.HTTPConnection(address, timeout=10)))
            stream = check(address, tail, "fsync")
        require(not stream.read().strip(), "unexpected events after shutdown")
    with tempfile.TemporaryDirectory(prefix="emberlog-console-") as work:
        group = Cluster(Path(work), 3)
        try:
            group.start(*group.nodes)
            leader = group.converge()["id"]
            address = group.members[leader]
            with closing(http.client.HTTPConnection(address, timeout=10)) as tail:
                stream = check(address, tail, "quorum")
                child = group.children[leader]
                child.terminate()
                require(child.wait(timeout=10) == 0, "leader failed to drain")
                require(not stream.read().strip(), "unexpected events after leader shutdown")
        finally:
            for child in group.children.values():
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=5)
    print("PASS: both modes delivered all 16 events, recorded one append and drained the open tail.")


if __name__ == "__main__":
    main()
