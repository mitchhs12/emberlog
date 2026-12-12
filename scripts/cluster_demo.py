#!/usr/bin/env python3
"""Verify acknowledged writes across leader loss, quorum loss and a full restart."""

import argparse
import http.client
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BINARY = Path(os.environ.get("EMBERLOG_BIN", ROOT / "target/release/emberlog")).resolve()
QUERY = "/v1/records?limit=500&direction=forward"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def batch(stage, count=32):
    return [{"timestamp_ns": 1_700_000_000_000_000_000 + i // 2,
             "labels": {"demo": "crash", "source": f"proof-{i % 8}"},
             "line": f"{stage}-{i}"} for i in range(count)]


class Cluster:
    def __init__(self, directory, voters):
        self.nodes = tuple(range(1, voters + 1))
        self.directory = directory
        self.children = {}
        self.cluster_id = secrets.token_hex(16)
        self.expected = {}
        self.initialized = set()
        self.members = {}
        # Reserve all loopback ports at once to avoid duplicates.
        with ExitStack() as stack:
            for node in self.nodes:
                sock = stack.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                self.members[node] = f"127.0.0.1:{sock.getsockname()[1]}"

    def start(self, *nodes):
        env = {k: v for k, v in os.environ.items() if not k.startswith("EMBERLOG_")}
        env.update(TMPDIR=str(self.directory), NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
        for node in nodes:
            require(node not in self.children, f"node {node} already started")
            command = [BINARY, "cluster", "--node-id", str(node),
                       "--members", ",".join(self.members.values()),
                       "--cluster-id", self.cluster_id, "--data-dir", self.directory / str(node)]
            if node not in self.initialized:
                command.append("--init")
                self.initialized.add(node)
            with (self.directory / f"{node}.log").open("ab") as log:
                self.children[node] = subprocess.Popen(command, env=env, stdout=log,
                                                       stderr=subprocess.STDOUT)

    def crash(self, *nodes):
        for node in nodes:
            child = self.children[node]
            child.kill()
            require(child.wait(timeout=5) == -signal.SIGKILL, f"node {node} exited unexpectedly")
            del self.children[node]

    def request(self, node, path, records=None, timeout=8, reject_success=False):
        conn = http.client.HTTPConnection(self.members[node], timeout=timeout)
        try:
            if records is None:
                conn.request("GET", path)
            else:
                conn.request("POST", path, json.dumps({"records": records}),
                             {"Content-Type": "application/json"})
            response = conn.getresponse()
            # A minority's 201 is a failure even if its response body never arrives.
            if reject_success:
                require(response.status == 503, f"isolated node returned HTTP {response.status}")
            return response.status, json.load(response) if response.status in (200, 201) else None
        finally:
            conn.close()

    def converge(self, *, caught_up=False):
        deadline = time.monotonic() + 30
        states = {}
        while time.monotonic() < deadline:
            for node, child in self.children.items():
                require(child.poll() is None, f"node {node} exited with {child.returncode}")
            try:
                states = {n: self.request(n, "/cluster/status", timeout=1)[1] for n in self.children}
                if all(s and s["id"] == n for n, s in states.items()):
                    leaders = [n for n, s in states.items() if s["role"].lower() == "leader"]
                    if len(leaders) == 1 and all(s["leader"] == leaders[0] for s in states.values()):
                        leader = states[leaders[0]]
                        if not caught_up or all(
                                s["last_applied"] == leader["last_applied"]
                                and s["partitions"] == leader["partitions"]
                                and sum(s["partitions"]) >= len(self.expected)
                                for s in states.values()):
                            return leader
            except (OSError, http.client.HTTPException):
                pass  # The listener can still be starting or recovering its log.
            time.sleep(0.05)
        raise RuntimeError(f"cluster did not converge: {states}")

    def append(self, leader, stage):
        records = batch(stage)
        status, ack = self.request(leader, "/v1/records", records)
        require(status == 201 and ack["durability"] == "quorum"
                and ack["accepted"] == len(ack["positions"]) == len(records),
                f"{stage}: unexpected acknowledgement {status} {ack}")
        require({p["partition"] for p in ack["positions"]} == set(range(4)),
                f"{stage}: batch did not cover all four partitions")
        for record, position in zip(records, ack["positions"]):
            self.expected[record["line"]] = {**record, **position}

    def verify(self, leader):
        status, data = self.request(leader, QUERY)
        require(status == 200 and data["count"] == len(data["records"]), "invalid query response")
        rows = data["records"]
        keys = [(r["timestamp_ns"], r["partition"], r["offset"]) for r in rows]
        require(keys == sorted(keys) and len({k[1:] for k in keys}) == len(rows),
                "unordered records or reused offsets")
        by_id = {r["line"]: r for r in rows}
        require(len(by_id) == len(rows), "duplicate record after replay")
        for key, expected in self.expected.items():
            row = by_id.get(key)
            require(row and row["version"] == 1 and isinstance(row["ingested_at_ns"], int)
                    and all(row[k] == v for k, v in expected.items()), f"lost or changed {key}")
            # Pin server-generated fields too, including ingestion timestamps.
            self.expected[key] = row
        require(set(by_id) - self.expected.keys() <= {"minority-0"}, "unexpected record")
        return len(rows)

    def minority(self, node, records=None):
        try:
            code, _ = self.request(node, QUERY if records is None else "/v1/records",
                                   records, reject_success=True)
            return code
        except (TimeoutError, socket.timeout):
            return "timeout"

    def exercise(self):
        self.start(*self.nodes)
        first = self.converge()
        old = first["id"]
        follower = next(n for n in self.nodes if n != old)
        code, _ = self.request(follower, "/v1/records", batch("follower", 1))
        require(code in (307, 308, 409, 503), f"follower returned HTTP {code}")
        self.append(old, "original")
        self.verify(old)
        print(f"Killing leader {old} after {len(self.expected)} acknowledged records", file=sys.stderr)
        # Remove the largest tolerable minority, including the leader.
        removed = (old,) if len(self.nodes) == 3 else (old, follower)
        self.crash(*removed)
        second = self.converge()
        new = second["id"]
        require(second["term"] > first["term"], "failover did not advance the term")
        self.verify(new)
        self.append(new, "failover")
        self.verify(new)

        peer = next(n for n in self.children if n != new)
        committed = self.converge(caught_up=True)["partitions"]
        self.crash(peer)
        print(f"Testing node {new} without a quorum", file=sys.stderr)
        write = self.minority(new, batch("minority", 1))
        read = self.minority(new)
        status, state = self.request(new, "/cluster/status")
        require(status == 200 and state["partitions"] == committed,
                "a node without quorum published a new record")
        self.start(peer)
        restored = self.converge()["id"]
        self.append(restored, "restored")
        self.verify(restored)
        self.start(*removed)
        caught = self.converge(caught_up=True)
        self.verify(caught["id"])

        print("Restarting all nodes from their original data directories", file=sys.stderr)
        self.crash(*self.nodes)
        self.start(*self.nodes)
        final = self.converge(caught_up=True)
        count = self.verify(final["id"])
        require(caught["partitions"] == final["partitions"]
                and sum(final["partitions"]) == count, "partition offsets changed on restart")
        return {"voters": len(self.nodes), "removed_at_failover": list(removed),
                "leader_before": old, "leader_after_failover": new,
                "term_before": first["term"], "term_after_failover": second["term"],
                "follower_write": code, "minority_write": write, "minority_read": read,
                "caught_up_offsets": caught["partitions"], "restart_offsets": final["partitions"],
                "acknowledged_records": len(self.expected), "verified_after_restart": len(self.expected),
                "unacknowledged_records": count - len(self.expected)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--voters", type=int, choices=(3, 5), default=3)
    args = parser.parse_args()
    # Let an interrupted CI job unwind the finally block and reap owned children.
    signal.signal(signal.SIGTERM, lambda signum, _frame: sys.exit(128 + signum))
    with tempfile.TemporaryDirectory(prefix="emberlog-cluster-") as work:
        cluster = Cluster(Path(work), args.voters)
        try:
            result = cluster.exercise()
        except Exception:
            for log in cluster.directory.glob("*.log"):
                print(log.name, log.read_bytes()[-1500:].decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            for child in cluster.children.values():
                child.kill()
                child.wait(timeout=5)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
