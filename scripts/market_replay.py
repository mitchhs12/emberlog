#!/usr/bin/env python3
"""Rebuild synthetic level-2 books from durable offsets around a real leader crash."""

import argparse
import hashlib
import json
import os
import signal
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlencode

from cluster_demo import Cluster, require

BASE = 1_700_000_000_000_000_000
EVENT_CUT = BASE + 39_000_000
RECEIVE_CUT = EVENT_CUT + 100_000
SYMBOLS = [f"SIM{i}" for i in range(8)]
PAGE = 73


def canonical(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def generate():
    # Absolute quantities in lots. A zero cancels the entire price level.
    events = []
    for n, symbol in enumerate(SYMBOLS):
        for seq in range(1, 257):
            slot = (seq - 1) % 10
            bid = slot % 2 == 0
            ticks = 10000 + n * 200 + (-1 if bid else 1) * (1 + slot // 2)
            lots = 0 if seq % 23 == 0 else 1 + (seq * 37 + n * 13) % 97
            exchange = BASE + (seq - 1) // 4 * 1_000_000
            receive = exchange + ((seq - 1) % 4) * 20000 + n * 1000 + 500
            # Delay SIM0's feed starting with the last event at the cutoff.
            if n == 0 and seq >= 160:
                receive += 2_000_000
            events.append(dict(symbol=symbol, seq=seq, side="bid" if bid else "ask",
                               ticks=ticks, lots=lots, exchange_ns=exchange, receive_ns=receive))
    return sorted(events, key=lambda e: (e["receive_ns"], e["symbol"], e["seq"]))


def record(e):
    return {"labels": {"feed": "synthetic_l2", "symbol": e["symbol"]},
            "timestamp_ns": e["exchange_ns"], "line": canonical(e).decode()}


def reference(events):
    # Independent oracle. Resolve the last absolute update per price in reverse.
    levels, seen = {}, set()
    for e in reversed(events):
        symbol, side, price = e["symbol"], e["side"], str(e["ticks"])
        key = symbol, side, price
        if key in seen:
            continue
        seen.add(key)
        book = levels.setdefault(symbol, {"bid": {}, "ask": {}})
        if e["lots"]:
            book[side][price] = e["lots"]
    return levels


def empty():
    return dict(offsets=[0] * 4, sequences={}, books={}, chains=["00" * 32] * 4)


def apply(state, row):
    p = row["partition"]
    require(row["offset"] == state["offsets"][p], "missing or repeated WAL offset")
    event = json.loads(row["line"])
    symbol = event["symbol"]
    require(all(row[k] == v for k, v in record(event).items()), "record envelope mismatch")
    require(event["seq"] == state["sequences"].get(symbol, 0) + 1, "feed sequence gap or duplicate")
    book = state["books"].setdefault(symbol, {"bid": {}, "ask": {}})
    levels = book[event["side"]]
    price = str(event["ticks"])
    if event["lots"]:
        levels[price] = event["lots"]
    else:
        levels.pop(price, None)
    state["sequences"][symbol] = event["seq"]
    state["chains"][p] = digest([state["chains"][p], p, row["offset"], event])
    state["offsets"][p] += 1
    return event


def save(path, state):
    # Persist projection and next offsets as one local checkpoint.
    temporary = path.with_suffix(".tmp")
    with temporary.open("wb") as output:
        output.write(canonical(dict(state=state, sha256=digest(state))))
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)
    parent = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)


def load(path):
    data = json.loads(path.read_bytes())
    require(digest(data["state"]) == data["sha256"], "corrupt checkpoint")
    return data["state"]


def reject_bad_input(events):
    first, second, third = [e for e in events if e["symbol"] == "SIM0"][:3]
    for pair in [(first, third), (first, first), (second, first)]:
        state = empty()
        try:
            for i, event in enumerate(pair):
                apply(state, dict(record(event), partition=0, offset=i))
        except RuntimeError as error:
            require("sequence" in str(error), "unexpected rejection")
        else:
            raise RuntimeError("accepted bad feed sequence")


def publish(cluster, leader, events, positions):
    for i in range(0, len(events), 256):
        rows = [record(e) for e in events[i:i + 256]]
        status, ack = cluster.request(leader, "/v1/records", rows)
        require(status == 201 and ack["durability"] == "quorum"
                and ack["accepted"] == len(ack["positions"]) == len(rows), "bad acknowledgement")
        for row, pos in zip(rows, ack["positions"]):
            p = pos["partition"]
            require(pos["offset"] == len(positions[p]), "non-contiguous acknowledgement")
            positions[p].append(dict(row, **pos))


def get(cluster, leader, route, **params):
    status, body = cluster.request(leader, route + "?" + urlencode(params))
    require(status == 200 and body["count"] == len(body["records"]), "read failed")
    return body


def consume(cluster, leader, state, ends, positions, checkpoint=None, pause=False, capture=None):
    for p, end in enumerate(ends):
        while state["offsets"][p] < end:
            start = state["offsets"][p]
            data = get(cluster, leader, "/v1/replay", partition=p, offset=start, until=end, limit=PAGE)
            require(data["partition"] == p and data["until"] == end
                    and data["next_offset"] == min(start + PAGE, end)
                    and data["count"] == data["next_offset"] - start, "wrong replay boundary")
            for row in data["records"]:
                expected = positions[p][state["offsets"][p]]
                require(all(row[k] == v for k, v in expected.items()), "replayed payload changed")
                event = apply(state, row)
                if capture is not None:
                    capture.append(event)
            if checkpoint:
                save(checkpoint, state)
            if pause:
                return
    require(state["offsets"] == ends, "incomplete replay")


def event_cut(cluster, leader, page, expected):
    frozen = page["high_watermarks"]
    actual = []
    while True:
        require(frozen == page["high_watermarks"], "cursor moved its fence")
        actual.extend(page["records"])
        if page["next_cursor"] is None:
            break
        require(0 < page["count"] and len(actual) < len(expected), "cursor failed to advance")
        page = get(cluster, leader, "/v1/records", end=EVENT_CUT, cursor=page["next_cursor"], limit=137)
    expected = sorted(expected, key=lambda r: (r["timestamp_ns"], r["partition"], r["offset"]))
    require(len(actual) == len(expected) and all(all(row[k] == v for k, v in want.items())
            for row, want in zip(actual, expected)), "event-time query lost or changed records")
    return [json.loads(row["line"]) for row in actual]


def exercise(cluster, capture):
    events = generate()
    reject_bad_input(events)
    known = [e for e in events if e["receive_ns"] <= RECEIVE_CUT]
    at_exchange = [e for e in events if e["exchange_ns"] <= EVENT_CUT]
    require(len(at_exchange) == len(known) + 1, "expected exactly one delayed update")
    checkpoint = cluster.directory / "book.json"
    positions = [[] for _ in range(4)]
    cluster.start(*cluster.nodes)
    old = cluster.converge()["id"]
    publish(cluster, old, known, positions)
    prefix = [row for rows in positions for row in rows]
    page = get(cluster, old, "/v1/records", end=EVENT_CUT, paginate="true", limit=137)
    ends = page["high_watermarks"]
    require(ends == list(map(len, positions)) and min(ends) > 0, "incorrect committed prefix")
    consume(cluster, old, empty(), ends, positions, checkpoint, pause=True)
    first = load(checkpoint)["offsets"]
    require(first == [PAGE, 0, 0, 0], "consumer did not pause after its first page")
    cluster.crash(old)
    new = cluster.converge()["id"]
    publish(cluster, new, events[len(known):], positions)
    state = load(checkpoint)
    consume(cluster, new, state, ends, positions, checkpoint)
    require(state["books"] == reference(known), "receipt cut failed")
    known_hash = digest(state["books"])
    frozen = event_cut(cluster, new, page, prefix)
    require(reference(frozen) == state["books"], "cursor changed after failover")

    page = get(cluster, new, "/v1/records", end=EVENT_CUT, paginate="true", limit=137)
    final_ends = list(map(len, positions))
    require(page["high_watermarks"] == final_ends, "wrong final offsets")
    event_rows = [r for rows in positions for r in rows if r["timestamp_ns"] <= EVENT_CUT]
    later = event_cut(cluster, new, page, event_rows)
    historical = reference(later)
    require(historical == reference(at_exchange) and historical != state["books"], "lookahead missed")
    consume(cluster, new, state, final_ends, positions, checkpoint)
    require(state["books"] == reference(events) and load(checkpoint) == state, "bad final book")
    peer = next(n for n in cluster.children if n != new)
    cluster.converge(caught_up=True)
    cluster.crash(peer)
    cluster.request(new, "/v1/replay?partition=0", reject_success=True)
    cluster.start(old, peer)
    cluster.converge(caught_up=True)
    cluster.crash(*cluster.nodes)
    cluster.start(*cluster.nodes)
    final = cluster.converge(caught_up=True)
    require(final["partitions"] == final_ends, "restart changed offsets")
    cold = empty()
    consume(cluster, final["id"], cold, final_ends, positions, capture=capture)
    capture.sort(key=lambda e: (e["receive_ns"], e["symbol"], e["seq"]))
    require(capture == events, "cold output differs from synthetic input")
    require(cold == state, "cold replay differs from checkpoint recovery")
    return dict(events=len(events), instruments=len(SYMBOLS), cancellations=sum(e["lots"] == 0 for e in events),
                leader_before=old, leader_after=new, minority_replay_http=503, checkpoint_offsets=first,
                receipt_offsets=ends, final_offsets=final_ends, frozen_cursor_rows=len(frozen),
                receipt_cut=dict(count=len(known), sha256=known_hash, receive_ns=RECEIVE_CUT),
                exchange_cut=dict(count=len(later), sha256=digest(historical), exchange_ns=EVENT_CUT),
                delayed=next(e for e in events if e["symbol"] == "SIM0" and e["seq"] == 160),
                book_sha256=digest(state["books"]), cold_book_sha256=digest(cold["books"]),
                partition_chains=state["chains"], rejected_sequences=["gap", "duplicate", "out-of-order"])


def viewer(output, report, events):
    # Keep time deltas exact in JavaScript. Absolute Unix nanoseconds exceed 2^53.
    rows = [[e["exchange_ns"] - BASE, e["receive_ns"] - BASE, e["symbol"], e["seq"],
             e["side"], e["ticks"], e["lots"]] for e in events]
    info = dict(events=rows, symbols=SYMBOLS, exchange=EVENT_CUT - BASE, receipt=RECEIVE_CUT - BASE,
                leader=report["leader_before"], successor=report["leader_after"],
                checkpoint=report["checkpoint_offsets"], ends=report["final_offsets"],
                reference=report["book_sha256"], cold=report["cold_book_sha256"],
                known=report["receipt_cut"]["sha256"], historical=report["exchange_cut"]["sha256"])
    root = Path(__file__).resolve().parents[1]
    template = (root / "scripts/market_replay.html").read_text()
    mark = (root / "src/dashboard/mark.svg").read_text()
    data = canonical(info).decode().replace("<", r"\u003c")
    token = '"__EMBERLOG_TRACE__"'
    require(template.count(token) == 1 and template.count("<!--MARK-->") == 1, "broken viewer template")
    output.write_text(template.replace("<!--MARK-->", mark).replace(token, data))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--html", type=Path, help="write a standalone replay viewer")
    parser.add_argument("--trace", type=Path, help="write the verified synthetic events and summary")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, lambda signum, _frame: sys.exit(128 + signum))
    with tempfile.TemporaryDirectory(prefix="emberlog-book-") as work:
        cluster = Cluster(Path(work), 3)
        try:
            capture = []
            report = exercise(cluster, capture)
        finally:
            for child in cluster.children.values():
                child.kill()
                child.wait(timeout=5)
    if args.html:
        viewer(args.html, report, capture)
    if args.trace:
        args.trace.write_bytes(canonical(dict(report=report, events=capture)))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
