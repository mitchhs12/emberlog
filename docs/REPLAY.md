# Replay a committed history

A search orders events by their timestamps. A consumer follows the order in which a partition accepted records. When a delayed update arrives, these orders can disagree. EmberLog exposes both on the native HTTP API in `serve` and on the current `cluster` leader.

## Search through timestamp ties

```bash
curl --fail --get http://127.0.0.1:3100/v1/records \
  --data-urlencode 'selector={feed="synthetic_l2"}' \
  --data-urlencode 'direction=backward' \
  --data-urlencode 'limit=100' \
  --data-urlencode 'paginate=true'
```

The ordinary response contains `count` and `records`. A paginated response also includes the following fields.

| Field | Meaning |
| --- | --- |
| `high_watermarks` | Array indexed by partition number. Each value is the first offset **outside** the captured history, including records excluded by filters. |
| `next_cursor` | Opaque URL-safe token for the next page, or JSON `null` when complete. |

Repeat the same selector, substring, time range and direction, replacing `paginate=true` with `cursor=<token>`. The page size can change from 1 through 500. Keep the full token intact. Use a JSON parser that preserves 64-bit integers when handling timestamps or offsets.

The order is `(timestamp_ns, partition, offset)`. Backward reverses all three fields. A cursor resumes strictly beyond the last returned key, even when more than 500 records have identical timestamps. A new write whose timestamp belongs on a later page stays outside the captured history. Start another search to include new arrivals.

The stateless token carries the last key and the original offset boundaries. A versioned SHA-256 checksum binds these values to the parsed filters, direction and first stored record of each originally nonempty partition. Invalid tokens, mismatched queries and unavailable offsets return HTTP 400. This detects accidental misuse. It provides neither authentication nor a proof that the entire history is unchanged. Reuse only on the same append-only history. A fork sharing the same first records can pass the check.

In `serve` the first page samples each partition separately. A batch across partitions can be partially visible. Raft reads pass a leader barrier and pin a single applied view. Continue on the new leader after election. A cursor requires no server session. Scanning by event time may revisit blocks between pages.

## Resume an offset consumer

```bash
curl --fail 'http://127.0.0.1:3100/v1/replay?partition=0&offset=0&limit=100'
```

The reply includes `partition`, `records`, `count`, `next_offset` and `until`. Offsets start at zero. The result covers exactly `[offset, next_offset)` in increasing offset order, including out-of-order event timestamps. A replay page has no label, substring or timestamp filters. Filter after advancing through the contiguous sequence.

1. Start each partition at its saved next offset. The default is zero. The default limit is 100 and the maximum is 500.
2. On the first request, omit `until` to capture the committed end. For a coordinated replay, use the corresponding element of a single paginated search's `high_watermarks`.
3. Apply each row and persist the resulting state together with `next_offset`. Retry from the last durable position on interruption.
4. Pass the same exclusive `until` on the following pages. Stop at `next_offset == until`. Omit `until` on a subsequent poll to pick up arrivals.

The API rejects unknown partitions, unsupported parameters, zero or excessive limits and bounds outside `0 <= offset <= until <= committed end`. At the end it returns an empty page. A read error fails the request. The server never skips an unreadable record inside a replay page. The broker does not own consumer checkpoints, coordinate consumer groups or guarantee exactly-once effects in external systems. A retry after an ambiguous producer response can create another record.

## Synthetic market replay

```bash
cargo build --release --locked --features cluster
python3 -B scripts/market_replay.py --html target/replay.html --trace target/replay.json
```

The [demo](../scripts/market_replay.py) generates absolute lot quantities at five bid and five ask prices for each of eight fictional instruments. Prices are integer ticks. A zero removes a price. Labels stay constant per instrument so its feed sequence follows one partition. Both exchange and receipt clocks come from the generator. The broker's own ingestion clock is separate.

The consumer rejects sequence gaps, duplicates and reordering. It checks replayed positions and business payloads against quorum acknowledgements. The local checkpoint stores books, sequences, partition hash chains and offsets together, with a checksum, file sync, atomic replacement and parent-directory sync. The reference implementation independently walks updates backward and takes the last quantity at each price. The printed SHA-256 covers canonical sorted JSON of the resulting price levels. Partition chains also include the event and its position.

In the [recorded run](benchmarks/market-replay.json), the consumer persisted offsets `[73, 0, 0, 0]` and the harness killed the leader. A successor accepted the remaining events. The original search still returned precisely 1,279 rows. A fresh query through the same exchange timestamp returned 1,280. Update 160 for SIM0 changed the ask at 10,005 ticks from 22 lots to four. Its exchange timestamp was 39 ms, and it reached the receiver at 41.0605 ms.

The minority returned 503 for replay. After a full restart, all 2,048 events replayed from zero in four partitions of 512. The cold result matched the resumed state, including sequences and hash chains. The offline viewer uses events read after this restart and recomputes the two historical hashes and the final book hash in browsers with Web Crypto.

## Concurrent history checker

```bash
# Inspect the recorded observations without running a broker
python3 -B scripts/history_check.py --verify docs/benchmarks/append-histories.json

# Run three new seeded workloads against temporary three-voter clusters
python3 -B scripts/history_check.py --save target/histories.json
python3 -B scripts/history_check.py --verify target/histories.json
```

Four clients interleave writes and backward latest-seven reads. The harness drops one reply, kills the active leader during traffic, continues on the surviving majority and restarts every process. Seeds fix the operation plans. Elections and operation timings can vary.

The [checker](../scripts/history_check.py) uses only the [recorded HTTP observations](benchmarks/append-histories.json), including monotonic invocation and completion times. Each unique batch writes one record to each partition. This deliberately restricted workload makes the recovered offsets a witness to the batch order. The checker requires all four partitions to agree and every acknowledgement to name the correct positions. An uncertain write may appear once as a whole batch or be absent.

Each successful search must match a complete prefix of the recovered order, including its four boundaries and exact top seven records. A read of prefix k must fit between writes k and k+1. For reads at the same prefix the checker uses invocation order. It assigns the earliest feasible time to each operation in order and fails if this crosses a known completion time. A write with unknown outcome can complete after its client disconnects. Four negative controls per run inject a partial batch, changed payload, incorrect acknowledgement and impossible read timing.

[Three runs](benchmarks/history-check.json) covered 300 operations, 145 acknowledged batches, 66 successful reads and 68 uncertain writes. Three uncertain writes committed. This checks observed executions of the specified model on one host. It does not cover arbitrary transactions, retries with reused IDs, machine failures or every possible Raft execution.
