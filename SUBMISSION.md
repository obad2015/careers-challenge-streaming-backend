# Submission, Real-time Streaming Backend

**Your name: Abdelrahman Magdy**
**Email:** obad2015@gmail.com
**Link to your fork or solution:** https://github.com/obad2015/careers-challenge-streaming-backend/tree/solution (branch: `solution`)

---

## Stack and storage

- **Compute:** Go. The aggregation core is stdlib-only; every dependency sits at the edge and earns its place: **Echo + oapi-codegen** (the HTTP layer is generated from `service/api/openapi.yaml`, so the spec is the contract, not the handlers), **prometheus/client_golang** (counters and a real histogram are a library's job), **go-envconfig** (declarative config with fail-fast validation).
- **Storage:** an append-only JSONL **WAL** (write-ahead log; 5-min segments, 75-min retention, 100ms group fsync) plus a separate `alarms.jsonl`. All aggregation state is in memory and rebuilt from the WAL on boot. No database and no broker: every queryable window is ≤1h, so a segmented log that replays in milliseconds is the smallest durable thing that works. Kafka would not earn its place here.
- **Transport:** HTTP `POST /events`; SSE for the alarm feed, resumable via `Last-Event-ID`.

## Ordering and late events

Aggregations key off the device `ts`, never arrival, and every apply is **commutative**, which is exactly what makes late events and replay work, and why no per-device writer goroutine or sharding is needed. Occupancy keeps a ts-sorted presence timeline per room (binary insert) integrated over the window with state-at-window-start anchoring; a 20-minute replay slots in and the windows self-correct. Health keeps a circular bitset of heartbeat-seconds, so a write is O(1) rather than a prune scan.

Devices drift ±30s, and heartbeat seconds are bucketed by *device* clock, so the 5m availability window is evaluated in the device's own time base, using an offset sampled from its newest live heartbeat. Measuring against the server clock instead silently costs a perfectly healthy 1Hz device ~10% of its availability.

`ts` beyond ±1h is rejected at ingest; WAL replay skips that recheck, since those events were already accepted once.

## Backpressure

One bounded queue (64k) feeding a worker pool. When it fills, the ingest handler **blocks: delay, never drop, never 5xx**. `fall_warn` skips the queue entirely and is applied inline on the ingest goroutine: falls are rare, so they reach the SSE feed before the handler returns and never wait behind a backlog of heartbeats. That *is* the prioritization, and it needs no priority queue or starvation guard. All disk writes are buffered and group-committed off the request path.

## Restart correctness

Boot loads `alarms.jsonl` (the dedup source of truth, `event_id = device:ts`), *then* replays the WAL through the same apply path as live ingest, idempotent by construction. A hard kill loses at most the ~100ms unflushed tail, and a lost alarm-log tail re-derives from the WAL.

## How to run it locally

Two ways, both serving `:8080`, so the eval targets either identically:

```bash
make run     # on the host: go run, data in ./data. Fastest loop for development.

make up      # in Docker: builds the image, runs it detached, data in a named volume.
make logs    #   tail it
make restart #   restart the container, KEEPING the volume -> exercises WAL recovery
make down    #   stop it
make clean   #   stop it and wipe the volume (no WAL, no alarms, no history)
```

Then, from the repo root:

```bash
make smoke   # or: baseline / burst / offline / adversarial
make check   # the gate: format, lint (incl. staticcheck), vet, race tests
```

## Reported metrics

Measured on the **adversarial** scenario (burst + 20% offline replay + ±30s skew), 200 devices:

- **Ingest:** 128,262 events generated, 128,262 ingested, **0 failed**. Queue depth back to 0.
- **Dedup:** 1,645 distinct falls in ground truth, **1,645 alarms returned, exact**, with 1,662 jitter duplicates collapsed.
- **Alarm feed latency (ingest → broadcast):** all 1,645 alarms landed in the ≤5ms bucket; mean 46µs. **p95 well under the 1s budget.**
- **Restart:** `kill -9` under load, then restart. Replayed **129,323 events in 398ms**; dedup held across the reboot (re-posting a fall after recovery produced no new alarm), and an SSE consumer resumed via `Last-Event-ID` with 0 missed and 0 duplicated alarms.
- Burst scenario: 136,714 events, 0 failed, 1,733/1,733 alarms exact.
- Hot paths: `decodeEvent` 1.75µs (13 allocs), `TryAccept` dedup 31ns (0 allocs), heartbeat apply 23ns (0 allocs).

## With another week

- **Replicas / scale-out.** `device_id` already partitions cleanly, so shard devices across processes behind a consistent-hash router and run N replicas behind the LB. Rooms span devices, so room occupancy needs either a room-affine second hop or a merge at query time. That's the real design work, not the sharding.
- **A broker, but Kafka, not RabbitMQ.** Only once a *second* consumer needs the stream (analytics, ML, a nurse-station UI). Kafka's replayable partitioned log is the right shape and would subsume my WAL; RabbitMQ is a task queue and would have to be paired with a separate store anyway. Today, with one consumer, it would be pure overhead.
- **A database, for history the WAL is not meant to hold.** Every current window is ≤1h. The moment the product asks "occupancy over the last 30 days", that's a time-series store (ClickHouse or TimescaleDB) fed from the same stream, with Postgres for the device/room registry. Aggregation stays in memory; the DB serves the long tail.
- **Harden the WAL.** Length-prefixed binary records with CRC32 (JSONL detects a torn tail only by luck), plus periodic state snapshots so replay is O(state) instead of O(retained events). Recovery is 400ms today and grows with retention.
- **Property-test the occupancy integrator** against a brute-force reference implementation, which is where I'd expect a remaining edge-case bug to be.
