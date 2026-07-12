# Submission, Real-time Streaming Backend

**Your name: Abdelrahman Magdy**
**Email:** obad2015@gmail.com
**Link to your fork or solution:** https://github.com/obad2015/careers-challenge-streaming-backend/tree/solution (branch: `solution`)

---

## Stack and storage

Go, stdlib-only in the aggregation core; dependencies sit at the edge (**Echo + oapi-codegen**, so `api/openapi.yaml` is the contract; **prometheus/client_golang**; **go-envconfig**). Dedup is exact on `device_id + ts` - a distance rule would false-merge two real falls.

One append-only JSONL log type (`internal/appendlog`: buffered appends, 100ms group fsync, replay tolerating the torn tail of a hard kill). The **WAL** adds 5-min segments and 75-min retention; `alarms.jsonl` reuses it with no retention, since `/alarms` must serve full history with stable ids for SSE resume. State is in memory, rebuilt from the WAL on boot. No database, no broker: every window is ≤1h, so a log replaying in 300ms is the smallest durable thing that works.




`tidwall/wal` is the wrong shape: index-addressed for Raft, while retention here is *time*-based. `Config.Validate` refuses to boot unless `WAL_RETENTION` exceeds the 1h query window plus a rotation - below that, a restart rebuilds occupancy from truncated history and answers confidently wrong. Adopting it means crash-proofing a time→index map: more code, no `cat segment-*.jsonl`.

## Ordering and late events

Aggregations key off the device `ts`, never arrival, and every apply is **commutative** - which is what makes late events work, and why no sharding is needed. Occupancy keeps a ts-sorted presence timeline per room (binary insert), integrated with state-at-window-start anchoring, so a 20-minute offline replay slots in and the window self-corrects. Health buckets heartbeat-seconds into a circular bitset by *device* clock: devices drift ±30s, and the server clock silently costs a healthy 1Hz device ~10% availability.

## Backpressure

No queue, no worker pool. The handler appends to the WAL and applies inline, so a fall reaches the SSE feed before the 202 goes out - no priority mechanism needed. Overload blocks the handler: **delay, never drop, never 5xx**.

I benchmarked a 64k queue + 16 workers against this. Under a 50k events/s burst it never exceeded **77 of its 65,536 slots**: every event first passes the WAL's append lock, which admits arrivals far more slowly than the workers drained them. It was capacity that could never become throughput, and cost ~80 lines. The real contention is `wal.mu` (>91% of lock-wait) - where I would optimize next.

## Restart correctness

Boot loads `alarms.jsonl` (the dedup source of truth), *then* replays the WAL through the same apply path, idempotent by construction. Replay skips metrics: alarms load first, so every retained fall misses dedup on the way back in, and counting those would report phantom duplicates on every boot.

## Measured - adversarial (burst + 20% offline replay + ±30s skew), 200 devices

- **Ingest:** 130,278 events, all accepted, **0 failed**.
- **Dedup:** 1,691 distinct falls, **1,691 alarms - exact**.
- **Alarm latency (ingest → broadcast):** every alarm landed in the histogram's smallest bucket, so **p50, p95 and p99 are each under 5ms** against a 1s budget. (Mean: 33µs.)
- **Restart:** `kill -9` under load. **130,278 events replayed in 307ms**, dedup held.

## Running it

`make run` (:8080) or `make up`; `make restart` keeps the volume, exercising recovery. `make smoke` runs the eval. `make check` is the gate.

## With another week

- **Harden the WAL:** length-prefixed records with CRC32 (JSONL detects a torn tail only by luck), plus snapshots so replay is O(state), not O(retained events).
- **Property-test the occupancy integrator** against a brute-force reference - where I would expect a remaining edge-case bug.
- **Scale out:** `device_id` partitions cleanly, but rooms span devices, so occupancy needs a room-affine hop or a query-time merge.
