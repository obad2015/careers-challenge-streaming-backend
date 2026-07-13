# Submission, Real-time Streaming Backend

**Your name: Abdelrahman Magdy**
**Email:** obad2015@gmail.com
**Link to your fork or solution:** https://github.com/obad2015/careers-challenge-streaming-backend/tree/solution (branch: `solution`)

---

## Stack and storage

Go. No framework in the aggregation core; dependencies sit at the edges: **Echo + oapi-codegen** (handlers are generated from `api/openapi.yaml`, so the spec is the contract), **prometheus/client_golang**, **go-envconfig**.

Everything durable goes through one append-only log type, `internal/appendlog`: buffered appends, group-fsynced every 100ms, replayed at boot by a scanner that tolerates the torn final line of a hard kill. The **WAL** builds on it, 5-minute segments with 75-minute retention, holding the raw bytes of every accepted event; `alarms.jsonl` reuses it with no retention, because `/alarms` must serve full history with stable ids for SSE resume via `Last-Event-ID`. All aggregation state is in memory, rebuilt by WAL replay in ~300ms. No database, no broker: every queryable window is at most 1h, so a segmented log is the smallest durable thing that answers the question. `Config.Validate` refuses to boot if `WAL_RETENTION` cannot cover that window plus one rotation; below that, a restart rebuilds occupancy from truncated history and reports a confidently wrong number.

## Ordering and late events

Devices buffer offline and replay on reconnect, so events arrive late and out of order. Everything keys off the device `ts`, never arrival time, and every apply is **commutative**: last-heartbeat is a max, presence is a sorted insert, fall dedup is set membership. Apply order cannot change the answer, so a 20-minute replay slots in and corrects the windows it belongs to, and no per-device sharding is needed to preserve ordering.

**Occupancy** keeps a per-room list of presence flips sorted by `ts` (binary insert, collapsing to a plain append in the common in-order case) and integrates occupied time across the window. It retains one flip from *before* the window start, to know the state the window opened in; without that anchor, a room occupied the entire hour with no flip inside it would report zero.

**Health** stores each device's heartbeat-seconds as a 300-bit ring, bucketed by the *device's* clock. Clocks drift up to ±30s; bucketed by server time instead, a healthy 1Hz device running 30s fast would read 90% available for no reason but our arithmetic.

**Dedup** is exact on `device_id + ts`: jitter resends carry the original `ts` unchanged, and a distance rule would false-merge two genuine falls from one device.

## Backpressure

No queue, no worker pool. The handler appends to the WAL and applies inline before returning 202, so a `fall_warn` is on the SSE feed before the sender gets its ack. That is the prioritization the brief asks for, with no priority queue and nothing to starve. Overload blocks the handler on the log append: **delay, never drop, never 5xx.**

I built the 64k-queue, 16-worker version first and kept it until the numbers killed it. The bundled Python generator is a single-threaded `urlopen` loop and cannot get near the brief's burst rate, so the comparison runs on `service/cmd/loadgen`: 5,000 devices, 512 concurrent senders, a paced 50,000 events/s for 30s, over real HTTP. Both designs sustain it, 49,960 to 50,010 events/s, about 1.5M events a run, every response a 202, zero failures.

Under that load the queue peaked at **632 to 1,309 of its 65,536 slots across four runs, 1 to 2% of capacity.** Every event first passes the WAL's single append lock, which admits arrivals far more slowly than 16 workers drain them, so a buffer parked behind the bottleneck is dead weight. A mutex profile says the same thing from the other side: that one append lock is **99.4% of all lock-wait inline and 96.8% queued**, with the queue's own channel accounting for the 3.0%.

Latency does **not** separate the two designs, and I would rather be precise than claim a win I cannot support. Over three runs each, p99 ranged 19.0 to 23.5ms inline and 11.3 to 22.0ms queued: the spread within each design is wider than the gap between them, so on this evidence they are indistinguishable. One pair of runs did suggest the queue doubled p99; repeating it showed that was noise.

So the case against the queue is not that it costs latency. It is that it buys nothing, while costing ~80 lines, a drain-on-shutdown dance, and a `fall_warn` priority special case whose only job was to dodge a backlog that cannot form. Dead weight, removed.

Both findings are one finding: the queue sits idle *because* the append lock serializes ingest ahead of it. Relieve that lock, by sharding it or batching harder in group commit, and the question genuinely reopens.

Reproduce with `go run ./cmd/loadgen -rate 50000 -duration 30s` against a running service. The queued build, its `INGEST_MODE` switch and the in-process high-water tracker live on the `bench/measure` branch: a Prometheus gauge sampled at scrape interval cannot catch a transient peak, so depth is tracked in-process rather than scraped.

## Restart correctness

Boot loads `alarms.jsonl` first, because it is the dedup source of truth, then replays the WAL through the same apply path live ingest uses, idempotent by construction. Replay skips the metrics: since alarms load first, every retained fall misses dedup on the way back in, and counting those would report phantom duplicates on every boot.

The durability bound: appends are fsynced on the 100ms tick and the 202 precedes the fsync, so a hard kill can lose up to 100ms of acknowledged events. A deliberate trade; a per-event fsync would put a disk round trip on the ingest path.

## Observability

`/metrics` exposes accepted and rejected events by type and reject reason (label values pre-created, so an unused reason reads 0 rather than being absent from the scrape), distinct and deduplicated alarm counts, live SSE subscribers, WAL segment count, and a histogram of ingest-to-broadcast alarm latency. Logs are structured JSON. A failed fsync is logged loudly, never swallowed.

## Measured: adversarial (burst + 20% offline replay + ±30s skew), 200 devices

Numbers below are from a 12-core linux/amd64 box, go1.26.4.

- **Ingest:** 129,341 events, all accepted, **0 failed**.
- **Dedup:** 1,705 distinct falls in ground truth, **1,705 alarms, exact**.
- **Alarm latency** (ingest to broadcast, measured in-service): mean **38µs**, and 1,311 of 1,312 alarms land in the histogram's smallest bucket, so **p50, p95 and p99 are all under 5ms** against a 1s budget. One outlier fell in the 5 to 10ms bucket.
- **Restart:** `kill -9`, restart on the same data dir: **129,341 events replayed and 1,705 alarms reloaded in 308ms**, dedup held exactly. The kill landed after the send loop drained; a mid-burst kill would lose up to the 100ms bound above.
- **Burst, 5,000 devices at 50,000 events/s** (`cmd/loadgen`, separate from the eval): 1,500,541 events at a sustained 49,978/s, **zero drops, zero 5xx**, every response a 202. See Backpressure above.

## Running it

`make run` (:8080) or `make up`; `make restart` keeps the volume and exercises real recovery. `make smoke` runs the eval; `make check` is the gate (format, lint, vet, race tests).

## With another week

- **Relieve the WAL append lock.** It is 99% of all lock-wait and therefore the entire ceiling: shard it, or batch harder in group commit. It is the one change that would actually move throughput, and the only thing that would make a queue worth reconsidering.
- **Harden the WAL:** length-prefixed records with CRC32 (JSONL detects a torn tail only by luck), plus snapshots so replay is O(state), not O(retained events).
- **Fsync synchronously on fall acceptance** (~1% of traffic), closing the 100ms window for the one event class where it matters.
- **Scale out:** `device_id` partitions cleanly, but rooms span devices, so occupancy needs a room-affine hop or a query-time merge. That is the real design work, not the sharding.
