# Submission, Real-time Streaming Backend

**Your name: Abdelrahman Magdy**
**Email:** obad2015@gmail.com
**Link to your fork or solution:** https://github.com/obad2015/careers-challenge-streaming-backend/tree/solution (branch: `solution`)

---

## Stack and storage

Go. No framework in the aggregation core; the dependencies sit at the edges and each earns its keep: **Echo + oapi-codegen** (handlers are generated from `api/openapi.yaml`, so the spec is the contract rather than a document that drifts from it), **prometheus/client_golang**, and **go-envconfig**.

Everything durable is written through one small append-only log type, `internal/appendlog`: appends are buffered, group-fsynced every 100ms by a background goroutine, and replayed at boot by a scanner that tolerates the torn final line a hard kill leaves behind. Two things are built on it. The **WAL** adds 5-minute segments and 75-minute retention, and holds the raw bytes of every accepted event. `alarms.jsonl` reuses the same log with no retention at all, because `/alarms` has to serve the full alarm history with stable ids so an SSE consumer can resume from a `Last-Event-ID`.

All aggregation state lives in memory and is rebuilt by replaying the WAL on boot. There is no database and no broker, because every window the API can be asked about is an hour or less: a segmented log that replays in 300ms is the smallest durable thing that answers the question. `Config.Validate` refuses to start if `WAL_RETENTION` is not larger than the 1h query window plus one rotation. Below that line, a restart would rebuild the 1h occupancy window out of truncated history and report a confidently wrong number, which is worse than refusing to boot.

## Ordering and late events

Devices buffer while offline and replay on reconnect, so events arrive late and out of order. Two decisions make that a non-event.

**Everything is keyed by the device's `ts`, never by arrival time.** A heartbeat that was generated 20 minutes ago counts toward the minute it happened in, not the minute it showed up.

**Every apply is commutative**, meaning the order events are applied in cannot change the answer. Last-heartbeat takes a max, presence does a sorted insert, and fall dedup is a set membership test. All three land on the same state no matter what order they run in. That is what lets a 20-minute replay slot in and correct the windows it belongs to, and it is why no per-device sharding or writer goroutine is needed: concurrent handlers can apply events in any interleaving and still agree.

**Occupancy** keeps, per room, a list of presence flips sorted by `ts`. A late event is inserted at its correct position by binary search, which collapses to a plain append in the common in-order case. To answer "what fraction of the last hour was this room occupied", the integrator walks that list and sums the occupied stretches. It also keeps one flip from *before* the window opened, so it knows the state the window started in. Without that anchor, a room that was occupied for the entire hour, with no flip inside the window, would report zero.

**Health** stores each device's heartbeat-seconds as bits in a fixed 300-second ring that overwrites itself as time advances, so availability is a popcount rather than a prune-and-scan. The bits are bucketed by the *device's* clock, not ours. Device clocks drift by up to ±30s, and a device that is 30s fast would appear to have missed 30 of its last 300 seconds if we bucketed by server time. That is a healthy 1Hz device reporting 90% availability for no reason but our own arithmetic.

## Backpressure

There is no queue and no worker pool. The handler appends the event to the WAL and applies it inline, on its own goroutine, before returning 202. A `fall_warn` is therefore already on the SSE feed by the time the sender gets its response, which is the prioritization the brief asks for, with no priority queue and no starvation guard to reason about. Under overload the handler simply blocks on the log append and the per-entity locks: **delay, never drop, never 5xx.**

I got here by measuring, not by taste. I built a 64k queue feeding 16 workers first, then benchmarked it. Under a 50,000 events/s burst the queue never held more than **77 of its 65,536 slots**, because every event first has to pass the WAL's single append lock, which admits arrivals far more slowly than 16 workers drained them. The queue was capacity that could never become throughput. It cost about 80 lines, a drain-on-shutdown dance, a depth gauge pinned near zero, and a `fall_warn` special case that existed only to dodge a backlog that cannot form. The real contention is the WAL's append mutex, over 91% of all lock-wait in both designs, and that is where I would spend the next optimization.

## Restart correctness

Boot loads `alarms.jsonl` first, because it is the dedup source of truth, and only then replays the WAL through the same apply path that live ingest uses, which makes replay idempotent by construction. Replay deliberately skips the metrics: since the alarms load first, every fall still inside the retention window necessarily misses dedup on the way back in, and counting those would report a retention window's worth of phantom duplicates on every single boot.

**The durability bound, stated plainly:** the WAL append is buffered and fsynced on the 100ms tick, and the 202 goes out before that fsync. A hard kill can therefore lose up to 100ms of already-acknowledged events. That is a deliberate trade, since a synchronous fsync per event would put a disk round trip on the ingest path and cap throughput far below the burst target. If I wanted to close it for the events that actually matter, I would fsync synchronously on fall acceptance only, which is about 1% of traffic.

## Observability

`/metrics` exposes accepted and rejected events by type and by reject reason, distinct and deduplicated alarm counts, live SSE subscribers, WAL segments on disk, and a real histogram of ingest-to-broadcast alarm latency. Label values are pre-created, so an unused reject reason reads 0 in a scrape instead of being silently absent, which is the difference between "no bad timestamps" and "we never wired that up". Logs are structured JSON via `slog`. A failed fsync is logged loudly and never swallowed, because a silent one leaves the service looking perfectly healthy with its durability guarantee gone.

## Measured

Adversarial scenario, which is burst plus 20% of devices going offline and replaying, plus ±30s clock skew, at 200 devices:

- **Ingest:** 130,278 events generated, all 130,278 accepted, **0 failed**.
- **Dedup:** 1,691 distinct falls in ground truth, **1,691 alarms returned, exact.**
- **Alarm latency, ingest to broadcast:** every alarm landed in the histogram's smallest bucket, so p50, p95 and p99 are each **under 5ms** against a 1s budget. Mean is 33µs. This is measured inside the service, at the point of broadcast, not at a consumer's socket.
- **Restart:** `kill -9`, then restart on the same data directory. All **130,278 events replayed in 307ms**, and dedup held across the reboot. To be precise about what this does and does not prove: the kill landed after the send loop drained, so nothing was in flight. A kill during the burst would lose up to 100ms of acked tail, per the bound above.

## Running it

`make run` serves on :8080, or `make up` in Docker. `make restart` keeps the data volume and so exercises the real recovery path. `make smoke` runs the eval, and `make check` is the gate: format, lint, vet, and race tests.

## With another week

- **Harden the WAL.** Length-prefixed records with a CRC32 per record; JSONL only detects a torn tail by luck. Then periodic state snapshots, so replay is O(state) instead of O(retained events).
- **Make the burst benchmark reproducible.** The load harness that produced the 50k/s numbers was scratch code. The committed Python generator is single-threaded and cannot reach that rate, so nobody can currently re-run my central measurement. That is a fair thing to hold against it.
- **Fsync on fall acceptance**, closing the 100ms window for the one event class where losing 100ms actually matters.
- **Scale out.** `device_id` partitions cleanly, but rooms span devices, so occupancy needs either a room-affine second hop or a merge at query time. That is the real design work, not the sharding itself.
