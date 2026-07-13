package engine

import (
	"sync"
	"sync/atomic"
	"time"
)

// Queued ingest path, reproduced exactly as it was before it was deleted, so an
// A/B run varies the ingest path and nothing else. Off unless StartQueue is
// called. Benchmark scaffolding: not part of the shipped service.

const (
	// queueCap is the backpressure buffer; full means the ingest handler blocks.
	queueCap = 64 * 1024

	numWorkers = 16
)

type queueMode struct {
	ch   chan Event
	stop chan struct{}
	wg   sync.WaitGroup

	// highWater is the deepest the queue was ever seen. A Prometheus gauge read
	// at scrape interval cannot catch a transient peak, so it is tracked here on
	// every enqueue and by a 50us sampler.
	highWater  atomic.Int64
	samplerOff chan struct{}
}

// StartQueue enables the queued path and launches the worker pool.
func (e *Engine) StartQueue() {
	q := &queueMode{
		ch:         make(chan Event, queueCap),
		stop:       make(chan struct{}),
		samplerOff: make(chan struct{}),
	}
	e.q = q

	for range numWorkers {
		q.wg.Add(1)

		go e.worker(q)
	}

	// Sample between enqueues too: the depth can peak while every sender is
	// blocked upstream on the WAL and nobody is calling Enqueue.
	go func() {
		tick := time.NewTicker(50 * time.Microsecond)
		defer tick.Stop()

		for {
			select {
			case <-tick.C:
				q.observe(int64(len(q.ch)))
			case <-q.samplerOff:
				return
			}
		}
	}()
}

func (q *queueMode) observe(depth int64) {
	for {
		old := q.highWater.Load()
		if depth <= old || q.highWater.CompareAndSwap(old, depth) {
			return
		}
	}
}

// Queued reports whether the queued ingest path is on.
func (e *Engine) Queued() bool { return e.q != nil }

// Enqueue hands an event to the workers, blocking when the queue is full.
// fall_warn is applied inline so it never waits behind a heartbeat backlog.
func (e *Engine) Enqueue(event Event) {
	if event.Type == FallWarn {
		e.Apply(event, time.Now())

		return
	}

	e.q.ch <- event
	e.q.observe(int64(len(e.q.ch)))
}

// QueueDepth reports pending events.
func (e *Engine) QueueDepth() int64 { return int64(len(e.q.ch)) }

// QueueHighWater reports the deepest the queue was ever observed.
func (e *Engine) QueueHighWater() int64 { return e.q.highWater.Load() }

// QueueCap reports the configured buffer size.
func (e *Engine) QueueCap() int { return queueCap }

// StopQueue drains what is already queued, then exits.
func (e *Engine) StopQueue() {
	close(e.q.samplerOff)
	close(e.q.stop)
	e.q.wg.Wait()
}

func (e *Engine) worker(q *queueMode) {
	defer q.wg.Done()

	for {
		select {
		case event := <-q.ch:
			e.Apply(event, time.Now())
		case <-q.stop:
			for {
				select {
				case event := <-q.ch:
					e.Apply(event, time.Now())
				default:
					return
				}
			}
		}
	}
}
