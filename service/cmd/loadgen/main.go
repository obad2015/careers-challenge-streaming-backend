// Command loadgen drives /events hard enough to reach the burst rate in the
// brief: 5000 devices x 1 event/s x 10 = 50,000 events/s.
//
// The Python generator in event_generator/ is a single-threaded urlopen loop and
// tops out far below that, so it cannot exercise the burst path at all. This one
// is concurrent, reuses connections, and hand-rolls the JSON so the sender is
// never the bottleneck being measured.
//
//	go run ./cmd/loadgen -rate 50000 -duration 30s
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// stats is the sender-side tally. Latency samples live per worker and are merged
// at the end, so recording one never contends.
type stats struct {
	sent   atomic.Int64
	ok     atomic.Int64
	failed atomic.Int64

	mu       sync.Mutex
	statuses map[int]int64
}

// device carries the per-device wire fields.
type device struct {
	id   string
	room string
	seq  atomic.Int64
}

const (
	// Wire-value ranges, matching event_generator/generate.py.
	magnitudeSteps   = 101
	magnitudeScale   = 100
	confidenceBase   = 0.7
	confidenceSteps  = 30
	confidenceScale  = 100
	rssiFloor        = -90
	rssiSpan         = 41
	presenceCoinFlip = 2

	decimalBase  = 10
	floatPrec    = 2
	bitSize64    = 64
	eventBufSize = 512

	// Four devices to a room, so occupancy has something to aggregate.
	devicesPerRoom = 4

	connMultiplier  = 2
	idleConnTimeout = 90 * time.Second
	requestTimeout  = 30 * time.Second

	minSamplesPerWorker = 1024
	seedPrime           = 7919

	pctP50 = 0.50
	pctP95 = 0.95
	pctP99 = 0.99
	pctMax = 0.999999

	// Flag defaults: the brief's burst is 5000 devices x 1 event/s x 10.
	defaultDevices  = 5000
	defaultRate     = 50000
	defaultDuration = 30 * time.Second
	defaultConns    = 512
)

// Event mix matching event_generator/generate.py, so the load is comparable to
// the grader's: heartbeat ~1Hz, motion ~0.3Hz, the rest rare.
var (
	eventTypes  = []string{"heartbeat", "motion", "presence", "sleep_state", "net_status", "fall_warn"}
	eventWeight = []int{50, 15, 4, 3, 3, 1}
	sleepStates = []string{"asleep", "awake", "unknown"}

	cumWeight   []int
	totalWeight int
)

func init() {
	for _, w := range eventWeight {
		totalWeight += w

		cumWeight = append(cumWeight, totalWeight)
	}
}

func (s *stats) recordStatus(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.statuses[code]++
}

func pickType(r *rand.Rand) string {
	n := r.Intn(totalWeight)

	for i, c := range cumWeight {
		if n < c {
			return eventTypes[i]
		}
	}

	return eventTypes[0]
}

// encodeEvent writes the JSON envelope into buf. Hand-rolled rather than
// encoding/json: at 50k/s the reflection cost lands in the sender's own profile,
// and a sender that cannot keep up ends up measuring itself.
func encodeEvent(buf []byte, d *device, etype string, now time.Time, r *rand.Rand) []byte {
	buf = buf[:0]
	buf = append(buf, `{"device_id":"`...)
	buf = append(buf, d.id...)
	buf = append(buf, `","room_id":"`...)
	buf = append(buf, d.room...)
	buf = append(buf, `","type":"`...)
	buf = append(buf, etype...)
	buf = append(buf, `","ts":"`...)
	buf = now.UTC().AppendFormat(buf, "2006-01-02T15:04:05.000Z")
	buf = append(buf, `","seq":`...)
	buf = strconv.AppendInt(buf, d.seq.Add(1), decimalBase)

	switch etype {
	case "presence":
		buf = append(buf, `,"in_room":`...)
		buf = strconv.AppendBool(buf, r.Intn(presenceCoinFlip) == 0)

	case "motion":
		magnitude := float64(r.Intn(magnitudeSteps)) / magnitudeScale

		buf = append(buf, `,"magnitude":`...)
		buf = strconv.AppendFloat(buf, magnitude, 'f', floatPrec, bitSize64)

	case "sleep_state":
		buf = append(buf, `,"state":"`...)
		buf = append(buf, sleepStates[r.Intn(len(sleepStates))]...)
		buf = append(buf, '"')

	case "fall_warn":
		confidence := confidenceBase + float64(r.Intn(confidenceSteps))/confidenceScale

		buf = append(buf, `,"confidence":`...)
		buf = strconv.AppendFloat(buf, confidence, 'f', floatPrec, bitSize64)

	case "net_status":
		buf = append(buf, `,"rssi":`...)
		buf = strconv.AppendInt(buf, int64(rssiFloor+r.Intn(rssiSpan)), decimalBase)
	}

	return append(buf, '}')
}

// send posts one event and reports the round trip, plus whether it was accepted.
func send(client *http.Client, url string, body []byte, st *stats) (time.Duration, bool) {
	start := time.Now()

	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		st.failed.Add(1)

		return 0, false
	}

	req.Header.Set("Content-Type", "application/json")
	req.ContentLength = int64(len(body))

	resp, err := client.Do(req)

	st.sent.Add(1)

	if err != nil {
		st.failed.Add(1)

		return 0, false
	}

	// Drain before close, or the connection cannot be reused and the sender
	// starts measuring its own TCP churn.
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		_ = resp.Body.Close()

		st.failed.Add(1)

		return 0, false
	}

	_ = resp.Body.Close()

	st.recordStatus(resp.StatusCode)

	if resp.StatusCode != http.StatusAccepted {
		st.failed.Add(1)

		return 0, false
	}

	st.ok.Add(1)

	return time.Since(start), true
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	i := int(float64(len(sorted)) * p)
	if i >= len(sorted) {
		i = len(sorted) - 1
	}

	return sorted[i]
}

func main() {
	var (
		target   = flag.String("target", "http://localhost:8080", "service base URL")
		devices  = flag.Int("devices", defaultDevices, "simulated devices")
		rate     = flag.Int("rate", defaultRate, "total events/s across all devices")
		duration = flag.Duration("duration", defaultDuration, "how long to sustain the rate")
		conns    = flag.Int("conns", defaultConns, "concurrent senders")
	)

	flag.Parse()

	url := *target + "/events"

	client := &http.Client{
		Timeout: requestTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        *conns * connMultiplier,
			MaxIdleConnsPerHost: *conns * connMultiplier,
			MaxConnsPerHost:     *conns * connMultiplier,
			IdleConnTimeout:     idleConnTimeout,
			DisableCompression:  true,
		},
	}

	devs := make([]*device, *devices)
	for i := range devs {
		devs[i] = &device{
			id:   fmt.Sprintf("dev-%04d", i),
			room: fmt.Sprintf("room-%03d", i/devicesPerRoom),
		}
	}

	st := &stats{statuses: make(map[int]int64)}

	// Each sender paces its own slice of the target rate. Falling behind is not
	// corrected by bursting: the achieved rate should honestly reflect what the
	// service let through.
	interval := time.Duration(float64(time.Second) * float64(*conns) / float64(*rate))

	samplesPerWorker := max(*rate / *conns * int(duration.Seconds()) * connMultiplier, minSamplesPerWorker)
	latencies := make([][]time.Duration, *conns)

	_, _ = fmt.Fprintf(os.Stdout, "loadgen: %d events/s, %d devices, %d senders, %s (interval %s)\n",
		*rate, *devices, *conns, *duration, interval)

	var wg sync.WaitGroup

	start := time.Now()
	deadline := start.Add(*duration)

	for w := range *conns {
		wg.Add(1)

		go run(&wg, client, url, st, devs, latencies, w, start, deadline, interval, samplesPerWorker)
	}

	wg.Wait()

	report(st, latencies, time.Since(start), *rate)
}

// run is one sender: it paces itself and posts until the deadline.
func run(
	wg *sync.WaitGroup, client *http.Client, url string, st *stats,
	devs []*device, latencies [][]time.Duration, w int,
	start, deadline time.Time, interval time.Duration, capacity int,
) {
	defer wg.Done()

	r := rand.New(rand.NewSource(int64(w)*seedPrime + 1)) //nolint:gosec // load shaping, not crypto
	buf := make([]byte, 0, eventBufSize)
	samples := make([]time.Duration, 0, capacity)
	next := start

	for {
		now := time.Now()
		if now.After(deadline) {
			break
		}

		if now.Before(next) {
			time.Sleep(next.Sub(now))
		}

		next = next.Add(interval)

		d := devs[r.Intn(len(devs))]
		buf = encodeEvent(buf, d, pickType(r), time.Now(), r)

		if took, ok := send(client, url, buf, st); ok {
			samples = append(samples, took)
		}
	}

	latencies[w] = samples
}

func report(st *stats, latencies [][]time.Duration, elapsed time.Duration, rate int) {
	all := make([]time.Duration, 0, st.ok.Load())
	for _, s := range latencies {
		all = append(all, s...)
	}

	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	sent := st.sent.Load()

	_, _ = fmt.Fprintf(os.Stdout, "\n=== result ===\n")
	_, _ = fmt.Fprintf(os.Stdout, "elapsed        %s\n", elapsed.Round(time.Millisecond))
	_, _ = fmt.Fprintf(os.Stdout, "sent           %d\n", sent)
	_, _ = fmt.Fprintf(os.Stdout, "accepted (202) %d\n", st.ok.Load())
	_, _ = fmt.Fprintf(os.Stdout, "failed         %d\n", st.failed.Load())
	_, _ = fmt.Fprintf(os.Stdout, "achieved rate  %.0f events/s (target %d)\n",
		float64(sent)/elapsed.Seconds(), rate)
	_, _ = fmt.Fprintf(os.Stdout, "ingest latency p50 %s  p95 %s  p99 %s  max %s\n",
		percentile(all, pctP50).Round(time.Microsecond),
		percentile(all, pctP95).Round(time.Microsecond),
		percentile(all, pctP99).Round(time.Microsecond),
		percentile(all, pctMax).Round(time.Microsecond))

	st.mu.Lock()
	defer st.mu.Unlock()

	for code, n := range st.statuses {
		_, _ = fmt.Fprintf(os.Stdout, "status %d      %d\n", code, n)
	}

	if st.failed.Load() > 0 {
		os.Exit(1)
	}
}
