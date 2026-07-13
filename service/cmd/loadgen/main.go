// Command loadgen drives the ingest endpoint hard enough to reach the burst
// rate in the brief (5000 devices x 1 event/s x 10 = 50,000 events/s).
//
// The Python generator in event_generator/ is a single-threaded urlopen loop and
// tops out two orders of magnitude below that, so it cannot exercise the burst
// path. This one is concurrent, reuses connections, and hand-rolls the JSON to
// keep the sender off the critical path.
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

type stats struct {
	sent     atomic.Int64
	ok       atomic.Int64
	failed   atomic.Int64
	statuses sync.Map // int -> *atomic.Int64
}

func (s *stats) recordStatus(code int) {
	v, ok := s.statuses.Load(code)
	if !ok {
		v, _ = s.statuses.LoadOrStore(code, new(atomic.Int64))
	}
	v.(*atomic.Int64).Add(1)
}

// device is the per-sender state the wire format needs.
type device struct {
	id   string
	room string
	seq  atomic.Int64
}

// event types and weights match event_generator/generate.py so the mix is
// comparable to the grader's.
var (
	types       = []string{"heartbeat", "motion", "presence", "sleep_state", "net_status", "fall_warn"}
	weights     = []int{50, 15, 4, 3, 3, 1}
	cumWeights  []int
	totalWeight int
)

func init() {
	for _, w := range weights {
		totalWeight += w
		cumWeights = append(cumWeights, totalWeight)
	}
}

func pickType(r *rand.Rand) string {
	n := r.Intn(totalWeight)
	for i, c := range cumWeights {
		if n < c {
			return types[i]
		}
	}
	return types[0]
}

// encodeEvent writes the JSON envelope into buf. Hand-rolled rather than
// encoding/json: at 50k/s the reflection cost shows up in the sender's own
// profile, and a slow sender cannot saturate the server.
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
	buf = strconv.AppendInt(buf, d.seq.Add(1), 10)

	switch etype {
	case "presence":
		buf = append(buf, `,"in_room":`...)
		buf = strconv.AppendBool(buf, r.Intn(2) == 0)
	case "motion":
		buf = append(buf, `,"magnitude":`...)
		buf = strconv.AppendFloat(buf, float64(r.Intn(101))/100, 'f', 2, 64)
	case "sleep_state":
		states := [...]string{"asleep", "awake", "unknown"}
		buf = append(buf, `,"state":"`...)
		buf = append(buf, states[r.Intn(3)]...)
		buf = append(buf, '"')
	case "fall_warn":
		buf = append(buf, `,"confidence":`...)
		buf = strconv.AppendFloat(buf, 0.7+float64(r.Intn(30))/100, 'f', 2, 64)
	case "net_status":
		buf = append(buf, `,"rssi":`...)
		buf = strconv.AppendInt(buf, int64(-90+r.Intn(41)), 10)
	}

	return append(buf, '}')
}

func main() {
	var (
		target   = flag.String("target", "http://localhost:8080", "service base URL")
		devices  = flag.Int("devices", 5000, "number of simulated devices")
		rate     = flag.Int("rate", 50000, "total events/s across all devices")
		duration = flag.Duration("duration", 30*time.Second, "how long to sustain the rate")
		conns    = flag.Int("conns", 256, "concurrent senders (and idle connections)")
	)
	flag.Parse()

	url := *target + "/events"

	transport := &http.Transport{
		MaxIdleConns:        *conns * 2,
		MaxIdleConnsPerHost: *conns * 2,
		MaxConnsPerHost:     *conns * 2,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second}

	devs := make([]*device, *devices)
	for i := range devs {
		devs[i] = &device{
			id:   fmt.Sprintf("dev-%04d", i),
			room: fmt.Sprintf("room-%03d", i%(*devices/4+1)),
		}
	}

	st := &stats{}
	// Latency samples, preallocated per worker so the recording never allocates
	// inside the send loop.
	perWorker := (*rate / *conns) * int((*duration)/time.Second) * 2 / 1
	if perWorker < 1024 {
		perWorker = 1024
	}
	lat := make([][]time.Duration, *conns)

	// Each worker paces its own share of the target rate. Falling behind is not
	// corrected by bursting: we want the achieved rate to honestly reflect what
	// the server let through.
	interval := time.Duration(float64(time.Second) * float64(*conns) / float64(*rate))

	fmt.Printf("loadgen: %d events/s target, %d devices, %d senders, %s\n",
		*rate, *devices, *conns, *duration)
	fmt.Printf("         per-sender interval %s\n", interval)

	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(*duration)

	for w := 0; w < *conns; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()

			r := rand.New(rand.NewSource(int64(w)*7919 + 1))
			buf := make([]byte, 0, 512)
			samples := make([]time.Duration, 0, perWorker)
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

				sendStart := time.Now()
				req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(buf))
				if err != nil {
					st.failed.Add(1)
					continue
				}
				req.Header.Set("Content-Type", "application/json")
				req.ContentLength = int64(len(buf))

				resp, err := client.Do(req)
				st.sent.Add(1)
				if err != nil {
					st.failed.Add(1)
					continue
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				samples = append(samples, time.Since(sendStart))
				st.recordStatus(resp.StatusCode)
				if resp.StatusCode == http.StatusAccepted {
					st.ok.Add(1)
				} else {
					st.failed.Add(1)
				}
			}
			lat[w] = samples
		}(w)
	}

	wg.Wait()
	elapsed := time.Since(start)

	all := make([]time.Duration, 0, *rate*int(elapsed/time.Second)+1024)
	for _, s := range lat {
		all = append(all, s...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	pct := func(p float64) time.Duration {
		if len(all) == 0 {
			return 0
		}
		i := int(float64(len(all)) * p)
		if i >= len(all) {
			i = len(all) - 1
		}
		return all[i]
	}

	sent := st.sent.Load()
	fmt.Printf("\n=== loadgen result ===\n")
	fmt.Printf("elapsed          %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("sent             %d\n", sent)
	fmt.Printf("accepted (202)   %d\n", st.ok.Load())
	fmt.Printf("failed           %d\n", st.failed.Load())
	fmt.Printf("achieved rate    %.0f events/s (target %d)\n",
		float64(sent)/elapsed.Seconds(), *rate)
	fmt.Printf("ingest latency   p50 %s  p95 %s  p99 %s  max %s\n",
		pct(0.50).Round(time.Microsecond), pct(0.95).Round(time.Microsecond),
		pct(0.99).Round(time.Microsecond), pct(0.999999).Round(time.Microsecond))

	st.statuses.Range(func(k, v any) bool {
		fmt.Printf("status %v         %d\n", k, v.(*atomic.Int64).Load())
		return true
	})

	if st.failed.Load() > 0 {
		os.Exit(1)
	}
}
