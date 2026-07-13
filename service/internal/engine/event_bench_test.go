package engine

import "testing"

var benchBodies = [][]byte{
	[]byte(`{"device_id":"dev_0001","room_id":"room_14","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":1234}`),
	[]byte(`{"device_id":"dev_0001","room_id":"room_14","type":"motion","ts":"2026-05-23T18:53:49.123Z","magnitude":0.81}`),
	[]byte(`{"device_id":"dev_0001","room_id":"room_14","type":"fall_warn","ts":"2026-05-23T18:53:49.123Z","confidence":0.92}`),
}

// decodeEvent is the hottest function in the service: every event goes through
// it, ~50k/s under burst.
func BenchmarkDecodeEvent(b *testing.B) {
	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		if _, _, err := decodeEvent(benchBodies[i%len(benchBodies)]); err != nil {
			b.Fatal(err)
		}
	}
}
