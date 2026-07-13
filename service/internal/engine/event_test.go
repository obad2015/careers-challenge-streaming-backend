package engine

import (
	"testing"
	"time"
)

func TestParseEvent(t *testing.T) {
	now := time.Date(2026, 5, 23, 18, 53, 49, 0, time.UTC)

	tests := []struct {
		name       string
		body       string
		wantReason RejectReason
		wantErr    bool
	}{
		{
			name: "valid heartbeat",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z","seq":1}`,
		},
		{
			name: "valid presence",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"presence","ts":"2026-05-23T18:53:49.123Z","seq":1,"in_room":true}`,
		},
		{
			name: "valid motion",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"motion","ts":"2026-05-23T18:53:49.123Z","seq":1,"magnitude":0.81}`,
		},
		{
			name: "valid sleep_state",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"sleep_state","ts":"2026-05-23T18:53:49.123Z","seq":1,"state":"asleep"}`,
		},
		{
			name: "valid fall_warn",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"fall_warn","ts":"2026-05-23T18:53:49.123Z","seq":1,"confidence":0.92}`,
		},
		{
			name: "valid net_status",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"net_status","ts":"2026-05-23T18:53:49.123Z","seq":1,"rssi":-68}`,
		},
		{
			name:       "malformed json",
			body:       `{"device_id":"dev_1",`,
			wantErr:    true,
			wantReason: ReasonMalformedJSON,
		},
		{
			name:       "trailing garbage",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"} garbage`,
			wantErr:    true,
			wantReason: ReasonMalformedJSON,
		},
		{
			name:       "missing device_id",
			body:       `{"room_id":"room_1","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonMissingField,
		},
		{
			name:       "empty room_id",
			body:       `{"device_id":"dev_1","room_id":"","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonMissingField,
		},
		{
			name:       "missing ts",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat"}`,
			wantErr:    true,
			wantReason: ReasonMissingField,
		},
		{
			name:       "device_id wrong type",
			body:       `{"device_id":123,"room_id":"room_1","type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "room_id wrong type",
			body:       `{"device_id":"dev_1","room_id":123,"type":"heartbeat","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "type wrong type",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":123,"ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "ts wrong type",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":123}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "unknown type",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"teleport","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonUnknownType,
		},
		{
			name:       "unparseable ts",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"not-a-time"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTS,
		},
		{
			name:       "presence missing in_room",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"presence","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "presence wrong-typed in_room",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"presence","ts":"2026-05-23T18:53:49.123Z","in_room":"yes"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "motion missing magnitude",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"motion","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "fall_warn missing confidence",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"fall_warn","ts":"2026-05-23T18:53:49.123Z"}`,
			wantErr:    true,
			wantReason: ReasonInvalidTypeField,
		},
		{
			name:       "ts more than 1h in the future",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2026-05-23T20:00:00.000Z"}`,
			wantErr:    true,
			wantReason: ReasonTSFuture,
		},
		{
			name:       "ts more than 1h in the past",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2026-05-23T17:00:00.000Z"}`,
			wantErr:    true,
			wantReason: ReasonTSPast,
		},
		{
			name: "ts exactly at 1h in the past boundary is accepted",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2026-05-23T17:53:49.000Z"}`,
		},
		{
			// "More than 1h in the future" is the reject rule, so exactly 1h is
			// still in. A drifting clock at the edge is accepted, not dropped.
			name: "ts exactly at 1h in the future boundary is accepted",
			body: `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2026-05-23T19:53:49.000Z"}`,
		},
		{
			name:       "ts just past the 1h future boundary is rejected",
			body:       `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2026-05-23T19:53:50.000Z"}`,
			wantErr:    true,
			wantReason: ReasonTSFuture,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ev, reason, err := ParseEvent([]byte(tc.body), now)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got none (event=%+v)", ev)
				}

				if reason != tc.wantReason {
					t.Fatalf("reason = %q, want %q", reason, tc.wantReason)
				}

				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v (reason=%s)", err, reason)
			}
		})
	}
}

func TestDecodeStored_SkipsWindowCheck(t *testing.T) {
	// An event too far in the past for ParseEvent must still decode fine via
	// DecodeStored, which does not re-check the acceptance window.
	body := `{"device_id":"dev_1","room_id":"room_1","type":"heartbeat","ts":"2020-01-01T00:00:00.000Z"}`

	ev, err := DecodeStored([]byte(body))
	if err != nil {
		t.Fatalf("DecodeStored returned error: %v", err)
	}

	if ev.DeviceID != "dev_1" {
		t.Fatalf("device_id = %q", ev.DeviceID)
	}
}
