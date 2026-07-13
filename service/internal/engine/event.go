package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type EventType string

// RejectReason is both the metrics label and (stringified) the client-facing
// error reason for a rejected /events POST.
type RejectReason string

// wireEvent mirrors the JSON envelope. Every field is a pointer so an absent
// field is distinguishable from a zero value (e.g. "in_room": false).
type wireEvent struct {
	DeviceID *string `json:"device_id"`
	RoomID   *string `json:"room_id"`
	Type     *string `json:"type"`
	TS       *string `json:"ts"`

	InRoom     *bool    `json:"in_room"`
	Magnitude  *float64 `json:"magnitude"`
	State      *string  `json:"state"`
	Confidence *float64 `json:"confidence"`
	// RSSI is decoded as a float, not an int, so a value like -68.0 is accepted
	// rather than rejected as a type error.
	RSSI *float64 `json:"rssi"`
}

// Event is the parsed, validated representation of an ingested event. TS
// keeps the original device string and is echoed back verbatim.
type Event struct {
	DeviceID string
	RoomID   string
	Type     EventType
	TS       string
	TSTime   time.Time

	InRoom     *bool
	Magnitude  *float64
	State      *string
	Confidence *float64
	RSSI       *int

	// ReceivedAt is the server time the event was accepted, used only for the
	// alarm latency metric; zero for events reconstructed during WAL replay.
	ReceivedAt time.Time
}

const (
	Heartbeat  EventType = "heartbeat"
	Presence   EventType = "presence"
	Motion     EventType = "motion"
	SleepState EventType = "sleep_state"
	FallWarn   EventType = "fall_warn"
	NetStatus  EventType = "net_status"
)

const (
	ReasonMalformedJSON    RejectReason = "malformed_json"
	ReasonMissingField     RejectReason = "missing_field"
	ReasonUnknownType      RejectReason = "unknown_type"
	ReasonInvalidTS        RejectReason = "invalid_ts"
	ReasonTSFuture         RejectReason = "ts_future"
	ReasonTSPast           RejectReason = "ts_past"
	ReasonInvalidTypeField RejectReason = "invalid_type_field"
)

// ParseEvent validates a raw request body against the wire schema and the
// acceptance window (now-1h, now+1h]. Used on the live ingest path only.
func ParseEvent(body []byte, now time.Time) (Event, RejectReason, error) {
	event, reason, err := decodeEvent(body)
	if err != nil {
		return Event{}, reason, err
	}

	delta := event.TSTime.Sub(now)
	if delta > time.Hour {
		return Event{}, ReasonTSFuture, errors.New("ts more than 1h in the future")
	}

	if delta < -time.Hour {
		return Event{}, ReasonTSPast, errors.New("ts more than 1h in the past")
	}

	return event, "", nil
}

// DecodeStored reconstructs an Event from a WAL line without re-checking the
// acceptance time window, since the event was already accepted once at ingest.
func DecodeStored(line []byte) (Event, error) {
	event, _, err := decodeEvent(line)
	return event, err
}

// decodeEvent parses one event body. It is the hottest function in the
// service (~50k/s under burst), decoding straight into a typed struct.
func decodeEvent(body []byte) (Event, RejectReason, error) {
	var wire wireEvent

	// json.Unmarshal rejects trailing data after the top-level value, so no
	// explicit More() check is needed.
	if err := json.Unmarshal(body, &wire); err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			return Event{}, ReasonInvalidTypeField, fmt.Errorf("field %q has the wrong type", typeErr.Field)
		}

		return Event{}, ReasonMalformedJSON, errors.New("invalid json body")
	}

	deviceID, reason, err := requiredString(wire.DeviceID, "device_id")
	if err != nil {
		return Event{}, reason, err
	}

	roomID, reason, err := requiredString(wire.RoomID, "room_id")
	if err != nil {
		return Event{}, reason, err
	}

	typeStr, reason, err := requiredString(wire.Type, "type")
	if err != nil {
		return Event{}, reason, err
	}

	tsStr, reason, err := requiredString(wire.TS, "ts")
	if err != nil {
		return Event{}, reason, err
	}

	event := Event{
		DeviceID: deviceID,
		RoomID:   roomID,
		Type:     EventType(typeStr),
		TS:       tsStr,
	}

	// A wrong JSON type on a payload field already failed above, so a nil
	// pointer here means the field is simply absent.
	switch event.Type {
	case Heartbeat:
		// no payload
	case Presence:
		if wire.InRoom == nil {
			return Event{}, ReasonInvalidTypeField, errors.New("presence requires bool in_room")
		}

		event.InRoom = wire.InRoom
	case Motion:
		if wire.Magnitude == nil {
			return Event{}, ReasonInvalidTypeField, errors.New("motion requires numeric magnitude")
		}

		event.Magnitude = wire.Magnitude
	case SleepState:
		if wire.State == nil || *wire.State == "" {
			return Event{}, ReasonInvalidTypeField, errors.New("sleep_state requires non-empty string state")
		}

		event.State = wire.State
	case FallWarn:
		if wire.Confidence == nil {
			return Event{}, ReasonInvalidTypeField, errors.New("fall_warn requires numeric confidence")
		}

		event.Confidence = wire.Confidence
	case NetStatus:
		if wire.RSSI == nil {
			return Event{}, ReasonInvalidTypeField, errors.New("net_status requires numeric rssi")
		}

		rssi := int(*wire.RSSI)
		event.RSSI = &rssi
	default:
		return Event{}, ReasonUnknownType, errors.New("unknown event type")
	}

	tsTime, err := time.Parse(time.RFC3339, tsStr)
	if err != nil {
		return Event{}, ReasonInvalidTS, errors.New("unparseable ts")
	}

	event.TSTime = tsTime

	return event, "", nil
}

// requiredString reads a required string field: absent or empty ->
// ReasonMissingField. A wrong JSON type is already caught by Unmarshal.
func requiredString(value *string, key string) (string, RejectReason, error) {
	if value == nil {
		return "", ReasonMissingField, fmt.Errorf("missing required field %q", key)
	}

	if *value == "" {
		return "", ReasonMissingField, fmt.Errorf("field %q must not be empty", key)
	}

	return *value, "", nil
}
