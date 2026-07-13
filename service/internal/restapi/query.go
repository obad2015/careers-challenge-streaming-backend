package restapi

import (
	"net/http"
	"time"

	"github.com/labstack/echo/v4"

	restgen "github.com/obad2015/careers-challenge-streaming-backend/service/gen/rest"
)

// The windows the occupancy endpoint accepts, in seconds. Fixed by the API
// contract (?window=1m|5m|1h), not free parameters.
const (
	window1m = 60
	window5m = 5 * 60
	window1h = 60 * 60
)

// GetDeviceHealth returns the latest heartbeat and the rolling 5m availability.
// An unknown device is not an error: it returns a zeroed shape.
func (s *Server) GetDeviceHealth(c echo.Context, deviceID restgen.DeviceId) error {
	lastTS, availability, found := s.engine.DeviceHealth(deviceID, time.Now())
	if !found {
		return c.JSON(http.StatusOK, restgen.DeviceHealth{LastHeartbeatTs: nil, Availability5m: 0})
	}

	return c.JSON(http.StatusOK, restgen.DeviceHealth{
		LastHeartbeatTs: &lastTS,
		Availability5m:  availability,
	})
}

// GetRoomOccupancy returns current occupancy and the occupied fraction of the
// requested window (default 5m). An unknown room is not an error: it returns a
// zeroed shape.
func (s *Server) GetRoomOccupancy(c echo.Context, roomID restgen.RoomId, params restgen.GetRoomOccupancyParams) error {
	window := restgen.OccupancyWindow5m
	if params.Window != nil {
		window = *params.Window
	}

	seconds, ok := parseWindow(window)
	if !ok {
		return badRequest(c, "invalid window, expected 1m|5m|1h")
	}

	inRoom, occupiedPct := s.engine.Rooms.Occupancy(roomID, seconds, time.Now())

	return c.JSON(http.StatusOK, restgen.RoomOccupancy{
		InRoom:        inRoom,
		OccupiedPct:   occupiedPct,
		WindowSeconds: seconds,
	})
}

// parseWindow maps the spec's enum onto seconds. Switching on the generated
// constants (rather than string literals) means adding a window to
// api/openapi.yaml fails the exhaustive linter here until it is handled.
func parseWindow(window restgen.OccupancyWindow) (int, bool) {
	switch window {
	case restgen.OccupancyWindow1m:
		return window1m, true
	case restgen.OccupancyWindow5m:
		return window5m, true
	case restgen.OccupancyWindow1h:
		return window1h, true
	default:
		return 0, false
	}
}
