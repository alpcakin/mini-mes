package store

import (
	"math"
	"time"
)

// OEE (overall equipment effectiveness) shows how well a station uses its
// planned time. It is Availability × Performance × Quality, from 0 to 1.
type OEE struct {
	// Availability is the part of the planned time that the station ran.
	Availability float64 `json:"availability"`
	// Performance compares the operations with the ideal cycle time.
	Performance float64 `json:"performance"`
	// Quality is the part of the operations without a fault.
	Quality float64 `json:"quality"`
	OEE     float64 `json:"oee"`
}

// CalcOEE calculates the OEE for a planned time. It counts each finished
// operation as good and each fault as bad.
func CalcOEE(planned, downtime, idealCycle time.Duration, good, bad int) OEE {
	if planned <= 0 {
		return OEE{}
	}
	var o OEE
	runtime := planned - downtime
	o.Availability = clamp(runtime.Seconds() / planned.Seconds())
	if total := good + bad; total > 0 {
		o.Quality = float64(good) / float64(total)
		if runtime > 0 {
			o.Performance = clamp(idealCycle.Seconds() * float64(total) / runtime.Seconds())
		}
	}
	o.OEE = o.Availability * o.Performance * o.Quality
	return o
}

func clamp(v float64) float64 { return math.Max(0, math.Min(1, v)) }

// StateChange is the moment when a station stopped or began to run again.
type StateChange struct {
	Running bool
	At      time.Time
}

// Downtime returns how long the station was stopped between since and now.
// The changes must be in time order. Before the first change, the station runs.
func Downtime(changes []StateChange, since, now time.Time) time.Duration {
	var down time.Duration
	var stoppedAt time.Time
	stopped := false
	for _, c := range changes {
		at := c.At
		if at.Before(since) {
			at = since
		}
		switch {
		case !c.Running && !stopped:
			stopped, stoppedAt = true, at
		case c.Running && stopped:
			stopped = false
			down += at.Sub(stoppedAt)
		}
	}
	if stopped && now.After(stoppedAt) {
		down += now.Sub(stoppedAt)
	}
	return down
}
