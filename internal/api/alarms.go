package api

import (
	"fmt"

	"github.com/alpcakin/mini-mes/internal/store"
)

// Alarm kinds.
const (
	AlarmStationStopped = "station_stopped"
	AlarmFaultRate      = "fault_rate"
)

// Alarm is a problem that an operator must look at now.
type Alarm struct {
	Kind    string `json:"kind"`
	Station string `json:"station"`
	Message string `json:"message"`
}

// Alarms returns an alarm for each stopped station and for each station with
// a fault rate above limit. The fault rate counts only after minOps
// operations, so that one early fault does not raise an alarm.
func Alarms(stations []store.StationStats, limit float64, minOps int) []Alarm {
	alarms := []Alarm{}
	for _, st := range stations {
		if !st.Running {
			alarms = append(alarms, Alarm{AlarmStationStopped, st.Station, st.Station + " is stopped"})
		}
		if st.Output+st.Faults >= minOps && st.FaultRate > limit {
			alarms = append(alarms, Alarm{AlarmFaultRate, st.Station,
				fmt.Sprintf("%s fault rate is %.0f%%, the limit is %.0f%%", st.Station, st.FaultRate*100, limit*100)})
		}
	}
	return alarms
}
