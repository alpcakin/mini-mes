package store

import (
	"math"
	"testing"
	"time"
)

func TestDowntime(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	at := func(min int) time.Time { return t0.Add(time.Duration(min) * time.Minute) }
	tests := []struct {
		name    string
		changes []StateChange
		want    time.Duration
	}{
		{"no changes", nil, 0},
		{"stopped and running again", []StateChange{{false, at(10)}, {true, at(25)}}, 15 * time.Minute},
		{"still stopped", []StateChange{{false, at(50)}}, 10 * time.Minute},
		{"stopped before the window", []StateChange{{false, at(-30)}, {true, at(5)}}, 5 * time.Minute},
		{"repeated stop counts once", []StateChange{{false, at(10)}, {false, at(20)}, {true, at(30)}}, 20 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Downtime(tt.changes, t0, at(60)); got != tt.want {
				t.Fatalf("Downtime() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCalcOEE(t *testing.T) {
	// 60 minutes planned, 6 minutes stopped: availability 0.9.
	// 900 operations of 3 s in 54 minutes: performance 2700 s / 3240 s.
	// 810 good of 900: quality 0.9.
	o := CalcOEE(time.Hour, 6*time.Minute, 3*time.Second, 810, 90)
	want := OEE{Availability: 0.9, Performance: 2700.0 / 3240.0, Quality: 0.9}
	want.OEE = want.Availability * want.Performance * want.Quality
	for _, v := range [][2]float64{{o.Availability, want.Availability}, {o.Performance, want.Performance}, {o.Quality, want.Quality}, {o.OEE, want.OEE}} {
		if math.Abs(v[0]-v[1]) > 1e-9 {
			t.Fatalf("CalcOEE() = %+v, want %+v", o, want)
		}
	}
	if o := CalcOEE(time.Hour, 0, time.Second, 0, 0); o.OEE != 0 || o.Availability != 1 {
		t.Fatalf("no operations: %+v", o)
	}
}
