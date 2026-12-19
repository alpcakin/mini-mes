package api

import (
	"context"
	"log"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Collector reads the production figures from the database each time
// Prometheus asks for the metrics. Grafana shows them and Prometheus can
// raise alerts on them.
type Collector struct{ s *Server }

// Collector returns a Prometheus collector for the server's figures.
func (s *Server) Collector() *Collector { return &Collector{s} }

var (
	descFinished  = prometheus.NewDesc("mes_work_order_packs", "Packs of a work order, by state.", []string{"work_order", "state"}, nil)
	descPlanned   = prometheus.NewDesc("mes_work_order_planned_packs", "Planned packs of a work order.", []string{"work_order"}, nil)
	descRunning   = prometheus.NewDesc("mes_station_running", "1 if the station runs, 0 if it is stopped.", []string{"station"}, nil)
	descOutput    = prometheus.NewDesc("mes_station_output", "Finished operations in the window.", []string{"station"}, nil)
	descFaultRate = prometheus.NewDesc("mes_station_fault_rate", "Part of the operations with a fault, in the window.", []string{"station"}, nil)
	descCycle     = prometheus.NewDesc("mes_station_avg_cycle_seconds", "Average cycle time in the window.", []string{"station"}, nil)
	descOEE       = prometheus.NewDesc("mes_station_oee", "OEE in the window, from 0 to 1.", []string{"station"}, nil)
	descAlarms    = prometheus.NewDesc("mes_alarms", "Active alarms, by kind.", []string{"kind"}, nil)
)

// Describe sends the descriptions of all metrics.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descFinished, descPlanned, descRunning, descOutput, descFaultRate, descCycle, descOEE, descAlarms} {
		ch <- d
	}
}

// Collect reads the database and sends the current values.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snap, err := c.s.snapshot(ctx)
	if err != nil {
		log.Printf("metrics: %v", err)
		return
	}
	for _, o := range snap.WorkOrders {
		for state, n := range map[string]int{"finished": o.Finished, "on_line": o.OnLine, "rework": o.Rework, "scrap": o.Scrap} {
			ch <- prometheus.MustNewConstMetric(descFinished, prometheus.GaugeValue, float64(n), o.ID, state)
		}
		ch <- prometheus.MustNewConstMetric(descPlanned, prometheus.GaugeValue, float64(o.Quantity), o.ID)
	}
	for _, st := range snap.Stations {
		running := 0.0
		if st.Running {
			running = 1
		}
		ch <- prometheus.MustNewConstMetric(descRunning, prometheus.GaugeValue, running, st.Station)
		ch <- prometheus.MustNewConstMetric(descOutput, prometheus.GaugeValue, float64(st.Output), st.Station)
		ch <- prometheus.MustNewConstMetric(descFaultRate, prometheus.GaugeValue, st.FaultRate, st.Station)
		ch <- prometheus.MustNewConstMetric(descCycle, prometheus.GaugeValue, st.AvgCycleMS/1000, st.Station)
		ch <- prometheus.MustNewConstMetric(descOEE, prometheus.GaugeValue, st.OEE.OEE, st.Station)
	}
	counts := map[string]int{AlarmStationStopped: 0, AlarmFaultRate: 0}
	for _, a := range snap.Alarms {
		counts[a.Kind]++
	}
	for kind, n := range counts {
		ch <- prometheus.MustNewConstMetric(descAlarms, prometheus.GaugeValue, float64(n), kind)
	}
}
