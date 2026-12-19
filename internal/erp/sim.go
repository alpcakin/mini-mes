package erp

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/alpcakin/mini-mes/internal/sim"
	"github.com/alpcakin/mini-mes/internal/store"
)

// Sim is the simulated order system. It keeps the production reports in
// memory and counts each report ID once.
type Sim struct {
	Faults *sim.Faults

	mu      sync.Mutex
	reports map[string]store.Report
}

// NewSim returns an empty order system.
func NewSim(f *sim.Faults) *Sim {
	return &Sim{Faults: f, reports: make(map[string]store.Report)}
}

// Register adds the routes to mux.
func (s *Sim) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /production-reports", s.receive)
	mux.HandleFunc("GET /production-reports", s.summary)
	mux.Handle("/faults", s.Faults.Handler())
}

func (s *Sim) receive(w http.ResponseWriter, r *http.Request) {
	if s.Faults.Apply(r.Context().Done()) {
		http.Error(w, "simulated failure", http.StatusServiceUnavailable)
		return
	}
	var rep store.Report
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&rep); err != nil || rep.ID == "" {
		http.Error(w, "invalid report", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	_, known := s.reports[rep.ID]
	if !known {
		s.reports[rep.ID] = rep
	}
	s.mu.Unlock()
	if known {
		w.WriteHeader(http.StatusOK) // Already received: count it once.
		return
	}
	log.Printf("report %s: pack %s of %s is %s", rep.ID, rep.Serial, rep.WorkOrderID, rep.Result)
	w.WriteHeader(http.StatusCreated)
}

// Totals counts the received reports by work order and result.
func (s *Sim) Totals() map[string]map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	totals := make(map[string]map[string]int)
	for _, r := range s.reports {
		if totals[r.WorkOrderID] == nil {
			totals[r.WorkOrderID] = make(map[string]int)
		}
		totals[r.WorkOrderID][r.Result]++
	}
	return totals
}

func (s *Sim) summary(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.Totals()) //nolint:errcheck
}

// ParseOrders reads a list such as "WO-1:20:2,WO-2:10:3": the ID, the number
// of packs and the modules per pack.
func ParseOrders(s string) ([]store.WorkOrder, error) {
	var orders []store.WorkOrder
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		f := strings.Split(part, ":")
		if len(f) != 3 {
			return nil, fmt.Errorf("order %q must be ID:packs:modules_per_pack", part)
		}
		q, err1 := strconv.Atoi(f[1])
		m, err2 := strconv.Atoi(f[2])
		if err1 != nil || err2 != nil || q <= 0 || m <= 0 {
			return nil, fmt.Errorf("order %q needs positive numbers", part)
		}
		orders = append(orders, store.WorkOrder{ID: f[0], Quantity: q, ModulesPerPack: m})
	}
	return orders, nil
}
