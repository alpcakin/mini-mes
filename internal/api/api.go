// Package api answers questions about production over HTTP. It also receives
// work orders from the order system and pushes a live view to the browser.
package api

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/alpcakin/mini-mes/internal/line"
	"github.com/alpcakin/mini-mes/internal/store"
)

//go:embed static
var static embed.FS

// Store is the part of the database that the API uses.
type Store interface {
	PutWorkOrder(context.Context, store.WorkOrder) (bool, error)
	WorkOrders(context.Context) ([]store.Progress, error)
	WorkOrderProgress(context.Context, string) (store.Progress, error)
	Product(context.Context, string) (store.History, error)
	RecentProducts(ctx context.Context, kind string, limit int) ([]store.ProductSummary, error)
	Recall(context.Context, string) ([]store.RecallItem, error)
	Stations(ctx context.Context, since, now time.Time) ([]store.StationStats, error)
}

// Config holds the alarm settings.
type Config struct {
	// Window is the time span for the station figures and the alarms.
	Window time.Duration
	// FaultRateLimit raises an alarm when a station's fault rate is higher.
	FaultRateLimit float64
	// MinOperations is the number of operations before the fault rate counts.
	MinOperations int
	// LiveInterval is the time between two updates of the live page.
	LiveInterval time.Duration
}

// DefaultConfig is used for the zero values of a Config.
var DefaultConfig = Config{Window: 15 * time.Minute, FaultRateLimit: 0.2, MinOperations: 5, LiveInterval: 2 * time.Second}

// Server is the HTTP API.
type Server struct {
	store Store
	cfg   Config
	now   func() time.Time

	// The live pages share one snapshot, see sharedSnapshot.
	snapMu sync.Mutex
	snap   Snapshot
	snapAt time.Time
}

// New returns a server.
func New(s Store, cfg Config) *Server {
	if cfg.Window <= 0 {
		cfg.Window = DefaultConfig.Window
	}
	if cfg.FaultRateLimit <= 0 {
		cfg.FaultRateLimit = DefaultConfig.FaultRateLimit
	}
	if cfg.MinOperations <= 0 {
		cfg.MinOperations = DefaultConfig.MinOperations
	}
	if cfg.LiveInterval <= 0 {
		cfg.LiveInterval = DefaultConfig.LiveInterval
	}
	return &Server{store: s, cfg: cfg, now: time.Now}
}

// Register adds the routes to mux.
func (s *Server) Register(mux *http.ServeMux) {
	// The trace span gets the route as its name, not the full path.
	handle := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			trace.SpanFromContext(r.Context()).SetName(pattern)
			h(w, r)
		})
	}
	handle("PUT /api/work-orders/{id}", s.putWorkOrder)
	handle("GET /api/work-orders", s.listWorkOrders)
	handle("GET /api/work-orders/{id}", s.getWorkOrder)
	handle("GET /api/products", s.listProducts)
	handle("GET /api/products/{serial}", s.getProduct)
	handle("GET /api/stations", s.getStations)
	handle("GET /api/recall", s.recall)
	handle("GET /api/alarms", s.getAlarms)
	handle("GET /api/live", s.live)
	files, _ := fs.Sub(static, "static")
	mux.Handle("GET /", http.FileServerFS(files))
}

var validID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

func (s *Server) putWorkOrder(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Quantity       int `json:"quantity"`
		ModulesPerPack int `json:"modules_per_pack"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	id := r.PathValue("id")
	switch {
	case !validID.MatchString(id):
		writeError(w, http.StatusBadRequest, "invalid work order ID")
		return
	case body.Quantity <= 0 || body.Quantity > 100000:
		writeError(w, http.StatusBadRequest, "quantity must be from 1 to 100000")
		return
	case body.ModulesPerPack <= 0 || body.ModulesPerPack > 50:
		writeError(w, http.StatusBadRequest, "modules_per_pack must be from 1 to 50")
		return
	}
	created, err := s.store.PutWorkOrder(r.Context(), store.WorkOrder{ID: id, Quantity: body.Quantity, ModulesPerPack: body.ModulesPerPack})
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "work order exists with other values")
		return
	}
	if err != nil {
		internalError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		log.Printf("new work order %s: %d packs", id, body.Quantity)
	}
	writeJSON(w, status, store.WorkOrder{ID: id, Quantity: body.Quantity, ModulesPerPack: body.ModulesPerPack})
}

func (s *Server) listWorkOrders(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.WorkOrders(r.Context())
	if err != nil {
		internalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) getWorkOrder(w http.ResponseWriter, r *http.Request) {
	p, err := s.store.WorkOrderProgress(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "unknown work order")
		return
	}
	if err != nil {
		internalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// listProducts returns the newest products: ?kind=pack|module, ?limit=1..200.
func (s *Server) listProducts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	kind := q.Get("kind")
	if kind != "" && kind != line.KindPack && kind != line.KindModule {
		writeError(w, http.StatusBadRequest, "kind must be pack or module")
		return
	}
	limit := 20
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			writeError(w, http.StatusBadRequest, "limit must be from 1 to 200")
			return
		}
		limit = n
	}
	list, err := s.store.RecentProducts(r.Context(), kind, limit)
	if err != nil {
		internalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) getProduct(w http.ResponseWriter, r *http.Request) {
	h, err := s.store.Product(r.Context(), r.PathValue("serial"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "unknown product")
		return
	}
	if err != nil {
		internalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, h)
}

func (s *Server) getStations(w http.ResponseWriter, r *http.Request) {
	window := s.cfg.Window
	if v := r.URL.Query().Get("window"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 || d > 30*24*time.Hour {
			writeError(w, http.StatusBadRequest, "window must be a duration such as 15m or 8h, at most 720h")
			return
		}
		window = d
	}
	now := s.now()
	list, err := s.store.Stations(r.Context(), now.Add(-window), now)
	if err != nil {
		internalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) recall(w http.ResponseWriter, r *http.Request) {
	lot := r.URL.Query().Get("lot")
	if lot == "" {
		writeError(w, http.StatusBadRequest, "the lot parameter is required")
		return
	}
	items, err := s.store.Recall(r.Context(), lot)
	if err != nil {
		internalError(w, err)
		return
	}
	packs := []string{}
	for _, it := range items {
		if it.Pack != "" && (len(packs) == 0 || packs[len(packs)-1] != it.Pack) {
			packs = append(packs, it.Pack)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"lot": lot, "packs": packs, "modules": items})
}

func (s *Server) getAlarms(w http.ResponseWriter, r *http.Request) {
	snap, err := s.snapshot(r.Context())
	if err != nil {
		internalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap.Alarms)
}

// Snapshot is the view that the live page shows.
type Snapshot struct {
	At time.Time `json:"at"`
	// WindowS is the time span of the station figures, in seconds.
	WindowS    float64              `json:"window_s"`
	WorkOrders []store.Progress     `json:"work_orders"`
	Stations   []store.StationStats `json:"stations"`
	Alarms     []Alarm              `json:"alarms"`
}

func (s *Server) snapshot(ctx context.Context) (Snapshot, error) {
	now := s.now()
	orders, err := s.store.WorkOrders(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	stations, err := s.store.Stations(ctx, now.Add(-s.cfg.Window), now)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{At: now, WindowS: s.cfg.Window.Seconds(), WorkOrders: orders, Stations: stations,
		Alarms: Alarms(stations, s.cfg.FaultRateLimit, s.cfg.MinOperations)}, nil
}

// sharedSnapshot returns a snapshot that is at most half a LiveInterval old.
// All live pages use it, so the database load does not grow with the number
// of open pages: there are at most two queries in each interval.
func (s *Server) sharedSnapshot(ctx context.Context) (Snapshot, error) {
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if !s.snapAt.IsZero() && s.now().Sub(s.snapAt) < s.cfg.LiveInterval/2 {
		return s.snap, nil
	}
	// Other pages wait for this query, so it must not stop when this page closes.
	qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	snap, err := s.snapshot(qctx)
	if err != nil {
		return Snapshot{}, err
	}
	s.snap, s.snapAt = snap, s.now()
	return snap, nil
}

// live sends a snapshot to the browser at a fixed interval, with
// server-sent events (SSE): one HTTP response that stays open.
func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming is not supported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	// The write deadline of the server must not end the stream.
	http.NewResponseController(w).SetWriteDeadline(time.Time{}) //nolint:errcheck

	// The browser connects again after 3 seconds if the stream breaks.
	fmt.Fprint(w, "retry: 3000\n\n")
	ticker := time.NewTicker(s.cfg.LiveInterval)
	defer ticker.Stop()
	for {
		snap, err := s.sharedSnapshot(r.Context())
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			log.Printf("live view: %v", err)
			fmt.Fprintf(w, "event: error\ndata: %q\n\n", "the database does not answer")
		} else {
			data, _ := json.Marshal(snap)
			fmt.Fprintf(w, "data: %s\n\n", data)
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func internalError(w http.ResponseWriter, err error) {
	log.Printf("request failed: %v", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}
