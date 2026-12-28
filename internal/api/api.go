// Package api serves relayq's HTTP interface.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/paradisehuman/relayq/internal/dashboard"
	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
)

const (
	maxBody      = 1 << 20
	defaultLimit = 50
	maxLimit     = 500
	statsTTL     = time.Second
)

// Config wires an API to its store and defaults.
type Config struct {
	Store store.Store
	// Types lists the job types this deployment can run. Others are refused, so
	// a typo fails at once instead of waiting forever for a worker.
	Types              []string
	DefaultMaxAttempts int
	DefaultTimeout     time.Duration
	Stats              *store.StatsCache // optional; share one with other readers
	OnEnqueue          func(job.Job)     // optional; called for each new job
	Metrics            http.Handler      // optional; served at /metrics
	Logger             *slog.Logger      // optional
}

// API is the HTTP handler.
type API struct {
	cfg      Config
	handler  http.Handler
	draining atomic.Bool
}

// New returns a handler for all of relayq's routes.
func New(cfg Config) *API {
	if cfg.Stats == nil {
		cfg.Stats = store.NewStatsCache(cfg.Store, statsTTL)
	}
	if cfg.OnEnqueue == nil {
		cfg.OnEnqueue = func(job.Job) {}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	a := &API{cfg: cfg}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", a.enqueue)
	mux.HandleFunc("GET /v1/jobs", a.list)
	mux.HandleFunc("GET /v1/jobs/{id}", a.get)
	mux.HandleFunc("DELETE /v1/jobs/{id}", a.delete)
	mux.HandleFunc("POST /v1/jobs/{id}/requeue", a.requeue)
	mux.HandleFunc("GET /v1/stats", a.stats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", a.ready)
	if cfg.Metrics != nil {
		mux.Handle("GET /metrics", cfg.Metrics)
	}
	mux.Handle("GET /", dashboard.Handler())
	a.handler = refuseCrossSiteWrites(mux)
	return a
}

// ServeHTTP implements http.Handler.
func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.handler.ServeHTTP(w, r) }

// Drain makes the node report itself unready and refuse new jobs.
func (a *API) Drain() { a.draining.Store(true) }

func (a *API) enqueue(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		writeError(w, http.StatusServiceUnavailable, "node is shutting down")
		return
	}
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}
	spec, err := a.parseSpec(http.MaxBytesReader(w, r.Body, maxBody))
	if tooBig := new(http.MaxBytesError); errors.As(err, &tooBig) {
		writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds 1 MiB")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	j, created, err := a.cfg.Store.Enqueue(r.Context(), spec)
	if err != nil {
		a.storeError(w, r, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		a.cfg.OnEnqueue(j)
	}
	w.Header().Set("Location", "/v1/jobs/"+strconv.FormatInt(j.ID, 10))
	writeJSON(w, status, viewOf(j))
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	j, err := a.cfg.Store.Get(r.Context(), id)
	if err != nil {
		a.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewOf(j))
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.Filter{State: job.State(q.Get("state")), Type: q.Get("type"), Limit: defaultLimit}
	if f.State != "" && !f.State.Valid() {
		writeError(w, http.StatusBadRequest, "state must be pending, running, succeeded or dead")
		return
	}
	var err error
	if v := q.Get("limit"); v != "" {
		if f.Limit, err = strconv.Atoi(v); err != nil || f.Limit < 1 || f.Limit > maxLimit {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and "+strconv.Itoa(maxLimit))
			return
		}
	}
	if v := q.Get("before"); v != "" {
		if f.Before, err = strconv.ParseInt(v, 10, 64); err != nil || f.Before < 1 {
			writeError(w, http.StatusBadRequest, "before must be a job id")
			return
		}
	}
	page := f.Limit
	f.Limit++ // one extra tells us whether another page exists
	jobs, err := a.cfg.Store.List(r.Context(), f)
	if err != nil {
		a.storeError(w, r, err)
		return
	}
	resp := listView{Jobs: []jobView{}}
	if len(jobs) > page {
		jobs = jobs[:page]
		resp.NextBefore = jobs[page-1].ID
	}
	for _, j := range jobs {
		resp.Jobs = append(resp.Jobs, viewOf(j))
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) requeue(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	j, err := a.cfg.Store.Requeue(r.Context(), id)
	if err != nil {
		a.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewOf(j))
}

func (a *API) delete(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	if err := a.cfg.Store.Delete(r.Context(), id); err != nil {
		a.storeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) stats(w http.ResponseWriter, r *http.Request) {
	st, err := a.cfg.Stats.Stats(r.Context())
	if err != nil {
		a.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (a *API) ready(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		writeError(w, http.StatusServiceUnavailable, "node is shutting down")
		return
	}
	if err := a.cfg.Store.Ping(r.Context()); err != nil {
		a.cfg.Logger.Warn("not ready", "err", err)
		writeError(w, http.StatusServiceUnavailable, "store is unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (a *API) storeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrConflict):
		writeError(w, http.StatusConflict, err.Error())
	case r.Context().Err() != nil: // the client is gone
	default:
		a.cfg.Logger.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// refuseCrossSiteWrites stops other websites from using a visitor's browser to
// change jobs. Browsers always send Sec-Fetch-Site; other clients do not.
func refuseCrossSiteWrites(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			switch r.Header.Get("Sec-Fetch-Site") {
			case "", "same-origin", "none":
			default:
				writeError(w, http.StatusForbidden, "cross-site requests are not allowed")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "job id must be a number")
		return 0, false
	}
	return id, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // a failed write means the client left
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
