package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/paradisehuman/relayq/internal/job"
)

const (
	maxAttemptsLimit = 100
	maxTimeout       = 24 * time.Hour
	maxDelay         = 366 * 24 * time.Hour
	maxKeyLen        = 255
)

// enqueueRequest is the body of POST /v1/jobs. Pointers tell "absent" from zero.
type enqueueRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	MaxAttempts    *int            `json:"max_attempts"`
	Timeout        *string         `json:"timeout"`
	Delay          *string         `json:"delay"`
	RunAt          *time.Time      `json:"run_at"`
	IdempotencyKey string          `json:"idempotency_key"`
}

func (a *API) parseSpec(body io.Reader) (job.Spec, error) {
	raw, err := io.ReadAll(body)
	if err != nil {
		return job.Spec{}, err
	}
	if !utf8.Valid(raw) {
		return job.Spec{}, errors.New("request body is not valid UTF-8")
	}
	var req enqueueRequest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return job.Spec{}, fmt.Errorf("invalid JSON: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return job.Spec{}, errors.New("invalid JSON: unexpected data after the object")
	}

	if !slices.Contains(a.cfg.Types, req.Type) {
		return job.Spec{}, fmt.Errorf("unknown job type %q, expected one of: %s", req.Type, strings.Join(a.cfg.Types, ", "))
	}
	spec := job.Spec{
		Type:           req.Type,
		Payload:        json.RawMessage("null"),
		MaxAttempts:    a.cfg.DefaultMaxAttempts,
		Timeout:        a.cfg.DefaultTimeout,
		IdempotencyKey: req.IdempotencyKey,
	}
	if len(req.Payload) > 0 {
		var compact bytes.Buffer
		if err := json.Compact(&compact, req.Payload); err != nil {
			return job.Spec{}, fmt.Errorf("invalid payload: %w", err)
		}
		spec.Payload = compact.Bytes()
	}
	if req.MaxAttempts != nil {
		spec.MaxAttempts = *req.MaxAttempts
		if spec.MaxAttempts < 1 || spec.MaxAttempts > maxAttemptsLimit {
			return job.Spec{}, fmt.Errorf("max_attempts must be between 1 and %d", maxAttemptsLimit)
		}
	}
	if req.Timeout != nil {
		if spec.Timeout, err = parseDuration("timeout", *req.Timeout, time.Millisecond, maxTimeout); err != nil {
			return job.Spec{}, err
		}
	}
	if req.Delay != nil && req.RunAt != nil {
		return job.Spec{}, errors.New("delay and run_at are mutually exclusive")
	}
	if req.Delay != nil {
		if spec.Delay, err = parseDuration("delay", *req.Delay, 0, maxDelay); err != nil {
			return job.Spec{}, err
		}
	}
	if req.RunAt != nil {
		spec.RunAt = *req.RunAt
	}
	if len(req.IdempotencyKey) > maxKeyLen || strings.ContainsRune(req.IdempotencyKey, 0) {
		return job.Spec{}, fmt.Errorf("idempotency_key must be at most %d bytes with no NUL", maxKeyLen)
	}
	return spec, nil
}

func parseDuration(field, s string, lo, hi time.Duration) (time.Duration, error) {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration such as \"30s\" or \"5m\"", field)
	}
	if d < lo || d > hi {
		return 0, fmt.Errorf("%s must be between %v and %v", field, lo, hi)
	}
	return d, nil
}

type jobView struct {
	ID             int64           `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	State          job.State       `json:"state"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	Timeout        string          `json:"timeout"`
	RunAt          time.Time       `json:"run_at"`
	Worker         string          `json:"worker,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
}

type listView struct {
	Jobs       []jobView `json:"jobs"`
	NextBefore int64     `json:"next_before,omitempty"` // pass as ?before= for the next page
}

func viewOf(j job.Job) jobView {
	optional := func(t time.Time) *time.Time {
		if t.IsZero() {
			return nil
		}
		t = t.UTC()
		return &t
	}
	return jobView{
		ID: j.ID, Type: j.Type, Payload: j.Payload, State: j.State,
		Attempt: j.Attempt, MaxAttempts: j.MaxAttempts, Timeout: j.Timeout.String(),
		RunAt: j.RunAt.UTC(), Worker: j.Worker, LastError: j.LastError, IdempotencyKey: j.IdempotencyKey,
		CreatedAt: j.CreatedAt.UTC(), StartedAt: optional(j.StartedAt), FinishedAt: optional(j.FinishedAt),
	}
}
