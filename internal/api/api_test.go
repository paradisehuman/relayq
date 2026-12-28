package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/memory"
)

type fixture struct {
	t     *testing.T
	store store.Store
	api   *API
}

func newFixture(t *testing.T) *fixture {
	s := memory.New()
	return &fixture{t: t, store: s, api: New(Config{
		Store: s, Types: []string{"echo", "sleep"}, DefaultMaxAttempts: 5, DefaultTimeout: 30 * time.Second,
	})}
}

func (f *fixture) do(method, path, body string, header ...string) (int, map[string]any) {
	f.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	f.api.ServeHTTP(w, r)
	var out map[string]any
	if strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			f.t.Fatalf("%s %s: body is not JSON: %q", method, path, w.Body)
		}
	}
	return w.Code, out
}

func (f *fixture) enqueue() int64 {
	f.t.Helper()
	code, out := f.do("POST", "/v1/jobs", `{"type":"echo"}`)
	if code != 201 {
		f.t.Fatalf("enqueue: %d %v", code, out)
	}
	return int64(out["id"].(float64))
}

func (f *fixture) claim() store.Ref {
	f.t.Helper()
	jobs, err := f.store.Claim(context.Background(), store.ClaimParams{Types: []string{"echo"}, Limit: 1, Lease: time.Minute})
	if err != nil || len(jobs) != 1 {
		f.t.Fatalf("claim: %v %v", jobs, err)
	}
	return store.RefOf(jobs[0])
}

func TestEnqueueAppliesDefaults(t *testing.T) {
	f := newFixture(t)
	code, out := f.do("POST", "/v1/jobs", `{"type":"echo","payload":{ "a" : 1 }}`)
	if code != 201 || out["state"] != "pending" || out["max_attempts"] != 5.0 || out["timeout"] != "30s" {
		t.Fatalf("%d %v", code, out)
	}
	j, err := f.store.Get(context.Background(), int64(out["id"].(float64)))
	if err != nil || string(j.Payload) != `{"a":1}` {
		t.Fatalf("payload %s, err %v", j.Payload, err)
	}
}

func TestEnqueueHonoursEveryOption(t *testing.T) {
	f := newFixture(t)
	code, out := f.do("POST", "/v1/jobs",
		`{"type":"sleep","max_attempts":2,"timeout":"1m","run_at":"2099-01-01T00:00:00Z","idempotency_key":"k"}`)
	if code != 201 || out["max_attempts"] != 2.0 || out["timeout"] != "1m0s" ||
		out["run_at"] != "2099-01-01T00:00:00Z" || out["idempotency_key"] != "k" {
		t.Fatalf("%d %v", code, out)
	}
	code, out = f.do("POST", "/v1/jobs", `{"type":"echo","delay":"1h"}`)
	runAt, err := time.Parse(time.RFC3339Nano, fmt.Sprint(out["run_at"]))
	if code != 201 || err != nil || time.Until(runAt) < 59*time.Minute {
		t.Fatalf("%d %v %v", code, out, err)
	}
}

func TestEnqueueIsIdempotentByKey(t *testing.T) {
	f := newFixture(t)
	_, first := f.do("POST", "/v1/jobs", `{"type":"echo","idempotency_key":"k"}`)
	code, second := f.do("POST", "/v1/jobs", `{"type":"echo","idempotency_key":"k"}`)
	if code != 200 || first["id"] != second["id"] {
		t.Fatalf("%d %v, want 200 and job %v", code, second, first["id"])
	}
}

func TestEnqueueRejectsBadRequests(t *testing.T) {
	f := newFixture(t)
	for name, body := range map[string]string{
		"empty object":       `{}`,
		"malformed":          `{"type":`,
		"trailing data":      `{"type":"echo"} {}`,
		"unknown field":      `{"type":"echo","dely":"5s"}`,
		"unknown type":       `{"type":"ecoh"}`,
		"bad duration":       `{"type":"echo","delay":"soon"}`,
		"negative delay":     `{"type":"echo","delay":"-5s"}`,
		"zero timeout":       `{"type":"echo","timeout":"0s"}`,
		"sub-ms timeout":     `{"type":"echo","timeout":"10us"}`,
		"huge timeout":       `{"type":"echo","timeout":"1000h"}`,
		"zero attempts":      `{"type":"echo","max_attempts":0}`,
		"too many attempts":  `{"type":"echo","max_attempts":1000}`,
		"delay and run_at":   `{"type":"echo","delay":"5s","run_at":"2099-01-01T00:00:00Z"}`,
		"long key":           `{"type":"echo","idempotency_key":"` + strings.Repeat("k", 300) + `"}`,
		"NUL in key":         `{"type":"echo","idempotency_key":"a\u0000b"}`,
		"invalid UTF-8 body": "{\"type\":\"echo\",\"payload\":\"\xff\"}",
	} {
		if code, out := f.do("POST", "/v1/jobs", body); code != 400 || out["error"] == nil {
			t.Errorf("%s: %d %v, want 400 with an error", name, code, out)
		}
	}
	if code, _ := f.do("POST", "/v1/jobs", `{"type":"echo","payload":"`+strings.Repeat("x", 2<<20)+`"}`); code != 413 {
		t.Errorf("oversized body: %d, want 413", code)
	}
	if code, _ := f.do("POST", "/v1/jobs", `{"type":"echo"}`, "Content-Type", "text/plain"); code != 415 {
		t.Errorf("text/plain: %d, want 415", code)
	}
	if st, _ := f.store.Stats(context.Background()); st != (store.Stats{}) {
		t.Errorf("rejected requests created jobs: %+v", st)
	}
}

// Without this check any web page could drive a relayq on the visitor's machine.
func TestCrossSiteWritesAreRefused(t *testing.T) {
	f := newFixture(t)
	id := f.enqueue()
	path := fmt.Sprintf("/v1/jobs/%d", id)
	if code, _ := f.do("DELETE", path, "", "Sec-Fetch-Site", "cross-site"); code != 403 {
		t.Errorf("cross-site: %d, want 403", code)
	}
	if code, _ := f.do("DELETE", path, "", "Sec-Fetch-Site", "same-origin"); code != 204 {
		t.Errorf("same-origin: %d, want 204", code)
	}
}

func TestGetJob(t *testing.T) {
	f := newFixture(t)
	id := f.enqueue()
	if code, out := f.do("GET", fmt.Sprintf("/v1/jobs/%d", id), ""); code != 200 || out["type"] != "echo" {
		t.Fatalf("%d %v", code, out)
	}
	if code, _ := f.do("GET", "/v1/jobs/999", ""); code != 404 {
		t.Errorf("missing job: %d, want 404", code)
	}
	if code, _ := f.do("GET", "/v1/jobs/abc", ""); code != 400 {
		t.Errorf("bad id: %d, want 400", code)
	}
}

func TestListJobsFiltersAndPaginates(t *testing.T) {
	f := newFixture(t)
	for range 3 {
		f.enqueue()
	}
	_, out := f.do("GET", "/v1/jobs?limit=2", "")
	jobs := out["jobs"].([]any)
	if len(jobs) != 2 || out["next_before"] == nil {
		t.Fatalf("first page: %v", out)
	}
	_, out = f.do("GET", fmt.Sprintf("/v1/jobs?limit=2&before=%v", out["next_before"]), "")
	if len(out["jobs"].([]any)) != 1 || out["next_before"] != nil {
		t.Fatalf("last page: %v", out)
	}
	if _, out = f.do("GET", "/v1/jobs?state=dead", ""); len(out["jobs"].([]any)) != 0 {
		t.Fatalf("dead: %v", out)
	}
	for _, q := range []string{"state=nope", "limit=0", "limit=9999", "before=x"} {
		if code, _ := f.do("GET", "/v1/jobs?"+q, ""); code != 400 {
			t.Errorf("%s: %d, want 400", q, code)
		}
	}
}

func TestRequeueDeadJob(t *testing.T) {
	f := newFixture(t)
	path := fmt.Sprintf("/v1/jobs/%d", f.enqueue())
	if code, _ := f.do("POST", path+"/requeue", ""); code != 409 {
		t.Errorf("requeue pending: %d, want 409", code)
	}
	ref := f.claim()
	if code, _ := f.do("DELETE", path, ""); code != 409 {
		t.Errorf("delete running: %d, want 409", code)
	}
	if err := f.store.Bury(context.Background(), ref, "x"); err != nil {
		t.Fatal(err)
	}
	if code, out := f.do("POST", path+"/requeue", ""); code != 200 || out["state"] != "pending" {
		t.Errorf("requeue dead: %d %v", code, out)
	}
}

func TestStats(t *testing.T) {
	f := newFixture(t)
	f.enqueue()
	if code, out := f.do("GET", "/v1/stats", ""); code != 200 || out["ready"] != 1.0 {
		t.Fatalf("%d %v", code, out)
	}
}

func TestDrainingNodeRefusesNewJobs(t *testing.T) {
	f := newFixture(t)
	if code, _ := f.do("GET", "/readyz", ""); code != 200 {
		t.Fatalf("ready: %d", code)
	}
	f.api.Drain()
	if code, _ := f.do("GET", "/readyz", ""); code != 503 {
		t.Errorf("readyz while draining: %d, want 503", code)
	}
	if code, _ := f.do("POST", "/v1/jobs", `{"type":"echo"}`); code != 503 {
		t.Errorf("enqueue while draining: %d, want 503", code)
	}
	if code, _ := f.do("GET", "/healthz", ""); code != 200 {
		t.Errorf("healthz while draining: %d, want 200", code)
	}
}

type brokenStore struct{ store.Store }

func (brokenStore) Ping(context.Context) error { return errors.New("db down at 10.0.0.5") }
func (brokenStore) Get(context.Context, int64) (job.Job, error) {
	return job.Job{}, errors.New("db down at 10.0.0.5")
}

func TestStoreFailuresAreReportedWithoutDetails(t *testing.T) {
	f := newFixture(t)
	f.api = New(Config{Store: brokenStore{f.store}})
	if code, _ := f.do("GET", "/readyz", ""); code != http.StatusServiceUnavailable {
		t.Errorf("readyz: %d, want 503", code)
	}
	code, out := f.do("GET", "/v1/jobs/1", "")
	if code != 500 || strings.Contains(fmt.Sprint(out), "10.0.0.5") {
		t.Errorf("%d %v, want an opaque 500", code, out)
	}
}
