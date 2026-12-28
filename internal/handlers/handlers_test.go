package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/worker"
)

func run(t *testing.T, h worker.Handler, payload any) error {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return h(context.Background(), job.Job{ID: 7, Attempt: 2, Payload: raw})
}

func permanent(err error) bool { return worker.IsPermanent(err) }

func TestWebhookIsRegisteredOnlyWithAllowedHosts(t *testing.T) {
	if _, ok := Builtin(nil)["webhook"]; ok {
		t.Fatal("webhook registered without an allowlist")
	}
	if _, ok := Builtin([]string{"example.com"})["webhook"]; !ok {
		t.Fatal("webhook missing despite an allowlist")
	}
}

func TestSleepStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := Builtin(nil)["sleep"](ctx, job.Job{Payload: []byte(`{"ms":60000}`)})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestFlakyFailsUpToTheRequestedAttempt(t *testing.T) {
	h := Builtin(nil)["flaky"]
	if err := run(t, h, map[string]int{"failures": 2}); err == nil {
		t.Fatal("attempt 2 of a job with 2 failures should fail")
	}
	if err := run(t, h, map[string]int{"failures": 1}); err != nil {
		t.Fatal(err)
	}
}

func TestBadPayloadIsPermanent(t *testing.T) {
	for _, typ := range []string{"sleep", "flaky", "webhook"} {
		if err := run(t, Builtin([]string{"x"})[typ], "not an object"); !permanent(err) {
			t.Errorf("%s: err = %v, want permanent", typ, err)
		}
	}
}

func TestWebhookDeliversTheBody(t *testing.T) {
	var got *http.Request
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got, body = r, string(b)
	}))
	defer srv.Close()
	err := run(t, webhookFor(t, srv.URL), map[string]any{"url": srv.URL + "/hook", "body": map[string]int{"n": 1}})
	if err != nil {
		t.Fatal(err)
	}
	if got.Method != "POST" || got.URL.Path != "/hook" || body != `{"n":1}` ||
		got.Header.Get("Relayq-Job-Id") != "7" || got.Header.Get("Relayq-Attempt") != "2" {
		t.Fatalf("unexpected request: %s %s %q %v", got.Method, got.URL, body, got.Header)
	}
}

func webhookFor(t *testing.T, raw string) worker.Handler {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return Builtin([]string{u.Host})["webhook"]
}

func TestWebhookClassifiesResponses(t *testing.T) {
	tests := []struct {
		status        int
		ok, permanent bool
	}{
		{200, true, false}, {204, true, false},
		{400, false, true}, {404, false, true}, {302, false, true},
		{408, false, false}, {429, false, false}, {500, false, false}, {503, false, false},
	}
	for _, tt := range tests {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "http://169.254.169.254/")
			w.WriteHeader(tt.status)
		}))
		err := run(t, webhookFor(t, srv.URL), map[string]string{"url": srv.URL})
		srv.Close()
		if (err == nil) != tt.ok || permanent(err) != tt.permanent {
			t.Errorf("status %d: err = %v, permanent = %v", tt.status, err, permanent(err))
		}
	}
}

func TestWebhookRefusesOtherHosts(t *testing.T) {
	h := Builtin([]string{"hooks.example.com"})["webhook"]
	for _, u := range []string{
		"http://localhost/", "http://hooks.example.com.evil.test/", "http://hooks.example.com@evil.test/",
		"http://hooks.example.com:22/", "file:///etc/passwd", "",
	} {
		if err := run(t, h, map[string]string{"url": u}); !permanent(err) {
			t.Errorf("%q: err = %v, want permanent refusal", u, err)
		}
	}
}

func TestWebhookHonoursTheJobTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := webhookFor(t, srv.URL)(ctx, job.Job{Payload: []byte(`{"url":"` + srv.URL + `"}`)})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}
