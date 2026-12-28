package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

type node struct {
	t    *testing.T
	base string
	stop context.CancelFunc
	done chan error
}

func startNode(t *testing.T, args ...string) *node {
	t.Helper()
	cfg, err := parseConfig(append([]string{"-addr", "127.0.0.1:0"}, args...), func(string) string { return "" }, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	addr := make(chan net.Addr, 1)
	n := &node{t: t, stop: cancel, done: make(chan error, 1)}
	go func() {
		n.done <- serve(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(a net.Addr) { addr <- a })
	}()
	t.Cleanup(cancel)
	select {
	case a := <-addr:
		n.base = "http://" + a.String()
	case err := <-n.done:
		t.Fatalf("node exited: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("node did not start")
	}
	return n
}

func (n *node) call(method, path, body string) (int, map[string]any) {
	n.t.Helper()
	req, _ := http.NewRequest(method, n.base+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		n.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (n *node) enqueue(body string) string {
	n.t.Helper()
	code, out := n.call("POST", "/v1/jobs", body)
	if code != 201 {
		n.t.Fatalf("enqueue: %d %v", code, out)
	}
	return fmt.Sprintf("/v1/jobs/%.0f", out["id"])
}

func (n *node) waitState(path, want string) map[string]any {
	n.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, out := n.call("GET", path, "")
		if out["state"] == want {
			return out
		}
		if time.Now().After(deadline) {
			n.t.Fatalf("%s is %v, want %s", path, out, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestJobsRunEndToEnd(t *testing.T) {
	t.Parallel()
	n := startNode(t, "-backoff-base", "1ms")
	n.waitState(n.enqueue(`{"type":"echo"}`), "succeeded")
	n.waitState(n.enqueue(`{"type":"echo","delay":"50ms"}`), "succeeded")
	if j := n.waitState(n.enqueue(`{"type":"flaky","payload":{"failures":2}}`), "succeeded"); j["attempt"] != 3.0 {
		t.Errorf("flaky job: %v", j)
	}

	dead := n.enqueue(`{"type":"flaky","payload":{"failures":2},"max_attempts":2}`)
	n.waitState(dead, "dead")
	if code, _ := n.call("POST", dead+"/requeue", ""); code != 200 {
		t.Errorf("requeue: %d", code)
	}
}

func TestShutdownFinishesRunningJobsAndStaysObservable(t *testing.T) {
	t.Parallel()
	n := startNode(t)
	n.waitState(n.enqueue(`{"type":"sleep","payload":{"ms":600}}`), "running")
	n.stop()
	deadline := time.Now().Add(400 * time.Millisecond)
	for {
		if code, _ := n.call("GET", "/readyz", ""); code == 503 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node never reported itself unready")
		}
	}
	select {
	case err := <-n.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("node did not stop")
	}
}

func TestZeroConcurrencyOnlyServesTheAPI(t *testing.T) {
	t.Parallel()
	n := startNode(t, "-concurrency", "0")
	path := n.enqueue(`{"type":"echo"}`)
	time.Sleep(50 * time.Millisecond)
	n.waitState(path, "pending")
}

func TestConfigPrecedenceAndValidation(t *testing.T) {
	t.Parallel()
	env := func(k string) string {
		return map[string]string{"RELAYQ_CONCURRENCY": "7", "RELAYQ_POLL_INTERVAL": "2s"}[k]
	}
	cfg, err := parseConfig([]string{"-poll-interval", "3s"}, env, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.concurrency != 7 || cfg.poll != 3*time.Second {
		t.Errorf("concurrency %d, poll %v; want 7 from env, 3s from flag", cfg.concurrency, cfg.poll)
	}
	for _, args := range [][]string{
		{"-concurrency", "-1"}, {"-lease", "0s"}, {"-max-attempts", "0"}, {"-log-level", "loud"}, {"stray"},
	} {
		if _, err := parseConfig(args, func(string) string { return "" }, io.Discard); err == nil {
			t.Errorf("%v: accepted", args)
		}
	}
}
