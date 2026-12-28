// Package handlers contains the job types built into the relayq binary. Add your
// own by registering another entry in Builtin.
package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/worker"
)

// Builtin returns the built-in job types. The webhook type is only available
// for the given hosts (host or host:port): without an allowlist, anyone who can
// enqueue a job could make this server call into its private network.
func Builtin(webhookHosts []string) worker.Handlers {
	h := worker.Handlers{
		"echo":  echo,
		"sleep": sleep,
		"flaky": flaky,
	}
	if len(webhookHosts) > 0 {
		h["webhook"] = newWebhook(webhookHosts)
	}
	return h
}

// echo logs its payload.
func echo(ctx context.Context, j job.Job) error {
	slog.DebugContext(ctx, "echo", "id", j.ID, "payload", string(j.Payload))
	return nil
}

// sleep takes {"ms": n} and waits that long.
func sleep(ctx context.Context, j job.Job) error {
	var p struct {
		MS int64 `json:"ms"`
	}
	if err := decode(j, &p); err != nil {
		return err
	}
	timer := time.NewTimer(time.Duration(p.MS) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// flaky takes {"failures": n} and fails its first n attempts.
func flaky(_ context.Context, j job.Job) error {
	var p struct {
		Failures int `json:"failures"`
	}
	if err := decode(j, &p); err != nil {
		return err
	}
	if j.Attempt <= p.Failures {
		return fmt.Errorf("simulated failure %d of %d", j.Attempt, p.Failures)
	}
	return nil
}

// newWebhook returns a handler that takes {"url": "...", "body": <any JSON>} and
// POSTs the body. It lets services in any language process jobs.
func newWebhook(hosts []string) worker.Handler {
	client := &http.Client{
		// A redirect could lead to a host that is not on the allowlist.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, j job.Job) error {
		var p struct {
			URL  string          `json:"url"`
			Body json.RawMessage `json:"body"`
		}
		if err := decode(j, &p); err != nil {
			return err
		}
		u, err := url.Parse(p.URL)
		if err != nil {
			return worker.Permanent(err)
		}
		if (u.Scheme != "http" && u.Scheme != "https") || !slices.Contains(hosts, u.Host) {
			return worker.Permanent(fmt.Errorf("webhook host %q is not allowed", u.Host))
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.URL, bytes.NewReader(p.Body))
		if err != nil {
			return worker.Permanent(err)
		}
		req.Header.Set("Content-Type", "application/json")
		// Delivery is at least once; the job ID lets receivers spot repeats.
		req.Header.Set("Relayq-Job-Id", strconv.FormatInt(j.ID, 10))
		req.Header.Set("Relayq-Attempt", strconv.Itoa(j.Attempt))
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, _ = io.CopyN(io.Discard, resp.Body, 64<<10) // lets the connection be reused

		switch code := resp.StatusCode; {
		case code >= 200 && code < 300:
			return nil
		case code == http.StatusRequestTimeout, code == http.StatusTooManyRequests, code >= 500:
			return fmt.Errorf("webhook returned %s", resp.Status)
		default:
			return worker.Permanent(fmt.Errorf("webhook returned %s", resp.Status))
		}
	}
}

func decode(j job.Job, v any) error {
	if err := json.Unmarshal(j.Payload, v); err != nil {
		return worker.Permanent(fmt.Errorf("invalid payload: %w", err))
	}
	return nil
}
