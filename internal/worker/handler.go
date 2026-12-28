package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"

	"github.com/paradisehuman/relayq/internal/job"
)

// Handler does the work of one job type. Delivery is at least once, so handlers
// should be idempotent. They must return promptly once ctx is done: Go cannot
// interrupt a goroutine from outside.
type Handler func(ctx context.Context, j job.Job) error

// Handlers maps job types to their handlers.
type Handlers map[string]Handler

// Types returns the registered job types in sorted order.
func (h Handlers) Types() []string {
	types := make([]string, 0, len(h))
	for t := range h {
		types = append(types, t)
	}
	slices.Sort(types)
	return types
}

type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

// Permanent marks an error that retrying cannot fix. The job goes straight to
// the dead-letter queue.
func Permanent(err error) error { return permanentError{err} }

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// call runs a handler and turns a panic into an error, so that one bad job
// cannot take the node down.
func call(ctx context.Context, h Handler, j job.Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
		}
	}()
	return h(ctx, j)
}
