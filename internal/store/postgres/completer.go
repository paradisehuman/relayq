package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/paradisehuman/relayq/internal/store"
)

const (
	completeBatch   = 500
	completeTimeout = 5 * time.Second
)

var errClosed = errors.New("store is closed")

// completer records successes in groups. While one write is in flight, further
// completions gather and go out together in the next. Batches therefore grow
// with load, and a lone completion never waits for company.
//
// Each caller still blocks until its own result is committed.
type completer struct {
	write    func(context.Context, []store.Ref) (map[store.Ref]bool, error)
	requests chan completion
	stop     context.CancelFunc
	stopped  chan struct{}
}

type completion struct {
	ref   store.Ref
	reply chan error // buffered, so a caller that gave up blocks nobody
}

// newCompleter starts a completer. write must return the refs that still held
// their jobs.
func newCompleter(write func(context.Context, []store.Ref) (map[store.Ref]bool, error)) *completer {
	ctx, cancel := context.WithCancel(context.Background())
	c := &completer{
		write:    write,
		requests: make(chan completion, completeBatch),
		stop:     cancel,
		stopped:  make(chan struct{}),
	}
	go c.run(ctx)
	return c
}

func (c *completer) complete(ctx context.Context, ref store.Ref) error {
	req := completion{ref: ref, reply: make(chan error, 1)}
	select {
	case c.requests <- req:
	case <-c.stopped:
		return errClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.reply:
		return err
	case <-c.stopped:
		return errClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *completer) close() {
	c.stop()
	<-c.stopped
}

func (c *completer) run(ctx context.Context) {
	defer close(c.stopped)
	for {
		var batch []completion
		select {
		case req := <-c.requests:
			batch = append(batch, req)
		case <-ctx.Done():
			return
		}
	gather:
		for len(batch) < completeBatch {
			select {
			case req := <-c.requests:
				batch = append(batch, req)
			default:
				break gather
			}
		}
		c.flush(batch)
	}
}

func (c *completer) flush(batch []completion) {
	refs := make([]store.Ref, len(batch))
	for i, req := range batch {
		refs[i] = req.ref
	}
	// Not tied to close, which should let a write in flight finish.
	ctx, cancel := context.WithTimeout(context.Background(), completeTimeout)
	defer cancel()
	done, err := c.write(ctx, refs)
	for _, req := range batch {
		switch {
		case err != nil:
			req.reply <- err
		case !done[req.ref]:
			req.reply <- store.ErrLeaseLost
		default:
			req.reply <- nil
		}
	}
}
