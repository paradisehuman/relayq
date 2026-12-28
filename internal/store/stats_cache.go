package store

import (
	"context"
	"sync"
	"time"
)

// StatsCache serves recent Stats. Counting is a full scan on some backends, so
// dashboards and metric scrapes should not each trigger one.
type StatsCache struct {
	store Store
	ttl   time.Duration

	mu    sync.Mutex // held while refreshing, so concurrent callers share one query
	stats Stats
	taken time.Time
}

// NewStatsCache returns a cache whose results are at most ttl old.
func NewStatsCache(s Store, ttl time.Duration) *StatsCache {
	return &StatsCache{store: s, ttl: ttl}
}

// Stats returns cached or fresh counts.
func (c *StatsCache) Stats(ctx context.Context) (Stats, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.taken.IsZero() && time.Since(c.taken) < c.ttl {
		return c.stats, nil
	}
	st, err := c.store.Stats(ctx)
	if err != nil {
		return Stats{}, err
	}
	c.stats, c.taken = st, time.Now()
	return st, nil
}
