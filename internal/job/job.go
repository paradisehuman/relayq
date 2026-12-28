// Package job defines the unit of work and its lifecycle.
//
//	pending ──claim──▶ running ──ok──▶ succeeded
//	   ▲                 │  │
//	   └──retry/release──┘  └──attempts exhausted──▶ dead ──requeue──▶ pending
package job

import (
	"encoding/json"
	"time"
)

// State is a job's position in its lifecycle.
type State string

const (
	Pending   State = "pending" // ready, or scheduled if RunAt is in the future
	Running   State = "running"
	Succeeded State = "succeeded"
	Dead      State = "dead" // the dead-letter queue
)

// Valid reports whether s is a known state.
func (s State) Valid() bool {
	switch s {
	case Pending, Running, Succeeded, Dead:
		return true
	}
	return false
}

// Job is one unit of work as recorded by a store.
type Job struct {
	ID          int64
	Type        string
	Payload     json.RawMessage
	State       State
	Attempt     int // attempts started so far
	MaxAttempts int
	Timeout     time.Duration // per attempt
	// Fence increases every time the job is claimed. A worker must present the
	// fence it was given to change the job, so a worker that lost its lease
	// cannot overwrite the result of the one that took over.
	Fence          int64
	RunAt          time.Time
	Worker         string // node that last claimed the job
	LastError      string
	IdempotencyKey string
	CreatedAt      time.Time
	StartedAt      time.Time // zero until first claimed
	FinishedAt     time.Time // zero until succeeded or dead
}

// Spec describes a job to enqueue.
type Spec struct {
	Type        string
	Payload     json.RawMessage
	MaxAttempts int
	Timeout     time.Duration
	// RunAt schedules the job for an absolute time. When it is zero the job runs
	// Delay after the store's clock, which avoids depending on the caller's.
	RunAt          time.Time
	Delay          time.Duration
	IdempotencyKey string
}
