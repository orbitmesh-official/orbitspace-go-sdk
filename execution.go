package orbitspace

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

type ExecutionState string

const (
	StateQueued          ExecutionState = "queued"
	StateRunning         ExecutionState = "running"
	StateWaitingInput    ExecutionState = "waiting_input"
	StateWaitingApproval ExecutionState = "waiting_approval"
	StatePaused          ExecutionState = "paused"
	StateCompleted       ExecutionState = "completed"
	StateFailed          ExecutionState = "failed"
	StateCancelled       ExecutionState = "cancelled"
	StateUnknown         ExecutionState = "unknown"
)

func NormalizeState(status string) ExecutionState {
	for _, p := range []string{"TASK_STATUS_", "INVOCATION_STATUS_", "GOAL_STATUS_"} {
		status = strings.TrimPrefix(status, p)
	}
	switch strings.ToLower(status) {
	case "draft", "admitted", "queued":
		return StateQueued
	case "active", "planning", "provisioning", "running":
		return StateRunning
	case "achieved", "completed":
		return StateCompleted
	case "waiting_input":
		return StateWaitingInput
	case "waiting_approval":
		return StateWaitingApproval
	case "paused":
		return StatePaused
	case "failed":
		return StateFailed
	case "cancelled":
		return StateCancelled
	}
	return StateUnknown
}
func (s ExecutionState) NeedsAttention() bool {
	switch s {
	case StateWaitingInput, StateWaitingApproval, StatePaused, StateCompleted, StateFailed, StateCancelled:
		return true
	}
	return false
}

type ObserveOptions struct {
	WatchOptions
	MinimumSnapshotInterval time.Duration /* Default 500ms; no idle polling. */
}
type Observation[T any] struct {
	Resource *T
	State    ExecutionState
	Cursor   string
	Event    *Event
}

var errObservationDone = errors.New("orbitspace: observation complete")

func observe[T any](ctx context.Context, c *Client, path string, load func(context.Context) (*T, error), status func(*T) string, opts ObserveOptions, handle func(Observation[T]) error) error {
	if ctx.Done() == nil || handle == nil || opts.MinimumSnapshotInterval < 0 {
		return errors.New("orbitspace: observation requires a cancellable context and handler")
	}
	if !validCursor(opts.After) {
		return errors.New("orbitspace: invalid observation cursor")
	}
	interval := opts.MinimumSnapshotInterval
	if interval == 0 {
		interval = 500 * time.Millisecond
	}
	resource, err := load(ctx)
	if err != nil {
		return err
	}
	state := NormalizeState(status(resource))
	lastRead := time.Now()
	if err = handle(Observation[T]{Resource: resource, State: state, Cursor: opts.After}); err != nil {
		return err
	}
	if state.NeedsAttention() {
		return nil
	}
	err = c.Watch(ctx, path, opts.WatchOptions, func(event Event) error {
		if e := pause(ctx, max(0, interval-time.Since(lastRead))); e != nil {
			return e
		}
		v, e := load(ctx)
		if e != nil {
			return e
		}
		lastRead = time.Now()
		s := NormalizeState(status(v))
		if e = handle(Observation[T]{Resource: v, State: s, Cursor: event.ID, Event: &event}); e != nil {
			return e
		}
		if s.NeedsAttention() {
			return errObservationDone
		}
		return nil
	})
	if errors.Is(err, errObservationDone) {
		return nil
	}
	return err
}
func (s *TasksService) Observe(ctx context.Context, id string, opts ObserveOptions, handle func(Observation[api.Task]) error) error {
	path, e := resourcePath("/api/v1/tasks/", id, "/events")
	if e != nil {
		return e
	}
	return observe(ctx, s.c, path, func(ctx context.Context) (*api.Task, error) { return s.Get(ctx, id) }, func(v *api.Task) string {
		if v.Status == nil {
			return ""
		}
		return string(*v.Status)
	}, opts, handle)
}
func (s *TasksService) Wait(ctx context.Context, id string, opts ObserveOptions) (Observation[api.Task], error) {
	var result Observation[api.Task]
	e := s.Observe(ctx, id, opts, func(v Observation[api.Task]) error { result = v; return nil })
	return result, e
}
func (s *InvocationsService) Observe(ctx context.Context, id string, opts ObserveOptions, handle func(Observation[api.Invocation]) error) error {
	path, e := resourcePath("/api/v1/invocations/", id, "/events")
	if e != nil {
		return e
	}
	return observe(ctx, s.c, path, func(ctx context.Context) (*api.Invocation, error) { return s.Get(ctx, id) }, func(v *api.Invocation) string {
		if v.Status == nil {
			return ""
		}
		return string(*v.Status)
	}, opts, handle)
}
func (s *InvocationsService) Wait(ctx context.Context, id string, opts ObserveOptions) (Observation[api.Invocation], error) {
	var result Observation[api.Invocation]
	e := s.Observe(ctx, id, opts, func(v Observation[api.Invocation]) error { result = v; return nil })
	return result, e
}
func (s *GoalsService) Observe(ctx context.Context, id string, opts ObserveOptions, handle func(Observation[api.Goal]) error) error {
	path, e := resourcePath("/api/v1/goals/", id, "/events")
	if e != nil {
		return e
	}
	return observe(ctx, s.c, path, func(ctx context.Context) (*api.Goal, error) { return s.Get(ctx, id) }, func(v *api.Goal) string {
		if v.Status == nil {
			return ""
		}
		return string(*v.Status)
	}, opts, handle)
}
func (s *GoalsService) Wait(ctx context.Context, id string, opts ObserveOptions) (Observation[api.Goal], error) {
	var result Observation[api.Goal]
	e := s.Observe(ctx, id, opts, func(v Observation[api.Goal]) error { result = v; return nil })
	return result, e
}
