package orbitspace

import (
	"context"
	"errors"
	"strconv"

	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

func keyed(key *string) error {
	if key == nil || *key == "" {
		return errors.New("orbitspace: a stable idempotency_key is required")
	}
	return nil
}
func versioned(version *string) error {
	if version == nil {
		return errors.New("orbitspace: expected_state_version is required")
	}
	v, e := strconv.ParseUint(*version, 10, 64)
	if e != nil || strconv.FormatUint(v, 10) != *version {
		return errors.New("orbitspace: expected_state_version must be a decimal string")
	}
	return nil
}
func getResource[T any](ctx context.Context, c *Client, prefix, id, suffix string, method string, body any) (*T, error) {
	p, e := resourcePath(prefix, id, suffix)
	if e != nil {
		return nil, e
	}
	var v T
	e = c.DoJSON(ctx, method, p, body, &v)
	if e != nil {
		return nil, e
	}
	return &v, nil
}

type TasksService struct{ c *Client }

func (s *TasksService) Create(ctx context.Context, body api.CreateTaskRequest) (*api.Task, error) {
	if e := keyed(body.IdempotencyKey); e != nil {
		return nil, e
	}
	var v api.Task
	if e := s.c.DoJSON(ctx, "POST", "/api/v1/tasks", body, &v); e != nil {
		return nil, e
	}
	return &v, nil
}
func (s *TasksService) Get(ctx context.Context, id string) (*api.Task, error) {
	return getResource[api.Task](ctx, s.c, "/api/v1/tasks/", id, "", "GET", nil)
}
func (s *TasksService) Pause(ctx context.Context, id string, body api.PauseTaskRequest) (*api.Task, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Task](ctx, s.c, "/api/v1/tasks/", id, "/pause", "POST", body)
}
func (s *TasksService) Resume(ctx context.Context, id string, body api.ResumeTaskRequest) (*api.Task, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Task](ctx, s.c, "/api/v1/tasks/", id, "/resume", "POST", body)
}
func (s *TasksService) Cancel(ctx context.Context, id string, body api.CancelTaskRequest) (*api.Task, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Task](ctx, s.c, "/api/v1/tasks/", id, "/cancel", "POST", body)
}
func (s *TasksService) Retry(ctx context.Context, id string, body api.RetryTaskRequest) (*api.Task, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Task](ctx, s.c, "/api/v1/tasks/", id, "/retry", "POST", body)
}
func (s *TasksService) InputRequests(ctx context.Context, id string) (*api.ListTaskInputRequestsResponse, error) {
	return getResource[api.ListTaskInputRequestsResponse](ctx, s.c, "/api/v1/tasks/", id, "/input-requests", "GET", nil)
}
func (s *TasksService) GetInput(ctx context.Context, id string) (*api.RunInputRequest, error) {
	return getResource[api.RunInputRequest](ctx, s.c, "/api/v1/input-requests/", id, "", "GET", nil)
}
func (s *TasksService) ReplyInput(ctx context.Context, id string, body api.ReplyTaskInputRequestRequest) (*api.RunInputRequest, error) {
	if e := keyed(body.IdempotencyKey); e != nil {
		return nil, e
	}
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.RunInputRequest](ctx, s.c, "/api/v1/input-requests/", id, ":reply", "POST", body)
}

type InvocationsService struct{ c *Client }

func (s *InvocationsService) Get(ctx context.Context, id string) (*api.Invocation, error) {
	return getResource[api.Invocation](ctx, s.c, "/api/v1/invocations/", id, "", "GET", nil)
}
func (s *InvocationsService) Create(ctx context.Context, deploymentID string, body api.CreateInvocationRequest) (*api.Invocation, error) {
	if e := keyed(body.IdempotencyKey); e != nil {
		return nil, e
	}
	return getResource[api.Invocation](ctx, s.c, "/api/v1/agent-deployments/", deploymentID, "/invocations", "POST", body)
}
func (s *InvocationsService) Cancel(ctx context.Context, id string, body api.CancelInvocationRequest) (*api.Invocation, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Invocation](ctx, s.c, "/api/v1/invocations/", id, ":cancel", "POST", body)
}
func (s *InvocationsService) Retry(ctx context.Context, id string, body api.RetryInvocationRequest) (*api.Invocation, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Invocation](ctx, s.c, "/api/v1/invocations/", id, ":retry", "POST", body)
}

type GoalsService struct{ c *Client }

func (s *GoalsService) Get(ctx context.Context, id string) (*api.Goal, error) {
	return getResource[api.Goal](ctx, s.c, "/api/v1/goals/", id, "", "GET", nil)
}
func (s *GoalsService) Create(ctx context.Context, body api.CreateGoalRequest) (*api.Goal, error) {
	var v api.Goal
	e := s.c.DoJSON(ctx, "POST", "/api/v1/goals", body, &v)
	if e != nil {
		return nil, e
	}
	return &v, nil
}
func (s *GoalsService) Start(ctx context.Context, id string, body api.StartGoalRequest) (*api.Goal, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Goal](ctx, s.c, "/api/v1/goals/", id, "/start", "POST", body)
}
func (s *GoalsService) Pause(ctx context.Context, id string, body api.PauseGoalRequest) (*api.Goal, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Goal](ctx, s.c, "/api/v1/goals/", id, "/pause", "POST", body)
}
func (s *GoalsService) Resume(ctx context.Context, id string, body api.ResumeGoalRequest) (*api.Goal, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Goal](ctx, s.c, "/api/v1/goals/", id, "/resume", "POST", body)
}
func (s *GoalsService) Cancel(ctx context.Context, id string, body api.CancelGoalRequest) (*api.Goal, error) {
	if e := versioned(body.ExpectedStateVersion); e != nil {
		return nil, e
	}
	return getResource[api.Goal](ctx, s.c, "/api/v1/goals/", id, "/cancel", "POST", body)
}
