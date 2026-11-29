package orbitspace

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

// A complete application exchange against an independent HTTP fixture, without
// model calls: create -> input -> reply -> paused -> resume -> complete -> download.
func TestTaskLifecycle(t *testing.T) {
	var phase atomic.Int32
	var reads atomic.Int32
	body := "processed document"
	var origin string
	c, server := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/tasks":
			var v api.CreateTaskRequest
			json.NewDecoder(r.Body).Decode(&v)
			if v.IdempotencyKey == nil || *v.IdempotencyKey != "job-123" {
				t.Error("durable admission key")
			}
			fmt.Fprint(w, `{"id":"t","status":"TASK_STATUS_RUNNING","state_version":"9007199254740993"}`)
		case "/api/v1/tasks/t":
			reads.Add(1)
			state := "RUNNING"
			if phase.Load() == 1 {
				state = "WAITING_INPUT"
			}
			if phase.Load() == 2 {
				state = "PAUSED"
			}
			if phase.Load() == 4 {
				state = "COMPLETED"
			}
			fmt.Fprintf(w, `{"id":"t","status":"TASK_STATUS_%s","state_version":"9007199254740993"}`, state)
		case "/api/v1/tasks/t/events":
			w.Header().Set("Content-Type", "text/event-stream")
			if phase.Load() == 0 {
				phase.Store(1)
				fmt.Fprint(w, "id: 9007199254740993\nevent: task.updated\ndata: {}\n\n")
			} else {
				if r.Header.Get("Last-Event-ID") != "9007199254740993" {
					t.Error("recovery cursor")
				}
				phase.Store(4)
				fmt.Fprint(w, "id: 9007199254740994\nevent: task.updated\ndata: {}\n\n")
			}
		case "/api/v1/tasks/t/input-requests":
			fmt.Fprint(w, `{"requests":[{"id":"input-1","state_version":"7","status":"RUN_INPUT_REQUEST_STATUS_PENDING"}]}`)
		case "/api/v1/input-requests/input-1:reply":
			var v api.ReplyTaskInputRequestRequest
			json.NewDecoder(r.Body).Decode(&v)
			if v.ExpectedStateVersion == nil || *v.ExpectedStateVersion != "7" || v.IdempotencyKey == nil || v.Response == nil {
				t.Error("input concurrency or payload")
			}
			phase.Store(2)
			fmt.Fprint(w, `{"id":"input-1","state_version":"8"}`)
		case "/api/v1/tasks/t/resume":
			var v api.ResumeTaskRequest
			json.NewDecoder(r.Body).Decode(&v)
			if v.ExpectedStateVersion == nil || *v.ExpectedStateVersion != "9007199254740993" {
				t.Error("resume concurrency")
			}
			phase.Store(3)
			fmt.Fprint(w, `{"id":"t","status":"TASK_STATUS_RUNNING"}`)
		case "/api/v1/artifacts/result/download":
			json.NewEncoder(w).Encode(receipt(origin+"/api/v1/artifact-downloads/result", body))
		case "/api/v1/artifact-downloads/result":
			if r.Header.Get("Authorization") != "" {
				t.Error("download carried API key")
			}
			fmt.Fprint(w, body)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}, nil)
	origin = server.URL
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	task, e := c.Tasks.Create(ctx, api.CreateTaskRequest{Input: Ptr("process document"), IdempotencyKey: Ptr("job-123")})
	if e != nil {
		t.Fatal(e)
	}
	opts := ObserveOptions{MinimumSnapshotInterval: time.Millisecond}
	waiting, e := c.Tasks.Wait(ctx, *task.ID, opts)
	if e != nil || waiting.State != StateWaitingInput || waiting.Cursor != "9007199254740993" {
		t.Fatalf("waiting %#v %v", waiting, e)
	}
	inputs, e := c.Tasks.InputRequests(ctx, "t")
	if e != nil || inputs == nil || inputs.Requests == nil || len(*inputs.Requests) != 1 {
		t.Fatal(e)
	}
	input := (*inputs.Requests)[0]
	_, e = c.Tasks.ReplyInput(ctx, *input.ID, api.ReplyTaskInputRequestRequest{ExpectedStateVersion: input.StateVersion, IdempotencyKey: Ptr("reply-123"), Response: Ptr[api.GoogleProtobufValue](map[string]any{"answer": "confirmed"})})
	if e != nil {
		t.Fatal(e)
	}
	paused, e := c.Tasks.Wait(ctx, "t", opts)
	if e != nil || paused.State != StatePaused {
		t.Fatalf("paused %v", e)
	}
	_, e = c.Tasks.Resume(ctx, "t", api.ResumeTaskRequest{ExpectedStateVersion: paused.Resource.StateVersion})
	if e != nil {
		t.Fatal(e)
	}
	opts.After = waiting.Cursor
	completed, e := c.Tasks.Wait(ctx, "t", opts)
	if e != nil || completed.State != StateCompleted || completed.Cursor != "9007199254740994" {
		t.Fatalf("completed %#v %v", completed, e)
	}
	result, e := c.Artifacts.DownloadFile(ctx, "result", t.TempDir()+"/document.txt", DownloadOptions{MaxBytes: 100})
	if e != nil || result.SizeBytes != int64(len(body)) {
		t.Fatal(e)
	}
	if reads.Load() != 5 {
		t.Fatalf("unexpected snapshot reads/polling %d", reads.Load())
	}
}
func TestObservationIdleDoesNotPollOrCancelRemote(t *testing.T) {
	var reads atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/events") {
			w.Header().Set("Content-Type", "text/event-stream")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		if r.Method != "GET" {
			t.Error("observer cancelled remote task")
		}
		reads.Add(1)
		fmt.Fprint(w, `{"status":"TASK_STATUS_RUNNING"}`)
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, e := c.Tasks.Wait(ctx, "t", ObserveOptions{})
	if e == nil || reads.Load() != 1 {
		t.Fatalf("idle polling %v, reads %d", e, reads.Load())
	}
}
