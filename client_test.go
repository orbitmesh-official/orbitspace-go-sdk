package orbitspace

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

func newTestClient(t *testing.T, handler http.HandlerFunc, change func(*Options)) (*Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	opts := Options{BaseURL: server.URL, Token: "test-bearer", TenantID: "tenant-test"}
	if change != nil {
		change(&opts)
	}
	c, e := New(opts)
	if e != nil {
		t.Fatal(e)
	}
	return c, server
}
func TestReadRetryAndWritesNeverReplay(t *testing.T) {
	var reads, writes atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-bearer" || r.Header.Get("X-OrbitSpace-Tenant") != "tenant-test" {
			t.Error("missing auth")
		}
		if r.Method == "POST" {
			writes.Add(1)
			w.Header().Set("X-Request-ID", "req-test")
			w.WriteHeader(503)
			fmt.Fprint(w, `{"code":"unavailable","message":"uncertain admission"}`)
			return
		}
		if reads.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, `{"id":"t","state_version":"9007199254740993","status":"TASK_STATUS_FUTURE"}`)
	}, func(o *Options) { o.Retries = 2; o.MaxRetryDelay = time.Millisecond })
	task, e := c.Tasks.Get(context.Background(), "t")
	if e != nil || task.StateVersion == nil || *task.StateVersion != "9007199254740993" || string(*task.Status) != "TASK_STATUS_FUTURE" {
		t.Fatalf("wire precision/enum: %#v %v", task, e)
	}
	_, e = c.Tasks.Create(context.Background(), api.CreateTaskRequest{IdempotencyKey: Ptr("durable-key")})
	var ae *APIError
	if !errors.As(e, &ae) || ae.Status != 503 || ae.RequestID != "req-test" || ae.Code != "unavailable" || writes.Load() != 1 || reads.Load() != 2 {
		t.Fatalf("write/error: %v", e)
	}
}
func TestRetryAfterNotShortened(t *testing.T) {
	var n atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(429)
	}, func(o *Options) { o.Retries = 2; o.MaxRetryDelay = time.Millisecond })
	_, e := c.Tasks.Get(context.Background(), "t")
	if e == nil || n.Load() != 1 {
		t.Fatalf("retried before Retry-After: %v", e)
	}
}
func TestOriginPathAndRedirectIsolation(t *testing.T) {
	var leaked atomic.Int32
	external := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked.Add(1) }))
	defer external.Close()
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, external.URL, 302) }, nil)
	for _, path := range []string{"//outside.invalid", "/%2e%2e/secret", "/x/%2f../secret", "/x\\secret"} {
		if e := c.DoJSON(context.Background(), "GET", path, nil, nil); e == nil {
			t.Errorf("accepted %s", path)
		}
	}
	req, _ := http.NewRequest("GET", external.URL, nil)
	if _, e := c.API.ClientInterface.(*api.Client).Client.Do(req); e == nil {
		t.Error("generated transport accepted external origin")
	}
	_, e := c.Tasks.Get(context.Background(), "t")
	var ae *APIError
	if !errors.As(e, &ae) || ae.Status != 302 || leaked.Load() != 0 {
		t.Fatalf("redirect leak %v", e)
	}
}
func TestGeneratedClientUsesTransport(t *testing.T) {
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/tasks/task" || r.Header.Get("Authorization") != "Bearer test-bearer" {
			t.Error("generated client bypass")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"task"}`)
	}, nil)
	r, e := c.API.TaskServiceGetTaskWithResponse(context.Background(), "task")
	if e != nil || r.JSON200 == nil || *r.JSON200.ID != "task" {
		t.Fatalf("generated: %#v %v", r, e)
	}
}
func TestDeadlineAndLocalWriteValidation(t *testing.T) {
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, func(o *Options) { o.Timeout = 15 * time.Millisecond })
	_, e := c.Tasks.Get(context.Background(), "t")
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("deadline %v", e)
	}
	if _, e = c.Tasks.Create(context.Background(), api.CreateTaskRequest{}); e == nil {
		t.Error("missing idempotency accepted")
	}
	if _, e = c.Tasks.Resume(context.Background(), "t", api.ResumeTaskRequest{ExpectedStateVersion: Ptr("1e3")}); e == nil {
		t.Error("nondecimal version")
	}
}
func TestOAuthSingleFlightAndWaiterCancellation(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte("id%3A+space:secret%2B%26"))
		if r.Header.Get("Authorization") != want {
			t.Errorf("OAuth Basic form encoding: %s", r.Header.Get("Authorization"))
		}
		r.ParseForm()
		if r.Form.Get("resource") != "https://api.orbitspace.dev" || r.Form.Get("scope") != "tasks:read" {
			t.Error("OAuth form")
		}
		close(started)
		<-release
		fmt.Fprint(w, `{"access_token":"issued-token","token_type":"Bearer","expires_in":3600}`)
	}))
	defer server.Close()
	p, e := NewClientCredentials(ClientCredentialsOptions{TokenURL: server.URL, ClientID: "id: space", ClientSecret: "secret+&", Scope: "tasks:read", Resource: "https://api.orbitspace.dev"})
	if e != nil {
		t.Fatal(e)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, e := p.Token(cancelled); done <- e }()
	<-started
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			token, e := p.Token(context.Background())
			if e != nil || token != "issued-token" {
				t.Errorf("token %q %v", token, e)
			}
		}()
	}
	cancel()
	if !errors.Is(<-done, context.Canceled) {
		t.Error("cancelled waiter")
	}
	close(release)
	wg.Wait()
	_, _ = p.Token(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("OAuth calls %d", calls.Load())
	}
}
func TestOAuthMissingExpiryAndFailureRedaction(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/error" {
			w.WriteHeader(401)
			fmt.Fprint(w, `{"error":"secret-should-not-appear","error_description":"secret-should-not-appear"}`)
			return
		}
		fmt.Fprint(w, `{"access_token":"issued-token","token_type":"Bearer"}`)
	}))
	defer server.Close()
	p, _ := NewClientCredentials(ClientCredentialsOptions{TokenURL: server.URL, ClientID: "id", ClientSecret: "secret"})
	_, _ = p.Token(context.Background())
	_, _ = p.Token(context.Background())
	if calls.Load() != 2 {
		t.Error("unbounded cache without expiry")
	}
	p, _ = NewClientCredentials(ClientCredentialsOptions{TokenURL: server.URL + "/error", ClientID: "id", ClientSecret: "secret"})
	_, e := p.Token(context.Background())
	var oe *OAuthError
	if !errors.As(e, &oe) || oe.Code != "oauth_error" || strings.Contains(e.Error(), "should-not-appear") {
		t.Fatalf("OAuth error leak: %v", e)
	}
}
func TestOAuthInvalidationCannotRestoreStaleToken(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			close(started)
			<-release
		}
		fmt.Fprintf(w, `{"access_token":"token-%d","token_type":"Bearer","expires_in":"3600"}`, n)
	}))
	defer server.Close()
	p, _ := NewClientCredentials(ClientCredentialsOptions{TokenURL: server.URL, ClientID: "id", ClientSecret: "secret"})
	done := make(chan struct{})
	go func() { defer close(done); _, _ = p.Token(context.Background()) }()
	<-started
	p.Invalidate()
	token, e := p.Token(context.Background())
	if e != nil || token != "token-2" {
		t.Fatal(e)
	}
	close(release)
	<-done
	token, _ = p.Token(context.Background())
	if token != "token-2" || calls.Load() != 2 {
		t.Fatal("stale token overwrote invalidation")
	}
}
func TestOAuthRejectsUnsafeEndpoints(t *testing.T) {
	for _, u := range []string{"http://example.com/token", "https://user:pass@example.com/token", "https://example.com/token#x"} {
		if _, e := NewClientCredentials(ClientCredentialsOptions{TokenURL: u, ClientID: "i", ClientSecret: "s"}); e == nil {
			t.Error("unsafe endpoint accepted")
		}
	}
}
func TestAPIErrorBodyBound(t *testing.T) {
	resp := &http.Response{StatusCode: 500, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 10000)))}
	if apiError(resp, 16) == nil {
		t.Fatal("missing API error")
	}
	var v api.Task
	if json.Unmarshal([]byte(`{"state_version":"18446744073709551615"}`), &v) != nil || *v.StateVersion != "18446744073709551615" {
		t.Fatal("string integer precision")
	}
}
