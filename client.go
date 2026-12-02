// Package orbitspace provides the public OrbitSpace REST and SSE client.
// All calls accept a context. Cancelling observation never cancels a remote task.
package orbitspace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/orbitmesh-official/orbitspace-go-sdk/api"
)

const Version = "0.3.0"

// Ptr returns a pointer for optional fields in the generated wire models.
func Ptr[T any](v T) *T { return &v }

type TokenProvider interface {
	Token(context.Context) (string, error)
}
type TokenProviderFunc func(context.Context) (string, error)

func (f TokenProviderFunc) Token(ctx context.Context) (string, error) { return f(ctx) }

// Options never enables automatic retries of writes, including idempotent writes.
type Options struct {
	BaseURL       string
	Token         string
	TokenProvider TokenProvider
	TenantID      string
	HTTPClient    *http.Client
	Headers       http.Header
	Timeout       time.Duration // Defaults to 30s for REST; SSE uses its context lifetime.
	MaxErrorBytes int64         // Defaults to 64 KiB.
	Retries       int           // GET/HEAD only, 0..5; default 0.
	MaxRetryDelay time.Duration // Defaults to 10s; a longer Retry-After is not shortened.
}

type Client struct {
	// API exposes all admitted typed operations. It shares the authenticated transport.
	API         *api.ClientWithResponses
	Tasks       *TasksService
	Invocations *InvocationsService
	Goals       *GoalsService
	Artifacts   *ArtifactsService
	base        *url.URL
	http        *http.Client
	opts        Options
}

type APIError struct {
	Status                   int
	Code, Message, RequestID string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("orbitspace: HTTP %d (%s), request %s", e.Status, e.Code, e.RequestID)
}

func New(opts Options) (*Client, error) {
	if opts.BaseURL == "" {
		opts.BaseURL = "https://api.orbitspace.dev"
	}
	base, err := url.Parse(strings.TrimRight(opts.BaseURL, "/"))
	if err != nil || base == nil || base.Host == "" || (base.Scheme != "https" && base.Scheme != "http") || base.User != nil || base.RawQuery != "" || base.Fragment != "" || unsafePath(base.EscapedPath()) {
		return nil, errors.New("orbitspace: invalid API base URL")
	}
	if opts.Token != "" && opts.TokenProvider != nil {
		return nil, errors.New("orbitspace: choose Token or TokenProvider")
	}
	if opts.Timeout == 0 {
		opts.Timeout = 30 * time.Second
	}
	if opts.MaxErrorBytes == 0 {
		opts.MaxErrorBytes = 64 << 10
	}
	if opts.MaxRetryDelay == 0 {
		opts.MaxRetryDelay = 10 * time.Second
	}
	if opts.Timeout < 0 || opts.MaxErrorBytes < 1 || opts.MaxErrorBytes > 4<<20 || opts.Retries < 0 || opts.Retries > 5 || opts.MaxRetryDelay < 0 {
		return nil, errors.New("orbitspace: invalid transport limits")
	}
	opts.Headers = opts.Headers.Clone()
	if opts.Headers.Get("Authorization") != "" {
		return nil, errors.New("orbitspace: use Token or TokenProvider for authentication")
	}
	if tenant := opts.Headers.Get("X-OrbitSpace-Tenant"); tenant != "" && opts.TenantID != "" && tenant != opts.TenantID {
		return nil, errors.New("orbitspace: conflicting tenant headers")
	}
	hc := &http.Client{}
	if opts.HTTPClient != nil {
		*hc = *opts.HTTPClient
	}
	hc.Timeout = 0
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c := &Client{base: base, http: hc, opts: opts}
	c.API, err = api.NewClientWithResponses(base.String(), api.WithHTTPClient(authenticatedClient{c}))
	if err != nil {
		return nil, err
	}
	c.Tasks = &TasksService{c}
	c.Invocations = &InvocationsService{c}
	c.Goals = &GoalsService{c}
	c.Artifacts = &ArtifactsService{c}
	return c, nil
}

type authenticatedClient struct{ c *Client }

func (a authenticatedClient) Do(req *http.Request) (*http.Response, error) { return a.c.do(req) }

func unsafePath(path string) bool {
	if strings.ContainsAny(path, "\\\x00\r\n") {
		return true
	}
	for _, part := range strings.Split(path, "/") {
		s, err := url.PathUnescape(part)
		if err != nil || s == "." || s == ".." || strings.ContainsAny(s, "/\\\x00\r\n") {
			return true
		}
	}
	return false
}
func (c *Client) request(ctx context.Context, method, path string, body any) (*http.Request, error) {
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") {
		return nil, errors.New("orbitspace: an API-relative path is required")
	}
	relative, err := url.Parse(path)
	if err != nil || relative.IsAbs() || relative.Host != "" || relative.Fragment != "" || unsafePath(relative.EscapedPath()) {
		return nil, errors.New("orbitspace: invalid API path")
	}
	var data io.Reader
	if body != nil {
		b, e := json.Marshal(body)
		if e != nil {
			return nil, e
		}
		data = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base.String()+path, data)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

type boundedBody struct {
	io.Reader
	io.Closer
}

type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error { err := b.ReadCloser.Close(); b.cancel(); return err }
func (c *Client) do(original *http.Request) (*http.Response, error) {
	u := original.URL
	prefix := strings.TrimRight(c.base.Path, "/")
	if u.Scheme != c.base.Scheme || !strings.EqualFold(u.Host, c.base.Host) || u.User != nil || u.Fragment != "" || unsafePath(u.EscapedPath()) || (prefix != "" && u.Path != prefix && !strings.HasPrefix(u.Path, prefix+"/")) {
		return nil, errors.New("orbitspace: authenticated request escaped API origin or base path")
	}
	ctx := original.Context()
	cancel := func() {}
	if original.Header.Get("Accept") != "text/event-stream" {
		ctx, cancel = context.WithTimeout(ctx, c.opts.Timeout)
	}
	req := original.Clone(ctx)
	for k, vs := range c.opts.Headers {
		if req.Header.Get(k) == "" {
			req.Header[k] = append([]string(nil), vs...)
		}
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json")
	}
	req.Header.Set("User-Agent", "orbitspace-go-sdk/"+Version)
	if c.opts.TenantID != "" {
		req.Header.Set("X-OrbitSpace-Tenant", c.opts.TenantID)
	}
	token := c.opts.Token
	if c.opts.TokenProvider != nil {
		var err error
		token, err = c.opts.TokenProvider.Token(ctx)
		if err != nil {
			cancel()
			return nil, err
		}
	}
	if token != "" {
		if strings.ContainsAny(token, "\r\n\x00") {
			cancel()
			return nil, errors.New("orbitspace: invalid bearer token")
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for attempt := 0; ; attempt++ {
		response, err := c.http.Do(req)
		retry := attempt < c.opts.Retries && (req.Method == "GET" || req.Method == "HEAD") && (err != nil || transient(response.StatusCode)) && ctx.Err() == nil
		delay := time.Duration(rand.Int64N(int64(min(c.opts.MaxRetryDelay, 250*time.Millisecond<<attempt)) + 1))
		if retry && response != nil {
			if d, ok := retryAfter(response.Header.Get("Retry-After")); ok {
				if d > c.opts.MaxRetryDelay {
					retry = false
				} else {
					delay = max(delay, d)
				}
			}
		}
		if !retry {
			if err != nil {
				cancel()
				return nil, err
			}
			if response.StatusCode < 200 || response.StatusCode >= 300 {
				response.Body = &boundedBody{Reader: io.LimitReader(response.Body, c.opts.MaxErrorBytes), Closer: response.Body}
			}
			response.Body = &cancelBody{response.Body, cancel}
			return response, nil
		}
		if response != nil {
			response.Body.Close()
		}
		if err := pause(ctx, delay); err != nil {
			cancel()
			return nil, err
		}
	}
}
func transient(status int) bool {
	switch status {
	case 408, 429, 500, 502, 503, 504:
		return true
	}
	return false
}
func retryAfter(v string) (time.Duration, bool) {
	if n, e := strconv.ParseInt(v, 10, 32); e == nil && n >= 0 {
		return time.Duration(n) * time.Second, true
	}
	if t, e := http.ParseTime(v); e == nil {
		return max(0, time.Until(t)), true
	}
	return 0, false
}
func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
func apiError(response *http.Response, limit int64) error {
	data, _ := io.ReadAll(io.LimitReader(response.Body, limit))
	var p struct {
		Code    json.RawMessage `json:"code"`
		Reason  string          `json:"reason"`
		Message string          `json:"message"`
		Detail  string          `json:"detail"`
		Error   *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(data, &p)
	code := p.Reason
	if code == "" {
		_ = json.Unmarshal(p.Code, &code)
	}
	if code == "" && p.Error != nil {
		code = p.Error.Code
	}
	message := p.Message
	if message == "" {
		message = p.Detail
	}
	if message == "" && p.Error != nil {
		message = p.Error.Message
	}
	requestID := response.Header.Get("X-Request-ID")
	if requestID == "" {
		requestID = response.Header.Get("X-OrbitSpace-Request-ID")
	}
	return &APIError{Status: response.StatusCode, Code: code, Message: message, RequestID: requestID}
}

// DoJSON calls a public API-relative path through the same guarded transport.
// Prefer API's generated typed methods or the resource helpers below.
func (c *Client) DoJSON(ctx context.Context, method, path string, body, out any) error {
	req, err := c.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	resp, err := c.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return apiError(resp, c.opts.MaxErrorBytes)
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
