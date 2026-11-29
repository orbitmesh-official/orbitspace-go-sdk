package orbitspace

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type ClientCredentialsOptions struct {
	TokenURL, ClientID, ClientSecret, Scope, Resource string
	AuthMethod                                        string // client_secret_basic (default), client_secret_post, private_key_jwt.
	ClientAssertion                                   func(context.Context) (string, error)
	HTTPClient                                        *http.Client
	Timeout                                           time.Duration
}
type OAuthError struct {
	Status          int
	Code, RequestID string
}

func (e *OAuthError) Error() string {
	return fmt.Sprintf("orbitspace: OAuth issuance failed, HTTP %d (%s), request %s", e.Status, e.Code, e.RequestID)
}

type tokenFlight struct {
	done       chan struct{}
	token      string
	err        error
	generation uint64
}
type ClientCredentials struct {
	opts       ClientCredentialsOptions
	http       *http.Client
	mu         sync.Mutex
	token      string
	validUntil time.Time
	generation uint64
	flight     *tokenFlight
}

func secureEndpoint(raw string) (*url.URL, error) {
	u, e := url.Parse(raw)
	if e != nil || u == nil || u.Host == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("orbitspace: invalid credential endpoint")
	}
	ip := net.ParseIP(u.Hostname())
	loopback := strings.EqualFold(u.Hostname(), "localhost") || (ip != nil && ip.IsLoopback())
	if u.Scheme != "https" && !(u.Scheme == "http" && loopback) {
		return nil, errors.New("orbitspace: HTTPS required for credentials")
	}
	return u, nil
}
func NewClientCredentials(opts ClientCredentialsOptions) (*ClientCredentials, error) {
	if _, err := secureEndpoint(opts.TokenURL); err != nil {
		return nil, err
	}
	if opts.ClientID == "" {
		return nil, errors.New("orbitspace: client ID required")
	}
	if opts.AuthMethod == "" {
		opts.AuthMethod = "client_secret_basic"
	}
	switch opts.AuthMethod {
	case "client_secret_basic", "client_secret_post":
		if opts.ClientSecret == "" {
			return nil, errors.New("orbitspace: client secret required")
		}
	case "private_key_jwt":
		if opts.ClientAssertion == nil {
			return nil, errors.New("orbitspace: assertion provider required")
		}
	default:
		return nil, errors.New("orbitspace: unsupported OAuth authentication method")
	}
	for _, r := range opts.Scope {
		if r != ' ' && (r < 0x21 || r > 0x7e || r == '"' || r == '\\') {
			return nil, errors.New("orbitspace: invalid OAuth scope")
		}
	}
	if opts.Resource != "" {
		u, e := url.Parse(opts.Resource)
		if e != nil || !u.IsAbs() || u.Fragment != "" || u.User != nil {
			return nil, errors.New("orbitspace: invalid OAuth resource")
		}
	}
	if opts.Timeout == 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.Timeout < 0 {
		return nil, errors.New("orbitspace: invalid OAuth timeout")
	}
	hc := &http.Client{}
	if opts.HTTPClient != nil {
		*hc = *opts.HTTPClient
	}
	hc.Timeout = 0
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &ClientCredentials{opts: opts, http: hc}, nil
}

// Invalidate clears cached credentials. In-flight issuance cannot repopulate the cache.
func (p *ClientCredentials) Invalidate() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.generation++
	p.token = ""
	p.validUntil = time.Time{}
	p.flight = nil
}
func (p *ClientCredentials) Token(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	p.mu.Lock()
	if p.token != "" && time.Now().Before(p.validUntil) {
		token := p.token
		p.mu.Unlock()
		return token, nil
	}
	f := p.flight
	if f == nil {
		f = &tokenFlight{done: make(chan struct{}), generation: p.generation}
		p.flight = f
		go p.issue(f)
	}
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-f.done:
		return f.token, f.err
	}
}
func (p *ClientCredentials) issue(f *tokenFlight) {
	// A cancelled caller must not cancel another caller's shared issuance.
	ctx, cancel := context.WithTimeout(context.Background(), p.opts.Timeout)
	defer cancel()
	token, ttl, err := p.fetch(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	f.token, f.err = token, err
	if p.generation == f.generation && p.flight == f {
		p.flight = nil
		if err == nil && ttl > 0 {
			p.token = token
			p.validUntil = time.Now().Add(ttl - min(30*time.Second, ttl/10))
		}
	}
	close(f.done)
}
func (p *ClientCredentials) fetch(ctx context.Context) (string, time.Duration, error) {
	form := url.Values{"grant_type": {"client_credentials"}}
	if p.opts.Scope != "" {
		form.Set("scope", p.opts.Scope)
	}
	if p.opts.Resource != "" {
		form.Set("resource", p.opts.Resource)
	}
	switch p.opts.AuthMethod {
	case "client_secret_post":
		form.Set("client_id", p.opts.ClientID)
		form.Set("client_secret", p.opts.ClientSecret)
	case "private_key_jwt":
		a, e := p.opts.ClientAssertion(ctx)
		if e != nil {
			return "", 0, errors.New("orbitspace: OAuth assertion generation failed")
		}
		form.Set("client_id", p.opts.ClientID)
		form.Set("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
		form.Set("client_assertion", a)
	}
	req, e := http.NewRequestWithContext(ctx, "POST", p.opts.TokenURL, strings.NewReader(form.Encode()))
	if e != nil {
		return "", 0, e
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	if p.opts.AuthMethod == "client_secret_basic" {
		req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(url.QueryEscape(p.opts.ClientID)+":"+url.QueryEscape(p.opts.ClientSecret))))
	}
	resp, e := p.http.Do(req)
	if e != nil {
		return "", 0, errors.New("orbitspace: OAuth transport failed")
	}
	defer resp.Body.Close()
	data, e := io.ReadAll(io.LimitReader(resp.Body, (64<<10)+1))
	if e != nil || len(data) > 64<<10 {
		return "", 0, errors.New("orbitspace: invalid OAuth response")
	}
	if resp.StatusCode != 200 {
		var p struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(data, &p)
		switch p.Error {
		case "invalid_request", "invalid_client", "invalid_grant", "unauthorized_client", "unsupported_grant_type", "invalid_scope", "server_error", "temporarily_unavailable":
		default:
			p.Error = "oauth_error"
		}
		return "", 0, &OAuthError{Status: resp.StatusCode, Code: p.Error, RequestID: resp.Header.Get("X-Request-ID")}
	}
	var result struct {
		AccessToken string          `json:"access_token"`
		TokenType   string          `json:"token_type"`
		ExpiresIn   json.RawMessage `json:"expires_in"`
	}
	if json.Unmarshal(data, &result) != nil || result.AccessToken == "" || !strings.EqualFold(result.TokenType, "Bearer") {
		return "", 0, errors.New("orbitspace: invalid OAuth token response")
	}
	for _, r := range result.AccessToken {
		if !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~+/=", r) {
			return "", 0, errors.New("orbitspace: invalid bearer token")
		}
	}
	var ttl time.Duration
	if len(result.ExpiresIn) > 0 && string(result.ExpiresIn) != "null" {
		v := strings.Trim(string(result.ExpiresIn), "\"")
		seconds, e := strconv.ParseInt(v, 10, 64)
		if e != nil || seconds <= 0 || seconds > int64((1<<63-1)/time.Second) {
			return "", 0, errors.New("orbitspace: invalid token expiry")
		}
		ttl = time.Duration(seconds) * time.Second
	}
	return result.AccessToken, ttl, nil
}
