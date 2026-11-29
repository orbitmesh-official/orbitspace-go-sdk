package orbitspace

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Event.Data is retained verbatim; JSON decoding is a caller decision.
// ID is the observed cursor, not an acknowledgement of business side effects.
type Event struct {
	ID, Type string
	Data     json.RawMessage
	Retry    time.Duration
}
type WatchOptions struct {
	After          string
	MaxReconnects  int           // Default 5; -1 means unlimited until context cancellation.
	ReconnectDelay time.Duration // Default 500ms.
	MaxEventBytes  int           // Default 1 MiB, also bounds each line and pending ID.
}

func validCursor(s string) bool {
	for _, r := range s {
		if r < 32 || r == 127 {
			return false
		}
	}
	return true
}

// Watch synchronously delivers events. Returning an error stops immediately.
// Persist a committed cursor only after your handler's business transaction succeeds.
// A finite or cancellable context is mandatory. No API timeout is applied to SSE.
func (c *Client) Watch(ctx context.Context, path string, opts WatchOptions, handle func(Event) error) error {
	if ctx.Done() == nil {
		return errors.New("orbitspace: SSE requires a cancellable context")
	}
	if handle == nil || !validCursor(opts.After) || len(opts.After) > 1<<20 || opts.MaxReconnects < -1 || opts.ReconnectDelay < 0 || opts.MaxEventBytes < 0 || opts.MaxEventBytes > 16<<20 {
		return errors.New("orbitspace: invalid SSE options")
	}
	if opts.MaxReconnects == 0 {
		opts.MaxReconnects = 5
	}
	if opts.ReconnectDelay == 0 {
		opts.ReconnectDelay = 500 * time.Millisecond
	}
	if opts.MaxEventBytes == 0 {
		opts.MaxEventBytes = 1 << 20
	}
	after := opts.After
	attempts := 0
	delay := opts.ReconnectDelay
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, err := c.request(ctx, "GET", path, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Cache-Control", "no-cache")
		if after != "" {
			req.Header.Set("Last-Event-ID", after)
		}
		resp, err := c.do(req)
		if err == nil {
			if resp.StatusCode != http.StatusOK {
				err = apiError(resp, c.opts.MaxErrorBytes)
				resp.Body.Close()
				if !transient(resp.StatusCode) {
					return err
				}
			} else {
				contentType, _, e := mime.ParseMediaType(resp.Header.Get("Content-Type"))
				if e != nil || contentType != "text/event-stream" {
					resp.Body.Close()
					return errors.New("orbitspace: expected text/event-stream")
				}
				var handlerError error
				err = parseEvents(resp.Body, opts.MaxEventBytes, after, func(event Event) error {
					if event.ID != after {
						attempts = 0
					}
					after = event.ID
					handlerError = handle(event)
					return handlerError
				}, func(id string) {
					if id != after {
						attempts = 0
					}
					after = id
				}, func(d time.Duration) { delay = min(d, 30*time.Second) })
				resp.Body.Close()
				if handlerError != nil {
					return handlerError
				}
				var limit *eventLimitError
				if errors.As(err, &limit) {
					return err
				}
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if opts.MaxReconnects >= 0 && attempts >= opts.MaxReconnects {
			if err == nil || errors.Is(err, io.EOF) {
				return errors.New("orbitspace: SSE reconnect limit reached")
			}
			return err
		}
		attempts++
		if err := pause(ctx, delay); err != nil {
			return err
		}
	}
}
func (c *Client) WatchTask(ctx context.Context, id string, opts WatchOptions, handle func(Event) error) error {
	path, e := resourcePath("/api/v1/tasks/", id, "/events")
	if e != nil {
		return e
	}
	return c.Watch(ctx, path, opts, handle)
}
func (c *Client) WatchInvocation(ctx context.Context, id string, opts WatchOptions, handle func(Event) error) error {
	path, e := resourcePath("/api/v1/invocations/", id, "/events")
	if e != nil {
		return e
	}
	return c.Watch(ctx, path, opts, handle)
}
func (c *Client) WatchGoal(ctx context.Context, id string, opts WatchOptions, handle func(Event) error) error {
	path, e := resourcePath("/api/v1/goals/", id, "/events")
	if e != nil {
		return e
	}
	return c.Watch(ctx, path, opts, handle)
}
func resourcePath(prefix, id, suffix string) (string, error) {
	if strings.TrimSpace(id) == "" || id == "." || id == ".." || strings.ContainsAny(id, "/\\") || !validCursor(id) {
		return "", errors.New("orbitspace: invalid resource identifier")
	}
	return prefix + url.PathEscape(id) + suffix, nil
}

type eventLimitError struct{}

func (*eventLimitError) Error() string { return "orbitspace: SSE event exceeds limit" }
func parseEvents(r io.Reader, limit int, initial string, handle func(Event) error, setID func(string), setRetry func(time.Duration)) error {
	reader := bufio.NewReaderSize(r, min(limit+1, 4096))
	id, kind := initial, "message"
	var data []byte
	size := 0
	first := true
	retry := time.Duration(0)
	dispatch := func() error {
		if len(data) == 0 {
			setID(id)
			kind = "message"
			size = 0
			return nil
		}
		event := Event{ID: id, Type: kind, Data: append(json.RawMessage(nil), data[:len(data)-1]...), Retry: retry}
		data = nil
		kind = "message"
		size = 0
		retry = 0
		err := handle(event)
		if err == nil {
			setID(id)
		}
		return err
	}
	for {
		// ReadLine handles LF and CRLF; explicit bare CR splitting is done below.
		var line []byte
		for {
			fragment, more, e := reader.ReadLine()
			if len(line)+len(fragment) > limit {
				return &eventLimitError{}
			}
			line = append(line, fragment...)
			if e != nil {
				if len(line) > 0 {
					break
				}
				if e == io.EOF && len(data) > 0 {
					if er := dispatch(); er != nil {
						return er
					}
				}
				return e
			}
			if !more {
				break
			}
		}
		if first {
			line = []byte(strings.TrimPrefix(string(line), "\ufeff"))
			first = false
		}
		for _, part := range strings.Split(string(line), "\r") {
			if part == "" {
				if e := dispatch(); e != nil {
					return e
				}
				continue
			}
			if strings.HasPrefix(part, ":") {
				continue
			}
			size += len(part)
			if size > limit {
				return &eventLimitError{}
			}
			field, value, found := strings.Cut(part, ":")
			if !found {
				value = ""
			}
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "data":
				data = append(data, []byte(value)...)
				data = append(data, '\n')
				if len(data) > limit {
					return &eventLimitError{}
				}
			case "event":
				kind = value
				if kind == "" {
					kind = "message"
				}
			case "id":
				if !strings.ContainsRune(value, 0) && validCursor(value) {
					id = value
				}
			case "retry":
				if value != "" && strings.Trim(value, "0123456789") == "" {
					if ms, e := strconv.ParseUint(value, 10, 32); e == nil {
						retry = time.Duration(ms) * time.Millisecond
						setRetry(retry)
					}
				}
			}
		}
	}
}
