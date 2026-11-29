package orbitspace

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSSEParsingAndBounds(t *testing.T) {
	var events []Event
	var cursor string
	var retry time.Duration
	e := parseEvents(strings.NewReader("\ufeff:heartbeat\r\nid: 9007199254740993\r\nevent: progress\r\ndata: 你好\r\ndata: second\r\nretry: 42\r\n\r\nid: bad\x00id\ndata: final"), 1024, "", func(e Event) error { events = append(events, e); return nil }, func(id string) { cursor = id }, func(d time.Duration) { retry = d })
	if !errors.Is(e, io.EOF) || len(events) != 2 || events[0].ID != "9007199254740993" || string(events[0].Data) != "你好\nsecond" || events[1].ID != cursor || events[1].Type != "message" || retry != 42*time.Millisecond {
		t.Fatalf("SSE %#v %v", events, e)
	}
	e = parseEvents(strings.NewReader("data: "+strings.Repeat("x", 100)), 20, "", func(Event) error { return nil }, func(string) {}, func(time.Duration) {})
	var limit *eventLimitError
	if !errors.As(e, &limit) {
		t.Fatal("missing event limit")
	}
}
func TestSSEReconnectCursorAndContextLifetime(t *testing.T) {
	var calls atomic.Int32
	stop := errors.New("done")
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch calls.Add(1) {
		case 1:
			fmt.Fprint(w, "id: 9007199254740993\ndata: first\n\n")
		case 2:
			if r.Header.Get("Last-Event-ID") != "9007199254740993" {
				t.Error("cursor precision/reconnect")
			}
			w.(http.Flusher).Flush()
			time.Sleep(25 * time.Millisecond)
			fmt.Fprint(w, "id: 9007199254740994\ndata: second\n\n")
		default:
			t.Error("unexpected reconnect")
		}
	}, func(o *Options) { o.Timeout = 5 * time.Millisecond })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var n int
	e := c.WatchTask(ctx, "t", WatchOptions{ReconnectDelay: time.Millisecond}, func(event Event) error {
		n++
		if n == 2 {
			return stop
		}
		return nil
	})
	if !errors.Is(e, stop) || n != 2 || calls.Load() != 2 {
		t.Fatalf("SSE timeout/handler %v %d", e, n)
	}
}
func TestSSECancellationClosesConnection(t *testing.T) {
	released := make(chan struct{})
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(released)
	}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	e := c.WatchTask(ctx, "t", WatchOptions{}, func(Event) error { return nil })
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("cancel %v", e)
	}
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("SSE socket not released")
	}
}
func TestSSENonTransientDoesNotReconnect(t *testing.T) {
	var calls atomic.Int32
	c, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(403) }, nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	e := c.WatchTask(ctx, "t", WatchOptions{}, func(Event) error { return nil })
	if e == nil || calls.Load() != 1 {
		t.Fatalf("retried authorization failure %v", e)
	}
}
func FuzzSSEBounded(f *testing.F) {
	for _, s := range []string{"data: hello\n\n", "id: 9007199254740993\r\ndata: {}\r\n\r\n", "data: 你好\r\n\r\n", "id: \x00\n\n"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		_ = parseEvents(strings.NewReader(s), 4096, "", func(e Event) error {
			if len(e.Data) > 4096 {
				t.Fatal("event exceeds bound")
			}
			return nil
		}, func(string) {}, func(time.Duration) {})
	})
}

type interruptedReader struct{ sent bool }

func (r *interruptedReader) Read(b []byte) (int, error) {
	if !r.sent {
		r.sent = true
		return copy(b, "id: incomplete-event\ndata: unfinished"), nil
	}
	return 0, io.ErrUnexpectedEOF
}
func TestIncompleteFrameDoesNotAdvanceRecoveryCursor(t *testing.T) {
	cursor := "committed"
	var called bool
	e := parseEvents(&interruptedReader{}, 1024, cursor, func(Event) error { called = true; return nil }, func(id string) { cursor = id }, func(time.Duration) {})
	if !errors.Is(e, io.ErrUnexpectedEOF) || cursor != "committed" || called {
		t.Fatalf("incomplete frame advanced cursor: %q %v", cursor, e)
	}
}
