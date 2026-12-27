package a2a

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// ends reports whether ctx ends within a couple of seconds.
func ends(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	select {
	case <-ctx.Done():
		return true
	case <-time.After(2 * time.Second):
		return false
	}
}

// leaves is a handler that writes one event when first is set, waits
// for its request's context to end, and closes ended as it returns.
type leaves struct {
	first bool
	ended chan struct{}
}

func (h leaves) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer close(h.ended)
	if h.first {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
	}
	<-r.Context().Done()
	// A write after the caller left fails; it must not wait for a
	// reader that is gone.
	_, _ = io.WriteString(w, "data: two\n\n")
}

// TestAnAbandonedInProcessRequestEndsItsHandler pins that nothing is
// left running when the caller of a streaming request leaves: the
// handler's context ends and its goroutine returns, however the caller
// left.
func TestAnAbandonedInProcessRequestEndsItsHandler(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first bool
		// leave is how the caller leaves the response it has.
		leave func(t *testing.T, cancel context.CancelFunc, resp *http.Response)
	}{
		{"its context is cancelled mid-stream", true, func(t *testing.T, cancel context.CancelFunc, resp *http.Response) {
			cancel()
			if _, err := io.ReadAll(resp.Body); !errors.Is(err, context.Canceled) {
				t.Errorf("the body's reader got %v, want the context's error", err)
			}
		}},
		{"it closes the body mid-stream", true, func(t *testing.T, _ context.CancelFunc, resp *http.Response) {
			if err := resp.Body.Close(); err != nil {
				t.Error(err)
			}
		}},
		{"its context is cancelled before the header", false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := leaves{first: tc.first, ended: make(chan struct{})}
			client := &http.Client{Transport: HandlerRoundTripper(h)}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://inprocess.invalid/", strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			if tc.leave == nil {
				time.AfterFunc(20*time.Millisecond, cancel)
			}
			resp, err := client.Do(req)
			if tc.leave == nil {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("the round trip returned %v, want the context's error", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				buf := make([]byte, len("data: one\n\n"))
				if _, err := io.ReadFull(resp.Body, buf); err != nil || string(buf) != "data: one\n\n" {
					t.Fatalf("the first event = %q, %v", buf, err)
				}
				tc.leave(t, cancel, resp)
			}
			select {
			case <-h.ended:
			case <-time.After(3 * time.Second):
				t.Fatal("the handler's goroutine is still running after the caller left")
			}
		})
	}
}

// TestACancelledInProcessRequestNeverReadsAsEnded pins that a caller
// who cancels reads its context's error and not the end of the response,
// also from a handler that returns without writing as soon as its own
// context ends, as the SDK's streaming handler does. The two race, so it
// is tried many times.
func TestACancelledInProcessRequestNeverReadsAsEnded(t *testing.T) {
	client := &http.Client{Transport: HandlerRoundTripper(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))}
	for i := range 2000 {
		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://inprocess.invalid/", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		read := make(chan error, 1)
		go func() {
			_, err := io.ReadAll(resp.Body)
			read <- err
		}()
		cancel()
		if err := <-read; !errors.Is(err, context.Canceled) {
			t.Fatalf("try %d: the body's reader got %v, want the context's error", i, err)
		}
		_ = resp.Body.Close()
	}
}

// TestHandlerRoundTripperCarriesARequestAndItsResponse pins the rest of
// the round tripper: what the handler gets of the request, what the
// caller gets of the response, that the request's context ends when
// the handler returns, and that a handler's panic costs its own
// response only.
func TestHandlerRoundTripperCarriesARequestAndItsResponse(t *testing.T) {
	var mu sync.Mutex
	var served context.Context
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/echo":
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			served = r.Context()
			mu.Unlock()
			w.Header().Set("X-Got", r.Method+" "+r.Host+" "+r.Header.Get("X-Sent")+" "+string(body))
			w.WriteHeader(http.StatusTeapot)
			// A header set after it was written is not sent.
			w.Header().Set("X-Late", "late")
			_, _ = io.WriteString(w, "short and stout")
		case "/panics":
			panic("before the header")
		case "/panics-late":
			_, _ = io.WriteString(w, "half")
			panic("after the header")
		}
	})
	client := &http.Client{Transport: HandlerRoundTripper(h)}
	do := func(path string, body io.Reader) (*http.Response, error) {
		req, err := http.NewRequest(http.MethodPost, "http://inprocess.invalid"+path, body)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Sent", "sent")
		return client.Do(req)
	}
	body := &closes{Reader: strings.NewReader("a body")}
	resp, err := do("/echo", body)
	if err != nil {
		t.Fatal(err)
	}
	text, err := io.ReadAll(resp.Body)
	if err != nil || string(text) != "short and stout" {
		t.Errorf("body = %q, %v", text, err)
	}
	if resp.StatusCode != http.StatusTeapot || resp.Status != "418 I'm a teapot" {
		t.Errorf("status = %d %q", resp.StatusCode, resp.Status)
	}
	if got := resp.Header.Get("X-Got"); got != "POST inprocess.invalid sent a body" || resp.Header.Get("X-Late") != "" {
		t.Errorf("headers = %v", resp.Header)
	}
	if !body.closed {
		t.Error("the request's body was not closed")
	}
	mu.Lock()
	sctx := served
	mu.Unlock()
	if !ends(sctx) {
		t.Error("the request's context did not end when the handler returned")
	}
	if _, err := do("/panics", nil); err == nil || !strings.Contains(err.Error(), "the handler panicked: before the header") {
		t.Errorf("a panic before the header: err = %v", err)
	}
	resp, err = do("/panics-late", nil)
	if err != nil {
		t.Fatal(err)
	}
	if text, err := io.ReadAll(resp.Body); string(text) != "half" || err == nil || !strings.Contains(err.Error(), "the handler panicked: after the header") {
		t.Errorf("a panic after the header: body = %q, err = %v", text, err)
	}
	// The round tripper serves on after both.
	if resp, err := do("/echo", strings.NewReader("again")); err != nil || resp.StatusCode != http.StatusTeapot {
		t.Errorf("after the panics: %v, %v", resp, err)
	}
}

// closes is a request body that says whether it was closed.
type closes struct {
	io.Reader
	closed bool
}

func (c *closes) Close() error {
	c.closed = true
	return nil
}
