package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// TestTheInProcessJoinBehavesAsHTTP pins what the in-process join is
// for: an agent reached through WithInProcessHTTP behaves as the same
// agent behind a socket. Each scenario is run over an httptest server
// and over the join, whatever A2A_TEST_TRANSPORT says, and must observe
// the same thing both ways, which is the thing stated here.
func TestTheInProcessJoinBehavesAsHTTP(t *testing.T) {
	for _, tc := range []struct {
		name    string
		observe func(t *testing.T, inProcess bool) string
		want    string
	}{
		// A direct call would hand the served run the caller's context.
		{"the served run's tool sees nothing of the caller's context", servedContext,
			`value=false elicitor=false recorder=false tasks=false trigger="" | the caller's person was asked 0 times | 0 of the served tool's records in the caller's record`},
		// A direct call would return the handler's own error values.
		{"an unknown task", unknownTask,
			`*a2a.Error is=[ErrTaskNotFound] text="task not found"`},
		{"a busy conversation", busyConversation,
			`*a2a.Error is=[ErrInvalidRequest] text="context \"conversation\" has a task in flight; send again once it has ended"`},
		// A direct call would share every value by pointer.
		{"values cross as JSON", valuesAcross,
			`the caller reads the status's 3 as float64; the server reads the message's 7 as float64; after the caller changed its message the server reads 7; after the reader changed the status the server reads 3`},
		{"the handler's request context ends with the request", requestContexts,
			`the caller's value=false | ended after the reader left the stream=true | ended after tasks/get returned=true | a cancelled resubscribe returned canceled=true and its context ended=true | other headers [accept content-type]`},
		{"an unauthenticated call", authenticated(""),
			`a2a.worded is=[] text="agent \"Peer\" refused the message: this program is not signed in to it" | the run's trigger `},
		{"an authenticated call", authenticated("a-token"), `no error | the run's trigger a2a:alice`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			over, in := tc.observe(t, false), tc.observe(t, true)
			if over != in {
				t.Errorf("the two differ:\nover HTTP:  %s\nin process: %s", over, in)
			}
			if in != tc.want {
				t.Errorf("observed:\n%s\nwant:\n%s", in, tc.want)
			}
		})
	}
}

type callersKey struct{}

type servedRecord struct {
	Said string `json:"said"`
}

func (servedRecord) RecordNS() string { return "test.served" }

// callersTasks stands for the task registry of the caller's harness: a
// served tool that found it would start its background work there.
type callersTasks struct{ agenttool.Tasks }

// servedContext is what a tool of the served agent finds on its
// context of a caller that has a value, an elicitor, a recorder, a task
// registry and a trigger on its own. The URL the call records is the
// one thing that differs, and is checked here.
func servedContext(t *testing.T, inProcess bool) string {
	var mu sync.Mutex
	var seen string
	peek := agenttool.NewFunc("peek", "", json.RawMessage(`{"type":"object"}`),
		func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
			var b strings.Builder
			fmt.Fprintf(&b, "value=%v", ctx.Value(callersKey{}) != nil)
			elicit, ok := agenttool.ElicitorFrom(ctx)
			fmt.Fprintf(&b, " elicitor=%v", ok)
			if ok {
				_, _ = elicit(ctx, agenttool.Elicitation{Message: "the served tool asks"})
			}
			_, ok = agenttool.RecorderFrom(ctx)
			fmt.Fprintf(&b, " recorder=%v", ok)
			_ = agenttool.WriteRecord(ctx, servedRecord{Said: "the served tool wrote this"})
			_, ok = agenttool.TasksFrom(ctx)
			fmt.Fprintf(&b, " tasks=%v", ok)
			fmt.Fprintf(&b, " trigger=%q", agentturn.TriggerFromContext(ctx).Kind)
			mu.Lock()
			seen = b.String()
			mu.Unlock()
			return agenttool.Text("peeked"), nil
		})
	exec := fronta2a.New(agentturn.Config{Name: "Peer", Model: callsThenSays{"peek"}, Tools: []agenttool.Tool{peek}})
	card := &a2a.AgentCard{Name: "Peer", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	exposeOn(t, inProcess, InProcessJSONRPC(exec.RequestHandler()), card)
	client, err := dial(card, a2aclient.WithInterceptors(ObserveEndpoint()))
	if err != nil {
		t.Fatal(err)
	}
	var recs records
	var asked int
	ctx := context.WithValue(context.Background(), callersKey{}, "the caller's")
	ctx = agenttool.ContextWithRecorder(ctx, recs.fn)
	ctx = agenttool.ContextWithElicitor(ctx, func(context.Context, agenttool.Elicitation) (agenttool.Answer, error) {
		mu.Lock()
		asked++
		mu.Unlock()
		return agenttool.Answer{}, nil
	})
	ctx = agentturn.ContextWithTrigger(ctx, agentturn.Trigger{Kind: "person", Ref: "the caller's person"})
	ctx = agenttool.ContextWithTasks(ctx, callersTasks{})
	if _, err := New(client, card, WithBlocking()).Execute(ctx, agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"go"}`)}); err != nil {
		t.Fatal(err)
	}
	var callee Callee
	if raw := recs.of(CalleeNS); len(raw) > 0 {
		_ = json.Unmarshal(raw[0], &callee)
	}
	if inProcess && callee.URL != "inprocess:Peer" || !inProcess && !strings.HasPrefix(callee.URL, "http://127.0.0.1:") {
		t.Errorf("in process %v: the call recorded the URL %q", inProcess, callee.URL)
	}
	mu.Lock()
	defer mu.Unlock()
	return fmt.Sprintf("%s | the caller's person was asked %d times | %d of the served tool's records in the caller's record", seen, asked, len(recs.of("test.served")))
}

// crossed describes an error as a caller can tell it: its type, which
// of the protocol's errors it is, and its text.
func crossed(err error) string {
	if err == nil {
		return "no error"
	}
	var is []string
	for name, s := range map[string]error{
		"ErrConversationBusy": fronta2a.ErrConversationBusy,
		"ErrInvalidRequest":   a2a.ErrInvalidRequest,
		"ErrTaskNotFound":     a2a.ErrTaskNotFound,
		"ErrUnauthenticated":  a2a.ErrUnauthenticated,
		"ErrInternalError":    a2a.ErrInternalError,
	} {
		if errors.Is(err, s) {
			is = append(is, name)
		}
	}
	slices.Sort(is)
	return fmt.Sprintf("%T is=%v text=%q", err, is, err.Error())
}

func unknownTask(t *testing.T, inProcess bool) string {
	exec := fronta2a.New(agentturn.Config{Name: "Peer", Model: callsThenSays{}})
	card := &a2a.AgentCard{Name: "Peer", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	exposeOn(t, inProcess, InProcessJSONRPC(exec.RequestHandler()), card)
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.GetTask(context.Background(), &a2a.TaskQueryParams{ID: "no-such-task"})
	return crossed(err)
}

func busyConversation(t *testing.T, inProcess bool) string {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	work := agenttool.New("work", "works until released", func(ctx context.Context, _ struct{}) (string, error) {
		close(entered)
		<-release
		return "worked", nil
	})
	exec := fronta2a.New(agentturn.Config{Name: "Worker", Model: worksThenReads{}, Tools: []agenttool.Tool{work}})
	card := &a2a.AgentCard{Name: "Worker", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	exposeOn(t, inProcess, InProcessJSONRPC(exec.RequestHandler()), card)
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	first := a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "one"})
	first.ContextID = "conversation"
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for range client.SendStreamingMessage(context.Background(), &a2a.MessageSendParams{Message: first}) {
		}
	}()
	<-entered
	second := a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "two"})
	second.ContextID = "conversation"
	_, err = client.SendMessage(context.Background(), &a2a.MessageSendParams{Message: second})
	once.Do(func() { close(release) })
	<-ended
	return crossed(err)
}

// typed is an executor that answers with a status message holding a Go
// int, which a JSON decode does not produce, and keeps what it was sent
// and what it wrote.
type typed struct {
	mu       sync.Mutex
	received *a2a.Message
	wrote    *a2a.Message
}

func (s *typed) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "done"})
	msg.SetMeta("n", 3)
	s.mu.Lock()
	s.received, s.wrote = reqCtx.Message, msg
	s.mu.Unlock()
	ev := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateCompleted, msg)
	ev.Final = true
	return q.Write(ctx, ev)
}

func (*typed) Cancel(context.Context, *a2asrv.RequestContext, eventqueue.Queue) error { return nil }

func valuesAcross(t *testing.T, inProcess bool) string {
	remote := &typed{}
	card := &a2a.AgentCard{Name: "Typed", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	exposeOn(t, inProcess, InProcessJSONRPC(a2asrv.NewHandler(remote)), card)
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	sent := a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "go"})
	sent.SetMeta("k", 7)
	var got *a2a.Message
	for ev, err := range client.SendStreamingMessage(context.Background(), &a2a.MessageSendParams{Message: sent}) {
		if err != nil {
			t.Fatal(err)
		}
		if su, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && su.Status.Message != nil {
			got = su.Status.Message
		}
	}
	if got == nil {
		t.Fatal("no status message")
	}
	remote.mu.Lock()
	defer remote.mu.Unlock()
	nType, kType := fmt.Sprintf("%T", got.Metadata["n"]), fmt.Sprintf("%T", remote.received.Metadata["k"])
	// A caller that changes what it sent after the call, and a reader
	// that changes what it was given.
	sent.Metadata["k"] = "changed after the send"
	got.Metadata["n"] = "changed by the reader"
	return fmt.Sprintf("the caller reads the status's 3 as %s; the server reads the message's 7 as %s; after the caller changed its message the server reads %v; after the reader changed the status the server reads %v",
		nType, kType, remote.received.Metadata["k"], remote.wrote.Metadata["n"])
}

// captured keeps the context the request handler ran each method under
// and the names of the request metadata it saw, the HTTP headers.
type captured struct {
	a2asrv.PassthroughCallInterceptor
	mu   sync.Mutex
	ctx  map[string]context.Context
	meta map[string][]string
}

func (c *captured) Before(ctx context.Context, callCtx *a2asrv.CallContext, _ *a2asrv.Request) (context.Context, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx == nil {
		c.ctx, c.meta = map[string]context.Context{}, map[string][]string{}
	}
	c.ctx[callCtx.Method()] = ctx
	var keys []string
	for k := range callCtx.RequestMeta().List() {
		keys = append(keys, strings.ToLower(k))
	}
	slices.Sort(keys)
	c.meta[callCtx.Method()] = keys
	return ctx, nil
}

func (c *captured) of(method string) (context.Context, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ctx[method], c.meta[method]
}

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

// addedByNetHTTP are the request headers net/http's transport adds and
// the join does not carry.
var addedByNetHTTP = []string{"accept-encoding", "content-length", "user-agent"}

// requestContexts is when the context a handler method ran under ends,
// and whose it is. The headers the handler sees differ by the three
// net/http adds, which is checked here.
func requestContexts(t *testing.T, inProcess bool) string {
	remote := newGated("lint")
	seen := &captured{}
	card := &a2a.AgentCard{Name: "Gated", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	exposeOn(t, inProcess, InProcessJSONRPC(a2asrv.NewHandler(remote, a2asrv.WithCallInterceptor(seen))), card)
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), callersKey{}, "the caller's")
	var id a2a.TaskID
	for ev, err := range client.SendStreamingMessage(ctx, &a2a.MessageSendParams{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "lint"})}) {
		if err != nil {
			t.Fatal(err)
		}
		id = ev.TaskInfo().TaskID
		break // the reader leaves while the task works
	}
	sctx, headers := seen.of("OnSendMessageStream")
	if sctx == nil {
		t.Fatal("the handler's stream method did not run")
	}
	var added, rest []string
	for _, h := range headers {
		if slices.Contains(addedByNetHTTP, h) {
			added = append(added, h)
		} else {
			rest = append(rest, h)
		}
	}
	if inProcess && len(added) != 0 || !inProcess && !slices.Equal(added, addedByNetHTTP) {
		t.Errorf("in process %v: of the headers net/http adds the handler saw %v", inProcess, added)
	}
	streamEnded := ends(sctx)
	if _, err := client.GetTask(ctx, &a2a.TaskQueryParams{ID: id}); err != nil {
		t.Fatal(err)
	}
	gctx, _ := seen.of("OnGetTask")
	getEnded := ends(gctx)
	// A caller that gives up following the working task.
	cctx, cancel := context.WithCancel(ctx)
	ret := make(chan error, 1)
	go func() {
		for _, err := range client.ResubscribeToTask(cctx, &a2a.TaskIDParams{ID: id}) {
			if err != nil {
				ret <- err
				return
			}
		}
		ret <- nil
	}()
	var rctx context.Context
	for range 200 {
		if rctx, _ = seen.of("OnResubscribeToTask"); rctx != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	var rerr error
	select {
	case rerr = <-ret:
	case <-time.After(3 * time.Second):
		rerr = errors.New("the caller never returned")
	}
	resubEnded := ends(rctx)
	remote.open("lint")
	return fmt.Sprintf("the caller's value=%v | ended after the reader left the stream=%v | ended after tasks/get returned=%v | a cancelled resubscribe returned canceled=%v and its context ended=%v | other headers %v",
		sctx.Value(callersKey{}) != nil, streamEnded, getEnded, errors.Is(rerr, context.Canceled), resubEnded, rest)
}

// authenticated is a call, with token as its bearer token when it has
// one, of an executor that authenticates and is served as a host serves
// one: its Handler around the JSON-RPC handler.
func authenticated(token string) func(*testing.T, bool) string {
	return func(t *testing.T, inProcess bool) string {
		auth := fronta2a.Authenticator{Name: "bearer", Scheme: a2a.HTTPAuthSecurityScheme{Scheme: "Bearer"},
			Principal: func(r *http.Request) (string, error) {
				if r.Header.Get("Authorization") != "Bearer a-token" {
					return "", errors.New("no token")
				}
				return "alice", nil
			}}
		var mu sync.Mutex
		var trigger agentturn.Trigger
		say := agenttool.NewFunc("say", "", json.RawMessage(`{"type":"object"}`),
			func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				mu.Lock()
				trigger = agentturn.TriggerFromContext(ctx)
				mu.Unlock()
				return agenttool.Text("said"), nil
			})
		exec := fronta2a.New(agentturn.Config{Name: "Peer", Model: callsThenSays{"say"}, Tools: []agenttool.Tool{say}}, fronta2a.WithAuthenticator(auth))
		card := &a2a.AgentCard{Name: "Peer", Capabilities: a2a.AgentCapabilities{Streaming: true}}
		exposeOn(t, inProcess, exec.Handler(InProcessJSONRPC(exec.RequestHandler())), card)
		var opts []a2aclient.FactoryOption
		if token != "" {
			opts = append(opts, a2aclient.WithInterceptors(bearer{token: token}))
		}
		client, err := dial(card, opts...)
		if err != nil {
			t.Fatal(err)
		}
		ctx := agentturn.ContextWithTrigger(context.Background(), agentturn.Trigger{Kind: "person", Ref: "the caller's person"})
		_, err = New(client, card).Execute(ctx, agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"go"}`)})
		mu.Lock()
		defer mu.Unlock()
		return fmt.Sprintf("%s | the run's trigger %v", crossed(err), trigger)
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
