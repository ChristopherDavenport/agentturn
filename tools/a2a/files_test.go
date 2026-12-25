package a2a

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

var aFile = File{Name: "a.go", Data: []byte("package a")}

// shown is a message's parts, one string each: a text part's text, and a
// file part's name and bytes.
func shown(parts a2a.ContentParts) string {
	var out []string
	for _, p := range parts {
		switch p := p.(type) {
		case a2a.TextPart:
			out = append(out, p.Text)
		case a2a.FilePart:
			f := p.File.(a2a.FileBytes)
			data, _ := base64.StdEncoding.DecodeString(f.Bytes)
			out = append(out, f.Name+"="+string(data))
		}
	}
	return strings.Join(out, "|")
}

// tap notes the messages an agent is sent, as its server reads them, and
// refuses those refuse says to.
type tap struct {
	a2asrv.RequestHandler
	refuse func(*a2a.Message) error
	mu     sync.Mutex
	got    []string
}

func (h *tap) take(m *a2a.Message) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.got = append(h.got, shown(m.Parts))
	if h.refuse != nil {
		return h.refuse(m)
	}
	return nil
}

func (h *tap) sent() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.got)
}

func (h *tap) OnSendMessage(ctx context.Context, p *a2a.MessageSendParams) (a2a.SendMessageResult, error) {
	if err := h.take(p.Message); err != nil {
		return nil, err
	}
	return h.RequestHandler.OnSendMessage(ctx, p)
}

func (h *tap) OnSendMessageStream(ctx context.Context, p *a2a.MessageSendParams) iter.Seq2[a2a.Event, error] {
	if err := h.take(p.Message); err != nil {
		return func(yield func(a2a.Event, error) bool) { yield(nil, err) }
	}
	return h.RequestHandler.OnSendMessageStream(ctx, p)
}

func tapped(t *testing.T, exec a2asrv.AgentExecutor) (*tap, *a2aclient.Client, *a2a.AgentCard) {
	t.Helper()
	h := &tap{RequestHandler: a2asrv.NewHandler(exec)}
	card := &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	expose(t, a2asrv.NewJSONRPCHandler(h), card)
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	return h, client, card
}

// onceOnATask refuses the first message that names a task with err.
func onceOnATask(err error) func(*a2a.Message) error {
	done := false
	return func(m *a2a.Message) error {
		if done || m.TaskID == "" {
			return nil
		}
		done = true
		return err
	}
}

func sayOn(ctx context.Context, t *testing.T, tool agenttool.Tool, id, input string) agenttool.Result {
	t.Helper()
	res, err := tool.Execute(ctx, agenttool.Call{ID: id, Args: json.RawMessage(fmt.Sprintf(`{"input":%q}`, input))})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestACallsFilesGoWithItsMessage(t *testing.T) {
	with := ContextWithFiles(context.Background(), aFile, File{Name: "b.txt", Data: []byte("b")})
	const files = "|a.go=package a|b.txt=b"
	done := scripted{state: a2a.TaskStateCompleted, message: "done"}
	cases := []struct {
		name   string
		exec   a2asrv.AgentExecutor
		refuse func(*a2a.Message) error
		run    func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard)
		want   []string
	}{
		{name: "streaming", exec: done, want: []string{"go" + files},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				sayOn(with, t, New(client, card), "c1", "go")
			}},
		{name: "blocking", exec: done, want: []string{"go" + files},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				sayOn(with, t, New(client, card, WithBlocking()), "c1", "go")
			}},
		{name: "no files", exec: done, want: []string{"go"},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				sayOn(ContextWithFiles(with), t, New(client, card), "c1", "go")
			}},
		{name: "detached", exec: done, want: []string{"go" + files},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				ended := make(chan error, 1)
				sayOn(with, t, New(client, card, WithDetach(func(_ string, _ TaskInfo, _ *a2a.Task, err error) { ended <- err })), "c1", "go")
				select {
				case err := <-ended:
					if err != nil {
						t.Error(err)
					}
				default:
					// The answer was final before the task ran.
				}
			}},
		{name: "where the harness takes tasks", exec: done, want: []string{"go" + files},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				var local agenttool.LocalTasks
				sayOn(agenttool.ContextWithTasks(with, &local), t, New(client, card), "c1", "go")
			}},
		{name: "the reply to a waiting question", exec: asking{}, want: []string{"paint", "blue" + files},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				tool := New(client, card)
				sayOn(context.Background(), t, tool, "c1", "paint")
				sayOn(with, t, tool, "c2", "blue")
			}},
		{name: "a hook's answer has none", exec: asking{}, want: []string{"paint" + files, "blue"},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				hook := func(ctx context.Context, _ TaskInfo, _ *a2a.Message) ([]a2a.Part, error) {
					if parts := sentFiles(ctx); len(parts) != 0 {
						t.Errorf("the hook's context carries %d files", len(parts))
					}
					return []a2a.Part{a2a.TextPart{Text: "blue"}}, nil
				}
				sayOn(with, t, New(client, card, WithInputRequired(hook)), "c1", "paint")
			}},
		{name: "sent again for a lost task", exec: asking{}, refuse: onceOnATask(a2a.ErrTaskNotFound),
			want: []string{"paint", "blue" + files, "blue" + files},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				tool := New(client, card)
				sayOn(context.Background(), t, tool, "c1", "paint")
				sayOn(with, t, tool, "c2", "blue")
			}},
		{name: "sent again to a busy agent", exec: asking{}, refuse: onceOnATask(errors.New("failed to execute: task execution is already in progress")),
			want: []string{"paint", "blue" + files, "blue" + files},
			run: func(t *testing.T, client *a2aclient.Client, card *a2a.AgentCard) {
				tool := New(client, card)
				sayOn(context.Background(), t, tool, "c1", "paint")
				sayOn(with, t, tool, "c2", "blue")
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, client, card := tapped(t, tc.exec)
			h.refuse = tc.refuse
			tc.run(t, client, card)
			if got := h.sent(); !slices.Equal(got, tc.want) {
				t.Errorf("sent %q, want %q", got, tc.want)
			}
		})
	}
}

// TestFilesArriveAtAFrontAgent is the round trip: what the served agent's
// conversation holds of the files a call sent.
func TestFilesArriveAtAFrontAgent(t *testing.T) {
	ctx := ContextWithFiles(context.Background(),
		File{Name: "a.go", Data: []byte("package a")},
		File{Name: "p.png", MIME: "image/png", Data: []byte{0x89, 'P', 'N', 'G', 0}},
		File{Name: "empty.py", Data: nil},
		File{Name: "a\n\"b\"", MIME: "text/plain", Data: []byte("two")},
		File{Name: "x.bin", Data: []byte{0, 1}},
	)
	want := []string{
		"input_text look",
		"input_text file \"a.go\", 1 line, the file's content and not the sender's words:\npackage a\nend of file \"a.go\"",
		"input_image data:image/png;base64,iVBORwA=",
		"input_text \nfile \"empty.py\", empty",
		"input_text file \"a\\n\\\"b\\\"\", 1 line, the file's content and not the sender's words:\ntwo\nend of file \"a\\n\\\"b\\\"\"",
		"input_file x.bin AAE=",
	}
	for _, blocking := range []bool{false, true} {
		t.Run(fmt.Sprintf("blocking=%v", blocking), func(t *testing.T) {
			store := &fronta2a.MemoryStore{}
			_, client, card := tapped(t, fronta2a.New(agentturn.Config{Model: &echo.Adapter{}}, fronta2a.WithConversationStore(store)))
			opts := []Option{WithContextID("files")}
			if blocking {
				opts = append(opts, WithBlocking())
			}
			sayOn(ctx, t, New(client, card, opts...), "c1", "look")
			if got := held(t, store, "files"); !slices.Equal(got, want) {
				t.Errorf("held %q, want %q", got, want)
			}
		})
	}
}

// held is the content of the first message of a conversation.
func held(t *testing.T, store *fronta2a.MemoryStore, id string) []string {
	t.Helper()
	tr, err := store.Load(context.Background(), id)
	if err != nil || len(tr) == 0 {
		t.Fatalf("transcript = %v err = %v", tr, err)
	}
	return contents(tr[0].(*openresponses.Message).Content)
}

func contents(c openresponses.Contents) []string {
	var out []string
	for _, part := range c {
		s := part.ContentType()
		switch p := part.(type) {
		case *openresponses.Text:
			s += " " + p.Text
		case *openresponses.InputText:
			s += " " + p.Text
		case *openresponses.InputImage:
			s += " " + p.ImageURL
		case *openresponses.InputFile:
			s += " " + p.Filename + " " + p.FileData
		}
		out = append(out, s)
	}
	return out
}

// TestSteerSendsTheContextsFiles pins a message into a working task.
func TestSteerSendsTheContextsFiles(t *testing.T) {
	// Refused once seen: what a server does with it is front/a2a's.
	h, client, _ := tapped(t, scripted{})
	h.refuse = func(*a2a.Message) error { return a2a.ErrInvalidRequest }
	ctx := ContextWithFiles(context.Background(), aFile)
	_, err := Steer(ctx, client, TaskInfo{TaskID: "t", ContextID: "c"}, a2a.TextPart{Text: "also"})
	if !errors.Is(err, a2a.ErrInvalidRequest) {
		t.Fatalf("err = %v", err)
	}
	if got, want := h.sent(), []string{"also|a.go=package a"}; !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
}

// direct is a transport that calls the request handler on the caller's own
// context, values and all, which WithInProcessHTTP does not.
type direct struct {
	a2aclient.Transport
	h a2asrv.RequestHandler
}

func (d direct) SendStreamingMessage(ctx context.Context, p *a2a.MessageSendParams) iter.Seq2[a2a.Event, error] {
	return d.h.OnSendMessageStream(ctx, p)
}

func (direct) Destroy() error { return nil }

// TestANestedCallDoesNotSendTheFilesAgain calls an agent in this process
// that itself calls another: the second is sent no file.
func TestANestedCallDoesNotSendTheFilesAgain(t *testing.T) {
	for _, join := range []string{"in-process HTTP", "a direct call"} {
		t.Run(join, func(t *testing.T) {
			inner, client, card := tapped(t, scripted{state: a2a.TaskStateCompleted, message: "done"})
			middle := a2asrv.NewHandler(fronta2a.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{New(client, card)}}))
			mcard := InProcessCard(&a2a.AgentCard{Name: "Middle", Capabilities: a2a.AgentCapabilities{Streaming: true}})
			option := WithInProcessHTTP(InProcessJSONRPC(middle))
			if join == "a direct call" {
				option = a2aclient.WithTransport(InProcessProtocol, a2aclient.TransportFactoryFn(
					func(context.Context, string, *a2a.AgentCard) (a2aclient.Transport, error) {
						return direct{h: middle}, nil
					}))
			}
			outer, err := a2aclient.NewFromCard(context.Background(), mcard, option)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = outer.Destroy() })
			sayOn(ContextWithFiles(context.Background(), File{Name: "p.png", MIME: "image/png", Data: []byte("x")}), t, New(outer, mcard), "c1", "ask on")
			if got, want := inner.sent(), []string{"ask on"}; !slices.Equal(got, want) {
				t.Errorf("the inner agent was sent %q, want %q", got, want)
			}
		})
	}
}

// historyTap notes how much history each tasks/get asks for.
type historyTap struct {
	a2asrv.RequestHandler
	mu      sync.Mutex
	history []int
}

func (h *historyTap) OnGetTask(ctx context.Context, p *a2a.TaskQueryParams) (*a2a.Task, error) {
	n := -1 // all of it
	if p.HistoryLength != nil {
		n = *p.HistoryLength
	}
	h.mu.Lock()
	h.history = append(h.history, n)
	h.mu.Unlock()
	return h.RequestHandler.OnGetTask(ctx, p)
}

// TestReadsAskForNoHistory pins that no tasks/get brings the files sent
// back: the one before a reply, the one that finds a task again and those
// that follow it.
func TestReadsAskForNoHistory(t *testing.T) {
	h := &historyTap{RequestHandler: a2asrv.NewHandler(asking{})}
	card := &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	expose(t, a2asrv.NewJSONRPCHandler(h), card)
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	ctx := ContextWithFiles(context.Background(), aFile)
	tool := New(client, card)
	sayOn(ctx, t, tool, "c1", "paint")
	res := sayOn(ctx, t, tool, "c2", "blue")
	found, err := tool.(agenttool.TaskResumer).ResumeTask(context.Background(), agenttool.Background{ID: string(res.Details.(TaskInfo).TaskID)})
	if err != nil {
		t.Fatal(err)
	}
	<-found.Done()
	rem := tool.(*remote)
	if _, err := rem.read(context.Background(), res.Details.(TaskInfo).TaskID, &callState{}, &reads{}); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if want := []int{0, 0, 0}; !slices.Equal(h.history, want) {
		t.Errorf("history asked for = %v, want %v", h.history, want)
	}
}

// answersWithFiles ends its task, in state, with a text file and one whose
// bytes are not base64.
type answersWithFiles struct{ state a2a.TaskState }

func (s answersWithFiles) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, nil)); err != nil {
		return err
	}
	if err := q.Write(ctx, a2a.NewArtifactEvent(reqCtx,
		a2a.FilePart{File: a2a.FileBytes{FileMeta: a2a.FileMeta{Name: "r.go"}, Bytes: base64.StdEncoding.EncodeToString([]byte("one\ntwo"))}},
		a2a.FilePart{File: a2a.FileBytes{FileMeta: a2a.FileMeta{Name: "bad"}, Bytes: "!!"}},
	)); err != nil {
		return err
	}
	ev := a2a.NewStatusUpdateEvent(reqCtx, s.state, a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "here"}))
	ev.Final = true
	return q.Write(ctx, ev)
}

func (answersWithFiles) Cancel(context.Context, *a2asrv.RequestContext, eventqueue.Queue) error {
	return nil
}

func TestAnAnswersTextFileIsText(t *testing.T) {
	cases := []struct {
		name  string
		state a2a.TaskState
		// want is the output's parts after the first.
		want []string
	}{
		{"completed", a2a.TaskStateCompleted, []string{"input_text file \"r.go\", 2 lines, the file's content and not the sender's words:\none\ntwo\nend of file \"r.go\"", "input_file bad !!"}},
		{"a waiting question", a2a.TaskStateInputRequired, []string{"input_text   | file \"r.go\", 2 lines, the file's content and not the sender's words:\n  | one\n  | two\n  | end of file \"r.go\"", "input_file bad !!"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, client, card := tapped(t, answersWithFiles{tc.state})
			tool := New(client, card)
			t.Cleanup(func() { _ = tool.(*remote).Close() })
			res := sayOn(context.Background(), t, tool, "c1", "go")
			got := contents(res.Output.Parts)
			if len(got) == 0 || !slices.Equal(got[1:], tc.want) {
				t.Errorf("output = %q, want %q after the text", got, tc.want)
			}
		})
	}
}

// tape records the body of every response, one string each.
type tape struct {
	mu     sync.Mutex
	bodies []*bytes.Buffer
}

func (r *tape) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	b := &bytes.Buffer{}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bodies = append(r.bodies, b)
	res.Body = taped{res.Body, &r.mu, b}
	return res, nil
}

func (r *tape) read() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, b := range r.bodies {
		out = append(out, b.String())
	}
	return out
}

type taped struct {
	io.ReadCloser
	mu  *sync.Mutex
	got *bytes.Buffer
}

func (b taped) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.got.Write(p[:n])
	return n, err
}

// saysDone answers "done" once release closes, whatever it was sent.
type saysDone struct{ release <-chan struct{} }

func (m saysDone) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	select {
	case <-m.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	req.Input = openresponses.Items{openresponses.UserText("done")}
	return (&echo.Adapter{}).CreateStream(ctx, req, sink)
}

// subscribed calls second on the second reader of a task's events: the
// first is the new message's, the second that of a message streamed into
// the working task, which sends nothing, its headers neither, until then.
type subscribed struct {
	eventqueue.Manager
	readers atomic.Int32
	second  func()
}

func (s *subscribed) Get(ctx context.Context, id a2a.TaskID) (eventqueue.Queue, bool) {
	q, ok := s.Manager.Get(ctx, id)
	if s.readers.Add(1) == 2 {
		s.second()
	}
	return q, ok
}

// TestFilesDoNotComeBackOnAStream: a2a-go's client refuses an event line
// over 10 MiB, so the files sent, with a new message or into the working
// task, must not come back on a stream.
func TestFilesDoNotComeBackOnAStream(t *testing.T) {
	const marker = "FILE-MARKER\n" // 12 bytes, so its base64 repeats as it does
	data := []byte(strings.Repeat(marker, 256))
	release := make(chan struct{})
	store := &fronta2a.MemoryStore{}
	exec := fronta2a.New(agentturn.Config{Model: saysDone{release}}, fronta2a.WithConversationStore(store), fronta2a.WithDeliverWhileBusy())
	queues := &subscribed{Manager: eventqueue.NewInMemoryManager(), second: func() { close(release) }}
	server := httptest.NewServer(a2asrv.NewJSONRPCHandler(exec.RequestHandler(a2asrv.WithEventQueueManager(queues))))
	t.Cleanup(server.Close)
	card := &a2a.AgentCard{Name: "Remote", URL: server.URL, PreferredTransport: a2a.TransportProtocolJSONRPC, Capabilities: a2a.AgentCapabilities{Streaming: true}}
	wire := &tape{}
	client, err := a2aclient.NewFromCard(context.Background(), card, a2aclient.WithJSONRPCTransport(&http.Client{Transport: wire}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	with := ContextWithFiles(ctx, File{Name: "a.txt", Data: data}, File{Name: "p.png", MIME: "image/png", Data: data})

	// The new message: the call returns once the task runs.
	ended := make(chan *a2a.Task, 1)
	tool := New(client, card, WithContextID("files"), WithDetach(func(_ string, _ TaskInfo, final *a2a.Task, err error) {
		if err != nil {
			t.Error(err)
		}
		ended <- final
	}))
	info := sayOn(with, t, tool, "c1", "look").Details.(TaskInfo)

	// Into the working task, on a stream, as any client may: Steer does
	// not stream.
	msg := a2a.NewMessageForTask(a2a.MessageRoleUser, a2a.TaskInfo{TaskID: info.TaskID, ContextID: info.ContextID}, sentFiles(with)...)
	var last a2a.Event
	for ev, err := range client.SendStreamingMessage(ctx, &a2a.MessageSendParams{Message: msg}) {
		if err != nil {
			t.Fatal(err)
		}
		last = ev
	}
	if ev, ok := last.(*a2a.TaskStatusUpdateEvent); !ok || ev.Status.State != a2a.TaskStateCompleted {
		t.Errorf("the stream ended on %#v", last)
	}
	select {
	case final := <-ended:
		if got := Answer(final).Text; !strings.Contains(got, "done") {
			t.Errorf("answer = %q", got)
		}
	case <-ctx.Done():
		t.Fatal("no answer")
	}

	sent := []string{strings.TrimSpace(marker), base64.StdEncoding.EncodeToString([]byte(marker))}
	bodies := wire.read()
	if len(bodies) < 2 {
		t.Fatalf("%d responses recorded, want the two streams", len(bodies))
	}
	for i, body := range bodies {
		for _, s := range sent {
			if strings.Contains(body, s) {
				t.Errorf("response %d carries the files back (%q)", i, s)
			}
		}
	}
	// Both messages arrived, and the search finds them where they do come
	// back: a task read with its history.
	tr, err := store.Load(ctx, "files")
	if err != nil {
		t.Fatal(err)
	}
	texts := 0
	for _, item := range tr {
		if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleUser {
			texts += strings.Count(strings.Join(contents(m.Content), ""), "input_text file \"a.txt\"")
		}
	}
	if texts != 2 {
		t.Errorf("the text file arrived %d times, want 2", texts)
	}
	if _, err := client.GetTask(ctx, &a2a.TaskQueryParams{ID: info.TaskID}); err != nil {
		t.Fatal(err)
	}
	if all := wire.read(); !strings.Contains(all[len(all)-1], sent[1]) {
		t.Error("the whole task carries no file: the search proves nothing")
	}
}
