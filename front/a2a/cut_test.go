package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

const (
	// neverRan is what a call cut before it reached its tool is answered with.
	neverRan = "Error: this call was cut off before it reached its tool; it did not run."
	// cutNote is what the loop says behind the calls of a response cut off.
	cutNote = "The response that made these calls was cut off as it was being written. It may have asked for more calls than these; no such further call ran. Call again what is still needed."
)

// unknown is what a call cut after its hand-off is answered with.
func unknown() string { return agentturn.OutcomeUnknown("").Output.Output.Text }

// cuts calls each of calls in its first response, which fails after them when
// broken, and answers done from then on.
type cuts struct {
	calls  []string
	broken bool

	mu   sync.Mutex
	read []openresponses.Items
}

func (m *cuts) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.mu.Lock()
	first := len(m.read) == 0
	m.read = append(m.read, slices.Clone(req.Input))
	m.mu.Unlock()
	e := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if first {
		for _, name := range m.calls {
			w, err := e.FunctionCall("call-"+name, name)
			if err != nil {
				return err
			}
			if err := errors.Join(w.Arguments(`{}`), w.Close()); err != nil {
				return err
			}
		}
		if m.broken {
			return errors.New("the stream broke")
		}
		return e.Complete()
	}
	w, err := e.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	return errors.Join(w.Text("done"), w.Close(), e.Complete())
}

func (m *cuts) last() openresponses.Items {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.read[len(m.read)-1]
}

// shape lists items by what they say.
func shape(items openresponses.Items) []string {
	var out []string
	for _, item := range items {
		switch v := item.(type) {
		case *openresponses.Message:
			if v.Text() == cutNote {
				out = append(out, "note")
				continue
			}
			out = append(out, string(v.Role)+": "+v.Text())
		case *openresponses.FunctionCall:
			out = append(out, "call "+v.CallID)
		case *openresponses.FunctionCallOutput:
			out = append(out, "output "+v.CallID+": "+v.Output.Text)
		default:
			out = append(out, item.ItemType())
		}
	}
	return out
}

// cutCase is one way a run leaves calls without an output.
type cutCase struct {
	name   string
	calls  []string
	broken bool
	// before holds the run in BeforeToolCall, so the abort lands before the
	// hand-off; otherwise it is the tool that holds it.
	before bool
	// want is the conversation after the cut run.
	want []string
}

func cutCases() []cutCase {
	return []cutCase{
		{name: "aborted after the hand-off", calls: []string{"work"},
			want: []string{"user: start", "call call-work", "output call-work: " + unknown()}},
		{name: "aborted before the hand-off", calls: []string{"work"}, before: true,
			want: []string{"user: start", "call call-work", "output call-work: " + neverRan}},
		{name: "a failed stream", calls: []string{"work", "more"}, broken: true,
			want: []string{"user: start", "call call-work", "call call-more",
				"output call-work: " + neverRan, "output call-more: " + neverRan, "note"}},
	}
}

// cutRig is a served agent whose first run is cut as its case says.
type cutRig struct {
	t       *testing.T
	tc      cutCase
	cfg     agentturn.Config
	model   *cuts
	store   *MemoryStore
	running chan struct{}
	// ran counts the tool's executions and asked the hook's calls.
	mu         sync.Mutex
	ran, asked int
}

func newCutRig(t *testing.T, tc cutCase, opts ...agenttool.Option) *cutRig {
	t.Helper()
	r := &cutRig{t: t, tc: tc, model: &cuts{calls: tc.calls, broken: tc.broken}, store: &MemoryStore{}, running: make(chan struct{})}
	started := sync.OnceFunc(func() { close(r.running) })
	work := agenttool.New("work", "works", func(ctx context.Context, _ struct{}) (string, error) {
		r.mu.Lock()
		r.ran++
		r.mu.Unlock()
		started()
		<-ctx.Done()
		return "", ctx.Err()
	}, opts...)
	r.cfg = agentturn.Config{Model: r.model, ModelName: "m", Tools: []agenttool.Tool{work},
		BeforeToolCall: func(ctx context.Context, _ agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			r.mu.Lock()
			r.asked++
			r.mu.Unlock()
			if tc.before {
				started()
				<-ctx.Done()
			}
			return nil, nil
		},
	}
	return r
}

func (r *cutRig) serve(opts ...Option) (*Executor, a2asrv.RequestHandler) {
	exec := New(r.cfg, append([]Option{WithConversationStore(r.store)}, opts...)...)
	return exec, a2asrv.NewHandler(exec)
}

// cut runs the first task to its end and returns it: failed for a broken
// stream, canceled otherwise.
func (r *cutRig) cut(h a2asrv.RequestHandler) *a2a.Task {
	r.t.Helper()
	if r.tc.broken {
		task := sendTask(r.t, h, userMessage("start"))
		if task.Status.State != a2a.TaskStateFailed {
			r.t.Fatalf("task = %s (%s), want failed", task.Status.State, taskText(task))
		}
		return task
	}
	wait := false
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("start"), Config: &a2a.MessageSendConfig{Blocking: &wait}})
	if err != nil {
		r.t.Fatal(err)
	}
	first := res.(*a2a.Task)
	r.await(r.running, "the call")
	task, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: first.ID})
	if err != nil {
		r.t.Fatal(err)
	}
	if task.Status.State != a2a.TaskStateCanceled {
		r.t.Fatalf("task = %s (%s), want canceled", task.Status.State, taskText(task))
	}
	return task
}

func (r *cutRig) await(c <-chan struct{}, what string) {
	r.t.Helper()
	select {
	case <-c:
	case <-time.After(10 * time.Second):
		r.t.Fatalf("no %s", what)
	}
}

func (r *cutRig) stored(task *a2a.Task) []string {
	r.t.Helper()
	tr, err := r.store.Load(context.Background(), task.ContextID)
	if err != nil {
		r.t.Fatal(err)
	}
	return shape(openresponses.Items(tr))
}

// next sends the conversation's next message and returns what the model read.
func (r *cutRig) next(h a2asrv.RequestHandler, task *a2a.Task) []string {
	r.t.Helper()
	msg := userMessage("again")
	msg.ContextID = task.ContextID
	if got := sendTask(r.t, h, msg); got.Status.State != a2a.TaskStateCompleted {
		r.t.Fatalf("the next task = %s (%s)", got.Status.State, taskText(got))
	}
	return shape(r.model.last())
}

// itemLog is a record of every run of an agent: each item as it was
// appended, and who decided each output.
type itemLog struct {
	mu    sync.Mutex
	items openresponses.Items
	by    []string
	runs  int
}

func (l *itemLog) attach(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
	return ctx, a.Subscribe(func(ctx context.Context, ev agentturn.Event) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		switch ev := ev.(type) {
		case *agentturn.RunStart:
			l.runs++
		case *agentturn.ItemEnd:
			l.items = append(l.items, ev.Item)
			if out, ok := ev.Item.(*openresponses.FunctionCallOutput); ok {
				l.by = append(l.by, agentturn.DeciderFromContext(ctx, out.CallID))
			}
		}
		return nil
	}), nil
}

// A call a failed or aborted run left without an output is kept in the
// conversation with an output that says what is known, the notes waiting on
// it behind the outputs, and the record holds the same.
func TestACutRunsCallsAreAnswered(t *testing.T) {
	for _, tc := range cutCases() {
		for _, recorded := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, recorded %v", tc.name, recorded), func(t *testing.T) {
				rig := newCutRig(t, tc)
				log := &itemLog{}
				var opts []Option
				if recorded {
					opts = append(opts, WithRecorderFor(log.attach))
				}
				_, h := rig.serve(opts...)
				task := rig.cut(h)
				if got := rig.stored(task); !slices.Equal(got, tc.want) {
					t.Fatalf("the conversation is\n%q\nwant\n%q", got, tc.want)
				}
				if recorded {
					log.mu.Lock()
					got, by := shape(log.items), slices.Clone(log.by)
					log.mu.Unlock()
					if !slices.Equal(got, tc.want) {
						t.Errorf("the record holds\n%q\nwant\n%q", got, tc.want)
					}
					if want := slices.Repeat([]string{"policy"}, len(tc.calls)); !slices.Equal(by, want) {
						t.Errorf("the outputs were decided by %q, want %q", by, want)
					}
				}
				want := append(slices.Clone(tc.want), "user: again")
				if got := rig.next(h, task); !slices.Equal(got, want) {
					t.Errorf("the model reads\n%q\nwant\n%q", got, want)
				}
			})
		}
	}
}

// The run that answers a cut run's calls is no part of what the caller is
// told: the stream ends at the cut run's status, which the task keeps.
func TestNothingOfTheAnswersReachesTheCaller(t *testing.T) {
	for _, tc := range cutCases() {
		t.Run(tc.name, func(t *testing.T) {
			rig := newCutRig(t, tc)
			log := &itemLog{}
			_, h := rig.serve(WithRecorderFor(log.attach))
			var said []string
			var id a2a.TaskID
			named := make(chan a2a.TaskID, 1)
			canceled := make(chan error, 1)
			if !tc.broken {
				go func() {
					id := <-named
					<-rig.running
					_, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: id})
					canceled <- err
				}()
			}
			for ev, err := range h.OnSendMessageStream(context.Background(), &a2a.MessageSendParams{Message: userMessage("start")}) {
				if err != nil {
					t.Fatal(err)
				}
				switch ev := ev.(type) {
				case *a2a.Task:
					id = ev.ID
					said = append(said, "task "+string(ev.Status.State))
				case *a2a.TaskStatusUpdateEvent:
					id = ev.TaskID
					line := "status " + string(ev.Status.State)
					if m := ev.Status.Message; m != nil {
						line += ": " + partsText(m.Parts)
					}
					said = append(said, line)
				case *a2a.TaskArtifactUpdateEvent:
					said = append(said, "artifact: "+partsText(ev.Artifact.Parts))
				case *a2a.Message:
					said = append(said, "message: "+partsText(ev.Parts))
				}
				if id != "" && len(said) == 1 {
					named <- id
				}
			}
			final := "status failed: "
			if !tc.broken {
				final = "status canceled"
				if err := <-canceled; err != nil {
					t.Fatal(err)
				}
			}
			for i, line := range said {
				if strings.Contains(line, "cut off") && !strings.Contains(line, "the stream broke") || strings.HasPrefix(line, "artifact") || strings.HasPrefix(line, "message") {
					t.Errorf("the caller was told %q", said)
				}
				if last := i == len(said)-1; last != strings.HasPrefix(line, final) {
					t.Errorf("the stream is %q, want it to end at %q and say it once", said, final)
				}
			}
			if tc.broken && !strings.Contains(said[len(said)-1], "the stream broke") {
				t.Errorf("the task ended %q, want the stream's error", said[len(said)-1])
			}
			task, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: id})
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range append(task.History, task.Status.Message) {
				if m != nil && m.Role == a2a.MessageRoleAgent && strings.Contains(partsText(m.Parts), "did not run") {
					t.Errorf("the task holds %q", partsText(m.Parts))
				}
			}
		})
	}
}

// Answering a cut run's calls asks no hook and runs no tool, one safe or
// keyed to run again among them.
func TestACutRunsCallsAreNotRunAgain(t *testing.T) {
	for name, replay := range map[string]agenttool.Replay{"safe": agenttool.ReplaySafe, "keyed": agenttool.ReplayKeyed} {
		t.Run(name, func(t *testing.T) {
			rig := newCutRig(t, cutCases()[0], agenttool.WithReplay(func(context.Context, json.RawMessage) agenttool.Replay { return replay }))
			released := 0
			rig.cfg.BeforeRelease = func(_ context.Context, _ *agentturn.RunEnd, answers []agentturn.Answer) ([]agentturn.Answer, func(*agentturn.RunEnd), error) {
				released++
				return answers, nil, nil
			}
			_, h := rig.serve()
			task := rig.cut(h)
			if got := rig.stored(task); !slices.Equal(got, rig.tc.want) {
				t.Fatalf("the conversation is %q", got)
			}
			rig.mu.Lock()
			defer rig.mu.Unlock()
			if rig.ran != 1 || rig.asked != 1 || released != 0 {
				t.Errorf("the tool ran %d times, BeforeToolCall %d and BeforeRelease %d; want 1, 1, 0", rig.ran, rig.asked, released)
			}
		})
	}
}

// A message that comes while a cut run's calls are being answered finds the
// conversation held, and the next one reads the outputs.
func TestAMessageWhileCutCallsAreAnswered(t *testing.T) {
	rig := newCutRig(t, cutCases()[2])
	entered, release := make(chan struct{}), make(chan struct{})
	var runs int
	_, h := rig.serve(WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
		return ctx, a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
			if _, ok := ev.(*agentturn.RunStart); ok {
				if runs++; runs == 2 {
					close(entered)
					<-release
				}
			}
			return nil
		}), nil
	}))
	first := userMessage("start")
	first.ContextID = "c"
	done := make(chan *a2a.Task, 1)
	go func() {
		res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: first})
		if err != nil {
			t.Error(err)
		}
		task, _ := res.(*a2a.Task)
		done <- task
	}()
	rig.await(entered, "run that answers the cut calls")
	msg := userMessage("again")
	msg.ContextID = "c"
	if _, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: msg}); !errors.Is(err, ErrConversationBusy) {
		t.Errorf("a message meanwhile got %v, want %v", err, ErrConversationBusy)
	}
	close(release)
	task := <-done
	want := append(slices.Clone(rig.tc.want), "user: again")
	if got := rig.next(h, task); !slices.Equal(got, want) {
		t.Errorf("the model reads\n%q\nwant\n%q", got, want)
	}
}

// A record that refuses writes fails the task with what the cut run ran into,
// is asked once more and no further, and the conversation keeps the call
// answered.
func TestCutCallsOverARecordThatRefuses(t *testing.T) {
	rig := newCutRig(t, cutCases()[1])
	rig.model.calls = []string{"work"}
	var mu sync.Mutex
	refused, runs := 0, 0
	_, h := rig.serve(WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
		return ctx, a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
			mu.Lock()
			defer mu.Unlock()
			if _, ok := ev.(*agentturn.RunStart); ok {
				runs++
			}
			if end, ok := ev.(*agentturn.ItemEnd); refused == 0 && (!ok || !isCall(end.Item)) {
				return nil
			}
			switch refused++; {
			case runs > 1:
				return errors.New("refused the answers")
			case refused == 1:
				return errors.New("first refusal")
			}
			return errors.New("later refusal")
		}), nil
	}))
	task := sendTask(t, h, userMessage("start"))
	if text := taskText(task); task.Status.State != a2a.TaskStateFailed || !strings.Contains(text, "first refusal") || strings.Contains(text, "refused the answers") {
		t.Errorf("task = %s (%s), want failed with the run's first refusal", task.Status.State, text)
	}
	// The stream was cut, so the note follows the output.
	want := append(slices.Clone(rig.tc.want), "note")
	if got := rig.stored(task); !slices.Equal(got, want) {
		t.Errorf("the conversation is\n%q\nwant\n%q", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	if runs != 2 {
		t.Errorf("%d runs started, want the task's and one to answer its call", runs)
	}
}

func isCall(item openresponses.Item) bool {
	_, ok := item.(*openresponses.FunctionCall)
	return ok
}
