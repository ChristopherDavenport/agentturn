//go:build unix

package a2arecord_test

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentsession/cas"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/agentturn/session"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

const (
	neverRan = "Error: this call was cut off before it reached its tool; it did not run."
	cutNote  = "The response that made these calls was cut off as it was being written. It may have asked for more calls than these; no such further call ran. Call again what is still needed."
)

// cutsOnce calls each of calls in its first response, which fails after them when
// broken, and answers done from then on.
type cutsOnce struct {
	calls  []string
	broken bool

	mu   sync.Mutex
	read []openresponses.Items
}

func (m *cutsOnce) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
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

// kept is a served agent whose record is a session.
type kept struct {
	t             *testing.T
	sessions      *cas.Store
	conversations *fronta2a.MemoryStore
	handler       a2asrv.RequestHandler
	model         *cutsOnce
	running       chan struct{}

	mu  sync.Mutex
	id  string
	rec *session.Recorder
}

// keep serves an agent with the tool work, which runs until it is cut, and
// whose BeforeToolCall holds the call until the cut when before is set.
func keep(t *testing.T, before bool, model *cutsOnce, opts ...fronta2a.Option) *kept {
	t.Helper()
	sessions, err := cas.Open(t.TempDir())
	must(t, err)
	t.Cleanup(func() { _ = sessions.Close() })
	k := &kept{t: t, sessions: sessions, conversations: &fronta2a.MemoryStore{}, model: model, running: make(chan struct{})}
	started := sync.OnceFunc(func() { close(k.running) })
	work := agenttool.New("work", "works", func(ctx context.Context, _ struct{}) (string, error) {
		started()
		<-ctx.Done()
		return "", ctx.Err()
	})
	cfg := agentturn.Config{Name: "helper", Model: model, ModelName: "m", Tools: []agenttool.Tool{work}}
	if before {
		cfg.BeforeToolCall = func(ctx context.Context, _ agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			started()
			<-ctx.Done()
			return nil, nil
		}
	}
	exec := fronta2a.New(cfg, append([]fronta2a.Option{
		fronta2a.WithConversationStore(k.conversations),
		fronta2a.WithRecorderFor(k.record),
		fronta2a.WithAuthenticator(fronta2a.Authenticator{
			Name: "alice", Scheme: a2a.HTTPAuthSecurityScheme{Scheme: "Bearer"},
			Principal: func(*http.Request) (string, error) { return "alice", nil },
		}),
	}, opts...)...)
	k.handler = exec.RequestHandler()
	return k
}

func (k *kept) record(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	var rec *session.Recorder
	var err error
	if k.id != "" {
		rec, _, err = session.Resume(ctx, k.sessions, k.id)
	} else if rec, _, err = session.Start(ctx, k.sessions, agentsession.Header{}); err == nil {
		k.id = rec.SessionID()
	}
	if err != nil {
		return nil, nil, err
	}
	k.rec = rec
	detach := rec.Attach(a)
	return fronta2a.ContextWithRedeliverer(ctx, rec), func() {
		detach()
		_ = k.sessions.Release(rec.SessionID())
	}, nil
}

func (k *kept) send(msg *a2a.Message, wait bool) *a2a.Task {
	k.t.Helper()
	res, err := k.handler.OnSendMessage(k.t.Context(), &a2a.MessageSendParams{Message: msg, Config: &a2a.MessageSendConfig{Blocking: &wait}})
	must(k.t, err)
	return res.(*a2a.Task)
}

func (k *kept) await() {
	k.t.Helper()
	select {
	case <-k.running:
	case <-time.After(10 * time.Second):
		k.t.Fatal("the call never started")
	}
}

func (k *kept) cancel(task *a2a.Task) {
	k.t.Helper()
	got, err := k.handler.OnCancelTask(k.t.Context(), &a2a.TaskIDParams{ID: task.ID})
	must(k.t, err)
	if got.Status.State != a2a.TaskStateCanceled {
		k.t.Fatalf("task = %s", got.Status.State)
	}
}

// onRecord is the conversation as the session has it, and the session.
func (k *kept) onRecord() ([]string, *agentsession.Session) {
	k.t.Helper()
	s, err := k.sessions.Open(k.t.Context(), k.id)
	must(k.t, err)
	items, _, _, err := session.TranscriptMarks(s)
	must(k.t, err)
	return shape(items), s
}

// The outputs a cut run's calls are answered with are on the record, once, as
// items, decided by no person, so a conversation read from it says what the
// server's does.
func TestTheRecordHoldsWhatACutRunsCallsWereAnsweredWith(t *testing.T) {
	t.Parallel()
	unknown := agentturn.OutcomeUnknown("").Output.Output.Text
	for _, tc := range []struct {
		name           string
		calls          []string
		broken, before bool
		verdict        string
		want           []string
	}{
		{name: "aborted after the hand-off", calls: []string{"work"}, verdict: agentsession.VerdictAnswer,
			want: []string{"user: start", "call call-work", "output call-work: " + unknown}},
		{name: "aborted before the hand-off", calls: []string{"work"}, before: true, verdict: agentsession.VerdictReject,
			want: []string{"user: start", "call call-work", "output call-work: " + neverRan}},
		{name: "a failed stream", calls: []string{"work", "more"}, broken: true, verdict: agentsession.VerdictReject,
			want: []string{"user: start", "call call-work", "call call-more",
				"output call-work: " + neverRan, "output call-more: " + neverRan, "note"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			k := keep(t, tc.before, &cutsOnce{calls: tc.calls, broken: tc.broken})
			first := say("c", "start")
			if tc.broken {
				if task := k.send(first, true); task.Status.State != a2a.TaskStateFailed {
					t.Fatalf("task = %s", task.Status.State)
				}
			} else {
				task := k.send(first, false)
				k.await()
				k.cancel(task)
			}
			stored, err := k.conversations.Load(t.Context(), "c")
			must(t, err)
			if got := shape(openresponses.Items(stored)); !slices.Equal(got, tc.want) {
				t.Fatalf("the conversation is\n%q\nwant\n%q", got, tc.want)
			}
			got, s := k.onRecord()
			if !slices.Equal(got, tc.want) {
				t.Errorf("the record holds\n%q\nwant\n%q", got, tc.want)
			}
			if pending, err := session.Pending(s); err != nil || len(pending) != 0 {
				t.Errorf("pending on the record: %d, %v", len(pending), err)
			}
			var decided []string
			for _, e := range s.Path(s.Leaf()) {
				if d, ok := e.(*agentsession.DecisionEntry); ok {
					decided = append(decided, d.Verdict+" by "+d.By)
				}
			}
			if want := slices.Repeat([]string{tc.verdict + " by " + agentsession.ByPolicy}, len(tc.calls)); !slices.Equal(decided, want) {
				t.Errorf("the record's decisions are %q, want %q", decided, want)
			}
			must(t, k.sessions.Release(k.id))
			k.send(say("c", "again"), true)
			want := append(slices.Clone(tc.want), "user: again")
			if got := shape(k.model.read[len(k.model.read)-1]); !slices.Equal(got, want) {
				t.Errorf("the model reads\n%q\nwant\n%q", got, want)
			}
			// The settings recorded next leave nothing of it out.
			if got, _ := k.onRecord(); !slices.Equal(got, append(want, "assistant: done")) {
				t.Errorf("the record then holds\n%q", got)
			}
		})
	}
}

// A steer still queued when a run is cut is not taken by the run that answers
// the calls: the record owes it, and hands it on once.
func TestASteerQueuedInACutRunIsHandedOnOnce(t *testing.T) {
	t.Parallel()
	k := keep(t, false, &cutsOnce{calls: []string{"work"}}, fronta2a.WithDeliverWhileBusy())
	task := k.send(say("c", "start"), false)
	k.await()
	steer := say("c", "and also")
	steer.TaskID = task.ID
	// Not blocking: a blocking send waits for the task.
	k.send(steer, false)
	k.cancel(task)
	stored, err := k.conversations.Load(t.Context(), "c")
	must(t, err)
	if got := shape(openresponses.Items(stored)); slices.ContainsFunc(got, func(s string) bool { return strings.Contains(s, "and also") }) {
		t.Errorf("the conversation took the steer: %q", got)
	}
	rec, s, err := session.Resume(t.Context(), k.sessions, k.id)
	must(t, err)
	items, err := session.Transcript(s)
	must(t, err)
	a := agentturn.New(agentturn.Config{Model: k.model, ModelName: "m"}, agentturn.WithTranscript(agentturn.Transcript(items)))
	defer rec.Attach(a)()
	if n, _ := rec.Requeue(t.Context(), a); n != 1 {
		t.Errorf("the record hands on %d inputs, want the steer", n)
	}
}

// A record closed while calls run fails the run with that, and the run that
// answers the call it cut fails on it too, once: the task says the first, and
// the conversation has an output for each call all the same.
func TestCutCallsWithAClosedRecorder(t *testing.T) {
	t.Parallel()
	sessions, err := cas.Open(t.TempDir())
	must(t, err)
	t.Cleanup(func() { _ = sessions.Close() })
	conversations := &fronta2a.MemoryStore{}
	var rec *session.Recorder
	runs := 0
	running := make(chan struct{})
	work := agenttool.New("work", "works", func(context.Context, struct{}) (string, error) {
		<-running
		rec.Close()
		return "worked", nil
	})
	more := agenttool.New("more", "works on", func(ctx context.Context, _ struct{}) (string, error) {
		close(running)
		<-ctx.Done()
		return "", ctx.Err()
	})
	exec := fronta2a.New(agentturn.Config{Model: &cutsOnce{calls: []string{"work", "more"}}, ModelName: "m", Tools: []agenttool.Tool{work, more}},
		fronta2a.WithConversationStore(conversations),
		fronta2a.WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
			if rec, _, err = session.Start(ctx, sessions, agentsession.Header{}); err != nil {
				return nil, nil, err
			}
			off := a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
				if _, ok := ev.(*agentturn.RunStart); ok {
					runs++
				}
				return nil
			})
			detach := rec.Attach(a)
			return ctx, func() { detach(); off() }, nil
		}),
	)
	res, err := exec.RequestHandler().OnSendMessage(t.Context(), &a2a.MessageSendParams{Message: say("c", "start")})
	must(t, err)
	task := res.(*a2a.Task)
	if task.Status.State != a2a.TaskStateFailed {
		t.Fatalf("task = %s", task.Status.State)
	}
	var said strings.Builder
	for _, p := range task.Status.Message.Parts {
		if tp, ok := p.(a2a.TextPart); ok {
			said.WriteString(tp.Text)
		}
	}
	if !strings.Contains(said.String(), session.ErrRecorderClosed.Error()) || runs > 2 {
		t.Errorf("task failed with %q after %d runs", said.String(), runs)
	}
	stored, err := conversations.Load(t.Context(), "c")
	must(t, err)
	got := shape(openresponses.Items(stored))
	want := []string{"user: start", "call call-work", "call call-more", "output call-work: worked",
		"output call-more: " + agentturn.OutcomeUnknown("").Output.Output.Text}
	if !slices.Equal(got, want) {
		t.Errorf("the conversation is\n%q\nwant\n%q", got, want)
	}
}
