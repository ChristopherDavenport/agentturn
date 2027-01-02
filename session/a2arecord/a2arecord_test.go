//go:build unix

package a2arecord_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentsession/cas"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/agentturn/session"
	"github.com/ChristopherDavenport/agentturn/session/a2arecord"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
)

// model calls the tools calls names, once a conversation, and then says done. Each
// request's words, the user's and the calls' outputs, go to read, and with let it
// is answered when let has a value.
type model struct {
	calls []string
	args  string
	read  chan []string
	let   chan struct{}
	// hang, when set, is closed once the calls are streamed, and the
	// response goes on until its request is given up.
	hang chan struct{}
}

func newModel(calls ...string) model {
	return model{calls: calls, args: `{}`, read: make(chan []string, 16)}
}

func (m model) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	var said []string
	called := len(m.calls) == 0
	for _, it := range req.Input {
		switch it := it.(type) {
		case *openresponses.Message:
			if it.Role == openresponses.RoleUser || it.Role == openresponses.RoleDeveloper {
				said = append(said, it.Text())
			}
		case *openresponses.FunctionCallOutput:
			called = true
			said = append(said, it.Output.Text)
		}
	}
	m.read <- said
	if m.let != nil {
		select {
		case <-m.let:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	e := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if !called {
		for _, name := range m.calls {
			w, err := e.FunctionCall("call-"+name, name)
			if err != nil {
				return err
			}
			if err := errors.Join(w.Arguments(m.args), w.Close()); err != nil {
				return err
			}
		}
		if m.hang != nil {
			// Opening one more item returns once the calls before it
			// have been taken: events are delivered one at a time.
			if _, err := e.FunctionCall("call-late", "late"); err != nil {
				return err
			}
			close(m.hang)
			<-ctx.Done()
			return ctx.Err()
		}
		return e.Complete()
	}
	w, err := e.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	return errors.Join(w.Text("done"), w.Close(), e.Complete())
}

// place is where a server keeps what outlives it.
type place struct{ sessions, conversations string }

func newPlace(t *testing.T) place {
	dir := t.TempDir()
	return place{filepath.Join(dir, "sessions"), filepath.Join(dir, "conversations")}
}

// asKilled is a copy of p as it is now: what a server killed at this moment leaves.
func (p place) asKilled(t *testing.T) place {
	t.Helper()
	left := newPlace(t)
	must(t, os.CopyFS(left.sessions, os.DirFS(p.sessions)))
	must(t, os.CopyFS(left.conversations, os.DirFS(p.conversations)))
	return left
}

// served is an agent served in a place, for alice.
type served struct {
	t             *testing.T
	sessions      *cas.Store
	conversations *fronta2a.FileStore
	client        *a2aclient.Client
	// recovered is what Recover said before anything was served.
	recovered error
	// stop ends the server and lets go of the place, as a program at its end does.
	stop func()
}

func start(t *testing.T, p place, m agentturn.Model, tools ...agenttool.Tool) *served {
	t.Helper()
	s := &served{t: t}
	var err error
	s.sessions, err = cas.Open(p.sessions)
	must(t, err)
	s.conversations, err = fronta2a.OpenFileStore(p.conversations)
	must(t, err)
	s.recovered = a2arecord.Recover(t.Context(), s.sessions, s.conversations)
	srv, err := fronta2a.NewServer(agentturn.Config{Name: "helper", Model: m, ModelName: "m", Tools: tools}, fronta2a.ServerOptions{Version: "1.0"},
		fronta2a.WithAuthenticator(fronta2a.Authenticator{
			Name: "alice", Scheme: a2a.HTTPAuthSecurityScheme{Scheme: "Bearer"},
			Principal: func(*http.Request) (string, error) { return "alice", nil },
		}),
		fronta2a.WithConversationStore(s.conversations),
		fronta2a.WithRecorderFor(s.record),
	)
	must(t, err)
	mux := http.NewServeMux()
	srv.Mount(mux)
	web := httptest.NewServer(mux)
	s.client, err = a2aclient.NewFromEndpoints(t.Context(), []a2a.AgentInterface{{Transport: a2a.TransportProtocolJSONRPC, URL: web.URL + fronta2a.ServerPath}})
	must(t, err)
	s.stop = sync.OnceFunc(func() {
		if err := srv.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("closing the server: %v", err)
		}
		web.Close()
		must(t, s.conversations.Close())
		must(t, s.sessions.Close())
	})
	t.Cleanup(s.stop)
	return s
}

// record records a conversation in a session of its own, as a program that serves
// does.
func (s *served) record(ctx context.Context, conversation string, a *agentturn.Agent) (context.Context, func(), error) {
	id, err := s.conversations.Session(conversation)
	if err != nil {
		return nil, nil, err
	}
	var rec *session.Recorder
	if id != "" {
		rec, _, err = session.Resume(ctx, s.sessions, id)
	} else if rec, _, err = session.Start(ctx, s.sessions, agentsession.Header{CWD: "/work"}); err == nil {
		err = s.conversations.SetSession(conversation, rec.SessionID())
	}
	if err != nil {
		return nil, nil, err
	}
	detach := rec.Attach(a)
	return ctx, func() {
		detach()
		_ = s.sessions.Release(rec.SessionID())
	}, nil
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func say(conversation, text string) *a2a.Message {
	msg := a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: text})
	msg.ContextID = conversation
	return msg
}

// send sends msg and returns its task, once it is over or waits on its caller with
// wait, at once without.
func (s *served) send(msg *a2a.Message, wait bool) *a2a.Task {
	s.t.Helper()
	res, err := s.client.SendMessage(s.t.Context(), &a2a.MessageSendParams{Message: msg, Config: &a2a.MessageSendConfig{Blocking: &wait}})
	must(s.t, err)
	return res.(*a2a.Task)
}

// session is the ID of the session that records the conversation.
func (s *served) session(conversation string) string {
	s.t.Helper()
	id, err := s.conversations.Session(conversation)
	must(s.t, err)
	if id == "" {
		s.t.Fatalf("no session records conversation %q", conversation)
	}
	return id
}

// cut is what a server killed in the middle of a call of conversation c leaves, and
// the session that records the conversation.
func cut(t *testing.T) (place, string) {
	t.Helper()
	p := newPlace(t)
	running, end := make(chan struct{}), make(chan struct{})
	work := agenttool.New("work", "works", func(context.Context, struct{}) (string, error) {
		close(running)
		<-end
		return "worked", nil
	})
	s := start(t, p, newModel("work"), work)
	defer s.stop()
	defer close(end)
	s.send(say("c", "start"), false)
	<-running
	return p.asKilled(t), s.session("c")
}

// next is what the model reads when conversation c goes on in p, and what Recover
// said before.
func next(t *testing.T, p place) ([]string, error) {
	t.Helper()
	m := newModel()
	s := start(t, p, m)
	defer s.stop()
	s.send(say("c", "and now"), true)
	return <-m.read, s.recovered
}

// A conversation whose turn a kill cut goes on from it: the model reads the message
// and that its call was cut, and not that it did not run.
func TestRecoverGoesOnFromATurnThatWasCut(t *testing.T) {
	t.Parallel()
	p, id := cut(t)
	s := start(t, p, newModel())
	other, err := cas.Open(p.sessions)
	must(t, err)
	if _, err := other.Open(t.Context(), id); err != nil || s.recovered != nil {
		t.Errorf("Recover = %v and holds the session: %v", s.recovered, err)
	}
	must(t, other.Close())
	s.stop()
	for _, want := range [][]string{{"start", a2arecord.CutText, "and now"}, {"start", a2arecord.CutText, "and now", "and now"}} {
		if got, err := next(t, p); err != nil || !slices.Equal(got, want) {
			t.Errorf("the model reads %q, %v; want %q", got, err, want)
		}
	}
}

// A turn a kill cut while its response was being streamed: the model reads, after
// the calls' outputs, that it may have asked for more.
func TestRecoverSaysAResponseWasCutOff(t *testing.T) {
	t.Parallel()
	p := newPlace(t)
	m := newModel("work", "more")
	m.hang = make(chan struct{})
	s := start(t, p, m)
	s.send(say("c", "start"), false)
	<-m.hang
	left := p.asKilled(t)
	s.stop()
	const note = "The response that made these calls was cut off as it was being written. It may have asked for more calls than these; no such further call ran. Call again what is still needed."
	want := []string{"start", a2arecord.CutText, a2arecord.CutText, note, "and now"}
	if got, err := next(t, left); err != nil || !slices.Equal(got, want) {
		t.Errorf("the model reads %q, %v; want %q", got, err, want)
	}
}

// A session another process has open is left alone, and tried again.
func TestRecoverTriesAHeldSessionAgain(t *testing.T) {
	t.Parallel()
	p, id := cut(t)
	theirs, err := cas.Open(p.sessions)
	must(t, err)
	defer theirs.Close()
	_, err = theirs.Open(t.Context(), id)
	must(t, err)
	s := start(t, p, newModel())
	if s.recovered == nil || !strings.Contains(s.recovered.Error(), `"c"`) {
		t.Errorf("Recover = %v, want that conversation c could not be done", s.recovered)
	}
	s.stop()
	must(t, theirs.Release(id))
	if got, err := next(t, p); err != nil || len(got) != 3 || got[0] != "start" {
		t.Errorf("once free the model reads %q, %v; want the cut turn first", got, err)
	}
}

// A session holds a caller's whole conversation, so one that anyone else ran in is
// left alone, said once: a person who resumed it, whether their run ended or was
// cut itself. The agent's own runs, for a late result or an event, are part of the
// conversation.
func TestRecoverTakesACallersRunsAlone(t *testing.T) {
	t.Parallel()
	const theirs = "in between"
	const (
		midCall = iota // the caller's next run is cut in a call
		early          // and before its first request, which leaves all of the record in it
		itself         // the run between is what is cut
	)
	person := agentturn.Trigger{Kind: agentturn.TriggerHuman}
	for _, tc := range []struct {
		name    string
		trigger agentturn.Trigger
		cut     int
		taken   bool
	}{
		{name: "a person's", trigger: person, cut: midCall},
		{name: "a person's, then the caller cut early", trigger: person, cut: early},
		{name: "a person's, cut itself", trigger: person, cut: itself},
		{name: "another caller's", trigger: agentturn.Trigger{Kind: agentturn.TriggerA2A, Ref: "bob"}, cut: early},
		{name: "nobody's", cut: early},
		{name: "a late result's", trigger: agentturn.CalleeTrigger("call-1", ""), cut: early, taken: true},
		{name: "an event's", trigger: agentturn.Trigger{Kind: agentturn.TriggerSourceEvent, Ref: "e1"}, cut: early, taken: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := newPlace(t)
			first := start(t, p, newModel())
			first.send(say("c", "start"), true)
			id := first.session("c")
			first.stop()

			switch tc.cut {
			case midCall:
				ranIn(t, p, id, tc.trigger, theirs)
				running, end := make(chan struct{}), make(chan struct{})
				work := agenttool.New("work", "works", func(context.Context, struct{}) (string, error) {
					close(running)
					<-end
					return "worked", nil
				})
				second := start(t, p, newModel("work"), work)
				second.send(say("c", "go on"), false)
				<-running
				left := p.asKilled(t)
				close(end)
				second.stop()
				p = left
			case early:
				ranIn(t, p, id, tc.trigger, theirs)
				openRun(t, p, id, agentsession.Trigger{Kind: agentturn.TriggerA2A, Ref: "alice"})
			case itself:
				openRun(t, p, id, agentsession.Trigger{Kind: tc.trigger.Kind})
			}

			got, err := next(t, p)
			if tc.taken {
				if err != nil || !slices.Contains(got, theirs) {
					t.Errorf("the model reads %q, %v; want the record taken up", got, err)
				}
				return
			}
			if slices.Contains(got, theirs) || slices.Contains(got, a2arecord.CutText) {
				t.Errorf("the model reads %q; want the conversation as it was kept", got)
			}
			if text := fmt.Sprint(err); !strings.Contains(text, `"c"`) || !strings.Contains(text, "not its caller's") {
				t.Errorf("Recover = %v, want conversation c named", err)
			}
			if _, err := next(t, p); err != nil {
				t.Errorf("Recover says it again: %v", err)
			}
		})
	}
}

// ranIn has an agent that holds what the session id of p does run one turn in it,
// under trigger, told text.
func ranIn(t *testing.T, p place, id string, trigger agentturn.Trigger, text string) {
	t.Helper()
	sessions, err := cas.Open(p.sessions)
	must(t, err)
	rec, sess, err := session.Resume(t.Context(), sessions, id)
	must(t, err)
	held, err := session.Transcript(sess, rec.ReadOptions()...)
	must(t, err)
	a := agentturn.New(agentturn.Config{Model: newModel(), ModelName: "m"}, agentturn.WithTranscript(agentturn.Transcript(held)))
	detach := rec.Attach(a)
	_, err = a.Prompt(agentturn.ContextWithTrigger(t.Context(), trigger), openresponses.UserText(text))
	must(t, err)
	detach()
	must(t, sessions.Close())
}

// openRun leaves p as a program killed just after a run under trigger started in
// the session id, for a task of conversation c.
func openRun(t *testing.T, p place, id string, trigger agentsession.Trigger) {
	t.Helper()
	sessions, err := cas.Open(p.sessions)
	must(t, err)
	_, err = sessions.Open(t.Context(), id)
	must(t, err)
	run := agentsession.NewRunStart("cut", "input", "")
	run.Trigger = &trigger
	_, err = sessions.Append(t.Context(), id, run)
	must(t, err)
	must(t, sessions.Close())
	conversations, err := fronta2a.OpenFileStore(p.conversations)
	must(t, err)
	_, err = conversations.Tasks().Save(t.Context(), &a2a.Task{ID: "cut", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}, nil, nil, 0)
	must(t, err)
	must(t, conversations.Close())
}

// A conversation whose session was deleted has no turn to go on from, which is said
// once and not at every start. A program told to stop as it starts asks nothing, and
// leaves the conversation for the next.
func TestRecoverSaysOnceThatASessionIsGone(t *testing.T) {
	t.Parallel()
	sessions, err := cas.Open(filepath.Join(t.TempDir(), "sessions"))
	must(t, err)
	defer sessions.Close()
	conversations, err := fronta2a.OpenFileStore(filepath.Join(t.TempDir(), "conversations"))
	must(t, err)
	defer conversations.Close()
	must(t, conversations.SetSession("c", agentsession.NewSessionID()))
	_, err = conversations.Tasks().Save(t.Context(), &a2a.Task{ID: "t", ContextID: "c", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}, nil, nil, 0)
	must(t, err)
	stopped, stop := context.WithCancel(t.Context())
	stop()
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{{stopped, context.Canceled}, {t.Context(), agentsession.ErrNoSession}, {t.Context(), nil}} {
		if err := a2arecord.Recover(tc.ctx, sessions, conversations); !errors.Is(err, tc.want) {
			t.Errorf("Recover = %v, want %v", err, tc.want)
		}
	}
}
