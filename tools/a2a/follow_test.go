package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// This file follows the tasks of an A2A agent that is not front/a2a, over
// a connection the test can break.

// told is such an agent: its tasks say what the test tells them to.
type told struct {
	say     chan func(a2a.TaskInfoProvider) a2a.Event
	stop    chan struct{}
	cancels atomic.Int32
}

func (s *told) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(rc, a2a.TaskStateWorking, nil)); err != nil {
		return err
	}
	for {
		select {
		case f := <-s.say:
			ev := f(rc)
			if err := q.Write(ctx, ev); err != nil {
				return err
			}
			if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && st.Final {
				return nil
			}
		case <-ctx.Done():
			return nil
		case <-s.stop:
			return nil
		}
	}
}

func (s *told) Cancel(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	s.cancels.Add(1)
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

// lossy is the connection to the agent.
type lossy struct {
	next http.Handler
	mu   sync.Mutex
	drop context.CancelFunc // ends the stream in flight
	// junk ends a dropped stream with an error, not only its close.
	junk atomic.Bool
	// down fails every tasks/get, gone answers it task-not-found, deaf
	// fails every message/stream.
	down, gone, deaf atomic.Bool
	// hang leaves every tasks/get unanswered.
	hang atomic.Bool
	// gate, when set, holds every tasks/get until it is closed; asked is
	// the last task one named.
	gate  chan struct{}
	asked atomic.Value
	// script, when set, is all a message/stream says.
	script []a2a.Event
	// busy refuses that many answers on a task as a2a-go does while the
	// run that asked has not let go.
	busy, refused, gets atomic.Int32
}

func (l *lossy) cut() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.drop()
}

func (l *lossy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	var req struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params struct {
			ID      string `json:"id"`
			Message struct {
				TaskID string `json:"taskId"`
			} `json:"message"`
		} `json:"params"`
	}
	_ = json.Unmarshal(body, &req)
	fail := func(code int, data string) []byte {
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": code, "message": "no", "data": map[string]any{"error": data}}})
		return b
	}
	switch req.Method {
	case "message/stream":
		if l.deaf.Load() {
			http.Error(w, "deaf", http.StatusServiceUnavailable)
			return
		}
		if l.script != nil {
			w.Header().Set("Content-Type", "text/event-stream")
			for _, ev := range l.script {
				b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": ev})
				_, _ = w.Write(append(append([]byte("data: "), b...), "\n\n"...))
			}
			return
		}
		if req.Params.Message.TaskID != "" && l.busy.Add(-1) >= 0 {
			l.refused.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write(append(append([]byte("data: "), fail(-32603, "failed to execute: task execution is already in progress")...), "\n\n"...))
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		l.mu.Lock()
		l.drop = cancel
		l.mu.Unlock()
		l.next.ServeHTTP(w, r.WithContext(ctx))
		if l.junk.Load() && ctx.Err() != nil && r.Context().Err() == nil {
			_, _ = io.WriteString(w, "data: junk\n\n")
		}
		return
	case "tasks/get":
		l.asked.Store(req.Params.ID)
		l.gets.Add(1)
		if l.gate != nil {
			<-l.gate
		}
		if l.hang.Load() {
			<-r.Context().Done()
			return
		}
		if l.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		if l.gone.Load() {
			_, _ = w.Write(fail(-32001, "gone"))
			return
		}
	}
	l.next.ServeHTTP(w, r)
}

// following is one call to a told agent.
type following struct {
	t      *testing.T
	server a2asrv.RequestHandler
	agent  *told
	net    *lossy
	tool   *remote
	sink   *fakeSink
	cancel context.CancelFunc
	done   chan struct{}
	res    agenttool.Result
	err    error
	mu     sync.Mutex
	shown  string // the last progress text
}

func newFollowing(t *testing.T, opts ...Option) *following {
	t.Helper()
	agent := &told{say: make(chan func(a2a.TaskInfoProvider) a2a.Event), stop: make(chan struct{})}
	server := a2asrv.NewHandler(agent)
	net := &lossy{next: a2asrv.NewJSONRPCHandler(server), drop: func() {}}
	card := &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	expose(t, net, card)
	t.Cleanup(func() { close(agent.stop) })
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	tool := New(client, card, opts...).(*remote)
	tool.pollInterval, tool.reportQuiet = 5*time.Millisecond, 50*time.Millisecond
	return &following{t: t, server: server, agent: agent, net: net, tool: tool, sink: &fakeSink{}, done: make(chan struct{})}
}

var followArgs = json.RawMessage(`{"input":"go"}`)

// start makes the call as the work of a local task with an inbox, the call
// whose task is followed in the background.
func (f *following) start() *following {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	f.t.Cleanup(cancel)
	var local agenttool.LocalTasks
	_, err := local.Start(agenttool.ContextWithEvents(context.Background(), f.sink), func(tctx context.Context) (agenttool.Result, error) {
		cctx, stop := context.WithCancel(agenttool.ContextWithTasks(tctx, nil))
		defer stop()
		defer context.AfterFunc(ctx, stop)()
		f.res, f.err = f.tool.Execute(cctx, agenttool.Call{ID: "c1", Args: followArgs, OnUpdate: f.update})
		close(f.done)
		return f.res, f.err
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return f
}

// wait makes a call that takes no tasks and no events: it waits.
func (f *following) wait() *following {
	go func() {
		defer close(f.done)
		f.res, f.err = f.tool.Execute(context.Background(), agenttool.Call{ID: "c1", Args: followArgs, OnUpdate: f.update})
	}()
	return f
}

// hand makes the call where tasks are taken, with an inbox, and has the
// agent answer "one".
func (f *following) hand() *following {
	f.t.Helper()
	var local agenttool.LocalTasks
	ctx := agenttool.ContextWithEvents(agenttool.ContextWithTasks(context.Background(), &local), f.sink)
	go func() {
		defer close(f.done)
		f.res, f.err = f.tool.Execute(ctx, agenttool.Call{ID: "c1", Args: followArgs, OnUpdate: f.update})
	}()
	f.art("m1", "one")
	f.seen("one")
	return f
}

// handedBack is the task the call returned.
func (f *following) handedBack() agenttool.Task {
	f.t.Helper()
	if _, err := f.end(); err != nil || f.res.Task == nil || !strings.HasPrefix(f.res.Output.Text, "one") {
		f.t.Fatalf("result = %+v, %v, want the task handed back", f.res, err)
	}
	return f.res.Task
}

// found starts a task no call follows and finds it again, as a resumed
// session does.
func (f *following) found() agenttool.Task {
	f.t.Helper()
	sent, err := f.tool.client.SendMessage(context.Background(), &a2a.MessageSendParams{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "go"}),
		Config:  &a2a.MessageSendConfig{Blocking: new(bool)},
	})
	if err != nil {
		f.t.Fatal(err)
	}
	ctx := agenttool.ContextWithEvents(context.Background(), f.sink)
	task, err := f.tool.ResumeTask(ctx, agenttool.Background{ID: string(sent.TaskInfo().TaskID)})
	if err != nil {
		f.t.Fatal(err)
	}
	return task
}

func (f *following) update(r agenttool.Result) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shown = r.Output.Text
}

func (f *following) tell(ev func(a2a.TaskInfoProvider) a2a.Event) {
	f.t.Helper()
	select {
	case f.agent.say <- ev:
	case <-time.After(5 * time.Second):
		f.t.Fatal("the agent is not listening")
	}
}

func (f *following) art(id, text string) {
	f.tell(func(info a2a.TaskInfoProvider) a2a.Event {
		ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: text})
		ev.Artifact.ID = a2a.ArtifactID(id)
		return ev
	})
}

func (f *following) more(id, text string) {
	f.tell(func(info a2a.TaskInfoProvider) a2a.Event {
		return a2a.NewArtifactUpdateEvent(info, a2a.ArtifactID(id), a2a.TextPart{Text: text})
	})
}

func (f *following) status(state a2a.TaskState, text string, held bool) {
	f.tell(func(info a2a.TaskInfoProvider) a2a.Event {
		var msg *a2a.Message
		if text != "" {
			msg = a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: text})
			if held {
				msg.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
			}
		}
		ev := a2a.NewStatusUpdateEvent(info, state, msg)
		ev.Final = state != a2a.TaskStateWorking
		return ev
	})
}

func (f *following) complete() { f.status(a2a.TaskStateCompleted, "", false) }

func (f *following) reports() []string {
	var texts []string
	for _, ev := range f.sink.events() {
		var d struct{ Text string }
		_ = json.Unmarshal(ev.Data, &d)
		texts = append(texts, d.Text)
	}
	return texts
}

func (f *following) reported(want ...string) {
	f.t.Helper()
	waitFor(f.t, "the reports "+strings.Join(want, ", "), func() bool { return len(f.reports()) >= len(want) })
	if got := f.reports(); !slices.Equal(got, want) {
		f.t.Fatalf("reports = %q, want %q", got, want)
	}
}

func (f *following) seen(text string) {
	f.t.Helper()
	waitFor(f.t, "progress "+text, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return strings.Contains(f.shown, text)
	})
}

func (f *following) end() (string, error) {
	f.t.Helper()
	select {
	case <-f.done:
	case <-time.After(5 * time.Second):
		f.t.Fatal("the call did not end")
	}
	return f.res.Output.Text, f.err
}

func (f *following) answer(want string) {
	f.t.Helper()
	if got, err := f.end(); err != nil || got != want {
		f.t.Fatalf("result = %q, %v, want %q", got, err, want)
	}
}

func TestReportsOfATaskThatShowsNoHeldStatus(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*following)
	}{
		{"a pause ends a report, told while the agent is silent", func(f *following) {
			f.start()
			f.art("m1", "one")
			f.reported("one")
			f.art("m2", "two")
			f.reported("one", "two")
			f.complete()
			f.answer("one\n\ntwo")
		}},
		{"a steady flow reports at the cap", func(f *following) {
			f.tool.reportQuiet, f.tool.reportCap = time.Hour, 100*time.Millisecond
			f.start()
			f.art("m1", "x")
			for end := time.Now().Add(5 * time.Second); len(f.reports()) == 0; {
				if time.Now().After(end) {
					f.t.Fatal("no report while the text flowed")
				}
				f.more("m1", "x")
				time.Sleep(5 * time.Millisecond)
			}
			f.complete()
			if got, err := f.end(); err != nil || !strings.HasPrefix(got, f.reports()[0]) {
				f.t.Fatalf("result = %q, %v, want the whole answer", got, err)
			}
		}},
		{"a status text alone makes none", func(f *following) {
			f.start()
			f.status(a2a.TaskStateWorking, "thinking", false)
			time.Sleep(4 * f.tool.reportQuiet)
			f.complete()
			_, _ = f.end()
			f.reported()
		}},
		{"the end carries what was not reported", func(f *following) {
			f.tool.reportQuiet = 300 * time.Millisecond
			f.start()
			f.art("m1", "one")
			f.complete()
			f.answer("one")
			time.Sleep(2 * f.tool.reportQuiet)
			f.reported()
		}},
		{"a held status takes over and repeats nothing", func(f *following) {
			f.start()
			f.art("m1", "one")
			f.reported("one")
			f.art("m2", "two")
			f.status(a2a.TaskStateWorking, "held", true)
			f.reported("one", "two")
			f.art("m3", "three")
			time.Sleep(4 * f.tool.reportQuiet)
			f.reported("one", "two")
			f.complete()
			f.answer("three")
		}},
		{"a task found again", func(f *following) {
			task := f.found()
			f.art("m1", "one")
			f.reported("one")
			f.complete()
			ended(f.t, task)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(newFollowing(t)) })
	}
}

func TestALostStreamIsNotTheTasksEnd(t *testing.T) {
	for _, junk := range []bool{false, true} {
		name := "closed"
		if junk {
			name = "broken"
		}
		t.Run(name, func(t *testing.T) {
			f := newFollowing(t)
			f.net.junk.Store(junk)
			f.start()
			f.art("m1", "one")
			f.seen("one")
			f.net.cut()
			waitFor(t, "a read", func() bool { return f.net.gets.Load() > 0 })
			f.reported("one")
			f.art("m2", "two")
			f.reported("one", "two")
			f.complete()
			f.answer("one\n\ntwo")
			if n := f.agent.cancels.Load(); n != 0 {
				t.Errorf("cancels = %d, want none", n)
			}
		})
	}
}

// TestACallWhoseStreamIsLostDoesNotWaitOnItsTask: the task is read at once
// and, still running, handed back where the call can.
func TestACallWhoseStreamIsLostDoesNotWaitOnItsTask(t *testing.T) {
	t.Run("running, handed back, its late answer follows", func(t *testing.T) {
		f := newFollowing(t)
		f.tool.reportQuiet = 300 * time.Millisecond
		f.hand()
		f.net.cut()
		task := f.handedBack()
		if !strings.Contains(f.res.Output.Text, `[the connection to agent "Remote" was lost`) {
			t.Errorf("output = %q, want it to say the connection was lost", f.res.Output.Text)
		}
		f.art("m2", "two")
		f.reported("two")
		f.art("m3", "three")
		f.complete()
		if st := ended(t, task); st.Status != agenttool.TaskCompleted || st.Result.Output.Text != "three" {
			t.Errorf("state = %+v, want the answer since the report", st)
		}
	})
	for _, tc := range []struct {
		name  string
		state a2a.TaskState // what the task is at the first read
	}{
		{"ended by the first read", a2a.TaskStateCompleted},
		{"held at the first read", a2a.TaskStateWorking},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFollowing(t)
			// The read is at once: the next is an hour away.
			f.tool.pollInterval, f.net.gate = time.Hour, make(chan struct{})
			f.hand()
			f.net.cut()
			waitFor(t, "a read", func() bool { return f.net.gets.Load() == 1 })
			held := tc.state == a2a.TaskStateWorking
			text := ""
			if held {
				text = "held"
			}
			f.status(tc.state, text, held)
			waitFor(t, "the server to have it", func() bool {
				task, err := f.server.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: a2a.TaskID(f.net.asked.Load().(string))})
				return err == nil && task.Status.State == tc.state && (!held || isHeld(task.Status))
			})
			close(f.net.gate)
			if !held {
				f.answer("one")
				if f.res.Task != nil {
					t.Error("a task that had ended was handed back")
				}
				return
			}
			task := f.handedBack()
			if !strings.Contains(f.res.Output.Text, "waits on work it started") {
				t.Errorf("output = %q, want the held task's words", f.res.Output.Text)
			}
			_ = task.Cancel(context.Background())
			ended(t, task)
		})
	}
	t.Run("a call that takes no tasks goes on reading", func(t *testing.T) {
		f := newFollowing(t).wait()
		f.art("m1", "one")
		f.seen("one")
		f.net.cut()
		waitFor(t, "reads", func() bool { return f.net.gets.Load() > 2 })
		f.complete()
		f.answer("one")
	})
}

func TestAHandedBackTaskOutOfSightIsLostAndNotCancelled(t *testing.T) {
	t.Run("read past the call's minute", func(t *testing.T) {
		f := newFollowing(t)
		f.tool.readGrace = time.Nanosecond
		f.hand()
		f.net.cut()
		task := f.handedBack()
		f.net.down.Store(true)
		reads := f.net.gets.Load()
		waitFor(t, "failed reads", func() bool { return f.net.gets.Load() > reads+3 })
		f.net.down.Store(false)
		f.complete()
		if st := ended(t, task); st.Status != agenttool.TaskCompleted {
			t.Errorf("state = %+v, want completed", st)
		}
	})
	ways := []struct {
		name string
		// task is a handed-back task, its stream or its reads under way.
		task func(*following) agenttool.Task
	}{
		{"held", func(f *following) agenttool.Task {
			f.hand()
			f.status(a2a.TaskStateWorking, "held", true)
			return f.handedBack()
		}},
		{"handed back for its lost stream", func(f *following) agenttool.Task {
			f.hand()
			f.net.cut()
			return f.handedBack()
		}},
		{"found again", (*following).found},
	}
	for _, way := range ways {
		for _, gone := range []bool{false, true} {
			name, says := way.name+", reads failing", []string{`contact with agent "Remote" was lost at 2`, "may still be running there and was not cancelled"}
			if gone {
				name, says = way.name+", unknown", []string{`agent "Remote" no longer knows its task "`}
			}
			t.Run(name, func(t *testing.T) {
				f := newFollowing(t)
				f.tool.followedGrace = 100 * time.Millisecond
				task := way.task(f)
				f.net.down.Store(!gone)
				f.net.gone.Store(gone)
				// A stream still open is lost, so that the task is read.
				f.net.cut()
				st := ended(t, task)
				if !errors.Is(st.Err, agenttool.ErrTaskLost) || st.Status != agenttool.TaskFailed {
					t.Fatalf("state = %+v, want failed, lost", st)
				}
				if strings.Contains(st.Message, "after the connection to it was lost") {
					t.Errorf("message = %q, want its own cause alone", st.Message)
				}
				for _, want := range says {
					if !strings.Contains(st.Message, want) {
						t.Errorf("message = %q, want %q", st.Message, want)
					}
				}
				// A cancel is sent and not waited on.
				time.Sleep(100 * time.Millisecond)
				if n := f.agent.cancels.Load(); n != 0 {
					t.Errorf("cancels = %d, want none", n)
				}
			})
		}
	}
}

func TestAWaitingPermissionAtAnAgentOutOfSightEnds(t *testing.T) {
	for name, lose := range map[string]func(*following){
		"reads failing": func(f *following) { f.net.down.Store(true) },
		"unknown":       func(f *following) { f.net.gone.Store(true) },
		"no answer":     func(f *following) { f.net.hang.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFollowing(t, WithAskCaller(), WithTaskPermissions())
			f.tool.followedGrace, f.tool.readTimeout = 100*time.Millisecond, 50*time.Millisecond
			f.hand()
			f.net.cut()
			task := f.handedBack()
			f.tell(func(info a2a.TaskInfoProvider) a2a.Event {
				msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "may I?"})
				msg.SetMeta(fronta2a.MetaEscalatedCalls, []any{map[string]any{"call_id": "x", "name": "rm", "arguments": "{}"}})
				ev := a2a.NewStatusUpdateEvent(info, a2a.TaskStateInputRequired, msg)
				ev.Final = true
				return ev
			})
			question(t, task)
			lose(f)
			if st := ended(t, task); !errors.Is(st.Err, agenttool.ErrTaskLost) || st.Status != agenttool.TaskFailed {
				t.Errorf("state = %+v, want failed, lost", st)
			}
			time.Sleep(100 * time.Millisecond)
			if n := f.agent.cancels.Load(); n != 0 {
				t.Errorf("cancels = %d, want none", n)
			}
		})
	}
}

func TestFailingReadsSlowDownUntilOneSucceeds(t *testing.T) {
	f := newFollowing(t)
	sent, err := f.tool.client.SendMessage(context.Background(), &a2a.MessageSendParams{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "go"}),
		Config:  &a2a.MessageSendConfig{Blocking: new(bool)},
	})
	if err != nil {
		t.Fatal(err)
	}
	c, rs := &callState{remote: f.tool}, reads{pause: f.tool.pollInterval}
	read := func() *a2a.Task {
		task, err := f.tool.read(context.Background(), sent.TaskInfo().TaskID, c, &rs)
		if err != nil {
			t.Fatal(err)
		}
		return task
	}
	f.net.down.Store(true)
	if read(); rs.pause != 2*f.tool.pollInterval {
		t.Errorf("pause = %v after a failure, want double", rs.pause)
	}
	for range 20 {
		read()
	}
	if rs.pause != maxPause {
		t.Errorf("pause = %v after many, want %v", rs.pause, maxPause)
	}
	f.net.down.Store(false)
	if read() == nil || rs != (reads{pause: f.tool.pollInterval}) {
		t.Errorf("reads = %+v after a success", rs)
	}
	f.complete()
}

func TestAStreamThatEndsOnASettledTaskIsNotRead(t *testing.T) {
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "c"}
	for _, state := range []a2a.TaskState{a2a.TaskStateCompleted, a2a.TaskStateInputRequired, a2a.TaskStateAuthRequired} {
		t.Run(string(state), func(t *testing.T) {
			f := newFollowing(t)
			art := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "one"})
			// No status here says Final.
			f.net.script = []a2a.Event{
				&a2a.Task{ID: info.TaskID, ContextID: info.ContextID, Status: a2a.TaskStatus{State: a2a.TaskStateWorking}},
				art, a2a.NewStatusUpdateEvent(info, state, nil),
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			res, err := f.tool.Execute(ctx, agenttool.Call{ID: "c1", Args: followArgs})
			if state == a2a.TaskStateAuthRequired {
				if !errors.As(err, new(*InputRequiredError)) {
					t.Errorf("err = %v, want input required", err)
				}
			} else if err != nil || !strings.Contains(res.Output.Text, "one") {
				t.Errorf("result = %q, %v", res.Output.Text, err)
			}
			if n := f.net.gets.Load(); n != 0 {
				t.Errorf("reads = %d, want none", n)
			}
		})
	}
}

func TestReadingATaskAfterItsStreamWasLost(t *testing.T) {
	// lose makes a call and breaks its stream once it has named the task.
	lose := func(t *testing.T, call func(*following) *following, set func(*following)) *following {
		f := newFollowing(t)
		call(f)
		f.art("m1", "one")
		f.seen("one")
		set(f)
		f.net.cut()
		return f
	}
	t.Run("failures that heal", func(t *testing.T) {
		f := lose(t, (*following).start, func(f *following) {
			// Followed in the background: the call's minute is not its.
			f.tool.readGrace = time.Nanosecond
			f.net.down.Store(true)
		})
		waitFor(t, "failed reads", func() bool { return f.net.gets.Load() >= 3 })
		f.net.down.Store(false)
		f.complete()
		f.answer("one")
	})
	t.Run("failures for good under a call that waits", func(t *testing.T) {
		f := lose(t, (*following).wait, func(f *following) {
			f.tool.readGrace = 100 * time.Millisecond
			f.net.down.Store(true)
		})
		_, err := f.end()
		if err == nil || !strings.Contains(err.Error(), "503") || !errors.Is(err, errStreamClosed) {
			t.Fatalf("err = %v, want the failed read and the lost stream", err)
		}
		if n := f.net.gets.Load(); n < 3 {
			t.Errorf("reads = %d, want them tried again", n)
		}
		waitFor(t, "the cancel", func() bool { return f.agent.cancels.Load() == 1 })
	})
	for _, tc := range []struct {
		name, says string
		set        func(*following)
	}{
		{"failures for good under a local task's work", `contact with agent "Remote" was lost at 2`, func(f *following) {
			f.tool.followedGrace = 100 * time.Millisecond
			f.net.down.Store(true)
		}},
		{"an unknown task under a local task's work", `agent "Remote" no longer knows its task "`, func(f *following) { f.net.gone.Store(true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := lose(t, (*following).start, tc.set)
			_, err := f.end()
			if !errors.Is(err, agenttool.ErrTaskLost) || !strings.Contains(err.Error(), tc.says) || errors.Is(err, errStreamClosed) {
				t.Fatalf("err = %v, want lost, saying %q and no other cause", err, tc.says)
			}
			// A cancel is sent and not waited on.
			time.Sleep(100 * time.Millisecond)
			if n := f.agent.cancels.Load(); n != 0 {
				t.Errorf("cancels = %d, want none", n)
			}
		})
	}
	t.Run("a server that does not answer, then does", func(t *testing.T) {
		f := lose(t, (*following).start, func(f *following) {
			f.tool.readTimeout = 20 * time.Millisecond
			f.net.hang.Store(true)
		})
		waitFor(t, "reads given up on", func() bool { return f.net.gets.Load() >= 3 })
		f.net.hang.Store(false)
		f.complete()
		f.answer("one")
	})
	t.Run("a server that never answers", func(t *testing.T) {
		f := lose(t, (*following).wait, func(f *following) {
			f.tool.readTimeout, f.tool.readGrace = 20*time.Millisecond, 100*time.Millisecond
			f.net.hang.Store(true)
		})
		if _, err := f.end(); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errStreamClosed) {
			t.Fatalf("err = %v, want the read's deadline and the lost stream", err)
		}
	})
	t.Run("an unknown task", func(t *testing.T) {
		f := lose(t, (*following).wait, func(f *following) { f.net.gone.Store(true) })
		if _, err := f.end(); !errors.Is(err, a2a.ErrTaskNotFound) || !errors.Is(err, errStreamClosed) {
			t.Fatalf("err = %v, want task not found", err)
		}
		if n := f.net.gets.Load(); n != 1 {
			t.Errorf("reads = %d, want one", n)
		}
	})
	t.Run("a stream that named no task is the call's failure", func(t *testing.T) {
		f := newFollowing(t)
		f.net.deaf.Store(true)
		if _, err := f.start().end(); err == nil || f.net.gets.Load() != 0 {
			t.Fatalf("err = %v after %d reads, want the send's error", err, f.net.gets.Load())
		}
	})
}

func TestAnAbortWhileFollowing(t *testing.T) {
	// streams is whether a goroutine still reads a stream.
	streams := func() bool {
		buf := make([]byte, 1<<22)
		return strings.Contains(string(buf[:runtime.Stack(buf, true)]), "tools/a2a.(*remote).stream.func")
	}
	for _, tc := range []struct {
		name  string
		until func(*following)
	}{
		{"streaming, a report waiting", func(f *following) {
			f.tool.reportQuiet = time.Hour
			f.start()
			f.art("m1", "one")
			f.seen("one")
		}},
		{"polling", func(f *following) {
			f.start()
			f.art("m1", "one")
			f.seen("one")
			f.net.cut()
			waitFor(f.t, "a read", func() bool { return f.net.gets.Load() > 1 })
		}},
		{"reads failing", func(f *following) {
			f.start()
			f.art("m1", "one")
			f.seen("one")
			f.net.down.Store(true)
			f.net.cut()
			waitFor(f.t, "a failed read", func() bool { return f.net.gets.Load() > 1 })
		}},
		{"waiting to answer again", func(f *following) {
			f.tool.inputRequired = func(context.Context, TaskInfo, *a2a.Message) ([]a2a.Part, error) {
				return []a2a.Part{a2a.TextPart{Text: "blue"}}, nil
			}
			f.net.busy.Store(1000)
			f.start()
			f.status(a2a.TaskStateInputRequired, "which?", false)
			waitFor(f.t, "a refused answer", func() bool { return f.net.refused.Load() > 1 })
			if n := f.agent.cancels.Load(); n != 0 {
				f.t.Fatalf("cancels = %d while the answer is sent again", n)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFollowing(t)
			tc.until(f)
			f.cancel()
			if _, err := f.end(); !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v, want context.Canceled", err)
			}
			waitFor(t, "the stream's reader to end", func() bool { return !streams() })
		})
	}
}

func TestAnAnswerRefusedWhileTheAskingRunHoldsIsSentAgain(t *testing.T) {
	f := newFollowing(t, WithInputRequired(func(context.Context, TaskInfo, *a2a.Message) ([]a2a.Part, error) {
		return []a2a.Part{a2a.TextPart{Text: "blue"}}, nil
	}))
	f.net.busy.Store(2)
	f.start()
	f.status(a2a.TaskStateInputRequired, "which?", false)
	f.art("m1", "painted")
	f.complete()
	f.answer("painted")
	if f.net.refused.Load() != 2 || f.agent.cancels.Load() != 0 {
		t.Errorf("refused %d, cancels %d, want 2 and none", f.net.refused.Load(), f.agent.cancels.Load())
	}
}

// TestTheRefusalOfABusyTaskIsKnown pins stillRunning on what a2a-go's
// server says, over JSON-RPC, of a message for a task it is executing.
func TestTheRefusalOfABusyTaskIsKnown(t *testing.T) {
	f := newFollowing(t)
	ctx := context.Background()
	first, err := f.tool.client.SendMessage(ctx, &a2a.MessageSendParams{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "go"}),
		Config:  &a2a.MessageSendConfig{Blocking: new(bool)},
	})
	if err != nil {
		t.Fatal(err)
	}
	msg := func() *a2a.MessageSendParams {
		return &a2a.MessageSendParams{Message: a2a.NewMessageForTask(a2a.MessageRoleUser, first.TaskInfo(), a2a.TextPart{Text: "too"})}
	}
	_, err = f.tool.client.SendMessage(ctx, msg())
	if !stillRunning(err) {
		t.Errorf("message/send refused with %v, not known", err)
	}
	for _, serr := range f.tool.client.SendStreamingMessage(ctx, msg()) {
		if !stillRunning(serr) {
			t.Errorf("message/stream refused with %v, not known", serr)
		}
		break
	}
	if stillRunning(nil) || stillRunning(errors.New("internal error")) {
		t.Error("another error taken for the refusal")
	}
	f.complete()
}
