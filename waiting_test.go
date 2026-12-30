package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// waitModel calls names on its first request, then says ok.
type waitModel []string

func (m waitModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if err := em.Start(); err != nil {
		return err
	}
	var items openresponses.Items
	if len(req.Input) == 1 {
		for _, name := range m {
			items = append(items, &openresponses.FunctionCall{ID: "fc_" + name, CallID: "call_" + name, Name: name, Arguments: "{}", Status: openresponses.StatusCompleted})
		}
	} else {
		items = append(items, &openresponses.Message{ID: openresponses.NewID("msg"), Status: openresponses.StatusCompleted,
			Role: openresponses.RoleAssistant, Content: openresponses.Contents{&openresponses.OutputText{Text: "ok"}}})
	}
	for _, item := range items {
		if err := em.Item(item); err != nil {
			return err
		}
	}
	return em.Complete()
}

// waitLog is a subscriber that notes the queued reports, the run starts
// and the items of the message "also this".
type waitLog struct {
	mu   sync.Mutex
	seen []string
	// fail is returned for the next queued report.
	fail error
}

func (l *waitLog) handle(_ context.Context, ev Event) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch e := ev.(type) {
	case *Queued:
		where := "queued in a run"
		if e.RunID == "" {
			where = "queued"
		}
		l.seen = append(l.seen, where)
		err := l.fail
		l.fail = nil
		return err
	case *RunStart:
		l.seen = append(l.seen, "run_start")
	case *ItemEnd:
		if m, ok := e.Item.(*openresponses.Message); ok && m.Text() == "also this" {
			l.seen = append(l.seen, "item")
		}
	}
	return nil
}

func (l *waitLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.seen
	l.seen = nil
	return out
}

// until waits for the log to hold want, and takes it.
func (l *waitLog) until(t *testing.T, want ...string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		l.mu.Lock()
		got := slices.Clone(l.seen)
		l.mu.Unlock()
		if slices.Equal(got, want) {
			l.take()
			return
		}
		if len(got) > len(want) || time.Now().After(end) {
			t.Fatalf("events = %q, want %q", got, want)
		}
	}
}

// still checks nothing more is reported for a while.
func (l *waitLog) still(t *testing.T) {
	t.Helper()
	time.Sleep(30 * time.Millisecond)
	if got := l.take(); len(got) != 0 {
		t.Fatalf("events = %q, want none", got)
	}
}

// gated returns an agent whose first run stops with call_gate waiting on
// approval.
func gated() *Agent {
	params := json.RawMessage(`{"type":"object"}`)
	gate := agenttool.NewFunc("gate", "", params, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Text("through"), nil
	})
	return New(Config{ModelName: "m", Model: waitModel{"gate"}, Tools: []agenttool.Tool{gate},
		BeforeToolCall: func(context.Context, ToolCallInfo) (*ToolDecision, error) {
			return &ToolDecision{Action: Defer}, nil
		}})
}

// waitingOn returns a [gated] agent that has run, and its log, emptied.
func waitingOn(t *testing.T) (*Agent, *waitLog) {
	t.Helper()
	a, log := gated(), &waitLog{}
	t.Cleanup(a.Subscribe(log.handle))
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	log.take()
	return a, log
}

func alsoThis() openresponses.Item { return openresponses.UserText("also this") }

func TestQueuedIsReportedWhileCallsWait(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		arrive func(*Agent) error
	}{
		{"steer", func(a *Agent) error { a.Steer(alsoThis()); return nil }},
		{"follow-up", func(a *Agent) error { a.FollowUp(alsoThis()); return nil }},
		{"queue", func(a *Agent) error { return a.Queue(ctx, QueueSteer, alsoThis()) }},
		{"redeliver", func(a *Agent) error { return a.Redeliver(ctx, alsoThis()) }},
		{"accept", func(a *Agent) error { _, err := a.Accept(ctx, alsoThis()); return err }},
		{"deliver", func(a *Agent) error {
			if _, _, err := a.Deliver(ctx, alsoThis()); !errors.Is(err, ErrInputRequired) {
				return err
			}
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, log := waitingOn(t)
			if err := tc.arrive(a); err != nil {
				t.Fatal(err)
			}
			log.until(t, "queued")
			if _, err := a.Resume(ctx, Approve("call_gate")); err != nil {
				t.Fatal(err)
			}
			if got := log.take(); !slices.Equal(got, []string{"run_start", "item"}) {
				t.Errorf("the run's events = %q, want its start and the item, and no second report", got)
			}
		})
	}
}

// An idle agent with nothing pending reports at its next run's start.
func TestQueuedIsNotReportedWithNothingPending(t *testing.T) {
	a, log := waitingOn(t)
	ctx := context.Background()
	if _, err := a.Resume(ctx, Approve("call_gate")); err != nil {
		t.Fatal(err)
	}
	log.take()
	a.Steer(alsoThis())
	log.still(t)
	if _, err := a.Prompt(ctx, openresponses.UserText("and?")); err != nil {
		t.Fatal(err)
	}
	if got := log.take(); !slices.Equal(got, []string{"queued in a run", "run_start", "item"}) && !slices.Equal(got, []string{"queued", "run_start", "item"}) {
		t.Errorf("the run's events = %q", got)
	}
}

// With nobody subscribed the report stays owed, for whoever comes.
func TestQueuedStaysOwedWithNoSubscriber(t *testing.T) {
	a := gated()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	a.Steer(alsoThis())
	log := &waitLog{}
	defer a.Subscribe(log.handle)()
	log.still(t)
	if _, err := a.Resume(context.Background(), Approve("call_gate")); err != nil {
		t.Fatal(err)
	}
	if got := log.take(); len(got) != 3 || got[1] != "run_start" || got[2] != "item" {
		t.Errorf("the run's events = %q, want the report, the start and the item", got)
	}
}

// A report that fails while the agent waits fails the next run at its
// start, with the calls still pending, and a question asked meanwhile
// leaves it.
func TestAFailedQueuedReportWhileCallsWait(t *testing.T) {
	boom := errors.New("boom")
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		then func(*testing.T, *Agent)
	}{
		{"the answer comes next", func(*testing.T, *Agent) {}},
		{"a question is asked meanwhile", func(t *testing.T, a *Agent) {
			defer a.Subscribe(func(_ context.Context, ev Event) error {
				if q, ok := ev.(*Question); ok {
					go func() { _ = a.Reply(context.Background(), q.ID, agenttool.Answer{Action: agenttool.ActionAccept}) }()
				}
				return nil
			})()
			if _, err := a.QuestionElicitor()(ctx, agenttool.Elicitation{Message: "well?"}); err != nil {
				t.Errorf("the question = %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, log := waitingOn(t)
			log.fail = boom
			a.Steer(alsoThis())
			log.until(t, "queued")
			tc.then(t, a)
			end, err := a.Resume(ctx, Approve("call_gate"))
			if !errors.Is(err, boom) || end == nil || end.Reason != ReasonError || len(end.Pending) != 1 {
				t.Fatalf("Resume = %+v, %v; want the report's error and the call pending", end, err)
			}
			if _, err := a.Resume(ctx, Approve("call_gate")); err != nil {
				t.Fatal(err)
			}
			if got := log.take(); !slices.Contains(got, "item") {
				t.Errorf("events = %q, want the item", got)
			}
		})
	}
}

// What a subscriber accepts as a run ends for input, and fails to take, is
// told to the next run too.
func TestAFailedQueuedReportAsTheRunEndsForInput(t *testing.T) {
	boom := errors.New("boom")
	a, log := gated(), &waitLog{}
	defer a.Subscribe(log.handle)()
	ctx := context.Background()
	var once sync.Once
	defer a.Subscribe(func(_ context.Context, ev Event) error {
		if _, ok := ev.(*RunEnd); ok {
			once.Do(func() {
				log.fail = boom
				a.Steer(alsoThis())
			})
		}
		return nil
	})()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Resume(ctx, Approve("call_gate")); !errors.Is(err, boom) {
		t.Errorf("Resume = %v, want the report's error", err)
	}
}

// stillTask is a task whose cancel tells the test and ends nothing.
type stillTask struct {
	cancelled func()
	done      chan struct{}
}

func (t stillTask) ID() string            { return "task-still" }
func (t stillTask) Done() <-chan struct{} { return t.done }
func (t stillTask) Cancel(context.Context) error {
	t.cancelled()
	return nil
}
func (t stillTask) State(context.Context) (agenttool.TaskState, error) {
	return agenttool.TaskState{ID: t.ID(), Status: agenttool.TaskWorking}, nil
}

// An input accepted after an aborted run's last report and before the run
// is over, here by the cancel of its task, is reported once the agent
// waits.
func TestQueuedAcceptedAsTheRunEndsIsReported(t *testing.T) {
	params := json.RawMessage(`{"type":"object"}`)
	var a *Agent
	task := stillTask{cancelled: func() { a.Steer(alsoThis()) }, done: make(chan struct{})}
	work := agenttool.NewFunc("work", "", params, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		res := agenttool.Text("started")
		res.Task = task
		return res, nil
	})
	gate := agenttool.NewFunc("gate", "", params, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Text("through"), nil
	})
	a = New(Config{ModelName: "m", Model: waitModel{"work", "gate"}, Tools: []agenttool.Tool{work, gate}, Tasks: true,
		BeforeToolCall: func(_ context.Context, in ToolCallInfo) (*ToolDecision, error) {
			if in.Call.Name == "gate" {
				return &ToolDecision{Action: Defer}, nil
			}
			return nil, nil
		}})
	log := &waitLog{}
	defer a.Subscribe(log.handle)()
	defer a.Subscribe(func(_ context.Context, ev Event) error {
		if e, ok := ev.(*ToolEnd); ok && e.CallID == "call_work" {
			a.Abort()
		}
		return nil
	})()
	end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
	if end == nil || end.Reason != ReasonAborted || len(a.State().Pending) == 0 {
		t.Fatalf("Prompt = %+v, %v; want an aborted run with a call pending", end, err)
	}
	log.mu.Lock()
	log.seen = slices.DeleteFunc(log.seen, func(s string) bool { return s == "run_start" })
	log.mu.Unlock()
	log.until(t, "queued")
	closing, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, _ = a.CloseTasks(closing)
}

// An event that waits, a follow-up no run takes while calls are pending, is
// reported as any input is.
func TestQueuedIsReportedForAnEventWhileCallsWait(t *testing.T) {
	sinks := make(chan agenttool.EventSink, 1)
	a := New(Config{ModelName: "m", Model: waitModel{"watch", "gate"}, Tools: []agenttool.Tool{emitterTool(sinks), gated().cfg.Tools[0]},
		Tasks: true, Events: true, ToolRecorder: noRecord,
		BeforeToolCall: func(_ context.Context, in ToolCallInfo) (*ToolDecision, error) {
			if in.Call.Name == "gate" {
				return &ToolDecision{Action: Defer}, nil
			}
			return nil, nil
		}})
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	log := &waitLog{}
	defer a.Subscribe(log.handle)()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	log.take()
	if err := (<-sinks).Emit(context.Background(), occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	log.until(t, "queued")
}

// WaitForTasks returns only once what waits on an approval is reported,
// however the task ended.
func TestWaitForTasksWaitsForTheReport(t *testing.T) {
	for _, tc := range []struct {
		name    string
		aborted bool
	}{
		{"the task completed", false},
		{"an abort cancelled the task", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := json.RawMessage(`{"type":"object"}`)
			task := newQuestionTask()
			work := agenttool.NewFunc("work", "", params, func(context.Context, agenttool.Call) (agenttool.Result, error) {
				res := agenttool.Text("started")
				res.Task = task
				return res, nil
			})
			a := New(Config{ModelName: "m", Model: waitModel{"work", "gate"}, Tools: []agenttool.Tool{work, gated().cfg.Tools[0]}, Tasks: true,
				BeforeToolCall: func(_ context.Context, in ToolCallInfo) (*ToolDecision, error) {
					if in.Call.Name == "gate" {
						return &ToolDecision{Action: Defer}, nil
					}
					return nil, nil
				}})
			var reported atomic.Bool
			defer a.Subscribe(func(_ context.Context, ev Event) error {
				if e, ok := ev.(*ToolEnd); ok && e.CallID == "call_work" && tc.aborted {
					a.Abort()
				}
				if _, ok := ev.(*Queued); ok {
					time.Sleep(50 * time.Millisecond)
					reported.Store(true)
				}
				return nil
			})()
			_, _ = a.Prompt(context.Background(), openresponses.UserText("go"))
			if len(a.State().Pending) == 0 {
				t.Fatal("no call pending")
			}
			if !tc.aborted {
				task.finish()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := a.WaitForTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if !reported.Load() {
				t.Error("WaitForTasks returned before the late result was reported")
			}
		})
	}
}

// A subscriber hearing a report may wait for the tasks, with the context it
// was handed: the report is the delivery it is in.
func TestWaitForTasksFromTheReportDoesNotWaitForIt(t *testing.T) {
	a := gated()
	waited := make(chan error, 1)
	defer a.Subscribe(func(ectx context.Context, ev Event) error {
		if _, ok := ev.(*Queued); ok {
			ctx, cancel := context.WithTimeout(ectx, 2*time.Second)
			defer cancel()
			// Another input, so that one is owed as it asks.
			a.Steer(alsoThis())
			waited <- a.WaitForTasks(ctx)
		}
		return nil
	})()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	a.Steer(alsoThis())
	select {
	case err := <-waited:
		if err != nil {
			t.Errorf("WaitForTasks = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no report")
	}
}

var errWrite = errors.New("the write failed")

// failsQueued subscribes a subscriber that fails the first n queued
// reports it hears, all of them for n < 0.
func failsQueued(a *Agent, n int) (unsubscribe func()) {
	var mu sync.Mutex
	return a.Subscribe(func(_ context.Context, ev Event) error {
		mu.Lock()
		defer mu.Unlock()
		if _, ok := ev.(*Queued); ok && n != 0 {
			n--
			return errWrite
		}
		return nil
	})
}

// A report's error is kept for the calls that waited and the subscriber
// that returned it, and goes with either.
func TestAFailedQueuedReportIsForgotten(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		then func(*testing.T, *Agent, func()) (*RunEnd, error)
	}{
		{"the calls are cleared away", func(t *testing.T, a *Agent, _ func()) (*RunEnd, error) {
			if err := a.SetTranscript(nil); err != nil {
				t.Fatal(err)
			}
			if _, err := a.DropQueued(ctx); err != nil {
				t.Fatal(err)
			}
			return a.Prompt(ctx, openresponses.UserText("fresh"))
		}},
		{"the subscriber is gone", func(_ *testing.T, a *Agent, unsubscribe func()) (*RunEnd, error) {
			unsubscribe()
			return a.Resume(ctx, Approve("call_gate"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, log := waitingOn(t)
			unsubscribe := failsQueued(a, 1)
			a.Steer(alsoThis())
			log.until(t, "queued")
			if err := a.WaitForTasks(ctx); !errors.Is(err, errWrite) {
				t.Errorf("WaitForTasks = %v, want the report's error", err)
			}
			if end, err := tc.then(t, a, unsubscribe); err != nil {
				t.Errorf("the next run = %+v, %v; want no error", end, err)
			}
			if err := a.WaitForTasks(ctx); err != nil {
				t.Errorf("WaitForTasks after = %v", err)
			}
		})
	}
}

// A subscriber that leaves as it fails a report leaves no error behind.
func TestAFailedQueuedReportOfASubscriberGoneMeanwhile(t *testing.T) {
	a, log := waitingOn(t)
	var unsubscribe func()
	unsubscribe = a.Subscribe(func(_ context.Context, ev Event) error {
		if _, ok := ev.(*Queued); ok {
			unsubscribe()
			return errWrite
		}
		return nil
	})
	a.Steer(alsoThis())
	log.until(t, "queued")
	ctx := context.Background()
	if err := a.WaitForTasks(ctx); err != nil {
		t.Errorf("WaitForTasks = %v", err)
	}
	if _, err := a.Resume(ctx, Approve("call_gate")); err != nil {
		t.Errorf("Resume = %v", err)
	}
}

// With no run to end, every report is made, however many fail.
func TestEveryQueuedReportIsMadeWhileCallsWait(t *testing.T) {
	a, log := waitingOn(t)
	defer failsQueued(a, -1)()
	a.Steer(alsoThis(), alsoThis(), alsoThis(), alsoThis())
	log.until(t, "queued", "queued", "queued", "queued")
}

// After a report failed, what else is accepted is still reported, and the
// error stays for the next run.
func TestQueuedIsReportedAfterAFailedReport(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		arrive func(*testing.T, *Agent, *waitLog)
	}{
		{"accepted later", func(t *testing.T, a *Agent, log *waitLog) {
			a.Steer(alsoThis())
			log.until(t, "queued")
			a.Steer(alsoThis())
			log.until(t, "queued")
		}},
		{"accepted together", func(t *testing.T, a *Agent, log *waitLog) {
			a.Steer(alsoThis(), alsoThis())
			log.until(t, "queued", "queued")
		}},
		{"a later one fails too", func(t *testing.T, a *Agent, log *waitLog) {
			a.Steer(alsoThis())
			log.until(t, "queued")
			log.mu.Lock()
			log.fail = errors.New("a later failure")
			log.mu.Unlock()
			a.Steer(alsoThis())
			log.until(t, "queued")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, log := waitingOn(t)
			log.fail = errWrite
			tc.arrive(t, a, log)
			for range 2 {
				if err := a.WaitForTasks(ctx); !errors.Is(err, errWrite) {
					t.Errorf("WaitForTasks = %v, want the report's error", err)
				}
			}
			if end, err := a.Resume(ctx, Approve("call_gate")); !errors.Is(err, errWrite) {
				t.Errorf("Resume = %+v, %v; want the report's error", end, err)
			}
			log.take()
			if _, err := a.Resume(ctx, Approve("call_gate")); err != nil {
				t.Fatal(err)
			}
			if got := log.take(); !slices.Equal(got, []string{"run_start", "item", "item"}) {
				t.Errorf("events = %q, want the two items and no report again", got)
			}
		})
	}
}

// A report that fails in a run ends it, with the reports behind it still
// made and its run_end still delivered.
func TestAFailedQueuedReportInARunKeepsTheRest(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fails int
	}{
		{"the first", 1},
		{"every one", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := json.RawMessage(`{"type":"object"}`)
			var a *Agent
			work := agenttool.NewFunc("work", "", params, func(context.Context, agenttool.Call) (agenttool.Result, error) {
				a.Steer(alsoThis(), alsoThis(), alsoThis())
				return agenttool.Text("done"), nil
			})
			a = New(Config{ModelName: "m", Model: waitModel{"work"}, Tools: []agenttool.Tool{work}})
			log := &waitLog{}
			defer a.Subscribe(log.handle)()
			var ends atomic.Int32
			defer a.Subscribe(func(_ context.Context, ev Event) error {
				if _, ok := ev.(*RunEnd); ok {
					ends.Add(1)
				}
				return nil
			})()
			defer failsQueued(a, tc.fails)()
			end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
			if !errors.Is(err, errWrite) || end.Reason != ReasonError {
				t.Fatalf("Prompt = %+v, %v; want the report's error", end, err)
			}
			if got := ends.Load(); got != 1 {
				t.Errorf("run_end was delivered %d times, want 1", got)
			}
			got := log.take()
			if n := len(slices.DeleteFunc(got, func(s string) bool { return s != "queued in a run" })); n != 3 {
				t.Errorf("%d reports, want one for each item", n)
			}
		})
	}
}

// A report that fails once the run's last turn is over is told to the run
// that answers the calls: the run's end does not use it up, whether it
// failed before the end or ahead of it.
func TestAFailedQueuedReportAfterTheLastTurn(t *testing.T) {
	for _, tc := range []struct {
		name string
		// reports is which report fails: each before it has the
		// subscriber steer the next.
		reports int
	}{
		{"before run_end", 1},
		{"ahead of run_end", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := gated()
			var once sync.Once
			var heard, ends atomic.Int32
			defer a.Subscribe(func(_ context.Context, ev Event) error {
				switch ev.(type) {
				case *TurnEnd:
					once.Do(func() { a.Steer(alsoThis()) })
				case *Queued:
					if int(heard.Add(1)) == tc.reports {
						return errWrite
					}
					a.Steer(alsoThis())
				case *RunEnd:
					ends.Add(1)
				}
				return nil
			})()
			ctx := context.Background()
			if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			if got := ends.Load(); got != 1 {
				t.Fatalf("run_end was delivered %d times, want 1", got)
			}
			if _, err := a.Resume(ctx, Approve("call_gate")); !errors.Is(err, errWrite) {
				t.Errorf("Resume = %v, want the report's error", err)
			}
		})
	}
}

// A report that fails ahead of a question asked while the agent waits is
// the question's error, and still the next run's to tell.
func TestAFailedQueuedReportAheadOfAQuestion(t *testing.T) {
	a := gated()
	var heard atomic.Int32
	third := make(chan struct{})
	defer a.Subscribe(func(_ context.Context, ev Event) error {
		if _, ok := ev.(*Queued); ok {
			// The reports made at once are two: the third waits for the
			// next event, the question.
			switch heard.Add(1) {
			case 1:
				a.Steer(alsoThis())
			case 2:
				a.Steer(alsoThis())
				close(third)
			case 3:
				return errWrite
			}
		}
		return nil
	})()
	ctx := context.Background()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	a.Steer(alsoThis())
	<-third
	if _, err := a.QuestionElicitor()(ctx, agenttool.Elicitation{Message: "well?"}); !errors.Is(err, errWrite) {
		t.Errorf("the question = %v, want the report's error", err)
	}
	if _, err := a.Resume(ctx, Approve("call_gate")); !errors.Is(err, errWrite) {
		t.Errorf("Resume = %v, want the report's error", err)
	}
}

// An item dropped while the report ahead of its own is made is not
// reported.
func TestQueuedItemDroppedBetweenReportsIsNotReported(t *testing.T) {
	a, log := waitingOn(t)
	defer a.Subscribe(func(ctx context.Context, ev Event) error {
		if _, ok := ev.(*Queued); ok {
			_, err := a.DropQueued(ctx)
			return err
		}
		return nil
	})()
	a.Steer(alsoThis(), alsoThis())
	log.until(t, "queued")
	log.still(t)
}

// A subscriber hearing a report while the agent waits cannot start a run
// with the context it was handed: the report holds what a run delivers
// its events through.
func TestARunStartedFromAWaitingReportIsRefused(t *testing.T) {
	a := gated()
	got := make(chan error, 1)
	defer a.Subscribe(func(ectx context.Context, ev Event) error {
		if _, ok := ev.(*Queued); ok {
			_, err := a.Resume(ectx, Approve("call_gate"))
			got <- err
		}
		return nil
	})()
	ctx := context.Background()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	a.Steer(alsoThis())
	select {
	case err := <-got:
		if !errors.Is(err, ErrRunning) {
			t.Errorf("Resume from the report = %v, want ErrRunning", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Resume from the report hangs")
	}
	if _, err := a.Resume(ctx, Approve("call_gate")); err != nil {
		t.Errorf("Resume after it = %v", err)
	}
}
