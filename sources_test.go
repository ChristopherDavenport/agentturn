package agentturn

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// watchingAgent is an agent of cfg that watches src, its source "s" shown
// as "src", with consent.
func watchingAgent(t *testing.T, cfg Config, src agenttool.EventSource, consent string) (*Agent, *backgroundLog, *runWatcher) {
	t.Helper()
	log := &backgroundLog{}
	cfg.ToolRecorder = log.record
	a := New(cfg)
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	w := watchRuns(t, a)
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Source: "src", Src: src, Consent: consent}); err != nil {
		t.Fatal(err)
	}
	return a, log, w
}

// waitForWatches runs WaitForWatches and returns the channel its error
// comes on.
func waitForWatches(t *testing.T, a *Agent) <-chan error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- a.WaitForWatches(ctx) }()
	return done
}

func stillWaiting(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("WaitForWatches returned %v, want it waiting", err)
	case <-time.After(quiet):
	}
}

func returned(t *testing.T, done <-chan error) {
	t.Helper()
	if err := next(t, done, "WaitForWatches"); err != nil {
		t.Fatalf("WaitForWatches: %v", err)
	}
}

// TestWaitForWatches: a watch with consent is waited for over the runs
// its events start, until it ends; how it ended is kept until the id is
// watched again.
func TestWaitForWatches(t *testing.T) {
	src := newFakeSource()
	a, _, w := watchingAgent(t, Config{Model: &taskModel{}}, src, agenttool.ConsentPerson)
	done := waitForWatches(t, a)
	stillWaiting(t, done)
	if err := src.send(t, occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	stillWaiting(t, done)
	if got := a.EndedWatches(); len(got) != 0 {
		t.Errorf("EndedWatches = %+v with the watch open", got)
	}
	src.fail <- nil
	returned(t, done)
	want := []WatchedInfo{{ID: "s", Source: "src", Consent: agenttool.ConsentPerson, Reason: "ended"}}
	if got := a.EndedWatches(); !slices.Equal(got, want) {
		t.Errorf("EndedWatches = %+v, want %+v", got, want)
	}
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src}); err != nil {
		t.Fatal(err)
	}
	if got := a.EndedWatches(); len(got) != 0 {
		t.Errorf("EndedWatches = %+v after the id was watched again, want none", got)
	}
}

func TestWaitForWatchesWithoutConsent(t *testing.T) {
	a, _, _ := watchingAgent(t, Config{Model: &taskModel{}}, newFakeSource(), "")
	returned(t, waitForWatches(t, a))
	if got := a.Watched(); len(got) != 1 {
		t.Errorf("Watched = %+v, want the watch still open", got)
	}
}

// TestWaitForWatchesSeesAQueuedEventsRun: an event queued as its watch
// ends, its run not yet started because a hold keeps it, is still waited
// for.
func TestWaitForWatchesSeesAQueuedEventsRun(t *testing.T) {
	src := newFakeSource()
	a, _, w := watchingAgent(t, Config{Model: &taskModel{}}, src, agenttool.ConsentPerson)
	held, release := make(chan struct{}), make(chan struct{})
	go func() {
		_ = a.WhileIdle(func() error { close(held); <-release; return nil })
	}()
	<-held
	if err := src.send(t, occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	done := waitForWatches(t, a)
	src.fail <- nil
	eventually(t, "the watch's end", func() bool { return len(a.Watched()) == 0 })
	stillWaiting(t, done)
	close(release)
	returned(t, done)
	select {
	case <-w.ends:
	default:
		t.Error("WaitForWatches returned before the event's run had ended")
	}
}

// TestWaitForWatchesWithAnEventThatStartsNoRun: an event the agent will
// start no run for by itself stays queued, and once its watch ends there
// is nothing to wait for.
func TestWaitForWatchesWithAnEventThatStartsNoRun(t *testing.T) {
	terminating := agenttool.NewFunc("ping", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		res := taskText("bye")
		res.Terminate = true
		return res, nil
	})
	calls := func() *taskModel { return &taskModel{calls: []string{"ping"}} }
	prompt := func(t *testing.T, a *Agent, w *runWatcher, _ *fakeSource) {
		t.Helper()
		if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		w.end(t)
	}
	gate := &gateModel{entered: make(chan struct{}, 1)}
	for _, tc := range []struct {
		name string
		cfg  Config
		// before brings the agent to where an event starts no run.
		before func(*testing.T, *Agent, *runWatcher, *fakeSource)
	}{
		{"a call pending", Config{Model: calls(), Tools: []agenttool.Tool{pingTool()},
			BeforeToolCall: func(context.Context, ToolCallInfo) (*ToolDecision, error) { return &ToolDecision{Action: Defer}, nil }}, prompt},
		{"a terminating result", Config{Model: calls(), Tools: []agenttool.Tool{terminating}}, prompt},
		{"the source's run aborted", Config{Model: gate}, func(t *testing.T, a *Agent, w *runWatcher, src *fakeSource) {
			gate.block.Store(true)
			if err := src.send(t, occurrence("e0")); err != nil {
				t.Fatal(err)
			}
			next(t, gate.entered, "the event's run")
			a.Abort()
			w.end(t)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newFakeSource()
			a, _, w := watchingAgent(t, tc.cfg, src, agenttool.ConsentPerson)
			tc.before(t, a, w, src)
			if err := src.send(t, occurrence("e1")); err != nil {
				t.Fatal(err)
			}
			w.noRun(t)
			done := waitForWatches(t, a)
			stillWaiting(t, done)
			src.fail <- nil
			returned(t, done)
			if st := a.State(); st.FollowUps != 1 {
				t.Errorf("follow-ups = %d, want the event still queued", st.FollowUps)
			}
		})
	}
}

// TestWithHostFirstRun: an event before the host's first run starts
// none, is not waited for, and is read by that run; a run refused leaves
// it so. Without the option it starts a run.
func TestWithHostFirstRun(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opts  []Option
		first bool
	}{
		{"the host's first", []Option{WithHostFirstRun()}, true},
		{"without the option", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := New(Config{Model: &taskModel{}, ToolRecorder: (&backgroundLog{}).record}, tc.opts...)
			t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
			w := watchRuns(t, a)
			src := newFakeSource()
			if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src, Consent: agenttool.ConsentPerson}); err != nil {
				t.Fatal(err)
			}
			if !tc.first {
				if err := src.send(t, occurrence("e1")); err != nil {
					t.Fatal(err)
				}
				if got := eventTexts(a, w.end(t).Items); len(got) != 1 {
					t.Errorf("the event's run read %q", got)
				}
				return
			}
			// Under a hold: a kick waits it out, and finds it may not
			// start a run; nothing waits for it meanwhile.
			held, release := make(chan struct{}), make(chan struct{})
			released := make(chan struct{})
			go func() {
				defer close(released)
				_ = a.WhileIdle(func() error {
					if _, err := a.Prompt(context.Background(), openresponses.UserText("refused")); !errors.Is(err, ErrRunning) {
						t.Errorf("Prompt under a hold: %v, want it refused", err)
					}
					close(held)
					<-release
					return nil
				})
			}()
			<-held
			if err := src.send(t, occurrence("e1")); err != nil {
				t.Fatal(err)
			}
			src.fail <- nil
			eventually(t, "the watch's end", func() bool { return len(a.Watched()) == 0 })
			returned(t, waitForWatches(t, a))
			close(release)
			<-released
			w.noRun(t)
			// A second event, with no hold, starts none either.
			if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src, Consent: agenttool.ConsentPerson}); err != nil {
				t.Fatal(err)
			}
			if err := src.send(t, occurrence("e2")); err != nil {
				t.Fatal(err)
			}
			w.noRun(t)
			end, err := a.Prompt(context.Background(), openresponses.UserText("hello"))
			if err != nil {
				t.Fatal(err)
			}
			w.end(t)
			if got := eventTexts(a, end.Items); len(got) != 2 {
				t.Errorf("the prompt's run read %q, want e1 and e2", got)
			}
			// From here on an event starts a run.
			if err := src.send(t, occurrence("e3")); err != nil {
				t.Fatal(err)
			}
			w.end(t)
		})
	}
}

// TestEndWatches: from a subscriber, it returns without waiting for the
// watches, which end with its reason.
func TestEndWatches(t *testing.T) {
	for _, tc := range []struct{ name, reason, want string }{
		{"a reason", "the limit was reached", "the limit was reached"},
		{"none", "", "stopped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			let := make(chan struct{})
			src := sourceFunc(func(ctx context.Context, _ string, _ agenttool.EventSink) error {
				<-ctx.Done()
				<-let
				return ctx.Err()
			})
			a, log, _ := watchingAgent(t, Config{Model: &taskModel{}}, src, agenttool.ConsentPerson)
			a.Subscribe(func(_ context.Context, ev Event) error {
				if _, ok := ev.(*RunEnd); ok {
					a.EndWatches(tc.reason)
				}
				return nil
			})
			prompted := make(chan error, 1)
			go func() {
				_, err := a.Prompt(context.Background(), openresponses.UserText("hello"))
				prompted <- err
			}()
			if err := next(t, prompted, "the run, ended with its source still watching"); err != nil {
				t.Fatal(err)
			}
			done := waitForWatches(t, a)
			stillWaiting(t, done)
			close(let)
			returned(t, done)
			if !log.has("ended source s " + tc.want) {
				t.Errorf("records = %q, want the watch ended as %q", log.list(), tc.want)
			}
			if got := a.EndedWatches(); len(got) != 1 || got[0].Reason != tc.want {
				t.Errorf("EndedWatches = %+v, want the reason %q", got, tc.want)
			}
			if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: newFakeSource()}); err != nil {
				t.Errorf("Watch after EndWatches: %v", err)
			}
		})
	}
}

// TestWatchedSourceHealthyPollResetsFailures: an attempt that told a
// position, a poll that answered, resets the count of failures in a
// row, so a source that alternates a healthy poll and a failure keeps
// going past MaxFailures.
func TestWatchedSourceHealthyPollResetsFailures(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	a.mu.Lock()
	a.hub().sleep = func(context.Context, time.Duration) error { return nil }
	a.mu.Unlock()
	var attempts atomic.Int32
	src := sourceFunc(func(ctx context.Context, _ string, sink agenttool.EventSink) error {
		n := attempts.Add(1)
		switch {
		case n >= 10:
			return nil
		case n%2 == 1:
			if err := sink.(agenttool.EventPositioner).Position(ctx, "p"); err != nil {
				return err
			}
		}
		return errors.New("refused")
	})
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src, MaxFailures: 3}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the ended record", func() bool {
		return slices.ContainsFunc(log.list(), func(r string) bool { return strings.HasPrefix(r, "ended source s") })
	})
	if !log.has("ended source s ended") {
		t.Fatalf("records = %q, want the watch to end as ended", log.list())
	}
	if n := attempts.Load(); n != 10 {
		t.Errorf("attempts = %d, want 10", n)
	}
}
