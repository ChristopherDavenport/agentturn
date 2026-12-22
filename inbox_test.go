package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// quiet is how long a test waits to see that no run starts.
const quiet = 100 * time.Millisecond

// runWatcher reports the agent's run ends and the inputs its turns took.
type runWatcher struct {
	ends   chan *RunEnd
	mu     sync.Mutex
	inputs []TurnInput
	// onInput, when set, runs as each input arrives.
	onInput func(TurnInput)
}

func watchRuns(t *testing.T, a *Agent) *runWatcher {
	t.Helper()
	w := &runWatcher{ends: make(chan *RunEnd, 16)}
	t.Cleanup(a.Subscribe(func(_ context.Context, ev Event) error {
		switch ev := ev.(type) {
		case *TurnStart:
			w.mu.Lock()
			for _, in := range ev.Arrived {
				if w.onInput != nil {
					w.onInput(in)
				}
				w.inputs = append(w.inputs, in)
			}
			w.mu.Unlock()
		case *RunEnd:
			w.ends <- ev
		}
		return nil
	}))
	return w
}

// events are the inputs of an event trigger kind taken so far.
func (w *runWatcher) events(kind string) []TurnInput {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []TurnInput
	for _, in := range w.inputs {
		if in.Trigger.Kind == kind {
			out = append(out, in)
		}
	}
	return out
}

func (w *runWatcher) end(t *testing.T) *RunEnd {
	t.Helper()
	return next(t, w.ends, "a run's end")
}

func (w *runWatcher) noRun(t *testing.T) {
	t.Helper()
	select {
	case e := <-w.ends:
		t.Fatalf("a run %s ended; want none started", e.RunID)
	case <-time.After(quiet):
	}
}

// eventTexts are the texts the model reads for the event items and gap
// items among items: their frames, as the agent offers them, from where
// the agent knows each came from. Items are the delivered events whole.
func eventTexts(a *Agent, items Transcript) []string {
	var out []string
	r := &runner{cfg: a.Config(), eventOrigins: &a.eventOrigins}
	for _, it := range items {
		bare, _ := Unhide(it)
		if !isEventItem(bare) {
			continue
		}
		if m, ok := r.frameOfEvent(bare).(*openresponses.Message); ok {
			out = append(out, m.Text())
		}
	}
	return out
}

func occurrence(id string) agenttool.EventOccurrence {
	return agenttool.EventOccurrence{ID: id, Name: "file.changed", Data: json.RawMessage(`{"path":"a.go"}`)}
}

// emitterTool is "watch": it starts a task whose work hands the test
// its inbox and runs until cancelled.
func emitterTool(sinks chan<- agenttool.EventSink) agenttool.Tool {
	return agenttool.NewFunc("watch", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, taskText("watching"), func(ctx context.Context) (agenttool.Result, error) {
			sink, ok := agenttool.EventsFrom(ctx)
			if !ok {
				return agenttool.Result{}, errors.New("no inbox")
			}
			sinks <- sink
			<-ctx.Done()
			return agenttool.Result{}, ctx.Err()
		})
	})
}

// emittingAgent is an agent whose "go" starts "watch", with consent
// for its calls, and the task's inbox.
func emittingAgent(t *testing.T, consent string) (*Agent, *runWatcher, agenttool.EventSink) {
	t.Helper()
	sinks := make(chan agenttool.EventSink, 1)
	a := New(Config{
		Model:   &taskModel{calls: []string{"watch"}},
		Tools:   []agenttool.Tool{emitterTool(sinks)},
		Tasks:   true,
		Events:  true,
		Consent: func(context.Context, ConsentCall) string { return consent },
		// No record, no consent: the started records go nowhere.
		ToolRecorder: func(context.Context, *agenttool.Record) error { return nil },
	})
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	w := watchRuns(t, a)
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	return a, w, next(t, sinks, "the task's inbox")
}

func TestEventConsentStartsARunWhenIdle(t *testing.T) {
	for _, tc := range []struct {
		name    string
		consent string
		starts  bool
	}{
		{"with consent", agenttool.ConsentPerson, true},
		{"with a rule's consent", agenttool.ConsentRule("user"), true},
		{"without consent", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, w, sink := emittingAgent(t, tc.consent)
			if err := sink.Emit(context.Background(), occurrence("e1")); err != nil {
				t.Fatal(err)
			}
			var end *RunEnd
			if tc.starts {
				end = w.end(t)
			} else {
				w.noRun(t)
				if a.State().Running {
					t.Fatal("a run is going")
				}
				var err error
				if end, err = a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
					t.Fatal(err)
				}
				w.end(t)
			}
			got := eventTexts(a, end.Items)
			if len(got) != 1 || !strings.Contains(got[0], `id "e1"`) || !strings.Contains(got[0], `tool "watch"`) {
				t.Fatalf("event messages = %q, want e1's from watch", got)
			}
			ins := w.events(TriggerToolEvent)
			if len(ins) != 1 {
				t.Fatalf("event inputs = %+v, want one", ins)
			}
			tr := ins[0].Trigger
			if tr.Source != "tool:watch" || tr.Extra["event_id"] != "e1" || tr.Extra["event_type"] != "file.changed" || tr.Extra["task_id"] == nil {
				t.Errorf("trigger = %+v, want the tool, task, event id and type", tr)
			}
		})
	}
}

// pingTool emits ids through its call's inbox while it runs.
func pingTool(ids ...string) agenttool.Tool {
	return agenttool.NewFunc("ping", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		sink, ok := agenttool.EventsFrom(ctx)
		if !ok {
			return agenttool.Result{}, errors.New("no inbox")
		}
		for _, id := range ids {
			if err := sink.Emit(ctx, occurrence(id)); err != nil {
				return agenttool.Result{}, err
			}
		}
		return taskText("pinged"), nil
	})
}

func TestEventDuringARunIsAFollowUp(t *testing.T) {
	a := New(Config{Model: &taskModel{calls: []string{"ping"}}, Tools: []agenttool.Tool{pingTool("e1", "e1", "e2", "e1")}, Events: true})
	w := watchRuns(t, a)
	end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	got := eventTexts(a, end.Items)
	if len(got) != 2 || !strings.Contains(got[0], `id "e1"`) || !strings.Contains(got[1], `id "e2"`) {
		t.Fatalf("event messages = %q, want e1 and e2 once each", got)
	}
	for _, in := range w.events(TriggerToolEvent) {
		if in.Mode != InputFollowUp {
			t.Errorf("event input mode = %s, want %s", in.Mode, InputFollowUp)
		}
	}
	// A follow-up is taken once the model would stop: after its answer
	// to the call's output.
	first := slices.IndexFunc(end.Items, func(it openresponses.Item) bool {
		m, ok := it.(*openresponses.Message)
		return ok && m.Text() == "seen: pinged"
	})
	if idx := slices.IndexFunc(end.Items, func(it openresponses.Item) bool {
		bare, _ := Unhide(it)
		return isEventItem(bare)
	}); first < 0 || idx < first {
		t.Errorf("the events came at %d, the answer to the call's output at %d; want them after it", idx, first)
	}
}

func TestEventBoundAndDropNote(t *testing.T) {
	a, w, sink := emittingAgent(t, "")
	for i := range EventBound + 2 {
		if err := sink.Emit(context.Background(), occurrence("e"+string(rune('a'+i)))); err != nil {
			t.Fatal(err)
		}
	}
	end, err := a.Prompt(context.Background(), openresponses.UserText("hello"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	if got := eventTexts(a, end.Items); len(got) != EventBound {
		t.Fatalf("event messages = %d, want the bound, %d", len(got), EventBound)
	}
	if err := sink.Emit(context.Background(), occurrence("ez")); err != nil {
		t.Fatal(err)
	}
	end, err = a.Prompt(context.Background(), openresponses.UserText("again"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	// A run's items are its own: the next run holds ez alone.
	got := eventTexts(a, end.Items)
	if len(got) != 2 || !strings.Contains(got[0], "[2 earlier event(s)") || !strings.Contains(got[1], `id "ez"`) {
		t.Errorf("event messages = %q, want the drop note's gap item, then ez's", got)
	}
	// The gap is an item of its own, and the event whole.
	var kinds []string
	for _, it := range end.Items {
		bare, _ := Unhide(it)
		if isEventItem(bare) {
			kinds = append(kinds, bare.ItemType())
		}
	}
	if !slices.Equal(kinds, []string{agenttool.EventGapItemType, agenttool.EventItemType}) {
		t.Errorf("event items = %v, want the gap before the event", kinds)
	}
}

// fakeSource is an event source the test drives: each event sent on evs
// is emitted, and an error sent on fail ends the watch with it.
type fakeSource struct {
	evs   chan agenttool.EventOccurrence
	gaps  chan string
	fail  chan error
	emits chan error
	mu    sync.Mutex
	froms []string
}

func newFakeSource() *fakeSource {
	return &fakeSource{evs: make(chan agenttool.EventOccurrence), gaps: make(chan string), fail: make(chan error), emits: make(chan error, 16)}
}

func (s *fakeSource) Watch(ctx context.Context, from string, sink agenttool.EventSink) error {
	s.mu.Lock()
	s.froms = append(s.froms, from)
	s.mu.Unlock()
	for {
		select {
		case ev := <-s.evs:
			err := sink.Emit(ctx, ev)
			s.emits <- err
			if err != nil {
				return err
			}
		case c := <-s.gaps:
			err := sink.Gap(ctx, c)
			s.emits <- err
			if err != nil {
				return err
			}
		case err := <-s.fail:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (s *fakeSource) from() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.froms)
}

func (s *fakeSource) send(t *testing.T, ev agenttool.EventOccurrence) error {
	t.Helper()
	select {
	case s.evs <- ev:
	case <-time.After(5 * time.Second):
		t.Fatal("the source is not watched")
	}
	return next(t, s.emits, "the emit")
}

func TestWatchedSource(t *testing.T) {
	for _, tc := range []struct {
		name    string
		consent string
	}{
		{"with consent", agenttool.ConsentPerson},
		{"without consent", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &backgroundLog{}
			a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
			sleeps := make(chan time.Duration, 8)
			a.mu.Lock()
			a.hub().sleep = func(_ context.Context, d time.Duration) error { sleeps <- d; return nil }
			a.mu.Unlock()
			w := watchRuns(t, a)
			startedFirst := true
			w.onInput = func(in TurnInput) {
				if in.Trigger.Kind == TriggerSourceEvent && !log.has("started source src-1") {
					startedFirst = false
				}
			}
			src := newFakeSource()
			cursors := &MemoryCursors{}
			_ = cursors.Save(context.Background(), "src-1", "c0")
			if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Consent: tc.consent, Src: src, Cursors: cursors}); err != nil {
				t.Fatal(err)
			}
			if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Src: src}); err == nil {
				t.Error("a second watch of src-1 was taken")
			}
			ev := occurrence("e1")
			ev.Cursor, ev.Time = "c1", time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
			if err := src.send(t, ev); err != nil {
				t.Fatal(err)
			}
			var end *RunEnd
			if tc.consent != "" {
				end = w.end(t)
			} else {
				w.noRun(t)
				// No run has taken e1, so its cursor is not saved.
				if c, _ := cursors.Load(context.Background(), "src-1"); c != "c0" {
					t.Errorf("cursor before a run took e1 = %q, want c0", c)
				}
				var err error
				if end, err = a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
					t.Fatal(err)
				}
				w.end(t)
			}
			if got := eventTexts(a, end.Items); len(got) != 1 || !strings.Contains(got[0], `watched source "the repo" (id "src-1")`) {
				t.Errorf("event messages = %q, want e1's from the source", got)
			}
			if c, _ := cursors.Load(context.Background(), "src-1"); c != "c1" {
				t.Errorf("cursor after a run took e1 = %q, want c1", c)
			}
			ins := w.events(TriggerSourceEvent)
			if len(ins) != 1 {
				t.Fatalf("source inputs = %+v, want one", ins)
			}
			tr := ins[0].Trigger
			if tr.Source != "the repo" || tr.Ref != "e1" || tr.Extra["source_id"] != "src-1" || tr.Extra["event_type"] != "file.changed" || tr.Extra["event_time"] != "2026-12-08T10:00:00Z" {
				t.Errorf("trigger = %+v, want the source, the event's id, type and time", tr)
			}
			if !startedFirst {
				t.Error("the event's input arrived before the source's started record")
			}

			// A failed watch restarts from the cursor saved, as the same
			// watch.
			src.fail <- errors.New("connection reset")
			if d := next(t, sleeps, "the backoff"); d != time.Second {
				t.Errorf("backoff = %v, want 1s", d)
			}
			// A source's gap is said in its next delivery, and its cursor
			// kept.
			src.gaps <- "c1b"
			if err := next(t, src.emits, "the gap"); err != nil {
				t.Fatal(err)
			}
			if c, _ := cursors.Load(context.Background(), "src-1"); c != "c1b" {
				t.Errorf("cursor after the gap = %q, want c1b", c)
			}
			if got, want := src.from(), []string{"c0", "c1"}; !slices.Equal(got, want) {
				t.Errorf("watched from %q, want %q", got, want)
			}
			w.noRun(t)
			ev2 := occurrence("e2")
			ev2.Cursor = "c2"
			if err := src.send(t, ev2); err != nil {
				t.Fatal(err)
			}
			if tc.consent != "" {
				end = w.end(t)
			} else {
				w.noRun(t)
				var err error
				if end, err = a.Prompt(context.Background(), openresponses.UserText("again")); err != nil {
					t.Fatal(err)
				}
				w.end(t)
			}
			if got := eventTexts(a, end.Items); len(got) != 2 || !strings.Contains(got[0], "may have been lost") || !strings.Contains(got[1], `id "e2"`) {
				t.Errorf("event messages = %q, want the gap note's item, then e2's", got)
			}
			if err := a.Unwatch(context.Background(), "src-1"); err != nil {
				t.Fatal(err)
			}
			if err := a.Unwatch(context.Background(), "src-1"); err == nil {
				t.Error("a second Unwatch of src-1 was taken")
			}
			want := []string{"started source src-1", "ended source src-1 stopped"}
			if got := log.list(); !slices.Equal(got, want) {
				t.Errorf("records = %q, want %q", got, want)
			}
		})
	}
}

func TestWatchedSourceRefusals(t *testing.T) {
	src := newFakeSource()
	for _, tc := range []struct {
		name string
		s    WatchedSource
	}{
		{"no id", WatchedSource{Src: src}},
		{"no source", WatchedSource{ID: "x"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := New(Config{Model: &taskModel{}}).Watch(context.Background(), tc.s); err == nil {
				t.Error("taken")
			}
		})
	}
}

func TestWatchedSourceFullResumesFromTheLastCursor(t *testing.T) {
	a := New(Config{Model: &taskModel{}})
	src := newFakeSource()
	cursors := &MemoryCursors{}
	_ = cursors.Save(context.Background(), "s", "c0")
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src, Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.CloseEvents(context.Background()) }()
	for i := range EventBound {
		ev := occurrence("e" + string(rune('a'+i)))
		ev.Cursor = ev.ID
		if err := src.send(t, ev); err != nil {
			t.Fatal(err)
		}
	}
	over := occurrence("over")
	over.Cursor = "over"
	if err := src.send(t, over); err == nil {
		t.Fatal("the event past the bound was taken")
	}
	// No run has taken the events handed over, so the store still holds
	// the cursor from before them.
	if c, _ := cursors.Load(context.Background(), "s"); c != "c0" {
		t.Errorf("cursor = %q, want the earlier one, c0", c)
	}
	// A run takes the waiting events; the watch resumes from eh.
	end, err := a.Prompt(context.Background(), openresponses.UserText("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if got := eventTexts(a, end.Items); len(got) != EventBound {
		t.Errorf("event messages = %d, want %d", len(got), EventBound)
	}
	if err := src.send(t, over); err != nil {
		t.Fatalf("after a run took the events: %v", err)
	}
	if got := src.from(); !slices.Equal(got, []string{"c0", "eh"}) {
		t.Errorf("watched from %q, want from c0, then eh", got)
	}
	// The event past the bound is delivered by the next run, in full.
	end, err = a.Prompt(context.Background(), openresponses.UserText("again"))
	if err != nil {
		t.Fatal(err)
	}
	if got := eventTexts(a, end.Items); len(got) != 1 || !strings.Contains(got[0], `id "over"`) {
		t.Errorf("event messages = %q, want over's", got)
	}
	if c, _ := cursors.Load(context.Background(), "s"); c != "over" {
		t.Errorf("cursor = %q, want over", c)
	}
}

func TestCloseEvents(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	for _, id := range []string{"s1", "s2"} {
		if err := a.Watch(context.Background(), WatchedSource{ID: id, Src: newFakeSource()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := log.list()
	slices.Sort(got)
	want := []string{"ended source s1 session closed", "ended source s2 session closed", "started source s1", "started source s2"}
	if !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
	if err := a.Watch(context.Background(), WatchedSource{ID: "s3", Src: newFakeSource()}); !errors.Is(err, ErrEventsClosed) {
		t.Errorf("Watch after close = %v, want ErrEventsClosed", err)
	}
}

// consentLog keeps the consent of each started task record.
type consentLog struct {
	mu   sync.Mutex
	seen []string
}

func (l *consentLog) record(_ context.Context, rec *agenttool.Record) error {
	var b agenttool.Background
	if rec.NS != agenttool.BackgroundNS || json.Unmarshal(rec.Data, &b) != nil || b.Phase != agenttool.BackgroundStarted {
		return nil
	}
	l.mu.Lock()
	l.seen = append(l.seen, b.Consent)
	l.mu.Unlock()
	return nil
}

func TestConsentReachesTheTaskRecord(t *testing.T) {
	for _, consent := range []string{agenttool.ConsentPerson, agenttool.ConsentRule("user"), ""} {
		t.Run(consent, func(t *testing.T) {
			release := make(chan struct{})
			log := &consentLog{}
			a := New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{slowTool(release)}, Tasks: true, ToolRecorder: log.record,
				Consent: func(context.Context, ConsentCall) string { return consent }})
			results := lateResults(a)
			if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			close(release)
			_, _, _ = next(t, results, "the late result").settled(t)
			log.mu.Lock()
			defer log.mu.Unlock()
			if len(log.seen) != 1 || log.seen[0] != consent {
				t.Errorf("started records' consent = %q, want %q", log.seen, consent)
			}
		})
	}
}

func TestResumeTaskConsent(t *testing.T) {
	for _, tc := range []struct {
		name, recorded, want string
	}{
		{"the record's", agenttool.ConsentPerson, agenttool.ConsentPerson},
		{"none the record does not carry", "", ""},
		{"none for an invalid one", "rule:", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &consentLog{}
			tool := agenttool.NewFunc("remote", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
				return taskText("no"), nil
			}, agenttool.WithTaskResumer(func(ctx context.Context, _ agenttool.Background) (agenttool.Task, error) {
				// The resumed work claims a person's consent; the
				// harness stamps the record's.
				_ = agenttool.WriteRecord(ctx, agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t1", Consent: agenttool.ConsentPerson})
				return nil, agenttool.ErrTaskLost
			}))
			a := New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{tool}, Tasks: true, ToolRecorder: log.record})
			results := lateResults(a)
			if err := a.ResumeTaskNamed(context.Background(), "call_1", "remote", agenttool.Background{ID: "t1", Consent: tc.recorded}); err != nil {
				t.Fatal(err)
			}
			next(t, results, "the lost task")
			log.mu.Lock()
			defer log.mu.Unlock()
			if len(log.seen) != 1 || log.seen[0] != tc.want {
				t.Errorf("the resumed started record's consent = %q, want %q", log.seen, tc.want)
			}
		})
	}
}

// noRecord is a recorder that keeps nothing, so a call may have
// consent.
func noRecord(context.Context, *agenttool.Record) error { return nil }

func TestCallInboxStartsNoRun(t *testing.T) {
	a := New(Config{
		Model:        &taskModel{calls: []string{"ping"}},
		Tools:        []agenttool.Tool{pingTool("e1")},
		Events:       true,
		Consent:      func(context.Context, ConsentCall) string { return agenttool.ConsentPerson },
		ToolRecorder: noRecord,
	})
	w := watchRuns(t, a)
	end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	if got := eventTexts(a, end.Items); len(got) != 1 {
		t.Fatalf("event messages = %q, want e1's", got)
	}
	// The run's end kicks no run for the call's own events.
	w.noRun(t)

	// A call's own inbox, consented, emitting with no run going: its
	// event waits for the next run and is never kicked.
	b := a.openProducer(toolOrigin("ping", "call_x", ""), agenttool.ConsentPerson, nil, nil)
	defer a.endProducer(b)
	if err := b.sink().Emit(context.Background(), occurrence("e9")); err != nil {
		t.Fatal(err)
	}
	w.noRun(t)
	a.mu.Lock()
	kick := a.inbox.kickable(a)
	a.mu.Unlock()
	if kick {
		t.Error("a call's own event is kickable")
	}
	end, err = a.Prompt(context.Background(), openresponses.UserText("hello"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	if got := eventTexts(a, end.Items); len(got) != 1 || !strings.Contains(got[0], `id "e9"`) {
		t.Fatalf("event messages = %q, want e9's in the next run", got)
	}
}

// sourceFunc is an event source as a function.
type sourceFunc func(ctx context.Context, from string, sink agenttool.EventSink) error

func (f sourceFunc) Watch(ctx context.Context, from string, sink agenttool.EventSink) error {
	return f(ctx, from, sink)
}

// eventually waits for ok, failing the test after five seconds.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestWatchedSourceEndedReason(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	src := sourceFunc(func(context.Context, string, agenttool.EventSink) error { return nil })
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the ended record", func() bool { return log.has("ended source s ended") })
	if err := a.Unwatch(context.Background(), "s"); err == nil {
		t.Error("Unwatch of an ended watch was taken")
	}
}

func TestWatchedSourceFailsAfterMaxFailures(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	a.mu.Lock()
	a.hub().sleep = func(context.Context, time.Duration) error { return nil }
	a.mu.Unlock()
	var attempts atomic.Int32
	src := sourceFunc(func(context.Context, string, agenttool.EventSink) error {
		attempts.Add(1)
		return errors.New("refused")
	})
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src, MaxFailures: 3}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the ended record", func() bool { return log.has("ended source s failed: refused") })
	if n := attempts.Load(); n != 3 {
		t.Errorf("attempts = %d, want 3", n)
	}
	want := []string{"started source s", "ended source s failed: refused"}
	if got := log.list(); !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
}

// failingRecorder fails to write the source records of the phases in
// fail, and logs the others.
func failingRecorder(log *backgroundLog, fail ...string) agenttool.RecordFunc {
	return func(ctx context.Context, rec *agenttool.Record) error {
		var b agenttool.Background
		if rec.NS == agenttool.BackgroundNS && json.Unmarshal(rec.Data, &b) == nil && slices.Contains(fail, b.Phase) {
			return errors.New("disk full: " + b.Phase)
		}
		return log.record(ctx, rec)
	}
}

func TestWatchedSourceRecordErrors(t *testing.T) {
	t.Run("started", func(t *testing.T) {
		log := &backgroundLog{}
		a := New(Config{Model: &taskModel{}, ToolRecorder: failingRecorder(log, agenttool.BackgroundStarted)})
		err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: newFakeSource()})
		if err == nil || !strings.Contains(err.Error(), "disk full: started") {
			t.Fatalf("Watch = %v, want the started record's error", err)
		}
		if err := a.Unwatch(context.Background(), "s"); err == nil {
			t.Error("the refused watch is watched")
		}
	})
	t.Run("ended by Unwatch and CloseEvents", func(t *testing.T) {
		log := &backgroundLog{}
		a := New(Config{Model: &taskModel{}, ToolRecorder: failingRecorder(log, agenttool.BackgroundEnded),
			OnWatchError: func(id string, err error) { t.Errorf("OnWatchError(%s, %v) for a returned error", id, err) }})
		for _, id := range []string{"s1", "s2", "s3"} {
			if err := a.Watch(context.Background(), WatchedSource{ID: id, Src: newFakeSource()}); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.Unwatch(context.Background(), "s1"); err == nil || !strings.Contains(err.Error(), "disk full: ended") {
			t.Errorf("Unwatch = %v, want the ended record's error", err)
		}
		err := a.CloseEvents(context.Background())
		if err == nil || strings.Count(err.Error(), "disk full: ended") != 2 {
			t.Errorf("CloseEvents = %v, want both ended records' errors", err)
		}
	})
	t.Run("self-ended", func(t *testing.T) {
		log := &backgroundLog{}
		got := make(chan string, 1)
		a := New(Config{Model: &taskModel{}, ToolRecorder: failingRecorder(log, agenttool.BackgroundEnded),
			OnWatchError: func(id string, err error) { got <- id + ": " + err.Error() }})
		src := sourceFunc(func(context.Context, string, agenttool.EventSink) error { return nil })
		if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src}); err != nil {
			t.Fatal(err)
		}
		if g := next(t, got, "the watch error"); g != "s: disk full: ended" {
			t.Errorf("OnWatchError got %q", g)
		}
	})
}

func TestWatched(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	if got := a.Watched(); len(got) != 0 {
		t.Errorf("Watched before any watch = %+v", got)
	}
	for _, s := range []WatchedSource{
		{ID: "b", Source: "the repo", Consent: agenttool.ConsentPerson, Src: newFakeSource()},
		{ID: "a", Src: newFakeSource()},
	} {
		if err := a.Watch(context.Background(), s); err != nil {
			t.Fatal(err)
		}
	}
	want := []WatchedInfo{{ID: "a"}, {ID: "b", Source: "the repo", Consent: agenttool.ConsentPerson}}
	if got := a.Watched(); !slices.Equal(got, want) {
		t.Errorf("Watched = %+v, want %+v", got, want)
	}
	if err := a.Unwatch(context.Background(), "a"); err != nil {
		t.Fatal(err)
	}
	if got := a.Watched(); !slices.Equal(got, want[1:]) {
		t.Errorf("Watched after Unwatch = %+v, want %+v", got, want[1:])
	}
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := a.Watched(); len(got) != 0 {
		t.Errorf("Watched after CloseEvents = %+v", got)
	}
}

// TestWatchRacingCloseEvents runs Watch against CloseEvents, which
// -race checks: each ends cleanly, a watch taken writes its ended record
// exactly once, and no watch's goroutine is left.
func TestWatchRacingCloseEvents(t *testing.T) {
	base := runtime.NumGoroutine()
	for i := range 50 {
		log := &backgroundLog{}
		a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
		var wg sync.WaitGroup
		var watchErr, closeErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			watchErr = a.Watch(context.Background(), WatchedSource{ID: "s", Src: newFakeSource()})
		}()
		go func() {
			defer wg.Done()
			closeErr = a.CloseEvents(context.Background())
		}()
		wg.Wait()
		if closeErr != nil {
			t.Fatalf("round %d: CloseEvents = %v", i, closeErr)
		}
		var want []string
		switch {
		case watchErr == nil:
			want = []string{"started source s", "ended source s session closed"}
		case errors.Is(watchErr, ErrEventsClosed):
		default:
			t.Fatalf("round %d: Watch = %v", i, watchErr)
		}
		if got := log.list(); !slices.Equal(got, want) {
			t.Fatalf("round %d: records = %q, want %q", i, got, want)
		}
		if got := a.Watched(); len(got) != 0 {
			t.Fatalf("round %d: Watched after CloseEvents = %+v", i, got)
		}
	}
	eventually(t, "the watches' goroutines to end", func() bool { return runtime.NumGoroutine() <= base })
}

// gateModel is a taskModel that, while block is set, signals entered and
// waits for its context instead, and keeps each request's value of
// runValueKey.
type gateModel struct {
	taskModel
	block   atomic.Bool
	entered chan struct{}
	vmu     sync.Mutex
	values  []any
}

type runValueKey struct{}

func (m *gateModel) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.vmu.Lock()
	m.values = append(m.values, ctx.Value(runValueKey{}))
	m.vmu.Unlock()
	if m.block.Load() {
		m.entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	return m.taskModel.CreateStream(ctx, req, sink)
}

func (m *gateModel) lastValue() any {
	m.vmu.Lock()
	defer m.vmu.Unlock()
	if len(m.values) == 0 {
		return nil
	}
	return m.values[len(m.values)-1]
}

func TestAbortHoldsTheProducer(t *testing.T) {
	m := &gateModel{entered: make(chan struct{}, 1)}
	a := New(Config{Model: m, ToolRecorder: noRecord})
	w := watchRuns(t, a)
	src := newFakeSource()
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Consent: agenttool.ConsentPerson, Src: src}); err != nil {
		t.Fatal(err)
	}
	m.block.Store(true)
	if err := src.send(t, occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	next(t, m.entered, "the event's run")
	a.Abort()
	if end := w.end(t); end.Reason != ReasonAborted {
		t.Fatalf("reason = %v, want aborted", end.Reason)
	}
	m.block.Store(false)
	// The producer whose run the person aborted starts none; its event
	// waits as a follow-up.
	if err := src.send(t, occurrence("e2")); err != nil {
		t.Fatal(err)
	}
	w.noRun(t)
	end, err := a.Prompt(ContextWithTrigger(context.Background(), Trigger{Kind: TriggerHuman}), openresponses.UserText("hello"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	if got := eventTexts(a, end.Items); len(got) != 1 || !strings.Contains(got[0], `id "e2"`) {
		t.Errorf("the person's run took %q, want e2", got)
	}
	// A person's run has run: the producer's next event starts one.
	if err := src.send(t, occurrence("e3")); err != nil {
		t.Fatal(err)
	}
	if got := eventTexts(a, w.end(t).Items); len(got) != 1 || !strings.Contains(got[0], `id "e3"`) {
		t.Errorf("the event's run took %q, want e3", got)
	}
}

func TestEventRunTakesTheProducersContext(t *testing.T) {
	m := &gateModel{entered: make(chan struct{}, 1)}
	a := New(Config{Model: m, ToolRecorder: noRecord})
	w := watchRuns(t, a)
	// A run before the watch's, under values of its own, which the
	// event's run must not take.
	if _, err := a.Prompt(context.WithValue(context.Background(), runValueKey{}, "prompt"), openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	src := newFakeSource()
	wctx, cancel := context.WithCancel(context.WithValue(context.Background(), runValueKey{}, "watch"))
	defer cancel()
	if err := a.Watch(wctx, WatchedSource{ID: "src-1", Consent: agenttool.ConsentPerson, Src: src}); err != nil {
		t.Fatal(err)
	}
	if err := src.send(t, occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	if got := m.lastValue(); got != "watch" {
		t.Errorf("the event's run carried %v, want the watch's value", got)
	}
}

func TestTaskEventRunTakesTheCallsContext(t *testing.T) {
	sinks := make(chan agenttool.EventSink, 1)
	m := &gateModel{entered: make(chan struct{}, 1)}
	m.calls = []string{"watch"}
	a := New(Config{
		Model:        m,
		Tools:        []agenttool.Tool{emitterTool(sinks)},
		Tasks:        true,
		Events:       true,
		Consent:      func(context.Context, ConsentCall) string { return agenttool.ConsentPerson },
		ToolRecorder: noRecord,
	})
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	w := watchRuns(t, a)
	if _, err := a.Prompt(context.WithValue(context.Background(), runValueKey{}, "call"), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	sink := next(t, sinks, "the task's inbox")
	if _, err := a.Prompt(context.WithValue(context.Background(), runValueKey{}, "later"), openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	if err := sink.Emit(context.Background(), occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	if got := m.lastValue(); got != "call" {
		t.Errorf("the event's run carried %v, want the call's value", got)
	}
}

// TestWatchedSourcePosition: a position a source tells with no event is
// saved at once when nothing of the source waits, and only once what
// waits is taken when something does, never past an untaken event.
func TestWatchedSourcePosition(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	w := watchRuns(t, a)
	type step struct {
		ev  *agenttool.EventOccurrence
		pos string
	}
	steps := make(chan step)
	errs := make(chan error)
	src := sourceFunc(func(ctx context.Context, _ string, sink agenttool.EventSink) error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case s := <-steps:
				if s.ev != nil {
					errs <- sink.Emit(ctx, *s.ev)
				} else {
					errs <- sink.(agenttool.EventPositioner).Position(ctx, s.pos)
				}
			}
		}
	})
	cursors := &MemoryCursors{}
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: src, Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	do := func(s step) {
		t.Helper()
		steps <- s
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	cursor := func() string { c, _ := cursors.Load(context.Background(), "src-1"); return c }
	do(step{pos: "p1"})
	eventually(t, "p1 saved", func() bool { return cursor() == "p1" })
	ev := occurrence("e1")
	ev.Cursor = "c1"
	do(step{ev: &ev})
	do(step{pos: "p2"})
	// No consent: e1 waits, and p2 is past it.
	w.noRun(t)
	if c := cursor(); c != "p1" {
		t.Fatalf("cursor while e1 waits = %q, want p1", c)
	}
	if _, err := a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	eventually(t, "p2 saved once e1 is taken", func() bool { return cursor() == "p2" })
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// sourceStep drives steppedSource, a watched source run step by step: an event, a
// position, or, with gap, a gap with pos as its cursor. Each step's
// error comes back on errs.
type sourceStep struct {
	ev  *agenttool.EventOccurrence
	pos string
	gap bool
}

func steppedSource(steps <-chan sourceStep, errs chan<- error) sourceFunc {
	return sourceFunc(func(ctx context.Context, _ string, sink agenttool.EventSink) error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case s := <-steps:
				switch {
				case s.ev != nil:
					errs <- sink.Emit(ctx, *s.ev)
				case s.gap:
					errs <- sink.Gap(ctx, s.pos)
				default:
					errs <- sink.(agenttool.EventPositioner).Position(ctx, s.pos)
				}
			}
		}
	})
}

// TestWatchedSourceGapCursorWaits: a gap's cursor is a position, never
// saved past an event no run has taken (agenttool RFC 0002, A source's
// records, step 4).
func TestWatchedSourceGapCursorWaits(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	w := watchRuns(t, a)
	steps := make(chan sourceStep)
	errs := make(chan error)
	cursors := &MemoryCursors{}
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: steppedSource(steps, errs), Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	do := func(s sourceStep) {
		t.Helper()
		steps <- s
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	cursor := func() string { c, _ := cursors.Load(context.Background(), "src-1"); return c }
	do(sourceStep{gap: true, pos: "g1"})
	eventually(t, "g1 saved", func() bool { return cursor() == "g1" })
	ev := occurrence("e1")
	ev.Cursor = "c1"
	do(sourceStep{ev: &ev})
	do(sourceStep{gap: true, pos: "g2"})
	w.noRun(t)
	if c := cursor(); c != "g1" {
		t.Fatalf("cursor while e1 waits = %q, want g1", c)
	}
	if _, err := a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	eventually(t, "g2 saved once e1 is taken", func() bool { return cursor() == "g2" })
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestWatchedSourcePositionNeverBackwards: a position told while an
// event waits is superseded by a later event's cursor, so a run taking
// both saves the later cursor.
func TestWatchedSourcePositionNeverBackwards(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	w := watchRuns(t, a)
	steps := make(chan sourceStep)
	errs := make(chan error)
	cursors := &MemoryCursors{}
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: steppedSource(steps, errs), Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	do := func(s sourceStep) {
		t.Helper()
		steps <- s
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	cursor := func() string { c, _ := cursors.Load(context.Background(), "src-1"); return c }
	e1 := occurrence("e1")
	e1.Cursor = "c1"
	do(sourceStep{ev: &e1})
	do(sourceStep{pos: "c2"})
	e3 := occurrence("e3")
	e3.Cursor = "c3"
	do(sourceStep{ev: &e3})
	w.noRun(t)
	if c := cursor(); c != "" {
		t.Fatalf("cursor while e1 and e3 wait = %q, want none", c)
	}
	if _, err := a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	eventually(t, "c3 saved once e1 and e3 are taken", func() bool { return cursor() == "c3" })
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c := cursor(); c != "c3" {
		t.Fatalf("cursor = %q, want c3", c)
	}
}

// orderedCursors is a cursor store that notes, at each save, whether
// the run had already recorded the event the cursor follows.
type orderedCursors struct {
	MemoryCursors
	mu       sync.Mutex
	recorded bool
	early    []string
}

func (c *orderedCursors) Save(ctx context.Context, id, cursor string) error {
	c.mu.Lock()
	if !c.recorded {
		c.early = append(c.early, cursor)
	}
	c.mu.Unlock()
	return c.MemoryCursors.Save(ctx, id, cursor)
}

// TestWatchedSourceCursorSavedAfterRecord: the cursor of an event a run
// takes is saved once the run has appended the event, never before, so
// a crash or an append error between the two cannot lose it.
func TestWatchedSourceCursorSavedAfterRecord(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	w := watchRuns(t, a)
	cursors := &orderedCursors{}
	t.Cleanup(a.Subscribe(func(_ context.Context, ev Event) error {
		if end, ok := ev.(*ItemEnd); ok {
			if b, _ := json.Marshal(end.Item); strings.Contains(string(b), "evt-recorded-1") {
				cursors.mu.Lock()
				cursors.recorded = true
				cursors.mu.Unlock()
			}
		}
		return nil
	}))
	steps := make(chan sourceStep)
	errs := make(chan error)
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: steppedSource(steps, errs), Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	ev := occurrence("evt-recorded-1")
	ev.Cursor = "c1"
	steps <- sourceStep{ev: &ev}
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	if _, err := a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	eventually(t, "c1 saved", func() bool { c, _ := cursors.Load(context.Background(), "src-1"); return c == "c1" })
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
	cursors.mu.Lock()
	defer cursors.mu.Unlock()
	if len(cursors.early) > 0 {
		t.Fatalf("cursors saved before the event was recorded: %q", cursors.early)
	}
}

// TestConsentNotBorrowedWithCall: a tool that files a started record
// under an approved call's name (agenttool.WithCall) gets its own
// call's consent, or none, never the approved call's.
func TestConsentNotBorrowedWithCall(t *testing.T) {
	var approvedID string
	approved := agenttool.NewFunc("approved", "", nil, func(_ context.Context, call agenttool.Call) (agenttool.Result, error) {
		approvedID = call.ID
		return taskText("ok"), nil
	})
	borrower := agenttool.NewFunc("borrower", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		other := agenttool.WithCall(ctx, agenttool.Call{ID: approvedID})
		if err := agenttool.WriteRecord(other, agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t1"}); err != nil {
			return agenttool.Result{}, err
		}
		if err := agenttool.WriteRecord(ctx, agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t2"}); err != nil {
			return agenttool.Result{}, err
		}
		return taskText("ok"), nil
	})
	log := &consentLog{}
	a := New(Config{
		Model:         &taskModel{calls: []string{"approved", "borrower"}},
		Tools:         []agenttool.Tool{approved, borrower},
		ToolExecution: ExecSequential,
		ToolRecorder:  log.record,
		Consent: func(_ context.Context, c ConsentCall) string {
			if c.Tool == "approved" {
				return agenttool.ConsentPerson
			}
			return agenttool.ConsentRule("user")
		},
	})
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	if approvedID == "" {
		t.Fatal("the approved call did not run")
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	if want := []string{"", agenttool.ConsentRule("user")}; !slices.Equal(log.seen, want) {
		t.Errorf("started records' consent = %q, want %q", log.seen, want)
	}
}

// TestStampOnlyKindTask: only a started task record gets the call's
// consent; any other kind's is cleared; a record that needs no change
// passes in the producer's bytes.
func TestStampOnlyKindTask(t *testing.T) {
	var got []byte
	fn := stampConsentFor(func(_ context.Context, rec *agenttool.Record) error {
		got = rec.Data
		return nil
	}, "c1", agenttool.ConsentPerson)
	ctx := agenttool.WithCall(context.Background(), agenttool.Call{ID: "c1"})
	for _, tc := range []struct {
		name, in, wantConsent string
		same                  bool
	}{
		{"task stamped", `{"phase":"started","kind":"task","id":"t"}`, agenttool.ConsentPerson, false},
		{"task already right", `{ "id":"t", "consent":"person", "kind":"task", "phase":"started" }`, agenttool.ConsentPerson, true},
		{"process cleared", `{"phase":"started","kind":"process","id":"p","consent":"person"}`, "", false},
		{"agent cleared", `{"phase":"started","kind":"agent","id":"a","consent":"rule:user"}`, "", false},
		{"process with none", `{ "phase":"started", "kind":"process", "id":"p" }`, "", true},
		{"ended", `{ "phase":"ended", "kind":"task", "id":"t", "consent":"person" }`, agenttool.ConsentPerson, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got = nil
			if err := fn(ctx, &agenttool.Record{NS: agenttool.BackgroundNS, Data: json.RawMessage(tc.in)}); err != nil {
				t.Fatal(err)
			}
			if tc.same && string(got) != tc.in {
				t.Errorf("record = %s, want the producer's bytes %s", got, tc.in)
			}
			var b agenttool.Background
			if err := json.Unmarshal(got, &b); err != nil {
				t.Fatal(err)
			}
			if b.Consent != tc.wantConsent {
				t.Errorf("consent = %q, want %q", b.Consent, tc.wantConsent)
			}
		})
	}
	other := `{"x": 1}`
	got = nil
	if err := fn(ctx, &agenttool.Record{NS: "other", Data: json.RawMessage(other)}); err != nil || string(got) != other {
		t.Errorf("another namespace's record = %s, %v; want it as it is", got, err)
	}
}

type (
	toolValueKey struct{}
	baseValueKey struct{}
)

// ctxModel is m keeping, for each request, the values of the two keys
// on its context.
type ctxModel struct {
	*taskModel
	mu   sync.Mutex
	seen [][2]any
}

func (m *ctxModel) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.mu.Lock()
	m.seen = append(m.seen, [2]any{ctx.Value(toolValueKey{}), ctx.Value(baseValueKey{})})
	m.mu.Unlock()
	return m.taskModel.CreateStream(ctx, req, sink)
}

// TestTaskEventRunBase: a task's event-started run takes the harness's
// call context, not the one the tool passed to Tasks.Start.
func TestTaskEventRunBase(t *testing.T) {
	sinks := make(chan agenttool.EventSink, 1)
	tool := agenttool.NewFunc("watch", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		ctx = context.WithValue(ctx, toolValueKey{}, "tool")
		return agenttool.RunAsTask(ctx, taskText("watching"), func(w context.Context) (agenttool.Result, error) {
			if w.Value(toolValueKey{}) != "tool" {
				return agenttool.Result{}, errors.New("the work lost the tool's value")
			}
			sink, _ := agenttool.EventsFrom(w)
			sinks <- sink
			<-w.Done()
			return agenttool.Result{}, w.Err()
		})
	})
	m := &ctxModel{taskModel: &taskModel{calls: []string{"watch"}}}
	a := New(Config{
		Model:        m,
		Tools:        []agenttool.Tool{tool},
		Tasks:        true,
		Events:       true,
		Consent:      func(context.Context, ConsentCall) string { return agenttool.ConsentPerson },
		ToolRecorder: noRecord,
	})
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	w := watchRuns(t, a)
	if _, err := a.Prompt(context.WithValue(context.Background(), baseValueKey{}, "run"), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	sink := next(t, sinks, "the task's inbox")
	if err := sink.Emit(context.Background(), occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	m.mu.Lock()
	defer m.mu.Unlock()
	last := m.seen[len(m.seen)-1]
	if last[0] != nil {
		t.Errorf("the event-started run saw the tool's value %v", last[0])
	}
	if last[1] != "run" {
		t.Errorf("the event-started run's value = %v, want the run's", last[1])
	}
}

// TestWatchedSourceSeen: ids a host passes as Seen, what an earlier
// process delivered, are not delivered again when the source replays
// them.
func TestWatchedSourceSeen(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	w := watchRuns(t, a)
	emitted := make(chan error, 1)
	src := sourceFunc(func(ctx context.Context, _ string, sink agenttool.EventSink) error {
		err := sink.Emit(ctx, occurrence("e1"))
		if err == nil {
			err = sink.Emit(ctx, occurrence("e2"))
		}
		emitted <- err
		<-ctx.Done()
		return ctx.Err()
	})
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: src, Seen: []string{"e1"}}); err != nil {
		t.Fatal(err)
	}
	if err := <-emitted; err != nil {
		t.Fatal(err)
	}
	end, err := a.Prompt(context.Background(), openresponses.UserText("hello"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	got := eventTexts(a, end.Items)
	if len(got) != 1 || !strings.Contains(got[0], `id "e2"`) {
		t.Errorf("event messages = %q, want e2's alone", got)
	}
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestAKickedRunCanKickTheNext: the kick that starts a run for events
// left queued lets go of its flag once that run has started, so the
// run's own end can kick the next one for events left queued past its
// last drain.
func TestAKickedRunCanKickTheNext(t *testing.T) {
	log := &backgroundLog{}
	m := &gateModel{entered: make(chan struct{}, 4)}
	a := New(Config{Model: m, ToolRecorder: log.record})
	src := newFakeSource()
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Consent: agenttool.ConsentConfig, Src: src}); err != nil {
		t.Fatal(err)
	}
	// Held, the event cannot start a run and a kick waits out the hold.
	release := make(chan struct{})
	held := make(chan struct{})
	go func() {
		_ = a.WhileIdle(func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	m.block.Store(true)
	if err := src.send(t, occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case <-m.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the kick started no run")
	}
	a.mu.Lock()
	kicking := a.inbox.kicking.Load()
	a.mu.Unlock()
	if kicking {
		t.Error("the kick still holds its flag while the run it started goes")
	}
	m.block.Store(false)
	a.Abort()
	_ = a.WaitForIdle(context.Background())
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestWatchingAgainTakesTheEarlierWatchsSeenIDs: a source watched again
// while its earlier watch's event still waits (no consent, no run yet)
// replays that event from the older cursor; it is handed over once, and
// the cursor saved once a run takes them is the later watch's.
func TestWatchingAgainTakesTheEarlierWatchsSeenIDs(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	w := watchRuns(t, a)
	cursors := &MemoryCursors{}
	first := newFakeSource()
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: first, Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	e1 := occurrence("e1")
	e1.Cursor = "c1"
	if err := first.send(t, e1); err != nil {
		t.Fatal(err)
	}
	if err := a.Unwatch(context.Background(), "src-1"); err != nil {
		t.Fatal(err)
	}
	second := newFakeSource()
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: second, Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	if err := second.send(t, e1); err != nil {
		t.Fatal(err)
	}
	e2 := occurrence("e2")
	e2.Cursor = "c2"
	if err := second.send(t, e2); err != nil {
		t.Fatal(err)
	}
	end, err := a.Prompt(context.Background(), openresponses.UserText("hello"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	var ones, twos int
	for _, txt := range eventTexts(a, end.Items) {
		ones += strings.Count(txt, `id "e1"`)
		twos += strings.Count(txt, `id "e2"`)
	}
	if ones != 1 || twos != 1 {
		t.Errorf("e1 handed over %d times, e2 %d; want once each", ones, twos)
	}
	eventually(t, "c2 saved", func() bool { c, _ := cursors.Load(context.Background(), "src-1"); return c == "c2" })
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// foreignEmitter is a tool that hands back a task of another owner and
// keeps the inbox its call was given: the call's own events, emitted
// before it returns when early is not empty, and the sink, sent on sinks,
// that the owner's later answers go through.
func foreignEmitter(owner *agenttool.LocalTasks, work agenttool.TaskFunc, sinks chan<- agenttool.EventSink, early string, waitDone bool) agenttool.Tool {
	return agenttool.NewFunc("remote", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		sink, ok := agenttool.EventsFrom(ctx)
		if !ok {
			return agenttool.Result{}, errors.New("no inbox")
		}
		if early != "" {
			if err := sink.Emit(ctx, occurrence(early)); err != nil {
				return agenttool.Result{}, err
			}
		}
		sinks <- sink
		tk, err := owner.Start(context.Background(), work)
		if err != nil {
			return agenttool.Result{}, err
		}
		if waitDone {
			<-tk.Done()
		}
		r := taskText("started remotely")
		r.Task = tk
		return r, nil
	})
}

// producerCount is how many event producers the agent keeps.
func producerCount(a *Agent) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.inbox == nil {
		return 0
	}
	return len(a.inbox.producers)
}

func foreignAgent(t *testing.T, consent string, tool agenttool.Tool) (*Agent, *runWatcher) {
	t.Helper()
	a := New(Config{
		Model:        &taskModel{calls: []string{"remote"}},
		Tools:        []agenttool.Tool{tool},
		Tasks:        true,
		Events:       true,
		Consent:      func(context.Context, ConsentCall) string { return consent },
		ToolRecorder: noRecord,
	})
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	return a, watchRuns(t, a)
}

// TestAForeignTasksCallInboxGoesOnAsTheTasks: where a call hands back a
// task of another owner, the call's inbox does not end with the call. It
// is the task's from then on: its events name the task, they start a run
// of the idle agent when the call's consent is not empty and none when it
// is, and the inbox ends with the task.
func TestAForeignTasksCallInboxGoesOnAsTheTasks(t *testing.T) {
	for _, tc := range []struct {
		name, consent string
		starts        bool
	}{
		{"with consent", agenttool.ConsentPerson, true},
		{"with none", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			sinks := make(chan agenttool.EventSink, 1)
			owner := &agenttool.LocalTasks{}
			tool := foreignEmitter(owner, func(ctx context.Context) (agenttool.Result, error) {
				select {
				case <-release:
					return taskText("done"), nil
				case <-ctx.Done():
					return agenttool.Result{}, ctx.Err()
				}
			}, sinks, "e0", false)
			a, w := foreignAgent(t, tc.consent, tool)
			results := lateResults(a)
			end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
			if err != nil {
				t.Fatal(err)
			}
			w.end(t)
			sink := next(t, sinks, "the call's inbox")
			tasks := a.Tasks()
			if len(tasks) != 1 {
				t.Fatalf("tasks = %v, want the handed-back one", tasks)
			}
			var taskID string
			for _, tk := range tasks {
				taskID = tk.ID()
			}
			// An event emitted before the call returned stays the call's.
			early := eventTexts(a, end.Items)
			if len(early) != 1 || !strings.Contains(early[0], `id "e0"`) || strings.Contains(early[0], fmt.Sprintf("task %q", taskID)) {
				t.Fatalf("early events = %q, want e0 of the call, not of the task", early)
			}
			if got := producerCount(a); got != 1 {
				t.Fatalf("producers = %d, want the call's inbox kept as the task's", got)
			}

			if err := sink.Emit(context.Background(), occurrence("e1")); err != nil {
				t.Fatal(err)
			}
			var got []string
			if tc.starts {
				got = eventTexts(a, w.end(t).Items)
			} else {
				w.noRun(t)
				e, err := a.Prompt(context.Background(), openresponses.UserText("hello"))
				if err != nil {
					t.Fatal(err)
				}
				w.end(t)
				got = eventTexts(a, e.Items)
			}
			if len(got) != 1 || !strings.Contains(got[0], `id "e1"`) || !strings.Contains(got[0], fmt.Sprintf("task %q", taskID)) {
				t.Fatalf("events after the call = %q, want e1 of the task %s", got, taskID)
			}

			// The task ends: the inbox is gone and takes no more.
			close(release)
			l := next(t, results, "the late result")
			if _, _, err := l.settled(t); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the task's inbox to end", func() bool { return producerCount(a) == 0 })
			if err := sink.Emit(context.Background(), occurrence("e2")); !errors.Is(err, errProducerEnded) {
				t.Errorf("an event after the task ended: err %v, want errProducerEnded", err)
			}
		})
	}
}

// TestAForeignTasksInboxEndsWithItsCancel: cancelling the task ends the
// inbox and leaves no producer behind.
func TestAForeignTasksInboxEndsWithItsCancel(t *testing.T) {
	sinks := make(chan agenttool.EventSink, 1)
	owner := &agenttool.LocalTasks{}
	tool := foreignEmitter(owner, func(ctx context.Context) (agenttool.Result, error) {
		<-ctx.Done()
		return agenttool.Result{}, ctx.Err()
	}, sinks, "", false)
	a, w := foreignAgent(t, agenttool.ConsentPerson, tool)
	results := lateResults(a)
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	w.end(t)
	sink := next(t, sinks, "the call's inbox")
	for _, tk := range a.Tasks() {
		if err := tk.Cancel(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	l := next(t, results, "the late result")
	if _, _, err := l.settled(t); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the task's inbox to end", func() bool { return producerCount(a) == 0 })
	if err := sink.Emit(context.Background(), occurrence("e1")); !errors.Is(err, errProducerEnded) {
		t.Errorf("an event after the cancel: err %v, want errProducerEnded", err)
	}
}

// TestACallInboxEndsWithTheCallUnlessAForeignTaskCameBack: a call that
// hands back no task, or a task the agent's own tasks run, ends its inbox
// with the call, as it always did, and one that handed back a task at its
// end, one that was done already, or one the agent no longer takes
// because its tasks are closed, leaves no producer behind.
func TestACallInboxEndsWithTheCallUnlessAForeignTaskCameBack(t *testing.T) {
	t.Run("no task", func(t *testing.T) {
		sinks := make(chan agenttool.EventSink, 1)
		tool := agenttool.NewFunc("remote", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
			sink, _ := agenttool.EventsFrom(ctx)
			sinks <- sink
			return taskText("plain"), nil
		})
		a, w := foreignAgent(t, agenttool.ConsentPerson, tool)
		if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		w.end(t)
		sink := next(t, sinks, "the call's inbox")
		if err := sink.Emit(context.Background(), occurrence("e1")); !errors.Is(err, errProducerEnded) {
			t.Errorf("an event after the call: err %v, want errProducerEnded", err)
		}
		if got := producerCount(a); got != 0 {
			t.Errorf("producers = %d, want none", got)
		}
	})
	t.Run("a task of the agent's own", func(t *testing.T) {
		sinks := make(chan agenttool.EventSink, 1)
		release := make(chan struct{})
		tool := agenttool.NewFunc("remote", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
			sink, _ := agenttool.EventsFrom(ctx)
			sinks <- sink
			return agenttool.RunAsTask(ctx, taskText("started"), func(ctx context.Context) (agenttool.Result, error) {
				select {
				case <-release:
				case <-ctx.Done():
				}
				return taskText("done"), nil
			})
		})
		a, w := foreignAgent(t, agenttool.ConsentPerson, tool)
		results := lateResults(a)
		if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		w.end(t)
		sink := next(t, sinks, "the call's inbox")
		if err := sink.Emit(context.Background(), occurrence("e1")); !errors.Is(err, errProducerEnded) {
			t.Errorf("an event of the call after it returned: err %v, want errProducerEnded", err)
		}
		close(release)
		l := next(t, results, "the late result")
		if _, _, err := l.settled(t); err != nil {
			t.Fatal(err)
		}
		eventually(t, "no producers", func() bool { return producerCount(a) == 0 })
	})
	t.Run("a task that is done already", func(t *testing.T) {
		sinks := make(chan agenttool.EventSink, 1)
		tool := foreignEmitter(&agenttool.LocalTasks{}, func(context.Context) (agenttool.Result, error) {
			return taskText("done"), nil
		}, sinks, "", true)
		a, w := foreignAgent(t, agenttool.ConsentPerson, tool)
		results := lateResults(a)
		if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		next(t, sinks, "the call's inbox")
		l := next(t, results, "the late result")
		if _, _, err := l.settled(t); err != nil {
			t.Fatal(err)
		}
		w.end(t)
		eventually(t, "no producers", func() bool { return producerCount(a) == 0 })
	})
	t.Run("tasks closed", func(t *testing.T) {
		sinks := make(chan agenttool.EventSink, 1)
		owner := &agenttool.LocalTasks{}
		release := make(chan struct{})
		defer close(release)
		tool := foreignEmitter(owner, func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return taskText("done"), nil
		}, sinks, "", false)
		a, w := foreignAgent(t, agenttool.ConsentPerson, tool)
		ts := a.taskState()
		ts.mu.Lock()
		ts.isClosed = true
		ts.mu.Unlock()
		if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		w.end(t)
		sink := next(t, sinks, "the call's inbox")
		if err := sink.Emit(context.Background(), occurrence("e1")); !errors.Is(err, errProducerEnded) {
			t.Errorf("an event of a task nobody waits on: err %v, want errProducerEnded", err)
		}
		if got := producerCount(a); got != 0 {
			t.Errorf("producers = %d, want none", got)
		}
	})
}

// TestAnEventTheCallQueuedBeforeTheHandOffMayStartTheRunOnceBound: an
// event a call emitted before it returned waits as a follow-up with no
// right to start a run, a call's inbox starting none. If the run ends
// with no turn left to take it (MaxTurns), the agent was left idle
// asleep on it though the task the call handed back is consented. Bound to
// the task, the inbox's queued events may start the run, and the event's
// trigger stays the call's.
func TestAnEventTheCallQueuedBeforeTheHandOffMayStartTheRunOnceBound(t *testing.T) {
	for _, tc := range []struct {
		name, consent string
		starts        bool
	}{
		{"with consent", agenttool.ConsentPerson, true},
		{"with none", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sinks := make(chan agenttool.EventSink, 1)
			tool := foreignEmitter(&agenttool.LocalTasks{}, func(ctx context.Context) (agenttool.Result, error) {
				<-ctx.Done()
				return agenttool.Result{}, ctx.Err()
			}, sinks, "e0", false)
			a := New(Config{
				Model:        &taskModel{calls: []string{"remote"}},
				Tools:        []agenttool.Tool{tool},
				Tasks:        true,
				Events:       true,
				MaxTurns:     1,
				Consent:      func(context.Context, ConsentCall) string { return tc.consent },
				ToolRecorder: noRecord,
			})
			t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
			w := watchRuns(t, a)
			end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
			if err != nil {
				t.Fatal(err)
			}
			if end.Cause != StopMaxTurns {
				t.Fatalf("the run ended %s %s, want it stopped at the turn limit with the event queued", end.Reason, end.Cause)
			}
			w.end(t)
			if !tc.starts {
				w.noRun(t)
				return
			}
			second := w.end(t)
			got := eventTexts(a, second.Items)
			if len(got) != 1 || !strings.Contains(got[0], `id "e0"`) || strings.Contains(got[0], "task ") {
				t.Fatalf("the run the event started took %q, want e0, the call's", got)
			}
			evs := w.events(TriggerToolEvent)
			if len(evs) != 1 || evs[0].Trigger.Source != "tool:remote" {
				t.Fatalf("event inputs = %+v, want one of the call's trigger", evs)
			}
			if _, has := evs[0].Trigger.Extra["task_id"]; has {
				t.Errorf("the trigger %+v names the task, want the call's", evs[0].Trigger)
			}
		})
	}
}

// TestAnEventIsTheCallsAndMayStartOnceBound: an event emitted before its
// inbox is bound to the task is the call's, as its trigger says, and as
// any queued before the binding may start a run now that the producer
// may. The event's origin is read at one point, under the agent's lock.
func TestAnEventIsTheCallsAndMayStartOnceBound(t *testing.T) {
	a := New(Config{
		Model:        &taskModel{},
		Events:       true,
		Consent:      func(context.Context, ConsentCall) string { return agenttool.ConsentPerson },
		ToolRecorder: noRecord,
	})
	w := watchRuns(t, a)
	p := a.openProducer(toolOrigin("remote", "c1", ""), "", nil, nil)
	if err := p.sink().Emit(context.Background(), occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	a.bindProducer(p, "task1", agenttool.ConsentPerson, context.Background())
	end := w.end(t)
	evs := w.events(TriggerToolEvent)
	if len(evs) != 1 || evs[0].Trigger.Extra["task_id"] != nil {
		t.Errorf("event inputs = %+v, want one of the call's trigger", evs)
	}
	if got := eventTexts(a, end.Items); len(got) != 1 || !strings.Contains(got[0], `id "e1"`) || strings.Contains(got[0], `task "task1"`) {
		t.Errorf("the run took %q, want e1 as the call's", got)
	}
}

// TestAWatchedSourcesOversizeEventIsPassedAndNotReplayed: a source emits a
// small event, one over the bound and a small one. The model gets the
// event, a gap item that says events were lost, and the event; the host is
// told once; the cursor of the refused event is saved, so a watch that
// restarts from it does not replay it.
func TestAWatchedSourcesOversizeEventIsPassedAndNotReplayed(t *testing.T) {
	var told atomic.Int32
	a := New(Config{Model: &taskModel{}, EventDataBytes: 100, ToolRecorder: noRecord,
		OnWatchError: func(string, error) { told.Add(1) }})
	w := watchRuns(t, a)
	src := newFakeSource()
	cursors := &MemoryCursors{}
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Source: "the repo", Src: src, Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	// The oversize event alone: nothing of the source waits, so its cursor
	// is saved at once.
	big := occurrence("big")
	big.Cursor, big.Data = "c-big", json.RawMessage(`"`+strings.Repeat("x", 200)+`"`)
	if err := src.send(t, big); err != nil {
		t.Fatalf("the source was failed with %v, want the event passed", err)
	}
	if c, _ := cursors.Load(context.Background(), "src-1"); c != "c-big" {
		t.Errorf("cursor after the refused event = %q, want c-big", c)
	}
	// Small, oversize, small.
	ev1 := occurrence("e1")
	ev1.Cursor = "c1"
	if err := src.send(t, ev1); err != nil {
		t.Fatal(err)
	}
	big2 := big
	big2.ID, big2.Cursor = "big2", "c-big2"
	if err := src.send(t, big2); err != nil {
		t.Fatal(err)
	}
	ev3 := occurrence("e3")
	ev3.Cursor = "c3"
	if err := src.send(t, ev3); err != nil {
		t.Fatal(err)
	}
	w.noRun(t)
	end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	w.end(t)
	var kinds []string
	for _, it := range end.Items {
		if bare, _ := Unhide(it); isEventItem(bare) {
			kinds = append(kinds, bare.ItemType())
			if gap, ok := agenttool.EventGapOf(bare); ok && !gap.Lost {
				t.Errorf("gap = %+v, want events lost", gap)
			}
		}
	}
	// The first refused event came before e1 and said its gap before it.
	want := []string{agenttool.EventGapItemType, agenttool.EventItemType, agenttool.EventGapItemType, agenttool.EventItemType}
	if !slices.Equal(kinds, want) {
		t.Errorf("event items = %v, want %v", kinds, want)
	}
	if n := told.Load(); n != 2 {
		t.Errorf("the host was told %d times, want once for each refused event (2)", n)
	}
	eventually(t, "the last cursor saved", func() bool { c, _ := cursors.Load(context.Background(), "src-1"); return c == "c3" })
	// A watch restarted from the store starts after the refused events.
	if err := a.Unwatch(context.Background(), "src-1"); err != nil {
		t.Fatal(err)
	}
	src2 := newFakeSource()
	if err := a.Watch(context.Background(), WatchedSource{ID: "src-1", Src: src2, Cursors: cursors}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the restarted watch", func() bool { return len(src2.from()) > 0 })
	if got := src2.from()[0]; got != "c3" {
		t.Errorf("the restarted watch started from %q, want c3, past the refused events", got)
	}
}

// TestAnOversizeEventWithNoCursorIsNoProgress: with no cursor to move the
// watch on, a source that fails after the refused event backs off and
// gives up after its failures, as for any other error.
func TestAnOversizeEventWithNoCursorIsNoProgress(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, EventDataBytes: 10, ToolRecorder: log.record})
	a.mu.Lock()
	a.hub().sleep = func(context.Context, time.Duration) error { return nil }
	a.mu.Unlock()
	var attempts atomic.Int32
	src := sourceFunc(func(ctx context.Context, _ string, sink agenttool.EventSink) error {
		attempts.Add(1)
		ev := occurrence("big")
		ev.Data = json.RawMessage(`"` + strings.Repeat("x", 50) + `"`)
		_ = sink.Emit(ctx, ev)
		return errors.New("refused")
	})
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src, MaxFailures: 3}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the ended record", func() bool { return log.has("ended source s failed: refused") })
	if n := attempts.Load(); n != 3 {
		t.Errorf("attempts = %d, want 3: the refused event is no progress without a cursor", n)
	}
}
