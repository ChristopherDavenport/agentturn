package session

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// emitting is a tool "slow" that emits an event through its call's inbox
// before it returns, so the event waits for the run to take it when it
// would end.
func emitting(t *testing.T, payload string) agenttool.Tool {
	return agenttool.NewFunc("slow", "emits an event", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		sink, ok := agenttool.EventsFrom(ctx)
		if !ok {
			t.Error("the call has no inbox")
			return agenttool.Text("no inbox"), nil
		}
		if err := sink.Emit(ctx, agenttool.EventOccurrence{ID: "e1", Name: "file.changed", Data: json.RawMessage(payload)}); err != nil {
			t.Error(err)
		}
		return agenttool.Text("emitted"), nil
	})
}

// eventRig is a recorded agent whose first run takes one event, under an
// adapter that runs Present.
func newEventRig(t *testing.T, model *presenter) *presentedRig {
	t.Helper()
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	g := &presentedRig{store: store, rec: rec, s: s, model: model, release: make(chan struct{})}
	g.cfg = agentturn.Config{Model: model, ModelName: "m", Tools: []agenttool.Tool{emitting(t, `{"path":"a.go"}`)}, Events: true,
		ToolRecorder: rec.RecordFunc(), PresentRequest: rec.PresentRequest}
	g.a = agentturn.New(g.cfg)
	rec.Attach(g.a)
	return g
}

func (g *presentedRig) runEvent(t *testing.T) {
	t.Helper()
	if end, err := g.a.Prompt(context.Background(), openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	s, err := g.store.Open(context.Background(), g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	g.s = s
}

// eventEntry is the item entry of s holding the event.
func eventEntry(t *testing.T, s *agentsession.Session) *agentsession.ItemEntry {
	t.Helper()
	for _, e := range s.Path(s.Leaf()) {
		if it, ok := e.(*agentsession.ItemEntry); ok && it.Item.ItemType() == agenttool.EventItemType {
			return it
		}
	}
	t.Fatalf("no event item on the path: %s", entryTypes(s))
	return nil
}

func TestAnEventIsAnItemEntryWithItsFramePresented(t *testing.T) {
	g := newEventRig(t, &presenter{issuer: "echo"})
	g.runEvent(t)
	s := g.s
	ev := eventEntry(t, s)
	if ev.Source == nil || ev.Source.Kind != agentturn.TriggerToolEvent || !strings.HasPrefix(ev.Source.Source, "tool:slow") {
		t.Errorf("the event's source = %+v, want the call's tool-event trigger", ev.Source)
	}
	occ, ok := agenttool.EventOf(ev.Item)
	if !ok || occ.ID != "e1" || string(occ.Data) != `{"path":"a.go"}` {
		t.Errorf("the event entry holds %+v", occ)
	}
	ps := presentationsOf(s)
	if len(ps) != 1 || ps[0].By != "echo" || !slices.Equal(ps[0].Of, []string{ev.ID}) {
		t.Fatalf("presentations = %+v, want one by echo naming the event's entry", ps)
	}
	if m, ok := ps[0].Items[0].(*openresponses.Message); !ok || !strings.Contains(m.Text(), `[Event from tool "slow"`) {
		t.Errorf("presented %#v, want the event's frame", ps[0].Items[0])
	}
	// The presentation stands before the response of the request it was
	// made for, after the event.
	path := s.Path(s.Leaf())
	at := func(id string) int {
		return slices.IndexFunc(path, func(e agentsession.Entry) bool { return e.Base().ID == id })
	}
	var resp int
	for i, e := range path {
		if _, ok := e.(*agentsession.ResponseEntry); ok && i > at(ev.ID) {
			resp = i
			break
		}
	}
	if !(at(ev.ID) < at(ps[0].ID) && at(ps[0].ID) < resp) {
		t.Errorf("order: event %d, presentation %d, response %d", at(ev.ID), at(ps[0].ID), resp)
	}
	verifyWhole(t, s, g.store)
	// What was sent is the frame, in the event's place.
	for _, e := range path {
		r, ok := e.(*agentsession.ResponseEntry)
		if !ok || r.RequestHash == "" {
			continue
		}
		cx, err := s.PresentedFor(r.ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range cx.Items {
			if strings.Contains(item.ItemType(), ":") {
				t.Errorf("Presented for %s holds a %s item", r.ID, item.ItemType())
			}
		}
	}
}

func TestTheEventsPresentationIsHandedBackAndSurvivesAResume(t *testing.T) {
	g := newEventRig(t, &presenter{issuer: "echo"})
	g.runEvent(t)
	if end, err := g.a.Prompt(context.Background(), openresponses.UserText("again")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	handed, sent := g.model.requests()
	n := len(handed) - 1
	if len(handed[n]) != 1 || handed[n][0].By != "echo" {
		t.Fatalf("handed back = %+v, want the event's presentation", handed[n])
	}
	if m, ok := sent[n][handed[n][0].Of[0]].(*openresponses.Message); !ok || !strings.Contains(m.Text(), "[Event from") {
		t.Errorf("position %d holds %#v, want the frame", handed[n][0].Of[0], sent[n][handed[n][0].Of[0]])
	}
	s, err := g.store.Open(context.Background(), g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	if got := len(presentationsOf(s)); got != 1 {
		t.Errorf("presentation entries = %d, want the one for the first request", got)
	}
	verifyWhole(t, s, g.store)

	// After a restart the request holds the event still, handed the same.
	ctx := context.Background()
	rec2, s2, err := Resume(ctx, g.store, g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	opts, err := AgentOptions(s2)
	if err != nil {
		t.Fatal(err)
	}
	model2 := &presenter{issuer: "echo"}
	cfg := g.cfg
	cfg.Model, cfg.ToolRecorder, cfg.PresentRequest = model2, rec2.RecordFunc(), rec2.PresentRequest
	a2 := agentturn.New(cfg, opts...)
	rec2.Attach(a2)
	if end, err := a2.Prompt(ctx, openresponses.UserText("after the restart")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	h2, s2sent := model2.requests()
	if len(h2) != 1 || len(h2[0]) != 1 || h2[0][0].By != "echo" {
		t.Fatalf("handed back after the resume = %+v", h2)
	}
	// The frame handed back is the recorded one.
	if m, ok := s2sent[0][h2[0][0].Of[0]].(*openresponses.Message); !ok || !strings.Contains(m.Text(), `[Event from tool "slow"`) {
		t.Errorf("after the resume position %d holds %#v, want the recorded frame", h2[0][0].Of[0], s2sent[0][h2[0][0].Of[0]])
	}
	s3, err := g.store.Open(ctx, g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	if got := len(presentationsOf(s3)); got != 1 {
		t.Errorf("presentation entries after the resume = %d, want 1", got)
	}
	verifyWhole(t, s3, g.store)
}

// TestAnInsertedItemDoesNotUnmapAnEvent: a hook puts an item before the
// event that is the same as a later message; the event is still found by
// its ID, handed its presentation and recorded for it.
func TestAnInsertedItemDoesNotUnmapAnEvent(t *testing.T) {
	model := &presenter{issuer: "echo"}
	g := newEventRig(t, model)
	g.runEvent(t)
	g.cfg.BeforeModelCall = func(_ context.Context, req *openresponses.Request) error {
		at := slices.IndexFunc(req.Input, func(it openresponses.Item) bool { return it.ItemType() == agenttool.EventItemType })
		if at < 0 {
			return nil
		}
		in := slices.Clone(req.Input[:at])
		in = append(in, openresponses.UserText("again"))
		req.Input = append(in, req.Input[at:]...)
		return nil
	}
	g.a.SetConfig(g.cfg)
	model.issuer = "other"
	if end, err := g.a.Prompt(context.Background(), openresponses.UserText("again")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	s, err := g.store.Open(context.Background(), g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	handed, _ := model.requests()
	if n := len(handed) - 1; len(handed[n]) != 1 || handed[n][0].By != "echo" {
		t.Fatalf("handed back = %+v", handed[n])
	}
	ps := presentationsOf(s)
	if len(ps) != 2 || ps[1].By != "other" || !slices.Equal(ps[1].Of, []string{eventEntry(t, s).ID}) {
		t.Errorf("presentations = %+v, want other's naming the event's entry after echo's", ps)
	}
}

// TestAResumedAgentOffersTheFrameANeverStoppedAgentDoes: after a restart
// the agent knows from the record where each event came from, so a frame
// it builds, for an adapter that has presented nothing of it before, is the
// bytes the agent that took the event in built.
func TestAResumedAgentOffersTheFrameANeverStoppedAgentDoes(t *testing.T) {
	g := newEventRig(t, &presenter{issuer: "echo"})
	g.runEvent(t)
	_, sent := g.model.requests()
	var want string
	for _, in := range sent {
		for _, item := range in {
			if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleUser && strings.Contains(m.Text(), "[Event from") {
				want = m.Text()
			}
		}
	}
	if !strings.Contains(want, `[Event from tool "slow"`) || strings.Contains(want, "no longer knows") {
		t.Fatalf("the never stopped agent's frame = %q", want)
	}

	ctx := context.Background()
	for name, issuer := range map[string]string{"another adapter": "other"} {
		t.Run(name, func(t *testing.T) {
			rec2, s2, err := Resume(ctx, g.store, g.s.ID())
			if err != nil {
				t.Fatal(err)
			}
			opts, err := AgentOptions(s2)
			if err != nil {
				t.Fatal(err)
			}
			model2 := &presenter{issuer: issuer}
			cfg := g.cfg
			cfg.Model, cfg.ToolRecorder, cfg.PresentRequest = model2, rec2.RecordFunc(), rec2.PresentRequest
			a2 := agentturn.New(cfg, opts...)
			rec2.Attach(a2)
			if end, err := a2.Prompt(ctx, openresponses.UserText("after the restart")); err != nil || end.Reason != agentturn.ReasonDone {
				t.Fatalf("prompt: %v, %+v", err, end)
			}
			_, sent2 := model2.requests()
			var got string
			for _, item := range sent2[0] {
				if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleUser && strings.Contains(m.Text(), "[Event from") {
					got = m.Text()
				}
			}
			if got != want {
				t.Errorf("the resumed agent's frame = %q, want %q", got, want)
			}
		})
	}
}

// TestTwoEventsOfOneIDFromDifferentProducersAreToldApart: producers number
// their events alone, so two events on the path may share an ID. A hook
// drops the first from a request; the second stands for its own entry,
// and the presentation handed back is the second's, not the first's.
func TestTwoEventsOfOneIDFromDifferentProducersAreToldApart(t *testing.T) {
	calls := 0
	counting := agenttool.NewFunc("slow", "emits an event", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		calls++
		sink, _ := agenttool.EventsFrom(ctx)
		data := json.RawMessage(`{"n":` + string(rune('0'+calls)) + `}`)
		if err := sink.Emit(ctx, agenttool.EventOccurrence{ID: "e1", Name: "file.changed", Data: data}); err != nil {
			t.Error(err)
		}
		return agenttool.Text("emitted"), nil
	})
	model := &presenter{issuer: "echo"}
	g := newEventRig(t, model)
	g.cfg.Tools = []agenttool.Tool{counting}
	g.a.SetConfig(g.cfg)
	g.runEvent(t)
	g.runEvent(t)
	var entries []*agentsession.ItemEntry
	for _, e := range g.s.Path(g.s.Leaf()) {
		if it, ok := e.(*agentsession.ItemEntry); ok && it.Item.ItemType() == agenttool.EventItemType {
			entries = append(entries, it)
		}
	}
	if len(entries) != 2 || len(presentationsOf(g.s)) != 2 {
		t.Fatalf("event entries %d, presentations %d, want two of each", len(entries), len(presentationsOf(g.s)))
	}
	g.cfg.BeforeModelCall = func(_ context.Context, req *openresponses.Request) error {
		for i, it := range req.Input {
			if it.ItemType() == agenttool.EventItemType {
				// A drop alone is an omission the record describes; the
				// item put in as well is not, so the input is aligned.
				req.Input = append(openresponses.Items{openresponses.UserText("from the hook")}, slices.Delete(slices.Clone(req.Input), i, i+1)...)
				return nil
			}
		}
		return nil
	}
	g.a.SetConfig(g.cfg)
	if end, err := g.a.Prompt(context.Background(), openresponses.UserText("again")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	handed, _ := model.requests()
	last := handed[len(handed)-1]
	if len(last) != 1 {
		t.Fatalf("handed back %d presentations, want the second event's alone", len(last))
	}
	if m, ok := last[0].Items[0].(*openresponses.Message); !ok || !strings.Contains(m.Text(), `"n":2`) || strings.Contains(m.Text(), `"n":1`) {
		t.Errorf("handed back %#v, want the frame of the second event", last[0].Items[0])
	}
}
