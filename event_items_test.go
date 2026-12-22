package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// eventRig is an agent with an event producer of its own: a call's
// inbox that starts no run, so its events wait for the run the test
// starts, and a model that is an adapter running Present.
type eventRig struct {
	a     *Agent
	model *taskModel
	sink  agenttool.EventSink
}

func newEventRig(t *testing.T, cfg Config) *eventRig {
	t.Helper()
	model := &taskModel{present: true}
	cfg.Model, cfg.Events = model, true
	if cfg.ToolRecorder == nil {
		cfg.ToolRecorder = noRecord
	}
	a := New(cfg)
	p := a.openProducer(toolOrigin("remote", "c1", ""), "", nil, nil)
	return &eventRig{a: a, model: model, sink: p.sink()}
}

func (g *eventRig) prompt(t *testing.T, text string) *RunEnd {
	t.Helper()
	end, err := g.a.Prompt(context.Background(), openresponses.UserText(text))
	if err != nil || end.Reason != ReasonDone {
		t.Fatalf("prompt %q: %v, %+v", text, err, end)
	}
	return end
}

// offersOf is the offers the last request makes, by the position and the
// text of the message offered.
func offersOf(t *testing.T, req openresponses.Request) map[int]string {
	t.Helper()
	offers, err := openresponses.RequestOffers(req)
	if err != nil {
		t.Fatal(err)
	}
	out := map[int]string{}
	for _, o := range offers {
		if m, ok := o.Items[0].(*openresponses.Message); ok {
			out[o.Of[0]] = m.Text()
		}
	}
	return out
}

func lastRequest(m *taskModel) openresponses.Request {
	reqs := m.requestsFull()
	return reqs[len(reqs)-1]
}

func TestAnEventIsDeliveredWholeAndFramedAsAnOffer(t *testing.T) {
	g := newEventRig(t, Config{})
	big := `{"blob":"` + strings.Repeat("x", 3*EventPayloadBytes) + `"}`
	ev := occurrence("e1")
	ev.Data = json.RawMessage(big)
	if err := g.sink.Emit(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	end := g.prompt(t, "hello")
	var item openresponses.Item
	for _, it := range end.Items {
		if bare, _ := Unhide(it); isEventItem(bare) {
			item = bare
		}
	}
	occ, ok := agenttool.EventOf(item)
	if !ok || string(occ.Data) != big {
		t.Fatalf("the delivered event = %+v, want the whole payload (%d bytes)", occ, len(big))
	}
	req := lastRequest(g.model)
	at := slices.IndexFunc(req.Input, isEventItem)
	offers := offersOf(t, req)
	text, ok := offers[at]
	if !ok || !strings.Contains(text, `[Event from tool "remote", call "c1"`) || !strings.Contains(text, "[cut: "+"4096 of ") {
		t.Fatalf("offers = %v for the event at %d, want the cut frame", offers, at)
	}
	if len(text) > 2*EventPayloadBytes {
		t.Errorf("the frame is %d bytes, want the payload cut", len(text))
	}
	// The same bytes on the next request, with the event earlier in it.
	g.prompt(t, "again")
	next := offersOf(t, lastRequest(g.model))
	if next[at] != text {
		t.Errorf("the next request offers %q, want the same bytes", next[at])
	}
}

func TestAHostsFrameForAnEventIsTheOffer(t *testing.T) {
	var seen []DeliveredEvent
	g := newEventRig(t, Config{FrameEvent: func(de DeliveredEvent) (openresponses.Item, error) {
		seen = append(seen, de)
		return WithProvenance(openresponses.UserText("custom "+de.Event.ID), Provenance{Trust: lateTrust(nil)})
	}})
	if err := g.sink.Emit(context.Background(), occurrence("e1")); err != nil {
		t.Fatal(err)
	}
	g.prompt(t, "hello")
	req := lastRequest(g.model)
	at := slices.IndexFunc(req.Input, isEventItem)
	if got := offersOf(t, req)[at]; got != "custom e1" {
		t.Errorf("offer = %q, want the hook's item", got)
	}
	if len(seen) == 0 || seen[0].Origin.Tool != "remote" || seen[0].Origin.CallID != "c1" || seen[0].Event.ID != "e1" || seen[0].Note != "" {
		t.Errorf("the hook was given %+v, want the event with its origin and no note", seen)
	}
}

func TestAGapIsItsOwnItemWithItsOwnOffer(t *testing.T) {
	t.Run("alone", func(t *testing.T) {
		g := newEventRig(t, Config{})
		if err := g.sink.Gap(context.Background(), ""); err != nil {
			t.Fatal(err)
		}
		g.prompt(t, "hello")
		req := lastRequest(g.model)
		at := slices.IndexFunc(req.Input, isEventItem)
		if at < 0 || req.Input[at].ItemType() != agenttool.EventGapItemType {
			t.Fatalf("input = %v, want a gap item", req.Input)
		}
		gap, _ := agenttool.EventGapOf(req.Input[at])
		if !gap.Lost || gap.Dropped != 0 {
			t.Errorf("gap = %+v", gap)
		}
		if got := offersOf(t, req)[at]; !strings.Contains(got, `tool "remote", call "c1"`) || !strings.Contains(got, "may have been lost") {
			t.Errorf("offer = %q, want the note", got)
		}
	})
	t.Run("before the event it was told with", func(t *testing.T) {
		g := newEventRig(t, Config{})
		for i := range EventBound + 2 {
			if err := g.sink.Emit(context.Background(), occurrence("e"+string(rune('a'+i)))); err != nil {
				t.Fatal(err)
			}
		}
		g.prompt(t, "hello")
		if err := g.sink.Emit(context.Background(), occurrence("ez")); err != nil {
			t.Fatal(err)
		}
		g.prompt(t, "again")
		req := lastRequest(g.model)
		offers := offersOf(t, req)
		gapAt := slices.IndexFunc(req.Input, func(it openresponses.Item) bool { return it.ItemType() == agenttool.EventGapItemType })
		if gapAt < 0 || req.Input[gapAt+1].ItemType() != agenttool.EventItemType {
			t.Fatalf("input types = %v, want the gap just before ez", typesOf(req.Input))
		}
		if gap, _ := agenttool.EventGapOf(req.Input[gapAt]); gap.Dropped != 2 {
			t.Errorf("gap = %+v, want 2 dropped", gap)
		}
		if !strings.Contains(offers[gapAt], "[2 earlier event(s)") || !strings.Contains(offers[gapAt+1], `id "ez"`) {
			t.Errorf("offers = %q", offers)
		}
	})
}

// TestAnEventItemIsNeverSentWithoutItsOffer: wherever the request is
// built, revised or built again, each event and gap item in its input
// has an offer at its place.
func TestAnEventItemIsNeverSentWithoutItsOffer(t *testing.T) {
	t.Run("a retry's revision", func(t *testing.T) {
		model := &flakyOnce{taskModel: &taskModel{present: true}}
		a := New(Config{Model: model, Events: true, ToolRecorder: noRecord,
			Retry: Retry{MaxAttempts: 2, Backoff: func(int, error) time.Duration { return 0 },
				Revise: func(_ int, req *openresponses.Request, _ error) *openresponses.Request {
					data, _ := json.Marshal(*req)
					var cp openresponses.Request
					if err := json.Unmarshal(data, &cp); err != nil {
						t.Fatal(err)
					}
					cp.Input = cp.Input[1:]
					return &cp
				}}})
		p := a.openProducer(toolOrigin("remote", "c1", ""), "", nil, nil)
		_ = p.sink().Gap(context.Background(), "")
		_ = p.sink().Emit(context.Background(), occurrence("e1"))
		if _, err := a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
			t.Fatal(err)
		}
		model.mu.Lock()
		model.armed = true
		model.mu.Unlock()
		if _, err := a.Prompt(context.Background(), openresponses.UserText("again")); err != nil {
			t.Fatal(err)
		}
		req := lastRequest(model.taskModel)
		offers := offersOf(t, req)
		for i, it := range req.Input {
			if isEventItem(it) && offers[i] == "" {
				t.Errorf("item %d (%s) of the revised request has no offer; offers %q", i, it.ItemType(), offers)
			}
		}
		if len(offers) != 2 {
			t.Errorf("offers = %q, want the gap's and the event's", offers)
		}
	})
	t.Run("a quarantined event is not sent", func(t *testing.T) {
		g := newEventRig(t, Config{})
		_ = g.sink.Emit(context.Background(), occurrence("e1"))
		end := g.prompt(t, "hello")
		for _, it := range end.Items {
			if bare, _ := Unhide(it); isEventItem(bare) {
				_ = g.a.Quarantine(bare)
			}
		}
		g.prompt(t, "again")
		req := lastRequest(g.model)
		if slices.ContainsFunc(req.Input, isEventItem) || len(offersOf(t, req)) != 0 {
			t.Errorf("the request holds %v with offers %q, want the event left out", typesOf(req.Input), offersOf(t, req))
		}
	})
	t.Run("a transform that rebuilds the transcript", func(t *testing.T) {
		// A copy of the event, as a transform may make, is framed from
		// where the agent knows its event came from.
		copyEvents := func(_ context.Context, tr Transcript) (Transcript, error) {
			out := slices.Clone(tr)
			for i, it := range out {
				if occ, ok := agenttool.EventOf(it); ok {
					out[i] = agenttool.EventItem(occ)
				}
			}
			return out, nil
		}
		g := newEventRig(t, Config{Transform: copyEvents})
		_ = g.sink.Emit(context.Background(), occurrence("e1"))
		g.prompt(t, "hello")
		req := lastRequest(g.model)
		at := slices.IndexFunc(req.Input, isEventItem)
		if got := offersOf(t, req)[at]; !strings.Contains(got, `tool "remote", call "c1"`) {
			t.Errorf("offer for the copy = %q, want its origin", got)
		}
	})
}

// TestTheAdapterReportsAPresentationForAnEvent: an adapter that sends
// the offer reports it, at the event's position, on the response the
// observer reads.
func TestTheAdapterReportsAPresentationForAnEvent(t *testing.T) {
	g := newEventRig(t, Config{})
	var ends []*openresponses.Response
	g.a.Subscribe(func(_ context.Context, ev Event) error {
		if e, ok := ev.(*ResponseEnd); ok {
			ends = append(ends, e.Response)
		}
		return nil
	})
	_ = g.sink.Emit(context.Background(), occurrence("e1"))
	g.prompt(t, "hello")
	req := lastRequest(g.model)
	at := slices.IndexFunc(req.Input, isEventItem)
	var got []openresponses.Presentation
	for _, r := range ends {
		ps, err := openresponses.ResponsePresentations(r)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ps...)
	}
	if len(got) != 1 || !slices.Equal(got[0].Of, []int{at}) || got[0].By != "taskmodel" {
		t.Fatalf("presentations = %+v, want one at %d", got, at)
	}
	if m := got[0].Items[0].(*openresponses.Message); m.Text() != offersOf(t, req)[at] {
		t.Errorf("presented %q, offered %q", m.Text(), offersOf(t, req)[at])
	}
}

func TestTheDefaultFilterKeepsEventItems(t *testing.T) {
	tr := Transcript{agenttool.EventItem(occurrence("e1")), agenttool.EventGapItem(agenttool.EventGap{Dropped: 1}), &openresponses.UnknownItem{Type: "agentturn:note", Raw: json.RawMessage(`{"type":"agentturn:note"}`)}}
	if got := DefaultFilter(tr); len(got) != 2 {
		t.Errorf("filter kept %v, want the event and the gap, not the note", typesOf(openresponses.Items(got)))
	}
}

// typesOf lists the item types of items.
func typesOf(items openresponses.Items) []string {
	var out []string
	for _, it := range items {
		out = append(out, it.ItemType())
	}
	return out
}

// TestSeededOriginsGiveTheSameOfferBytes: an agent seeded with the
// transcript and the triggers its items arrived under offers the frame
// the agent that took the events in offered, byte for byte, where one
// seeded with the transcript alone names an origin it no longer knows.
func TestSeededOriginsGiveTheSameOfferBytes(t *testing.T) {
	g := newEventRig(t, Config{})
	_ = g.sink.Gap(context.Background(), "")
	_ = g.sink.Emit(context.Background(), occurrence("e1"))
	end := g.prompt(t, "hello")
	before := lastRequest(g.model)
	want := offersOf(t, before)
	if len(want) != 2 {
		t.Fatalf("offers = %q, want the gap's and the event's", want)
	}
	triggers := ItemTriggers{}
	var transcript Transcript
	for _, it := range g.a.State().Transcript {
		bare, _ := Unhide(it)
		transcript = append(transcript, bare)
	}
	// What a record holds of each: the trigger as the session writes it
	// and reads it back, its members as JSON.
	for _, it := range end.Items {
		bare, _ := Unhide(it)
		if !isEventItem(bare) {
			continue
		}
		origin, ok := g.a.EventOrigin(bare)
		if !ok {
			t.Fatalf("the agent does not know the origin of %s", bare.ItemType())
		}
		occ, _ := agenttool.EventOf(bare)
		src := origin.trigger(occ)
		tr := src
		tr.Extra = map[string]any{}
		for k, v := range src.Extra {
			raw, _ := json.Marshal(v)
			tr.Extra[k] = json.RawMessage(raw)
		}
		triggers[bare] = tr
	}
	if len(triggers) != 2 {
		t.Fatalf("triggers = %d, want the gap's and the event's", len(triggers))
	}
	model := &taskModel{present: true}
	seeded := New(Config{Model: model}, WithTranscript(transcript), WithItemTriggers(triggers))
	if _, err := seeded.Prompt(context.Background(), openresponses.UserText("again")); err != nil {
		t.Fatal(err)
	}
	got := offersOf(t, lastRequest(model))
	if len(got) != len(want) {
		t.Fatalf("seeded offers = %q, want %q", got, want)
	}
	for at, text := range want {
		if got[at] != text {
			t.Errorf("position %d: seeded offer %q, want %q", at, got[at], text)
		}
	}
	// Without the triggers the origin is one the agent does not know.
	bare := New(Config{Model: model}, WithTranscript(transcript))
	if _, err := bare.Prompt(context.Background(), openresponses.UserText("again")); err != nil {
		t.Fatal(err)
	}
	for _, text := range offersOf(t, lastRequest(model)) {
		if strings.Contains(text, `tool "remote"`) {
			t.Errorf("an agent seeded without triggers names the origin: %q", text)
		}
	}
}

// TestAToolCanSeedAnotherAgentWithTheOrigins: the triggers of the agent's
// event items are on the context of its tools' calls.
func TestAToolCanSeedAnotherAgentWithTheOrigins(t *testing.T) {
	var got ItemTriggers
	probe := agenttool.NewFunc("probe", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		got = ItemTriggersFromContext(ctx)
		return agenttool.Text("ok"), nil
	})
	model := &taskModel{calls: []string{"probe"}}
	a := New(Config{Model: model, Events: true, Tools: []agenttool.Tool{probe}, ToolRecorder: noRecord})
	p := a.openProducer(toolOrigin("remote", "c1", ""), "", nil, nil)
	_ = p.sink().Emit(context.Background(), occurrence("e1"))
	// The event is in the transcript once a run took it; the probe is
	// called in a later run.
	if _, err := a.Prompt(context.Background(), openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("triggers on the call's context = %d, want the event's", len(got))
	}
	for item, tr := range got {
		if o, ok := originOf(tr); !ok || o.Tool != "remote" || o.CallID != "c1" || !isEventItem(item) {
			t.Errorf("trigger %+v for %s, want the call's", tr, item.ItemType())
		}
	}
}

// toolTrigger is the trigger an event of the tool's call arrived under.
func toolTrigger(tool, call string) Trigger {
	return toolOrigin(tool, call, "").trigger(agenttool.EventOccurrence{})
}

func eventNamed(id, data string) openresponses.Item {
	return agenttool.EventItem(agenttool.EventOccurrence{ID: id, Name: "file.changed", Data: json.RawMessage(data)})
}

// TestAnEventIDTwoProducersUsedNamesNoOriginForACopy: an ID is unique
// within its producer only, so a lookup by ID, for a copy of an item,
// never answers with another producer's origin; the items themselves are
// still found, and seeding both gives the same whatever the map's order.
func TestAnEventIDTwoProducersUsedNamesNoOriginForACopy(t *testing.T) {
	first, second := eventNamed("e1", `{"n":1}`), eventNamed("e1", `{"n":2}`)
	copyOfFirst := eventNamed("e1", `{"n":1}`)
	check := func(t *testing.T, o *itemOrigins) {
		t.Helper()
		if got, ok := o.originOfItem(first); !ok || got.Tool != "remote" || got.CallID != "c1" {
			t.Errorf("first = %+v, %v", got, ok)
		}
		if got, ok := o.originOfItem(second); !ok || got.Tool != "other" || got.CallID != "c2" {
			t.Errorf("second = %+v, %v", got, ok)
		}
		if got, ok := o.originOfItem(copyOfFirst); ok {
			t.Errorf("a copy of an ambiguous id has the origin %+v, want none", got)
		}
	}
	t.Run("put as they arrive", func(t *testing.T) {
		o := &itemOrigins{}
		o.put(first, toolTrigger("remote", "c1"))
		o.put(second, toolTrigger("other", "c2"))
		check(t, o)
	})
	t.Run("seeded, whatever the order", func(t *testing.T) {
		for range 30 {
			o := &itemOrigins{}
			o.putAll(ItemTriggers{first: toolTrigger("remote", "c1"), second: toolTrigger("other", "c2")})
			check(t, o)
		}
	})
	t.Run("one origin keeps its copies", func(t *testing.T) {
		o := &itemOrigins{}
		o.put(first, toolTrigger("remote", "c1"))
		o.put(eventNamed("e1", `{"n":3}`), toolTrigger("remote", "c1"))
		if got, ok := o.originOfItem(copyOfFirst); !ok || got.CallID != "c1" {
			t.Errorf("a copy under one origin = %+v, %v, want c1", got, ok)
		}
	})
}

// TestTheOriginsAreHeldOnceAndEvictedByWhatTheyOwn: putting an item
// again changes nothing, and the oldest item's eviction leaves the newer
// item of the same ID found as itself.
func TestTheOriginsAreHeldOnceAndEvictedByWhatTheyOwn(t *testing.T) {
	o := &itemOrigins{}
	tr := toolTrigger("remote", "c1")
	old, newer := eventNamed("dup", `{"n":1}`), eventNamed("dup", `{"n":2}`)
	o.put(old, tr)
	o.put(old, tr)
	if len(o.order) != 1 {
		t.Fatalf("an item put twice is held %d times", len(o.order))
	}
	o.put(newer, tr)
	for i := range itemOriginsKept - 2 {
		o.put(eventNamed("x"+itoa(i), `{}`), tr)
	}
	if len(o.order) != itemOriginsKept || len(o.byPtr) != itemOriginsKept {
		t.Fatalf("held %d / %d items, want the %d kept", len(o.order), len(o.byPtr), itemOriginsKept)
	}
	// One more evicts the oldest.
	o.put(eventNamed("last", `{}`), tr)
	if len(o.byPtr) != itemOriginsKept {
		t.Errorf("held %d items after the eviction, want %d", len(o.byPtr), itemOriginsKept)
	}
	if _, held := o.byPtr[old]; held {
		t.Errorf("the evicted item is still held")
	}
	// A copy is not told by an ID an evicted item held: unknown, however
	// sure the newer item's origin is.
	if got, ok := o.originOfItem(eventNamed("dup", `{"n":9}`)); ok {
		t.Errorf("a copy of the ID an evicted item held = %+v, want none", got)
	}
	if got, ok := o.originOfItem(newer); !ok || got.CallID != "c1" {
		t.Errorf("the newer item = %+v, %v", got, ok)
	}
}

func itoa(i int) string { return strconv.Itoa(i) }

// TestAnEventOverTheDataBoundIsRefused: the emitter learns the size and the
// bound, and nothing is queued or taken for the event.
func TestAnEventOverTheDataBoundIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bound int
		size  int
		want  int
	}{
		{"the configured bound", 100, 101, 100},
		{"the default bound", 0, EventDataBytesDefault + 1, EventDataBytesDefault},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newEventRig(t, Config{EventDataBytes: tc.bound})
			ev := occurrence("big")
			ev.Data = json.RawMessage(`"` + strings.Repeat("x", tc.size-2) + `"`)
			err := g.sink.Emit(context.Background(), ev)
			var big *EventTooLargeError
			if !errors.Is(err, ErrEventTooLarge) || !errors.As(err, &big) || big.Size != tc.size || big.Bound != tc.want {
				t.Fatalf("err = %v, want the size %d and the bound %d", err, tc.size, tc.want)
			}
			if !strings.Contains(err.Error(), strconv.Itoa(tc.size)) || !strings.Contains(err.Error(), strconv.Itoa(tc.want)) {
				t.Errorf("the error %q does not name the size and the bound", err)
			}
			if st := g.a.State(); st.FollowUps != 0 {
				t.Errorf("%d items queued for the refused event", st.FollowUps)
			}
			// At the bound it is taken.
			ev.Data = json.RawMessage(`"` + strings.Repeat("x", tc.want-2) + `"`)
			if err := g.sink.Emit(context.Background(), ev); err != nil {
				t.Errorf("an event at the bound: %v", err)
			}
		})
	}
}

// TestAnEvictedItemsIDNeverNamesAnotherProducer: producer A's event "1" is
// evicted while still in a transcript, and producer B then emits "1". A
// copy of A's item is not taken for B's by its ID: it is unknown, while
// B's own item is found by identity.
func TestAnEvictedItemsIDNeverNamesAnotherProducer(t *testing.T) {
	o := &itemOrigins{}
	a1 := eventNamed("1", `{"from":"a"}`)
	o.put(a1, toolTrigger("a", "ca"))
	for i := range itemOriginsKept {
		o.put(eventNamed("x"+itoa(i), `{}`), toolTrigger("a", "ca"))
	}
	if _, held := o.byPtr[a1]; held {
		t.Fatalf("A's item is still held")
	}
	b1 := eventNamed("1", `{"from":"b"}`)
	o.put(b1, toolTrigger("b", "cb"))
	if got, ok := o.originOfItem(eventNamed("1", `{"from":"a"}`)); ok {
		t.Errorf("a copy of A's item resolves to %+v, want unknown", got)
	}
	if got, ok := o.originOfItem(b1); !ok || got.Tool != "b" {
		t.Errorf("B's item = %+v, %v, want B", got, ok)
	}
	// Past the tombstones kept, no ID is told by ID.
	o2 := &itemOrigins{}
	var last openresponses.Item
	for i := range 2*itemOriginsKept + 10 {
		last = eventNamed("y"+itoa(i), `{}`)
		o2.put(last, toolTrigger("a", "ca"))
	}
	if !o2.overflowed {
		t.Fatalf("the tombstones did not overflow")
	}
	if _, ok := o2.originOfItem(last); !ok {
		t.Errorf("an item held by identity is not found after the overflow")
	}
	if got, ok := o2.originOfItem(eventNamed("y"+itoa(2*itemOriginsKept+9), `{}`)); ok {
		t.Errorf("a copy resolves to %+v after the overflow, want unknown", got)
	}
}
