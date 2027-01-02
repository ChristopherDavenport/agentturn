package session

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

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentsession/cas"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/compact"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

type echoArgs struct {
	Text string `json:"text"`
}

var upper = agenttool.New("upper", "uppercase", func(_ context.Context, a echoArgs) (string, error) { return strings.ToUpper(a.Text), nil })

func entryTypes(s *agentsession.Session) string {
	var parts []string
	for _, e := range s.Entries() {
		typ := e.EntryType()
		if it, ok := e.(*agentsession.ItemEntry); ok {
			typ = "item:" + it.Item.ItemType()
			if m, ok := it.Item.(*openresponses.Message); ok {
				typ = "item:" + string(m.Role)
			}
			if it.ResponseID != "" {
				typ += "*"
			}
		}
		parts = append(parts, typ)
	}
	return strings.Join(parts, " ")
}

// verifyAll checks that every response entry's hash is the one the
// rebuilt request hashes to, checks the record entries on the path to
// the leaf, and returns how many responses there were. Every response
// must carry a hash: agentsession.Verify reports one that does not with
// ErrNoHash, and this reports that as a failure, so a change that
// silently stopped hashing is caught wherever this is called.
func verifyAll(t *testing.T, s *agentsession.Session) int {
	t.Helper()
	return verifyAllUnhashed(t, s, 0)
}

// verifyAllUnhashed is verifyAll for a session that is meant to hold
// responses the record cannot rebuild — a transform that injects, a
// hook that edits the input, a child seeded with a transcript the
// recorder never wrote. The caller says how many, so the expectation is
// on the test rather than on the helper.
func verifyAllUnhashed(t *testing.T, s *agentsession.Session, want int) int {
	t.Helper()
	n, unhashed := 0, 0
	for _, e := range s.Entries() {
		if _, ok := e.(*agentsession.ResponseEntry); ok {
			n++
			switch err := s.Verify(e.Base().ID); {
			case err == nil:
			case errors.Is(err, agentsession.ErrNoHash):
				unhashed++
			default:
				t.Errorf("verify %s: %v", e.Base().ID, err)
			}
		}
	}
	if unhashed != want {
		t.Errorf("responses the record cannot rebuild = %d, want %d", unhashed, want)
	}
	leaves := s.Leaves()
	if !slices.Contains(leaves, s.Leaf()) {
		leaves = append(leaves, s.Leaf())
	}
	for _, leaf := range leaves {
		if err := s.VerifyRecords(leaf); err != nil {
			t.Errorf("verify records at %s: %v", leaf, err)
		}
		verifySources(t, s, leaf)
	}
	return n
}

// verifySources checks the source of every run start on the path to
// leaf against the format's rule, which VerifyRecords does not: a run
// is a resume when the first function call output, decision or
// dispatch of its segment takes up a call that had no output on the
// path when the run began, messages before it aside.
func verifySources(t *testing.T, s *agentsession.Session, leaf string) {
	t.Helper()
	runs, err := s.Runs(leaf)
	if err != nil {
		t.Errorf("runs at %s: %v", leaf, err)
		return
	}
	for _, r := range runs {
		before := r.Path[:len(r.Path)-len(r.Segment)]
		open := map[string]string{}
		for _, c := range agentsession.Calls(before) {
			if c.Output == nil {
				open[c.Entry.ID] = c.ID()
			}
		}
		want := agentsession.SourceInput
	scan:
		for _, e := range r.Segment {
			switch v := e.(type) {
			case *agentsession.ItemEntry:
				out, ok := v.Item.(*openresponses.FunctionCallOutput)
				if !ok {
					continue
				}
				for _, id := range open {
					if id == out.CallID {
						want = agentsession.SourceResume
					}
				}
				break scan
			case *agentsession.DecisionEntry:
				if open[v.Target] != "" {
					want = agentsession.SourceResume
				}
				break scan
			case *agentsession.DispatchEntry:
				if open[v.Target] != "" {
					want = agentsession.SourceResume
				}
				break scan
			}
		}
		// The format takes a resume that ended before it took up a call as
		// written: nothing in context, no response, dispatch or decision.
		if r.Start.Source == agentsession.SourceResume && !slices.ContainsFunc(r.Segment, func(e agentsession.Entry) bool {
			switch e.(type) {
			case *agentsession.ItemEntry, *agentsession.CompactionEntry, *agentsession.BranchSummaryEntry,
				*agentsession.ResponseEntry, *agentsession.DispatchEntry, *agentsession.DecisionEntry:
				return true
			}
			return false
		}) {
			continue
		}
		if r.Start.Source != want {
			t.Errorf("run %s wrote source %s, its segment reads %s", r.RunID(), r.Start.Source, want)
		}
	}
}

func TestRecordsEveryEventAndVerifies(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{CWD: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	maxOut := 512
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Instructions: "be brief", Tools: []agenttool.Tool{upper},
		Reasoning: openresponses.ReasoningConfig{Effort: openresponses.ReasoningEffortLow}, RequestExtra: map[string]any{"acme_flag": true},
		Request: openresponses.Request{
			ToolChoice:       openresponses.ToolChoice{Mode: openresponses.ToolChoiceAuto},
			MaxOutputTokens:  &maxOut,
			Include:          []openresponses.Include{openresponses.IncludeReasoningEncryptedContent},
			Truncation:       openresponses.TruncationAuto,
			SafetyIdentifier: "user-1",
		}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("abc")); err != nil {
		t.Fatal(err)
	}
	want := "run config item:user item:function_call* response dispatch item:function_call_output item:assistant* response run"
	if got := entryTypes(s); got != want {
		t.Fatalf("entries = %q\nwant      %q", got, want)
	}
	if n := verifyAll(t, s); n != 2 {
		t.Errorf("responses = %d", n)
	}
	// The only config is a full replace from the agent's configuration,
	// before any item: the settings never change, so no delta follows.
	entries := s.Entries()
	first := entries[1].(*agentsession.ConfigEntry)
	if !first.Replace || first.Model != "m" || first.Instructions == nil || *first.Instructions != "be brief" || len(first.ToolsAdded) != 1 || first.Extra["acme_flag"] == nil || first.Extra["metadata"] != nil {
		t.Errorf("first config = %+v", first)
	}
	for _, k := range []string{"tool_choice", "max_output_tokens", "include", "truncation", "safety_identifier"} {
		if first.Extra[k] == nil {
			t.Errorf("first config lacks request member %q", k)
		}
	}
	// Response entries carry the folded response's fields.
	resp := entries[4].(*agentsession.ResponseEntry)
	if resp.ResponseID == "" || resp.Status != openresponses.ResponseStatusCompleted || resp.Usage == nil || resp.Usage.TotalTokens == 0 || !strings.HasPrefix(resp.RequestHash, HashPrefix) {
		t.Errorf("response = %+v", resp)
	}
	if entries[3].(*agentsession.ItemEntry).ResponseID != resp.ResponseID {
		t.Error("output item does not name its response")
	}
	// The stored context is the transcript the agent holds.
	cx, err := s.Context()
	if err != nil {
		t.Fatal(err)
	}
	if len(cx.Items) != len(a.State().Transcript) {
		t.Errorf("context has %d items, agent %d", len(cx.Items), len(a.State().Transcript))
	}
	// A second run continues the same session and still verifies.
	if _, err := a.Prompt(context.Background(), openresponses.UserText("again")); err != nil {
		t.Fatal(err)
	}
	if n := verifyAll(t, s); n != 4 {
		t.Errorf("responses after second run = %d", n)
	}
}

func TestAppOnlyItemsBecomeCustomEntries(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}})
	defer rec.Attach(a)()
	note := &openresponses.UnknownItem{Type: "agentturn:note", Raw: json.RawMessage(`{"type":"agentturn:note","text":"ui marker"}`)}
	if _, err := a.Prompt(context.Background(), note, openresponses.UserText("hi")); err != nil {
		t.Fatal(err)
	}
	if got := entryTypes(s); got != "run config custom item:user item:assistant* response run" {
		t.Fatalf("entries = %q", got)
	}
	custom := s.Entries()[2].(*agentsession.CustomEntry)
	if custom.NS != "agentturn:note" || !strings.Contains(string(custom.Data), "ui marker") {
		t.Errorf("custom = %+v", custom)
	}
	verifyAll(t, s)

	// With a filter that shows the note to the model, it is an item.
	store2 := agentsession.NewMemoryStore()
	rec2, s2, _ := Start(context.Background(), store2, agentsession.Header{}, WithFilter(agentturn.VisibleFilter("agentturn:note")))
	a2 := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Filter: agentturn.VisibleFilter("agentturn:note")})
	defer rec2.Attach(a2)()
	if _, err := a2.Prompt(context.Background(), note, openresponses.UserText("hi")); err != nil {
		t.Fatal(err)
	}
	if got := entryTypes(s2); got != "run config item:agentturn:note item:user item:assistant* response run" {
		t.Fatalf("entries = %q", got)
	}
	verifyAll(t, s2)
}

// rawThenText answers every request with an extension item of its own,
// one kept from other adapters, and then a message.
type rawThenText struct{}

func (rawThenText) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	raw := &openresponses.UnknownItem{Type: "hermes:raw", Raw: json.RawMessage(`{"type":"hermes:raw","text":"<tool_call>"}`)}
	if err := em.Item(raw); err != nil {
		return err
	}
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text("done"); err != nil {
		return err
	}
	return em.Complete()
}

// TestFilteredModelOutputKeepsHashes pins #202: a model's output item
// the filter keeps from the model is written as a custom entry naming
// its response, as an app-only input is, so the path rebuilds the
// input that was sent and every response keeps its hash; Transcript
// puts it back where the loop held it, after a round trip through the
// store's encoding too, and an agent resumed from AgentOptions goes on
// hashing. A filter that shows it to the model writes an item entry.
func TestFilteredModelOutputKeepsHashes(t *testing.T) {
	cases := []struct {
		name   string
		filter func(agentturn.Transcript) agentturn.Transcript
		// want is the entry each raw item is written as.
		want string
	}{
		{name: "kept from the model", want: "custom"},
		{name: "shown to the model", filter: agentturn.VisibleFilter("hermes:raw"), want: "item:hermes:raw*"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			cfg := agentturn.Config{Model: rawThenText{}, ModelName: "m", Filter: tc.filter}
			a := agentturn.New(cfg)
			unsub := rec.Attach(a)
			for _, text := range []string{"one", "two"} {
				if _, err := a.Prompt(ctx, openresponses.UserText(text)); err != nil {
					t.Fatal(err)
				}
			}
			unsub()
			var written []string
			for _, e := range s.Entries() {
				switch e := e.(type) {
				case *agentsession.CustomEntry:
					if e.NS != "hermes:raw" {
						continue
					}
					var id string
					if err := json.Unmarshal(e.Unknown[ResponseIDMember], &id); err != nil || id == "" {
						t.Errorf("custom entry names no response: %s", e.Unknown[ResponseIDMember])
					}
					written = append(written, "custom")
				case *agentsession.ItemEntry:
					if e.Item.ItemType() == "hermes:raw" {
						written = append(written, "item:hermes:raw*")
					}
				}
			}
			if strings.Join(written, " ") != tc.want+" "+tc.want {
				t.Errorf("raw items written as %q, want %s each", written, tc.want)
			}
			verifyAll(t, s)

			// The transcript holds every item the loop held, in order,
			// from the store's encoding as from the session.
			want := a.State().Transcript
			read, err := store.Read(ctx, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			for _, from := range []*agentsession.Session{s, read} {
				items, err := Transcript(from)
				if err != nil {
					t.Fatal(err)
				}
				if !equalJSON(items, want) {
					got, _ := json.Marshal(items)
					t.Errorf("transcript = %s", got)
				}
			}

			rec2, s2, err := Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			opts, err := AgentOptions(s2)
			if err != nil {
				t.Fatal(err)
			}
			b := agentturn.New(cfg, opts...)
			defer rec2.Attach(b)()
			if _, err := b.Prompt(ctx, openresponses.UserText("three")); err != nil {
				t.Fatal(err)
			}
			if n := verifyAll(t, s2); n != 3 {
				t.Errorf("responses verified after resume = %d, want 3", n)
			}
		})
	}
}

// TestMarkedItemDecodesAKeptOutputItem pins agenteval#50: MarkedItem
// decodes the custom entry written for a model output item the filter
// kept from the model, the item and the response that produced it, as
// transcriptOf reads it, and reports false for any other custom entry:
// a plain annotation, a marked entry whose data is not an item, and
// one whose item is not of the entry's namespace.
func TestMarkedItemDecodesAKeptOutputItem(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: rawThenText{}, ModelName: "m"})
	unsub := rec.Attach(a)
	if _, err := a.Prompt(ctx, openresponses.UserText("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Annotate(ctx, "test:plain", map[string]string{"a": "b"}); err != nil {
		t.Fatal(err)
	}
	unsub()
	var marked, plain *agentsession.CustomEntry
	var responseID string
	for _, e := range s.Entries() {
		switch e := e.(type) {
		case *agentsession.CustomEntry:
			switch e.NS {
			case "hermes:raw":
				marked = e
			case "test:plain":
				plain = e
			}
		case *agentsession.ResponseEntry:
			responseID = e.ResponseID
		}
	}
	if marked == nil || plain == nil || responseID == "" {
		t.Fatalf("entries = %q", entryTypes(s))
	}
	mark := marked.Unknown[ResponseIDMember]
	cases := []struct {
		name  string
		entry *agentsession.CustomEntry
		// wantType is the type of the item decoded, "" for false.
		wantType string
	}{
		{name: "a kept output item", entry: marked, wantType: "hermes:raw"},
		{name: "a plain annotation", entry: plain},
		{name: "marked, not an item", entry: &agentsession.CustomEntry{NS: "hermes:raw", Data: json.RawMessage(`{"text":"no type"}`), EntryBase: agentsession.EntryBase{Unknown: map[string]json.RawMessage{ResponseIDMember: mark}}}},
		{name: "marked, another namespace", entry: &agentsession.CustomEntry{NS: "other:ns", Data: marked.Data, EntryBase: agentsession.EntryBase{Unknown: map[string]json.RawMessage{ResponseIDMember: mark}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			item, id, ok := MarkedItem(tc.entry)
			if ok != (tc.wantType != "") {
				t.Fatalf("MarkedItem = %v, %q, %v; want ok %v", item, id, ok, tc.wantType != "")
			}
			if !ok {
				return
			}
			if item.ItemType() != tc.wantType || id != responseID {
				t.Errorf("MarkedItem = %s item from response %q, want %s from %q", item.ItemType(), id, tc.wantType, responseID)
			}
			// The same item Transcript puts back.
			items, err := Transcript(s)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(items, func(it openresponses.Item) bool { return equalJSON(it, item) }) {
				t.Errorf("Transcript does not hold the decoded item")
			}
		})
	}
}

// idless answers as rawThenText does with a response that has no ID,
// so nothing names the response its items belong to.
type idless struct{}

func (idless) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	return rawThenText{}.CreateStream(ctx, req, openresponses.EventSinkFunc(func(ev openresponses.StreamEvent) error {
		switch e := ev.(type) {
		case *openresponses.ResponseCreatedEvent, *openresponses.ResponseInProgressEvent:
			return nil
		case *openresponses.ResponseCompletedEvent:
			e.Response.ID = ""
		}
		return sink.Send(ev)
	}))
}

// TestTranscriptRestoresWhatTheFilterHid pins the review of #202: every
// item the filter kept from the model is marked as the transcript's,
// an app-only input and a model's output whose stream never named its
// response included, and Transcript puts it back where the loop held
// it, so a resumed agent holds what the live one did; EntryOf finds the
// entry of such an item from the copy Transcript gave the agent.
func TestTranscriptRestoresWhatTheFilterHid(t *testing.T) {
	note := func() openresponses.Item {
		return &openresponses.UnknownItem{Type: "agentturn:note", Raw: json.RawMessage(`{"type":"agentturn:note","text":"ui marker"}`)}
	}
	cases := []struct {
		name   string
		model  agentturn.Model
		prompt openresponses.Items
		// hid is the type of the item the filter kept from the model,
		// and responseID the member its entry carries.
		hid        string
		responseID string
	}{
		{name: "an app-only input", model: &echo.Adapter{}, prompt: openresponses.Items{note(), openresponses.UserText("hi")}, hid: "agentturn:note"},
		{name: "an unnamed model output", model: idless{}, prompt: openresponses.Items{openresponses.UserText("hi")}, hid: "hermes:raw"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			a := agentturn.New(agentturn.Config{Model: tc.model, ModelName: "m"})
			unsub := rec.Attach(a)
			_, _ = a.Prompt(ctx, tc.prompt...)
			unsub()
			var marked *agentsession.CustomEntry
			for _, e := range s.Entries() {
				if c, ok := e.(*agentsession.CustomEntry); ok && c.NS == tc.hid {
					marked = c
				}
			}
			var id *string
			if marked != nil {
				_ = json.Unmarshal(marked.Unknown[ResponseIDMember], &id)
			}
			if id == nil || *id != tc.responseID {
				t.Fatalf("custom entry %+v, want %s marked with response %q", marked, tc.hid, tc.responseID)
			}
			items, err := Transcript(s)
			if err != nil {
				t.Fatal(err)
			}
			var restored openresponses.Item
			for _, item := range items {
				if item.ItemType() == tc.hid {
					restored = item
				}
			}
			if restored == nil {
				t.Fatalf("transcript has no %s", tc.hid)
			}
			if !equalJSON(items, a.State().Transcript) {
				t.Errorf("transcript differs from the agent's")
			}

			rec2, s2, err := Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			if at, ok := rec2.EntryOf(ctx, restored); !ok || at != marked.ID {
				t.Errorf("EntryOf the restored copy = %q %v, want %s", at, ok, marked.ID)
			}
			// A fold that keeps from the copy, at an index a transform
			// before it shifted, is placed at its entry.
			probe := New(store, s.ID())
			if err := probe.root.seed(ctx, s2, false); err != nil {
				t.Fatal(err)
			}
			if split, placed, err := probe.root.foldSplitOf(compact.Fold{Split: -1, First: restored}); err != nil || !placed || probe.root.items[split] != marked.ID {
				t.Errorf("fold from the restored copy placed %v at %d, err %v", placed, split, err)
			}
			opts, err := AgentOptions(s2)
			if err != nil {
				t.Fatal(err)
			}
			b := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m"}, opts...)
			defer rec2.Attach(b)()
			if _, err := b.Prompt(ctx, openresponses.UserText("again")); err != nil {
				t.Fatal(err)
			}
			if err := s2.VerifyRecords(s2.Leaf()); err != nil {
				t.Errorf("verify records: %v", err)
			}
			// The resumed run's request is rebuilt from the path.
			last := s2.Entries()[len(s2.Entries())-2].(*agentsession.ResponseEntry)
			if err := s2.Verify(last.ID); err != nil {
				t.Errorf("verify the resumed response: %v", err)
			}
		})
	}
}

// slowStore delays appends of assistant items so the barrier is
// observable.
type slowStore struct {
	agentsession.Store
	delay time.Duration
	mu    sync.Mutex
	done  time.Time
}

func (s *slowStore) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	if it, ok := e.(*agentsession.ItemEntry); ok {
		if _, isCall := it.Item.(*openresponses.FunctionCall); isCall {
			time.Sleep(s.delay)
			s.mu.Lock()
			s.done = time.Now()
			s.mu.Unlock()
		}
	}
	return s.Store.Append(ctx, id, e)
}

func TestSlowAppendDelaysToolPreflight(t *testing.T) {
	store := &slowStore{Store: agentsession.NewMemoryStore(), delay: 50 * time.Millisecond}
	rec, _, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{upper}})
	defer rec.Attach(a)()
	var toolStarted time.Time
	a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if _, ok := ev.(*agentturn.ToolStart); ok && toolStarted.IsZero() {
			toolStarted = time.Now()
		}
		return nil
	})
	if _, err := a.Prompt(context.Background(), openresponses.UserText("abc")); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	written := store.done
	store.mu.Unlock()
	if written.IsZero() || toolStarted.Before(written) {
		t.Errorf("tool preflight at %v, assistant item durable at %v", toolStarted, written)
	}
}

// TestStartNamesTheHarnessInTheRootHeader pins RFC 0001's The record:
// a recorder that names its harness writes it in the header of every
// session it creates, the root as well as each child, unless the host
// names a different one for that session (#219).
func TestStartNamesTheHarnessInTheRootHeader(t *testing.T) {
	cases := []struct {
		name   string
		header agentsession.Header
		root   string
	}{
		{"empty header takes the recorder's", agentsession.Header{}, "test"},
		{"a header's own stands", agentsession.Header{Harness: &agentsession.Harness{Name: "host", Version: "2"}}, "host"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(context.Background(), store, tc.header, WithHarness("test", "1"))
			if err != nil {
				t.Fatal(err)
			}
			child := agent.New(agentturn.Config{Name: "specialist", Description: "a child", Model: &echo.Adapter{}})
			a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{child}})
			defer rec.Attach(a)()
			if _, err := a.Prompt(context.Background(), openresponses.UserText("delegate")); err != nil {
				t.Fatal(err)
			}
			root, err := store.Open(context.Background(), s.ID())
			if err != nil {
				t.Fatal(err)
			}
			if h := root.Header().Harness; h == nil || h.Name != tc.root {
				t.Errorf("root harness = %+v, want %q", h, tc.root)
			}
			var link *agentsession.LinkEntry
			for _, e := range root.Entries() {
				if l, ok := e.(*agentsession.LinkEntry); ok {
					link = l
				}
			}
			if link == nil {
				t.Fatalf("no link entry in %q", entryTypes(root))
			}
			cs, err := store.Open(context.Background(), link.Session)
			if err != nil {
				t.Fatal(err)
			}
			if h := cs.Header().Harness; h == nil || h.Name != "test" || h.Version != "1" {
				t.Errorf("child harness = %+v, want test 1", h)
			}
		})
	}
}

// TestChildSessionTakesItsParentsMedia pins RFC 0001's The record: a
// child session a recorder creates takes the media form of the session
// whose call spawned it (#283).
func TestChildSessionTakesItsParentsMedia(t *testing.T) {
	for _, media := range []string{"", agentsession.MediaSidecar} {
		t.Run("media "+media, func(t *testing.T) {
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(context.Background(), store, agentsession.Header{Media: media})
			if err != nil {
				t.Fatal(err)
			}
			child := agent.New(agentturn.Config{Name: "specialist", Description: "a child", Model: &echo.Adapter{}})
			a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{child}})
			defer rec.Attach(a)()
			if _, err := a.Prompt(context.Background(), openresponses.UserText("delegate")); err != nil {
				t.Fatal(err)
			}
			var link *agentsession.LinkEntry
			for _, e := range s.Entries() {
				if l, ok := e.(*agentsession.LinkEntry); ok {
					link = l
				}
			}
			if link == nil {
				t.Fatalf("no link entry in %q", entryTypes(s))
			}
			cs, err := store.Open(context.Background(), link.Session)
			if err != nil {
				t.Fatal(err)
			}
			if got := cs.Header().Media; got != media {
				t.Errorf("child media = %q, want %q", got, media)
			}
		})
	}
}

func TestChildRunProducesLink(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{}, WithHarness("test", "1"))
	if err != nil {
		t.Fatal(err)
	}
	child := agent.New(agentturn.Config{Name: "specialist", Description: "a child", Model: &echo.Adapter{}})
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{child}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("delegate")); err != nil {
		t.Fatal(err)
	}
	var link *agentsession.LinkEntry
	for _, e := range s.Entries() {
		if l, ok := e.(*agentsession.LinkEntry); ok {
			link = l
		}
	}
	if link == nil {
		t.Fatalf("no link entry in %q", entryTypes(s))
	}
	call := a.State().Transcript[1].(*openresponses.FunctionCall)
	if link.Rel != "subsession" || link.CallID != call.CallID || link.Session == "" {
		t.Errorf("link = %+v", link)
	}
	childSession, err := store.Open(context.Background(), link.Session)
	if err != nil {
		t.Fatal(err)
	}
	h := childSession.Header()
	if h.ParentSession != s.ID() || h.Harness == nil || h.Harness.Name != "test" {
		t.Errorf("child header = %+v", h)
	}
	if got := entryTypes(childSession); got != "info item:user item:assistant*" {
		t.Errorf("child entries = %q", got)
	}
	verifyAll(t, s)

	// Opt out.
	store2 := agentsession.NewMemoryStore()
	rec2, s2, _ := Start(context.Background(), store2, agentsession.Header{}, WithoutChildSessions())
	a2 := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{child}})
	defer rec2.Attach(a2)()
	if _, err := a2.Prompt(context.Background(), openresponses.UserText("delegate")); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(entryTypes(s2), "link") {
		t.Error("link written with child sessions disabled")
	}
}

func TestSettingsChangesWriteConfig(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "one", Instructions: "first"}
	a := agentturn.New(cfg)
	unsub := rec.Attach(a)
	if _, err := a.Prompt(context.Background(), openresponses.UserText("x")); err != nil {
		t.Fatal(err)
	}
	unsub()
	// Same recorder, a differently configured agent over the same
	// transcript: instructions, model and a tool change.
	cfg.ModelName = "two"
	cfg.Instructions = "second"
	cfg.Tools = []agenttool.Tool{upper}
	cfg.Text = openresponses.TextConfig{Verbosity: openresponses.VerbosityLow}
	b := agentturn.New(cfg, agentturn.WithTranscript(a.State().Transcript))
	defer rec.Attach(b)()
	if _, err := b.Prompt(context.Background(), openresponses.UserText("y")); err != nil {
		t.Fatal(err)
	}
	if n := verifyAll(t, s); n != 3 {
		t.Errorf("responses = %d", n)
	}
	var configs []*agentsession.ConfigEntry
	for _, e := range s.Entries() {
		if c, ok := e.(*agentsession.ConfigEntry); ok {
			configs = append(configs, c)
		}
	}
	// The initial full config for the first run, then one delta when the
	// second agent differs, the tool it adds as tools_added, and nothing
	// per turn.
	if len(configs) != 2 || !configs[0].Replace || configs[1].Model != "two" || configs[1].Replace || len(configs[1].ToolsAdded) != 1 || agentsession.ToolName(configs[1].ToolsAdded[0]) != "upper" {
		t.Errorf("configs = %+v", configs)
	}
	cx, _ := s.Context()
	if cx.Settings.Model != "two" || cx.Settings.Instructions != "second" || len(cx.Settings.Tools) != 1 || cx.Settings.Text.Verbosity != openresponses.VerbosityLow {
		t.Errorf("settings = %+v", cx.Settings)
	}
}

func TestConfigDelta(t *testing.T) {
	tool := func(name, desc string) openresponses.Tool {
		return openresponses.NewFunctionTool(name, desc, json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}}}`))
	}
	a, b, c := tool("a", "first"), tool("b", "second"), tool("c", "third")
	base := agentsession.Settings{Model: "m", Instructions: strings.Repeat("be helpful ", 20), Tools: openresponses.Tools{a, b},
		Extra: map[string]json.RawMessage{"a": json.RawMessage(`1`), "b": json.RawMessage(`{"x":1,"y":2}`)}}
	// full is what settle would write: the whole of next as a replace.
	full := func(next agentsession.Settings) *agentsession.ConfigEntry {
		req, err := next.Request(nil)
		if err != nil {
			t.Fatal(err)
		}
		entry, err := agentsession.ConfigFromRequest(req)
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	with := func(tools ...openresponses.Tool) agentsession.Settings {
		next := base
		next.Tools = tools
		return next
	}
	names := func(tools openresponses.Tools) string {
		var out []string
		for _, t := range tools {
			out = append(out, agentsession.ToolName(t))
		}
		return strings.Join(out, " ")
	}
	cases := []struct {
		name string
		next agentsession.Settings
		want func(*agentsession.ConfigEntry) bool
	}{
		{"equal", base, func(d *agentsession.ConfigEntry) bool { return d == nil }},
		// A store that keeps a body's canonical bytes hands the tools back
		// with their parameters' keys sorted: the same tools.
		{"tool parameters with their keys sorted", with(
			openresponses.NewFunctionTool("a", "first", json.RawMessage(`{"properties":{"text":{"type":"string"}},"type":"object"}`)), b),
			func(d *agentsession.ConfigEntry) bool { return d == nil }},
		{"extra with its keys in another order", agentsession.Settings{Model: "m", Instructions: base.Instructions, Tools: base.Tools,
			Extra: map[string]json.RawMessage{"a": json.RawMessage(`1`), "b": json.RawMessage(`{"y":2,"x":1}`)}}, func(d *agentsession.ConfigEntry) bool { return d == nil }},
		{"extra with a number written another way", agentsession.Settings{Model: "m", Instructions: base.Instructions, Tools: base.Tools,
			Extra: map[string]json.RawMessage{"a": json.RawMessage(`1.0`), "b": json.RawMessage(`{"x":1e0,"y":2}`)}}, func(d *agentsession.ConfigEntry) bool { return d == nil }},
		{"model", agentsession.Settings{Model: "n", Instructions: base.Instructions, Tools: base.Tools, Extra: base.Extra}, func(d *agentsession.ConfigEntry) bool {
			return d.Model == "n" && d.Instructions == nil && d.Extra == nil && !d.Replace
		}},
		{"instructions cleared", agentsession.Settings{Model: "m", Tools: base.Tools, Extra: base.Extra}, func(d *agentsession.ConfigEntry) bool {
			return d.Instructions != nil && *d.Instructions == "" && d.Model == "" && !d.Replace
		}},
		{"extra changed and removed", agentsession.Settings{Model: "m", Instructions: base.Instructions, Tools: base.Tools, Extra: map[string]json.RawMessage{"a": json.RawMessage(`3`)}}, func(d *agentsession.ConfigEntry) bool {
			return string(d.Extra["a"]) == "3" && string(d.Extra["b"]) == "null" && len(d.Extra) == 2 && !d.Replace
		}},
		{"model cleared needs replace", agentsession.Settings{Instructions: base.Instructions, Tools: base.Tools, Extra: base.Extra}, func(d *agentsession.ConfigEntry) bool { return d.Replace }},
		{"tool added", with(a, b, c), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "c" && len(d.ToolsRemoved) == 0 && d.Instructions == nil
		}},
		{"tool removed", with(a), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && len(d.ToolsAdded) == 0 && strings.Join(d.ToolsRemoved, " ") == "b"
		}},
		{"last tool redefined", with(a, tool("b", "changed")), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "b" && len(d.ToolsRemoved) == 0
		}},
		{"first tool redefined adds the tools after it", with(tool("a", "changed"), b), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "a b" && len(d.ToolsRemoved) == 0
		}},
		{"tool inserted first adds the tools after it", with(c, a, b), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "c a b" && len(d.ToolsRemoved) == 0
		}},
		{"tool inserted mid-list adds the tools after it", with(a, c, b), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "c b" && len(d.ToolsRemoved) == 0
		}},
		{"tools reordered adds the one moved", with(b, a), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "a" && len(d.ToolsRemoved) == 0
		}},
		{"first tool removed", with(b), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && len(d.ToolsAdded) == 0 && strings.Join(d.ToolsRemoved, " ") == "a"
		}},
		{"tool removed and one inserted in its place", with(c, b), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "c b" && strings.Join(d.ToolsRemoved, " ") == "a"
		}},
		{"every tool replaced is still a delta when smaller", with(tool("x", ""), tool("y", "")), func(d *agentsession.ConfigEntry) bool {
			return !d.Replace && names(d.ToolsAdded) == "x y" && strings.Join(d.ToolsRemoved, " ") == "a b"
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := configDelta(base, tc.next, full(tc.next), nil, nil)
			if !tc.want(d) {
				t.Errorf("delta = %+v", d)
			}
			if d != nil {
				if got := base.Apply(d); !equalJSON(got, tc.next) {
					t.Errorf("applying the delta gives %+v, want %+v", got, tc.next)
				}
			}
		})
	}
	// A replace carries the omitted list whole, a delta nothing when it
	// did not move: a delta a little larger than the settings is still
	// the smaller entry under a long list.
	t.Run("omitted list in force", func(t *testing.T) {
		prev := agentsession.Settings{Model: "m", Tools: openresponses.Tools{a, b}}
		for i := range 50 {
			prev.InstructionsOmitted = append(prev.InstructionsOmitted, agentsession.OmittedPart{ID: fmt.Sprintf("memory/%03d", i), Reason: "budget", Size: 80})
		}
		next := agentsession.Settings{Model: "m", Tools: openresponses.Tools{tool("x", ""), tool("y", "")}}
		if d := configDelta(prev, next, full(next), nil, nil); d == nil || !d.Replace {
			t.Fatalf("without a list the delta is the larger: %+v", d)
		}
		if d := configDelta(prev, next, full(next), nil, prev.InstructionsOmitted); d == nil || d.Replace {
			t.Errorf("delta = %+v, want a delta, the list unmoved", d)
		}
	})
}

func TestStoreErrorEndsRun(t *testing.T) {
	boom := errors.New("disk full")
	store := &failingStore{Store: agentsession.NewMemoryStore(), err: boom}
	rec, _, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("x")); !errors.Is(err, boom) {
		t.Errorf("err = %v", err)
	}
}

type failingStore struct {
	agentsession.Store
	err error
}

func (s *failingStore) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	if _, ok := e.(*agentsession.ResponseEntry); ok {
		return "", s.err
	}
	return s.Store.Append(ctx, id, e)
}

func TestLowLevelLoopWithHandle(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for ev := range agentturn.Run(ctx, nil, openresponses.Items{openresponses.UserText("x")}, agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{upper}}) {
		if err := rec.Handle(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if n := verifyAll(t, s); n != 2 {
		t.Errorf("responses = %d", n)
	}
	if rec.SessionID() != s.ID() {
		t.Error("session id")
	}
}

func TestDeferredCallsRecordAndResume(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{upper},
		BeforeToolCall: func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			return &agentturn.ToolDecision{Action: agentturn.Defer}, nil
		}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("abc")); err != nil {
		t.Fatal(err)
	}
	if got := entryTypes(s); got != "run config item:user item:function_call* response decision run" {
		t.Fatalf("entries after defer = %q", got)
	}
	call := a.State().Pending[0].Call
	if _, err := a.Resume(context.Background(), agentturn.Output(openresponses.NewFunctionCallOutput(call.CallID, "ABC"))); err != nil {
		t.Fatal(err)
	}
	if got := entryTypes(s); got != "run config item:user item:function_call* response decision run run decision item:function_call_output item:assistant* response run" {
		t.Fatalf("entries after resume = %q", got)
	}
	if n := verifyAll(t, s); n != 2 {
		t.Errorf("responses = %d", n)
	}
}

type failingModel struct{}

func (failingModel) CreateStream(context.Context, openresponses.Request, openresponses.EventSink) error {
	return openresponses.ServerError("down", "model unavailable")
}

func TestFailedCallIsRecordedAndRecorderReusable(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: failingModel{}, ModelName: "m"})
	unsub := rec.Attach(a)
	if _, err := a.Prompt(context.Background(), openresponses.UserText("x")); err == nil {
		t.Fatal("prompt should fail")
	}
	unsub()
	// The call that never produced a response is a failed response
	// entry carrying the error and the hash of the request sent.
	if got := entryTypes(s); got != "run config item:user response run" {
		t.Fatalf("entries after failure = %q", got)
	}
	entries := s.Entries()
	failed := entries[3].(*agentsession.ResponseEntry)
	if failed.Status != openresponses.ResponseStatusFailed || failed.ResponseID != "" || failed.Error == nil || failed.Error.Code != "down" || !strings.HasPrefix(failed.RequestHash, HashPrefix) {
		t.Errorf("failed response = %+v error=%+v", failed, failed.Error)
	}
	if n := verifyAll(t, s); n != 1 {
		t.Errorf("responses = %d", n)
	}
	// The same recorder on a working agent attributes the next response
	// to its own request, not to the failed one.
	b := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m"}, agentturn.WithTranscript(a.State().Transcript))
	defer rec.Attach(b)()
	if _, err := b.Prompt(context.Background(), openresponses.UserText("y")); err != nil {
		t.Fatal(err)
	}
	if got := entryTypes(s); got != "run config item:user response run run item:user item:assistant* response run" {
		t.Fatalf("entries after reuse = %q", got)
	}
	ok := s.Entries()[8].(*agentsession.ResponseEntry)
	if ok.Status != openresponses.ResponseStatusCompleted || ok.RequestHash == failed.RequestHash {
		t.Errorf("reused recorder response = %+v", ok)
	}
	if n := verifyAll(t, s); n != 2 {
		t.Errorf("responses = %d", n)
	}
}

func TestResumeContinuesWithoutDuplicateConfig(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{Harness: &agentsession.Harness{Name: "h", Version: "1"}})
	if err != nil {
		t.Fatal(err)
	}
	if rec.harness == nil || rec.harness.Name != "h" {
		t.Errorf("Start did not default the child harness: %+v", rec.harness)
	}
	if rec.Store() != store {
		t.Error("Store() is not the store given to Start")
	}
	cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Instructions: "be brief"}
	a := agentturn.New(cfg)
	unsub := rec.Attach(a)
	if _, err := a.Prompt(context.Background(), openresponses.UserText("x")); err != nil {
		t.Fatal(err)
	}
	unsub()
	before := entryTypes(s)

	// A recorder resumed on the same session with the same configuration
	// writes no config at all for its run.
	rec2, s2, err := Resume(context.Background(), store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	if rec2.harness == nil || rec2.harness.Name != "h" {
		t.Errorf("Resume did not take the header's harness: %+v", rec2.harness)
	}
	b := agentturn.New(cfg, agentturn.WithTranscript(a.State().Transcript))
	unsub = rec2.Attach(b)
	if _, err := b.Prompt(context.Background(), openresponses.UserText("y")); err != nil {
		t.Fatal(err)
	}
	unsub()
	if got := entryTypes(s2); got != before+" run item:user item:assistant* response run" {
		t.Fatalf("entries after resume = %q\nbefore = %q", got, before)
	}
	if n := verifyAll(t, s2); n != 2 {
		t.Errorf("responses = %d", n)
	}

	// Resumed with a changed configuration, it writes the delta, not a
	// full replace.
	rec3, s3, err := Resume(context.Background(), store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	cfg.Instructions = "be thorough"
	c := agentturn.New(cfg, agentturn.WithTranscript(b.State().Transcript))
	defer rec3.Attach(c)()
	if _, err := c.Prompt(context.Background(), openresponses.UserText("z")); err != nil {
		t.Fatal(err)
	}
	entries := s3.Entries()
	var configs []*agentsession.ConfigEntry
	for _, e := range entries {
		if ce, ok := e.(*agentsession.ConfigEntry); ok {
			configs = append(configs, ce)
		}
	}
	if len(configs) != 2 || !configs[0].Replace || configs[1].Replace || configs[1].Instructions == nil || *configs[1].Instructions != "be thorough" || configs[1].Model != "" {
		t.Errorf("configs = %+v", configs)
	}
	cx, _ := s3.Context()
	if cx.Settings.Instructions != "be thorough" || cx.Settings.Model != "m" {
		t.Errorf("settings = %+v", cx.Settings)
	}
	if n := verifyAll(t, s3); n != 3 {
		t.Errorf("responses = %d", n)
	}

	// Resume on an empty session behaves like New.
	empty, err := store.Create(context.Background(), agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	rec4, _, err := Resume(context.Background(), store, empty.ID())
	if err != nil || rec4.root.wroteConfig {
		t.Errorf("resume on empty session: err=%v wroteConfig=%v", err, rec4.root.wroteConfig)
	}
	if _, _, err := Resume(context.Background(), store, "missing"); err == nil {
		t.Error("resume of a missing session should fail")
	}
}

// A recorder resumed in a new process compares the tools in force with
// the ones its run sends by canonical form: a content-addressed store
// hands the parameters back with their keys sorted and a 1.0 written 1,
// and the tools are the same.
func TestResumedToolsCompareByValue(t *testing.T) {
	cases := []struct {
		name string
		// open returns the store for one process, and a func that ends
		// it before the next opens.
		open func(t *testing.T, dir string) (agentsession.Store, func())
	}{
		{"memory", func() func(*testing.T, string) (agentsession.Store, func()) {
			store := agentsession.NewMemoryStore()
			return func(*testing.T, string) (agentsession.Store, func()) { return store, func() {} }
		}()},
		{"cas", func(t *testing.T, dir string) (agentsession.Store, func()) {
			store, err := cas.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			return store, func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			bounded := agenttool.NewFunc("bounded", "takes a fraction",
				json.RawMessage(`{"type":"object","properties":{"f":{"type":"number","minimum":0,"maximum":1.0}}}`),
				func(context.Context, agenttool.Call) (agenttool.Result, error) { return agenttool.Result{}, nil })
			cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Tools: []agenttool.Tool{upper, bounded}}
			store, done := tc.open(t, dir)
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			a := agentturn.New(cfg)
			unsub := rec.Attach(a)
			if _, err := a.Prompt(ctx, openresponses.UserText("x")); err != nil {
				t.Fatal(err)
			}
			unsub()
			done()

			store, done = tc.open(t, dir)
			defer done()
			rec, s, err = Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			b := agentturn.New(cfg, agentturn.WithTranscript(a.State().Transcript))
			unsub = rec.Attach(b)
			if _, err := b.Prompt(ctx, openresponses.UserText("y")); err != nil {
				t.Fatal(err)
			}
			unsub()
			var configs int
			for _, e := range s.Entries() {
				if _, ok := e.(*agentsession.ConfigEntry); ok {
					configs++
				}
			}
			if configs != 1 {
				t.Errorf("config entries = %d, want the first run's alone: %s", configs, entryTypes(s))
			}
			if n := verifyAll(t, s); n != 4 {
				t.Errorf("responses = %d", n)
			}
		})
	}
}

// ctxStore fails every write on a cancelled context, as a file store
// does.
type ctxStore struct {
	agentsession.Store
}

func (s ctxStore) Create(ctx context.Context, h agentsession.Header) (*agentsession.Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.Store.Create(ctx, h)
}

func (s ctxStore) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return s.Store.Append(ctx, id, e)
}

func links(s *agentsession.Session) []*agentsession.LinkEntry {
	var out []*agentsession.LinkEntry
	for _, e := range s.Entries() {
		if l, ok := e.(*agentsession.LinkEntry); ok {
			out = append(out, l)
		}
	}
	return out
}

func TestObservedChildIsWrittenLive(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{}, WithHarness("test", "1"))
	if err != nil {
		t.Fatal(err)
	}
	// Three levels: the parent's tool is a child whose tool is a
	// grandchild whose tool is upper. One observer serves both.
	grandchild := agent.New(agentturn.Config{Name: "grandchild", Model: &echo.Adapter{}, ModelName: "gc", Instructions: "deepest", Tools: []agenttool.Tool{upper}},
		agent.WithObserver(rec.Observe))
	child := agent.New(agentturn.Config{Name: "child", Model: &echo.Adapter{}, ModelName: "c", Instructions: "middle", Tools: []agenttool.Tool{grandchild}},
		agent.WithObserver(rec.Observe))
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "p", Tools: []agenttool.Tool{child}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("delegate")); err != nil {
		t.Fatal(err)
	}
	if got := entryTypes(s); got != "run config item:user item:function_call* response dispatch link item:function_call_output item:assistant* response run" {
		t.Fatalf("parent entries = %q", got)
	}
	verifyAll(t, s)
	parentLinks := links(s)
	if len(parentLinks) != 1 || parentLinks[0].CallID != s.Entries()[3].(*agentsession.ItemEntry).Item.(*openresponses.FunctionCall).CallID {
		t.Fatalf("parent links = %+v", parentLinks)
	}
	// The child is a full session: config first, then items and
	// responses as they happened, its own link to the grandchild, and
	// every hash verifies.
	cs, err := store.Open(context.Background(), parentLinks[0].Session)
	if err != nil {
		t.Fatal(err)
	}
	if h := cs.Header(); h.ParentSession != s.ID() || h.Harness == nil || h.Harness.Name != "test" {
		t.Errorf("child header = %+v", h)
	}
	if got := entryTypes(cs); got != "info run config item:user item:function_call* response dispatch link item:function_call_output item:assistant* response run" {
		t.Fatalf("child entries = %q", got)
	}
	if n := verifyAll(t, cs); n != 2 {
		t.Errorf("child responses verified = %d", n)
	}
	cx, err := cs.Context()
	if err != nil {
		t.Fatal(err)
	}
	if cx.Settings.Model != "c" || cx.Settings.Instructions != "middle" || len(cx.Settings.Tools) != 1 {
		t.Errorf("child settings = %+v", cx.Settings)
	}
	childLinks := links(cs)
	if len(childLinks) != 1 {
		t.Fatalf("child links = %+v", childLinks)
	}
	gs, err := store.Open(context.Background(), childLinks[0].Session)
	if err != nil {
		t.Fatal(err)
	}
	if h := gs.Header(); h.ParentSession != cs.ID() {
		t.Errorf("grandchild header = %+v", h)
	}
	if got := entryTypes(gs); got != "info run config item:user item:function_call* response dispatch item:function_call_output item:assistant* response run" {
		t.Fatalf("grandchild entries = %q", got)
	}
	if n := verifyAll(t, gs); n != 2 {
		t.Errorf("grandchild responses verified = %d", n)
	}
	gx, _ := gs.Context()
	if gx.Settings.Model != "gc" || gx.Settings.Instructions != "deepest" {
		t.Errorf("grandchild settings = %+v", gx.Settings)
	}
	// Nothing is left behind once the links are written.
	if len(rec.runs) != 1 {
		t.Errorf("writers still registered = %d", len(rec.runs))
	}

	// A child of a tool run outside any loop is parented to the
	// recorder's session.
	res, err := grandchild.Execute(context.Background(), agenttool.Call{ID: "call_x", Args: json.RawMessage(`{"input":"hi"}`)})
	if err != nil {
		t.Fatal(err)
	}
	w, ok := rec.runs[res.Details.(agent.ChildInfo).RunID]
	if !ok {
		t.Fatal("unlinked child has no writer")
	}
	os, _ := store.Open(context.Background(), w.id)
	if os.Header().ParentSession != s.ID() {
		t.Errorf("orphan child parent = %q", os.Header().ParentSession)
	}
}

func TestAbortDuringChildRunStillLinks(t *testing.T) {
	store := ctxStore{agentsession.NewMemoryStore()}
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	blocking := agenttool.New("wait", "", func(ctx context.Context, _ echoArgs) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	started := make(chan struct{})
	child := agent.New(agentturn.Config{Name: "child", Model: &echo.Adapter{}, Tools: []agenttool.Tool{blocking}},
		agent.WithObserver(func(ctx context.Context, ev agentturn.Event) {
			rec.Observe(ctx, ev)
			// The child's call is in flight once it is handed to its
			// tool, which is when its dispatch is on the child's path.
			if _, ok := ev.(*agentturn.ToolDispatch); ok {
				close(started)
			}
		}))
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{child}})
	defer rec.Attach(a)()
	// A print front registered after the recorder.
	var seen []string
	a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if e, ok := ev.(*agentturn.ToolEnd); ok {
			seen = append(seen, e.Name)
		}
		return nil
	})
	done := make(chan *agentturn.RunEnd, 1)
	go func() {
		end, _ := a.Prompt(context.Background(), openresponses.UserText("delegate"))
		done <- end
	}()
	<-started
	a.Abort()
	end := <-done
	if end == nil || end.Reason != agentturn.ReasonAborted || len(end.Pending) != 1 {
		t.Fatalf("end = %+v", end)
	}
	if got := entryTypes(s); got != "run config item:user item:function_call* response dispatch link run" {
		t.Errorf("parent entries = %q", got)
	}
	if len(seen) != 1 || seen[0] != "child" {
		t.Errorf("later subscriber saw tool_end for %v", seen)
	}
	l := links(s)
	if len(l) != 1 {
		t.Fatal("no link written for the aborted child")
	}
	cs, err := store.Open(context.Background(), l[0].Session)
	if err != nil {
		t.Fatal(err)
	}
	// The child's cut-off call has its tool_end; its run_end wrote
	// nothing more since no model call was in flight.
	if got := entryTypes(cs); got != "info run config item:user item:function_call* response dispatch run" {
		t.Errorf("child entries = %q", got)
	}
	if verifyAll(t, cs) != 1 {
		t.Error("child response did not verify")
	}
}

// countItems is an estimator in items, so a budget is easy to reason
// about.
func countItems(items openresponses.Items) int { return len(items) }

func TestFoldRecordsCompaction(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	summarizer := &echo.Adapter{}
	tr := compact.NewLocal(summarizer, compact.WithBudget(4), compact.WithKeepLast(2), compact.WithEstimator(countItems), compact.WithOnFold(rec.Fold))
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Transform: tr.Transform})
	defer rec.Attach(a)()
	for _, text := range []string{"one", "two", "three", "four", "five"} {
		if _, err := a.Prompt(context.Background(), openresponses.UserText(text)); err != nil {
			t.Fatal(err)
		}
	}
	got := entryTypes(s)
	if !strings.Contains(got, "compaction") {
		t.Fatalf("no compaction entry in %q", got)
	}
	if n := verifyAll(t, s); n != 5 {
		t.Errorf("responses verified = %d", n)
	}
	var folds []*agentsession.CompactionEntry
	for _, e := range s.Entries() {
		if c, ok := e.(*agentsession.CompactionEntry); ok {
			folds = append(folds, c)
		}
	}
	// The third prompt is the first to exceed four items: the summary
	// keeps the last two, the user message just appended and the
	// assistant reply before it.
	first := folds[0]
	kept, ok := s.Entry(first.FirstKept)
	if !ok {
		t.Fatalf("first_kept %s not found", first.FirstKept)
	}
	if m, ok := kept.(*agentsession.ItemEntry).Item.(*openresponses.Message); !ok || m.Role != openresponses.RoleAssistant {
		t.Errorf("first kept = %+v", kept)
	}
	if first.Config.Model != "m" || first.TokensBefore != 5 || first.Usage == nil {
		t.Errorf("compaction = %+v", first)
	}
	if sum, ok := first.Summary.(*openresponses.Message); !ok || !strings.HasPrefix(sum.Text(), "Summary of the conversation so far:") {
		t.Errorf("summary = %+v", first.Summary)
	}
	// The context at the leaf is what the transform sent.
	cx, _ := s.Context()
	if len(cx.Items) == 0 || cx.Items[0] != folds[len(folds)-1].Summary {
		t.Errorf("context does not open with the last summary")
	}
}

func TestFoldWithAppOnlyItemsAndResume(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	tr := compact.NewLocal(&echo.Adapter{}, compact.WithBudget(4), compact.WithKeepLast(2), compact.WithEstimator(countItems), compact.WithOnFold(rec.Fold))
	cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Transform: tr.Transform}
	a := agentturn.New(cfg)
	unsub := rec.Attach(a)
	// App-only items sit in the working transcript, so a split index
	// into it must count them.
	for _, text := range []string{"one", "two", "three"} {
		note := &openresponses.UnknownItem{Type: "agentturn:note", Raw: json.RawMessage(`{"type":"agentturn:note","text":"ui marker"}`)}
		if _, err := a.Prompt(context.Background(), note, openresponses.UserText(text)); err != nil {
			t.Fatal(err)
		}
	}
	unsub()
	if n := verifyAll(t, s); n != 3 {
		t.Errorf("responses verified = %d", n)
	}
	if !strings.Contains(entryTypes(s), "compaction") {
		t.Fatalf("no compaction in %q", entryTypes(s))
	}

	// A new process resumes from the context at the leaf with a fresh
	// transform: the recorder's alignment comes from the context.
	rec2, s2, err := Resume(context.Background(), store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	cx, _ := s2.Context()
	tr2 := compact.NewLocal(&echo.Adapter{}, compact.WithBudget(4), compact.WithKeepLast(2), compact.WithEstimator(countItems), compact.WithOnFold(rec2.Fold))
	cfg.Transform = tr2.Transform
	b := agentturn.New(cfg, agentturn.WithTranscript(cx.Items))
	defer rec2.Attach(b)()
	for _, text := range []string{"four", "five"} {
		if _, err := b.Prompt(context.Background(), openresponses.UserText(text)); err != nil {
			t.Fatal(err)
		}
	}
	if n := verifyAll(t, s2); n != 5 {
		t.Errorf("responses verified after resume = %d", n)
	}
	var folds int
	for _, e := range s2.Entries() {
		if _, ok := e.(*agentsession.CompactionEntry); ok {
			folds++
		}
	}
	if folds < 2 {
		t.Errorf("folds = %d", folds)
	}

	// A recorder that did not write the transcript cannot name the
	// first kept entry, and says so rather than guess.
	rec3 := New(store, s.ID())
	if err := rec3.Fold(context.Background(), compact.Fold{Split: 1, Summary: openresponses.UserText("s")}); err == nil {
		t.Error("fold without alignment should fail")
	}
}

type failingFold struct{}

func (failingFold) CreateStream(context.Context, openresponses.Request, openresponses.EventSink) error {
	return errors.New("summary model down")
}

// callingFold answers every summary request with a function call and
// no text, as a thinking model may.
type callingFold struct{}

func (callingFold) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	em.Response().Usage = &openresponses.Usage{OutputTokens: 7}
	fc, err := em.FunctionCall("call_1", "upper")
	if err != nil {
		return err
	}
	if err := fc.Arguments("{}"); err != nil {
		return err
	}
	if err := fc.Close(); err != nil {
		return err
	}
	return em.Complete()
}

// bloatingFold answers every summary request with a summary far
// larger than anything it folds, or, when cut, with one the server
// ended incomplete at max_output_tokens.
type bloatingFold struct{ cut bool }

func (b bloatingFold) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text(strings.Repeat("and then ", 2000)); err != nil {
		return err
	}
	if b.cut {
		return em.Incomplete(openresponses.IncompleteReasonMaxOutputTokens)
	}
	return em.Complete()
}

// reasoningFold answers every summary request with a reasoning item
// alone, as a thinking model does that reasons to its output cap and is
// reported complete, and counts the requests.
type reasoningFold struct{ calls int }

func (r *reasoningFold) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	r.calls++
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	w, err := em.Reasoning()
	if err != nil {
		return err
	}
	if err := w.Text("Let me think about what to keep."); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

func TestUnappliedFoldProceedsUnfolded(t *testing.T) {
	cases := []struct {
		name  string
		model openresponses.Streamer
		want  error
	}{
		{"an oversized summary", bloatingFold{}, compact.ErrSummaryTooLarge},
		{"an incomplete summary", bloatingFold{cut: true}, compact.ErrSummaryIncomplete},
		{"a summary with no text", callingFold{}, compact.ErrSummaryNoText},
		{"a summary of reasoning alone", &reasoningFold{}, compact.ErrSummaryNoText},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { testUnappliedFold(t, tc.model, tc.want) })
	}
}

// TestFoldWithNoTextBacksOff pins #199: a model that answers every
// summary request with reasoning alone does not fail the turns past the
// budget, and the turn after the failed fold asks for no summary.
func TestFoldWithNoTextBacksOff(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	model := &reasoningFold{}
	// Every transcript is over the budget, and each turn grows the
	// estimate by two: well inside the back-off's margins. The estimate
	// is no size, so no prefix is too small to fold.
	over := func(items openresponses.Items) int { return 100 + len(items) }
	tr := compact.NewLocal(model, compact.WithBudget(100), compact.WithKeepLast(3), compact.WithEstimator(over), compact.WithMinFold(0), compact.WithOnFold(rec.Fold))
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Transform: tr.Transform})
	defer rec.Attach(a)()
	turns := []struct {
		text      string
		summaries int // summary calls by the end of the turn
	}{
		{"one", 0},   // nothing older than the kept tail
		{"two", 0},   // still nothing
		{"three", 2}, // folds two items, gets no text twice
		{"four", 2},  // backs off
	}
	for _, turn := range turns {
		end, err := a.Prompt(context.Background(), openresponses.UserText(turn.text))
		if err != nil || end.Reason != agentturn.ReasonDone {
			t.Fatalf("%s: err=%v end=%+v", turn.text, err, end)
		}
		if model.calls != turn.summaries {
			t.Fatalf("%s: summary calls = %d, want %d", turn.text, model.calls, turn.summaries)
		}
	}
	failed := 0
	for _, e := range s.Entries() {
		if c, ok := e.(*agentsession.CustomEntry); ok && c.NS == FailedFoldNS {
			failed++
			// The budget forced it: nobody asked for it (#306).
			var data FailedFold
			if err := json.Unmarshal(c.Data, &data); err != nil || data.Requested || data.Instructions != "" {
				t.Errorf("forced failed fold = %+v err=%v, want neither requested nor instructions", data, err)
			}
		}
	}
	if failed != 1 {
		t.Errorf("failed folds recorded = %d: %q", failed, entryTypes(s))
	}
}

func testUnappliedFold(t *testing.T, model openresponses.Streamer, want error) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	tr := compact.NewLocal(model, compact.WithBudget(40), compact.WithKeepLast(2), compact.WithOnFold(rec.Fold))
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Transform: tr.Transform})
	defer rec.Attach(a)()
	for _, text := range []string{"one", "two", "three"} {
		end, err := a.Prompt(context.Background(), openresponses.UserText(text))
		if err != nil || end.Reason != agentturn.ReasonDone {
			t.Fatalf("%s: err=%v end=%+v", text, err, end)
		}
	}
	// The refused fold is on the record, and the turns it did not fold
	// verify against the path as it is.
	failed := 0
	for _, e := range s.Entries() {
		if c, ok := e.(*agentsession.CustomEntry); ok && c.NS == FailedFoldNS {
			var data FailedFold
			if err := json.Unmarshal(c.Data, &data); err != nil || !strings.Contains(data.Error, want.Error()) || data.Attempts != 2 {
				t.Errorf("failed fold = %+v err=%v", data, err)
			}
			failed++
		}
		if _, ok := e.(*agentsession.CompactionEntry); ok {
			t.Errorf("a summary that was not applied was recorded as a compaction")
		}
	}
	if failed == 0 {
		t.Fatalf("no failed fold recorded: %q", entryTypes(s))
	}
	if n := verifyAll(t, s); n != 3 {
		t.Errorf("responses verified = %d", n)
	}
	if err := s.VerifyRecords(s.Leaf()); err != nil {
		t.Error(err)
	}
}

func TestFailedFoldLeavesATrace(t *testing.T) {
	cases := []struct {
		name         string
		model        openresponses.Streamer
		wantErr      string
		wantAttempts int
		wantResponse bool
		wantTypes    string
		wantUsage    int // output tokens over every call; 0 for no usage
		wantReason   agentturn.Reason
	}{
		{"the call fails", failingFold{}, "summary model down", 1, false, "", 0, agentturn.ReasonError},
		{"the model answers with a call twice", callingFold{}, "summary response has no text", 2, true, "function_call", 14, agentturn.ReasonDone},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(context.Background(), store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			tr := compact.NewLocal(tc.model, compact.WithBudget(4), compact.WithKeepLast(2), compact.WithEstimator(countItems), compact.WithModel("small"), compact.WithOnFold(rec.Fold))
			a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Transform: tr.Transform})
			defer rec.Attach(a)()
			for _, text := range []string{"one", "two"} {
				if _, err := a.Prompt(context.Background(), openresponses.UserText(text)); err != nil {
					t.Fatal(err)
				}
			}
			end, err := a.Prompt(context.Background(), openresponses.UserText("three"))
			if (err != nil) != (tc.wantReason == agentturn.ReasonError) || end.Reason != tc.wantReason {
				t.Fatalf("third prompt: err=%v end=%+v", err, end)
			}
			// The failed fold is the last entry before the run's end when
			// it failed the run, and before the call it left unfolded
			// otherwise.
			entries := s.Entries()
			at := len(entries) - 2
			if tc.wantReason != agentturn.ReasonError {
				at = len(entries) - 4
			}
			last, ok := entries[at].(*agentsession.CustomEntry)
			if !ok || last.NS != FailedFoldNS {
				t.Fatalf("entry %d = %+v, entries %q", at, entries[at], entryTypes(s))
			}
			var data FailedFold
			if err := json.Unmarshal(last.Data, &data); err != nil || !strings.Contains(data.Error, tc.wantErr) || data.TokensBefore != 5 {
				t.Errorf("failed fold = %+v err=%v", data, err)
			}
			// What the calls did: the request went out either way and is
			// named as a successful fold names it; the response members
			// are there when the model answered.
			if data.Attempts != tc.wantAttempts || data.RequestHash == "" || data.Model != "small" {
				t.Errorf("failed fold call = %+v", data)
			}
			// Only a fold the transform backs off from, one that left the
			// run going, carries what a restart backs off with.
			if backsOff := tc.wantReason == agentturn.ReasonDone; (data.PrefixHash != "") != backsOff || (data.Split != 0) != backsOff {
				t.Errorf("failed fold split = %d, prefix hash = %q", data.Split, data.PrefixHash)
			}
			if (data.ResponseID != "") != tc.wantResponse || strings.Join(data.OutputTypes, ",") != tc.wantTypes {
				t.Errorf("failed fold response = %q, output types = %q", data.ResponseID, data.OutputTypes)
			}
			gotUsage := 0
			if data.Usage != nil {
				gotUsage = data.Usage.OutputTokens
			}
			if gotUsage != tc.wantUsage {
				t.Errorf("failed fold usage = %+v, want %d output tokens", data.Usage, tc.wantUsage)
			}
			// The record still verifies: the fold changed nothing.
			want := 2
			if tc.wantReason != agentturn.ReasonError {
				want = 3
			}
			if n := verifyAll(t, s); n != want {
				t.Errorf("responses verified = %d", n)
			}
		})
	}
}

// TestFailedFoldWithAnUnhashableRequest pins the review of #177: a
// failed fold whose request the recorder cannot hash is written all the
// same, without the hash, rather than dropped with the hash's error.
func TestFailedFoldWithAnUnhashableRequest(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	req := &openresponses.Request{Model: "small", Tools: openresponses.Tools{openresponses.NewFunctionTool("bad", "", json.RawMessage(`{`))}}
	if _, err := RequestHash(*req); err == nil {
		t.Fatal("the request hashes; the test needs one that does not")
	}
	if err := rec.Fold(context.Background(), compact.Fold{Err: errors.New("summary model down"), TokensBefore: 5, Attempts: 1, Request: req, Added: 1, ResponseID: "resp_1"}); err != nil {
		t.Fatalf("fold: %v", err)
	}
	entries := s.Entries()
	last, ok := entries[len(entries)-1].(*agentsession.CustomEntry)
	if !ok || last.NS != FailedFoldNS {
		t.Fatalf("entries = %q", entryTypes(s))
	}
	var data FailedFold
	if err := json.Unmarshal(last.Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.Error != "summary model down" || data.RequestHash != "" || data.Model != "small" || data.ResponseID != "resp_1" || data.Attempts != 1 {
		t.Errorf("failed fold = %+v", data)
	}
}

// TestPinnedFoldRebuildsWhatWasSent checks what the record says about
// a fold that kept items of the folded prefix verbatim. The compaction
// entry carries them in its pinned member, the context algorithm puts
// them back between the summary and the kept tail, and so every call
// after the fold keeps its request hash, RequestContext rebuilds the
// input that was sent, and the context a resume seeds from still holds
// the pinned item. Without the member the recorder declines the hash,
// because the rebuild would be missing the item.
func TestPinnedFoldRebuildsWhatWasSent(t *testing.T) {
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	notice := openresponses.DeveloperText("<system-interrupt>never use Box::leak</system-interrupt>")
	// The pin matches by content: a resumed run's items are read back
	// from the store, which keeps copies of what was appended.
	pin := func(item openresponses.Item) bool {
		m, ok := item.(*openresponses.Message)
		return ok && m.Role == notice.Role && m.Text() == notice.Text()
	}
	tr := compact.NewLocal(&echo.Adapter{}, compact.WithBudget(4), compact.WithKeepLast(2),
		compact.WithEstimator(countItems), compact.WithOnFold(rec.Fold), compact.WithPin(pin))
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Transform: tr.Transform})
	defer rec.Attach(a)()
	var sent []openresponses.Items
	a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if e, ok := ev.(*agentturn.TurnStart); ok {
			sent = append(sent, Canonical(e.Request).Input)
		}
		return nil
	})
	if _, err := a.Prompt(context.Background(), openresponses.UserText("one"), notice); err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"two", "three", "four"} {
		if _, err := a.Prompt(context.Background(), openresponses.UserText(text)); err != nil {
			t.Fatal(err)
		}
	}
	var folds []*agentsession.CompactionEntry
	for _, e := range s.Entries() {
		if c, ok := e.(*agentsession.CompactionEntry); ok {
			folds = append(folds, c)
		}
	}
	if len(folds) == 0 {
		t.Fatalf("no compaction entry in %q", entryTypes(s))
	}
	for _, f := range folds {
		if len(f.Pinned) != 1 {
			t.Fatalf("the compaction entry names %d pinned items", len(f.Pinned))
		}
		if m, ok := f.Pinned[0].(*openresponses.Message); !ok || m.Text() != notice.Text() {
			t.Errorf("pinned = %+v", f.Pinned[0])
		}
	}
	// The pinned items are the format's now, not the fold member's: the
	// member names the fold's own call and nothing else.
	raw, ok := folds[0].Unknown[FoldMember]
	if !ok {
		t.Fatalf("the compaction entry names no fold call: %+v", folds[0])
	}
	var member map[string]json.RawMessage
	if err := json.Unmarshal(raw, &member); err != nil {
		t.Fatal(err)
	}
	if _, ok := member["pinned"]; ok {
		t.Errorf("the fold member still carries the pinned items: %s", raw)
	}
	// Every call kept its hash, and every one of them rebuilds, from
	// the record alone, the input that was sent.
	var responses []*agentsession.ResponseEntry
	for _, e := range s.Entries() {
		if r, ok := e.(*agentsession.ResponseEntry); ok {
			responses = append(responses, r)
			if r.RequestHash == "" {
				t.Errorf("response %s carries no request hash", r.ID)
			}
		}
	}
	if n := verifyAll(t, s); n != len(sent) {
		t.Errorf("responses verified = %d, turns sent = %d", n, len(sent))
	}
	for i, r := range responses {
		cx, err := s.RequestContext(r.ID)
		if err != nil {
			t.Fatalf("request context of %s: %v", r.ID, err)
		}
		if !equalJSON(cx.Items, sent[i]) {
			t.Errorf("rebuilt request %d = %v, sent %v", i, cx.Items, sent[i])
		}
	}
	// And the context a Resume or a Continue seeds from still holds it,
	// so the pin predicate has something to match after a restart.
	cx, err := s.Context()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, item := range cx.Items {
		if m, ok := item.(*openresponses.Message); ok && m.Text() == notice.Text() {
			found = true
		}
	}
	if !found {
		t.Errorf("the context at the leaf lost the pinned item: %v", cx.Items)
	}
	// So a run resumed from that context carries the notice, the pin
	// predicate finds it again, and the resumed run's calls hash too.
	rec2, s2, err := Resume(context.Background(), store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	tr2 := compact.NewLocal(&echo.Adapter{}, compact.WithBudget(4), compact.WithKeepLast(2),
		compact.WithEstimator(countItems), compact.WithOnFold(rec2.Fold), compact.WithPin(pin))
	b := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Transform: tr2.Transform},
		agentturn.WithTranscript(agentturn.Transcript(cx.Items)))
	var resumed openresponses.Items
	b.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if e, ok := ev.(*agentturn.TurnStart); ok {
			resumed = e.Request.Input
		}
		return nil
	})
	defer rec2.Attach(b)()
	if _, err := b.Prompt(context.Background(), openresponses.UserText("six")); err != nil {
		t.Fatal(err)
	}
	found = false
	for _, item := range resumed {
		if m, ok := item.(*openresponses.Message); ok && m.Text() == notice.Text() {
			found = true
		}
	}
	if !found {
		t.Errorf("the resumed run's request lost the pinned item: %v", resumed)
	}
	if n := verifyAll(t, s2); n != hashed(s2) {
		t.Errorf("responses after the resume = %d, hashed = %d", n, hashed(s2))
	}
}

// overflowing refuses every request whose input holds more than limit
// items as longer than the model's context window, as an adapter
// reports a provider's refusal, and answers the rest with a message.
type overflowing struct {
	limit int
	sent  []int
}

func (m *overflowing) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.sent = append(m.sent, len(req.Input))
	if len(req.Input) > m.limit {
		return openresponses.ContextLengthExceeded("prompt is too long")
	}
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text("ok"); err != nil {
		return err
	}
	return em.Complete()
}

// TestAnOverflowIsRecordedAsAFoldThenTheAttempt pins agentturn #277 on
// the record: a request the server refused as too long is folded and
// sent again, and the record holds the refused attempt's retry, the
// fold, and the response to the folded request, which verifies.
func TestAnOverflowIsRecordedAsAFoldThenTheAttempt(t *testing.T) {
	rec, s, err := Start(context.Background(), agentsession.NewMemoryStore(), agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	m := &overflowing{limit: 2}
	tr := compact.NewLocal(&echo.Adapter{}, compact.WithBudget(100), compact.WithKeepLast(1), compact.WithMinFold(0), compact.WithEstimator(countItems), compact.WithOnFold(rec.Fold))
	a := agentturn.New(agentturn.Config{Model: m, ModelName: "m", Transform: tr.Transform})
	defer rec.Attach(a)()
	for _, text := range []string{"one", "two"} {
		if end, err := a.Prompt(context.Background(), openresponses.UserText(text)); err != nil || end.Reason != agentturn.ReasonDone {
			t.Fatalf("%s: end = %+v, err = %v", text, end, err)
		}
	}
	if want := []int{1, 3, 2}; !slices.Equal(m.sent, want) {
		t.Errorf("inputs sent = %v, want %v", m.sent, want)
	}
	if got, want := entryTypes(s), "run config item:user item:assistant* response run run item:user compaction custom item:assistant* response run"; got != want {
		t.Errorf("entries = %q\nwant      %q", got, want)
	}
	if n := verifyAll(t, s); n != 2 {
		t.Errorf("responses = %d, want 2", n)
	}
}
