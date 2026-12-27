package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentsession/jsonl"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/compact"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// scribe reasons, calls slow when told "work" and otherwise answers, as an
// adapter that runs Present, a fold's under an issuer of its own; it keeps the request of each fold as the fold
// made it.
type scribe struct {
	folds []openresponses.Request
	// mute says nothing of what it sent in place of an item.
	mute bool
}

func (m *scribe) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	fold, issuer := compact.IsFold(ctx), "scribe"
	if fold {
		m.folds = append(m.folds, req)
		issuer = "summariser"
	}
	sent, made, err := openresponses.Present(req, issuer)
	if err != nil {
		return err
	}
	for _, item := range sent.Input {
		if agentIsEvent(item) {
			return errors.New("the provider was sent an event item")
		}
	}
	resp := openresponses.NewResponse(req)
	if !m.mute {
		openresponses.SetResponsePresentations(resp, made)
	}
	em := openresponses.NewEmitter(sink, resp)
	if !fold {
		r, err := em.Reasoning()
		if err != nil {
			return err
		}
		r.EncryptedContent("thoughts")
		if err := r.Close(); err != nil {
			return err
		}
	}
	if last, ok := sent.Input[len(sent.Input)-1].(*openresponses.Message); ok && last.Text() == "work" {
		call, err := em.FunctionCall("", "slow")
		if err != nil {
			return err
		}
		if err := call.Arguments(`{}`); err != nil {
			return err
		}
		if err := call.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text(fmt.Sprintf("answer to %d items", len(sent.Input))); err != nil {
		return err
	}
	return em.Complete()
}

func (m *scribe) Compact(ctx context.Context, req openresponses.CompactRequest) (*openresponses.CompactResponse, error) {
	m.folds = append(m.folds, openresponses.Request{Model: req.Model, Input: req.Input, Instructions: req.Instructions, Extra: req.Extra})
	return (&echo.Adapter{}).Compact(ctx, req)
}

// noImages is a hook for a model that takes none: it sends placeholder for
// every image.
func noImages(req *openresponses.Request) {
	for i, item := range req.Input {
		all := map[int]bool{}
		for _, p := range imageParts(item) {
			all[p] = true
		}
		if len(all) > 0 {
			req.Input[i] = withPlaceholders(item, all, "[image not shown]")
		}
	}
}

// TestACompactionsRequestVerifies: the request that wrote a compaction's
// summary is rebuilt from the session read back from its file, and is the
// one the model was given; what it was not given as the path holds it is
// said, and a request the path cannot rebuild carries no hash.
func TestACompactionsRequestVerifies(t *testing.T) {
	shot := func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Result{Output: openresponses.FunctionCallOutputData{Parts: openresponses.Contents{
			&openresponses.InputText{Text: "a screen"}, &openresponses.InputImage{ImageURL: pngURL(screenshots[1])}}}}, nil
	}
	withImage := &openresponses.Message{Role: openresponses.RoleUser, Content: openresponses.Contents{
		&openresponses.InputText{Text: "look"}, &openresponses.InputImage{ImageURL: pngURL(screenshots[0])}}}
	text := func(s string) openresponses.Item { return openresponses.UserText(s) }
	pinUsers := compact.WithPin(func(item openresponses.Item) bool {
		m, ok := item.(*openresponses.Message)
		return ok && m.Role == openresponses.RoleUser
	})
	quarantine := func(t *testing.T, a *agentturn.Agent) {
		for _, item := range a.State().Transcript {
			if out, ok := item.(*openresponses.FunctionCallOutput); ok {
				if err := a.Quarantine(out); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	replaced := func(reason string, n int) func(*testing.T, *agentsession.Session, *agentsession.CompactionEntry, agentsession.Context) {
		return func(t *testing.T, _ *agentsession.Session, _ *agentsession.CompactionEntry, cx agentsession.Context) {
			if len(cx.ReplacedItems) != n || n > 0 && cx.ReplacedItems[0].Reason != reason {
				t.Errorf("replaced = %+v, want %d for %s", cx.ReplacedItems, n, reason)
			}
		}
	}
	for _, tc := range []struct {
		name string
		// server folds through the compaction endpoint, and mute has no
		// presentation in force.
		server  bool
		mute    bool
		media   string
		tool    agenttool.Tool
		opts    []compact.Option
		prompts []openresponses.Item
		// foldAt are the prompts a fold is asked for before, and before
		// runs ahead of each prompt.
		foldAt []int
		// resumeAt is the prompt before which another process takes over.
		resumeAt int
		before   func(*testing.T, int, *agentturn.Agent)
		// want is what Verify says of each compaction, in order, and check
		// looks at the last.
		want  []error
		check func(*testing.T, *agentsession.Session, *agentsession.CompactionEntry, agentsession.Context)
	}{
		{name: "the reasoning is left out", foldAt: []int{2}, want: []error{nil},
			check: func(t *testing.T, _ *agentsession.Session, c *agentsession.CompactionEntry, cx agentsession.Context) {
				if len(cx.OmittedItems) != 3 || cx.OmittedItems[0].Entry.Item.ItemType() != openresponses.ItemTypeReasoning {
					t.Errorf("omitted = %+v, want the three reasoning items", cx.OmittedItems)
				}
				if len(c.Request.Items) != 1 || c.Request.Config.Extra["max_output_tokens"] == nil {
					t.Errorf("request = %+v, want the prompt and the output cap", c.Request)
				}
			}},
		{name: "a quarantined output", foldAt: []int{2}, want: []error{nil},
			before: func(t *testing.T, i int, a *agentturn.Agent) {
				if i == 2 {
					quarantine(t, a)
				}
			},
			check: replaced(agentsession.OmitOutputsReason, 1)},
		{name: "images a hook replaced", tool: agenttool.NewFunc("slow", "", nil, shot), foldAt: []int{3}, want: []error{nil},
			prompts: []openresponses.Item{withImage, text("work"), text("two"), text("three")},
			opts:    []compact.Option{compact.WithRequest(noImages)},
			check:   replaced(agentsession.OmitImagesReason, 2)},
		{name: "images sent, in a sidecar session", media: agentsession.MediaSidecar, tool: agenttool.NewFunc("slow", "", nil, shot), foldAt: []int{3}, want: []error{nil},
			prompts: []openresponses.Item{withImage, text("work"), text("two"), text("three")},
			check:   replaced("", 0)},
		{name: "an item a hook rewrote", foldAt: []int{2}, want: []error{agentsession.ErrNoHash},
			opts: []compact.Option{compact.WithRequest(func(req *openresponses.Request) { req.Input[0] = text("another task") })},
			check: func(t *testing.T, _ *agentsession.Session, c *agentsession.CompactionEntry, cx agentsession.Context) {
				if len(cx.OmittedItems) != 4 || len(c.Request.Items) != 1 {
					t.Errorf("omitted = %+v, want the item rewritten beside the reasoning; items %v", cx.OmittedItems, c.Request.Items)
				}
			}},
		{name: "an item a hook put first", foldAt: []int{2}, want: []error{agentsession.ErrNoHash},
			opts: []compact.Option{compact.WithRequest(func(req *openresponses.Request) {
				req.Input = append(openresponses.Items{text("first")}, req.Input...)
			})}},
		{name: "a fold over a fold and its pins", foldAt: []int{2, 4}, want: []error{nil, nil},
			prompts: []openresponses.Item{text("work"), text("one"), text("two"), text("three"), text("four")},
			opts:    []compact.Option{pinUsers},
			check: func(t *testing.T, _ *agentsession.Session, c *agentsession.CompactionEntry, cx agentsession.Context) {
				if first, ok := cx.ItemEntries[1].(*agentsession.CompactionEntry); !ok || first.ID == c.ID || len(first.Pinned) == 0 {
					t.Errorf("the second item is of %T, want a pin of the first compaction", cx.ItemEntries[1])
				}
			}},
		{name: "a fold over a fold, resumed", foldAt: []int{2, 4}, resumeAt: 3, want: []error{nil, nil},
			prompts: []openresponses.Item{text("work"), text("one"), text("two"), text("three"), text("four")},
			opts:    []compact.Option{pinUsers}},
		// Omit reaches item entries alone: a pin is the compaction's own.
		{name: "an image of a pin replaced", foldAt: []int{2, 4}, want: []error{nil, agentsession.ErrNoHash},
			prompts: []openresponses.Item{withImage, text("one"), text("two"), text("three"), text("four")},
			opts:    []compact.Option{pinUsers, compact.WithRequest(noImages)}},
		// The transform folds the transcript itself again, and the path has
		// the first compaction in its place.
		{name: "a quarantine that reached the fold before", foldAt: []int{2, 4}, want: []error{nil, agentsession.ErrNoHash},
			prompts: []openresponses.Item{text("work"), text("one"), text("two"), text("three"), text("four")},
			before: func(t *testing.T, i int, a *agentturn.Agent) {
				if i == 4 {
					quarantine(t, a)
				}
			}},
		{name: "an event", tool: emitting(t, `{"path":"a.go"}`), foldAt: []int{2}, want: []error{nil},
			check: func(t *testing.T, s *agentsession.Session, c *agentsession.CompactionEntry, cx agentsession.Context) {
				// What the summariser was sent in the event's place is on
				// the path before the compaction.
				ps := presentationsOf(s)
				if p := ps[len(ps)-1]; p.By != "summariser" || p.Of[0] != eventEntry(t, s).ID || c.Parent != p.ID {
					t.Errorf("the last presentation = %+v, want the summariser's of the event, under the compaction", p)
				}
				for _, item := range cx.Items {
					if agentIsEvent(item) {
						return
					}
				}
				t.Error("the context holds no event item")
			}},
		{name: "a server's compaction", server: true, tool: emitting(t, `{"path":"a.go"}`), foldAt: []int{2}, want: []error{nil},
			opts: []compact.Option{compact.WithModel("compactor")},
			check: func(t *testing.T, _ *agentsession.Session, c *agentsession.CompactionEntry, cx agentsession.Context) {
				if len(c.Request.Items) != 0 || c.Request.Config.Model != "compactor" || len(cx.OmittedItems) != 0 {
					t.Errorf("request = %+v", c.Request)
				}
			}},
		{name: "a server's compaction of an event nothing says the form of", server: true, mute: true, tool: emitting(t, `{"path":"a.go"}`), foldAt: []int{2}, want: []error{agentsession.ErrNoHash},
			check: func(t *testing.T, s *agentsession.Session, c *agentsession.CompactionEntry, cx agentsession.Context) {
				if ps := presentationsOf(s); len(ps) != 0 {
					t.Errorf("presentations = %+v, want none: what was offered is not known to be sent", ps)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			dir := t.TempDir()
			store, err := jsonl.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			rec, s, err := Start(ctx, store, agentsession.Header{Media: tc.media})
			if err != nil {
				t.Fatal(err)
			}
			model := &scribe{mute: tc.mute}
			if tc.tool == nil {
				tc.tool = agenttool.NewFunc("slow", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
					return agenttool.Text("worked"), nil
				})
			}
			var tr *compact.Transform
			start := func(opts ...agentturn.Option) *agentturn.Agent {
				folds := append([]compact.Option{compact.WithBudget(0), compact.WithKeepLast(1), compact.WithMinFold(0), compact.WithEstimator(countItems), compact.WithOnFold(rec.Fold)}, tc.opts...)
				if tr = compact.NewLocal(model, folds...); tc.server {
					tr = compact.New(model, folds...)
				}
				a := agentturn.New(agentturn.Config{Model: model, ModelName: "m", Transform: tr.Transform, Tools: []agenttool.Tool{tc.tool},
					Events: true, ToolRecorder: rec.RecordFunc(), PresentRequest: rec.PresentRequest}, opts...)
				rec.Attach(a)
				return a
			}
			reopen := func() {
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
				if store, err = jsonl.Open(dir); err != nil {
					t.Fatal(err)
				}
			}
			a := start()
			if tc.prompts == nil {
				tc.prompts = []openresponses.Item{text("work"), text("two"), text("three")}
			}
			for i, prompt := range tc.prompts {
				if i > 0 && i == tc.resumeAt {
					reopen()
					if rec, s, err = Resume(ctx, store, s.ID()); err != nil {
						t.Fatal(err)
					}
					opts, err := AgentOptions(s)
					if err != nil {
						t.Fatal(err)
					}
					a = start(opts...)
				}
				if tc.before != nil {
					tc.before(t, i, a)
				}
				for _, at := range tc.foldAt {
					if at == i {
						tr.FoldNext("")
					}
				}
				if end, err := a.Prompt(ctx, prompt); err != nil || end.Reason != agentturn.ReasonDone {
					t.Fatalf("prompt %d: %v, %+v", i, err, end)
				}
			}
			// All that follows is of the file.
			reopen()
			defer store.Close()
			if s, err = store.Open(ctx, s.ID()); err != nil {
				t.Fatal(err)
			}
			verifyAll(t, s)
			var last *agentsession.CompactionEntry
			n := 0
			for _, e := range s.Path(s.Leaf()) {
				c, ok := e.(*agentsession.CompactionEntry)
				if !ok {
					continue
				}
				if n >= len(tc.want) {
					t.Fatalf("more than %d compactions", len(tc.want))
				}
				last = c
				if c.Request == nil {
					t.Fatalf("compaction %d records no request", n)
				}
				if err := s.Verify(c.ID); !errors.Is(err, tc.want[n]) {
					t.Errorf("compaction %d: verify = %v, want %v", n, err, tc.want[n])
				}
				// The hash is of what the model was given, not of what the
				// recorder made of it.
				given, err := RequestHash(Canonical(model.folds[n]))
				if err != nil {
					t.Fatal(err)
				}
				if tc.want[n] == nil && tc.media == "" && c.Request.RequestHash != given {
					t.Errorf("compaction %d: hash %s, the model was given %s", n, c.Request.RequestHash, given)
				}
				var call FoldCall
				if err := json.Unmarshal(c.Unknown[FoldMember], &call); err != nil {
					t.Fatal(err)
				}
				if wantCall := map[bool]string{false: given}[tc.server]; call.RequestHash != wantCall {
					t.Errorf("compaction %d: the fold member's hash = %q, want %q", n, call.RequestHash, wantCall)
				}
				n++
			}
			if n != len(tc.want) {
				t.Fatalf("compactions = %d, want %d", n, len(tc.want))
			}
			cx, err := s.RequestContext(last.ID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.check != nil {
				tc.check(t, s, last, cx)
			}
		})
	}
}
