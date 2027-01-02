package session

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// asked keeps what the model was sent.
type asked struct {
	cutModel
	got *[]openresponses.Items
}

func (m asked) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	*m.got = append(*m.got, req.Input)
	return m.cutModel.CreateStream(ctx, req, sink)
}

// sentAs lists items as their calls, outputs and messages, the note of a
// cut response as "note".
func sentAs(items openresponses.Items) []string {
	var out []string
	for _, item := range items {
		switch v := item.(type) {
		case *openresponses.Message:
			if v.Text() == cutCallsNote {
				out = append(out, "note")
				continue
			}
			out = append(out, string(v.Role))
		case *openresponses.FunctionCall:
			out = append(out, "call "+v.CallID)
		case *openresponses.FunctionCallOutput:
			out = append(out, "output "+v.CallID)
		default:
			out = append(out, item.ItemType())
		}
	}
	return out
}

// atCall dies at the item of the call callID.
func atCall(callID string) func(string, agentsession.Entry) bool {
	return func(_ string, e agentsession.Entry) bool {
		c, ok := itemAt(e).(*openresponses.FunctionCall)
		return ok && c.CallID == callID
	}
}

// atNote dies at the note's own item, after the outputs it follows.
func atNote(_ string, e agentsession.Entry) bool {
	m, ok := itemAt(e).(*openresponses.Message)
	return ok && m.Text() == cutCallsNote
}

// promptCut prompts an agent whose model's first response is first, cut by
// an error when broke, over a record that dies at die. No call of it runs.
func promptCut(t *testing.T, first []string, broke bool, die func(string, agentsession.Entry) bool) (*deadStore, string) {
	t.Helper()
	ctx := context.Background()
	store := &deadStore{Store: agentsession.NewMemoryStore(), die: die}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: cutModel{turns: [][]string{first}, fail: broke}, ModelName: "m", Tools: []agenttool.Tool{upper}})
	defer rec.Attach(a)()
	_, _ = a.Prompt(ctx, openresponses.UserText("go"))
	return store, s.ID()
}

// answerCut resumes the session in a process that dies at die, answers what
// it holds pending and returns what the model was sent first, nil when the
// process died before it was asked.
func answerCut(t *testing.T, store *deadStore, id string, die func(string, agentsession.Entry) bool) []string {
	t.Helper()
	ctx := context.Background()
	store.revive(die)
	rec, s, err := Resume(ctx, store, id)
	if err != nil {
		return nil
	}
	var got []openresponses.Items
	cfg := agentturn.Config{Model: asked{cutModel{}, &got}, ModelName: "m", Tools: []agenttool.Tool{upper}}
	opts, err := AgentOptions(s)
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(cfg, opts...)
	defer rec.Attach(a)()
	answers, err := ReplayAnswers(ctx, s, cfg.Tools)
	if err != nil {
		t.Fatal(err)
	}
	if len(answers) > 0 {
		_, err = a.Resume(ctx, answers...)
	} else {
		_, err = a.Prompt(ctx, openresponses.UserText("again"))
	}
	if store.dead {
		return nil
	}
	if err != nil || len(got) == 0 {
		t.Fatalf("the resumed run: %d requests, %v", len(got), err)
	}
	return sentAs(got[0])
}

func noteEntries(t *testing.T, store *deadStore, id string) int {
	t.Helper()
	s, err := store.Open(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range s.Path(s.Leaf()) {
		if it, ok := e.(*agentsession.ItemEntry); ok {
			if m, ok := it.Item.(*openresponses.Message); ok && m.Text() == cutCallsNote {
				n++
			}
		}
	}
	return n
}

// TestACutResponseIsNotTakenForAllOfIt: the model is told, once and after
// the last output, that the calls of a cut response may not be all it
// asked for, whether the stream broke or the process died, however often
// the process dies after.
func TestACutResponseIsNotTakenForAllOfIt(t *testing.T) {
	told := func(calls ...string) []string {
		out := []string{"user"}
		for _, c := range calls {
			out = append(out, "call "+c)
		}
		for _, c := range calls {
			out = append(out, "output "+c)
		}
		return append(out, "note")
	}
	for _, tc := range []struct {
		name  string
		first []string
		broke bool
		die   func(string, agentsession.Entry) bool
		// then are processes that die in turn before one answers.
		then []func(string, agentsession.Entry) bool
		want []string
	}{
		{name: "killed between two calls", first: []string{"c1", "c2"}, die: atCall("c2"), want: told("c1")},
		{name: "killed before the third of three", first: []string{"c1", "c2", "c3"}, die: atCall("c3"), want: told("c1", "c2")},
		// The record cannot tell this response was whole.
		{name: "killed after both calls, before the response entry", first: []string{"c1", "c2"}, die: atResponse(1), want: told("c1", "c2")},
		{name: "the stream broke after one call", first: []string{"c1"}, broke: true, want: told("c1")},
		{name: "the stream broke after two", first: []string{"c1", "c2"}, broke: true, want: told("c1", "c2")},
		{name: "the stream broke and the process died before the run's end", first: []string{"c1"}, broke: true, die: atRunEnd, want: told("c1")},
		{
			name: "dead again before the response entry, then before the run's end", first: []string{"c1", "c2"}, die: atCall("c2"),
			then: []func(string, agentsession.Entry) bool{atResponse(1), atRunEnd},
			want: told("c1"),
		},
		{
			name: "dead between the output and the note", first: []string{"c1", "c2"}, die: atCall("c2"),
			then: []func(string, agentsession.Entry) bool{atNote},
			want: []string{"user", "call c1", "output c1", "note", "user"},
		},
		{
			name: "killed after a message, before any call", first: []string{"answer"}, die: atResponse(1),
			want: []string{"user", "assistant", "user"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, id := promptCut(t, tc.first, tc.broke, tc.die)
			for _, die := range tc.then {
				if got := answerCut(t, store, id, die); got != nil {
					t.Fatalf("a process meant to die reached the model: %q", got)
				}
			}
			got := answerCut(t, store, id, nil)
			if !slices.Equal(got, tc.want) {
				t.Errorf("the model is sent %q, want %q", got, tc.want)
			}
			if want, n := strings.Count(strings.Join(tc.want, " "), "note"), noteEntries(t, store, id); n != want {
				t.Errorf("the record holds the note %d times, want %d", n, want)
			}
		})
	}
}

// TestAnAbortedResponseIsNotSaidToBeCut: the person's abort ends a
// response at their word, and the model is not asked to call again.
func TestAnAbortedResponseIsNotSaidToBeCut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &deadStore{Store: agentsession.NewMemoryStore()}
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: cutModel{turns: [][]string{{"c1", "c2"}}}, ModelName: "m", Tools: []agenttool.Tool{upper}})
	unsubscribe := a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if e, ok := ev.(*agentturn.ItemEnd); ok {
			if c, call := e.Item.(*openresponses.FunctionCall); call && c.CallID == "c2" {
				cancel()
			}
		}
		return nil
	})
	detach := rec.Attach(a)
	end, _ := a.Prompt(ctx, openresponses.UserText("go"))
	unsubscribe()
	detach()
	if end == nil || end.Reason != agentturn.ReasonAborted {
		t.Fatalf("end = %+v, want aborted", end)
	}
	if got := answerCut(t, store, s.ID(), nil); slices.Contains(got, "note") || len(got) == 0 {
		t.Errorf("the model is sent %q, want no note", got)
	}
}

// TestACutChildIsToldOfTheCut: a child run again by its parent's call
// reads the note as any session does.
func TestACutChildIsToldOfTheCut(t *testing.T) {
	ctx := context.Background()
	store := &deadStore{Store: agentsession.NewMemoryStore()}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	root := s.ID()
	store.die = func(id string, e agentsession.Entry) bool { return id != root && atCall("c2")(id, e) }
	var got []openresponses.Items
	child := func(rec *Recorder, m cutModel) agenttool.Tool {
		cfg := agentturn.Config{Name: "child", Description: "calls", Model: asked{m, &got}, ModelName: "m", Tools: []agenttool.Tool{upper}}
		return agent.New(cfg, agent.WithObserver(rec.Observe), agent.WithRunContext(rec.ChildContext), agent.WithRecord(rec.ChildRecord))
	}
	cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Tools: []agenttool.Tool{child(rec, cutModel{turns: [][]string{{"c1", "c2"}}})}}
	a := agentturn.New(cfg)
	detach := rec.Attach(a)
	_, _ = a.Prompt(ctx, openresponses.UserText("go"))
	detach()

	store.revive(nil)
	got = nil
	rec, s, err = Resume(ctx, store, root)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Tools = []agenttool.Tool{child(rec, cutModel{})}
	answers, err := ReplayAnswers(ctx, s, cfg.Tools)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := AgentOptions(s)
	if err != nil {
		t.Fatal(err)
	}
	b := agentturn.New(cfg, opts...)
	defer rec.Attach(b)()
	if _, err := b.Resume(ctx, answers...); err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 {
		t.Fatal("the child was not run again")
	}
	if want := []string{"user", "call c1", "output c1", "note"}; !slices.Equal(sentAs(got[0]), want) {
		t.Errorf("the child is sent %q, want %q", sentAs(got[0]), want)
	}
}
