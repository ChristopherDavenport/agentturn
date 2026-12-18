package session

import (
	"context"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// errTool is a tool whose result is an error result, no Go error.
func errTool(name string) agenttool.Tool {
	return agenttool.New(name, "", func(context.Context, echoArgs) (agenttool.Result, error) {
		r := agenttool.Text("no such file")
		r.IsError = true
		return r, nil
	})
}

// TestAResultSettledFirstInABatchIsTheItemSent: two calls run in one
// batch and the error result settles first, so the recorder writes its
// result entry before the batch appends the outputs; that item is the
// one sent, and every request verifies.
func TestAResultSettledFirstInABatchIsTheItemSent(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	slow := agenttool.New("slow", "", func(context.Context, echoArgs) (string, error) {
		time.Sleep(150 * time.Millisecond)
		return "late", nil
	})
	a := agentturn.New(agentturn.Config{Model: allCalls{}, ModelName: "m", Tools: []agenttool.Tool{errTool("bad"), slow}})
	defer rec.Attach(a)()
	if end, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	var results []*agentsession.ResultEntry
	var outputs []*agentsession.ItemEntry
	for _, e := range s.Path(s.Leaf()) {
		switch e := e.(type) {
		case *agentsession.ResultEntry:
			results = append(results, e)
		case *agentsession.ItemEntry:
			if _, ok := e.Item.(*openresponses.FunctionCallOutput); ok {
				outputs = append(outputs, e)
			}
		}
	}
	if len(results) != 1 {
		t.Fatalf("result entries = %d, want the one the first to settle wrote", len(results))
	}
	r := results[0]
	if !agentsession.IsErrorOf(r.Item) || !r.Failed {
		t.Errorf("result entry %+v: want its item marked is_error and failed", r)
	}
	found := false
	for _, o := range outputs {
		if o.Item.(*openresponses.FunctionCallOutput).CallID == r.CallID {
			found = true
			if !equalJSON(r.Item, o.Item) {
				t.Errorf("result item %v differs from the output sent %v", r.Item, o.Item)
			}
		}
	}
	if !found {
		t.Fatalf("no output for %s", r.CallID)
	}
	if n := verifyAll(t, s); n < 2 {
		t.Errorf("verified %d responses", n)
	}
	if err := s.VerifyRecords(s.Leaf()); err != nil {
		t.Errorf("verify records: %v", err)
	}
}

// TestAHandBuiltOutputWithNoMarksIsNotFailed: an output the caller wrote
// for a cut call, carrying neither an answer's marks nor is_error, says
// nothing of a failure.
func TestAHandBuiltOutputWithNoMarksIsNotFailed(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	cut := true
	bash := agenttool.New("bash", "", func(ctx context.Context, _ echoArgs) (string, error) {
		if !cut {
			return "ok", nil
		}
		cut = false
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	})
	a := agentturn.New(agentturn.Config{Model: allCalls{}, ModelName: "m", MaxTurns: 1, Tools: []agenttool.Tool{bash}})
	defer rec.Attach(a)()
	go func() {
		<-started
		a.Abort()
	}()
	end, err := a.Prompt(ctx, openresponses.UserText("go"))
	if err != nil || end.Reason != agentturn.ReasonAborted || len(end.Pending) != 1 {
		t.Fatalf("prompt: err=%v end=%+v", err, end)
	}
	out := openresponses.NewFunctionCallOutput(end.Pending[0].Call.CallID, "the host's own words")
	if _, err := a.Prompt(ctx, out, openresponses.UserText("what now?")); err != nil {
		t.Fatal(err)
	}
	c := callsOf(t, s)["bash"]
	if c == nil || c.Output == nil {
		t.Fatalf("no output in %q", entryTypes(s))
	}
	if c.Failed() {
		t.Errorf("a hand-built unmarked output is failed")
	}
	if err := s.VerifyRecords(s.Leaf()); err != nil {
		t.Errorf("verify: %v", err)
	}
}

// TestAResumedAnswerOfAReturnedErrorResultIsMarked: a batch's error
// result returned and the run was cut before the batch appended the
// outputs (a result entry on the path, no output); the answer a resume
// sends for it is marked as the run's output was, and a refusal owed is
// marked as the live refusal is.
func TestAResumedAnswerOfAReturnedErrorResultIsMarked(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	s, err := store.Create(ctx, agentsession.Header{Records: agentsession.AllRecords})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append(ctx, s.ID(), &agentsession.ItemEntry{Item: openresponses.UserText("go")}); err != nil {
		t.Fatal(err)
	}
	calls := map[string]string{}
	for _, id := range []string{"call_bad", "call_ok", "call_refused"} {
		call := &openresponses.FunctionCall{CallID: id, Name: "bad", Arguments: `{"text":"t"}`}
		target, err := store.Append(ctx, s.ID(), &agentsession.ItemEntry{Item: call, ResponseID: "resp_1"})
		if err != nil {
			t.Fatal(err)
		}
		calls[id] = target
	}
	if _, err := store.Append(ctx, s.ID(), &agentsession.ResponseEntry{ResponseID: "resp_1", Status: openresponses.ResponseStatusCompleted}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"call_bad", "call_ok"} {
		if _, err := store.Append(ctx, s.ID(), agentsession.NewDispatch(id, calls[id])); err != nil {
			t.Fatal(err)
		}
	}
	bad := openresponses.NewFunctionCallOutput("call_bad", "Error: no such file")
	agentsession.MarkError(bad)
	r := agentsession.NewResult("call_bad", calls["call_bad"], bad)
	r.Failed = true
	fine := agentsession.NewResult("call_ok", calls["call_ok"], openresponses.NewFunctionCallOutput("call_ok", "fine"))
	denied := agentsession.NewDecision("call_refused", calls["call_refused"], agentsession.VerdictReject, agentsession.ByPolicy).WithReason("denied by rm")
	for _, e := range []agentsession.Entry{r, fine, denied} {
		if _, err := store.Append(ctx, s.ID(), e); err != nil {
			t.Fatal(err)
		}
	}
	s, err = store.Open(ctx, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	answers, err := ReplayAnswers(ctx, s, []agenttool.Tool{errTool("bad")})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"call_bad": true, "call_ok": false, "call_refused": true}
	got := 0
	for _, ans := range answers {
		w, ok := want[ans.CallID]
		if !ok || ans.Output == nil {
			t.Errorf("unexpected answer %+v", ans)
			continue
		}
		got++
		if m := openresponses.ItemIsError(ans.Output); m != w {
			t.Errorf("answer for %s: is_error = %v, want %v", ans.CallID, m, w)
		}
	}
	if got != len(want) {
		t.Errorf("%d answers carried an output, want %d", got, len(want))
	}
}

// TestACopyOfAnErrorOutputIsFailedAsItsOriginIs: a child opened with its
// parent's conversation copies an earlier error output, which names its
// origin entry (the "origin entry at hand" case): the copy is failed as
// the origin is, and the placeholder made for the call in flight (no
// entry) is not.
func TestACopyOfAnErrorOutputIsFailedAsItsOriginIs(t *testing.T) {
	type taskArgs struct {
		Input string `json:"input"`
	}
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	helper := agent.New(agentturn.Config{Name: "helper", Description: "helps", Model: &echo.Adapter{}, ModelName: "child"},
		agent.WithCallConfig(func(_ context.Context, a taskArgs, parent agentturn.Transcript, cfg agentturn.Config) (agentturn.Config, openresponses.Items, error) {
			return cfg, append(append(openresponses.Items(nil), parent...), openresponses.UserText(a.Input)), nil
		}),
		agent.WithObserver(rec.Observe), agent.WithRunContext(rec.ChildContext))
	model := scriptedCalls{{"bad", `{"text":"t"}`}, {"rm", `{"text":"t"}`}, {"helper", `{"input":"summarise"}`}}
	rm := agenttool.New("rm", "", func(context.Context, echoArgs) (string, error) { return "gone", nil })
	block := func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
		if info.Call.Name == "rm" {
			return &agentturn.ToolDecision{Action: agentturn.Block, Reason: "not here"}, nil
		}
		return nil, nil
	}
	a := agentturn.New(agentturn.Config{Model: model, ModelName: "parent", Tools: []agenttool.Tool{errTool("bad"), rm, helper}, BeforeToolCall: block})
	defer rec.Attach(a)()
	if end, err := a.Prompt(ctx, openresponses.UserText("delegate")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: err=%v end=%+v", err, end)
	}
	parentFailed := map[string]bool{}
	for _, e := range s.Path(s.Leaf()) {
		if ie, ok := e.(*agentsession.ItemEntry); ok {
			if o, ok := ie.Item.(*openresponses.FunctionCallOutput); ok {
				parentFailed[ie.ID] = ie.Failed
				_ = o
			}
		}
	}
	l := links(s)
	if len(l) != 1 {
		t.Fatalf("links = %+v", l)
	}
	child, err := store.Open(ctx, l[0].Session)
	if err != nil {
		t.Fatal(err)
	}
	named, bare, failedCopies := 0, 0, 0
	for _, e := range child.Path(child.Leaf()) {
		ie, ok := e.(*agentsession.ItemEntry)
		if !ok || ie.CopiedFrom == nil {
			continue
		}
		if _, ok := ie.Item.(*openresponses.FunctionCallOutput); !ok {
			continue
		}
		if ie.CopiedFrom.Entry == "" {
			bare++
			if ie.Failed {
				t.Errorf("the placeholder output is failed in the copy")
			}
			continue
		}
		named++
		origin, ok := parentFailed[ie.CopiedFrom.Entry]
		if !ok || ie.Failed != origin {
			t.Errorf("copy of %s failed = %v, origin failed = %v", ie.CopiedFrom.Entry, ie.Failed, origin)
		}
		if origin {
			failedCopies++
		}
	}
	// The error result's output is failed in both; the blocked call's
	// refusal in neither.
	if named != 2 || bare != 1 || failedCopies != 1 {
		t.Errorf("copied outputs: %d naming an entry (%d failed), %d placeholders; want 2, 1 and 1", named, failedCopies, bare)
	}
	verifyAll(t, child)
}
