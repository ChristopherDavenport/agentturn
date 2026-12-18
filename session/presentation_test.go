package session

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// presenter is a model behind an adapter that takes one output per
// call: it runs openresponses.Present under its issuer on each request,
// reports what it sent in a late output's place, and keeps what it was
// handed and what it sent. On "go" it calls slow; on the interim output
// it says "working"; on the late output it says what it read.
type presenter struct {
	issuer string
	// extra is reported beside what Present made.
	extra []openresponses.Presentation

	mu     sync.Mutex
	handed [][]openresponses.Presentation
	sent   []openresponses.Items
}

func (m *presenter) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	handed, err := openresponses.RequestPresentations(req)
	if err != nil {
		return err
	}
	sentReq, made, err := openresponses.Present(req, m.issuer)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.handed = append(m.handed, handed)
	m.sent = append(m.sent, slices.Clone(sentReq.Input))
	m.mu.Unlock()
	resp := openresponses.NewResponse(req)
	openresponses.SetResponsePresentations(resp, append(made, m.extra...))
	em := openresponses.NewEmitter(sink, resp)
	say := func(text string) error {
		w, err := em.Message(openresponses.PhaseFinalAnswer)
		if err != nil {
			return err
		}
		if err := w.Text(text); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
	last := sentReq.Input[len(sentReq.Input)-1]
	switch it := last.(type) {
	case *openresponses.Message:
		if it.Text() == "go" {
			w, err := em.FunctionCall("", "slow")
			if err != nil {
				return err
			}
			if err := w.Arguments(`{}`); err != nil {
				return err
			}
			if err := w.Close(); err != nil {
				return err
			}
			return em.Complete()
		}
		if strings.Contains(it.Text(), "the answer is 42") {
			return say("read the late result")
		}
		return say("seen: " + it.Text())
	case *openresponses.FunctionCallOutput:
		return say("working")
	}
	return say("?")
}

func (m *presenter) requests() (handed [][]openresponses.Presentation, sent []openresponses.Items) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.handed), slices.Clone(m.sent)
}

// slowTask answers "started" at once, as a task, and its work answers
// "the answer is 42" once release is closed.
func slowTask(release <-chan struct{}) agenttool.Tool {
	return agenttool.NewFunc("slow", "slow work", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}}, func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-release:
				return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "the answer is 42"}}, nil
			case <-ctx.Done():
				return agenttool.Result{}, ctx.Err()
			}
		})
	})
}

// presentedRig runs "go" and lets the task end, so the late output was
// delivered and answered under the adapter of model.
type presentedRig struct {
	store   agentsession.Store
	rec     *Recorder
	s       *agentsession.Session
	a       *agentturn.Agent
	cfg     agentturn.Config
	model   *presenter
	release chan struct{}
}

func newPresentedRig(t *testing.T, model *presenter) *presentedRig {
	t.Helper()
	return newPresentedRigIn(t, agentsession.NewMemoryStore(), model)
}

// newPresentedRigIn is newPresentedRig writing to store.
func newPresentedRigIn(t *testing.T, store agentsession.Store, model *presenter) *presentedRig {
	t.Helper()
	ctx := context.Background()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	g := &presentedRig{store: store, rec: rec, s: s, model: model, release: make(chan struct{})}
	g.cfg = agentturn.Config{Model: model, ModelName: "m", Tools: []agenttool.Tool{slowTask(g.release)}, Tasks: true,
		ToolRecorder: rec.RecordFunc(), RedeliverLate: rec.Redeliver, PresentRequest: rec.PresentRequest}
	g.a = agentturn.New(g.cfg)
	rec.Attach(g.a)
	return g
}

// finish runs the prompt and the late result it starts.
func (g *presentedRig) finish(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if end, err := g.a.Prompt(ctx, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	close(g.release)
	g.wait(t)
}

func (g *presentedRig) wait(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := g.a.WaitForTasks(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := g.store.Open(context.Background(), g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	g.s = s
}

// presentationsOf lists the presentation entries of s in path order.
func presentationsOf(s *agentsession.Session) []*agentsession.PresentationEntry {
	var out []*agentsession.PresentationEntry
	for _, e := range s.Path(s.Leaf()) {
		if p, ok := e.(*agentsession.PresentationEntry); ok {
			out = append(out, p)
		}
	}
	return out
}

// lateEntry is the item entry of s holding the late output.
func lateEntry(t *testing.T, s *agentsession.Session) *agentsession.ItemEntry {
	t.Helper()
	for _, e := range s.Path(s.Leaf()) {
		if it, ok := e.(*agentsession.ItemEntry); ok {
			if _, late := agentsession.LateOf(it.Item); late {
				return it
			}
		}
	}
	t.Fatalf("no late output on the path: %s", entryTypes(s))
	return nil
}

// verifyWhole runs everything agentsession checks of a recorded session:
// the hash of every request, the records of every leaf (presentations,
// late outputs and interim ones among them), and the links.
func verifyWhole(t *testing.T, s *agentsession.Session, store agentsession.Store) {
	t.Helper()
	verifyAll(t, s)
	if err := s.VerifyLinks(func(id string) (*agentsession.Session, error) { return store.Open(context.Background(), id) }); err != nil {
		t.Errorf("verify links: %v", err)
	}
	if err := s.VerifyCopies(func(id string) (*agentsession.Session, error) { return store.Open(context.Background(), id) }); err != nil {
		t.Errorf("verify copies: %v", err)
	}
}

func lateIndex(items openresponses.Items) int {
	for i, item := range items {
		if _, late := agentsession.LateOf(item); late {
			return i
		}
	}
	return -1
}

func TestAPresentationIsRecordedBeforeTheResponseItWasMadeFor(t *testing.T) {
	g := newPresentedRig(t, &presenter{issuer: "echo"})
	g.finish(t)
	s := g.s
	late := lateEntry(t, s)
	out := late.Item.(*openresponses.FunctionCallOutput)
	if late.Source == nil || late.Source.Kind != agentturn.TriggerCallee {
		t.Errorf("the late output's source = %+v, want the callee trigger", late.Source)
	}
	if l, _ := agentsession.LateOf(out); l.Status != agentsession.LateCompleted || out.Output.Text != "the answer is 42" {
		t.Errorf("late output = %q marked %+v, want the result unframed and completed", out.Output.Text, l)
	}
	var interim bool
	for _, e := range s.Path(s.Leaf()) {
		if it, ok := e.(*agentsession.ItemEntry); ok {
			if o, ok := it.Item.(*openresponses.FunctionCallOutput); ok && o.CallID == out.CallID {
				if in, ok := agentsession.InterimOf(o); ok && in.Task != "" {
					interim = true
				}
			}
		}
	}
	if !interim {
		t.Errorf("the call's own output is not marked interim with its task")
	}
	ps := presentationsOf(s)
	if len(ps) != 1 || ps[0].By != "echo" || !slices.Equal(ps[0].Of, []string{late.ID}) || len(ps[0].Items) != 1 {
		t.Fatalf("presentations = %+v, want one by echo naming the late output's entry", ps)
	}
	if m, ok := ps[0].Items[0].(*openresponses.Message); !ok || !strings.Contains(m.Text(), "the answer is 42") {
		t.Errorf("presented %#v, want the frame holding the result", ps[0].Items[0])
	}
	// The presentation stands after the late output and before the
	// response entry that answered the request it was made for.
	path := s.Path(s.Leaf())
	at := func(id string) int {
		return slices.IndexFunc(path, func(e agentsession.Entry) bool { return e.Base().ID == id })
	}
	var resp int
	for i, e := range path {
		if _, ok := e.(*agentsession.ResponseEntry); ok && i > at(late.ID) {
			resp = i
			break
		}
	}
	if !(at(late.ID) < at(ps[0].ID) && at(ps[0].ID) < resp) {
		t.Errorf("order: late %d, presentation %d, response %d", at(late.ID), at(ps[0].ID), resp)
	}
	verifyWhole(t, s, g.store)
	// What was sent is what the adapter sent: the frame in the late
	// output's place.
	_, sent := g.model.requests()
	for _, e := range path {
		r, ok := e.(*agentsession.ResponseEntry)
		if !ok || r.RequestHash == "" {
			continue
		}
		cx, err := s.PresentedFor(r.ID)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := json.Marshal(cx.Items)
		matched := false
		for _, in := range sent {
			want, _ := json.Marshal(in)
			if string(got) == string(want) {
				matched = true
			}
		}
		if !matched {
			t.Errorf("Presented for %s = %s, which no request the adapter took was sent as", r.ID, got)
		}
	}
	last := sent[len(sent)-1]
	if lateIndex(last) >= 0 {
		t.Errorf("the adapter sent the late output itself: %v", last)
	}
}

func TestTheNextRequestCarriesThePresentationAndWritesNoNewOne(t *testing.T) {
	g := newPresentedRig(t, &presenter{issuer: "echo"})
	g.finish(t)
	if end, err := g.a.Prompt(context.Background(), openresponses.UserText("again")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	g.wait(t)
	handed, sent := g.model.requests()
	n := len(handed)
	if len(handed[n-1]) != 1 || handed[n-1][0].By != "echo" {
		t.Fatalf("handed back = %+v, want the presentation by echo", handed[n-1])
	}
	// The position is the late output's in the request the model
	// built: the sent input holds the frame there.
	at := handed[n-1][0].Of[0]
	if m, ok := sent[n-1][at].(*openresponses.Message); !ok || !strings.Contains(m.Text(), "the answer is 42") {
		t.Errorf("position %d of what was sent holds %#v, want the frame", at, sent[n-1][at])
	}
	if got := len(presentationsOf(g.s)); got != 1 {
		t.Errorf("presentation entries = %d, want the one written for the first request", got)
	}
	// The request before it, the late run's, was handed nothing.
	if len(handed[n-2]) != 0 {
		t.Errorf("the late run's request was handed %+v, want none", handed[n-2])
	}
	verifyWhole(t, g.s, g.store)
}

func TestAResumedSessionHandsBackThePresentation(t *testing.T) {
	g := newPresentedRig(t, &presenter{issuer: "echo"})
	g.finish(t)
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
	cfg.Model, cfg.ToolRecorder, cfg.RedeliverLate, cfg.PresentRequest = model2, rec2.RecordFunc(), rec2.Redeliver, rec2.PresentRequest
	a2 := agentturn.New(cfg, opts...)
	rec2.Attach(a2)
	if end, err := a2.Prompt(ctx, openresponses.UserText("after the restart")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	s, err := g.store.Open(ctx, g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	handed, sent := model2.requests()
	if len(handed) != 1 || len(handed[0]) != 1 || handed[0][0].By != "echo" {
		t.Fatalf("handed back after the resume = %+v, want the presentation by echo", handed)
	}
	at := handed[0][0].Of[0]
	if m, ok := sent[0][at].(*openresponses.Message); !ok || !strings.Contains(m.Text(), "the answer is 42") {
		t.Errorf("position %d of what was sent holds %#v, want the frame", at, sent[0][at])
	}
	if got := len(presentationsOf(s)); got != 1 {
		t.Errorf("presentation entries = %d, want 1", got)
	}
	verifyWhole(t, s, g.store)
}

func TestAnotherAdaptersPresentationReplacesTheOneInForce(t *testing.T) {
	g := newPresentedRig(t, &presenter{issuer: "echo"})
	g.finish(t)
	ctx := context.Background()
	rec2, s2, err := Resume(ctx, g.store, g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	opts, err := AgentOptions(s2)
	if err != nil {
		t.Fatal(err)
	}
	other := &presenter{issuer: "other"}
	cfg := g.cfg
	cfg.Model, cfg.ToolRecorder, cfg.RedeliverLate, cfg.PresentRequest = other, rec2.RecordFunc(), rec2.Redeliver, rec2.PresentRequest
	a2 := agentturn.New(cfg, opts...)
	rec2.Attach(a2)
	for _, text := range []string{"one", "two"} {
		if end, err := a2.Prompt(ctx, openresponses.UserText(text)); err != nil || end.Reason != agentturn.ReasonDone {
			t.Fatalf("prompt: %v, %+v", err, end)
		}
	}
	s, err := g.store.Open(ctx, g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	late := lateEntry(t, s)
	ps := presentationsOf(s)
	if len(ps) != 2 || ps[0].By != "echo" || ps[1].By != "other" || !slices.Equal(ps[1].Of, []string{late.ID}) {
		t.Fatalf("presentation entries = %+v, want echo's then other's, naming the late entry", ps)
	}
	inForce := agentsession.PresentationsInForce(s.Path(s.Leaf()))
	if len(inForce) != 1 || inForce[0].By != "other" {
		t.Errorf("in force = %+v, want only the later one", inForce)
	}
	// The request after it hands back the new one alone, and writes no
	// third.
	handed, _ := other.requests()
	last := handed[len(handed)-1]
	if len(last) != 1 || last[0].By != "other" {
		t.Errorf("handed back = %+v, want the presentation by other", last)
	}
	verifyWhole(t, s, g.store)
}

func TestAPresentationNamingNoPathItemIsSkipped(t *testing.T) {
	// The adapter reports, beside the late output's, a presentation of
	// a position past the input, which stands for no entry of the path.
	model := &presenter{issuer: "echo", extra: []openresponses.Presentation{
		{Of: []int{99}, Items: openresponses.Items{openresponses.UserText("nowhere")}, By: "echo"},
	}}
	g := newPresentedRig(t, model)
	g.finish(t)
	if got := len(presentationsOf(g.s)); got < 1 {
		t.Fatalf("no presentation recorded, want the late output's")
	}
	for _, p := range presentationsOf(g.s) {
		for _, item := range p.Items {
			if m, ok := item.(*openresponses.Message); ok && m.Text() == "nowhere" {
				t.Errorf("a presentation of no path item was written: %+v", p)
			}
		}
	}
	verifyAll(t, g.s)
}

func TestAHooksInsertionStandsForNoEntry(t *testing.T) {
	// The hook puts an item at the end of the input; the late output's
	// position is still found, and a presentation naming the hook's
	// item is skipped.
	model := &presenter{issuer: "echo"}
	g := newPresentedRig(t, model)
	g.cfg.BeforeModelCall = func(_ context.Context, req *openresponses.Request) error {
		if lateIndex(req.Input) >= 0 {
			req.Input = append(slices.Clone(req.Input), openresponses.UserText("from the hook"))
			model.extra = []openresponses.Presentation{{Of: []int{len(req.Input) - 1}, Items: openresponses.Items{openresponses.UserText("x")}, By: "echo"}}
		}
		return nil
	}
	g.a.SetConfig(g.cfg)
	g.finish(t)
	ps := presentationsOf(g.s)
	if len(ps) != 1 {
		t.Fatalf("presentation entries = %d, want only the late output's", len(ps))
	}
	late := lateEntry(t, g.s)
	if !slices.Equal(ps[0].Of, []string{late.ID}) {
		t.Errorf("presentation names %v, want the late entry %s", ps[0].Of, late.ID)
	}
}

func TestTheHashIgnoresOffersAndPresentations(t *testing.T) {
	req := openresponses.Request{Model: "m", Input: openresponses.Items{openresponses.UserText("hi")}}
	plain, err := RequestHash(Canonical(req))
	if err != nil {
		t.Fatal(err)
	}
	asIs, err := RequestHash(req)
	if err != nil {
		t.Fatal(err)
	}
	with := openresponses.WithOffers(req, []openresponses.Presentation{{Of: []int{0}, Items: openresponses.Items{openresponses.UserText("x")}}})
	with = openresponses.WithPresentations(with, []openresponses.Presentation{{Of: []int{0}, Items: openresponses.Items{openresponses.UserText("y")}, By: "echo"}})
	for name, c := range map[string]struct {
		req  openresponses.Request
		want string
	}{"canonical": {Canonical(with), plain}, "as given": {with, asIs}} {
		got, err := RequestHash(c.req)
		if err != nil {
			t.Fatal(err)
		}
		if got != c.want {
			t.Errorf("%s: hash %s, want %s without the members", name, got, c.want)
		}
	}
	if _, ok := Canonical(with).Extra[openresponses.MemberOffers]; ok || Canonical(with).Extra != nil {
		t.Errorf("Canonical keeps %v", Canonical(with).Extra)
	}
	if len(with.Extra) != 2 {
		t.Errorf("the request's own members were changed: %v", with.Extra)
	}
}

func TestAnInterimAnswerForAStartedTask(t *testing.T) {
	ans := startedTaskAnswer("c1", agenttool.Background{ID: "t1"})
	in, ok := agentsession.InterimOf(ans.Output)
	if !ok || in.Task != "t1" {
		t.Errorf("interim = %+v, %v; want task t1", in, ok)
	}
	if strings.Contains(ans.Output.Output.Text, "as a message") {
		t.Errorf("text = %q", ans.Output.Output.Text)
	}
}

func TestALateOutputQueuedBeforeAStopIsRecordedAfterIt(t *testing.T) {
	g := newPresentedRig(t, &presenter{issuer: "echo"})
	ctx := context.Background()
	if end, err := g.a.Prompt(ctx, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	var callID string
	for _, item := range g.a.State().Transcript {
		if c, ok := item.(*openresponses.FunctionCall); ok {
			callID = c.CallID
		}
	}
	tr := agentturn.CalleeTrigger(callID, "t1")
	late := agentturn.LateOutput(agentturn.LateResult{CallID: callID, Tool: "slow", State: agenttool.TaskState{ID: "t1", Status: agenttool.TaskCompleted, Result: &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "the answer is 42"}}}, Trigger: tr})
	// Queued, then the process stops before a run takes it.
	if err := g.rec.Redeliver(agentturn.ContextWithTrigger(ctx, tr), g.a, late); err != nil {
		t.Fatal(err)
	}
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
	cfg.Model, cfg.ToolRecorder, cfg.RedeliverLate, cfg.PresentRequest = model2, rec2.RecordFunc(), rec2.Redeliver, rec2.PresentRequest
	a2 := agentturn.New(cfg, opts...)
	rec2.Attach(a2)
	if n, deliver := rec2.Requeue(ctx, a2); n != 1 || !deliver {
		t.Fatalf("Requeue = %d, %v; want the late output handed back", n, deliver)
	}
	if _, err := a2.Continue(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := g.store.Open(ctx, g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	entry := lateEntry(t, s)
	if entry.Source == nil || entry.Source.Kind != agentturn.TriggerCallee || entry.Source.Ref != callID {
		t.Errorf("source = %+v, want the callee trigger naming %s", entry.Source, callID)
	}
	if got := len(presentationsOf(s)); got != 1 {
		t.Errorf("presentation entries = %d, want one for the request that carried it", got)
	}
	verifyWhole(t, s, g.store)
}

// TestAChildsRequestIsHandedTheChildsPresentation: the hook takes the
// writer of the run on the context, so a request of a child run is
// matched against the child's path and handed the child's presentation,
// not the root's, and the root's memo of hashes is left alone.
func TestAChildsRequestIsHandedTheChildsPresentation(t *testing.T) {
	root := newPresentedRig(t, &presenter{issuer: "echo"})
	root.finish(t)
	if len(root.rec.root.forced) != 1 {
		t.Fatalf("the root holds %d presentations in force", len(root.rec.root.forced))
	}
	// Another session of the same store, run by an adapter of another
	// issuer, stands for the child's: the recorder writes it as it
	// writes a child run, with a writer of its own.
	ctx := context.Background()
	childRig := newPresentedRigIn(t, root.store, &presenter{issuer: "other"})
	childRig.finish(t)
	cs, err := root.store.Open(ctx, childRig.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	cw := newWriter(root.rec, cs.ID())
	if err := cw.seed(ctx, cs, false); err != nil {
		t.Fatal(err)
	}
	if len(cw.forced) != 1 || cw.forced[0].entry.By != "other" {
		t.Fatalf("the child's writer holds %+v", cw.forced)
	}
	root.rec.runs["child-run"] = cw
	memo := root.rec.root.hashes
	cx, err := cs.Context()
	if err != nil {
		t.Fatal(err)
	}
	req := openresponses.Request{Model: "m", Input: append(slices.Clone(cx.Items), openresponses.UserText("next"))}
	root.rec.PresentRequest(agentturn.ContextWithRunID(ctx, "child-run"), &req)
	handed, err := openresponses.RequestPresentations(req)
	if err != nil {
		t.Fatal(err)
	}
	if len(handed) != 1 || handed[0].By != "other" || handed[0].Of[0] != lateIndex(req.Input) {
		t.Errorf("handed to the child = %+v, want the child's presentation at the late output (%d)", handed, lateIndex(req.Input))
	}
	if root.rec.root.hashes != memo {
		t.Errorf("the root's memo of hashes was replaced by the child's request")
	}
	if cw.hashes == nil {
		t.Errorf("the child's writer took no hash of its request")
	}
	// The same request on the root's own run is handed none of them:
	// the root's presentation names entries the request does not hold.
	plain := openresponses.Request{Model: "m", Input: append(slices.Clone(cx.Items), openresponses.UserText("next"))}
	root.rec.PresentRequest(ctx, &plain)
	if got, _ := openresponses.RequestPresentations(plain); len(got) != 0 {
		t.Errorf("the root's run was handed %+v for the child's input", got)
	}
}

// TestAnInsertedCopyDoesNotUnmapAnEarlierLateOutput: a hook puts a copy
// of a later message before the late output; the output is still found by
// its call, handed back at its place in the request, and a presentation
// another adapter makes of it is recorded for its entry.
func TestAnInsertedCopyDoesNotUnmapAnEarlierLateOutput(t *testing.T) {
	model := &presenter{issuer: "echo"}
	g := newPresentedRig(t, model)
	g.finish(t)
	g.cfg.BeforeModelCall = func(_ context.Context, req *openresponses.Request) error {
		at := lateIndex(req.Input)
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
	g.wait(t)
	handed, sent := model.requests()
	n := len(handed) - 1
	if len(handed[n]) != 1 || handed[n][0].By != "echo" {
		t.Fatalf("handed back = %+v, want echo's presentation of the late output", handed[n])
	}
	if at := handed[n][0].Of[0]; at != lateIndex(sent[n])+0 && !strings.Contains(sent[n][at].(*openresponses.Message).Text(), "the answer is 42") {
		t.Errorf("position %d of what was sent is not the late output's frame", at)
	}
	late := lateEntry(t, g.s)
	ps := presentationsOf(g.s)
	if len(ps) != 2 || ps[1].By != "other" || !slices.Equal(ps[1].Of, []string{late.ID}) {
		t.Errorf("presentation entries = %+v, want other's naming the late entry after echo's", ps)
	}
}

// logs collects what slog writes while a test runs.
func logs(t *testing.T) *strings.Builder {
	t.Helper()
	var b strings.Builder
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &b
}

// TestAPresentationOfAnUnmappedLateOutputIsOnlyDebugged: a late output
// no entry of the path stands for, as a compaction's pinned copy is, is
// logged at debug; any other position that stands for none is warned of.
func TestAPresentationOfAnUnmappedLateOutputIsOnlyDebugged(t *testing.T) {
	log := logs(t)
	model := &presenter{issuer: "echo", extra: []openresponses.Presentation{{Of: []int{99}, Items: openresponses.Items{openresponses.UserText("nowhere")}, By: "echo"}}}
	g := newPresentedRig(t, model)
	g.cfg.BeforeModelCall = func(_ context.Context, req *openresponses.Request) error {
		if lateIndex(req.Input) >= 0 {
			ghost := openresponses.MarkLate(openresponses.NewFunctionCallOutput("ghost", "from nowhere"), openresponses.LateCompleted, "t9")
			req.Input = append(slices.Clone(req.Input), ghost)
		}
		return nil
	}
	g.a.SetConfig(g.cfg)
	g.finish(t)
	out := log.String()
	var debugged, warned int
	for _, line := range strings.Split(out, "\n") {
		switch {
		case strings.Contains(line, "level=DEBUG") && strings.Contains(line, "late output"):
			debugged++
		case strings.Contains(line, "level=WARN") && strings.Contains(line, "presentation not recorded"):
			warned++
			if strings.Contains(line, "of=[5]") {
				t.Errorf("the unmapped late output was warned of: %s", line)
			}
		}
	}
	if debugged == 0 || warned == 0 {
		t.Errorf("debug lines %d, warnings %d; want the late output debugged and the position past the input warned of:\n%s", debugged, warned, out)
	}
}
