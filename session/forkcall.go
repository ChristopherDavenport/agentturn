package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// EntryBeforeResponse returns the entry the first item of the response
// that made the function call callID hangs from, on the path at the
// session's leaf: the base of a child that opens with what the model
// had seen when it made the call and with nothing of the response that
// made it, its reasoning, its messages and its other calls included.
// It reports false when the path holds no such call, or holds its
// response as the session's first entries, with nothing before them.
//
// It differs from [EntryBefore], which keeps what the response put out
// ahead of the call: a prefix that ends inside a response leaves that
// response's earlier calls unanswered, and a child seeded with it must
// answer them before it is prompted. Before the response every call on
// the prefix is answered, so the child takes its task as a first
// prompt, and the children of two calls of one response share a base.
//
// An item entry names the response it belongs to (response), and a
// recorder writes a response's items before its response entry and a
// call's dispatch after it, so by the time a call runs every item of
// its response is on the path. A call whose entry names no response is
// taken alone, as EntryBefore takes it.
func EntryBeforeResponse(s *agentsession.Session, callID string) (string, bool) {
	path := s.Path(s.Leaf())
	var call *agentsession.ItemEntry
	for _, e := range path {
		if it, ok := e.(*agentsession.ItemEntry); ok {
			if c, ok := it.Item.(*openresponses.FunctionCall); ok && c.CallID == callID {
				call = it
			}
		}
	}
	if call == nil {
		return "", false
	}
	if call.ResponseID == "" {
		return call.Parent, call.Parent != ""
	}
	for _, e := range path {
		if it, ok := e.(*agentsession.ItemEntry); ok && it.ResponseID == call.ResponseID {
			return it.Parent, it.Parent != ""
		}
	}
	return "", false
}

// ForkCall is the hook agent.WithFork takes: it makes the child of a
// tools/agent call a fork of the session the call was made in, at
// [EntryBeforeResponse] of the call, and returns the options that seed
// the child's agent with that prefix, [AgentOptions] of the child's
// session:
//
//	fork := agent.New(cfg,
//		agent.WithObserver(rec.Observe),
//		agent.WithRunContext(rec.ChildContext),
//		agent.WithRecord(rec.ChildRecord),
//		agent.WithFork(rec.ForkCall))
//
// The child's session is a subsession and a fork both (RFC 0002): its
// header names the parent, the call in spawned_by and the base, its
// path opens with the parent's to the base, and its own entries hang
// from there, so its requests carry the parent's conversation and are
// recorded with hashes that verify, and nothing of the parent is
// written twice. The parent's subsession link, carrying the call's ID
// and the base ([ForkBaseMember]), is written before the child's
// header, as RFC 0001 asks. The base is inside the parent's run, so
// the child's own path opens with that run's end, interrupted, with a
// ref naming the fork, as [Recorder.ForkChild]'s does.
//
// Each attempt of a call is a session of its own, since a session with
// a base has one root: the first is the call's,
// agentsession.SubsessionID, and each later one
// agentsession.SubsessionAttemptID's, all at the one base, each with a
// link of its own. The attempt made is the first whose session the
// store does not hold, or holds with no run of its own, one a stop cut
// off before it began. A call run again under its dispatch's key is no
// new attempt: [Recorder.ChildRecord] restores the child the earlier
// one started, in its session, and the fork hook is not asked.
// [Recorder.ChildContext] and [Recorder.Observe] file the child's run
// in the attempt's session.
//
// It refuses a recorder made with [WithoutChildSessions], and a call
// the parent's path does not hold or holds with nothing before its
// response ([ErrNoCall]); what agentsession.Fork refuses of the prefix
// is refused too, and then no link is written.
func (r *Recorder) ForkCall(ctx context.Context, call agenttool.Call, _ agentturn.Config) ([]agentturn.Option, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.children {
		return nil, errNoChildSessions
	}
	w := r.writerOf(ctx)
	bg := context.WithoutCancel(ctx)
	s, err := r.store.Open(bg, w.id)
	if err != nil {
		return nil, fmt.Errorf("session: open %s to fork it: %w", w.id, err)
	}
	at, ok := EntryBeforeResponse(s, call.ID)
	if !ok {
		return nil, fmt.Errorf("session: fork %s before the response of call %q: %w", w.id, call.ID, ErrNoCall)
	}
	id, err := r.nextAttempt(bg, w.id, call.ID)
	if err != nil {
		return nil, err
	}
	// What the store would refuse of the fork is refused before the
	// link says there is a child.
	if _, err := agentsession.Fork(s, at, r.forkHeader(w, id, call.ID, at)); err != nil {
		return nil, fmt.Errorf("session: fork %s at %s: %w", w.id, at, err)
	}
	link := agentsession.NewSubsessionLink(id, call.ID)
	raw, err := json.Marshal(at)
	if err != nil {
		return nil, err
	}
	setMember(&link.EntryBase, ForkBaseMember, raw)
	if _, err := w.append(bg, link); err != nil {
		return nil, fmt.Errorf("session: link the fork of call %q: %w", call.ID, err)
	}
	// This dispatch's link is written: the run's start writes none.
	w.linked[call.ID] = true
	r.setCallChild(w.id, call.ID, id)
	cs, err := r.forkChild(bg, w, id, call.ID, at)
	if err != nil {
		return nil, err
	}
	return AgentOptions(cs, r.ReadOptions()...)
}

// nextAttempt returns the session of the attempt [Recorder.ForkCall]
// makes next of the call callID of the session parent: the first, in
// the order agentsession.SubsessionAttemptID numbers them, that the
// store does not hold or holds with no run of its own.
func (r *Recorder) nextAttempt(ctx context.Context, parent, callID string) (string, error) {
	for n := 0; ; n++ {
		id := agentsession.SubsessionAttemptID(parent, callID, n)
		cs, err := r.peek(ctx, id)
		if errors.Is(err, agentsession.ErrNoSession) {
			return id, nil
		}
		if err != nil {
			return "", fmt.Errorf("session: read attempt %d of call %q: %w", n, callID, err)
		}
		ran := false
		for _, e := range OwnPath(cs) {
			if run, ok := e.(*agentsession.RunEntry); ok && run.IsStart() {
				ran = true
			}
		}
		if !ran {
			return id, nil
		}
	}
}
