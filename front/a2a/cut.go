package a2a

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/log"
)

// neverRanText is the output of a call a failed or aborted run left without
// one and never handed to its tool. One that may have run gets
// [agentturn.OutcomeUnknown]'s.
const neverRanText = "Error: this call was cut off before it reached its tool; it did not run."

// cutDecider is who the record says answered such a call: no person, but a
// rule the executor applies without asking anyone.
const cutDecider = "policy"

// isCut reports whether a run that ended for reason left calls that nothing
// will answer: it was aborted or it failed.
func isCut(reason agentturn.Reason) bool {
	switch reason {
	case agentturn.ReasonDone, agentturn.ReasonStopped, agentturn.ReasonInputRequired:
		return false
	}
	return true
}

// cutAnswer is what the call p, which a run left without an output, is
// answered with: what is known of it, ending the run that answers it.
func cutAnswer(p agentturn.PendingCall) agentturn.Answer {
	var a agentturn.Answer
	switch {
	case p.Ran != nil:
		a = agentturn.Output(p.Ran)
	case p.MayHaveRun():
		a = agentturn.OutcomeUnknown(p.Call.CallID)
	default:
		a = agentturn.Output(openresponses.MarkError(openresponses.NewFunctionCallOutput(p.Call.CallID, neverRanText))).WithReason(neverRanText)
	}
	a.By, a.Terminate = cutDecider, true
	return a
}

// answerCut answers the calls the task's last run, which failed or was
// aborted, left without an output, through the agent itself, so the record
// what [WithRecorderFor] attached holds the same outputs, and the notes
// waiting on the calls, as the conversation. The run that does so calls no
// model, no tool and no hook that decides a call, ends at once, and is no
// part of what the caller is told. out gets what it appended, and what each
// call is answered with, for [Executor.persist] to add where the run
// appended none: a record that refused it, say.
//
// The run is waited for no longer than answerWait, so a record or a hook
// that hangs does not hold the conversation; hung reports that it is still
// going, and the agent must not be read or waited on.
func (e *Executor) answerCut(ctx context.Context, agent *agentturn.Agent, out *outcome) (hung bool) {
	state := agent.State()
	pending := state.Pending
	if state.Running {
		// A run the task's end could not stop holds the agent.
		pending = out.end.Pending
	}
	if len(pending) == 0 {
		return false
	}
	for _, p := range pending {
		out.cut = append(out.cut, cutAnswer(p))
	}
	out.notes = pending[len(pending)-1].Notes
	if state.Running {
		return false
	}
	// The answers are the executor's own: nothing of the policy's releases
	// them.
	if cfg := agent.Config(); cfg.BeforeRelease != nil {
		cfg.BeforeRelease = nil
		if err := agent.SetConfig(cfg); err != nil {
			log.Error(ctx, "agentturn: the calls of a cut run are not on its record", err)
			return false
		}
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cmp.Or(e.answerWait, closeTasksWait))
	defer cancel()
	type resumed struct {
		end *agentturn.RunEnd
		err error
	}
	done := make(chan resumed, 1)
	answers := slices.Clone(out.cut)
	go func() {
		end, err := agent.Resume(ctx, answers...)
		done <- resumed{end, err}
	}()
	select {
	case r := <-done:
		if r.end != nil {
			out.items = append(out.items, r.end.Items...)
		}
		if r.err != nil {
			// The task ends as the cut run did, whose error stands.
			log.Error(ctx, "agentturn: the calls of a cut run may not be on its record", r.err)
		}
		return false
	case <-ctx.Done():
		log.Error(ctx, "agentturn: the calls of a cut run may not be on its record", errors.New("the record did not take them in time"))
		return true
	}
}

// closeCut is next, the conversation after a run that failed or was aborted,
// with an output for each call that has none, from answers, and behind the
// outputs the notes that waited on those calls and are not there yet.
func closeCut(next openresponses.Items, answers []agentturn.Answer, notes []agentturn.Note) openresponses.Items {
	byID := map[string]*openresponses.FunctionCallOutput{}
	for _, a := range answers {
		byID[a.CallID] = a.Output
	}
	// from is where the first of the calls answers names stands, behind
	// which a note already said is looked for.
	from := slices.IndexFunc(next, func(item openresponses.Item) bool {
		fc, ok := item.(*openresponses.FunctionCall)
		return ok && byID[fc.CallID] != nil
	})
	for _, fc := range unanswered(next) {
		out := byID[fc.CallID]
		if out == nil {
			out = cutAnswer(agentturn.PendingCall{Call: fc, Reason: agentturn.PendingUnknown}).Output
		}
		next = append(next, out)
	}
	for _, n := range notes {
		if from < 0 || !slices.ContainsFunc(next[from:], func(item openresponses.Item) bool { return sameItem(item, n.Item) }) {
			next = append(next, n.Item)
		}
	}
	return next
}

// sameItem reports whether a and b say the same: a message by its role and
// text, any other item by its JSON.
func sameItem(a, b openresponses.Item) bool {
	am, aok := a.(*openresponses.Message)
	bm, bok := b.(*openresponses.Message)
	if aok && bok {
		return am.Role == bm.Role && am.Text() == bm.Text()
	}
	ja, errA := json.Marshal(a)
	jb, errB := json.Marshal(b)
	return errA == nil && errB == nil && string(ja) == string(jb)
}
