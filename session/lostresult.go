package session

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// A task's end is two writes, its ended record and its late output, and the
// second may never be made: the process dies between them, or while the
// output waits in the agent's memory, written nowhere. No resume looks for a task
// the record ends, so [Resume] tells the model instead.

// taskKey names one task of one call.
type taskKey struct{ call, task string }

// taskEnd is the first ended record of a task: its entry and its reason.
type taskEnd struct{ entry, reason string }

// taskEnds returns the first ended record of each task s holds, on any branch.
func taskEnds(s *agentsession.Session) map[taskKey]taskEnd {
	ends := map[taskKey]taskEnd{}
	for _, e := range s.Entries() {
		c, b, ok := taskRecord(e)
		if !ok || b.Phase != agenttool.BackgroundEnded {
			continue
		}
		k := taskKey{c.CallID, b.ID}
		if _, seen := ends[k]; !seen {
			ends[k] = taskEnd{entry: c.ID, reason: b.Reason}
		}
	}
	return ends
}

// lateHeld returns the tasks whose late output s holds, on any branch:
// appended, queued, or kept from the model as a custom entry.
func lateHeld(s *agentsession.Session) map[taskKey]bool {
	held := map[taskKey]bool{}
	for _, e := range s.Entries() {
		var item openresponses.Item
		switch e := e.(type) {
		case *agentsession.ItemEntry:
			item = e.Item
		case *agentsession.QueuedEntry:
			item = e.Item
		case *agentsession.CustomEntry:
			var out openresponses.FunctionCallOutput
			if e.NS != openresponses.ItemTypeFunctionCallOutput || json.Unmarshal(e.Data, &out) != nil {
				continue
			}
			item = &out
		}
		if l, ok := agentsession.LateOf(item); ok {
			held[taskKey{item.(*openresponses.FunctionCallOutput).CallID, l.Task}] = true
		}
	}
	return held
}

// endedByClose reports whether reason is that of a task the close of the
// session ended, whose end nobody is told (agenttool RFC 0002, The harness's
// part, step 6).
func endedByClose(reason string) bool {
	closed := string(agenttool.TaskCancelled) + ": " + agentturn.CancelReasonSessionClosed
	return reason == closed || strings.HasPrefix(reason, closed+": ")
}

// lostResults returns, for each call on s's path, the late outputs owed for
// its tasks: those with an ended record, not the close's, whose result the
// call did not take and the session holds nowhere.
func lostResults(s *agentsession.Session) ([]openresponses.Item, error) {
	ends := taskEnds(s)
	if len(ends) == 0 {
		return nil, nil
	}
	calls, err := s.Calls(s.Leaf())
	if err != nil {
		return nil, fmt.Errorf("session: calls at leaf: %w", err)
	}
	held := lateHeld(s)
	started := startedTasks(s.Path(s.Leaf()))
	var out []openresponses.Item
	for _, c := range calls {
		// The task the call still waits to hear of: the one its interim
		// output names, or for a call with no output yet, the one
		// [ReplayAnswers] will answer it with.
		var output openresponses.Item
		var trust *agentsession.Trust
		switch {
		case c.Output != nil:
			output, trust = c.Output.Item, c.Output.Trust
		case c.Returned():
			output, trust = c.Result.Item, c.Result.Trust
		}
		var task string
		if output == nil {
			task = started[c.ID()].ID
		} else if in, ok := agentsession.InterimOf(output); ok {
			task = in.Task
		}
		k := taskKey{c.ID(), task}
		end, ended := ends[k]
		// An end in a fork's prefix is the origin's, which delivers it.
		if task == "" || !ended || held[k] || c.Copied() || s.Prefix(end.entry) || endedByClose(end.reason) {
			continue
		}
		item, err := lostResult(c.ID(), c.Call.Name, task, end.reason, trust)
		if err != nil {
			return nil, fmt.Errorf("session: lost result of call %s: %w", c.ID(), err)
		}
		out = append(out, item)
	}
	return out, nil
}

// lostResult is the late output that stands for one nobody has: it says the
// task ended, how its record says, and that the result did not arrive. Its
// late status is the record's, so it calls no work failed that the record
// does not.
func lostResult(callID, tool, task, reason string, call *agentsession.Trust) (openresponses.Item, error) {
	text := "The task ended, but its result did not reach this conversation."
	if reason != "" {
		text = "The task ended (" + reason + "), but its result did not reach this conversation."
	}
	st := agenttool.TaskState{ID: task, Status: agenttool.TaskFailed, Message: text}
	switch word, _, _ := strings.Cut(reason, ":"); agenttool.TaskStatus(word) {
	case agenttool.TaskCompleted:
		st.Status = agenttool.TaskCompleted
		st.Result = &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: text}}
	case agenttool.TaskCancelled:
		st.Status = agenttool.TaskCancelled
	}
	out := agentturn.LateOutput(agentturn.LateResult{CallID: callID, State: st})
	late, _ := agentsession.LateOf(out)
	trigger := agentturn.CalleeTrigger(callID, task)
	trigger.Source = tool
	trigger.Extra["status"] = late.Status
	// No more trusted than the call's own output (agenttool RFC 0002, Part III).
	reads := []agenttool.Label{agenttool.LabelUntrusted}
	if call != nil {
		for _, l := range call.Reads {
			if !slices.Contains(reads, agenttool.Label(l)) {
				reads = append(reads, agenttool.Label(l))
			}
		}
	}
	return agentturn.WithProvenance(out, agentturn.Provenance{Source: trigger, Trust: &agentturn.Trust{Reads: reads}})
}

// queueLostResults writes each of [lostResults] as a queued delivery, as a
// lost task's end is queued, so that it is owed once: [Recorder.Requeue]
// hands it to the agent, and the entry is the record's hold of it at the next
// resume.
func (w *writer) queueLostResults(ctx context.Context, s *agentsession.Session) error {
	if s.Leaf() == "" {
		return nil
	}
	items, err := lostResults(s)
	if err != nil || len(items) == 0 {
		return err
	}
	for _, item := range items {
		trigger, err := itemTrigger(item, nil)
		if err != nil {
			return err
		}
		base, _ := agentturn.Unhide(item)
		in := &inboxItem{item: base, mode: agentsession.ModeSteer, deliver: true, noRun: true, trigger: trigger}
		w.inbox = append(w.inbox, in.markFrom(item))
	}
	return w.requeue(ctx)
}
