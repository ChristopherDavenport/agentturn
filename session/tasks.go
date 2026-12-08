package session

import (
	"encoding/json"
	"fmt"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// OpenTask is a task a call on a session's path started that no record
// on the path ends: the call's ID, its tool's name as the call's
// function_call item names it, and the latest started
// [agenttool.Background] record the call wrote, whose Ref is what the
// tool reads back to resume the task.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
type OpenTask struct {
	CallID  string
	Tool    string
	Started agenttool.Background
}

// OpenTasks returns the tasks the calls on the session's path started
// that no ended record after them ends, in the order of each call's
// first started record, so a host resuming the session can resume each
// one, with agenttool.ResumeTaskOf and the tool [OpenTask.Tool] names,
// or end it as lost. [ReplayAnswers] does not run such a call again,
// since the task's work exists; it answers the call with an output
// saying the task's result follows as a message, which the host owes
// the agent once the task ends. A call that wrote its started record
// more than once, as a tool that learns its task's Ref after starting
// it does with agenttool.SetTaskRef, is listed once, with the latest.
//
// A started record is an [agenttool.Background] custom entry of kind
// [agenttool.BackgroundKindTask] naming its call in call_id; an ended
// one of the same call closes it, whatever its task ID. OpenTasks reads
// the path's own entries alone: opts are the [ReadOption] values the
// session's other readers take, so a host passes [Recorder.ReadOptions]
// to each alike, and none of them changes what it reads.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
func OpenTasks(s *agentsession.Session, opts ...ReadOption) ([]OpenTask, error) {
	if s.Leaf() == "" {
		return nil, nil
	}
	path := s.Path(s.Leaf())
	started, open := taskRecords(path)
	if len(open) == 0 {
		return nil, nil
	}
	var out []OpenTask
	for _, id := range started {
		if open[id] {
			out = append(out, OpenTask{CallID: id, Started: latest(path, id)})
		}
	}
	names := map[string]string{}
	for _, e := range path {
		if ie, ok := e.(*agentsession.ItemEntry); ok {
			if call, ok := ie.Item.(*openresponses.FunctionCall); ok && call.CallID != "" {
				names[call.CallID] = call.Name
			}
		}
	}
	for i := range out {
		out[i].Tool = names[out[i].CallID]
	}
	return out, nil
}

// taskRecords reads the task records on path: the IDs of the calls that
// wrote a started record, in the order of each one's first, and the set
// of those whose last task record is a started one.
func taskRecords(path []agentsession.Entry) (started []string, open map[string]bool) {
	open = map[string]bool{}
	seen := map[string]bool{}
	for _, e := range path {
		c, b, ok := taskRecord(e)
		if !ok {
			continue
		}
		switch b.Phase {
		case agenttool.BackgroundStarted:
			if !seen[c.CallID] {
				seen[c.CallID] = true
				started = append(started, c.CallID)
			}
			open[c.CallID] = true
		case agenttool.BackgroundEnded:
			delete(open, c.CallID)
		}
	}
	return started, open
}

// latest returns the last started task record the call callID wrote
// on path.
func latest(path []agentsession.Entry, callID string) agenttool.Background {
	var last agenttool.Background
	for _, e := range path {
		if c, b, ok := taskRecord(e); ok && c.CallID == callID && b.Phase == agenttool.BackgroundStarted {
			last = b
		}
	}
	return last
}

// startedTasks returns, by call ID, the last started task record each
// call on path wrote, whether or not an ended one follows it.
func startedTasks(path []agentsession.Entry) map[string]agenttool.Background {
	var out map[string]agenttool.Background
	for _, e := range path {
		c, b, ok := taskRecord(e)
		if !ok || b.Phase != agenttool.BackgroundStarted {
			continue
		}
		if out == nil {
			out = map[string]agenttool.Background{}
		}
		out[c.CallID] = b
	}
	return out
}

// taskRecord reads e as a task's [agenttool.Background] record: a custom
// entry in its namespace that names a call and decodes to a record of
// kind [agenttool.BackgroundKindTask].
func taskRecord(e agentsession.Entry) (*agentsession.CustomEntry, agenttool.Background, bool) {
	c, ok := e.(*agentsession.CustomEntry)
	if !ok || c.NS != agenttool.BackgroundNS || c.CallID == "" {
		return nil, agenttool.Background{}, false
	}
	var b agenttool.Background
	if json.Unmarshal(c.Data, &b) != nil || b.Kind != agenttool.BackgroundKindTask {
		return nil, agenttool.Background{}, false
	}
	return c, b, true
}

// startedTaskReason is the reason of the answer [ReplayAnswers] gives a
// call that may have run and started a task, with the task's ID after
// it.
const startedTaskReason = "not run again: started as task "

// startedTaskAnswer is the answer [ReplayAnswers] gives the call callID,
// which may have run and started the task b names: an output saying the
// task's result follows as a message, since the host resumes the task
// or ends it as lost, and either delivers its end.
func startedTaskAnswer(callID string, b agenttool.Background) agentturn.Answer {
	text := fmt.Sprintf("[task %s was started before the session stopped; its result follows as a message]", b.ID)
	return agentturn.Output(openresponses.NewFunctionCallOutput(callID, text)).WithReason(startedTaskReason + b.ID)
}
