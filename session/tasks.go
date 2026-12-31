package session

import (
	"context"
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
// one of the same call on the path closes it, whatever its task ID, and
// one of the same call and task ID anywhere in the session, on any
// branch, closes it too, as does the task's late output held anywhere in
// the session, whose ended record [Resume] writes. The calls are the
// path's alone; work started on
// a branch the person left is [OpenOffPath]'s. opts are the [ReadOption] values the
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
	// So does its late output: the process stopped before the ended record
	// that follows it, and [Resume] writes that.
	held := lateHeld(s)
	// An ended record anywhere in the session closes the task it names,
	// on whatever branch it was written: a task is the session's, and
	// one that ended is not resumed, nor ended again as lost.
	ended := map[[2]string]bool{}
	for _, e := range s.Entries() {
		if c, b, ok := taskRecord(e); ok && b.Phase == agenttool.BackgroundEnded {
			ended[[2]string{c.CallID, b.ID}] = true
		}
	}
	var out []OpenTask
	for _, id := range started {
		if !open[id] {
			continue
		}
		b := latest(path, id)
		if _, have := held[taskKey{id, b.ID}]; have || ended[[2]string{id, b.ID}] {
			continue
		}
		out = append(out, OpenTask{CallID: id, Started: b})
	}
	names := callNames(path)
	for i := range out {
		out[i].Tool = names[out[i].CallID]
	}
	return out, nil
}

// callNames returns the tool name of each function_call item among
// entries, by call ID.
func callNames(entries []agentsession.Entry) map[string]string {
	names := map[string]string{}
	for _, e := range entries {
		if ie, ok := e.(*agentsession.ItemEntry); ok {
			if call, ok := ie.Item.(*openresponses.FunctionCall); ok && call.CallID != "" {
				names[call.CallID] = call.Name
			}
		}
	}
	return names
}

// OpenOffPath returns the call-scoped background work, tasks and any
// other [agenttool.Background] kind but a source, whose latest record in
// the whole session, in file order, is a started one, and whose call is
// not on the session's path: work started on a branch the person has
// since left, which ran until the process stopped. [OpenTasks] does not
// list it, since a task is resumed with its call, which only the path
// answers; a host's resume sweep ends it as lost instead, writing the
// ended record beside its call. Each is listed once, by call, kind and
// ID, in the order of its first started record, a task whose late output
// the session holds not among them, with its latest started
// record and its call's tool name, as the session's function_call item
// names it. A call is on the path when its items, or a record other
// than an ended Background one, on the path name it: the sweep's ended
// records, filed at the leaf, do not put a call there.
// opts are as [OpenTasks] takes them.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
func OpenOffPath(s *agentsession.Session, opts ...ReadOption) ([]OpenTask, error) {
	entries := s.Entries()
	onPath := map[string]bool{}
	if s.Leaf() != "" {
		for _, e := range s.Path(s.Leaf()) {
			// A call is on the path by its items and the records its
			// work wrote there, not by an ended record the sweep filed at
			// the leaf naming it.
			switch e := e.(type) {
			case *agentsession.CustomEntry:
				if e.CallID == "" {
					continue
				}
				if e.NS == agenttool.BackgroundNS {
					var b agenttool.Background
					if json.Unmarshal(e.Data, &b) == nil && b.Phase == agenttool.BackgroundEnded {
						continue
					}
				}
				onPath[e.CallID] = true
			case *agentsession.ItemEntry:
				if call, ok := e.Item.(*openresponses.FunctionCall); ok && call.CallID != "" {
					onPath[call.CallID] = true
				}
				if out, ok := e.Item.(*openresponses.FunctionCallOutput); ok && out.CallID != "" {
					onPath[out.CallID] = true
				}
			}
		}
	}
	type key struct{ call, kind, id string }
	var order []key
	last := map[key]agenttool.Background{}
	for _, e := range entries {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != agenttool.BackgroundNS || c.CallID == "" || onPath[c.CallID] {
			continue
		}
		var b agenttool.Background
		if json.Unmarshal(c.Data, &b) != nil || b.Kind == agenttool.BackgroundKindSource {
			continue
		}
		k := key{c.CallID, b.Kind, b.ID}
		if _, seen := last[k]; !seen {
			if b.Phase != agenttool.BackgroundStarted {
				continue
			}
			order = append(order, k)
		}
		if b.Phase == agenttool.BackgroundStarted {
			last[k] = b
		} else if b.Phase == agenttool.BackgroundEnded {
			b0 := last[k]
			b0.Phase = agenttool.BackgroundEnded
			last[k] = b0
		}
	}
	names := callNames(entries)
	held := lateHeld(s)
	var out []OpenTask
	for _, k := range order {
		_, have := held[taskKey{k.call, k.id}]
		if b := last[k]; b.Phase == agenttool.BackgroundStarted && (k.kind != agenttool.BackgroundKindTask || !have) {
			out = append(out, OpenTask{CallID: k.call, Tool: names[k.call], Started: b})
		}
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

// OpenSource is a watched source the session started and no later record
// of it ends: its ID, what it is, who allowed its events to start runs,
// and its latest started [agenttool.Background] record.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
type OpenSource struct {
	ID      string
	Source  string
	Consent string
	Started agenttool.Background
}

// OpenSources returns the watched sources whose latest record in the
// whole session, in file order, is a started one, in the order of each
// one's first started record, so a host resuming the session can watch
// each again under the same ID ([agentturn.Agent.Watch]), or end it
// ([EndLostSources]). It reads every entry, not the path alone: a
// source is the session's, not a branch's, and one started on a branch
// the person has since left is still open, its watch having run until
// the process stopped (agenttool RFC 0002, A source's records). A
// source's records are [agenttool.Background] custom entries of kind
// [agenttool.BackgroundKindSource] the session wrote itself, naming no
// call; one naming a call is not a source's. opts are as [OpenTasks]
// takes them.
//
// [OpenTasks] takes its calls from the path alone: a task is resumed with its call,
// which only the path answers.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
func OpenSources(s *agentsession.Session, opts ...ReadOption) ([]OpenSource, error) {
	var order []string
	last := map[string]agenttool.Background{}
	for _, e := range s.Entries() {
		b, ok := sourceRecord(e)
		if !ok {
			continue
		}
		if _, seen := last[b.ID]; !seen {
			order = append(order, b.ID)
		}
		last[b.ID] = b
	}
	var out []OpenSource
	for _, id := range order {
		if b := last[id]; b.Phase == agenttool.BackgroundStarted {
			out = append(out, OpenSource{ID: id, Source: b.Source, Consent: b.Consent, Started: b})
		}
	}
	return out, nil
}

// lostSourceReason is the reason [EndLostSources] ends a source with.
const lostSourceReason = "lost: the session restarted"

// EndLostSources ends every watched source [OpenSources] finds open in
// s, writing for each the ended record agenttool.SourceEnd writes with
// the reason "lost: the session restarted", through rec, the session's
// own recorder ([Recorder.RecordFunc]), on ctx with no call on it, so
// each record is the session's. It returns the sources it ended, in
// [OpenSources]' order, and stops at the first record that fails to
// write, returning those it ended before it. A nil rec ends none.
//
// A host runs it once on resume, before any [agentturn.Agent.Watch]: a
// source the process watched until it stopped is no longer watched, and
// one the host watches again writes a new started record after the
// ended one (agenttool RFC 0002, A source's records). opts are as
// [OpenSources] takes them.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
func EndLostSources(ctx context.Context, s *agentsession.Session, rec agenttool.RecordFunc, opts ...ReadOption) ([]OpenSource, error) {
	open, err := OpenSources(s, opts...)
	if err != nil || len(open) == 0 || rec == nil {
		return nil, err
	}
	ctx = agenttool.ContextWithRecorder(agenttool.WithCall(ctx, agenttool.Call{}), rec)
	for i, o := range open {
		if err := agenttool.SourceEnd(ctx, o.ID, lostSourceReason); err != nil {
			return open[:i], fmt.Errorf("session: ending source %q: %w", o.ID, err)
		}
	}
	return open, nil
}

// sourceRecord reads e as a watched source's [agenttool.Background]
// record: a custom entry in its namespace that names no call and
// decodes to a record of kind [agenttool.BackgroundKindSource] with an
// ID.
func sourceRecord(e agentsession.Entry) (agenttool.Background, bool) {
	c, ok := e.(*agentsession.CustomEntry)
	if !ok || c.NS != agenttool.BackgroundNS || c.CallID != "" {
		return agenttool.Background{}, false
	}
	var b agenttool.Background
	if json.Unmarshal(c.Data, &b) != nil || b.Kind != agenttool.BackgroundKindSource || b.ID == "" {
		return agenttool.Background{}, false
	}
	return b, true
}

// startedTaskReason is the reason of the answer [ReplayAnswers] gives a
// call that may have run and started a task, with the task's ID after
// it.
const startedTaskReason = "not run again: started as task "

// startedTaskAnswer is the answer [ReplayAnswers] gives the call callID,
// which may have run and started the task b names: an output saying the
// task's result follows as the call's late output, since the host
// resumes the task or ends it as lost, and either delivers its end. The
// output is the call's interim one, marked with the task
// ([agentsession.MarkInterim]), as the output of a call that handed back
// a task is in its turn.
func startedTaskAnswer(callID string, b agenttool.Background) agentturn.Answer {
	// A remote may choose a task's ID, and the model reads it here.
	text := fmt.Sprintf("[task %q was started before the session stopped; its result follows when the task ends]", b.ID)
	out := openresponses.NewFunctionCallOutput(callID, text)
	agentsession.MarkInterim(out, b.ID)
	return agentturn.Output(out).WithReason(startedTaskReason + b.ID)
}

// SeenSourceEvents returns the ids of the last n events of the watched
// source sourceID the session holds, oldest first: the Ref of each item
// entry, and of each queued entry (an event handed over and not yet
// taken, which a resume hands back), whose trigger is of kind
// [agentturn.TriggerSourceEvent] and names sourceID as its source_id,
// read over the whole session, each once. A host resuming a session
// passes them as [agentturn.WatchedSource.Seen], so an event the source
// replays from a cursor older than it is not handed over twice. n of 0
// or less returns them all.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
func SeenSourceEvents(s *agentsession.Session, sourceID string, n int) []string {
	var ids []string
	seen := map[string]bool{}
	for _, e := range s.Entries() {
		var t *agentsession.Trigger
		switch e := e.(type) {
		case *agentsession.ItemEntry:
			t = e.Source
		case *agentsession.QueuedEntry:
			t = e.Trigger
		}
		if t == nil || t.Kind != agentturn.TriggerSourceEvent || t.Ref == "" || seen[t.Ref] {
			continue
		}
		var id string
		if json.Unmarshal(t.Unknown["source_id"], &id) != nil || id != sourceID {
			continue
		}
		seen[t.Ref] = true
		ids = append(ids, t.Ref)
	}
	if n > 0 && len(ids) > n {
		ids = ids[len(ids)-n:]
	}
	return ids
}
