package session

import (
	"fmt"
	"slices"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// Left is what a session's record leaves to do at its leaf, for a host
// that reads the session without resuming it: what [Resume] and the agent
// made from it would act on.
//
// A record with a run open reads as it will once [Resume] has closed the
// run: Pending, its Notes among them, Tasks and the run's Whole are what
// they are after it. Resume changes how two things are held, without
// changing what they are. An input of Queued that a run end closed, or
// that the end it writes closes, it writes again, as a queued entry that
// names the one here in its agentturn:requeues member. The copies are in
// the same order among themselves, after an input that was accepted before
// they were written. And it queues, after those, a late output that starts
// no run for each of Tasks that is Ended, which is then in Queued and no
// longer in Tasks. A process still in the run changes what is here as it
// goes on; nothing in the record tells that from one that stopped.
//
// Not here, since it is not the run's to do: the notes owed after outputs
// already on the path ([OwedNotes]), which the next run appends, the work
// started on a branch the path left ([OpenOffPath]), and the event sources
// ([OpenSources]).
//
// Experimental: it holds the tasks of agenttool RFC 0002 (tasks and events),
// which is a draft; it may change in any release.
type Left struct {
	// Run is the last run on the path, nil for none. In a fork, a run that
	// ended in the fork's prefix is the origin's and is not here.
	Run *LeftRun
	// Pending are the calls with no output, as [Pending] gives them.
	Pending []agentturn.PendingCall
	// Queued are the inputs accepted and not taken, in the order they were
	// accepted. A late output that [Resume] queued starts no run by itself,
	// and the record does not tell it from one that does. The entries are the
	// session's own: they are not to be changed.
	Queued []*agentsession.QueuedEntry
	// Tasks are the calls' tasks that are not over: the ones with no end,
	// as [OpenTasks] lists them and in its order, then the ones that ended
	// with their result not on the record.
	Tasks []LeftTask
}

// LeftRun is the last run of a [Left].
type LeftRun struct {
	*agentsession.Run
	// Open says that the run has no end: a process is in it, or stopped
	// in it, and Resume closes it.
	Open bool
	// Cut says that it was closed for a process that stopped in it.
	Cut bool
	// Whole says that the model had said all it had to in the run: it
	// ended done or stopped, or the process stopped in it, whether or not
	// the run has been closed for that, after a completed response that
	// called nothing, so that only the run's end was missing. It is false
	// for a run that ended any other way, and for one whose last response
	// has no response entry or did not complete, whatever its items say.
	// It says nothing of inputs still waiting, which a run owes an answer
	// of their own.
	Whole bool
}

// LeftTask is a call's task that is not over.
type LeftTask struct {
	OpenTask
	// Ended says that the task ended and only its late output is owed,
	// which Resume makes good: there is no task to find again. Started is
	// then the record that started it, or one naming its ID alone when
	// the path holds none.
	Ended bool
}

// ReadLeft reads what s leaves to do at its leaf. A session with no leaf
// leaves nothing. opts are as [Pending] takes them.
//
// Experimental, as [Left] is.
func ReadLeft(s *agentsession.Session, opts ...ReadOption) (Left, error) {
	var out Left
	if s.Leaf() == "" {
		return out, nil
	}
	runs, err := s.Runs(s.Leaf())
	if err != nil {
		return Left{}, fmt.Errorf("session: runs at leaf: %w", err)
	}
	path := s.Path(s.Leaf())
	if len(runs) > 0 {
		run := runs[len(runs)-1]
		if run.End == nil || !s.Prefix(run.End.ID) {
			out.Run = &LeftRun{Run: run, Open: run.End == nil, Cut: wasCut(run), Whole: whole(run)}
		}
	}
	if out.Pending, err = Pending(s, opts...); err != nil {
		return Left{}, err
	}
	// Closing a run cut inside a response writes the note on its calls
	// first.
	if out.Run != nil && out.Run.Open && len(out.Pending) > 0 {
		if id := unrecordedResponse(path); id != "" {
			if note, ok := unheldCutNote(path, id); ok {
				last := &out.Pending[len(out.Pending)-1]
				last.Notes = append(slices.Clip(last.Notes), note)
			}
		}
	}
	if out.Queued, err = owedQueued(s); err != nil {
		return Left{}, fmt.Errorf("session: queued inputs at leaf: %w", err)
	}
	open, err := OpenTasks(s, opts...)
	if err != nil {
		return Left{}, err
	}
	for _, t := range open {
		out.Tasks = append(out.Tasks, LeftTask{OpenTask: t})
	}
	owed, err := owedResults(s)
	if err != nil {
		return Left{}, err
	}
	for _, o := range owed {
		started := agenttool.Background{Kind: agenttool.BackgroundKindTask, ID: o.task}
		for _, e := range path {
			if c, b, ok := taskRecord(e); ok && c.CallID == o.call.ID() && b.ID == o.task && b.Phase == agenttool.BackgroundStarted {
				started = b
			}
		}
		out.Tasks = append(out.Tasks, LeftTask{OpenTask: OpenTask{CallID: o.call.ID(), Tool: o.call.Call.Name, Started: started}, Ended: true})
	}
	return out, nil
}

// whole is [LeftRun.Whole] of run.
func whole(run *agentsession.Run) bool {
	if run.End != nil {
		switch {
		case run.End.Reason == agentsession.ReasonDone, run.End.Reason == agentsession.ReasonStopped:
			return true
		case !wasCut(run):
			return false
		}
	}
	// Back over the last response: its entry, then its items.
	response := ""
	for i := len(run.Segment) - 1; i >= 0; i-- {
		var item openresponses.Item
		id := ""
		switch e := run.Segment[i].(type) {
		case *agentsession.ResponseEntry:
			if response != "" {
				return true
			}
			if e.Status != openresponses.ResponseStatusCompleted {
				return false
			}
			response = e.ResponseID
			continue
		case *agentsession.ItemEntry:
			item, id = e.Item, e.ResponseID
		case *agentsession.CustomEntry:
			// An item the filter kept from the model.
			var ok bool
			if item, id, ok = MarkedItem(e); !ok {
				continue
			}
		default:
			continue
		}
		if response == "" {
			// Something followed the last response, or has none.
			return false
		}
		if id != response {
			return true
		}
		if _, call := item.(*openresponses.FunctionCall); call {
			return false
		}
	}
	return response != ""
}

// wasCut reports whether run was closed for a process that stopped in it.
func wasCut(run *agentsession.Run) bool {
	return run.End != nil && run.End.Ref == cutOffRef
}
