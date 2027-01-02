// Package a2arecord brings back, from a session's record, the turn an agent served
// over A2A was in when the program serving it was killed. A front/a2a FileStore
// saves a conversation's transcript as a run ends; only the record knows of one
// that did not.
//
//	conversations, err := a2a.OpenFileStore(dir)
//	// ...
//	if err := a2arecord.Recover(ctx, sessions, conversations); err != nil {
//		log.Print(err) // what could not be brought back
//	}
//	// ... and then serve, each conversation recorded by an a2a.WithRecorderFor that
//	// resumes the session FileStore.Session names, or starts one and says so with
//	// FileStore.SetSession.
//
// [Recover] takes nothing from a session that holds a run it cannot tell is its
// one caller's. A run under a trigger kind of the program's own is such a run, so
// a session that has one is always refused. It tells callers apart by what
// front/a2a's authenticator names them: without one, every caller counts as the
// same one.
//
// It is in the session module and not beside front/a2a, which knows no session
// format; a program that imports only session builds nothing of A2A.
package a2arecord

import (
	"context"
	"errors"
	"fmt"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/agentturn/session"
	"github.com/ChristopherDavenport/agentturn/session/internal/cutnote"
	"github.com/ChristopherDavenport/openresponses"
)

func release(sessions agentsession.Store, id string) {
	if r, ok := sessions.(interface{ Release(string) error }); ok {
		_ = r.Release(id)
	}
}

// Recover has each conversation whose turn was cut with the program that ran it, by
// a kill or a crash, go on from what its session holds of that turn, each call
// that was cut answered with what is known of it. Call it before anything is
// served; opts are those the sessions are recorded with.
//
// The error joins one for each conversation it could not do that for, which goes on
// without the turn. The next Recover tries those again, but for one whose session
// is gone (agentsession.ErrNoSession) or holds a run that is not its caller's: a
// person's who resumed the session, say, open or ended. Nothing of such a session
// is taken, since its caller would be answered from it.
func Recover(ctx context.Context, sessions agentsession.Store, conversations *a2a.FileStore, opts ...session.Option) error {
	read := append(session.New(sessions, "", opts...).ReadOptions(), session.WithContext(ctx))
	var gone []error
	err := conversations.Recover(func(contextID, id string) (agentturn.Transcript, error) {
		if id == "" {
			return nil, nil
		}
		t, err := cutTurn(ctx, sessions, id, read)
		if errors.Is(err, agentsession.ErrNoSession) || errors.Is(err, errNotCallers) {
			gone = append(gone, fmt.Errorf("conversation %q goes on without its last turn, which was cut off: %w", contextID, err))
			return nil, nil
		}
		return t, err
	})
	return errors.Join(append(gone, err)...)
}

// cutTurn is the transcript of the session id when its last run was cut; nil when
// none was. It is all of a caller's conversation, so a session someone else ran in
// is errNotCallers. A session another process has open is locked, which is the
// error.
func cutTurn(ctx context.Context, sessions agentsession.Store, id string, read []session.ReadOption) (agentturn.Transcript, error) {
	s, err := sessions.Open(ctx, id)
	if err != nil {
		return nil, err
	}
	defer release(sessions, id)
	runs, err := s.Runs(s.Leaf())
	if err != nil {
		return nil, err
	}
	if err := callersOnly(runs); err != nil {
		return nil, err
	}
	if len(runs) == 0 || runs[len(runs)-1].End != nil {
		return nil, nil
	}
	items, err := session.Transcript(s, read...)
	if err != nil {
		return nil, err
	}
	pending, err := session.Pending(s, read...)
	if err != nil {
		return nil, err
	}
	for _, p := range pending {
		out := openresponses.MarkError(openresponses.NewFunctionCallOutput(p.Call.CallID, CutText))
		if p.Reason == agentturn.PendingReturned && p.Ran != nil {
			ran := *p.Ran
			ran.CallID, out = p.Call.CallID, &ran
		}
		items = append(items, out)
	}
	// What a resume of the session would tell the model of a response that
	// was cut off part way.
	if note, ok := cutnote.Of(s); ok {
		items = append(items, note.Item)
	}
	return agentturn.Transcript(items), nil
}

var errNotCallers = errors.New("the session holds a run that is not its caller's")

// callersOnly is errNotCallers, naming the trigger, unless every run is the work
// of one caller: under the trigger front/a2a puts on a caller's messages, one
// principal's, or one the agent raised itself, which follows from those: for a
// task's late result, an event or a handoff.
func callersOnly(runs []*agentsession.Run) error {
	caller, seen := "", false
	for _, run := range runs {
		by := run.Start.Trigger
		if by == nil {
			return fmt.Errorf("%w: one has no trigger", errNotCallers)
		}
		switch by.Kind {
		case agentturn.TriggerCallee, agentturn.TriggerToolEvent, agentturn.TriggerSourceEvent, "handoff":
		case agentturn.TriggerA2A:
			if seen && by.Ref != caller {
				return fmt.Errorf("%w: two callers", errNotCallers)
			}
			caller, seen = by.Ref, true
		default:
			return fmt.Errorf("%w: one is under the trigger %q", errNotCallers, by.Kind)
		}
	}
	return nil
}

// CutText answers a call that was cut with the program that made it ([Recover]).
// It never says that the call did not run: the end of the record, which would say
// that it had started, may be lost with the program.
const CutText = "Error: this call was cut off with the process that made it, and the record does not show whether it ran or what it did; check before calling it again"
