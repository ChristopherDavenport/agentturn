package session

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// eventRecordMember is the member of an event's trigger holding the
// emitter's own record of it (agenttool.EventOccurrence's Record), which
// the agent puts there for the recorder. The recorder takes it off before
// the trigger is written.
const eventRecordMember = "record"

// spawnsOf returns the sessions the spawn links on path name: the
// children the host started from it. On a fork's prefix they are the
// origin's, by the link's own word.
func spawnsOf(path []agentsession.Entry) map[string]bool {
	out := map[string]bool{}
	for _, e := range path {
		noteSpawn(out, e)
	}
	return out
}

func noteSpawn(spawns map[string]bool, e agentsession.Entry) {
	if l, ok := e.(*agentsession.LinkEntry); ok && l.Rel == agentsession.RelSubsession && l.SpawnID != "" && l.URL == "" && l.Cancel == "" {
		spawns[l.Session] = true
	}
}

// verified returns the entries that claims name, each an origin
// ({"session", "entry"}) an agent gave for its words, as references for
// parents: only one in a session a spawn link on the path names, holding
// that entry. An agent's word alone names nothing, since one elsewhere
// could say our own words are what it wrote. The rest are returned as
// they came.
func (w *writer) verified(ctx context.Context, claims []json.RawMessage) (refs []agentsession.EntryRef, refused []json.RawMessage) {
	for _, raw := range claims {
		var o struct {
			Session string `json:"session"`
			Entry   string `json:"entry"`
		}
		ok := decodeStrict(raw, &o) == nil && o.Entry != "" && w.spawns[o.Session]
		if ok {
			child, err := w.rec.peek(context.WithoutCancel(ctx), o.Session)
			ok = err == nil && child != nil
			if ok {
				_, ok = child.Entry(o.Entry)
			}
		}
		ref := agentsession.EntryRef{Session: o.Session, Entry: o.Entry}
		switch {
		case !ok:
			refused = append(refused, raw)
		case !slices.Contains(refs, ref):
			refs = append(refs, ref)
		}
	}
	return refs, refused
}

// converge keeps refs for the output of the call callID that comes next:
// by session, since a writer made for one record is dropped after it.
func (w *writer) converge(callID string, refs []agentsession.EntryRef) {
	if len(refs) == 0 || callID == "" {
		return
	}
	if w.rec.converging == nil {
		w.rec.converging = map[[2]string][]agentsession.EntryRef{}
	}
	at := [2]string{w.id, callID}
	for _, r := range refs {
		if !slices.Contains(w.rec.converging[at], r) {
			w.rec.converging[at] = append(w.rec.converging[at], r)
		}
	}
}

// converged takes what [writer.converge] keeps for item, an output that
// carries what its call returned: not an interim one, whose task may have
// ended before it is written.
func (w *writer) converged(item openresponses.Item) []agentsession.EntryRef {
	out, ok := item.(*openresponses.FunctionCallOutput)
	if !ok {
		return nil
	}
	if _, interim := agentsession.InterimOf(out); interim {
		return nil
	}
	at := [2]string{w.id, out.CallID}
	refs := w.rec.converging[at]
	delete(w.rec.converging, at)
	return refs
}

// arrived sets in.parents, for an input about to be written as queued:
// what a late output's call was told of its origin, or, for an event, what
// the emitter's record says, which is written as a record of the emitting
// call and taken off the trigger.
func (w *writer) arrived(ctx context.Context, in *inboxItem) error {
	in.parents = append(in.parents, w.converged(in.item)...)
	if in.trigger == nil {
		return nil
	}
	raw, ok := in.trigger.Unknown[eventRecordMember]
	if !ok || in.trigger.Kind != agentturn.TriggerToolEvent && in.trigger.Kind != agentturn.TriggerSourceEvent {
		return nil
	}
	in.trigger = in.trigger.Clone()
	delete(in.trigger.Unknown, eventRecordMember)
	var rec struct {
		NS   string          `json:"ns"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(raw, &rec) != nil || rec.NS == "" {
		return nil
	}
	callID := ""
	if in.trigger.Kind == agentturn.TriggerToolEvent {
		callID = w.heldCall(in.trigger.Ref)
	}
	_, refs, err := w.record(ctx, rec.NS, rec.Data, callID, callID == in.trigger.Ref)
	in.parents = append(in.parents, refs...)
	return err
}
