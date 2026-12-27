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

// verified returns the entries that the origins of said, the record of the
// call callID, name ({"session", "entry"}), as references for parents. An
// origin is an agent's word, and one elsewhere that learned the IDs could give
// the words of an agent the host made as its own. So it is taken only for an
// entry of a session [writer.asked] finds, and the rest are returned as they
// came.
func (w *writer) verified(ctx context.Context, said reached, callID string) (refs []agentsession.EntryRef, refused []json.RawMessage) {
	asked := map[string]*agentsession.Session{}
	for _, raw := range said.Origins {
		var o struct {
			Session string `json:"session"`
			Entry   string `json:"entry"`
		}
		ok := decodeStrict(raw, &o) == nil && o.Entry != ""
		if ok {
			child, read := asked[o.Session]
			if !read {
				child = w.asked(ctx, o.Session, said, callID)
				asked[o.Session] = child
			}
			ok = child != nil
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

// triggerA2A is the kind of the trigger front/a2a puts on a caller's message,
// whose members "session" and "call" it keeps only of a connection the host
// made itself (its WithOrigins).
const triggerA2A = "a2a"

// asked returns the session id when it is the one that answered said, the
// record of the call callID, and nil otherwise: a spawn link on the path names
// it, and it holds an input that says this session sent it, by that very call
// or by one whose link on the path is to the URL and the task of said. The URL
// is the harness's own word; the task is the agent's, and proves nothing alone.
func (w *writer) asked(ctx context.Context, id string, said reached, callID string) *agentsession.Session {
	if !w.spawns[id] {
		return nil
	}
	child, err := w.rec.peek(context.WithoutCancel(ctx), id)
	if err != nil || child == nil {
		return nil
	}
	for _, e := range child.Entries() {
		in, ok := e.(*agentsession.ItemEntry)
		if !ok || in.Source == nil || in.Source.Kind != triggerA2A || triggerMember(in.Source, "session") != w.id {
			continue
		}
		if call := triggerMember(in.Source, "call"); call != "" && (call == callID || w.calleeAt(said.URL, said.Task, call) != nil) {
			return child
		}
	}
	return nil
}

// triggerMember is a member of a trigger that is a string, "" for none.
func triggerMember(t *agentsession.Trigger, name string) (s string) {
	_ = json.Unmarshal(t.Unknown[name], &s)
	return s
}

// words is what a record says of the agent whose words an output or an event
// gives.
type words struct {
	// refs are the entries of the agent's own session they were written in,
	// for the item's parents.
	refs []agentsession.EntryRef
	// link is the link of the agent, for the item's from_link, nil when the
	// path holds none.
	link *agentsession.LinkEntry
}

// calleeMember is the member of an input's trigger that names the callee whose
// words the input holds, by the url and the task of its link: the recorder puts
// it there, so an input owed across a restart names the link too.
const calleeMember = "callee"

// calleeName is the value of a [calleeMember].
type calleeName struct {
	URL  string `json:"url"`
	Task string `json:"task"`
}

// converge keeps said for the output of the call callID that comes next: by
// session, since a writer made for one record is dropped after it. The link of
// the call itself is none for its output, which a reader finds by the call.
func (w *writer) converge(callID string, said words) {
	if said.link != nil && said.link.CallID == callID {
		said.link = nil
	}
	if len(said.refs) == 0 && said.link == nil || callID == "" {
		return
	}
	if w.rec.converging == nil {
		w.rec.converging = map[[2]string]words{}
	}
	at := [2]string{w.id, callID}
	kept := w.rec.converging[at]
	for _, r := range said.refs {
		if !slices.Contains(kept.refs, r) {
			kept.refs = append(kept.refs, r)
		}
	}
	if said.link != nil {
		kept.link = said.link
	}
	w.rec.converging[at] = kept
}

// converged takes what [writer.converge] keeps for item, an output that
// carries what its call returned: not an interim one, whose task may have
// ended before it is written.
func (w *writer) converged(item openresponses.Item) words {
	out, ok := item.(*openresponses.FunctionCallOutput)
	if !ok {
		return words{}
	}
	if _, interim := agentsession.InterimOf(out); interim {
		return words{}
	}
	at := [2]string{w.id, out.CallID}
	said := w.rec.converging[at]
	delete(w.rec.converging, at)
	return said
}

// arrived sets in.parents and the [calleeMember] of its trigger, for an input
// about to be written as queued: what a late output's call was told of whose
// words it returned, or, for an event, what the emitter's record says, which is
// written as a record of the emitting call, or for a watched source's of the
// call it tells of, and taken off the trigger.
func (w *writer) arrived(ctx context.Context, in *inboxItem) error {
	said := w.converged(in.item)
	in.parents = append(in.parents, said.refs...)
	if in.trigger == nil {
		return nil
	}
	if raw, ok := in.trigger.Unknown[eventRecordMember]; ok && (in.trigger.Kind == agentturn.TriggerToolEvent || in.trigger.Kind == agentturn.TriggerSourceEvent) {
		in.trigger = in.trigger.Clone()
		delete(in.trigger.Unknown, eventRecordMember)
		var err error
		if said, err = w.told(ctx, in.trigger, raw); err != nil {
			return err
		}
		in.parents = append(in.parents, said.refs...)
	}
	if said.link == nil {
		return nil
	}
	in.trigger = in.trigger.Clone()
	return in.trigger.SetMember(calleeMember, calleeName{URL: said.link.URL, Task: said.link.Task})
}

// told writes the emitter's record of an event that arrived under by, and
// returns what it says of the event's words.
func (w *writer) told(ctx context.Context, by *agentsession.Trigger, raw json.RawMessage) (words, error) {
	var rec struct {
		NS   string          `json:"ns"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(raw, &rec) != nil || rec.NS == "" {
		return words{}, nil
	}
	callID, own := w.toldOf(rec.NS, rec.Data), true
	if by.Kind == agentturn.TriggerToolEvent {
		callID = w.heldCall(by.Ref)
		own = callID == by.Ref
	}
	_, said, err := w.record(ctx, rec.NS, rec.Data, callID, own)
	return said, err
}

// toldOf is the call a watched source's record is of, "" for none: a source
// names no call, so it is the latest with a link on the path to the URL and the
// task the record names. A source says only whose words an event gives: a
// record of a callee or a cancel is of no call.
func (w *writer) toldOf(ns string, raw json.RawMessage) string {
	said, ok := readReached(ns, raw)
	if !ok || said.Relation != "" || said.Cancel != "" {
		return ""
	}
	l := w.calleeAt(said.URL, said.Task, "")
	if l == nil {
		return ""
	}
	return w.heldCall(l.CallID)
}
