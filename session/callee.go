package session

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
)

// The namespaces of the records that say which agent a call reached over
// A2A, which the recorder writes as link entries of the call rather than
// as custom entries, for the tools [WithCalleeTools] names. The recorder
// reads the JSON the records are documented to carry, so this module
// imports none of their writers, nor an A2A library: tools/a2a writes
// the first two through agenttool.WriteRecord while a call runs, the
// callee it reached and the cancel it sent it, and a2a-mcp puts the
// third beside a tool's result, or the end of its task.
const (
	a2aCalleeNS  = "agentturn:a2a_callee"
	a2aCancelNS  = "agentturn:a2a_cancel"
	a2aReachedNS = "a2a-mcp:reached"
)

// reached is the JSON of a record in one of those namespaces. An
// [a2aCancelNS] one names no relation and no cancel: it is a cancel.
type reached struct {
	URL      string `json:"url,omitempty"`
	Task     string `json:"task,omitempty"`
	Context  string `json:"context,omitempty"`
	Relation string `json:"relation,omitempty"`
	Cancel   string `json:"cancel,omitempty"`
	// Origins say where the agent wrote the words the call, or its event,
	// gives of it, by the agent's word ([writer.verified]).
	Origins []json.RawMessage `json:"origins,omitempty"`
}

// readReached reads a record that says which agent a call reached, false
// for one of another namespace, and for one that does not decode or
// carries a member the link has no place for.
func readReached(ns string, raw json.RawMessage) (reached, bool) {
	var c reached
	switch ns {
	case a2aCalleeNS, a2aCancelNS, a2aReachedNS:
	default:
		return c, false
	}
	if decodeStrict(raw, &c) != nil {
		return c, false
	}
	if ns == a2aCancelNS {
		c.Cancel = agentsession.CancelSent
	}
	return c, true
}

// WithCalleeTools names the tools whose word the recorder takes for
// which agent a call reached: the names the model calls them by. A
// record of a callee or a cancel (tools/a2a's Callee and CancelSent,
// a2a-mcp's Reached) that a call of one of them wrote becomes a link
// entry of the call; from any other tool it stays a custom entry. The
// default is none. A record's namespace is no proof of who wrote it: any
// MCP server may send one of any namespace, and a link says of a session
// where its work was done. So a host names the tools it runs itself or
// knows to be what they say. It is no permission, and the tool runs
// whether or not it is named.
func WithCalleeTools(names ...string) Option {
	return func(r *Recorder) {
		if r.calleeTools == nil {
			r.calleeTools = map[string]bool{}
		}
		for _, n := range names {
			r.calleeTools[n] = true
		}
	}
}

// record writes a record a tool wrote for the call callID, "" for none
// the session holds: a callee record as the call's subsession or peer
// link, a cancel record as the cancel notice naming the link of the
// callee it was sent to, and any other record, or one of those the
// recorder cannot write as a link, as a custom entry in its namespace.
// own says the record was written by the call callID itself, not by a
// call its tool made through agentturn.Invoke, whose callee is that
// nested call's: a link would read as the callee having answered the
// call the session holds, which the record does not say. A record is
// never dropped: one of a tool [WithCalleeTools] does not name, one that
// does not decode, carries a member the link
// has no place for, names a relation the format has no link for, names
// no URL or no call, or was a nested call's, and a cancel whose
// callee's link is not on the path, is the custom entry it was before
// the recorder knew these namespaces.
//
// said is what the record says of the entry that carries the agent's words.
// A record that has no relation, so of a call or an event that gave the agent
// no work of its own, is of the link to its URL and task, and one that says
// nothing else is not written, since the entry names the link: id is then
// empty. An origin that is not verified ([writer.verified]) stays in a custom
// entry of the call, of a2a-mcp's namespace and shape with no relation and no
// cancel.
func (w *writer) record(ctx context.Context, ns string, raw json.RawMessage, callID string, own bool) (id string, about words, err error) {
	said, ok := reached{}, false
	if c := w.calls[callID]; own && c != nil && w.rec.calleeTools[c.name] {
		said, ok = readReached(ns, raw)
	}
	if ok && said.Relation == "" {
		about.link = w.calleeOf(said.URL, said.Task, callID)
	}
	bare := ok && said.Relation == "" && said.Cancel == "" && (len(said.Origins) > 0 || about.link != nil)
	l := w.calleeLink(ns, said, callID)
	if !ok || l == nil && !bare {
		id, err = w.append(ctx, &agentsession.CustomEntry{NS: ns, Data: raw, CallID: callID})
		return id, words{}, err
	}
	if l != nil {
		id, err = w.append(ctx, l)
		// The store holds a link to the rules a writer is held to,
		// which calleeLink checks first; one it refuses all the same
		// is written as the record it came from.
		if errors.Is(err, agentsession.ErrCalleeLink) {
			id, err = w.append(ctx, &agentsession.CustomEntry{NS: ns, Data: raw, CallID: callID})
			return id, words{}, err
		}
		if err != nil {
			return "", words{}, err
		}
		w.noteCallee(l, id)
	}
	refs, refused := w.verified(ctx, said, callID)
	about.refs = refs
	if len(refused) == 0 {
		return id, about, nil
	}
	left, err := json.Marshal(reached{URL: said.URL, Task: said.Task, Context: said.Context, Origins: refused})
	if err != nil {
		return id, about, err
	}
	at, err := w.append(ctx, &agentsession.CustomEntry{NS: a2aReachedNS, Data: left, CallID: callID})
	if id == "" {
		id = at
	}
	return id, about, err
}

// calleeLink is the link entry a callee or cancel record c, of ns, of the
// call callID is written as, or nil for a record that stays a custom entry.
func (w *writer) calleeLink(ns string, c reached, callID string) *agentsession.LinkEntry {
	switch {
	case c.Cancel == agentsession.CancelSent && c.Relation == "" && c.Task != "":
		// The latest link of the call to the task, a call dispatched
		// again after a restart reaching the same task included. A cancel
		// may be a call of its own, as a2a-mcp's agent_cancel is: it then
		// names the latest link of any call to the task.
		l := w.calleeAt(c.URL, c.Task, callID)
		if ns == a2aReachedNS {
			l = w.calleeOf(c.URL, c.Task, callID)
		}
		if l != nil {
			return agentsession.NewCancelSentLink(l)
		}
	case c.Cancel == "" && c.URL != "":
		// A callee with no URL is one the tool could not say where it
		// sent to; the format names a callee in another system by it.
		callee := agentsession.Callee{URL: c.URL, Task: c.Task, Context: c.Context}
		switch c.Relation {
		case "subsession":
			return agentsession.NewCalleeSubsessionLink(callID, callee)
		case "peer":
			return agentsession.NewPeerLink(callID, callee)
		}
	}
	return nil
}

// calleeAt is the latest link on the path to the task at url, of the call
// callID, "" for any call's, and nil for none.
func (w *writer) calleeAt(url, task, callID string) *agentsession.LinkEntry {
	if url == "" || task == "" {
		return nil
	}
	for _, l := range slices.Backward(w.callees) {
		if l.URL == url && l.Task == task && (callID == "" || l.CallID == callID) {
			return l
		}
	}
	return nil
}

// calleeOf is the link on the path to the task at url: the call callID's own,
// or else the latest of any call, nil for none.
func (w *writer) calleeOf(url, task, callID string) *agentsession.LinkEntry {
	if l := w.calleeAt(url, task, callID); l != nil {
		return l
	}
	return w.calleeAt(url, task, "")
}

// fromLink is the from_link of an item that arrived under source, "" for
// none: the link of the callee source names in its [calleeMember]; or, when
// source is an agentturn.TriggerCallee trigger, the latest peer link on the
// path of the call it names, to the task it names when it names one. A cancel
// notice, which from_link never names, w.callees does not hold.
func (w *writer) fromLink(source *agentsession.Trigger) string {
	if source == nil {
		return ""
	}
	if raw, ok := source.Unknown[calleeMember]; ok {
		var of calleeName
		if json.Unmarshal(raw, &of) != nil {
			return ""
		}
		if l := w.calleeOf(of.URL, of.Task, source.Ref); l != nil {
			return l.ID
		}
		return ""
	}
	if source.Kind != agentturn.TriggerCallee || source.Ref == "" {
		return ""
	}
	var task string
	if raw, ok := source.Unknown["task"]; ok && json.Unmarshal(raw, &task) != nil {
		// A task member that is not a string names no task this
		// writer linked.
		return ""
	}
	for i := len(w.callees) - 1; i >= 0; i-- {
		l := w.callees[i]
		if l.Rel == agentsession.RelPeer && l.CallID == source.Ref && (task == "" || l.Task == task) {
			return l.ID
		}
	}
	return ""
}

// decodeStrict decodes raw, a single JSON value, into v, refusing a
// member v has no field for: a record whose JSON says more than the
// link can carry, from a writer newer than this recorder, stays the
// custom entry that keeps all of it.
func decodeStrict(raw json.RawMessage, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("session: trailing data after the record")
	}
	return nil
}

// noteCallee keeps what the writer must know of a callee link or a
// cancel notice it appended as id: the link, for a later notice to
// name, or that the link the notice names was asked to stop.
func (w *writer) noteCallee(l *agentsession.LinkEntry, id string) {
	if l.Cancel != "" {
		w.cancelled[l.Target] = true
		return
	}
	w.callees = append(w.callees, calleeCopy(l, id))
}

// calleeElsewhere reports whether l names a callee in another system,
// reached over a protocol such as A2A: a subsession or peer link
// carrying a URL, and not a cancel notice. Such a link names no child
// session of this store, even when its Session is set.
func calleeElsewhere(l *agentsession.LinkEntry) bool {
	return (l.Rel == agentsession.RelSubsession || l.Rel == agentsession.RelPeer) && l.URL != "" && l.Cancel == ""
}

// calleeCopy is the callee link l names, with id as its entry ID, the
// members the library does not define included: what the writer keeps
// of a link it appended, the entry itself being the store's once
// appended, and what a link copied onto another branch is built from.
// A target or cancel member, which a callee link does not carry, is
// left behind, and so is a redacted member: the copy is appended
// natively, and l may be a redacted session's entry, whose member
// agentsession keeps in Unknown when it was read under a minor before
// 0.13 or is in a form the format does not define.
func calleeCopy(l *agentsession.LinkEntry, id string) *agentsession.LinkEntry {
	c := &agentsession.LinkEntry{Rel: l.Rel, Session: l.Session, CallID: l.CallID, URL: l.URL, Task: l.Task, Context: l.Context}
	c.ID = id
	if len(l.Unknown) > 0 {
		c.Unknown = maps.Clone(l.Unknown)
		delete(c.Unknown, "target")
		delete(c.Unknown, "cancel")
		_ = agentsession.ClearRedacted(c) // fails only on a nil entry
	}
	return c
}

// sameCallee reports whether a and b name the same callee of the same
// call: a copy of the other.
func sameCallee(a, b *agentsession.LinkEntry) bool {
	return a.Rel == b.Rel && a.Session == b.Session && a.CallID == b.CallID && a.URL == b.URL && a.Task == b.Task && a.Context == b.Context
}

// calleesOf returns the callee links in another system on path, in
// order, for a cancel notice written later on it to name, and the IDs
// of those a cancel notice on path names.
func calleesOf(path []agentsession.Entry) ([]*agentsession.LinkEntry, map[string]bool) {
	var out []*agentsession.LinkEntry
	cancelled := map[string]bool{}
	for _, e := range path {
		l, ok := e.(*agentsession.LinkEntry)
		switch {
		case !ok:
		case calleeElsewhere(l):
			out = append(out, l)
		case l.Cancel != "" && l.Target != "":
			cancelled[l.Target] = true
		}
	}
	return out, cancelled
}

// calleesAt returns the callee links in another system of the call
// callID that the path to entry, the call's output on a branch, holds
// for the dispatch the output follows, with whether a cancel notice on
// that path names each: the callees whose work that output is.
func calleesAt(s *agentsession.Session, entry, dispatch, callID string) []agentsession.CalleeLink {
	var out []agentsession.CalleeLink
	for _, c := range agentsession.Callees(s.Path(entry)) {
		if c.CallID == callID && c.URL != "" && c.Dispatch == dispatch {
			out = append(out, c)
		}
	}
	return out
}

// copyCallees writes the callee links of the call callID that another
// branch holds onto this one, each whole, and after each one a cancel
// notice named, a notice of its own naming the copy: a notice's target
// is an entry ID, which the copy does not share with the link it
// copies. It writes only what this path lacks, so a copy an earlier
// attempt cut short, by a failed append or a crash before the answer,
// is finished rather than written twice: the call has no dispatch on
// this path, so a callee link of it here is such a copy, and is kept,
// with the notice it is owed written if it has none.
func (w *writer) copyCallees(ctx context.Context, callID string, links []agentsession.CalleeLink) error {
	used := map[*agentsession.LinkEntry]bool{}
	for _, c := range links {
		var l *agentsession.LinkEntry
		for _, have := range w.callees {
			if have.CallID == callID && !used[have] && sameCallee(have, c.LinkEntry) {
				l = have
				break
			}
		}
		if l == nil {
			cp := calleeCopy(c.LinkEntry, "")
			id, err := w.append(ctx, cp)
			if err != nil {
				return err
			}
			w.noteCallee(cp, id)
			l = w.callees[len(w.callees)-1]
		}
		used[l] = true
		if !c.Cancelled || w.cancelled[l.ID] {
			continue
		}
		n := agentsession.NewCancelSentLink(l)
		id, err := w.append(ctx, n)
		if err != nil {
			return err
		}
		w.noteCallee(n, id)
	}
	return nil
}
