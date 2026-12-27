package session

import (
	"context"
	"log/slog"
	"slices"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/openresponses"
)

// This file holds the presentations: what an adapter sent in place of
// items of a request, which agentsession RFC 0001 (format 0.26) writes
// as a presentation entry naming the item entries it stands for.
//
// The recorder writes the ones a response reports, before that
// response's entry, and hands the ones in force on the path back with
// each request ([Recorder.PresentRequest]), so an item once presented is
// sent the same way on every later request, and a provider's cache of
// the prefix holds. A presentation is a record entry: it is not applied
// in the context the path builds and is outside the request hash.

// PresentRequest is the recorder's [agentturn.Config.PresentRequest]: it
// puts on req the presentations in force on the session's path, as
// [openresponses.WithPresentations], with the positions their entries
// stand at in req.Input, the request about to be sent. One whose
// entries are not all in the input, because they were left out,
// compacted or quarantined, is not handed back, and a request with none
// to hand back carries no such member. It does not change req.Input,
// and takes the entry each position stands for from the same matching
// of the input against the path that gives the request its hash, so the
// request hashes as it would without them. A host that records sets
// cfg.PresentRequest to it, as it sets cfg.RedeliverLate to
// [Recorder.Redeliver].
func (r *Recorder) PresentRequest(ctx context.Context, req *openresponses.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// The writer of the run on the context: a child's request is matched
	// against the child's path, as the recorder's other hooks do.
	r.writerOf(ctx).presentRequest(req)
}

// presentRequest is [Recorder.PresentRequest] for the writer.
func (w *writer) presentRequest(req *openresponses.Request) {
	if len(w.forced) == 0 {
		if _, ok := req.Extra[openresponses.MemberPresentations]; ok {
			*req = openresponses.WithPresentations(*req, nil)
		}
		return
	}
	res, err := w.hashedOnce(Canonical(*req))
	if res.ids == nil {
		if err != nil {
			slog.Warn("session: presentations not handed back: the request cannot be matched to the path", "session", w.id, "error", err)
		}
		*req = openresponses.WithPresentations(*req, nil)
		return
	}
	at := make(map[string]int, len(res.ids))
	for k, id := range res.ids {
		if id != "" {
			at[id] = k
		}
	}
	var handed []openresponses.Presentation
	for _, f := range w.forced {
		of := make([]int, 0, len(f.entry.Of))
		for _, id := range f.entry.Of {
			k, ok := at[id]
			if !ok {
				of = nil
				break
			}
			of = append(of, k)
		}
		if len(of) == 0 {
			continue
		}
		slices.Sort(of)
		handed = append(handed, openresponses.Presentation{Of: of, Items: f.items, By: f.entry.By})
	}
	slices.SortFunc(handed, func(a, b openresponses.Presentation) int { return a.Of[0] - b.Of[0] })
	*req = openresponses.WithPresentations(*req, handed)
}

// recordPresentations writes the presentations resp reports, each as a
// presentation entry naming the item entries the positions it names
// stand for in the request that was sent. One whose positions are not
// all item entries of the path, or that names no maker, is not written
// and is logged: the run goes on. One the same as the one in force for
// its entries, the same entries, items and maker, is not written again.
func (w *writer) recordPresentations(ctx context.Context, resp *openresponses.Response) error {
	made, err := openresponses.ResponsePresentations(resp)
	if err != nil {
		slog.Warn("session: presentations not recorded: the response's member is malformed", "session", w.id, "response", resp.ID, "error", err)
		return nil
	}
	return w.present(ctx, made, resp.ID, w.sentIDs, w.sentItems)
}

// present writes the presentations made of a request whose input is sent
// and whose positions stand for the item entries ids, as
// [writer.recordPresentations] says.
func (w *writer) present(ctx context.Context, made []openresponses.Presentation, responseID string, ids []string, sent openresponses.Items) error {
	for _, p := range made {
		of, ok := entriesOf(p, ids)
		if !ok {
			if unmappedAreLate(p, ids, sent) {
				// A late output a compaction pinned a copy of: no
				// entry of the path stands at its position, and it is
				// so on every response that follows.
				slog.Debug("session: presentation not recorded: it names a late output no entry of the path stands for", "session", w.id, "response", responseID, "by", p.By, "of", p.Of)
				continue
			}
			slog.Warn("session: presentation not recorded: it names a position that is no item entry of the path", "session", w.id, "response", responseID, "by", p.By, "of", p.Of)
			continue
		}
		if w.inForce(of, p) {
			continue
		}
		recorded := make(openresponses.Items, len(p.Items))
		for i, item := range p.Items {
			var err error
			if recorded[i], err = w.sidecar(ctx, item); err != nil {
				return err
			}
		}
		entry := agentsession.NewPresentation(p.By, of, recorded)
		id, err := w.append(ctx, entry)
		if err != nil {
			return err
		}
		entry.ID = id
		w.force(entry, p.Items)
	}
	return nil
}

// entriesOf is the item entries the positions of p stand for in a request
// whose positions stand for ids, and false when one stands for none.
func entriesOf(p openresponses.Presentation, ids []string) ([]string, bool) {
	if p.By == "" || len(p.Of) == 0 {
		return nil, false
	}
	of := make([]string, 0, len(p.Of))
	for _, k := range p.Of {
		if k < 0 || k >= len(ids) || ids[k] == "" || slices.Contains(of, ids[k]) {
			return nil, false
		}
		of = append(of, ids[k])
	}
	return of, true
}

// unmappedAreLate reports whether every position of p that stands for no
// entry holds a late output, and p names one such position at least.
func unmappedAreLate(p openresponses.Presentation, ids []string, sent openresponses.Items) bool {
	any := false
	for _, k := range p.Of {
		if k < 0 || k >= len(ids) || k >= len(sent) {
			return false
		}
		if ids[k] != "" {
			continue
		}
		if _, late := agentsession.LateOf(sent[k]); !late {
			return false
		}
		any = true
	}
	return any
}

// inForce reports whether the presentation in force for the entries of
// is p's: the same entries, maker and items.
func (w *writer) inForce(of []string, p openresponses.Presentation) bool {
	for _, f := range w.forced {
		if slices.Equal(f.entry.Of, of) && f.entry.By == p.By && sameItems(f.items, p.Items) {
			return true
		}
	}
	return false
}

// force puts the presentation entry in force: whichever one in force
// names any of its entries is replaced whole, as the format has it.
func (w *writer) force(entry *agentsession.PresentationEntry, items openresponses.Items) {
	kept := w.forced[:0:0]
	for _, f := range w.forced {
		if !slices.ContainsFunc(f.entry.Of, func(id string) bool { return slices.Contains(entry.Of, id) }) {
			kept = append(kept, f)
		}
	}
	if !entry.Withdraws() {
		kept = append(kept, &forcedPresentation{entry: entry, items: items})
	}
	w.forced = kept
}

// seedPresentations takes the presentations in force on path, the
// session's, with their items as the agent holds them.
func (w *writer) seedPresentations(s *agentsession.Session, path []agentsession.Entry, m *mediaResolver) {
	w.forced, w.hashes = nil, nil
	for _, p := range agentsession.PresentationsInForce(path) {
		items := make(openresponses.Items, len(p.Items))
		for i, item := range p.Items {
			if resolved, err := m.item(s.ID(), item); err == nil {
				item = resolved
			}
			items[i] = item
		}
		w.forced = append(w.forced, &forcedPresentation{entry: p, items: items})
	}
}
