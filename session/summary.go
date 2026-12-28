package session

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn/compact"
	"github.com/ChristopherDavenport/openresponses"
)

// This file holds the request of a summary (agentsession RFC 0001, format
// 0.28): what a compaction records of the model call that wrote it.

// summaryRequest is the request f's summary answers, for a compaction that
// keeps the writer's items from split on: its settings, what it left out or
// replaced of the context it folds, and the items it held after that
// context. It carries a hash only when the session's path rebuilds the
// request that was sent. It writes the presentations the adapter reported
// before it returns, so they stand before the compaction. nil for a fold
// that names no request.
func (w *writer) summaryRequest(ctx context.Context, f compact.Fold, split int) (*agentsession.SummaryRequest, error) {
	if f.Request == nil {
		return nil, nil
	}
	req := Canonical(*f.Request)
	settings := req
	settings.Input = nil
	cfg, err := agentsession.ConfigFromRequest(settings)
	if err != nil {
		return nil, fmt.Errorf("session: fold request: %w", err)
	}
	out := &agentsession.SummaryRequest{Config: agentsession.Settings{}.Apply(cfg)}
	n := max(len(req.Input)-f.Added, 0)
	for _, item := range req.Input[n:] {
		if item, err = w.sidecar(ctx, item); err != nil {
			return nil, err
		}
		out.Items = append(out.Items, item)
	}

	// The setting in force on the path does not apply to this request, so
	// all it left out or replaced is said again, from no setting.
	sent := newSentInput(req.Input)
	folded := &sentInput{items: sent.items[:n], canon: sent.canon[:n], enc: sent.enc[:n]}
	omit, rebuilt, ok := w.describeOver(folded, req.Model, agentsession.Omit{}, split)
	ids := w.entryIDs(rebuilt)
	if !ok {
		omit, ids = w.notSent(folded, req.Model, split)
		rebuilt, _ = w.rebuild(req.Model, omit, split)
	}
	out.Config.Omit = omit
	if err := w.present(ctx, f.Presented, f.ResponseID, ids, req.Input); err != nil {
		return nil, err
	}

	if k := w.unsaid(f, req.Input[:n], ids); k >= 0 {
		slog.Warn("session: a fold's request has no hash: a server's compaction does not say in what form it was sent an event, and no presentation in force does", "session", w.id, "response", f.ResponseID, "index", k)
		return out, nil
	}

	hash, err := w.hashOf(req, sent)
	if err != nil {
		return nil, err
	}
	// A store that keeps the sessions it has open, as jsonl, cas and sqlite
	// do, gives the one being written and reads nothing, where [Recorder.peek]
	// would read it again. One that keeps none reads it on every fold.
	s, err := w.rec.store.Open(ctx, w.id)
	if err != nil {
		return nil, fmt.Errorf("session: open for fold: %w", err)
	}
	reader, err := s.SummaryHashFor("", &agentsession.CompactionEntry{FirstKept: w.items[split], Request: out})
	if err == nil && reader == hash {
		out.RequestHash = hash
		return out, nil
	}
	have, want := make(openresponses.Items, n), make(openresponses.Items, len(rebuilt))
	for k := range have {
		have[k] = w.recordForm(req.Input[k])
	}
	for k, r := range rebuilt {
		want[k] = r.item
	}
	why := divergence(have, want)
	slog.Warn("session: a fold's request has no hash: the path does not rebuild it", "session", w.id, "response", f.ResponseID, "index", why.Index, "sent", why.Sent, "recorded", why.Recorded, "error", err)
	return out, nil
}

// unsaid is the first position of a server's compaction's input that holds
// an event nothing says the form of, -1 for none: no provider takes an event
// as it is, and the answer of a compaction endpoint has no place to say what
// was sent, so a presentation in force has to. Any other fold's adapter says.
func (w *writer) unsaid(f compact.Fold, input openresponses.Items, ids []string) int {
	if f.Added > 0 {
		return -1
	}
	for k, item := range input {
		if t := item.ItemType(); t != agenttool.EventItemType && t != agenttool.EventGapItemType {
			continue
		}
		if !slices.ContainsFunc(w.forced, func(p *forcedPresentation) bool { return slices.Contains(p.entry.Of, ids[k]) }) {
			return k
		}
	}
	return -1
}

// notSent is, for a fold's context that omit cannot describe, the omit
// setting that lists every item entry before end the context does not hold
// as the entry does, one that was rewritten too, so none reads as sent when
// it was not; and the entry each item stands for.
func (w *writer) notSent(sent *sentInput, model string, end int) (agentsession.Omit, []string) {
	held, _ := w.rebuild(model, agentsession.Omit{}, end)
	ids := w.align(sent, held)
	at := make(map[string]int, len(ids))
	for k, id := range ids {
		at[id] = k
	}
	var omit agentsession.Omit
	for m, id := range w.entryIDs(held) {
		if k, ok := at[id]; id != "" && (!ok || !w.same(sent, k, held[m])) {
			omit.Items = append(omit.Items, id)
		}
	}
	return omit, ids
}
