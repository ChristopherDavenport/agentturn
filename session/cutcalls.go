package session

import (
	"context"
	"slices"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/session/internal/cutnote"
	"github.com/ChristopherDavenport/openresponses"
)

// cutCallsNote is what the model is told of a response that was cut off
// as it was written: the record holds the calls it had completed and
// cannot say whether there were more. The loop says the same of a
// response cut while its process lives, in the root module's own copy,
// which this one must equal.
const cutCallsNote = "The response that made these calls was cut off as it was being written. It may have asked for more calls than these; no such further call ran. Call again what is still needed."

func init() { cutnote.Of = owedCutNote }

// cutNoteFor returns the note for the response id of path, about the last
// call it made, and false when it made none: a response cut after a
// message and before its first call is not covered, having no call to say
// it behind.
func cutNoteFor(path []agentsession.Entry, id string) (agentturn.Note, bool) {
	for _, e := range slices.Backward(path) {
		responseID := ""
		switch v := e.(type) {
		case *agentsession.ItemEntry:
			responseID = v.ResponseID
		case *agentsession.CustomEntry:
			_, responseID, _ = MarkedItem(v)
		}
		if responseID != id {
			continue
		}
		if call, ok := itemAt(e).(*openresponses.FunctionCall); ok {
			return agentturn.Note{CallID: call.CallID, Mode: agentturn.InputTool, Item: openresponses.DeveloperText(cutCallsNote)}, true
		}
	}
	return agentturn.Note{}, false
}

func isCutNote(n agentturn.Note) bool {
	m, ok := n.Item.(*openresponses.Message)
	return ok && m.Role == openresponses.RoleDeveloper && m.Text() == cutCallsNote
}

// owedCutNote is the note a cut response at s's leaf is owed and the
// transcript does not yet hold: for one no response entry closes, as
// [writer.closeOpenRun] will write it, or else the one already held.
func owedCutNote(s *agentsession.Session) (agentturn.Note, bool) {
	if s.Leaf() == "" {
		return agentturn.Note{}, false
	}
	path := s.Path(s.Leaf())
	if id := unrecordedResponse(path); id != "" {
		return cutNoteFor(path, id)
	}
	held := lastHeldNotes(path)
	if i := slices.IndexFunc(held, isCutNote); i >= 0 {
		return held[i], true
	}
	return agentturn.Note{}, false
}

// unheldCutNote is the note for the cut response id of path, and false when
// it is owed none or the held notes have it already.
func unheldCutNote(path []agentsession.Entry, id string) (agentturn.Note, bool) {
	note, ok := cutNoteFor(path, id)
	if !ok || slices.ContainsFunc(lastHeldNotes(path), func(n agentturn.Note) bool { return isCutNote(n) && n.CallID == note.CallID }) {
		return agentturn.Note{}, false
	}
	return note, true
}

// holdCutNote writes the note for the cut response id of path beside the
// notes already held, unless they hold it.
func (w *writer) holdCutNote(ctx context.Context, path []agentsession.Entry, id string) error {
	note, ok := unheldCutNote(path, id)
	if !ok {
		return nil
	}
	data, err := heldNotesData(append(lastHeldNotes(path), note))
	if err != nil {
		return err
	}
	// The entry names its call where the format has one: a call kept from
	// the model is a custom entry, which it reads as no call.
	callID := note.CallID
	if !slices.ContainsFunc(path, func(e agentsession.Entry) bool {
		it, ok := e.(*agentsession.ItemEntry)
		if !ok {
			return false
		}
		call, ok := it.Item.(*openresponses.FunctionCall)
		return ok && call.CallID == callID
	}) {
		callID = ""
	}
	_, err = w.append(ctx, &agentsession.CustomEntry{NS: HeldNotesNS, Data: data, CallID: callID})
	return err
}
