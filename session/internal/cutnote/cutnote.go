// Package cutnote lets session/a2arecord, which builds a transcript of its
// own from a session's record, say what package session says of a response
// that was cut off.
package cutnote

import (
	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
)

// Of returns the note the session owes the calls of a cut response, false
// for none. Package session sets it, so importing that package is enough.
var Of func(*agentsession.Session) (agentturn.Note, bool)
