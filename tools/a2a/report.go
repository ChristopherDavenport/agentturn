package a2a

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
)

// This file is the call's side of an agent's further answers while its
// task is held (agenttool RFC 0002, Part II). A call that handed the
// held task back has returned with the agent's answer so far; if the
// agent then answers again, because one of the background jobs it started
// ended while another still runs, front/a2a writes a new held status, and
// the answer would otherwise wait for the task to end, which may be never
// (a dev server). Each such status marks the end of a report: the
// assistant text that arrived since the last one is emitted as an event
// on the call's inbox, which the harness keeps open for the task
// (agentturn's Config.Events), so the calling agent reads it at once, and
// an idle one is woken by it as a local task's event wakes it.

// ReportEvent is the name of the event that carries one of a held remote
// task's further answers. Its data is a JSON object, the report whole:
//
//   - "agent": the remote agent's name, "task": the A2A task's ID and
//     "text": the answer since the last report, whole, first in that
//     order, so that the default frame's cut at a fixed size costs the
//     text nothing of what the structure after it adds;
//   - "context_id": the A2A context's ID, when the task named one;
//   - "state": the task's state when the report ended, such as "working";
//   - "message_id": the ID of the held status's message, when it had one;
//   - "artifacts": the artifacts that gained something since the last
//     report, each {"artifact_id", "name" and "description" when it has
//     them, "parts"}. A part is {"kind": "text", "bytes": n}, the count
//     of the text it gave, which "text" holds (the text is carried
//     once), {"kind": "file", "media_type", "name", and "uri" or "bytes":
//     the byte count, never the bytes} or {"kind": "data", "data"} for a
//     structured part, kept as it is. A report records a file part's URI
//     as the peer sent it. An artifact an update replaced, one whose text
//     or parts are no longer what a report carried, is carried again
//     whole;
//   - "text_cut": {"shown_bytes", "of_bytes"}, right after "text", only
//     when the agent takes events of less than the report held
//     (agentturn.Config.EventDataBytes): the text is then cut at a
//     character to fit, and this says how much is shown of how much.
//
// Nothing else of it is cut: what the model is sent is the frame's, which
// agentturn's default frame for an event, agentturn.EventItem, cuts at
// agentturn.EventPayloadBytes, saying where; a host that wants long
// reports read whole sets agentturn.Config.FrameEvent. The A2A status of
// a held task holds no more than its state, message and artifacts: the
// status message's own text and parts are what the task waits on and are
// no answer, so they are not carried; neither are an artifact's
// extensions and metadata, nor the status's timestamp.
const ReportEvent = "agent.report"

// noteHeld applies a held status's message ID: the status is a new one,
// the end of a report, when its ID is not the last one seen.
func (o *outcome) noteHeld(msg *a2a.Message) {
	id := ""
	if msg != nil {
		id = msg.ID
	}
	o.heldNew = id == "" || id != o.heldID
	o.heldID = id
}

// markReported takes everything the outcome holds as reported: the
// boundary the following of a handed-back task starts from.
func (o *outcome) markReported() {
	o.sinceReport()
	o.heldNew = false
	o.partial, o.quiet = true, true
}

// sinceReport returns the text the artifacts gained since the last call,
// one message to an artifact, and takes it as reported, leaving in
// o.gained what each artifact gained, for the report's artifacts. The
// marks are, per artifact, how much text and how many parts that are not
// text a report carried, and a fingerprint of them: text appended to an
// artifact, or an artifact a snapshot adds, is new; one whose carried
// text or parts are no longer what its fingerprint says, because an
// update replaced them (append false) or a snapshot did, is new whole,
// the replacement as long as the original or shorter or not.
func (o *outcome) sinceReport() string {
	if o.reportedLen == nil {
		o.reportedLen = map[a2a.ArtifactID]int{}
	}
	if o.reportedParts == nil {
		o.reportedParts = map[a2a.ArtifactID]int{}
	}
	if o.reportedSig == nil {
		o.reportedSig = map[a2a.ArtifactID]string{}
	}
	var pieces []string
	o.gained = nil
	for _, a := range o.artifacts {
		text := partsText(a.Parts)
		from := o.reportedLen[a.ID]
		if from > len(text) || from > 0 && sigOf([]byte(text[:from])) != o.reportedSig[a.ID+"/text"] {
			from = 0
		}
		for from < len(text) && !utf8.RuneStart(text[from]) {
			from++
		}
		o.reportedLen[a.ID] = len(text)
		o.reportedSig[a.ID+"/text"] = sigOf([]byte(text))
		var parts []map[string]any
		s := strings.TrimSpace(text[from:])
		if s != "" {
			pieces = append(pieces, s)
			// The text itself is the report's text; the part says how
			// much of it this artifact gave.
			parts = append(parts, map[string]any{"kind": "text", "bytes": len(s)})
		}
		// The parts that are not text, the ones this report has not
		// carried.
		var others []map[string]any
		for _, p := range a.Parts {
			if _, isText := p.(a2a.TextPart); !isText {
				others = append(others, reportPart(p))
			}
		}
		seen := o.reportedParts[a.ID]
		if seen > len(others) || seen > 0 && sigOf(jsonOf(others[:seen])) != o.reportedSig[a.ID+"/parts"] {
			seen = 0
		}
		parts = append(parts, others[seen:]...)
		o.reportedParts[a.ID] = len(others)
		o.reportedSig[a.ID+"/parts"] = sigOf(jsonOf(others))
		if len(parts) > 0 {
			art := map[string]any{"artifact_id": string(a.ID), "parts": parts}
			if a.Name != "" {
				art["name"] = a.Name
			}
			if a.Description != "" {
				art["description"] = a.Description
			}
			o.gained = append(o.gained, art)
		}
	}
	return strings.Join(pieces, "\n\n")
}

// sigOf is a short fingerprint of b.
func sigOf(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:8])
}

func jsonOf(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// textCut says a report's text was cut to fit what the agent takes of an
// event: the bytes shown, and the bytes the answer held.
type textCut struct {
	ShownBytes int `json:"shown_bytes"`
	OfBytes    int `json:"of_bytes"`
}

// reportPart is a part that is not text in the form a report carries it:
// a file by its media type, name and uri, or the count of its bytes and
// never the bytes; a structured part as it is.
func reportPart(p a2a.Part) map[string]any {
	switch v := p.(type) {
	case a2a.FilePart:
		out := map[string]any{"kind": "file"}
		switch f := v.File.(type) {
		case a2a.FileURI:
			out["uri"] = f.URI
			setIf(out, "media_type", f.MimeType)
			setIf(out, "name", f.Name)
		case a2a.FileBytes:
			n := len(f.Bytes)
			if raw, err := base64.StdEncoding.DecodeString(f.Bytes); err == nil {
				n = len(raw)
			}
			out["bytes"] = n
			setIf(out, "media_type", f.MimeType)
			setIf(out, "name", f.Name)
		}
		return out
	case a2a.DataPart:
		return map[string]any{"kind": "data", "data": v.Data}
	}
	return map[string]any{"kind": fmt.Sprintf("%T", p)}
}

func setIf(m map[string]any, k, v string) {
	if v != "" {
		m[k] = v
	}
}

// reportHeld is told the outcome has absorbed an event of a task the call
// handed back. A held status that is a new one ends a report: the text
// since the last is emitted on the call's inbox, when the context has
// one and the text is not empty. A failure to emit never fails the
// following, and the text it did not deliver is not taken as reported: it
// is in the task's final result.
//
// A poll sees snapshots, so it can only tell a new held status by its
// message's ID, and it cannot see a status written and followed by another
// before it looked: the answers between are one report. The text it reads
// is the artifacts at the poll, so one that the agent was writing for the
// next report may be split between two.
func (c *callState) reportHeld(ctx context.Context, out *outcome) {
	if (!c.handed && !c.reporting) || !out.heldNew {
		return
	}
	out.heldNew = false
	// From the first report on, the call's final result is what came
	// since the last boundary (outcome.result).
	out.partial = true
	sink, ok := agenttool.EventsFrom(ctx)
	if !ok {
		return
	}
	before, beforeParts, beforeSig := maps.Clone(out.reportedLen), maps.Clone(out.reportedParts), maps.Clone(out.reportedSig)
	text := out.sinceReport()
	if text == "" && len(out.gained) == 0 {
		return
	}
	// agent, task and text come first: the default frame cuts the compact
	// JSON at a fixed size, and what is cut is the end, so the structure
	// after the text costs the text none of it.
	build := func(text string, cut *textCut) ([]byte, error) {
		return json.Marshal(struct {
			Agent     string           `json:"agent"`
			Task      string           `json:"task"`
			Text      string           `json:"text"`
			TextCut   *textCut         `json:"text_cut,omitempty"`
			ContextID string           `json:"context_id,omitempty"`
			State     string           `json:"state,omitempty"`
			MessageID string           `json:"message_id,omitempty"`
			Artifacts []map[string]any `json:"artifacts,omitempty"`
		}{c.remote.agentName(), string(out.taskID), text, cut, out.contextID, string(out.state), out.heldID, out.gained})
	}
	data, err := build(text, nil)
	if err == nil {
		c.reports++
		id := fmt.Sprintf("%s/report/%d", out.taskID, c.reports)
		emit := func(data []byte) error {
			return sink.Emit(ctx, agenttool.EventOccurrence{ID: id, Name: ReportEvent, Time: time.Now(), Data: data})
		}
		err = emit(data)
		var big *agentturn.EventTooLargeError
		if errors.As(err, &big) {
			// The agent takes less than the report holds: the text is cut
			// to fit, and says so, rather than the report being lost. The
			// most text that fits is found by bisection, since JSON
			// escaping makes a byte of text cost more than a byte.
			fits := func(keep int) ([]byte, bool) {
				d, merr := build(text[:keep], &textCut{ShownBytes: keep, OfBytes: len(text)})
				return d, merr == nil && len(d) <= big.Bound
			}
			lo, hi := 0, len(text)
			for lo < hi {
				mid := (lo + hi + 1) / 2
				for mid > lo && !utf8.RuneStart(text[mid]) {
					mid--
				}
				if _, ok := fits(mid); ok && mid > lo {
					lo = mid
				} else {
					hi = max(mid-1, lo)
					if mid == lo {
						break
					}
				}
			}
			if cut, ok := fits(lo); ok {
				err = emit(cut)
			}
		}
	}
	if err != nil {
		// Nobody was told: the text stays unreported, so the call's final
		// result holds it.
		out.reportedLen, out.reportedParts, out.reportedSig = before, beforeParts, beforeSig
	}
}
