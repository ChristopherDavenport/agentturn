package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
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
// task's further answers. Its data is a JSON object with the members
// "agent" (the remote agent's name), "task" (the A2A task's ID) and
// "text" (the answer), cut at ReportTextBytes with a line saying how much
// of it is shown. The cut text is delivered nowhere else: the call's final
// result holds the answers that came after the last report, not this one's
// rest, which the agent can be asked for.
//
// A report is a sub-agent's working answer, so the cut is generous. The
// agent's default frame for an event, agentturn.EventItem, shows only
// agentturn.EventPayloadBytes of the event's compact JSON and says where
// it cut, so what the model reads there is the start of a long report; a
// host that frames events itself (agentturn.Config.FrameEvent) can show
// it whole.
const ReportEvent = "agent.report"

// ReportTextBytes is the most text of one report an event carries, cut at
// a character with a line saying so; 16 KiB, which agentturn's default
// event frame shows only the start of (EventPayloadBytes).
const ReportTextBytes = 16 << 10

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
// one message to an artifact, and takes it as reported. The marks are
// byte counts per artifact: text appended to an artifact, or an artifact
// a snapshot adds, is new; one a snapshot replaces with shorter text is
// new whole.
func (o *outcome) sinceReport() string {
	if o.reportedLen == nil {
		o.reportedLen = map[a2a.ArtifactID]int{}
	}
	var pieces []string
	for _, a := range o.artifacts {
		text := partsText(a.Parts)
		from := o.reportedLen[a.ID]
		if from > len(text) {
			from = 0
		}
		for from < len(text) && !utf8.RuneStart(text[from]) {
			from++
		}
		o.reportedLen[a.ID] = len(text)
		if s := strings.TrimSpace(text[from:]); s != "" {
			pieces = append(pieces, s)
		}
	}
	return strings.Join(pieces, "\n\n")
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
	before := maps.Clone(out.reportedLen)
	text := out.sinceReport()
	if text == "" {
		return
	}
	full := len(text)
	if full > ReportTextBytes {
		cut := ReportTextBytes
		for cut > 0 && !utf8.RuneStart(text[cut]) {
			cut--
		}
		text = fmt.Sprintf("%s\n[cut: %d of %d bytes shown; the rest was not delivered and can be asked of the agent]", text[:cut], cut, full)
	}
	data, err := json.Marshal(struct {
		Agent string `json:"agent"`
		Task  string `json:"task"`
		Text  string `json:"text"`
	}{c.remote.agentName(), string(out.taskID), text})
	if err == nil {
		c.reports++
		err = sink.Emit(ctx, agenttool.EventOccurrence{
			ID:   fmt.Sprintf("%s/report/%d", out.taskID, c.reports),
			Name: ReportEvent,
			Time: time.Now(),
			Data: data,
		})
	}
	if err != nil {
		// Nobody was told: the text stays unreported, so the call's final
		// result holds it.
		out.reportedLen = before
	}
}
