package a2a

import (
	"testing"

	"github.com/a2aproject/a2a-go/a2a"
)

// TestProgressSeparatesMessages: the text of separate assistant
// messages, separate artifacts, is joined with a blank line, as the
// in-process child agent joins its messages; the chunks of one artifact
// are joined as they are, whether they arrive one by one or a
// replacement rebuilds the text.
func TestProgressSeparatesMessages(t *testing.T) {
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "ctx"}
	artifact := func(id, text string, appendTo bool) *a2a.TaskArtifactUpdateEvent {
		ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: text})
		ev.Artifact.ID = a2a.ArtifactID(id)
		ev.Append = appendTo
		return ev
	}
	for _, tc := range []struct {
		name   string
		events []*a2a.TaskArtifactUpdateEvent
		want   string
	}{
		{"one artifact in chunks", []*a2a.TaskArtifactUpdateEvent{artifact("a", "no", false), artifact("a", "w", true)}, "now"},
		{"two artifacts", []*a2a.TaskArtifactUpdateEvent{artifact("a", "now", false), artifact("b", "done", false)}, "now\n\ndone"},
		{"chunks of the second", []*a2a.TaskArtifactUpdateEvent{artifact("a", "now", false), artifact("b", "do", false), artifact("b", "ne", true)}, "now\n\ndone"},
		{"an empty artifact is no gap", []*a2a.TaskArtifactUpdateEvent{artifact("a", "now", false), artifact("b", "", false), artifact("b", "done", true)}, "now\n\ndone"},
		{"text for an earlier message", []*a2a.TaskArtifactUpdateEvent{artifact("a", "no", false), artifact("b", "done", false), artifact("a", "w", true)}, "now\n\ndone"},
		{"a replaced artifact", []*a2a.TaskArtifactUpdateEvent{artifact("a", "no", false), artifact("b", "done", false), artifact("a", "now", false)}, "now\n\ndone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out outcome
			for _, ev := range tc.events {
				out.absorb(ev)
				_ = out.progress()
			}
			if got := out.progress(); got != tc.want {
				t.Errorf("progress = %q, want %q", got, tc.want)
			}
		})
	}
	// The final result's text is as it was: artifactText joins with
	// nothing, and the call's result is not changed here.
	var out outcome
	out.absorb(artifact("a", "now", false))
	out.absorb(artifact("b", "done", false))
	if got := out.artifactText(); got != "nowdone" {
		t.Errorf("artifactText = %q, want it as before", got)
	}
}
