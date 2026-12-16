package a2a

import (
	"errors"
	"testing"

	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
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
}

// TestAnswerTextSeparatesMessages: the answer a call returns, built from
// the task's artifacts, keeps separate assistant messages apart with a
// blank line, as progress does, and reads "now\n\ndone", not "nowdone";
// the chunks of one artifact are as they were. The final message and the
// status message still take precedence, and every use of the text, a
// completed result, an input-required question, a failure, a rejection's
// refusal and Answer, reads the joined text.
func TestAnswerTextSeparatesMessages(t *testing.T) {
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "ctx"}
	arts := []*a2a.Artifact{
		{ID: "a", Parts: a2a.ContentParts{a2a.TextPart{Text: "no"}, a2a.TextPart{Text: "w"}}},
		{ID: "empty"},
		{ID: "b", Parts: a2a.ContentParts{a2a.TextPart{Text: "done"}}},
	}
	status := func(text string) *a2a.Message {
		return a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: text})
	}
	const joined = "now\n\ndone"
	var out outcome
	out.artifacts = arts
	if got := out.artifactText(); got != joined {
		t.Errorf("artifactText = %q, want %q", got, joined)
	}
	if got := out.text(); got != joined {
		t.Errorf("text = %q, want %q", got, joined)
	}
	out.status = status("the status")
	if got := out.text(); got != "the status" {
		t.Errorf("text with a status message = %q, want the status message first", got)
	}
	if got := Answer(&a2a.Task{ID: "t1", Artifacts: arts}).Text; got != joined {
		t.Errorf("Answer = %q, want %q", got, joined)
	}

	for _, tc := range []struct {
		name  string
		state a2a.TaskState
		msg   *a2a.Message
		check func(t *testing.T, res string, err error)
	}{
		{"completed", a2a.TaskStateCompleted, nil, func(t *testing.T, res string, err error) {
			if err != nil || res != joined {
				t.Errorf("result = %q, %v; want %q", res, err, joined)
			}
		}},
		{"input required", a2a.TaskStateInputRequired, nil, func(t *testing.T, _ string, err error) {
			var ire *InputRequiredError
			if !errors.As(err, &ire) || ire.Message != joined {
				t.Errorf("err = %v, want an input-required question %q", err, joined)
			}
		}},
		{"failed", a2a.TaskStateFailed, nil, func(t *testing.T, _ string, err error) {
			if err == nil || err.Error() != "the agent's task failed: "+joined {
				t.Errorf("err = %v", err)
			}
		}},
		{"rejected by a content filter", a2a.TaskStateRejected, status(fronta2a.FilteredText), func(t *testing.T, _ string, err error) {
			if err == nil || err.Error() != "the agent rejected the task: "+fronta2a.FilteredText+": "+joined {
				t.Errorf("err = %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := outcome{taskID: "t1", contextID: "ctx", state: tc.state, status: tc.msg, artifacts: arts}
			res, err := o.result()
			tc.check(t, res.Output.Text, err)
		})
	}
}
