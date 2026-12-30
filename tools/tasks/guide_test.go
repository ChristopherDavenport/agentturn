package tasks

import (
	"strings"
	"testing"
)

// TestStartedSaysWhatTheModelNeeds checks the guidance names the work
// and the task, says the result arrives by itself, says not to poll,
// says that ending the turn is how to wait, and names the task tools,
// which a real model needed in order not to poll. It names no tool to
// wait with: there is none.
func TestStartedSaysWhatTheModelNeeds(t *testing.T) {
	got := Started("Background process [3]", "task-abc")
	for _, want := range []string{
		"Background process [3] is running as task task-abc.",
		"comes to you by itself",
		"do not poll it",
		"end your turn: that is how you wait",
		"wakes you",
		OutputTool, CancelTool,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Started lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "task_wait") {
		t.Errorf("Started names a tool to wait with:\n%s", got)
	}
}

// TestOutputDescSaysWhenThereIsOutput checks task_output's description
// says output is that of a running task, and an ended one's is its result.
func TestOutputDescSaysWhenThereIsOutput(t *testing.T) {
	for _, want := range []string{"Read a running task's new output", "status message when it has none to read", "An ended task's output is its result, which comes to you by itself."} {
		if !strings.Contains(OutputDesc, want) {
			t.Errorf("task_output's description lacks %q: %s", want, OutputDesc)
		}
	}
}

// TestDescriptionsSayResultsArrive checks every task tool says results
// arrive by themselves and not to call it in a loop.
func TestDescriptionsSayResultsArrive(t *testing.T) {
	for name, desc := range map[string]string{
		ListTool: ListDesc, OutputTool: OutputDesc, CancelTool: CancelDesc,
	} {
		for _, want := range []string{"arrive by themselves", "to wait for one, end your turn", "Never call it in a loop"} {
			if !strings.Contains(desc, want) {
				t.Errorf("%s's description lacks %q", name, want)
			}
		}
	}
}
