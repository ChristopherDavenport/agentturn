package agentturn

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// TestAnOutputIsMarkedAnErrorWhenItsResultIs pins that the function call
// output the loop appends carries openresponses.MarkError exactly when
// the tool's result is an error result (agenttool's IsError).
func TestAnOutputIsMarkedAnErrorWhenItsResultIs(t *testing.T) {
	cases := []struct {
		name string
		tool func(context.Context, echoArgs) (agenttool.Result, error)
		want bool
	}{
		{"a Go error", func(context.Context, echoArgs) (agenttool.Result, error) {
			return agenttool.Result{}, errors.New("no such file")
		}, true},
		{"an error result", func(context.Context, echoArgs) (agenttool.Result, error) {
			r := agenttool.Text("it failed")
			r.IsError = true
			return r, nil
		}, true},
		{"a success", func(context.Context, echoArgs) (agenttool.Result, error) { return agenttool.Text("fine"), nil }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{agenttool.New("upper", "", tc.tool)}}
			_, end, err := collect(t, Run(context.Background(), nil, openresponses.Items{openresponses.UserText("x")}, cfg))
			if err != nil {
				t.Fatal(err)
			}
			fco, ok := end.Items[2].(*openresponses.FunctionCallOutput)
			if !ok {
				t.Fatalf("item 2 = %T, want a function_call_output", end.Items[2])
			}
			if got := openresponses.ItemIsError(fco); got != tc.want {
				t.Errorf("is_error = %v on %#v, want %v", got, fco, tc.want)
			}
		})
	}
}

func TestTaskLateOutputIsMarkedAnErrorOnlyForAnErrorResult(t *testing.T) {
	base := LateResult{CallID: "c1", Tool: "slow"}
	cases := []struct {
		name      string
		st        agenttool.TaskState
		status    string
		wantError bool
	}{
		{"completed with an error result", agenttool.TaskState{ID: "t1", Status: agenttool.TaskCompleted, Result: &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "Error: x"}, IsError: true}}, openresponses.LateCompleted, true},
		{"completed", agenttool.TaskState{ID: "t1", Status: agenttool.TaskCompleted, Result: &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "ok"}}}, openresponses.LateCompleted, false},
		{"failed", agenttool.TaskState{ID: "t1", Status: agenttool.TaskFailed, Err: errors.New("broke"), Message: "broke"}, openresponses.LateFailed, false},
		{"cancelled", agenttool.TaskState{ID: "t1", Status: agenttool.TaskCancelled, Message: "no"}, openresponses.LateCancelled, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := base
			res.State = tc.st
			out := LateOutput(res)
			mark, ok := openresponses.ItemLate(out)
			if !ok || mark.Status != tc.status {
				t.Fatalf("late mark = %+v, want %s", mark, tc.status)
			}
			if got := openresponses.ItemIsError(out); got != tc.wantError {
				t.Errorf("is_error = %v, want %v", got, tc.wantError)
			}
			text := lateResultMessage(res).Text()
			if with := strings.Contains(text, ", with an error.]"); with != tc.wantError {
				t.Errorf("frame %q has the error words = %v, want %v", text, with, tc.wantError)
			}
			// The frame the agent builds from the item alone agrees.
			back := (&agentTasks{}).lateResultOf(out, mark, "slow", nil)
			if got := lateResultMessage(back).Text(); got != text {
				t.Errorf("frame from the item %q, want %q", got, text)
			}
		})
	}
}
