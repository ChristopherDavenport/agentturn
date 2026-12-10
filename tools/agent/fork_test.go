package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// sawItems records how many items each request it is sent holds.
type sawItems struct {
	echo.Adapter
	inputs []int
}

func (m *sawItems) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.inputs = append(m.inputs, len(req.Input))
	return m.Adapter.CreateStream(ctx, req, sink)
}

// TestWithForkSeedsEveryCallsChild pins the tool's side of a fork: the
// hook is asked once for a call's child and its options seed the
// agent, so the call's prompt follows what the hook gave; the run is
// not marked a retry; WithTranscript's seed is not given to a fork; a
// hook's error fails the call before any run; and a child WithRecord
// restores is not forked again.
func TestWithForkSeedsEveryCallsChild(t *testing.T) {
	args := json.RawMessage(`{"input":"brief"}`)
	prefix := agentturn.Transcript{openresponses.UserText("earlier"), openresponses.AssistantText("answered")}
	for _, tc := range []struct {
		name string
		// forkErr is the hook's error.
		forkErr error
		// rec is what the record holds of the call's child.
		rec *Record
		key string
		// forked, started and retry are whether the hook was asked,
		// a run started and it was marked a retry; items is how many
		// the child's request held.
		forked, started, retry bool
		items                  int
	}{
		{name: "a first call", forked: true, started: true, items: 3},
		{name: "a keyed call with nothing recorded", key: "k", forked: true, started: true, items: 3},
		{name: "the hook fails", forkErr: errors.New("no anchor"), forked: true},
		{name: "restored from its record", key: "k", started: true, items: 1,
			rec: &Record{RunID: "run_1", Options: []agentturn.Option{agentturn.WithTranscript(agentturn.Transcript{openresponses.UserText("recorded")})}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := &sawItems{}
			cfg := agentturn.Config{Name: "child", Model: model}
			forked, started, retry, seeded := false, false, false, false
			tool := New(cfg,
				WithFork(func(_ context.Context, call agenttool.Call, got agentturn.Config) ([]agentturn.Option, error) {
					forked = true
					if call.ID != "call_1" || got.Name != "child" {
						t.Errorf("the hook was asked for call %q under %q", call.ID, got.Name)
					}
					if tc.forkErr != nil {
						return nil, tc.forkErr
					}
					return []agentturn.Option{agentturn.WithTranscript(prefix)}, nil
				}),
				WithTranscript(func(agentturn.Transcript) agentturn.Transcript {
					seeded = true
					return nil
				}),
				WithRecord(func(context.Context, agenttool.Call, agentturn.Config) (*Record, error) { return tc.rec, nil }),
				WithObserver(func(ctx context.Context, ev agentturn.Event) {
					if _, ok := ev.(*agentturn.RunStart); ok {
						started, retry = true, RetryFromContext(ctx)
					}
				}))
			_, err := tool.Execute(context.Background(), agenttool.Call{ID: "call_1", Args: args, IdempotencyKey: tc.key})
			if forked != tc.forked || started != tc.started || retry != tc.retry {
				t.Errorf("forked %v, started %v, retry %v; want %v, %v, %v", forked, started, retry, tc.forked, tc.started, tc.retry)
			}
			if seeded {
				t.Error("WithTranscript's seed was asked of a fork")
			}
			if tc.forkErr != nil {
				if !errors.Is(err, tc.forkErr) || !strings.Contains(err.Error(), "fork the caller") {
					t.Errorf("err = %v, want the hook's, named", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(model.inputs) != 1 || model.inputs[0] != tc.items {
				t.Errorf("the child's request held %v items, want %d", model.inputs, tc.items)
			}
		})
	}
}
