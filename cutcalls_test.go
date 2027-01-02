package agentturn

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ChristopherDavenport/openresponses"
)

// cutter streams calls, each a call of upper by its ID, for a request
// that holds no output, and then ends the stream as end says. Any later
// request is answered. sent keeps each request's input.
type cutter struct {
	calls []string
	// end is "" for a completed response, "broke" for a stream that
	// fails, "failed" for a response the server ends as failed and
	// "hang" for one still streaming when hung is closed.
	end  string
	hung chan struct{}
	sent *[]openresponses.Items
}

func (m cutter) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	*m.sent = append(*m.sent, req.Input)
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	answered := slices.ContainsFunc(req.Input, func(it openresponses.Item) bool {
		_, ok := it.(*openresponses.FunctionCallOutput)
		return ok
	})
	if answered || len(*m.sent) > 1 {
		w, err := em.Message(openresponses.PhaseFinalAnswer)
		if err != nil {
			return err
		}
		return errors.Join(w.Text("the answer"), w.Close(), em.Complete())
	}
	// A message first, so the attempt is committed with no call too.
	w, err := em.Message(openresponses.PhaseCommentary)
	if err != nil {
		return err
	}
	if err := errors.Join(w.Text("two things"), w.Close()); err != nil {
		return err
	}
	for _, id := range m.calls {
		c, err := em.FunctionCall(id, "upper")
		if err != nil {
			return err
		}
		if err := errors.Join(c.Arguments(`{"text":"a"}`), c.Close()); err != nil {
			return err
		}
	}
	switch m.end {
	case "broke":
		return errors.New("the stream broke")
	case "failed":
		resp := *em.Response()
		resp.Status = openresponses.ResponseStatusFailed
		resp.Error = &openresponses.ErrorPayload{Code: "server_error", Message: "gave up"}
		return sink.Send(&openresponses.ResponseFailedEvent{Response: &resp})
	case "hang":
		// Opening one more item returns once the calls before it have
		// been taken: events are delivered one at a time.
		if _, err := em.FunctionCall("late", "upper"); err != nil {
			return err
		}
		close(m.hung)
		<-ctx.Done()
		return ctx.Err()
	}
	return em.Complete()
}

// said lists items as their calls, outputs and messages.
func said(items openresponses.Items) []string {
	var out []string
	for _, item := range items {
		switch v := item.(type) {
		case *openresponses.Message:
			if v.Text() == cutCallsNote {
				out = append(out, string(v.Role)+" note")
				continue
			}
			out = append(out, string(v.Role))
		case *openresponses.FunctionCall:
			out = append(out, "call "+v.CallID)
		case *openresponses.FunctionCallOutput:
			out = append(out, "output "+v.CallID)
		default:
			out = append(out, item.ItemType())
		}
	}
	return out
}

// TestACutResponsesCallsAreSaidToBeCut: the model is told once, after
// their outputs, that the calls of a response that failed part way may
// not be all it asked for, and is told of no response that was whole or
// that the person aborted.
func TestACutResponsesCallsAreSaidToBeCut(t *testing.T) {
	for _, tc := range []struct {
		name  string
		calls []string
		end   string
		// deaf has a subscriber fail on the response's end.
		deaf bool
		want []string
	}{
		{name: "the stream broke after one call", calls: []string{"c1"}, end: "broke",
			want: []string{"user", "assistant", "call c1", "output c1", "developer note"}},
		{name: "the stream broke after three calls", calls: []string{"c1", "c2", "c3"}, end: "broke",
			want: []string{"user", "assistant", "call c1", "call c2", "call c3", "output c1", "output c2", "output c3", "developer note"}},
		{name: "the server ended the response as failed", calls: []string{"c1", "c2"}, end: "failed",
			want: []string{"user", "assistant", "call c1", "call c2", "output c1", "output c2", "developer note"}},
		{name: "the person aborted", calls: []string{"c1", "c2"}, end: "hang",
			want: []string{"user", "assistant", "call c1", "call c2", "output c1", "output c2"}},
		{name: "a subscriber failed on a whole response", calls: []string{"c1", "c2"}, deaf: true,
			want: []string{"user", "assistant", "call c1", "call c2", "output c1", "output c2"}},
		{name: "cut after a message and before any call", end: "broke",
			want: []string{"user", "assistant", "user"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sent []openresponses.Items
			hung := make(chan struct{})
			a := New(Config{Model: cutter{calls: tc.calls, end: tc.end, hung: hung, sent: &sent}})
			if tc.deaf {
				a.Subscribe(func(_ context.Context, ev Event) error {
					if _, ok := ev.(*ResponseEnd); ok && len(sent) == 1 {
						return errors.New("deaf")
					}
					return nil
				})
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.end == "hang" {
				go func() { <-hung; cancel() }()
			}
			end, err := a.Prompt(ctx, openresponses.UserText("go"))
			if end == nil || end.Reason == ReasonDone {
				t.Fatalf("end = %+v, %v, want a run that did not finish", end, err)
			}

			if len(tc.calls) == 0 {
				_, err = a.Prompt(context.Background(), openresponses.UserText("again"))
			} else {
				var answers []Answer
				for _, id := range tc.calls {
					answers = append(answers, Output(openresponses.NewFunctionCallOutput(id, "A")))
				}
				_, err = a.Resume(context.Background(), answers...)
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := said(sent[len(sent)-1]); !slices.Equal(got, tc.want) {
				t.Errorf("the model is sent %q, want %q", got, tc.want)
			}
		})
	}
}
