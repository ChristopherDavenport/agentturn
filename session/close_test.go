package session

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// refusingCreate is a store that fails to make a session when told to.
type refusingCreate struct {
	agentsession.Store
	refuse bool
}

func (s *refusingCreate) Create(ctx context.Context, h agentsession.Header) (*agentsession.Session, error) {
	if s.refuse {
		return nil, errors.New("no room")
	}
	return s.Store.Create(ctx, h)
}

// A child linked before the close whose session is still to be made, at its
// first run or where a stop cut its fork off, gets none afterwards.
func TestCloseMakesNoSessionForAChildLinkedBefore(t *testing.T) {
	ctx := context.Background()
	store := &refusingCreate{Store: agentsession.NewMemoryStore()}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m"})
	defer rec.Attach(a)()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	cctx, err := rec.StartChild(ctx, "linked")
	if err != nil {
		t.Fatal(err)
	}
	store.refuse = true
	if _, err := rec.ForkChild(ctx, "cut", ""); err == nil {
		t.Fatal("the fork was made; the test wants it cut off")
	}
	store.refuse = false
	rec.Close()

	child := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "child"})
	child.Subscribe(func(ctx context.Context, ev agentturn.Event) error { rec.Observe(ctx, ev); return nil })
	if _, err := child.Prompt(cctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.ContinueChild(ctx, "cut"); !errors.Is(err, ErrRecorderClosed) {
		t.Errorf("continuing the cut fork: %v, want ErrRecorderClosed", err)
	}
	for _, id := range []string{"linked", "cut"} {
		if _, err := store.Open(ctx, agentsession.SpawnedSessionID(s.ID(), id)); err == nil {
			t.Errorf("the child session %q was made after the close", id)
		}
	}
}

func entryCount(t *testing.T, store agentsession.Store, id string) int {
	t.Helper()
	s, err := store.Open(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return len(s.Entries())
}

// Every way a turn's context still writes through its recorder fails once the
// recorder is closed, and the record stays as it was.
func TestCloseEndsTheRecordersWriting(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	blobs := &putCounter{BlobWriter: store}
	rec, s, err := Start(ctx, store, agentsession.Header{Media: agentsession.MediaSidecar}, WithMedia(blobs))
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m"})
	defer rec.Attach(a)()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	// A child the host runs itself, started before the close.
	cctx, err := rec.StartChild(ctx, "before")
	if err != nil {
		t.Fatal(err)
	}
	child := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "child"})
	child.Subscribe(func(ctx context.Context, ev agentturn.Event) error { rec.Observe(ctx, ev); return nil })
	if _, err := child.Prompt(cctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	childID := agentsession.SpawnedSessionID(s.ID(), "before")
	before, childBefore := entryCount(t, store, s.ID()), entryCount(t, store, childID)

	// A second close is harmless.
	rec.Close()
	rec.Close()

	asked := 0
	ask := rec.Elicitor("user", func(context.Context, agenttool.Elicitation) (agenttool.Answer, error) {
		asked++
		return agenttool.Answer{Action: agenttool.ActionAccept}, nil
	})
	image := openresponses.UserMessage(&openresponses.InputImage{ImageURL: pngURL(screenshots[0])})
	late := &openresponses.FunctionCallOutput{CallID: "c", Output: openresponses.FunctionCallOutputData{Text: "late"}}
	for _, way := range []struct {
		name  string
		write func() error
	}{
		{"annotate", func() error { _, err := rec.Annotate(ctx, "test:note", 1); return err }},
		{"a child's annotate", func() error { _, err := rec.Annotate(cctx, "test:note", 1); return err }},
		{"a tool's record", func() error { return rec.RecordFunc()(ctx, &agenttool.Record{NS: "test:note", Data: []byte("1")}) }},
		{"a question", func() error { _, err := ask(ctx, agenttool.Elicitation{Message: "which?"}); return err }},
		{"a queued input with media", func() error { return rec.Queue(ctx, a, agentturn.QueueFollowUp, image) }},
		{"a late result", func() error { return rec.Redeliver(ctx, a, late) }},
		{"a delivery", func() error { _, _, err := rec.Deliver(ctx, a, late); return err }},
		{"a judge", func() error { _, err := rec.Judged(ctx, "judge-1", ""); return err }},
		{"a child started", func() error { _, err := rec.StartChild(ctx, "after"); return err }},
		{"a child forked", func() error { _, err := rec.ForkChild(ctx, "forked", ""); return err }},
	} {
		if err := way.write(); !errors.Is(err, ErrRecorderClosed) {
			t.Errorf("%s: %v, want ErrRecorderClosed", way.name, err)
		}
	}
	if asked != 0 {
		t.Errorf("a question that could not be recorded was asked %d times", asked)
	}
	if got := blobs.puts; got != 0 {
		t.Errorf("%d blobs stored after the close", got)
	}
	if got := entryCount(t, store, s.ID()); got != before {
		t.Errorf("the session went from %d entries to %d", before, got)
	}
	if got := entryCount(t, store, childID); got != childBefore {
		t.Errorf("the child went from %d entries to %d", childBefore, got)
	}
	for _, id := range []string{"after", "forked"} {
		if _, err := store.Open(ctx, agentsession.SpawnedSessionID(s.ID(), id)); err == nil {
			t.Errorf("a child session %q was made", id)
		}
	}
	// Reading stays.
	if got := rec.SessionOf(cctx); got != childID {
		t.Errorf("SessionOf = %q, want the child", got)
	}
}

// The recorder closed while the person is deciding: the question is on the
// record, and the answer is refused.
func TestCloseRefusesTheAnswerToAQuestionAskedBefore(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	ask := rec.Elicitor("user", func(context.Context, agenttool.Elicitation) (agenttool.Answer, error) {
		rec.Close()
		return agenttool.Answer{Action: agenttool.ActionAccept}, nil
	})
	ans, err := ask(ctx, agenttool.Elicitation{Message: "which?"})
	if !errors.Is(err, ErrRecorderClosed) || ans.Action != "" {
		t.Errorf("answer %q, %v, want none and ErrRecorderClosed", ans.Action, err)
	}
	if got := entryCount(t, store, s.ID()); got != 1 {
		t.Errorf("%d entries, want the question alone", got)
	}
}

// A write under way finishes before Close returns, and none lands after it.
func TestCloseWaitsForTheWriteUnderWay(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	written := 0
	started := make(chan struct{}, 1)
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Bounded, so that a Close that refuses nothing fails the test
			// rather than holding it.
			for i := range 2000 {
				_, err := rec.Annotate(ctx, "test:note", fmt.Sprintf("%d-%d", w, i))
				if err != nil {
					if !errors.Is(err, ErrRecorderClosed) {
						t.Error(err)
					}
					return
				}
				mu.Lock()
				written++
				mu.Unlock()
				select {
				case started <- struct{}{}:
				default:
				}
			}
		}()
	}
	<-started
	rec.Close()
	at := entryCount(t, store, s.ID())
	wg.Wait()
	if after := entryCount(t, store, s.ID()); after != at || after != written {
		t.Errorf("%d entries when Close returned, %d at the end, %d writes succeeded", at, after, written)
	}
}
