package agentturn

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
)

// TestWatchedSourceHealthyPollResetsFailures: an attempt that told a
// position, a poll that answered, resets the count of failures in a
// row, so a source that alternates a healthy poll and a failure keeps
// going past MaxFailures.
func TestWatchedSourceHealthyPollResetsFailures(t *testing.T) {
	log := &backgroundLog{}
	a := New(Config{Model: &taskModel{}, ToolRecorder: log.record})
	a.mu.Lock()
	a.hub().sleep = func(context.Context, time.Duration) error { return nil }
	a.mu.Unlock()
	var attempts atomic.Int32
	src := sourceFunc(func(ctx context.Context, _ string, sink agenttool.EventSink) error {
		n := attempts.Add(1)
		switch {
		case n >= 10:
			return nil
		case n%2 == 1:
			if err := sink.(agenttool.EventPositioner).Position(ctx, "p"); err != nil {
				return err
			}
		}
		return errors.New("refused")
	})
	if err := a.Watch(context.Background(), WatchedSource{ID: "s", Src: src, MaxFailures: 3}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the ended record", func() bool {
		return slices.ContainsFunc(log.list(), func(r string) bool { return strings.HasPrefix(r, "ended source s") })
	})
	if !log.has("ended source s ended") {
		t.Fatalf("records = %q, want the watch to end as ended", log.list())
	}
	if n := attempts.Load(); n != 10 {
		t.Errorf("attempts = %d, want 10", n)
	}
}
