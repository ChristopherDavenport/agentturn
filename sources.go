package agentturn

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ChristopherDavenport/agenttool"
)

// The reasons a watched source's ended record gives.
const (
	sourceStopped = "stopped"
	sourceClosed  = "session closed"
	sourceEnded   = "ended"
	// sourceFailed prefixes the error a watch gave up on.
	sourceFailed = "failed: "
)

// defaultMaxFailures is [WatchedSource.MaxFailures]'s default.
const defaultMaxFailures = 8

// The backoff between a watch's failed attempts: from watchBackoff,
// doubling, to watchBackoffMax.
const (
	watchBackoff    = time.Second
	watchBackoffMax = time.Minute
)

var _ agenttool.EventPositioner = watchSink{}

var (
	errWatchNoID     = errors.New("agentturn: a watched source needs an id")
	errWatchNoSource = errors.New("agentturn: a watched source needs an event source")
)

// WatchedSource is an event source the agent watches for the session
// (agenttool RFC 0002, Part II, The harness's part): an MCP server's
// event type under a subscription, a watcher a tool set up, the
// language server. Its events are delivered as follow-ups under a
// trigger of kind [TriggerSourceEvent], and, with consent, start a run
// when the agent is idle.
//
// Experimental: agenttool RFC 0002.
type WatchedSource struct {
	// ID is the source's, stable across restarts: it names the source's
	// started record and its cursor. Required.
	ID string
	// Source is what a reader is shown, the ID when empty.
	Source string
	// Consent is who allowed the source's events to start runs:
	// agenttool.ConsentConfig for the user's configuration naming the
	// source, agenttool.ConsentPerson for a person's approval, or
	// agenttool.ConsentRule's "rule:<source>" for a rule of the user's
	// own. Empty, its events wait for the next run something else
	// starts. Any other value is refused (agenttool.ValidConsent). With
	// no [Config.ToolRecorder] the source has none, whatever it says:
	// a consent no started record carries is none.
	Consent string
	// Src is the source watched. Required.
	Src agenttool.EventSource
	// Cursors keeps the last cursor taken, so a restarted watch resumes
	// after it. nil keeps them in memory for the agent's life.
	Cursors CursorStore
	// MaxFailures bounds the watch's consecutive failed attempts, with
	// no event taken and no position or gap told between them: past it
	// the watch ends as "failed: <the last error>". 0 is a default of 8.
	MaxFailures int
	// Seen are the ids of the source's events already delivered, the
	// latest last, which seed its deduplication: a host resuming a
	// session passes what the record holds (session.SeenSourceEvents),
	// so a batch replayed after a restart from a cursor older than its
	// last event is not handled twice. At most the latest 256 are kept.
	Seen []string
}

// CursorStore keeps a watched source's last cursor taken, by the
// source's ID.
//
// Experimental: agenttool RFC 0002.
type CursorStore interface {
	// Load returns the cursor saved for id, "" when there is none.
	Load(ctx context.Context, id string) (string, error)
	// Save keeps cursor as id's.
	Save(ctx context.Context, id, cursor string) error
}

// MemoryCursors is a [CursorStore] in memory. Its zero value is ready
// to use, and it is safe for concurrent use.
//
// Experimental: agenttool RFC 0002.
type MemoryCursors struct {
	mu sync.Mutex
	m  map[string]string
}

// Load returns the cursor saved for id, "" when there is none.
func (c *MemoryCursors) Load(_ context.Context, id string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m[id], nil
}

// Save keeps cursor as id's.
func (c *MemoryCursors) Save(_ context.Context, id, cursor string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]string{}
	}
	c.m[id] = cursor
	return nil
}

// watch is one watched source as the hub keeps it.
type watch struct {
	id      string
	src     agenttool.EventSource
	cursors CursorStore
	p       *producer
	// rec is the context its records are written on: the session's
	// recorder and no call.
	rec    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	sleep  func(context.Context, time.Duration) error
	// source and consent are what the started record says.
	source, consent string
	maxFailures     int

	// The rest to endErr is guarded by a.mu.
	// reason is the ended record's.
	reason string
	// waiters counts the Unwatch and CloseEvents calls waiting for the
	// watch to end, which its ended record's error is returned to.
	waiters int
	// ended says the ended record has been written, with endErr.
	ended  bool
	endErr error
	// full says an attempt ended on the bound; took that it took an
	// event; healthy that the source told a position or a gap, a poll
	// that answered.
	full, took, healthy atomic.Bool
}

// because keeps reason as why w ends, unless one is kept already; a.mu
// held.
func (w *watch) because(reason string) {
	if w.reason == "" {
		w.reason = reason
	}
}

// sleepCtx waits d or for ctx.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Watch starts watching s until [Agent.Unwatch] or [Agent.CloseEvents]:
// it writes the source's started record ([agenttool.SourceStart])
// through [Config.ToolRecorder], on a context with no call, before any
// of its events, then runs s.Src.Watch on its own goroutine from the
// cursor s.Cursors holds. Each event taken is deduplicated by ID and
// bounded at [EventBound]: past it the event is refused, so the watch
// ends and resumes from the last cursor taken once a run has taken one
// of the source's events. A gap the source reports is said in the next
// delivery. A watch that fails is restarted, from the cursor saved,
// after a backoff from a second doubling to a minute; it is the same
// watch, with no new started record, until [WatchedSource.MaxFailures]
// attempts in a row fail with no event taken and no position or gap
// told, when it ends as "failed: <the last error>". A source whose
// Watch returns nil, saying it has no more, ends the watch as "ended".
// A watch's cursor is saved once a run takes its event, not when the
// event is handed over, so an event no run took is delivered again by a
// restarted watch; a gap's, like a position's, is saved once no event
// of the source waits. A cursor that fails to save, and the ended
// record of a watch that ends on its own failing to write, go to
// [Config.OnWatchError].
//
// Watch returns the error of writing the started record, and the watch
// is not taken.
//
// ctx's values reach the watch and its records, its end does not. Watch
// refuses an empty ID, a nil Src, an invalid Consent, an ID already
// watched, and, with
// [ErrEventsClosed], a call after [Agent.CloseEvents].
//
// Experimental: agenttool RFC 0002.
func (a *Agent) Watch(ctx context.Context, s WatchedSource) error {
	switch {
	case s.ID == "":
		return errWatchNoID
	case s.Src == nil:
		return errWatchNoSource
	case !agenttool.ValidConsent(s.Consent):
		return fmt.Errorf("agentturn: source %q: invalid consent %q", s.ID, s.Consent)
	}
	a.mu.Lock()
	fn := a.cfg.ToolRecorder
	a.mu.Unlock()
	base := context.WithoutCancel(ctx)
	rec := base
	consent := s.Consent
	if fn != nil {
		rec = agenttool.ContextWithRecorder(base, fn)
	} else {
		// No record, no consent: the started record, if a recorder on
		// ctx writes one, says none, as the producer acts.
		consent = ""
	}
	wctx, cancel := context.WithCancel(base)
	w := &watch{id: s.ID, src: s.Src, cursors: s.Cursors, rec: rec, cancel: cancel, done: make(chan struct{}),
		source: s.Source, consent: consent, maxFailures: s.MaxFailures}
	if w.maxFailures <= 0 {
		w.maxFailures = defaultMaxFailures
	}

	a.mu.Lock()
	h := a.hub()
	switch {
	case h.closed:
		a.mu.Unlock()
		cancel()
		return ErrEventsClosed
	case h.watches[s.ID] != nil:
		a.mu.Unlock()
		cancel()
		return fmt.Errorf("agentturn: source %q is already watched", s.ID)
	}
	if w.cursors == nil {
		w.cursors = h.cursors
	}
	w.sleep = h.sleep
	if w.sleep == nil {
		w.sleep = sleepCtx
	}
	h.watches[s.ID] = w
	a.mu.Unlock()

	if err := agenttool.SourceStart(rec, s.ID, s.Source, consent); err != nil {
		a.mu.Lock()
		if h.watches[s.ID] == w {
			delete(h.watches, s.ID)
		}
		a.mu.Unlock()
		cancel()
		close(w.done)
		return err
	}
	w.p = a.openProducer(EventOrigin{SourceID: s.ID, Source: s.Source}, consent, nil, base)
	w.p.source = true
	w.p.watch = w
	// A watch of an id whose earlier watch's events still wait (a host
	// watching it again after it ended) takes that watch's seen ids, so
	// the events it replays from the older cursor are not handed over
	// twice.
	a.mu.Lock()
	// Watched again: how the earlier watch of the id ended is dropped.
	delete(h.ended, s.ID)
	for q := range h.producers {
		if q != w.p && q.source && q.origin.SourceID == s.ID {
			for _, id := range q.order {
				if !w.p.seen[id] {
					w.p.remember(id)
				}
			}
		}
	}
	a.mu.Unlock()
	if len(s.Seen) > 0 {
		// What an earlier process delivered, so a batch replayed from a
		// cursor older than its last event is not handled twice.
		a.mu.Lock()
		seen := s.Seen
		if len(seen) > eventSeen {
			seen = seen[len(seen)-eventSeen:]
		}
		for _, id := range seen {
			if id != "" && !w.p.seen[id] {
				w.p.remember(id)
			}
		}
		a.mu.Unlock()
	}
	go a.runWatch(wctx, w)
	return nil
}

// runWatch is w's goroutine: its attempts, then its ended record.
func (a *Agent) runWatch(ctx context.Context, w *watch) {
	defer close(w.done)
	backoff := watchBackoff
	failures := 0
	for ctx.Err() == nil {
		w.full.Store(false)
		w.took.Store(false)
		w.healthy.Store(false)
		from, err := w.cursors.Load(ctx, w.id)
		if err == nil {
			err = w.src.Watch(ctx, from, watchSink{a: a, w: w})
		}
		if ctx.Err() != nil {
			break
		}
		if w.took.Load() || w.healthy.Load() {
			backoff = watchBackoff
			failures = 0
		}
		if w.full.Load() {
			if !a.waitRoom(ctx, w.p) {
				break
			}
			continue
		}
		if err == nil {
			a.mu.Lock()
			w.because(sourceEnded)
			a.mu.Unlock()
			break
		}
		if failures++; failures >= w.maxFailures {
			a.mu.Lock()
			w.because(sourceFailed + err.Error())
			a.mu.Unlock()
			break
		}
		if w.sleep(ctx, backoff) != nil {
			break
		}
		if backoff *= 2; backoff > watchBackoffMax {
			backoff = watchBackoffMax
		}
	}
	a.mu.Lock()
	w.because(sourceStopped)
	reason := w.reason
	a.mu.Unlock()
	a.endProducer(w.p)
	w.cancel()
	err := agenttool.SourceEnd(w.rec, w.id, reason)
	a.mu.Lock()
	// The watch leaves Watched only once its ended record is written, so
	// a watch of the same id again writes its started record after it.
	if h := a.inbox; h != nil && h.watches[w.id] == w {
		delete(h.watches, w.id)
		h.ended[w.id] = WatchedInfo{ID: w.id, Source: w.source, Consent: w.consent, Reason: reason}
	}
	w.ended, w.endErr = true, err
	report := err != nil && w.waiters == 0
	hook := a.cfg.OnWatchError
	a.mu.Unlock()
	if report && hook != nil {
		hook(w.id, err)
	}
}

// waitEnded waits for w, which the caller counted in w.waiters, to end,
// returning its ended record's error, or for ctx, when the error, if
// any comes, goes to [Config.OnWatchError].
func (a *Agent) waitEnded(ctx context.Context, w *watch) error {
	select {
	case <-w.done:
		return w.endErr
	case <-ctx.Done():
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	w.waiters--
	if w.ended {
		return w.endErr
	}
	return ctx.Err()
}

// waitRoom waits until p has room for an event and the cursor of what
// a run took of it is saved, or ctx ends, which it reports with false.
func (a *Agent) waitRoom(ctx context.Context, p *producer) bool {
	for {
		a.mu.Lock()
		if !p.full() && (a.inbox == nil || a.inbox.saves[p] == "") {
			a.mu.Unlock()
			return true
		}
		// eventsTaken and saveCursors signal under a.mu, so a signal
		// from before now is stale.
		select {
		case <-p.room:
		default:
		}
		a.mu.Unlock()
		select {
		case <-p.room:
		case <-ctx.Done():
			return false
		}
	}
}

// watchSink is a watch's producer as the sink its source emits to. An
// event's cursor is saved once a run takes the event (eventsTaken), a
// gap's or a position's as [Agent.position] says.
type watchSink struct {
	a *Agent
	w *watch
}

func (s watchSink) Emit(_ context.Context, ev agenttool.EventOccurrence) error {
	err := s.a.emitEvent(s.w.p, ev)
	if errors.Is(err, errSourceFull) {
		s.w.full.Store(true)
	}
	if errors.Is(err, ErrEventTooLarge) {
		// A source replays from its last cursor: failing on the event
		// would fail on it again. It is told to the host, and said to
		// the model as a gap, and the watch goes on past it: the event's
		// cursor is the source's position, saved at once when nothing of
		// the source waits for a run and after what waits is taken
		// otherwise, so a restarted watch does not replay it. The refusal
		// is progress only if the cursor moved the watch on: with none, a
		// source that fails afterwards backs off and gives up as it
		// does for any other error.
		s.a.mu.Lock()
		s.w.p.gaps++
		hook := s.a.cfg.OnWatchError
		s.a.mu.Unlock()
		if hook != nil {
			hook(s.w.id, fmt.Errorf("agentturn: source %q: %w", s.w.id, err))
		}
		if ev.Cursor != "" {
			s.a.position(s.w.p, ev.Cursor)
			s.w.took.Store(true)
		}
		return nil
	}
	if err != nil {
		return err
	}
	s.w.took.Store(true)
	return nil
}

// Position implements agenttool.EventPositioner: the source's position
// with no event to carry it, a poll that found nothing. It is saved at
// once when nothing of the source waits for a run, and otherwise kept
// until what waits is taken, so the cursor never passes an event no run
// took (agenttool RFC 0002, A source's records); what waits being
// dropped instead drops it too.
func (s watchSink) Position(_ context.Context, cursor string) error {
	s.w.healthy.Store(true)
	s.a.position(s.w.p, cursor)
	return nil
}

// Gap says the gap in the source's next delivery; its cursor, if any,
// is a position: never saved past an event no run took.
func (s watchSink) Gap(_ context.Context, cursor string) error {
	if err := s.a.gapEvent(s.w.p); err != nil {
		return err
	}
	s.w.healthy.Store(true)
	s.a.position(s.w.p, cursor)
	return nil
}

// position takes cursor as the position of p, a watched source's
// producer, told with no event: saved at once, under h.saving
// (saveCursors), when nothing of p waits for a run, and otherwise kept
// in p.position until what waits is taken (eventsTaken), or dropped
// with it.
func (a *Agent) position(p *producer, cursor string) {
	if cursor == "" {
		return
	}
	a.mu.Lock()
	h := a.inbox
	if h == nil {
		a.mu.Unlock()
		return
	}
	if h.sourceBusy(p) {
		p.position = cursor
		a.mu.Unlock()
		return
	}
	if h.saves == nil {
		h.saves = map[*producer]string{}
	}
	h.saves[p] = cursor
	a.mu.Unlock()
	a.saveCursors()
}

// WatchedInfo is a watched source as [Agent.Watched] and
// [Agent.EndedWatches] list it.
//
// Experimental: agenttool RFC 0002.
type WatchedInfo struct {
	// ID is the source's [WatchedSource.ID].
	ID string
	// Source is what a reader is shown, as the started record says it.
	Source string
	// Consent is the consent the started record carries: none when the
	// agent has no [Config.ToolRecorder].
	Consent string
	// Reason is why an ended watch ended, as its ended record says:
	// "stopped", "session closed", "ended", "failed: <error>" or what
	// [Agent.EndWatches] was given. It is empty for an open watch.
	Reason string
}

// Watched returns the agent's open watches, sorted by ID: those taken
// by [Agent.Watch] and not yet ended.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) Watched() []WatchedInfo {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.inbox == nil {
		return nil
	}
	var out []WatchedInfo
	for _, w := range a.inbox.watches {
		out = append(out, WatchedInfo{ID: w.id, Source: w.source, Consent: w.consent})
	}
	slices.SortFunc(out, byWatchID)
	return out
}

func byWatchID(x, y WatchedInfo) int { return strings.Compare(x.ID, y.ID) }

// EndedWatches returns the watches that have ended, sorted by ID, each
// with its Reason: the latest end of each source ID, dropped when the ID
// is watched again. The agent keeps one entry for each source ID it has
// watched for as long as it lives. A watch is listed once it has left
// [Agent.Watched].
//
// Experimental: agenttool RFC 0002.
func (a *Agent) EndedWatches() []WatchedInfo {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.inbox == nil {
		return nil
	}
	return slices.SortedFunc(maps.Values(a.inbox.ended), byWatchID)
}

// EndWatches ends every open watch, its ended record giving reason,
// "stopped" when empty, and returns at once without waiting for them, so
// a subscriber may call it from an event. [Agent.WaitForWatches] returns
// once they have ended. It does not close the agent's events: a later
// [Agent.Watch] is allowed, and the events already queued stay queued. A
// watch whose ended record fails to write goes to [Config.OnWatchError].
//
// Experimental: agenttool RFC 0002.
func (a *Agent) EndWatches(reason string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.inbox == nil {
		return
	}
	for _, w := range a.inbox.watches {
		w.because(cmp.Or(reason, sourceStopped))
		w.cancel()
	}
}

// Unwatch stops watching the source id, writing its ended record with
// the reason "stopped", and waits for its watch to end or for ctx. It
// returns the error of writing the ended record.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) Unwatch(ctx context.Context, id string) error {
	a.mu.Lock()
	var w *watch
	if a.inbox != nil {
		w = a.inbox.watches[id]
	}
	if w == nil {
		a.mu.Unlock()
		return fmt.Errorf("agentturn: source %q is not watched", id)
	}
	w.because(sourceStopped)
	w.waiters++
	a.mu.Unlock()
	w.cancel()
	return a.waitEnded(ctx, w)
}

// CloseEvents closes the agent's events: it stops every watched source,
// writing each one's ended record with the reason "session closed",
// ends every inbox, so an event emitted after it is refused with
// [ErrEventsClosed], and refuses a later [Agent.Watch]. It waits for
// the watches to end, or for ctx, and returns the errors of writing
// their ended records, joined. [Agent.CloseTasks] calls it.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) CloseEvents(ctx context.Context) error {
	a.mu.Lock()
	h := a.hub()
	if !h.closed {
		h.closed = true
		close(h.done)
	}
	var ws []*watch
	for _, w := range h.watches {
		w.because(sourceClosed)
		w.waiters++
		ws = append(ws, w)
	}
	for p := range h.producers {
		p.ended = true
		h.forget(p)
	}
	a.mu.Unlock()
	for _, w := range ws {
		w.cancel()
	}
	var errs []error
	for _, w := range ws {
		errs = append(errs, a.waitEnded(ctx, w))
	}
	return errors.Join(errs...)
}

// sourceBusy says some of a watched source's events wait for a run:
// p's own, or those of an earlier watch of the same id, so a position p
// tells is not saved past them; a.mu held.
func (h *eventHub) sourceBusy(p *producer) bool {
	for q := range h.producers {
		if q != p && (!q.source || q.origin.SourceID != p.origin.SourceID) {
			continue
		}
		// A cursor taken and waiting for its input to be appended
		// (saves) counts too: a position saved now would pass it.
		if q.outstanding > 0 || q.inflight > 0 || len(q.held) > 0 || h.saves[q] != "" {
			return true
		}
	}
	return false
}
