// Package tasks gives a model three tools over the tasks its calls handed back
// (agenttool RFC 0002, The harness's part): tasks lists them, task_output reads
// what one printed so far, and task_cancel stops one, whichever tool started it:
// a process, a sub-agent, an MCP server's tool.
//
//	cfg.Tools = append(cfg.Tools, tasks.Tools(func(context.Context) []tasks.Task { return tasks.Of(agent) })...)
//
// None waits for a task, and none delivers its end: the agent does, as the late
// result of the call, which wakes a model that ended its turn (see [Started]).
// What an owner or another agent chose, an ID, a message, what a task is about,
// stands quoted on the task's one line.
//
// Whether a model may stop a task is the harness's to decide, before the call
// gets here.
//
// Experimental: it follows agenttool RFC 0002 and changes with it.
package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// Task is one task as the reader of the tools sees it.
type Task struct {
	// CallID, Tool and Args are of the call that handed the task back.
	CallID, Tool string
	Args         json.RawMessage
	// Started is when it did. When it is zero, the owner's word is taken
	// ([agenttool.TaskState]'s Created).
	Started time.Time
	Task    agenttool.Task
	// By is whose the task is, when its end does not come to the reader: "the agent
	// bee", or "your other conversation". It stands in the task's line as it is, so
	// what somebody else chose in it is written with [ID].
	By string
}

// Named is a task the tools of its owner know by IDs of their own. Names says them
// in a few words, which task_output shows, since what first told the model may be
// folded away. What somebody else chose in it is quoted. "" says there are none.
type Named interface {
	agenttool.Task
	Names() string
}

// cancelReason is the reason task_cancel gives ([agenttool.ContextWithCancelReason]).
const cancelReason = "by the model"

const (
	// show is the most of a task's output one call returns: its last bytes.
	show = 16 << 10
	// cancelWait is how long task_cancel waits to see the task end.
	cancelWait = 5 * time.Second
	// endedShown is how many ended tasks a list shows of those whose result the
	// reader does not get, and how many tasks an ID that fits several is said to
	// fit.
	endedShown = 5
	// lineMost is the most of a task's message its line shows.
	lineMost = 120
)

// What task_output says of a task that has ended, in place of output: what a task
// prints is read while it runs and let go at its end.
const (
	endedNote      = "[this task has ended; its output is no longer read here: its result is the call's late result, delivered once, by itself]"
	endedOtherNote = "[this task has ended; its output is no longer read here]"
	// detachedNote is of a task whose handle stopped following it
	// (agenttool.ErrTaskDetached), for which there is no late result.
	detachedNote = "[the connection to this task was lost: it may still run there, but no result of it will come]"
)

// Of is a's open tasks ([agentturn.Agent.Tasks]) for [Tools], with what its
// transcript says of their calls. A task that ended is not among them: its result
// came, or is on its way.
func Of(a *agentturn.Agent) []Task {
	open := a.Tasks()
	if len(open) == 0 {
		return nil
	}
	calls := map[string]*openresponses.FunctionCall{}
	for _, item := range a.State().Transcript {
		if call, ok := item.(*openresponses.FunctionCall); ok {
			calls[call.CallID] = call
		}
	}
	out := make([]Task, 0, len(open))
	for id, t := range open {
		task := Task{CallID: id, Tool: "?", Task: t}
		if call := calls[id]; call != nil {
			task.Tool, task.Args = call.Name, json.RawMessage(call.Arguments)
		}
		out = append(out, task)
	}
	slices.SortFunc(out, func(a, b Task) int { return strings.Compare(a.CallID, b.CallID) })
	return out
}

// Tools are the three tools over the tasks list gives, called for each call of
// theirs with its context: those that run, and of those that ended as many as the
// harness keeps, each task once. Tools remembers how far each handle's output was
// read, so two tasks are read apart though their calls and IDs are the same; one
// handle listed to two readers is read once between them, so give those each
// their own Tools. A handle of a type that cannot be compared is read from the
// start of what its owner keeps each time.
func Tools(list func(context.Context) []Task) []agenttool.Tool {
	return (&reader{list: list, reads: map[readKey][]offset{}}).tools()
}

func (r *reader) tools() []agenttool.Tool {
	return []agenttool.Tool{
		agenttool.New(ListTool, ListDesc, func(ctx context.Context, _ listArgs) (string, error) {
			return r.show(ctx), nil
		}),
		agenttool.New(OutputTool, OutputDesc, r.outputTool),
		agenttool.New(CancelTool, CancelDesc, r.cancelTool),
	}
}

type listArgs struct{}

type outputArgs struct {
	ID string `json:"id" desc:"the task's id, as the call that started it and tasks give it"`
}

type cancelArgs struct {
	ID string `json:"id" desc:"the task's id"`
}

type reader struct {
	list func(context.Context) []Task

	mu    sync.Mutex
	reads map[readKey][]offset
}

type readKey struct{ call, id string }

// offset is how far the output of a task was read, through the handle task.
type offset struct {
	task agenttool.Task
	to   int64
}

func (t Task) key() readKey { return readKey{t.CallID, t.Task.ID()} }

func (t Task) ended() bool { return over(t.Task) }

func over(t agenttool.Task) bool {
	select {
	case <-t.Done():
		return true
	default:
		return false
	}
}

// same reports whether a and b are one handle. Handles of a type that cannot be
// compared are never told to be.
func same(a, b agenttool.Task) bool {
	return comparableTask(a) && comparableTask(b) && a == b
}

func comparableTask(t agenttool.Task) bool { return reflect.ValueOf(t).Comparable() }

func (r *reader) readTo(t Task) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.reads[t.key()] {
		if same(o.task, t.Task) {
			return o.to
		}
	}
	return 0
}

func (r *reader) read(t Task, to int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, of := range r.reads {
		if of = slices.DeleteFunc(of, func(o offset) bool { return over(o.task) }); len(of) == 0 {
			delete(r.reads, k)
		} else {
			r.reads[k] = of
		}
	}
	if !comparableTask(t.Task) {
		return
	}
	k := t.key()
	for i, o := range r.reads[k] {
		if same(o.task, t.Task) {
			r.reads[k][i].to = max(o.to, to)
			return
		}
	}
	r.reads[k] = append(r.reads[k], offset{t.Task, to})
}

// find is the task id names: by its whole ID, by the ID of the call that started
// it, by the end of its ID a list shows ([Short]), or by a beginning or end of at
// least 6 characters; as it is or quoted, as [ID] writes one. What fits two tasks
// names neither, whosever they are; but of two agents' calls of one ID, the reader's
// own is taken. ids are those of every task there is.
func (r *reader) find(ctx context.Context, id string) (t Task, ids []string, err error) {
	id = strings.TrimSpace(id)
	if u, err := strconv.Unquote(id); err == nil && strings.HasPrefix(id, `"`) {
		id = u
	}
	if id == "" {
		return Task{}, nil, fmt.Errorf("no id given; %s lists the tasks", ListTool)
	}
	// The best way of being named that fits any task is the one that counts.
	var whole, own, calls, parts []Task
	all := r.list(ctx)
	ids = idsOf(all)
	for i, t := range all {
		switch {
		case ids[i] == id:
			whole = append(whole, t)
		case t.CallID == id && t.By == "":
			own = append(own, t)
		case t.CallID == id:
			calls = append(calls, t)
		case len(id) >= 6 && (strings.HasPrefix(ids[i], id) || strings.HasSuffix(ids[i], id)):
			parts = append(parts, t)
		}
	}
	hits := parts
	for _, by := range [][]Task{whole, own, calls} {
		if len(by) > 0 {
			hits = by
			break
		}
	}
	switch len(hits) {
	case 0:
		return Task{}, nil, fmt.Errorf("no task %q; %s lists them. The result of one that ended comes by itself", id, ListTool)
	case 1:
		return hits[0], ids, nil
	}
	give := "the whole id"
	if len(whole) > 0 {
		give = "the id of its call"
	}
	var fit []string
	for _, t := range hits[:min(len(hits), endedShown)] {
		parts := []string{ID(t.Task.ID()), Work(t.Task, t.Tool, t.Args), t.call(ids), t.by()}
		fit = append(fit, strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), " "))
	}
	return Task{}, nil, fmt.Errorf("%q fits %d tasks: %s; give %s", id, len(hits), strings.Join(fit, "; "), give)
}

func idsOf(all []Task) []string {
	ids := make([]string, len(all))
	for i, t := range all {
		ids[i] = t.Task.ID()
	}
	return ids
}

// call is what tells t from another task of the same ID: two owners, each of which
// counts from 1, say.
func (t Task) call(ids []string) string {
	same := 0
	for _, id := range ids {
		if id == t.Task.ID() {
			same++
		}
	}
	if same < 2 || t.CallID == "" {
		return ""
	}
	return "(call " + ID(t.CallID) + ")"
}

func (t Task) by() string {
	if t.By == "" {
		return ""
	}
	return "(started by " + t.By + ")"
}

// since is when t started, as far as anybody says.
func (t Task) since(st agenttool.TaskState) time.Time {
	if t.Started.IsZero() {
		return st.Created
	}
	return t.Started
}

// line is t in one line, of the state read or the error reading it: the short ID,
// how long it runs, what it is about, and where it is.
func (t Task) line(ids []string, st agenttool.TaskState, err error) string {
	parts := []string{ID(Short(t.Task.ID(), ids))}
	if began := t.since(st); err == nil && !st.Status.Terminal() && !began.IsZero() {
		parts = append(parts, fmt.Sprintf("%4s", ago(began)))
	}
	parts = append(parts, Work(t.Task, t.Tool, t.Args))
	if err != nil {
		parts = append(parts, "state unreadable: "+strconv.Quote(oneLine(err.Error())))
	} else {
		if st.Status != agenttool.TaskWorking {
			parts = append(parts, Status(st.Status))
		}
		if msg := oneLine(st.Message); msg != "" && msg != string(st.Status) {
			parts = append(parts, strconv.Quote(msg))
		}
	}
	for _, which := range []string{t.call(ids), t.by()} {
		if which != "" {
			parts = append(parts, which)
		}
	}
	return strings.Join(parts, "  ")
}

// now is t's line as it stands.
func (t Task) now(ctx context.Context, ids []string) string {
	st, err := t.Task.State(ctx)
	return t.line(ids, st, err)
}

// ago is how long ago t was, to the minute after the first.
func ago(t time.Time) string {
	d := time.Since(t)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	return fmt.Sprintf("%dh%02dm", int(d.Hours()), int(d.Minutes())%60)
}

// show is what runs, the longest waited for first; the latest of those that ended
// with nobody to tell the reader, other agents' and its own that are no longer
// followed (detachedNote); and how many more of its own ended, whose results come
// by themselves, once each: to the conversation as it is then, which may since have
// been continued from an earlier entry.
func (r *reader) show(ctx context.Context) string {
	tasks := r.list(ctx)
	if len(tasks) == 0 {
		return "no tasks"
	}
	type line struct {
		text          string
		began, latest time.Time
	}
	ids := idsOf(tasks)
	var running, untold []line
	mine := 0
	for _, t := range tasks {
		ended := t.ended()
		st, err := t.Task.State(ctx)
		if ended && t.By == "" && !errors.Is(st.Err, agenttool.ErrTaskDetached) {
			mine++
			continue
		}
		l := line{"  " + t.line(ids, st, err), t.since(st), st.Updated}
		if ended {
			untold = append(untold, l)
		} else {
			running = append(running, l)
		}
	}
	lines := []string{"nothing is running"}
	if len(running) > 0 {
		slices.SortStableFunc(running, func(a, b line) int {
			if a.began.IsZero() != b.began.IsZero() {
				if a.began.IsZero() {
					return 1
				}
				return -1
			}
			return a.began.Compare(b.began)
		})
		lines[0] = fmt.Sprintf("%d running", len(running))
		for _, l := range running {
			lines = append(lines, l.text)
		}
	}
	if len(untold) > 0 {
		slices.SortStableFunc(untold, func(a, b line) int { return b.latest.Compare(a.latest) })
		lines = append(lines, "ended or out of reach, with no result coming to you, the latest first")
		for _, l := range untold[:min(len(untold), endedShown)] {
			lines = append(lines, l.text)
		}
		if older := len(untold) - endedShown; older > 0 {
			lines = append(lines, fmt.Sprintf("  and %d older", older))
		}
	}
	if mine > 0 {
		lines = append(lines, fmt.Sprintf("%d of yours ended. The result of each is delivered once, by itself; one you lack may have gone to another branch or conversation of yours. %s says how one of the latest ended, given the id of the call that started it, if you still have it.", mine, OutputTool))
	}
	return strings.Join(lines, "\n")
}

func (r *reader) cancelTool(ctx context.Context, in cancelArgs) (string, error) {
	t, ids, err := r.find(ctx, in.ID)
	if err != nil {
		return "", err
	}
	if t.ended() {
		return t.now(ctx, ids) + "\n[already ended; nothing to cancel]", nil
	}
	// The cancel outlives the call, which an abort may end.
	if err := t.Task.Cancel(agenttool.ContextWithCancelReason(context.WithoutCancel(ctx), cancelReason)); err != nil {
		return "", err
	}
	// Its end is told to the conversation whose call started it, and no other.
	done, asked := "[cancelled; its end comes to you as the call's late result]", "[cancel asked; it has not ended yet, and its end comes to you as the call's late result]"
	if t.By != "" {
		done, asked = "[cancelled]", "[cancel asked; it has not ended yet]"
	}
	timer := time.NewTimer(cancelWait)
	defer timer.Stop()
	select {
	case <-t.Task.Done():
		return t.now(ctx, ids) + "\n" + done, nil
	case <-timer.C:
		return t.now(ctx, ids) + "\n" + asked, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// outputTool is the task's line and its output since the last read of it, the last
// show bytes of that; or, for one whose owner keeps no output
// (agenttool.TaskOutput), its line alone, which holds its message.
func (r *reader) outputTool(ctx context.Context, in outputArgs) (string, error) {
	t, ids, err := r.find(ctx, in.ID)
	if err != nil {
		return "", err
	}
	ended := endedNote
	if t.By != "" {
		ended = endedOtherNote
	}
	st, err := t.Task.State(ctx)
	head := t.line(ids, st, err)
	if n, ok := t.Task.(Named); ok {
		if names := n.Names(); names != "" {
			head += "  (" + names + ")"
		}
	}
	switch {
	case err != nil:
		return head, nil
	case errors.Is(st.Err, agenttool.ErrTaskDetached):
		return head + "\n" + detachedNote, nil
	case st.Status.Terminal():
		return head + "\n" + ended, nil
	}
	to, ok := t.Task.(agenttool.TaskOutput)
	if !ok {
		return head + "\n[this task keeps no output; its message is in the line above]", nil
	}
	from := r.readTo(t)
	text, next, err := to.Output(ctx, from)
	if err != nil {
		return head + "\n[output unreadable: " + strconv.Quote(oneLine(err.Error())) + "]", nil
	}
	if len(text) == 0 && next > from {
		// No bytes of what was written since: the task ended as it was read, and
		// its output was let go. Its line says so by now.
		return t.now(ctx, ids) + "\n" + ended, nil
	}
	dropped := next - int64(len(text)) - from
	if len(text) > show {
		dropped += int64(len(text) - show)
		text = text[len(text)-show:]
		for len(text) > 0 && !utf8.RuneStart(text[0]) {
			text = text[1:]
			dropped++
		}
	}
	r.read(t, next)
	switch {
	case dropped > 0:
		head += fmt.Sprintf("\n[%d bytes of new output left out; the last %d follow]\n", dropped, len(text))
	case len(text) > 0:
		head += "\n"
	default:
		head += "\n[no new output]"
	}
	return strings.TrimRight(head+string(text), "\n"), nil
}

// oneLine is s on one line, cut to lineMost bytes.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > lineMost {
		s = cut(s, lineMost) + "…"
	}
	return s
}
