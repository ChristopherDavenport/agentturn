package a2a

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/log"
)

// FileStore is the [ConversationStore] of a program that serves again after it
// stopped, in files of one directory: each conversation's transcript, the calls
// put to its caller, the task it waits on and the ID of the session that records
// it; who owns each task and conversation; and the tasks, which
// [Executor.RequestHandler] serves from it, so that a caller finds its task, and
// can answer it, after a restart.
//
// The directory is one store's at a time, held by a lock, and what is in it is
// for its owner's account alone. Nothing in it is ever removed but by whoever
// removes the directory. A conversation whose file a disk left empty or cut short
// begins anew, with a warning, and the file is kept beside, its name ending
// ".unreadable", and ".unreadable-2" and so on after it: none is written over.
// All the file held goes with it: the transcript, the task the conversation
// waited on, the calls put to its caller and the ID of the session that records
// it. Any other file that cannot be read back fails what needs it with an error
// that names it.
type FileStore struct {
	dir  string
	lock *os.File
	// mu is held to read by every read and write, and whole by Close; closed,
	// under it, refuses writes after.
	mu     sync.RWMutex
	closed bool
	// keys has one lock for many keys (hold).
	keys [64]sync.Mutex
	// saved are the tasks saved since the store was opened and not ended, a
	// savedTask by a2a.TaskID. A task under way in a file and not here ended with
	// the program that worked on it.
	saved sync.Map
}

var (
	_ ConversationStore = (*FileStore)(nil)
	_ EscalationStore   = (*FileStore)(nil)
	_ WaitingStore      = (*FileStore)(nil)
	_ Owners            = (*FileStore)(nil)
	_ a2asrv.TaskStore  = fileTasks{}
)

var (
	// ErrStoreInUse is what [OpenFileStore] returns, wrapped, for a directory
	// another store holds, in this process or another.
	ErrStoreInUse = errors.New("another store holds the directory")
	// ErrStoreClosed is a write after [FileStore.Close].
	ErrStoreClosed = errors.New("front/a2a: the conversations' store is closed")
)

// ServerStoppedText is the status message of a task whose server stopped while
// it worked, as a [FileStore] opened again serves it: failed, since nothing works
// on it any more. The conversation goes on with a new message.
const ServerStoppedText = "the server stopped before the task ended"

// What a FileStore keeps, each a directory of one file a key.
const (
	conversationFiles = "conversations"
	ownerFiles        = "owners"
	taskFiles         = "tasks"
	// The context ID of each task under way: what is left here when a store is
	// opened was cut (Recover).
	workingFiles = "working"
)

// OpenFileStore opens the store in dir, which it makes when there is none, and
// takes its permissions for others away when it has any. It fails with
// [ErrStoreInUse] while another store holds dir, and on a system without Unix
// file locks.
func OpenFileStore(dir string) (_ *FileStore, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("front/a2a: %w", err)
		}
	}()
	kinds := []string{conversationFiles, ownerFiles, taskFiles, workingFiles}
	for _, d := range append([]string{""}, kinds...) {
		if err := privateDir(filepath.Join(dir, d)); err != nil {
			return nil, err
		}
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lockFile(lock); err != nil {
		lock.Close()
		return nil, fmt.Errorf("locking %s: %w", dir, err)
	}
	// What a write cut short left, which the lock makes safe to remove.
	for _, d := range kinds {
		left, _ := filepath.Glob(filepath.Join(dir, d, ".tmp-*"))
		for _, f := range left {
			os.Remove(f)
		}
	}
	return &FileStore{dir: dir, lock: lock}, nil
}

// privateDir makes dir, or takes from one there is what others may do in it.
func privateDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	fi, err := os.Stat(dir)
	if err != nil || fi.Mode().Perm()&0o077 == 0 {
		return err
	}
	return os.Chmod(dir, fi.Mode().Perm()&^0o077)
}

// Close refuses every later write, then lets go of the directory. Close the
// [Executor] first, and end its runs: what they save after this is lost.
func (s *FileStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return errors.Join(unlockFile(s.lock), s.lock.Close())
}

// hold keeps others from key's files until release is called, and [FileStore.Close]
// from letting go; most other keys are read and written meanwhile.
func (s *FileStore) hold(key string) (release func()) {
	hash := sha256.Sum256([]byte(key))
	k := &s.keys[int(hash[0])%len(s.keys)]
	s.mu.RLock()
	k.Lock()
	return func() {
		k.Unlock()
		s.mu.RUnlock()
	}
}

// file is the name in the directory of key's file, a hash, since a caller chose
// the key: none names a path.
func file(kind, key string) string {
	name := sha256.Sum256([]byte(key))
	file := filepath.Join(kind, hex.EncodeToString(name[:]))
	if kind == conversationFiles || kind == taskFiles {
		file += ".json"
	}
	return file
}

func (s *FileStore) path(kind, key string) string { return filepath.Join(s.dir, file(kind, key)) }

// read is what key's file holds, nil for none. key is held.
func (s *FileStore) read(kind, key string) ([]byte, error) {
	data, err := os.ReadFile(s.path(kind, key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

// write replaces key's file whole, so that a reader, and a restart, find the old
// one or the new one. key is held.
func (s *FileStore) write(kind, key string, data []byte) error {
	if s.closed {
		return ErrStoreClosed
	}
	path := s.path(kind, key)
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		return err
	}
	// The rename is not durable before its directory is.
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// storedConversation is a conversation's file.
type storedConversation struct {
	ContextID  string               `json:"context_id"`
	Session    string               `json:"session,omitempty"`
	Transcript agentturn.Transcript `json:"transcript,omitempty"`
	Escalated  []Escalated          `json:"escalated,omitempty"`
	Waiting    string               `json:"waiting,omitempty"`
}

// conversation is the one of contextID, which is held; an empty one when there is
// none. A file that is not JSON at all, empty or cut short, is set aside: every
// message of the conversation would fail on it otherwise. One that is JSON and
// still cannot be read, a later version's say, stays where it is.
func (s *FileStore) conversation(contextID string) (storedConversation, error) {
	none := storedConversation{ContextID: contextID}
	data, err := s.read(conversationFiles, contextID)
	if data == nil || err != nil {
		return none, err
	}
	if !json.Valid(data) && !s.closed {
		aside, err := s.setAside(file(conversationFiles, contextID))
		if err == nil {
			log.Warn(context.Background(), "agentturn: a conversation's file is empty or cut short; the conversation begins anew", "context", contextID, "kept_as", aside)
		}
		return none, err
	}
	var c storedConversation
	if err := json.Unmarshal(data, &c); err != nil {
		return none, fmt.Errorf("front/a2a: conversation %q: its file %s: %w", contextID, file(conversationFiles, contextID), err)
	}
	if c.ContextID != contextID {
		return none, fmt.Errorf("front/a2a: conversation %q: its file %s holds %q", contextID, file(conversationFiles, contextID), c.ContextID)
	}
	return c, nil
}

// setAside renames the directory's file name to the first of name+".unreadable",
// name+".unreadable-2" and so on that there is none of, and returns it. The
// file's key is held.
func (s *FileStore) setAside(name string) (string, error) {
	aside := name + ".unreadable"
	for n := 2; ; n++ {
		_, err := os.Lstat(filepath.Join(s.dir, aside))
		if errors.Is(err, os.ErrNotExist) {
			return aside, os.Rename(filepath.Join(s.dir, name), filepath.Join(s.dir, aside))
		}
		if err != nil {
			return "", err
		}
		aside = fmt.Sprintf("%s.unreadable-%d", name, n)
	}
}

func (s *FileStore) get(contextID string) (storedConversation, error) {
	defer s.hold(contextID)()
	return s.conversation(contextID)
}

func (s *FileStore) update(contextID string, change func(*storedConversation)) error {
	defer s.hold(contextID)()
	c, err := s.conversation(contextID)
	if err != nil {
		return err
	}
	change(&c)
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return s.write(conversationFiles, contextID, data)
}

// Load implements [ConversationStore].
func (s *FileStore) Load(_ context.Context, contextID string) (agentturn.Transcript, error) {
	c, err := s.get(contextID)
	return c.Transcript, err
}

// Save implements [ConversationStore].
func (s *FileStore) Save(_ context.Context, contextID string, t agentturn.Transcript) error {
	return s.update(contextID, func(c *storedConversation) { c.Transcript = t })
}

// LoadEscalated implements [EscalationStore].
func (s *FileStore) LoadEscalated(_ context.Context, contextID string) ([]Escalated, error) {
	c, err := s.get(contextID)
	return c.Escalated, err
}

// SaveEscalated implements [EscalationStore].
func (s *FileStore) SaveEscalated(_ context.Context, contextID string, calls []Escalated) error {
	return s.update(contextID, func(c *storedConversation) { c.Escalated = calls })
}

// LoadWaiting implements [WaitingStore].
func (s *FileStore) LoadWaiting(_ context.Context, contextID string) (string, error) {
	c, err := s.get(contextID)
	return c.Waiting, err
}

// SaveWaiting implements [WaitingStore].
func (s *FileStore) SaveWaiting(_ context.Context, contextID, task string) error {
	return s.update(contextID, func(c *storedConversation) { c.Waiting = task })
}

// Session is the ID of the session that records the conversation, as
// [FileStore.SetSession] kept it, "" for none: what a [RecorderFor] resumes, or
// starts and names here.
func (s *FileStore) Session(contextID string) (string, error) {
	c, err := s.get(contextID)
	return c.Session, err
}

// SetSession names the session that records the conversation.
func (s *FileStore) SetSession(contextID, id string) error {
	return s.update(contextID, func(c *storedConversation) { c.Session = id })
}

// Recover puts back what a program that was killed did not come to save. A
// transcript is saved when a run is over, so of a turn that was cut only the
// session's record tells: turn returns the conversation's transcript as the record
// has it, every call answered, or nil to leave the one kept, of a conversation
// that had a task under way. session is what [FileStore.SetSession] named.
//
// Call it before the store is served. A conversation turn fails for is asked about
// again by the next Recover, and the errors are returned together once every
// other has been.
func (s *FileStore) Recover(turn func(contextID, session string) (agentturn.Transcript, error)) error {
	marks, err := os.ReadDir(filepath.Join(s.dir, workingFiles))
	if err != nil {
		return err
	}
	cut := map[string][]string{}
	var errs []error
	for _, m := range marks {
		mark := filepath.Join(s.dir, workingFiles, m.Name())
		id, err := os.ReadFile(mark)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		cut[string(id)] = append(cut[string(id)], mark)
	}
	for id, marks := range cut {
		err := s.recover(id, turn)
		for _, mark := range marks {
			if err == nil {
				err = os.Remove(mark)
			}
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("front/a2a: conversation %q goes on without its last turn, which was cut off: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (s *FileStore) recover(contextID string, turn func(contextID, session string) (agentturn.Transcript, error)) error {
	session, err := s.Session(contextID)
	if err != nil {
		return err
	}
	t, err := turn(contextID, session)
	if t == nil || err != nil {
		return err
	}
	return s.Save(context.Background(), contextID, t)
}

// Owner implements [Owners].
func (s *FileStore) Owner(_ context.Context, key string) (string, bool, error) {
	defer s.hold(key)()
	data, err := s.read(ownerFiles, key)
	return string(data), data != nil, err
}

// Claim implements [Owners].
func (s *FileStore) Claim(_ context.Context, key, principal string) (string, error) {
	defer s.hold(key)()
	if data, err := s.read(ownerFiles, key); data != nil || err != nil {
		return string(data), err
	}
	return principal, s.write(ownerFiles, key, []byte(principal))
}

// savedTask is a task saved since the store was opened that has not ended.
type savedTask struct {
	version a2a.TaskVersion
	state   a2a.TaskState
	// data is the task while it is under way: a file is written as the state
	// changes, not for every piece of an answer, since a task under way that only
	// a file remembers has failed. Nil once the file has all of it.
	data []byte
}

func (s *FileStore) savedTask(id a2a.TaskID) (savedTask, bool) {
	v, ok := s.saved.Load(id)
	t, _ := v.(savedTask)
	return t, ok
}

// underWay reports whether something has to work on a task in state for it to
// get any further.
func underWay(state a2a.TaskState) bool {
	return !state.Terminal() && state != a2a.TaskStateInputRequired && state != a2a.TaskStateAuthRequired
}

// Tasks is the store of the tasks themselves, which [Executor.RequestHandler]
// installs unless its options name another. It lists none.
//
// A task that was under way when the program stopped is served as failed, its
// status saying [ServerStoppedText]; [FileStore.Recover] has the conversation go
// on from it.
func (s *FileStore) Tasks() a2asrv.TaskStore { return fileTasks{s} }

type fileTasks struct{ s *FileStore }

func (f fileTasks) Save(_ context.Context, task *a2a.Task, _ a2a.Event, _ *a2a.Task, prev a2a.TaskVersion) (a2a.TaskVersion, error) {
	data, err := json.Marshal(task)
	if err != nil {
		return a2a.TaskVersionMissing, err
	}
	s, key := f.s, string(task.ID)
	defer s.hold(key)()
	if s.closed {
		return a2a.TaskVersionMissing, ErrStoreClosed
	}
	was, ours := s.savedTask(task.ID)
	stale := prev != was.version+1
	switch {
	case prev == a2a.TaskVersionMissing:
		// A new task, which never replaces one there is.
		_, err := os.Stat(s.path(taskFiles, key))
		stale = !errors.Is(err, os.ErrNotExist)
	case !ours && !stale:
		// Ended, or from before the store was opened: its file alone has it,
		// and one that says it ended is not written again.
		if stale, err = s.ended(key); err != nil {
			return a2a.TaskVersionMissing, err
		}
	}
	if stale {
		return a2a.TaskVersionMissing, a2a.ErrConcurrentTaskModification
	}
	now := savedTask{version: was.version + 1, state: task.Status.State}
	if underWay(now.state) {
		now.data = data
		if was.data == nil {
			if err := s.write(workingFiles, key, []byte(task.ContextID)); err != nil {
				return a2a.TaskVersionMissing, err
			}
		}
	}
	if now.data == nil || now.state != was.state {
		if err := s.write(taskFiles, key, data); err != nil {
			return a2a.TaskVersionMissing, err
		}
	}
	if now.data == nil && was.data != nil {
		if err := os.Remove(s.path(workingFiles, key)); err != nil {
			return a2a.TaskVersionMissing, err
		}
	}
	if now.state.Terminal() {
		s.saved.Delete(task.ID)
	} else {
		s.saved.Store(task.ID, now)
	}
	return now.version + 1, nil
}

// ended reports whether the file of the task key says that it ended. key is
// held.
func (s *FileStore) ended(key string) (bool, error) {
	data, err := s.read(taskFiles, key)
	if data == nil || err != nil {
		return false, err
	}
	var task a2a.Task
	if err := json.Unmarshal(data, &task); err != nil {
		return false, fmt.Errorf("front/a2a: task %q: its file %s: %w", key, file(taskFiles, key), err)
	}
	return task.Status.State.Terminal(), nil
}

func (f fileTasks) Get(_ context.Context, id a2a.TaskID) (*a2a.Task, a2a.TaskVersion, error) {
	s := f.s
	defer s.hold(string(id))()
	saved, ours := s.savedTask(id)
	data := saved.data
	if data == nil {
		var err error
		if data, err = s.read(taskFiles, string(id)); err != nil {
			return nil, a2a.TaskVersionMissing, err
		}
	}
	if data == nil {
		return nil, a2a.TaskVersionMissing, a2a.ErrTaskNotFound
	}
	var task a2a.Task
	if err := json.Unmarshal(data, &task); err != nil {
		return nil, a2a.TaskVersionMissing, fmt.Errorf("front/a2a: task %q: its file %s: %w", id, file(taskFiles, string(id)), err)
	}
	if task.ID != id {
		return nil, a2a.TaskVersionMissing, fmt.Errorf("front/a2a: task %q: its file %s holds %q", id, file(taskFiles, string(id)), task.ID)
	}
	if !ours && underWay(task.Status.State) {
		task.Status.State = a2a.TaskStateFailed
		task.Status.Message = a2a.NewMessageForTask(a2a.MessageRoleAgent, &task, a2a.TextPart{Text: ServerStoppedText})
	}
	// One more than was saved, so that a task only a file remembers has a
	// version too.
	return &task, saved.version + 1, nil
}

func (f fileTasks) List(context.Context, *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	return nil, a2a.ErrUnsupportedOperation
}
