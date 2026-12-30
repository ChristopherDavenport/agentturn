package tasks

// How what a task's owner chooses, its ID, its status, what it says it is about, is
// written into text a model reads outside any markers: on one line, bounded, and
// quoted where it could be taken for something else.

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
)

// idBytes is the most of an ID that is shown. No real ID is as long, so
// none is cut; one that is still names its task, as a prefix of it.
const idBytes = 256

var safe = regexp.MustCompile(`^[A-Za-z0-9._:-]+$`)

// ID is an ID, or a name, that somebody else may have chosen, as a line shows it:
// as it is when it is of letters, digits and . _ : - alone, and quoted otherwise,
// cut at 256 bytes.
func ID(id string) string {
	id = cut(id, idBytes)
	if safe.MatchString(id) {
		return id
	}
	return strconv.Quote(id)
}

// statusBytes is the most of a status that is quoted, its quotes and
// escapes counted.
const statusBytes = 34

// Status is a task's status: one agenttool knows as it is, and any other,
// which is a server's own string, on one line and quoted.
func Status(s agenttool.TaskStatus) string {
	switch s {
	case agenttool.TaskWorking, agenttool.TaskInputRequired, agenttool.TaskCompleted, agenttool.TaskFailed, agenttool.TaskCancelled:
		return string(s)
	}
	return quote(strings.Join(strings.Fields(string(s)), " "), statusBytes)
}

// quote is s quoted, cut at a character until it takes at most n bytes, n
// being at least 2.
func quote(s string, n int) string {
	q := strconv.Quote(s)
	for c := min(len(s), n); len(q) > n && c > 0; {
		c--
		q = strconv.Quote(cut(s, c))
	}
	return q
}

// cut is s cut to at most n bytes at a character.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// shortRunes is how much of a task's ID names it in a list: its end, which is
// what differs in the IDs of any one owner.
// mostRunes is the most it takes to tell two apart: IDs that end the same so far
// are not one owner's.
const (
	shortRunes = 8
	mostRunes  = 64
)

// Short is the end of id by which a list names a task, for [ID] to write: a fixed
// function of the ID, so it means the same after a resume, and longer only while
// another of ids ends the same.
func Short(id string, ids []string) string {
	for n := shortRunes; ; n++ {
		end := lastRunes(id, n)
		clash := false
		for _, other := range ids {
			clash = clash || other != id && strings.HasSuffix(other, end)
		}
		if !clash || end == id || n == mostRunes {
			return end
		}
	}
}

func lastRunes(s string, n int) string {
	at := len(s)
	for ; n > 0 && at > 0; n-- {
		_, size := utf8.DecodeLastRuneInString(s[:at])
		at -= size
	}
	return s[at:]
}

// workRunes is the most of what a task is about that a line shows.
const workRunes = 80

// Work is what the task t is about, quoted on one line: what it says itself
// (agenttool.AboutOf), and for one that does not say, the tool of the call that
// handed it back and the call's arguments. It asks no task its state.
func Work(t agenttool.Task, tool string, args json.RawMessage) string {
	if about := agenttool.AboutOf(t); about != "" {
		return strconv.Quote(cutRunes(about))
	}
	var b bytes.Buffer
	if json.Compact(&b, args) != nil {
		b.Reset()
		b.Write(args)
	}
	if b.Len() == 0 || b.String() == "{}" {
		return ID(tool)
	}
	return ID(tool) + " " + strconv.Quote(cutRunes(strings.Join(strings.Fields(b.String()), " ")))
}

func cutRunes(s string) string {
	if r := []rune(s); len(r) > workRunes {
		return string(r[:workRunes-1]) + "…"
	}
	return s
}
