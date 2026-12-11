package agent

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// Bounds of [PartialWork].
const (
	// PartialTextBytes is how much of the agent's last text PartialWork
	// keeps: its end, which is where the agent had got to.
	PartialTextBytes = 4096
	// PartialCalls is how many of the calls after that text it lists,
	// the last ones.
	PartialCalls = 5
	// PartialArgsBytes is how much of each call's arguments it keeps:
	// their start.
	PartialArgsBytes = 200
)

// PartialWork describes what an agent that stopped without a final
// answer had got to, from the items its runs appended, for the model
// that called it: the text of the last assistant message that has any,
// its last [PartialTextBytes] when longer, and the function calls the
// agent made after that text, the last [PartialCalls] of them, each as
// its name and the first [PartialArgsBytes] of its arguments. Every cut
// is said where it is made. An agent that wrote no text is said to
// have written none, and its last calls are listed. The block opens
// with a line framing it as the agent's partial work, not an answer, so
// a model reads it after a line saying the agent stopped.
//
// The default [WithNoAnswer] appends it to its error for a child that
// stopped without an answer, from the items after the call's prompts,
// which are the caller's and not the child's work; front/a2a puts it
// on a stopped task's status (MetaStopped's "partial"), and tools/a2a's
// NoAnswerError carries it, so a remote agent's stop reads the same.
// An item marked hidden or copied is read as the item it wraps.
func PartialWork(items agentturn.Transcript) string {
	text, at := "", -1
	for i := len(items) - 1; i >= 0; i-- {
		item, _ := agentturn.Unhide(items[i])
		if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleAssistant {
			if t := m.Text(); t != "" {
				text, at = t, i
				break
			}
		}
	}
	var calls []*openresponses.FunctionCall
	for _, it := range items[at+1:] {
		item, _ := agentturn.Unhide(it)
		if fc, ok := item.(*openresponses.FunctionCall); ok {
			calls = append(calls, fc)
		}
	}
	var b strings.Builder
	b.WriteString("Its partial work when it stopped, which is not a final answer:\n")
	if text == "" {
		b.WriteString("It wrote no text.\n")
	} else {
		if len(text) > PartialTextBytes {
			kept := tail(text, PartialTextBytes)
			fmt.Fprintf(&b, "The last text it wrote (its last %d of %d bytes; the start is cut):\n", len(kept), len(text))
			text = kept
		} else {
			b.WriteString("The last text it wrote:\n")
		}
		b.WriteString(text)
		if !strings.HasSuffix(text, "\n") {
			b.WriteString("\n")
		}
	}
	if len(calls) > 0 {
		after := "after that text"
		if text == "" {
			after = "before it stopped"
		}
		if len(calls) > PartialCalls {
			fmt.Fprintf(&b, "The tool calls it made %s (the last %d of %d):\n", after, PartialCalls, len(calls))
			calls = calls[len(calls)-PartialCalls:]
		} else {
			fmt.Fprintf(&b, "The tool calls it made %s:\n", after)
		}
		for _, fc := range calls {
			args := fc.Arguments
			cut := ""
			if len(args) > PartialArgsBytes {
				args = head(args, PartialArgsBytes)
				cut = fmt.Sprintf(" (arguments cut at %d of %d bytes)", len(args), len(fc.Arguments))
			}
			fmt.Fprintf(&b, "- %s(%s)%s\n", fc.Name, args, cut)
		}
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// tail is the last n bytes of s or fewer, starting at a rune.
func tail(s string, n int) string {
	i := len(s) - n
	for i < len(s) && !utf8.RuneStart(s[i]) {
		i++
	}
	return s[i:]
}

// head is the first n bytes of s or fewer, ending at a rune.
func head(s string, n int) string {
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
