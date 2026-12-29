package tasks

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
)

func TestID(t *testing.T) {
	long := strings.Repeat("a", idBytes+10)
	for _, tt := range []struct{ name, in, want string }{
		{"plain", "0192-ab_c.d:e", "0192-ab_c.d:e"},
		{"empty", "", `""`},
		{"space", "a b", `"a b"`},
		{"line", "a\n[t2] bash", `"a\n[t2] bash"`},
		{"bidi", "a\u202eb", `"a\u202eb"`},
		{"long", long, long[:idBytes]},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := ID(tt.in); got != tt.want {
				t.Errorf("ID(%q) = %s, want %s", tt.in, got, tt.want)
			}
		})
	}
}

func TestStatus(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   agenttool.TaskStatus
		want string
	}{
		{"known", agenttool.TaskWorking, "working"},
		{"other case", "Working", `"Working"`},
		{"lines", "done\n[t2] bash", `"done [t2] bash"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := Status(tt.in); got != tt.want {
				t.Errorf("Status(%q) = %s, want %s", tt.in, got, tt.want)
			}
		})
	}
	if got := Status(agenttool.TaskStatus(strings.Repeat("\n\x01", 100))); len(got) > statusBytes {
		t.Errorf("a long status takes %d bytes, more than %d", len(got), statusBytes)
	}
}

func TestQuoteAndCut(t *testing.T) {
	for _, s := range []string{"", "plain", strings.Repeat("é", 50), strings.Repeat("\x01", 50), strings.Repeat(`"`, 50)} {
		for n := 2; n < 70; n++ {
			q := quote(s, n)
			if len(q) > n || !strings.HasPrefix(q, `"`) || !strings.HasSuffix(q, `"`) || !utf8.ValidString(q) {
				t.Fatalf("quote(%q, %d) = %s", s, n, q)
			}
			if c := cut(s, n); len(c) > n || !strings.HasPrefix(s, c) || !utf8.ValidString(c) {
				t.Fatalf("cut(%q, %d) = %q", s, n, c)
			}
		}
	}
}

func TestShort(t *testing.T) {
	long := strings.Repeat("a", 10_000)
	for _, tt := range []struct {
		name, id string
		ids      []string
		want     string
	}{
		{"the end", "scout/01a2/O5ZAZ5TV", nil, "O5ZAZ5TV"},
		{"a short one", "t1", []string{"t1", "t2"}, "t1"},
		{"a clash", "one-12345678", []string{"one-12345678", "two-12345678"}, "e-12345678"},
		{"in letters", "éééééééééé", nil, "éééééééé"},
		{"the end of another", "12345678", []string{"x12345678", "12345678"}, "12345678"},
		{"no end to it", long, []string{long, "x" + long}, long[:mostRunes]},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := Short(tt.id, tt.ids); got != tt.want {
				t.Errorf("Short(%.20q) = %q, want %q", tt.id, got, tt.want)
			}
		})
	}
}
