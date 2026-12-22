package agentturn

import (
	"encoding/json"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
)

func TestAsksForCredential(t *testing.T) {
	field := func(name, extra string) agenttool.Elicitation {
		return agenttool.Elicitation{Message: "fill in", Schema: json.RawMessage(`{"type":"object","properties":{"` + name + `":{"type":"string"` + extra + `}}}`)}
	}
	for _, tc := range []struct {
		name string
		q    agenttool.Elicitation
		want bool
	}{
		{"password", field("password", ""), true},
		{"snake case", field("api_key", ""), true},
		{"camel case", field("accessToken", ""), true},
		{"a title", field("value", `,"title":"Client secret"`), true},
		{"the format", field("value", `,"format":"password"`), true},
		{"the message", agenttool.Elicitation{Message: "What is your API key?"}, true},
		{"a colour", field("colour", ""), false},
		{"a longer word", field("tokenizer", ""), false},
		{"monkey", field("monkey", ""), false},
		{"plain message", agenttool.Elicitation{Message: "which colour?"}, false},
	} {
		if got := AsksForCredential(tc.q); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
