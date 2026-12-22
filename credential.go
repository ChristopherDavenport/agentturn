package agentturn

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode"

	"github.com/ChristopherDavenport/agenttool"
)

// credentialWords are the words of a field's name or title that say it
// takes a credential.
var credentialWords = map[string]bool{
	"password": true, "passwd": true, "passphrase": true, "pwd": true,
	"secret": true, "token": true, "key": true, "apikey": true,
	"credential": true, "credentials": true, "pin": true, "otp": true,
}

var credentialAsked = regexp.MustCompile(`(?i)\b(password|passphrase|secret|credentials?|token|(api|access|private|secret)[ _-]?key|one[- ]time (code|password))\b`)

// AsksForCredential reports whether q looks to ask for a credential: a
// field of its form named or titled as one (password, token, secret, key
// and the like) or of the format "password", or a message that names one.
// It reads names, not meaning, so it errs towards yes and can still miss.
// It is what [Config.TaskQuestionForHost] is when that is unset, and a
// hook of the host's own can call it.
//
// Experimental: agenttool RFC 0002.
func AsksForCredential(q agenttool.Elicitation) bool {
	if credentialAsked.MatchString(q.Message) {
		return true
	}
	var form struct {
		Properties map[string]struct {
			Title  string `json:"title"`
			Format string `json:"format"`
		} `json:"properties"`
	}
	if json.Unmarshal(q.Schema, &form) != nil {
		return false
	}
	for name, f := range form.Properties {
		if f.Format == "password" || namesCredential(name) || namesCredential(f.Title) {
			return true
		}
	}
	return false
}

// namesCredential reports whether a word of name, split at punctuation,
// spaces and changes to upper case, is one of credentialWords.
func namesCredential(name string) bool {
	var word strings.Builder
	found, lower := false, false
	end := func() {
		found = found || credentialWords[strings.ToLower(word.String())]
		word.Reset()
	}
	for _, r := range name {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) || lower && unicode.IsUpper(r) {
			end()
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			word.WriteRune(r)
		}
		lower = unicode.IsLower(r)
	}
	end()
	return found
}
