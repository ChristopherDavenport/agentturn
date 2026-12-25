package a2a

import (
	"context"
	"encoding/base64"
	"slices"

	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/a2aproject/a2a-go/a2a"
)

// File is a file sent with a message ([ContextWithFiles]).
type File struct {
	Name, MIME string
	Data       []byte
}

type filesKey struct{}

// ContextWithFiles returns ctx carrying files, in place of any it carried.
// The message a call of a tool of this package sends with it, or [Steer],
// carries them after its text, as A2A file parts with bytes, in order; an
// empty file, which a2a-go cannot read as a file part, goes as the text a
// front/a2a agent would read it as. They go with that message alone: not
// with the answers to the task's questions, and the context a
// [WithInputRequired] hook or the client's send is handed carries none.
func ContextWithFiles(ctx context.Context, files ...File) context.Context {
	return context.WithValue(ctx, filesKey{}, slices.Clone(files))
}

// sentFiles are the parts of the files ctx carries.
func sentFiles(ctx context.Context) []a2a.Part {
	files, _ := ctx.Value(filesKey{}).([]File)
	parts := make([]a2a.Part, len(files))
	for i, f := range files {
		meta := a2a.FileMeta{Name: f.Name, MimeType: f.MIME}
		parts[i] = a2a.FilePart{File: a2a.FileBytes{FileMeta: meta, Bytes: base64.StdEncoding.EncodeToString(f.Data)}}
		if len(f.Data) == 0 {
			// The newline keeps it off the message where an agent joins
			// its text parts.
			text, _ := fronta2a.FileText(f.Name, nil)
			parts[i] = a2a.TextPart{Text: "\n" + text}
		}
	}
	return parts
}
