package a2a

import (
	"context"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// artifactName names the artifact that carries one assistant message.
const artifactName = "response"

// writeArtifact writes text as one artifact of the task, whole.
func writeArtifact(ctx context.Context, q eventqueue.Queue, info a2a.TaskInfoProvider, text string) error {
	ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: text})
	ev.Artifact.Name, ev.LastChunk = artifactName, true
	return q.Write(ctx, ev)
}
