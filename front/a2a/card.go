package a2a

import (
	"context"
	"strings"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
)

// ExtensionURI names what this package adds to A2A, which [AgentCard]
// declares as an extension the agent does not require: metadata on a
// task's status messages and a detail of an error a client may read and need
// not, and metadata on a message it may set.
const ExtensionURI = "https://github.com/ChristopherDavenport/agentturn/front/a2a"

const extensionDescription = "Metadata on a task's status messages: " +
	MetaHeld + " (working, held open for background tasks or watched sources), " +
	MetaMessage + " (working, said to the caller while it goes on), " +
	MetaPendingCalls + " and " + MetaEscalatedCalls + " (input-required), " +
	MetaIncomplete + ", " + MetaStopped + " and " + MetaWatchEnded + " (completed). " +
	"On a caller's message: " + MetaSteer + " (for the work a task is doing, and no answer to its question). " +
	"In the details of the error that refuses a message to a busy context: " + DetailBusyTask + " (the task in flight)."

// AgentCard derives the A2A agent card from the config: Name and
// Description describe the agent, and the skills are one default skill
// from the description plus one skill per tool, resolved through
// ToolProvider when the config has one, so a caller sees what the
// agent can do without a second description. url is the JSON-RPC
// endpoint and version is the agent's own version string. Callers set
// Provider and the security fields as they see fit.
func AgentCard(ctx context.Context, cfg agentturn.Config, url, version string) *a2a.AgentCard {
	name := cfg.Name
	if name == "" {
		name = "agent"
	}
	skills := []a2a.AgentSkill{{
		ID:          skillID(name),
		Name:        name,
		Description: cfg.Description,
		Tags:        []string{"agent"},
	}}
	for _, t := range cfg.ResolveTools(ctx) {
		skills = append(skills, a2a.AgentSkill{
			ID:          skillID(t.Name()),
			Name:        t.Name(),
			Description: t.Description(),
			Tags:        []string{"tool"},
		})
	}
	return &a2a.AgentCard{
		Name:               name,
		Description:        cfg.Description,
		URL:                url,
		Version:            version,
		ProtocolVersion:    string(a2a.Version),
		PreferredTransport: a2a.TransportProtocolJSONRPC,
		Capabilities:       a2a.AgentCapabilities{Streaming: true, Extensions: []a2a.AgentExtension{{URI: ExtensionURI, Description: extensionDescription}}},
		DefaultInputModes:  []string{"text/plain", "application/json"},
		DefaultOutputModes: []string{"text/plain", "application/json"},
		Skills:             skills,
	}
}

func skillID(name string) string {
	id := strings.ToLower(strings.TrimSpace(name))
	id = strings.NewReplacer(" ", "_", "/", "_", ":", "_").Replace(id)
	if id == "" {
		return "default"
	}
	return id
}
