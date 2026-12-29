module github.com/ChristopherDavenport/agentturn/front/a2amcp

go 1.26.0

require (
	github.com/ChristopherDavenport/agenttool v0.0.53-0.20261229092625-baa2eaf7cf7a
	github.com/ChristopherDavenport/agenttool/mcpclient v0.0.53-0.20261229092625-baa2eaf7cf7a
	github.com/ChristopherDavenport/agenttool/mcpserver v0.0.53-0.20261229092625-baa2eaf7cf7a
	github.com/ChristopherDavenport/agentturn v0.0.68
	github.com/ChristopherDavenport/agentturn/front/a2a v0.0.68
	github.com/ChristopherDavenport/agentturn/tools/a2a v0.0.68
	github.com/ChristopherDavenport/openresponses v0.0.28
	github.com/a2aproject/a2a-go v0.3.15
	github.com/modelcontextprotocol/go-sdk v1.8.0
)

require (
	github.com/google/jsonschema-go v0.4.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/segmentio/asm v1.1.3 // indirect
	github.com/segmentio/encoding v0.5.4 // indirect
	github.com/yosida95/uritemplate/v3 v3.0.2 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/oauth2 v0.36.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	golang.org/x/time v0.15.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20260706201446-f0a921348800 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260706201446-f0a921348800 // indirect
	google.golang.org/grpc v1.84.0 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

// The requires name released versions a consumer fetches; the replaces
// build against the tree.
replace (
	github.com/ChristopherDavenport/agentturn => ../..
	github.com/ChristopherDavenport/agentturn/front/a2a => ../a2a
	github.com/ChristopherDavenport/agentturn/tools/a2a => ../../tools/a2a
)
