module github.com/ChristopherDavenport/agentturn/session

go 1.25.0

require (
	github.com/ChristopherDavenport/agentsession v0.0.48
	github.com/ChristopherDavenport/agenttool v0.0.43
	github.com/ChristopherDavenport/agentturn v0.0.59
	github.com/ChristopherDavenport/openresponses v0.0.27
)

// The require names the released root a consumer fetches; the replace
// builds against the tree.
replace github.com/ChristopherDavenport/agentturn => ../
