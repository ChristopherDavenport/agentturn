module github.com/ChristopherDavenport/agentturn/session

go 1.26.0

require (
	github.com/ChristopherDavenport/agentsession v0.0.50
	github.com/ChristopherDavenport/agenttool v0.0.52
	github.com/ChristopherDavenport/agentturn v0.0.68
	github.com/ChristopherDavenport/openresponses v0.0.28
)

// The require names the released root a consumer fetches; the replace
// builds against the tree.
replace github.com/ChristopherDavenport/agentturn => ../
