module github.com/ChristopherDavenport/agentturn/session

go 1.25.0

require (
	github.com/ChristopherDavenport/agentsession v0.0.45
	github.com/ChristopherDavenport/agenttool v0.0.36
	github.com/ChristopherDavenport/agentturn v0.0.51
	github.com/ChristopherDavenport/openresponses v0.0.23
)

// The require names the released root a consumer fetches; the replace
// builds against the tree.
replace github.com/ChristopherDavenport/agentturn => ../
