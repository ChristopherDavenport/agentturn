// Package a2amcp serves an A2A agent as an MCP tool.
//
// [Tool] wraps the agent behind an A2A client as an agenttool.Tool, and
// [NewServer] serves tools over MCP with tasks on, so an MCP client sees
// the same three shapes it sees from any other server: a held A2A task is
// an MCP task (a handle now, the result later, cancel); an input-required
// question is an MCP elicitation put to the caller; streamed text is
// progress. A held task's further answers are events too, when
// [Options.Reports] is on, which is for a server with one caller. The
// package adds no protocol of its own: it joins tools/a2a and
// agenttool/mcpserver.
//
// Experimental: it follows the experimental task and elicitation wires
// of agenttool and may change in a minor version.
package a2amcp
