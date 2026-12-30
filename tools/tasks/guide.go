package tasks

// What a model is told about work that runs as a task (agenttool RFC 0002, What
// the model is told), for every producer of tasks to use. workspace-mcp's background
// tool still has a copy, tools/taskguide, until a version of it imports these:
// change both till then.
//
// The wording was tried against real models: without "arrives by itself" and "do
// not poll" they polled, slept, or waited for a task they had no need to wait for.
//
// There is no tool to wait with. One, and a wait on task_output, once held a call
// open for a task's end, and a model with them waited in a loop of calls, each a
// request that sent the whole conversation again, for a result that was coming to it
// anyway. Waiting is ending the turn: the task's end starts the next one.

import "fmt"

// The task tools' names.
const (
	ListTool   = "tasks"
	OutputTool = "task_output"
	CancelTool = "task_cancel"
)

// Started is the guidance for work running as the task id, for a call's
// immediate result. what names the work in a few words, capitalised, as
// the start of a sentence: "Background process [3]", "The task
// sub-agent".
func Started(what, id string) string {
	return fmt.Sprintf("%s is running as task %s. "+
		"Its result comes to you by itself as a message when it ends, and wakes you if your turn has ended. "+
		"Go on with other work; when what is left needs the result, say so and end your turn: that is how you wait, so do not poll it or sleep. "+
		"Only to look at its output early or to stop it: %s, %s.",
		what, id, OutputTool, CancelTool)
}

// shared ends every task tool's description.
const shared = " Results of tasks arrive by themselves as messages when they end, whatever you do, and wake you if your turn has ended; " +
	"to wait for one, end your turn. Use this only to look early or to stop one. Never call it in a loop."

// The task tools' descriptions.
const (
	ListDesc   = "List the tasks your calls started (background processes, background sub-agents, any tool's long work): id, how long, what it is about, where it is; yours that ended are a number. Where another tool wants a task by an id of its own, " + OutputTool + " gives it." + shared
	OutputDesc = "Read a running task's new output since your last read of it, as it stands now (its status message when it has none to read). Its first line gives the ids by which other tools know the task, where they have their own. An ended task's output is its result, which comes to you by itself." + shared
	CancelDesc = "Stop a task. Its end is delivered as cancelled." + shared
)
