---
'@mastra/core': patch
---

Fixed resumed runs, tool approvals, run callbacks and structured output after the latest upstream sync:

- **Resume without data:** `resume()` with no resume data continues suspended items of an evented workflow `foreach`, as it already does on the default engine.
- **Tool approvals:** When an approved batch resumes and nothing else says its calls need approval, the calls after the approved one ask for approval again instead of running. An approved tool on a durable agent that then asks for input keeps its approval on the suspension.
- **Abort:** `onAbort` is called once when an agent run is aborted between steps. `onFinish` still runs there, with `finishReason: 'abort'`.
- **Tool hooks:** `beforeToolCall: null` or `afterToolCall: null` in the call options no longer removes hooks set in the agent's default options.
- **Structured output on Azure OpenAI:** Optional fields stay optional when the request is sent without strict JSON schema, instead of being sent as required and nullable.
- **Durable agents:** `text` holds the whole final turn when an output processor gives the last part of a reply a new message ID. After `onIterationComplete` feedback, output processors get only the current iteration, not the earlier ones again.
- **Messages:** Saving a thread no longer fails when a message holds a function, such as a signal's `onDelivered` callback. Output processors no longer add a creation time to finished tool calls.
- **Tracing:** A model call that a queued signal replaced is reported as interrupted instead of aborted, a call cut short by the run's total timeout reports that timeout, and a failed model call keeps the usage of the steps that finished.
- **Zod 3:** Importing the Harness no longer fails with Zod 3, which has no `z.json()`.
