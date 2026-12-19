import { z } from 'zod/v4';

import { createTool } from '../tool';
import { SUBMIT_PLAN_TOOL_ID } from './shared';

/**
 * Payload carried by the native `tool-call-suspended` event when `submit_plan` pauses.
 *
 * The tool knows the plan file `path` on disk. Hosts validate that path, read the plan
 * from it, and fill `title`/`plan` for approval rendering and history replay.
 */
export interface SubmitPlanSuspendPayload {
  toolId?: typeof SUBMIT_PLAN_TOOL_ID;
  path: string;
  title?: string;
  plan?: string;
}

/**
 * The action a host resumes a suspended `submit_plan` call with.
 *
 * `approved` means the user accepted the plan and the agent should proceed. `rejected`
 * means the user wants revisions; the optional `feedback` is surfaced to the model so it
 * can revise and submit again.
 *
 * Hosts that layer additional behavior on approval (e.g. a AgentController switching from a
 * planning mode to an execution mode) drive that from their own response handling; the
 * tool itself only reports the outcome back to the model.
 */
export interface SubmitPlanResumeData {
  action: 'approved' | 'rejected';
  feedback?: string;
  path?: string;
  title?: string;
  plan?: string;
}

const resumeSchema = z.object({
  action: z.enum(['approved', 'rejected']),
  feedback: z.string().optional(),
  path: z.string().optional(),
  title: z.string().optional(),
  plan: z.string().optional(),
});

/**
 * Shape of the Harness slot exposed on the request context. When present, the
 * built-in plan tools pre-register their pending approval durably ([PF-349])
 * so a crash between `suspend()` and event emission still recovers
 * `pendingResume` from storage.
 */
type HarnessPlanApprovalSlot = {
  registerPlanApproval?: (params: {
    planId: string;
    title?: string;
    plan: string;
    runId?: string;
    toolCallId?: string;
  }) => Promise<void>;
};

/**
 * Built-in, agent-agnostic tool: submit an implementation plan for user review.
 *
 * Pausing uses the agent-native tool suspension primitive: the tool calls
 * `suspend({ path })`, which makes the agent emit a `tool-call-suspended` event and
 * persist run state. The host validates the plan file path, reads it, renders it,
 * collects an approve/reject decision, and continues the run via `agent.resumeStream({ action,
 * feedback })`; the tool re-runs with `resumeData` set to that decision and reports it
 * back to the model.
 *
 * This tool is deliberately host-agnostic: it does not know about AgentController modes or any
 * UI. A plain Agent (e.g. embedded in Studio or a customer app) can use it directly, and
 * a AgentController can layer mode-switch behavior on top of the approval in its own response
 * handling without the tool needing to change.
 *
 * The tool takes the plan file `path` — never the plan body. The host reads the plan from
 * disk at that path, so more than one plan can exist over time. When executed without an
 * agent `suspend` (e.g. direct invocation outside an agent run), the tool returns the path
 * as readable text so the submission is still surfaced.
 */
export const submitPlanTool = createTool({
  id: SUBMIT_PLAN_TOOL_ID,
  description:
    'Submit a plan you wrote to a markdown file for review. Pass the `path` to that file (e.g. `<plans directory>/add-dark-mode.md`, using the plans directory your instructions name). Write/edit the file first — do not paste the plan contents here. Reuse the same file across revisions; only create a new file for a genuinely new plan. The user can approve, reject, or request changes. On approval, the system automatically switches to the default mode so you can implement.',
  inputSchema: z.object({
    path: z
      .string()
      .describe(
        'Path to the plan markdown file on disk, inside the plans directory your instructions name (e.g. `<plans directory>/add-dark-mode.md`).',
      ),
  }),
  suspendSchema: z.object({
    toolId: z.literal(SUBMIT_PLAN_TOOL_ID).optional(),
    path: z.string(),
    title: z.string().optional(),
    plan: z.string().optional(),
  }),
  resumeSchema,
  execute: async ({ path }, context) => {
    try {
      const resumeData = context?.agent?.resumeData as SubmitPlanResumeData | undefined;
      if (resumeData !== undefined) {
        if (resumeData.action === 'approved') {
          return {
            toolId: SUBMIT_PLAN_TOOL_ID,
            content: 'Plan approved. Proceed with implementation following the approved plan.',
            isError: false,
            submittedPlan: {
              title: resumeData.title,
              path: resumeData.path,
              plan: resumeData.plan,
              action: 'approved',
            },
          };
        }

        if (resumeData.feedback) {
          return {
            toolId: SUBMIT_PLAN_TOOL_ID,
            content: `Plan was not approved. The user wants revisions.\n\nUser feedback: ${resumeData.feedback}\n\nPlease revise the plan based on the feedback and submit again with submit_plan.`,
            isError: false,
            submittedPlan: {
              title: resumeData.title,
              path: resumeData.path,
              plan: resumeData.plan,
              action: 'rejected',
              feedback: resumeData.feedback,
            },
          };
        }

        // No inline feedback — the user will provide revision instructions in
        // their next chat message. Stop and wait for it.
        return {
          toolId: SUBMIT_PLAN_TOOL_ID,
          content:
            'Plan was not approved. The user will send revision instructions in their next message. Stop now and wait for the user to provide feedback before revising the plan.',
          isError: false,
          submittedPlan: {
            title: resumeData.title,
            path: resumeData.path,
            plan: resumeData.plan,
            action: 'rejected',
          },
        };
      }

      const suspend = context?.agent?.suspend;
      if (suspend) {
        // The host validates `path`, reads that file to render the approval UI, and
        // fills title/plan into the resume payload for history replay.
        await suspend({ toolId: SUBMIT_PLAN_TOOL_ID, path });
        return;
      }

      // No agent context available: surface the submission as readable text so non-agent
      // execution paths still expose it to the model.
      return {
        content: `[Plan submitted for review]\n\nPath: ${path}`,
        isError: false,
      };
    } catch (error) {
      const msg = error instanceof Error ? error.message : 'Unknown error';
      return { content: `Failed to submit plan: ${msg}`, isError: true };
    }
  },
});

const submitPlanInputSchema = z.object({
  title: z.string().optional().describe('Short title for the plan (e.g. "Add dark mode toggle")'),
  plan: z
    .string()
    .describe('The full plan content in markdown format. Should include Overview, Steps, and Verification sections.'),
});

const submitPlanOutputSchema = z.object({
  approved: z.boolean(),
  revision: z.string().optional().describe('Free-text revision notes supplied by the reviewer.'),
  transitionToMode: z
    .string()
    .optional()
    .describe('Mode id to switch to on approval (Harness consumer; ignored elsewhere).'),
});

const submitPlanResumeSchema = submitPlanOutputSchema;

type SubmitPlanOutput = z.infer<typeof submitPlanOutputSchema>;

/**
 * The decision the model sees for a `submitPlan` result ([PF-8915]).
 *
 * A bare `{ approved: false }` left the model to guess between revising,
 * asking and stopping. A decline is now explicit: notes mean revise and
 * resubmit; no notes (or only whitespace) mean the plan is cancelled. An
 * approval with notes tells the model to apply them. The stored result and the
 * host payload stay `{ approved, revision?, transitionToMode? }`.
 */
function submitPlanModelDecision(output: SubmitPlanOutput) {
  const revision = output.revision?.trim();
  if (output.approved) {
    const { revision: _notes, ...approved } = output;
    return revision
      ? {
          ...approved,
          outcome: 'approved' as const,
          revision,
          next: 'Proceed with the approved plan and apply these notes.',
        }
      : { ...approved, outcome: 'approved' as const };
  }
  if (revision) {
    return {
      approved: false,
      outcome: 'revise' as const,
      revision,
      next: 'Revise the plan using these notes, then submit the revised plan with submit_plan and wait.',
    };
  }
  return {
    approved: false,
    outcome: 'cancelled' as const,
    next: 'The user declined without revision notes, so the plan is cancelled. Acknowledge the cancellation and stop: do not run any step of it, resubmit it, or ask whether to revise it.',
  };
}

/**
 * `submitPlan` — pause execution and submit a plan for review ([PF-349] Harness lane).
 *
 * Suspends with the proposed `{ title?, plan }` carried in the tool args.
 * Reviewer resumes with `{ approved, revision?, transitionToMode? }`. The agent
 * receives the resume payload back as the tool result and continues.
 *
 * Unlike `submitPlanTool` (which submits a plan file path and formats the
 * decision for the model), this variant carries the plan body inline, durably
 * registers the pending approval with the Harness before suspending, and returns
 * the resume payload unchanged. The model sees `submitPlanModelDecision` of it.
 *
 * Inside a Harness, `Session.respondToPlanApproval(...)` performs the resume
 * with this exact shape; when `approved` and `transitionToMode` is supplied
 * the harness also flips the active mode (or falls back to the submitting
 * mode's declared `transitionsTo`).
 */
export const submitPlan = createTool({
  id: SUBMIT_PLAN_TOOL_ID,
  description:
    'Submit a completed implementation plan for user review. The plan will be rendered as markdown and the user can approve, reject, or revise.',
  inputSchema: submitPlanInputSchema,
  outputSchema: submitPlanOutputSchema,
  suspendSchema: z.object({}),
  resumeSchema: submitPlanResumeSchema,
  toModelOutput: output => ({ type: 'json', value: submitPlanModelDecision(output) }),
  execute: async (_input, ctx) => {
    const input = _input as z.infer<typeof submitPlanInputSchema>;
    const resumeData = ctx.agent?.resumeData as z.infer<typeof submitPlanResumeSchema> | undefined;
    if (resumeData !== undefined) return resumeData;

    if (!ctx.agent?.suspend) {
      throw new Error(`${SUBMIT_PLAN_TOOL_ID} requires an agent execution context with suspend support.`);
    }

    const harness = ctx.requestContext?.get('harness') as HarnessPlanApprovalSlot | undefined;
    if (harness?.registerPlanApproval && ctx.agent.runId) {
      await harness.registerPlanApproval({
        planId: ctx.agent.toolCallId,
        ...(input.title !== undefined ? { title: input.title } : {}),
        plan: input.plan,
        runId: ctx.agent.runId,
        toolCallId: ctx.agent.toolCallId,
      });
    }

    await ctx.agent.suspend({});
    return { approved: false };
  },
});
