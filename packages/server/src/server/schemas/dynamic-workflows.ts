import { validateCron } from '@mastra/core/workflows';
import { z } from 'zod/v4';

// ============================================================================
// Serialized graph — discriminated union mirroring core's SerializedStepFlowEntry.
// Duplicated locally rather than imported from @mastra/core/workflows because
// this file's peer-dependency floor predates that export. Structurally
// compatible with `Mastra.addDynamicWorkflow`'s input; the handler casts once
// to bridge the remaining wire-vs-runtime divergences (sleepUntil.date as
// ISO string, fluent-builder-only debug labels) that the core rehydrator
// handles at runtime.
// ============================================================================

const stepOptionsShape = {
  retries: z.number().int().nonnegative().optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
};
const stepOptionsSchema = z.object(stepOptionsShape).optional();
const agentStepOptionsSchema = z
  .object({
    ...stepOptionsShape,
    maxSteps: z.number().int().positive().optional(),
    toolChoice: z.unknown().optional(),
    activeTools: z.array(z.string()).optional(),
    modelSettings: z.record(z.string(), z.unknown()).optional(),
    providerOptions: z.record(z.string(), z.unknown()).optional(),
    instructions: z.unknown().optional(),
    system: z.unknown().optional(),
    temperature: z.number().optional(),
    savePerStep: z.boolean().optional(),
    maxProcessorRetries: z.number().int().nonnegative().optional(),
    returnScorerData: z.boolean().optional(),
    requireToolApproval: z.boolean().optional(),
    autoResumeSuspendedTools: z.boolean().optional(),
    toolCallConcurrency: z
      .union([
        z.number().int().positive(),
        z.strictObject({
          limit: z.number().int().positive().optional(),
          strategy: z.enum(['available', 'called']).optional(),
        }),
      ])
      .optional(),
    includeRawChunks: z.boolean().optional(),
    toolsetsMode: z.unknown().optional(),
    disableBackgroundTasks: z.boolean().optional(),
    versions: z
      .strictObject({
        agents: z
          .record(
            z.string(),
            z.union([
              z.strictObject({ versionId: z.string() }),
              z.strictObject({ status: z.enum(['draft', 'published']) }),
            ]),
          )
          .optional(),
        defaultStatus: z.enum(['draft', 'published']).optional(),
      })
      .optional(),
  })
  .optional();

// Optional identity/display fields on control-flow entries (mirrors core's
// `StepFlowEntryOptions`). Declared explicitly because zod's default object
// mode strips unknown keys — without these, posted fields would vanish
// silently before reaching core.
const entryDisplayFields = {
  description: z.string().optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
};
const containerIdentityFields = {
  id: z.string().optional(),
  ...entryDisplayFields,
};

// ----------------------------------------------------------------------------
// Predicate DSL — declarative condition for `conditional` / `loop` entries.
// Mirrors `Predicate` in `@mastra/core/workflows/predicate`; duplicated
// locally for the same peer-floor reason as the graph schema above.
// ----------------------------------------------------------------------------
const literalScalar = z.union([z.string(), z.number(), z.boolean(), z.null()]);
const pathOrLiteral: z.ZodType = z.union([
  z.object({ path: z.string().min(1) }).strict(),
  z.object({ literal: literalScalar }).strict(),
]);
const predicateSchema: z.ZodType = z.lazy(() =>
  z.union([
    z
      .object({
        op: z.enum(['eq', 'ne', 'lt', 'lte', 'gt', 'gte']),
        left: pathOrLiteral,
        right: pathOrLiteral,
      })
      .strict(),
    z
      .object({
        op: z.enum(['in', 'notIn']),
        value: pathOrLiteral,
        set: z.array(literalScalar).min(1),
      })
      .strict(),
    z.object({ op: z.enum(['exists', 'notExists']), path: z.string().min(1) }).strict(),
    z.object({ op: z.enum(['truthy', 'falsy']), value: pathOrLiteral }).strict(),
    z.object({ op: z.enum(['and', 'or']), args: z.array(predicateSchema).min(1) }).strict(),
    z.object({ op: z.literal('not'), arg: predicateSchema }).strict(),
  ]),
);

const agentEntrySchema = z.object({
  type: z.literal('agent'),
  id: z.string(),
  agentId: z.string(),
  description: z.string().optional(),
  outputSchema: z.record(z.string(), z.unknown()).optional(),
  options: agentStepOptionsSchema,
});

const toolEntrySchema = z.object({
  type: z.literal('tool'),
  id: z.string(),
  toolId: z.string(),
  description: z.string().optional(),
  options: stepOptionsSchema,
});

const mappingEntrySchema = z.object({
  type: z.literal('mapping'),
  id: z.string(),
  ...entryDisplayFields,
  mapConfig: z.string(),
});

const workflowEntrySchema = z.object({
  type: z.literal('workflow'),
  id: z.string(),
  workflowId: z.string(),
  description: z.string().optional(),
});

const singleStepEntrySchema = z.discriminatedUnion('type', [
  agentEntrySchema,
  toolEntrySchema,
  mappingEntrySchema,
  workflowEntrySchema,
]);

const foreachInnerStepSchema = z.discriminatedUnion('type', [agentEntrySchema, toolEntrySchema, workflowEntrySchema]);

const graphEntrySchema = z.discriminatedUnion('type', [
  agentEntrySchema,
  toolEntrySchema,
  mappingEntrySchema,
  workflowEntrySchema,
  z.object({
    type: z.literal('parallel'),
    ...containerIdentityFields,
    steps: z.array(singleStepEntrySchema),
  }),
  z.object({
    type: z.literal('foreach'),
    ...containerIdentityFields,
    step: foreachInnerStepSchema,
    opts: z.object({ concurrency: z.number().int().positive() }).optional(),
  }),
  z.object({
    type: z.literal('sleep'),
    id: z.string(),
    ...entryDisplayFields,
    duration: z.number(),
  }),
  z.object({
    type: z.literal('sleepUntil'),
    id: z.string(),
    ...entryDisplayFields,
    date: z.string(),
  }),
  z
    .object({
      // Declarative-only conditional. Inbound dynamic workflows must ship a
      // `predicates` array aligned with `steps`; closure-based branches are not
      // accepted over the wire (they'd be arbitrary JS strings we can't
      // safely rehydrate).
      type: z.literal('conditional'),
      ...containerIdentityFields,
      steps: z.array(singleStepEntrySchema),
      predicates: z.array(predicateSchema),
    })
    .refine(entry => entry.predicates.length === entry.steps.length, {
      message:
        'conditional entries must have exactly one predicate per branch (`predicates` and `steps` must be the same length)',
      path: ['predicates'],
    }),
  z.object({
    // Declarative-only loop. Same rationale as `conditional`.
    type: z.literal('loop'),
    ...containerIdentityFields,
    step: singleStepEntrySchema,
    loopType: z.enum(['dowhile', 'dountil']),
    predicate: predicateSchema,
  }),
]);

const jsonValueSchema: z.ZodType = z.lazy(() =>
  z.union([
    z.null(),
    z.string(),
    z.number().finite(),
    z.boolean(),
    z.array(jsonValueSchema),
    z.record(z.string(), jsonValueSchema),
  ]),
);
const workflowScheduleConfigSchema = z.strictObject({
  id: z.string().min(1).optional(),
  cron: z.string().min(1).optional(),
  runAt: z.union([z.date(), z.number()]).optional(),
  endAt: z.union([z.date(), z.number()]).optional(),
  timezone: z.string().min(1).optional(),
  inputData: jsonValueSchema.optional(),
  initialState: jsonValueSchema.optional(),
  requestContext: z.record(z.string(), jsonValueSchema).optional(),
  metadata: z.record(z.string(), jsonValueSchema).optional(),
});
const workflowScheduleSchema = z
  .union([workflowScheduleConfigSchema, z.array(workflowScheduleConfigSchema)])
  .superRefine((schedule, ctx) => {
    const isArray = Array.isArray(schedule);
    const schedules = isArray ? schedule : [schedule];
    const ids = new Set<string>();
    for (const [index, entry] of schedules.entries()) {
      const path = isArray ? [index] : [];
      if (isArray) {
        if (!entry.id || ids.has(entry.id)) {
          ctx.addIssue({
            code: 'custom',
            path: [...path, 'id'],
            message: 'Every schedule in an array must have a unique stable id.',
          });
        }
        if (entry.id) ids.add(entry.id);
      }
      if (entry.cron && entry.runAt !== undefined) {
        ctx.addIssue({
          code: 'custom',
          path: [...path, 'runAt'],
          message: 'Schedule cannot specify both cron and runAt.',
        });
      } else if (!entry.cron && entry.runAt === undefined) {
        ctx.addIssue({
          code: 'custom',
          path: [...path, 'cron'],
          message: 'Schedule must specify either cron or runAt.',
        });
      } else if (!entry.cron && entry.endAt !== undefined) {
        ctx.addIssue({
          code: 'custom',
          path: [...path, 'endAt'],
          message: 'endAt is only valid together with cron.',
        });
      }
      if (entry.cron) {
        try {
          validateCron(entry.cron, entry.timezone);
        } catch (error) {
          if (
            !(error instanceof Error) ||
            (!error.message.startsWith('Invalid cron expression') && !error.message.startsWith('Invalid timezone'))
          ) {
            throw error;
          }
          ctx.addIssue({
            code: 'custom',
            path: [...path, error.message.startsWith('Invalid timezone') ? 'timezone' : 'cron'],
            message: error.message,
          });
        }
      }
    }
  });

// ============================================================================
// Path params
// ============================================================================

export const dynamicWorkflowIdPathParams = z.object({
  dynamicWorkflowId: z.string().describe('Unique identifier for the dynamic workflow definition'),
});

// ============================================================================
// Query params
// ============================================================================

export const listDynamicWorkflowsQuerySchema = z.object({
  status: z
    .enum(['active', 'archived'])
    .optional()
    .describe('Filter dynamic workflows by status (defaults to active when omitted by the handler)'),
  authorId: z.string().optional().describe('Filter dynamic workflows by author identifier'),
});

// ============================================================================
// Body schemas
// ============================================================================

/**
 * One static workflow definition on the wire. Matches the input shape of
 * `mastra.addDynamicWorkflow()`.
 */
export const dynamicWorkflowDefinitionBodySchema = z.object({
  id: z.string().describe('Workflow id — kebab-case, descriptive'),
  description: z.string().optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
  // Schemas are loose object bags by design: different JSON Schema producers
  // emit slightly different shapes and core's `JsonSchema` type is
  // `Record<string, any>`. Using `z.record` here aligns with that shape so
  // no cast is needed at the handler boundary.
  inputSchema: z.record(z.string(), z.unknown()).describe('JSON Schema (Draft 2020-12) for the workflow input'),
  outputSchema: z.record(z.string(), z.unknown()).describe('JSON Schema (Draft 2020-12) for the workflow output'),
  stateSchema: z.record(z.string(), z.unknown()).optional(),
  requestContextSchema: z.record(z.string(), z.unknown()).optional(),
  schedule: workflowScheduleSchema.optional(),
  graph: z
    .array(graphEntrySchema)
    .describe('Static workflow graph — ordered array of serialized step entries with all refs as ids.'),
});

/**
 * Body for `POST /dynamic/workflows` — upsert a static workflow definition,
 * optionally together with the helper workflows it nests.
 */
export const upsertDynamicWorkflowBodySchema = dynamicWorkflowDefinitionBodySchema.extend({
  // Deliberately a FLAT list rather than a recursive tree: helpers are peers
  // of each other, hydration order is derived from the graphs, and a
  // self-referential Zod schema would not survive OpenAPI generation.
  dependencies: z
    .array(dynamicWorkflowDefinitionBodySchema)
    .optional()
    .describe(
      'Helper workflow definitions this workflow nests. Saved with it as one unit — the whole set is validated together, ' +
        'hydrated in derived dependency order, and rejected together, so a failed save never leaves orphaned helpers behind. ' +
        'Each helper becomes an ordinary dynamic workflow in its own right.',
    ),
});

// ============================================================================
// Response schemas
// ============================================================================

/**
 * Shape returned for any single dynamic workflow row.
 */
export const dynamicWorkflowResponseSchema = z.object({
  id: z.string(),
  description: z.string().optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
  inputSchema: z.unknown(),
  outputSchema: z.unknown(),
  stateSchema: z.unknown().optional(),
  requestContextSchema: z.unknown().optional(),
  schedule: workflowScheduleSchema.optional(),
  graph: z.array(z.unknown()),
  status: z.enum(['active', 'archived']),
  source: z.literal('storage'),
  authorId: z.string().optional(),
  createdAt: z.union([z.date(), z.string()]),
  updatedAt: z.union([z.date(), z.string()]),
});

export const listDynamicWorkflowsResponseSchema = z.object({
  workflows: z.array(dynamicWorkflowResponseSchema),
  total: z.number(),
});

export const getDynamicWorkflowResponseSchema = dynamicWorkflowResponseSchema;

export const upsertDynamicWorkflowResponseSchema = z.object({
  ok: z.literal(true),
  id: z.string(),
  dependencyIds: z
    .array(z.string())
    .optional()
    .describe('Ids of the helper workflows saved alongside this one. Present only when dependencies were supplied.'),
});

export const deleteDynamicWorkflowResponseSchema = z.object({
  success: z.literal(true),
  message: z.string(),
});
