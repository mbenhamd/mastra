import { randomUUID } from 'node:crypto';
import { ReadableStream } from 'node:stream/web';
import type { CoreMessage } from '@internal/ai-sdk-v4';
import { z } from 'zod/v4';
import type { Agent } from '../../agent/agent';
import { MessageList, messagesAreEqual } from '../../agent/message-list';
import type { MastraDBMessage, MessageInput } from '../../agent/message-list';
import { isAgentCompatible } from '../../agent/subagent';
import type { SubAgent } from '../../agent/subagent';
import { TripWire } from '../../agent/trip-wire';
import { isSupportedLanguageModel } from '../../agent/utils';
import { MastraFGAPermissions, getWorkflowFGAResourceId, requireFGA } from '../../auth/ee';
import type { ActorSignal } from '../../auth/ee';
import type { MastraBase } from '../../base';
import { Classifier } from '../../classifier';
import type { ClassifierQuestions } from '../../classifier';
import { RequestContext } from '../../di';
import { ErrorCategory, ErrorDomain, MastraError, getErrorFromUnknown } from '../../error';
import type { MastraScorers } from '../../evals';
import type { Event } from '../../events';
import { RegisteredLogger } from '../../logger';
import { mergeStructuredOutputSourceDecision } from '../../loop/shared/compose-step-input';
import { latestProcessedModelOutput } from '../../loop/shared/steps/tool-result-commit-core';
import type { Mastra } from '../../mastra';
import {
  EntityType,
  SpanType,
  createObservabilityContext,
  getOrCreateSpan,
  getRootExportSpan,
  getWorkflowResumeTracingContext,
  resolveObservabilityContext,
} from '../../observability';
import type { ObservabilityContext, TracingContext, TracingPolicy } from '../../observability';
import { initContextStorage } from '../../observability/context-storage';
import { executionFailureTermination } from '../../observability/execution-outcome';
import { executeWithContext } from '../../observability/utils';
import type { OutputResult, Processor, ProcessorStreamWriter } from '../../processors';
import { PROCESSOR_ABORT_SIGNAL } from '../../processors/abort-signal-scope';
import { copyProcessorWorkflowTraits } from '../../processors/is-processor-workflow';
import {
  OUTPUT_STREAM_HOOK_DURATION_KEY_PREFIX,
  ProcessorRunner,
  ProcessorState,
  endOutputStreamSpanAtStepEnd,
  endOutputStreamSpanOutsideStep,
  findOwnModelStepSpan,
} from '../../processors/runner';
import type { ProcessorLateSignalSink } from '../../processors/send-signal';
import { PROCESSOR_LATE_SIGNAL_SINK, createProcessorSendSignal } from '../../processors/send-signal';
import {
  resolveProcessorSpanAttributes,
  resolveProcessorSpanName,
  resolveProcessorSpanType,
  toProcessorSpanPhase,
} from '../../processors/span-declaration';
import {
  summarizeActiveToolsForSpan,
  summarizeProcessorModelForSpan,
  summarizeProcessorResultForSpan,
  summarizeProcessorToolsForSpan,
  summarizeToolChoiceForSpan,
} from '../../processors/span-payload';
import type { ProcessorStepOutput } from '../../processors/step-schema';
import { ProcessorStepOutputSchema, ProcessorStepSchema } from '../../processors/step-schema';
import { REPROCESS_PART_KEY } from '../../processors/stream-reprocess';
import { withoutLiveRequestKeys } from '../../request-context';
import { toStandardSchema } from '../../schema';
import type {
  InferPublicSchema,
  InferPublicSchemaInput,
  InferStandardSchemaOutput,
  PublicSchema,
  StandardSchemaWithJSON,
} from '../../schema';

import type { WorkflowRunHeader } from '../../storage/domains/workflows/journal';
import type { UpdateWorkflowStateOptions } from '../../storage/types';
import { carryToolTerminalSource } from '../../stream/base/tool-terminal-source';
import { WorkflowRunOutput } from '../../stream/RunOutput';
import type { ChunkType, LanguageModelUsage, ProviderMetadata } from '../../stream/types';
import { ChunkFrom } from '../../stream/types';
import type { Tool } from '../../tools/tool';
import { isMastraTool } from '../../tools/toolchecks';
import type { ToolExecutionContext } from '../../tools/types';
import type { DynamicArgument } from '../../types';
import type { ExecutionEngine, ExecutionGraph } from '../../workflows/execution-engine';
import type { Step } from '../../workflows/step';
import type {
  SerializedStepFlowEntry,
  WorkflowConfig,
  WorkflowResult,
  StepWithComponent,
  WorkflowStreamEvent,
  WorkflowEngineType,
  WorkflowRunState,
  StepParams,
  ToolStep,
  DefaultEngineType,
  StepMetadata,
  CreateWorkflowParams,
  InferSchemaOutput,
  NestedWorkflowParent,
  WorkflowLifecycleEventCallback,
  WorkflowLifecycleWatchOptions,
  InferWorkflowRequestContext,
} from '../../workflows/types';
import { workflowCancelRequestFor } from '../cancel-request';
import { PUBSUB_SYMBOL, STREAM_FORMAT_SYMBOL, TRANSIENT_EXECUTION_SYMBOL } from '../constants';
import { resolveLegacyAgent } from '../entry-executors';
import type { ClassifierStepOutput } from '../entry-executors';
import { workflowTermination, completeWorkflowSpan } from '../execution-outcome';
import { workflowRunNotSuspendedError, workflowSnapshotNotFoundError } from '../lifecycle-errors';
import { createWorkflowExecutionGeneration, requireWorkflowExecutionGeneration } from '../lifecycle-events';
import type { WorkflowExecutionGeneration, WorkflowStepLifecycleStateMap } from '../lifecycle-events';
import { createWorkflowResumeIntent } from '../resume-claim';
import { WORKFLOW_RUN_LEASE_RENEW_INTERVAL_MS, WORKFLOW_RUN_LEASE_TTL_MS } from '../run-ownership';
import { createRunStorage } from '../run-storage';
import { getEntryId } from '../step-entry';
import { createStepFromClassifier, createStepFromTool } from '../step-factories';
import type { ClassifierStepOptions } from '../step-factories';
import { forwardAgentStreamChunk } from '../stream-utils';
import type { StreamChunkWriter } from '../stream-utils';
import { RESUME_SNAPSHOT_POLL_INTERVAL_MS } from '../utils';
import { Workflow, Run } from '../workflow';
import type { AgentStepOptions, RunWithRawInput } from '../workflow';
import { watchWorkflowLifecycleEvents } from '../workflow-lifecycle';
import { EventedExecutionEngine } from './execution-engine';
import { isEventedForeachSuspensionResult } from './foreach-suspension';
import {
  getPersistedRequestContext,
  markUndispatched,
  isTripwireChunk,
  createTripWireFromChunk,
  getTextDeltaFromChunk,
} from './helpers';
import type { TripwireChunk } from './helpers';
import { assertEventedResumeLabelName, normalizeEventedResumeLabels } from './resume-label';
import { warnUnsupportedEventedSetup } from './setup-warning';
import { WorkflowEventProcessor } from './workflow-event-processor';

export type EventedEngineType = {};

export function cloneWorkflow<
  TWorkflowId extends string = string,
  TState = unknown,
  TInput = unknown,
  TOutput = unknown,
  TSteps extends Step<string, any, any, any, any, any, EventedEngineType>[] = Step<
    string,
    any,
    any,
    any,
    any,
    any,
    EventedEngineType
  >[],
  TPrevSchema = TInput,
  TStorageVersion extends 1 | 2 = any,
  TRawInput = TInput,
>(
  workflow: Workflow<
    EventedEngineType,
    TSteps,
    string,
    TState,
    TInput,
    TOutput,
    TPrevSchema,
    unknown,
    TStorageVersion,
    TRawInput
  >,
  opts: { id: TWorkflowId },
): Workflow<
  EventedEngineType,
  TSteps,
  TWorkflowId,
  TState,
  TInput,
  TOutput,
  TPrevSchema,
  unknown,
  TStorageVersion,
  TRawInput
> {
  const wf: Workflow<
    EventedEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    TPrevSchema,
    unknown,
    TStorageVersion,
    TRawInput
  > = new Workflow({
    id: opts.id,
    inputSchema: workflow.inputSchema,
    outputSchema: workflow.outputSchema,
    steps: workflow.stepDefs,
    mastra: workflow.mastra,
    options: workflow.options,
  });

  wf.setStepFlow(workflow.stepGraph);
  wf.commit();
  return copyProcessorWorkflowTraits(workflow, wf);
}

export function cloneStep<TStepId extends string>(
  step: Step<string, any, any, any, any, any, EventedEngineType>,
  opts: { id: TStepId },
): Step<TStepId, any, any, any, any, any, EventedEngineType> {
  return {
    id: opts.id,
    description: step.description,
    inputSchema: step.inputSchema,
    outputSchema: step.outputSchema,
    suspendSchema: step.suspendSchema,
    resumeSchema: step.resumeSchema,
    stateSchema: step.stateSchema,
    execute: step.execute,
    retries: step.retries,
    scorers: step.scorers,
    metadata: step.metadata,
    component: step.component,
    processorId: step.processorId,
  };
}

// ============================================
// Type Guards
// ============================================

function isToolStep(input: unknown): input is ToolStep<any, any, any, any, any> {
  // `isMastraTool` also recognizes tools by their shared marker symbol, which
  // survives module duplication (Vite SSR) and spread copies — e.g. tools
  // renamed by `resolveStoredToolProviders` — where `instanceof` fails.
  return isMastraTool(input);
}

/**
 * Check if something is an Agent without importing the Agent class
 * (which would create an ESM init-time cycle with agent.ts).
 * Uses the `component` discriminator from MastraBase instead of instanceof.
 */
function isAgent(input: unknown): boolean {
  const base = input as MastraBase;
  return !!base && base.component === RegisteredLogger.AGENT;
}

function isStepParams(input: unknown): input is StepParams<any, any, any, any, any, any> {
  return (
    input !== null &&
    typeof input === 'object' &&
    'id' in input &&
    'execute' in input &&
    !isAgent(input) &&
    !isMastraTool(input)
  );
}

/**
 * Type guard to check if an object is a Processor.
 * A Processor must have an 'id' property and at least one processor method.
 */
function isProcessor(obj: unknown): obj is Processor {
  return (
    obj !== null &&
    typeof obj === 'object' &&
    'id' in obj &&
    typeof (obj as any).id === 'string' &&
    !isAgent(obj) &&
    !isMastraTool(obj) &&
    (typeof (obj as any).processInput === 'function' ||
      typeof (obj as any).processInputStep === 'function' ||
      typeof (obj as any).processOutputStream === 'function' ||
      typeof (obj as any).processOutputResult === 'function' ||
      typeof (obj as any).processOutputStep === 'function' ||
      typeof (obj as any).processToolResult === 'function' ||
      typeof (obj as any).computeStateSignal === 'function')
  );
}

function areProcessorMessageArraysEqual(before: unknown[] | undefined, after: unknown[] | undefined): boolean {
  if (before === after) {
    return true;
  }

  if (!before || !after) {
    return before === after;
  }

  return (
    before.length === after.length &&
    before.every((message, index) => messagesAreEqual(message as MessageInput, after[index] as MessageInput))
  );
}

// ============================================
// Overloads (Public API - clean types for consumers)
// ============================================

/**
 * Creates a step from explicit params (FIRST overload for best error messages)
 * @param params Configuration parameters for the step
 * @param params.id Unique identifier for the step
 * @param params.description Optional description of what the step does
 * @param params.inputSchema Zod schema defining the input structure
 * @param params.outputSchema Zod schema defining the output structure
 * @param params.execute Function that performs the step's operations
 * @returns A Step object that can be added to the workflow
 */
export function createStep<
  TStepId extends string,
  TStateSchema extends PublicSchema | undefined,
  TInputSchema extends PublicSchema,
  TOutputSchema extends PublicSchema,
  TResumeSchema extends PublicSchema | undefined = undefined,
  TSuspendSchema extends PublicSchema | undefined = undefined,
>(
  params: StepParams<TStepId, TStateSchema, TInputSchema, TOutputSchema, TResumeSchema, TSuspendSchema>,
): Step<
  TStepId,
  TStateSchema extends PublicSchema ? InferPublicSchema<TStateSchema> : unknown,
  InferPublicSchema<TInputSchema>,
  InferPublicSchema<TOutputSchema>,
  TResumeSchema extends PublicSchema ? InferPublicSchema<TResumeSchema> : unknown,
  TSuspendSchema extends PublicSchema ? InferPublicSchema<TSuspendSchema> : unknown,
  DefaultEngineType
>;

/**
 * Creates a step from an agent with structured output
 */
export function createStep<TStepId extends string, TStepOutput>(
  agent: SubAgent<TStepId, any> | Agent<TStepId, any>,
  agentOptions: AgentStepOptions<TStepOutput> & {
    structuredOutput: { schema: PublicSchema<TStepOutput> };
    retries?: number;
    scorers?: DynamicArgument<MastraScorers>;
    metadata?: StepMetadata;
  },
): Step<TStepId, unknown, { prompt: string }, TStepOutput, unknown, unknown, DefaultEngineType>;

/**
 * Creates a step from an agent (defaults to { text: string } output)
 */
export function createStep<
  TStepId extends string,
  TStepInput extends { prompt: string },
  TStepOutput extends { text: string },
  TResume,
  TSuspend,
>(
  agent: SubAgent<TStepId, any> | Agent<TStepId, any>,
): Step<TStepId, any, TStepInput, TStepOutput, TResume, TSuspend, DefaultEngineType>;

/**
 * Creates a step from a tool
 */
export function createStep<
  TSchemaIn,
  TSuspend,
  TResume,
  TSchemaOut,
  TContext extends ToolExecutionContext<TSuspend, TResume, any>,
  TId extends string,
  TRequestContext extends Record<string, any> | unknown = unknown,
>(
  tool: Tool<TSchemaIn, TSchemaOut, TSuspend, TResume, TContext, TId, TRequestContext>,
  toolOptions?: {
    retries?: number;
    scorers?: DynamicArgument<MastraScorers>;
    metadata?: StepMetadata;
    actor?: ActorSignal;
  },
): Step<TId, any, TSchemaIn, TSchemaOut, TSuspend, TResume, DefaultEngineType, TRequestContext>;

/** Creates a workflow step from a configured Classifier. */
export function createStep<const QUESTIONS extends ClassifierQuestions, TStepInput = unknown>(
  classifier: Classifier<QUESTIONS>,
  options?: ClassifierStepOptions<TStepInput>,
): Step<string, unknown, TStepInput, ClassifierStepOutput<QUESTIONS>, unknown, unknown, DefaultEngineType>;

/**
 * Creates a step from a Processor - wraps a Processor as a workflow step
 * Note: We require at least one processor method to distinguish from StepParams
 */
export function createStep<
  TProcessorId extends string,
  // Inferred from the previous step when chained, so a processor step accepts another processor step's output.
  TInput extends
    | InferStandardSchemaOutput<typeof ProcessorStepSchema>
    | InferStandardSchemaOutput<typeof ProcessorStepOutputSchema> = InferStandardSchemaOutput<
    typeof ProcessorStepSchema
  >,
>(
  processor:
    | (Processor<TProcessorId> & { processInput: Function })
    | (Processor<TProcessorId> & { processInputStream: Function })
    | (Processor<TProcessorId> & { processInputStep: Function })
    | (Processor<TProcessorId> & { processOutputStream: Function })
    | (Processor<TProcessorId> & { processOutputResult: Function })
    | (Processor<TProcessorId> & { processOutputStep: Function })
    | (Processor<TProcessorId> & { processToolResult: Function })
    | (Processor<TProcessorId> & { computeStateSignal: Function }),
): Step<
  `processor:${TProcessorId}`,
  unknown,
  TInput,
  InferStandardSchemaOutput<typeof ProcessorStepOutputSchema>,
  unknown,
  unknown,
  DefaultEngineType
>;

/**
 * IMPORTANT: Fallback overload - provides better error messages when StepParams doesn't match
 * This should be LAST and will show clearer errors about what's wrong
 * This is a copy of first one, KEEP THIS IN SYNC!
 */
export function createStep<
  TStepId extends string,
  TStateSchema extends PublicSchema<any> | undefined,
  TInputSchema extends PublicSchema<any>,
  TOutputSchema extends PublicSchema<any>,
  TResumeSchema extends PublicSchema<any> | undefined = undefined,
  TSuspendSchema extends PublicSchema<any> | undefined = undefined,
>(
  params: StepParams<TStepId, TStateSchema, TInputSchema, TOutputSchema, TResumeSchema, TSuspendSchema>,
): Step<
  TStepId,
  TStateSchema extends PublicSchema<any> ? InferPublicSchema<TStateSchema> : unknown,
  InferPublicSchema<TInputSchema>,
  InferPublicSchema<TOutputSchema>,
  TResumeSchema extends PublicSchema<any> ? InferPublicSchema<TResumeSchema> : unknown,
  TSuspendSchema extends PublicSchema<any> ? InferPublicSchema<TSuspendSchema> : unknown,
  DefaultEngineType
>;

// ============================================
// Implementation (uses type guards for clean logic)
// ============================================

export function createStep(params: any, agentOrToolOptions?: any): Step<any, any, any, any, any, any, any> {
  // Type guards determine the correct factory function
  // Overloads ensure type safety for consumers
  if (params instanceof Classifier) {
    return createStepFromClassifier(params, agentOrToolOptions);
  }

  if (isAgentCompatible(params)) {
    return createStepFromAgent(params, agentOrToolOptions);
  }

  if (isToolStep(params)) {
    return createStepFromTool(params, agentOrToolOptions);
  }

  if (isProcessor(params)) {
    const step = createStepFromProcessor(params) as ReturnType<typeof createStepFromProcessor> & {
      providesSkillDiscovery?: Processor['providesSkillDiscovery'];
    };
    step.providesSkillDiscovery = params.providesSkillDiscovery;
    return step;
  }

  if (isStepParams(params)) {
    return createStepFromParams(params);
  }

  throw new Error('Invalid input: expected StepParams, Agent, ToolStep, or Processor');
}

// ============================================
// Internal Implementations
// ============================================

function createStepFromParams<
  TStepId extends string,
  TStateSchema extends PublicSchema<any> | undefined,
  TInputSchema extends PublicSchema<any>,
  TOutputSchema extends PublicSchema<any>,
  TResumeSchema extends PublicSchema<any> | undefined = undefined,
  TSuspendSchema extends PublicSchema<any> | undefined = undefined,
  TRequestContextSchema extends PublicSchema<any> | undefined = undefined,
>(
  params: StepParams<
    TStepId,
    TStateSchema,
    TInputSchema,
    TOutputSchema,
    TResumeSchema,
    TSuspendSchema,
    TRequestContextSchema
  >,
): Step<
  TStepId,
  TStateSchema extends PublicSchema<any> ? InferPublicSchema<TStateSchema> : unknown,
  InferPublicSchema<TInputSchema>,
  InferPublicSchema<TOutputSchema>,
  TResumeSchema extends PublicSchema<any> ? InferPublicSchema<TResumeSchema> : unknown,
  TSuspendSchema extends PublicSchema<any> ? InferPublicSchema<TSuspendSchema> : unknown,
  DefaultEngineType,
  InferWorkflowRequestContext<TRequestContextSchema>
> {
  // Type assertion needed because toStandardSchema returns StandardSchemaWithJSON<unknown>
  // but we need it to match the inferred generic types. The public overloads ensure
  // type safety for consumers.
  return {
    id: params.id,
    description: params.description,
    inputSchema: toStandardSchema(params.inputSchema),
    stateSchema: params.stateSchema ? toStandardSchema(params.stateSchema) : undefined,
    outputSchema: toStandardSchema(params.outputSchema),
    resumeSchema: params.resumeSchema ? toStandardSchema(params.resumeSchema) : undefined,
    suspendSchema: params.suspendSchema ? toStandardSchema(params.suspendSchema) : undefined,
    requestContextSchema: params.requestContextSchema ? toStandardSchema(params.requestContextSchema) : undefined,
    scorers: params.scorers,
    retries: params.retries,
    metadata: params.metadata,
    execute: params.execute.bind(params) as Step<
      TStepId,
      TStateSchema extends PublicSchema<any> ? InferPublicSchema<TStateSchema> : unknown,
      InferPublicSchema<TInputSchema>,
      InferPublicSchema<TOutputSchema>,
      TResumeSchema extends PublicSchema<any> ? InferPublicSchema<TResumeSchema> : unknown,
      TSuspendSchema extends PublicSchema<any> ? InferPublicSchema<TSuspendSchema> : unknown,
      DefaultEngineType,
      InferWorkflowRequestContext<TRequestContextSchema>
    >['execute'],
  };
}

/**
 * Processes an agent stream, publishing events and detecting tripwires.
 * This helper unifies the V1 and V2 stream processing paths.
 */
async function processAgentStream(params: {
  fullStream: AsyncIterable<unknown>;
  isV2Model: boolean;
  pubsub: { publish: (channel: string, data: any) => Promise<void> };
  runId: string;
  toolData: { name: string; args: unknown };
  writer?: StreamChunkWriter;
  streamFormat?: 'legacy' | 'vnext';
  logger?: { debug: (msg: string, data?: unknown) => void };
}): Promise<{ tripwireChunk: TripwireChunk | null }> {
  const { fullStream, isV2Model, pubsub, runId, toolData, logger, writer, streamFormat } = params;

  // Publish stream start event
  try {
    await pubsub.publish(`workflow.events.v2.${runId}`, {
      type: 'watch',
      runId,
      data: { type: 'tool-call-streaming-start', ...toolData },
    });
  } catch (err) {
    // Non-critical: continue even if publish fails
    logger?.debug('Failed to publish stream start event', { runId, error: err });
  }

  let tripwireChunk: TripwireChunk | null = null;

  for await (const chunk of fullStream) {
    // Check for tripwire chunks from agent processors
    if (isTripwireChunk(chunk)) {
      tripwireChunk = chunk;
      break;
    }

    // Publish text deltas
    if (typeof chunk === 'object' && chunk !== null && 'type' in chunk && chunk.type === 'text-delta') {
      const textDelta = getTextDeltaFromChunk(chunk as any, isV2Model);
      if (textDelta) {
        try {
          await pubsub.publish(`workflow.events.v2.${runId}`, {
            type: 'watch',
            runId,
            data: { type: 'tool-call-delta', ...toolData, argsTextDelta: textDelta },
          });
        } catch (err) {
          // Non-critical: continue even if publish fails
          logger?.debug('Failed to publish stream delta event', { runId, error: err });
        }
      }
    }

    if (streamFormat !== 'legacy') {
      await forwardAgentStreamChunk({ writer, chunk });
    }
  }

  // Publish stream finish event
  try {
    await pubsub.publish(`workflow.events.v2.${runId}`, {
      type: 'watch',
      runId,
      data: { type: 'tool-call-streaming-finish', ...toolData },
    });
  } catch (err) {
    // Non-critical: continue even if publish fails
    logger?.debug('Failed to publish stream finish event', { runId, error: err });
  }

  return { tripwireChunk };
}

/**
 * Safely invokes the user's onFinish callback with error logging.
 */
async function safeOnFinish(
  callback: ((result: unknown) => void | Promise<void>) | undefined,
  result: unknown,
  logger?: { warn: (msg: string, data?: unknown) => void },
): Promise<void> {
  if (!callback) return;
  try {
    await callback(result);
  } catch (err) {
    // User callback errors are logged but don't fail the step
    logger?.warn('User onFinish callback threw an error', { error: err });
  }
}

function createStepFromAgent<TStepId extends string, TStepOutput>(
  params: SubAgent<TStepId, any>,
  agentOrToolOptions?: Record<string, unknown>,
): Step<TStepId, any, any, TStepOutput, unknown, unknown, DefaultEngineType> {
  const options = (agentOrToolOptions ?? {}) as
    | (AgentStepOptions<TStepOutput> & {
        retries?: number;
        scorers?: DynamicArgument<MastraScorers>;
        metadata?: StepMetadata;
      })
    | undefined;
  // Determine output schema based on structuredOutput option
  const outputSchema = (options?.structuredOutput?.schema ??
    z.object({ text: z.string() })) as unknown as PublicSchema<TStepOutput>;
  const { retries, scorers, metadata, ...agentOptions } = options ?? {};

  return {
    id: params.id,
    description: params.getDescription(),
    inputSchema: toStandardSchema(
      z.object({
        prompt: z.string(),
      }),
    ),
    outputSchema: toStandardSchema(outputSchema),
    retries,
    scorers,
    metadata,
    execute: async ({
      inputData,
      runId,
      mastra,
      [PUBSUB_SYMBOL]: pubsub,
      [STREAM_FORMAT_SYMBOL]: streamFormat,
      requestContext,
      abortSignal,
      abort,
      writer,
      ...obsFields
    }) => {
      const observabilityContext = resolveObservabilityContext(obsFields);
      const logger = mastra?.getLogger();
      const agent = params;
      const toolData = {
        name: params.name ?? params.id,
        args: inputData,
      } as const;

      // Detect model version to choose streaming method
      const isV2Model = isSupportedLanguageModel(await agent.getModel({ requestContext }));

      // Track structured output result
      let structuredResult: any = null;

      // Common callback to capture structured output
      const handleFinish = (result: { text: string; object?: unknown }) => {
        const resultWithObject = result as typeof result & { object?: unknown };
        if ((agentOptions as any)?.structuredOutput?.schema && resultWithObject.object) {
          structuredResult = resultWithObject.object;
        }
      };

      // Get the appropriate stream based on model version
      let fullStream: AsyncIterable<unknown>;
      let textPromise: Promise<string>;
      let cleanup: (() => void) | undefined;

      try {
        if (isV2Model) {
          const streamResult = await agent.stream((inputData as { prompt: string }).prompt, {
            ...(agentOptions ?? {}),
            ...observabilityContext,
            requestContext,
            onFinish: (result: any) => {
              handleFinish(result);
              void safeOnFinish((agentOptions as any)?.onFinish, result, logger);
            },
            abortSignal,
          });
          const durableStreamResult = streamResult as typeof streamResult & {
            output?: typeof streamResult;
            cleanup?: () => void;
          };
          const isDurableStreamResult =
            typeof durableStreamResult.cleanup === 'function' &&
            durableStreamResult.output &&
            typeof durableStreamResult.output === 'object';
          const modelOutput = isDurableStreamResult ? durableStreamResult.output! : streamResult;
          cleanup = isDurableStreamResult ? durableStreamResult.cleanup : undefined;
          fullStream = modelOutput.fullStream;
          textPromise = modelOutput.text;
        } else {
          // V1 model path: use .streamLegacy() for backwards compatibility
          let resolveText: (value: string) => void;
          textPromise = new Promise(resolve => {
            resolveText = resolve;
          });

          const legacyAgent = resolveLegacyAgent(agent, mastra);
          if (typeof legacyAgent.streamLegacy !== 'function') {
            throw new Error(`Agent step "${params.id}" uses a legacy v1 model but does not implement streamLegacy().`);
          }

          const legacyResult = await legacyAgent.streamLegacy((inputData as { prompt: string }).prompt, {
            ...(agentOptions ?? {}),
            ...observabilityContext,
            requestContext,
            onFinish: (result: any) => {
              handleFinish(result);
              resolveText!(result.text);
              void safeOnFinish((agentOptions as any)?.onFinish, result, logger);
            },
            abortSignal,
          });
          fullStream = legacyResult.fullStream;
        }

        if (abortSignal.aborted) {
          return abort() as TStepOutput;
        }

        // Process the stream (unified for V1/V2)
        const { tripwireChunk } = await processAgentStream({
          fullStream,
          isV2Model,
          pubsub,
          runId,
          toolData,
          logger,
          writer,
          streamFormat,
        });

        // Handle tripwire if detected
        if (tripwireChunk) {
          throw createTripWireFromChunk(tripwireChunk);
        }

        // Return structured output if available, otherwise return text
        if (structuredResult !== null) {
          return structuredResult as TStepOutput;
        }

        return {
          text: await textPromise,
        } as TStepOutput;
      } finally {
        cleanup?.();
      }
    },
    component: 'AGENT',
  };
}

function createStepFromProcessor<TProcessorId extends string>(
  processor: Processor<TProcessorId>,
): Step<
  `processor:${TProcessorId}`,
  unknown,
  InferStandardSchemaOutput<typeof ProcessorStepSchema>,
  InferStandardSchemaOutput<typeof ProcessorStepOutputSchema>,
  unknown,
  unknown,
  DefaultEngineType
> & { processorId: TProcessorId } {
  // Helper to map phase to entity type
  const getProcessorEntityType = (phase: string): EntityType => {
    switch (phase) {
      case 'input':
        return EntityType.INPUT_PROCESSOR;
      case 'inputStep':
        return EntityType.INPUT_STEP_PROCESSOR;
      case 'outputStream':
      case 'outputResult':
        return EntityType.OUTPUT_PROCESSOR;
      case 'outputStep':
        return EntityType.OUTPUT_STEP_PROCESSOR;
      case 'toolResult':
        return EntityType.TOOL_RESULT_PROCESSOR;
      default:
        return EntityType.OUTPUT_PROCESSOR;
    }
  };

  // Helper to get span name prefix
  const getSpanNamePrefix = (phase: string): string => {
    switch (phase) {
      case 'input':
        return 'input processor';
      case 'inputStep':
        return 'input step processor';
      case 'outputStream':
        return 'output stream processor';
      case 'outputResult':
        return 'output processor';
      case 'outputStep':
        return 'output step processor';
      case 'toolResult':
        return 'tool result processor';
      default:
        return 'processor';
    }
  };

  // Helper to check if processor implements a phase
  const hasPhaseMethod = (phase: string): boolean => {
    switch (phase) {
      case 'input':
        return !!processor.processInput;
      case 'inputStep':
        return !!processor.processInputStep;
      case 'outputStream':
        return !!processor.processOutputStream;
      case 'outputResult':
        return !!processor.processOutputResult;
      case 'outputStep':
        return !!processor.processOutputStep;
      case 'toolResult':
        return !!processor.processToolResult;
      default:
        return false;
    }
  };

  // Note: Zod v4 schemas natively implement StandardSchemaWithJSON at runtime,
  // but TypeScript type inference has issues with the complex discriminated union types.
  // We use type assertions here since toStandardSchema returns the schema directly
  // when it already implements StandardSchemaWithJSON.
  return {
    id: `processor:${processor.id}`,
    processorId: processor.id,
    description: processor.name ?? `Processor ${processor.id}`,
    inputSchema: toStandardSchema(ProcessorStepSchema) as StandardSchemaWithJSON<z.infer<typeof ProcessorStepSchema>>,
    outputSchema: toStandardSchema(ProcessorStepOutputSchema) as StandardSchemaWithJSON<
      z.infer<typeof ProcessorStepOutputSchema>
    >,
    execute: async ({
      inputData,
      requestContext,
      outputWriter,
      tracing,
      tracingContext,
      loggerVNext,
      metrics,
      mastra,
      runId: workflowRunId,
      abortSignal: runAbortSignal,
    }) => {
      const observabilityContext = resolveObservabilityContext({ tracing, tracingContext, loggerVNext, metrics });
      // Never read the signal from the payload: a serializing pubsub encodes it as `{}`.
      // Abort on either the caller's signal or a cancel of this processor workflow run.
      const scopedSignal = mastra?.__getRunScope(workflowRunId)?.get(PROCESSOR_ABORT_SIGNAL);
      const abortSignal =
        scopedSignal && runAbortSignal
          ? AbortSignal.any([scopedSignal, runAbortSignal])
          : (scopedSignal ?? runAbortSignal);
      // Cast to output type for easier property access - the discriminated union
      // ensures type safety at the schema level, but inside the execute function
      // we need access to all possible properties
      const input = inputData as ProcessorStepOutput & {
        processorStates?: Map<string, ProcessorState>;
        lateSignalSink?: ProcessorLateSignalSink;
      };
      const {
        phase,
        messages,
        messageList,
        stepNumber,
        runId: agentRunId,
        systemMessages,
        part,
        streamParts,
        state,
        result: outputResult,
        finishReason,
        providerMetadata,
        toolCalls,
        text,
        retryCount,
        // inputStep phase fields for model/tools configuration
        model,
        tools,
        toolChoice,
        activeTools,
        providerOptions,
        modelSettings,
        structuredOutput,
        steps,
        usage,
        messageId,
        rotateResponseMessageId,
        // toolResult phase fields
        toolName,
        toolCallId,
        args: toolCallArgs,
        toolResultValue,
        modelOutput,
        providerExecuted,
        // Shared processor states map for accessing persisted state
        processorStates,
        // Receives sendSignal calls made after the creating durable step returned
        lateSignalSink,
      } = input;

      // Create a minimal abort function that throws TripWire
      const abort = (reason?: string, options?: { retry?: boolean; metadata?: unknown }): never => {
        throw new TripWire(reason || `Tripwire triggered by ${processor.id}`, options, processor.id);
      };
      const initialMessageId = messageId;
      let currentMessageId = messageId;
      const rotateCurrentResponseMessageId = rotateResponseMessageId
        ? () => {
            currentMessageId = rotateResponseMessageId();
            return currentMessageId;
          }
        : undefined;
      const defaultOutputResult: OutputResult = {
        text: '',
        usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
        finishReason: 'unknown',
        steps: [],
      };

      const buildProcessorSpanInput = () => {
        switch (phase) {
          case 'input':
            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(systemMessages ? { systemMessages } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          case 'inputStep': {
            const summarizedModel = summarizeProcessorModelForSpan(model);
            const summarizedTools = summarizeProcessorToolsForSpan(tools);
            const summarizedToolChoice = summarizeToolChoiceForSpan(toolChoice, tools);
            const summarizedActiveTools = summarizeActiveToolsForSpan(activeTools, tools);

            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(systemMessages ? { systemMessages } : {}),
              ...(stepNumber !== undefined ? { stepNumber } : {}),
              ...(currentMessageId ? { messageId: currentMessageId } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
              ...(summarizedModel ? { model: summarizedModel } : {}),
              ...(summarizedTools ? { tools: summarizedTools } : {}),
              ...(summarizedToolChoice ? { toolChoice: summarizedToolChoice } : {}),
              ...(summarizedActiveTools ? { activeTools: summarizedActiveTools } : {}),
            };
          }
          case 'outputResult': {
            const summarizedResult = summarizeProcessorResultForSpan(outputResult ?? defaultOutputResult);

            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(summarizedResult ? { result: summarizedResult } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          }
          case 'outputStep':
            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(systemMessages ? { systemMessages } : {}),
              ...(stepNumber !== undefined ? { stepNumber } : {}),
              ...(finishReason !== undefined ? { finishReason } : {}),
              ...(text !== undefined ? { text } : {}),
              ...(toolCalls !== undefined ? { toolCalls } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          case 'toolResult':
            return {
              ...(stepNumber !== undefined ? { stepNumber } : {}),
              ...(toolName !== undefined ? { toolName } : {}),
              ...(toolCallId !== undefined ? { toolCallId } : {}),
              ...(providerExecuted !== undefined ? { providerExecuted } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          default:
            return undefined;
        }
      };

      const buildProcessorSpanOutput = (result: unknown) => {
        if (result === null || typeof result !== 'object' || Array.isArray(result)) {
          return result;
        }

        const payload = result as Record<string, unknown>;
        switch (phase) {
          case 'input':
            return {
              ...(Array.isArray(payload.messages) &&
              !areProcessorMessageArraysEqual(messages as unknown[] | undefined, payload.messages)
                ? { messages: payload.messages }
                : {}),
              ...(Array.isArray(payload.systemMessages) &&
              !areProcessorMessageArraysEqual(systemMessages as unknown[] | undefined, payload.systemMessages)
                ? { systemMessages: payload.systemMessages }
                : {}),
            };
          case 'inputStep': {
            const output: Record<string, unknown> = {};

            if (
              Array.isArray(payload.messages) &&
              !areProcessorMessageArraysEqual(messages as unknown[] | undefined, payload.messages)
            ) {
              output.messages = payload.messages;
            }

            if (
              Array.isArray(payload.systemMessages) &&
              !areProcessorMessageArraysEqual(systemMessages as unknown[] | undefined, payload.systemMessages)
            ) {
              output.systemMessages = payload.systemMessages;
            }

            if (payload.messageId !== undefined && payload.messageId !== initialMessageId) {
              output.messageId = payload.messageId;
            }

            if (payload.model !== undefined && payload.model !== model) {
              const summarizedModel = summarizeProcessorModelForSpan(payload.model);
              if (summarizedModel) {
                output.model = summarizedModel;
              }
            }

            if (payload.tools !== undefined && payload.tools !== tools) {
              const summarizedTools = summarizeProcessorToolsForSpan(payload.tools);
              if (summarizedTools) {
                output.tools = summarizedTools;
              }
            }

            if (payload.toolChoice !== undefined && payload.toolChoice !== toolChoice) {
              const summarizedToolChoice = summarizeToolChoiceForSpan(payload.toolChoice, payload.tools ?? tools);
              if (summarizedToolChoice) {
                output.toolChoice = summarizedToolChoice;
              }
            }

            if (payload.activeTools !== undefined && payload.activeTools !== activeTools) {
              const summarizedActiveTools = summarizeActiveToolsForSpan(payload.activeTools, payload.tools ?? tools);
              if (summarizedActiveTools) {
                output.activeTools = summarizedActiveTools;
              }
            }

            if (payload.retryCount !== undefined && payload.retryCount !== retryCount) {
              output.retryCount = payload.retryCount;
            }

            return output;
          }
          case 'outputResult':
          case 'outputStep':
          case 'toolResult':
            return {
              ...(Array.isArray(payload.messages) &&
              !areProcessorMessageArraysEqual(messages as unknown[] | undefined, payload.messages)
                ? { messages: payload.messages }
                : {}),
              ...(Array.isArray(payload.systemMessages) &&
              !areProcessorMessageArraysEqual(systemMessages as unknown[] | undefined, payload.systemMessages)
                ? { systemMessages: payload.systemMessages }
                : {}),
            };
          default:
            return undefined;
        }
      };

      // Early return if processor doesn't implement this phase - no span created
      // This prevents empty spans for phases the processor doesn't handle
      if (!hasPhaseMethod(phase)) {
        return input;
      }

      // Create processor span for non-stream phases
      // outputStream phase doesn't need its own span (stream chunks are already tracked)
      const currentSpan = observabilityContext.tracingContext?.currentSpan;

      // Find appropriate parent span:
      // - For input/outputResult: find AGENT_RUN (processor runs once at start/end)
      // - For inputStep/outputStep/toolResult: find MODEL_STEP (processor runs per LLM call / tool round-trip)
      // - For outputStream: the MODEL_STEP whose stream is processed, else AGENT_RUN. Durable agents stay
      //   on AGENT_RUN because their stream runs with the agent run's context; their tool-result chunks
      //   do carry a step, but they reuse the span that is already open
      // When workflow is executed, currentSpan is WORKFLOW_STEP, so we walk up the parent chain
      // Fall back to currentSpan only when its tree can reach exporters — otherwise
      // the public processor span would export as an orphan trace root.
      const fallbackSpan = currentSpan && getRootExportSpan(currentSpan) ? currentSpan : undefined;
      const parentSpan =
        phase === 'inputStep' || phase === 'outputStep' || phase === 'toolResult'
          ? currentSpan?.findParent(SpanType.MODEL_STEP) || fallbackSpan
          : (phase === 'outputStream' && findOwnModelStepSpan(currentSpan)) ||
            currentSpan?.findParent(SpanType.AGENT_RUN) ||
            fallbackSpan;

      const processorSpan =
        phase !== 'outputStream'
          ? parentSpan?.createChildSpan({
              type: resolveProcessorSpanType(processor) ?? SpanType.PROCESSOR_RUN,
              name: resolveProcessorSpanName(
                processor,
                toProcessorSpanPhase(phase),
                `${getSpanNamePrefix(phase)}: ${processor.id}`,
              ),
              entityType: getProcessorEntityType(phase),
              entityId: processor.id,
              entityName: processor.name ?? processor.id,
              input: buildProcessorSpanInput(),
              attributes: {
                ...resolveProcessorSpanAttributes(processor, phase),
                processorExecutor: 'workflow',
                // Read processorIndex from processor (set in combineProcessorsIntoWorkflow)
                processorIndex: processor.processorIndex,
              },
            })
          : undefined;

      // Create observability context with processor span so internal agent calls nest correctly
      const processorObservabilityContext: ObservabilityContext | undefined = createObservabilityContext(
        processorSpan ? { currentSpan: processorSpan } : observabilityContext.tracingContext,
      );

      // If processorStates map is provided (from ProcessorRunner), use it to get this processor's state
      // Otherwise fall back to the state passed in inputData
      let processorState: Record<string, unknown>;
      let processorRuntimeState: ProcessorState | undefined;
      if (processorStates) {
        // Get or create the ProcessorState for this processor
        let ps = processorStates.get(processor.id);
        if (!ps) {
          ps = new ProcessorState();
          processorStates.set(processor.id, ps);
        }
        processorRuntimeState = ps;
        processorState = ps.customState;
      } else {
        processorState = state ?? {};
      }

      // Base context for all processor methods - includes requestContext for memory processors
      // and observabilityContext for proper span nesting when processors call internal agents
      // state is per-processor state that persists across all method calls within this request
      const processorWriter: ProcessorStreamWriter | undefined = outputWriter
        ? {
            custom: async <T extends { type: string }>(data: T) => {
              await outputWriter(data as any);
            },
          }
        : undefined;
      const processorMessageList =
        messageList ??
        (Array.isArray(messages)
          ? new MessageList()
              .add(messages as MastraDBMessage[], 'input')
              .addSystem((systemMessages ?? []) as CoreMessage[])
          : undefined);

      const baseContext = {
        abort,
        retryCount: retryCount ?? 0,
        requestContext,
        ...processorObservabilityContext,
        state: processorState,
        writer: processorWriter,
        abortSignal,
        messageId: currentMessageId,
        rotateResponseMessageId: rotateCurrentResponseMessageId,
        ...(processorMessageList
          ? {
              sendSignal: createProcessorSendSignal({
                messageList: processorMessageList,
                writer: processorWriter,
                rotateResponseMessageId: rotateCurrentResponseMessageId,
                lateSink: mastra?.__getRunScope(workflowRunId)?.get(PROCESSOR_LATE_SIGNAL_SINK) ?? lateSignalSink,
              }),
            }
          : {}),
      };

      // Pass-through data that should flow to the next processor in a chain
      // This enables processor workflows to use .then(), .parallel(), .branch(), etc.
      const passThrough = {
        lateSignalSink,
        phase,
        runId: agentRunId,
        // Auto-create MessageList from messages if not provided
        // This enables running processor workflows from the UI where messageList can't be serialized
        messageList: processorMessageList,
        stepNumber,
        systemMessages,
        streamParts,
        state: processorState,
        processorStates,
        result: outputResult,
        finishReason,
        providerMetadata,
        toolCalls,
        text,
        retryCount,
        // inputStep phase fields for model/tools configuration
        model,
        tools,
        toolChoice,
        activeTools,
        providerOptions,
        modelSettings,
        structuredOutput,
        steps,
        usage,
        messageId: currentMessageId,
        rotateResponseMessageId: rotateCurrentResponseMessageId,
        // toolResult phase fields — passed through so chained processor steps can read them
        toolName,
        toolCallId,
        args: toolCallArgs,
        toolResultValue,
        modelOutput,
        providerExecuted,
      };

      // Helper to execute phase with proper span lifecycle management
      // Uses executeWithContext to set the processor span as the active OTEL context,
      // so auto-instrumented operations inside processors nest correctly under the span.
      const executePhaseWithSpan = async <T>(fn: () => Promise<T>): Promise<T> => {
        // Recorded around the phase rather than per branch below: every phase can
        // mutate the list, and the legacy runner records the same log, so a trace
        // would otherwise show or hide a processor's edits depending only on which
        // executor ran it.
        const recordingList = processorSpan ? processorMessageList : undefined;
        if (recordingList) initContextStorage();
        recordingList?.startRecording(processorSpan);
        const takeMutations = () => {
          const mutations = recordingList?.stopRecording(processorSpan) ?? [];
          return mutations.length > 0 ? { messageListMutations: mutations } : undefined;
        };
        try {
          const result = await executeWithContext({ span: processorSpan, fn });
          processorSpan?.end({ output: buildProcessorSpanOutput(result), attributes: takeMutations() });
          return result;
        } catch (error) {
          const mutationAttributes = takeMutations();
          // TripWire errors should end span but bubble up to halt the workflow
          if (error instanceof TripWire) {
            processorSpan?.error({
              error,
              endSpan: true,
              attributes: {
                ...mutationAttributes,
                tripwireAbort: {
                  reason: error.message,
                  retry: error.options?.retry,
                  metadata: error.options?.metadata,
                },
              },
            });
          } else {
            processorSpan?.error({ error: error as Error, endSpan: true, attributes: mutationAttributes });
          }
          throw error;
        }
      };

      // Execute the phase with span lifecycle management
      return executePhaseWithSpan(async () => {
        switch (phase) {
          case 'input': {
            if (processor.processInput) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processInput phase`,
                });
              }

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = passThrough.messageList.makeMessageSourceChecker();

              const result = await processor.processInput({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: passThrough.messageList,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
              });

              if (result instanceof MessageList) {
                // Validate same instance
                if (result !== passThrough.messageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                // Processor returned an array of messages
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'input',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                // Processor returned { messages, systemMessages }
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'input',
                );
                passThrough.messageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: passThrough.messageList.getSystemMessages(),
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          case 'inputStep': {
            if (processor.processInputStep) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processInputStep phase`,
                });
              }

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = passThrough.messageList.makeMessageSourceChecker();

              const result = await processor.processInputStep({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: passThrough.messageList,
                stepNumber: stepNumber ?? 0,
                runId: agentRunId,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
                // Pass model/tools configuration fields - types match ProcessInputStepArgs
                model: model!,
                tools,
                toolChoice,
                activeTools,
                providerOptions,
                modelSettings,
                structuredOutput,
                steps: steps ?? [],
                messageId: currentMessageId,
                rotateResponseMessageId: rotateCurrentResponseMessageId,
              });

              const validatedResult = await ProcessorRunner.validateAndFormatProcessInputStepResult(result, {
                messageList: passThrough.messageList,
                processor,
                stepNumber: stepNumber ?? 0,
              });

              if (validatedResult.messages) {
                ProcessorRunner.applyMessagesToMessageList(
                  validatedResult.messages,
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                );
              }

              if (validatedResult.systemMessages) {
                passThrough.messageList.replaceAllSystemMessages(validatedResult.systemMessages as CoreMessage[]);
              }

              // Preserve messages in return - passThrough doesn't include messages,
              // so we must explicitly include it to avoid losing it for subsequent steps.
              // Unless the processor returned its own array, hand on the list as it is now: it may have
              // removed or added messages through the messageList, and a later processor that returns
              // the stale array would otherwise put removed messages back.
              return {
                ...passThrough,
                ...validatedResult,
                // PF-7309: decide a processor-returned structured-output schema after every processor.
                ...(validatedResult.structuredOutput !== undefined
                  ? {
                      structuredOutput: mergeStructuredOutputSourceDecision(
                        structuredOutput,
                        validatedResult.structuredOutput,
                      ),
                    }
                  : {}),
                messages: validatedResult.messages ?? passThrough.messageList.get.all.db(),
                runId: agentRunId,
                systemMessages: passThrough.messageList.getSystemMessages(),
                ...(currentMessageId ? { messageId: validatedResult.messageId ?? currentMessageId } : {}),
              };
            }
            return { ...passThrough, messages };
          }

          case 'outputStream': {
            if (processor.processOutputStream && part) {
              // Use processorState (from the shared processorStates Map) so state persists
              // across processOutputStream and processOutputResult calls
              const mutableState = processorState;
              endOutputStreamSpanOutsideStep(
                processorRuntimeState,
                processor.id,
                part as ChunkType,
                parentSpan,
                (streamParts ?? []).length,
              );
              let processorSpan = processorRuntimeState?.getWorkflowOutputStreamSpan(processor.id);

              if (!processorSpan && parentSpan) {
                // First chunk - create span for this processor
                processorSpan = parentSpan.createChildSpan({
                  type: resolveProcessorSpanType(processor) ?? SpanType.PROCESSOR_RUN,
                  name: resolveProcessorSpanName(processor, 'output', `output stream processor: ${processor.id}`),
                  entityType: EntityType.OUTPUT_PROCESSOR,
                  entityId: processor.id,
                  entityName: processor.name ?? processor.id,
                  attributes: {
                    ...resolveProcessorSpanAttributes(processor, 'outputStream'),
                    processorExecutor: 'workflow',
                    processorIndex: processor.processorIndex,
                  },
                });
                processorRuntimeState?.setWorkflowOutputStreamSpan(processor.id, processorSpan);
              }

              // Create observability context with processor span for internal agent calls
              const processorObservabilityContext = createObservabilityContext(
                processorSpan ? { currentSpan: processorSpan } : baseContext.tracingContext,
              );

              // Handle outputStream span lifecycle explicitly (not via executePhaseWithSpan)
              // because outputStream uses a per-processor span stored in mutableState
              // Accumulates time spent inside the hook across chunks, beside the span.
              const hookDurationKey = `${OUTPUT_STREAM_HOOK_DURATION_KEY_PREFIX}${processor.id}`;
              const readHookDurationMs = () => (mutableState[hookDurationKey] as number | undefined) ?? 0;
              let result: ChunkType | null | undefined;
              try {
                const hookStart = performance.now();
                const stashedBefore = mutableState[REPROCESS_PART_KEY];
                try {
                  result = await processor.processOutputStream({
                    ...baseContext,
                    ...processorObservabilityContext,
                    part: part as ChunkType,
                    streamParts: (streamParts ?? []) as ChunkType[],
                    state: mutableState,
                    messageList: passThrough.messageList, // Optional for stream processing
                  });
                } finally {
                  mutableState[hookDurationKey] = readHookDurationMs() + (performance.now() - hookStart);
                }
                // Bind what this step returns or stashes to the tool terminal occurrence that entered it
                // (mirroring default `createStepFromProcessor` so evented processor workflows keep edits bound).
                carryToolTerminalSource(part, result);
                const stashed = mutableState[REPROCESS_PART_KEY];
                if (stashed !== stashedBefore) carryToolTerminalSource(part, stashed);

                // Shared runtime state owns a span across chunks. Without it,
                // this invocation owns the span and must end it directly.
                if (processorRuntimeState) {
                  if (part && (part as ChunkType).type === 'finish') {
                    processorRuntimeState.endWorkflowOutputStreamSpan(processor.id, {
                      output: { totalChunks: (streamParts ?? []).length },
                      attributes: { hookDurationMs: readHookDurationMs() },
                    });
                  }
                } else if (part && (part as ChunkType).type === 'finish') {
                  processorSpan?.end({
                    output: { totalChunks: (streamParts ?? []).length },
                    attributes: { hookDurationMs: readHookDurationMs() },
                  });
                }
                if (part && (part as ChunkType).type === 'finish') {
                  // The span itself lives on processorRuntimeState (see its
                  // set/end/error helpers); only the hook-duration bookkeeping
                  // below still uses mutableState.
                  delete mutableState[hookDurationKey];
                }
                endOutputStreamSpanAtStepEnd(
                  processorRuntimeState,
                  processor.id,
                  part as ChunkType,
                  (streamParts ?? []).length,
                );
              } catch (error) {
                // End span with error and clean up state
                if (error instanceof TripWire) {
                  const spanError = {
                    error,
                    endSpan: true,
                    attributes: {
                      hookDurationMs: readHookDurationMs(),
                      tripwireAbort: {
                        reason: error.message,
                        retry: error.options?.retry,
                        metadata: error.options?.metadata,
                      },
                    },
                  };
                  if (processorRuntimeState) {
                    processorRuntimeState.errorWorkflowOutputStreamSpan(processor.id, spanError);
                  } else {
                    processorSpan?.error(spanError);
                  }
                } else {
                  const spanError = {
                    error: error as Error,
                    endSpan: true,
                    attributes: { hookDurationMs: readHookDurationMs() },
                  };
                  if (processorRuntimeState) {
                    processorRuntimeState.errorWorkflowOutputStreamSpan(processor.id, spanError);
                  } else {
                    processorSpan?.error(spanError);
                  }
                }
                delete mutableState[hookDurationKey];
                throw error;
              }

              return { ...passThrough, state: mutableState, part: result };
            }
            return { ...passThrough, part };
          }

          case 'outputResult': {
            if (processor.processOutputResult) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processOutputResult phase`,
                });
              }

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = passThrough.messageList.makeMessageSourceChecker();

              const defaultResult: OutputResult = {
                text: '',
                usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
                finishReason: 'unknown',
                steps: [],
              };

              const result = await processor.processOutputResult({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: passThrough.messageList,
                result: (passThrough.result as OutputResult) ?? defaultResult,
              });

              if (result instanceof MessageList) {
                // Validate same instance
                if (result !== passThrough.messageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                // Processor returned an array of messages
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                // Processor returned { messages, systemMessages }
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                passThrough.messageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: passThrough.messageList.getSystemMessages(),
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          case 'outputStep': {
            if (processor.processOutputStep) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processOutputStep phase`,
                });
              }

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = passThrough.messageList.makeMessageSourceChecker();

              const defaultUsage: LanguageModelUsage = {
                inputTokens: undefined,
                outputTokens: undefined,
                totalTokens: undefined,
              };
              const result = await processor.processOutputStep({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: passThrough.messageList,
                stepNumber: stepNumber ?? 0,
                finishReason,
                providerMetadata: providerMetadata as ProviderMetadata | undefined,
                toolCalls: toolCalls as any,
                text,
                usage: (usage as LanguageModelUsage) ?? defaultUsage,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
                steps: steps ?? [],
              });

              if (result instanceof MessageList) {
                // Validate same instance
                if (result !== passThrough.messageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                // Processor returned an array of messages
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                // Processor returned { messages, systemMessages }
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                passThrough.messageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: passThrough.messageList.getSystemMessages(),
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          case 'toolResult': {
            if (processor.processToolResult) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processToolResult phase`,
                });
              }

              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = passThrough.messageList.makeMessageSourceChecker();

              const result = await processor.processToolResult({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: passThrough.messageList,
                stepNumber: stepNumber ?? 0,
                toolName: toolName ?? '',
                toolCallId: toolCallId ?? '',
                args: toolCallArgs,
                result: toolResultValue,
                // The mapping an earlier processor committed, not the original.
                modelOutput: latestProcessedModelOutput(passThrough.messageList, toolCallId ?? '', modelOutput),
                providerExecuted,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
                steps: steps ?? [],
              });

              if (result instanceof MessageList) {
                if (result !== passThrough.messageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getAllSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                passThrough.messageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: typedResult.systemMessages,
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          default:
            return { ...passThrough, messages };
        }
      });
    },
    component: 'PROCESSOR',
  } satisfies Step<
    `processor:${TProcessorId}`,
    unknown,
    InferStandardSchemaOutput<typeof ProcessorStepSchema>,
    InferStandardSchemaOutput<typeof ProcessorStepOutputSchema>,
    unknown,
    unknown,
    DefaultEngineType
  > & { processorId: TProcessorId };
}

/**
 * Builds a workflow on the evented execution engine: each step is an event on
 * the Mastra host's pubsub, so any worker can run the next one.
 *
 * In one process it runs on any pubsub, including the default one. Running it
 * on several processes needs a pubsub that redelivers unacknowledged events and
 * a workflows store with step guards.
 *
 * @see https://mastra.ai/docs/server/pubsub#evented-workflows-and-agents
 */
export function createWorkflow<
  TWorkflowId extends string = string,
  TInputSchema extends PublicSchema<any> = PublicSchema<any>,
  TOutputSchema extends PublicSchema<any> = PublicSchema<any>,
  TStateSchema extends PublicSchema<any> | undefined = undefined,
  TSteps extends Step<string, any, any, any, any, any, EventedEngineType>[] = Step<
    string,
    any,
    any,
    any,
    any,
    any,
    EventedEngineType
  >[],
  TRequestContextSchema extends PublicSchema<any> | undefined = undefined,
  TStorageVersion extends 1 | 2 = 1,
>(
  params: CreateWorkflowParams<
    TWorkflowId,
    TStateSchema,
    TInputSchema,
    TOutputSchema,
    TSteps,
    TRequestContextSchema,
    TStorageVersion
  >,
) {
  const eventProcessor = new WorkflowEventProcessor({ mastra: params.mastra! });
  const executionEngine = new EventedExecutionEngine({
    mastra: params.mastra!,
    eventProcessor,
    options: {
      validateInputs: params.options?.validateInputs ?? true,
      shouldPersistSnapshot:
        params.options?.shouldPersistSnapshot ?? (params.type === 'processor' ? () => false : () => true),
      pruneSnapshot: params.options?.pruneSnapshot,
      persistedRequestContext: params.options?.persistedRequestContext,
      allowUnclaimedResumes: params.options?.allowUnclaimedResumes,
      tracingPolicy: params.options?.tracingPolicy,
      onStart: params.options?.onStart,
      onFinish: params.options?.onFinish,
      onError: params.options?.onError,
    },
  });
  return new EventedWorkflow<
    EventedEngineType,
    TSteps,
    TWorkflowId,
    InferSchemaOutput<TStateSchema>,
    InferPublicSchema<TInputSchema>,
    InferPublicSchema<TOutputSchema>,
    InferPublicSchema<TInputSchema>,
    TStorageVersion,
    InferPublicSchemaInput<TInputSchema>
  >({
    ...(params as any),
    executionEngine,
  });
}

export class EventedWorkflow<
  TEngineType = EventedEngineType,
  TSteps extends Step<string, any, any>[] = Step<string, any, any>[],
  TWorkflowId extends string = string,
  TState = unknown,
  TInput = unknown,
  TOutput = unknown,
  TPrevSchema = TInput,
  TStorageVersion extends 1 | 2 = any,
  TRawInput = TInput,
> extends Workflow<
  TEngineType,
  TSteps,
  TWorkflowId,
  TState,
  TInput,
  TOutput,
  TPrevSchema,
  unknown,
  TStorageVersion,
  TRawInput
> {
  constructor(params: WorkflowConfig<TWorkflowId, TState, TInput, TOutput, TSteps, unknown, TStorageVersion>) {
    if (params.options?.executionMode === 'transient') {
      throw new Error('Evented workflows require durable execution');
    }
    super(params);
    this.engineType = 'evented';
  }

  __registerMastra(mastra: Mastra) {
    super.__registerMastra(mastra);
    this.executionEngine.__registerMastra(mastra);
  }

  async createRun(options?: {
    runId?: string;
    resourceId?: string;
    disableScorers?: boolean;
    [TRANSIENT_EXECUTION_SYMBOL]?: boolean;
  }): Promise<RunWithRawInput<TEngineType, TSteps, TState, TInput, TOutput, unknown, TRawInput, TStorageVersion>> {
    // Taken before the first await: concurrent parent runs share this workflow instance, so a
    // later execute() would otherwise swap in its own input and state.
    const nestedRun = this.takeNestedRun();
    if (this.stepFlow.length === 0) {
      throw new Error(
        'Execution flow of workflow is not defined. Add steps to the workflow via .then(), .branch(), etc.',
      );
    }
    if (!this.executionGraph.steps) {
      throw new Error('Uncommitted step flow changes detected. Call .commit() to register the steps.');
    }
    if (options?.[TRANSIENT_EXECUTION_SYMBOL] === true) {
      throw new Error('Evented workflows cannot run inside transient workflows');
    }

    // The evented engine cannot function without a Mastra host — it is the
    // source of the pubsub transport, snapshot storage, and agent/workflow
    // resolution. Construction legitimately precedes registration (builders
    // create workflows first; `__registerMastra` wires the host later), so
    // enforce the precondition here rather than in the constructor. Without
    // this guard the run would start and then hang or fail deep inside the
    // event processor, far from the actual mistake.
    if (!this.mastra) {
      throw new MastraError({
        id: 'EVENTED_WORKFLOW_MASTRA_HOST_REQUIRED',
        domain: ErrorDomain.MASTRA,
        category: ErrorCategory.USER,
        text:
          `Workflow "${this.id}" runs on the evented execution engine, which requires a Mastra host. ` +
          `Register this workflow on a Mastra instance (e.g. \`new Mastra({ workflows: { ${this.id}: workflow } })\`) before calling createRun().`,
        details: { workflowId: this.id },
      });
    }

    const usesCustomGeneratedRunId = !options?.runId && Boolean(this.mastra?.getIdGenerator());
    const runIdToUse =
      options?.runId ||
      this.mastra?.generateId({
        idType: 'run',
        source: 'workflow',
        entityId: this.id,
        resourceId: options?.resourceId,
      }) ||
      randomUUID();

    const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');

    const supportsConcurrentUpdates = workflowsStore?.supportsConcurrentUpdates?.() ?? false;
    if (workflowsStore && !supportsConcurrentUpdates) {
      const storageName = this.mastra?.getStorage()?.name ?? 'The configured storage';
      throw new MastraError({
        id: 'ATOMIC_STORAGE_OPERATIONS_NOT_SUPPORTED',
        domain: ErrorDomain.MASTRA,
        category: ErrorCategory.USER,
        text:
          `Workflow "${this.id}" runs on the evented execution engine, which advances steps from concurrent workers and therefore requires a storage adapter whose workflows domain applies concurrent updates atomically (\`supportsConcurrentUpdates()\`). ${storageName} storage reports that it does not. ` +
          `Storage adapters that do: @mastra/libsql, @mastra/pg, @mastra/mysql, @mastra/mssql, @mastra/oracledb, @mastra/mongodb, @mastra/dynamodb, @mastra/spanner, @mastra/dsql, @mastra/upstash and @mastra/convex. ` +
          `Workflows created with \`createWorkflow\` from \`@mastra/core/workflows/evented\` run on this engine, as do workflows that declare \`schedule\` while \`MASTRA_WORKERS\` is set. Durable agents on such a store fall back to the in-process engine with a warning instead of failing here.`,
        details: { workflowId: this.id, storage: storageName },
      });
    }

    // Internal workflows are left out: they run where they were registered, except an evented
    // agent's loop, which the agent's execution engine checks.
    if (!this.isInternal) warnUnsupportedEventedSetup(this.mastra, workflowsStore);

    const open = async () => {
      const cachedRun = this.liveRun(runIdToUse);
      const shouldPersistSnapshot = this.options?.shouldPersistSnapshot?.({
        workflowStatus: cachedRun?.workflowRunStatus ?? 'pending',
        stepResults: {},
      });

      // A freshly-minted run for a workflow that never persists a snapshot cannot have
      // a stored row, so this existence read would be a guaranteed miss. Skipping it
      // avoids a storage round trip on every createRun for transient workflows (#19015).
      const { storageVersion, existsInStorage, stored } = await this.resolveRunStorage({
        runId: runIdToUse,
        reopen: !!options?.runId,
        cachedRun,
        nestedRun,
        lookUpStoredRun: !!shouldPersistSnapshot || !!options?.runId || usesCustomGeneratedRunId,
      });

      // Read again after the storage await: a held instance may have been evicted meanwhile.
      const hooks = this.runCacheHooks(runIdToUse, () => run);
      const run: Run<TEngineType, TSteps, TState, TInput, TOutput, unknown, TStorageVersion> =
        this.liveRun(runIdToUse) ??
        new EventedRun({
          workflowId: this.id,
          runId: runIdToUse,
          parentWorkflow: stored?.parentWorkflow,
          // A reopen without a resourceId keeps the one the run was stored under.
          resourceId: options?.resourceId ?? stored?.resourceId,
          isInternalWorkflow: this.isInternal,
          executionEngine: this.executionEngine,
          executionGraph: this.executionGraph,
          serializedStepGraph: this.serializedStepGraph,
          mastra: this.mastra,
          retryConfig: this.retryConfig,
          ...hooks,
          workflowSteps: this.steps,
          validateInputs: this.options?.validateInputs,
          inputSchema: this.inputSchema,
          stateSchema: this.stateSchema,
          workflowEngineType: this.engineType,
          tracingPolicy: this.options?.tracingPolicy,
          storageVersion,
        });

      const wasCached = this.runs.get(runIdToUse) === run;
      this.cacheRun(run);

      // Sync status from storage to in-memory run (fixes status tracking across workflow instances)
      const restartableStartGeneration = stored ? this.claimRestartableStart(runIdToUse, stored) : undefined;
      if (restartableStartGeneration) {
        run.workflowRunStatus = 'pending';
        run.admitRestartableStart(restartableStartGeneration);
      } else if (stored) {
        run.workflowRunStatus = stored.status;
      }
      // A reopen does not execute, so no later settle would evict a run stored as suspended.
      if (stored?.status === 'suspended' && !wasCached) hooks.registration.evict();

      if (!existsInStorage && shouldPersistSnapshot) {
        const lifecycleExecution = {
          executionGeneration: createWorkflowExecutionGeneration(),
          lifecycleResumeAttempt: 0,
          lifecycleStepStates: {},
        };
        const initialSnapshot: WorkflowRunState = {
          ...lifecycleExecution,
          runId: runIdToUse,
          status: 'pending',
          value: {},
          context: {} as WorkflowRunState['context'],
          activePaths: [],
          serializedStepGraph: this.serializedStepGraph,
          activeStepsPath: {},
          suspendedPaths: {},
          resumeLabels: {},
          waitingPaths: {},
          result: undefined,
          error: undefined,
          timestamp: Date.now(),
        };
        await run.runStorage.writeSnapshot(
          this.options?.pruneSnapshot && run.storageVersion === 1
            ? {
                ...this.options.pruneSnapshot({ snapshot: initialSnapshot, workflowStatus: 'pending' }),
                ...lifecycleExecution,
              }
            : initialSnapshot,
          options?.resourceId,
        );
      }

      if (workflowsStore && ((!existsInStorage && shouldPersistSnapshot) || stored?.status === 'pending'))
        await run.getLifecycleExecutionIdentity();
      return run;
    };
    // Only a caller-named run id can already have an instance; a minted one opens directly.
    return (options?.runId || usesCustomGeneratedRunId ? this.openRunOnce(runIdToUse, open) : open()) as Promise<
      RunWithRawInput<TEngineType, TSteps, TState, TInput, TOutput, unknown, TRawInput, TStorageVersion>
    >;
  }
}

export class EventedRun<
  TEngineType = EventedEngineType,
  TSteps extends Step<string, any, any>[] = Step<string, any, any>[],
  TState = unknown,
  TInput = unknown,
  TOutput = unknown,
  TStorageVersion extends 1 | 2 = any,
> extends Run<TEngineType, TSteps, TState, TInput, TOutput, unknown, TStorageVersion> {
  private abortHandlerInstalled = false;
  private abortHandlerController?: AbortController;
  private abortHandler?: () => void;
  private cancelDispatchPromise?: Promise<boolean>;

  constructor(params: {
    workflowId: string;
    runId: string;
    parentWorkflow?: NestedWorkflowParent;
    resourceId?: string;
    isInternalWorkflow?: boolean;
    executionEngine: ExecutionEngine;
    executionGraph: ExecutionGraph;
    serializedStepGraph: SerializedStepFlowEntry[];
    mastra?: Mastra;
    retryConfig?: {
      attempts?: number;
      delay?: number;
    };
    cleanup?: () => void;
    registration?: { evict(): void; reattach(): void };
    workflowSteps: Record<string, StepWithComponent>;
    validateInputs?: boolean;
    inputSchema?: StandardSchemaWithJSON<TInput>;
    stateSchema?: StandardSchemaWithJSON<TState>;
    workflowEngineType: WorkflowEngineType;
    tracingPolicy?: TracingPolicy;
    storageVersion?: 1 | 2;
  }) {
    super(params);
    this.serializedStepGraph = params.serializedStepGraph;
    this.setupAbortHandler();
  }

  protected override adoptLifecycleExecution(lifecycleExecution: {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  }) {
    // Restart/time-travel creates a new execution lineage on the same Run
    // handle. Cancellation state is lineage-scoped too: an already-aborted
    // controller and a memoized cancel dispatch from the previous generation
    // must never leak into the new one.
    this.detachAbortHandler();
    this.cancelDispatchPromise = undefined;
    super.adoptLifecycleExecution(lifecycleExecution);
    this.setupAbortHandler();
    // super.adoptLifecycleExecution() may install a fresh controller and abort
    // it immediately when a cancellation was admitted between the claim and
    // this adoption. An already-aborted signal never fires the handler just
    // installed above, so dispatch the workflow.cancel event explicitly —
    // otherwise the admitted cancellation is silently lost for this lineage.
    // The event carries the adopted tuple rather than a durable re-read: if
    // another claimant supersedes this lineage before the dispatch lands, the
    // processor's stale-generation check drops the event instead of canceling
    // the winning generation.
    if (this.abortController.signal.aborted) {
      void this.dispatchCancelEvent(lifecycleExecution).catch(() => {});
    }
  }

  protected override async assertLifecycleExecutionAdmission(
    lifecycleExecution: Parameters<Run['assertLifecycleExecutionAdmission']>[0],
  ): Promise<WorkflowRunHeader | null> {
    const stored = await super.assertLifecycleExecutionAdmission(lifecycleExecution);
    this.#assertNotCanceledBeforeStart(stored, lifecycleExecution);
    return stored;
  }

  /**
   * Refuses to start a run that was canceled first. Its row can still be `pending`, with the cancel
   * request on it, until a worker consumes the cancel.
   */
  #assertNotCanceledBeforeStart(
    stored: WorkflowRunHeader | null,
    lifecycleExecution: { executionGeneration: WorkflowExecutionGeneration; lifecycleResumeAttempt: number },
  ): void {
    const canceled =
      stored?.executionGeneration === lifecycleExecution.executionGeneration &&
      (stored.status === 'canceled' || !!workflowCancelRequestFor(stored.cancelRequest, lifecycleExecution));
    if (canceled) {
      throw new Error(
        `Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale: the run was canceled before it started`,
      );
    }
  }

  /** `onStart`, then once more the check that nobody canceled the run: another handle can while the callback runs. */
  async #runStartCallback(
    info: Parameters<ExecutionEngine['invokeStartCallback']>[0],
    lifecycleExecution: { executionGeneration: WorkflowExecutionGeneration; lifecycleResumeAttempt: number },
  ): Promise<void> {
    await this.executionEngine.invokeStartCallback(info);
    if (!this.executionEngine.options.onStart) return;
    this.#assertNotCanceledBeforeStart(await this.runStorage.loadHeader(), lifecycleExecution);
  }

  private completeWorkflowTracing(
    span: TracingContext['currentSpan'],
    completion: Parameters<typeof completeWorkflowSpan>[1],
  ): void {
    completeWorkflowSpan(span, completion);
  }

  private releaseWorkflowTracing(span: TracingContext['currentSpan']): void {
    if (span && this.mastra?.__getRunTracingContext(this.runId)?.currentSpan === span)
      this.mastra.__unregisterRunTracingContext(this.runId);
  }

  /** True while resumeStream() drives resume(); it closes the stream after setting its result. */
  #resumeStreamOwnsClose = false;

  /**
   * Set up abort signal handler to publish workflow.cancel event when abortController.abort() is called.
   * This ensures consistent cancellation behavior whether abort() is called directly or via cancel().
   */
  private setupAbortHandler(): void {
    if (this.abortHandlerInstalled) return;

    const abortController = this.abortController;
    const abortHandler = () => {
      void this.dispatchCancelEvent().catch(() => {});
    };
    this.abortHandlerController = abortController;
    this.abortHandler = abortHandler;
    this.abortHandlerInstalled = true;
    abortController.signal.addEventListener('abort', abortHandler, { once: true });
  }

  private detachAbortHandler(): void {
    if (this.abortHandlerController && this.abortHandler) {
      this.abortHandlerController.signal.removeEventListener('abort', this.abortHandler);
    }
    this.abortHandlerController = undefined;
    this.abortHandler = undefined;
    this.abortHandlerInstalled = false;
  }

  private dispatchCancelEvent(lifecycleExecution?: {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  }): Promise<boolean> {
    if (!this.cancelDispatchPromise) {
      const tuple = lifecycleExecution ? Promise.resolve(lifecycleExecution) : this.getLifecycleExecutionTuple();
      this.cancelDispatchPromise = tuple
        .then(async identity => {
          if (!this.mastra?.pubsub) return false;
          await this.mastra?.pubsub.publish('workflows', {
            type: 'workflow.cancel',
            runId: this.runId,
            data: {
              workflowId: this.workflowId,
              runId: this.runId,
              requestContext: (await this.runStorage.loadHeader())?.requestContext,
              ...(this.storageVersion === 2 && { storageVersion: 2 }),
              executionGeneration: identity.executionGeneration,
              lifecycleResumeAttempt: identity.lifecycleResumeAttempt,
              lifecycleStepStates: identity.lifecycleStepStates,
            },
          });
          return true;
        })
        .catch(err => {
          this.cancelDispatchPromise = undefined;
          this.mastra?.getLogger()?.error(`Failed to publish workflow.cancel for runId ${this.runId}:`, err);
          throw err;
        });
    }
    return this.cancelDispatchPromise;
  }

  start(params: {
    inputData?: TInput;
    requestContext?: RequestContext;
    initialState?: TState;
    perStep?: boolean;
    outputOptions?: {
      includeState?: boolean;
      includeResumeLabels?: boolean;
    };
    tracingContext?: TracingContext;
    actor?: ActorSignal;
  }): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    // Any rejection before the dispatch (validation, the start callback, span setup, a dispatch publish whose run no
    // worker took) reached no worker, so it is marked for callers that leave the run's end to the workers. A rejected
    // publish whose start a worker took doesn't reject: the run is dispatched. A value that cannot be marked (a broker
    // that rejects with a string) is wrapped in an Error that keeps it as its cause.
    const dispatch = { done: false };
    return this.runExecution(executionEpoch =>
      this.#executeStart(executionEpoch, params, dispatch).catch((error: unknown) => {
        if (dispatch.done) throw error;
        const markable =
          typeof error === 'object' && error !== null ? error : new Error(String(error), { cause: error });
        markUndispatched(markable);
        throw markable;
      }),
    );
  }

  /**
   * Start the run: validate, save its running snapshot and dispatch `workflow.start`, then wait for its result.
   * @param dispatch - Set to done once `workflow.start` was published
   */
  async #executeStart(
    executionEpoch: number,
    {
      inputData,
      initialState,
      requestContext,
      perStep,
      outputOptions,
      tracingContext,
      actor,
    }: Parameters<EventedRun<TEngineType, TSteps, TState, TInput, TOutput, TStorageVersion>['start']>[0],
    dispatch: { done: boolean },
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    // Add validation checks
    if (this.serializedStepGraph.length === 0) {
      throw new Error(
        'Execution flow of workflow is not defined. Add steps to the workflow via .then(), .branch(), etc.',
      );
    }
    if (!this.executionGraph.steps) {
      throw new Error('Uncommitted step flow changes detected. Call .commit() to register the steps.');
    }

    requestContext = requestContext ?? new RequestContext();

    const inputDataToUse = await this._validateInput(inputData);
    const initialStateToUse = await this._validateInitialState(initialState ?? ({} as TState));
    const lifecycleExecution = this.claimPendingLifecycleExecution();
    try {
      await this.assertLifecycleExecutionAdmission(lifecycleExecution);
    } catch (error) {
      if (
        this.workflowRunStatus === 'running' &&
        this.isCurrentLifecycleExecution(lifecycleExecution.executionGeneration)
      ) {
        this.workflowRunStatus = 'pending';
      }
      throw error;
    }

    // Pre-flight gate: runs ahead of the initial run-record write below, and rejects the caller
    // if it throws. createRun() has already persisted a pending record, which stays pending.
    try {
      await this.#runStartCallback(
        {
          runId: this.runId,
          workflowId: this.workflowId,
          resourceId: this.resourceId,
          getInitData: () => inputDataToUse,
          requestContext,
          state: initialStateToUse as Record<string, any>,
        },
        lifecycleExecution,
      );
    } catch (error) {
      // Cancellation or another lineage may supersede the hook while it awaits. Restore
      // pending only for the still-unclaimed preflight state; never overwrite cancellation.
      if (
        this.workflowRunStatus === 'running' &&
        this.isCurrentLifecycleExecution(lifecycleExecution.executionGeneration) &&
        !this.hasActiveLifecycleExecution(lifecycleExecution.executionGeneration)
      ) {
        this.workflowRunStatus = 'pending';
      }
      throw error;
    }
    if (
      this.workflowRunStatus !== 'running' ||
      !this.isCurrentLifecycleExecution(lifecycleExecution.executionGeneration)
    ) {
      throw new Error(`Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale`);
    }

    if (!this.mastra?.pubsub) {
      throw new Error('Mastra instance with pubsub is required for workflow execution');
    }

    // The evented engine runs steps from serialized pubsub events, which can't
    // carry the non-serializable AISpan. Create the WORKFLOW_RUN span here and
    // hold it on Mastra keyed by runId; the event processor nests each step's
    // spans under it (see `WorkflowEventProcessor.resolveRunTracingContext`).
    const workflowSpan = getOrCreateSpan({
      type: SpanType.WORKFLOW_RUN,
      outcome: null,
      name: `workflow run: '${this.workflowId}'`,
      entityType: EntityType.WORKFLOW_RUN,
      entityId: this.workflowId,
      entityName: this.workflowId,
      input: inputDataToUse,
      metadata: { resourceId: this.resourceId, runId: this.runId },
      tracingPolicy: this.tracingPolicy,
      tracingContext,
      requestContext,
      mastra: this.mastra,
    });
    this.workflowRunSpan = workflowSpan;
    if (workflowSpan) {
      this.mastra?.__registerRunTracingContext(this.runId, { currentSpan: workflowSpan });
    }

    // Always persist the initial run record regardless of shouldPersistSnapshot.
    // The evented engine relies on this record for parallel branch result
    // aggregation (aggregateBranchResults reads stepResults via storage).
    // It also carries the resume tracing context from the start: a worker in
    // another process that suspends this run has no live span to save it from.
    // It is `pending` until a worker takes the start (see `startEventId`), and marked as started so recovery tells it
    // from a run that was only created, whatever its input.
    const initialRunSnapshot: WorkflowRunState = {
      runId: this.runId,
      ...lifecycleExecution,
      serializedStepGraph: this.serializedStepGraph,
      status: 'pending',
      startRequested: true,
      value: {},
      context: inputDataToUse != null ? ({ input: inputDataToUse } as any) : ({} as any),
      requestContext: getPersistedRequestContext(requestContext.toJSON(), this.executionEngine),
      activePaths: [],
      activeStepsPath: {},
      suspendedPaths: {},
      resumeLabels: {},
      waitingPaths: {},
      tracingContext:
        this.executionEngine.options.resumeTracingContext ?? getWorkflowResumeTracingContext(workflowSpan),
      timestamp: Date.now(),
    };

    let result: WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>;
    let wroteStart = false;
    let dispatched = false;
    let settled = false;
    try {
      await this.runStorage.writeSnapshot(
        this.executionEngine.options?.pruneSnapshot && this.storageVersion === 1
          ? {
              ...this.executionEngine.options.pruneSnapshot({
                snapshot: initialRunSnapshot,
                workflowStatus: 'pending',
              }),
              ...lifecycleExecution,
              startRequested: true,
            }
          : initialRunSnapshot,
        this.resourceId,
      );
      wroteStart = true;
      result = await this.executionEngine.execute<
        TState,
        TInput,
        WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>
      >({
        workflowId: this.workflowId,
        runId: this.runId,
        ...lifecycleExecution,
        resourceId: this.resourceId,
        graph: this.executionGraph,
        serializedStepGraph: this.serializedStepGraph,
        input: inputDataToUse,
        initialState: initialStateToUse,
        pubsub: this.mastra.pubsub,
        retryConfig: this.retryConfig,
        requestContext,
        actor,
        abortController: this.abortController,
        perStep,
        outputOptions,
        storageVersion: this.storageVersion,
        onDispatched: () => {
          dispatched = true;
          dispatch.done = true;
        },
        settleRejectedStart: async error => {
          settled = true;
          return (await this.#failUndispatchedRun(error)) === 'settled';
        },
      });
    } catch (error) {
      if (wroteStart && !dispatched && !settled) await this.#failUndispatchedRun(error);
      this.completeWorkflowTracing(workflowSpan, {
        error: {
          ...executionFailureTermination(error),
          error: error instanceof Error ? error : new Error(String(error)),
        },
      });

      this.releaseWorkflowTracing(workflowSpan);
      throw error;
    }

    this.applyExecutionStatus(result.status, executionEpoch);
    if (result.status === 'failed') {
      const err = result.error;
      this.completeWorkflowTracing(workflowSpan, {
        error: {
          ...workflowTermination(result),
          error: err instanceof Error ? err : new Error(String(err)),
        },
      });
    } else {
      this.completeWorkflowTracing(workflowSpan, {
        end: { ...workflowTermination(result), output: 'result' in result ? result.result : undefined },
      });
    }

    this.releaseWorkflowTracing(workflowSpan);
    await this.releaseAfterExecution(result.status, executionEpoch);

    return result;
  }

  /**
   * Starts the workflow execution without waiting for completion (fire-and-forget).
   * Returns immediately with the runId. The workflow executes in the background via pubsub.
   * Use this when you don't need to wait for the result or want to avoid polling failures.
   */
  startAsync(params: {
    inputData?: TInput;
    requestContext?: RequestContext;
    initialState?: TState;
    perStep?: boolean;
    actor?: ActorSignal;
  }): Promise<{ runId: string }> {
    return this.runExecution((executionEpoch, holdUntil) => this.#executeStartAsync(executionEpoch, holdUntil, params));
  }

  async #executeStartAsync(
    executionEpoch: number,
    holdUntil: (work: Promise<unknown>) => void,
    {
      inputData,
      initialState,
      requestContext,
      perStep,
      actor,
    }: Parameters<EventedRun<TEngineType, TSteps, TState, TInput, TOutput, TStorageVersion>['startAsync']>[0],
  ): Promise<{ runId: string }> {
    // Add validation checks
    if (this.serializedStepGraph.length === 0) {
      throw new Error(
        'Execution flow of workflow is not defined. Add steps to the workflow via .then(), .branch(), etc.',
      );
    }
    if (!this.executionGraph.steps) {
      throw new Error('Uncommitted step flow changes detected. Call .commit() to register the steps.');
    }

    requestContext = requestContext ?? new RequestContext();

    const inputDataToUse = await this._validateInput(inputData);
    const initialStateToUse = await this._validateInitialState(initialState ?? ({} as TState));
    const lifecycleExecution = this.claimPendingLifecycleExecution();
    try {
      await this.assertLifecycleExecutionAdmission(lifecycleExecution);
    } catch (error) {
      if (
        this.workflowRunStatus === 'running' &&
        this.isCurrentLifecycleExecution(lifecycleExecution.executionGeneration)
      ) {
        this.workflowRunStatus = 'pending';
      }
      throw error;
    }

    // Pre-flight gate: runs ahead of the initial run-record write below, and rejects the caller
    // if it throws. createRun() has already persisted a pending record, which stays pending.
    try {
      await this.#runStartCallback(
        {
          runId: this.runId,
          workflowId: this.workflowId,
          resourceId: this.resourceId,
          getInitData: () => inputDataToUse,
          requestContext,
          state: initialStateToUse as Record<string, any>,
        },
        lifecycleExecution,
      );
    } catch (error) {
      // Cancellation or another lineage may supersede the hook while it awaits. Restore
      // pending only for the still-unclaimed preflight state; never overwrite cancellation.
      if (
        this.workflowRunStatus === 'running' &&
        this.isCurrentLifecycleExecution(lifecycleExecution.executionGeneration) &&
        !this.hasActiveLifecycleExecution(lifecycleExecution.executionGeneration)
      ) {
        this.workflowRunStatus = 'pending';
      }
      throw error;
    }
    if (
      this.workflowRunStatus !== 'running' ||
      !this.isCurrentLifecycleExecution(lifecycleExecution.executionGeneration)
    ) {
      throw new Error(`Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale`);
    }

    // Always persist the initial run record regardless of shouldPersistSnapshot.
    // The evented engine relies on this record for parallel branch result
    // aggregation (aggregateBranchResults reads stepResults via storage).
    // It is `pending` until a worker takes the start (see `startEventId`), and marked as started so recovery tells it
    // from a run that was only created, whatever its input.
    const initialRunSnapshot: WorkflowRunState = {
      runId: this.runId,
      ...lifecycleExecution,
      serializedStepGraph: this.serializedStepGraph,
      status: 'pending',
      startRequested: true,
      value: {},
      context: inputDataToUse != null ? ({ input: inputDataToUse } as any) : ({} as any),
      requestContext: getPersistedRequestContext(requestContext.toJSON(), this.executionEngine),
      activePaths: [],
      activeStepsPath: {},
      suspendedPaths: {},
      resumeLabels: {},
      waitingPaths: {},
      timestamp: Date.now(),
    };
    if (!this.mastra?.pubsub) {
      throw new Error('Mastra instance with pubsub is required for workflow execution');
    }

    await this.runStorage.writeSnapshot(
      this.executionEngine.options?.pruneSnapshot && this.storageVersion === 1
        ? {
            ...this.executionEngine.options.pruneSnapshot({ snapshot: initialRunSnapshot, workflowStatus: 'pending' }),
            ...lifecycleExecution,
            startRequested: true,
          }
        : initialRunSnapshot,
      this.resourceId,
    );

    // Dispatch-only callers do not own execution spans; the worker may run in
    // another process, so no local span or tracing registry entry is created here.
    // execute() still waits for the worker's finish event in the background so the
    // workflow's onFinish/onError callbacks run, as they do for start(). (#29391)
    let markDispatched!: () => void;
    let isDispatched = false;
    let settled = false;
    const dispatched = new Promise<void>(resolve => {
      markDispatched = () => {
        isDispatched = true;
        resolve();
      };
    });
    const execution = this.executionEngine
      .execute<TState, TInput, WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>({
        workflowId: this.workflowId,
        runId: this.runId,
        ...lifecycleExecution,
        resourceId: this.resourceId,
        graph: this.executionGraph,
        serializedStepGraph: this.serializedStepGraph,
        input: inputDataToUse,
        initialState: initialStateToUse,
        pubsub: this.mastra.pubsub,
        retryConfig: this.retryConfig,
        requestContext,
        actor,
        abortController: this.abortController,
        perStep,
        storageVersion: this.storageVersion,
        onDispatched: markDispatched,
        settleRejectedStart: async error => {
          settled = true;
          return (await this.#failUndispatchedRun(error)) === 'settled';
        },
      })
      .catch(async error => {
        if (!isDispatched && !settled) await this.#failUndispatchedRun(error);
        throw error;
      });

    // execute() only tracks the wait for the finish event. Nobody awaits this run's
    // callbacks, so track the whole execution now, before the dispatch wait, so
    // shutdown() drains them before it closes storage and pubsub. Failures before
    // dispatch reject the caller below, so only later ones are logged here.
    // `background` always fulfills, even if the logger throws, so shutdown's drain never
    // sees a rejection from it and the release chain cannot raise an unhandled rejection.
    const background = execution.then(
      async result => {
        // As start() does once it has the result: a finished run, or one suspended with
        // its snapshot persisted, leaves the workflow's run cache. A resume that began
        // meanwhile owns the run's status, but the release still counts this result.
        if (this.isLatestExecution(executionEpoch)) this.applyExecutionStatus(result.status, executionEpoch);
        try {
          await this.releaseAfterExecution(result.status, executionEpoch);
        } catch (error) {
          try {
            this.mastra?.getLogger()?.error(`[Workflow ${this.workflowId}] Releasing the run failed:`, error);
          } catch {
            // A failing logger must not fail the run's tracking or shutdown.
          }
        }
      },
      error => {
        if (!isDispatched) return;
        try {
          this.mastra?.getLogger()?.error(`[Workflow ${this.workflowId}] Background execution failed:`, error);
        } catch {
          // A failing logger must not fail the run's tracking or shutdown.
        }
      },
    );
    holdUntil(background);
    const releaseTracking = this.mastra.__trackEventedRun(background);
    void background.then(releaseTracking);

    // Surface subscribe/publish failures, but don't wait for the workflow to finish.
    await Promise.race([dispatched, execution]);
    return { runId: this.runId };
  }

  /**
   * Starts the workflow execution as a stream, returning a WorkflowRunOutput
   * with .fullStream for iteration and .result for the final result.
   */
  stream({
    inputData,
    requestContext,
    initialState,
    closeOnSuspend = true,
    perStep,
    outputOptions,
    actor,
  }: (TInput extends unknown ? { inputData?: TInput } : { inputData: TInput }) &
    (TState extends unknown ? { initialState?: TState } : { initialState: TState }) & {
      requestContext?: RequestContext;
      closeOnSuspend?: boolean;
      perStep?: boolean;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      actor?: ActorSignal;
    }): WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    if (this.closeStreamAction && this.streamOutput) {
      return this.streamOutput;
    }

    this.closeStreamAction = async () => {};

    const self = this;
    const stream = new ReadableStream<WorkflowStreamEvent>({
      async start(controller) {
        const unwatch = await self.watchAsync((event: WorkflowStreamEvent) => {
          const { type, payload } = event;
          controller.enqueue({
            type,
            runId: self.runId,
            from: ChunkFrom.WORKFLOW,
            payload: {
              stepName: (payload as any)?.id,
              ...payload,
            },
          } as WorkflowStreamEvent);
        });

        self.closeStreamAction = async () => {
          await unwatch();
          try {
            if (controller.desiredSize !== null) {
              controller.close();
            }
          } catch (err) {
            self.mastra?.getLogger()?.error('Error closing stream:', err);
          }
        };

        try {
          const executionResults = await self.start({
            inputData: inputData as TInput,
            requestContext,
            initialState: initialState as TState,
            perStep,
            outputOptions,
            actor,
          });

          if (self.streamOutput) {
            self.streamOutput.updateResults(executionResults);
          }

          if (closeOnSuspend) {
            self.closeStreamAction?.().catch(() => {});
          } else if (executionResults.status !== 'suspended') {
            self.closeStreamAction?.().catch(() => {});
          }
        } catch (err) {
          self.streamOutput?.rejectResults(err as Error);
          self.closeStreamAction?.().catch(() => {});
        }
      },
    });

    this.streamOutput = new WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>({
      runId: this.runId,
      workflowId: this.workflowId,
      stream,
    });

    return this.streamOutput;
  }

  /**
   * Resumes a suspended workflow as a stream, returning a WorkflowRunOutput
   * with .fullStream for iteration and .result for the final result.
   */
  resumeStream<TResume>({
    step,
    label,
    resumeData,
    requestContext,
    forEachIndex,
    perStep,
    outputOptions,
    actor,
  }: {
    resumeData?: TResume;
    label?: string;
    step?:
      | Step<string, any, any, any, TResume, any, TEngineType>
      | [
          ...Step<string, any, any, any, any, any, TEngineType>[],
          Step<string, any, any, any, TResume, any, TEngineType>,
        ]
      | string
      | string[];
    requestContext?: RequestContext;
    actor?: ActorSignal;
    forEachIndex?: number;
    perStep?: boolean;
    outputOptions?: {
      includeState?: boolean;
      includeResumeLabels?: boolean;
    };
  } = {}): WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    this.closeStreamAction = async () => {};

    const self = this;
    const stream = new ReadableStream<WorkflowStreamEvent>({
      async start(controller) {
        const unwatch = await self.watchAsync((event: WorkflowStreamEvent) => {
          const { type, payload } = event;
          controller.enqueue({
            type,
            runId: self.runId,
            from: ChunkFrom.WORKFLOW,
            payload: {
              stepName: (payload as any)?.id,
              ...payload,
            },
          } as WorkflowStreamEvent);
        });

        self.closeStreamAction = async () => {
          await unwatch();
          try {
            if (controller.desiredSize !== null) {
              controller.close();
            }
          } catch (err) {
            self.mastra?.getLogger()?.error('Error closing stream:', err);
          }
        };

        self.#resumeStreamOwnsClose = true;
        try {
          const executionResults = await self.resume({
            resumeData,
            step,
            label,
            requestContext,
            forEachIndex,
            perStep,
            outputOptions,
            actor,
          });

          if (self.streamOutput) {
            self.streamOutput.updateResults(executionResults);
          }

          // Wait a microtask to let any pending events flush through
          await new Promise(resolve => setTimeout(resolve, 0));

          self.closeStreamAction?.().catch(() => {});
        } catch (err) {
          self.streamOutput?.rejectResults(err as Error);
          self.closeStreamAction?.().catch(() => {});
        } finally {
          self.#resumeStreamOwnsClose = false;
        }
      },
    });

    this.streamOutput = new WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>({
      runId: this.runId,
      workflowId: this.workflowId,
      stream,
    });

    return this.streamOutput;
  }

  /**
   * The run was written as `pending` and its start failed before the dispatch, or its dispatch publish
   * rejected. Record the failure, unless a worker took the start meanwhile: a broker can store an
   * event and still reject its publish.
   *
   * Decided on what storage answers, retried while it doesn't answer: a run still `pending` gets the compare-and-set
   * again; a `failed` run without a `startEventId` is this caller's own write, which landed though its reply was lost;
   * a run a worker took (`running` or later, or ended with a `startEventId`), or whose row a finished run's settle
   * deleted, is the worker's. When storage answers nothing within {@link WORKFLOW_RUN_LEASE_TTL_MS}, or Mastra shuts
   * down meanwhile, the run is settled here as failed, as before this guard, also while a storage call is still
   * pending: a call that doesn't answer in time tells nothing about the row. An abort of the run stops the retries
   * after the attempt under way (see {@link #beforeSettleGivesUp}).
   * @returns `settled` when the caller ends the run as never dispatched, `taken` when a worker took the start
   */
  async #failUndispatchedRun(error: unknown): Promise<'settled' | 'taken'> {
    // Built before the store is asked, so a throw below is the store's. Serializing can itself throw, for an error that
    // can't take a `toJSON` (a frozen one); then only its message is kept.
    let serialized: UpdateWorkflowStateOptions['error'];
    try {
      serialized = getErrorFromUnknown(error).toJSON();
    } catch {
      serialized = { name: 'Error', message: error instanceof Error ? error.message : String(error) };
    }
    const deadline = Date.now() + WORKFLOW_RUN_LEASE_TTL_MS;
    // With no store there is nothing to race on: no worker can have taken a start this process stores nowhere.
    const store = await this.#beforeSettleGivesUp(
      async () => this.mastra?.getStorage()?.getStore('workflows'),
      deadline,
    )
      .then(answer => (answer === 'expired' ? undefined : answer.value))
      .catch(() => undefined);
    if (!store) return 'settled';
    let delay = RESUME_SNAPSHOT_POLL_INTERVAL_MS;
    let reported = false;
    for (;;) {
      try {
        // Only a start no worker took is still `pending`: the worker moves it to `running` with the same kind of
        // compare-and-set (see the evented start handler), so exactly one of the two applies.
        const write = await this.#beforeSettleGivesUp(
          () => this.runStorage.updateHeader({ status: 'failed', expectedStatus: 'pending', error: serialized }),
          deadline,
        );
        if (write === 'expired') return 'settled';
        if (write.value) return 'settled';
      } catch (persistError) {
        // The write may still have landed, or a worker may hold the run: the stored row below decides.
        if (!reported) {
          reported = true;
          this.mastra
            ?.getLogger()
            ?.error(
              `[Workflow ${this.workflowId}] Failed to mark undispatched run ${this.runId} as failed:`,
              persistError,
            );
        }
      }
      // A read that fails is retried like a `pending` row.
      const read = await this.#beforeSettleGivesUp(() => this.runStorage.loadHeader(), deadline).catch(() => undefined);
      if (read === 'expired') return 'settled';
      if (read) {
        const header = read.value;
        // Nothing left `pending` without this caller but its own failed write, or a worker that took the start and
        // recorded it. A worker that took it publishes the run's finish, and so does a cancel: `cancel()` writes
        // `canceled` only once its `workflow.cancel` went out. The caller then gets that finish, as for a dispatched
        // run, and settling here too would end the run twice. A missing row was deleted by the settle of a run that
        // ended: this caller wrote it before the dispatch.
        if (!header) return 'taken';
        if (header.status !== 'pending') {
          return header.status === 'failed' && !header.startEventId ? 'settled' : 'taken';
        }
      }
      if (Date.now() >= deadline || this.abortController.signal.aborted || this.mastra?.__shuttingDown) {
        return 'settled';
      }
      await new Promise(resolve => setTimeout(resolve, Math.min(delay, Math.max(0, deadline - Date.now()))));
      delay = Math.min(delay * 2, WORKFLOW_RUN_LEASE_RENEW_INTERVAL_MS);
    }
  }

  /**
   * One storage call of {@link #failUndispatchedRun}, unless the settle gives up first: `deadline` passes or Mastra
   * starts shutting down. Then `expired`, and the call is left to finish on its own: what it returns or throws later is
   * dropped. Rejects when `call` rejects in time.
   *
   * The run's abort doesn't cut a call short: `cancel()` aborts before it writes the run `canceled`, and the read that
   * follows is what tells the settle a canceled run. The settle's loop stops on an abort between attempts instead.
   */
  async #beforeSettleGivesUp<T>(call: () => Promise<T>, deadline: number): Promise<{ value: T } | 'expired'> {
    if (Date.now() >= deadline || this.mastra?.__shuttingDown) return 'expired';
    let giveUp: ReturnType<typeof setTimeout> | undefined;
    let shutdownCheck: ReturnType<typeof setInterval> | undefined;
    const expired = new Promise<'expired'>(resolve => {
      giveUp = setTimeout(() => resolve('expired'), deadline - Date.now());
      // Mastra's shutdown is a flag with no event, so it is read while the call is pending.
      shutdownCheck = setInterval(() => {
        if (this.mastra?.__shuttingDown) resolve('expired');
      }, RESUME_SNAPSHOT_POLL_INTERVAL_MS);
    });
    try {
      // The race keeps a handler on the call, so a rejection after the bound is not unhandled.
      return await Promise.race([call().then(value => ({ value })), expired]);
    } finally {
      clearTimeout(giveUp);
      clearInterval(shutdownCheck);
    }
  }

  resume<TResumeSchema>(params: {
    resumeData?: TResumeSchema;
    step?:
      | Step<string, any, any, TResumeSchema, any, any, TEngineType, any>
      | [
          ...Step<string, any, any, any, any, any, TEngineType, any>[],
          Step<string, any, any, TResumeSchema, any, any, TEngineType, any>,
        ]
      | string
      | string[];
    label?: string;
    forEachIndex?: number;
    requestContext?: RequestContext;
    actor?: ActorSignal;
    perStep?: boolean;
    outputOptions?: {
      includeState?: boolean;
      includeResumeLabels?: boolean;
    };
    tracingContext?: TracingContext;
  }): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this.runExecution(executionEpoch => this.#executeResume(executionEpoch, params));
  }

  async #executeResume(
    executionEpoch: number,
    params: Parameters<EventedRun<TEngineType, TSteps, TState, TInput, TOutput, TStorageVersion>['resume']>[0],
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    const fgaProvider = this.mastra?.getServer()?.fga;
    if (fgaProvider && !this.isInternalWorkflow) {
      await requireFGA({
        fgaProvider,
        user: params.requestContext?.get('user' as any),
        resource: { type: 'workflow', id: getWorkflowFGAResourceId(this.workflowId) },
        permission: MastraFGAPermissions.WORKFLOWS_EXECUTE,
        requestContext: params.requestContext,
        actor: params.actor,
        context: {
          resourceId: this.resourceId,
        },
        metadata: {
          workflowId: this.workflowId,
          runId: this.runId,
          resourceId: this.resourceId,
        },
      });
    }

    const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) {
      throw new Error('Cannot resume workflow: workflows store is required');
    }
    const snapshot = await this.runStorage.loadForResume({ wait: true });
    if (!snapshot) {
      throw workflowSnapshotNotFoundError({
        workflowId: this.workflowId,
        runId: this.runId,
        text: `Cannot resume workflow: no snapshot found for runId ${this.runId}`,
      });
    }

    // Check if workflow is suspended before proceeding
    if (snapshot.status !== 'suspended') {
      throw workflowRunNotSuspendedError({ workflowId: this.workflowId, runId: this.runId, status: snapshot.status });
    }

    if (params.label !== undefined && (typeof params.label !== 'string' || params.label.length === 0)) {
      throw new Error('Resume label must be a non-empty string');
    }

    if (params.label !== undefined) {
      try {
        assertEventedResumeLabelName(params.label);
      } catch {
        throw new Error('Resume label is invalid');
      }
    }

    // Resolve only own data properties. A plain-object label map inherits keys such as
    // "__proto__", which must not be treated as stored resume metadata.
    let snapshotResumeLabels: ReturnType<typeof normalizeEventedResumeLabels> | undefined;
    if (params.label !== undefined) {
      try {
        snapshotResumeLabels = normalizeEventedResumeLabels(snapshot?.resumeLabels ?? {});
      } catch {
        throw new Error('Resume label was not found for this workflow run');
      }
    }
    const hasSnapshotResumeLabel =
      params.label !== undefined && Object.prototype.hasOwnProperty.call(snapshotResumeLabels ?? {}, params.label);
    const snapshotResumeLabel = hasSnapshotResumeLabel ? snapshotResumeLabels?.[params.label!] : undefined;
    const hasSnapshotResumePath =
      snapshotResumeLabel?.stepId !== undefined &&
      Object.prototype.hasOwnProperty.call(snapshot?.suspendedPaths ?? {}, snapshotResumeLabel.stepId);
    const snapshotResumePath = hasSnapshotResumePath
      ? snapshot?.suspendedPaths?.[snapshotResumeLabel!.stepId]
      : undefined;
    const snapshotResumeRootEntry = Array.isArray(snapshotResumePath)
      ? this.executionGraph.steps[snapshotResumePath[0]!]
      : undefined;
    const isValidSnapshotResumePathLength =
      snapshotResumeRootEntry?.type === 'parallel' || snapshotResumeRootEntry?.type === 'conditional'
        ? snapshotResumePath?.length === 2
        : snapshotResumePath?.length === 1;
    const snapshotResumeEntry = (() => {
      if (!Array.isArray(snapshotResumePath) || !isValidSnapshotResumePathLength) return undefined;
      let entry = snapshotResumeRootEntry;
      if (entry?.type === 'parallel' || entry?.type === 'conditional') {
        entry = entry.steps[snapshotResumePath[1]!];
      }
      return entry;
    })();
    const snapshotResumeStepId =
      snapshotResumeEntry?.type === 'loop' || snapshotResumeEntry?.type === 'foreach'
        ? getEntryId(snapshotResumeEntry.step)
        : snapshotResumeEntry?.type === 'step' ||
            snapshotResumeEntry?.type === 'agent' ||
            snapshotResumeEntry?.type === 'tool' ||
            snapshotResumeEntry?.type === 'mapping'
          ? getEntryId(snapshotResumeEntry)
          : undefined;
    const snapshotForEachResult =
      snapshotResumeLabel?.stepId !== undefined ? (snapshot?.context?.[snapshotResumeLabel.stepId] as any) : undefined;
    const isValidLocalForEachTarget =
      snapshotResumeEntry?.type !== 'foreach' ||
      (snapshotResumeLabel?.foreachIndex !== undefined &&
        Array.isArray(snapshotForEachResult?.output) &&
        snapshotResumeLabel.foreachIndex < snapshotForEachResult.output.length &&
        isEventedForeachSuspensionResult(snapshotForEachResult.output[snapshotResumeLabel.foreachIndex]));
    const isValidSnapshotResumeLabel =
      snapshotResumeLabel !== null &&
      typeof snapshotResumeLabel === 'object' &&
      typeof snapshotResumeLabel.stepId === 'string' &&
      snapshotResumeLabel.stepId.length > 0 &&
      (snapshotResumeLabel.foreachIndex === undefined ||
        (Number.isInteger(snapshotResumeLabel.foreachIndex) && snapshotResumeLabel.foreachIndex >= 0)) &&
      Array.isArray(snapshotResumePath) &&
      isValidSnapshotResumePathLength &&
      snapshotResumePath.every(index => Number.isInteger(index) && index >= 0) &&
      snapshotResumeStepId === snapshotResumeLabel.stepId &&
      isValidLocalForEachTarget;

    // Do not echo caller-provided or stored label data into errors because labels may
    // contain sensitive values.
    if (params.label !== undefined && !isValidSnapshotResumeLabel) {
      throw new Error('Resume label was not found for this workflow run');
    }
    if (
      params.label !== undefined &&
      params.forEachIndex !== undefined &&
      params.forEachIndex !== snapshotResumeLabel?.foreachIndex
    ) {
      throw new Error('Resume label does not match the requested forEachIndex');
    }

    // Label takes precedence over step param
    const stepParam = snapshotResumeLabel?.stepId ?? params.step;

    // Auto-detect suspended steps if no step is provided
    let steps: string[];
    if (stepParam) {
      if (typeof stepParam === 'string') {
        steps = stepParam.split('.');
      } else {
        steps = (Array.isArray(stepParam) ? stepParam : [stepParam]).map(step =>
          typeof step === 'string' ? step : step?.id,
        );
      }
    } else {
      // Use suspendedPaths to detect suspended steps
      const suspendedStepPaths: string[][] = [];

      Object.entries(snapshot?.suspendedPaths ?? {}).forEach(([stepId, _executionPath]) => {
        // Check if this step has nested workflow suspension data
        const stepResult = snapshot?.context?.[stepId];
        if (stepResult && typeof stepResult === 'object' && 'status' in stepResult) {
          const stepRes = stepResult as any;
          if (stepRes.status === 'suspended') {
            const nestedPath = stepRes.suspendPayload?.__workflow_meta?.path;
            if (nestedPath && Array.isArray(nestedPath)) {
              // For nested workflows, combine the parent step ID with the nested path
              suspendedStepPaths.push([stepId, ...nestedPath]);
            } else {
              // For single-level suspension, just use the step ID
              suspendedStepPaths.push([stepId]);
            }
          }
        }
      });

      if (suspendedStepPaths.length === 0) {
        throw new Error('No suspended steps found in this workflow run');
      }

      if (suspendedStepPaths.length === 1) {
        // For single suspended step, use the full path
        steps = suspendedStepPaths[0]!;
      } else {
        const pathStrings = suspendedStepPaths.map(path => `[${path.join(', ')}]`);
        throw new Error(
          `Multiple suspended steps found: ${pathStrings.join(', ')}. ` +
            'Please specify which step to resume using the "step" parameter.',
        );
      }
    }

    // A label raised inside a nested workflow is recorded against the step that
    // wraps it, so follow it down through the nested snapshots to the step that
    // owns it. Otherwise the nested run would resume whichever step it finds first.
    if (params.label && snapshotResumeLabel) {
      let levelSnapshot: WorkflowRunState | null = snapshot;
      while (levelSnapshot) {
        const stepResult = (levelSnapshot.context as any)?.[steps[steps.length - 1]!];
        const nestedRunId = stepResult?.metadata?.nestedRunId ?? stepResult?.suspendPayload?.__workflow_meta?.runId;
        if (!nestedRunId) break;
        levelSnapshot = await workflowsStore.loadWorkflowSnapshot({
          workflowName: steps[steps.length - 1]!,
          runId: nestedRunId,
        });
        const nestedStepId = levelSnapshot?.resumeLabels?.[params.label]?.stepId;
        if (!nestedStepId) break;
        steps = [...steps, nestedStepId];
      }
    }

    // Validate that the step is actually suspended
    const suspendedStepIds = Object.keys(snapshot?.suspendedPaths ?? {});
    const isStepSuspended = suspendedStepIds.includes(steps?.[0] ?? '');

    if (!isStepSuspended) {
      if (params.label !== undefined) {
        throw new Error('Resume label was not found for this workflow run');
      }
      throw new Error(
        `This workflow step "${steps?.[0]}" was not suspended. Available suspended steps: [${suspendedStepIds.join(', ')}]`,
      );
    }

    const resumePath = snapshot.suspendedPaths?.[steps[0]!] as any;
    // Start with the snapshot's request context (old values). Rows written before the
    // auth token was stripped may still hold one; never restore a stale bearer token
    // or the user who started the run.
    const requestContextObj = getPersistedRequestContext(withoutLiveRequestKeys(snapshot.requestContext));
    const requestContext = new RequestContext();

    // First, set values from the snapshot
    for (const [key, value] of Object.entries(requestContextObj)) {
      requestContext.set(key, value);
    }

    // Then, override with any values from the passed request context (new values take precedence)
    if (params.requestContext) {
      for (const [key, value] of params.requestContext.entries()) {
        requestContext.set(key, value);
      }
    }

    const suspendedStep = this.workflowSteps[steps?.[0] ?? ''];

    const resumeDataToUse = await this._validateResumeData(params.resumeData, suspendedStep);

    if (!this.mastra?.pubsub) {
      throw new Error('Mastra instance with pubsub is required for workflow execution');
    }

    // Extract state from snapshot - could be in context.__state or in value
    const resumeState = (snapshot?.context as any)?.__state ?? snapshot?.value ?? {};
    const executionGeneration = requireWorkflowExecutionGeneration(
      snapshot.executionGeneration,
      `Workflow run ${this.workflowId}/${this.runId}`,
    );
    const forEachIndex = params.label !== undefined ? snapshotResumeLabel?.foreachIndex : params.forEachIndex;
    await this.claimResume({
      workflowsStore,
      snapshot,
      executionGeneration,
      // The claim is the durable record of this input until the resumed step settles. It stores
      // the data only where the resumed step would persist it unchanged.
      resumeIntent:
        workflowsStore?.supportsConcurrentUpdates() &&
        this.resumeAnswerIsPersistable({ snapshot, stepId: steps[0]!, resumePayload: resumeDataToUse })
          ? createWorkflowResumeIntent({
              snapshot,
              executionGeneration,
              steps,
              resumePayload: resumeDataToUse,
              label: params.label,
              forEachIndex,
            })
          : undefined,
    });
    const lifecycleExecution = this.restoreLifecycleExecution(snapshot);
    this.workflowRunStatus = 'running';
    // Upstream: abort() on a resumed handle publishes workflow.cancel like start() does.
    this.setupAbortHandler();

    const workflowSpan = getOrCreateSpan({
      type: SpanType.WORKFLOW_RUN,
      outcome: null,
      name: `workflow run: '${this.workflowId}' (resumed)`,
      entityType: EntityType.WORKFLOW_RUN,
      entityId: this.workflowId,
      entityName: this.workflowId,
      input: resumeDataToUse,
      metadata: {
        resourceId: this.resourceId,
        runId: this.runId,
        resumed: true,
        resumedFromSpanId: snapshot.tracingContext?.spanId,
      },
      tracingPolicy: this.tracingPolicy,
      tracingContext: params.tracingContext,
      resumeFrom: snapshot.tracingContext,
      requestContext,
      mastra: this.mastra,
    });
    this.workflowRunSpan = workflowSpan;
    if (workflowSpan) this.mastra.__registerRunTracingContext(this.runId, { currentSpan: workflowSpan });

    const releaseClaimIfUnused = async () => {
      try {
        if (!(await this.runStorage.isClaimUnused(snapshot, steps?.[0] ?? ''))) {
          return;
        }

        await this.runStorage.updateHeader({
          status: 'suspended',
          expectedStatus: 'running',
          expectedExecutionGeneration: executionGeneration,
          expectedLifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
          resumeIntent: undefined,
        });
      } catch (releaseError) {
        this.mastra
          ?.getLogger()
          ?.warn(`[Workflow ${this.workflowId}] Failed to release resume claim for run ${this.runId}`, releaseError);
      }
    };

    let parentClaimed = false;
    // A nested run is on its parent's storage version.
    const parentRunStorage =
      this.parentWorkflow &&
      createRunStorage({
        storageVersion: this.storageVersion,
        workflowName: this.parentWorkflow.workflowId,
        runId: this.parentWorkflow.runId,
        getStore: async () => this.mastra?.getStorage()?.getStore('workflows'),
      });
    const releaseParentClaim = async () => {
      if (!parentClaimed || !this.parentWorkflow || !parentRunStorage) return;
      try {
        await parentRunStorage.updateHeader({ status: 'suspended', expectedStatus: 'running' });
      } catch (releaseError) {
        this.mastra
          ?.getLogger()
          ?.warn(
            `[Workflow ${this.workflowId}] Failed to release parent resume claim for run ${this.parentWorkflow.runId}`,
            releaseError,
          );
      }
    };

    if (this.parentWorkflow && parentRunStorage) {
      let claimedParent;
      try {
        claimedParent = await parentRunStorage.updateHeader({ status: 'running', expectedStatus: 'suspended' });
      } catch (error) {
        await releaseClaimIfUnused();
        throw error;
      }
      if (!claimedParent) {
        await releaseClaimIfUnused();
        throw new MastraError({
          id: 'WORKFLOW_RESUME_ALREADY_CLAIMED',
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.USER,
          text: `Workflow run ${this.parentWorkflow.runId} has already been resumed by another caller`,
          details: { workflowId: this.parentWorkflow.workflowId, runId: this.parentWorkflow.runId },
        });
      }
      parentClaimed = true;
    }

    // A worker in another process that suspends this segment has no live span to save, so
    // save the resumed root's context now; its next resume then continues this segment.
    // A failed or late save only costs that next resume its link, so this resume does not wait
    // for it: the engine must listen for the run's end before another caller can cancel the run.
    const resumeTracingContext =
      this.executionEngine.options.resumeTracingContext ?? getWorkflowResumeTracingContext(workflowSpan);
    if (resumeTracingContext) {
      void this.runStorage
        .updateHeader({
          status: 'running',
          expectedStatus: 'running',
          expectedExecutionGeneration: executionGeneration,
          expectedLifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
          tracingContext: resumeTracingContext,
        })
        .catch(error => {
          this.mastra
            ?.getLogger()
            ?.warn(`[Workflow ${this.workflowId}] Failed to save resume tracing context for run ${this.runId}`, error);
        });
    }

    const resumePubsub = this.mastra.pubsub;
    const executionResultPromise = this.executionEngine
      .execute<TState, TInput, WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>({
        workflowId: this.workflowId,
        runId: this.runId,
        ...lifecycleExecution,
        parentWorkflow: this.parentWorkflow,
        graph: this.executionGraph,
        serializedStepGraph: this.serializedStepGraph,
        input: snapshot?.context?.input as TInput,
        initialState: resumeState as TState,
        resume: {
          steps,
          stepResults: snapshot?.context as any,
          resumePayload: resumeDataToUse,
          resumePath,
          forEachIndex,
          label: params.label,
        },
        pubsub: resumePubsub,
        requestContext,
        actor: params.actor,
        abortController: this.abortController,
        perStep: params.perStep,
        outputOptions: params.outputOptions,
        storageVersion: this.storageVersion,
      })
      .then(async result => {
        this.applyExecutionStatus(result.status, executionEpoch);
        if (result.status === 'failed') {
          const error = result.error;
          this.completeWorkflowTracing(workflowSpan, {
            error: {
              ...workflowTermination(result),
              error: error instanceof Error ? error : new Error(String(error)),
            },
          });
        } else {
          this.completeWorkflowTracing(workflowSpan, {
            end: { ...workflowTermination(result), output: 'result' in result ? result.result : undefined },
          });
        }

        this.releaseWorkflowTracing(workflowSpan);
        if (result.status !== 'suspended') {
          // Closing here would finish the stream before resumeStream() sets its result.
          if (!this.#resumeStreamOwnsClose) this.closeStreamAction?.().catch(() => {});
        }
        await this.releaseAfterExecution(result.status, executionEpoch);

        return result;
      })
      .catch(async error => {
        this.completeWorkflowTracing(workflowSpan, {
          error: {
            ...executionFailureTermination(error),
            error: error instanceof Error ? error : new Error(String(error)),
          },
        });

        this.releaseWorkflowTracing(workflowSpan);
        await releaseParentClaim();
        throw error;
      });

    this.executionResults = executionResultPromise;

    return executionResultPromise;
  }

  watch(cb: (event: WorkflowStreamEvent) => void | Promise<void>): () => void {
    const watchCb = async (event: Event, ack?: () => Promise<void>) => {
      if (event.runId !== this.runId) {
        return;
      }

      await cb(event.data);
      await ack?.();
    };

    const unwatch = this.trackWatcher(() => {
      this.mastra?.pubsub.unsubscribe(`workflow.events.v2.${this.runId}`, watchCb).catch(() => {});
    });
    // A watcher that never subscribed receives nothing, so it must not keep a suspended run cached.
    this.mastra?.pubsub.subscribe(`workflow.events.v2.${this.runId}`, watchCb).catch(() => unwatch());

    return unwatch;
  }

  async watchAsync(cb: (event: WorkflowStreamEvent) => void): Promise<() => Promise<void>> {
    const watchCb = async (event: Event, ack?: () => Promise<void>) => {
      if (event.runId !== this.runId) {
        return;
      }

      await cb(event.data);
      await ack?.();
    };

    const subscribed = await this.mastra?.pubsub.subscribe(`workflow.events.v2.${this.runId}`, watchCb).then(
      () => true,
      () => false,
    );
    // A watcher that never subscribed receives nothing, so it must not keep a suspended run cached.
    if (subscribed === false) return async () => {};

    const unwatch = this.trackWatcher(() =>
      this.mastra?.pubsub.unsubscribe(`workflow.events.v2.${this.runId}`, watchCb).catch(() => {}),
    );
    return async () => {
      await unwatch();
    };
  }

  protected override _resolveTimetravelSnapshotState(snapshot: WorkflowRunState): Record<string, unknown> | undefined {
    return snapshot.context.__state;
  }

  override async watchLifecycle(
    cb: WorkflowLifecycleEventCallback,
    options?: WorkflowLifecycleWatchOptions,
  ): Promise<() => Promise<void>> {
    if (!this.mastra?.pubsub) {
      throw new MastraError({
        id: 'WORKFLOW_LIFECYCLE_PUBSUB_REQUIRED',
        domain: ErrorDomain.MASTRA_WORKFLOW,
        category: ErrorCategory.USER,
        text: 'A Mastra instance with PubSub is required to watch an evented workflow lifecycle',
        details: { workflowId: this.workflowId, runId: this.runId },
      });
    }

    const executionGeneration =
      options?.executionGeneration ?? (await this.getLifecycleExecutionIdentity()).executionGeneration;
    return watchWorkflowLifecycleEvents({
      pubsub: this.mastra.pubsub,
      workflowId: this.workflowId,
      runId: this.runId,
      executionGeneration,
      callback: cb,
      options,
    });
  }

  async cancel() {
    const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');
    const snapshot = await this.runStorage.loadHeader();
    // Upstream #25628: canceling a finished run is a no-op, including one whose terminal
    // status lives only in memory (snapshot persistence disabled). Fork: a persisted row is
    // authoritative — a fresh restart/time-travel generation replaces a stale in-memory
    // terminal status — so the in-memory status decides only when no row exists.
    if (
      !snapshot &&
      ['success', 'failed', 'canceled', 'tripwire', 'bailed', 'skipped'].includes(this.workflowRunStatus)
    ) {
      return;
    }
    if (
      snapshot &&
      (snapshot.status === 'success' ||
        snapshot.status === 'failed' ||
        snapshot.status === 'canceled' ||
        snapshot.status === 'tripwire' ||
        snapshot.status === 'bailed' ||
        snapshot.status === 'skipped')
    ) {
      this.workflowRunStatus = snapshot.status;
      // An earlier cancel can have stopped between this run and its nested runs, so a retry finishes them.
      if (snapshot.status === 'canceled') await this.cancelSuspendedNestedRuns(snapshot);
      return;
    }

    // Reserve pending-run lifecycle identity before changing status. The abort
    // handler needs this exact generation even when execution never started.
    const { executionGeneration } = await this.getLifecycleExecutionIdentity();
    const cancellationController = this.abortController;
    const cancellationSpan = this.workflowRunSpan;

    // Publish workflow.cancel before writing the canceled header so a broker
    // publish failure rejects and leaves storage live for a retry from this or
    // another instance. Once published, persist the canceled header (without
    // `result`) so callers and concurrent declined-suspend cleanup observe
    // `canceled` immediately while the worker still admits the terminal
    // lifecycle/result transition once.
    // Fork (PF-2007): no worker executes a run that was never started, so its
    // cancellation has one writer. A published event stays authoritative and the
    // row nonterminal until the worker consumes it; when the publish failed, the
    // guarded write below cancels the run without the event.
    const unstartedRun = snapshot?.status === 'pending' && !snapshot.startRequested;
    // The storage couldn't record the cancel: stop this handle's run, and let the caller retry.
    const abortUnrecorded = (error: unknown): never => {
      cancellationSpan?.endTree({
        outcome: 'abort',
        stopReason: 'caller_cancelled',
        attributes: { status: 'canceled' },
      });
      if (this.abortController === cancellationController) this.workflowRunStatus = 'canceled';
      cancellationController.abort();
      throw error;
    };
    // Without a subscribed worker nothing ever consumes the event. The mark, written before it, keeps
    // every later start of this run from executing it (see #assertNotCanceledBeforeStart).
    let markFailure: { error: unknown } | undefined;
    if (
      unstartedRun &&
      workflowsStore?.supportsConcurrentUpdates() &&
      !workflowCancelRequestFor(snapshot.cancelRequest, snapshot)
    ) {
      try {
        await this.runStorage.updateHeader({
          cancelRequest: {
            version: 1,
            requestId: globalThis.crypto.randomUUID(),
            executionGeneration,
            lifecycleResumeAttempt: 0,
            requestedAt: Date.now(),
          },
          expectedStatus: 'pending',
          expectedExecutionGeneration: executionGeneration,
          expectedLifecycleResumeAttempt: 0,
        });
      } catch (error) {
        markFailure = { error };
      }
    }
    let dispatched = true;
    try {
      dispatched = await this.dispatchCancelEvent();
    } catch (error) {
      if (!unstartedRun) throw error;
      dispatched = false;
    }
    if (this.abortController !== cancellationController) return;
    // A worker may still consume the event, but until then nothing stored refuses a later start.
    if (markFailure && dispatched) abortUnrecorded(markFailure.error);

    if (workflowsStore && !(unstartedRun && dispatched)) {
      const concurrentCas = workflowsStore.supportsConcurrentUpdates();
      let canceled: WorkflowRunHeader | null = null;
      try {
        canceled = await this.runStorage.updateHeader({
          status: 'canceled',
          ...(concurrentCas
            ? {
                expectedStatus: snapshot?.status ?? ['pending', 'running', 'suspended', 'paused', 'waiting'],
                expectedExecutionGeneration: snapshot?.executionGeneration ?? executionGeneration,
                expectedLifecycleResumeAttempt: snapshot?.lifecycleResumeAttempt ?? 0,
              }
            : {}),
        });
      } catch (error) {
        abortUnrecorded(error);
      }
      if (this.abortController !== cancellationController) return;
      if (concurrentCas && !canceled) {
        const current = await this.runStorage.loadHeader();
        if (current && current.status !== 'canceled') {
          if (this.abortController === cancellationController) this.workflowRunStatus = current.status;
          return;
        }
      }
    }

    // End the whole span tree now: a step that ignores abortSignal keeps running, so the
    // execution engine may never unwind and no span in the tree would otherwise be ended.
    cancellationSpan?.endTree({
      outcome: 'abort',
      stopReason: 'caller_cancelled',
      attributes: { status: 'canceled' },
    });

    // Trigger abort signal - the abort handler will publish the workflow.cancel event
    // This ensures consistent behavior whether cancel() or abort() is called
    this.markCanceled();
    cancellationController.abort();
    await this.cancelSuspendedNestedRuns();
  }
}
