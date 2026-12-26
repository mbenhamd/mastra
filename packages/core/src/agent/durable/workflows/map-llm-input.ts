import type { DurableAgenticWorkflowInput } from '../types';

/** Accumulated step records threaded to processor hooks (#24293 parity with the main loop). */
export type DurableAccumulatedStep = Record<string, unknown>;

export function mapDurableIterationToLLMInput(
  // Upstream #26221 moved the transcript and toolsMetadata into workflow state / run constants, so iteration
  // state may omit messageListState or toolsMetadata; the llm step reads them from state/run constants.
  state: Omit<DurableAgenticWorkflowInput, 'messageListState' | 'toolsMetadata'> & {
    messageListState?: DurableAgenticWorkflowInput['messageListState'];
    toolsMetadata?: DurableAgenticWorkflowInput['toolsMetadata'];
    iterationCount?: number;
    accumulatedSteps?: DurableAccumulatedStep[];
    initialUntaggedSystemMessages?: unknown[];
    lastStepResult?: { signalPreempted?: boolean };
    completionStartTime?: Date;
    deadlineTimeout?: { timeoutType: 'total'; timeoutMs: number };
    runAborted?: boolean;
  },
) {
  return {
    runId: state.runId,
    runtimeBindingId: state.runtimeBindingId,
    agentId: state.agentId,
    agentName: state.agentName,
    versions: state.versions,
    hasProcessors: state.hasProcessors,
    runtimeBindings: state.runtimeBindings,
    runtimeResolution: state.runtimeResolution,
    messageListState: state.messageListState,
    initialUntaggedSystemMessages: state.initialUntaggedSystemMessages,
    toolsMetadata: state.toolsMetadata,
    modelConfig: state.modelConfig,
    modelList: state.modelList,
    options: state.options,
    responseRecovery: state.responseRecovery,
    recoveryToolCeiling: state.recoveryToolCeiling,
    state: state.state,
    messageId: state.messageId,
    stepIndex: state.iterationCount ?? state.stepIndex,
    signalPreempted: state.lastStepResult?.signalPreempted,
    // Processor hooks receive the running step list (#24293) — the
    // llm-execution step reads this for stepNumber/steps parity with the
    // main loop.
    accumulatedSteps: state.accumulatedSteps,
    agentSpanData: state.agentSpanData,
    modelSpanData: state.modelSpanData,
    completionStartTime: state.completionStartTime,
    requestContextEntries: state.requestContextEntries,
    // Upstream #27730: a worker process reads the input tripwire from the
    // iteration payload when its in-process registry has no entry.
    inputTripwire: state.inputTripwire,
    requiredRequestContextCapabilities: state.requiredRequestContextCapabilities,
    ...(state.deadlineTimeout ? { deadlineTimeout: state.deadlineTimeout } : {}),
    ...(state.runAborted ? { runAborted: true } : {}),
  };
}
