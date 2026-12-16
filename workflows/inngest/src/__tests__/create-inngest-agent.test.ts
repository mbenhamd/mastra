/**
 * Tests for createInngestAgent factory function
 *
 * These tests verify the new simplified API for creating Inngest-powered durable agents.
 * Full streaming tests are covered by inngest-durable-agent-suite.test.ts which tests
 * the same workflow infrastructure with complete Inngest integration.
 */

import { Agent, isDurableAgentLike } from '@mastra/core/agent';
import type { AgentConfig } from '@mastra/core/agent';
import {
  AGENT_CONTROL_TOPIC,
  AGENT_STREAM_TOPIC,
  AgentControlEventTypes,
  AgentStreamEventTypes,
  createDurableAgent,
  DURABLE_CONTEXT_SEGMENT_KEY,
  DURABLE_STOP_WHEN_ERROR_ID,
  agentThreadStreamRuntime,
  createDurableAgentStream,
  globalRunRegistry,
  ON_BEFORE_TOOL_EXECUTION_KEY,
  ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY,
  TOOL_PERMISSION_POLICY_KEY,
  TOOL_PERMISSION_POLICY_REQUIRED_KEY,
} from '@mastra/core/agent/durable';
import { InMemoryServerCache } from '@mastra/core/cache';
import { ErrorCategory, ErrorDomain, MastraError } from '@mastra/core/error';
import { CachingPubSub, EventEmitterPubSub, PubSub } from '@mastra/core/events';
import { Mastra } from '@mastra/core/mastra';
import { MASTRA_NORMALIZED_USER_KEY, RequestContext } from '@mastra/core/request-context';
import { InMemoryStore } from '@mastra/core/storage';
import { MastraLanguageModelV2Mock as MockLanguageModelV2 } from '@mastra/core/test-utils/llm-mock';
import { createTool } from '@mastra/core/tools';
import { DefaultStorage } from '@mastra/libsql';
import { Memory } from '@mastra/memory';
import { Inngest } from 'inngest';
import { describe, it, expect, vi } from 'vitest';
import { z } from 'zod';

import {
  createInngestDurableAgenticWorkflowIds,
  InngestDurableStepIds,
} from '../durable-agent/create-inngest-agentic-workflow';
import { InngestExecutionEngine } from '../execution-engine';
import { collectInngestFunctions } from '../functions';
import { createInngestAgent, isInngestAgent } from '../index';

// Mock model for testing
function createMockModel() {
  return {
    provider: 'test',
    modelId: 'test-model',
    specificationVersion: 'v1',
    supportsStructuredOutputs: true,
    doGenerate: vi.fn(),
    doStream: vi.fn().mockImplementation(async () => {
      return {
        stream: new ReadableStream({
          start(controller) {
            controller.enqueue({ type: 'text-delta', textDelta: 'Hello ' });
            controller.enqueue({ type: 'text-delta', textDelta: 'World!' });
            controller.enqueue({
              type: 'finish',
              finishReason: 'stop',
              usage: { promptTokens: 10, completionTokens: 5 },
            });
            controller.close();
          },
        }),
        rawCall: { rawPrompt: '', rawSettings: {} },
      };
    }),
  };
}

const INNGEST_PORT = 4100;

const workflowIdsFor = createInngestDurableAgenticWorkflowIds;

describe('createInngestAgent factory function', () => {
  const inngest = new Inngest({
    id: 'create-inngest-agent-tests',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  it('advertises detached streams when the wrapped Agent has streams disabled', () => {
    const agent = new Agent({
      id: 'detached-streams',
      name: 'Detached streams',
      instructions: 'Test',
      model: createMockModel() as any,
      durable: false,
    });
    const durableAgent = createInngestAgent({ agent, inngest });

    expect(agent.hasResumableStreams()).toBe(false);
    expect(durableAgent.hasResumableStreams()).toBe(true);
  });

  it('should create an InngestAgent from a regular Agent', () => {
    const agent = new Agent({
      id: 'factory-test',
      name: 'Factory Test',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });

    expect(durableAgent.id).toBe('factory-test');
    expect(durableAgent.name).toBe('Factory Test');
    expect(durableAgent.agent).toBe(agent);
    expect(durableAgent.inngest).toBe(inngest);
    expect(typeof durableAgent.stream).toBe('function');
    expect(typeof durableAgent.resume).toBe('function');
    expect(typeof durableAgent.prepare).toBe('function');
    expect(typeof durableAgent.getDurableWorkflows).toBe('function');
  });

  it.each(
    (['default', 'evented'] as const).flatMap(executionEngine =>
      [false, true].map(registerFirst => ({ executionEngine, registerFirst })),
    ),
  )(
    'isolates inner policy at structural registration: $executionEngine / registered=$registerFirst',
    async ({ executionEngine, registerFirst }) => {
      const threadBus = new EventEmitterPubSub();
      const workflowBus = new EventEmitterPubSub();
      const agent = new Agent({
        id: 'policy-inner',
        name: 'Policy inner',
        instructions: 'Help.',
        model: 'openai/gpt-4o',
      });
      const host = new Mastra({ logger: false, durable: { executionEngine, cleanupTimeoutMs: 0 } });
      if (registerFirst) host.addAgent(agent);
      const wrapped = createInngestAgent({ agent, inngest, pubsub: workflowBus });
      const registered = new Mastra({
        logger: false,
        storage: new InMemoryStore(),
        pubsub: threadBus,
        agents: { wrapped },
        durable: { executionEngine },
      });
      expect(registered.getAgent('wrapped')).toBe(wrapped);
      expect(wrapped.agent).toBe(agent);
      expect(agent.__getExecutionEnginePolicy()).toBe(registerFirst ? executionEngine : false);
      expect(agent.getPubSub()).toBe(registered.pubsub);
      expect(wrapped.pubsub).toBeInstanceOf(CachingPubSub);
      expect(wrapped.pubsub).not.toBe(registered.pubsub);
      // Inngest's Proxy must remain on the legacy compatibility path.
      expect(isDurableAgentLike(wrapped)).toBe(true);
      host.addAgent(agent);
      expect(agent.__getExecutionEnginePolicy()).toBe(executionEngine);
      await expect(registered.recoverAllDurableAgents()).resolves.toEqual({
        agents: 1,
        recovered: 0,
        succeeded: 0,
        failed: 0,
        skipped: 0,
      });
      const fork = wrapped.__fork();
      expect(isInngestAgent(fork)).toBe(true);
      const forkHost = new Mastra({ logger: false, agents: { fork }, durable: { executionEngine } });
      expect(forkHost.getAgent('fork')).toBe(fork);
      expect(fork.agent.__getExecutionEnginePolicy()).toBe(executionEngine);
      expect(fork.agent.durable).toEqual(agent.durable);
      forkHost.addAgent(fork.agent);
      expect(fork.agent.__getExecutionEnginePolicy()).toBe(executionEngine);
      expect(fork.durableLoopWorkflowName).toBe('inngest:durable-agentic-loop');
    },
  );

  it('should be detected by isInngestAgent type guard', () => {
    const agent = new Agent({
      id: 'type-guard-test',
      name: 'Type Guard Test',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });

    expect(isInngestAgent(durableAgent)).toBe(true);
    expect(isInngestAgent(agent)).toBe(false);
    expect(isInngestAgent(null)).toBe(false);
    expect(isInngestAgent({})).toBe(false);
  });

  it('should return durable workflows from getDurableWorkflows', () => {
    const agent = new Agent({
      id: 'workflows-test',
      name: 'Workflows Test',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });
    const workflows = durableAgent.getDurableWorkflows();

    expect(Array.isArray(workflows)).toBe(true);
    expect(workflows.length).toBe(1);
    expect(workflows[0].id).toBe(workflowIdsFor('workflows-test').AGENTIC_LOOP);
  });

  // Issue #25154: server approval guards and suspended-run discovery look up
  // snapshots under this name, so it must match the registered loop workflow.
  it('advertises its namespaced loop workflow name', () => {
    const agent = new Agent({
      id: 'loop-name-test',
      name: 'Loop Name Test',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });

    // Fork: loop workflows are namespaced per owner under the Inngest loop id.
    expect(durableAgent.durableLoopWorkflowName.startsWith(`${InngestDurableStepIds.AGENTIC_LOOP}:`)).toBe(true);
    expect(durableAgent.durableLoopWorkflowName).toBe(durableAgent.getDurableWorkflows()[0].id);
    expect(isDurableAgentLike(durableAgent)).toBe(true);
  });

  it('should prepare for durable execution', async () => {
    const agent = new Agent({
      id: 'prepare-test',
      name: 'Prepare Test',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });
    const result = await durableAgent.prepare([{ role: 'user', content: 'Hello' }]);

    expect(result.runId).toBeDefined();
    expect(typeof result.runId).toBe('string');
    expect(result.messageId).toBeDefined();
    expect(result.workflowInput).toBeDefined();
    expect(result.workflowInput.agentId).toBe('prepare-test');
  });

  it('should have observe method for reconnecting to streams', () => {
    const agent = new Agent({
      id: 'observe-test',
      name: 'Observe Test',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });

    // Verify observe method exists and is a function
    expect(typeof durableAgent.observe).toBe('function');
  });

  describe('recovery (owned by Inngest, not Mastra)', () => {
    function createRecoveryTestAgent(id: string) {
      const agent = new Agent({
        id,
        name: id,
        instructions: 'Test',
        model: createMockModel() as any,
      });
      return createInngestAgent({ agent, inngest });
    }

    it.each(['recover', 'listActiveRuns'] as const)(
      '%s() rejects with a typed 400 "not supported" error instead of the base Agent durable error',
      async method => {
        const durableAgent = createRecoveryTestAgent(`recover-${method}`);
        new Mastra({ agents: { a: durableAgent as any }, storage: new InMemoryStore(), logger: false });

        const call = method === 'recover' ? durableAgent.recover('run-1') : durableAgent.listActiveRuns();
        const error = await call.catch(e => e);

        expect(error).toBeInstanceOf(MastraError);
        expect(error.id).toBe('INNGEST_AGENT_RECOVER_NOT_SUPPORTED');
        expect(error.details).toMatchObject({ status: 400, agentId: `recover-${method}`, method });
        expect(error.message).toContain(`InngestAgent.${method}() is not supported`);
        expect(error.message).not.toContain('durable: true');
      },
    );

    it('recoverActiveRuns() is a no-op', async () => {
      const durableAgent = createRecoveryTestAgent('recover-active-runs');

      await expect(durableAgent.recoverActiveRuns()).resolves.toEqual({ recovered: [], succeeded: 0, failed: 0 });
    });

    it('still satisfies isDurableAgentLike', () => {
      expect(isDurableAgentLike(createRecoveryTestAgent('recover-duck-type'))).toBe(true);
    });

    it('is skipped quietly by Mastra.recoverAllDurableAgents()', async () => {
      const durableAgent = createRecoveryTestAgent('recover-all');
      const mastra = new Mastra({
        agents: { recoverAll: durableAgent as any },
        storage: new InMemoryStore(),
        logger: false,
      });
      const errorSpy = vi.spyOn(mastra.getLogger(), 'error');

      const result = await mastra.recoverAllDurableAgents();

      expect(result).toEqual({ agents: 1, recovered: 0, succeeded: 0, failed: 0, skipped: 0 });
      expect(errorSpy).not.toHaveBeenCalled();
    });
  });
});

describe('createInngestAgent observe-replay wiring', () => {
  const inngest = new Inngest({
    id: 'create-inngest-agent-observe-replay',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  function makeAgent(id: string) {
    return new Agent({
      id,
      name: id,
      instructions: 'Test',
      model: createMockModel() as any,
    });
  }

  it('always wraps the inner pubsub in CachingPubSub, even without a configured cache', () => {
    // Regression: bare InngestPubSub has no history replay, so `observe()` would only see
    // chunks emitted after subscription. The factory must wrap with CachingPubSub by default
    // (mirroring the in-memory DurableAgent), falling back to InMemoryServerCache.
    const durableAgent = createInngestAgent({ agent: makeAgent('observe-replay-default'), inngest });

    expect(durableAgent.pubsub).toBeInstanceOf(CachingPubSub);
    expect(durableAgent.pubsub.indexedReplay).toMatchObject({
      scope: 'process',
      retentionMs: expect.any(Number),
      maxEvents: expect.any(Number),
    });
    expect(durableAgent.cache).toBeInstanceOf(InMemoryServerCache);
  });

  it('honors a user-provided cache instead of the InMemoryServerCache fallback', () => {
    const customCache = new InMemoryServerCache();
    const durableAgent = createInngestAgent({
      agent: makeAgent('observe-replay-custom-cache'),
      inngest,
      cache: customCache,
    });

    expect(durableAgent.cache).toBe(customCache);
    expect(durableAgent.pubsub).toBeInstanceOf(CachingPubSub);
    expect(durableAgent.pubsub.indexedReplay).toBeDefined();
  });

  it('shares a caller-provided exact CachingPubSub live path with workflow publishers', async () => {
    const customCache = new InMemoryServerCache();
    const customPubsub = new CachingPubSub(new EventEmitterPubSub(), customCache, {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
    });
    const durableAgent = createInngestAgent({
      agent: makeAgent('observe-replay-custom-pubsub-cache'),
      inngest,
      pubsub: customPubsub,
    });

    expect(durableAgent.pubsub).toBe(customPubsub);
    expect(durableAgent.cache).toBe(customCache);

    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    const factory = workflow.__getPubsubFactory?.();
    const workflowPubsub = factory(new EventEmitterPubSub());
    expect(workflowPubsub).toBe(customPubsub);

    const runId = 'custom-live-path-run';
    const topic = AGENT_STREAM_TOPIC(runId);
    const received: any[] = [];
    await durableAgent.pubsub.subscribeWithReplay(topic, event => {
      received.push(event);
    });
    await workflowPubsub.publish(topic, {
      type: AgentStreamEventTypes.CHUNK,
      runId,
      data: { chunk: 'live-from-workflow' },
    } as any);

    await vi.waitFor(() => {
      expect(received.map(event => event.data)).toContainEqual({ chunk: 'live-from-workflow' });
    });
  });

  it('reuses an inner CachingPubSub instead of double-wrapping it, reporting the configured cache', () => {
    const wrapperCache = new InMemoryServerCache();
    const configuredCache = new InMemoryServerCache();
    const inner = new CachingPubSub(new EventEmitterPubSub(), wrapperCache);
    const durableAgent = createInngestAgent({
      agent: makeAgent('observe-replay-reuse-caching'),
      inngest,
      pubsub: inner,
      cache: configuredCache,
    });

    expect(durableAgent.pubsub).toBe(inner);
    expect(durableAgent.cache).toBe(configuredCache);
  });

  it("reuses an inner CachingPubSub and reports Mastra's serverCache when no cache is configured", () => {
    const serverCache = new InMemoryServerCache();
    const inner = new CachingPubSub(new EventEmitterPubSub(), new InMemoryServerCache());
    const durableAgent = createInngestAgent({
      agent: makeAgent('observe-replay-reuse-mastra'),
      inngest,
      pubsub: inner,
    });
    durableAgent.__setMastra({ serverCache } as unknown as Mastra);

    expect(durableAgent.pubsub).toBe(inner);
    expect(durableAgent.cache).toBe(serverCache);
  });

  it("wraps with Mastra's serverCache when registered first, and keeps the resolved bus afterwards", () => {
    const serverCache = new InMemoryServerCache();
    const inner = new EventEmitterPubSub();
    const durableAgent = createInngestAgent({
      agent: makeAgent('observe-replay-mastra-cache'),
      inngest,
      pubsub: inner,
    });
    durableAgent.__setMastra({ serverCache, pubsub: new EventEmitterPubSub() } as unknown as Mastra);

    const pubsub = durableAgent.pubsub as CachingPubSub;
    expect(pubsub.getInner()).toBe(inner);
    expect(pubsub.getCache()).toBe(serverCache);
    expect(durableAgent.cache).toBe(serverCache);

    durableAgent.__setMastra({ serverCache: new InMemoryServerCache(), pubsub: new EventEmitterPubSub() } as any);
    expect(durableAgent.pubsub).toBe(pubsub);
    expect(durableAgent.cache).toBe(serverCache);
  });

  it('forks onto the same inner pubsub and resolved cache', () => {
    const inner = new EventEmitterPubSub();
    const durableAgent = createInngestAgent({ agent: makeAgent('observe-replay-fork'), inngest, pubsub: inner });
    const cache = durableAgent.cache;

    const fork = durableAgent.__fork();
    const forkPubsub = fork.pubsub as CachingPubSub;
    expect(forkPubsub.getInner()).toBe(inner);
    expect(forkPubsub.getCache()).toBe(cache);
    expect(fork.cache).toBe(cache);
  });

  // The next two tests mirror packages/core/src/agent/durable/__tests__/resumable-streams.test.ts
  // ("Late subscriber replay") to prove createInngestAgent wires the same replay semantics
  // that the in-memory DurableAgent provides. Without the CachingPubSub wrapper these would
  // both fail: bare InngestPubSub has no history and a late observer would miss every chunk
  // emitted before its subscribe call.
  //
  // Replace the inner InngestPubSub with an in-process EventEmitterPubSub. The wrapper's
  // history-replay path is the code under test; we just need a live-event broker that
  // doesn't try to hit Inngest realtime. This mirrors the inner used by the in-memory
  // resumable-streams test in packages/core/src/agent/durable/__tests__.
  function swapInnerToInProcess(durableAgent: any) {
    (durableAgent.pubsub as any).inner = new EventEmitterPubSub();
  }

  it('should replay all events to a late subscriber', async () => {
    const durableAgent = createInngestAgent({ agent: makeAgent('observe-replay-late'), inngest });
    swapInnerToInProcess(durableAgent);
    const pubsub = durableAgent.pubsub;
    const runId = 'inngest-observe-run-late';
    const topic = AGENT_STREAM_TOPIC(runId);
    const receivedEvents: any[] = [];

    // 1. Publish some events before any subscriber
    await pubsub.publish(topic, {
      type: AgentStreamEventTypes.CHUNK,
      runId,
      data: { chunk: 'Hello ' },
    } as any);
    await pubsub.publish(topic, {
      type: AgentStreamEventTypes.CHUNK,
      runId,
      data: { chunk: 'World!' },
    } as any);
    await pubsub.publish(topic, {
      type: AgentStreamEventTypes.FINISH,
      runId,
      data: { text: 'Hello World!' },
    } as any);

    // Wait for cache writes
    await new Promise(resolve => setTimeout(resolve, 20));

    // 2. Late subscriber joins and should receive all events
    await pubsub.subscribeWithReplay(topic, event => {
      receivedEvents.push(event);
    });

    // 3. Verify all events were received in order
    expect(receivedEvents).toHaveLength(3);
    expect(receivedEvents[0].type).toBe(AgentStreamEventTypes.CHUNK);
    expect(receivedEvents[0].data).toEqual({ chunk: 'Hello ' });
    expect(receivedEvents[1].type).toBe(AgentStreamEventTypes.CHUNK);
    expect(receivedEvents[1].data).toEqual({ chunk: 'World!' });
    expect(receivedEvents[2].type).toBe(AgentStreamEventTypes.FINISH);
  });

  it.each(['stream', 'generate'] as const)(
    '%s terminates when the opening event and error event cannot be published',
    async method => {
      const error = new Error('Pubsub transport unavailable');
      class UnavailablePubSub extends EventEmitterPubSub {
        override async publish(): Promise<void> {
          throw error;
        }
      }
      const durableAgent = createInngestAgent({
        agent: makeAgent(`opening-publish-failure-${method}`),
        inngest,
        pubsub: new UnavailablePubSub(),
      });
      const errors: unknown[] = [];
      let cleanup: (() => void) | undefined;
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const run = async () => {
          if (method === 'generate') {
            await expect(
              durableAgent.generate('Hello', {
                onError: ({ error }) => {
                  errors.push(error);
                },
              }),
            ).rejects.toThrow('Pubsub transport unavailable');
          } else {
            const result = await durableAgent.stream('Hello', {
              onError: ({ error }) => {
                errors.push(error);
              },
            });
            cleanup = result.cleanup;
            const chunks = [];
            for await (const chunk of result.fullStream) {
              chunks.push(chunk);
            }
            expect(chunks).toEqual([{ type: 'error', payload: { error } }]);
          }
          expect(errors).toEqual([error]);
        };
        await Promise.race([
          run(),
          new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new Error('Stream did not terminate after publish failure')), 1000);
          }),
        ]);
      } finally {
        clearTimeout(timer);
        cleanup?.();
      }
    },
  );

  // Steps send whole response lists when an observer that attaches mid-run can't read the run's
  // earlier events, so the router must answer for the bus that carries the agent's stream.
  it.each([
    ['keeps', {}, true],
    ['keeps no', { cache: false as const }, false],
  ])('tells steps the agent stream %s history', (_, options, replays) => {
    const durableAgent = createInngestAgent({
      agent: makeAgent(`replay-routing-${replays}`),
      inngest,
      pubsub: new EventEmitterPubSub(),
      ...options,
    });
    const workflow = durableAgent
      .getDurableWorkflows()
      .find((candidate: any) => candidate.id === durableAgent.durableLoopWorkflowName) as any;
    const routed = workflow.__getPubsubFactory()(new EventEmitterPubSub());
    expect(routed.__replaysTopic(AGENT_STREAM_TOPIC('run'))).toBe(replays);
    // Other topics follow the workflow's own bus.
    expect(routed.__replaysTopic('workflow.events.v2.run')).toBe(false);
  });

  it('routes workflow agent topics through the configured pubsub exactly once', async () => {
    const customPubsub = new EventEmitterPubSub();
    const customPublish = vi.spyOn(customPubsub, 'publish');
    const durableAgent = createInngestAgent({
      agent: makeAgent('observe-custom-pubsub-routing'),
      inngest,
      pubsub: customPubsub,
    });

    const workflow = durableAgent
      .getDurableWorkflows()
      .find((candidate: any) => candidate.id === workflowIdsFor('observe-custom-pubsub-routing').AGENTIC_LOOP) as any;
    expect(workflow).toBeDefined();
    expect(workflow.__getEmitWorkflowEvents()).toBe(false);

    const factory = workflow.__getPubsubFactory?.();
    expect(typeof factory).toBe('function');

    const workflowDefault = new EventEmitterPubSub();
    const defaultPublish = vi.spyOn(workflowDefault, 'publish');
    const routed = factory(workflowDefault);
    const runId = 'inngest-custom-pubsub-run';
    const streamTopic = AGENT_STREAM_TOPIC(runId);
    // Fork: control topics are binding-scoped.
    const controlTopic = AGENT_CONTROL_TOPIC(runId, 'routing-binding');

    await routed.publish(streamTopic, {
      type: AgentStreamEventTypes.CHUNK,
      runId,
      data: { chunk: 'from-workflow' },
    } as any);
    await routed.publish(controlTopic, {
      type: 'agent-control-abort-request',
      runId,
      data: {},
    } as any);

    expect(customPublish).toHaveBeenCalledTimes(2);
    expect(customPublish).toHaveBeenNthCalledWith(1, streamTopic, expect.any(Object), undefined);
    expect(customPublish).toHaveBeenNthCalledWith(2, controlTopic, expect.any(Object), undefined);
    expect(defaultPublish).not.toHaveBeenCalled();

    const replayed: any[] = [];
    await durableAgent.pubsub.subscribeWithReplay(streamTopic, event => {
      replayed.push(event);
    });
    expect(replayed).toHaveLength(1);
    expect(replayed[0].data).toEqual({ chunk: 'from-workflow' });

    // Fork contract (diverges from upstream's topic router): a caller-supplied
    // transport is the live delivery path for workflow publishers too, so
    // run-local workflow topics also reach it and never the workflow default.
    const workflowTopic = `workflow.events.v2.${runId}`;
    await routed.publish(workflowTopic, {
      type: 'watch',
      runId,
      data: { type: 'workflow-step-result' },
    } as any);
    expect(defaultPublish).not.toHaveBeenCalled();
    expect(customPublish).toHaveBeenCalledTimes(3);
    expect(customPublish).toHaveBeenNthCalledWith(3, workflowTopic, expect.any(Object), undefined);
    expect(routed).toBe(durableAgent.pubsub);

    const collectNested = (steps: any[]): any[] => {
      const found: any[] = [];
      for (const step of steps ?? []) {
        const inner = step.type === 'step' ? step.step : (step.step?.step ?? step.step);
        if ((step.type === 'step' || step.type === 'loop' || step.type === 'foreach') && inner?.executionGraph) {
          found.push(inner);
          found.push(...collectNested(inner.executionGraph.steps));
        } else if (step.type === 'parallel' || step.type === 'conditional') {
          found.push(...collectNested(step.steps));
        }
      }
      return found;
    };
    const nested = collectNested(workflow.executionGraph.steps);
    expect(nested.length).toBeGreaterThan(0);
    for (const inner of nested) {
      expect(inner.__getPubsubFactory()).toBe(factory);
      expect(inner.__getEmitWorkflowEvents()).toBe(false);
    }
  });

  it('routes runtime workflow error events through the configured pubsub exactly once', async () => {
    const customPubsub = new EventEmitterPubSub();
    const customPublish = vi.spyOn(customPubsub, 'publish');
    const durableAgent = createInngestAgent({
      agent: makeAgent('runtime-custom-pubsub-routing'),
      inngest,
      pubsub: customPubsub,
    });
    const workflow = durableAgent
      .getDurableWorkflows()
      .find((candidate: any) => candidate.id === workflowIdsFor('runtime-custom-pubsub-routing').AGENTIC_LOOP) as any;
    const execute = vi.spyOn(InngestExecutionEngine.prototype, 'execute').mockResolvedValue({
      status: 'failed',
      steps: {},
      state: {},
      error: new Error('runtime failure'),
    } as any);
    const lifecycle = vi
      .spyOn(InngestExecutionEngine.prototype as any, 'invokeLifecycleCallbacksInternal')
      .mockResolvedValue(undefined);
    const runId = 'inngest-runtime-custom-pubsub-run';
    const step = {
      run: vi.fn(async (_id: string, fn: () => unknown) => fn()),
    };

    try {
      await expect(
        workflow.getFunction().fn({
          event: {
            data: {
              inputData: { __workflowKind: 'durable-agent', runId },
              runId,
            },
          },
          step,
          attempt: 0,
        }),
      ).rejects.toThrow('Workflow failed');
    } finally {
      execute.mockRestore();
      lifecycle.mockRestore();
    }

    expect(customPublish).toHaveBeenCalledOnce();
    expect(customPublish).toHaveBeenCalledWith(
      AGENT_STREAM_TOPIC(runId),
      expect.objectContaining({ type: AgentStreamEventTypes.ERROR, runId }),
      undefined,
    );
  });

  // Fork-main test restored after the PF-4402 upstream merge dropped it.
  it("wraps each workflow's local pubsub in a cache-sharing CachingPubSub", async () => {
    // Regression: previously the InngestWorkflow function constructed its own bare
    // `new InngestPubSub(...)` inside the durable handler, so workflow steps published
    // chunk events to a pubsub instance the agent's `observe()` never sees.
    //
    // The fix is an `__setPubsubFactory` override that wraps each workflow's *own*
    // workflow-local default InngestPubSub with a CachingPubSub backed by the same
    // cache as the agent's pubsub. This preserves per-workflow event channels
    // (workflow-events on `workflow:<workflowId>:<runId>` must stay workflow-local,
    // otherwise nested-workflow watch isolation breaks) while still routing all
    // publishes through the cache that observe() reads from.
    const durableAgent = createInngestAgent({ agent: makeAgent('observe-replay-factory'), inngest });
    swapInnerToInProcess(durableAgent);

    const workflows = durableAgent.getDurableWorkflows();
    const workflow = workflows.find((w: any) => w.id === workflowIdsFor('observe-replay-factory').AGENTIC_LOOP) as any;
    expect(workflow).toBeDefined();

    const factory = workflow.__getPubsubFactory?.();
    expect(typeof factory).toBe('function');

    // Simulate what the workflow function does at runtime: pass in a workflow-local
    // InngestPubSub default. The factory must wrap it (not substitute it) so the
    // workflow-id-scoped channels survive.
    const parentDefault = new EventEmitterPubSub(); // stand-in for the workflow's default InngestPubSub
    const wrapped = factory(parentDefault);
    expect(wrapped).toBeInstanceOf(CachingPubSub);
    expect((wrapped as any).inner).toBe(parentDefault);
    // Must reuse the same backing cache as the agent's pubsub so observe() sees workflow writes.
    expect((wrapped as any).cache).toBe(durableAgent.cache);

    // Nested InngestWorkflows (e.g. the single-iteration loop body) run as their
    // own Inngest functions and resolve their own pubsub at runtime. Each must
    // get its own workflow-local CachingPubSub - same cache, different inner -
    // otherwise chunk events emitted by tool/llm steps inside the inner loop
    // bypass the cache and `observe()` can never replay them.
    const collectNested = (steps: any[]): any[] => {
      const found: any[] = [];
      for (const step of steps ?? []) {
        // `type: 'step'` holds the workflow directly; loop/foreach wrap their
        // body in a `SingleStepEntry`, so the workflow lives at `step.step.step`.
        const inner = step.type === 'step' ? step.step : (step.step?.step ?? step.step);
        if ((step.type === 'step' || step.type === 'loop' || step.type === 'foreach') && inner?.executionGraph) {
          found.push(inner);
          found.push(...collectNested(inner.executionGraph.steps));
        } else if (step.type === 'parallel' || step.type === 'conditional') {
          found.push(...collectNested(step.steps));
        }
      }
      return found;
    };
    const nested = collectNested(workflow.executionGraph.steps);
    expect(nested.length).toBeGreaterThan(0);
    for (const inner of nested) {
      const innerFactory = inner.__getPubsubFactory?.();
      expect(typeof innerFactory).toBe('function');
      const nestedDefault = new EventEmitterPubSub();
      const nestedWrapped = innerFactory(nestedDefault);
      expect(nestedWrapped).toBeInstanceOf(CachingPubSub);
      // Each nested workflow keeps its own workflow-local inner...
      expect((nestedWrapped as any).inner).toBe(nestedDefault);
      // ...but shares the cache, so writes from any workflow show up on observe().
      expect((nestedWrapped as any).cache).toBe(durableAgent.cache);
    }

    // Internal workflow watch events must remain live but stay out of replay history.
    const watchTopic = 'workflow.events.v2.inngest-observe-factory-run';
    const watchEvents: any[] = [];
    await wrapped.subscribe(watchTopic, event => {
      watchEvents.push(event);
    });
    await wrapped.publish(watchTopic, {
      type: 'watch',
      runId: 'inngest-observe-factory-run',
      data: { type: 'workflow-step-result', payload: { large: 'payload' } },
    } as any);
    expect(watchEvents).toHaveLength(1);
    expect(await wrapped.getHistory(watchTopic)).toEqual([]);

    // Agent stream publishes from factory-produced pubsubs still become replayable
    // via the agent's pubsub because they share a cache.
    const runId = 'inngest-observe-factory-run';
    const topic = AGENT_STREAM_TOPIC(runId);
    await wrapped.publish(topic, {
      type: AgentStreamEventTypes.CHUNK,
      runId,
      data: { chunk: 'from-workflow' },
    } as any);
    await new Promise(resolve => setTimeout(resolve, 20));

    const replayed: any[] = [];
    await durableAgent.pubsub.subscribeWithReplay(topic, event => {
      replayed.push(event);
    });
    expect(replayed).toHaveLength(1);
    expect(replayed[0].data).toEqual({ chunk: 'from-workflow' });
  });

  it('publishes the real message when the failed result carries a serialized error (#25161)', async () => {
    const customPubsub = new EventEmitterPubSub();
    const customPublish = vi.spyOn(customPubsub, 'publish');
    const durableAgent = createInngestAgent({
      agent: makeAgent('runtime-serialized-error'),
      inngest,
      pubsub: customPubsub,
    });
    const workflow = durableAgent
      .getDurableWorkflows()
      .find((candidate: any) => candidate.id === workflowIdsFor('runtime-serialized-error').AGENTIC_LOOP) as any;
    // Step failures reach the workflow result as plain SerializedError objects (formatResultError → toJSON()).
    const execute = vi.spyOn(InngestExecutionEngine.prototype, 'execute').mockResolvedValue({
      status: 'failed',
      steps: {},
      state: {},
      error: { name: 'Error', message: 'step output size is greater than the limit' },
    } as any);
    const lifecycle = vi
      .spyOn(InngestExecutionEngine.prototype as any, 'invokeLifecycleCallbacksInternal')
      .mockResolvedValue(undefined);
    const runId = 'inngest-runtime-serialized-error-run';
    const step = {
      run: vi.fn(async (_id: string, fn: () => unknown) => fn()),
    };

    try {
      await expect(
        workflow.getFunction().fn({
          event: {
            data: {
              inputData: { __workflowKind: 'durable-agent', runId },
              runId,
            },
          },
          step,
          attempt: 0,
        }),
      ).rejects.toThrow('Workflow failed');
    } finally {
      execute.mockRestore();
      lifecycle.mockRestore();
    }

    expect(customPublish).toHaveBeenCalledOnce();
    expect(customPublish).toHaveBeenCalledWith(
      AGENT_STREAM_TOPIC(runId),
      expect.objectContaining({
        type: AgentStreamEventTypes.ERROR,
        runId,
        data: { error: expect.objectContaining({ message: 'step output size is greater than the limit' }) },
      }),
      undefined,
    );
  });

  it('publishes marked stopWhen failures with reject delivery', async () => {
    const customPubsub = new EventEmitterPubSub();
    const customPublish = vi.spyOn(customPubsub, 'publish');
    const durableAgent = createInngestAgent({
      agent: makeAgent('runtime-stop-when-error'),
      inngest,
      pubsub: customPubsub,
    });
    const workflow = durableAgent
      .getDurableWorkflows()
      .find((candidate: any) => candidate.id === workflowIdsFor('runtime-stop-when-error').AGENTIC_LOOP) as any;
    const execute = vi.spyOn(InngestExecutionEngine.prototype, 'execute').mockResolvedValue({
      status: 'failed',
      steps: {},
      state: {},
      error: {
        code: DURABLE_STOP_WHEN_ERROR_ID,
        message: 'stopWhen failed',
        details: { name: 'TypeError', message: 'stopWhen failed' },
      },
    } as any);
    const lifecycle = vi
      .spyOn(InngestExecutionEngine.prototype as any, 'invokeLifecycleCallbacksInternal')
      .mockResolvedValue(undefined);
    const runId = 'inngest-runtime-stop-when-error-run';
    const step = {
      run: vi.fn(async (_id: string, fn: () => unknown) => fn()),
    };

    try {
      await expect(
        workflow.getFunction().fn({
          event: {
            data: {
              inputData: { __workflowKind: 'durable-agent', runId },
              runId,
            },
          },
          step,
          attempt: 0,
        }),
      ).rejects.toThrow('Workflow failed');
    } finally {
      execute.mockRestore();
      lifecycle.mockRestore();
    }

    expect(customPublish).toHaveBeenCalledOnce();
    expect(customPublish).toHaveBeenCalledWith(
      AGENT_STREAM_TOPIC(runId),
      expect.objectContaining({
        type: AgentStreamEventTypes.ERROR,
        runId,
        data: {
          error: { name: 'TypeError', message: 'stopWhen failed' },
          delivery: 'reject',
        },
      }),
      undefined,
    );
  });

  it('should receive both cached and live events', async () => {
    const durableAgent = createInngestAgent({ agent: makeAgent('observe-replay-mixed'), inngest });
    swapInnerToInProcess(durableAgent);
    const pubsub = durableAgent.pubsub;
    const runId = 'inngest-observe-run-mixed';
    const topic = AGENT_STREAM_TOPIC(runId);
    const receivedEvents: any[] = [];

    // 1. Publish cached events
    await pubsub.publish(topic, {
      type: AgentStreamEventTypes.CHUNK,
      runId,
      data: { chunk: 'Cached ' },
    } as any);
    await new Promise(resolve => setTimeout(resolve, 20));

    // 2. Subscribe with replay
    await pubsub.subscribeWithReplay(topic, event => {
      receivedEvents.push(event);
    });

    // 3. Publish live events after subscription
    await pubsub.publish(topic, {
      type: AgentStreamEventTypes.CHUNK,
      runId,
      data: { chunk: 'Live!' },
    } as any);

    // Allow live publish to fan out
    await new Promise(resolve => setTimeout(resolve, 20));

    // 4. Verify both cached and live events received in order
    expect(receivedEvents).toHaveLength(2);
    expect(receivedEvents[0].data).toEqual({ chunk: 'Cached ' });
    expect(receivedEvents[1].data).toEqual({ chunk: 'Live!' });
  });
});

describe('createInngestAgent with Mastra auto-registration', () => {
  const inngest = new Inngest({
    id: 'auto-reg-tests',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  it('should auto-register workflow when added to Mastra via config', () => {
    const agent = new Agent({
      id: 'auto-reg-agent',
      name: 'Auto Reg Agent',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });

    // Create Mastra with durable agent in config
    const mastra = new Mastra({
      storage: new DefaultStorage({
        id: 'auto-reg-test-storage',
        url: ':memory:',
      }),
      agents: { autoRegAgent: durableAgent },
    });

    // Verify agent is registered
    const registeredAgent = mastra.getAgentById('auto-reg-agent');
    expect(registeredAgent).toBeDefined();
    expect(registeredAgent?.id).toBe('auto-reg-agent');

    // Verify workflow is auto-registered
    const workflow = mastra.getWorkflow(workflowIdsFor('auto-reg-agent').AGENTIC_LOOP);
    expect(workflow).toBeDefined();
  });

  it('should auto-register workflow when added to Mastra via addAgent', () => {
    const agent = new Agent({
      id: 'add-agent-agent',
      name: 'Add Agent Agent',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent = createInngestAgent({ agent, inngest });

    // Create empty Mastra
    const mastra = new Mastra({
      storage: new DefaultStorage({
        id: 'add-agent-test-storage',
        url: ':memory:',
      }),
    });

    // Add durable agent dynamically
    mastra.addAgent(durableAgent);

    // Verify agent is registered
    const registeredAgent = mastra.getAgentById('add-agent-agent');
    expect(registeredAgent).toBeDefined();

    // Verify workflow is auto-registered
    const workflow = mastra.getWorkflow(workflowIdsFor('add-agent-agent').AGENTIC_LOOP);
    expect(workflow).toBeDefined();
  });

  it('registers distinct parent and nested Inngest functions for multiple durable agents', async () => {
    const agent1 = new Agent({
      id: 'multi-agent-1',
      name: 'Multi Agent 1',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const agent2 = new Agent({
      id: 'multi-agent-2',
      name: 'Multi Agent 2',
      instructions: 'Test',
      model: createMockModel() as any,
    });

    const durableAgent1 = createInngestAgent({ agent: agent1, inngest });
    const durableAgent2 = createInngestAgent({ agent: agent2, inngest });

    // Create Mastra with both durable agents
    const mastra = new Mastra({
      storage: new DefaultStorage({
        id: 'multi-agent-test-storage',
        url: ':memory:',
      }),
      agents: {
        multiAgent1: durableAgent1,
        multiAgent2: durableAgent2,
      },
    });

    // Verify both agents are registered
    expect(mastra.getAgentById('multi-agent-1')).toBeDefined();
    expect(mastra.getAgentById('multi-agent-2')).toBeDefined();

    const firstIds = workflowIdsFor('multi-agent-1');
    const secondIds = workflowIdsFor('multi-agent-2');
    expect(firstIds).not.toEqual(secondIds);
    expect(mastra.listWorkflows()).toEqual({});
    expect(mastra.getWorkflow(firstIds.AGENTIC_LOOP)).toBe(durableAgent1.getDurableWorkflows()[0]);
    expect(mastra.getWorkflow(secondIds.AGENTIC_LOOP)).toBe(durableAgent2.getDurableWorkflows()[0]);

    const functionIds = collectInngestFunctions({ mastra }).map(fn => fn.id());
    expect(functionIds).toEqual(
      expect.arrayContaining([
        `workflow.${firstIds.AGENTIC_LOOP}`,
        `workflow.${firstIds.AGENTIC_EXECUTION}`,
        `workflow.${secondIds.AGENTIC_LOOP}`,
        `workflow.${secondIds.AGENTIC_EXECUTION}`,
      ]),
    );
    expect(new Set(functionIds).size).toBe(4);

    await mastra.shutdown();
  });

  it('isolates each durable agent workflow publisher and replay cache', async () => {
    const firstCache = new InMemoryServerCache();
    const secondCache = new InMemoryServerCache();
    const firstPubsub = new CachingPubSub(new EventEmitterPubSub(), firstCache, {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
    });
    const secondPubsub = new CachingPubSub(new EventEmitterPubSub(), secondCache, {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
    });
    const durableAgent1 = createInngestAgent({
      agent: new Agent({
        id: 'multi-transport-1',
        name: 'Multi Transport 1',
        instructions: 'Test',
        model: createMockModel() as any,
      }),
      inngest,
      pubsub: firstPubsub,
    });
    const durableAgent2 = createInngestAgent({
      agent: new Agent({
        id: 'multi-transport-2',
        name: 'Multi Transport 2',
        instructions: 'Test',
        model: createMockModel() as any,
      }),
      inngest,
      pubsub: secondPubsub,
    });
    const mastra = new Mastra({
      storage: new DefaultStorage({ id: 'multi-transport-storage', url: ':memory:' }),
      agents: { durableAgent1, durableAgent2 },
    });

    try {
      const firstWorkflow = mastra.getWorkflow(workflowIdsFor('multi-transport-1').AGENTIC_LOOP) as any;
      const secondWorkflow = mastra.getWorkflow(workflowIdsFor('multi-transport-2').AGENTIC_LOOP) as any;
      const firstPublisher = firstWorkflow.__getPubsubFactory?.()(new EventEmitterPubSub());
      const secondPublisher = secondWorkflow.__getPubsubFactory?.()(new EventEmitterPubSub());
      expect(firstPublisher).toBe(firstPubsub);
      expect(secondPublisher).toBe(secondPubsub);

      const replayTopic = AGENT_STREAM_TOPIC('multi-transport-replay-1');
      await firstPublisher.publish(replayTopic, {
        type: AgentStreamEventTypes.CHUNK,
        runId: 'multi-transport-replay-1',
        data: { owner: 'first' },
      });

      const firstReplay: any[] = [];
      const wrongReplay: any[] = [];
      await firstPubsub.subscribeWithReplay(replayTopic, event => firstReplay.push(event));
      await secondPubsub.subscribeWithReplay(replayTopic, event => wrongReplay.push(event));
      expect(firstReplay.map(event => event.data)).toEqual([{ owner: 'first' }]);
      expect(wrongReplay).toEqual([]);

      const liveTopic = AGENT_STREAM_TOPIC('multi-transport-live-2');
      const secondLive: any[] = [];
      const wrongLive: any[] = [];
      await secondPubsub.subscribeWithReplay(liveTopic, event => secondLive.push(event));
      await firstPubsub.subscribeWithReplay(liveTopic, event => wrongLive.push(event));
      await secondPublisher.publish(liveTopic, {
        type: AgentStreamEventTypes.CHUNK,
        runId: 'multi-transport-live-2',
        data: { owner: 'second' },
      });
      await vi.waitFor(() => expect(secondLive.map(event => event.data)).toEqual([{ owner: 'second' }]));
      expect(wrongLive).toEqual([]);
    } finally {
      await mastra.shutdown();
    }
  });

  it('persists each durable-agent start only under its owning workflow ID', async () => {
    const firstPubsub = new CachingPubSub(new EventEmitterPubSub(), new InMemoryServerCache(), {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
    });
    const secondPubsub = new CachingPubSub(new EventEmitterPubSub(), new InMemoryServerCache(), {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
    });
    const durableAgent1 = createInngestAgent({
      agent: new Agent({
        id: 'multi-snapshot-1',
        name: 'Multi Snapshot 1',
        instructions: 'Test',
        model: createMockModel() as any,
      }),
      inngest,
      pubsub: firstPubsub,
    });
    const durableAgent2 = createInngestAgent({
      agent: new Agent({
        id: 'multi-snapshot-2',
        name: 'Multi Snapshot 2',
        instructions: 'Test',
        model: createMockModel() as any,
      }),
      inngest,
      pubsub: secondPubsub,
    });
    const mastra = new Mastra({
      logger: false,
      storage: new DefaultStorage({ id: 'multi-snapshot-storage', url: ':memory:' }),
      agents: { durableAgent1, durableAgent2 },
    });
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue({ ids: ['test-event'] } as any);
    const firstRunId = 'multi-snapshot-run-1';
    const secondRunId = 'multi-snapshot-run-2';
    const first = await durableAgent1.stream([{ role: 'user', content: 'first' }], { runId: firstRunId });
    const second = await durableAgent2.stream([{ role: 'user', content: 'second' }], { runId: secondRunId });

    try {
      for (const runId of [firstRunId, secondRunId]) {
        const deadline = Date.now() + 1_000;
        let execution = globalRunRegistry.get(runId)?.workflowExecution;
        while (!execution && Date.now() < deadline) {
          await new Promise(resolve => setTimeout(resolve, 0));
          execution = globalRunRegistry.get(runId)?.workflowExecution;
        }
        expect(execution).toBeInstanceOf(Promise);
        await expect(execution).resolves.toBeUndefined();
      }

      const firstIds = workflowIdsFor('multi-snapshot-1');
      const secondIds = workflowIdsFor('multi-snapshot-2');
      expect(sendSpy.mock.calls.map(call => call[0].name)).toEqual([
        `workflow.${firstIds.AGENTIC_LOOP}`,
        `workflow.${secondIds.AGENTIC_LOOP}`,
      ]);

      const workflowsStore = await mastra.getStorage()!.getStore('workflows');
      await expect(
        workflowsStore.loadWorkflowSnapshot({ workflowName: firstIds.AGENTIC_LOOP, runId: firstRunId }),
      ).resolves.toMatchObject({ status: 'running', runId: firstRunId });
      await expect(
        workflowsStore.loadWorkflowSnapshot({ workflowName: secondIds.AGENTIC_LOOP, runId: secondRunId }),
      ).resolves.toMatchObject({ status: 'running', runId: secondRunId });
      await expect(
        workflowsStore.loadWorkflowSnapshot({ workflowName: secondIds.AGENTIC_LOOP, runId: firstRunId }),
      ).resolves.toBeNull();
      await expect(
        workflowsStore.loadWorkflowSnapshot({ workflowName: firstIds.AGENTIC_LOOP, runId: secondRunId }),
      ).resolves.toBeNull();
    } finally {
      first.cleanup();
      second.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });
});

// ---------------------------------------------------------------------------
// Parity surface tests
//
// These tests exercise the InngestAgent execution surface that was added to
// match DurableAgent: the widened InngestAgentStreamOptions, the abort path,
// untilIdle on resume(), and the generate()/resumeGenerate() wrappers.
//
// We deliberately avoid spinning up a real Inngest dev server. `inngest.send`
// is stubbed to a no-op so stream()/resume() can complete their non-durable
// preparation phase (preparation, run-registry registration, stream
// subscription) and we can assert the observable side effects on
// globalRunRegistry and on the returned result. The durable workflow itself
// is covered by the integration suite.
// ---------------------------------------------------------------------------
describe('InngestAgent parity surface', () => {
  const inngest = new Inngest({
    id: 'parity-tests',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  // Replace inngest.send so stream()/resume() don't attempt a real network
  // roundtrip. InngestRun admission requires the returned event id.
  function stubInngestSend(target: Inngest = inngest) {
    return vi.spyOn(target as any, 'send').mockResolvedValue({ ids: ['test-event'] } as any);
  }

  function makeAgent(id: string) {
    return new Agent({
      id,
      name: id,
      instructions: 'Test',
      model: createMockModel() as any,
    });
  }

  // The agent's CachingPubSub wraps an InngestPubSub. Without a real Inngest
  // dev server, terminal stream events (finish/error/abort) try to publish
  // over inngest realtime and produce unhandled fetch rejections. Swap the
  // inner with an in-process broker so the surface tests stay self-contained.
  function makeIsolatedAgent(
    id: string,
    {
      agent = makeAgent(id),
      ...options
    }: {
      agent?: Agent;
      durableRequestContextKeys?: readonly string[];
      resolveToolPermission?: (input: any) => 'allow' | 'ask' | 'deny' | Promise<'allow' | 'ask' | 'deny'>;
    } = {},
  ) {
    const durableAgent = createInngestAgent({ agent, inngest, ...options });
    const mastra = new Mastra({
      logger: false,
      storage: new DefaultStorage({ id: `${id}-storage`, url: ':memory:' }),
      agents: { [id]: durableAgent },
    });
    (durableAgent.pubsub as any).inner = new EventEmitterPubSub();
    return { durableAgent, mastra };
  }

  async function makeAgentWithSnapshot(id: string, runId: string, snapshot: any) {
    const harness = makeIsolatedAgent(id);
    await persistSuspendedSnapshot(harness, runId, snapshot);
    return harness;
  }

  /**
   * Upstream's `setSuspendedSnapshot` served a mocked store. The fork's resume
   * admits the registered workflow and reads the run's binding from the
   * persisted snapshot, so the suspended run is persisted for real instead.
   */
  async function setSuspendedSnapshot(harness: ReturnType<typeof makeIsolatedAgent>, runId: string, snapshot = {}) {
    await persistSuspendedSnapshot(harness, runId, {
      value: {},
      context: {},
      status: 'suspended',
      suspendedPaths: { 'agentic-loop': [0] },
      ...snapshot,
    });
  }

  async function persistSuspendedSnapshot(
    { durableAgent, mastra }: ReturnType<typeof makeIsolatedAgent>,
    runId: string,
    snapshot: any,
  ) {
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore!.persistWorkflowSnapshot({
      workflowName: workflowIdsFor(durableAgent.id).AGENTIC_LOOP,
      runId,
      snapshot: {
        executionGeneration: `${runId}-generation`,
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        timestamp: Date.now(),
        ...snapshot,
        runId,
        context: {
          ...snapshot.context,
          input: { __workflowKind: 'durable-agent', runId, runtimeBindingId: `${runId}-binding` },
        },
      },
    });
    // Upstream #28080: resume() seeds the resumed stream from the nested
    // iteration snapshot of every parked tool call, so persist one for the
    // labels this snapshot parks (fork: under the per-owner execution id).
    const resumeLabels = snapshot.resumeLabels ?? {};
    if (Object.keys(resumeLabels).length > 0) {
      const executionWorkflowId = workflowIdsFor(durableAgent.id).AGENTIC_EXECUTION;
      await workflowsStore!.persistWorkflowSnapshot({
        workflowName: executionWorkflowId,
        runId: snapshot.context?.[executionWorkflowId]?.suspendPayload?.__workflow_meta?.runId ?? runId,
        snapshot: nestedIterationSnapshot(resumeLabels) as any,
      });
    }
  }

  /** The nested iteration snapshot resume() reads for a parked run's earlier tool calls and text. */
  function nestedIterationSnapshot(resumeLabels: Record<string, unknown>) {
    return {
      resumeLabels,
      context: {
        input: { accumulatedSteps: [] },
        'durable-llm-execution': { status: 'success', output: { toolCalls: [] } },
      },
    };
  }

  // Serves only the snapshot a resume attempt reads, without a persisted run.
  function makeAgentWithMockedSnapshot(id: string, snapshot: any) {
    const { durableAgent } = makeIsolatedAgent(id);
    // Upstream #28080: also serve the nested iteration snapshot resume() reads.
    const loadWorkflowSnapshot = vi.fn(async ({ workflowName }) =>
      workflowName === workflowIdsFor(id).AGENTIC_EXECUTION
        ? nestedIterationSnapshot(snapshot.resumeLabels ?? {})
        : snapshot,
    );
    (durableAgent as any).__setMastra({
      getStorage: () => ({ getStore: async () => ({ loadWorkflowSnapshot }) }),
    });
    return durableAgent;
  }

  async function publishStreamEvent(
    durableAgent: ReturnType<typeof makeIsolatedAgent>['durableAgent'],
    runId: string,
    event: any,
  ) {
    await durableAgent.pubsub.publish(AGENT_STREAM_TOPIC(runId), { runId, ...event } as any);
  }

  // Durable delivery stamps each chunk with its pubsub log index so late
  // subscribers can order frames. The parity checks below assert the chunk
  // sequence itself, so drop the index before comparing.
  function withoutLogIndex<T extends { index?: number }>(chunk: T) {
    const { index: _index, ...rest } = chunk;
    return rest;
  }

  it.each([
    { closeOnSuspend: false, continuation: 'across-suspension' },
    { closeOnSuspend: true, continuation: undefined },
  ])(
    'registers stream() with continuation options when closeOnSuspend=$closeOnSuspend',
    async ({ closeOnSuspend, continuation }) => {
      const { durableAgent } = makeIsolatedAgent(`thread-registration-${closeOnSuspend}`);
      const sendSpy = stubInngestSend();
      const registerSpy = vi.spyOn(agentThreadStreamRuntime, 'registerRun').mockResolvedValue(undefined);

      const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], { closeOnSuspend });
      try {
        expect(registerSpy).toHaveBeenCalledWith(
          durableAgent,
          result.output,
          expect.objectContaining({ closeOnSuspend }),
          durableAgent.agent.getPubSub(),
          expect.objectContaining({ continuation, stepOwner: expect.any(Function) }),
        );
      } finally {
        result.cleanup();
        registerSpy.mockRestore();
        sendSpy.mockRestore();
      }
    },
  );

  describe('defaultOptions callbacks (#26527)', () => {
    function makeAgentWithDefaultCallbacks(id: string, fired: string[]) {
      return makeIsolatedAgent(id, {
        agent: new Agent({
          id,
          name: id,
          instructions: 'Test',
          model: createMockModel() as any,
          defaultOptions: {
            onStepFinish: () => {
              fired.push('default:onStepFinish');
            },
            onFinish: () => {
              fired.push('default:onFinish');
            },
          },
        }),
      });
    }

    async function publishStepAndFinish(
      durableAgent: ReturnType<typeof makeIsolatedAgent>['durableAgent'],
      runId: string,
    ) {
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.STEP_FINISH,
        data: { stepResult: { reason: 'stop' } },
      });
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.FINISH,
        data: { output: { text: 'Done.', steps: [] }, stepResult: { reason: 'stop' } },
      });
    }

    it('fires defaultOptions callbacks from stream() when none are passed at call time', async () => {
      const fired: string[] = [];
      const { durableAgent } = makeAgentWithDefaultCallbacks('default-callbacks-stream', fired);
      const sendSpy = stubInngestSend();

      const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
      try {
        await publishStepAndFinish(durableAgent, result.runId);
        await vi.waitFor(() => expect(fired).toEqual(['default:onStepFinish', 'default:onFinish']));
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
      }
    });

    it('lets call-time callbacks override defaultOptions callbacks in stream()', async () => {
      const fired: string[] = [];
      const { durableAgent } = makeAgentWithDefaultCallbacks('default-callbacks-override', fired);
      const sendSpy = stubInngestSend();

      const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
        onStepFinish: () => {
          fired.push('call:onStepFinish');
        },
        onFinish: () => {
          fired.push('call:onFinish');
        },
      });
      try {
        await publishStepAndFinish(durableAgent, result.runId);
        await vi.waitFor(() => expect(fired).toEqual(['call:onStepFinish', 'call:onFinish']));
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
      }
    });

    it('fires defaultOptions callbacks from resume() when none are passed at call time', async () => {
      const fired: string[] = [];
      const runId = 'default-callbacks-resume-run';
      const harness = makeAgentWithDefaultCallbacks('default-callbacks-resume', fired);
      const { durableAgent } = harness;
      await setSuspendedSnapshot(harness, runId);
      const sendSpy = stubInngestSend();

      const result = await durableAgent.resume(runId, { approved: true });
      try {
        await publishStepAndFinish(durableAgent, runId);
        await vi.waitFor(() => expect(fired).toEqual(['default:onStepFinish', 'default:onFinish']));
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
      }
    });

    function makeAgentWithDynamicDefaults(id: string, defaultOptions: AgentConfig['defaultOptions']) {
      return makeIsolatedAgent(id, {
        durableRequestContextKeys: ['tenant'],
        agent: new Agent({ id, name: id, instructions: 'Test', model: createMockModel() as any, defaultOptions }),
      });
    }

    it('takes stream() callbacks and execution options from the same defaultOptions resolution', async () => {
      const fired: number[] = [];
      let resolutions = 0;
      const { durableAgent } = makeAgentWithDynamicDefaults('default-callbacks-single-resolution', () => {
        const resolution = ++resolutions;
        return {
          maxSteps: resolution,
          onFinish: () => {
            fired.push(resolution);
          },
        };
      });
      const sendSpy = stubInngestSend();

      const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
      try {
        await publishStepAndFinish(durableAgent, result.runId);
        await vi.waitFor(() => expect(fired).toHaveLength(1));
        const dispatchedMaxSteps = (sendSpy.mock.calls[0]![0] as any).data.inputData.options.maxSteps;
        expect(dispatchedMaxSteps).toBe(fired[0]);
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
      }
    });

    it('resolves resume() defaultOptions against the run snapshot request context', async () => {
      const fired: string[] = [];
      const runId = 'default-callbacks-resume-context-run';
      const harness = makeAgentWithDynamicDefaults('default-callbacks-resume-context', ({ requestContext }) => ({
        onFinish: () => {
          fired.push(`onFinish:${requestContext.get('tenant')}:${requestContext.get('locale')}`);
        },
      }));
      const { durableAgent } = harness;
      await setSuspendedSnapshot(harness, runId, { requestContext: { tenant: 'acme', locale: 'en' } });
      const sendSpy = stubInngestSend();

      const result = await durableAgent.resume(
        runId,
        { approved: true },
        { requestContext: new RequestContext([['locale', 'fr']]) },
      );
      try {
        await publishStepAndFinish(durableAgent, runId);
        await vi.waitFor(() => expect(fired).toEqual(['onFinish:acme:fr']));
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
      }
    });

    it("does not resolve resume() defaultOptions or dispatch with the starting run's user", async () => {
      const fired: string[] = [];
      const harness = makeAgentWithDynamicDefaults(
        'default-callbacks-resume-user',
        ({ user, requestContext }) => ({
          onFinish: () => {
            fired.push(`onFinish:${user?.id ?? 'anon'}:${requestContext.get('tenant')}`);
          },
        }),
      );
      const { durableAgent } = harness;
      const runId = 'default-callbacks-resume-user-run';
      await setSuspendedSnapshot(harness, runId, {
        requestContext: {
          tenant: 'acme',
          [MASTRA_NORMALIZED_USER_KEY]: { id: 'alice', role: 'admin' },
          mastra__user: { sub: 'alice' },
          mastra__userRoles: ['admin'],
          mastra__userPermissions: ['admin:*'],
        },
      });
      const sendSpy = stubInngestSend();

      const result = await durableAgent.resume(runId, { approved: true });
      try {
        await vi.waitFor(() => expect(sendSpy).toHaveBeenCalled());
        await publishStepAndFinish(durableAgent, runId);
        await vi.waitFor(() => expect(fired).toEqual(['onFinish:anon:acme']));
        const resumeEvent = sendSpy.mock.calls.map(([event]) => event as any).find(event => event.data?.resume);
        // No user, roles or permissions from the starting run. The other keys are the framework's
        // segment-span carrier (#30812), null because this resume opened no spans, and the
        // segment identity that keeps steps from reusing another caller's live context.
        expect(resumeEvent.data.requestContext).toEqual({
          tenant: 'acme',
          mastra__durableSegments: { [runId]: null },
          [DURABLE_CONTEXT_SEGMENT_KEY]: expect.any(String),
        });
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
      }
    });

    it('resolves resume() defaultOptions against the snapshot once it is persisted', async () => {
      const fired: string[] = [];
      const runId = 'default-callbacks-resume-late-snapshot-run';
      const harness = makeAgentWithDynamicDefaults('default-callbacks-resume-late-snapshot', ({ requestContext }) => ({
        onFinish: () => {
          fired.push(`onFinish:${requestContext.get('tenant')}`);
        },
      }));
      const { durableAgent } = harness;
      await setSuspendedSnapshot(harness, runId, { requestContext: { tenant: 'acme' } });
      // The suspension reaches the caller before the suspended snapshot is persisted.
      const workflowsStore = (await harness.mastra.getStorage()!.getStore('workflows'))!;
      const loadWorkflowSnapshot = vi.spyOn(workflowsStore, 'loadWorkflowSnapshot').mockResolvedValueOnce(null);
      const sendSpy = stubInngestSend();

      const result = await durableAgent.resume(runId, { approved: true });
      try {
        await vi.waitFor(() => expect(sendSpy).toHaveBeenCalled());
        await publishStepAndFinish(durableAgent, runId);
        await vi.waitFor(() => expect(fired).toEqual(['onFinish:acme']));
        // The fork's resume reads the snapshot again at dispatch, after the wait.
        expect(loadWorkflowSnapshot.mock.calls.length).toBeGreaterThanOrEqual(2);
      } finally {
        result.cleanup();
        loadWorkflowSnapshot.mockRestore();
        sendSpy.mockRestore();
      }
    });
  });

  it('continues the existing thread run when resume() finds a live continuation', async () => {
    const runId = 'resume-thread-continuation-run';
    const harness = makeIsolatedAgent('resume-thread-continuation');
    const { durableAgent } = harness;
    await setSuspendedSnapshot(harness, runId);
    const sendSpy = stubInngestSend();
    const continueSpy = vi.spyOn(agentThreadStreamRuntime, 'continueRun').mockReturnValue(true);
    const registerSpy = vi.spyOn(agentThreadStreamRuntime, 'registerRun').mockResolvedValue(undefined);

    const result = await durableAgent.resume(runId, { approved: true }, {
      threadId: 'thread-1',
      resourceId: 'user-1',
      memory: { options: { lastMessages: 5 } },
    } as any);
    try {
      expect(continueSpy).toHaveBeenCalledWith(
        durableAgent,
        result.output,
        expect.objectContaining({
          runId,
          threadId: 'thread-1',
          resourceId: 'user-1',
          memory: { thread: 'thread-1', resource: 'user-1', options: { lastMessages: 5 } },
        }),
        durableAgent.agent.getPubSub(),
      );
      expect(registerSpy).not.toHaveBeenCalled();
    } finally {
      result.cleanup();
      registerSpy.mockRestore();
      continueSpy.mockRestore();
      sendSpy.mockRestore();
    }
  });

  it('leaves resume memory unset when no thread target is provided', async () => {
    const runId = 'resume-without-thread-target-run';
    const harness = makeIsolatedAgent('resume-without-thread-target');
    const { durableAgent } = harness;
    await setSuspendedSnapshot(harness, runId);
    const sendSpy = stubInngestSend();
    const continueSpy = vi.spyOn(agentThreadStreamRuntime, 'continueRun').mockReturnValue(true);

    const result = await durableAgent.resume(runId, { approved: true });
    try {
      expect(continueSpy).toHaveBeenCalledWith(
        durableAgent,
        result.output,
        expect.not.objectContaining({ memory: expect.anything() }),
        durableAgent.agent.getPubSub(),
      );
    } finally {
      result.cleanup();
      continueSpy.mockRestore();
      sendSpy.mockRestore();
    }
  });

  it('an external abortSignal asks the worker to abort a resumed run', async () => {
    const runId = 'resume-external-abort-run';
    const harness = makeIsolatedAgent('resume-external-abort');
    const { durableAgent } = harness;
    await setSuspendedSnapshot(harness, runId);
    const sendSpy = stubInngestSend();
    const publish = vi.spyOn(durableAgent.pubsub, 'publish').mockResolvedValue(undefined as any);
    const abortRequests = () =>
      publish.mock.calls.filter(
        ([topic, event]: any[]) =>
          topic === AGENT_CONTROL_TOPIC(runId) && event?.type === AgentControlEventTypes.ABORT_REQUEST,
      );
    const external = new AbortController();

    const result = await durableAgent.resume(runId, { approved: true }, { abortSignal: external.signal });
    try {
      expect(abortRequests()).toHaveLength(0);
      external.abort(new Error('external-cancel'));
      expect(globalRunRegistry.get(runId)?.abortSignal?.aborted).toBe(true);
      await vi.waitFor(() => expect(abortRequests()).toHaveLength(1));
    } finally {
      result.cleanup();
      publish.mockRestore();
      sendSpy.mockRestore();
    }
  });

  it.each([
    { closeOnSuspend: false, continuation: 'across-suspension' },
    { closeOnSuspend: true, continuation: undefined },
  ])(
    'registers a replacement thread run when resume() cannot continue and closeOnSuspend=$closeOnSuspend',
    async ({ closeOnSuspend, continuation }) => {
      const runId = `resume-thread-replacement-${closeOnSuspend}-run`;
      const harness = makeIsolatedAgent(`resume-thread-replacement-${closeOnSuspend}`);
      const { durableAgent } = harness;
      await setSuspendedSnapshot(harness, runId);
      const sendSpy = stubInngestSend();
      const continueSpy = vi.spyOn(agentThreadStreamRuntime, 'continueRun').mockReturnValue(false);
      const registerSpy = vi.spyOn(agentThreadStreamRuntime, 'registerRun').mockResolvedValue(undefined);

      const result = await durableAgent.resume(
        runId,
        { approved: true },
        {
          closeOnSuspend,
          threadId: 'thread-1',
          resourceId: 'user-1',
        },
      );
      try {
        expect(registerSpy).toHaveBeenCalledWith(
          durableAgent,
          result.output,
          expect.objectContaining({
            runId,
            closeOnSuspend,
            memory: { thread: 'thread-1', resource: 'user-1' },
          }),
          durableAgent.agent.getPubSub(),
          expect.objectContaining({ continuation, stepOwner: expect.any(Function) }),
        );
      } finally {
        result.cleanup();
        registerSpy.mockRestore();
        continueSpy.mockRestore();
        sendSpy.mockRestore();
      }
    },
  );

  it.each([false, true])(
    'publishes resumed completion once when events beat the dispatch acknowledgement and closeOnSuspend=%s',
    async closeOnSuspend => {
      const runId = `resume-thread-dispatch-race-${closeOnSuspend}-run`;
      const harness = makeIsolatedAgent(`resume-thread-dispatch-race-${closeOnSuspend}`);
      const { durableAgent } = harness;
      const threadPubsub = new EventEmitterPubSub();
      const publishSpy = vi.spyOn(threadPubsub, 'publish');
      durableAgent.agent.__setPubSub(threadPubsub);
      await setSuspendedSnapshot(harness, runId);
      const threadId = 'thread-1';
      const resourceId = 'user-1';
      let resolveEventsPublished!: () => void;
      const eventsPublished = new Promise<void>(resolve => {
        resolveEventsPublished = resolve;
      });
      const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(async () => {
        await publishStreamEvent(durableAgent, runId, {
          type: AgentStreamEventTypes.CHUNK,
          data: { type: 'text-delta', payload: { id: 'resumed-text', text: 'Done.' } },
        });
        await publishStreamEvent(durableAgent, runId, {
          type: AgentStreamEventTypes.FINISH,
          data: { output: { text: 'Done.', steps: [] }, stepResult: { reason: 'stop' } },
        });
        resolveEventsPublished();
        await new Promise(resolve => setTimeout(resolve, 0));
        return { ids: ['test-event'] };
      });

      const initial = createDurableAgentStream({
        pubsub: durableAgent.pubsub,
        runId,
        messageId: 'initial-message',
        model: { modelId: 'mock', provider: 'mock', version: 'v3' },
        closeOnSuspend,
      });
      await initial.ready;
      let releaseCompletion!: () => void;
      const completionGate = new Promise<void>(resolve => {
        releaseCompletion = resolve;
      });
      const waitUntilFinished = initial.output._waitUntilFinished.bind(initial.output);
      const completionSpy = closeOnSuspend
        ? undefined
        : vi.spyOn(initial.output, '_waitUntilFinished').mockImplementation(async () => {
            await waitUntilFinished();
            await completionGate;
          });
      await agentThreadStreamRuntime.registerRun(
        durableAgent,
        initial.output,
        { memory: { thread: threadId, resource: resourceId }, closeOnSuspend },
        durableAgent.agent.getPubSub(),
        closeOnSuspend ? undefined : { continuation: 'across-suspension' },
      );
      const subscription = await agentThreadStreamRuntime.subscribeToThread(
        durableAgent,
        { threadId, resourceId },
        durableAgent.agent.getPubSub(),
      );
      const parts: any[] = [];
      const reading = (async () => {
        for await (const part of subscription.stream) parts.push(part);
      })();
      let resumed: Awaited<ReturnType<typeof durableAgent.resume>> | undefined;

      try {
        await publishStreamEvent(durableAgent, runId, {
          type: AgentStreamEventTypes.CHUNK,
          data: {
            type: 'tool-call-approval',
            runId,
            from: 'AGENT',
            payload: { toolCallId: 'call-1', toolName: 'read_page', args: {} },
          },
        });
        await publishStreamEvent(durableAgent, runId, {
          type: AgentStreamEventTypes.SUSPENDED,
          data: { suspendedPaths: { 'agentic-loop': ['agentic-loop'] } },
        });
        await vi.waitFor(() => expect(parts.some(part => part.type === 'tool-call-approval')).toBe(true));

        const resumePromise = durableAgent.resume(runId, { approved: true }, { closeOnSuspend, threadId, resourceId });
        await eventsPublished;
        resumed = await resumePromise;
        releaseCompletion();
        await new Promise(resolve => setTimeout(resolve, 50));

        expect(publishSpy.mock.calls.filter(([, event]) => event.type === 'run-registered')).toHaveLength(
          closeOnSuspend ? 2 : 1,
        );
        await vi.waitFor(() => expect(parts.filter(part => part.type === 'finish')).toHaveLength(1));
        expect(parts.filter(part => part.type === 'text-delta').map(part => part.payload.text)).toEqual(['Done.']);
        expect(parts.filter(part => part.type === 'finish')).toHaveLength(1);
      } finally {
        releaseCompletion();
        subscription.unsubscribe();
        await reading;
        initial.cleanup();
        resumed?.cleanup();
        globalRunRegistry.delete(runId);
        completionSpy?.mockRestore();
        sendSpy.mockRestore();
      }
    },
  );

  it('threads widened execution options through prepare() into workflow input', async () => {
    // Slice 1: prove the widened option surface actually flows to
    // prepareForDurableExecution. We use prepare() instead of stream() because
    // it returns workflowInput synchronously without needing to mock the
    // workflow trigger, and prepare() shares the preparation path with
    // stream() / generate().
    const durableAgent = createInngestAgent({ agent: makeAgent('parity-prepare'), inngest });

    const result = await durableAgent.prepare([{ role: 'user', content: 'hi' }], {
      maxSteps: 7,
      disableBackgroundTasks: true,
      actor: { id: 'actor-1', type: 'user' } as any,
      tracingOptions: { metadata: { feature: 'parity' } } as any,
    });

    const opts = result.workflowInput.options;
    expect(opts.maxSteps).toBe(7);
    expect(opts.disableBackgroundTasks).toBe(true);
    expect(opts.actor).toEqual({ id: 'actor-1', type: 'user' });
    expect(opts.tracingOptions).toEqual({ metadata: { feature: 'parity' } });
  });

  it('rejects response-only recovery before Inngest dispatch', async () => {
    const runId = 'inngest-response-recovery-rejected';
    const { durableAgent, mastra } = makeIsolatedAgent('parity-response-recovery');
    const sendSpy = stubInngestSend();

    try {
      await expect(
        durableAgent.prepare([{ role: 'user', content: 'hi' }], { recoveryMaxSteps: 1 } as any),
      ).rejects.toThrow('Inngest durable agents do not support response-only recovery; recoveryMaxSteps must be 0');
      await expect(
        durableAgent.stream([{ role: 'user', content: 'hi' }], { runId, recoveryMaxSteps: 1 } as any),
      ).rejects.toThrow('Inngest durable agents do not support response-only recovery; recoveryMaxSteps must be 0');

      expect(sendSpy).not.toHaveBeenCalled();
      expect(globalRunRegistry.has(runId)).toBe(false);
    } finally {
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('rejects default response-only recovery before preparation side effects', async () => {
    const createThread = vi.fn();
    const getMemory = vi.fn().mockResolvedValue({ createThread } as any);
    const agent = new Agent({
      id: 'default-response-recovery',
      name: 'default-response-recovery',
      instructions: 'Test',
      model: createMockModel() as any,
      defaultOptions: { recoveryMaxSteps: 1 },
    });
    vi.spyOn(agent, 'getMemory').mockImplementation(getMemory);
    const durableAgent = createInngestAgent({ agent, inngest });
    const sendSpy = stubInngestSend();

    await expect(
      durableAgent.prepare([{ role: 'user', content: 'hi' }], {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      } as any),
    ).rejects.toThrow('Inngest durable agents do not support response-only recovery; recoveryMaxSteps must be 0');

    await expect(
      durableAgent.stream([{ role: 'user', content: 'hi' }], {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      } as any),
    ).rejects.toThrow('Inngest durable agents do not support response-only recovery; recoveryMaxSteps must be 0');

    expect(getMemory).not.toHaveBeenCalled();
    expect(createThread).not.toHaveBeenCalled();
    expect(sendSpy).not.toHaveBeenCalled();
    sendSpy.mockRestore();
  });

  it('exposes result.abort and flips the registry abortSignal', async () => {
    // Slice 2: stream() must own an AbortController, expose it via
    // result.abort, and surface its signal on the run-registry entry so the
    // durable LLM step (when co-located) can short-circuit.
    const { durableAgent, mastra } = makeIsolatedAgent('parity-abort');
    const sendSpy = stubInngestSend();

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    try {
      expect(typeof result.abort).toBe('function');
      const entry = globalRunRegistry.get(result.runId);
      expect(entry?.abortSignal).toBeInstanceOf(AbortSignal);
      expect(entry?.abortSignal?.aborted).toBe(false);

      await result.abort('user-cancelled');

      expect(entry?.abortSignal?.aborted).toBe(true);
      await entry?.workflowExecution;
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('rejects an awaitable abort when remote dispatch cannot be confirmed', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-abort-dispatch-failure');
    const sendSpy = stubInngestSend();
    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    const entry = globalRunRegistry.get(result.runId);
    const runtimeBindingId = entry?.runtimeBindingId;
    expect(runtimeBindingId).toEqual(expect.any(String));
    const dispatchError = new Error('abort transport unavailable');
    const originalPublish = durableAgent.pubsub.publish.bind(durableAgent.pubsub);
    const publishSpy = vi.spyOn(durableAgent.pubsub, 'publish').mockImplementation(async (topic, event) => {
      if (topic === AGENT_CONTROL_TOPIC(result.runId, runtimeBindingId!)) throw dispatchError;
      return originalPublish(topic, event);
    });

    try {
      await expect(result.abort('user-cancelled')).rejects.toBe(dispatchError);
      expect(entry?.abortSignal?.aborted).toBe(true);
      await entry?.workflowExecution;
    } finally {
      publishSpy.mockRestore();
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('does not let stale stream cleanup delete a newer controller for the same durable binding', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-stale-stream-cleanup');
    const sendSpy = stubInngestSend();
    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    const previousEntry = globalRunRegistry.get(result.runId)!;
    const newerController = new AbortController();
    const newerEntry = {
      ...previousEntry,
      abortController: newerController,
      abortSignal: newerController.signal,
    };
    globalRunRegistry.set(result.runId, newerEntry);

    try {
      result.cleanup();
      expect(globalRunRegistry.get(result.runId)).toBe(newerEntry);
      expect(newerController.signal.aborted).toBe(false);
    } finally {
      globalRunRegistry.delete(result.runId);
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('retains an already-aborted external signal for a worker that subscribes later', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-abort-before-worker');
    const sendSpy = stubInngestSend();
    const external = new AbortController();
    external.abort(new Error('cancel-before-worker'));

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      abortSignal: external.signal,
    });
    const runtimeBindingId = globalRunRegistry.get(result.runId)?.runtimeBindingId;
    expect(runtimeBindingId).toEqual(expect.any(String));
    try {
      await vi.waitFor(async () => {
        const history = await durableAgent.pubsub.getHistory(AGENT_CONTROL_TOPIC(result.runId, runtimeBindingId!));
        expect(history).toEqual([expect.objectContaining({ type: 'abort-request', runId: result.runId })]);
      });
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('preserves a retained abort when workflow dispatch acknowledgement is ambiguous', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-abort-ambiguous-trigger');
    const sendSpy = vi.spyOn(inngest as any, 'send').mockRejectedValue(new Error('dispatch acknowledgement lost'));

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    const runtimeBindingId = globalRunRegistry.get(result.runId)?.runtimeBindingId;
    expect(runtimeBindingId).toEqual(expect.any(String));
    try {
      await result.abort('cancel-possibly-queued-run');

      await vi.waitFor(async () => {
        const history = await durableAgent.pubsub.getHistory(AGENT_CONTROL_TOPIC(result.runId, runtimeBindingId!));
        expect(history).toEqual([expect.objectContaining({ type: 'abort-request', runId: result.runId })]);
      });
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('forwards an external abortSignal onto the internal controller', async () => {
    // External signal must be wired through so either source (caller's
    // signal or result.abort) flips the registry-tracked AbortSignal that
    // workflow steps observe.
    const { durableAgent, mastra } = makeIsolatedAgent('parity-abort-external');
    const sendSpy = stubInngestSend();

    const external = new AbortController();
    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      abortSignal: external.signal,
    });
    try {
      const entry = globalRunRegistry.get(result.runId);
      expect(entry?.abortSignal?.aborted).toBe(false);

      external.abort(new Error('external-cancel'));

      // The forwarded controller is flipped synchronously by the abort
      // event listener installed in stream().
      expect(entry?.abortSignal?.aborted).toBe(true);
      await entry?.workflowExecution;
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('tracks the workflow trigger promise on globalRunRegistry.workflowExecution', async () => {
    // generate()/resumeGenerate() rely on awaiting workflowExecution after a
    // suspend to make sure the snapshot has landed before they return. This
    // covers the registration side of that contract.
    const { durableAgent, mastra } = makeIsolatedAgent('parity-workflow-exec');
    const workflowIds = workflowIdsFor('parity-workflow-exec');
    const sendSpy = stubInngestSend();

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    try {
      // The `ready.then(() => triggerWorkflow(...))` chain attaches the
      // workflowExecution promise on the next microtask after `ready` settles.
      // Poll the registry until the promise lands instead of sleeping a fixed
      // amount of time, so this stays deterministic across machine speeds.
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(result.runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(result.runId);
      }
      expect(entry?.workflowExecution).toBeInstanceOf(Promise);
      // The promise should settle once the admitted Inngest dispatch resolves.
      await expect(entry?.workflowExecution).resolves.toBeUndefined();
      expect(sendSpy).toHaveBeenCalledTimes(1);

      const dispatch = sendSpy.mock.calls[0]?.[0];
      expect(dispatch).toMatchObject({
        id: expect.stringMatching(/^miwd:v1:/),
        name: `workflow.${workflowIds.AGENTIC_LOOP}`,
        data: {
          runId: result.runId,
          executionGeneration: expect.any(String),
          lifecycleResumeAttempt: 0,
          lifecycleStepStates: {},
        },
      });

      const workflowsStore = await mastra.getStorage()!.getStore('workflows');
      await expect(
        workflowsStore.loadWorkflowSnapshot({
          workflowName: workflowIds.AGENTIC_LOOP,
          runId: result.runId,
        }),
      ).resolves.toMatchObject({
        status: 'running',
        executionGeneration: dispatch.data.executionGeneration,
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
      });
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('fails closed instead of directly dispatching when the agent is not registered with workflow storage', async () => {
    const durableAgent = createInngestAgent({ agent: makeAgent('parity-unregistered-dispatch'), inngest });
    (durableAgent.pubsub as any).inner = new EventEmitterPubSub();
    const sendSpy = stubInngestSend();
    let resolveError!: () => void;
    const errorSeen = new Promise<void>(resolve => {
      resolveError = resolve;
    });

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      onError: () => resolveError(),
    });
    try {
      await errorSeen;
      expect(sendSpy).not.toHaveBeenCalled();
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  it.each(['factory-option', 'manual-setter'] as const)(
    'rejects an unserved Mastra instance supplied through %s',
    async registrationPath => {
      const mastra = new Mastra({
        logger: false,
        storage: new DefaultStorage({ id: `parity-unserved-${registrationPath}-storage`, url: ':memory:' }),
      });
      const durableAgent = createInngestAgent({
        agent: makeAgent(`parity-unserved-${registrationPath}`),
        inngest,
        ...(registrationPath === 'factory-option' ? { mastra } : {}),
      });
      if (registrationPath === 'manual-setter') {
        durableAgent.__setMastra(mastra);
      }
      (durableAgent.pubsub as any).inner = new EventEmitterPubSub();
      const sendSpy = stubInngestSend();
      let resolveError!: () => void;
      const errorSeen = new Promise<void>(resolve => {
        resolveError = resolve;
      });

      const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
        onError: () => resolveError(),
      });
      try {
        await errorSeen;
        expect(mastra.listWorkflows()).toEqual({});
        expect(sendSpy).not.toHaveBeenCalled();
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
        await mastra.shutdown();
      }
    },
  );

  it('rejects an overlapping caller-reused run ID without replacing the active binding', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-overlapping-run-id');
    const sendSpy = stubInngestSend();
    const runId = 'overlapping-run-id';
    const first = await durableAgent.stream([{ role: 'user', content: 'first' }], { runId });
    const firstEntry = globalRunRegistry.get(runId);
    await firstEntry?.workflowExecution;

    try {
      await expect(durableAgent.stream([{ role: 'user', content: 'second' }], { runId })).rejects.toThrow(
        /already active/,
      );
      expect(globalRunRegistry.get(runId)).toBe(firstEntry);
      expect(sendSpy).toHaveBeenCalledTimes(1);
    } finally {
      first.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('rejects an Inngest run when only a pinned Core runtime occupies the caller-reused ID', async () => {
    const runId = 'pinned-core-runtime-collision';
    let markProcessorStarted!: () => void;
    let releaseProcessor!: () => void;
    const processorStarted = new Promise<void>(resolve => {
      markProcessorStarted = resolve;
    });
    const processorReleased = new Promise<void>(resolve => {
      releaseProcessor = resolve;
    });
    const corePubsub = new EventEmitterPubSub();
    const coreAgent = new Agent({
      id: 'pinned-core-runtime-owner',
      name: 'Pinned Core Runtime Owner',
      instructions: 'Test',
      model: new MockLanguageModelV2({
        doStream: (async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: new ReadableStream({
            start(controller) {
              controller.enqueue({ type: 'stream-start', warnings: [] });
              controller.enqueue({
                type: 'finish',
                finishReason: 'stop',
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              });
              controller.close();
            },
          }),
        })) as any,
      }) as any,
      inputProcessors: [
        {
          id: 'hold-pinned-runtime',
          processInputStep: async () => {
            markProcessorStarted();
            await processorReleased;
            return {};
          },
        },
      ],
    });
    const coreDurableAgent = createDurableAgent({ agent: coreAgent, pubsub: corePubsub });
    const coreResult = await coreDurableAgent.stream([{ role: 'user', content: 'first' }], { runId });
    const coreConsume = coreResult.output.consumeStream();
    const coreEntry = globalRunRegistry.get(runId)!;
    await processorStarted;

    // Keep the active execution only in Core's pinned registry. Inngest must
    // consult the bound lookup rather than the expiring public map before it
    // claims this caller-supplied identifier.
    globalRunRegistry.delete(runId);
    const { durableAgent, mastra } = makeIsolatedAgent('parity-pinned-core-collision');
    const sendSpy = stubInngestSend();

    try {
      await expect(durableAgent.stream([{ role: 'user', content: 'second' }], { runId })).rejects.toThrow(
        /already active/,
      );
      expect(globalRunRegistry.get(runId)).toBeUndefined();
      expect(sendSpy).not.toHaveBeenCalled();
    } finally {
      releaseProcessor();
      await coreEntry.workflowExecution;
      await coreConsume;
      coreResult.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
      await corePubsub.close();
      globalRunRegistry.delete(runId);
    }
  });

  it('does not leak initial registry or abort-listener state when pubsub setup fails', async () => {
    const runId = 'initial-setup-rollback-run';
    const innerPubsub = new EventEmitterPubSub();
    const invalidPubsub = new CachingPubSub(innerPubsub, new InMemoryServerCache());
    const durableAgent = createInngestAgent({
      agent: makeAgent('parity-initial-setup-rollback'),
      inngest,
      pubsub: invalidPubsub,
    });
    const external = new AbortController();

    try {
      await expect(
        durableAgent.stream([{ role: 'user', content: 'hi' }], { runId, abortSignal: external.signal }),
      ).rejects.toThrow(/indexedReplay/);
      expect(globalRunRegistry.has(runId)).toBe(false);
      external.abort('after-failed-setup');
      expect(globalRunRegistry.has(runId)).toBe(false);
    } finally {
      globalRunRegistry.delete(runId);
      await innerPubsub.close();
    }
  });

  it('releases initial registry and external-listener state when stream subscription rejects', async () => {
    class RejectingSubscribePubSub extends PubSub {
      async publish(): Promise<void> {}
      async subscribe(): Promise<void> {
        throw new Error('subscription setup failed');
      }
      async unsubscribe(): Promise<void> {}
      async flush(): Promise<void> {}
    }

    const runId = 'initial-subscription-rollback-run';
    const customPubsub = new CachingPubSub(new RejectingSubscribePubSub(), new InMemoryServerCache(), {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
    });
    const durableAgent = createInngestAgent({
      agent: makeAgent('parity-initial-subscription-rollback'),
      inngest,
      pubsub: customPubsub,
    });
    const external = new AbortController();
    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      runId,
      abortSignal: external.signal,
    });
    const entry = globalRunRegistry.get(runId);

    try {
      await entry?.workflowExecution;
      expect(globalRunRegistry.has(runId)).toBe(false);
      external.abort('after-rejected-subscription');
      expect(entry?.abortSignal?.aborted).toBe(false);
    } finally {
      result.cleanup();
      globalRunRegistry.delete(runId);
    }
  });

  it('does not dispatch a second sequential start for the same admitted run', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-single-start-admission');
    const sendSpy = stubInngestSend();
    const runId = 'single-start-admission-run';
    const first = await durableAgent.stream([{ role: 'user', content: 'first' }], { runId });

    try {
      const firstExecution = globalRunRegistry.get(runId)?.workflowExecution;
      await expect(firstExecution).resolves.toBeUndefined();
      expect(sendSpy).toHaveBeenCalledTimes(1);
      first.cleanup();

      let resolveError!: () => void;
      const errorSeen = new Promise<void>(resolve => {
        resolveError = resolve;
      });
      const second = await durableAgent.stream([{ role: 'user', content: 'second' }], {
        runId,
        onError: () => resolveError(),
      });
      try {
        await errorSeen;
        expect(sendSpy).toHaveBeenCalledTimes(1);
      } finally {
        second.cleanup();
      }
    } finally {
      first.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('forwards requestContext entries into the workflow trigger event', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-request-context-trigger', {
      durableRequestContextKeys: ['userId', 'organizationId'],
    });
    const sendSpy = stubInngestSend();
    const requestContext = new RequestContext();
    requestContext.set('userId', 'user-1');
    requestContext.set('organizationId', 'org-1');

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      requestContext,
    });
    try {
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(result.runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(result.runId);
      }
      await expect(entry?.workflowExecution).resolves.toBeUndefined();

      expect(sendSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          data: expect.objectContaining({
            requestContext: expect.objectContaining({
              userId: 'user-1',
              organizationId: 'org-1',
            }),
          }),
        }),
      );
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('rejects overlapping resume admission without replacing the active segment controller', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-overlapping-resume');
    const workflowIds = workflowIdsFor('parity-overlapping-resume');
    const runId = 'overlapping-resume-run';
    const runtimeBindingId = 'overlapping-resume-binding';
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: workflowIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        executionGeneration: 'overlapping-resume-generation',
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        value: {},
        context: { input: { __workflowKind: 'durable-agent', runId, runtimeBindingId } },
        suspendedPaths: { 'agentic-loop': [0] },
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        timestamp: Date.now(),
      },
    });
    let resolveSend!: (result: { ids: string[] }) => void;
    const sendPending = new Promise<{ ids: string[] }>(resolve => {
      resolveSend = resolve;
    });
    const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(() => sendPending);
    const firstPending = durableAgent.resume(runId, { answer: 'first' });

    try {
      await vi.waitFor(() => expect(sendSpy).toHaveBeenCalledTimes(1));
      const firstEntry = globalRunRegistry.get(runId);
      const firstController = firstEntry?.abortController;
      await expect(durableAgent.resume(runId, { answer: 'second' })).rejects.toThrow(/resume is already pending/);
      expect(globalRunRegistry.get(runId)).toBe(firstEntry);
      expect(globalRunRegistry.get(runId)?.abortController).toBe(firstController);
    } finally {
      resolveSend({ ids: ['resume-event'] });
      const first = await firstPending;
      first.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('rolls back resume setup state when pubsub initialization fails', async () => {
    const id = 'parity-resume-setup-rollback';
    const innerPubsub = new EventEmitterPubSub();
    const invalidPubsub = new CachingPubSub(innerPubsub, new InMemoryServerCache());
    const durableAgent = createInngestAgent({ agent: makeAgent(id), inngest, pubsub: invalidPubsub });
    const mastra = new Mastra({
      logger: false,
      storage: new DefaultStorage({ id: `${id}-storage`, url: ':memory:' }),
      agents: { [id]: durableAgent },
    });
    const workflowIds = workflowIdsFor(id);
    const runId = 'resume-setup-rollback-run';
    const runtimeBindingId = 'resume-setup-rollback-binding';
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: workflowIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        executionGeneration: 'resume-setup-rollback-generation',
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        value: {},
        context: { input: { __workflowKind: 'durable-agent', runId, runtimeBindingId } },
        suspendedPaths: { 'agentic-loop': [0] },
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        timestamp: Date.now(),
      },
    });
    const previousController = new AbortController();
    const previousEntry = {
      runtimeBindingId,
      tools: {},
      model: {} as any,
      abortController: previousController,
      abortSignal: previousController.signal,
    };
    globalRunRegistry.set(runId, previousEntry);
    const external = new AbortController();

    try {
      await expect(durableAgent.resume(runId, undefined, { abortSignal: external.signal })).rejects.toThrow(
        /indexedReplay/,
      );
      expect(globalRunRegistry.get(runId)).toBe(previousEntry);
      expect(globalRunRegistry.get(runId)?.abortController).toBe(previousController);
      external.abort('after-failed-setup');
      expect(previousController.signal.aborted).toBe(false);
    } finally {
      globalRunRegistry.delete(runId);
      await innerPubsub.close();
      await mastra.shutdown();
    }
  });

  it('restores reused registry state when resume subscription rejects before dispatch', async () => {
    let releaseErrorPublish!: () => void;
    const errorPublishPending = new Promise<void>(resolve => {
      releaseErrorPublish = resolve;
    });
    let rejectSubscription!: (error: Error) => void;
    const subscriptionPending = new Promise<void>((_resolve, reject) => {
      rejectSubscription = reject;
    });
    class RejectingSubscribePubSub extends PubSub {
      async publish(): Promise<void> {
        await errorPublishPending;
      }
      async subscribe(): Promise<void> {
        await subscriptionPending;
      }
      async unsubscribe(): Promise<void> {}
      async flush(): Promise<void> {}
    }

    const id = 'parity-resume-subscription-rollback';
    const customPubsub = new CachingPubSub(new RejectingSubscribePubSub(), new InMemoryServerCache(), {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
    });
    const durableAgent = createInngestAgent({ agent: makeAgent(id), inngest, pubsub: customPubsub });
    const mastra = new Mastra({
      logger: false,
      storage: new DefaultStorage({ id: `${id}-storage`, url: ':memory:' }),
      agents: { [id]: durableAgent },
    });
    const workflowIds = workflowIdsFor(id);
    const runId = 'resume-subscription-rollback-run';
    const runtimeBindingId = 'resume-subscription-rollback-binding';
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: workflowIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        executionGeneration: 'resume-subscription-rollback-generation',
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        value: {},
        context: { input: { __workflowKind: 'durable-agent', runId, runtimeBindingId } },
        suspendedPaths: { 'agentic-loop': [0] },
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        timestamp: Date.now(),
      },
    });
    const previousController = new AbortController();
    const previousWorkflowExecution = Promise.resolve();
    const previousEntry = {
      runtimeBindingId,
      tools: {},
      model: {} as any,
      abortController: previousController,
      abortSignal: previousController.signal,
      workflowExecution: previousWorkflowExecution,
    };
    globalRunRegistry.set(runId, previousEntry);
    const external = new AbortController();
    const result = durableAgent.resume(runId, undefined, { abortSignal: external.signal });
    const rejected = expect(result).rejects.toThrow('resume subscription setup failed');

    try {
      await vi.waitFor(() => expect(previousEntry.abortController).not.toBe(previousController));
      rejectSubscription(new Error('resume subscription setup failed'));
      await rejected;
      expect(globalRunRegistry.get(runId)).toBe(previousEntry);
      expect(previousEntry.abortController).toBe(previousController);
      expect(previousEntry.abortSignal).toBe(previousController.signal);
      expect(previousEntry.workflowExecution).toBe(previousWorkflowExecution);
      external.abort('after-rejected-resume-subscription');
      expect(previousController.signal.aborted).toBe(false);

      // Error publication is still pending, but the reservation was released
      // before awaiting it, so a retry can acquire admission immediately.
      await expect(durableAgent.resume(runId, undefined)).rejects.toThrow('resume subscription setup failed');
      releaseErrorPublish();
    } finally {
      releaseErrorPublish();
      rejectSubscription(new Error('resume subscription setup failed'));
      await rejected;
      globalRunRegistry.delete(runId);
      await mastra.shutdown();
    }
  });

  it('strips unallowlisted legacy snapshot context from the workflow resume event', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-request-context-resume');
    const workflowIds = workflowIdsFor('parity-request-context-resume');
    const sendSpy = stubInngestSend();
    const runId = 'request-context-resume-run';
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: workflowIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        executionGeneration: 'request-context-resume-generation',
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        value: { retainedState: true },
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId,
            runtimeBindingId: 'request-context-resume-binding',
          },
        },
        suspendedPaths: { 'agentic-loop': [0] },
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        requestContext: {
          userId: 'user-1',
          organizationId: 'org-1',
        },
        // Upstream #21566: the suspend snapshot carries the durable tracing anchor
        // so the resumed run continues the trace instead of minting a new one.
        tracingContext: {
          traceId: 'trace-1',
          spanId: 'span-1',
        },
        timestamp: Date.now(),
      },
    });

    const requestContext = new RequestContext();
    requestContext.set('organizationId', 'org-2');
    requestContext.set('requestId', 'request-1');

    const result = await durableAgent.resume(runId, { answer: 'approved' }, { requestContext });
    try {
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(runId);
      }
      await expect(entry?.workflowExecution).resolves.toBeUndefined();

      expect(sendSpy).toHaveBeenCalledTimes(1);
      expect(sendSpy.mock.calls[0]?.[0]).toMatchObject({
        id: expect.stringMatching(/^miwd:v1:/),
        name: `workflow.${workflowIds.AGENTIC_LOOP}`,
        data: {
          runId,
          executionGeneration: 'request-context-resume-generation',
          lifecycleResumeAttempt: 1,
          lifecycleStepStates: {},
          requestContext: {},
          // Upstream #21566: rebuilt from the snapshot's tracing anchor. This is a
          // hashed input of the resume operation identity on both the dispatch and
          // the worker side, so it must travel on the event itself.
          tracingOptions: {
            traceId: 'trace-1',
            parentSpanId: 'span-1',
          },
          resume: expect.objectContaining({
            steps: ['agentic-loop'],
            resumePayload: { answer: 'approved' },
          }),
        },
      });
      await expect(
        workflowsStore.loadWorkflowSnapshot({ workflowName: workflowIds.AGENTIC_LOOP, runId }),
      ).resolves.toMatchObject({
        status: 'running',
        executionGeneration: 'request-context-resume-generation',
        lifecycleResumeAttempt: 1,
        lifecycleStepStates: {},
      });

      // Upstream #21549: a slim resume event never copies persisted state.
      const sentEvent = sendSpy.mock.calls[0]?.[0];
      // `toMatchObject` treats `requestContext: {}` as a vacuous subset match, so
      // assert the PF-2056 allowlist actually stripped BOTH the persisted keys
      // (userId/organizationId) and the fresh ones (organizationId/requestId).
      expect(sentEvent?.data.requestContext).toEqual({
        mastra__durableSegments: { [runId]: null },
        [DURABLE_CONTEXT_SEGMENT_KEY]: expect.any(String),
      });
      expect(sentEvent?.data).not.toHaveProperty('initialState');
      expect(sentEvent?.data).not.toHaveProperty('stepResults');
      expect(sentEvent?.data.resume).not.toHaveProperty('stepResults');
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('merges fresh bounded resume context, persists a sticky policy marker, and never serializes the closure', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-request-context-resume-policy', {
      durableRequestContextKeys: ['organizationId'],
    });
    const workflowIds = workflowIdsFor('parity-request-context-resume-policy');
    const sendSpy = stubInngestSend();
    const runId = 'request-context-resume-policy-run';
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: workflowIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        executionGeneration: 'request-context-resume-policy-generation',
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        value: { retainedState: true },
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId,
            runtimeBindingId: 'request-context-resume-policy-binding',
          },
        },
        suspendedPaths: { 'agentic-loop': [0] },
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        requestContext: { userId: 'persisted-user' },
        timestamp: Date.now(),
      },
    });
    const requestContext = new RequestContext();
    requestContext.set('organizationId', 'fresh-org');
    requestContext.set(TOOL_PERMISSION_POLICY_KEY, () => 'deny');

    const result = await durableAgent.resume(
      runId,
      { answer: 'approved' },
      { requestContext, requireToolPermissionPolicy: true },
    );
    try {
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(runId);
      }
      await expect(entry?.workflowExecution).resolves.toBeUndefined();

      const transported = sendSpy.mock.calls[0]?.[0]?.data?.requestContext;
      expect(transported).toEqual({
        mastra__durableSegments: { [runId]: null },
        [DURABLE_CONTEXT_SEGMENT_KEY]: expect.any(String),
        organizationId: 'fresh-org',
        [TOOL_PERMISSION_POLICY_REQUIRED_KEY]: true,
      });
      expect(transported).not.toHaveProperty(TOOL_PERMISSION_POLICY_KEY);
      expect(() => structuredClone(transported)).not.toThrow();

      await expect(
        workflowsStore.loadWorkflowSnapshot({ workflowName: workflowIds.AGENTIC_LOOP, runId }),
      ).resolves.toMatchObject({
        requestContext: {
          organizationId: 'fresh-org',
          [TOOL_PERMISSION_POLICY_REQUIRED_KEY]: true,
        },
      });
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('transports the revalidation-hook requirement marker on resume while stripping the closure', async () => {
    // The hook closure never crosses the event boundary; its REQUIRED marker
    // must, or a worker that cannot reconstruct the hook would execute
    // unrevalidated instead of failing closed.
    const { durableAgent, mastra } = makeIsolatedAgent('parity-request-context-resume-hook', {
      durableRequestContextKeys: ['organizationId'],
    });
    const workflowIds = workflowIdsFor('parity-request-context-resume-hook');
    const sendSpy = stubInngestSend();
    const runId = 'request-context-resume-hook-run';
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: workflowIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        executionGeneration: 'request-context-resume-hook-generation',
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        value: { retainedState: true },
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId,
            runtimeBindingId: 'request-context-resume-hook-binding',
          },
        },
        suspendedPaths: { 'agentic-loop': [0] },
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        requestContext: { [ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY]: true },
        timestamp: Date.now(),
      },
    });
    const requestContext = new RequestContext();
    requestContext.set('organizationId', 'fresh-org');
    requestContext.set(ON_BEFORE_TOOL_EXECUTION_KEY, async () => 'allow' as const);

    const result = await durableAgent.resume(runId, { answer: 'approved' }, { requestContext });
    try {
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(runId);
      }
      await expect(entry?.workflowExecution).resolves.toBeUndefined();

      const transported = sendSpy.mock.calls[0]?.[0]?.data?.requestContext;
      expect(transported).toEqual({
        mastra__durableSegments: { [runId]: null },
        [DURABLE_CONTEXT_SEGMENT_KEY]: expect.any(String),
        organizationId: 'fresh-org',
        [ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY]: true,
      });
      expect(transported).not.toHaveProperty(ON_BEFORE_TOOL_EXECUTION_KEY);
      expect(() => structuredClone(transported)).not.toThrow();

      await expect(
        workflowsStore.loadWorkflowSnapshot({ workflowName: workflowIds.AGENTIC_LOOP, runId }),
      ).resolves.toMatchObject({
        requestContext: {
          organizationId: 'fresh-org',
          [ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY]: true,
        },
      });
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('rehydrates only allowlisted snapshot references and strips legacy credentials on resume', async () => {
    const { durableAgent, mastra } = makeIsolatedAgent('parity-request-context-resume-filtered', {
      durableRequestContextKeys: ['sessionId'],
    });
    const workflowIds = workflowIdsFor('parity-request-context-resume-filtered');
    const sendSpy = stubInngestSend();
    const runId = 'request-context-resume-filtered-run';
    const workflowsStore = await mastra.getStorage()!.getStore('workflows');
    const [workflow] = durableAgent.getDurableWorkflows() as any[];
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: workflowIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        executionGeneration: 'request-context-resume-filtered-generation',
        lifecycleResumeAttempt: 0,
        lifecycleStepStates: {},
        status: 'suspended',
        value: {},
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId,
            runtimeBindingId: 'request-context-resume-filtered-binding',
          },
        },
        suspendedPaths: { 'agentic-loop': [0] },
        activePaths: [],
        activeStepsPath: {},
        waitingPaths: {},
        resumeLabels: {},
        serializedStepGraph: workflow.serializedStepGraph,
        requestContext: {
          sessionId: 'session-safe-reference',
          accessToken: 'legacy-secret',
          credentials: { refreshToken: 'legacy-refresh-secret' },
          [TOOL_PERMISSION_POLICY_REQUIRED_KEY]: true,
        },
        timestamp: Date.now(),
      },
    });

    const result = await durableAgent.resume(runId, undefined);
    try {
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(runId);
      }
      await expect(entry?.workflowExecution).resolves.toBeUndefined();

      expect(sendSpy.mock.calls[0]?.[0]?.data?.requestContext).toEqual({
        mastra__durableSegments: { [runId]: null },
        [DURABLE_CONTEXT_SEGMENT_KEY]: expect.any(String),
        sessionId: 'session-safe-reference',
        [TOOL_PERMISSION_POLICY_REQUIRED_KEY]: true,
      });
      expect(JSON.stringify(sendSpy.mock.calls[0]?.[0])).not.toContain('legacy-secret');
      expect(JSON.stringify(sendSpy.mock.calls[0]?.[0])).not.toContain('legacy-refresh-secret');
      const persistedSnapshot = await workflowsStore.loadWorkflowSnapshot({
        workflowName: workflowIds.AGENTIC_LOOP,
        runId,
      });
      expect(persistedSnapshot).toMatchObject({
        requestContext: {
          sessionId: 'session-safe-reference',
          [TOOL_PERMISSION_POLICY_REQUIRED_KEY]: true,
        },
      });
      expect(JSON.stringify(persistedSnapshot)).not.toContain('legacy-secret');
      expect(JSON.stringify(persistedSnapshot)).not.toContain('legacy-refresh-secret');
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('makes a configured worker permission resolver a serialized fail-closed run requirement', async () => {
    const durableAgent = createInngestAgent({
      agent: makeAgent('parity-worker-policy-marker'),
      inngest,
      resolveToolPermission: () => 'allow',
    });

    const prepared = await durableAgent.prepare([{ role: 'user', content: 'hi' }]);

    expect(prepared.workflowInput.options.permissionPolicyRequired).toBe(true);
  });

  it('resume() fails when its cached history boundary cannot be read', async () => {
    const runId = 'resume-stream-boundary-failure-run';
    // Fork resume fences need a registered workflow and a persisted suspended
    // snapshot carrying its runtime binding.
    const { durableAgent } = await makeAgentWithSnapshot('resume-stream-boundary-failure', runId, {
      value: {},
      context: {},
      status: 'suspended',
      suspendedPaths: { 'agentic-loop': [0] },
      resumeLabels: {},
    });
    const historyError = new Error('history unavailable');
    const originalGetHistory = durableAgent.pubsub.getHistory.bind(durableAgent.pubsub);
    const historySpy = vi
      .spyOn(durableAgent.pubsub, 'getHistory')
      .mockRejectedValueOnce(historyError)
      .mockImplementation(originalGetHistory);
    const sendSpy = stubInngestSend();
    let result: Awaited<ReturnType<typeof durableAgent.resume>> | undefined;

    try {
      try {
        result = await durableAgent.resume(runId, { approved: true });
        expect.fail('resume should fail when its stream boundary cannot be read');
      } catch (error) {
        expect(error).toBe(historyError);
      }

      expect(sendSpy).not.toHaveBeenCalled();
      expect(globalRunRegistry.has(runId)).toBe(false);
    } finally {
      result?.cleanup();
      globalRunRegistry.delete(runId);
      historySpy.mockRestore();
      sendSpy.mockRestore();
    }
  });

  it('does not dispatch when suspended tool history is missing, and can resume after it appears', async () => {
    const harness = makeIsolatedAgent('resume-tool-history-retry');
    const { durableAgent } = harness;
    const workflowIds = workflowIdsFor(durableAgent.id);
    const runId = 'resume-tool-history-retry-run';
    const outerSnapshot = {
      status: 'suspended',
      suspendedPaths: { [workflowIds.AGENTIC_EXECUTION]: ['durable-tool-call'] },
      resumeLabels: { 'purchase-1': { stepId: workflowIds.AGENTIC_EXECUTION } },
      context: {
        [workflowIds.AGENTIC_EXECUTION]: {
          suspendPayload: { __workflow_meta: { runId: 'nested-tool-history-run' } },
        },
      },
    };
    let nestedSnapshot: any = null;
    await setSuspendedSnapshot(harness, runId, outerSnapshot);
    const store = (await harness.mastra.getStorage()!.getStore('workflows'))!;
    const load = store.loadWorkflowSnapshot.bind(store);
    vi.spyOn(store, 'loadWorkflowSnapshot').mockImplementation(async args => {
      if (args.workflowName !== workflowIds.AGENTIC_EXECUTION) return load(args);
      expect(args.runId).toBe('nested-tool-history-run');
      return nestedSnapshot;
    });
    const sendSpy = stubInngestSend();
    try {
      vi.useFakeTimers();
      const pending = durableAgent.resume(runId, { approved: true }, { toolCallId: 'purchase-1' });
      const failure = expect(pending).rejects.toThrow(
        'Cannot resume run resume-tool-history-retry-run: the nested iteration snapshot does not contain suspended tool calls purchase-1.',
      );
      await vi.advanceTimersByTimeAsync(10_100);
      await failure;
      expect(sendSpy).not.toHaveBeenCalled();
      expect(globalRunRegistry.has(runId)).toBe(false);

      const pendingUntilIdle = durableAgent.resume(
        runId,
        { approved: true },
        { toolCallId: 'purchase-1', untilIdle: true },
      );
      const untilIdleFailure = expect(pendingUntilIdle).rejects.toThrow(
        'the nested iteration snapshot does not contain suspended tool calls purchase-1.',
      );
      await vi.advanceTimersByTimeAsync(10_100);
      await untilIdleFailure;
      expect(sendSpy).not.toHaveBeenCalled();
      expect(globalRunRegistry.has(runId)).toBe(false);
      vi.useRealTimers();

      nestedSnapshot = {
        status: 'suspended',
        resumeLabels: { 'purchase-1': { stepId: 'durable-tool-call' } },
        context: {
          input: { accumulatedSteps: [{ toolCalls: [{ toolCallId: 'lookup-1', toolName: 'lookup', args: {} }] }] },
        },
      };
      await expect(durableAgent.resume(runId, { approved: true }, { toolCallId: 'purchase-1' })).rejects.toThrow(
        'Cannot resume run resume-tool-history-retry-run: the nested iteration snapshot does not contain completed LLM tool calls.',
      );
      expect(sendSpy).not.toHaveBeenCalled();
      expect(globalRunRegistry.has(runId)).toBe(false);

      nestedSnapshot.context['durable-llm-execution'] = {
        status: 'success',
        output: { toolCalls: [{ toolCallId: 'purchase-1', toolName: 'purchase', args: {} }] },
      };
      const resumed = await durableAgent.resume(runId, { approved: true }, { toolCallId: 'purchase-1' });
      try {
        expect(sendSpy).toHaveBeenCalledTimes(1);
        await publishStreamEvent(durableAgent, runId, {
          type: AgentStreamEventTypes.FINISH,
          data: { output: { text: 'Purchased item A.', steps: [] }, stepResult: { reason: 'stop' } },
        });
        expect((await resumed.output.toolCalls).map(call => call.payload.toolCallId)).toEqual([
          'lookup-1',
          'purchase-1',
        ]);
      } finally {
        resumed.cleanup();
      }
    } finally {
      vi.useRealTimers();
      globalRunRegistry.delete(runId);
      sendSpy.mockRestore();
    }
  });

  it('resume() starts after cached history', async () => {
    const runId = 'resume-stream-boundary-run';
    // Fork resume fences need a registered workflow and a persisted suspended
    // snapshot carrying its runtime binding.
    const { durableAgent } = await makeAgentWithSnapshot('resume-stream-boundary', runId, {
      value: {},
      context: {},
      status: 'suspended',
      suspendedPaths: { 'agentic-loop': [0] },
      resumeLabels: {},
    });
    const originalToolCall = {
      type: 'tool-call',
      payload: { toolCallId: 'original-call', toolName: 'save_note', args: { note: 'old' } },
    };
    const originalSuspension = {
      type: 'tool-call-suspended',
      payload: { toolCallId: 'original-call', toolName: 'save_note' },
    };
    await publishStreamEvent(durableAgent, runId, { type: AgentStreamEventTypes.CHUNK, data: originalToolCall });
    await publishStreamEvent(durableAgent, runId, { type: AgentStreamEventTypes.CHUNK, data: originalSuspension });
    await publishStreamEvent(durableAgent, runId, {
      type: AgentStreamEventTypes.SUSPENDED,
      data: { suspendedPaths: { 'agentic-loop': ['agentic-loop'] } },
    });

    const resumedChunks = [
      {
        type: 'tool-result',
        payload: { toolCallId: 'original-call', toolName: 'save_note', result: { saved: true } },
      },
      { type: 'text-start', payload: { id: 'resumed-text' } },
      { type: 'text-delta', payload: { id: 'resumed-text', text: 'Done.' } },
      { type: 'text-end', payload: { id: 'resumed-text' } },
    ];
    const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(async () => {
      for (const chunk of resumedChunks) {
        await publishStreamEvent(durableAgent, runId, { type: AgentStreamEventTypes.CHUNK, data: chunk });
      }
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.FINISH,
        data: {
          output: { text: 'Done.', steps: [{ toolResults: [resumedChunks[0].payload], toolCalls: [] }] },
          stepResult: { reason: 'stop' },
        },
      });
      // The fork's resume dispatch requires the Inngest send acknowledgement.
      return { ids: ['test-event'] };
    });

    const result = await durableAgent.resume(runId, { approved: true });
    try {
      const received = [];
      for await (const chunk of result.fullStream) received.push(chunk);

      expect(received.map(withoutLogIndex)).toEqual([...resumedChunks, expect.objectContaining({ type: 'finish' })]);
      const receivedWithoutIndex = received.map(withoutLogIndex);
      expect(receivedWithoutIndex).not.toContainEqual(originalToolCall);
      expect(receivedWithoutIndex).not.toContainEqual(originalSuspension);
    } finally {
      result.cleanup();
      globalRunRegistry.delete(runId);
      sendSpy.mockRestore();
    }
  });

  it('resumeGenerate() returns the resumed result instead of the cached suspension', async () => {
    const runId = 'resume-generate-boundary-run';
    // Fork resume fences need a registered workflow and a persisted suspended
    // snapshot carrying its runtime binding.
    const { durableAgent } = await makeAgentWithSnapshot('resume-generate-boundary', runId, {
      value: {},
      context: {},
      status: 'suspended',
      suspendedPaths: { 'agentic-loop': [0] },
      resumeLabels: {},
    });
    const originalToolCall = {
      type: 'tool-call',
      payload: { toolCallId: 'original-call', toolName: 'save_note', args: { note: 'old' } },
    };
    await publishStreamEvent(durableAgent, runId, { type: AgentStreamEventTypes.CHUNK, data: originalToolCall });
    await publishStreamEvent(durableAgent, runId, {
      type: AgentStreamEventTypes.CHUNK,
      data: {
        type: 'tool-call-suspended',
        payload: { toolCallId: 'original-call', toolName: 'save_note' },
      },
    });
    await publishStreamEvent(durableAgent, runId, {
      type: AgentStreamEventTypes.SUSPENDED,
      data: { suspendedPaths: { 'agentic-loop': ['agentic-loop'] } },
    });

    const resumedToolResult = {
      toolCallId: 'original-call',
      toolName: 'save_note',
      result: { saved: true },
    };
    const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(async () => {
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.CHUNK,
        data: { type: 'tool-result', payload: resumedToolResult },
      });
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.CHUNK,
        data: { type: 'text-start', payload: { id: 'resumed-text' } },
      });
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.CHUNK,
        data: { type: 'text-delta', payload: { id: 'resumed-text', text: 'Done.' } },
      });
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.CHUNK,
        data: { type: 'text-end', payload: { id: 'resumed-text' } },
      });
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.CHUNK,
        data: {
          type: 'step-finish',
          payload: {
            output: {
              steps: [],
              usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
            },
            stepResult: { reason: 'stop', warnings: [] },
            metadata: {},
          },
        },
      });
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.FINISH,
        data: {
          output: {
            text: 'Done.',
            steps: [{ toolResults: [resumedToolResult], toolCalls: [] }],
            usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          },
          stepResult: { reason: 'stop' },
        },
      });
      // The fork's resume dispatch requires the Inngest send acknowledgement.
      return { ids: ['test-event'] };
    });

    try {
      // Agent signature: resumeGenerate(resumeData, { runId }).
      const result = await durableAgent.resumeGenerate({ approved: true }, { runId });

      expect(result.finishReason).toBe('stop');
      expect(result.text).toBe('Done.');
      expect(result.toolResults.map(withoutLogIndex)).toEqual([{ type: 'tool-result', payload: resumedToolResult }]);
      expect(result.toolCalls).toEqual([]);
    } finally {
      globalRunRegistry.delete(runId);
      sendSpy.mockRestore();
    }
  });

  describe('pre-approval text restore (#27504)', () => {
    // These tests only control storage write ordering, which a model fixture can't
    // reach, so no model is involved: the resumed stream is driven over pubsub.
    const outerSnapshot = {
      value: {},
      context: {},
      status: 'suspended',
      suspendedPaths: { 'agentic-loop': ['agentic-loop'] },
      resumeLabels: { 'approval-call': { stepId: 'agentic-loop' } },
    };
    // The previous iteration's snapshot: written before the approval tool call suspended.
    const staleIteration = {
      context: { 'durable-llm-execution': { status: 'running' } },
      resumeLabels: {},
    };
    const suspendedIteration = {
      context: {
        input: { accumulatedSteps: [] },
        'durable-llm-execution': { status: 'success', output: { text: 'Checking. ' } },
      },
      resumeLabels: { 'approval-call': { stepId: 'tool-call' } },
    };

    it('restores pre-approval text from the suspended iteration snapshot, not an earlier one', async () => {
      const runId = 'resume-lagging-iteration-run';
      const { durableAgent, mastra } = await makeAgentWithSnapshot('resume-lagging-iteration', runId, outerSnapshot);
      const store = (await mastra.getStorage()!.getStore('workflows'))!;
      const loadSnapshot = store.loadWorkflowSnapshot.bind(store);
      let reads = 0;
      const load = vi.spyOn(store, 'loadWorkflowSnapshot').mockImplementation(async args => {
        if (args.workflowName !== workflowIdsFor(durableAgent.id).AGENTIC_EXECUTION) return loadSnapshot(args);
        return (reads++ < 3 ? staleIteration : suspendedIteration) as any;
      });
      const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(async () => {
        for (const data of [
          { type: 'text-start', payload: { id: 'resumed-text' } },
          { type: 'text-delta', payload: { id: 'resumed-text', text: 'Done.' } },
          { type: 'text-end', payload: { id: 'resumed-text' } },
          {
            type: 'step-finish',
            payload: {
              output: { steps: [], usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 } },
              stepResult: { reason: 'stop', warnings: [] },
              metadata: {},
            },
          },
        ]) {
          await publishStreamEvent(durableAgent, runId, { type: AgentStreamEventTypes.CHUNK, data });
        }
        await publishStreamEvent(durableAgent, runId, {
          type: AgentStreamEventTypes.FINISH,
          data: {
            output: { text: 'Done.', steps: [], usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 } },
            stepResult: { reason: 'stop' },
          },
        });
        return { ids: ['test-event'] };
      });

      try {
        const result = await durableAgent.resumeGenerate({ approved: true }, {
          runId,
          toolCallId: 'approval-call',
        } as any);
        expect(result.text).toBe('Checking. Done.');
        const iterationReads = load.mock.calls.filter(
          ([args]) => args.workflowName === workflowIdsFor(durableAgent.id).AGENTIC_EXECUTION,
        );
        expect(iterationReads).toHaveLength(4);
      } finally {
        globalRunRegistry.delete(runId);
        sendSpy.mockRestore();
      }
    });
  });

  it('forwards the per-call actor signal into the workflow trigger event', async () => {
    // `actor` reaches FGA checks and tool execution by riding on the event
    // payload the execution engine reads. The durable-agent wrapper used to
    // accept the option and drop it, unlike InngestRun's start path.
    const { durableAgent, mastra } = makeIsolatedAgent('parity-actor-trigger');
    const sendSpy = stubInngestSend();
    const actor = { actorKind: 'system', sourceWorkflow: 'nightly-workflow' };

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], { actor: actor as any });
    try {
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(result.runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(result.runId);
      }
      await expect(entry?.workflowExecution).resolves.toBeUndefined();

      expect(sendSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          data: expect.objectContaining({ actor }),
        }),
      );
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  it('forwards a re-supplied actor on resume and never reads one from the snapshot', async () => {
    // Matches InngestRun._resumeAndSendEvent: `actor` is a per-call trust
    // signal, so it comes from the caller every time and a value sitting in
    // the persisted snapshot must not leak into the event.
    const sendSpy = stubInngestSend();
    const runId = 'actor-resume-run';
    const { durableAgent, mastra } = await makeAgentWithSnapshot('parity-actor-resume', runId, {
      value: {},
      context: {},
      suspendedPaths: { 'agentic-loop': [0] }, // A stale actor persisted in storage must be ignored.
      actor: { actorKind: 'system', sourceWorkflow: 'stale-workflow' },
    });

    const actor = { actorKind: 'system', sourceWorkflow: 'fresh-workflow' };
    const result = await durableAgent.resume(runId, { answer: 'approved' }, { actor: actor as any });
    try {
      const deadline = Date.now() + 1_000;
      let entry = globalRunRegistry.get(runId);
      while (!entry?.workflowExecution && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
        entry = globalRunRegistry.get(runId);
      }
      await expect(entry?.workflowExecution).resolves.toBeUndefined();

      const sentEvent = sendSpy.mock.calls[0]?.[0] as any;
      expect(sentEvent?.data.actor).toEqual(actor);
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await mastra.shutdown();
    }
  });

  // The agentic loop suspends each tool call under `resumeLabels[toolCallId]`.
  // These cover resume() honouring that label instead of guessing a target from
  // the run's suspended paths, which is ambiguous once two tools are parked.
  describe('resume targeting by toolCallId', () => {
    // A tool call suspends inside the nested tool-execution workflow, so the outer
    // agentic-loop step records the leaf under `__workflow_meta.path`.
    const nestedSuspension = {
      status: 'suspended',
      suspendPayload: { __workflow_meta: { runId: 'nested-run', path: ['ask-human'] } },
    };

    const twoSuspendedSteps = {
      value: {},
      context: {
        'agentic-loop': nestedSuspension,
        'other-step': { status: 'suspended', suspendPayload: {} },
      },
      status: 'suspended',
      suspendedPaths: { 'agentic-loop': [0], 'other-step': [1] },
      resumeLabels: {
        'tool-call-a': { stepId: 'agentic-loop' },
        'tool-call-b': { stepId: 'other-step' },
      },
    };

    it('targets the step the named tool call is parked on, down to the nested leaf', async () => {
      const runId = 'resume-by-tool-call-id-run';
      const { durableAgent, mastra } = await makeAgentWithSnapshot('resume-by-tool-call-id', runId, twoSuspendedSteps);
      const sendSpy = stubInngestSend();

      const result = await durableAgent.resume(runId, { answer: 'yes' }, { toolCallId: 'tool-call-a' });
      try {
        expect(sendSpy).toHaveBeenCalledTimes(1);
        const sentEvent = sendSpy.mock.calls[0]?.[0];
        // Without the nested leaf appended the engine only knows the outer step and has
        // to guess which suspension inside it to resume.
        expect(sentEvent?.data.resume.steps).toEqual(['agentic-loop', 'ask-human']);
        expect(sentEvent?.data.resume.resumePath).toEqual([0]);
        expect(sentEvent?.data.resume.resumePayload).toEqual({ answer: 'yes' });
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
        await mastra.shutdown();
      }
    });

    it('rejects an unknown toolCallId instead of resuming the wrong leaf', async () => {
      // An unknown id waits for the snapshot window (the label may still be landing,
      // #25158) before rejecting.
      const { durableAgent, mastra } = await makeAgentWithSnapshot(
        'resume-unknown-tool-call-id',
        'resume-unknown-run',
        twoSuspendedSteps,
      );
      vi.useFakeTimers();
      const sendSpy = stubInngestSend();

      try {
        const assertion = expect(
          durableAgent.resume('resume-unknown-run', { answer: 'yes' }, { toolCallId: 'tool-call-z' }),
        ).rejects.toThrow(/no suspended tool call with id "tool-call-z"/);
        await vi.advanceTimersByTimeAsync(11_000);
        await assertion;
        expect(sendSpy).not.toHaveBeenCalled();
        expect(globalRunRegistry.get('resume-unknown-run')).toBeUndefined();
      } finally {
        vi.useRealTimers();
        sendSpy.mockRestore();
        await mastra.shutdown();
      }
    });

    it("leaves the parked run's tools untouched when the resume rejects on missing suspended history", async () => {
      // The warm-resume tool rebuild binds tools to this caller's request context.
      // A resume that rejects must not leave them on the parked run (#25960).
      const runId = 'resume-rejects-before-rebuild-run';
      const { durableAgent, mastra } = await makeAgentWithSnapshot('resume-rejects-before-rebuild', runId, {
        value: {},
        context: { 'agentic-loop': nestedSuspension },
        status: 'suspended',
        suspendedPaths: { 'agentic-loop': [0] },
        resumeLabels: { 'tool-call-a': { stepId: 'agentic-loop' } },
      });
      const store = (await mastra.getStorage()!.getStore('workflows'))!;
      const load = store.loadWorkflowSnapshot.bind(store);
      vi.spyOn(store, 'loadWorkflowSnapshot').mockImplementation(async args =>
        args.workflowName === workflowIdsFor(durableAgent.id).AGENTIC_EXECUTION ? null : load(args),
      );
      const tools = { lookup: { id: 'lookup' } };
      globalRunRegistry.set(runId, { mastra, runtimeBindingId: `${runId}-binding`, tools, model: undefined } as any);
      vi.useFakeTimers();
      const sendSpy = stubInngestSend();

      try {
        const assertion = expect(
          durableAgent.resume(runId, { answer: 'yes' }, { requestContext: new RequestContext([['caller', 'second']]) }),
        ).rejects.toThrow(/does not contain suspended tool calls tool-call-a/);
        await vi.advanceTimersByTimeAsync(11_000);
        await assertion;
        expect(sendSpy).not.toHaveBeenCalled();
        const entry = globalRunRegistry.get(runId) as any;
        expect(entry.tools).toBe(tools);
      } finally {
        vi.useRealTimers();
        globalRunRegistry.delete(runId);
        sendSpy.mockRestore();
      }
    });

    it('waits for a named tool call label that lands after the previous suspended snapshot (#25158)', async () => {
      const runId = 'resume-label-lands-late-run';
      const { durableAgent, mastra } = await makeAgentWithSnapshot('resume-label-lands-late', runId, {
        value: {},
        context: {},
        status: 'suspended',
        suspendedPaths: { 'agentic-loop': [0] },
        resumeLabels: { 'tool-call-b': { stepId: 'agentic-loop' } },
      });
      const workflowsStore = await mastra.getStorage()!.getStore('workflows');
      const loadWorkflowSnapshot = workflowsStore!.loadWorkflowSnapshot.bind(workflowsStore);
      // The first read still sees the previous suspension's label.
      const loadSpy = vi.spyOn(workflowsStore!, 'loadWorkflowSnapshot').mockImplementationOnce(async args => {
        const snapshot = await loadWorkflowSnapshot(args);
        return snapshot && { ...snapshot, resumeLabels: { 'tool-call-a': { stepId: 'agentic-loop' } } };
      });
      const sendSpy = stubInngestSend();

      const result = await durableAgent.resume(runId, { answer: 'yes' }, { toolCallId: 'tool-call-b' });
      try {
        expect(loadSpy.mock.calls.length).toBeGreaterThan(1);
        expect(sendSpy).toHaveBeenCalledTimes(1);
        expect(sendSpy.mock.calls[0]?.[0]?.data.resume.steps).toEqual(['agentic-loop']);
      } finally {
        result.cleanup();
        loadSpy.mockRestore();
        sendSpy.mockRestore();
        await mastra.shutdown();
      }
    });

    describe('a same-process resume', () => {
      // Tools are built per caller: `approve` for everyone, `<who>_only` for that caller alone.
      async function makeCallerToolsAgent(id: string) {
        const callerAgent = new Agent({
          id,
          name: id,
          instructions: 'Test',
          model: createMockModel() as any,
          tools: ({ requestContext }) => {
            const who = (requestContext.get('who') as string | undefined) ?? 'anonymous';
            if (who === 'unbuildable') throw new Error('tools unavailable');
            const tool = (name: string) =>
              createTool({
                id: name,
                description: `built for ${who}`,
                inputSchema: z.object({}),
                requireApproval: true,
                execute: async () => ({ who }),
              });
            return { approve: tool('approve'), [`${who}_only`]: tool(`${who}_only`) };
          },
        });
        const harness = makeIsolatedAgent(id, { agent: callerAgent });
        await setSuspendedSnapshot(harness, `${id}-run`, twoSuspendedSteps);
        return harness;
      }

      // The run parked holding the starting caller's tools, as `stream()` leaves them.
      function parkStartingCallerTools(runId: string, mastra: Mastra) {
        const startingTools = {
          approve: { id: 'approve', description: 'built for alice' },
          alice_only: { id: 'alice_only', description: 'built for alice' },
        };
        globalRunRegistry.set(runId, {
          mastra,
          runtimeBindingId: `${runId}-binding`,
          tools: startingTools,
          baseTools: startingTools,
          toolsSegment: 'segment-1',
          model: undefined,
        } as any);
        return startingTools;
      }

      const describeTools = (tools: Record<string, any> | undefined) =>
        Object.fromEntries(Object.entries(tools ?? {}).map(([name, tool]) => [name, tool.description]));

      it("rebuilds the paused step's tools for the resuming caller and drops the starting caller's", async () => {
        const { durableAgent, mastra } = await makeCallerToolsAgent('resume-rebuilds-for-caller');
        const runId = 'resume-rebuilds-for-caller-run';
        parkStartingCallerTools(runId, mastra);
        const sendSpy = stubInngestSend();

        const result = await durableAgent.resume(
          runId,
          { approved: true },
          { toolCallId: 'tool-call-a', requestContext: new RequestContext([['who', 'bob']]) },
        );
        try {
          const entry = globalRunRegistry.get(runId) as any;
          expect(describeTools(entry.tools)).toEqual({ approve: 'built for bob' });
          expect(describeTools(entry.baseTools)).toEqual({ approve: 'built for bob', bob_only: 'built for bob' });
          // This process's later steps adopt these tools instead of rebuilding them.
          expect(entry.toolsSegment).toBeUndefined();
        } finally {
          result.cleanup();
          globalRunRegistry.delete(runId);
          sendSpy.mockRestore();
        }
      });

      it('rebuilds the tools when the resume passes no request context', async () => {
        const { durableAgent, mastra } = await makeCallerToolsAgent('resume-rebuilds-without-context');
        const runId = 'resume-rebuilds-without-context-run';
        parkStartingCallerTools(runId, mastra);
        const sendSpy = stubInngestSend();

        const result = await durableAgent.resume(runId, { approved: true }, { toolCallId: 'tool-call-a' });
        try {
          const entry = globalRunRegistry.get(runId) as any;
          expect(describeTools(entry.tools)).toEqual({ approve: 'built for anonymous' });
        } finally {
          result.cleanup();
          globalRunRegistry.delete(runId);
          sendSpy.mockRestore();
        }
      });

      it('rejects the resume and leaves the run parked when the tools cannot be built', async () => {
        const { durableAgent, mastra } = await makeCallerToolsAgent('resume-tools-unbuildable');
        const runId = 'resume-tools-unbuildable-run';
        const startingTools = parkStartingCallerTools(runId, mastra);
        const sendSpy = stubInngestSend();

        try {
          await expect(
            durableAgent.resume(
              runId,
              { approved: true },
              { toolCallId: 'tool-call-a', requestContext: new RequestContext([['who', 'unbuildable']]) },
            ),
          ).rejects.toThrow(/tools unavailable/);
          expect(sendSpy).not.toHaveBeenCalled();
          expect((globalRunRegistry.get(runId) as any).tools).toBe(startingTools);
        } finally {
          globalRunRegistry.delete(runId);
          sendSpy.mockRestore();
        }
      });
    });

    it('rejects an ambiguous resume when multiple tool calls are suspended', async () => {
      const { durableAgent, mastra } = await makeAgentWithSnapshot(
        'resume-ambiguous',
        'resume-ambiguous-run',
        twoSuspendedSteps,
      );
      const sendSpy = stubInngestSend();

      await expect(durableAgent.resume('resume-ambiguous-run', { answer: 'yes' })).rejects.toThrow(
        /more than one suspension is parked/,
      );
      expect(sendSpy).not.toHaveBeenCalled();

      sendSpy.mockRestore();
      await mastra.shutdown();
    });

    it('still infers the single suspended step when no toolCallId is given', async () => {
      const runId = 'resume-single-inferred-run';
      const { durableAgent, mastra } = await makeAgentWithSnapshot('resume-single-inferred', runId, {
        value: {},
        context: {},
        status: 'suspended',
        suspendedPaths: { 'agentic-loop': [0] },
        resumeLabels: { 'tool-call-a': { stepId: 'agentic-loop' } },
      });
      const sendSpy = stubInngestSend();

      const result = await durableAgent.resume(runId, { answer: 'yes' });
      try {
        const sentEvent = sendSpy.mock.calls[0]?.[0];
        expect(sentEvent?.data.resume.steps).toEqual(['agentic-loop']);
      } finally {
        result.cleanup();
        sendSpy.mockRestore();
        await mastra.shutdown();
      }
    });

    it('rejects a resume that adds scopes without closing the parked run stream', async () => {
      const runId = 'resume-scope-conflict-run';
      const { durableAgent, mastra } = await makeAgentWithSnapshot('resume-scope-conflict', runId, {
        value: {},
        context: { 'agentic-loop': nestedSuspension },
        status: 'suspended',
        suspendedPaths: { 'agentic-loop': [0] },
        resumeLabels: {},
        requestContext: { mastra__scopes: ['org:a'] },
      });
      const sendSpy = stubInngestSend();
      const publishSpy = vi.spyOn(durableAgent.pubsub, 'publish');

      try {
        await expect(
          durableAgent.resume(
            runId,
            { approved: true },
            { requestContext: new RequestContext([['mastra__scopes', ['org:b']]]) },
          ),
        ).rejects.toMatchObject({ id: 'AGENT_SCOPES_CONFLICT' });
        expect(sendSpy).not.toHaveBeenCalled();
        const errorEvents = publishSpy.mock.calls.filter(([, event]: any[]) => event?.type === 'error');
        expect(errorEvents).toEqual([]);
        expect(globalRunRegistry.get(runId)).toBeUndefined();
      } finally {
        publishSpy.mockRestore();
        sendSpy.mockRestore();
        await mastra.shutdown();
      }
    });

    it('rejects a lost resume acknowledgement while retaining the admitted binding', async () => {
      // Dispatch used to be fire-and-forget: resume() resolved while the run
      // stayed parked, and the failure only ever showed up as a stream error.
      const runId = 'resume-dispatch-failure-run';
      const { durableAgent, mastra } = await makeAgentWithSnapshot('resume-dispatch-failure', runId, {
        value: {},
        context: {},
        status: 'suspended',
        suspendedPaths: { 'agentic-loop': [0] },
        resumeLabels: {},
      });
      const sendSpy = vi.spyOn(inngest as any, 'send').mockRejectedValueOnce(new Error('inngest unavailable'));
      const continueSpy = vi.spyOn(agentThreadStreamRuntime, 'continueRun');
      const registerSpy = vi.spyOn(agentThreadStreamRuntime, 'registerRun');

      try {
        await expect(durableAgent.resume(runId, { answer: 'yes' })).rejects.toThrow('inngest unavailable');
        // A lost acknowledgement may already have queued the worker. Its
        // admitted identity must survive even though the caller sees failure.
        expect(globalRunRegistry.get(runId)).toMatchObject({ runtimeBindingId: `${runId}-binding` });
        expect(sendSpy).toHaveBeenCalledTimes(1);
        expect(continueSpy).not.toHaveBeenCalled();
        expect(registerSpy).not.toHaveBeenCalled();
        const workflowsStore = await mastra.getStorage()!.getStore('workflows');
        await expect(
          workflowsStore.loadWorkflowSnapshot({
            workflowName: workflowIdsFor('resume-dispatch-failure').AGENTIC_LOOP,
            runId,
          }),
        ).resolves.toMatchObject({
          status: 'running',
          resumeCheckpoint: { runId },
        });
      } finally {
        globalRunRegistry.delete(runId);
        registerSpy.mockRestore();
        continueSpy.mockRestore();
        sendSpy.mockRestore();
        await mastra.shutdown();
      }
    });

    it('rejects resume() instead of starting a fresh run when the run never becomes suspended', async () => {
      // #24749: a missing suspended snapshot used to dispatch a start event whose input
      // was the resume payload, crashing the loop with "reading 'threadId'".
      vi.useFakeTimers();
      const durableAgent = makeAgentWithMockedSnapshot('resume-not-suspended', {
        value: {},
        context: {},
        status: 'running',
      });
      const sendSpy = stubInngestSend();
      const runId = 'resume-not-suspended-run';

      try {
        const pending = durableAgent.resume(runId, { answer: 'yes' });
        const assertion = expect(pending).rejects.toThrow(
          `Cannot resume Inngest durable-agent run ${runId}: suspended snapshot not found`,
        );
        await vi.advanceTimersByTimeAsync(11_000);
        await assertion;
        expect(sendSpy).not.toHaveBeenCalled();
        expect(globalRunRegistry.get(runId)).toBeUndefined();
      } finally {
        vi.useRealTimers();
        sendSpy.mockRestore();
      }
    });

    it('rejects resume() on a finished run without re-running the suspended tool', async () => {
      // #24796: finished runs used to keep their stale suspended snapshot, so a
      // second resume re-executed the (previously declined) tool.
      vi.useFakeTimers();
      const durableAgent = makeAgentWithMockedSnapshot('resume-finished', {
        value: {},
        context: {},
        status: 'success',
        suspendedPaths: { 'agentic-loop': [0] },
        resumeLabels: {},
      });
      const sendSpy = stubInngestSend();
      const runId = 'resume-finished-run';

      try {
        const pending = durableAgent.resume(runId, { approved: true });
        const assertion = expect(pending).rejects.toThrow(
          `Cannot resume Inngest durable-agent run ${runId}: suspended snapshot not found`,
        );
        await vi.advanceTimersByTimeAsync(11_000);
        await assertion;
        expect(sendSpy).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
        sendSpy.mockRestore();
      }
    });

    it('approveToolCall on a forked agent dispatches the Inngest resume event', async () => {
      const runId = 'resume-forked-approve-run';
      const { durableAgent } = await makeAgentWithSnapshot('resume-forked-approve', runId, {
        value: {},
        context: {},
        status: 'suspended',
        suspendedPaths: { 'agentic-loop': [0] },
        resumeLabels: {},
      });
      const fork = (durableAgent as any).__fork();
      // The fork re-wraps the original InngestPubSub; isolate it like makeIsolatedAgent does.
      (fork.pubsub as any).inner = new EventEmitterPubSub();
      const sendSpy = stubInngestSend();

      await fork.approveToolCall({ runId });
      try {
        expect(sendSpy).toHaveBeenCalledTimes(1);
        const sentEvent = sendSpy.mock.calls[0]?.[0];
        expect(sentEvent?.data.resume.steps).toEqual(['agentic-loop']);
        expect(sentEvent?.data.resume.resumePayload).toEqual({ approved: true });
      } finally {
        globalRunRegistry.get(runId)?.cleanup?.();
        sendSpy.mockRestore();
      }
    });
  });

  it('wakes an idle thread from sendSignal() through the durable stream, not the wrapped agent', async () => {
    // sendSignal() is forwarded to the wrapped Agent by the Proxy. The thread
    // runtime starts idle threads with `agent.stream()`, so without the
    // runtime-agent hook the woken turn would bypass Inngest entirely.
    const { durableAgent } = makeIsolatedAgent('signal-wake-durable');
    const wrappedStream = vi.spyOn(durableAgent.agent, 'stream');
    const durableStream = vi.fn(async () => {
      throw new Error('STOP_AT_DURABLE_STREAM');
    });
    durableAgent.stream = durableStream as any;

    const result = durableAgent.sendSignal(
      { type: 'user-message', contents: 'wake up' },
      { resourceId: 'signal-wake-resource', threadId: 'signal-wake-thread' },
    );

    await expect(result.accepted).rejects.toThrow('STOP_AT_DURABLE_STREAM');
    expect(durableStream).toHaveBeenCalledTimes(1);
    expect(durableStream.mock.calls[0]?.[0]).toBe(result.signal);
    expect(durableStream.mock.calls[0]?.[1]).toMatchObject({
      untilIdle: true,
      memory: { resource: 'signal-wake-resource', thread: 'signal-wake-thread' },
    });
    expect(wrappedStream).not.toHaveBeenCalled();
  });

  it('wakes an idle thread from sendNotificationSignal() through the durable stream', async () => {
    // The notification inbox is the documented ingress for external events.
    // An urgent notification on an idle thread must start the durable run.
    const { durableAgent } = makeIsolatedAgent('notification-wake-durable');
    const wrappedStream = vi.spyOn(durableAgent.agent, 'stream');
    const durableStream = vi.fn(async () => {
      throw new Error('STOP_AT_DURABLE_STREAM');
    });
    durableAgent.stream = durableStream as any;
    // Registering with Mastra gives the wrapped agent the notifications storage domain.
    new Mastra({
      agents: { notificationWake: durableAgent as any },
      storage: new InMemoryStore(),
      logger: false,
    });

    const result = await durableAgent.sendNotificationSignal(
      { source: 'test', kind: 'event', priority: 'urgent', summary: 'Start an idle turn' },
      { resourceId: 'notification-wake-resource', threadId: 'notification-wake-thread' },
    );

    expect(result.decision.action).toBe('deliver');
    expect(result.record.lastDeliveryError).toBe('STOP_AT_DURABLE_STREAM');
    expect(durableStream).toHaveBeenCalledTimes(1);
    expect(durableStream.mock.calls[0]?.[1]).toMatchObject({ untilIdle: true });
    expect(wrappedStream).not.toHaveBeenCalled();
  });

  it('registers durable runs with the thread-stream runtime so thread APIs can find them', async () => {
    // Mirrors DurableAgent: a thread-bound durable run is visible to
    // getActiveThreadRunId()/sendSignal() while it runs, under the wrapper's
    // identity, and clears the thread once the stream finishes.
    const { durableAgent } = makeIsolatedAgent('thread-runtime-registration');
    const sendSpy = stubInngestSend();
    const target = { resourceId: 'registration-resource', threadId: 'registration-thread' };

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      memory: { resource: target.resourceId, thread: target.threadId },
    });
    try {
      expect(durableAgent.getActiveThreadRunId(target)).toBe(result.runId);
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  it('queues a second stream() on a busy thread until the first run finishes', async () => {
    // Fork one-run-per-thread admission (as DurableAgent): the second stream
    // reserves the thread and waits instead of rejecting or overwriting.
    const { durableAgent } = makeIsolatedAgent('thread-runtime-admission');
    const sendSpy = stubInngestSend();
    const target = { resourceId: 'admission-resource', threadId: 'admission-thread' };
    const memory = { resource: target.resourceId, thread: target.threadId };

    const first = await durableAgent.stream([{ role: 'user', content: 'first' }], { memory });
    let secondSettled = false;
    const second = durableAgent.stream([{ role: 'user', content: 'second' }], { memory }).finally(() => {
      secondSettled = true;
    });
    try {
      await new Promise(resolve => setTimeout(resolve, 300));
      expect(secondSettled).toBe(false);
      expect(durableAgent.getActiveThreadRunId(target)).toBe(first.runId);

      await publishStreamEvent(durableAgent, first.runId, {
        type: AgentStreamEventTypes.FINISH,
        data: {
          output: { text: '', usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 } },
          stepResult: { reason: 'stop' },
        },
      });
      await first.output.consumeStream();

      const secondResult = await second;
      expect(secondResult.runId).not.toBe(first.runId);
      await vi.waitFor(() => expect(durableAgent.getActiveThreadRunId(target)).toBe(secondResult.runId), {
        timeout: 5_000,
      });
      secondResult.cleanup();
    } finally {
      first.cleanup();
      sendSpy.mockRestore();
    }
  });

  it('resolves generate() when the durable run suspends', async () => {
    // generate() asks stream() to close on SUSPENDED; without that the
    // subscription stays open and getFullOutput() never settles.
    const { durableAgent } = makeIsolatedAgent('generate-close-on-suspend');
    const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(async (event: any) => {
      const runId = event?.data?.runId as string;
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.CHUNK,
        data: {
          type: 'tool-call-suspended',
          payload: { toolCallId: 'suspend-call', toolName: 'save_note', suspendPayload: { waiting: true } },
        },
      });
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.SUSPENDED,
        data: { suspendedPaths: { 'agentic-loop': ['agentic-loop'] } },
      });
      return { ids: ['test-event'] };
    });

    try {
      const result = await Promise.race([
        durableAgent.generate([{ role: 'user', content: 'save a note' }]),
        new Promise((_, reject) => setTimeout(() => reject(new Error('generate() did not settle')), 10_000)),
      ]);
      expect((result as any).finishReason).toBe('suspended');
    } finally {
      sendSpy.mockRestore();
    }
  });

  it('exposes generate() and resumeGenerate() with durable signatures', () => {
    // Slice 5 surface check. The Proxy used to forward both methods to the
    // underlying Agent; after parity work generate() must be the durable
    // implementation defined on the InngestAgent factory, and
    // resumeGenerate() must exist as well (regardless of test environment
    // limitations).
    const durableAgent = createInngestAgent({ agent: makeAgent('parity-generate-surface'), inngest });
    expect(typeof durableAgent.generate).toBe('function');
    expect(typeof durableAgent.resumeGenerate).toBe('function');
    // The Proxy forwarded the underlying Agent's generate signature; the
    // durable replacement is the function defined on the inngestAgent object
    // itself, so it should NOT be the agent's bound generate.
    expect(durableAgent.generate).not.toBe((durableAgent.agent as any).generate);
  });

  describe('structuredOutput (issue #25148)', () => {
    const citySchema = z.object({ city: z.string(), country: z.string() });

    async function publishJsonTextRun(
      durableAgent: ReturnType<typeof makeIsolatedAgent>['durableAgent'],
      runId: string,
    ) {
      const json = JSON.stringify({ city: 'Paris', country: 'France' });
      const chunks = [
        { type: 'text-start', payload: { id: 'text-1' } },
        { type: 'text-delta', payload: { id: 'text-1', text: json } },
        { type: 'text-end', payload: { id: 'text-1' } },
        {
          type: 'step-finish',
          payload: {
            output: { steps: [], usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 } },
            stepResult: { reason: 'stop', warnings: [] },
            metadata: {},
          },
        },
      ];
      for (const data of chunks) {
        await publishStreamEvent(durableAgent, runId, { type: AgentStreamEventTypes.CHUNK, data });
      }
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.FINISH,
        data: {
          output: { text: json, steps: [], usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 } },
          stepResult: { reason: 'stop' },
        },
      });
    }

    it('generate() populates object from the model JSON text', async () => {
      const { durableAgent } = makeIsolatedAgent('structured-generate');
      const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(async (event: any) => {
        await publishJsonTextRun(durableAgent, event.data.runId);
      });

      try {
        const result = await durableAgent.generate([{ role: 'user', content: 'Paris?' }], {
          structuredOutput: { schema: citySchema },
        });

        expect(result.text).toBe('{"city":"Paris","country":"France"}');
        expect(result.object).toEqual({ city: 'Paris', country: 'France' });
      } finally {
        sendSpy.mockRestore();
      }
    });

    it('resumeGenerate() populates object using the in-process registry entry', async () => {
      const runId = 'structured-resume-generate-run';
      const harness = makeIsolatedAgent('structured-resume-generate');
      const { durableAgent } = harness;
      await setSuspendedSnapshot(harness, runId);
      // Fork contract: the registry entry is fenced by the persisted run binding.
      globalRunRegistry.set(runId, {
        runtimeBindingId: `${runId}-binding`,
        tools: {},
        model: undefined as any,
        structuredOutput: { schema: citySchema },
      } as any);
      await publishStreamEvent(durableAgent, runId, {
        type: AgentStreamEventTypes.SUSPENDED,
        data: { suspendedPaths: { 'agentic-loop': ['agentic-loop'] } },
      });
      const sendSpy = vi.spyOn(inngest as any, 'send').mockImplementation(async () => {
        await publishJsonTextRun(durableAgent, runId);
      });

      try {
        const result = await durableAgent.resumeGenerate(runId, { approved: true });

        expect(result.object).toEqual({ city: 'Paris', country: 'France' });
      } finally {
        globalRunRegistry.delete(runId);
        sendSpy.mockRestore();
      }
    });
  });
});

// ---------------------------------------------------------------------------
// Observability tracing (regression for #19841)
//
// The Inngest wrapper used to call prepareForDurableExecution() without a
// `mastra` instance, so the preparation phase could not open its AGENT_RUN root
// and every span it parents (input processors, memory recall) was dropped or
// orphaned into whatever trace the caller happened to supply. The wrapper then
// minted a *second* AGENT_RUN of its own, producing two traces per run.
//
// These tests drive the driver-side preparation path with a recording
// observability instance and assert a single root with correctly parented
// children.
// ---------------------------------------------------------------------------
describe('InngestAgent observability tracing', () => {
  const inngest = new Inngest({
    id: 'observability-tests',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  function createRecordingObservability() {
    const spans: any[] = [];
    let idCounter = 0;

    function makeSpan(opts: any, parent?: any): any {
      idCounter += 1;
      const span: any = {
        id: `span-${idCounter}`,
        traceId: parent?.traceId ?? `trace-${idCounter}`,
        type: opts?.type,
        name: opts?.name,
        input: opts?.input,
        parent,
        end: vi.fn(),
        error: vi.fn(),
        update: vi.fn(),
        findParent: (spanType: string) => {
          let current = span.parent;
          while (current) {
            if (current.type === spanType) return current;
            current = current.parent;
          }
          return undefined;
        },
        createChildSpan: (childOpts: any) => makeSpan(childOpts, span),
        createEventSpan: (childOpts: any) => makeSpan(childOpts, span),
        executeInContext: async (fn: () => Promise<any>) => fn(),
        executeInContextSync: (fn: () => any) => fn(),
        createTracker: () => ({
          getTracingContext: () => ({ currentSpan: span }),
          reportGenerationError: vi.fn(),
          endGeneration: vi.fn(),
          updateGeneration: vi.fn(),
          wrapStream: <T>(stream: T) => stream,
          startStep: vi.fn(),
          startInference: vi.fn(),
          updateStep: vi.fn(),
          setStepIndex: vi.fn(),
          setDeferStepClose: vi.fn(),
          setInferenceContext: vi.fn(),
          exportCurrentStep: vi.fn(),
          getPendingStepFinishPayload: vi.fn(),
        }),
        exportSpan: () => ({ id: span.id, traceId: span.traceId, type: span.type }),
        getParentSpanId: () => parent?.id,
        getCorrelationContext: vi.fn(),
        observabilityInstance: {},
      };
      spans.push(span);
      return span;
    }

    const mastra = new Mastra({
      logger: false,
      storage: new DefaultStorage({ id: 'tracing-storage', url: ':memory:' }),
    });
    vi.spyOn(mastra, 'observability', 'get').mockReturnValue({
      getSelectedInstance: () => ({
        startSpan: (opts: any) => makeSpan(opts),
      }),
    } as any);

    return {
      mastra,
      spans,
      spansOfType: (type: string) => spans.filter(span => span.type === type),
    };
  }

  function makeTracedAgent(id: string, inputProcessors: any[] = []) {
    const agent = new Agent({
      id,
      name: id,
      instructions: 'Test',
      model: createMockModel() as any,
      ...(inputProcessors.length > 0 ? { inputProcessors } : {}),
    });
    const durableAgent = createInngestAgent({ agent, inngest });
    (durableAgent.pubsub as any).inner = new EventEmitterPubSub();
    return durableAgent;
  }

  it('opens exactly one AGENT_RUN span per durable run', async () => {
    // The wrapper used to mint its own AGENT_RUN on top of preparation's, so a
    // single run reported two roots on two different traces.
    const durableAgent = makeTracedAgent('tracing-single-root');
    const recording = createRecordingObservability();
    recording.mastra.addAgent(durableAgent);
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue({ ids: ['tracing-event'] } as any);

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    try {
      await globalRunRegistry.get(result.runId)?.workflowExecution;
      const agentRuns = recording.spansOfType('agent_run');
      expect(agentRuns).toHaveLength(1);
      expect(agentRuns[0].parent).toBeUndefined();

      // Every span produced by the run shares the root's traceId.
      const traceIds = new Set(recording.spans.map(span => span.traceId));
      expect(traceIds).toEqual(new Set([agentRuns[0].traceId]));
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await recording.mastra.shutdown();
    }
  });

  it('ends the spans opened at prepare with the dispatch failure when the start event cannot be sent', async () => {
    // Nothing else ends them: the run never reaches a worker, and cleanup only drops the registry entry.
    const durableAgent = makeTracedAgent('tracing-dispatch-failure');
    const recording = createRecordingObservability();
    (durableAgent as any).__setMastra(recording.mastra);
    const sendSpy = vi.spyOn(inngest as any, 'send').mockRejectedValue(new Error('inngest unavailable'));

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    try {
      const [agentRun] = recording.spansOfType('agent_run');
      const [generation] = recording.spansOfType('model_generation');
      await vi.waitFor(() => expect(agentRun.error).toHaveBeenCalled());
      for (const span of [agentRun, generation]) {
        expect(span.error).toHaveBeenCalledWith(
          expect.objectContaining({
            error: expect.objectContaining({ message: 'inngest unavailable' }),
            outcome: 'error',
            stopReason: 'runtime_error',
            endSpan: true,
          }),
        );
      }
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  it('parents preparation-phase input processor spans to the AGENT_RUN root', async () => {
    const durableAgent = makeTracedAgent('tracing-input-proc', [
      { id: 'test-input-processor', processInput: async ({ messageList }: any) => messageList },
    ]);
    const recording = createRecordingObservability();
    recording.mastra.addAgent(durableAgent);
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue({ ids: ['tracing-event'] } as any);

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    try {
      await globalRunRegistry.get(result.runId)?.workflowExecution;
      const agentRun = recording.spansOfType('agent_run')[0];
      expect(agentRun).toBeDefined();

      const processorSpan = recording
        .spansOfType('processor_run')
        .find(span => span.name === 'input processor: test-input-processor');
      expect(processorSpan).toBeDefined();
      // Used to be a parentless root on its own trace.
      expect(processorSpan.findParent('agent_run')).toBe(agentRun);
      expect(processorSpan.traceId).toBe(agentRun.traceId);
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await recording.mastra.shutdown();
    }
  });

  it('records the caller messages as AGENT_RUN input, not serialized message-list state', async () => {
    const durableAgent = makeTracedAgent('tracing-span-input');
    const recording = createRecordingObservability();
    recording.mastra.addAgent(durableAgent);
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue({ ids: ['tracing-event'] } as any);

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }]);
    try {
      await globalRunRegistry.get(result.runId)?.workflowExecution;
      const agentRun = recording.spansOfType('agent_run')[0];
      expect(agentRun.input).toEqual([{ role: 'user', content: 'hi' }]);
      // messageListState is the internal serialized shape the wrapper used to record.
      expect(agentRun.input).not.toHaveProperty('messageListState');
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
      await recording.mastra.shutdown();
    }
  });

  it('exports preparation spans onto workflowInput from prepare()', async () => {
    const durableAgent = makeTracedAgent('tracing-prepare');
    const recording = createRecordingObservability();
    recording.mastra.addAgent(durableAgent);

    try {
      const prepared = await durableAgent.prepare([{ role: 'user', content: 'hi' }]);

      const agentRun = recording.spansOfType('agent_run')[0];
      expect(agentRun).toBeDefined();
      expect(prepared.workflowInput.agentSpanData).toMatchObject({
        id: agentRun.id,
        traceId: agentRun.traceId,
      });
    } finally {
      await recording.mastra.shutdown();
    }
  });
});

describe('createInngestAgent shouldPersistSnapshot handling (#23915)', () => {
  const inngest = new Inngest({
    id: 'create-inngest-agent-persistence-policy',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  function makeAgent(id: string) {
    return new Agent({
      id,
      name: id,
      instructions: 'Test',
      model: createMockModel() as any,
    });
  }

  it('warns and ignores a user-provided shouldPersistSnapshot', () => {
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      const durableAgent = createInngestAgent({
        agent: makeAgent('persistence-warn'),
        inngest,
        shouldPersistSnapshot: () => true,
      });

      expect(warnSpy).toHaveBeenCalledWith(expect.stringContaining('ignoring the shouldPersistSnapshot option'));

      // The option must not leak into the workflows: the pinned policy stays in
      // effect on every durable workflow (Inngest's replay owns durability;
      // Mastra persists suspended snapshots for HITL resume and terminal ones so
      // finished runs are not resumable — #24796). Probe the complete
      // WorkflowRunStatus matrix so no status can silently start persisting.
      const persisted = new Set(['suspended', 'success', 'failed', 'canceled', 'bailed', 'tripwire']);
      const allStatuses = [
        'running',
        'success',
        'failed',
        'tripwire',
        'suspended',
        'waiting',
        'pending',
        'canceled',
        'bailed',
        'paused',
        'skipped',
      ] as const;
      const workflows = durableAgent.getDurableWorkflows();
      expect(workflows.length).toBeGreaterThan(0);
      for (const workflow of workflows) {
        const predicate = (workflow as any).options.shouldPersistSnapshot;
        for (const workflowStatus of allStatuses) {
          expect(predicate({ stepResults: {}, workflowStatus })).toBe(persisted.has(workflowStatus));
        }
      }
    } finally {
      warnSpy.mockRestore();
    }
  });

  it('does not warn when shouldPersistSnapshot is not set', () => {
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      createInngestAgent({ agent: makeAgent('persistence-no-warn'), inngest });

      const persistenceWarnings = warnSpy.mock.calls.filter(
        call => typeof call[0] === 'string' && call[0].includes('shouldPersistSnapshot'),
      );
      expect(persistenceWarnings).toHaveLength(0);
    } finally {
      warnSpy.mockRestore();
    }
  });
});

// ---------------------------------------------------------------------------
// #24736: __fork, resumeStream and tool approval must stay on the durable path
// ---------------------------------------------------------------------------
describe('InngestAgent fork and resume overrides (#24736)', () => {
  const inngest = new Inngest({
    id: 'fork-resume-tests',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  function makeDurable(id: string) {
    const agent = new Agent({ id, name: id, instructions: 'Original', model: createMockModel() as any });
    return createInngestAgent({ agent, inngest });
  }

  function spyResume(durableAgent: ReturnType<typeof makeDurable>) {
    const output = { marker: 'output' };
    const resumeSpy = vi.spyOn(durableAgent, 'resume').mockResolvedValue({ output } as any);
    const resumeGenerateSpy = vi.spyOn(durableAgent, 'resumeGenerate').mockResolvedValue({ text: 'done' } as any);
    return { output, resumeSpy, resumeGenerateSpy };
  }

  function closeOnSuspendSet(options: object) {
    return (options as any).closeOnSuspend === true;
  }

  it('resumeStream routes through resume() with close-on-suspend', async () => {
    const durableAgent = makeDurable('resume-stream-route');
    const { output, resumeSpy } = spyResume(durableAgent);

    const result = await durableAgent.resumeStream({ approved: true }, { runId: 'r1', maxSteps: 3, untilIdle: true });

    expect(result).toBe(output);
    expect(resumeSpy).toHaveBeenCalledTimes(1);
    const [runId, data, opts] = resumeSpy.mock.calls[0]!;
    expect(runId).toBe('r1');
    expect(data).toEqual({ approved: true });
    expect(opts).toMatchObject({ maxSteps: 3, untilIdle: true });
    expect(opts).not.toHaveProperty('runId');
    expect(closeOnSuspendSet(opts as object)).toBe(true);
  });

  it('resumeStream forwards an external abortSignal to resume()', async () => {
    const durableAgent = makeDurable('resume-stream-abort-signal');
    const { output, resumeSpy } = spyResume(durableAgent);
    const abortSignal = new AbortController().signal;

    const result = await durableAgent.resumeStream({ approved: true }, { runId: 'r1', abortSignal });

    expect(result).toBe(output);
    expect(resumeSpy.mock.calls[0]![2]).toMatchObject({ abortSignal });
  });

  it('resumeStream throws without a runId', async () => {
    const durableAgent = makeDurable('resume-stream-no-run');
    await expect(durableAgent.resumeStream({ approved: true })).rejects.toThrow(/requires a runId/);
  });

  // #25159: the /stream-until-idle routes call these deprecated shims; they must
  // not fall through the Proxy to the wrapped Agent's in-process idle loop.
  it('streamUntilIdle routes through durable stream() with untilIdle', async () => {
    const durableAgent = makeDurable('stream-until-idle-route');
    const result = { marker: 'result' };
    const streamSpy = vi.spyOn(durableAgent, 'stream').mockResolvedValue(result as any);
    const wrappedSpy = vi.spyOn(durableAgent.agent, 'streamUntilIdle');

    expect(durableAgent.streamUntilIdle).not.toBe(durableAgent.agent.streamUntilIdle);

    await expect(durableAgent.streamUntilIdle('hi', { runId: 'caller-run-id', maxSteps: 2 })).resolves.toBe(result);
    await durableAgent.streamUntilIdle('hi', { runId: 'caller-run-id-2', maxSteps: 2, maxIdleMs: 1234 });

    expect(streamSpy).toHaveBeenNthCalledWith(1, 'hi', {
      runId: 'caller-run-id',
      maxSteps: 2,
      untilIdle: true,
    });
    expect(streamSpy).toHaveBeenNthCalledWith(2, 'hi', {
      runId: 'caller-run-id-2',
      maxSteps: 2,
      untilIdle: { maxIdleMs: 1234 },
    });
    expect(wrappedSpy).not.toHaveBeenCalled();
  });

  it('resumeStreamUntilIdle routes through durable resume() with untilIdle', async () => {
    const durableAgent = makeDurable('resume-stream-until-idle-route');
    const { output, resumeSpy } = spyResume(durableAgent);
    const wrappedSpy = vi.spyOn(durableAgent.agent, 'resumeStreamUntilIdle');

    const result = await durableAgent.resumeStreamUntilIdle(
      { approved: true },
      { runId: 'r1', toolCallId: 't1', maxIdleMs: 50 },
    );

    expect(result).toBe(output);
    const [runId, data, opts] = resumeSpy.mock.calls[0]!;
    expect(runId).toBe('r1');
    expect(data).toEqual({ approved: true });
    expect(opts).toMatchObject({ toolCallId: 't1', untilIdle: { maxIdleMs: 50 } });
    expect(opts).not.toHaveProperty('runId');
    expect(opts).not.toHaveProperty('maxIdleMs');
    expect(wrappedSpy).not.toHaveBeenCalled();

    await durableAgent.resumeStreamUntilIdle({ approved: true }, { runId: 'r2' });
    expect(resumeSpy.mock.calls[1]![2]).toMatchObject({ untilIdle: true });
  });

  it('resumeStreamUntilIdle throws without a runId', async () => {
    const durableAgent = makeDurable('resume-stream-until-idle-no-run');
    await expect(durableAgent.resumeStreamUntilIdle({ approved: true })).rejects.toThrow(/requires a runId/);
  });

  it('approveToolCall / declineToolCall resume the durable run', async () => {
    const durableAgent = makeDurable('approve-decline-route');
    const { resumeSpy } = spyResume(durableAgent);

    await durableAgent.approveToolCall({ runId: 'r1', toolCallId: 't1' });
    await durableAgent.declineToolCall({ runId: 'r2', toolCallId: 't2', reason: 'nope' });

    expect(resumeSpy.mock.calls[0]![0]).toBe('r1');
    expect(resumeSpy.mock.calls[0]![1]).toEqual({ approved: true });
    expect(resumeSpy.mock.calls[0]![2]).toMatchObject({ toolCallId: 't1' });
    expect(resumeSpy.mock.calls[1]![0]).toBe('r2');
    expect(resumeSpy.mock.calls[1]![1]).toEqual({ approved: false, reason: 'nope' });
    expect(resumeSpy.mock.calls[1]![2]).not.toHaveProperty('reason');
  });

  it('sendToolApproval resumes an explicit run through the durable path', async () => {
    const durableAgent = makeDurable('send-tool-approval-explicit');
    const { resumeSpy } = spyResume(durableAgent);
    const wrappedSpy = vi.spyOn(Agent.prototype, 'resumeStream');
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockResolvedValue({
      runs: [
        { runId: 'r1', toolCalls: [{ toolCallId: 't1', requiresApproval: true }] },
        { runId: 'r2', toolCalls: [{ requiresApproval: true }] },
      ],
      total: 2,
    } as any);

    const approved = await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      runId: 'r1',
      toolCallId: 't1',
      approved: true,
    });
    await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      runId: 'r2',
      approved: false,
      declineContext: { reason: 'nope', approved: true } as { reason: string },
    });

    expect(approved).toEqual({ accepted: true, runId: 'r1', toolCallId: 't1' });
    expect(resumeSpy.mock.calls[0]![0]).toBe('r1');
    expect(resumeSpy.mock.calls[0]![1]).toEqual({ approved: true });
    expect(resumeSpy.mock.calls[0]![2]).toMatchObject({
      toolCallId: 't1',
      memory: { thread: 'th', resource: 'res' },
    });
    expect(resumeSpy.mock.calls[1]![1]).toEqual({ approved: false, reason: 'nope' });
    expect(wrappedSpy).not.toHaveBeenCalled();
    wrappedSpy.mockRestore();
    listSpy.mockRestore();
  });

  it.each([
    {
      name: 'merges approval into custom data for an approval suspension',
      approved: true,
      requiresApproval: true,
      expectedResumeData: { approved: true, note: 'hello' },
    },
    {
      name: 'keeps the decline decision authoritative when merging context into custom data',
      approved: false,
      declineContext: { reason: 'not allowed', approved: true } as { reason: string },
      requiresApproval: true,
      expectedResumeData: { approved: false, reason: 'not allowed', note: 'hello' },
    },
    {
      name: 'leaves custom data unchanged for an ordinary suspension',
      approved: true,
      requiresApproval: false,
      expectedResumeData: { note: 'hello' },
    },
  ])('$name', async ({ approved, declineContext, requiresApproval, expectedResumeData }) => {
    const durableAgent = makeDurable('send-tool-approval-custom-data');
    const { resumeSpy } = spyResume(durableAgent);
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockResolvedValue({
      runs: [{ runId: 'r1', toolCalls: [{ toolCallId: 't1', requiresApproval }] }],
      total: 1,
    } as any);

    await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      runId: 'r1',
      toolCallId: 't1',
      approved,
      declineContext,
      resumeData: { note: 'hello' },
    });

    expect(resumeSpy).toHaveBeenCalledWith(
      'r1',
      expectedResumeData,
      expect.objectContaining({ toolCallId: 't1', memory: { thread: 'th', resource: 'res' } }),
    );
    listSpy.mockRestore();
  });

  it('uses in-memory approval metadata before the suspended run is persisted', async () => {
    const durableAgent = makeDurable('send-tool-approval-in-memory');
    const { resumeSpy } = spyResume(durableAgent);
    const suspensionSpy = vi
      .spyOn(agentThreadStreamRuntime, 'getResumableThreadRunSuspension')
      .mockReturnValue({ toolCallId: 't1', kind: 'approval' });
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockResolvedValue({ runs: [], total: 0 });

    await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      runId: 'r1',
      toolCallId: 't1',
      approved: true,
      resumeData: { note: 'hello' },
    });

    expect(resumeSpy).toHaveBeenCalledWith(
      'r1',
      { approved: true, note: 'hello' },
      expect.objectContaining({ toolCallId: 't1', memory: { thread: 'th', resource: 'res' } }),
    );
    expect(listSpy).not.toHaveBeenCalled();
    suspensionSpy.mockRestore();
    listSpy.mockRestore();
  });

  it('waits for approval metadata to be persisted before resuming', async () => {
    vi.useFakeTimers();
    const durableAgent = makeDurable('send-tool-approval-persisted');
    const { resumeSpy } = spyResume(durableAgent);
    const suspensionSpy = vi
      .spyOn(agentThreadStreamRuntime, 'getResumableThreadRunSuspension')
      .mockReturnValue(undefined);
    const listSpy = vi
      .spyOn(Agent.prototype, 'listSuspendedRuns')
      .mockResolvedValueOnce({ runs: [], total: 0 })
      .mockResolvedValue({
        runs: [{ runId: 'r1', toolCalls: [{ toolCallId: 't1', requiresApproval: true }] }],
        total: 1,
      } as any);

    const resultPromise = durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      runId: 'r1',
      toolCallId: 't1',
      approved: true,
      resumeData: { note: 'hello' },
    });
    await vi.advanceTimersByTimeAsync(100);
    await resultPromise;

    expect(resumeSpy).toHaveBeenCalledWith(
      'r1',
      { approved: true, note: 'hello' },
      expect.objectContaining({ toolCallId: 't1', memory: { thread: 'th', resource: 'res' } }),
    );
    suspensionSpy.mockRestore();
    listSpy.mockRestore();
    vi.useRealTimers();
  });

  it('rejects when the approval target is not resolved before the snapshot deadline', async () => {
    vi.useFakeTimers();
    const durableAgent = makeDurable('send-tool-approval-unresolved');
    const { resumeSpy } = spyResume(durableAgent);
    const suspensionSpy = vi
      .spyOn(agentThreadStreamRuntime, 'getResumableThreadRunSuspension')
      .mockReturnValue(undefined);
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockResolvedValue({ runs: [], total: 0 });

    const assertion = expect(
      durableAgent.sendToolApproval({
        threadId: 'th',
        resourceId: 'res',
        runId: 'r1',
        toolCallId: 't1',
        approved: true,
        resumeData: { note: 'hello' },
      }),
    ).rejects.toMatchObject({ id: 'AGENT_SEND_STREAM_RESUME_NO_SUSPENDED_THREAD_RUN' });
    await vi.advanceTimersByTimeAsync(11_000);
    await assertion;

    expect(resumeSpy).not.toHaveBeenCalled();
    suspensionSpy.mockRestore();
    listSpy.mockRestore();
    vi.useRealTimers();
  });

  it('resumes without target resolution when suspended-run storage is unavailable', async () => {
    const durableAgent = makeDurable('send-tool-approval-no-storage');
    const { resumeSpy } = spyResume(durableAgent);
    const suspensionSpy = vi
      .spyOn(agentThreadStreamRuntime, 'getResumableThreadRunSuspension')
      .mockReturnValue(undefined);
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockRejectedValue(
      new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: 'no storage',
      }),
    );

    await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      runId: 'r1',
      toolCallId: 't1',
      approved: true,
    });

    expect(resumeSpy).toHaveBeenCalledWith(
      'r1',
      { approved: true },
      expect.objectContaining({ toolCallId: 't1', memory: { thread: 'th', resource: 'res' } }),
    );
    expect(listSpy).toHaveBeenCalledTimes(1);
    suspensionSpy.mockRestore();
    listSpy.mockRestore();
  });

  it('sendToolApproval rejects custom data that cannot carry an approval decision', async () => {
    const durableAgent = makeDurable('send-tool-approval-invalid-data');
    const { resumeSpy } = spyResume(durableAgent);
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockResolvedValue({
      runs: [{ runId: 'r1', toolCalls: [{ toolCallId: 't1', requiresApproval: true }] }],
      total: 1,
    } as any);

    await expect(
      durableAgent.sendToolApproval({
        threadId: 'th',
        resourceId: 'res',
        runId: 'r1',
        toolCallId: 't1',
        approved: true,
        resumeData: 'hello',
      }),
    ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_INVALID_RESUME_DATA' });
    expect(resumeSpy).not.toHaveBeenCalled();
    listSpy.mockRestore();
  });

  it('sendToolApproval discovers the suspended durable run by toolCallId', async () => {
    const durableAgent = makeDurable('send-tool-approval-discover');
    const { resumeSpy } = spyResume(durableAgent);
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockResolvedValue({
      runs: [
        { runId: 'other', toolCalls: [{ toolCallId: 'x' }] },
        { runId: 'suspended', toolCalls: [{ toolCallId: 't1' }] },
      ],
    } as any);

    const result = await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      toolCallId: 't1',
      approved: true,
    });

    expect(result.runId).toBe('suspended');
    expect(resumeSpy.mock.calls[0]![0]).toBe('suspended');

    listSpy.mockResolvedValue({ runs: [] } as any);
    await expect(
      durableAgent.sendToolApproval({ threadId: 'th', resourceId: 'res', toolCallId: 't1', approved: true }),
    ).rejects.toThrow(/could not find an active or suspended run/);

    listSpy.mockResolvedValue({
      runs: [
        { runId: 'a', toolCalls: [{ toolCallId: 't1' }] },
        { runId: 'b', toolCalls: [{ toolCallId: 't1' }] },
      ],
    } as any);
    await expect(
      durableAgent.sendToolApproval({ threadId: 'th', resourceId: 'res', toolCallId: 't1', approved: true }),
    ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_AMBIGUOUS_SUSPENDED_RUNS', details: { runIds: 'a, b' } });

    listSpy.mockRejectedValue(
      new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: 'no storage',
      }),
    );
    await expect(
      durableAgent.sendToolApproval({ threadId: 'th', resourceId: 'res', toolCallId: 't1', approved: true }),
    ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_NO_ACTIVE_THREAD_RUN' });
    listSpy.mockRestore();
  });

  it('sendToolApproval with messages continues through the durable stream()', async () => {
    const durableAgent = makeDurable('send-tool-approval-messages');
    const continueSpy = vi
      .spyOn(agentThreadStreamRuntime, 'continueWithMessages')
      .mockReturnValue({ accepted: true, runId: 'cont' });

    const result = await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      toolCallId: 't1',
      approved: true,
      messages: 'follow up',
    });

    expect(result).toEqual({ accepted: true, runId: 'cont', toolCallId: 't1' });
    expect(continueSpy.mock.calls[0]![0]).toBe(durableAgent);
    expect(continueSpy.mock.calls[0]![2]).toMatchObject({ threadId: 'th', resourceId: 'res' });
    continueSpy.mockRestore();
  });

  it('sendToolApproval deep-merges streamOptions with execution options', async () => {
    const durableAgent = makeDurable('send-tool-approval-merge');
    const { resumeSpy } = spyResume(durableAgent);
    const listSpy = vi.spyOn(Agent.prototype, 'listSuspendedRuns').mockResolvedValue({
      runs: [{ runId: 'r1', toolCalls: [{ toolCallId: 't1', requiresApproval: true }] }],
      total: 1,
    } as any);

    await durableAgent.sendToolApproval({
      threadId: 'th',
      resourceId: 'res',
      runId: 'r1',
      toolCallId: 't1',
      approved: true,
      streamOptions: { memory: { thread: 'th', resource: 'res', options: { lastMessages: 5 } } },
      memory: { thread: 'th', resource: 'res' },
    } as any);

    expect(resumeSpy.mock.calls[0]![2]).toMatchObject({ memory: { options: { lastMessages: 5 } } });
    listSpy.mockRestore();
  });

  it('approveToolCallGenerate / declineToolCallGenerate route through resumeGenerate()', async () => {
    const durableAgent = makeDurable('approve-decline-generate');
    const { resumeGenerateSpy } = spyResume(durableAgent);

    await durableAgent.approveToolCallGenerate({ runId: 'r1', toolCallId: 't1' });
    await durableAgent.declineToolCallGenerate({ runId: 'r2', reason: 'no' });

    expect(resumeGenerateSpy).toHaveBeenNthCalledWith(1, { approved: true }, { toolCallId: 't1', runId: 'r1' });
    expect(resumeGenerateSpy).toHaveBeenNthCalledWith(2, { approved: false, reason: 'no' }, { runId: 'r2' });
  });

  it('__fork returns an independent InngestAgent', () => {
    const durableAgent = makeDurable('fork-identity');
    const fork = durableAgent.__fork();

    expect(isInngestAgent(fork)).toBe(true);
    expect(fork).not.toBe(durableAgent);
    expect(fork.id).toBe(durableAgent.id);
    expect(fork.agent).not.toBe(durableAgent.agent);

    fork.__updateInstructions('Overridden');
    expect(fork.agent.getInstructions()).toBe('Overridden');
    expect(durableAgent.agent.getInstructions()).toBe('Original');
  });

  it('__fork keeps the registered Mastra instance and dispatches streams to Inngest', async () => {
    const durableAgent = makeDurable('fork-dispatch');
    const mastra = new Mastra({ agents: { forkDispatch: durableAgent as any }, logger: false });
    void mastra;

    const fork = durableAgent.__fork();
    (fork.pubsub as any).inner = new EventEmitterPubSub();
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue(undefined as any);
    const doStream = (fork.agent as any).model?.doStream;

    const result = await fork.stream([{ role: 'user', content: 'hi' }]);
    try {
      const deadline = Date.now() + 1_000;
      while (!sendSpy.mock.calls.length && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 0));
      }
      expect(sendSpy).toHaveBeenCalled();
      if (doStream) expect(doStream).not.toHaveBeenCalled();
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });
});

describe('thread and run abort (#25156)', () => {
  const inngest = new Inngest({
    id: 'create-inngest-agent-abort',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  function makeDurable(id: string) {
    const durableAgent = createInngestAgent({
      agent: new Agent({ id, name: id, instructions: 'Test', model: createMockModel() as any }),
      inngest,
    });
    // Keep publishes in-process; the Inngest realtime transport is not under test.
    (durableAgent.pubsub as any).inner = new EventEmitterPubSub();
    return durableAgent;
  }

  function abortRequestsFor(publish: ReturnType<typeof vi.spyOn>, runId: string) {
    return publish.mock.calls.filter(
      ([topic, event]: any[]) =>
        topic === AGENT_CONTROL_TOPIC(runId) &&
        event?.type === AgentControlEventTypes.ABORT_REQUEST &&
        event.runId === runId,
    );
  }

  async function startThreadRun(durableAgent: ReturnType<typeof makeDurable>, threadId: string, resourceId: string) {
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue(undefined as any);
    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      memory: { thread: threadId, resource: resourceId },
    } as any);
    const deadline = Date.now() + 1_000;
    while (!durableAgent.getActiveThreadRunId({ threadId, resourceId }) && Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 0));
    }
    return { result, sendSpy };
  }

  it('abortThreadStream stops the active Inngest run and asks the worker to abort it', async () => {
    const durableAgent = makeDurable('abort-thread');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const threadId = 'abort-thread-t';
    const resourceId = 'abort-thread-r';
    const { result, sendSpy } = await startThreadRun(durableAgent, threadId, resourceId);

    try {
      const runId = durableAgent.getActiveThreadRunId({ threadId, resourceId });
      expect(runId).toBe(result.runId);
      const controller = globalRunRegistry.get(result.runId)?.abortController;
      expect(controller?.signal.aborted).toBe(false);

      expect(durableAgent.abortThreadStream({ threadId, resourceId })).toBe(true);

      expect(controller?.signal.aborted).toBe(true);
      await vi.waitFor(() => expect(abortRequestsFor(publish, result.runId)).toHaveLength(1));
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  // The server's thread-abort route calls this entry point (#28310).
  it('the thread-abort route entry point stops the active Inngest run and asks the worker to abort it', async () => {
    const durableAgent = makeDurable('abort-thread-route');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const threadId = 'abort-thread-route-t';
    const resourceId = 'abort-thread-route-r';
    const { result, sendSpy } = await startThreadRun(durableAgent, threadId, resourceId);

    try {
      const controller = globalRunRegistry.get(result.runId)?.abortController;
      expect(controller?.signal.aborted).toBe(false);

      await expect(durableAgent.__abortThreadStreamAcrossProcesses({ threadId, resourceId })).resolves.toBe(true);

      expect(controller?.signal.aborted).toBe(true);
      await vi.waitFor(() => expect(abortRequestsFor(publish, result.runId)).toHaveLength(1));
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  // A server that never saw the run finds it through the thread lease (#28310).
  it('the thread-abort route asks the Inngest worker to stop the thread lease owner on a server that never saw the run', async () => {
    const durableAgent = makeDurable('abort-thread-cold');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const leaseOwner = vi
      .spyOn(agentThreadStreamRuntime, 'getThreadLeaseOwnerRunId')
      .mockResolvedValue('run-on-another-server');
    try {
      await expect(
        durableAgent.__abortThreadStreamAcrossProcesses({ threadId: 'cold-t', resourceId: 'cold-r' }),
      ).resolves.toBe(true);
      expect(abortRequestsFor(publish, 'run-on-another-server')).toHaveLength(1);
    } finally {
      leaseOwner.mockRestore();
    }
  });

  it('the thread-abort route leaves the lease owner alone when expectedRunId names another run', async () => {
    const durableAgent = makeDurable('abort-thread-cold-stale');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const leaseOwner = vi
      .spyOn(agentThreadStreamRuntime, 'getThreadLeaseOwnerRunId')
      .mockResolvedValue('run-on-another-server');
    try {
      await expect(
        durableAgent.__abortThreadStreamAcrossProcesses({
          threadId: 'cold-t',
          resourceId: 'cold-r',
          expectedRunId: 'an-earlier-run',
        }),
      ).resolves.toBe(false);
      expect(abortRequestsFor(publish, 'run-on-another-server')).toHaveLength(0);
    } finally {
      leaseOwner.mockRestore();
    }
  });

  it('abortThreadStream publishes nothing when expectedRunId does not match the active run', async () => {
    const durableAgent = makeDurable('abort-thread-stale');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const threadId = 'abort-thread-stale-t';
    const resourceId = 'abort-thread-stale-r';
    const { result, sendSpy } = await startThreadRun(durableAgent, threadId, resourceId);

    try {
      expect(durableAgent.abortThreadStream({ threadId, resourceId, expectedRunId: 'some-other-run' })).toBe(false);
      await new Promise(resolve => setTimeout(resolve, 10));
      expect(abortRequestsFor(publish, result.runId)).toHaveLength(0);
      expect(globalRunRegistry.get(result.runId)?.abortController?.signal.aborted).toBe(false);
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  it('abortThreadStream returns false and publishes nothing for a thread without an active run', async () => {
    const durableAgent = makeDurable('abort-thread-idle');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');

    expect(durableAgent.abortThreadStream({ threadId: 'idle-t', resourceId: 'idle-r' })).toBe(false);
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(publish.mock.calls.filter(([topic]: any[]) => String(topic).startsWith('agent.control.'))).toHaveLength(0);
  });

  // #26538: the step worker may be another process, so an external abortSignal
  // must publish the abort request just like result.abort().
  it('an external abortSignal asks the worker to abort the run', async () => {
    const durableAgent = makeDurable('abort-external-signal');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue(undefined as any);
    const external = new AbortController();
    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], { abortSignal: external.signal });

    try {
      expect(abortRequestsFor(publish, result.runId)).toHaveLength(0);
      external.abort(new Error('external-cancel'));
      expect(globalRunRegistry.get(result.runId)?.abortSignal?.aborted).toBe(true);
      await vi.waitFor(() => expect(abortRequestsFor(publish, result.runId)).toHaveLength(1));
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  it('abortRunStream asks the worker to abort a run this process does not know', async () => {
    const durableAgent = makeDurable('abort-run-remote');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const runId = 'abort-run-remote-run';

    expect(typeof durableAgent.abortRunStream(runId)).toBe('boolean');
    await vi.waitFor(() => expect(abortRequestsFor(publish, runId)).toHaveLength(1));
  });

  it('abortRunStream flips the local controller of a run started here and reports it aborted', async () => {
    const durableAgent = makeDurable('abort-run-local');
    const publish = vi.spyOn(durableAgent.pubsub, 'publish');
    const { result, sendSpy } = await startThreadRun(durableAgent, 'abort-run-local-t', 'abort-run-local-r');

    try {
      const controller = globalRunRegistry.get(result.runId)?.abortController;
      expect(durableAgent.abortRunStream(result.runId)).toBe(true);
      expect(controller?.signal.aborted).toBe(true);
      await vi.waitFor(() => expect(abortRequestsFor(publish, result.runId)).toHaveLength(1));
    } finally {
      result.cleanup();
      sendSpy.mockRestore();
    }
  });

  it("abortRunStream never aborts another Mastra instance's run with the same runId", async () => {
    const durableAgent = makeDurable('abort-run-other-app');
    new Mastra({ agents: { mine: durableAgent as any }, storage: new InMemoryStore(), logger: false });
    const runId = 'abort-run-other-app-run';
    const otherController = new AbortController();
    globalRunRegistry.set(runId, { mastra: new Mastra({ logger: false }), abortController: otherController } as any);

    try {
      expect(durableAgent.abortRunStream(runId)).toBe(false);
      expect(otherController.signal.aborted).toBe(false);
    } finally {
      globalRunRegistry.delete(runId);
    }
  });

  it('does not throw when publishing the abort request fails', async () => {
    const durableAgent = makeDurable('abort-run-publish-fails');
    vi.spyOn(durableAgent.pubsub, 'publish').mockRejectedValue(new Error('transport down'));

    expect(() => durableAgent.abortRunStream('abort-run-publish-fails-run')).not.toThrow();
    await new Promise(resolve => setTimeout(resolve, 10));
  });
});

describe('background task finished while untilIdle is open (#29785)', () => {
  const inngest = new Inngest({
    id: 'create-inngest-agent-bg-notify',
    baseUrl: `http://localhost:${INNGEST_PORT}`,
  });

  function makeRegistered(id: string) {
    const storage = new InMemoryStore();
    const durableAgent = createInngestAgent({
      agent: new Agent({
        id,
        name: id,
        instructions: 'Test',
        model: createMockModel() as any,
        memory: new Memory({ storage }),
      }),
      inngest,
    });
    (durableAgent.pubsub as any).inner = new EventEmitterPubSub();
    const mastra = new Mastra({
      agents: { [id]: durableAgent as any },
      storage,
      backgroundTasks: { enabled: true },
      logger: false,
    });
    // The durable tool-call step resolves the owner like this before notifying it.
    const owner = Object.values(mastra.listAgents()).find(a => a.id === id) as any;
    return { durableAgent, owner };
  }

  function finishedTask(threadId: string, resourceId: string) {
    return {
      threadId,
      resourceId,
      taskId: 'task-1',
      toolCallId: 'call-1',
      toolName: 'brew',
      status: 'completed' as const,
    };
  }

  it('does not wake the thread when an untilIdle stream is open for it', async () => {
    const { durableAgent, owner } = makeRegistered('bg-notify-open');
    const sendSpy = vi.spyOn(inngest as any, 'send').mockResolvedValue(undefined as any);
    const signalSpy = vi.spyOn(durableAgent.agent, 'sendSignal');
    const threadId = 'bg-notify-open-t';
    const resourceId = 'bg-notify-open-r';

    const result = await durableAgent.stream([{ role: 'user', content: 'hi' }], {
      untilIdle: true,
      memory: { thread: threadId, resource: resourceId },
    } as any);
    try {
      await vi.waitFor(() => expect(owner.__untilIdleHandlesBackgroundTask(threadId, resourceId, 'probe')).toBe(true));

      await owner.__notifyBackgroundTaskFinished(finishedTask(threadId, resourceId));

      expect(signalSpy).not.toHaveBeenCalled();
    } finally {
      (result as any).cleanup?.();
      durableAgent.abortThreadStream({ threadId, resourceId, localOnly: true } as any);
      sendSpy.mockRestore();
    }
  });

  it('still wakes the thread when no untilIdle stream is open', async () => {
    const { durableAgent, owner } = makeRegistered('bg-notify-idle');
    const signalSpy = vi.spyOn(durableAgent.agent, 'sendSignal').mockReturnValue({
      signal: { id: 'sig-1' },
      accepted: Promise.resolve({ action: 'woke' }),
    } as any);

    expect(owner.__untilIdleHandlesBackgroundTask('bg-notify-idle-t', 'bg-notify-idle-r', 'task-1')).toBe(false);
    await owner.__notifyBackgroundTaskFinished(finishedTask('bg-notify-idle-t', 'bg-notify-idle-r'));

    expect(signalSpy).toHaveBeenCalledTimes(1);
    expect(signalSpy.mock.calls[0]?.[0]).toMatchObject({ type: 'notification', tagName: 'background-task' });
    expect(signalSpy.mock.calls[0]?.[1]).toMatchObject({
      threadId: 'bg-notify-idle-t',
      resourceId: 'bg-notify-idle-r',
    });
  });
});
