import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { EventEmitterPubSub } from '../../events/event-emitter';
import { Agent } from '../agent';
import { AgentThreadStreamRuntime, agentThreadStreamRuntime } from '../thread-stream-runtime';
import { withTimeout } from './signals-test-utils';

describe('Agent signals: thread serialization', () => {
  beforeEach(() => {
    agentThreadStreamRuntime.resetForTests();
  });

  describe('same-agent thread serialization', () => {
    const threadId = 'same-agent-wait-thread';
    const resourceId = 'same-agent-wait-user';

    const registerRunningRun = async (
      runtime: AgentThreadStreamRuntime,
      agent: Agent<any, any, any, any>,
      runId: string,
    ) => {
      let finish!: () => void;
      const finished = new Promise<void>(resolve => {
        finish = resolve;
      });
      const output = {
        runId,
        status: 'running',
        fullStream: new ReadableStream({
          start(controller) {
            void finished.then(() => controller.close());
          },
        }),
        _waitUntilFinished: () => finished,
      } as any;
      // Fork (PF-6640 sync): non-strict registerRun returns the run's completion watcher, which
      // settles only when the run finishes, so it is observed rather than awaited here.
      const completion = runtime.registerRun(agent, output, {
        memory: { thread: threadId, resource: resourceId },
      } as any);
      void completion?.catch(() => {});
      return {
        output,
        finish: () => {
          output.status = 'success';
          finish();
        },
      };
    };

    it('serializes a new same-agent stream() behind an actively running record', async () => {
      const runtime = new AgentThreadStreamRuntime();
      const agent = { id: 'same-agent-wait-agent' } as Agent<any, any, any, any>;
      const run = await registerRunningRun(runtime, agent, 'same-agent-wait-run-1');

      // Fork (PF-4402, PF-6640 sync): waitForCrossAgentThreadRun never serializes a same-agent
      // stream; the same-agent contender parks on its thread-run reservation instead (the fork's
      // "parks a same-agent reservation retry behind an actively running record" case).
      let resolved = false;
      const wait = runtime
        .waitForThreadRunReservation(
          {
            runId: 'same-agent-wait-run-2',
            memory: { thread: threadId, resource: resourceId },
          },
          undefined,
          agent.id,
        )
        .then(() => {
          resolved = true;
        });
      await new Promise(resolve => setTimeout(resolve, 25));
      expect(resolved).toBe(false);

      run.finish();
      await withTimeout(wait, 'Timed out waiting for the same-agent wait to release');
      expect(resolved).toBe(true);
    });

    it('does not wait when the caller targets the active run (continuation)', async () => {
      const runtime = new AgentThreadStreamRuntime();
      const agent = { id: 'same-agent-continuation-agent' } as Agent<any, any, any, any>;
      const run = await registerRunningRun(runtime, agent, 'same-agent-continuation-run');

      await withTimeout(
        runtime.waitForCrossAgentThreadRun(agent, {
          memory: { thread: threadId, resource: resourceId },
          runId: 'same-agent-continuation-run',
        }),
        'Continuation wait should resolve immediately',
      );

      run.finish();
    });

    it('does not wait on a same-agent suspended record', async () => {
      const runtime = new AgentThreadStreamRuntime();
      const agent = { id: 'same-agent-suspended-agent' } as Agent<any, any, any, any>;
      const run = await registerRunningRun(runtime, agent, 'same-agent-suspended-run');
      run.output.status = 'suspended';

      await withTimeout(
        runtime.waitForCrossAgentThreadRun(agent, { memory: { thread: threadId, resource: resourceId } }),
        'Suspended-record wait should resolve immediately',
      );

      run.finish();
    });

    it('keeps blocking a same-agent contender during a partial resume with sibling suspensions', async () => {
      const runtime = new AgentThreadStreamRuntime();
      const pubsub = new EventEmitterPubSub();
      const publish = vi.spyOn(pubsub, 'publish');
      const agent = { id: 'same-agent-partial-resume-agent' } as Agent<any, any, any, any>;
      const runId = 'same-agent-partial-resume-run';
      const options = { memory: { thread: threadId, resource: resourceId } } as any;

      let finishRun!: () => void;
      const finished = new Promise<void>(resolve => {
        finishRun = resolve;
      });
      let parts!: ReadableStreamDefaultController<unknown>;
      const output = {
        runId,
        status: 'running',
        fullStream: new ReadableStream({
          start(controller) {
            parts = controller;
          },
        }),
        _waitUntilFinished: () => finished,
      } as any;
      // Fork (PF-6640 sync): registerRun returns the run's completion watcher; observe it.
      void runtime.registerRun(agent, output, options, pubsub, { continuation: 'across-suspension' })?.catch(() => {});

      // Two sibling tool calls suspend within the same segment.
      parts.enqueue({ type: 'tool-call-approval', runId, payload: { toolCallId: 'call-1', toolName: 'one' } });
      parts.enqueue({ type: 'tool-call-approval', runId, payload: { toolCallId: 'call-2', toolName: 'two' } });
      await vi.waitFor(() =>
        expect(
          publish.mock.calls.filter(([, event]) => (event as any).data?.part?.type === 'tool-call-approval'),
        ).toHaveLength(2),
      );
      output.status = 'suspended';

      // Fully suspended: a same-agent contender must not wait on human input.
      await withTimeout(
        runtime.waitForCrossAgentThreadRun(agent, options, pubsub, false),
        'Fully suspended wait should resolve immediately',
      );

      // Resume only call-1. call-2 stays suspended, but the resumed segment is
      // actively executing — a new same-agent run must wait for it.
      let finishResumed!: () => void;
      const resumedFinished = new Promise<void>(resolve => {
        finishResumed = resolve;
      });
      const resumed = {
        runId,
        status: 'running',
        consumeStream: async () => {},
        _waitUntilFinished: () => resumedFinished,
      } as any;
      expect(runtime.continueRun(agent, resumed, { ...options, toolCallId: 'call-1' }, pubsub)).toBe(true);

      // PF-4402 decision C (PF-6640 sync): the fork's copy of this case is skipped because it
      // asserts the opposite of the fork contract. Same-agent turns serialize on the thread
      // reservation, and waitForCrossAgentThreadRun only orders cross-agent work, so a same-agent
      // contender is not held here even while the resumed segment runs.
      await withTimeout(
        runtime.waitForCrossAgentThreadRun(agent, options, pubsub, false),
        'A same-agent contender must not wait in waitForCrossAgentThreadRun',
      );

      // However, waitForThreadRunReservation MUST NOT rotate the thread away from the actively
      // executing resumed segment even though sibling tool call `call-2` remains suspended.
      let contenderRotated = false;
      const contenderWait = runtime
        .waitForThreadRunReservation(
          { runId: 'contender-during-partial-resume', memory: options.memory },
          pubsub,
          agent.id,
          agent,
        )
        .then(() => {
          contenderRotated = true;
        });
      await new Promise(resolve => setTimeout(resolve, 40));
      expect(contenderRotated).toBe(false);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBe(runId);

      // The partial resume settles back to suspended with sibling `call-2` still pending and
      // WITHOUT emitting another `tool-call-approval` event or finishing the outer continuation.
      // The contender must unblock and rotate the thread immediately instead of waiting for human input.
      resumed.status = 'suspended';
      finishResumed();
      await withTimeout(
        contenderWait,
        'Contender should unblock once the partial resume segment parks again with sibling suspended',
      );
      expect(contenderRotated).toBe(true);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBe('contender-during-partial-resume');
      runtime.releaseThreadRunReservation('contender-during-partial-resume', pubsub);
      output.status = 'success';
      finishRun();
    });

    it('unblocks a contender via parkContinuedSegment when a closeOnSuspend:false partial resume parks without emitting a new suspension event', async () => {
      const runtime = new AgentThreadStreamRuntime();
      const pubsub = new EventEmitterPubSub();
      const publish = vi.spyOn(pubsub, 'publish');
      const agent = { id: 'same-agent-park-continued-agent' } as Agent<any, any, any, any>;
      const runId = 'same-agent-park-continued-run';
      const options = { memory: { thread: `${threadId}-park`, resource: resourceId } } as any;

      let finishRun!: () => void;
      const finished = new Promise<void>(resolve => {
        finishRun = resolve;
      });
      let parts!: ReadableStreamDefaultController<unknown>;
      const output = {
        runId,
        status: 'running',
        fullStream: new ReadableStream({
          start(controller) {
            parts = controller;
          },
        }),
        _waitUntilFinished: () => finished,
      } as any;
      void runtime.registerRun(agent, output, options, pubsub, { continuation: 'across-suspension' })?.catch(() => {});

      parts.enqueue({ type: 'tool-call-approval', runId, payload: { toolCallId: 'call-1', toolName: 'one' } });
      parts.enqueue({ type: 'tool-call-approval', runId, payload: { toolCallId: 'call-2', toolName: 'two' } });
      await vi.waitFor(() =>
        expect(
          publish.mock.calls.filter(([, event]) => (event as any).data?.part?.type === 'tool-call-approval'),
        ).toHaveLength(2),
      );
      output.status = 'suspended';

      // Model durable `resume()` with `closeOnSuspend: false`: the resumed segment's stream stays
      // open (`status: 'running'`, `_waitUntilFinished` never settles) while `settleExecution` observes
      // `result.status === 'suspended'` and calls `parkContinuedSegment`.
      const resumed = {
        runId,
        status: 'running',
        consumeStream: async () => {},
        _waitUntilFinished: () => new Promise<void>(() => {}),
      } as any;
      expect(runtime.continueRun(agent, resumed, { ...options, toolCallId: 'call-1' }, pubsub)).toBe(true);

      let contenderRotated = false;
      const contenderWait = runtime
        .waitForThreadRunReservation(
          { runId: 'contender-park-continued', memory: options.memory },
          pubsub,
          agent.id,
          agent,
        )
        .then(() => {
          contenderRotated = true;
        });
      await new Promise(resolve => setTimeout(resolve, 40));
      expect(contenderRotated).toBe(false);

      expect(runtime.parkContinuedSegment(runId, resumed, pubsub)).toBe(true);
      await withTimeout(contenderWait, 'Contender should unblock once parkContinuedSegment re-parks the run');
      expect(contenderRotated).toBe(true);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: `${threadId}-park` }, pubsub)).toBe(
        'contender-park-continued',
      );
      runtime.releaseThreadRunReservation('contender-park-continued', pubsub);
      output.status = 'success';
      finishRun();
    });

    it('does not falsely announce suspension when a partial resume reader fails, and wakes contenders on a cold partial resume with restored sibling metadata', async () => {
      const runtime = new AgentThreadStreamRuntime();
      const pubsub = new EventEmitterPubSub();
      const publish = vi.spyOn(pubsub, 'publish');

      // 1. Failed resume reader must NOT falsely park or wake contenders as suspended.
      const failAgent = { id: 'partial-resume-fail-reader-agent' } as Agent<any, any, any, any>;
      const failRunId = 'partial-resume-fail-reader-run';
      const failOptions = { memory: { thread: `${threadId}-fail-reader`, resource: resourceId } } as any;
      let finishFailRun!: () => void;
      const failFinished = new Promise<void>(resolve => {
        finishFailRun = resolve;
      });
      let failParts!: ReadableStreamDefaultController<unknown>;
      const failOutput = {
        runId: failRunId,
        status: 'running',
        fullStream: new ReadableStream({
          start(controller) {
            failParts = controller;
          },
        }),
        _waitUntilFinished: () => failFinished,
      } as any;
      void runtime
        .registerRun(failAgent, failOutput, failOptions, pubsub, { continuation: 'across-suspension' })
        ?.catch(() => {});
      failParts.enqueue({
        type: 'tool-call-approval',
        runId: failRunId,
        payload: { toolCallId: 'c1', toolName: 'one' },
      });
      failParts.enqueue({
        type: 'tool-call-approval',
        runId: failRunId,
        payload: { toolCallId: 'c2', toolName: 'two' },
      });
      await vi.waitFor(() =>
        expect(
          publish.mock.calls.filter(([, event]) => (event as any).data?.part?.type === 'tool-call-approval'),
        ).toHaveLength(2),
      );
      failOutput.status = 'suspended';

      let finishFailedResumed!: () => void;
      const failedResumedFinished = new Promise<void>(resolve => {
        finishFailedResumed = resolve;
      });
      const failedResumed = {
        runId: failRunId,
        status: 'running',
        consumeStream: async () => {},
        _waitUntilFinished: () => failedResumedFinished,
      } as any;
      expect(runtime.continueRun(failAgent, failedResumed, { ...failOptions, toolCallId: 'c1' }, pubsub)).toBe(true);

      let failedContenderRotated = false;
      const failedContenderAbort = new AbortController();
      const failedContenderWait = runtime
        .waitForThreadRunReservation(
          {
            runId: 'contender-after-reader-failure',
            memory: failOptions.memory,
            abortSignal: failedContenderAbort.signal,
          },
          pubsub,
          failAgent.id,
          failAgent,
        )
        .then(() => {
          failedContenderRotated = true;
        });

      // Wait until contender is parked behind the actively running partial resume, then fail the
      // resume reader (`status: 'failed'`, NOT `'suspended'`): neither the already-waiting contender
      // nor a newly arriving contender may rotate the thread prematurely.
      await new Promise(resolve => setTimeout(resolve, 25));
      expect(failedContenderRotated).toBe(false);
      failedResumed.status = 'failed';
      finishFailedResumed();
      await new Promise(resolve => setTimeout(resolve, 40));
      expect(failedContenderRotated).toBe(false);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: `${threadId}-fail-reader` }, pubsub)).toBe(failRunId);
      const lateFailAbort = new AbortController();
      let lateFailRotated = false;
      const lateFailWait = runtime
        .waitForThreadRunReservation(
          {
            runId: 'contender-after-reader-failure-2',
            memory: failOptions.memory,
            abortSignal: lateFailAbort.signal,
          },
          pubsub,
          failAgent.id,
          failAgent,
        )
        .then(() => {
          lateFailRotated = true;
        });
      await new Promise(resolve => setTimeout(resolve, 30));
      expect(lateFailRotated).toBe(false);
      lateFailAbort.abort(new Error('done-fail-reader-2'));
      await expect(lateFailWait).rejects.toThrow('done-fail-reader-2');
      failedContenderAbort.abort(new Error('done-fail-reader'));
      await expect(failedContenderWait).rejects.toThrow('done-fail-reader');
      failOutput.status = 'failed';
      finishFailRun();

      // 2. Cold partial resume on a fresh host (registered via `registerRun` with no prior local
      // suspension events and an open `closeOnSuspend: false` stream): `parkContinuedSegment` with
      // restored authoritative sibling metadata must park the record and immediately wake contenders.
      const coldAgent = { id: 'cold-partial-resume-agent' } as Agent<any, any, any, any>;
      const coldRunId = 'cold-partial-resume-run';
      const coldThreadId = `${threadId}-cold-partial`;
      const coldOptions = { runId: coldRunId, memory: { thread: coldThreadId, resource: resourceId } } as any;
      let finishColdRun!: () => void;
      const coldFinished = new Promise<void>(resolve => {
        finishColdRun = resolve;
      });
      const coldOutput = {
        runId: coldRunId,
        status: 'running',
        fullStream: new ReadableStream({
          start() {
            // Stays open across suspension (`closeOnSuspend: false`) without emitting a new approval chunk.
          },
        }),
        _waitUntilFinished: () => coldFinished,
      } as any;
      await runtime.registerRun(coldAgent, coldOutput, coldOptions, pubsub, {
        continuation: 'across-suspension',
        stepOwner: () => undefined,
      });

      let coldContenderRotated = false;
      const coldContenderWait = runtime
        .waitForThreadRunReservation(
          { runId: 'contender-after-cold-partial', memory: coldOptions.memory },
          pubsub,
          coldAgent.id,
          coldAgent,
        )
        .then(() => {
          coldContenderRotated = true;
        });
      await new Promise(resolve => setTimeout(resolve, 40));
      expect(coldContenderRotated).toBe(false);

      // Without restored metadata, cold host has no local suspension info so parkContinuedSegment returns false.
      expect(runtime.parkContinuedSegment(coldRunId, coldOutput, pubsub)).toBe(false);
      // With restored authoritative sibling metadata from the persisted workflow snapshot, it parks and wakes contenders.
      expect(
        runtime.parkContinuedSegment(coldRunId, coldOutput, pubsub, [
          { toolCallId: 'call-2', toolName: 'two', kind: 'approval' },
        ]),
      ).toBe(true);
      await withTimeout(
        coldContenderWait,
        'Contender should unblock once cold partial resume restores sibling metadata',
      );
      expect(coldContenderRotated).toBe(true);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: coldThreadId }, pubsub)).toBe(
        'contender-after-cold-partial',
      );
      runtime.releaseThreadRunReservation('contender-after-cold-partial', pubsub);
      coldOutput.status = 'success';
      finishColdRun();
    });

    it('still waits on a different-agent running record', async () => {
      const runtime = new AgentThreadStreamRuntime();
      const owner = { id: 'other-agent-owner' } as Agent<any, any, any, any>;
      const run = await registerRunningRun(runtime, owner, 'other-agent-run');

      let resolved = false;
      const wait = runtime
        .waitForCrossAgentThreadRun({ id: 'other-agent-contender' } as Agent<any, any, any, any>, {
          memory: { thread: threadId, resource: resourceId },
        })
        .then(() => {
          resolved = true;
        });
      await new Promise(resolve => setTimeout(resolve, 25));
      expect(resolved).toBe(false);

      run.finish();
      await withTimeout(wait, 'Timed out waiting for the cross-agent wait to release');
      expect(resolved).toBe(true);
    });

    it('serializes two concurrent agent.stream() calls on the same thread', async () => {
      let concurrent = 0;
      let maxConcurrent = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => {
          concurrent += 1;
          maxConcurrent = Math.max(maxConcurrent, concurrent);
          await new Promise(resolve => setTimeout(resolve, 25));
          concurrent -= 1;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
              { type: 'text-start', id: 'text-1' },
              { type: 'text-delta', id: 'text-1', delta: 'serialized response' },
              { type: 'text-end', id: 'text-1' },
              {
                type: 'finish',
                finishReason: 'stop',
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
            ]),
          };
        },
      });
      const agent = new Agent({
        id: 'concurrent-stream-agent',
        name: 'Concurrent Stream Agent',
        instructions: 'Test',
        model,
      });
      const memory = { thread: 'concurrent-stream-thread', resource: 'concurrent-stream-user' };

      const [first, second] = await Promise.all([
        agent.stream('first message', { memory }),
        agent.stream('second message', { memory }),
      ]);
      await Promise.all([first.consumeStream(), second.consumeStream()]);

      expect(maxConcurrent).toBe(1);
    });
  });
});
