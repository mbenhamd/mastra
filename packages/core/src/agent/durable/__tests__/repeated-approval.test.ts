import { describe } from 'vitest';
import { InMemoryStore } from '../../../storage';
import { describeRepeatedApprovalCases } from '../test-utils/repeated-approval-cases';

describe('InMemory agent runs approved more than once', () => {
  describeRepeatedApprovalCases({ createStorage: async () => new InMemoryStore() });
});
