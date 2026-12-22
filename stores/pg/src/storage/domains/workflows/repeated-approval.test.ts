import { afterAll, beforeAll, describe } from 'vitest';
import { describeRepeatedApprovalCases } from '../../../../../../packages/core/src/agent/durable/test-utils/repeated-approval-cases';
import { PostgresStore } from '../../index';
import { TEST_CONFIG } from '../../test-utils';

// Postgres latches the status of a storage v1 run that was stored as ended, also after its row is deleted.
describe('Postgres agent runs approved more than once', () => {
  const schemaName = `repeated_approval_${Date.now()}`;
  const open = async () => {
    const storage = new PostgresStore({ ...TEST_CONFIG, id: 'repeated-approval', schemaName });
    await storage.init();
    return storage;
  };
  let admin: PostgresStore;
  beforeAll(async () => {
    admin = await open();
  }, 60_000);
  afterAll(async () => {
    await admin.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
    await admin.close();
  }, 60_000);

  // Each case closes the store it ran on.
  describeRepeatedApprovalCases({ createStorage: open });
});
