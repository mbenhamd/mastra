import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { createTool } from '@mastra/core/tools';
import { Client, InMemoryTransport } from '@modelcontextprotocol/client';
import { CfWorkerJsonSchemaValidator } from '@modelcontextprotocol/client/validators/cf-worker';
import type { Server } from '@modelcontextprotocol/server';
import { z } from 'zod';
import { MCPClient } from '../client/configuration.js';
import { MCPServer } from '../server/server.js';

// A host run under `--disallow-code-generation-from-strings` that runs an MCPServer with no
// custom jsonSchemaValidator: exercises both HTTP tool calls with outputSchema (paired with
// MCPClient) and SDK Server.elicitInput response validation against a JSON Schema.
const mcpServer = new MCPServer({
  name: 'no-codegen-server',
  version: '1.0.0',
  tools: {
    echo: createTool({
      id: 'echo',
      description: 'Echoes text',
      inputSchema: z.object({ text: z.string() }),
      outputSchema: z.object({ echoed: z.string() }),
      execute: async ({ text }) => ({ echoed: text }),
    }),
  },
});

const httpServer = createServer((req, res) => {
  void mcpServer.startHTTP({
    url: new URL(req.url ?? '/mcp', 'http://127.0.0.1'),
    httpPath: '/mcp',
    req,
    res,
  });
});

const baseUrl = await new Promise<URL>(resolve => {
  httpServer.listen(0, '127.0.0.1', () => {
    const { port } = httpServer.address() as AddressInfo;
    resolve(new URL(`http://127.0.0.1:${port}/mcp`));
  });
});

const mcpClient = new MCPClient({
  id: 'no-codegen-client',
  servers: { local: { url: baseUrl } },
});

try {
  const tools = await mcpClient.listTools();
  const toolResult = await tools.local_echo!.execute!({ text: 'hello' }, {} as never);
  console.log(JSON.stringify({ check: 'http-tool', result: toolResult }));

  // Exercise Server._jsonSchemaValidator directly via Server.elicitInput over InMemoryTransport.
  const serverInstance = (mcpServer as unknown as { createServerInstance(): Server }).createServerInstance();
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  let nextResponse: Record<string, string | number | boolean | string[]> = { name: 'Ada', count: 2 };
  const rawClient = new Client(
    { name: 'elicit-client', version: '1.0.0' },
    {
      capabilities: { elicitation: { form: {} } },
      jsonSchemaValidator: new CfWorkerJsonSchemaValidator(),
    },
  );
  rawClient.setRequestHandler('elicitation/create', async () => ({
    action: 'accept' as const,
    content: nextResponse,
  }));

  await Promise.all([serverInstance.connect(serverTransport), rawClient.connect(clientTransport)]);
  try {
    const requestedSchema = {
      type: 'object' as const,
      properties: {
        name: { type: 'string' as const },
        count: { type: 'number' as const },
      },
      required: ['name', 'count'],
    };

    const validElicit = await serverInstance.elicitInput({
      mode: 'form',
      message: 'Confirm details',
      requestedSchema,
    });
    console.log(JSON.stringify({ check: 'elicit-valid', result: validElicit }));

    nextResponse = { name: 'Ada', count: 'not-a-number' };
    try {
      await serverInstance.elicitInput({
        mode: 'form',
        message: 'Confirm details',
        requestedSchema,
      });
      console.log(JSON.stringify({ check: 'elicit-invalid', error: 'unexpectedly accepted' }));
    } catch (error) {
      console.log(
        JSON.stringify({
          check: 'elicit-invalid',
          error: error instanceof Error ? error.message : String(error),
        }),
      );
    }
  } finally {
    await rawClient.close();
    await serverInstance.close();
  }
} finally {
  await mcpClient.disconnect();
  await mcpServer.close();
  httpServer.close();
}
