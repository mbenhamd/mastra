import { once } from 'node:events';
import { createServer } from 'node:http';
import type { IncomingHttpHeaders } from 'node:http';
import { describe, expect, it } from 'vitest';
import { MastraAuthNeon } from './index';

describe('Neon credential requests', () => {
  it.each(['sign-in', 'sign-up'])('keeps Mastra credentials out of %s requests to Neon', async action => {
    const received: IncomingHttpHeaders[] = [];
    const server = createServer((req, res) => {
      received.push(req.headers);
      req.resume();
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ user: { id: 'user-1', email: 'test@example.com', name: 'Test' } }));
    });
    server.listen(0, '127.0.0.1');
    try {
      await once(server, 'listening');
      const address = server.address();
      if (!address || typeof address === 'string') throw new Error('Expected a TCP port');
      const auth = new MastraAuthNeon({ baseUrl: `http://127.0.0.1:${address.port}/neondb/auth` });
      const request = new Request('https://mastra.example/api/auth/credentials/' + action, {
        headers: {
          Authorization: 'Bearer mastra-token',
          Cookie: 'mastra_session=abc',
          Origin: 'https://studio.example',
          'User-Agent': 'mastra-auth-neon-test',
        },
      });

      if (action === 'sign-in') await auth.signIn('test@example.com', 'password', request);
      else await auth.signUp('test@example.com', 'password', 'Test', request);

      expect(received).toHaveLength(1);
      expect(received[0]).toMatchObject({
        'content-type': 'application/json',
        origin: 'https://studio.example',
        'user-agent': 'mastra-auth-neon-test',
      });
      expect(received[0]).not.toHaveProperty('authorization');
      expect(received[0]).not.toHaveProperty('cookie');
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });
});
