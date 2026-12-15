---
'@mastra/core': patch
---

Route Meta `muse-ember-*` models through `/v1/responses` with per-call `reasoning.effort`, stateless encrypted reasoning replay, and `prompt_cache_key` preservation, and register `meta/muse-ember-1.0` and `meta/muse-ember-1.1`.

```ts
const model = 'meta/muse-ember-1.1';
const providerOptions = {
  openai: { reasoningEffort: 'low', store: false, promptCacheKey: 'thread-1' },
};
```
