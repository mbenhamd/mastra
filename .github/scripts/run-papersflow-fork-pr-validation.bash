#!/usr/bin/env bash

set -euo pipefail

VALIDATOR_REPOSITORY_ROOT="$(git rev-parse --show-toplevel)"
# TypeScript 7 keeps the compiler API in the upstream typescript-classic alias.
# Select from manifest metadata so pre-install admission needs no dependencies.
TYPESCRIPT_MODULE_PATH="$(node - "$VALIDATOR_REPOSITORY_ROOT" <<'NODE'
const fs = require('node:fs');
const path = require('node:path');
const root = process.argv[2];
const manifestPath = path.join(root, 'package.json');
const manifest = fs.existsSync(manifestPath) ? JSON.parse(fs.readFileSync(manifestPath, 'utf8')) : {};
const compilerPackage = Object.hasOwn(manifest.devDependencies ?? {}, 'typescript-classic')
  ? 'typescript-classic'
  : 'typescript';
process.stdout.write(path.join(root, 'node_modules', compilerPackage));
NODE
)"
readonly VALIDATOR_REPOSITORY_ROOT TYPESCRIPT_MODULE_PATH
PACKED_DECLARATION_CHECK="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/check-packed-declaration-fixture.mjs"
readonly PACKED_DECLARATION_CHECK
readonly PG_PERFORMANCE_INDEX_UNIT_TEST='stores/pg/src/storage/performance-indexes/performance-indexes.test.ts'
readonly PG_PERFORMANCE_INDEX_UNIT_CONFIG='stores/pg/vitest.perf.config.ts'
readonly MEMORY_SOURCE_FENCE_PG_TEST='packages/memory/integration-tests/src/source-write-fence-pg.test.ts'

pf558_config() {
  PF558_PR_NUMBER="${PAPERSFLOW_PF558_PR_NUMBER:-266}"
  PF558_HEAD_REPOSITORY="${PAPERSFLOW_PF558_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF558_HEAD_REF="${PAPERSFLOW_PF558_HEAD_REF:-feature/pf-558-upstream-sync-20260714}"
  PF558_BASE_REF="${PAPERSFLOW_PF558_BASE_REF:-main}"
  PF558_MERGE_COMMIT="${PAPERSFLOW_PF558_MERGE_COMMIT:-56b439e70131ed553b56041609701d073d1b9f4a}"
  PF558_FORK_PARENT="${PAPERSFLOW_PF558_FORK_PARENT:-02b1f450bec836b63aa7224a565838edbcb13e2c}"
  PF558_UPSTREAM_PARENT="${PAPERSFLOW_PF558_UPSTREAM_PARENT:-899997e52c6a1f05089f3e7ead3ebd64b6036eea}"
  PF558_PACKAGE_JSON_SHA256="${PAPERSFLOW_PF558_PACKAGE_JSON_SHA256:-626a82759c7dc79883eb14ea0ff9a2e25be7e027ac9932c86d9d229117a77e93}"
  PF558_SERVER_PACKAGE_JSON_SHA256="${PAPERSFLOW_PF558_SERVER_PACKAGE_JSON_SHA256:-93cc906bfc540917e19972ec922d01ff17753142d0fe03a20227c858afddd5ad}"
  PF558_WORKSPACE_SHA256="${PAPERSFLOW_PF558_WORKSPACE_SHA256:-768f91f814be021bfe09b79ec178d0e8a676ad07f0a5e6d5257da5de5d4b82f0}"
  PF558_LOCKFILE_SHA256="${PAPERSFLOW_PF558_LOCKFILE_SHA256:-4a686859ab820a2d19ae0ba5c66194b50678596f8dde7a5beb23cde917aee9f2}"
  PF558_PI_TUI_PATCH_SHA256="${PAPERSFLOW_PF558_PI_TUI_PATCH_SHA256:-88572df39a8452647fa073db5bc0907de3f1cb04c52c4559c8cc6e662973818b}"
  readonly \
    PF558_PR_NUMBER PF558_HEAD_REPOSITORY PF558_HEAD_REF PF558_BASE_REF \
    PF558_MERGE_COMMIT PF558_FORK_PARENT PF558_UPSTREAM_PARENT \
    PF558_PACKAGE_JSON_SHA256 PF558_SERVER_PACKAGE_JSON_SHA256 PF558_WORKSPACE_SHA256 \
    PF558_LOCKFILE_SHA256 PF558_PI_TUI_PATCH_SHA256
}

pf2009_config() {
  PF2009_PR_NUMBER="${PAPERSFLOW_PF2009_PR_NUMBER:-277}"
  PF2009_HEAD_REPOSITORY="${PAPERSFLOW_PF2009_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF2009_HEAD_REF="${PAPERSFLOW_PF2009_HEAD_REF:-feature/pf-2009-upstream-refresh-20260715}"
  PF2009_BASE_REF="${PAPERSFLOW_PF2009_BASE_REF:-main}"
  PF2009_PRIMARY_MERGE_COMMIT="${PAPERSFLOW_PF2009_PRIMARY_MERGE_COMMIT:-5cf253ed58e7bd0eddf128093bf6999081e45590}"
  PF2009_FORK_PARENT="${PAPERSFLOW_PF2009_FORK_PARENT:-000ead5619e49859586467f849c4efddd1d6196b}"
  PF2009_PRIMARY_UPSTREAM_PARENT="${PAPERSFLOW_PF2009_PRIMARY_UPSTREAM_PARENT:-bd2f1d274d05e60e2366f005ea0d94d5cea0d5ff}"
  PF2009_LATEST_MERGE_COMMIT="${PAPERSFLOW_PF2009_LATEST_MERGE_COMMIT:-7a860dbb43bd6498fe7c9c6f374638256c102eb2}"
  PF2009_LATEST_FIRST_PARENT="${PAPERSFLOW_PF2009_LATEST_FIRST_PARENT:-2583bd763122e6625aa13b15b46979a0631d360e}"
  PF2009_LATEST_UPSTREAM_PARENT="${PAPERSFLOW_PF2009_LATEST_UPSTREAM_PARENT:-78c079612cc3e0c800984459711275b0241e0bfe}"
  PF2009_PACKAGE_JSON_SHA256="${PAPERSFLOW_PF2009_PACKAGE_JSON_SHA256:-48d931b08963ccd0f2b141f2ede020e44658b0bc43d4286fec192079ae651a3f}"
  PF2009_SERVER_PACKAGE_JSON_SHA256="${PAPERSFLOW_PF2009_SERVER_PACKAGE_JSON_SHA256:-2c4af475beaa7c27eb598a2d10b5ee470e81302861e0a81236ffae14079be224}"
  PF2009_WORKSPACE_SHA256="${PAPERSFLOW_PF2009_WORKSPACE_SHA256:-768f91f814be021bfe09b79ec178d0e8a676ad07f0a5e6d5257da5de5d4b82f0}"
  PF2009_LOCKFILE_SHA256="${PAPERSFLOW_PF2009_LOCKFILE_SHA256:-175c451edf808b31b397e5730951bc63eafb147d0b78ce56c6ae534f705b166c}"
  PF2009_DEPENDENCY_GRAPH_SHA256="${PAPERSFLOW_PF2009_DEPENDENCY_GRAPH_SHA256:-6e0e838e04ea7e301dd1dd475e54c57452f69a5d367d34877600319ea89f3ee5}"
  readonly \
    PF2009_PR_NUMBER PF2009_HEAD_REPOSITORY PF2009_HEAD_REF PF2009_BASE_REF \
    PF2009_PRIMARY_MERGE_COMMIT PF2009_FORK_PARENT PF2009_PRIMARY_UPSTREAM_PARENT \
    PF2009_LATEST_MERGE_COMMIT PF2009_LATEST_FIRST_PARENT PF2009_LATEST_UPSTREAM_PARENT \
    PF2009_PACKAGE_JSON_SHA256 PF2009_SERVER_PACKAGE_JSON_SHA256 PF2009_WORKSPACE_SHA256 \
    PF2009_LOCKFILE_SHA256 PF2009_DEPENDENCY_GRAPH_SHA256
}

pf3553_config() {
  PF3553_PR_NUMBER="${PAPERSFLOW_PF3553_PR_NUMBER:-373}"
  PF3553_HEAD_REPOSITORY="${PAPERSFLOW_PF3553_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF3553_HEAD_REF="${PAPERSFLOW_PF3553_HEAD_REF:-feature/pf-3553-selected-routes}"
  PF3553_BASE_REF="${PAPERSFLOW_PF3553_BASE_REF:-main}"
  PF3553_BASE_SURFACE_SHA256="${PAPERSFLOW_PF3553_BASE_SURFACE_SHA256:-2e08146bdcac60f3982fb9110146cc0c3d0a03849906bfd82b0fdec415c36103}"
  PF3553_HEAD_SURFACE_SHA256="${PAPERSFLOW_PF3553_HEAD_SURFACE_SHA256:-5b24ac62752863ad58b6bb00ab801c56c1ff3c1942968e5bb6e752dda8e277d6}"
  readonly PF3553_PR_NUMBER PF3553_HEAD_REPOSITORY PF3553_HEAD_REF \
    PF3553_BASE_REF PF3553_BASE_SURFACE_SHA256 \
    PF3553_HEAD_SURFACE_SHA256
}

pf3553_base_ref_allowed() {
  [[ "$1" == "$PF3553_BASE_REF" ]]
}

pf3553_reviewed_paths() {
  cat <<'EOF'
.changeset/calm-routes-select.md
.changeset/lean-fastify-select.md
docs/src/content/en/docs/server/server-adapters.mdx
packages/server/package.json
packages/server/src/server/server-adapter/http-logging.test.ts
packages/server/src/server/server-adapter/index.test.ts
packages/server/src/server/server-adapter/index.ts
packages/server/src/server/server-adapter/routes/harness.ts
packages/server/src/server/server-adapter/selected-import-closure.test.ts
packages/server/src/server/server-adapter/selected.test.ts
packages/server/src/server/server-adapter/selected.ts
packages/server/tsdown.config.ts
server-adapters/fastify/package.json
server-adapters/fastify/src/__tests__/selected-import-closure.test.ts
server-adapters/fastify/src/__tests__/selected-package-exports.test.ts
server-adapters/fastify/src/__tests__/selected-routes.test.ts
server-adapters/fastify/src/index.ts
server-adapters/fastify/src/selected.ts
server-adapters/fastify/test-fixtures/selected-package-types/consumer.cts
server-adapters/fastify/test-fixtures/selected-package-types/consumer.mts
server-adapters/fastify/test-fixtures/selected-package-types/tsconfig.json
server-adapters/fastify/tsdown.config.ts
EOF
}

pf3553_surface_digest() {
  local revision="${1:?revision is required}"
  local path entry

  while IFS= read -r path; do
    entry="$(git ls-tree "$revision" -- "$path")"
    printf '%s\t%s\n' "$path" "${entry:-missing}"
  done < <(pf3553_reviewed_paths) |
    sha256sum |
    awk '{print $1}'
}

verify_pf3553_reviewed_surface() (
  local base_revision="${1:?base revision is required}"
  local head_revision="${2:?head revision is required}"
  local merge_base expected_paths actual_paths base_digest head_digest

  merge_base="$(git merge-base "$base_revision" "$head_revision")"
  expected_paths="$(mktemp)"
  actual_paths="$(mktemp)"
  trap 'rm -f "$expected_paths" "$actual_paths"' EXIT

  pf3553_reviewed_paths | LC_ALL=C sort > "$expected_paths"
  git diff --no-renames --name-only "$merge_base..$head_revision" |
    LC_ALL=C sort > "$actual_paths"
  if ! cmp -s "$expected_paths" "$actual_paths"; then
    echo 'PF-3553 changed paths differ from the reviewed selected-route surface:' >&2
    diff -u "$expected_paths" "$actual_paths" >&2 || true
    return 1
  fi

  base_digest="$(pf3553_surface_digest "$merge_base")"
  head_digest="$(pf3553_surface_digest "$head_revision")"
  if [[ "$base_digest" != "$PF3553_BASE_SURFACE_SHA256" ]]; then
    echo 'PF-3553 reviewed base files changed after the selected-route review.' >&2
    echo "expected: $PF3553_BASE_SURFACE_SHA256" >&2
    echo "actual:   $base_digest" >&2
    return 1
  fi
  if [[ "$head_digest" != "$PF3553_HEAD_SURFACE_SHA256" ]]; then
    echo 'PF-3553 selected-route file identities differ from the reviewed head.' >&2
    echo "expected: $PF3553_HEAD_SURFACE_SHA256" >&2
    echo "actual:   $head_digest" >&2
    return 1
  fi
)

pf4051_config() {
  PF4051_HEAD_REPOSITORY="${PAPERSFLOW_PF4051_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF4051_HEAD_REF="${PAPERSFLOW_PF4051_HEAD_REF:-feature/pf-4051-mastra-upstream-sync-2de367c9-r4}"
  PF4051_BASE_REF="${PAPERSFLOW_PF4051_BASE_REF:-main}"
  PF4051_PENDING_MERGE_COMMIT='PENDING_PF4051_MERGE_COMMIT'
  PF4051_PENDING_REVIEWED_TREE='PENDING_PF4051_REVIEWED_TREE'
  PF4051_MERGE_COMMIT="${PAPERSFLOW_PF4051_MERGE_COMMIT:-ad02d168cca4021e4404d45b8929504ffc9b6eb0}"
  PF4051_FORK_PARENT="${PAPERSFLOW_PF4051_FORK_PARENT:-0aefcaca3f58d2a807176c9c9b85151e917067a5}"
  PF4051_MAIN_PARENT="${PAPERSFLOW_PF4051_MAIN_PARENT:-831f841b713550b76026c7c52041a6a6889360d3}"
  PF4051_UPSTREAM_PARENT="${PAPERSFLOW_PF4051_UPSTREAM_PARENT:-2de367c9399c5fe51ea1db2d5821107591f7a7b4}"
  PF4051_REVIEWED_TREE="${PAPERSFLOW_PF4051_REVIEWED_TREE:-419ad412281a6468f50737f225b25ea214b28ca9}"
  PF4051_TRUSTED_MAIN="${PAPERSFLOW_PF4051_TRUSTED_MAIN:-831f841b713550b76026c7c52041a6a6889360d3}"
  readonly \
    PF4051_TRUSTED_MAIN \
    PF4051_HEAD_REPOSITORY PF4051_HEAD_REF PF4051_BASE_REF PF4051_MERGE_COMMIT \
    PF4051_FORK_PARENT PF4051_MAIN_PARENT PF4051_UPSTREAM_PARENT PF4051_REVIEWED_TREE \
    PF4051_PENDING_MERGE_COMMIT PF4051_PENDING_REVIEWED_TREE
}

pf4163_config() {
  PF4163_HEAD_REPOSITORY="${PAPERSFLOW_PF4163_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF4163_HEAD_REF="${PAPERSFLOW_PF4163_HEAD_REF:-feature/pf-4163-mastra-upstream-sync-23c232d7}"
  PF4163_BASE_REF="${PAPERSFLOW_PF4163_BASE_REF:-main}"
  PF4163_PENDING_MERGE_COMMIT='PENDING_PF4163_MERGE_COMMIT'
  PF4163_PENDING_FORK_PARENT='PENDING_PF4163_FORK_PARENT'
  PF4163_PENDING_REVIEWED_TREE='PENDING_PF4163_REVIEWED_TREE'
  PF4163_PENDING_CORRECTION_HEAD='PENDING_PF4163_CORRECTION_HEAD'
  PF4163_PENDING_CORRECTION_TREE='PENDING_PF4163_CORRECTION_TREE'
  # S is the reviewed source merge. R is pinned only after its ordinary
  # correction commit and tree have completed review.
  PF4163_MERGE_COMMIT="${PAPERSFLOW_PF4163_MERGE_COMMIT:-d82d954d4f0cf863b9e5a2634122eb5c2d904efc}"
  PF4163_FORK_PARENT="${PAPERSFLOW_PF4163_FORK_PARENT:-207efdbf9920909d9444709849791d0a6d42fdfd}"
  PF4163_UPSTREAM_PARENT="${PAPERSFLOW_PF4163_UPSTREAM_PARENT:-23c232d780afe4fca07f7729f2d698cc15bb1d20}"
  PF4163_REVIEWED_TREE="${PAPERSFLOW_PF4163_REVIEWED_TREE:-4840e0ce8c48c9b85c1fd23beab43125877001a6}"
  PF4163_CORRECTION_HEAD="${PAPERSFLOW_PF4163_CORRECTION_HEAD:-b298af9673713b64da4c87c5192fd324bd2035fc}"
  PF4163_CORRECTION_TREE="${PAPERSFLOW_PF4163_CORRECTION_TREE:-18619ba2efff2305f3f25142fdfb877297a2cf61}"
  readonly \
    PF4163_HEAD_REPOSITORY PF4163_HEAD_REF PF4163_BASE_REF \
    PF4163_MERGE_COMMIT PF4163_FORK_PARENT PF4163_UPSTREAM_PARENT PF4163_REVIEWED_TREE \
    PF4163_CORRECTION_HEAD PF4163_CORRECTION_TREE \
    PF4163_PENDING_MERGE_COMMIT PF4163_PENDING_FORK_PARENT PF4163_PENDING_REVIEWED_TREE \
    PF4163_PENDING_CORRECTION_HEAD PF4163_PENDING_CORRECTION_TREE
}

pf4163_install_allowlist() {
  # This is the complete frozen install-path surface generated from the
  # reviewed F...S source diff, using recursive native Git pathspecs. The
  # six manually resolved graph files are recorded separately in the source
  # provenance manifest and are a subset of this 115-path surface.
  # Source surface: F=207efdbf9920909d9444709849791d0a6d42fdfd,
  # S=d82d954d4f0cf863b9e5a2634122eb5c2d904efc,
  # list SHA-256=37b646e8c8516937d26ea892fa77eadc3ac0e586238240da45c8a027f8bda4dc.
  cat <<'EOF'
auth/studio/package.json
browser/_test-utils/package.json
browser/agent-browser/package.json
browser/firecrawl/package.json
browser/stagehand/package.json
client-sdks/ai-sdk/package.json
client-sdks/client-js/package.json
client-sdks/react/package.json
deployers/cloud/package.json
deployers/cloudflare/package.json
deployers/netlify/package.json
deployers/sandbox/package.json
deployers/vercel/package.json
docs/package.json
e2e-tests/experiment-worker/package.json
e2e-tests/experiment-worker/pnpm-lock.yaml
e2e-tests/workspace-compat/package.json
explorations/longmemeval/package.json
integrations/livekit/package.json
integrations/opencode/package.json
mastracode/factory/package.json
mastracode/mastra-factory/package.json
mastracode/sdk/package.json
mastracode/tui/package.json
mastracode/web/package.json
observability/_examples/otel-bridge/agent-hub/package.json
observability/_examples/otel-bridge/agent-hub/pnpm-lock.yaml
observability/_examples/otel-bridge/agent-hub/pnpm-workspace.yaml
observability/arize/package.json
observability/arthur/package.json
observability/braintrust/package.json
observability/datadog/package.json
observability/deepeval/package.json
observability/laminar/package.json
observability/langfuse/package.json
observability/langsmith/package.json
observability/mastra/package.json
observability/otel-bridge/package.json
observability/otel-exporter/package.json
observability/posthog/package.json
observability/sentry/package.json
packages/_changeset-cli/package.json
packages/_config/package.json
packages/_external-types/package.json
packages/_internals/auth/package.json
packages/_internals/voice/package.json
packages/_internals/workspace/package.json
packages/_llm-recorder/package.json
packages/_test-utils/package.json
packages/_types-builder/package.json
packages/_vendored/ai_v4/package.json
packages/_vendored/ai_v5/package.json
packages/_vendored/ai_v6/package.json
packages/_vendored/ai_v7/package.json
packages/agent-builder/package.json
packages/cli/package.json
packages/core/package.json
packages/create-mastra/package.json
packages/deployer/package.json
packages/editor/package.json
packages/evals/package.json
packages/loggers/package.json
packages/mcp-docs-server/package.json
packages/mcp/package.json
packages/memory/package.json
packages/playground-ui/package.json
packages/playground/package.json
packages/rag/package.json
packages/schema-compat/package.json
packages/server/package.json
pnpm-lock.yaml
pnpm-workspace.yaml
pubsub/redis-streams/package.json
pubsub/valkey-streams/package.json
server-adapters/elysia/package.json
server-adapters/express/package.json
server-adapters/fastify/package.json
server-adapters/hono/package.json
server-adapters/koa/package.json
server-adapters/nestjs/package.json
server-adapters/next/package.json
server-adapters/tanstack-start/package.json
stores/_test-utils/package.json
stores/clickhouse/package.json
stores/convex/package.json
stores/dsql/package.json
stores/duckdb/package.json
stores/elasticsearch/package.json
stores/libsql/package.json
stores/mongodb/package.json
stores/mssql/package.json
stores/mysql/package.json
stores/oracledb/package.json
stores/pg/package.json
stores/redis/package.json
stores/spanner/package.json
stores/turso/package.json
stores/upstash/package.json
stores/valkey/package.json
voice/google-gemini-live-api/package.json
voice/openai-realtime-api/package.json
voice/xai-realtime-api/package.json
workflows/inngest/package.json
workflows/temporal/package.json
workspaces/_test-utils/package.json
workspaces/archil/package.json
workspaces/blaxel/package.json
workspaces/cloudflare-sandbox/package.json
workspaces/daytona/package.json
workspaces/docker/package.json
workspaces/e2b-desktop/package.json
workspaces/e2b/package.json
workspaces/platform-workspace/package.json
workspaces/s3/package.json
workspaces/vercel/package.json
EOF
}

pf6640_config() {
  PF6640_HEAD_REPOSITORY="${PAPERSFLOW_PF6640_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF6640_HEAD_REF="${PAPERSFLOW_PF6640_HEAD_REF:-sync/pf-6640-upstream-f3e1b23}"
  PF6640_BASE_REF="${PAPERSFLOW_PF6640_BASE_REF:-main}"
  PF6640_MERGE_COMMIT="${PAPERSFLOW_PF6640_MERGE_COMMIT:-6a106a276614ca1e5f43f1a66034ee853f6ebc1b}"
  PF6640_FORK_PARENT="${PAPERSFLOW_PF6640_FORK_PARENT:-e18ac94db971c17aef796ec1db53de86d1163e81}"
  PF6640_UPSTREAM_PARENT="${PAPERSFLOW_PF6640_UPSTREAM_PARENT:-f3e1b2378633089ce4cb0f9f6e87e0347b353d64}"
  PF6640_REVIEWED_TREE="${PAPERSFLOW_PF6640_REVIEWED_TREE:-91875e3b7523be1e9e9cf6a24b5370c058c6cfed}"
  readonly \
    PF6640_HEAD_REPOSITORY PF6640_HEAD_REF PF6640_BASE_REF PF6640_MERGE_COMMIT \
    PF6640_FORK_PARENT PF6640_UPSTREAM_PARENT PF6640_REVIEWED_TREE
}

pf11637_config() {
  PF11637_HEAD_REPOSITORY="${PAPERSFLOW_PF11637_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF11637_HEAD_REF="${PAPERSFLOW_PF11637_HEAD_REF:-sync/pf-11637-upstream-a8c2f95}"
  PF11637_BASE_REF="${PAPERSFLOW_PF11637_BASE_REF:-main}"
  PF11637_MERGE_COMMIT="${PAPERSFLOW_PF11637_MERGE_COMMIT:-977fc502e51ad75b762ba39a2a2c2c39cd821099}"
  PF11637_FORK_PARENT="${PAPERSFLOW_PF11637_FORK_PARENT:-ce0c22c061a3528abb07c158b7eb4db799892eb8}"
  PF11637_UPSTREAM_PARENT="${PAPERSFLOW_PF11637_UPSTREAM_PARENT:-a8c2f95baadc92c4d2832993ecd99a2c50a78278}"
  PF11637_REVIEWED_TREE="${PAPERSFLOW_PF11637_REVIEWED_TREE:-553b908eef76b6ade805b98fc1eb99d9c3ecb313}"
  PF11637_CORRECTION_HEAD="${PAPERSFLOW_PF11637_CORRECTION_HEAD:-4f4fc89db4bda2b00ab38aef25a3a140b8dd8ae0}"
  PF11637_CORRECTION_TREE="${PAPERSFLOW_PF11637_CORRECTION_TREE:-659db0c55d3545a2c93abcc3431b184ed157d2e4}"
  readonly \
    PF11637_HEAD_REPOSITORY PF11637_HEAD_REF PF11637_BASE_REF PF11637_MERGE_COMMIT \
    PF11637_FORK_PARENT PF11637_UPSTREAM_PARENT PF11637_REVIEWED_TREE \
    PF11637_CORRECTION_HEAD PF11637_CORRECTION_TREE
}

pf5928_config() {
  PF5928_HEAD_REPOSITORY="${PAPERSFLOW_PF5928_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF5928_HEAD_REF="${PAPERSFLOW_PF5928_HEAD_REF:-feature/pf-5928-mastra-upstream-sync-b0f7f91e}"
  PF5928_BASE_REF="${PAPERSFLOW_PF5928_BASE_REF:-main}"
  PF5928_MERGE_COMMIT="${PAPERSFLOW_PF5928_MERGE_COMMIT:-e0b0239679623253616219b88c3505fdd2d8ca69}"
  PF5928_FORK_PARENT="${PAPERSFLOW_PF5928_FORK_PARENT:-ce29e0431af2e9df3f8eb52b9c51283d2a1b7603}"
  PF5928_UPSTREAM_PARENT="${PAPERSFLOW_PF5928_UPSTREAM_PARENT:-b0f7f91eb667f15e188b861759b4c4a5761ec233}"
  PF5928_REVIEWED_TREE="${PAPERSFLOW_PF5928_REVIEWED_TREE:-012b68cdcd39e8966ab3ed9da4b1600b3b2765b7}"
  readonly \
    PF5928_HEAD_REPOSITORY PF5928_HEAD_REF PF5928_BASE_REF PF5928_MERGE_COMMIT \
    PF5928_FORK_PARENT PF5928_UPSTREAM_PARENT PF5928_REVIEWED_TREE
}

pf4402_config() {
  PF4402_HEAD_REPOSITORY="${PAPERSFLOW_PF4402_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF4402_HEAD_REF="${PAPERSFLOW_PF4402_HEAD_REF:-feature/pf-4402-mastra-upstream-sync-ae7ba436}"
  PF4402_BASE_REF="${PAPERSFLOW_PF4402_BASE_REF:-main}"
  PF4402_MERGE_COMMIT="${PAPERSFLOW_PF4402_MERGE_COMMIT:-b3ef9bdf3d707e9156f5fd0b4003d53623fd9c51}"
  PF4402_FORK_PARENT="${PAPERSFLOW_PF4402_FORK_PARENT:-3529c198790cf9e0d13995050c74e7953c1a87ed}"
  PF4402_UPSTREAM_PARENT="${PAPERSFLOW_PF4402_UPSTREAM_PARENT:-ae7ba43637dc7097c1bb4cfcc00d22e917d30007}"
  PF4402_REVIEWED_TREE="${PAPERSFLOW_PF4402_REVIEWED_TREE:-248c8e4268dc450b744f62e30e8547c7143d51c5}"
  readonly \
    PF4402_HEAD_REPOSITORY PF4402_HEAD_REF PF4402_BASE_REF PF4402_MERGE_COMMIT \
    PF4402_FORK_PARENT PF4402_UPSTREAM_PARENT PF4402_REVIEWED_TREE
}

pf3375_config() {
  PF3375_HEAD_REPOSITORY="${PAPERSFLOW_PF3375_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF3375_HEAD_REF="${PAPERSFLOW_PF3375_HEAD_REF:-feature/pf-3375-mastra-upstream-sync-372b1a71}"
  PF3375_BASE_REF="${PAPERSFLOW_PF3375_BASE_REF:-main}"
  PF3375_MERGE_COMMIT="${PAPERSFLOW_PF3375_MERGE_COMMIT:-69cbed9fcacc118a7b26b04e1f2815e53f22917f}"
  PF3375_FORK_PARENT="${PAPERSFLOW_PF3375_FORK_PARENT:-e5f5f4a5dd3c58a06a17f931d49d8f1567783cd4}"
  PF3375_UPSTREAM_PARENT="${PAPERSFLOW_PF3375_UPSTREAM_PARENT:-372b1a71d670deeb958e4fa3d7cfeddef225a617}"
  PF3375_REVIEWED_TREE="${PAPERSFLOW_PF3375_REVIEWED_TREE:-728c6408525c0f31ec57905aebc739432a8dfa81}"
  readonly \
    PF3375_HEAD_REPOSITORY PF3375_HEAD_REF PF3375_BASE_REF PF3375_MERGE_COMMIT \
    PF3375_FORK_PARENT PF3375_UPSTREAM_PARENT PF3375_REVIEWED_TREE
}

pf3020_config() {
  PF3020_HEAD_REPOSITORY="${PAPERSFLOW_PF3020_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF3020_HEAD_REF="${PAPERSFLOW_PF3020_HEAD_REF:-feature/pf-3020-mastra-upstream-sync-b8ce7ec9}"
  PF3020_BASE_REF="${PAPERSFLOW_PF3020_BASE_REF:-main}"
  PF3020_MERGE_COMMIT="${PAPERSFLOW_PF3020_MERGE_COMMIT:-a89fbab3c65d17cd4673b5fc308f3bd7fb4fb7c6}"
  PF3020_FORK_PARENT="${PAPERSFLOW_PF3020_FORK_PARENT:-ae3b0916b6a7735cb48fa34d68b8035b4848c7d5}"
  PF3020_UPSTREAM_PARENT="${PAPERSFLOW_PF3020_UPSTREAM_PARENT:-b8ce7ec96e39343c6c2f36d12d68a9ad816c09f7}"
  PF3020_REVIEWED_TREE="${PAPERSFLOW_PF3020_REVIEWED_TREE:-b2f1f62166e3902e394e1075562e0da6dcd0cdb3}"
  readonly \
    PF3020_HEAD_REPOSITORY PF3020_HEAD_REF PF3020_BASE_REF PF3020_MERGE_COMMIT \
    PF3020_FORK_PARENT PF3020_UPSTREAM_PARENT PF3020_REVIEWED_TREE
}

pf2576_config() {
  PF2576_HEAD_REPOSITORY="${PAPERSFLOW_PF2576_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF2576_HEAD_REF="${PAPERSFLOW_PF2576_HEAD_REF:-papersflow/pf-2576-upstream-sync-20260801}"
  PF2576_BASE_REF="${PAPERSFLOW_PF2576_BASE_REF:-main}"
  PF2576_MERGE_COMMIT="${PAPERSFLOW_PF2576_MERGE_COMMIT:-c888fb1d2f82a85f09f9f55d051a4f7cf4c06e41}"
  PF2576_FORK_PARENT="${PAPERSFLOW_PF2576_FORK_PARENT:-a29df1a5084245138b52c148875763ee5498a495}"
  PF2576_UPSTREAM_PARENT="${PAPERSFLOW_PF2576_UPSTREAM_PARENT:-cc85af24250f406f43fa8ef736f1bee6855dc57a}"
  PF2576_REVIEWED_TREE="${PAPERSFLOW_PF2576_REVIEWED_TREE:-9fa41d62d7176c8773a2b5cc41814d6a53b2a20a}"
  readonly \
    PF2576_HEAD_REPOSITORY PF2576_HEAD_REF PF2576_BASE_REF PF2576_MERGE_COMMIT \
    PF2576_FORK_PARENT PF2576_UPSTREAM_PARENT PF2576_REVIEWED_TREE
}

pf2247_config() {
  PF2247_HEAD_REPOSITORY="${PAPERSFLOW_PF2247_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF2247_HEAD_REF="${PAPERSFLOW_PF2247_HEAD_REF:-feature/pf-2247-upstream-sync-a81d3c24}"
  PF2247_BASE_REF="${PAPERSFLOW_PF2247_BASE_REF:-main}"
  PF2247_MERGE_COMMIT="${PAPERSFLOW_PF2247_MERGE_COMMIT:-8dc172076b4fe7fbf984afe3bd0a7d76da21df12}"
  PF2247_FORK_PARENT="${PAPERSFLOW_PF2247_FORK_PARENT:-b2222c28f151592e396ff02a40c41ac8d6f0ca40}"
  PF2247_UPSTREAM_PARENT="${PAPERSFLOW_PF2247_UPSTREAM_PARENT:-a81d3c2499092b2c0578f5d8785ddc32e6f7bc39}"
  PF2247_REVIEWED_TREE="${PAPERSFLOW_PF2247_REVIEWED_TREE:-3b5ab0370820fc076bb8bc0fb864463fbb5bd4ed}"
  readonly \
    PF2247_HEAD_REPOSITORY PF2247_HEAD_REF PF2247_BASE_REF PF2247_MERGE_COMMIT \
    PF2247_FORK_PARENT PF2247_UPSTREAM_PARENT PF2247_REVIEWED_TREE
}

pf2042_config() {
  PF2042_INNGEST_TEST_BLOB="${PAPERSFLOW_PF2042_INNGEST_TEST_BLOB:-f6ce426a4f389d45c2c5f345cca5b511b4a85885}"
  PF2042_INNGEST_TEST_SHA256="${PAPERSFLOW_PF2042_INNGEST_TEST_SHA256:-f50ee827b50e669c16009ca492a87df81631e9ad8d65bd853d2fabacb5b56b34}"
  PF2042_INNGEST_COMPOSE_BLOB="${PAPERSFLOW_PF2042_INNGEST_COMPOSE_BLOB:-db69236f8e87d48f192d889e0951b7b972105935}"
  PF2042_INNGEST_COMPOSE_SHA256="${PAPERSFLOW_PF2042_INNGEST_COMPOSE_SHA256:-a71433863378c1bcb46a331598ee671efcb117e4d29ffb69d37f68c21b5ef267}"
  PF2042_INNGEST_ADAPTER_BLOB="${PAPERSFLOW_PF2042_INNGEST_ADAPTER_BLOB:-1318d79a99dd7a19149cd14aadade33d99167b5c}"
  PF2042_INNGEST_ADAPTER_SHA256="${PAPERSFLOW_PF2042_INNGEST_ADAPTER_SHA256:-260f3de91533e4234b0388c55ec8a55e985594bc882d14095372439d56dd61dc}"
  readonly \
    PF2042_INNGEST_TEST_BLOB PF2042_INNGEST_TEST_SHA256 \
    PF2042_INNGEST_COMPOSE_BLOB PF2042_INNGEST_COMPOSE_SHA256 \
    PF2042_INNGEST_ADAPTER_BLOB PF2042_INNGEST_ADAPTER_SHA256
}

pf2045_config() {
  PF2045_HEAD_REPOSITORY="${PAPERSFLOW_PF2045_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF2045_HEAD_REF="${PAPERSFLOW_PF2045_HEAD_REF:-feature/pf-2045-mastra-fork-merge-official-main-through-4fb4d881-before-the}"
  PF2045_BASE_REF="${PAPERSFLOW_PF2045_BASE_REF:-main}"
  PF2045_UPSTREAM_PARENT="${PAPERSFLOW_PF2045_UPSTREAM_PARENT:-4fb4d881bc107acee13890ad4d78661016c510ed}"
  PF2045_REHEARSED_BASE="${PAPERSFLOW_PF2045_REHEARSED_BASE:-711010569312141e3792be3e864ce20f010d433b}"
  PF2045_REHEARSED_TREE="${PAPERSFLOW_PF2045_REHEARSED_TREE:-61e80433d05f7bf97bd51950ebab786c0a829a29}"
  PF2045_UPSTREAM_DELTA_PATH_COUNT="${PAPERSFLOW_PF2045_UPSTREAM_DELTA_PATH_COUNT:-313}"
  PF2045_RECONCILED_PATH_COUNT="${PAPERSFLOW_PF2045_RECONCILED_PATH_COUNT:-312}"
  PF2045_CONFLICT_FILE_COUNT="${PAPERSFLOW_PF2045_CONFLICT_FILE_COUNT:-6}"
  PF2045_CONFLICT_STAGE_COUNT="${PAPERSFLOW_PF2045_CONFLICT_STAGE_COUNT:-18}"
  PF2045_CONFLICT_REGION_COUNT="${PAPERSFLOW_PF2045_CONFLICT_REGION_COUNT:-26}"
  PF2045_CONFLICT_STAGES="${PAPERSFLOW_PF2045_CONFLICT_STAGES:-$(cat <<'EOF'
100644 5d65c16bff06c8632e3c442167c4bfe0a14b8236 1	client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts
100644 93f17f2ad7b35bab03dc9c5fe578ef839c987b33 2	client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts
100644 9df5a5ef3ea077ffe73e66bd8e18813efe90e3c8 3	client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts
100644 0c23d10bbfc542c446fa615d01bb4de73a2c729e 1	client-sdks/ai-sdk/src/chat-route.ts
100644 18e2715d2273f73dbe4067024216b4ffef213e43 2	client-sdks/ai-sdk/src/chat-route.ts
100644 a7987e8d5d151e7227323b5c2309d2436e289715 3	client-sdks/ai-sdk/src/chat-route.ts
100644 ec49e9e4418809226773a98010b39d1121d022ea 1	packages/core/src/agent/utils.ts
100644 ba2f2c11b98019d71f4f6f689ccbb81febbbee1e 2	packages/core/src/agent/utils.ts
100644 3c1ea79fa05d8de722f588f8cc31e0b5269eb976 3	packages/core/src/agent/utils.ts
100644 a01701c323899b10e9c0145ae2f62c9f3a1b0f26 1	packages/server/src/server/handlers/agents.ts
100644 c56099bdd0207548e7ae85c71e3eb9c0fd1a2b52 2	packages/server/src/server/handlers/agents.ts
100644 7c0d9a104e449a8ae9770d507671415f8059eb48 3	packages/server/src/server/handlers/agents.ts
100644 3cc4556f8fd061e8a15cb545f64257f7dd77f993 1	pnpm-lock.yaml
100644 11f12c4885dc79ada34d724bb64e63f413f4eb2a 2	pnpm-lock.yaml
100644 25898723f430d02ecd8251d2b254b3608d4030a7 3	pnpm-lock.yaml
100644 5ace0c307607cacf36f7b120549b492cf867dfac 1	pnpm-workspace.yaml
100644 10c6a79cbf59cac968146ceae7c2e376471544af 2	pnpm-workspace.yaml
100644 fa4157364d838a3d32e6b9f28b0d888121d73752 3	pnpm-workspace.yaml
EOF
)}"
  PF2045_AI_SDK_APPROVAL_TEST_BLOB="${PAPERSFLOW_PF2045_AI_SDK_APPROVAL_TEST_BLOB:-df1710b70f62a4f4c3db5c11cf3eaec3fb02677b}"
  PF2045_AI_SDK_APPROVAL_TEST_SHA256="${PAPERSFLOW_PF2045_AI_SDK_APPROVAL_TEST_SHA256:-409d580dbaa37d7ea9f23e7d825f9d28df97db27a958a7a5da0a5ef89ff10d6a}"
  PF2045_AI_SDK_APPROVAL_E2E_BLOB="${PAPERSFLOW_PF2045_AI_SDK_APPROVAL_E2E_BLOB:-347dbf518e609c31207404541a3698775d491b9d}"
  PF2045_AI_SDK_APPROVAL_E2E_SHA256="${PAPERSFLOW_PF2045_AI_SDK_APPROVAL_E2E_SHA256:-591578986df9940167659b3d483a9f316a1fd2cd1e8b50c5c0259980ba42cb79}"
  PF2045_AI_SDK_CHAT_ROUTE_BLOB="${PAPERSFLOW_PF2045_AI_SDK_CHAT_ROUTE_BLOB:-e274c49eb7ba1dd7e0100754c85f92ea111be77c}"
  PF2045_AI_SDK_CHAT_ROUTE_SHA256="${PAPERSFLOW_PF2045_AI_SDK_CHAT_ROUTE_SHA256:-4cba0eaa885a8ea723458ac5743d056655b5470802665cec6f3af1ee14fa9af5}"
  PF2045_AI_SDK_CHANGESET_BLOB="${PAPERSFLOW_PF2045_AI_SDK_CHANGESET_BLOB:-fcf40a92208ced60beaadbdce9512070af6b0ce9}"
  PF2045_AI_SDK_CHANGESET_SHA256="${PAPERSFLOW_PF2045_AI_SDK_CHANGESET_SHA256:-b7bc0670a4f39b5b4781473a4a961c8eca6a2fe04af0fb3b15ed918df81932c7}"
  PF2045_AGENT_UTILS_BLOB="${PAPERSFLOW_PF2045_AGENT_UTILS_BLOB:-bcea886bbd2d562dabfd59d8fdbac4f9251c914e}"
  PF2045_AGENT_UTILS_SHA256="${PAPERSFLOW_PF2045_AGENT_UTILS_SHA256:-f87ab4652d7157b82db9d988c0efe6f7a5cb1e17914b8a35419eaab7a38cc9bb}"
  PF2045_AGENTS_BLOB="${PAPERSFLOW_PF2045_AGENTS_BLOB:-2374de06de2e73898b31844ad6ae672dcb9fa537}"
  PF2045_AGENTS_SHA256="${PAPERSFLOW_PF2045_AGENTS_SHA256:-d31254afb5b298b5df1b1f6ffac78d27bdd47aa04b3654304a9adc8b777d012b}"
  PF2045_LOCKFILE_BLOB="${PAPERSFLOW_PF2045_LOCKFILE_BLOB:-08a229cbba5a62352453959feabdca1be414195d}"
  PF2045_LOCKFILE_SHA256="${PAPERSFLOW_PF2045_LOCKFILE_SHA256:-1ad788bded52c41ba8b723e9098b1a77eb69f687a2378adfec906ce6ee5bccc0}"
  PF2045_WORKSPACE_BLOB="${PAPERSFLOW_PF2045_WORKSPACE_BLOB:-10c6a79cbf59cac968146ceae7c2e376471544af}"
  PF2045_WORKSPACE_SHA256="${PAPERSFLOW_PF2045_WORKSPACE_SHA256:-eeb02bff3f4b79eebca83103bf114f48c097a5d985ba72789a5a73a0408408fb}"
  readonly \
    PF2045_HEAD_REPOSITORY PF2045_HEAD_REF PF2045_BASE_REF PF2045_UPSTREAM_PARENT \
    PF2045_REHEARSED_BASE PF2045_REHEARSED_TREE \
    PF2045_UPSTREAM_DELTA_PATH_COUNT PF2045_RECONCILED_PATH_COUNT PF2045_CONFLICT_FILE_COUNT \
    PF2045_CONFLICT_STAGE_COUNT PF2045_CONFLICT_REGION_COUNT PF2045_CONFLICT_STAGES \
    PF2045_AI_SDK_APPROVAL_TEST_BLOB PF2045_AI_SDK_APPROVAL_TEST_SHA256 \
    PF2045_AI_SDK_APPROVAL_E2E_BLOB PF2045_AI_SDK_APPROVAL_E2E_SHA256 \
    PF2045_AI_SDK_CHAT_ROUTE_BLOB PF2045_AI_SDK_CHAT_ROUTE_SHA256 \
    PF2045_AI_SDK_CHANGESET_BLOB PF2045_AI_SDK_CHANGESET_SHA256 \
    PF2045_AGENT_UTILS_BLOB PF2045_AGENT_UTILS_SHA256 \
    PF2045_AGENTS_BLOB PF2045_AGENTS_SHA256 PF2045_LOCKFILE_BLOB PF2045_LOCKFILE_SHA256 \
    PF2045_WORKSPACE_BLOB PF2045_WORKSPACE_SHA256
}

verify_pf2045_reviewed_tree() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_tree_output merge_tree_status synthetic_tree expected_tree actual_tree
  local expected_stages actual_stages temporary_index merge_file_output
  local path blob expected_sha actual_sha head_entry
  local upstream_merge_base upstream_delta_path_count reconciled_path_count
  local conflict_file_count conflict_stage_count
  local base_blob ours_blob theirs_blob merge_file_status conflict_regions total_conflict_regions

  merge_tree_output="$(mktemp)"
  expected_stages="$(mktemp)"
  actual_stages="$(mktemp)"
  temporary_index="$(mktemp)"
  merge_file_output="$(mktemp)"
  rm -f "$temporary_index"
  trap 'rm -f "$merge_tree_output" "$expected_stages" "$actual_stages" "$temporary_index" "$merge_file_output"' EXIT

  upstream_merge_base="$(git merge-base "$BASE_SHA" "$PF2045_UPSTREAM_PARENT")"
  upstream_delta_path_count="$(
    git diff --no-renames --name-only "$upstream_merge_base..$PF2045_UPSTREAM_PARENT" |
      wc -l |
      tr -d ' '
  )"
  if [[ "$upstream_delta_path_count" != "$PF2045_UPSTREAM_DELTA_PATH_COUNT" ]]; then
    echo 'PF-2045 reviewed official-upstream delta path count changed.' >&2
    echo "expected: $PF2045_UPSTREAM_DELTA_PATH_COUNT" >&2
    echo "actual:   $upstream_delta_path_count" >&2
    return 1
  fi

  set +e
  git merge-tree --write-tree "$BASE_SHA" "$PF2045_UPSTREAM_PARENT" > "$merge_tree_output" 2>&1
  merge_tree_status=$?
  set -e
  if (( merge_tree_status != 1 )); then
    echo 'PF-2045 reviewed merge must produce exactly the six rehearsed content conflicts.' >&2
    cat "$merge_tree_output" >&2
    return 1
  fi

  synthetic_tree="$(sed -n '1p' "$merge_tree_output")"
  if ! [[ "$synthetic_tree" =~ ^[0-9a-f]{40,64}$ ]] ||
    [[ "$(git cat-file -t "$synthetic_tree" 2>/dev/null || true)" != tree ]]; then
    echo 'PF-2045 merge-tree did not produce a valid synthetic tree.' >&2
    cat "$merge_tree_output" >&2
    return 1
  fi

  printf '%s\n' "$PF2045_CONFLICT_STAGES" | LC_ALL=C sort > "$expected_stages"
  sed -nE '/^100644 [0-9a-f]{40,64} [123]\t.*$/p' "$merge_tree_output" |
    LC_ALL=C sort > "$actual_stages"
  conflict_stage_count="$(wc -l < "$actual_stages" | tr -d ' ')"
  conflict_file_count="$(cut -f2 "$actual_stages" | LC_ALL=C sort -u | wc -l | tr -d ' ')"
  if ! cmp -s "$expected_stages" "$actual_stages" ||
    [[ "$conflict_stage_count" != "$PF2045_CONFLICT_STAGE_COUNT" ]] ||
    [[ "$conflict_file_count" != "$PF2045_CONFLICT_FILE_COUNT" ]]; then
    echo "PF-2045 merge conflict inputs differ from the ${PF2045_CONFLICT_STAGE_COUNT} reviewed base/ours/theirs blobs." >&2
    diff -u "$expected_stages" "$actual_stages" >&2 || true
    cat "$merge_tree_output" >&2
    return 1
  fi

  total_conflict_regions=0
  while IFS= read -r path; do
    base_blob="$(awk -v path="$path" '$3 == 1 && $4 == path { print $2 }' "$actual_stages")"
    ours_blob="$(awk -v path="$path" '$3 == 2 && $4 == path { print $2 }' "$actual_stages")"
    theirs_blob="$(awk -v path="$path" '$3 == 3 && $4 == path { print $2 }' "$actual_stages")"
    set +e
    git merge-file -p --diff3 --object-id "$ours_blob" "$base_blob" "$theirs_blob" > "$merge_file_output"
    merge_file_status=$?
    set -e
    conflict_regions="$(grep -c '^<<<<<<< ' "$merge_file_output" || true)"
    if (( merge_file_status == 0 || conflict_regions == 0 )); then
      echo "PF-2045 reviewed conflict no longer produces a content conflict: $path" >&2
      return 1
    fi
    total_conflict_regions=$((total_conflict_regions + conflict_regions))
  done < <(cut -f2 "$actual_stages" | LC_ALL=C sort -u)
  if (( total_conflict_regions != PF2045_CONFLICT_REGION_COUNT )); then
    echo 'PF-2045 reviewed merge conflict-region count changed.' >&2
    echo "expected: $PF2045_CONFLICT_REGION_COUNT" >&2
    echo "actual:   $total_conflict_regions" >&2
    return 1
  fi

  while IFS='|' read -r path blob expected_sha; do
    if [[ "$(git cat-file -t "$blob" 2>/dev/null || true)" != blob ]]; then
      echo "PF-2045 reviewed content blob is unavailable: $path ($blob)" >&2
      return 1
    fi
    actual_sha="$(git cat-file blob "$blob" | sha256sum | awk '{print $1}')"
    if [[ "$actual_sha" != "$expected_sha" ]]; then
      echo "PF-2045 reviewed content SHA-256 mismatch: $path" >&2
      return 1
    fi
    head_entry="$(git ls-tree "$HEAD_SHA" -- "$path")"
    if [[ "$head_entry" != $'100644 blob '"$blob"$'\t'"$path" ]]; then
      echo "PF-2045 head does not contain the reviewed regular-file content: $path" >&2
      return 1
    fi
  done <<EOF
.changeset/fresh-donuts-divide.md|$PF2045_AI_SDK_CHANGESET_BLOB|$PF2045_AI_SDK_CHANGESET_SHA256
client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts|$PF2045_AI_SDK_APPROVAL_E2E_BLOB|$PF2045_AI_SDK_APPROVAL_E2E_SHA256
client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts|$PF2045_AI_SDK_APPROVAL_TEST_BLOB|$PF2045_AI_SDK_APPROVAL_TEST_SHA256
client-sdks/ai-sdk/src/chat-route.ts|$PF2045_AI_SDK_CHAT_ROUTE_BLOB|$PF2045_AI_SDK_CHAT_ROUTE_SHA256
packages/core/src/agent/utils.ts|$PF2045_AGENT_UTILS_BLOB|$PF2045_AGENT_UTILS_SHA256
packages/server/src/server/handlers/agents.ts|$PF2045_AGENTS_BLOB|$PF2045_AGENTS_SHA256
pnpm-lock.yaml|$PF2045_LOCKFILE_BLOB|$PF2045_LOCKFILE_SHA256
pnpm-workspace.yaml|$PF2045_WORKSPACE_BLOB|$PF2045_WORKSPACE_SHA256
EOF

  GIT_INDEX_FILE="$temporary_index" git read-tree "$synthetic_tree"
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_AI_SDK_CHANGESET_BLOB" .changeset/fresh-donuts-divide.md
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_AI_SDK_APPROVAL_E2E_BLOB" client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_AI_SDK_APPROVAL_TEST_BLOB" client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_AI_SDK_CHAT_ROUTE_BLOB" client-sdks/ai-sdk/src/chat-route.ts
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_AGENT_UTILS_BLOB" packages/core/src/agent/utils.ts
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_AGENTS_BLOB" packages/server/src/server/handlers/agents.ts
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_LOCKFILE_BLOB" pnpm-lock.yaml
  GIT_INDEX_FILE="$temporary_index" git update-index --add --cacheinfo \
    100644 "$PF2045_WORKSPACE_BLOB" pnpm-workspace.yaml
  expected_tree="$(GIT_INDEX_FILE="$temporary_index" git write-tree)"
  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$BASE_SHA" == "$PF2045_REHEARSED_BASE" && "$expected_tree" != "$PF2045_REHEARSED_TREE" ]]; then
    echo 'PF-2045 exact rehearsal no longer reconstructs its frozen reviewed tree.' >&2
    echo "expected: $PF2045_REHEARSED_TREE" >&2
    echo "actual:   $expected_tree" >&2
    return 1
  fi
  if [[ "$actual_tree" != "$expected_tree" ]]; then
    echo 'PF-2045 head tree does not match the reconstructed reviewed merge tree.' >&2
    echo "expected: $expected_tree" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  reconciled_path_count="$(
    git diff --no-renames --name-only "$BASE_SHA..$HEAD_SHA" |
      wc -l |
      tr -d ' '
  )"
  if [[ "$reconciled_path_count" != "$PF2045_RECONCILED_PATH_COUNT" ]]; then
    echo 'PF-2045 reviewed reconciled first-parent path count changed.' >&2
    echo "expected: $PF2045_RECONCILED_PATH_COUNT" >&2
    echo "actual:   $reconciled_path_count" >&2
    return 1
  fi
)

verify_pf4051_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_bases

  if [[ "$PF4051_MERGE_COMMIT" == "$PF4051_PENDING_MERGE_COMMIT" || \
    "$PF4051_REVIEWED_TREE" == "$PF4051_PENDING_REVIEWED_TREE" ]]; then
    echo 'PF-4051 exact-sync admission pins are pending; refusing admission.' >&2
    return 1
  fi

  if [[ "$HEAD_SHA" != "$PF4051_MERGE_COMMIT" ]]; then
    echo 'PF-4051 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF4051_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF4051_FORK_PARENT $PF4051_MAIN_PARENT" ]]; then
    echo 'PF-4051 head is not the exact reviewed two-parent reconciliation merge topology.' >&2
    echo "expected: $HEAD_SHA $PF4051_FORK_PARENT $PF4051_MAIN_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF4051_REVIEWED_TREE" ]]; then
    echo 'PF-4051 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF4051_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  # The source reconciles the frozen upstream sync with the landed fork main.
  # A later CI-only prerequisite shares exactly that main, never extra ancestry.
  if ! git merge-base --is-ancestor "$PF4051_TRUSTED_MAIN" "$BASE_SHA" ||
    ! git merge-base --is-ancestor "$PF4051_TRUSTED_MAIN" "$PF4051_MAIN_PARENT"; then
    echo 'PF-4051 protected base or main parent lacks the reviewed trusted ancestry.' >&2
    return 1
  fi
  protected_merge_bases="$(git merge-base --all "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_bases" != "$PF4051_TRUSTED_MAIN" ]]; then
    echo 'PF-4051 protected base and reviewed head do not have the exact reviewed intersection.' >&2
    echo "expected: $PF4051_TRUSTED_MAIN" >&2
    echo "actual:   $protected_merge_bases" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF4051_UPSTREAM_PARENT" "$PF4051_FORK_PARENT"; then
    echo 'PF-4051 source parent does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf4163_install_allowlist() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local expected_paths actual_paths
  expected_paths="$(mktemp)"
  actual_paths="$(mktemp)"
  trap 'rm -f "$expected_paths" "$actual_paths"' EXIT

  pf4163_install_allowlist | sort -u > "$expected_paths"
  git diff --no-renames --name-only "${BASE_SHA}...${HEAD_SHA}" -- \
    .npmrc .pnpmfile.cjs pnpmfile.cjs package.json pnpm-workspace.yaml pnpm-lock.yaml patches \
    ':(glob)**/.npmrc' ':(glob)**/.pnpmfile.cjs' ':(glob)**/pnpmfile.cjs' \
    ':(glob)**/package.json' ':(glob)**/pnpm-workspace.yaml' \
    ':(glob)**/pnpm-lock.yaml' ':(glob)**/patches/**' |
    sort -u > "$actual_paths"
  if ! cmp -s "$expected_paths" "$actual_paths"; then
    echo 'PF-4163 changed dependency-graph paths outside the frozen install allowlist:' >&2
    diff -u "$expected_paths" "$actual_paths" >&2 || true
    return 1
  fi
)

verify_pf4163_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local correction_topology actual_correction_tree source_topology actual_source_tree
  local protected_merge_bases

  if [[ "$PF4163_MERGE_COMMIT" == "$PF4163_PENDING_MERGE_COMMIT" || \
    "$PF4163_FORK_PARENT" == "$PF4163_PENDING_FORK_PARENT" || \
    "$PF4163_REVIEWED_TREE" == "$PF4163_PENDING_REVIEWED_TREE" || \
    "$PF4163_CORRECTION_HEAD" == "$PF4163_PENDING_CORRECTION_HEAD" || \
    "$PF4163_CORRECTION_TREE" == "$PF4163_PENDING_CORRECTION_TREE" ]]; then
    echo 'PF-4163 exact-sync admission pins are pending; refusing admission.' >&2
    return 1
  fi

  if [[ "$HEAD_SHA" != "$PF4163_CORRECTION_HEAD" ]]; then
    echo 'PF-4163 head is not the exact reviewed correction commit.' >&2
    echo "expected: $PF4163_CORRECTION_HEAD" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  correction_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$correction_topology" != "$HEAD_SHA $PF4163_MERGE_COMMIT" ]]; then
    echo 'PF-4163 correction head is not the exact reviewed single-parent correction atop the source merge.' >&2
    echo "expected: $HEAD_SHA $PF4163_MERGE_COMMIT" >&2
    echo "actual:   $correction_topology" >&2
    return 1
  fi

  actual_correction_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_correction_tree" != "$PF4163_CORRECTION_TREE" ]]; then
    echo 'PF-4163 correction head tree does not match the reviewed correction tree.' >&2
    echo "expected: $PF4163_CORRECTION_TREE" >&2
    echo "actual:   $actual_correction_tree" >&2
    return 1
  fi

  source_topology="$(git rev-list --parents -n 1 "$PF4163_MERGE_COMMIT")"
  if [[ "$source_topology" != "$PF4163_MERGE_COMMIT $PF4163_FORK_PARENT $PF4163_UPSTREAM_PARENT" ]]; then
    echo 'PF-4163 source merge is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $PF4163_MERGE_COMMIT $PF4163_FORK_PARENT $PF4163_UPSTREAM_PARENT" >&2
    echo "actual:   $source_topology" >&2
    return 1
  fi

  actual_source_tree="$(git rev-parse "$PF4163_MERGE_COMMIT^{tree}")"
  if [[ "$actual_source_tree" != "$PF4163_REVIEWED_TREE" ]]; then
    echo 'PF-4163 source merge tree does not match the reviewed source merge tree.' >&2
    echo "expected: $PF4163_REVIEWED_TREE" >&2
    echo "actual:   $actual_source_tree" >&2
    return 1
  fi

  # The source merge reconciles the exact fork main F with the reviewed official
  # upstream parent. The correction is one ordinary commit directly atop S.
  # A later CI-only protected-base advance C is accepted only when C and S
  # still meet exactly at F.
  if ! git merge-base --is-ancestor "$PF4163_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-4163 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  protected_merge_bases="$(git merge-base --all "$BASE_SHA" "$PF4163_MERGE_COMMIT")"
  if [[ "$protected_merge_bases" != "$PF4163_FORK_PARENT" ]]; then
    echo 'PF-4163 protected base and source merge no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF4163_FORK_PARENT" >&2
    echo "actual:   $protected_merge_bases" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF4163_UPSTREAM_PARENT" "$PF4163_MERGE_COMMIT"; then
    echo 'PF-4163 source merge does not contain the reviewed official upstream parent.' >&2
    return 1
  fi

  verify_pf4163_install_allowlist
)

verify_pf6640_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF6640_MERGE_COMMIT" ]]; then
    echo 'PF-6640 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF6640_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF6640_FORK_PARENT $PF6640_UPSTREAM_PARENT" ]]; then
    echo 'PF-6640 head is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $HEAD_SHA $PF6640_FORK_PARENT $PF6640_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF6640_REVIEWED_TREE" ]]; then
    echo 'PF-6640 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF6640_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF6640_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-6640 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  # --all: the base and head must meet only at the reviewed fork parent.
  protected_merge_base="$(git merge-base --all "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF6640_FORK_PARENT" ]]; then
    echo 'PF-6640 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF6640_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF6640_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-6640 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf11637_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local correction_topology merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF11637_CORRECTION_HEAD" ]]; then
    echo 'PF-11637 head is not the exact reviewed docs correction.' >&2
    echo "expected: $PF11637_CORRECTION_HEAD" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  correction_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$correction_topology" != "$HEAD_SHA $PF11637_MERGE_COMMIT" ]]; then
    echo 'PF-11637 docs correction must have the reviewed merge as its only parent.' >&2
    echo "expected: $HEAD_SHA $PF11637_MERGE_COMMIT" >&2
    echo "actual:   $correction_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF11637_CORRECTION_TREE" ]]; then
    echo 'PF-11637 docs correction tree does not match the reviewed tree.' >&2
    echo "expected: $PF11637_CORRECTION_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$PF11637_MERGE_COMMIT")"
  if [[ "$merge_topology" != "$PF11637_MERGE_COMMIT $PF11637_FORK_PARENT $PF11637_UPSTREAM_PARENT" ]]; then
    echo 'PF-11637 source merge is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $PF11637_MERGE_COMMIT $PF11637_FORK_PARENT $PF11637_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$PF11637_MERGE_COMMIT^{tree}")"
  if [[ "$actual_tree" != "$PF11637_REVIEWED_TREE" ]]; then
    echo 'PF-11637 source tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF11637_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF11637_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-11637 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  # --all: the base and head must meet only at the reviewed fork parent.
  protected_merge_base="$(git merge-base --all "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF11637_FORK_PARENT" ]]; then
    echo 'PF-11637 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF11637_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF11637_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-11637 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf5928_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF5928_MERGE_COMMIT" ]]; then
    echo 'PF-5928 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF5928_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF5928_FORK_PARENT $PF5928_UPSTREAM_PARENT" ]]; then
    echo 'PF-5928 head is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $HEAD_SHA $PF5928_FORK_PARENT $PF5928_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF5928_REVIEWED_TREE" ]]; then
    echo 'PF-5928 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF5928_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF5928_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-5928 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  # --all: the base and head must meet only at the reviewed fork parent.
  protected_merge_base="$(git merge-base --all "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF5928_FORK_PARENT" ]]; then
    echo 'PF-5928 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF5928_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF5928_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-5928 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf4402_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF4402_MERGE_COMMIT" ]]; then
    echo 'PF-4402 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF4402_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF4402_FORK_PARENT $PF4402_UPSTREAM_PARENT" ]]; then
    echo 'PF-4402 head is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $HEAD_SHA $PF4402_FORK_PARENT $PF4402_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF4402_REVIEWED_TREE" ]]; then
    echo 'PF-4402 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF4402_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF4402_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-4402 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  protected_merge_base="$(git merge-base "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF4402_FORK_PARENT" ]]; then
    echo 'PF-4402 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF4402_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF4402_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-4402 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf3375_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF3375_MERGE_COMMIT" ]]; then
    echo 'PF-3375 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF3375_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF3375_FORK_PARENT $PF3375_UPSTREAM_PARENT" ]]; then
    echo 'PF-3375 head is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $HEAD_SHA $PF3375_FORK_PARENT $PF3375_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF3375_REVIEWED_TREE" ]]; then
    echo 'PF-3375 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF3375_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF3375_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-3375 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  protected_merge_base="$(git merge-base "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF3375_FORK_PARENT" ]]; then
    echo 'PF-3375 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF3375_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF3375_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-3375 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf3020_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF3020_MERGE_COMMIT" ]]; then
    echo 'PF-3020 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF3020_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF3020_FORK_PARENT $PF3020_UPSTREAM_PARENT" ]]; then
    echo 'PF-3020 head is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $HEAD_SHA $PF3020_FORK_PARENT $PF3020_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF3020_REVIEWED_TREE" ]]; then
    echo 'PF-3020 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF3020_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF3020_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-3020 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  protected_merge_base="$(git merge-base "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF3020_FORK_PARENT" ]]; then
    echo 'PF-3020 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF3020_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF3020_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-3020 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf2576_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF2576_MERGE_COMMIT" ]]; then
    echo 'PF-2576 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF2576_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF2576_FORK_PARENT $PF2576_UPSTREAM_PARENT" ]]; then
    echo 'PF-2576 head is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $HEAD_SHA $PF2576_FORK_PARENT $PF2576_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF2576_REVIEWED_TREE" ]]; then
    echo 'PF-2576 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF2576_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF2576_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-2576 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  protected_merge_base="$(git merge-base "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF2576_FORK_PARENT" ]]; then
    echo 'PF-2576 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF2576_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF2576_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-2576 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

verify_pf2247_reviewed_merge() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local merge_topology actual_tree protected_merge_base

  if [[ "$HEAD_SHA" != "$PF2247_MERGE_COMMIT" ]]; then
    echo 'PF-2247 head is not the exact reviewed merge commit.' >&2
    echo "expected: $PF2247_MERGE_COMMIT" >&2
    echo "actual:   $HEAD_SHA" >&2
    return 1
  fi

  merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
  if [[ "$merge_topology" != "$HEAD_SHA $PF2247_FORK_PARENT $PF2247_UPSTREAM_PARENT" ]]; then
    echo 'PF-2247 head is not the exact reviewed two-parent upstream merge topology.' >&2
    echo "expected: $HEAD_SHA $PF2247_FORK_PARENT $PF2247_UPSTREAM_PARENT" >&2
    echo "actual:   $merge_topology" >&2
    return 1
  fi

  actual_tree="$(git rev-parse "$HEAD_SHA^{tree}")"
  if [[ "$actual_tree" != "$PF2247_REVIEWED_TREE" ]]; then
    echo 'PF-2247 head tree does not match the reviewed merge tree.' >&2
    echo "expected: $PF2247_REVIEWED_TREE" >&2
    echo "actual:   $actual_tree" >&2
    return 1
  fi

  if ! git merge-base --is-ancestor "$PF2247_FORK_PARENT" "$BASE_SHA"; then
    echo 'PF-2247 protected base does not descend from the reviewed fork parent.' >&2
    return 1
  fi
  protected_merge_base="$(git merge-base "$BASE_SHA" "$HEAD_SHA")"
  if [[ "$protected_merge_base" != "$PF2247_FORK_PARENT" ]]; then
    echo 'PF-2247 protected base and reviewed head no longer meet at the reviewed fork parent.' >&2
    echo "expected: $PF2247_FORK_PARENT" >&2
    echo "actual:   $protected_merge_base" >&2
    return 1
  fi
  if ! git merge-base --is-ancestor "$PF2247_UPSTREAM_PARENT" "$HEAD_SHA"; then
    echo 'PF-2247 head does not contain the reviewed official upstream parent.' >&2
    return 1
  fi
)

git_blob_sha256() {
  local revision="$1"
  local path="$2"
  git show "${revision}:${path}" | sha256sum | awk '{print $1}'
}

git_regular_file_at_revision() {
  local revision="$1"
  local path="$2"
  git ls-tree "$revision" -- "$path" | grep -Eq '^100(644|755) blob '
}

verify_reviewed_regular_blob() {
  local revision="$1"
  local path="$2"
  local expected_blob="$3"
  local expected_sha="$4"
  local entry actual_sha

  entry="$(git ls-tree "$revision" -- "$path")"
  if [[ "$entry" != $'100644 blob '"$expected_blob"$'\t'"$path" ]]; then
    echo "Reviewed regular-file content mismatch: $path" >&2
    return 1
  fi
  actual_sha="$(git cat-file blob "$expected_blob" | sha256sum | awk '{print $1}')"
  if [[ "$actual_sha" != "$expected_sha" ]]; then
    echo "Reviewed regular-file SHA-256 mismatch: $path" >&2
    return 1
  fi
}

verify_pf2042_inngest_topology() {
  : "${HEAD_SHA:?HEAD_SHA is required}"
  pf2042_config

  verify_reviewed_regular_blob \
    "$HEAD_SHA" workflows/inngest/src/index.test.ts \
    "$PF2042_INNGEST_TEST_BLOB" "$PF2042_INNGEST_TEST_SHA256"
  verify_reviewed_regular_blob \
    "$HEAD_SHA" workflows/inngest/docker-compose.yaml \
    "$PF2042_INNGEST_COMPOSE_BLOB" "$PF2042_INNGEST_COMPOSE_SHA256"
  verify_reviewed_regular_blob \
    "$HEAD_SHA" workflows/inngest/src/__tests__/adapters/_utils.ts \
    "$PF2042_INNGEST_ADAPTER_BLOB" "$PF2042_INNGEST_ADAPTER_SHA256"

  node - <<'NODE'
const fs = require('node:fs');
const compose = fs.readFileSync('workflows/inngest/docker-compose.yaml', 'utf8');
const adapter = fs.readFileSync('workflows/inngest/src/__tests__/adapters/_utils.ts', 'utf8');
const test = fs.readFileSync('workflows/inngest/src/index.test.ts', 'utf8');
const requiredCompose = [
  'image: inngest/inngest:v1.34.0',
  'container_name: mastra-inngest-test',
  'command: inngest dev -p 4200 -u http://host.docker.internal:4201/inngest/api --poll-interval=1',
  "- '4200:4200'",
  "- 'host.docker.internal:host-gateway'",
];
for (const fragment of requiredCompose) {
  if (!compose.includes(fragment)) throw new Error(`PF-2042 Compose topology is missing: ${fragment}`);
}
for (const fragment of ['export const INNGEST_PORT = 4200;', 'export const HANDLER_PORT = 4201;']) {
  if (!adapter.includes(fragment)) throw new Error(`PF-2042 adapter topology is missing: ${fragment}`);
}
if (!test.includes('createLocalTestEndpoints({ inngestPort: 4200, handlerPort: 4201 })')) {
  throw new Error('PF-2042 index suite does not derive its local endpoints from 4200/4201.');
}
NODE
}

git_dependency_graph_sha256() {
  local revision="$1" entry path
  git ls-tree -r -z --full-tree "$revision" |
    while IFS= read -r -d '' entry; do
      path="${entry#*$'\t'}"
      case "$path" in
        .npmrc | */.npmrc | \
          .pnpmfile.cjs | */.pnpmfile.cjs | \
          pnpmfile.cjs | */pnpmfile.cjs | \
          pnpm-workspace.yaml | */pnpm-workspace.yaml | \
          package.json | */package.json | \
          pnpm-lock.yaml | */pnpm-lock.yaml | \
          patches/* | */patches/*)
          printf '%s\0' "$entry"
          ;;
      esac
    done |
    LC_ALL=C sort -z |
    sha256sum |
    awk '{print $1}'
}

verify_pf3553_selected_route_exports() {
  local base_revision="${1:?base revision is required}"
  local head_revision="${2:?head revision is required}"

  node - "$base_revision" "$head_revision" <<'NODE'
const { execFileSync } = require('node:child_process');
const { isDeepStrictEqual, TextDecoder } = require('node:util');

const [baseRevision, headRevision] = process.argv.slice(2);
const manifestPaths = [
  'packages/server/package.json',
  'server-adapters/fastify/package.json',
];
const manifestPathSet = new Set(manifestPaths);
const decoder = new TextDecoder('utf-8', { fatal: true });

function fail(message) {
  throw new Error(message);
}

function decodeUtf8(value, description) {
  try {
    return decoder.decode(value);
  } catch {
    fail(`${description} is not valid UTF-8.`);
  }
}

function treeEntries(revision) {
  const output = execFileSync(
    'git',
    ['ls-tree', '-r', '-z', '--full-tree', revision],
    { encoding: 'buffer', maxBuffer: 64 * 1024 * 1024 },
  );
  const entries = new Map();
  let offset = 0;
  while (offset < output.length) {
    const end = output.indexOf(0, offset);
    if (end < 0) fail(`Git tree listing for ${revision} is not NUL-terminated.`);
    if (end === offset) {
      offset = end + 1;
      continue;
    }
    const rawEntry = output.subarray(offset, end);
    const separator = rawEntry.indexOf(9);
    if (separator < 1) fail(`Git tree listing for ${revision} has a malformed entry.`);
    const metadata = rawEntry.subarray(0, separator).toString('ascii');
    const match = /^(\d{6}) (blob|commit) ([0-9a-f]{40,64})$/.exec(metadata);
    if (!match) fail(`Git tree listing for ${revision} has unsupported metadata: ${metadata}`);
    const path = decodeUtf8(rawEntry.subarray(separator + 1), `Git path at ${revision}`);
    if (entries.has(path)) fail(`Git tree listing for ${revision} repeats ${JSON.stringify(path)}.`);
    entries.set(path, { mode: match[1], type: match[2], oid: match[3] });
    offset = end + 1;
  }
  return entries;
}

function isDependencyGraphPath(path) {
  const segments = path.split('/');
  const basename = segments.at(-1);
  if (
    basename === '.npmrc' ||
    basename === '.pnpmfile.cjs' ||
    basename === 'pnpmfile.cjs' ||
    basename === 'pnpm-workspace.yaml' ||
    basename === 'package.json' ||
    basename === 'pnpm-lock.yaml'
  ) {
    return true;
  }
  const patchesIndex = segments.indexOf('patches');
  return patchesIndex >= 0 && patchesIndex < segments.length - 1;
}

function entryIdentity(entry) {
  return entry ? `${entry.mode} ${entry.type} ${entry.oid}` : undefined;
}

function requireManifestEntry(entries, revision, path) {
  const entry = entries.get(path);
  if (!entry || entry.mode !== '100644' || entry.type !== 'blob') {
    fail(`${path} must be a non-executable regular blob at ${revision}.`);
  }
  return entry;
}

function parseManifest(entry, revision, path) {
  const bytes = execFileSync('git', ['cat-file', 'blob', entry.oid], {
    encoding: 'buffer',
    maxBuffer: 8 * 1024 * 1024,
  });
  const source = decodeUtf8(bytes, `${path} at ${revision}`);
  let manifest;
  try {
    manifest = JSON.parse(source);
  } catch (error) {
    fail(`${path} is invalid JSON at ${revision}: ${error.message}`);
  }
  if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest)) {
    fail(`${path} must contain a JSON object at ${revision}.`);
  }
  return manifest;
}

function requireExactExports(baseManifest, headManifest, additions, path) {
  const baseExports = baseManifest.exports;
  const headExports = headManifest.exports;
  if (
    !baseExports ||
    typeof baseExports !== 'object' ||
    Array.isArray(baseExports) ||
    !headExports ||
    typeof headExports !== 'object' ||
    Array.isArray(headExports)
  ) {
    fail(`${path} must preserve an object-valued exports map.`);
  }

  const expectedExports = structuredClone(baseExports);
  for (const [exportPath, target] of Object.entries(additions)) {
    if (Object.hasOwn(baseExports, exportPath)) {
      fail(`${path} base already contains reviewed export ${exportPath}.`);
    }
    expectedExports[exportPath] = target;
  }
  if (!isDeepStrictEqual(headExports, expectedExports)) {
    fail(`${path} exports differ from the exact PF-3553 additive map.`);
  }

  // Conditional-export object order is runtime behavior: `default` before
  // `types`, for example, changes Node/TypeScript resolution even when the
  // object has the same keys and values. Preserve the order of every base
  // entry and require each reviewed addition in its literal reviewed order.
  const headWithoutAdditions = structuredClone(headExports);
  for (const exportPath of Object.keys(additions)) delete headWithoutAdditions[exportPath];
  if (JSON.stringify(headWithoutAdditions) !== JSON.stringify(baseExports)) {
    fail(`${path} reordered an existing exports entry or condition.`);
  }
  for (const [exportPath, target] of Object.entries(additions)) {
    if (JSON.stringify(headExports[exportPath]) !== JSON.stringify(target)) {
      fail(`${path} reordered reviewed conditions for ${exportPath}.`);
    }
  }

  const normalizedHead = structuredClone(headManifest);
  normalizedHead.exports = structuredClone(baseExports);
  if (!isDeepStrictEqual(normalizedHead, baseManifest)) {
    fail(`${path} metadata outside exports changed.`);
  }
}

try {
  const baseEntries = treeEntries(baseRevision);
  const headEntries = treeEntries(headRevision);
  const dependencyPaths = new Set();
  for (const path of baseEntries.keys()) {
    if (isDependencyGraphPath(path) && !manifestPathSet.has(path)) dependencyPaths.add(path);
  }
  for (const path of headEntries.keys()) {
    if (isDependencyGraphPath(path) && !manifestPathSet.has(path)) dependencyPaths.add(path);
  }
  const changedDependencyPaths = [...dependencyPaths]
    .filter(
      path => entryIdentity(baseEntries.get(path)) !== entryIdentity(headEntries.get(path)),
    )
    .sort();
  if (changedDependencyPaths.length > 0) {
    fail(
      `dependency graph changed outside the two reviewed manifests: ${changedDependencyPaths
        .map(path => JSON.stringify(path))
        .join(', ')}`,
    );
  }

  const baseServerEntry = requireManifestEntry(
    baseEntries,
    baseRevision,
    manifestPaths[0],
  );
  const headServerEntry = requireManifestEntry(
    headEntries,
    headRevision,
    manifestPaths[0],
  );
  const baseFastifyEntry = requireManifestEntry(
    baseEntries,
    baseRevision,
    manifestPaths[1],
  );
  const headFastifyEntry = requireManifestEntry(
    headEntries,
    headRevision,
    manifestPaths[1],
  );

  requireExactExports(
    parseManifest(baseServerEntry, baseRevision, manifestPaths[0]),
    parseManifest(headServerEntry, headRevision, manifestPaths[0]),
    {
      './server-adapter/selected': {
        import: {
          types: './dist/server/server-adapter/selected.d.ts',
          default: './dist/server/server-adapter/selected.js',
        },
        require: {
          types: './dist/server/server-adapter/selected.d.ts',
          default: './dist/server/server-adapter/selected.cjs',
        },
      },
      './server-adapter/routes/harness': {
        import: {
          types: './dist/server/server-adapter/routes/harness.d.ts',
          default: './dist/server/server-adapter/routes/harness.js',
        },
        require: {
          types: './dist/server/server-adapter/routes/harness.d.ts',
          default: './dist/server/server-adapter/routes/harness.cjs',
        },
      },
    },
    manifestPaths[0],
  );
  requireExactExports(
    parseManifest(baseFastifyEntry, baseRevision, manifestPaths[1]),
    parseManifest(headFastifyEntry, headRevision, manifestPaths[1]),
    {
      './selected': {
        import: {
          types: './dist/selected.d.ts',
          default: './dist/selected.js',
        },
        require: {
          types: './dist/selected.d.ts',
          default: './dist/selected.cjs',
        },
      },
    },
    manifestPaths[1],
  );
} catch (error) {
  console.error(`PF-3553 selected-route export admission failed: ${error.message}`);
  process.exit(1);
}
NODE
}

emit_validation_lane() {
  local lane="$1"
  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    printf 'lane=%s\n' "$lane" >> "$GITHUB_OUTPUT"
  else
    printf 'lane=%s\n' "$lane"
  fi
}

verify_agent_builder_fixture_config() {
  git_regular_file_at_revision "$1" packages/agent-builder/tsconfig.fixtures.json || return 1
  node - "$1" <<'NODE'
const { execFileSync } = require('node:child_process');
const { isDeepStrictEqual } = require('node:util');
const config = JSON.parse(execFileSync('git', [
  'show', `${process.argv[2]}:packages/agent-builder/tsconfig.fixtures.json`,
], { encoding: 'utf8' }));
if (!isDeepStrictEqual(config, {
  extends: './tsconfig.json',
  include: ['integration-tests/src/fixtures/**/*'],
})) {
  throw new Error('Agent Builder fixture checking must inherit the package project and include every fixture source.');
}
NODE
}

verify_agent_builder_fixture_dependency() {
  local base_sha="$1" head_sha="$2" file
  for file in packages/agent-builder/package.json pnpm-lock.yaml; do
    git_regular_file_at_revision "$base_sha" "$file" || return 1
    git_regular_file_at_revision "$head_sha" "$file" || return 1
  done
  verify_agent_builder_fixture_config "$head_sha" || return 1
  node - "$base_sha" "$head_sha" <<'NODE'
const { execFileSync } = require('node:child_process');
const { isDeepStrictEqual } = require('node:util');
const [baseSha, headSha] = process.argv.slice(2);
const readAt = (sha, file) => execFileSync('git', ['show', `${sha}:${file}`], {
  encoding: 'utf8', maxBuffer: 64 * 1024 * 1024,
});
const manifestPath = 'packages/agent-builder/package.json';
const before = JSON.parse(readAt(baseSha, manifestPath));
const after = JSON.parse(readAt(headSha, manifestPath));
if (Object.hasOwn(before.scripts ?? {}, 'check:fixtures') ||
  Object.hasOwn(before.devDependencies ?? {}, '@mastra/mcp')) {
  throw new Error('Agent Builder fixture admission only adds its owning check and existing MCP workspace dependency.');
}
const expected = structuredClone(before);
expected.scripts = { ...expected.scripts, 'check:fixtures': 'tsc --noEmit --project tsconfig.fixtures.json' };
expected.devDependencies = { ...expected.devDependencies, '@mastra/mcp': 'workspace:*' };
if (!isDeepStrictEqual(after, expected)) {
  throw new Error('Agent Builder package.json changed outside the owned fixture script and MCP devDependency.');
}

// Remove the one new workspace link from the proposed lockfile and require
// the complete remaining file to equal the base, including every other graph.
const lines = readAt(headSha, 'pnpm-lock.yaml').split('\n');
const importer = lines.indexOf('  packages/agent-builder:');
if (importer < 0 || lines.lastIndexOf('  packages/agent-builder:') !== importer) {
  throw new Error('Agent Builder lockfile importer is missing or ambiguous.');
}
let end = importer + 1;
while (end < lines.length && (lines[end] === '' || lines[end].startsWith('    '))) end += 1;
const devDependencies = lines.indexOf('    devDependencies:', importer + 1);
if (devDependencies < 0 || devDependencies >= end) {
  throw new Error('Agent Builder lockfile devDependencies are missing.');
}
let devEnd = devDependencies + 1;
while (devEnd < end && (lines[devEnd] === '' || lines[devEnd].startsWith('      '))) devEnd += 1;
const dependency = lines.indexOf("      '@mastra/mcp':", devDependencies + 1);
if (dependency < 0 || dependency >= devEnd ||
  lines[dependency + 1] !== '        specifier: workspace:*' ||
  lines[dependency + 2] !== '        version: link:../mcp') {
  throw new Error('Agent Builder must resolve its MCP fixture dependency to the existing workspace package.');
}
lines.splice(dependency, 3);
if (lines.join('\n') !== readAt(baseSha, 'pnpm-lock.yaml')) {
  throw new Error('Agent Builder fixture admission may only add its MCP importer link to pnpm-lock.yaml.');
}
NODE
}

verify_pf2057_inngest_dependency_cleanup() {
  node - "$1" "$2" <<'NODE'
const { execFileSync } = require('node:child_process');
const { isDeepStrictEqual } = require('node:util');

const [baseSha, headSha] = process.argv.slice(2);
const readAt = (sha, path) =>
  execFileSync('git', ['show', `${sha}:${path}`], { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });

const manifestPath = 'workflows/inngest/package.json';
const baseManifest = JSON.parse(readAt(baseSha, manifestPath));
const headManifest = JSON.parse(readAt(headSha, manifestPath));
for (const [dependency, version] of [
  ['@ai-sdk/openai', '^1.3.24'],
  ['inngest-cli', '^1.26.0'],
]) {
  if (baseManifest.devDependencies?.[dependency] !== version) {
    throw new Error(`PF-2057 base no longer contains the reviewed ${dependency}@${version} devDependency.`);
  }
}
const expectedManifest = structuredClone(baseManifest);
delete expectedManifest.devDependencies['@ai-sdk/openai'];
delete expectedManifest.devDependencies['inngest-cli'];
if (!isDeepStrictEqual(headManifest, expectedManifest)) {
  throw new Error('PF-2057 package.json may only remove the two reviewed unused devDependencies.');
}

const baseLock = readAt(baseSha, 'pnpm-lock.yaml');
const headLock = readAt(headSha, 'pnpm-lock.yaml');
const lines = baseLock.split('\n');

function indentation(line) {
  return line.length - line.trimStart().length;
}

function sectionEnd(start) {
  const startIndent = indentation(lines[start]);
  let end = start + 1;
  while (end < lines.length && (lines[end] === '' || indentation(lines[end]) > startIndent)) end += 1;
  return end;
}

function findUniqueLine(marker, start = 0, end = lines.length) {
  const matches = [];
  for (let index = start; index < end; index += 1) {
    if (lines[index] === marker) matches.push(index);
  }
  if (matches.length !== 1) {
    throw new Error(`PF-2057 expected exactly one lockfile line ${JSON.stringify(marker)}, found ${matches.length}.`);
  }
  return matches[0];
}

function removeBlock(marker, start = 0, end = lines.length) {
  const blockStart = findUniqueLine(marker, start, end);
  lines.splice(blockStart, sectionEnd(blockStart) - blockStart);
}

function importerBounds() {
  const start = findUniqueLine('  workflows/inngest:');
  return [start + 1, sectionEnd(start)];
}

for (const marker of ["      '@ai-sdk/openai':", '      inngest-cli:']) {
  const [start, end] = importerBounds();
  removeBlock(marker, start, end);
}
removeBlock('  inngest-cli@1.27.0:');
removeBlock('  inngest-cli@1.27.0(encoding@0.1.13):');

if (lines.join('\n') !== headLock) {
  throw new Error('PF-2057 pnpm-lock.yaml may only remove the reviewed Inngest importer and inngest-cli graph blocks.');
}
NODE
}

# PF-9666 admits one reviewed devDependency: @cfworker/json-schema@^4.1.6 in
# packages/schema-compat (MIT, no runtime dependencies, no install scripts). The
# package is already in the graph at 4.1.1 through @modelcontextprotocol/sdk,
# which keeps it. Admission is bound to PR 631's metadata, the head manifest
# blob, and an exact delta: the manifest gains only that key, and the lockfile
# gains only its three importer lines plus the integrity-pinned 4.1.6 package
# and its dependency-free snapshot.
pf9666_config() {
  PF9666_PR_NUMBER="${PAPERSFLOW_PF9666_PR_NUMBER:-631}"
  PF9666_HEAD_REPOSITORY="${PAPERSFLOW_PF9666_HEAD_REPOSITORY:-mbenhamd/mastra}"
  PF9666_HEAD_REF="${PAPERSFLOW_PF9666_HEAD_REF:-fix/pf-9666-schema-compat-no-codegen}"
  PF9666_BASE_REF="${PAPERSFLOW_PF9666_BASE_REF:-main}"
  PF9666_PACKAGE_JSON_SHA256="${PAPERSFLOW_PF9666_PACKAGE_JSON_SHA256:-1edadeb05c30dcfa2f97814bdd41d90518ae2a5f7867f04bc5f4f5899a920a66}"
  # Head blobs of PR 631's patched-cfworker dependency graph (see
  # verify_pf9666_patched_cfworker_graph). The schema-compat manifest pin above
  # is shared by both PF-9666 paths.
  PF9666_LOCKFILE_SHA256="${PAPERSFLOW_PF9666_LOCKFILE_SHA256:-6dd8e6cc1225b05d326a36a55e811ce786a809dc9d91fa4a45047b1f3234ce37}"
  PF9666_WORKSPACE_SHA256="${PAPERSFLOW_PF9666_WORKSPACE_SHA256:-d12157a9ec78427d4f624713a33a636a7429f7586cd681ca70d90382e92fc545}"
  PF9666_CFWORKER_PATCH_SHA256="${PAPERSFLOW_PF9666_CFWORKER_PATCH_SHA256:-0238bcd3be2ecfaf5e9e9fb54be81478808b48fdba178b9e6aaa41092875c83a}"
  PF9666_CLAUDE_PACKAGE_JSON_SHA256="${PAPERSFLOW_PF9666_CLAUDE_PACKAGE_JSON_SHA256:-e90382bf1195648c4dcb9e450b02ce59c40cb7c2d7868cc7a0d4a91bfff44492}"
  PF9666_OPENAI_PACKAGE_JSON_SHA256="${PAPERSFLOW_PF9666_OPENAI_PACKAGE_JSON_SHA256:-e02ccfb96bcb3fe17ebfd76899a0c9ac7cb976fe0389629d3a4a84527f03c097}"
  # Base blobs (path, TAB, sha256) at PR 631's merge base 9391eb2a4c, so the
  # reviewed head blobs are admitted only as the reviewed delta from them.
  PF9666_BASE_BLOBS="${PAPERSFLOW_PF9666_BASE_BLOBS:-pnpm-lock.yaml	e8c8890ae48709efaa920bb8489f278474cb175feebaafe26279fc15b27e1f7f
pnpm-workspace.yaml	844f8a5cfbf00a42f4bb01656917d5c22f26e918bfc96ca0772109aaefa696aa
agent-sdks/claude/package.json	7a4e5ba53073af4078287a1f1022ac031c41e5fbfda305a3692a3a6481818dcb
agent-sdks/openai/package.json	62e843ad37a84a77bfec057050be0c61a3712414fde595cd7c7489bc48298397
agent-sdks/claude/src/utils.ts	bc5bfb526dfbdb20cb111ba01cce64ae6e8cf3a052c3a5b27e37c201fb9ab843
agent-sdks/openai/src/utils.ts	ec7a239bb1902b86b37382816958790a1ac07be54ed93840eed12233127b055d
mastracode/factory/src/routes/projects.ts	2582235d5f6d07c67a621b7ecbcb6bebe6cccded3a82ddaffc570d1b0e5d8f3f}"
  # PR 631's only Agent SDK and Factory changes besides the two SDK manifests
  # (path, TAB, head sha256). No other path under those workspaces may change.
  # PR 631's one reviewed head, its merge base, and every path it changes from
  # that base (see pf9666_delta_table). Made by
  #   bash .github/scripts/run-papersflow-fork-pr-validation.bash \
  #     --print-pf9666-delta <merge base> <head>
  # in a checkout holding both commits. Any other head of PR 631 is refused.
  PF9666_HEAD_SHA="${PAPERSFLOW_PF9666_HEAD_SHA:-b1a3ab01ec10d6d0f671a921eb643465fae7932a}"
  PF9666_MERGE_BASE_SHA="${PAPERSFLOW_PF9666_MERGE_BASE_SHA:-9391eb2a4c291a2d591e04ad76dc09494bb40aca}"
  PF9666_DELTA="${PAPERSFLOW_PF9666_DELTA:-A	100644	fb4a49b4178990ba4e55eb972a4fa238cba2dbbc5ab1d0f6f1220e7fa3e6d83c	.changeset/json-schema-validation-no-codegen.md
A	100644	b59674006ef2ba425f2d0ed8d6dffdff329fea198af8bad7c535d4a8b0f0515e	.changeset/json-schema-validator-ready-claude.md
A	100644	f2c9c85d00c3729c58d1a5abce212841649063204bb442e013fb1ba2aab53184	.changeset/json-schema-validator-ready-core.md
A	100644	821c919e68aa93238cf80bfd86c962c2beb7de859c0605c23ac39b8307aa35c8	.changeset/json-schema-validator-ready-factory.md
A	100644	7f332f5e19ea226a78edbff3a495c9b6d16cad5d2d600d31736816b1fb1ed4e4	.changeset/json-schema-validator-ready-mcp.md
A	100644	46bda3fecf03a811f38cafb875d605c7dd17a2738e11c007fc8a71ff38081d6f	.changeset/json-schema-validator-ready-memory.md
A	100644	e34a8e0c69eb5813614a0520db75f186dd78b5c4f3643560079a2c81554d6f54	.changeset/json-schema-validator-ready-openai.md
M	100644	e90382bf1195648c4dcb9e450b02ce59c40cb7c2d7868cc7a0d4a91bfff44492	agent-sdks/claude/package.json
M	100644	8aab34c97e79154e60eba2a56c8e94be95d6c5df2b48f3f3bf8cc6d553daf375	agent-sdks/claude/src/utils.ts
M	100644	e02ccfb96bcb3fe17ebfd76899a0c9ac7cb976fe0389629d3a4a84527f03c097	agent-sdks/openai/package.json
M	100644	692b92047e36572cda8264e1ff419071de5ec407fee8f9cc9ff28ee3193a3a53	agent-sdks/openai/src/utils.ts
M	100644	23eca000d74e8247fbe647f00fe4ff8a9b5c759bbbf52de09c1cb7af2b86cd7b	mastracode/factory/src/routes/projects.ts
M	100644	8c16d0351bfb5943683903233d6aaa6c9c01cf04d686df121e885be9d4a67e13	packages/core/src/agent-controller/session.ts
M	100644	b8bc6ab52997cfcc3000fb4bad66b36b5dda8370e91feb5ee182cde457746f6a	packages/core/src/agent/agent.ts
M	100644	e919c777e7c1f7df4c0dddb5e5bdba581fce7d1d17b35aabd023c7f6359d32a9	packages/core/src/agent/durable/preparation.ts
M	100644	6aae04424b35759ef35de0625b0f926048d4923ba1f822c5e20b9e70519d3603	packages/core/src/agent/durable/workflows/steps/tool-call.ts
M	100644	1e92ff3005691edac88c0a73f7a537e46ac8e53495a19e9d24844fa4e30eb088	packages/core/src/loop/shared/terminal-tool-result.ts
M	100644	497c3f1b06147f6da272e1b2551c63f9f9cda4f90d9f86b3a9492f8255484c67	packages/core/src/loop/workflows/agentic-execution/tool-approval-verdict.ts
M	100644	ab05478d39372d0ea17f9d1b7cd07e1e0449a753b15852cf22f28d224f5e9a43	packages/core/src/loop/workflows/agentic-execution/tool-call-step.ts
M	100644	ab90c3d2060c7e95701592f4c9b8712e699aaab664313ad27392fa326bd53e14	packages/core/src/schema/index.ts
M	100644	28d7ea63284304aeac2a294a0ac5d7001ab3c0f4e25f86736e1cd8ed2aa37b15	packages/core/src/stream/base/output-format-handlers.ts
A	100644	59d3a2b3f7eed38f8cec44eac5fb75053ced8aa943e537c04c848b344cfb78de	packages/core/src/tools/output-schema-refusal.test.ts
M	100644	1e21614e9e46303c114743c8ef61305a9c1f5a23f54ed2b36d9e51e76b962c82	packages/core/src/tools/tool-builder/builder.ts
A	100644	6b734bc48f3e805da8d3a6153a5e2dcecdfcc2a4e346babe235860524925d5fa	packages/core/src/tools/tool-builder/validator-loading-window.test.ts
M	100644	58a901dfa121a855304d5580961ec54956f449e7f0aeae76d0f0992ffd7cc66c	packages/core/src/tools/tool.ts
M	100644	9a5ce41c08e33f1045fbaf8c2bf9eb857bc34e492672d3ed2996b08aa243ff89	packages/core/src/tools/validation.test.ts
M	100644	56c825e3b512e7422cb39516a6f37615f187c19b16fda10cc31779f5156a9488	packages/core/src/tools/validation.ts
M	100644	cb11686f0377bd53d653613d7c577d2a80535bc5a8fe6d7f5fe29258faf88e8b	packages/core/src/workflows/utils.ts
M	100644	5c843adc232b6068a55a23f813608425d6451c9b21f925e2070ba98f8069a479	packages/core/src/workflows/workflow.ts
M	100644	a94e1919cf8df0fdafc210f727b9395292a6a413a61888063126a88e2d9d5e36	packages/mcp/src/server/events/registry.ts
M	100644	586b58b39972efc5077dc4b411db2bbf344bdd919450a3b026807b871c6a1f44	packages/mcp/src/server/server.ts
M	100644	1d64bab3b9a7b07c93a6e6186aab187937ba4fee9a9cb4c9f3f609e418b43085	packages/memory/src/processors/observational-memory/working-memory-extractor.ts
M	100644	1edadeb05c30dcfa2f97814bdd41d90518ae2a5f7867f04bc5f4f5899a920a66	packages/schema-compat/package.json
M	100644	73df7a768c768642a7e7acccf21b29e10187c4ac11d93f2f293d025180f639f0	packages/schema-compat/src/index.ts
M	100644	a8ecf6452ad52f2ca8868e73c746f5713e340111e37cfc5be838d3125b78cf7c	packages/schema-compat/src/schema.ts
A	100644	412cf3c56d0dca4d28be18d7cec97a89037f0f99f89659d68f72e6e86fb38889	packages/schema-compat/src/standard-schema/adapters/json-schema-blob-worker.test.ts
A	100644	7b9ad47f1703e0226efb3911bb45507f952b867683b52b0233f3c51da19e7712	packages/schema-compat/src/standard-schema/adapters/json-schema-interpreter-parity.test.ts
A	100644	8329dcd3270a9a631e2ed13284b750099f714483695706d8622c450072b239cc	packages/schema-compat/src/standard-schema/adapters/json-schema-interpreter.test.ts
A	100644	8bd4e6cb96cb6161c8a59b015dec617d5549b84f2d6ac23ac0ae793c5ca404ca	packages/schema-compat/src/standard-schema/adapters/json-schema-interpreter.ts
A	100644	6b3d904920224e0634e71b65f985816b25c06483420637530a61259a0c5ac946	packages/schema-compat/src/standard-schema/adapters/json-schema-no-codegen.test.ts
M	100644	9cc0d75e7f91f3a9007483d2f7204f342096a37d47a07d3f7f416780f540cd53	packages/schema-compat/src/standard-schema/adapters/json-schema.test.ts
M	100644	500028d1d314d7494ea60051101ffc82a1cebc5af7b64110eabaf9a5c5260a24	packages/schema-compat/src/standard-schema/adapters/json-schema.ts
M	100644	c388e930ec1a353ec2983ea0686049d08bf8ee582635ea70fbbc979308c004bd	packages/schema-compat/vitest.config.ts
A	100644	0238bcd3be2ecfaf5e9e9fb54be81478808b48fdba178b9e6aaa41092875c83a	patches/@cfworker__json-schema@4.1.6.patch
M	100644	6dd8e6cc1225b05d326a36a55e811ce786a809dc9d91fa4a45047b1f3234ce37	pnpm-lock.yaml
M	100644	d12157a9ec78427d4f624713a33a636a7429f7586cd681ca70d90382e92fc545	pnpm-workspace.yaml}"
  PF9666_OWNED_SOURCE_BLOBS="${PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS:-agent-sdks/claude/src/utils.ts	8aab34c97e79154e60eba2a56c8e94be95d6c5df2b48f3f3bf8cc6d553daf375
agent-sdks/openai/src/utils.ts	692b92047e36572cda8264e1ff419071de5ec407fee8f9cc9ff28ee3193a3a53
mastracode/factory/src/routes/projects.ts	23eca000d74e8247fbe647f00fe4ff8a9b5c759bbbf52de09c1cb7af2b86cd7b}"
}

# Compares each listed blob at $1 with its pinned sha256. $2 names the side in
# messages; the list ($3) holds one "path<TAB>sha256" line per blob.
verify_pf9666_pinned_blobs() {
  local revision="$1" side="$2" path expected_hash actual_hash
  while IFS=$'\t' read -r path expected_hash; do
    [[ -n "$path" ]] || continue
    if ! git_regular_file_at_revision "$revision" "$path"; then
      echo "PF-9666 reviewed $side file is not a regular blob: $path" >&2
      return 1
    fi
    if ! actual_hash="$(git_blob_sha256 "$revision" "$path")" || [[ "$actual_hash" != "$expected_hash" ]]; then
      echo "PF-9666 reviewed $side file hash changed: $path" >&2
      return 1
    fi
  done <<< "$3"
}

# Prints every path changed from $1 to $2, one "status<TAB>mode<TAB>sha256<TAB>path"
# line each, in byte order of path: the diff status letter, the head mode
# (000000 for a deletion), and the sha256 of the head blob (- for a deletion).
# Renames are listed as a deletion and an addition. A path outside printable
# ASCII is refused, so every line compares as written.
pf9666_delta_table() {
  node - "$1" "$2" <<'NODE'
const { execFileSync } = require('node:child_process');
const { createHash } = require('node:crypto');

const [baseSha, headSha] = process.argv.slice(2);
const git = (args, encoding) => execFileSync('git', args, { encoding, maxBuffer: 256 * 1024 * 1024 });
const fields = git(['diff', '--no-renames', '--no-abbrev', '--raw', '-z', baseSha, headSha], 'latin1').split('\0');
if (fields.at(-1) !== '') throw new Error('PF-9666 could not read the raw diff.');
fields.pop();
if (fields.length % 2 !== 0) throw new Error('PF-9666 raw diff has an unpaired record.');
const rows = [];
for (let index = 0; index < fields.length; index += 2) {
  const meta = /^:([0-7]{6}) ([0-7]{6}) ([0-9a-f]{40,64}) ([0-9a-f]{40,64}) ([ADMT])$/.exec(fields[index]);
  const path = fields[index + 1];
  if (!meta) throw new Error('PF-9666 raw diff record is not a plain add, delete, modify or type change.');
  if (!/^[\x20-\x7e]+$/.test(path)) throw new Error('PF-9666 refuses a changed path outside printable ASCII.');
  const [, , headMode, , headBlob, status] = meta;
  const hash = status === 'D' ? '-' : createHash('sha256').update(git(['cat-file', 'blob', headBlob])).digest('hex');
  rows.push(`${status}\t${headMode}\t${hash}\t${path}`);
}
rows.sort((left, right) => Buffer.compare(Buffer.from(left.split('\t')[3]), Buffer.from(right.split('\t')[3])));
if (rows.length > 0) process.stdout.write(`${rows.join('\n')}\n`);
NODE
}

# PR 631 is admitted only at its pinned head, from its pinned merge base, with
# exactly the pinned delta: no other head of PR 631 and no other PR passes.
verify_pf9666_reviewed_head() {
  local merge_base_sha="$1" head_sha="$2" actual
  if [[ "$head_sha" != "$PF9666_HEAD_SHA" ]]; then
    echo "PF-9666 admits only PR 631's reviewed head $PF9666_HEAD_SHA, not $head_sha." >&2
    return 1
  fi
  if [[ "$merge_base_sha" != "$PF9666_MERGE_BASE_SHA" ]]; then
    echo "PF-9666 admits PR 631 only from its reviewed merge base $PF9666_MERGE_BASE_SHA, not $merge_base_sha." >&2
    return 1
  fi
  if ! actual="$(pf9666_delta_table "$merge_base_sha" "$head_sha")"; then
    echo 'PF-9666 could not list the changed paths of the reviewed head.' >&2
    return 1
  fi
  if [[ "$actual" != "$PF9666_DELTA" ]]; then
    echo 'PF-9666 changed paths are not the pinned reviewed delta:' >&2
    diff <(printf '%s\n' "$PF9666_DELTA") <(printf '%s\n' "$actual") >&2 || true
    return 1
  fi
}

# Self-test helper: sets pf9666_pins to the PF-9666 head pin of $3 against its
# merge base with $2, in the fixture repository $1. A head whose delta cannot be
# listed (a path outside printable ASCII) keeps an empty delta pin, so the
# fixture reaches the validator's own listing refusal.
pf9666_fixture_head_pins() {
  local merge_base delta
  merge_base="$(git -C "$1" merge-base "$2" "$3")" || return 1
  delta="$(cd "$1" && pf9666_delta_table "$merge_base" "$3" 2> /dev/null)" || delta=''
  pf9666_pins=(
    PAPERSFLOW_PF9666_HEAD_SHA="$3"
    PAPERSFLOW_PF9666_MERGE_BASE_SHA="$merge_base"
    PAPERSFLOW_PF9666_DELTA="$delta"
  )
}

# Self-test helper: prints a "path<TAB>sha256" line for each path ($2...) at
# revision $1 of the repository in the current directory.
pf9666_fixture_blob_table() {
  local revision="$1" path
  shift
  for path in "$@"; do
    printf '%s\t%s\n' "$path" "$(git_blob_sha256 "$revision" "$path")"
  done
}

pf9666_metadata_matches() {
  [[ "${PR_NUMBER:-}" == "$PF9666_PR_NUMBER" && "${HEAD_REPOSITORY:-}" == "$PF9666_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF9666_HEAD_REF" && "${BASE_REF:-}" == "$PF9666_BASE_REF" ]]
}

# The schema-compat manifest may differ from its base only by the reviewed
# @cfworker/json-schema ^4.1.6 devDependency key.
verify_pf9666_schema_compat_manifest_delta() {
  node - "$1" "$2" <<'NODE'
const { execFileSync } = require('node:child_process');
const { isDeepStrictEqual } = require('node:util');

const [baseSha, headSha] = process.argv.slice(2);
const readAt = (sha, path) =>
  execFileSync('git', ['show', `${sha}:${path}`], { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
const dependency = '@cfworker/json-schema';

const manifestPath = 'packages/schema-compat/package.json';
const baseManifest = JSON.parse(readAt(baseSha, manifestPath));
for (const field of ['dependencies', 'devDependencies', 'peerDependencies', 'optionalDependencies']) {
  if (Object.hasOwn(baseManifest[field] ?? {}, dependency)) {
    throw new Error(`PF-9666 base already declares ${dependency} in ${field}.`);
  }
}
const expectedManifest = structuredClone(baseManifest);
expectedManifest.devDependencies = { ...expectedManifest.devDependencies, [dependency]: '^4.1.6' };
if (!isDeepStrictEqual(JSON.parse(readAt(headSha, manifestPath)), expectedManifest)) {
  throw new Error('PF-9666 package.json may only add the reviewed @cfworker/json-schema devDependency.');
}
NODE
}

verify_pf9666_cfworker_dependency() {
  pf9666_config
  if ! pf9666_metadata_matches; then
    echo 'PF-9666 cfworker devDependency admission is bound to reviewed PR 631 metadata.' >&2
    return 1
  fi
  verify_pf9666_reviewed_head "$1" "$2" || return 1
  if ! git_regular_file_at_revision "$2" packages/schema-compat/package.json || \
    [[ "$(git_blob_sha256 "$2" packages/schema-compat/package.json)" != "$PF9666_PACKAGE_JSON_SHA256" ]]; then
    echo 'PF-9666 packages/schema-compat/package.json is not the reviewed blob.' >&2
    return 1
  fi
  if ! git_regular_file_at_revision "$2" pnpm-lock.yaml; then
    echo 'PF-9666 pnpm-lock.yaml is not a regular file.' >&2
    return 1
  fi
  verify_pf9666_schema_compat_manifest_delta "$1" "$2" || return 1
  node - "$1" "$2" <<'NODE'
const { execFileSync } = require('node:child_process');

const [baseSha, headSha] = process.argv.slice(2);
const readAt = (sha, path) =>
  execFileSync('git', ['show', `${sha}:${path}`], { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });

const baseLock = readAt(baseSha, 'pnpm-lock.yaml');
if (baseLock.split('\n').some(line => line.startsWith("  '@cfworker/json-schema@4.1.6'"))) {
  throw new Error('PF-9666 base lockfile already resolves @cfworker/json-schema@4.1.6.');
}

const lines = readAt(headSha, 'pnpm-lock.yaml').split('\n');
const indentation = line => line.length - line.trimStart().length;
const sectionEnd = start => {
  let end = start + 1;
  while (end < lines.length && (lines[end] === '' || indentation(lines[end]) > indentation(lines[start]))) end += 1;
  return end;
};
const uniqueLine = (marker, start = 0, end = lines.length) => {
  const matches = [];
  for (let index = start; index < end; index += 1) if (lines[index] === marker) matches.push(index);
  if (matches.length !== 1) {
    throw new Error(`PF-9666 expected exactly one lockfile line ${JSON.stringify(marker)}, found ${matches.length}.`);
  }
  return matches[0];
};
// Removes the exact reviewed block at `marker`, or fails.
const removeExact = (marker, block, start, end) => {
  const at = uniqueLine(marker, start, end);
  if (block.some((line, offset) => lines[at + offset] !== line)) {
    throw new Error(`PF-9666 lockfile block ${JSON.stringify(marker)} is not the reviewed block.`);
  }
  lines.splice(at, block.length);
};
// Each block must sit in its own top-level section.
const section = name => {
  const start = uniqueLine(`${name}:`);
  return [start + 1, sectionEnd(start)];
};
removeExact("  '@cfworker/json-schema@4.1.6': {}", ["  '@cfworker/json-schema@4.1.6': {}", ''], ...section('snapshots'));
removeExact("  '@cfworker/json-schema@4.1.6':", [
  "  '@cfworker/json-schema@4.1.6':",
  '    resolution: {integrity: sha512-YzVGTHXf4bzlyAL5KAvHYCdNbbt6zM5cYkAgxqxQPDQM6aZ4ShIIN5yJ+6q7YeonnevxT8k/LmD2tJi/jOiKkg==}',
  '',
], ...section('packages'));
const importer = uniqueLine('  packages/schema-compat:');
const devDependencies = uniqueLine('    devDependencies:', importer + 1, sectionEnd(importer));
removeExact("      '@cfworker/json-schema':", [
  "      '@cfworker/json-schema':",
  '        specifier: ^4.1.6',
  '        version: 4.1.6',
], devDependencies + 1, sectionEnd(devDependencies));
if (lines.join('\n') !== baseLock) {
  throw new Error('PF-9666 pnpm-lock.yaml may only add the reviewed schema-compat importer entry and the 4.1.6 package.');
}
NODE
}

# PF-9666 (patched cfworker graph) admits PR 631 after it grew past the
# devDependency-only delta above. It admits exactly:
#   - packages/schema-compat/package.json: the @cfworker/json-schema ^4.1.6
#     devDependency key only (structural check above);
#   - agent-sdks/claude/package.json and agent-sdks/openai/package.json: a
#     workspace:* dependency on @mastra/schema-compat;
#   - pnpm-workspace.yaml: one patchedDependencies line pointing
#     @cfworker/json-schema@4.1.6 at patches/@cfworker__json-schema@4.1.6.patch;
#   - that new patch file;
#   - pnpm-lock.yaml: the resulting 4.1.6 package/snapshot blocks, importer
#     entries, the patchedDependencies entry, peer-variant re-keys from 4.1.1 to
#     4.1.6(patch_hash=...), and registry deprecation-text refreshes.
# Admission binds to the exact sha256 of each of those six head blobs at PR
# 631's final reviewed head, so the lockfile content is reviewed by hash, not
# by a structural rule. Any later change to the patch, the lockfile, the
# workspace file or any of those manifests invalidates admission and needs a
# new owner-reviewed exception. No other dependency-graph path may change.
verify_pf9666_patched_cfworker_graph() (
  local base_sha="$1" head_sha="$2" manifest_changes="$3"
  local expected_paths actual_paths path expected_hash actual_hash
  local patch_path='patches/@cfworker__json-schema@4.1.6.patch'
  pf9666_config
  if ! pf9666_metadata_matches; then
    echo 'PF-9666 patched cfworker graph admission is bound to reviewed PR 631 metadata.' >&2
    return 1
  fi
  verify_pf9666_reviewed_head "$base_sha" "$head_sha" || return 1

  expected_paths="$(mktemp)"
  actual_paths="$(mktemp)"
  trap 'rm -f "$expected_paths" "$actual_paths" "$actual_paths.z" "$actual_paths.graph"' EXIT

  if ! printf '%s\n' "$patch_path" pnpm-workspace.yaml | LC_ALL=C sort > "$expected_paths" ||
    ! LC_ALL=C sort -u "$manifest_changes" > "$actual_paths"; then
    echo 'PF-9666 could not read the watched dependency-graph paths.' >&2
    return 1
  fi
  if ! cmp -s "$expected_paths" "$actual_paths"; then
    echo 'PF-9666 watched dependency-graph paths are outside the exact reviewed set:' >&2
    diff -u "$expected_paths" "$actual_paths" >&2 || true
    return 1
  fi

  if ! printf '%s\n' \
    "$patch_path" \
    agent-sdks/claude/package.json \
    agent-sdks/openai/package.json \
    packages/schema-compat/package.json \
    pnpm-lock.yaml \
    pnpm-workspace.yaml | LC_ALL=C sort > "$expected_paths"; then
    echo 'PF-9666 could not write the reviewed dependency-graph paths.' >&2
    return 1
  fi
  # -z prints every path verbatim; without it Git quotes unusual names and the
  # end-anchored filter below would miss them. A path containing a newline
  # cannot be compared line by line, so it is refused.
  if ! git diff --no-renames --name-only -z "$base_sha" "$head_sha" > "$actual_paths.z"; then
    echo 'PF-9666 could not list the changed paths.' >&2
    return 1
  fi
  local newline_count
  if ! newline_count="$(tr -cd '\n' < "$actual_paths.z" | wc -c)" ||
    ! tr '\0' '\n' < "$actual_paths.z" > "$actual_paths"; then
    echo 'PF-9666 could not read the changed paths.' >&2
    return 1
  fi
  if [[ "$newline_count" -ne 0 ]]; then
    echo 'PF-9666 refuses a changed path that contains a newline.' >&2
    return 1
  fi
  # In a UTF-8 locale grep drops a line holding an invalid byte; read bytes.
  # No match (status 1) is an empty set; a read error refuses.
  local graph_status=0
  # pnpm 11 also loads .pnpmfile.mjs and reads package.yaml and package.json5 manifests.
  LC_ALL=C grep -E '(^|/)(package\.(json|json5|yaml|yml)|pnpm-lock\.yaml|pnpm-workspace\.yaml|\.npmrc|\.?pnpmfile\.[cm]?[jt]s)$|(^|/)patches/' \
    "$actual_paths" > "$actual_paths.graph" || graph_status=$?
  if (( graph_status > 1 )) || ! LC_ALL=C sort -u -o "$actual_paths" "$actual_paths.graph"; then
    rm -f "$actual_paths.graph"
    echo 'PF-9666 could not filter the changed paths.' >&2
    return 1
  fi
  rm -f "$actual_paths.graph"
  if ! cmp -s "$expected_paths" "$actual_paths"; then
    echo 'PF-9666 changed dependency-graph files are outside the exact reviewed set:' >&2
    diff -u "$expected_paths" "$actual_paths" >&2 || true
    return 1
  fi

  while IFS=$'\t' read -r path expected_hash; do
    if ! git_regular_file_at_revision "$head_sha" "$path"; then
      echo "PF-9666 reviewed dependency file is not a regular blob: $path" >&2
      return 1
    fi
    actual_hash="$(git_blob_sha256 "$head_sha" "$path")"
    if [[ "$actual_hash" != "$expected_hash" ]]; then
      echo "PF-9666 reviewed dependency file hash changed: $path" >&2
      echo "expected: $expected_hash" >&2
      echo "actual:   $actual_hash" >&2
      return 1
    fi
  done <<EOF
packages/schema-compat/package.json	$PF9666_PACKAGE_JSON_SHA256
agent-sdks/claude/package.json	$PF9666_CLAUDE_PACKAGE_JSON_SHA256
agent-sdks/openai/package.json	$PF9666_OPENAI_PACKAGE_JSON_SHA256
pnpm-workspace.yaml	$PF9666_WORKSPACE_SHA256
pnpm-lock.yaml	$PF9666_LOCKFILE_SHA256
$patch_path	$PF9666_CFWORKER_PATCH_SHA256
EOF

  # The lockfile's patch_hash and the workspace patch path must name the
  # pinned patch blob, so the hashes above describe one coherent graph.
  if ! node - "$head_sha" "$patch_path" "$PF9666_CFWORKER_PATCH_SHA256" <<'NODE'
const { execFileSync } = require('node:child_process');

const [headSha, patchPath, patchSha] = process.argv.slice(2);
const readAt = path =>
  execFileSync('git', ['show', `${headSha}:${path}`], { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
const sectionLines = (text, name) => {
  const lines = text.split('\n');
  const starts = lines.flatMap((line, index) => (line === `${name}:` ? [index] : []));
  if (starts.length !== 1) throw new Error(`PF-9666 expected one top-level ${name} section, found ${starts.length}.`);
  const body = [];
  for (let index = starts[0] + 1; index < lines.length && (lines[index] === '' || lines[index].startsWith(' ')); index += 1) {
    body.push(lines[index]);
  }
  return body;
};
const key = "  '@cfworker/json-schema@4.1.6':";
const exactlyOne = (body, expected, file) => {
  const entries = body.filter(line => line.startsWith(key));
  if (entries.length !== 1 || entries[0] !== expected) {
    throw new Error(`PF-9666 ${file} patchedDependencies entry for @cfworker/json-schema@4.1.6 does not name the pinned patch.`);
  }
};

exactlyOne(sectionLines(readAt('pnpm-workspace.yaml'), 'patchedDependencies'), `${key} ${patchPath}`, 'pnpm-workspace.yaml');
const lock = readAt('pnpm-lock.yaml');
exactlyOne(sectionLines(lock, 'patchedDependencies'), `${key} ${patchSha}`, 'pnpm-lock.yaml');
// Covers snapshot keys, peer-variant references and the importer version line.
const patchHashes = [...lock.matchAll(/\b4\.1\.6\(patch_hash=([^)]*)\)/g)].map(match => match[1]);
if (patchHashes.length === 0 || patchHashes.some(hash => hash !== patchSha)) {
  throw new Error('PF-9666 pnpm-lock.yaml patch_hash for @cfworker/json-schema@4.1.6 does not equal the pinned patch sha256.');
}
NODE
  then
    return 1
  fi

  # The base side: the head blobs above are admitted only as the reviewed
  # delta from these base blobs, and the patch is new.
  if git cat-file -e "$base_sha:$patch_path" 2> /dev/null; then
    echo "PF-9666 reviewed base already has $patch_path." >&2
    return 1
  fi
  verify_pf9666_pinned_blobs "$base_sha" base "$PF9666_BASE_BLOBS" || return 1

  # The Agent SDK and Factory workspaces change only by PR 631's reviewed
  # blobs: the two manifests pinned above and the owned sources below.
  if ! git diff --no-renames --name-only -z "$base_sha" "$head_sha" -- \
    agent-sdks/claude agent-sdks/openai mastracode/factory > "$actual_paths.z" ||
    ! tr '\0' '\n' < "$actual_paths.z" | LC_ALL=C sort > "$actual_paths" ||
    ! { printf '%s\n' agent-sdks/claude/package.json agent-sdks/openai/package.json &&
      printf '%s\n' "$PF9666_OWNED_SOURCE_BLOBS" | cut -f1; } | LC_ALL=C sort -u > "$expected_paths"; then
    echo 'PF-9666 could not list the Agent SDK and Factory changes.' >&2
    return 1
  fi
  if ! cmp -s "$expected_paths" "$actual_paths"; then
    echo 'PF-9666 Agent SDK and Factory changes are outside the exact reviewed set:' >&2
    diff -u "$expected_paths" "$actual_paths" >&2 || true
    return 1
  fi
  verify_pf9666_pinned_blobs "$head_sha" head "$PF9666_OWNED_SOURCE_BLOBS" || return 1

  verify_pf9666_schema_compat_manifest_delta "$base_sha" "$head_sha" || return 1
)

# The install classifier's watched dependency-graph paths, also recomputed by
# the main validator for the PF-9666 planning admission.
list_watched_dependency_graph_changes() {
  git -c core.quotePath=false diff --no-renames --name-only -z "${1}...${2}" -- \
    .npmrc .pnpmfile.cjs pnpmfile.cjs .pnpmfile.mjs pnpmfile.mjs \
    package.json package.yaml package.json5 pnpm-workspace.yaml \
    patches packages/server/package.json server-adapters/fastify/package.json \
    packages/_types-builder/package.json packages/agent-builder/package.json |
    node -e '
const paths = require("node:fs").readFileSync(0, "latin1").split("\0").filter(Boolean);
const unsupported = paths.find((path) => !/^[\x20-\x7e]+$/.test(path));
if (unsupported !== undefined) {
  console.error(`Watched dependency-graph path names must be printable ASCII: ${JSON.stringify(unsupported)}`);
  process.exit(1);
}
process.stdout.write([...new Set(paths)].sort().map((path) => `${path}\n`).join(""));
'
}

classify_install_lane() (
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local manifest_changes
  manifest_changes="$(mktemp)"
  trap 'rm -f "$manifest_changes"' EXIT
  list_watched_dependency_graph_changes "$BASE_SHA" "$HEAD_SHA" > "$manifest_changes"

  # PF-6640 is frozen to one reviewed merge commit, tree, branch, repository,
  # and parent pair. The policy PR advances protected main after that merge was
  # constructed, so the checked PR base may descend from (but must meet the
  # feature head exactly at) the reviewed fork parent.
  pf6640_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF6640_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF6640_HEAD_REF" && "${BASE_REF:-}" == "$PF6640_BASE_REF" ]]; then
    verify_pf6640_reviewed_merge
    echo 'PF-6640 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf6640-upstream-sync
    return
  fi

  # PF-11637 admits only the pinned docs correction on the reviewed merge.
  # The policy PR advances protected main after that merge was
  # constructed, so the checked PR base may descend from (but must meet the
  # feature head exactly at) the reviewed fork parent.
  pf11637_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF11637_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF11637_HEAD_REF" && "${BASE_REF:-}" == "$PF11637_BASE_REF" ]]; then
    # A rerun can load today's protected policy from a workflow that predates
    # both the restricted install and the PostgreSQL validation dispatch.
    if [[ "${PF11637_WORKFLOW_CONTRACT:-}" != 'restricted-install-and-pg-validation-v1' ]]; then
      echo 'PF-11637 requires a workflow supporting restricted install and PostgreSQL validation. Start a fresh run.' >&2
      return 1
    fi
    verify_pf11637_reviewed_merge
    echo 'PF-11637 reviewed docs correction and two-parent upstream merge accepted from trusted base policy.'
    emit_validation_lane pf11637-upstream-sync
    return
  fi

  # PF-5928 is frozen to one reviewed merge commit, tree, branch, repository,
  # and parent pair. The policy PR advances protected main after that merge was
  # constructed, so the checked PR base may descend from (but must meet the
  # feature head exactly at) the reviewed fork parent.
  pf5928_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF5928_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF5928_HEAD_REF" && "${BASE_REF:-}" == "$PF5928_BASE_REF" ]]; then
    verify_pf5928_reviewed_merge
    echo 'PF-5928 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf5928-upstream-sync
    return
  fi

  # PF-4402 is frozen to one reviewed merge commit, tree, branch, repository,
  # and parent pair. The policy PR advances protected main after that merge was
  # constructed, so the checked PR base may descend from (but must meet the
  # feature head exactly at) the reviewed fork parent.
  pf4402_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF4402_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF4402_HEAD_REF" && "${BASE_REF:-}" == "$PF4402_BASE_REF" ]]; then
    verify_pf4402_reviewed_merge
    echo 'PF-4402 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf4402-upstream-sync
    return
  fi

  # PF-4163 is frozen to one reviewed source merge S(F,U), its source tree,
  # and one exact correction R directly atop S, alongside the source branch,
  # repository, and upstream parent. The protected-base advance C may contain
  # CI policy only, but must meet S exactly at F. Its install graph is frozen
  # to the complete reviewed 115-path manifest, workspace, lockfile, config,
  # and patch surface; the six manually resolved graph files are a separately
  # recorded provenance subset.
  pf4163_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF4163_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF4163_HEAD_REF" && "${BASE_REF:-}" == "$PF4163_BASE_REF" ]]; then
    verify_pf4163_reviewed_merge
    echo 'PF-4163 exact correction atop reviewed source merge, source topology/tree, ancestry, and install allowlist accepted from trusted base policy.'
    emit_validation_lane pf4163-upstream-sync
    return
  fi

  # PF-4051 is frozen to one reviewed merge commit, tree, branch, repository,
  # and source-parent pair. The consolidated prerequisite and frozen source
  # must meet exactly at the reviewed main commit containing native contracts.
  pf4051_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF4051_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF4051_HEAD_REF" && "${BASE_REF:-}" == "$PF4051_BASE_REF" ]]; then
    verify_pf4051_reviewed_merge
    echo 'PF-4051 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf4051-upstream-sync
    return
  fi

  # PF-3375 is frozen to one reviewed merge commit, tree, branch, repository,
  # and parent pair. The policy PR advances protected main after that merge was
  # constructed, so the checked PR base may descend from (but must meet the
  # feature head exactly at) the reviewed fork parent.
  pf3375_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF3375_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF3375_HEAD_REF" && "${BASE_REF:-}" == "$PF3375_BASE_REF" ]]; then
    verify_pf3375_reviewed_merge
    echo 'PF-3375 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf3375-upstream-sync
    return
  fi

  # PF-3020 is frozen to one reviewed merge commit, tree, branch, repository,
  # and parent pair. The policy PR advances protected main after that merge was
  # constructed, so the checked PR base may descend from (but must meet the
  # feature head exactly at) the reviewed fork parent.
  pf3020_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF3020_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF3020_HEAD_REF" && "${BASE_REF:-}" == "$PF3020_BASE_REF" ]]; then
    verify_pf3020_reviewed_merge
    echo 'PF-3020 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf3020-upstream-sync
    return
  fi

  # PF-2576 is frozen to one reviewed merge commit, tree, branch, repository,
  # and parent pair, exactly like PF-2247 below. The policy PR advances
  # protected main after that merge was constructed, so the checked PR base may
  # descend from (but must meet the feature head exactly at) the reviewed fork
  # parent.
  pf2576_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF2576_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF2576_HEAD_REF" && "${BASE_REF:-}" == "$PF2576_BASE_REF" ]]; then
    verify_pf2576_reviewed_merge
    echo 'PF-2576 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf2576-upstream-sync
    return
  fi

  # PF-2247 is frozen to one reviewed merge commit, tree, branch, repository,
  # and parent pair. The policy PR advances protected main after that merge was
  # constructed, so the checked PR base may descend from (but must meet the
  # feature head exactly at) the reviewed fork parent.
  pf2247_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF2247_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF2247_HEAD_REF" && "${BASE_REF:-}" == "$PF2247_BASE_REF" ]]; then
    verify_pf2247_reviewed_merge
    echo 'PF-2247 exact two-parent upstream merge and reviewed tree accepted from trusted base policy.'
    emit_validation_lane pf2247-upstream-sync
    return
  fi

  # PF-2045 is topology- and tree-bound. Its future merge commit hash cannot be
  # pinned before this policy lands, so admission reconstructs the merge from
  # the current protected-base tip and reviewed upstream parent, substitutes
  # only the six rehearsed conflict resolutions plus the two reviewed PF-2053
  # truthfulness overlays, and requires the checked head to have that exact
  # tree. The lane installs with hooks and lifecycle scripts disabled and runs
  # only the explicit trusted-base validation plan below.
  pf2045_config
  if [[ "${HEAD_REPOSITORY:-}" == "$PF2045_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF2045_HEAD_REF" && "${BASE_REF:-}" == "$PF2045_BASE_REF" ]]; then
    local merge_topology
    merge_topology="$(git rev-list --parents -n 1 "$HEAD_SHA")"
    if [[ "$merge_topology" != "$HEAD_SHA $BASE_SHA $PF2045_UPSTREAM_PARENT" ]]; then
      echo 'PF-2045 head is not the exact reviewed two-parent upstream merge topology.' >&2
      echo "expected: $HEAD_SHA $BASE_SHA $PF2045_UPSTREAM_PARENT" >&2
      echo "actual:   $merge_topology" >&2
      return 1
    fi
    if ! git merge-base --is-ancestor "$PF2045_UPSTREAM_PARENT" "$HEAD_SHA"; then
      echo 'PF-2045 does not contain the reviewed official upstream parent.' >&2
      return 1
    fi
    verify_pf2045_reviewed_tree

    echo 'PF-2045 exact two-parent upstream merge and reconstructed tree accepted from trusted base policy.'
    emit_validation_lane pf2045-upstream-sync
    return
  fi

  # PF-3553 is frozen to the complete reviewed 22-file Server/Fastify feature
  # surface. In addition, require the exact three additive selected-route
  # exports, preserve conditional-export ordering, and keep every other
  # dependency-graph entry and all non-export manifest metadata unchanged.
  pf3553_config
  if [[ "${PR_NUMBER:-}" == "$PF3553_PR_NUMBER" && \
    "${HEAD_REPOSITORY:-}" == "$PF3553_HEAD_REPOSITORY" && \
    "${HEAD_REF:-}" == "$PF3553_HEAD_REF" ]] && \
    pf3553_base_ref_allowed "${BASE_REF:-}"; then
    verify_pf3553_selected_route_exports "$BASE_SHA" "$HEAD_SHA"
    verify_pf3553_reviewed_surface "$BASE_SHA" "$HEAD_SHA"
    echo 'PF-3553 exact reviewed selected-route surface and export maps accepted from trusted base policy.'
    emit_validation_lane pf3553-selected-route-exports
    return
  fi

  if [[ ! -s "$manifest_changes" ]]; then
    if ! git diff --quiet "${BASE_SHA}...${HEAD_SHA}" -- pnpm-lock.yaml; then
      if ! git diff --quiet "${BASE_SHA}...${HEAD_SHA}" -- workflows/inngest/package.json &&
        verify_pf2057_inngest_dependency_cleanup "$(git merge-base "$BASE_SHA" "$HEAD_SHA")" "$HEAD_SHA"; then
        emit_validation_lane standard
        return
      fi
      if ! git diff --quiet "${BASE_SHA}...${HEAD_SHA}" -- packages/schema-compat/package.json &&
        verify_pf9666_cfworker_dependency "$(git merge-base "$BASE_SHA" "$HEAD_SHA")" "$HEAD_SHA"; then
        echo 'PF-9666 exact schema-compat cfworker devDependency accepted from trusted base policy.'
        emit_validation_lane standard
        return
      fi
      echo 'Lockfile-only changes require a reviewed dependency-graph lane.' >&2
      return 1
    fi
    emit_validation_lane standard
    return
  fi

  if [[ "$(cat "$manifest_changes")" == 'packages/agent-builder/package.json' ]]; then
    verify_agent_builder_fixture_dependency "$(git merge-base "$BASE_SHA" "$HEAD_SHA")" "$HEAD_SHA"
    emit_validation_lane standard
    return
  fi

  : "${PR_NUMBER:?PR_NUMBER is required for a dependency-graph exception}"
  : "${HEAD_REPOSITORY:?HEAD_REPOSITORY is required for a dependency-graph exception}"
  : "${HEAD_REF:?HEAD_REF is required for a dependency-graph exception}"
  : "${BASE_REF:?BASE_REF is required for a dependency-graph exception}"

  # PF-9666 patched cfworker graph: PR 631 only, bound to exact head blobs.
  # Any mismatch fails closed here instead of falling through to other lanes.
  pf9666_config
  if pf9666_metadata_matches; then
    if ! verify_pf9666_patched_cfworker_graph \
      "$(git merge-base "$BASE_SHA" "$HEAD_SHA")" "$HEAD_SHA" "$manifest_changes"; then
      echo 'PF-9666 patched cfworker dependency graph is not the exact reviewed graph.' >&2
      return 1
    fi
    echo 'PF-9666 exact patched cfworker dependency graph accepted from trusted base policy.'
    emit_validation_lane standard
    return
  fi

  pf2009_config
  if [[ "$PR_NUMBER" == "$PF2009_PR_NUMBER" && \
    "$HEAD_REPOSITORY" == "$PF2009_HEAD_REPOSITORY" && \
    "$HEAD_REF" == "$PF2009_HEAD_REF" && "$BASE_REF" == "$PF2009_BASE_REF" ]]; then
    local expected_changes merge_topology actual_dependency_graph_hash
    expected_changes="$(mktemp)"
    trap 'rm -f "$manifest_changes" "$expected_changes"' EXIT
    printf '%s\n' package.json packages/server/package.json | sort > "$expected_changes"
    if ! cmp -s "$expected_changes" "$manifest_changes"; then
      echo 'PF-2009 changed dependency-graph paths outside the exact reviewed set:' >&2
      diff -u "$expected_changes" "$manifest_changes" >&2 || true
      return 1
    fi

    merge_topology="$(git rev-list --parents -n 1 "$PF2009_PRIMARY_MERGE_COMMIT")"
    if [[ "$merge_topology" != "$PF2009_PRIMARY_MERGE_COMMIT $PF2009_FORK_PARENT $PF2009_PRIMARY_UPSTREAM_PARENT" ]] || \
      ! git merge-base --is-ancestor "$PF2009_PRIMARY_MERGE_COMMIT" "$HEAD_SHA"; then
      echo 'PF-2009 no longer contains the reviewed primary upstream merge topology.' >&2
      return 1
    fi
    merge_topology="$(git rev-list --parents -n 1 "$PF2009_LATEST_MERGE_COMMIT")"
    if [[ "$merge_topology" != "$PF2009_LATEST_MERGE_COMMIT $PF2009_LATEST_FIRST_PARENT $PF2009_LATEST_UPSTREAM_PARENT" ]] || \
      ! git merge-base --is-ancestor "$PF2009_LATEST_MERGE_COMMIT" "$HEAD_SHA"; then
      echo 'PF-2009 no longer contains the reviewed latest-upstream merge topology.' >&2
      return 1
    fi

    local path expected_hash actual_hash
    while IFS=$'\t' read -r path expected_hash; do
      if ! git_regular_file_at_revision "$HEAD_SHA" "$path"; then
        echo "PF-2009 approved dependency file is not a regular blob: $path" >&2
        return 1
      fi
      actual_hash="$(git_blob_sha256 "$HEAD_SHA" "$path")"
      if [[ "$actual_hash" != "$expected_hash" ]]; then
        echo "PF-2009 approved dependency file hash changed: $path" >&2
        echo "expected: $expected_hash" >&2
        echo "actual:   $actual_hash" >&2
        return 1
      fi
    done <<EOF
package.json	$PF2009_PACKAGE_JSON_SHA256
packages/server/package.json	$PF2009_SERVER_PACKAGE_JSON_SHA256
pnpm-workspace.yaml	$PF2009_WORKSPACE_SHA256
pnpm-lock.yaml	$PF2009_LOCKFILE_SHA256
EOF

    actual_dependency_graph_hash="$(git_dependency_graph_sha256 "$HEAD_SHA")"
    if [[ "$actual_dependency_graph_hash" != "$PF2009_DEPENDENCY_GRAPH_SHA256" ]]; then
      echo 'PF-2009 dependency-graph tree hash changed.' >&2
      echo "expected: $PF2009_DEPENDENCY_GRAPH_SHA256" >&2
      echo "actual:   $actual_dependency_graph_hash" >&2
      return 1
    fi

    echo 'PF-2009 exact dependency-graph exception accepted from trusted base policy.'
    emit_validation_lane pf2009-upstream-sync
    return
  fi

  pf558_config

  if [[ "$PR_NUMBER" != "$PF558_PR_NUMBER" || \
    "$HEAD_REPOSITORY" != "$PF558_HEAD_REPOSITORY" || \
    "$HEAD_REF" != "$PF558_HEAD_REF" || "$BASE_REF" != "$PF558_BASE_REF" ]]; then
    echo 'Dependency-graph changes do not match a reviewed upstream-sync lane.' >&2
    cat "$manifest_changes" >&2
    return 1
  fi

  local expected_changes
  expected_changes="$(mktemp)"
  trap 'rm -f "$manifest_changes" "$expected_changes"' EXIT
  printf '%s\n' \
    package.json \
    packages/server/package.json \
    patches/@earendil-works__pi-tui@0.80.6.patch \
    pnpm-workspace.yaml | sort > "$expected_changes"
  if ! cmp -s "$expected_changes" "$manifest_changes"; then
    echo 'PF-558 changed dependency-graph paths outside the exact reviewed set:' >&2
    diff -u "$expected_changes" "$manifest_changes" >&2 || true
    return 1
  fi

  local merge_topology
  merge_topology="$(git rev-list --parents -n 1 "$PF558_MERGE_COMMIT")"
  if [[ "$merge_topology" != "$PF558_MERGE_COMMIT $PF558_FORK_PARENT $PF558_UPSTREAM_PARENT" ]] || \
    ! git merge-base --is-ancestor "$PF558_MERGE_COMMIT" "$HEAD_SHA"; then
    echo 'PF-558 no longer contains the reviewed upstream merge topology.' >&2
    return 1
  fi

  local path expected_hash actual_hash
  while IFS=$'\t' read -r path expected_hash; do
    if ! git_regular_file_at_revision "$HEAD_SHA" "$path"; then
      echo "PF-558 approved dependency file is not a regular blob: $path" >&2
      return 1
    fi
    actual_hash="$(git_blob_sha256 "$HEAD_SHA" "$path")"
    if [[ "$actual_hash" != "$expected_hash" ]]; then
      echo "PF-558 approved dependency file hash changed: $path" >&2
      echo "expected: $expected_hash" >&2
      echo "actual:   $actual_hash" >&2
      return 1
    fi
  done <<EOF
package.json	$PF558_PACKAGE_JSON_SHA256
packages/server/package.json	$PF558_SERVER_PACKAGE_JSON_SHA256
pnpm-workspace.yaml	$PF558_WORKSPACE_SHA256
pnpm-lock.yaml	$PF558_LOCKFILE_SHA256
patches/@earendil-works__pi-tui@0.80.6.patch	$PF558_PI_TUI_PATCH_SHA256
EOF

  echo 'PF-558 exact dependency-graph exception accepted from trusted base policy.'
  emit_validation_lane pf558-upstream-sync
)

run_pf3553_admission_self_tests() (
  local script_path test_root fixture_repo base_sha valid_head mutation_head output
  local fixture_base_surface_sha256 fixture_head_surface_sha256
  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"

  # Invoked indirectly by the EXIT trap below.
  # shellcheck disable=SC2317
  pf3553_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-3553 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print \
        -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf3553_fixture_cleanup EXIT

  mkdir -p \
    "$fixture_repo/docs/src/content/en/docs/server" \
    "$fixture_repo/packages/core" \
    "$fixture_repo/packages/server/src/server/server-adapter/routes" \
    "$fixture_repo/server-adapters/fastify/src" \
    "$fixture_repo/patches"
  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.test
  git -C "$fixture_repo" config user.name 'PF-3553 validator fixture'

  cat > "$fixture_repo/package.json" <<'JSON'
{
  "name": "fixture-root",
  "private": true,
  "scripts": {
    "check": "trusted-root-check"
  }
}
JSON
  cat > "$fixture_repo/packages/core/package.json" <<'JSON'
{
  "name": "@mastra/core",
  "version": "1.0.0"
}
JSON
  cat > "$fixture_repo/packages/server/package.json" <<'JSON'
{
  "name": "@mastra/server",
  "version": "1.0.0",
  "files": [
    "dist",
    "CHANGELOG.md"
  ],
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    },
    "./server-adapter": {
      "import": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.cjs"
      }
    },
    "./package.json": "./package.json"
  },
  "scripts": {
    "build:lib": "trusted-server-build",
    "lint": "trusted-server-lint",
    "test": "trusted-server-test"
  },
  "dependencies": {
    "hono": "^4.0.0"
  },
  "peerDependencies": {
    "zod": "^4.0.0"
  }
}
JSON
  cat > "$fixture_repo/server-adapters/fastify/package.json" <<'JSON'
{
  "name": "@mastra/fastify",
  "version": "1.0.0",
  "files": [
    "dist",
    "CHANGELOG.md"
  ],
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    },
    "./package.json": "./package.json"
  },
  "scripts": {
    "build": "trusted-fastify-build",
    "lint": "trusted-fastify-lint",
    "test": "trusted-fastify-test"
  },
  "dependencies": {
    "@mastra/server": "workspace:*"
  },
  "peerDependencies": {
    "fastify": "^5.0.0"
  }
}
JSON
  printf '%s\n' 'base adapter documentation' \
    > "$fixture_repo/docs/src/content/en/docs/server/server-adapters.mdx"
  printf '%s\n' 'base server adapter test' \
    > "$fixture_repo/packages/server/src/server/server-adapter/index.test.ts"
  printf '%s\n' 'base server adapter' \
    > "$fixture_repo/packages/server/src/server/server-adapter/index.ts"
  printf '%s\n' 'base Harness routes' \
    > "$fixture_repo/packages/server/src/server/server-adapter/routes/harness.ts"
  printf '%s\n' 'base Server build configuration' \
    > "$fixture_repo/packages/server/tsdown.config.ts"
  printf '%s\n' 'base Fastify adapter' \
    > "$fixture_repo/server-adapters/fastify/src/index.ts"
  printf '%s\n' 'base Fastify build configuration' \
    > "$fixture_repo/server-adapters/fastify/tsdown.config.ts"
  printf '%s\n' '{"name":"symlink-target"}' \
    > "$fixture_repo/server-adapters/fastify-package.json"
  printf '%s\n' 'registry=https://registry.npmjs.org/' > "$fixture_repo/.npmrc"
  printf '%s\n' 'module.exports = { hooks: {} };' > "$fixture_repo/.pnpmfile.cjs"
  printf '%s\n' 'packages:' "  - 'packages/*'" "  - 'server-adapters/*'" \
    > "$fixture_repo/pnpm-workspace.yaml"
  printf '%s\n' "lockfileVersion: '9.0'" 'importers: {}' \
    > "$fixture_repo/pnpm-lock.yaml"
  printf '%s\n' 'trusted patch' > "$fixture_repo/patches/trusted.patch"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m base
  base_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  fixture_base_surface_sha256="$(cd "$fixture_repo" && pf3553_surface_digest "$base_sha")"

  cat > "$fixture_repo/packages/server/package.json" <<'JSON'
{
  "name": "@mastra/server",
  "version": "1.0.0",
  "files": [
    "dist",
    "CHANGELOG.md"
  ],
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    },
    "./server-adapter": {
      "import": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.cjs"
      }
    },
    "./server-adapter/selected": {
      "import": {
        "types": "./dist/server/server-adapter/selected.d.ts",
        "default": "./dist/server/server-adapter/selected.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/selected.d.ts",
        "default": "./dist/server/server-adapter/selected.cjs"
      }
    },
    "./server-adapter/routes/harness": {
      "import": {
        "types": "./dist/server/server-adapter/routes/harness.d.ts",
        "default": "./dist/server/server-adapter/routes/harness.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/routes/harness.d.ts",
        "default": "./dist/server/server-adapter/routes/harness.cjs"
      }
    },
    "./package.json": "./package.json"
  },
  "scripts": {
    "build:lib": "trusted-server-build",
    "lint": "trusted-server-lint",
    "test": "trusted-server-test"
  },
  "dependencies": {
    "hono": "^4.0.0"
  },
  "peerDependencies": {
    "zod": "^4.0.0"
  }
}
JSON
  cat > "$fixture_repo/server-adapters/fastify/package.json" <<'JSON'
{
  "name": "@mastra/fastify",
  "version": "1.0.0",
  "files": [
    "dist",
    "CHANGELOG.md"
  ],
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    },
    "./selected": {
      "import": {
        "types": "./dist/selected.d.ts",
        "default": "./dist/selected.js"
      },
      "require": {
        "types": "./dist/selected.d.ts",
        "default": "./dist/selected.cjs"
      }
    },
    "./package.json": "./package.json"
  },
  "scripts": {
    "build": "trusted-fastify-build",
    "lint": "trusted-fastify-lint",
    "test": "trusted-fastify-test"
  },
  "dependencies": {
    "@mastra/server": "workspace:*"
  },
  "peerDependencies": {
    "fastify": "^5.0.0"
  }
}
JSON
  mkdir -p \
    "$fixture_repo/.changeset" \
    "$fixture_repo/packages/server/src/server/server-adapter" \
    "$fixture_repo/server-adapters/fastify/src/__tests__" \
    "$fixture_repo/server-adapters/fastify/test-fixtures/selected-package-types"
  printf '%s\n' 'reviewed Server changeset' > "$fixture_repo/.changeset/calm-routes-select.md"
  printf '%s\n' 'reviewed Fastify changeset' > "$fixture_repo/.changeset/lean-fastify-select.md"
  printf '%s\n' 'reviewed adapter documentation' \
    > "$fixture_repo/docs/src/content/en/docs/server/server-adapters.mdx"
  printf '%s\n' 'reviewed HTTP logging test' \
    > "$fixture_repo/packages/server/src/server/server-adapter/http-logging.test.ts"
  printf '%s\n' 'reviewed server adapter test' \
    > "$fixture_repo/packages/server/src/server/server-adapter/index.test.ts"
  printf '%s\n' 'reviewed server adapter' \
    > "$fixture_repo/packages/server/src/server/server-adapter/index.ts"
  printf '%s\n' 'reviewed Harness routes' \
    > "$fixture_repo/packages/server/src/server/server-adapter/routes/harness.ts"
  printf '%s\n' 'reviewed selected Server import test' \
    > "$fixture_repo/packages/server/src/server/server-adapter/selected-import-closure.test.ts"
  printf '%s\n' 'reviewed selected Server test' \
    > "$fixture_repo/packages/server/src/server/server-adapter/selected.test.ts"
  printf '%s\n' 'reviewed selected Server adapter' \
    > "$fixture_repo/packages/server/src/server/server-adapter/selected.ts"
  printf '%s\n' 'reviewed Server build configuration' \
    > "$fixture_repo/packages/server/tsdown.config.ts"
  printf '%s\n' 'reviewed selected Fastify import test' \
    > "$fixture_repo/server-adapters/fastify/src/__tests__/selected-import-closure.test.ts"
  printf '%s\n' 'reviewed selected package exports test' \
    > "$fixture_repo/server-adapters/fastify/src/__tests__/selected-package-exports.test.ts"
  printf '%s\n' 'reviewed selected Fastify routes test' \
    > "$fixture_repo/server-adapters/fastify/src/__tests__/selected-routes.test.ts"
  printf '%s\n' 'reviewed Fastify adapter' \
    > "$fixture_repo/server-adapters/fastify/src/index.ts"
  printf '%s\n' 'reviewed selected Fastify adapter' \
    > "$fixture_repo/server-adapters/fastify/src/selected.ts"
  printf '%s\n' 'reviewed CommonJS type consumer' \
    > "$fixture_repo/server-adapters/fastify/test-fixtures/selected-package-types/consumer.cts"
  printf '%s\n' 'reviewed ESM type consumer' \
    > "$fixture_repo/server-adapters/fastify/test-fixtures/selected-package-types/consumer.mts"
  printf '%s\n' '{"compilerOptions":{"module":"NodeNext"}}' \
    > "$fixture_repo/server-adapters/fastify/test-fixtures/selected-package-types/tsconfig.json"
  printf '%s\n' 'reviewed Fastify build configuration' \
    > "$fixture_repo/server-adapters/fastify/tsdown.config.ts"
  git -C "$fixture_repo" add -A
  git -C "$fixture_repo" commit -q -m 'exact selected-route exports'
  valid_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  fixture_head_surface_sha256="$(cd "$fixture_repo" && pf3553_surface_digest "$valid_head")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$base_sha" \
        HEAD_SHA="$fixture_head" \
        PR_NUMBER=373 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-3553-selected-routes \
        BASE_REF=main \
        PAPERSFLOW_PF3553_BASE_SURFACE_SHA256="$fixture_base_surface_sha256" \
        PAPERSFLOW_PF3553_HEAD_SURFACE_SHA256="$fixture_head_surface_sha256" \
        "$@" \
        bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  assert_rejected() {
    local label="$1"
    local fixture_head="$2"
    output="$test_root/${label}.log"
    if run_fixture_admission "$fixture_head" "$output"; then
      echo "PF-3553 hostile fixture unexpectedly passed: $label" >&2
      cat "$output" >&2
      return 1
    fi
    if ! grep -Fq 'PF-3553 selected-route export admission failed:' "$output"; then
      echo "PF-3553 hostile fixture failed for an unexpected reason: $label" >&2
      cat "$output" >&2
      return 1
    fi
  }

  json_mutation_head() (
    local path="$1"
    local mode="$2"
    cd "$fixture_repo"
    git reset -q --hard "$valid_head"
    node - "$path" "$mode" <<'NODE'
const fs = require('node:fs');
const [path, mode] = process.argv.slice(2);
const manifest = JSON.parse(fs.readFileSync(path, 'utf8'));
switch (mode) {
  case 'script':
    manifest.scripts.reviewed = 'untrusted-script';
    break;
  case 'lifecycle':
    manifest.scripts.preinstall = 'untrusted-lifecycle';
    break;
  case 'dependency':
    manifest.dependencies['untrusted-dependency'] = '^1.0.0';
    break;
  case 'files':
    manifest.files.push('unreviewed-output');
    break;
  case 'retarget':
    manifest.exports['./server-adapter/selected'].import.default =
      './dist/server/server-adapter/retargeted.js';
    break;
  case 'traversal':
    manifest.exports['./selected'].require.default = '../outside.cjs';
    break;
  case 'wildcard':
    manifest.exports['./*'] = './dist/*.js';
    break;
  case 'extra-export':
    manifest.exports['./unreviewed'] = './dist/unreviewed.js';
    break;
  case 'extra-condition':
    manifest.exports['./selected'].import.browser = './dist/selected.browser.js';
    break;
  case 'missing-export':
    delete manifest.exports['./server-adapter/routes/harness'];
    break;
  case 'reorder-added-condition': {
    const selected = manifest.exports['./selected'].import;
    manifest.exports['./selected'].import = {
      default: selected.default,
      types: selected.types,
    };
    break;
  }
  case 'reorder-existing-condition': {
    const root = manifest.exports['.'].import;
    manifest.exports['.'].import = {
      default: root.default,
      types: root.types,
    };
    break;
  }
  default:
    throw new Error(`Unknown fixture mutation: ${mode}`);
}
fs.writeFileSync(path, `${JSON.stringify(manifest, null, 2)}\n`);
NODE
    git add -A
    git commit -q -m "mutate manifest: $mode"
    git rev-parse HEAD
  )

  graph_mutation_head() (
    local mode="$1"
    cd "$fixture_repo"
    git reset -q --hard "$valid_head"
    case "$mode" in
      lockfile)
        printf '%s\n' 'unreviewed: true' >> pnpm-lock.yaml
        ;;
      workspace)
        printf '%s\n' "  - 'unreviewed/*'" >> pnpm-workspace.yaml
        ;;
      nested-manifest)
        printf '%s\n' '{"name":"@mastra/core","version":"2.0.0"}' \
          > packages/core/package.json
        ;;
      pnpm-hook)
        printf '%s\n' 'module.exports.unreviewed = true;' >> .pnpmfile.cjs
        ;;
      patch)
        printf '%s\n' 'unreviewed patch content' >> patches/trusted.patch
        ;;
      unknown-workspace)
        mkdir -p server-adapters/unreviewed
        printf '%s\n' '{"name":"@mastra/unreviewed"}' \
          > server-adapters/unreviewed/package.json
        ;;
      *)
        echo "Unknown graph mutation: $mode" >&2
        return 2
        ;;
    esac
    git add -A
    git commit -q -m "mutate dependency graph: $mode"
    git rev-parse HEAD
  )

  output="$test_root/accepted.log"
  run_fixture_admission "$valid_head" "$output"
  grep -Fxq 'lane=pf3553-selected-route-exports' "$output"

  mutation_head="$(json_mutation_head packages/server/package.json script)"
  assert_rejected script-metadata "$mutation_head"
  mutation_head="$(json_mutation_head server-adapters/fastify/package.json lifecycle)"
  assert_rejected lifecycle-metadata "$mutation_head"
  mutation_head="$(json_mutation_head server-adapters/fastify/package.json dependency)"
  assert_rejected dependency-metadata "$mutation_head"
  mutation_head="$(json_mutation_head packages/server/package.json files)"
  assert_rejected files-metadata "$mutation_head"
  mutation_head="$(json_mutation_head packages/server/package.json retarget)"
  assert_rejected export-retarget "$mutation_head"
  mutation_head="$(json_mutation_head server-adapters/fastify/package.json traversal)"
  assert_rejected export-traversal "$mutation_head"
  mutation_head="$(json_mutation_head packages/server/package.json wildcard)"
  assert_rejected wildcard-export "$mutation_head"
  mutation_head="$(json_mutation_head server-adapters/fastify/package.json extra-export)"
  assert_rejected extra-export "$mutation_head"
  mutation_head="$(json_mutation_head server-adapters/fastify/package.json extra-condition)"
  assert_rejected extra-condition "$mutation_head"
  mutation_head="$(json_mutation_head server-adapters/fastify/package.json reorder-added-condition)"
  assert_rejected reorder-added-condition "$mutation_head"
  mutation_head="$(json_mutation_head server-adapters/fastify/package.json reorder-existing-condition)"
  assert_rejected reorder-existing-condition "$mutation_head"
  mutation_head="$(json_mutation_head packages/server/package.json missing-export)"
  assert_rejected missing-export "$mutation_head"

  for graph_mutation in \
    lockfile workspace nested-manifest pnpm-hook patch unknown-workspace; do
    mutation_head="$(graph_mutation_head "$graph_mutation")"
    assert_rejected "$graph_mutation" "$mutation_head"
  done

  mutation_head="$(
    cd "$fixture_repo"
    git reset -q --hard "$valid_head"
    printf '%s\n' '{invalid json' > packages/server/package.json
    git add -A
    git commit -q -m 'invalid Server manifest'
    git rev-parse HEAD
  )"
  assert_rejected invalid-json "$mutation_head"

  mutation_head="$(
    cd "$fixture_repo"
    git reset -q --hard "$valid_head"
    git rm -q server-adapters/fastify/package.json
    git commit -q -m 'delete Fastify manifest'
    git rev-parse HEAD
  )"
  assert_rejected deleted-manifest "$mutation_head"

  mutation_head="$(
    cd "$fixture_repo"
    git reset -q --hard "$valid_head"
    rm server-adapters/fastify/package.json
    ln -s ../fastify-package.json server-adapters/fastify/package.json
    git add -A
    git commit -q -m 'replace Fastify manifest with symlink'
    git rev-parse HEAD
  )"
  assert_rejected nonregular-manifest "$mutation_head"

  mutation_head="$(
    cd "$fixture_repo"
    git reset -q --hard "$valid_head"
    printf '%s\n' 'unreviewed selected implementation' \
      > server-adapters/fastify/src/selected.ts
    git add server-adapters/fastify/src/selected.ts
    git commit -q -m 'mutate reviewed selected source'
    git rev-parse HEAD
  )"
  output="$test_root/reviewed-surface-drift.log"
  if run_fixture_admission "$mutation_head" "$output"; then
    echo 'PF-3553 source drift outside the reviewed file identities unexpectedly passed.' >&2
    return 1
  fi
  grep -Fq 'PF-3553 selected-route file identities differ from the reviewed head.' "$output"

  output="$test_root/wrong-head-metadata.log"
  if run_fixture_admission "$valid_head" "$output" HEAD_REF=feature/not-pf-3553; then
    echo 'PF-3553 exact manifests with wrong PR metadata unexpectedly passed.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  output="$test_root/wrong-base-metadata.log"
  if run_fixture_admission "$valid_head" "$output" BASE_REF=ci/unreviewed-policy; then
    echo 'PF-3553 exact manifests with an unreviewed base unexpectedly passed.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-3553 exact reviewed-surface, export-order, dependency-graph, metadata, and file-mode admission fixtures passed.'
)

run_pf558_admission_self_tests() (
  local script_path test_root fixture_repo base_sha fork_parent upstream_parent merge_commit head_sha output
  local package_hash server_hash workspace_hash lockfile_hash patch_hash
  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf558_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-558 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf558_fixture_cleanup EXIT
  mkdir -p "$fixture_repo/packages/server"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-558 admission fixture'
  printf '{"name":"fixture"}\n' > "$fixture_repo/package.json"
  printf '{"name":"server"}\n' > "$fixture_repo/packages/server/package.json"
  printf 'packages: []\n' > "$fixture_repo/pnpm-workspace.yaml"
  printf 'lockfileVersion: 9.0\n' > "$fixture_repo/pnpm-lock.yaml"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m base
  base_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  fork_parent="$base_sha"

  git -C "$fixture_repo" switch -q -c upstream
  printf 'upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" switch -q main
  git -C "$fixture_repo" merge -q --no-ff upstream -m merge
  merge_commit="$(git -C "$fixture_repo" rev-parse HEAD)"

  printf '{"name":"approved"}\n' > "$fixture_repo/package.json"
  printf '{"name":"approved-server"}\n' > "$fixture_repo/packages/server/package.json"
  printf 'packages:\n  - packages/*\n' > "$fixture_repo/pnpm-workspace.yaml"
  printf 'lockfileVersion: 9.0\nsettings:\n  autoInstallPeers: false\n' > "$fixture_repo/pnpm-lock.yaml"
  mkdir -p "$fixture_repo/patches"
  printf 'approved patch\n' > "$fixture_repo/patches/@earendil-works__pi-tui@0.80.6.patch"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m approved
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  package_hash="$(sha256sum "$fixture_repo/package.json" | awk '{print $1}')"
  server_hash="$(sha256sum "$fixture_repo/packages/server/package.json" | awk '{print $1}')"
  workspace_hash="$(sha256sum "$fixture_repo/pnpm-workspace.yaml" | awk '{print $1}')"
  lockfile_hash="$(sha256sum "$fixture_repo/pnpm-lock.yaml" | awk '{print $1}')"
  patch_hash="$(sha256sum "$fixture_repo/patches/@earendil-works__pi-tui@0.80.6.patch" | awk '{print $1}')"

  run_fixture_admission() {
    local fixture_output="$1"
    shift
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$base_sha" HEAD_SHA="$head_sha" PR_NUMBER=266 \
        HEAD_REPOSITORY=mbenhamd/mastra HEAD_REF=feature/pf-558-upstream-sync-20260714 BASE_REF=main \
        PAPERSFLOW_PF558_MERGE_COMMIT="$merge_commit" \
        PAPERSFLOW_PF558_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF558_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF558_PACKAGE_JSON_SHA256="$package_hash" \
        PAPERSFLOW_PF558_SERVER_PACKAGE_JSON_SHA256="$server_hash" \
        PAPERSFLOW_PF558_WORKSPACE_SHA256="$workspace_hash" \
        PAPERSFLOW_PF558_LOCKFILE_SHA256="$lockfile_hash" \
        PAPERSFLOW_PF558_PI_TUI_PATCH_SHA256="$patch_hash" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$output"
  grep -Fxq 'lane=pf558-upstream-sync' "$output"

  printf '{"name":"tampered"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" commit -q -am tampered
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/tampered.log"
  if run_fixture_admission "$output"; then
    echo 'Tampered PF-558 manifest unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'approved dependency file hash changed: package.json' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  printf 'lockfileVersion: 9.0\ntampered: true\n' > "$fixture_repo/pnpm-lock.yaml"
  git -C "$fixture_repo" commit -q -am 'tamper lockfile'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/tampered-lockfile.log"
  if run_fixture_admission "$output"; then
    echo 'Tampered PF-558 lockfile unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'approved dependency file hash changed: pnpm-lock.yaml' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  printf 'tampered patch\n' > "$fixture_repo/patches/@earendil-works__pi-tui@0.80.6.patch"
  git -C "$fixture_repo" commit -q -am 'tamper approved patch'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/tampered-patch.log"
  if run_fixture_admission "$output"; then
    echo 'Tampered PF-558 approved patch unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'approved dependency file hash changed: patches/@earendil-works__pi-tui@0.80.6.patch' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  printf 'unreviewed\n' > "$fixture_repo/patches/unreviewed.patch"
  git -C "$fixture_repo" add patches/unreviewed.patch
  git -C "$fixture_repo" commit -q -m unreviewed
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/unreviewed.log"
  if run_fixture_admission "$output"; then
    echo 'Unreviewed PF-558 dependency path unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'outside the exact reviewed set' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/wrong-pr.log"
  if run_fixture_admission "$output" PR_NUMBER=999; then
    echo 'Wrong PR metadata unexpectedly passed PF-558 admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-558 upstream-sync admission fixtures passed.'
)

run_pf9666_patched_cfworker_admission_self_tests() (
  local script_path test_root fixture_repo base_sha head_sha reviewed_head output
  local patch_path='patches/@cfworker__json-schema@4.1.6.patch'
  local patch_hash
  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf9666_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-9666 patched cfworker admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf9666_fixture_cleanup EXIT
  mkdir -p "$fixture_repo/packages/schema-compat" "$fixture_repo/agent-sdks/claude/src" \
    "$fixture_repo/agent-sdks/openai/src" "$fixture_repo/mastracode/factory/src/routes" "$fixture_repo/patches"
  local -a owned_sources=(agent-sdks/claude/src/utils.ts agent-sdks/openai/src/utils.ts
    mastracode/factory/src/routes/projects.ts)

  # Writes the fixture lockfile; $1 is the cfworker patch_hash (empty: base).
  write_fixture_lockfile() {
    {
      printf '%s\n' "lockfileVersion: '9.0'" '' 'patchedDependencies:' \
        '  body-parser@2.3.0: 0000000000000000000000000000000000000000000000000000000000000001'
      [[ -z "$1" ]] || printf '%s\n' "  '@cfworker/json-schema@4.1.6': $1"
      printf '%s\n' '' 'importers:' '' '  packages/schema-compat:' '    devDependencies:'
      [[ -z "$1" ]] || printf '%s\n' "      '@cfworker/json-schema':" '        specifier: ^4.1.6' \
        "        version: 4.1.6(patch_hash=$1)"
      printf '%s\n' '      vitest:' '        specifier: ^4.1.0' '        version: 4.1.0' '' 'snapshots:' '' \
        "  '@cfworker/json-schema@4.1.1': {}"
      [[ -z "$1" ]] || printf '%s\n' '' "  '@cfworker/json-schema@4.1.6(patch_hash=$1)': {}"
    } > "$fixture_repo/pnpm-lock.yaml"
  }

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-9666 admission fixture'
  printf '{"name":"fixture"}\n' > "$fixture_repo/package.json"
  printf '{"name":"@mastra/schema-compat","devDependencies":{"vitest":"^4.1.0"}}\n' \
    > "$fixture_repo/packages/schema-compat/package.json"
  printf '{"name":"@mastra/claude"}\n' > "$fixture_repo/agent-sdks/claude/package.json"
  printf '{"name":"@mastra/openai"}\n' > "$fixture_repo/agent-sdks/openai/package.json"
  local owned_source
  for owned_source in "${owned_sources[@]}"; do
    printf 'export const reviewed = 1;\n' > "$fixture_repo/$owned_source"
  done
  printf 'body-parser patch\n' > "$fixture_repo/patches/body-parser@2.3.0.patch"
  printf '%s\n' 'packages:' '  - packages/*' '' 'patchedDependencies:' \
    '  body-parser@2.3.0: patches/body-parser@2.3.0.patch' > "$fixture_repo/pnpm-workspace.yaml"
  write_fixture_lockfile ''
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m base
  base_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  printf 'reviewed cfworker patch\n' > "$fixture_repo/$patch_path"
  patch_hash="$(sha256sum "$fixture_repo/$patch_path" | awk '{print $1}')"
  printf '%s\n' "  '@cfworker/json-schema@4.1.6': $patch_path" >> "$fixture_repo/pnpm-workspace.yaml"
  write_fixture_lockfile "$patch_hash"
  printf '{"name":"@mastra/schema-compat","devDependencies":{"vitest":"^4.1.0","@cfworker/json-schema":"^4.1.6"}}\n' \
    > "$fixture_repo/packages/schema-compat/package.json"
  printf '{"name":"@mastra/claude","dependencies":{"@mastra/schema-compat":"workspace:*"}}\n' \
    > "$fixture_repo/agent-sdks/claude/package.json"
  printf '{"name":"@mastra/openai","dependencies":{"@mastra/schema-compat":"workspace:*"}}\n' \
    > "$fixture_repo/agent-sdks/openai/package.json"
  for owned_source in "${owned_sources[@]}"; do
    printf 'export const reviewed = 2;\n' > "$fixture_repo/$owned_source"
  done
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m reviewed
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  head_sha="$reviewed_head"

  fixture_pin() {
    sha256sum "$fixture_repo/$1" | awk '{print $1}'
  }
  local -a pins=(
    PAPERSFLOW_PF9666_PACKAGE_JSON_SHA256="$(fixture_pin packages/schema-compat/package.json)"
    PAPERSFLOW_PF9666_CLAUDE_PACKAGE_JSON_SHA256="$(fixture_pin agent-sdks/claude/package.json)"
    PAPERSFLOW_PF9666_OPENAI_PACKAGE_JSON_SHA256="$(fixture_pin agent-sdks/openai/package.json)"
    PAPERSFLOW_PF9666_WORKSPACE_SHA256="$(fixture_pin pnpm-workspace.yaml)"
    PAPERSFLOW_PF9666_LOCKFILE_SHA256="$(fixture_pin pnpm-lock.yaml)"
    PAPERSFLOW_PF9666_CFWORKER_PATCH_SHA256="$patch_hash"
    PAPERSFLOW_PF9666_BASE_BLOBS="$(cd "$fixture_repo" && pf9666_fixture_blob_table "$base_sha" pnpm-lock.yaml \
      pnpm-workspace.yaml agent-sdks/claude/package.json agent-sdks/openai/package.json "${owned_sources[@]}")"
    PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(cd "$fixture_repo" &&
      pf9666_fixture_blob_table "$reviewed_head" "${owned_sources[@]}")"
  )

  run_fixture_admission() {
    local fixture_output="$1"
    shift
    (
      pf9666_fixture_head_pins "$fixture_repo" "${pin_base_sha:-$base_sha}" "$head_sha" || exit 1
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$base_sha" HEAD_SHA="$head_sha" PR_NUMBER=631 \
        HEAD_REPOSITORY=mbenhamd/mastra HEAD_REF=fix/pf-9666-schema-compat-no-codegen BASE_REF=main \
        "${pins[@]}" "${pf9666_pins[@]}" "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$output"
  grep -Fxq 'PF-9666 exact patched cfworker dependency graph accepted from trusted base policy.' "$output"
  grep -Fxq 'lane=standard' "$output"

  printf 'reviewed cfworker patch!\n' > "$fixture_repo/$patch_path"
  git -C "$fixture_repo" commit -q -am 'tamper reviewed patch'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/tampered-patch.log"
  if run_fixture_admission "$output"; then
    echo 'Tampered PF-9666 patch unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq "PF-9666 reviewed dependency file hash changed: $patch_path" "$output"

  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  printf 'unreviewed\n' > "$fixture_repo/patches/unreviewed.patch"
  git -C "$fixture_repo" add patches/unreviewed.patch
  git -C "$fixture_repo" commit -q -m 'add unreviewed patch'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/unreviewed-patch.log"
  if run_fixture_admission "$output"; then
    echo 'Unreviewed PF-9666 patch file unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 watched dependency-graph paths are outside the exact reviewed set' "$output"

  # Git quotes a non-ASCII path by default; the head pin's raw listing refuses
  # the name before the dependency-graph comparison runs.
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  mkdir -p "$fixture_repo/pkg-é"
  printf '{"name":"unreviewed"}\n' > "$fixture_repo/pkg-é/package.json"
  git -C "$fixture_repo" add "pkg-é/package.json"
  git -C "$fixture_repo" commit -q -m 'add a manifest under a non-ASCII directory'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/non-ascii-manifest.log"
  if run_fixture_admission "$output"; then
    echo 'A manifest under a non-ASCII directory unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 refuses a changed path outside printable ASCII.' "$output"
  grep -Fq 'PF-9666 could not list the changed paths of the reviewed head.' "$output"

  # A name with a byte that is not UTF-8, checked under a UTF-8 locale.
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  local invalid_utf8_dir
  invalid_utf8_dir="$(printf 'pkg-\351')"
  mkdir -p "$fixture_repo/$invalid_utf8_dir"
  printf '{"name":"unreviewed"}\n' > "$fixture_repo/$invalid_utf8_dir/package.json"
  git -C "$fixture_repo" add "$invalid_utf8_dir/package.json"
  git -C "$fixture_repo" commit -q -m 'add a manifest under a directory name that is not UTF-8'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/invalid-utf8-manifest.log"
  if run_fixture_admission "$output" LC_ALL=C.UTF-8; then
    echo 'A manifest under a directory name that is not UTF-8 unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 refuses a changed path outside printable ASCII.' "$output"
  grep -Fq 'PF-9666 could not list the changed paths of the reviewed head.' "$output"

  # A patch file in a nested patches directory is a seventh graph file.
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  mkdir -p "$fixture_repo/agent-sdks/openai/patches"
  printf 'extra\n' > "$fixture_repo/agent-sdks/openai/patches/extra.patch"
  git -C "$fixture_repo" add agent-sdks/openai/patches/extra.patch
  git -C "$fixture_repo" commit -q -m 'add a nested patch file'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/nested-patch.log"
  if run_fixture_admission "$output"; then
    echo 'A nested patch file unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 changed dependency-graph files are outside the exact reviewed set' "$output"

  # pnpm 11 loads .pnpmfile.mjs: a seventh graph file.
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  printf 'export const hooks = {};\n' > "$fixture_repo/.pnpmfile.mjs"
  git -C "$fixture_repo" add .pnpmfile.mjs
  git -C "$fixture_repo" commit -q -m 'add an ESM pnpmfile'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/pnpmfile-mjs.log"
  if run_fixture_admission "$output"; then
    echo 'An ESM pnpmfile unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 watched dependency-graph paths are outside the exact reviewed set' "$output"

  # pnpm 11 also reads a workspace manifest named package.yaml.
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  printf 'name: unreviewed\n' > "$fixture_repo/agent-sdks/openai/package.yaml"
  git -C "$fixture_repo" add agent-sdks/openai/package.yaml
  git -C "$fixture_repo" commit -q -m 'add a YAML workspace manifest'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/package-yaml.log"
  if run_fixture_admission "$output"; then
    echo 'A YAML workspace manifest unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 changed dependency-graph files are outside the exact reviewed set' "$output"

  # The reviewed head blobs over a different base (one that changed an SDK
  # manifest) would undo that change; the base pins refuse it.
  git -C "$fixture_repo" reset -q --hard "$base_sha"
  printf '{"name":"@mastra/claude","private":true}\n' > "$fixture_repo/agent-sdks/claude/package.json"
  git -C "$fixture_repo" commit -q -am 'change the claude manifest on main'
  local moved_base
  moved_base="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" checkout -q "$reviewed_head" -- .
  git -C "$fixture_repo" commit -q -m 'reviewed blobs over the moved base'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/moved-base.log"
  # Pinned to this head over the moved base, so the base file pins answer.
  if pin_base_sha="$moved_base" run_fixture_admission "$output" BASE_SHA="$moved_base"; then
    echo 'The reviewed head blobs over a different base unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 reviewed base file hash changed: agent-sdks/claude/package.json' "$output"

  # Any other Agent SDK or Factory change than PR 631's own is refused.
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  printf 'export const extra = 1;\n' > "$fixture_repo/agent-sdks/openai/src/extra.ts"
  git -C "$fixture_repo" add agent-sdks/openai/src/extra.ts
  git -C "$fixture_repo" commit -q -m 'add an unreviewed SDK source'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/extra-sdk-source.log"
  if run_fixture_admission "$output"; then
    echo 'An unreviewed Agent SDK source unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 Agent SDK and Factory changes are outside the exact reviewed set' "$output"

  # A grep read error while filtering the changed paths refuses.
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  head_sha="$reviewed_head"
  local failing_grep_bin="$test_root/failing-grep-bin" real_grep
  real_grep="$(command -v grep)"
  mkdir -p "$failing_grep_bin"
  printf '%s\n' '#!/usr/bin/env bash' \
    'case "$*" in *pnpmfile*) echo "grep: read error" >&2; exit 2 ;; esac' \
    "exec '$real_grep' \"\$@\"" > "$failing_grep_bin/grep"
  chmod +x "$failing_grep_bin/grep"
  output="$test_root/graph-filter-error.log"
  if run_fixture_admission "$output" PATH="$failing_grep_bin:$PATH"; then
    echo 'A failed PF-9666 path filter unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 could not filter the changed paths.' "$output"

  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  head_sha="$reviewed_head"
  output="$test_root/wrong-pr.log"
  if run_fixture_admission "$output" PR_NUMBER=632; then
    echo 'Wrong PR metadata unexpectedly passed PF-9666 admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  # Pin the tampered lockfile blob so only the patch_hash coherence check
  # stands between it and admission.
  write_fixture_lockfile "$(printf 'another patch\n' | sha256sum | awk '{print $1}')"
  git -C "$fixture_repo" commit -q -am 'lockfile with another patch_hash'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/other-patch-hash.log"
  if run_fixture_admission "$output" PAPERSFLOW_PF9666_LOCKFILE_SHA256="$(fixture_pin pnpm-lock.yaml)"; then
    echo 'PF-9666 lockfile with another patch_hash unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'PF-9666 pnpm-lock.yaml patchedDependencies entry for @cfworker/json-schema@4.1.6 does not name the pinned patch.' "$output"

  echo 'PF-9666 patched cfworker admission fixtures passed.'
)

run_pf2009_admission_self_tests() (
  local script_path test_root fixture_repo base_sha fork_parent primary_upstream_parent
  local primary_merge_commit latest_upstream_parent latest_merge_commit head_sha output
  local package_hash server_hash workspace_hash lockfile_hash dependency_graph_hash weird_dir
  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf2009_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-2009 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf2009_fixture_cleanup EXIT
  mkdir -p "$fixture_repo/packages/server" "$fixture_repo/packages/nested" "$fixture_repo/patches"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-2009 admission fixture'
  printf '{"name":"fixture"}\n' > "$fixture_repo/package.json"
  printf '{"name":"server"}\n' > "$fixture_repo/packages/server/package.json"
  printf '{"name":"nested"}\n' > "$fixture_repo/packages/nested/package.json"
  printf 'packages:\n  - packages/*\n' > "$fixture_repo/pnpm-workspace.yaml"
  printf 'lockfileVersion: 9.0\n' > "$fixture_repo/pnpm-lock.yaml"
  printf 'approved patch\n' > "$fixture_repo/patches/existing.patch"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m base
  base_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  fork_parent="$base_sha"

  git -C "$fixture_repo" switch -q -c upstream
  printf 'upstream runtime\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  primary_upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" switch -q main
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'primary upstream merge'
  primary_merge_commit="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q upstream
  printf 'latest docs\n' > "$fixture_repo/latest.txt"
  git -C "$fixture_repo" add latest.txt
  git -C "$fixture_repo" commit -q -m 'latest upstream'
  latest_upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" switch -q main
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'latest upstream merge'
  latest_merge_commit="$(git -C "$fixture_repo" rev-parse HEAD)"

  printf '{"name":"approved"}\n' > "$fixture_repo/package.json"
  printf '{"name":"approved-server"}\n' > "$fixture_repo/packages/server/package.json"
  printf '{"name":"approved-nested"}\n' > "$fixture_repo/packages/nested/package.json"
  printf 'lockfileVersion: 9.0\nsettings:\n  autoInstallPeers: false\n' > "$fixture_repo/pnpm-lock.yaml"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m approved
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  package_hash="$(sha256sum "$fixture_repo/package.json" | awk '{print $1}')"
  server_hash="$(sha256sum "$fixture_repo/packages/server/package.json" | awk '{print $1}')"
  workspace_hash="$(sha256sum "$fixture_repo/pnpm-workspace.yaml" | awk '{print $1}')"
  lockfile_hash="$(sha256sum "$fixture_repo/pnpm-lock.yaml" | awk '{print $1}')"
  dependency_graph_hash="$(cd "$fixture_repo" && git_dependency_graph_sha256 "$head_sha")"

  run_fixture_admission() {
    local fixture_output="$1"
    shift
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$base_sha" HEAD_SHA="$head_sha" PR_NUMBER=277 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-2009-upstream-refresh-20260715 BASE_REF=main \
        PAPERSFLOW_PF2009_PRIMARY_MERGE_COMMIT="$primary_merge_commit" \
        PAPERSFLOW_PF2009_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF2009_PRIMARY_UPSTREAM_PARENT="$primary_upstream_parent" \
        PAPERSFLOW_PF2009_LATEST_MERGE_COMMIT="$latest_merge_commit" \
        PAPERSFLOW_PF2009_LATEST_FIRST_PARENT="$primary_merge_commit" \
        PAPERSFLOW_PF2009_LATEST_UPSTREAM_PARENT="$latest_upstream_parent" \
        PAPERSFLOW_PF2009_PACKAGE_JSON_SHA256="$package_hash" \
        PAPERSFLOW_PF2009_SERVER_PACKAGE_JSON_SHA256="$server_hash" \
        PAPERSFLOW_PF2009_WORKSPACE_SHA256="$workspace_hash" \
        PAPERSFLOW_PF2009_LOCKFILE_SHA256="$lockfile_hash" \
        PAPERSFLOW_PF2009_DEPENDENCY_GRAPH_SHA256="$dependency_graph_hash" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$output"
  grep -Fxq 'lane=pf2009-upstream-sync' "$output"

  printf '{"name":"tampered"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" commit -q -am tampered
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/tampered.log"
  if run_fixture_admission "$output"; then
    echo 'Tampered PF-2009 manifest unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'approved dependency file hash changed: package.json' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  printf '{"name":"tampered-nested"}\n' > "$fixture_repo/packages/nested/package.json"
  git -C "$fixture_repo" commit -q -am 'tamper nested manifest'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/tampered-graph.log"
  if run_fixture_admission "$output"; then
    echo 'Tampered PF-2009 dependency graph unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'dependency-graph tree hash changed' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  weird_dir="$fixture_repo/packages/"$'weird\nname'
  mkdir -p "$weird_dir"
  printf '{"name":"tampered-unusual-path"}\n' > "$weird_dir/package.json"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m 'tamper unusual dependency path'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/tampered-unusual-path.log"
  if run_fixture_admission "$output"; then
    echo 'Unusual-path PF-2009 dependency tampering unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'dependency-graph tree hash changed' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  printf 'unreviewed\n' > "$fixture_repo/patches/unreviewed.patch"
  git -C "$fixture_repo" add patches/unreviewed.patch
  git -C "$fixture_repo" commit -q -m 'unreviewed dependency path'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/unreviewed.log"
  if run_fixture_admission "$output"; then
    echo 'Unreviewed PF-2009 dependency path unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'outside the exact reviewed set' "$output"

  git -C "$fixture_repo" reset -q --hard HEAD^
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  output="$test_root/wrong-topology.log"
  if run_fixture_admission "$output" PAPERSFLOW_PF2009_LATEST_UPSTREAM_PARENT="$fork_parent"; then
    echo 'Wrong PF-2009 latest-upstream parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'latest-upstream merge topology' "$output"

  output="$test_root/wrong-pr.log"
  if run_fixture_admission "$output" PR_NUMBER=999; then
    echo 'Wrong PR metadata unexpectedly passed PF-2009 admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-2009 upstream-sync admission fixtures passed.'
)

run_pf2045_admission_self_tests() (
  local script_path test_root fixture_repo common_sha base_sha upstream_parent head_sha output
  local octopus_head non_merge_head forged_tree forged_head forged_resolution_tree forged_resolution_head
  local forged_changeset_tree forged_changeset_head forged_e2e_tree forged_e2e_head
  local benign_base benign_head benign_policy_blob benign_tree
  local extra_parent drift_base drift_head agent_utils_drift_base agent_utils_drift_head
  local approval_e2e_blob approval_e2e_sha approval_test_blob approval_test_sha
  local changeset_blob changeset_sha chat_route_blob chat_route_sha
  local agent_utils_blob agent_utils_sha agents_blob agents_sha
  local lockfile_blob lockfile_sha workspace_blob workspace_sha
  local fixture_conflict_stages path rehearsed_tree wrong_rehearsal_tree
  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf2045_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-2045 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf2045_fixture_cleanup EXIT

  mkdir -p "$fixture_repo"
  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-2045 admission fixture'
  printf '{"name":"fixture"}\n' > "$fixture_repo/package.json"
  mkdir -p "$fixture_repo/client-sdks/ai-sdk/src/__tests__"
  mkdir -p "$fixture_repo/packages/core/src/agent"
  mkdir -p "$fixture_repo/packages/server/src/server/handlers"
  printf 'expect(extractApproval()).toEqual(null);\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts"
  printf 'export const extractApprovals = () => latestApproval;\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/chat-route.ts"
  printf 'export const streamResult = () => onStream?.(result);\n' \
    > "$fixture_repo/packages/core/src/agent/utils.ts"
  printf 'export const options = { memory: clientMemory };\n' \
    > "$fixture_repo/packages/server/src/server/handlers/agents.ts"
  printf 'packages: []\nproviderUtils: old\n' > "$fixture_repo/pnpm-workspace.yaml"
  printf 'lockfileVersion: 9.0\ngraph: old\n' > "$fixture_repo/pnpm-lock.yaml"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  printf 'expect(extractApproval()).toEqual({ runId, toolCallId });\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts"
  printf 'export const extractApprovals = () => validateApprovalIdentity(latestApproval);\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/chat-route.ts"
  printf 'export const streamResult = () => notifyStreamObserver(onStream, result);\n' \
    > "$fixture_repo/packages/core/src/agent/utils.ts"
  printf 'export const options = { ...params, requestContext };\n' \
    > "$fixture_repo/packages/server/src/server/handlers/agents.ts"
  printf 'packages: []\nproviderUtils: vitest-4.1.10\n' > "$fixture_repo/pnpm-workspace.yaml"
  printf 'lockfileVersion: 9.0\ngraph: fork\n' > "$fixture_repo/pnpm-lock.yaml"
  git -C "$fixture_repo" commit -q -am fork
  base_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream "$common_sha"
  mkdir -p "$fixture_repo/.changeset"
  printf 'Approvals are collected across all assistant messages.\n' \
    > "$fixture_repo/.changeset/fresh-donuts-divide.md"
  printf "describe('whole-request approvals', () => {});\n" \
    > "$fixture_repo/client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts"
  printf 'expect(extractApprovals()).toContainHistoricalAndTrailingResponses();\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts"
  printf 'export const extractApprovals = () => scanAllAssistantMessages();\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/chat-route.ts"
  printf 'export const streamResult = async () => { onStream?.(result); await result.object; };\n' \
    > "$fixture_repo/packages/core/src/agent/utils.ts"
  printf 'export const options = { ...params, memory: authorizedMemoryOption };\n' \
    > "$fixture_repo/packages/server/src/server/handlers/agents.ts"
  printf 'packages: []\nproviderUtils: adds-3.0.28\n' > "$fixture_repo/pnpm-workspace.yaml"
  printf 'lockfileVersion: 9.0\ngraph: upstream\n' > "$fixture_repo/pnpm-lock.yaml"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  non_merge_head="$upstream_parent"

  git -C "$fixture_repo" switch -q main
  if git -C "$fixture_repo" merge -q --no-ff --no-commit upstream; then
    echo 'PF-2045 fixture unexpectedly merged without the six reviewed conflicts.' >&2
    return 1
  fi
  if [[ "$(git -C "$fixture_repo" ls-files -u | wc -l | tr -d ' ')" != 18 ]]; then
    echo 'PF-2045 fixture did not produce the eighteen reviewed conflict-stage entries.' >&2
    return 1
  fi
  printf 'expect(extractApprovals()).toEqual(trailingAssistantApprovalsOnly());\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts"
  printf 'Only trailing-message approvals resume; unsafe historical pending responses fail closed.\n' \
    > "$fixture_repo/.changeset/fresh-donuts-divide.md"
  printf "describe('trailing-message approval batch', () => {});\n" \
    > "$fixture_repo/client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts"
  printf 'export const extractApprovals = () => inspectTrailingAssistant({ failClosedHistoricalPending: true });\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/chat-route.ts"
  printf 'export const streamResult = async () => { notifyStreamObserver(onStream, result); await result.object; };\n' \
    > "$fixture_repo/packages/core/src/agent/utils.ts"
  printf 'export const options = { ...params, requestContext, memory: authorizedMemoryOption };\n' \
    > "$fixture_repo/packages/server/src/server/handlers/agents.ts"
  printf 'packages: []\nproviderUtils: vitest-4.1.10-and-3.0.28\n' > "$fixture_repo/pnpm-workspace.yaml"
  printf 'lockfileVersion: 9.0\ngraph: reconciled\n' > "$fixture_repo/pnpm-lock.yaml"
  git -C "$fixture_repo" add \
    .changeset/fresh-donuts-divide.md \
    client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts \
    client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts \
    client-sdks/ai-sdk/src/chat-route.ts \
    packages/core/src/agent/utils.ts packages/server/src/server/handlers/agents.ts \
    pnpm-workspace.yaml pnpm-lock.yaml
  git -C "$fixture_repo" commit -q -m 'PF-2045 upstream merge'
  head_sha="$(git -C "$fixture_repo" rev-parse HEAD)"
  rehearsed_tree="$(git -C "$fixture_repo" rev-parse "$head_sha^{tree}")"
  wrong_rehearsal_tree="$(git -C "$fixture_repo" rev-parse "$base_sha^{tree}")"
  changeset_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:.changeset/fresh-donuts-divide.md")"
  changeset_sha="$(
    git -C "$fixture_repo" show "$head_sha:.changeset/fresh-donuts-divide.md" |
      sha256sum |
      awk '{print $1}'
  )"
  approval_e2e_blob="$(
    git -C "$fixture_repo" rev-parse "$head_sha:client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts"
  )"
  approval_e2e_sha="$(
    git -C "$fixture_repo" show "$head_sha:client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts" |
      sha256sum |
      awk '{print $1}'
  )"
  approval_test_blob="$(
    git -C "$fixture_repo" rev-parse "$head_sha:client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts"
  )"
  approval_test_sha="$(
    git -C "$fixture_repo" show "$head_sha:client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts" |
      sha256sum |
      awk '{print $1}'
  )"
  chat_route_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:client-sdks/ai-sdk/src/chat-route.ts")"
  chat_route_sha="$(
    git -C "$fixture_repo" show "$head_sha:client-sdks/ai-sdk/src/chat-route.ts" |
      sha256sum |
      awk '{print $1}'
  )"
  agent_utils_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:packages/core/src/agent/utils.ts")"
  agent_utils_sha="$(
    git -C "$fixture_repo" show "$head_sha:packages/core/src/agent/utils.ts" |
      sha256sum |
      awk '{print $1}'
  )"
  agents_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:packages/server/src/server/handlers/agents.ts")"
  agents_sha="$(git -C "$fixture_repo" show "$head_sha:packages/server/src/server/handlers/agents.ts" | sha256sum | awk '{print $1}')"
  lockfile_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:pnpm-lock.yaml")"
  lockfile_sha="$(git -C "$fixture_repo" show "$head_sha:pnpm-lock.yaml" | sha256sum | awk '{print $1}')"
  workspace_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:pnpm-workspace.yaml")"
  workspace_sha="$(git -C "$fixture_repo" show "$head_sha:pnpm-workspace.yaml" | sha256sum | awk '{print $1}')"
  fixture_conflict_stages="$({
    for path in \
      client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts \
      client-sdks/ai-sdk/src/chat-route.ts \
      packages/core/src/agent/utils.ts \
      packages/server/src/server/handlers/agents.ts \
      pnpm-lock.yaml \
      pnpm-workspace.yaml; do
      printf '100644 %s 1\t%s\n' "$(git -C "$fixture_repo" rev-parse "$common_sha:$path")" "$path"
      printf '100644 %s 2\t%s\n' "$(git -C "$fixture_repo" rev-parse "$base_sha:$path")" "$path"
      printf '100644 %s 3\t%s\n' "$(git -C "$fixture_repo" rev-parse "$upstream_parent:$path")" "$path"
    done
  } | LC_ALL=C sort)"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$base_sha" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-2045-mastra-fork-merge-official-main-through-4fb4d881-before-the \
        BASE_REF=main \
        PAPERSFLOW_PF2045_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF2045_REHEARSED_BASE="$base_sha" \
        PAPERSFLOW_PF2045_REHEARSED_TREE="$rehearsed_tree" \
        PAPERSFLOW_PF2045_UPSTREAM_DELTA_PATH_COUNT=8 \
        PAPERSFLOW_PF2045_RECONCILED_PATH_COUNT=8 \
        PAPERSFLOW_PF2045_CONFLICT_FILE_COUNT=6 \
        PAPERSFLOW_PF2045_CONFLICT_STAGE_COUNT=18 \
        PAPERSFLOW_PF2045_CONFLICT_REGION_COUNT=6 \
        PAPERSFLOW_PF2045_CONFLICT_STAGES="$fixture_conflict_stages" \
        PAPERSFLOW_PF2045_AI_SDK_APPROVAL_TEST_BLOB="$approval_test_blob" \
        PAPERSFLOW_PF2045_AI_SDK_APPROVAL_TEST_SHA256="$approval_test_sha" \
        PAPERSFLOW_PF2045_AI_SDK_APPROVAL_E2E_BLOB="$approval_e2e_blob" \
        PAPERSFLOW_PF2045_AI_SDK_APPROVAL_E2E_SHA256="$approval_e2e_sha" \
        PAPERSFLOW_PF2045_AI_SDK_CHAT_ROUTE_BLOB="$chat_route_blob" \
        PAPERSFLOW_PF2045_AI_SDK_CHAT_ROUTE_SHA256="$chat_route_sha" \
        PAPERSFLOW_PF2045_AI_SDK_CHANGESET_BLOB="$changeset_blob" \
        PAPERSFLOW_PF2045_AI_SDK_CHANGESET_SHA256="$changeset_sha" \
        PAPERSFLOW_PF2045_AGENT_UTILS_BLOB="$agent_utils_blob" \
        PAPERSFLOW_PF2045_AGENT_UTILS_SHA256="$agent_utils_sha" \
        PAPERSFLOW_PF2045_AGENTS_BLOB="$agents_blob" \
        PAPERSFLOW_PF2045_AGENTS_SHA256="$agents_sha" \
        PAPERSFLOW_PF2045_LOCKFILE_BLOB="$lockfile_blob" \
        PAPERSFLOW_PF2045_LOCKFILE_SHA256="$lockfile_sha" \
        PAPERSFLOW_PF2045_WORKSPACE_BLOB="$workspace_blob" \
        PAPERSFLOW_PF2045_WORKSPACE_SHA256="$workspace_sha" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$head_sha" "$output"
  grep -Fxq 'lane=pf2045-upstream-sync' "$output"

  output="$test_root/wrong-rehearsal-tree.log"
  if run_fixture_admission \
    "$head_sha" "$output" PAPERSFLOW_PF2045_REHEARSED_TREE="$wrong_rehearsal_tree"; then
    echo 'PF-2045 wrong frozen rehearsal tree unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'exact rehearsal no longer reconstructs its frozen reviewed tree' "$output"

  git -C "$fixture_repo" switch -q -c benign-base-advance "$base_sha"
  printf 'trusted policy advanced without touching merge inputs\n' \
    > "$fixture_repo/protected-base-policy.txt"
  git -C "$fixture_repo" add protected-base-policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected base outside reviewed merge inputs'
  benign_base="$(git -C "$fixture_repo" rev-parse HEAD)"
  benign_policy_blob="$(git -C "$fixture_repo" rev-parse "$benign_base:protected-base-policy.txt")"
  git -C "$fixture_repo" read-tree "$head_sha^{tree}"
  git -C "$fixture_repo" update-index --add --cacheinfo \
    100644 "$benign_policy_blob" protected-base-policy.txt
  benign_tree="$(git -C "$fixture_repo" write-tree)"
  benign_head="$(printf 'PF-2045 merge on advanced protected base\n' | git -C "$fixture_repo" commit-tree \
    "$benign_tree" -p "$benign_base" -p "$upstream_parent")"
  git -C "$fixture_repo" reset -q --hard "$head_sha"
  output="$test_root/benign-protected-base-advance.log"
  run_fixture_admission "$benign_head" "$output" BASE_SHA="$benign_base"
  grep -Fxq 'lane=pf2045-upstream-sync' "$output"

  printf 'export const extractApprovals = () => scanAllAssistantMessages();\n' \
    > "$fixture_repo/client-sdks/ai-sdk/src/chat-route.ts"
  git -C "$fixture_repo" add client-sdks/ai-sdk/src/chat-route.ts
  forged_resolution_tree="$(git -C "$fixture_repo" write-tree)"
  forged_resolution_head="$(printf 'forged AI SDK conflict resolution\n' | git -C "$fixture_repo" commit-tree \
    "$forged_resolution_tree" -p "$base_sha" -p "$upstream_parent")"
  git -C "$fixture_repo" reset -q --hard "$head_sha"
  output="$test_root/forged-resolution.log"
  if run_fixture_admission "$forged_resolution_head" "$output"; then
    echo 'PF-2045 forged AI SDK conflict resolution unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq \
    'head does not contain the reviewed regular-file content: client-sdks/ai-sdk/src/chat-route.ts' \
    "$output"

  printf 'Approvals are collected across all assistant messages.\n' \
    > "$fixture_repo/.changeset/fresh-donuts-divide.md"
  git -C "$fixture_repo" add .changeset/fresh-donuts-divide.md
  forged_changeset_tree="$(git -C "$fixture_repo" write-tree)"
  forged_changeset_head="$(printf 'forged approval changeset overlay\n' | git -C "$fixture_repo" commit-tree \
    "$forged_changeset_tree" -p "$base_sha" -p "$upstream_parent")"
  git -C "$fixture_repo" reset -q --hard "$head_sha"
  output="$test_root/forged-changeset-overlay.log"
  if run_fixture_admission "$forged_changeset_head" "$output"; then
    echo 'PF-2045 forged approval changeset overlay unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq \
    'head does not contain the reviewed regular-file content: .changeset/fresh-donuts-divide.md' \
    "$output"

  printf "describe('whole-request approvals', () => {});\n" \
    > "$fixture_repo/client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts"
  git -C "$fixture_repo" add client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts
  forged_e2e_tree="$(git -C "$fixture_repo" write-tree)"
  forged_e2e_head="$(printf 'forged approval replay E2E overlay\n' | git -C "$fixture_repo" commit-tree \
    "$forged_e2e_tree" -p "$base_sha" -p "$upstream_parent")"
  git -C "$fixture_repo" reset -q --hard "$head_sha"
  output="$test_root/forged-e2e-overlay.log"
  if run_fixture_admission "$forged_e2e_head" "$output"; then
    echo 'PF-2045 forged approval replay E2E overlay unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq \
    'head does not contain the reviewed regular-file content: client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts' \
    "$output"

  git -C "$fixture_repo" switch -q main
  printf 'not part of the reviewed merge\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  forged_head="$(printf 'forged same-parent tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$base_sha" -p "$upstream_parent")"
  git -C "$fixture_repo" reset -q --hard "$head_sha"
  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output"; then
    echo 'PF-2045 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'does not match the reconstructed reviewed merge tree' "$output"

  git -C "$fixture_repo" switch -q -c agent-utils-conflict-drift "$base_sha"
  printf 'export const streamResult = () => notifyStreamObserver(onStream, result, forkGuard);\n' \
    > "$fixture_repo/packages/core/src/agent/utils.ts"
  git -C "$fixture_repo" commit -q -am 'advance protected base agent-utils conflict input'
  agent_utils_drift_base="$(git -C "$fixture_repo" rev-parse HEAD)"
  agent_utils_drift_head="$(printf 'discarded protected-base agent-utils conflict guard\n' | \
    git -C "$fixture_repo" commit-tree \
      "$head_sha^{tree}" -p "$agent_utils_drift_base" -p "$upstream_parent")"
  output="$test_root/agent-utils-conflict-stage-drift.log"
  if run_fixture_admission "$agent_utils_drift_head" "$output" BASE_SHA="$agent_utils_drift_base"; then
    echo 'PF-2045 merge that discarded the newer agent-utils conflict input unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'merge conflict inputs differ from the 18 reviewed' "$output"

  git -C "$fixture_repo" switch -q -c drift-base "$base_sha"
  printf 'export const options = { ...params, requestContext, forkGuard: true };\n' \
    > "$fixture_repo/packages/server/src/server/handlers/agents.ts"
  git -C "$fixture_repo" commit -q -am 'advance protected base conflict input'
  drift_base="$(git -C "$fixture_repo" rev-parse HEAD)"
  drift_head="$(printf 'discarded protected-base guard\n' | git -C "$fixture_repo" commit-tree \
    "$head_sha^{tree}" -p "$drift_base" -p "$upstream_parent")"
  output="$test_root/base-stage-drift.log"
  if run_fixture_admission "$drift_head" "$output" BASE_SHA="$drift_base"; then
    echo 'PF-2045 merge that discarded a newer protected-base conflict input unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'merge conflict inputs differ from the 18 reviewed' "$output"

  output="$test_root/wrong-upstream-parent.log"
  if run_fixture_admission "$head_sha" "$output" PAPERSFLOW_PF2045_UPSTREAM_PARENT="$base_sha"; then
    echo 'Wrong PF-2045 upstream parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-first-parent.log"
  if run_fixture_admission "$head_sha" "$output" BASE_SHA="$upstream_parent"; then
    echo 'Wrong PF-2045 first parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  git -C "$fixture_repo" switch -q main
  git -C "$fixture_repo" reset -q --hard "$base_sha"
  git -C "$fixture_repo" switch -q -c extra
  printf 'extra\n' > "$fixture_repo/extra.txt"
  git -C "$fixture_repo" add extra.txt
  git -C "$fixture_repo" commit -q -m extra
  extra_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  octopus_head="$(printf 'unreviewed octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$head_sha^{tree}" -p "$base_sha" -p "$upstream_parent" -p "$extra_parent")"
  output="$test_root/extra-parent.log"
  if run_fixture_admission "$octopus_head" "$output"; then
    echo 'PF-2045 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$head_sha" "$output" HEAD_REF=feature/not-pf-2045; then
    echo 'Wrong PF-2045 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  output="$test_root/non-merge-head.log"
  if run_fixture_admission "$non_merge_head" "$output" BASE_SHA="$base_sha"; then
    echo 'Non-merge PF-2045 head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  echo 'PF-2045 upstream-sync topology and reconstructed-tree admission fixtures passed.'
)

run_pf4051_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output
  local trusted_main extra_shared_parent unapproved_base mock_bin command_log preservation_command
  local web_install_line web_check_line web_test_line

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf4051_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-4051 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf4051_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-4051 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  # Only the package-command boundary is mocked below. These tracked files let
  # the real admitted validation path check topology and preserved surfaces.
  while IFS= read -r path; do
    mkdir -p "$fixture_repo/$(dirname "$path")"
    printf '\n' > "$fixture_repo/$path"
  done <<'EOF'
packages/core/src/harness/v1/contracts.ts
packages/core/src/harness/v1/harness.ts
packages/core/src/harness/v1/index.ts
packages/core/src/harness/v1/session.ts
packages/core/src/agent-controller/agent-controller.ts
packages/core/src/agent-controller/index.ts
packages/server/src/server/handlers/harness.ts
packages/server/src/server/handlers/agent-controller.ts
packages/server/src/server/server-adapter/routes/harness.ts
packages/server/src/server/server-adapter/routes/agent-controller.ts
client-sdks/client-js/src/resources/harness.ts
client-sdks/client-js/src/resources/agent-controller.ts
docs/src/content/en/docs/harness/overview.mdx
packages/_types-builder/src/index.js
packages/_types-builder/src/replace-types.js
scripts/affected-tests.mjs
EOF
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'reviewed main\n' > "$fixture_repo/main.txt"
  git -C "$fixture_repo" add main.txt
  git -C "$fixture_repo" commit -q -m 'reviewed main'
  trusted_main="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" switch -q -c extra-shared "$common_sha"
  printf 'extra shared ancestry\n' > "$fixture_repo/extra-shared.txt"
  git -C "$fixture_repo" add extra-shared.txt
  git -C "$fixture_repo" commit -q -m 'independent source ancestry'
  extra_shared_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" switch -q -c fork "$common_sha"
  git -C "$fixture_repo" merge -q --no-ff extra-shared -m 'source combines independent ancestry'
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff "$trusted_main" -m 'reconcile landed main'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$trusted_main"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" merge -q --no-ff "$extra_shared_parent" -m 'unapproved extra shared ancestry'
  unapproved_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$trusted_main")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$trusted_main" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$trusted_main" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-4051-mastra-upstream-sync-2de367c9-r4 \
        BASE_REF=main \
        PAPERSFLOW_PF4051_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF4051_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF4051_MAIN_PARENT="$trusted_main" \
        PAPERSFLOW_PF4051_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF4051_REVIEWED_TREE="$reviewed_tree" \
        PAPERSFLOW_PF4051_TRUSTED_MAIN="$trusted_main" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/pending-pins.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF4051_MERGE_COMMIT=PENDING_PF4051_MERGE_COMMIT \
    PAPERSFLOW_PF4051_REVIEWED_TREE=PENDING_PF4051_REVIEWED_TREE; then
    echo 'PF-4051 pending admission pins unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'exact-sync admission pins are pending; refusing admission' "$output"

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf4051-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF4051_MERGE_COMMIT="$forged_head"; then
    echo 'PF-4051 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF4051_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-4051 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent reconciliation merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF4051_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-4051 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent reconciliation merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF4051_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-4051 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent reconciliation merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF4051_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-4051 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-4051 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'lacks the reviewed trusted ancestry' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-4051 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not have the exact reviewed intersection' "$output"

  output="$test_root/unapproved-intersection.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$unapproved_base"; then
    echo 'PF-4051 additional shared source history unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not have the exact reviewed intersection' "$output"

  output="$test_root/upstream-outside-source-parent.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF4051_UPSTREAM_PARENT="$trusted_main"; then
    echo 'PF-4051 upstream provenance outside the reviewed source parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'source parent does not contain the reviewed official upstream parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-4051; then
    echo 'Wrong PF-4051 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  mock_bin="$test_root/bin"
  command_log="$test_root/validation-commands.log"
  mkdir -p "$mock_bin"
  cat > "$mock_bin/pnpm" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "${MOCK_PF4051_COMMAND_LOG:?}"
if [[ "$*" == '--dir stores/pg '* &&
  ( "${POSTGRES_HOST:-}" != 127.0.0.1 || "${POSTGRES_PORT:-}" != 32791 ) ]]; then
  echo 'PF-4051 PostgreSQL selection ignored the explicit native fixture endpoint.' >&2
  exit 32
fi
if [[ "${MOCK_FAIL_PF4051_SELECTION:-0}" == 1 &&
  "$*" == '--dir mastracode/web install --frozen-lockfile --ignore-scripts' ]]; then
  exit 29
fi
SH
  chmod +x "$mock_bin/pnpm"
  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  run_fixture_validation() {
    (
      cd "$fixture_repo"
      env PATH="$mock_bin:$PATH" MOCK_PF4051_COMMAND_LOG="$command_log" \
        POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=32791 \
        BASE_SHA="$protected_base" HEAD_SHA="$reviewed_head" \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-4051-mastra-upstream-sync-2de367c9-r4 BASE_REF=main \
        PAPERSFLOW_PF4051_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF4051_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF4051_MAIN_PARENT="$trusted_main" \
        PAPERSFLOW_PF4051_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF4051_REVIEWED_TREE="$reviewed_tree" \
        PAPERSFLOW_PF4051_TRUSTED_MAIN="$trusted_main" \
        "$@" bash "$script_path" --validate-pf4051-upstream-sync
    )
  }
  output="$test_root/validation-selection.log"
  run_fixture_validation > "$output" 2>&1
  grep -Fq -- "exec node $PACKED_DECLARATION_CHECK --package packages/agent-builder" "$command_log"
  grep -Fq -- '--fail-if-no-match check:fixtures' "$command_log"
  grep -Fq -- 'scripts/types-builder.test.ts' "$command_log"
  grep -Fq -- 'read/write pools' "$command_log"
  preservation_command="$(grep -F -- '--dir stores/pg exec vitest run --reporter=dot src/storage/index.pinned-init.test.ts' "$command_log")"
  [[ "$preservation_command" != *' -t '* ]]
  [[ "$preservation_command" == *'src/storage/domains/memory/clone-rollback.test.ts'* ]]
  grep -Fq -- 'src/agent/durable/step-start-chunk-shape.test.ts' "$command_log"
  grep -Fq -- 'src/agent/agent-processor.test.ts' "$command_log"
  grep -Fq -- 'src/processors/runner.test.ts' "$command_log"
  grep -Fq -- 'src/workflows/default.test.ts' "$command_log"
  grep -Fq -- 'src/loop/test-utils/aimock/scenarios/optional-agent-stages.scenario.test.ts' "$command_log"
  grep -Fq -- 'src/loop/test-utils/aimock/scenarios/optional-stages-approval.scenario.test.ts' "$command_log"
  grep -Fq -- 'src/loop/test-utils/aimock/scenarios/optional-stages-cancellation.scenario.test.ts' "$command_log"
  grep -Fq -- 'src/loop/test-utils/aimock/scenarios/optional-stages-mutable.scenario.test.ts' "$command_log"
  grep -Fxq -- '--dir server-adapters/hono exec vitest run --reporter=dot src/__tests__/hono-adapter.test.ts -t should strip mastra__resourceId|should strip reserved keys' "$command_log"
  grep -Fxq -- 'run test:mastracode' "$command_log"
  grep -Fxq -- '--dir pubsub/redis-streams exec vitest run --reporter=dot src/connection-and-cleanup.test.ts src/pubsub-ack-audit.test.ts' "$command_log"
  grep -Fq -- 'src/auth-seam.test.ts' "$command_log"
  grep -Fq -- 'src/session/org-seed-fail-open.test.ts src/session/memory-settings-hydration.test.ts' "$command_log"
  grep -Fq -- 'src/server/handlers/a2a-memory.test.ts' "$command_log"
  grep -Fq -- 'TranscriptSender.msw.test.tsx' "$command_log"
  grep -Fq -- 'experiment-item-route.msw.test.tsx' "$command_log"
  grep -Fq -- 'src/domains/traces/components/__tests__/no-traces-info.test.tsx' "$command_log"
  grep -Fq -- 'src/pages/agent-builder/__tests__/empty-collections.test.tsx' "$command_log"
  grep -Fq -- 'src/domains/experiments/components/__tests__/rerun-experiment-button.msw.test.tsx' "$command_log"
  grep -Fq -- 'src/pages/experiments/__tests__/experiments-compare.msw.test.tsx' "$command_log"
  grep -Fq -- 'src/pages/experiments/__tests__/experiments-run.msw.test.tsx' "$command_log"
  web_install_line="$(grep -nFx -- '--dir mastracode/web install --frozen-lockfile --ignore-scripts' "$command_log" | cut -d: -f1)"
  web_check_line="$(grep -nFx -- '--dir mastracode/web check' "$command_log" | cut -d: -f1)"
  web_test_line="$(grep -nFx -- '--dir mastracode/web exec vitest run --reporter=dot src/mastra/index.test.ts' "$command_log" | cut -d: -f1)"
  (( web_install_line < web_check_line && web_install_line < web_test_line ))
  output="$test_root/validation-failure.log"
  : > "$command_log"
  if run_fixture_validation MOCK_FAIL_PF4051_SELECTION=1 > "$output" 2>&1; then
    echo 'PF-4051 standalone Web install failure was swallowed.' >&2
    return 1
  else
    [[ "$?" == 29 ]]
  fi
  if grep -Eq -- '^--dir mastracode/web (check|exec vitest run)' "$command_log"; then
    echo 'PF-4051 ran Web validation after its standalone install failed.' >&2
    return 1
  fi
  if grep -Fq 'workspace build/lint and selected reconciliation validation passed' "$output"; then
    echo 'PF-4051 reported completed validation after a selected suite failed.' >&2
    return 1
  fi
  echo 'PF-4051 native and incoming test selection with failure propagation fixtures passed.'
  echo 'PF-4051 pending-pin, exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf6640_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf6640_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-6640 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf6640_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-6640 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=sync/pf-6640-upstream-f3e1b23 \
        BASE_REF=main \
        PAPERSFLOW_PF6640_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF6640_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF6640_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF6640_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf6640-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF6640_MERGE_COMMIT="$forged_head"; then
    echo 'PF-6640 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF6640_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-6640 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF6640_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-6640 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF6640_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-6640 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF6640_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-6640 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-6640 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-6640 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-6640; then
    echo 'Wrong PF-6640 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-6640 exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf11637_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_merge reviewed_tree reviewed_head correction_tree protected_base forged_tree forged_head
  local wrong_parent extra_parent_head wrong_tree_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf11637_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-11637 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf11637_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-11637 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_merge="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_merge^{tree}")"
  printf 'Corrected docs.\n' > "$fixture_repo/guide.mdx"
  git -C "$fixture_repo" add guide.mdx
  git -C "$fixture_repo" commit -q -m 'reviewed docs correction'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  correction_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_merge"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_merge"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=sync/pf-11637-upstream-a8c2f95 \
        BASE_REF=main \
        PF11637_WORKFLOW_CONTRACT=restricted-install-and-pg-validation-v1 \
        PAPERSFLOW_PF11637_CORRECTION_HEAD="$reviewed_head" \
        PAPERSFLOW_PF11637_CORRECTION_TREE="$correction_tree" \
        PAPERSFLOW_PF11637_MERGE_COMMIT="$reviewed_merge" \
        PAPERSFLOW_PF11637_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF11637_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF11637_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf11637-upstream-sync' "$output"

  local contract
  for contract in '' restricted-install-only; do
    output="$test_root/workflow-${contract:-legacy}.log"
    if run_fixture_admission "$reviewed_head" "$output" PF11637_WORKFLOW_CONTRACT="$contract"; then
      echo 'PF-11637 admitted a workflow without the full install and validation contract.' >&2
      return 1
    fi
    grep -Fq 'requires a workflow supporting restricted install and PostgreSQL validation' "$output"
    if grep -q '^lane=' "$output"; then
      echo 'PF-11637 emitted a lane for an incompatible workflow.' >&2
      return 1
    fi
  done

  # Pin the synthetic correction above each malformed source merge so
  # these cases still exercise the source tree and topology checks.
  run_fixture_with_merge() {
    local merge="$1" correction
    correction="$(git -C "$fixture_repo" commit-tree "$correction_tree" -p "$merge" -m correction)" || return
    run_fixture_admission "$correction" "$2" \
      PAPERSFLOW_PF11637_CORRECTION_HEAD="$correction" PAPERSFLOW_PF11637_MERGE_COMMIT="$merge"
  }

  output="$test_root/forged-tree.log"
  if run_fixture_with_merge "$forged_head" "$output"; then
    echo 'PF-11637 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'source tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_with_merge "$reversed_head" "$output"; then
    echo 'PF-11637 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_with_merge "$octopus_head" "$output"; then
    echo 'PF-11637 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_with_merge "$non_merge_head" "$output"; then
    echo 'PF-11637 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/uncorrected-merge.log"
  if run_fixture_admission "$reviewed_merge" "$output"; then
    echo 'PF-11637 admitted the source merge without its docs correction.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed docs correction' "$output"

  wrong_parent="$(git -C "$fixture_repo" commit-tree "$correction_tree" -p "$fork_parent" -m unrelated)"
  extra_parent_head="$(git -C "$fixture_repo" commit-tree "$correction_tree" -p "$reviewed_merge" -p "$extra_parent" -m extra)"
  local candidate
  for candidate in "$wrong_parent" "$extra_parent_head"; do
    output="$test_root/correction-parent-$candidate.log"
    if run_fixture_admission "$candidate" "$output" PAPERSFLOW_PF11637_CORRECTION_HEAD="$candidate"; then
      echo 'PF-11637 admitted a correction with the wrong parent set.' >&2
      return 1
    fi
    grep -Fq 'must have the reviewed merge as its only parent' "$output"
  done

  wrong_tree_head="$(git -C "$fixture_repo" commit-tree "$forged_tree" -p "$reviewed_merge" -m unreviewed)"
  output="$test_root/correction-tree.log"
  if run_fixture_admission "$wrong_tree_head" "$output" PAPERSFLOW_PF11637_CORRECTION_HEAD="$wrong_tree_head"; then
    echo 'PF-11637 admitted an unreviewed correction tree.' >&2
    return 1
  fi
  grep -Fq 'docs correction tree does not match the reviewed tree' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-11637 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-11637 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  local mismatch
  for mismatch in HEAD_REF=feature/not-pf-11637 HEAD_REPOSITORY=other/mastra BASE_REF=other-main; do
    output="$test_root/wrong-${mismatch%%=*}.log"
    if run_fixture_admission "$reviewed_head" "$output" "$mismatch"; then
      echo "Wrong PF-11637 metadata unexpectedly passed admission: $mismatch" >&2
      return 1
    fi
    grep -Fq 'do not match a reviewed upstream-sync lane' "$output"
  done

  echo 'PF-11637 correction, merge topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf5928_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf5928_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-5928 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf5928_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-5928 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-5928-mastra-upstream-sync-b0f7f91e \
        BASE_REF=main \
        PAPERSFLOW_PF5928_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF5928_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF5928_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF5928_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf5928-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF5928_MERGE_COMMIT="$forged_head"; then
    echo 'PF-5928 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF5928_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-5928 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF5928_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-5928 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF5928_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-5928 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF5928_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-5928 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-5928 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-5928 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-5928; then
    echo 'Wrong PF-5928 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-5928 exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf4402_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf4402_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-4402 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf4402_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-4402 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-4402-mastra-upstream-sync-ae7ba436 \
        BASE_REF=main \
        PAPERSFLOW_PF4402_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF4402_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF4402_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF4402_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf4402-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF4402_MERGE_COMMIT="$forged_head"; then
    echo 'PF-4402 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF4402_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-4402 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF4402_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-4402 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF4402_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-4402 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF4402_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-4402 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-4402 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-4402 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-4402; then
    echo 'Wrong PF-4402 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-4402 exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf3375_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf3375_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-3375 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf3375_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-3375 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-3375-mastra-upstream-sync-372b1a71 \
        BASE_REF=main \
        PAPERSFLOW_PF3375_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF3375_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF3375_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF3375_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf3375-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF3375_MERGE_COMMIT="$forged_head"; then
    echo 'PF-3375 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF3375_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-3375 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF3375_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-3375 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF3375_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-3375 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF3375_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-3375 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-3375 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-3375 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-3375; then
    echo 'Wrong PF-3375 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-3375 exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf4163_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local source_merge source_tree correction_head correction_tree
  local protected_base extra_intersection_base
  local forged_correction_tree forged_correction_head
  local unreviewed_descendant_tree unreviewed_descendant_head
  local wrong_parent_head extra_parent_head
  local reversed_source_merge reversed_source_correction
  local extra_source_parent octopus_source_merge octopus_source_correction
  local non_merge_source_merge non_merge_source_correction
  local altered_source_tree altered_source_merge altered_source_correction altered_correction_tree
  local wrong_graph_tree wrong_graph_correction_head nested_graph_tree nested_graph_correction_head
  local output path

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf4163_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-4163 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf4163_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-4163 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  while IFS= read -r path; do
    mkdir -p "$fixture_repo/$(dirname "$path")"
    printf 'fork dependency graph\n' > "$fixture_repo/$path"
  done < <(pf4163_install_allowlist)
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  while IFS= read -r path; do
    printf 'reviewed upstream dependency graph\n' > "$fixture_repo/$path"
  done < <(pf4163_install_allowlist)
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add .
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  source_merge="$(git -C "$fixture_repo" rev-parse HEAD)"
  source_tree="$(git -C "$fixture_repo" rev-parse "$source_merge^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"
  extra_intersection_base="$(printf 'extra merge base\n' | git -C "$fixture_repo" commit-tree \
    "$source_tree" -p "$protected_base" -p "$upstream_parent")"

  git -C "$fixture_repo" switch -q --detach "$source_merge"
  printf 'reviewed correction\n' > "$fixture_repo/correction.txt"
  git -C "$fixture_repo" add correction.txt
  correction_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$source_merge"
  correction_head="$(printf 'reviewed correction\n' | git -C "$fixture_repo" commit-tree \
    "$correction_tree" -p "$source_merge")"

  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_correction_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$source_merge"
  forged_correction_head="$(printf 'forged correction tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_correction_tree" -p "$source_merge")"

  git -C "$fixture_repo" switch -q --detach "$correction_head"
  printf 'unreviewed descendant\n' > "$fixture_repo/unreviewed.txt"
  git -C "$fixture_repo" add unreviewed.txt
  unreviewed_descendant_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$correction_head"
  unreviewed_descendant_head="$(printf 'unreviewed descendant\n' | git -C "$fixture_repo" commit-tree \
    "$unreviewed_descendant_tree" -p "$correction_head")"

  wrong_parent_head="$(printf 'wrong correction parent\n' | git -C "$fixture_repo" commit-tree \
    "$correction_tree" -p "$upstream_parent")"
  extra_parent_head="$(printf 'extra correction parent\n' | git -C "$fixture_repo" commit-tree \
    "$correction_tree" -p "$source_merge" -p "$common_sha")"

  reversed_source_merge="$(printf 'reversed source parents\n' | git -C "$fixture_repo" commit-tree \
    "$source_tree" -p "$upstream_parent" -p "$fork_parent")"
  reversed_source_correction="$(printf 'correction atop reversed source\n' | git -C "$fixture_repo" commit-tree \
    "$correction_tree" -p "$reversed_source_merge")"
  extra_source_parent="$(printf 'extra source parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_source_merge="$(printf 'octopus source merge\n' | git -C "$fixture_repo" commit-tree \
    "$source_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_source_parent")"
  octopus_source_correction="$(printf 'correction atop octopus source\n' | git -C "$fixture_repo" commit-tree \
    "$correction_tree" -p "$octopus_source_merge")"
  non_merge_source_merge="$(printf 'non-merge source\n' | git -C "$fixture_repo" commit-tree \
    "$source_tree" -p "$fork_parent")"
  non_merge_source_correction="$(printf 'correction atop non-merge source\n' | git -C "$fixture_repo" commit-tree \
    "$correction_tree" -p "$non_merge_source_merge")"

  printf 'altered source merge\n' > "$fixture_repo/altered-source.txt"
  git -C "$fixture_repo" add altered-source.txt
  altered_source_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$source_merge"
  altered_source_merge="$(printf 'altered source merge tree\n' | git -C "$fixture_repo" commit-tree \
    "$altered_source_tree" -p "$fork_parent" -p "$upstream_parent")"
  git -C "$fixture_repo" switch -q --detach "$altered_source_merge"
  printf 'altered correction\n' > "$fixture_repo/altered-correction.txt"
  git -C "$fixture_repo" add altered-correction.txt
  altered_correction_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$altered_source_merge"
  altered_source_correction="$(printf 'correction atop altered source\n' | git -C "$fixture_repo" commit-tree \
    "$altered_correction_tree" -p "$altered_source_merge")"

  git -C "$fixture_repo" switch -q --detach "$source_merge"
  printf '{"name":"unreviewed-fixture"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  wrong_graph_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$source_merge"
  wrong_graph_correction_head="$(printf 'unreviewed dependency graph\n' | git -C "$fixture_repo" commit-tree \
    "$wrong_graph_tree" -p "$source_merge")"
  mkdir -p "$fixture_repo/packages/unlisted"
  printf '{"name":"unlisted-fixture"}\n' > "$fixture_repo/packages/unlisted/package.json"
  git -C "$fixture_repo" add packages/unlisted/package.json
  nested_graph_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$source_merge"
  nested_graph_correction_head="$(printf 'unlisted nested dependency graph\n' | git -C "$fixture_repo" commit-tree \
    "$nested_graph_tree" -p "$source_merge")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-4163-mastra-upstream-sync-23c232d7 \
        BASE_REF=main \
        PAPERSFLOW_PF4163_MERGE_COMMIT="$source_merge" \
        PAPERSFLOW_PF4163_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF4163_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF4163_REVIEWED_TREE="$source_tree" \
        PAPERSFLOW_PF4163_CORRECTION_HEAD="$correction_head" \
        PAPERSFLOW_PF4163_CORRECTION_TREE="$correction_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$correction_head" "$output"
  grep -Fxq 'lane=pf4163-upstream-sync' "$output"

  output="$test_root/pending-merge-pin.log"
  if run_fixture_admission "$correction_head" "$output" \
    PAPERSFLOW_PF4163_MERGE_COMMIT=PENDING_PF4163_MERGE_COMMIT; then
    echo 'PF-4163 pending merge pin unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'exact-sync admission pins are pending' "$output"

  output="$test_root/pending-fork-parent.log"
  if run_fixture_admission "$correction_head" "$output" \
    PAPERSFLOW_PF4163_FORK_PARENT=PENDING_PF4163_FORK_PARENT; then
    echo 'PF-4163 pending fork-parent pin unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'exact-sync admission pins are pending' "$output"

  output="$test_root/pending-reviewed-tree.log"
  if run_fixture_admission "$correction_head" "$output" \
    PAPERSFLOW_PF4163_REVIEWED_TREE=PENDING_PF4163_REVIEWED_TREE; then
    echo 'PF-4163 pending reviewed-tree pin unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'exact-sync admission pins are pending' "$output"

  output="$test_root/pending-correction-head.log"
  if run_fixture_admission "$correction_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD=PENDING_PF4163_CORRECTION_HEAD; then
    echo 'PF-4163 pending correction-head pin unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'exact-sync admission pins are pending' "$output"

  output="$test_root/pending-correction-tree.log"
  if run_fixture_admission "$correction_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_TREE=PENDING_PF4163_CORRECTION_TREE; then
    echo 'PF-4163 pending correction-tree pin unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'exact-sync admission pins are pending' "$output"

  output="$test_root/wrong-sha.log"
  if run_fixture_admission "$correction_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$source_merge"; then
    echo 'PF-4163 head with a wrong reviewed correction SHA unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed correction commit' "$output"

  output="$test_root/unreviewed-descendant.log"
  if run_fixture_admission "$unreviewed_descendant_head" "$output"; then
    echo 'PF-4163 unreviewed correction descendant unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed correction commit' "$output"

  output="$test_root/forged-correction-tree.log"
  if run_fixture_admission "$forged_correction_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$forged_correction_head"; then
    echo 'PF-4163 forged correction tree unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'correction head tree does not match the reviewed correction tree' "$output"

  output="$test_root/wrong-correction-parent.log"
  if run_fixture_admission "$wrong_parent_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$wrong_parent_head"; then
    echo 'PF-4163 correction with a wrong parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'single-parent correction atop the source merge' "$output"

  output="$test_root/extra-correction-parent.log"
  if run_fixture_admission "$extra_parent_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$extra_parent_head"; then
    echo 'PF-4163 correction with an extra parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'single-parent correction atop the source merge' "$output"

  output="$test_root/reversed-source-parents.log"
  if run_fixture_admission "$reversed_source_correction" "$output" \
    PAPERSFLOW_PF4163_MERGE_COMMIT="$reversed_source_merge" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$reversed_source_correction"; then
    echo 'PF-4163 reversed source parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'source merge is not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus-source.log"
  if run_fixture_admission "$octopus_source_correction" "$output" \
    PAPERSFLOW_PF4163_MERGE_COMMIT="$octopus_source_merge" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$octopus_source_correction"; then
    echo 'PF-4163 octopus source merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'source merge is not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge-source.log"
  if run_fixture_admission "$non_merge_source_correction" "$output" \
    PAPERSFLOW_PF4163_MERGE_COMMIT="$non_merge_source_merge" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$non_merge_source_correction"; then
    echo 'PF-4163 non-merge source unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'source merge is not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/altered-source-merge.log"
  if run_fixture_admission "$altered_source_correction" "$output" \
    PAPERSFLOW_PF4163_MERGE_COMMIT="$altered_source_merge" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$altered_source_correction" \
    PAPERSFLOW_PF4163_CORRECTION_TREE="$altered_correction_tree"; then
    echo 'PF-4163 altered source merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'source merge tree does not match the reviewed source merge tree' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$correction_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-4163 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-correction.log"
  if run_fixture_admission "$correction_head" "$output" BASE_SHA="$correction_head"; then
    echo 'PF-4163 base containing the reviewed correction unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/extra-best-merge-base.log"
  if run_fixture_admission "$correction_head" "$output" BASE_SHA="$extra_intersection_base"; then
    echo 'PF-4163 extra best protected-base intersection unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/unapproved-install-path.log"
  if run_fixture_admission "$wrong_graph_correction_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$wrong_graph_correction_head" \
    PAPERSFLOW_PF4163_CORRECTION_TREE="$wrong_graph_tree"; then
    echo 'PF-4163 unapproved dependency-graph path unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'outside the frozen install allowlist' "$output"

  output="$test_root/unapproved-nested-install-path.log"
  if run_fixture_admission "$nested_graph_correction_head" "$output" \
    PAPERSFLOW_PF4163_CORRECTION_HEAD="$nested_graph_correction_head" \
    PAPERSFLOW_PF4163_CORRECTION_TREE="$nested_graph_tree"; then
    echo 'PF-4163 unapproved nested dependency-graph path unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'outside the frozen install allowlist' "$output"

  echo 'PF-4163 pending-pin, exact-correction, source topology/tree, ancestry, and frozen-install admission fixtures passed.'
)

run_pf3020_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf3020_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-3020 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf3020_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-3020 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-3020-mastra-upstream-sync-b8ce7ec9 \
        BASE_REF=main \
        PAPERSFLOW_PF3020_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF3020_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF3020_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF3020_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf3020-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF3020_MERGE_COMMIT="$forged_head"; then
    echo 'PF-3020 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF3020_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-3020 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF3020_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-3020 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF3020_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-3020 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF3020_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-3020 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-3020 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-3020 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-3020; then
    echo 'Wrong PF-3020 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-3020 exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf2576_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf2576_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-2576 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf2576_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-2576 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=papersflow/pf-2576-upstream-sync-20260801 \
        BASE_REF=main \
        PAPERSFLOW_PF2576_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF2576_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF2576_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF2576_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf2576-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF2576_MERGE_COMMIT="$forged_head"; then
    echo 'PF-2576 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF2576_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-2576 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF2576_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-2576 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF2576_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-2576 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF2576_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-2576 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-2576 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-2576 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-2576; then
    echo 'Wrong PF-2576 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-2576 exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

run_pf2247_admission_self_tests() (
  local script_path test_root fixture_repo common_sha fork_parent upstream_parent
  local reviewed_head reviewed_tree protected_base forged_tree forged_head
  local reversed_head extra_parent octopus_head non_merge_head output

  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  fixture_repo="$test_root/repo"
  pf2247_fixture_cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
      echo 'PF-2247 admission fixture failed; captured classifier output follows:' >&2
      find "$test_root" -maxdepth 1 -type f -name '*.log' -print -exec sed -n '1,240p' {} \; >&2 || true
    fi
    rm -rf -- "$test_root"
    exit "$status"
  }
  trap pf2247_fixture_cleanup EXIT
  mkdir -p "$fixture_repo"

  git -C "$fixture_repo" init -q -b main
  git -C "$fixture_repo" config user.email validator@example.invalid
  git -C "$fixture_repo" config user.name 'PF-2247 admission fixture'
  printf '{"name":"fixture","version":"1.0.0"}\n' > "$fixture_repo/package.json"
  git -C "$fixture_repo" add package.json
  git -C "$fixture_repo" commit -q -m common
  common_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q -c upstream
  printf '{"name":"fixture","version":"2.0.0"}\n' > "$fixture_repo/package.json"
  printf 'official upstream\n' > "$fixture_repo/upstream.txt"
  git -C "$fixture_repo" add package.json upstream.txt
  git -C "$fixture_repo" commit -q -m upstream
  upstream_parent="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q main
  printf 'fork work\n' > "$fixture_repo/fork.txt"
  git -C "$fixture_repo" add fork.txt
  git -C "$fixture_repo" commit -q -m fork
  fork_parent="$(git -C "$fixture_repo" rev-parse HEAD)"
  git -C "$fixture_repo" merge -q --no-ff upstream -m 'reviewed upstream merge'
  reviewed_head="$(git -C "$fixture_repo" rev-parse HEAD)"
  reviewed_tree="$(git -C "$fixture_repo" rev-parse "$reviewed_head^{tree}")"

  git -C "$fixture_repo" switch -q -c protected-base "$fork_parent"
  mkdir -p "$fixture_repo/.github"
  printf 'trusted policy advance\n' > "$fixture_repo/.github/policy.txt"
  git -C "$fixture_repo" add .github/policy.txt
  git -C "$fixture_repo" commit -q -m 'advance protected policy'
  protected_base="$(git -C "$fixture_repo" rev-parse HEAD)"

  git -C "$fixture_repo" switch -q --detach "$reviewed_head"
  printf 'not reviewed\n' > "$fixture_repo/forged.txt"
  git -C "$fixture_repo" add forged.txt
  forged_tree="$(git -C "$fixture_repo" write-tree)"
  git -C "$fixture_repo" reset -q --hard "$reviewed_head"
  forged_head="$(printf 'forged tree\n' | git -C "$fixture_repo" commit-tree \
    "$forged_tree" -p "$fork_parent" -p "$upstream_parent")"
  reversed_head="$(printf 'reversed parents\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$upstream_parent" -p "$fork_parent")"
  extra_parent="$(printf 'extra parent\n' | git -C "$fixture_repo" commit-tree \
    "$common_sha^{tree}" -p "$common_sha")"
  octopus_head="$(printf 'octopus merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent" -p "$upstream_parent" -p "$extra_parent")"
  non_merge_head="$(printf 'not a merge\n' | git -C "$fixture_repo" commit-tree \
    "$reviewed_tree" -p "$fork_parent")"

  run_fixture_admission() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        GITHUB_OUTPUT= \
        BASE_SHA="$protected_base" HEAD_SHA="$fixture_head" PR_NUMBER=999 \
        HEAD_REPOSITORY=mbenhamd/mastra \
        HEAD_REF=feature/pf-2247-upstream-sync-a81d3c24 \
        BASE_REF=main \
        PAPERSFLOW_PF2247_MERGE_COMMIT="$reviewed_head" \
        PAPERSFLOW_PF2247_FORK_PARENT="$fork_parent" \
        PAPERSFLOW_PF2247_UPSTREAM_PARENT="$upstream_parent" \
        PAPERSFLOW_PF2247_REVIEWED_TREE="$reviewed_tree" \
        "$@" bash "$script_path" --classify-install
    ) > "$fixture_output" 2>&1
  }

  output="$test_root/approved.log"
  run_fixture_admission "$reviewed_head" "$output"
  grep -Fxq 'lane=pf2247-upstream-sync' "$output"

  output="$test_root/forged-tree.log"
  if run_fixture_admission "$forged_head" "$output" \
    PAPERSFLOW_PF2247_MERGE_COMMIT="$forged_head"; then
    echo 'PF-2247 forged tree with the reviewed parents unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head tree does not match the reviewed merge tree' "$output"

  output="$test_root/reversed-parents.log"
  if run_fixture_admission "$reversed_head" "$output" \
    PAPERSFLOW_PF2247_MERGE_COMMIT="$reversed_head"; then
    echo 'PF-2247 reversed parent order unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/octopus.log"
  if run_fixture_admission "$octopus_head" "$output" \
    PAPERSFLOW_PF2247_MERGE_COMMIT="$octopus_head"; then
    echo 'PF-2247 octopus merge unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/non-merge.log"
  if run_fixture_admission "$non_merge_head" "$output" \
    PAPERSFLOW_PF2247_MERGE_COMMIT="$non_merge_head"; then
    echo 'PF-2247 non-merge head unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'not the exact reviewed two-parent upstream merge topology' "$output"

  output="$test_root/wrong-head.log"
  if run_fixture_admission "$reviewed_head" "$output" \
    PAPERSFLOW_PF2247_MERGE_COMMIT="$fork_parent"; then
    echo 'PF-2247 head that differs from the reviewed commit unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'head is not the exact reviewed merge commit' "$output"

  output="$test_root/untrusted-base.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$common_sha"; then
    echo 'PF-2247 base outside the reviewed fork lineage unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'protected base does not descend from the reviewed fork parent' "$output"

  output="$test_root/base-contained-in-head.log"
  if run_fixture_admission "$reviewed_head" "$output" BASE_SHA="$reviewed_head"; then
    echo 'PF-2247 base/head intersection beyond the reviewed fork parent unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'no longer meet at the reviewed fork parent' "$output"

  output="$test_root/wrong-metadata.log"
  if run_fixture_admission "$reviewed_head" "$output" HEAD_REF=feature/not-pf-2247; then
    echo 'Wrong PF-2247 branch metadata unexpectedly passed admission.' >&2
    return 1
  fi
  grep -Fq 'do not match a reviewed upstream-sync lane' "$output"

  echo 'PF-2247 exact-commit, topology, tree, ancestry, and metadata admission fixtures passed.'
)

case "${1:-}" in
  --classify-install)
    classify_install_lane
    exit
    ;;
  --self-test-pf3553-selected-route-exports)
    run_pf3553_admission_self_tests
    exit
    ;;
  --self-test-pf558-upstream-sync)
    run_pf558_admission_self_tests
    exit
    ;;
  --self-test-pf9666-patched-cfworker)
    run_pf9666_patched_cfworker_admission_self_tests
    exit
    ;;
  --self-test-pf2009-upstream-sync)
    run_pf2009_admission_self_tests
    exit
    ;;
  --self-test-pf2045-upstream-sync)
    run_pf2045_admission_self_tests
    exit
    ;;
  --self-test-pf4051-upstream-sync)
    run_pf4051_admission_self_tests
    exit
    ;;
  --self-test-pf6640-upstream-sync)
    run_pf6640_admission_self_tests
    exit
    ;;
  --self-test-pf11637-upstream-sync)
    run_pf11637_admission_self_tests
    exit
    ;;
  --self-test-pf5928-upstream-sync)
    run_pf5928_admission_self_tests
    exit
    ;;
  --self-test-pf4402-upstream-sync)
    run_pf4402_admission_self_tests
    exit
    ;;
  --self-test-pf3375-upstream-sync)
    run_pf3375_admission_self_tests
    exit
    ;;
  --self-test-pf4163-upstream-sync)
    run_pf4163_admission_self_tests
    exit
    ;;
  --self-test-pf3020-upstream-sync)
    run_pf3020_admission_self_tests
    exit
    ;;
  --self-test-pf2576-upstream-sync)
    run_pf2576_admission_self_tests
    exit
    ;;
  --self-test-pf2247-upstream-sync)
    run_pf2247_admission_self_tests
    exit
    ;;
  --validate-pf2042-reviewed-topology)
    verify_pf2042_inngest_topology
    exit
    ;;
esac

run_validator_self_tests() {
  # Synthetic cases own PR metadata even when invoked by an exact-pin source PR.
  local -x HEAD_REPOSITORY=mbenhamd/mastra HEAD_REF=feature/fork-validator-fixture
  local -x BASE_REF=main PR_NUMBER=999
  local validator_path
  local test_root
  local fixture_repo
  local mock_bin
  local command_log
  local command_environment_log
  local config_log
  local docker_log
  local service_log
  local base_sha
  local head_sha
  local server_root_core_imports_base_sha server_root_core_imports_head_sha
  local pf3553_base_sha pf3553_head_sha pf3553_lane_spoof_head_sha
  local pf3553_base_surface_sha256 pf3553_head_surface_sha256
  local inngest_trio_head_sha inngest_pf2050_head_sha inngest_manager_followup_head_sha
  local fixture_inngest_test_blob fixture_inngest_test_sha
  local fixture_inngest_compose_blob fixture_inngest_compose_sha
  local fixture_inngest_adapter_blob fixture_inngest_adapter_sha
  local temporal_build_line temporal_typecheck_line
  local package_contract_dependency_base_sha package_contract_base_sha package_contract_head_sha rejected_case failed_command
  local actual_config_base_sha
  local output
  local status

  # Keep the dedicated manifest/dependency admission suite in the aggregate
  # validator self-test as well as exposing it through its focused entrypoint.
  if [[ "${1:-}" != '--package-contracts-only' && "${1:-}" != '--pf9666-owned-targets-only' ]]; then
    run_pf3553_admission_self_tests
    run_pf9666_patched_cfworker_admission_self_tests
  fi

  validator_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  validator_self_test_root="$test_root"
  trap 'rm -rf -- "${validator_self_test_root:?}"' EXIT
  fixture_repo="$test_root/repo"
  mock_bin="$test_root/bin"
  command_log="$test_root/pnpm.log"
  command_environment_log="$test_root/pnpm-environment.log"
  config_log="$test_root/generated-config.log"
  docker_log="$test_root/docker.log"
  service_log="$test_root/services.log"
  mkdir -p \
    "$fixture_repo/client-sdks/client-js/src/resources" \
    "$fixture_repo/.github/workflows" \
    "$fixture_repo/harnessv1/sections/04-public-api/02-session" \
    "$fixture_repo/mastracode/sdk/scripts" \
    "$fixture_repo/mastracode/sdk/src/utils/__tests__" \
    "$fixture_repo/packages/cli/src/commands/api" \
    "$fixture_repo/packages/core/src/auth/ee/interfaces" \
    "$fixture_repo/packages/core/src/agent/__tests__" \
    "$fixture_repo/packages/core/src/agent/durable/__tests__" \
    "$fixture_repo/packages/core/src/harness/v1" \
    "$fixture_repo/packages/_types-builder/src" \
    "$fixture_repo/packages/agent-builder/src" \
    "$fixture_repo/packages/agent-builder/integration-tests/src" \
    "$fixture_repo/scripts" \
    "$fixture_repo/packages/server/src/server/handlers" \
    "$fixture_repo/packages/server/src/server/server-adapter/routes" \
    "$fixture_repo/pubsub/google-cloud-pubsub/src" \
    "$fixture_repo/pubsub/redis-streams/src" \
    "$fixture_repo/stores/clickhouse/src/storage/db" \
    "$fixture_repo/stores/clickhouse/src/storage/domains/workflows" \
    "$fixture_repo/stores/cloudflare/src/kv/storage/db" \
    "$fixture_repo/stores/convex/src/cache" \
    "$fixture_repo/stores/convex/src/server" \
    "$fixture_repo/stores/_test-utils/src/domains/harness" \
    "$fixture_repo/stores/_test-utils/src/domains/workflows" \
    "$fixture_repo/stores/_test-utils/src/domains/memory" \
    "$fixture_repo/stores/libsql/src/storage/domains/harness" \
    "$fixture_repo/stores/libsql/src/storage/domains/workflows" \
    "$fixture_repo/stores/libsql/src/storage" \
    "$fixture_repo/stores/mongodb/src/storage/domains/workflows" \
    "$fixture_repo/stores/upstash/src/storage/domains/workflows" \
    "$fixture_repo/stores/pg/src/storage/domains/workflows" \
    "$fixture_repo/stores/pg/src/storage/domains/memory" \
    "$fixture_repo/stores/pg/src/storage/db" \
    "$fixture_repo/stores/pg/src/storage/performance-indexes" \
    "$fixture_repo/packages/memory/integration-tests/src" \
    "$fixture_repo/workflows/inngest/src/__tests__/adapters" \
    "$fixture_repo/workflows/inngest/src/durable-agent" \
    "$fixture_repo/workflows/inngest/src" \
    "$fixture_repo/workflows/temporal/src" \
    "$fixture_repo/packages/schema-compat/src/provider-compats" \
    "$fixture_repo/packages/editor/src/providers" \
    "$fixture_repo/code-mode/quickjs/src" \
    "$fixture_repo/node_modules" \
    "$mock_bin"
  # The production validator is copied to RUNNER_TEMP and resolves TypeScript
  # from the checked-out repository. Mirror that installed dependency in the
  # isolated fixture rather than resolving modules relative to BASH_SOURCE.
  ln -s "$TYPESCRIPT_MODULE_PATH" "$fixture_repo/node_modules/typescript"

  # The single-quoted lines are intentionally emitted into the mock pnpm
  # executable and expand only when that fixture command runs.
  printf '%s\n' '#!/usr/bin/env bash' 'set -euo pipefail' > "$mock_bin/pnpm"
  # shellcheck disable=SC2016
  printf '%s\n' \
    'printf '\''%s\n'\'' "$*" >> "${MOCK_PNPM_LOG:?}"' \
    'printf '\''LLM_TEST_MODE=%s\t%s\n'\'' "${LLM_TEST_MODE:-}" "$*" >> "${MOCK_PNPM_ENVIRONMENT_LOG:?}"' \
    'printf '\''OPENAI_API_KEY=%s\t%s\n'\'' "${OPENAI_API_KEY:-}" "$*" >> "${MOCK_PNPM_ENVIRONMENT_LOG:?}"' \
    'if [[ -n "${DB_URL:-}" ]]; then printf '\''DB_URL=%s\t%s\n'\'' "$DB_URL" "$*" >> "${MOCK_PNPM_ENVIRONMENT_LOG:?}"; fi' \
    'if [[ " $* " == *"--config .pf4233-vitest.memory-pg.config."* ]]; then' \
    '  for config in packages/memory/.pf4233-vitest.memory-pg.config.*.ts; do' \
    '    [[ -f "$config" ]] && cat "$config" >> "${MOCK_PNPM_CONFIG_LOG:?}"' \
    '  done' \
    'fi' \
    'if [[ " $* " == *"--config .pf4243-vitest.perf.config."* ]]; then' \
    '  for config in stores/pg/.pf4243-vitest.perf.config.*.ts; do' \
    '    [[ -f "$config" ]] && cat "$config" >> "${MOCK_PNPM_CONFIG_LOG:?}"' \
    '  done' \
    'fi' \
    'if [[ " $* " == *" check:core-imports "* && "${MOCK_FAIL_CORE_IMPORTS:-0}" == 1 ]]; then exit 23; fi' \
    'if [[ " $* " == *" check:permissions "* && "${MOCK_FAIL_PERMISSIONS:-0}" == 1 ]]; then exit 17; fi' \
    'if [[ -n "${MOCK_FAIL_PACKAGE_CONTRACT_COMMAND:-}" && "$*" == "$MOCK_FAIL_PACKAGE_CONTRACT_COMMAND" ]]; then exit 29; fi' \
    'if [[ -n "${MOCK_FAIL_PACKAGE_CONTRACT_TEST:-}" && " $* " == *" $MOCK_FAIL_PACKAGE_CONTRACT_TEST "* ]]; then exit 31; fi' \
    'if [[ " $* " == *" generate:route-types "* && "${MOCK_STALE_ROUTE_TYPES:-0}" == 1 ]]; then' \
    '  printf '\''%s\n'\'' "// regenerated" >> client-sdks/client-js/src/route-types.generated.ts' \
    'fi' \
    'if [[ " $* " == *" generate:route-types "* && ! -f client-sdks/client-js/src/route-types.generated.ts ]]; then' \
    '  mkdir -p client-sdks/client-js/src' \
    '  printf '\''%s\n'\'' "export const routeTypes = '\''regenerated'\'';" > client-sdks/client-js/src/route-types.generated.ts' \
    'fi' \
    'if [[ " $* " == *" generate:api-cli-route-metadata "* && "${MOCK_STALE_CLI_METADATA:-0}" == 1 ]]; then' \
    '  printf '\''%s\n'\'' "// regenerated" >> packages/cli/src/commands/api/route-metadata.generated.ts' \
    'fi' \
    'if [[ " $* " == *" generate:api-cli-route-metadata "* && ! -f packages/cli/src/commands/api/route-metadata.generated.ts ]]; then' \
    '  mkdir -p packages/cli/src/commands/api' \
    '  printf '\''%s\n'\'' "export const routeMetadata = '\''regenerated'\'';" > packages/cli/src/commands/api/route-metadata.generated.ts' \
    'fi' \
    'if [[ " $* " == *" --filter ./packages/server --fail-if-no-match build:lib "* ]]; then' \
    '  mkdir -p packages/server/dist/server/server-adapter/routes' \
    '  for path in packages/server/dist/server/server-adapter/selected.{d.ts,js,cjs} packages/server/dist/server/server-adapter/routes/harness.{d.ts,js,cjs}; do' \
    '    printf '\''%s\n'\'' "// fixture build output" > "$path"' \
    '  done' \
    'fi' \
    'if [[ " $* " == *" --filter ./server-adapters/fastify --fail-if-no-match build "* ]]; then' \
    '  mkdir -p server-adapters/fastify/dist' \
    '  for path in server-adapters/fastify/dist/selected.{d.ts,js,cjs}; do' \
    '    printf '\''%s\n'\'' "// fixture build output" > "$path"' \
    '  done' \
    'fi' \
    'for argument in "$@"; do' \
    '  case "$argument" in' \
    '    --outputFile.json=*)' \
    '      if [[ -n "${MOCK_ZERO_PACKAGE_CONTRACT_TEST:-}" && " $* " == *" $MOCK_ZERO_PACKAGE_CONTRACT_TEST "* ]]; then' \
    '        printf '\''%s\n'\'' '\''{"numPassedTests":0,"numFailedTests":0}'\'' > "${argument#*=}"' \
    '      elif [[ " $* " == *" --typecheck.only "* ]]; then' \
    '        case "${MOCK_TYPE_TEST_REPORT:-pass}" in' \
    '          zero) printf '\''%s\n'\'' '\''{"numPassedTests":0,"numFailedTests":0}'\'' > "${argument#*=}" ;;' \
    '          partial) printf '\''%s\n'\'' '\''{"numPassedTests":1}'\'' > "${argument#*=}" ;;' \
    '          nonnumeric) printf '\''%s\n'\'' '\''{"numPassedTests":"one","numFailedTests":0}'\'' > "${argument#*=}" ;;' \
    '          *) printf '\''%s\n'\'' '\''{"numPassedTests":1,"numFailedTests":0}'\'' > "${argument#*=}" ;;' \
    '        esac' \
    '      elif [[ " $* " == *" --dir server-adapters/fastify exec vitest run "* ]]; then' \
    '        printf '\''%s\n'\'' '\''{"numPassedTests":3,"numFailedTests":0,"testResults":[{"name":"server-adapters/fastify/src/__tests__/selected-import-closure.test.ts","status":"passed","assertionResults":[{"status":"passed"}]},{"name":"server-adapters/fastify/src/__tests__/selected-package-exports.test.ts","status":"passed","assertionResults":[{"status":"passed"}]},{"name":"server-adapters/fastify/src/__tests__/selected-routes.test.ts","status":"passed","assertionResults":[{"status":"passed"}]}]}'\'' > "${argument#*=}"' \
    '      else' \
    '        printf '\''%s\n'\'' '\''{"numPassedTests":1,"numFailedTests":0}'\'' > "${argument#*=}"' \
    '      fi' \
    '      ;;' \
    '  esac' \
    'done' \
    >> "$mock_bin/pnpm"
  chmod +x "$mock_bin/pnpm"
  printf '%s\n' '#!/usr/bin/env bash' 'set -euo pipefail' \
    'if [[ "${MOCK_FAIL_PF4243_CONFIG_MKTEMP:-0}" == 1 && "${1:-}" == *"/.pf4243-vitest.perf.config."* ]]; then exit 77; fi' \
    'exec /usr/bin/mktemp "$@"' \
    > "$mock_bin/mktemp"
  chmod +x "$mock_bin/mktemp"
  # Expanded only inside the emitted mock.
  # shellcheck disable=SC2016
  printf '%s\n' '#!/usr/bin/env bash' 'set -euo pipefail' \
    'printf '\''%s\n'\'' "$*" >> "${MOCK_DOCKER_LOG:?}"' \
    'if [[ "${MOCK_DOCKER_FAIL:-0}" == 1 ]]; then exit 19; fi' \
    > "$mock_bin/docker"
  chmod +x "$mock_bin/docker"

  (
    cd "$fixture_repo"
    git init -q -b main
    git config user.email validator@example.test
    git config user.name 'Fork validator fixture'
    printf '%s\n' '{}' > package.json
    printf '%s\n' \
      "lockfileVersion: '9.0'" \
      '' \
      'importers:' \
      '' \
      '  workflows/inngest:' \
      '    devDependencies:' \
      "      '@ai-sdk/openai':" \
      '        specifier: ^1.3.24' \
      '        version: 1.3.24(zod@4.4.3)' \
      '      inngest-cli:' \
      '        specifier: ^1.26.0' \
      '        version: 1.27.0(encoding@0.1.13)' \
      '      vitest:' \
      '        specifier: ^4.1.0' \
      '        version: 4.1.0' \
      '' \
      'packages:' \
      '' \
      '  inngest-cli@1.27.0:' \
      '    resolution: {integrity: sha512-fixture}' \
      '    hasBin: true' \
      '  vitest@4.1.0:' \
      '    resolution: {integrity: sha512-retained}' \
      '' \
      'snapshots:' \
      '' \
      '  inngest-cli@1.27.0(encoding@0.1.13):' \
      '    dependencies:' \
      '      debug: 4.4.3' \
      '    transitivePeerDependencies:' \
      '      - encoding' \
      '  vitest@4.1.0: {}' \
      '' \
      > pnpm-lock.yaml
    printf '%s\n' '{}' > client-sdks/client-js/package.json
    printf '%s\n' \
      '{"compilerOptions":{"module":"NodeNext","moduleResolution":"NodeNext","noEmit":true,"strict":true}}' \
      > client-sdks/client-js/tsconfig.json
    printf '%s\n' 'export default {};' > client-sdks/client-js/vitest.config.ts
    printf '%s\n' "import { it } from 'vitest';" "it('client harness resource', () => {});" \
      > client-sdks/client-js/src/resources/harness.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('client package exports', () => {});" \
      > client-sdks/client-js/src/index.test.ts
    printf '%s\n' '# Harness session contract' \
      > harnessv1/sections/04-public-api/02-session/messages.md
    printf '%s\n' '{}' > mastracode/sdk/package.json
    printf '%s\n' 'export default {};' > mastracode/sdk/vitest.config.ts
    printf '%s\n' \
      'export function buildObservationIndexInput(candidate: unknown) {' \
      '  return candidate;' \
      '}' \
      > mastracode/sdk/src/utils/observation-index-input.ts
    printf '%s\n' "import { it } from 'vitest';" "it('authorizes observation indexing', () => {});" \
      > mastracode/sdk/src/utils/__tests__/observation-index-input.test.ts
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    printf '%s\n' '{}' > packages/cli/package.json
    printf '%s\n' \
      '{"compilerOptions":{"module":"NodeNext","moduleResolution":"NodeNext","noEmit":true,"strict":true}}' \
      > packages/cli/tsconfig.json
    printf '%s\n' '{"private":true,"scripts":{}}' > packages/_types-builder/package.json
    printf '%s\n' 'export const generateTypes = true;' > packages/_types-builder/src/index.js
    printf '%s\n' 'export const replaceTypes = true;' > packages/_types-builder/src/replace-types.js
    printf '%s\n' '{"scripts":{"check":"tsc --noEmit","lint":"oxlint .","build":"tsdown"},"devDependencies":{"@mastra/core":"workspace:*"}}' \
      > packages/agent-builder/package.json
    printf '%s\n' 'export default {};' > packages/agent-builder/tsdown.config.ts
    printf '%s\n' 'export default {};' > packages/agent-builder/vitest.config.ts
    printf '%s\n' '{"compilerOptions":{"strict":true},"include":["src"]}' > packages/agent-builder/tsconfig.json
    printf '%s\n' '{}' > packages/agent-builder/integration-tests/package.json
    printf '%s\n' '# Agent Builder integration tests' > packages/agent-builder/integration-tests/README.md
    printf '%s\n' "import { it } from 'vitest';" "it('agent builder', () => {});" \
      > packages/agent-builder/src/agent-builder.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('native declarations', () => {});" \
      > scripts/types-builder.test.ts
    printf '%s\n' '{"compilerOptions":{"strict":true,"noUncheckedIndexedAccess":true},"include":["types-builder.test.ts"]}' \
      > scripts/tsconfig.json
    printf '%s\n' '{}' > packages/core/package.json
    printf '%s\n' 'export default {};' > packages/core/vitest.config.ts
    printf '%s\n' "export const supervisorRuntime = 'base';" \
      > packages/core/src/agent/supervisor-runtime.ts
    printf '%s\n' \
      "import { openai } from '@ai-sdk/openai-v5';" \
      "import { describe, expect, it } from 'vitest';" \
      "import { supervisorRuntime } from '../supervisor-runtime';" \
      "describe('Supervisor Pattern Integration Tests', () => {" \
      "  it('supervisor integration', () => expect(supervisorRuntime).toBe('base'));" \
      '});' \
      "describe('Supervisor Pattern - Working memory forwarding', () => {" \
      '  it.skipIf(!process.env.OPENAI_API_KEY)(' \
      "    'keeps the reviewed provider smoke guarded'," \
      "    () => void openai('gpt-4o-mini')," \
      '  );' \
      '});' \
      > packages/core/src/agent/__tests__/supervisor-integration.test.ts
    printf '%s\n' \
      "import { createGatewayMock } from '@internal/test-utils';" \
      "import { afterAll, beforeAll, it } from 'vitest';" \
      'const mock = createGatewayMock({});' \
      'beforeAll(() => mock.start());' \
      'afterAll(() => mock.saveAndStop());' \
      'export function toolApprovalAndSuspensionTests() {' \
      "  it('tool approval', () => {});" \
      '}' \
      > packages/core/src/agent/__tests__/tool-approval.e2e.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('permission gate', () => {});" \
      > packages/core/src/harness/v1/session.permission-gate.e2e.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('plan task', () => {});" \
      > packages/core/src/harness/v1/session.plan-task.e2e.test.ts
    printf '%s\n' "export const permission = 'base';" \
      > packages/core/src/auth/ee/interfaces/permissions.generated.ts
    printf '%s\n' '{}' > packages/server/package.json
    printf '%s\n' 'export default {};' > packages/server/vitest.config.ts
    printf '%s\n' '{}' > pubsub/google-cloud-pubsub/package.json
    printf '%s\n' 'export const googleCloudPubSub = true;' > pubsub/google-cloud-pubsub/src/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('google pubsub', () => {});" \
      > pubsub/google-cloud-pubsub/src/group.test.ts
    printf '%s\n' '{}' > pubsub/redis-streams/package.json
    printf '%s\n' 'export const redisStreams = true;' > pubsub/redis-streams/src/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('redis streams', () => {});" \
      > pubsub/redis-streams/src/pubsub.test.ts
    printf '%s\n' 'services:' '  redis:' '    image: redis:8-alpine' \
      > pubsub/redis-streams/docker-compose.yaml
    printf '%s\n' '{}' > stores/clickhouse/package.json
    printf '%s\n' 'export const clickhouseTableEngines = true;' \
      > stores/clickhouse/src/storage/db/utils.ts
    printf '%s\n' "import { it } from 'vitest';" "it('clickhouse db ddl', () => {});" \
      > stores/clickhouse/src/storage/db/index.test.ts
    printf '%s\n' 'export const clickhouseWorkflowInit = true;' \
      > stores/clickhouse/src/storage/domains/workflows/index.ts
    printf '%s\n' '{}' > stores/cloudflare/package.json
    printf '%s\n' 'export type CloudflareRecordTypes = { base: true };' \
      > stores/cloudflare/src/kv/storage/types.ts
    printf '%s\n' "import { it } from 'vitest';" "it('cloudflare kv db', () => {});" \
      > stores/cloudflare/src/kv/storage/db/index.test.ts
    for guard_adapter in dsql dynamodb elasticsearch mssql mysql oracledb spanner valkey convex; do
      mkdir -p "stores/$guard_adapter/src/storage/domains/workflows"
      printf '%s\n' '{}' > "stores/$guard_adapter/package.json"
      printf '%s\n' 'export default {};' > "stores/$guard_adapter/vitest.config.ts"
      printf '%s\n' 'export const workflowFixture = true;' \
        > "stores/$guard_adapter/src/storage/domains/workflows/index.ts"
      case "$guard_adapter" in
        dsql) guard_export=WorkflowsDSQL ;;
        dynamodb) guard_export=WorkflowStorageDynamoDB ;;
        elasticsearch) guard_export=WorkflowsElasticSearch ;;
        mssql) guard_export=WorkflowsMSSQL ;;
        mysql) guard_export=WorkflowsMySQL ;;
        oracledb) guard_export=WorkflowsOracle ;;
        spanner) guard_export=WorkflowsSpanner ;;
        valkey) guard_export=WorkflowsValkey ;;
        convex) guard_export=WorkflowsConvex ;;
      esac
      printf '%s\n' "import { it } from 'vitest';" "import { $guard_export } from './index';" \
        "it('unsupported guard refusal', () => Object.create($guard_export.prototype));" \
        > "stores/$guard_adapter/src/storage/domains/workflows/cancel-guard.test.ts"
    done
    printf '%s\n' '{}' > stores/convex/package.json
    printf '%s\n' 'export const convexCache = true;' > stores/convex/src/cache/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('convex cache', () => {});" \
      > stores/convex/src/cache/index.test.ts
    printf '%s\n' 'export const convexServerCache = true;' > stores/convex/src/server/cache.ts
    printf '%s\n' "import { it } from 'vitest';" "it('convex server cache', () => {});" \
      > stores/convex/src/server/cache.test.ts
    printf '%s\n' 'export const convexServerStorage = true;' > stores/convex/src/server/storage.ts
    printf '%s\n' "import { it } from 'vitest';" "it('convex server storage', () => {});" \
      > stores/convex/src/server/storage.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('convex schema', () => {});" \
      > stores/convex/src/schema.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('convex observational memory', () => {});" \
      > stores/convex/src/server/observational-memory.test.ts
    printf '%s\n' '{}' > stores/mongodb/package.json
    printf '%s\n' 'export default {};' > stores/mongodb/vitest.config.ts
    printf '%s\n' 'export const mongoWorkflows = true;' \
      > stores/mongodb/src/storage/domains/workflows/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('mongodb storage', () => {});" \
      > stores/mongodb/src/storage/index.test.ts
    printf '%s\n' '{}' > stores/upstash/package.json
    printf '%s\n' 'export default {};' > stores/upstash/vitest.config.ts
    printf '%s\n' 'export const upstashWorkflows = true;' \
      > stores/upstash/src/storage/domains/workflows/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('upstash storage', () => {});" \
      > stores/upstash/src/storage/index.test.ts
    printf '%s\n' '{}' > stores/_test-utils/package.json
    printf '%s\n' 'export const harnessConformance = true;' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(storage: unknown) {' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      "  describe('Other domain', () => {});" \
      '}' \
      > stores/_test-utils/src/factory.ts
    printf '%s\n' \
      "import { MockStore } from '@mastra/core/storage';" \
      "import { createTestSuite } from './factory';" \
      'createTestSuite(new MockStore());' \
      > stores/_test-utils/src/index.test.ts
    printf '%s\n' 'export const atomicResumeConformance = true;' \
      > stores/_test-utils/src/domains/workflows/atomic-resume.ts
    printf '%s\n' "export { atomicResumeConformance } from './domains/workflows/atomic-resume';" \
      > stores/_test-utils/src/index.ts
    printf '%s\n' 'export const observationalMemoryConformance = true;' \
      > stores/_test-utils/src/domains/memory/observational-memory.ts
    printf '%s\n' '{}' > stores/libsql/package.json
    printf '%s\n' 'export const libsqlStore = true;' \
      > stores/libsql/src/storage/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('libsql composite wiring', () => {});" \
      > stores/libsql/src/storage/index.test.ts
    printf '%s\n' 'export const harnessStorage = true;' \
      > stores/libsql/src/storage/domains/harness/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('libsql harness storage', () => {});" \
      > stores/libsql/src/storage/domains/harness/index.test.ts
    printf '%s\n' 'export const libsqlWorkflowStorage = true;' \
      > stores/libsql/src/storage/domains/workflows/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('libsql atomic resume', () => {});" \
      > stores/libsql/src/storage/domains/workflows/atomic-resume.test.ts
    printf '%s\n' '{}' > stores/pg/package.json
    printf '%s\n' '{}' > packages/memory/package.json
    printf '%s\n' '{"name":"@mastra/memory-integration-tests","private":true}' \
      > packages/memory/integration-tests/package.json
    printf '%s\n' "export default { test: { globalSetup: './setup.ts' } };" \
      > packages/memory/integration-tests/vitest.config.ts
    printf '%s\n' 'export default async function setup() {}' \
      > packages/memory/integration-tests/setup.ts
    printf '%s\n' "import { it } from 'vitest';" \
      "const connectionString = process.env.DB_URL || 'postgres://postgres:password@localhost:5434/mastra';" \
      "it('memory source-write fence on PostgreSQL', () => connectionString);" \
      > packages/memory/integration-tests/src/source-write-fence-pg.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('memory sibling integration suite', () => {});" \
      > packages/memory/integration-tests/src/sibling.test.ts
    printf '%s\n' 'export default {};' > stores/pg/vitest.config.ts
    printf '%s\n' \
      "import { defineConfig } from 'vitest/config';" \
      "import './vitest.perf.config-helper';" \
      'export default defineConfig({ test: {} });' \
      > stores/pg/vitest.perf.config.ts
    printf '%s\n' 'export const pgPerformanceConfigHelper = "base";' \
      > stores/pg/vitest.perf.config-helper.ts
    printf '%s\n' 'export const pgConstraintHelper = "base";' \
      > stores/pg/src/storage/db/constraint-utils.ts
    printf '%s\n' 'export const pgWorkflowStorage = true;' \
      > stores/pg/src/storage/domains/workflows/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('pg atomic resume', () => {});" \
      > stores/pg/src/storage/domains/workflows/atomic-resume.test.ts
    printf '%s\n' \
      "import { pgConstraintHelper } from '../db/constraint-utils';" \
      "import { it } from 'vitest';" "it('pg performance index', () => pgConstraintHelper);" \
      > stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    printf '%s\n' "import { it } from 'vitest';" \
      "const connectionString = process.env.DB_URL ?? 'postgresql://postgres:postgres@127.0.0.1:5435/mastra';" \
      "it('pg row-number performance', () => connectionString);" \
      > stores/pg/src/storage/domains/memory/row-number-performance.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('pg external schema', () => {});" \
      > stores/pg/src/storage/db/external-schema.integration.test.ts
    printf '%s\n' \
      '{"scripts":{"test":"vitest run","test:workflow":"vitest run --no-isolate --retry=1 src/index.test.ts","test:docker":"docker-compose up -d && vitest run --no-isolate --retry=1 --exclude='\''src/__tests__/adapters/**'\'' && docker-compose down"},"devDependencies":{"@ai-sdk/openai":"^1.3.24","inngest-cli":"^1.26.0"}}' \
      > workflows/inngest/package.json
    printf '%s\n' 'services:' '  inngest:' '    image: inngest/inngest:v1.13.1' \
      > workflows/inngest/docker-compose.yaml
    printf '%s\n' 'export const adapterInngestPort = 43123;' \
      > workflows/inngest/src/__tests__/adapters/_utils.ts
    printf '%s\n' "import { it } from 'vitest';" "it('self-hosting inngest', () => {});" \
      > workflows/inngest/src/index.test.ts
    printf '%s\n' 'export const resumeOperation = true;' > workflows/inngest/src/resume-operation.ts
    printf '%s\n' 'export const run = true;' > workflows/inngest/src/run.ts
    printf '%s\n' 'export const workflow = true;' > workflows/inngest/src/workflow.ts
    printf '%s\n' 'export type InngestAgentResumeOptions = { requireToolPermissionPolicy?: true };' \
      > workflows/inngest/src/durable-agent/create-inngest-agent.ts
    printf '%s\n' "import { it } from 'vitest';" "it('create inngest agent', () => {});" \
      > workflows/inngest/src/__tests__/create-inngest-agent.test.ts
    printf '%s\n' 'export const durableAgentTestUtils = true;' \
      > workflows/inngest/src/__tests__/durable-agent.test.utils.ts
    printf '%s\n' "import { it } from 'vitest';" "it('durable test utility', () => {});" \
      > workflows/inngest/src/__tests__/durable-agent.test.utils.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('create run contract', () => {});" \
      > workflows/inngest/src/create-run-contract.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('lifecycle execution', () => {});" \
      > workflows/inngest/src/lifecycle-execution.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('resume async', () => {});" \
      > workflows/inngest/src/resume-async.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('stream terminal', () => {});" \
      > workflows/inngest/src/run-stream-terminal.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('serve terminal', () => {});" \
      > workflows/inngest/src/serve.test.ts
    printf '%s\n' 'export const inngest = true;' > workflows/inngest/src/index.ts
    printf '%s\n' '{}' > workflows/temporal/package.json
    printf '%s\n' 'export const temporalWorkflow = true;' > workflows/temporal/src/workflow.ts
    printf '%s\n' "import { it } from 'vitest';" "it('temporal workflow contract', () => {});" \
      > workflows/temporal/src/workflow.test.ts
    printf '%s\n' '{}' > packages/schema-compat/package.json
    printf '%s\n' 'export const openaiCompat = true;' \
      > packages/schema-compat/src/provider-compats/openai.ts
    printf '%s\n' 'export const providerCompatSuite = true;' \
      > packages/schema-compat/src/provider-compats/test-suite.ts
    printf '%s\n' 'export const anthropicCompat = true;' \
      > packages/schema-compat/src/provider-compats/anthropic.ts
    printf '%s\n' 'export const schemaCompatUtils = true;' \
      > packages/schema-compat/src/utils.ts
    for schema_compat_suite in \
      anthropic deepseek google groq meta openai-reasoning openai; do
      printf '%s\n' "import { it } from 'vitest';" "it('${schema_compat_suite} compat', () => {});" \
        > "packages/schema-compat/src/provider-compats/${schema_compat_suite}.test.ts"
    done
    printf '%s\n' "import { it } from 'vitest';" "it('openai live compat', () => {});" \
      > packages/schema-compat/src/provider-compats/openai.e2e.test.ts
    printf '%s\n' '{}' > packages/editor/package.json
    printf '%s\n' 'export const composioEntry = true;' > packages/editor/src/composio.ts
    printf '%s\n' 'export const retiredEditorHelper = true;' > packages/editor/src/retired-helper.ts
    printf '%s\n' 'export const composioProvider = true;' \
      > packages/editor/src/providers/composio.ts
    printf '%s\n' "import { it } from 'vitest';" "it('composio provider', () => {});" \
      > packages/editor/src/providers/composio.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('editor libsql', () => {});" \
      > packages/editor/src/editor-libsql.integration.test.ts
    printf '%s\n' '{}' > code-mode/quickjs/package.json
    printf '%s\n' 'export const quickJsTransport = true;' > code-mode/quickjs/src/transport.ts
    printf '%s\n' "import { it } from 'vitest';" "it('quickjs transport', () => {});" \
      > code-mode/quickjs/src/transport.test.ts
    printf '%s\n' \
      'name: Fork validation fixture' \
      'jobs:' \
      '  validate:' \
      '    steps:' \
      '      - name: Start pinned Inngest dev server when index suite is owned' \
      '        run: |' \
      '          docker run --detach --name mastra-inngest-test inngest/inngest@sha256:fixture' \
      "          echo 'MASTRA_INNGEST_TEST_DOCKER=1' >> \"\$GITHUB_ENV\"" \
      '      - name: Validate fork PR' \
      '        run: bash validator.bash' \
      '      - name: Stop pinned Inngest dev server' \
      '        if: always()' \
      '        run: docker rm --force mastra-inngest-test' \
      > .github/workflows/papersflow-fork-pr.yml
    printf '%s\n' "export const route = 'base';" > packages/server/src/server/server-adapter/routes/index.ts
    printf '%s\n' 'export type RouteTypes = { source: "base" };' \
      'export type HarnessRoute = { source: "base" };' \
      'export type IndexOnlyRoute = { source: "base" };' \
      > client-sdks/client-js/src/route-types.generated.ts
    printf '%s\n' "import type { RouteTypes } from './route-types.generated.js';" \
      'export type ClientRouteTypes = RouteTypes;' \
      > client-sdks/client-js/src/types.ts
    printf '%s\n' "import type { HarnessRoute } from '../route-types.generated.js';" \
      'export type ClientHarnessRoute = HarnessRoute;' \
      'export type InboxResponseGeneration = { responseId: string };' \
      > client-sdks/client-js/src/resources/harness.ts
    printf '%s\n' 'export const clientTool = true;' \
      > client-sdks/client-js/src/tools.ts
    printf '%s\n' \
      "export * from './tools';" \
      "export type { IndexOnlyRoute, RouteTypes } from './route-types.generated.js';" \
      "export type { ClientHarnessRoute } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    printf '%s\n' "export const routeMetadata = 'base';" > packages/cli/src/commands/api/route-metadata.generated.ts
    printf '%s\n' "import { routeMetadata } from './route-metadata.generated.js';" \
      'export const cliRouteMetadata: string = routeMetadata;' \
      > packages/cli/src/commands/api/index.ts
    printf '%s\n' 'export const favoriteFixture = true;' \
      > packages/server/src/server/handlers/favorites-helper.ts
    printf '%s\n' "import { Hono } from 'hono';" \
      'export const dormantExternalFixture = Hono;' \
      > packages/server/src/server/handlers/dormant-external-helper.ts
    printf '%s\n' "import { it } from 'vitest';" "import { favoriteFixture } from './favorites-helper';" \
      "it('favorites', () => favoriteFixture);" \
      > packages/server/src/server/handlers/favorites.integration.test.ts
    printf '%s\n' 'export const eventedExecution = process.env.MASTRA_EVENTED_EXECUTION;' \
      > packages/core/src/harness/v1/agent-helper.ts
    printf '%s\n' "import { it } from 'vitest';" \
      "import { eventedExecution } from './agent-helper';" \
      "it('harness', () => eventedExecution);" \
      > packages/core/src/harness/v1/session.real-agent.e2e.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('durable background tasks', () => {});" \
      > packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('external', () => {});" \
      > packages/server/src/server/handlers/external.integration.test.ts
    git add .
    git commit -q -m base
  )
  base_sha="$(git -C "$fixture_repo" rev-parse HEAD)"

  run_fixture() {
    local fixture_head="$1"
    local fixture_output="$2"
    shift 2
    (
      cd "$fixture_repo"
      env \
        PATH="$mock_bin:$PATH" \
        MOCK_PNPM_LOG="$command_log" \
        MOCK_PNPM_ENVIRONMENT_LOG="$command_environment_log" \
        MOCK_PNPM_CONFIG_LOG="$config_log" \
        MOCK_DOCKER_LOG="$docker_log" \
        MOCK_SERVICE_LOG="$service_log" \
        BASE_SHA="$base_sha" \
        HEAD_SHA="$fixture_head" \
        "$@" \
        bash "$validator_path"
    ) > "$fixture_output" 2>&1
  }

  assert_contains() {
    local expected="$1"
    local file="$2"
    if ! grep -Fq -- "$expected" "$file"; then
      echo "Expected fixture output to contain: $expected" >&2
      cat "$file" >&2
      exit 1
    fi
  }

  assert_not_contains() {
    local unexpected="$1"
    local file="$2"
    if grep -Fq -- "$unexpected" "$file"; then
      echo "Expected fixture output not to contain: $unexpected" >&2
      cat "$file" >&2
      exit 1
    fi
  }

  assert_line_matches() {
    local expected_regex="$1"
    local file="$2"
    if ! grep -Eq -- "$expected_regex" "$file"; then
      echo "Expected a fixture-output line to match: $expected_regex" >&2
      cat "$file" >&2
      exit 1
    fi
  }

  assert_line_count() {
    local expected_count="$1"
    local expected_line="$2"
    local file="$3"
    local actual_count
    actual_count="$(grep -Fxc -- "$expected_line" "$file" || true)"
    if [[ "$actual_count" != "$expected_count" ]]; then
      echo "Expected fixture line count $expected_count for: $expected_line" >&2
      echo "Actual fixture line count: $actual_count" >&2
      cat "$file" >&2
      exit 1
    fi
  }

  assert_line_match_count() {
    local expected_count="$1"
    local expected_regex="$2"
    local file="$3"
    local actual_count
    actual_count="$(grep -Ec -- "$expected_regex" "$file" || true)"
    if [[ "$actual_count" != "$expected_count" ]]; then
      echo "Expected fixture matching-line count $expected_count for: $expected_regex" >&2
      echo "Actual fixture matching-line count: $actual_count" >&2
      cat "$file" >&2
      exit 1
    fi
  }

  assert_route_consumer_commands() {
    assert_contains 'CLI route consumers accept generated route metadata.' "$output"
    assert_contains '--dir client-sdks/client-js exec vitest run src/resources/harness.test.ts --reporter=dot' "$command_log"
    assert_contains '--dir packages/cli exec vitest run src/commands/api/descriptors.test.ts --reporter=dot' "$command_log"
  }

  assert_package_contract_rejected() {
    : > "$command_log"
    if run_fixture "$1" "$3" BASE_SHA="$2" "${@:4}"; then
      echo 'An unsupported package contract change unexpectedly passed.' >&2
      cat "$3" >&2
      exit 1
    fi
    if [[ -s "$command_log" ]]; then
      echo 'An unsupported package contract change executed package commands.' >&2
      cat "$command_log" >&2
      exit 1
    fi
  }

  # Gives $base_sha a schema-compat importer and cfworker 4.1.1 (as MCP pins it)
  # and prints the new commit.
  commit_pf9666_cfworker_base() (
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    node - <<'NODE'
const fs = require('node:fs');
const lines = fs.readFileSync('pnpm-lock.yaml', 'utf8').split('\n');
const insertAfter = (marker, added) => {
  const at = lines.indexOf(marker);
  if (at < 0) throw new Error(`fixture lockfile is missing ${marker}`);
  lines.splice(at + 1, 0, ...added);
};
insertAfter('importers:', ['', '  packages/schema-compat:', '    devDependencies:',
  '      vitest:', '        specifier: ^4.1.0', '        version: 4.1.0']);
insertAfter('packages:', ['', "  '@cfworker/json-schema@4.1.1':",
  '    resolution: {integrity: sha512-gAmrUZSGtKc3AiBL71iNWxDsyUC5uMaKKGdvzYsBoTW/xi42JQHl7eKV2OYzCUqvc+D2RCcf7EXY2iCyFIk6og==}']);
insertAfter('  vitest@4.1.0: {}', ["  '@cfworker/json-schema@4.1.1': {}"]);
fs.writeFileSync('pnpm-lock.yaml', lines.join('\n'));
NODE
    git add pnpm-lock.yaml
    git commit -q -m 'resolve cfworker through an existing importer'
    git rev-parse HEAD
  )

  pf9666_owned_sources=(agent-sdks/claude/src/utils.ts agent-sdks/openai/src/utils.ts
    mastracode/factory/src/routes/projects.ts)

  # The reviewed-source table for head $1: every path changed under the Agent
  # SDK and Factory workspaces since $graph_base, except the two SDK manifests.
  pf9666_owned_source_table() {
    local path
    local -a paths=()
    while IFS= read -r path; do
      [[ "$path" == agent-sdks/claude/package.json || "$path" == agent-sdks/openai/package.json ]] ||
        paths+=("$path")
    done < <(git -C "$fixture_repo" diff --no-renames --name-only "$graph_base" "$1" -- \
      agent-sdks/claude agent-sdks/openai mastracode/factory)
    (cd "$fixture_repo" && pf9666_fixture_blob_table "$1" "${paths[@]}")
  }

  # PR 631's shape on top of $1: the patch, workspace line, patched lockfile
  # (with a peer-variant re-key in an importer whose manifest does not change),
  # the three manifests and source edits in each workspace. Sets graph_base,
  # graph_head and graph_env in the caller's scope.
  build_pf9666_graph_fixture() {
    local patch_path='patches/@cfworker__json-schema@4.1.6.patch'
    graph_base="$(
      commit_pf9666_owned_workspaces "$1" > /dev/null
      cd "$fixture_repo"
      printf '%s\n' 'packages:' "  - '*'" > pnpm-workspace.yaml
      node - <<'NODE'
const fs = require('node:fs');
const lines = fs.readFileSync('pnpm-lock.yaml', 'utf8').split('\n');
lines.splice(lines.indexOf('importers:') + 1, 0, '', '  packages/mcp-registry-registry:', '    dependencies:',
  "      '@modelcontextprotocol/sdk':", '        specifier: ^1.0.0', '        version: 1.0.0(@cfworker/json-schema@4.1.1)');
fs.writeFileSync('pnpm-lock.yaml', lines.join('\n'));
NODE
      git add .
      git commit -q -m 'add the workspace file and an MCP SDK consumer'
      git rev-parse HEAD
    )"
    graph_head="$(
      cd "$fixture_repo"
      mkdir -p patches
      printf '%s\n' 'reviewed cfworker patch' > "$patch_path"
      printf '%s\n' '' 'patchedDependencies:' "  '@cfworker/json-schema@4.1.6': $patch_path" >> pnpm-workspace.yaml
      node - "$(sha256sum "$patch_path" | awk '{print $1}')" <<'NODE'
const fs = require('node:fs');
const hash = process.argv[2];
const patched = `4.1.6(patch_hash=${hash})`;
const lines = fs.readFileSync('pnpm-lock.yaml', 'utf8')
  .replace('(@cfworker/json-schema@4.1.1)', `(@cfworker/json-schema@${patched})`)
  .split('\n');
lines.splice(lines.indexOf('importers:'), 0, 'patchedDependencies:', `  '@cfworker/json-schema@4.1.6': ${hash}`, '');
const importer = lines.indexOf('  packages/schema-compat:');
lines.splice(importer + 2, 0, "      '@cfworker/json-schema':", '        specifier: ^4.1.6', `        version: ${patched}`);
lines.splice(lines.indexOf('importers:') + 1, 0, '', '  agent-sdks/claude:', '    dependencies:',
  "      '@mastra/schema-compat':", '        specifier: workspace:*', '        version: link:../../packages/schema-compat',
  '', '  agent-sdks/openai:', '    dependencies:',
  "      '@mastra/schema-compat':", '        specifier: workspace:*', '        version: link:../../packages/schema-compat');
lines.splice(lines.indexOf("  '@cfworker/json-schema@4.1.1':") + 3, 0, "  '@cfworker/json-schema@4.1.6':",
  '    resolution: {integrity: sha512-YzVGTHXf4bzlyAL5KAvHYCdNbbt6zM5cYkAgxqxQPDQM6aZ4ShIIN5yJ+6q7YeonnevxT8k/LmD2tJi/jOiKkg==}', '');
lines.splice(lines.indexOf("  '@cfworker/json-schema@4.1.1': {}") + 1, 0, `  '@cfworker/json-schema@${patched}': {}`, '');
fs.writeFileSync('pnpm-lock.yaml', lines.join('\n'));

const manifestPath = 'packages/schema-compat/package.json';
const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
manifest.devDependencies = { ...manifest.devDependencies, '@cfworker/json-schema': '^4.1.6' };
fs.writeFileSync(manifestPath, `${JSON.stringify(manifest)}\n`);
for (const sdk of ['claude', 'openai']) {
  fs.writeFileSync(`agent-sdks/${sdk}/package.json`,
    `${JSON.stringify({ name: `@mastra/${sdk}`, dependencies: { '@mastra/schema-compat': 'workspace:*' } })}\n`);
}
NODE
      git add .
      git commit -q -m 'add the patched cfworker graph'
      commit_pf9666_owned_workspace_sources
    )"
    pf9666_graph_pin() {
      (cd "$fixture_repo" && git_blob_sha256 "$graph_head" "$1")
    }
    graph_env=(
      BASE_SHA="$graph_base"
      PR_NUMBER=631
      HEAD_REPOSITORY=mbenhamd/mastra
      HEAD_REF=fix/pf-9666-schema-compat-no-codegen
      BASE_REF=main
      PAPERSFLOW_PF9666_PACKAGE_JSON_SHA256="$(pf9666_graph_pin packages/schema-compat/package.json)"
      PAPERSFLOW_PF9666_CLAUDE_PACKAGE_JSON_SHA256="$(pf9666_graph_pin agent-sdks/claude/package.json)"
      PAPERSFLOW_PF9666_OPENAI_PACKAGE_JSON_SHA256="$(pf9666_graph_pin agent-sdks/openai/package.json)"
      PAPERSFLOW_PF9666_WORKSPACE_SHA256="$(pf9666_graph_pin pnpm-workspace.yaml)"
      PAPERSFLOW_PF9666_LOCKFILE_SHA256="$(pf9666_graph_pin pnpm-lock.yaml)"
      PAPERSFLOW_PF9666_CFWORKER_PATCH_SHA256="$(pf9666_graph_pin "$patch_path")"
      PAPERSFLOW_PF9666_BASE_BLOBS="$(cd "$fixture_repo" && pf9666_fixture_blob_table "$graph_base" pnpm-lock.yaml \
        pnpm-workspace.yaml agent-sdks/claude/package.json agent-sdks/openai/package.json "${pf9666_owned_sources[@]}")"
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$graph_head")"
    )

  }

  # Adds the two Agent SDK workspaces and the Factory projects route pair on
  # top of $1 and prints the new commit.
  commit_pf9666_owned_workspaces() (
    cd "$fixture_repo"
    git reset -q --hard "$1"
    mkdir -p agent-sdks/claude/src agent-sdks/openai/src mastracode/factory/src/routes
    local sdk
    for sdk in claude openai; do
      printf '{"name":"@mastra/%s"}\n' "$sdk" > "agent-sdks/$sdk/package.json"
      printf '%s\n' 'export default {};' > "agent-sdks/$sdk/vitest.config.ts"
      printf '%s\n' 'export const utils = 1;' > "agent-sdks/$sdk/src/utils.ts"
    done
    printf '%s\n' '{"name":"@mastra/factory"}' > mastracode/factory/package.json
    printf '%s\n' 'export default {};' > mastracode/factory/vitest.config.ts
    printf '%s\n' 'export const projects = 1;' > mastracode/factory/src/routes/projects.ts
    printf '%s\n' "import { it } from 'vitest';" "it('project settings', () => {});" \
      > mastracode/factory/src/routes/projects.test.ts
    git add .
    git commit -q -m 'add agent SDK and factory workspaces'
    git rev-parse HEAD
  )

  # Changes one source file under each workspace on top of $1.
  commit_pf9666_owned_workspace_sources() (
    cd "$fixture_repo"
    printf '%s\n' 'export const utils = 2;' > agent-sdks/claude/src/utils.ts
    printf '%s\n' 'export const utils = 2;' > agent-sdks/openai/src/utils.ts
    printf '%s\n' 'export const projects = 2;' > mastracode/factory/src/routes/projects.ts
    git add .
    git commit -q -m 'change owned workspace sources'
    git rev-parse HEAD
  )

  assert_pf9666_owned_workspace_targets() {
    local sdk
    for sdk in claude openai; do
      assert_line_count 1 "--filter ./agent-sdks/$sdk --fail-if-no-match build" "$command_log"
      assert_line_count 1 "--filter ./agent-sdks/$sdk --fail-if-no-match exec tsc --noEmit" "$command_log"
      assert_line_count 1 "--filter ./agent-sdks/$sdk --fail-if-no-match lint" "$command_log"
      assert_line_count 1 "--dir agent-sdks/$sdk exec vitest run --reporter=dot" "$command_log"
    done
    assert_line_count 1 'turbo build --filter ./mastracode/factory' "$command_log"
    assert_line_count 1 '--filter ./mastracode/factory --fail-if-no-match check' "$command_log"
    assert_line_count 1 '--filter ./mastracode/factory --fail-if-no-match build:lib' "$command_log"
    assert_line_count 1 '--filter ./mastracode/factory --fail-if-no-match lint' "$command_log"
    assert_line_matches '^--dir mastracode/factory exec vitest run .* src/routes/projects\.test\.ts$' "$command_log"
  }

  # Owned targets: an ordinary PR changing a source file under each workspace
  # is refused before any package command; only the PF-9666 graph plans them.
  run_pf9666_owned_agent_sdk_and_factory_target_fixtures() {
    local owned_base owned_head graph_base graph_head
    local -a graph_env
    owned_base="$(commit_pf9666_owned_workspaces "$base_sha")"
    owned_head="$(commit_pf9666_owned_workspace_sources)"
    # Without PR 631's exact graph a source-only change in these workspaces is
    # refused before any package command, as on fork main.
    output="$test_root/pf9666-owned-without-graph.log"
    assert_package_contract_rejected "$owned_head" "$owned_base" "$output"
    assert_contains 'These changed workspaces do not have an owned fork-safe validation target:' "$output"
    assert_contains 'agent-sdks/openai' "$output"

    # The fixtures below run on PR 631's exact graph; each declares its head's
    # Agent SDK and Factory changes as the reviewed sources, so the checks after
    # admission are what they exercise.
    build_pf9666_graph_fixture "$(commit_pf9666_cfworker_base)"
    owned_base="$graph_base"
    owned_head="$graph_head"
    : > "$command_log"
    output="$test_root/pf9666-owned-targets.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$owned_head"
    if ! run_fixture "$owned_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}"; then
      cat "$output" >&2
      exit 1
    fi
    assert_pf9666_owned_workspace_targets
    assert_contains 'PF-9666 exact patched cfworker dependency graph admitted to planning' "$output"

    local factory_manifest_head
    factory_manifest_head="$(
      cd "$fixture_repo"
      printf '%s\n' '{"name":"@mastra/factory","scripts":{"check":"true","build:lib":"true","lint":"true"}}' \
        > mastracode/factory/package.json
      printf '%s\n' 'export const projects = 3;' > mastracode/factory/src/routes/projects.ts
      git add .
      git commit -q -m 'redefine factory scripts'
      git rev-parse HEAD
    )"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$factory_manifest_head"
    assert_package_contract_rejected "$factory_manifest_head" "$owned_base" "$test_root/pf9666-factory-manifest.log" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$factory_manifest_head")"
    grep -Fq 'mastracode/factory/package.json' "$test_root/pf9666-factory-manifest.log" || {
      echo 'The factory manifest refusal did not name mastracode/factory/package.json.' >&2
      cat "$test_root/pf9666-factory-manifest.log" >&2
      exit 1
    }

    local sdk_manifest_head
    sdk_manifest_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$owned_head"
      printf '%s\n' '{"name":"@mastra/openai","scripts":{"build":"true","lint":"true"}}' \
        > agent-sdks/openai/package.json
      printf '%s\n' 'export const utils = 3;' > agent-sdks/openai/src/utils.ts
      git add .
      git commit -q -m 'redefine openai scripts'
      git rev-parse HEAD
    )"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$sdk_manifest_head"
    assert_package_contract_rejected "$sdk_manifest_head" "$owned_base" "$test_root/pf9666-sdk-manifest.log" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$sdk_manifest_head")"
    grep -Fxq 'PF-9666 reviewed dependency file hash changed: agent-sdks/openai/package.json' \
      "$test_root/pf9666-sdk-manifest.log" || {
      echo 'The Agent SDK manifest refusal did not name agent-sdks/openai/package.json.' >&2
      cat "$test_root/pf9666-sdk-manifest.log" >&2
      exit 1
    }

    local sdk_e2e_head
    sdk_e2e_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$owned_head"
      printf '%s\n' "import { it } from 'vitest';" "it('calls the provider', () => {});" \
        > agent-sdks/openai/src/provider.e2e.test.ts
      git add .
      git commit -q -m 'add an openai e2e test'
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/pf9666-sdk-e2e.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$sdk_e2e_head"
    if run_fixture "$sdk_e2e_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$sdk_e2e_head")"; then
      echo 'An Agent SDK end-to-end test unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    grep -A1 -F 'agent-sdks/openai test files are not supported by fork PR validation' "$output" |
      grep -Fxq 'agent-sdks/openai/src/provider.e2e.test.ts' || {
      echo 'The Agent SDK refusal did not name agent-sdks/openai/src/provider.e2e.test.ts.' >&2
      cat "$output" >&2
      exit 1
    }
    if grep -Fq -- '--dir agent-sdks/openai exec vitest' "$command_log"; then
      echo 'The Agent SDK suite ran with an unsupported test file.' >&2
      cat "$command_log" >&2
      exit 1
    fi

    local sdk_symlink_head
    sdk_symlink_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$owned_head"
      printf '%s\n' "import { it } from 'vitest';" "it('runs', () => {});" > agent-sdks/openai/src/real.ts
      ln -s real.ts agent-sdks/openai/src/linked.test.ts
      git add .
      git commit -q -m 'add an openai test symlink'
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/pf9666-sdk-symlink.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$sdk_symlink_head"
    if run_fixture "$sdk_symlink_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$sdk_symlink_head")"; then
      echo 'An Agent SDK test symlink unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    # The owned-source pins refuse a symlink before the SDK inventory reads it.
    grep -Fxq 'PF-9666 reviewed head file is not a regular blob: agent-sdks/openai/src/linked.test.ts' "$output" || {
      echo 'The Agent SDK refusal did not name agent-sdks/openai/src/linked.test.ts.' >&2
      cat "$output" >&2
      exit 1
    }
    if grep -Fq -- '--dir agent-sdks/openai exec vitest' "$command_log"; then
      echo 'The Agent SDK suite ran with a test symlink.' >&2
      cat "$command_log" >&2
      exit 1
    fi

    # Vitest follows a directory symlink to tests Git does not list.
    local sdk_dir_symlink_head
    sdk_dir_symlink_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$owned_head"
      ln -s ../../../elsewhere agent-sdks/openai/src/linked
      git add .
      git commit -q -m 'add an openai directory symlink'
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/pf9666-sdk-dir-symlink.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$sdk_dir_symlink_head"
    if run_fixture "$sdk_dir_symlink_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$sdk_dir_symlink_head")"; then
      echo 'An Agent SDK directory symlink unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    # The owned-source pins refuse a symlink before the SDK inventory reads it.
    grep -Fxq 'PF-9666 reviewed head file is not a regular blob: agent-sdks/openai/src/linked' "$output" || {
      echo 'The Agent SDK refusal did not name agent-sdks/openai/src/linked.' >&2
      cat "$output" >&2
      exit 1
    }
    if grep -Fq -- '--dir agent-sdks/openai exec vitest' "$command_log"; then
      echo 'The Agent SDK suite ran with a directory symlink.' >&2
      cat "$command_log" >&2
      exit 1
    fi

    # A failed SDK file inventory stops validation before the suite runs.
    local failing_git_bin="$test_root/failing-git-bin" real_git
    real_git="$(command -v git)"
    mkdir -p "$failing_git_bin"
    printf '%s\n' '#!/usr/bin/env bash' \
      'if [[ "${1-}" == ls-files && "${4-}" == agent-sdks/openai ]]; then exit 128; fi' \
      "exec '$real_git' \"\$@\"" > "$failing_git_bin/git"
    chmod +x "$failing_git_bin/git"
    : > "$command_log"
    output="$test_root/pf9666-sdk-inventory-error.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$owned_head"
    if run_fixture "$owned_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$owned_head")" PATH="$failing_git_bin:$mock_bin:$PATH"; then
      echo 'A failed Agent SDK file inventory unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'The agent-sdks/openai file inventory could not be read, so fork PR validation stops.' "$output"
    if grep -Fq -- '--dir agent-sdks/openai exec vitest' "$command_log"; then
      echo 'The Agent SDK suite ran after a failed file inventory.' >&2
      cat "$command_log" >&2
      exit 1
    fi

    # A test file the build writes under src is refused before the suite runs.
    local generating_pnpm_bin="$test_root/generating-pnpm-bin"
    mkdir -p "$generating_pnpm_bin"
    printf '%s\n' '#!/usr/bin/env bash' \
      'if [[ "$*" == *"./agent-sdks/openai --fail-if-no-match build"* ]]; then' \
      "  printf '%s\\n' \"it('generated', () => {});\" > agent-sdks/openai/src/generated.test.ts" \
      'fi' \
      "exec '$mock_bin/pnpm' \"\$@\"" > "$generating_pnpm_bin/pnpm"
    chmod +x "$generating_pnpm_bin/pnpm"
    git -C "$fixture_repo" reset -q --hard "$owned_head"
    : > "$command_log"
    output="$test_root/pf9666-sdk-generated-test.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$owned_head"
    if run_fixture "$owned_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$owned_head")" PATH="$generating_pnpm_bin:$mock_bin:$PATH"; then
      echo 'A test file written by the Agent SDK build unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    grep -A1 -F 'agent-sdks/openai source entries are not tracked by Git' "$output" |
      grep -Fxq 'agent-sdks/openai/src/generated.test.ts' || {
      echo 'The untracked-source refusal did not name agent-sdks/openai/src/generated.test.ts.' >&2
      cat "$output" >&2
      exit 1
    }
    if grep -Fq -- '--dir agent-sdks/openai exec vitest' "$command_log"; then
      echo 'The Agent SDK suite ran with a test file the build wrote.' >&2
      cat "$command_log" >&2
      exit 1
    fi
    rm -f "$fixture_repo/agent-sdks/openai/src/generated.test.ts"

    # A changed SDK file outside src (here its Vitest configuration) refuses.
    local sdk_config_head
    sdk_config_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$owned_head"
      printf '%s\n' "export default { test: { include: ['../../**/*.test.ts'] } };" \
        > agent-sdks/openai/vitest.config.ts
      git add .
      git commit -q -m 'widen the openai vitest include'
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/pf9666-sdk-config.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$sdk_config_head"
    if run_fixture "$sdk_config_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$sdk_config_head")"; then
      echo 'A changed Agent SDK Vitest configuration unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    grep -A1 -F 'agent-sdks/openai files outside src are not supported by fork PR validation' "$output" |
      grep -Fxq 'agent-sdks/openai/vitest.config.ts' || {
      echo 'The SDK configuration refusal did not name agent-sdks/openai/vitest.config.ts.' >&2
      cat "$output" >&2
      exit 1
    }
    if grep -Fq -- '--dir agent-sdks/openai exec vitest' "$command_log"; then
      echo 'The Agent SDK suite ran with a changed configuration.' >&2
      cat "$command_log" >&2
      exit 1
    fi

    # A tracked source the build rewrites refuses before the suite runs.
    local rewriting_pnpm_bin="$test_root/rewriting-pnpm-bin"
    mkdir -p "$rewriting_pnpm_bin"
    printf '%s\n' '#!/usr/bin/env bash' \
      'if [[ "$*" == *"./agent-sdks/openai --fail-if-no-match build"* ]]; then' \
      "  printf '%s\\n' 'export const utils = 4;' > agent-sdks/openai/src/utils.ts" \
      'fi' \
      "exec '$mock_bin/pnpm' \"\$@\"" > "$rewriting_pnpm_bin/pnpm"
    chmod +x "$rewriting_pnpm_bin/pnpm"
    git -C "$fixture_repo" reset -q --hard "$owned_head"
    : > "$command_log"
    output="$test_root/pf9666-sdk-rewritten-source.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$owned_head"
    if run_fixture "$owned_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$owned_head")" PATH="$rewriting_pnpm_bin:$mock_bin:$PATH"; then
      echo 'A source rewritten by the Agent SDK build unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'The agent-sdks/openai sources differ from HEAD_SHA after the build, so its suite does not run.' "$output"
    if grep -Fq -- '--dir agent-sdks/openai exec vitest' "$command_log"; then
      echo 'The Agent SDK suite ran with a rewritten source.' >&2
      cat "$command_log" >&2
      exit 1
    fi
    git -C "$fixture_repo" reset -q --hard "$owned_head"

    # A changed SDK test also runs on its own, with the provider keys cleared.
    local sdk_test_head
    sdk_test_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$owned_head"
      printf '%s\n' "import { it } from 'vitest';" "it('utils', () => {});" \
        > agent-sdks/openai/src/utils.test.ts
      git add .
      git commit -q -m 'add an openai unit test'
      git rev-parse HEAD
    )"
    : > "$command_log"
    : > "$command_environment_log"
    output="$test_root/pf9666-sdk-test-env.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$sdk_test_head"
    if ! run_fixture "$sdk_test_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$sdk_test_head")" OPENAI_API_KEY=ambient-fixture-key; then
      echo 'An ordinary Agent SDK unit test did not pass validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'Running changed test file in full: agent-sdks/openai/src/utils.test.ts' "$output"
    if ! grep -Fq $'OPENAI_API_KEY=\t--dir agent-sdks/openai exec vitest run --reporter=dot --reporter=json' \
      "$command_environment_log" ||
      grep -F 'ambient-fixture-key' "$command_environment_log" | grep -F 'agent-sdks/openai' | grep -Fq 'vitest'; then
      echo 'An Agent SDK test ran with an ambient provider key.' >&2
      cat "$command_environment_log" >&2
      exit 1
    fi

    # A failed scan of the changed workspace manifests refuses.
    local failing_scan_bin="$test_root/failing-scan-bin" real_scan_grep
    real_scan_grep="$(command -v grep)"
    mkdir -p "$failing_scan_bin"
    printf '%s\n' '#!/usr/bin/env bash' \
      'case "$*" in *client-sdks/client-js*) exit 2 ;; esac' \
      "exec '$real_scan_grep' \"\$@\"" > "$failing_scan_bin/grep"
    chmod +x "$failing_scan_bin/grep"
    : > "$command_log"
    output="$test_root/pf9666-manifest-scan-error.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$owned_head"
    if run_fixture "$owned_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$owned_head")" PATH="$failing_scan_bin:$mock_bin:$PATH"; then
      echo 'A failed manifest scan unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'changed workspace manifests (scan failed)' "$output"

    # A failed first scan of an Agent SDK's changed files refuses, even though
    # the filter after it sees no input.
    local failing_sdk_scan_bin="$test_root/failing-sdk-scan-bin"
    mkdir -p "$failing_sdk_scan_bin"
    printf '%s\n' '#!/usr/bin/env bash' \
      'case "$*" in "-E ^agent-sdks/openai/ "*) exit 2 ;; esac' \
      "exec '$real_scan_grep' \"\$@\"" > "$failing_sdk_scan_bin/grep"
    chmod +x "$failing_sdk_scan_bin/grep"
    : > "$command_log"
    output="$test_root/pf9666-sdk-scan-error.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$sdk_test_head"
    if run_fixture "$sdk_test_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_OWNED_SOURCE_BLOBS="$(pf9666_owned_source_table "$sdk_test_head")" PATH="$failing_sdk_scan_bin:$mock_bin:$PATH"; then
      echo 'A failed Agent SDK changed-file scan unexpectedly passed validation.' >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'The agent-sdks/openai changed-file scan failed, so fork PR validation stops.' "$output"
    git -C "$fixture_repo" reset -q --hard "$base_sha"
    echo 'PF-9666 owned Agent SDK and Factory validation-target fixtures passed.'
  }

  # PF-9666 planning admission at PR 631's shape: the patch, workspace line,
  # patched lockfile (with a peer-variant re-key in an importer whose manifest
  # does not change), the three manifests and source edits in each workspace.
  run_pf9666_patched_cfworker_planning_fixtures() {
    local graph_base graph_head patch_path='patches/@cfworker__json-schema@4.1.6.patch'
    local -a graph_env
    build_pf9666_graph_fixture "$pf9666_base_sha"

    : > "$command_log"
    output="$test_root/pf9666-graph-planning.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$graph_head"
    if ! run_fixture "$graph_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}"; then
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'PF-9666 exact patched cfworker dependency graph admitted to planning from trusted base policy.' "$output"
    assert_pf9666_owned_workspace_targets

    # One zeroed pin exercises the shared install/planning verifier.
    : > "$command_log"
    output="$test_root/pf9666-graph-zeroed-pin.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$graph_head"
    if run_fixture "$graph_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" \
      PAPERSFLOW_PF9666_CFWORKER_PATCH_SHA256=0000000000000000000000000000000000000000000000000000000000000000; then
      echo 'PF-9666 planning unexpectedly admitted a graph with a zeroed patch pin.' >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains "PF-9666 reviewed dependency file hash changed: $patch_path" "$output"
    assert_contains 'These non-workspace or root dependency-graph changes require dedicated validation:' "$output"
    if [[ -s "$command_log" ]]; then
      echo 'PF-9666 refused planning executed validation commands.' >&2
      cat "$command_log" >&2
      exit 1
    fi

    : > "$command_log"
    output="$test_root/pf9666-graph-wrong-metadata.log"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$graph_head"
    if run_fixture "$graph_head" "$output" "${graph_env[@]}" "${pf9666_pins[@]}" PR_NUMBER=632; then
      echo 'PF-9666 planning unexpectedly admitted the graph for another pull request.' >&2
      cat "$output" >&2
      exit 1
    fi
    assert_not_contains 'PF-9666 exact patched cfworker dependency graph admitted to planning' "$output"
    assert_contains 'These non-workspace or root dependency-graph changes require dedicated validation:' "$output"
    if [[ -s "$command_log" ]]; then
      echo 'PF-9666 refused planning executed validation commands.' >&2
      cat "$command_log" >&2
      exit 1
    fi

    # The head pin: another head of PR 631 (here one more documentation file),
    # a pinned delta that differs by one path, and another merge base are each
    # refused before any validation command.
    local other_head pinned_delta
    other_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$graph_head"
      printf '%s\n' 'Reviewed elsewhere.' > NOTES.md
      git add NOTES.md
      git commit -q -m 'one more documentation file'
      git rev-parse HEAD
    )"
    pf9666_fixture_head_pins "$fixture_repo" "$graph_base" "$graph_head"
    pinned_delta="$(printf '%s\n' "${pf9666_pins[2]#PAPERSFLOW_PF9666_DELTA=}" | sed 1d)"
    local -a head_pin_cases=(
      "other-head|$other_head|PF-9666 admits only PR 631's reviewed head $graph_head, not $other_head."
      "other-delta|$graph_head|PF-9666 changed paths are not the pinned reviewed delta:"
      "other-merge-base|$graph_head|PF-9666 admits PR 631 only from its reviewed merge base $pf9666_base_sha, not "
    )
    local head_pin_case case_name case_head case_message
    for head_pin_case in "${head_pin_cases[@]}"; do
      IFS='|' read -r case_name case_head case_message <<< "$head_pin_case"
      : > "$command_log"
      output="$test_root/pf9666-graph-$case_name.log"
      local -a case_pins=("${pf9666_pins[@]}")
      case "$case_name" in
        other-delta) case_pins+=(PAPERSFLOW_PF9666_DELTA="$pinned_delta") ;;
        other-merge-base) case_pins+=(PAPERSFLOW_PF9666_MERGE_BASE_SHA="$pf9666_base_sha") ;;
      esac
      if run_fixture "$case_head" "$output" "${graph_env[@]}" "${case_pins[@]}"; then
        echo "PF-9666 planning unexpectedly admitted the $case_name case." >&2
        cat "$output" >&2
        exit 1
      fi
      assert_contains "$case_message" "$output"
      assert_not_contains 'PF-9666 exact patched cfworker dependency graph admitted to planning' "$output"
      if [[ -s "$command_log" ]]; then
        echo "PF-9666 refused $case_name planning executed validation commands." >&2
        cat "$command_log" >&2
        exit 1
      fi
    done

    # A watched path name that Git would quote is refused, never listed escaped.
    local quoted_head
    quoted_head="$(
      cd "$fixture_repo"
      git reset -q --hard "$graph_head"
      printf '%s\n' 'tab' > $'patches/tab\tname.patch'
      git add patches
      git commit -q -m 'a watched path with a tab'
      git rev-parse HEAD
    )"
    if (cd "$fixture_repo" && list_watched_dependency_graph_changes "$graph_base" "$quoted_head") \
      > "$test_root/pf9666-quoted-path.out" 2> "$test_root/pf9666-quoted-path.err"; then
      echo 'PF-9666 watched paths unexpectedly listed a name with a tab.' >&2
      exit 1
    fi
    assert_contains 'Watched dependency-graph path names must be printable ASCII: "patches/tab\tname.patch"' \
      "$test_root/pf9666-quoted-path.err"
    git -C "$fixture_repo" reset -q --hard "$base_sha"
    echo 'PF-9666 patched cfworker planning admission fixtures passed.'
  }

  if [[ "${1:-}" == '--pf9666-owned-targets-only' ]]; then
    run_pf9666_owned_agent_sdk_and_factory_target_fixtures
    return
  fi

  package_contract_dependency_base_sha="$(
    cd "$fixture_repo"
    node <<'NODE'
const fs = require('node:fs');
const lock = fs.readFileSync('pnpm-lock.yaml', 'utf8');
fs.writeFileSync('pnpm-lock.yaml', lock.replace('importers:\n',
  'importers:\n\n  packages/agent-builder:\n    devDependencies:\n' +
  "      '@mastra/core':\n        specifier: workspace:*\n        version: link:../core\n"));
NODE
    git add pnpm-lock.yaml
    git commit -q -m 'prepare Agent Builder importer fixture'
    git rev-parse HEAD
  )"
  output="$test_root/package-contract-lockfile-only-admission.log"
  if (
    cd "$fixture_repo"
    BASE_SHA="$base_sha" HEAD_SHA="$package_contract_dependency_base_sha" \
      GITHUB_OUTPUT= bash "$validator_path" --classify-install
  ) > "$output" 2>&1; then
    echo 'A lockfile-only change unexpectedly entered the standard install lane.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Lockfile-only changes require a reviewed dependency-graph lane.' "$output"
  package_contract_base_sha="$(
    cd "$fixture_repo"
    node <<'NODE'
const fs = require('node:fs');
const file = 'packages/agent-builder/package.json';
const manifest = JSON.parse(fs.readFileSync(file, 'utf8'));
manifest.scripts['check:fixtures'] = 'tsc --noEmit --project tsconfig.fixtures.json';
manifest.devDependencies['@mastra/mcp'] = 'workspace:*';
fs.writeFileSync(file, JSON.stringify(manifest));
const lock = fs.readFileSync('pnpm-lock.yaml', 'utf8');
fs.writeFileSync('pnpm-lock.yaml', lock.replace('        version: link:../core\n',
  '        version: link:../core\n' +
  "      '@mastra/mcp':\n        specifier: workspace:*\n        version: link:../mcp\n"));
NODE
    printf '%s\n' '{"extends":"./tsconfig.json","include":["integration-tests/src/fixtures/**/*"]}' \
      > packages/agent-builder/tsconfig.fixtures.json
    printf '%s\n' 'Run both package and fixture checks after building the workspace dependencies.' \
      >> packages/agent-builder/integration-tests/README.md
    git add .
    git commit -q -m 'own Agent Builder fixture compilation'
    git rev-parse HEAD
  )"
  output="$test_root/package-contract-fixture-admission.log"
  (
    cd "$fixture_repo"
    BASE_SHA="$package_contract_dependency_base_sha" HEAD_SHA="$package_contract_base_sha" \
      GITHUB_OUTPUT= bash "$validator_path" --classify-install
  ) > "$output" 2>&1
  assert_contains 'lane=standard' "$output"
  : > "$command_log"
  if ! run_fixture "$package_contract_base_sha" "$output" BASE_SHA="$package_contract_dependency_base_sha"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'exec turbo run build --filter=@mastra/agent-builder... --concurrency=2' "$command_log"
  assert_contains '--filter ./packages/agent-builder --fail-if-no-match check' "$command_log"
  assert_contains '--filter ./packages/agent-builder --fail-if-no-match check:fixtures' "$command_log"
  assert_contains '--filter ./packages/agent-builder --fail-if-no-match lint' "$command_log"
  assert_contains 'src/agent-builder.test.ts' "$command_log"

  package_contract_head_sha="$(
    cd "$fixture_repo"
    printf '%s\n' 'export const generateTypes = false;' > packages/_types-builder/src/index.js
    printf '%s\n' 'export const replaceTypes = false;' > packages/_types-builder/src/replace-types.js
    printf '%s\n' "export default { format: ['esm', 'cjs'] };" > packages/agent-builder/tsdown.config.ts
    git add .
    git commit -q -m 'change owned package build sources without changing tests'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/package-contract-owned-sources.log"
  if ! run_fixture "$package_contract_head_sha" "$output" BASE_SHA="$package_contract_base_sha"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'build:core' "$command_log"
  assert_contains '--filter ./packages/core --fail-if-no-match check' "$command_log"
  assert_contains 'exec tsc --project scripts/tsconfig.json --noEmit' "$command_log"
  assert_contains 'exec oxlint packages/_types-builder/src/index.js packages/_types-builder/src/replace-types.js' "$command_log"
  assert_line_count 1 'exec turbo run build --filter=@mastra/agent-builder... --concurrency=2' "$command_log"
  assert_contains "exec node $PACKED_DECLARATION_CHECK --package packages/agent-builder" "$command_log"
  assert_contains '--filter ./packages/agent-builder --fail-if-no-match check:fixtures' "$command_log"
  assert_contains 'scripts/types-builder.test.ts' "$command_log"
  assert_contains 'src/agent-builder.test.ts' "$command_log"

  for failed_command in \
    'build:core' \
    'exec tsc --project scripts/tsconfig.json --noEmit' \
    'exec turbo run build --filter=@mastra/agent-builder... --concurrency=2' \
    "exec node $PACKED_DECLARATION_CHECK --package packages/agent-builder" \
    '--filter ./packages/agent-builder --fail-if-no-match check' \
    '--filter ./packages/agent-builder --fail-if-no-match check:fixtures'; do
    output="$test_root/package-contract-command-failure.log"
    if run_fixture "$package_contract_head_sha" "$output" BASE_SHA="$package_contract_base_sha" \
      MOCK_FAIL_PACKAGE_CONTRACT_COMMAND="$failed_command"; then
      echo "Failed owning command unexpectedly passed: $failed_command" >&2
      exit 1
    fi
  done
  for rejected_case in scripts/types-builder.test.ts src/agent-builder.test.ts; do
    for failed_command in MOCK_FAIL_PACKAGE_CONTRACT_TEST MOCK_ZERO_PACKAGE_CONTRACT_TEST; do
      output="$test_root/package-contract-test-failure.log"
      if run_fixture "$package_contract_head_sha" "$output" BASE_SHA="$package_contract_base_sha" \
        "$failed_command=$rejected_case"; then
        echo "An unexecuted or failed owning test unexpectedly passed: $rejected_case ($failed_command)" >&2
        exit 1
      fi
    done
  done

  for rejected_case in types-builder-source agent-builder-source nested-test types-builder-manifest \
    deleted-generator symlink-generator excluded-generator deleted-builder symlink-builder; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$package_contract_base_sha"
      case "$rejected_case" in
        types-builder-source) printf '%s\n' 'export const unknown = true;' > packages/_types-builder/src/unknown.js ;;
        agent-builder-source) printf '%s\n' 'export const unknown = true;' > packages/agent-builder/src/unknown.ts ;;
        nested-test) printf '%s\n' "it('external fixture', () => {});" > packages/agent-builder/integration-tests/src/unknown.test.ts ;;
        types-builder-manifest) printf '%s\n' '{"private":false}' > packages/_types-builder/package.json ;;
        deleted-generator) rm scripts/types-builder.test.ts ;;
        symlink-generator) rm scripts/types-builder.test.ts; ln -s missing.test.ts scripts/types-builder.test.ts ;;
        excluded-generator)
          printf '%s\n' 'export const generateTypes = false;' > packages/_types-builder/src/index.js
          printf '%s\n' '{"compilerOptions":{"strict":true,"noUncheckedIndexedAccess":true},"include":["types-builder.test.ts"],"exclude":["types-builder.test.ts"]}' \
            > scripts/tsconfig.json
          ;;
        deleted-builder) rm packages/agent-builder/src/agent-builder.test.ts ;;
        symlink-builder) rm packages/agent-builder/src/agent-builder.test.ts; ln -s missing.test.ts packages/agent-builder/src/agent-builder.test.ts ;;
      esac
      git add .
      git commit -q -m "reject $rejected_case"
      git rev-parse HEAD
    )"
    assert_package_contract_rejected "$head_sha" "$package_contract_base_sha" "$test_root/package-contract-$rejected_case.log"
  done

  for rejected_case in metadata script dependency lock-link lock-graph lock-other-importer fixture-exclusion; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$package_contract_base_sha"
      node - "$rejected_case" <<'NODE'
const fs = require('node:fs');
const variant = process.argv[2];
const file = 'packages/agent-builder/package.json';
const manifest = JSON.parse(fs.readFileSync(file, 'utf8'));
if (variant === 'metadata') manifest.description = 'unreviewed metadata';
if (variant === 'script') manifest.scripts.check = 'echo skipped';
if (variant === 'dependency') manifest.devDependencies['@mastra/core'] = 'latest';
fs.writeFileSync(file, JSON.stringify(manifest));
let lock = fs.readFileSync('pnpm-lock.yaml', 'utf8');
if (variant === 'lock-link') lock = lock.replace('link:../mcp', '1.0.0');
if (variant === 'lock-graph') lock = lock.replace('sha512-retained', 'sha512-changed');
if (variant === 'lock-other-importer') lock = lock.replace('specifier: ^1.26.0', 'specifier: ^1.27.0');
fs.writeFileSync('pnpm-lock.yaml', lock);
if (variant === 'fixture-exclusion') {
  const configFile = 'packages/agent-builder/tsconfig.fixtures.json';
  const config = JSON.parse(fs.readFileSync(configFile, 'utf8'));
  config.exclude = ['**/*'];
  fs.writeFileSync(configFile, JSON.stringify(config));
}
NODE
      git add .
      git commit -q -m "reject fixture $rejected_case drift"
      git rev-parse HEAD
    )"
    output="$test_root/package-contract-$rejected_case-admission.log"
    if (
      cd "$fixture_repo"
      BASE_SHA="$package_contract_dependency_base_sha" HEAD_SHA="$head_sha" \
        GITHUB_OUTPUT= bash "$validator_path" --classify-install
    ) > "$output" 2>&1; then
      echo "Unsupported fixture $rejected_case drift passed install admission." >&2
      exit 1
    fi
    assert_package_contract_rejected "$head_sha" "$package_contract_dependency_base_sha" "$test_root/package-contract-$rejected_case-validation.log"
  done

  local schema_runtime_base_sha schema_runtime_case
  schema_runtime_base_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$package_contract_base_sha"
    mkdir -p packages/core/src/tools/tool-builder
    printf '%s\n' 'export const schema = {};' > packages/core/src/tools/tool-builder/builder.ts
    printf '%s\n' "import '../../../../core/src/tools/tool-builder/builder';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'prepare the native Tool Builder schema runtime fixture'
    git rev-parse HEAD
  )"
  for schema_runtime_case in named extra-value namespace default side-effect reexport require dynamic outside-owner; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$schema_runtime_base_sha"
      node - "$schema_runtime_case" <<'NODE'
const fs = require('node:fs');
const variant = process.argv[2];
const file = 'packages/core/src/tools/tool-builder/builder.ts';
const named = "import { jsonSchema } from '@internal/ai-v6';\n";
const schema = 'export const schema = jsonSchema({ type: "object" });\n';
const extra = {
  named: "import type { Schema } from '@internal/ai-v6';\n",
  'extra-value': "import { generateText } from '@internal/ai-v6';\nvoid generateText;\n",
  namespace: "import * as sdk from '@internal/ai-v6';\nvoid sdk;\n",
  default: "import sdk from '@internal/ai-v6';\nvoid sdk;\n",
  'side-effect': "import '@internal/ai-v6';\n",
  reexport: "export { generateText } from '@internal/ai-v6';\n",
  require: "void require('@internal/ai-v6');\n",
  dynamic: "void import('@internal/ai-v6');\n",
};
if (variant === 'outside-owner') {
  fs.writeFileSync(file, "export { schema } from './schema-helper';\n");
  fs.writeFileSync('packages/core/src/tools/tool-builder/schema-helper.ts', named + schema);
} else {
  fs.writeFileSync(file, named + extra[variant] + schema);
}
NODE
      git add .
      git commit -q -m "exercise native schema import $schema_runtime_case"
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/package-contract-schema-runtime-$schema_runtime_case.log"
    if [[ "$schema_runtime_case" == named ]]; then
      if ! run_fixture "$head_sha" "$output" BASE_SHA="$schema_runtime_base_sha"; then
        cat "$output" >&2
        exit 1
      fi
      assert_contains 'Running changed test file in full: packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
      schema_runtime_base_sha="$head_sha"
    else
      if run_fixture "$head_sha" "$output" BASE_SHA="$schema_runtime_base_sha"; then
        echo "Unsupported native schema import unexpectedly passed: $schema_runtime_case" >&2
        cat "$output" >&2
        exit 1
      fi
      assert_contains 'unreviewed external module @internal/ai-v6' "$output"
      assert_not_contains 'Running changed test file in full:' "$output"
    fi
  done

  # PF-7567: the v5 stream executor may name only getModelCapabilities from the
  # Anthropic adapter's internal entrypoint. The first case approves it (and
  # becomes the trusted base); every other shape or importer fails closed.
  local anthropic_capabilities_base_sha anthropic_capabilities_case
  anthropic_capabilities_base_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$package_contract_base_sha"
    mkdir -p packages/core/src/stream/aisdk/v5
    printf '%s\n' 'export const execute = {};' > packages/core/src/stream/aisdk/v5/execute.ts
    printf '%s\n' 'export const transform = {};' > packages/core/src/stream/aisdk/v5/transform.ts
    printf '%s\n' \
      "import '../../../../core/src/stream/aisdk/v5/execute';" \
      "import '../../../../core/src/stream/aisdk/v5/transform';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'prepare the Anthropic capability runtime fixture'
    git rev-parse HEAD
  )"
  for anthropic_capabilities_case in named extra-value namespace default side-effect reexport require dynamic other-importer; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$anthropic_capabilities_base_sha"
      node - "$anthropic_capabilities_case" <<'NODE'
const fs = require('node:fs');
const variant = process.argv[2];
const file = 'packages/core/src/stream/aisdk/v5/execute.ts';
const specifier = '@ai-sdk/anthropic-v6/internal';
const named = `import { type AnthropicMessagesModelId, getModelCapabilities as getAnthropicModelCapabilities } from '${specifier}';\n`;
const use = 'export const execute = getAnthropicModelCapabilities;\n';
const extra = {
  named: '',
  'extra-value': `import { anthropicTools } from '${specifier}';\nvoid anthropicTools;\n`,
  namespace: `import * as anthropicInternal from '${specifier}';\nvoid anthropicInternal;\n`,
  default: `import anthropicInternal from '${specifier}';\nvoid anthropicInternal;\n`,
  'side-effect': `import '${specifier}';\n`,
  reexport: `export { anthropicTools } from '${specifier}';\n`,
  require: `void require('${specifier}');\n`,
  dynamic: `void import('${specifier}');\n`,
};
if (variant === 'other-importer') {
  fs.writeFileSync('packages/core/src/stream/aisdk/v5/transform.ts',
    named + 'export const transform = getAnthropicModelCapabilities;\n');
} else {
  fs.writeFileSync(file, named + extra[variant] + use);
}
NODE
      git add .
      git commit -q -m "exercise Anthropic capability import $anthropic_capabilities_case"
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/package-contract-anthropic-capabilities-$anthropic_capabilities_case.log"
    if [[ "$anthropic_capabilities_case" == named ]]; then
      if ! run_fixture "$head_sha" "$output" BASE_SHA="$anthropic_capabilities_base_sha"; then
        cat "$output" >&2
        exit 1
      fi
      assert_not_contains '@ai-sdk/anthropic-v6/internal' "$output"
      assert_contains 'Running changed test file in full: packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
      anthropic_capabilities_base_sha="$head_sha"
    else
      if run_fixture "$head_sha" "$output" BASE_SHA="$anthropic_capabilities_base_sha"; then
        echo "Unsupported Anthropic capability import unexpectedly passed: $anthropic_capabilities_case" >&2
        cat "$output" >&2
        exit 1
      fi
      assert_contains 'unreviewed external module @ai-sdk/anthropic-v6/internal' "$output"
      if [[ "$anthropic_capabilities_case" == other-importer ]]; then
        # The module ban applies outside the approved importer as well.
        assert_line_matches \
          'stream/aisdk/v5/transform\.ts: module @ai-sdk/anthropic-v6/internal$' \
          "$output"
      fi
      assert_not_contains 'Running changed test file in full:' "$output"
    fi
  done
  git -C "$fixture_repo" reset -q --hard "$base_sha"
  echo 'Package contract ownership, native command, fixture metadata, and fail-closed validation fixtures passed.'
  if [[ "${1:-}" == '--package-contracts-only' ]]; then
    return
  fi

  pf3553_base_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    mkdir -p \
      docs/src/content/en/docs/server \
      packages/server/src/server/server-adapter/routes \
      server-adapters/fastify/src
    printf '%s\n' '{}' > docs/package.json
    cat > packages/server/package.json <<'JSON'
{
  "name": "@mastra/server",
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    },
    "./server-adapter": {
      "import": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.cjs"
      }
    }
  },
  "scripts": {
    "build:lib": "trusted-server-build",
    "lint": "trusted-server-lint",
    "test": "trusted-server-test"
  },
  "dependencies": {
    "hono": "^4.0.0"
  }
}
JSON
    cat > server-adapters/fastify/package.json <<'JSON'
{
  "name": "@mastra/fastify",
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    }
  },
  "scripts": {
    "build": "trusted-fastify-build",
    "lint": "trusted-fastify-lint",
    "test": "trusted-fastify-test"
  },
  "dependencies": {
    "@mastra/server": "workspace:*"
  }
}
JSON
    printf '%s\n' 'base adapter documentation' \
      > docs/src/content/en/docs/server/server-adapters.mdx
    printf '%s\n' 'base server adapter test' \
      > packages/server/src/server/server-adapter/index.test.ts
    printf '%s\n' 'base server adapter' \
      > packages/server/src/server/server-adapter/index.ts
    printf '%s\n' 'base Harness routes' \
      > packages/server/src/server/server-adapter/routes/harness.ts
    printf '%s\n' 'base Server build configuration' > packages/server/tsdown.config.ts
    printf '%s\n' 'base Fastify adapter' > server-adapters/fastify/src/index.ts
    printf '%s\n' 'base Fastify build configuration' > server-adapters/fastify/tsdown.config.ts
    rm -rf \
      .changeset/calm-routes-select.md \
      .changeset/lean-fastify-select.md \
      packages/server/src/server/server-adapter/selected-import-closure.test.ts \
      packages/server/src/server/server-adapter/selected.test.ts \
      packages/server/src/server/server-adapter/selected.ts \
      server-adapters/fastify/src/__tests__/selected-import-closure.test.ts \
      server-adapters/fastify/src/__tests__/selected-package-exports.test.ts \
      server-adapters/fastify/src/__tests__/selected-routes.test.ts \
      server-adapters/fastify/src/selected.ts \
      server-adapters/fastify/test-fixtures/selected-package-types
    git add -A
    git commit -q -m 'PF-3553 fixture base manifests'
    git rev-parse HEAD
  )"
  pf3553_base_surface_sha256="$(
    cd "$fixture_repo"
    pf3553_surface_digest "$pf3553_base_sha"
  )"

  pf3553_head_sha="$(
    cd "$fixture_repo"
    cat > packages/server/package.json <<'JSON'
{
  "name": "@mastra/server",
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    },
    "./server-adapter": {
      "import": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/index.d.ts",
        "default": "./dist/server/server-adapter/index.cjs"
      }
    },
    "./server-adapter/selected": {
      "import": {
        "types": "./dist/server/server-adapter/selected.d.ts",
        "default": "./dist/server/server-adapter/selected.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/selected.d.ts",
        "default": "./dist/server/server-adapter/selected.cjs"
      }
    },
    "./server-adapter/routes/harness": {
      "import": {
        "types": "./dist/server/server-adapter/routes/harness.d.ts",
        "default": "./dist/server/server-adapter/routes/harness.js"
      },
      "require": {
        "types": "./dist/server/server-adapter/routes/harness.d.ts",
        "default": "./dist/server/server-adapter/routes/harness.cjs"
      }
    }
  },
  "scripts": {
    "build:lib": "trusted-server-build",
    "lint": "trusted-server-lint",
    "test": "trusted-server-test"
  },
  "dependencies": {
    "hono": "^4.0.0"
  }
}
JSON
    cat > server-adapters/fastify/package.json <<'JSON'
{
  "name": "@mastra/fastify",
  "exports": {
    ".": {
      "import": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.js"
      },
      "require": {
        "types": "./dist/index.d.ts",
        "default": "./dist/index.cjs"
      }
    },
    "./selected": {
      "import": {
        "types": "./dist/selected.d.ts",
        "default": "./dist/selected.js"
      },
      "require": {
        "types": "./dist/selected.d.ts",
        "default": "./dist/selected.cjs"
      }
    }
  },
  "scripts": {
    "build": "trusted-fastify-build",
    "lint": "trusted-fastify-lint",
    "test": "trusted-fastify-test"
  },
  "dependencies": {
    "@mastra/server": "workspace:*"
  }
}
JSON
    mkdir -p \
      .changeset \
      packages/server/src/server/server-adapter \
      server-adapters/fastify/src/__tests__ \
      server-adapters/fastify/test-fixtures/selected-package-types
    printf '%s\n' 'reviewed Server changeset' > .changeset/calm-routes-select.md
    printf '%s\n' 'reviewed Fastify changeset' > .changeset/lean-fastify-select.md
    printf '%s\n' 'reviewed adapter documentation' \
      > docs/src/content/en/docs/server/server-adapters.mdx
    printf '%s\n' 'reviewed HTTP logging test' \
      > packages/server/src/server/server-adapter/http-logging.test.ts
    printf '%s\n' 'reviewed server adapter test' \
      > packages/server/src/server/server-adapter/index.test.ts
    printf '%s\n' 'reviewed server adapter' \
      > packages/server/src/server/server-adapter/index.ts
    printf '%s\n' 'reviewed Harness routes' \
      > packages/server/src/server/server-adapter/routes/harness.ts
    printf '%s\n' 'reviewed selected Server import test' \
      > packages/server/src/server/server-adapter/selected-import-closure.test.ts
    printf '%s\n' 'reviewed selected Server test' \
      > packages/server/src/server/server-adapter/selected.test.ts
    printf '%s\n' 'reviewed selected Server adapter' \
      > packages/server/src/server/server-adapter/selected.ts
    printf '%s\n' 'reviewed Server build configuration' > packages/server/tsdown.config.ts
    printf '%s\n' 'reviewed selected Fastify import test' \
      > server-adapters/fastify/src/__tests__/selected-import-closure.test.ts
    printf '%s\n' 'reviewed selected package exports test' \
      > server-adapters/fastify/src/__tests__/selected-package-exports.test.ts
    printf '%s\n' 'reviewed selected Fastify routes test' \
      > server-adapters/fastify/src/__tests__/selected-routes.test.ts
    printf '%s\n' 'reviewed Fastify adapter' > server-adapters/fastify/src/index.ts
    printf '%s\n' 'reviewed selected Fastify adapter' > server-adapters/fastify/src/selected.ts
    printf '%s\n' 'reviewed CommonJS type consumer' \
      > server-adapters/fastify/test-fixtures/selected-package-types/consumer.cts
    printf '%s\n' 'reviewed ESM type consumer' \
      > server-adapters/fastify/test-fixtures/selected-package-types/consumer.mts
    printf '%s\n' '{"compilerOptions":{"module":"NodeNext"}}' \
      > server-adapters/fastify/test-fixtures/selected-package-types/tsconfig.json
    printf '%s\n' 'reviewed Fastify build configuration' \
      > server-adapters/fastify/tsdown.config.ts
    git add -A
    git commit -q -m 'PF-3553 exact export maps'
    git rev-parse HEAD
  )"
  pf3553_head_surface_sha256="$(
    cd "$fixture_repo"
    pf3553_surface_digest "$pf3553_head_sha"
  )"
  : > "$command_log"
  output="$test_root/pf3553-command-owner-success.log"
  set +e
  run_fixture "$pf3553_head_sha" "$output" \
    BASE_SHA="$pf3553_base_sha" \
    PAPERSFLOW_PF3553_BASE_SURFACE_SHA256="$pf3553_base_surface_sha256" \
    PAPERSFLOW_PF3553_HEAD_SURFACE_SHA256="$pf3553_head_surface_sha256"
  status=$?
  set -e
  if (( status != 0 )); then
    echo 'Exact PF-3553 command-owner fixture failed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--filter ./packages/server --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./packages/server --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./packages/server --fail-if-no-match lint' "$command_log"
  assert_contains '--filter ./packages/server --fail-if-no-match check:core-imports' "$command_log"
  assert_contains 'build:server' "$command_log"
  assert_contains '--filter @mastra/server lint' "$command_log"
  assert_contains '--filter @mastra/server check:core-imports' "$command_log"
  assert_contains '--filter @mastra/server check:permissions' "$command_log"
  assert_contains '--filter @mastra/server generate:route-types' "$command_log"
  assert_contains '--filter @mastra/server generate:api-cli-route-metadata' "$command_log"
  assert_line_count 1 \
    '--filter ./stores/libsql --fail-if-no-match build:lib' \
    "$command_log"
  assert_line_count 1 \
    '--filter ./observability/mastra --fail-if-no-match build' \
    "$command_log"
  assert_line_count 1 \
    '--filter ./packages/mcp --fail-if-no-match build:lib' \
    "$command_log"
  assert_line_count 1 \
    '--dir server-adapters/fastify exec tsc-files --noEmit src/index.ts src/selected.ts src/__tests__/selected-import-closure.test.ts src/__tests__/selected-package-exports.test.ts src/__tests__/selected-routes.test.ts' \
    "$command_log"
  assert_line_count 1 \
    '--filter ./server-adapters/fastify --fail-if-no-match build' \
    "$command_log"
  assert_line_count 1 \
    '--filter ./server-adapters/fastify --fail-if-no-match lint' \
    "$command_log"
  assert_line_matches \
    '^--dir server-adapters/fastify exec vitest run --reporter=dot --reporter=json --outputFile\.json=' \
    "$command_log"
  for reviewed_server_test in \
    src/server/server-adapter/http-logging.test.ts \
    src/server/server-adapter/index.test.ts \
    src/server/server-adapter/selected-import-closure.test.ts \
    src/server/server-adapter/selected.test.ts; do
    assert_line_matches \
      "^--dir packages/server exec vitest run --reporter=dot --reporter=json --outputFile\\.json=.* ${reviewed_server_test}$" \
      "$command_log"
    assert_line_matches \
      "^OPENAI_API_KEY=[[:space:]]--dir packages/server exec vitest run --reporter=dot --reporter=json --outputFile\\.json=.* ${reviewed_server_test}$" \
      "$command_environment_log"
  done
  rm -rf -- \
    "$fixture_repo/packages/server/dist" \
    "$fixture_repo/server-adapters/fastify/dist"

  pf3553_lane_spoof_head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$pf3553_head_sha"
    node - <<'NODE'
const fs = require('node:fs');
const path = 'server-adapters/fastify/package.json';
const manifest = JSON.parse(fs.readFileSync(path, 'utf8'));
manifest.scripts.preinstall = 'untrusted-lifecycle';
fs.writeFileSync(path, `${JSON.stringify(manifest, null, 2)}\n`);
NODE
    git add server-adapters/fastify/package.json
    git commit -q -m 'spoof PF-3553 lane with lifecycle mutation'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/pf3553-lane-spoof-failure.log"
  set +e
  run_fixture "$pf3553_lane_spoof_head_sha" "$output" \
    BASE_SHA="$pf3553_base_sha" \
    PAPERSFLOW_PF3553_BASE_SURFACE_SHA256="$pf3553_base_surface_sha256" \
    PAPERSFLOW_PF3553_HEAD_SURFACE_SHA256="$pf3553_head_surface_sha256" \
    VALIDATION_LANE=pf3553-selected-route-exports
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Spoofed PF-3553 lane with changed lifecycle metadata unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-3553 selected-route export admission failed:' "$output"
  assert_contains 'server-adapters/fastify/package.json' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Spoofed PF-3553 lane executed PR-controlled package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi
  git -C "$fixture_repo" reset -q --hard "$base_sha"

  head_sha="$(
    cd "$fixture_repo"
    printf '%s\n' "export const route = 'head';" > packages/server/src/server/server-adapter/routes/index.ts
    printf '%s\n' 'export type RouteTypes = { source: "head" };' \
      'export type HarnessRoute = { source: "head" };' \
      'export type IndexOnlyRoute = { source: "head" };' \
      > client-sdks/client-js/src/route-types.generated.ts
    printf '%s\n' "export const routeMetadata = 'head';" > packages/cli/src/commands/api/route-metadata.generated.ts
    git add .
    git commit -q -m 'server route change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/server-success.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status != 0 )); then
    echo 'Server route command-owner fixture failed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--filter @mastra/server check:permissions' "$command_log"
  assert_contains '--filter @mastra/server generate:route-types' "$command_log"
  assert_contains '--filter @mastra/server generate:api-cli-route-metadata' "$command_log"
  assert_contains 'Client SDK route consumers accept generated route types.' "$output"
  assert_route_consumer_commands
  assert_contains 'src/server/server-adapter/schema-consistency.test.ts' "$command_log"
  assert_contains 'src/server/server-adapter/api-schema-manifest.test.ts' "$command_log"

  server_root_core_imports_base_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' '{"scripts":{"check:core-imports":"tsx scripts/check-core-imports.ts"}}' > package.json
    git add package.json
    git commit -q -m 'root owns the core import check'
    git rev-parse HEAD
  )"
  server_root_core_imports_head_sha="$(
    cd "$fixture_repo"
    printf '%s\n' "export const route = 'head';" > packages/server/src/server/server-adapter/routes/index.ts
    git add packages/server/src/server/server-adapter/routes/index.ts
    git commit -q -m 'server route change with root core import check'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/server-root-core-imports-success.log"
  run_fixture "$server_root_core_imports_head_sha" "$output" BASE_SHA="$server_root_core_imports_base_sha"
  assert_line_count 2 'run check:core-imports packages/server' "$command_log"
  assert_not_contains '--filter ./packages/server --fail-if-no-match check:core-imports' "$command_log"
  assert_not_contains '--filter @mastra/server check:core-imports' "$command_log"

  : > "$command_log"
  output="$test_root/server-root-core-imports-failure.log"
  set +e
  run_fixture "$server_root_core_imports_head_sha" "$output" \
    BASE_SHA="$server_root_core_imports_base_sha" MOCK_FAIL_CORE_IMPORTS=1
  status=$?
  set -e
  if (( status != 23 )); then
    echo 'Root core import check failure did not propagate its exit status.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_line_count 1 'run check:core-imports packages/server' "$command_log"
  assert_not_contains '--filter ./packages/server --fail-if-no-match check:core-imports' "$command_log"
  assert_not_contains '--filter @mastra/server check:core-imports' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' '{"scripts":{"build:lib":"true"}}' > packages/server/package.json
    git add .
    git commit -q -m 'change Server package scripts'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/server-package-manifest-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Changed Server package manifest unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/package.json' "$output"
  assert_contains 'require dedicated validation' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Changed Server package manifest fixture executed PR-controlled package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "export const permission = 'head';" \
      > packages/core/src/auth/ee/interfaces/permissions.generated.ts
    git add .
    git commit -q -m 'generated permissions only'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/generated-permissions-only.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'packages/server' "$output"
  assert_contains '--filter @mastra/server check:permissions' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    git mv \
      packages/core/src/auth/ee/interfaces/permissions.generated.ts \
      packages/core/src/auth/ee/interfaces/permissions-renamed.ts
    git commit -q -m 'rename generated permissions artifact'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/generated-permissions-rename.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'packages/server' "$output"
  assert_contains '--filter @mastra/server check:permissions' "$command_log"

  : > "$command_log"
  output="$test_root/permission-failure.log"
  set +e
  run_fixture "$head_sha" "$output" MOCK_FAIL_PERMISSIONS=1
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Permission freshness fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--filter @mastra/server check:permissions' "$command_log"

  : > "$command_log"
  output="$test_root/generated-failure.log"
  set +e
  run_fixture "$head_sha" "$output" MOCK_STALE_ROUTE_TYPES=1
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Stale generated route artifact fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Generated Server route artifacts are stale or missing from the pull request.' "$output"

  git -C "$fixture_repo" reset -q --hard "$head_sha"
  : > "$command_log"
  output="$test_root/cli-generated-failure.log"
  set +e
  run_fixture "$head_sha" "$output" MOCK_STALE_CLI_METADATA=1
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Stale generated CLI route metadata fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Generated Server route artifacts are stale or missing from the pull request.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export type RouteTypes = { source: "head" };' \
      'export type HarnessRoute = { source: "head" };' \
      'export type IndexOnlyRoute = { source: "head" };' \
      > client-sdks/client-js/src/route-types.generated.ts
    git add .
    git commit -q -m 'generated route types only'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/generated-route-types-only.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'packages/server' "$output"
  assert_contains '--filter @mastra/server generate:route-types' "$command_log"
  assert_contains '--filter @mastra/server generate:api-cli-route-metadata' "$command_log"
  assert_contains 'Client SDK route consumers accept generated route types.' "$output"
  assert_route_consumer_commands

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export type RouteTypes = { source: "head" };' \
      'export type HarnessRoute = { source: "head" };' \
      > client-sdks/client-js/src/route-types.generated.ts
    git add .
    git commit -q -m 'drop an index-only generated route export'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/generated-index-export-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Missing public generated route export unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Client SDK index references missing generated exports: IndexOnlyRoute' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "export const routeMetadata = 'head';" > packages/cli/src/commands/api/route-metadata.generated.ts
    git add .
    git commit -q -m 'generated CLI metadata only'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/generated-cli-metadata-only.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'packages/server' "$output"
  assert_contains '--filter @mastra/server generate:route-types' "$command_log"
  assert_contains '--filter @mastra/server generate:api-cli-route-metadata' "$command_log"
  assert_contains 'Client SDK route consumers accept generated route types.' "$output"
  assert_route_consumer_commands

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const routeMetadata = 42;' > packages/cli/src/commands/api/route-metadata.generated.ts
    git add .
    git commit -q -m 'incompatible generated CLI metadata type'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/generated-cli-metadata-type-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Incompatible generated CLI route metadata unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'TS2322' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    git rm -q client-sdks/client-js/src/route-types.generated.ts
    git commit -q -m 'delete generated route types'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/deleted-route-types.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Deleted generated route types fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server' "$output"
  assert_contains 'Generated Server route artifacts are stale or missing from the pull request.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import '@playwright/test';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test require Playwright'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-playwright-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Playwright-dependent favorites fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { z } from 'zod';" 'void z;' \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test use an approved external module'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-approved-external-success.log"
  run_fixture "$head_sha" "$output"
  assert_line_matches \
    '^--dir packages/server exec vitest run .* src/server/handlers/favorites\.integration\.test\.ts$' \
    "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { createOpenAI } from '@ai-sdk/openai';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test import AI SDK provider'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-ai-sdk-provider-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'AI SDK provider fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'module @ai-sdk/openai' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { run } from '@openai/agents';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test import scoped OpenAI agents SDK'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-openai-agents-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Scoped OpenAI agents fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'module @openai/agents' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { openai } from '@mastra/openai';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test import Mastra OpenAI provider'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-mastra-openai-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Mastra OpenAI provider fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'module @mastra/openai' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { dormantExternalFixture } from './dormant-external-helper';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make a dormant external helper newly reachable'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-dormant-external-helper-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Newly reachable dormant external helper unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { OpenAIVoice } from '@mastra/voice-openai';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test require a voice provider'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-voice-provider-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Voice-provider favorites fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "void import('./favorites-network-helper.js', { with: {} });" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    printf '%s\n' "import { createServer } from 'node:http';" \
      'export const networkFixture = createServer;' \
      > packages/server/src/server/handlers/favorites-network-helper.ts
    git add .
    git commit -q -m 'add unsafe dynamic import with options'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-dynamic-import-options-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unsafe dynamic import-with-options fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { createServer } from 'node:http2';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test require an HTTP2 server'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-http2-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'HTTP2-dependent favorites fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { networkFixture } from './favorites-network-helper.js';" \
      >> packages/server/src/server/handlers/favorites-helper.ts
    printf '%s\n' "import { createServer } from 'http';" \
      'export const networkFixture = createServer;' \
      > packages/server/src/server/handlers/favorites-network-helper.ts
    git add .
    git commit -q -m 'add transitive unsafe favorites helper'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-transitive-helper-runtime-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unsafe transitive favorites helper fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "// Documentation example only: import './not-a-real-module';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'add import example comment'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-comment-import-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains \
    'Running changed test file in full: packages/server/src/server/handlers/favorites.integration.test.ts' \
    "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { createServer } from 'http';" \
      'export const serverFixture = createServer;' \
      > packages/server/src/server/handlers/server-network-helper.ts
    printf '%s\n' "import { it } from 'vitest';" \
      "import { serverFixture } from './server-network-helper.js';" \
      "it('server helper', () => serverFixture);" \
      > packages/server/src/server/handlers/server-helper.test.ts
    git add .
    git commit -q -m 'add unsafe Server unit-test helper'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/server-unit-helper-runtime-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unsafe Server unit-test helper fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/server-helper.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { execSync } from 'child_process';" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'make favorites test execute a bare process import'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-bare-process-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Bare process import in favorites fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { createServer } from 'http';" \
      >> packages/server/src/server/handlers/favorites-helper.ts
    git add .
    git commit -q -m 'make imported favorites helper require a network primitive'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-helper-runtime-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unsafe imported favorites helper fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/favorites.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { GenericContainer } from 'testcontainers';" \
      "import { it } from 'vitest';" "it('container test', () => GenericContainer);" \
      > packages/server/src/server/handlers/container.test.ts
    git add .
    git commit -q -m 'add non-fork-safe Server unit test'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/server-unit-runtime-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unsafe Server unit-test fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/container.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'const providerApiKey = process.env.PROVIDER_API_KEY;' \
      >> packages/core/src/harness/v1/session.real-agent.e2e.test.ts
    git add .
    git commit -q -m 'make Harness test require provider credentials'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/harness-provider-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Provider-dependent Harness fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/core/src/harness/v1/session.real-agent.e2e.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const helperUpdate = true;' \
      >> packages/core/src/harness/v1/agent-helper.ts
    git add .
    git commit -q -m 'safe Harness runtime dependency change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/harness-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains \
    'Running changed test file in full: packages/core/src/harness/v1/session.real-agent.e2e.test.ts' \
    "$output"
  assert_contains 'src/harness/v1/session.real-agent.e2e.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('durable background update', () => {});" \
      >> packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts
    git add .
    git commit -q -m 'safe durable background E2E change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/durable-background-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains \
    'Running changed test file in full: packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts' \
    "$output"
  assert_contains 'src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'const providerApiKey = process.env.PROVIDER_API_KEY;' \
      >> packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts
    git add .
    git commit -q -m 'make durable background E2E require provider credentials'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/durable-background-provider-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Provider-dependent durable background fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    git rm -q packages/cli/src/commands/api/route-metadata.generated.ts
    git commit -q -m 'delete generated CLI metadata'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/deleted-cli-metadata.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Deleted generated CLI metadata fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server' "$output"
  assert_contains 'Generated Server route artifacts are stale or missing from the pull request.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('favorites update', () => {});" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'favorites integration change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/favorites-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains \
    'Running changed test file in full: packages/server/src/server/handlers/favorites.integration.test.ts' \
    "$output"
  assert_line_matches \
    '^--dir packages/server exec vitest run .* src/server/handlers/favorites\.integration\.test\.ts$' \
    "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('external update', () => {});" \
      >> packages/server/src/server/handlers/external.integration.test.ts
    git add .
    git commit -q -m 'unsupported integration change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/integration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Non-allowlisted integration fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/server/src/server/handlers/external.integration.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      'services:' \
      '  inngest-test:' \
      '    image: inngest/inngest:v1.34.0' \
      '    container_name: mastra-inngest-test' \
      '    command: inngest dev -p 4200 -u http://host.docker.internal:4201/inngest/api --poll-interval=1' \
      '    ports:' \
      "      - '4200:4200'" \
      '    extra_hosts:' \
      "      - 'host.docker.internal:host-gateway'" \
      > workflows/inngest/docker-compose.yaml
    printf '%s\n' \
      'export const INNGEST_PORT = 4200;' \
      'export const HANDLER_PORT = 4201;' \
      > workflows/inngest/src/__tests__/adapters/_utils.ts
    printf '%s\n' \
      "import { it } from 'vitest';" \
      'const createLocalTestEndpoints = (ports: unknown) => ports;' \
      'const LOCAL_TEST_ENDPOINTS = createLocalTestEndpoints({ inngestPort: 4200, handlerPort: 4201 });' \
      "it('fixed self-hosting topology', () => LOCAL_TEST_ENDPOINTS);" \
      > workflows/inngest/src/index.test.ts
    git add .
    git commit -q -m 'paired Inngest self-hosting topology change'
    git rev-parse HEAD
  )"
  inngest_trio_head_sha="$head_sha"
  fixture_inngest_test_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:workflows/inngest/src/index.test.ts")"
  fixture_inngest_test_sha="$(git -C "$fixture_repo" show "$head_sha:workflows/inngest/src/index.test.ts" | sha256sum | awk '{print $1}')"
  fixture_inngest_compose_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:workflows/inngest/docker-compose.yaml")"
  fixture_inngest_compose_sha="$(git -C "$fixture_repo" show "$head_sha:workflows/inngest/docker-compose.yaml" | sha256sum | awk '{print $1}')"
  fixture_inngest_adapter_blob="$(git -C "$fixture_repo" rev-parse "$head_sha:workflows/inngest/src/__tests__/adapters/_utils.ts")"
  fixture_inngest_adapter_sha="$(git -C "$fixture_repo" show "$head_sha:workflows/inngest/src/__tests__/adapters/_utils.ts" | sha256sum | awk '{print $1}')"
  : > "$command_log"
  : > "$docker_log"
  : > "$service_log"
  output="$test_root/inngest-paired-topology-success.log"
  run_fixture "$head_sha" "$output" \
    PAPERSFLOW_PF2042_INNGEST_TEST_BLOB="$fixture_inngest_test_blob" \
    PAPERSFLOW_PF2042_INNGEST_TEST_SHA256="$fixture_inngest_test_sha" \
    PAPERSFLOW_PF2042_INNGEST_COMPOSE_BLOB="$fixture_inngest_compose_blob" \
    PAPERSFLOW_PF2042_INNGEST_COMPOSE_SHA256="$fixture_inngest_compose_sha" \
    PAPERSFLOW_PF2042_INNGEST_ADAPTER_BLOB="$fixture_inngest_adapter_blob" \
    PAPERSFLOW_PF2042_INNGEST_ADAPTER_SHA256="$fixture_inngest_adapter_sha"
  assert_contains 'compose -f workflows/inngest/docker-compose.yaml config --quiet' "$docker_log"
  assert_contains 'PF-2042 exact Inngest test/Compose/adapter trio: deferring the package-wide typecheck and build baseline to PF-2051.' "$output"
  assert_contains 'exec oxlint workflows/inngest/src/index.test.ts workflows/inngest/src/__tests__/adapters/_utils.ts' "$command_log"
  assert_contains '--filter ./packages/deployer --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/libsql --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./observability/mastra --fail-if-no-match build' "$command_log"
  assert_contains 'inngest-dev-server 127.0.0.1:4200' "$service_log"
  assert_not_contains '--filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_not_contains '--filter ./workflows/inngest --fail-if-no-match build' "$command_log"
  assert_not_contains '--filter ./workflows/inngest --fail-if-no-match lint' "$command_log"
  assert_contains '--dir workflows/inngest exec vitest run --reporter=dot --reporter=json' "$command_log"
  assert_contains 'src/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$inngest_trio_head_sha"
    printf '%s\n' \
      'services:' \
      '  inngest-test:' \
      '    image: inngest/inngest:v1.34.0@sha256:fixture' \
      '    network_mode: host' \
      '    command: inngest dev -p 4200 -u http://127.0.0.1:4201/inngest/api --poll-interval=1' \
      > workflows/inngest/docker-compose.yaml
    printf '%s\n' \
      'export const INNGEST_PORT = 4200;' \
      'export const HANDLER_PORT = 4201;' \
      'export const ADAPTER_TEST_ENDPOINTS = Object.freeze({ clientBaseUrl: "http://localhost:4200" });' \
      > workflows/inngest/src/__tests__/adapters/_utils.ts
    printf '%s\n' \
      "import { it } from 'vitest';" \
      "import { InngestTestRuntimeManager } from './__tests__/inngest-test-runtime';" \
      'const runtime = new InngestTestRuntimeManager();' \
      "it('manager-owned live inngest', () => runtime);" \
      > workflows/inngest/src/index.test.ts
    printf '%s\n' \
      'export class InngestTestRuntimeManager {' \
      '  stop() { return Promise.resolve(); }' \
      '}' \
      > workflows/inngest/src/__tests__/inngest-test-runtime.ts
    printf '%s\n' \
      "import { it } from 'vitest';" \
      "import { InngestTestRuntimeManager } from './inngest-test-runtime';" \
      "it('owns one pinned Docker lifecycle', () => new InngestTestRuntimeManager());" \
      > workflows/inngest/src/__tests__/inngest-test-runtime.test.ts
    node - <<'NODE'
const fs = require('node:fs');

const manifestPath = 'workflows/inngest/package.json';
const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
delete manifest.scripts['test:docker'];
fs.writeFileSync(manifestPath, `${JSON.stringify(manifest)}\n`);

const workflowPath = '.github/workflows/papersflow-fork-pr.yml';
let workflow = fs.readFileSync(workflowPath, 'utf8');
for (const name of [
  'Start pinned Inngest dev server when index suite is owned',
  'Stop pinned Inngest dev server',
]) {
  const marker = `\n      - name: ${name}\n`;
  const start = workflow.indexOf(marker);
  const nextStep = workflow.indexOf('\n      - name: ', start + marker.length);
  workflow = workflow.slice(0, start) + (nextStep < 0 ? '' : workflow.slice(nextStep));
}
fs.writeFileSync(workflowPath, workflow);
NODE
    git add \
      .github/workflows/papersflow-fork-pr.yml \
      workflows/inngest/docker-compose.yaml \
      workflows/inngest/package.json \
      workflows/inngest/src/__tests__/adapters/_utils.ts \
      workflows/inngest/src/__tests__/inngest-test-runtime.test.ts \
      workflows/inngest/src/__tests__/inngest-test-runtime.ts \
      workflows/inngest/src/index.test.ts
    git commit -q -m 'move Inngest lifecycle under one runtime manager'
    git rev-parse HEAD
  )"
  inngest_pf2050_head_sha="$head_sha"
  : > "$command_log"
  : > "$docker_log"
  : > "$service_log"
  output="$test_root/inngest-pf2050-manager-success.log"
  run_fixture "$inngest_pf2050_head_sha" "$output"
  assert_contains 'compose -f workflows/inngest/docker-compose.yaml config --quiet' "$docker_log"
  assert_not_contains \
    'PF-2042 exact Inngest test/Compose/adapter trio: deferring the package-wide typecheck and build baseline to PF-2051.' \
    "$output"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match build' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match lint' "$command_log"
  assert_contains '--dir workflows/inngest exec vitest run --reporter=dot --reporter=json' "$command_log"
  assert_contains 'src/index.test.ts' "$command_log"
  assert_contains 'src/__tests__/inngest-test-runtime.test.ts' "$command_log"
  assert_contains \
    'PF-2050 Inngest runtime manager owns pinned Docker startup, readiness, and cleanup for the live index suite.' \
    "$output"
  assert_not_contains 'inngest-dev-server 127.0.0.1:4200' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$inngest_pf2050_head_sha"
    printf '%s\n' 'export const managerRevision = 2;' \
      >> workflows/inngest/src/__tests__/inngest-test-runtime.ts
    git add workflows/inngest/src/__tests__/inngest-test-runtime.ts
    git commit -q -m 'update owned Inngest runtime manager'
    git rev-parse HEAD
  )"
  inngest_manager_followup_head_sha="$head_sha"
  : > "$command_log"
  : > "$docker_log"
  : > "$service_log"
  output="$test_root/inngest-manager-followup-success.log"
  run_fixture "$inngest_manager_followup_head_sha" "$output" BASE_SHA="$inngest_pf2050_head_sha"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match build' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match lint' "$command_log"
  assert_contains 'src/__tests__/inngest-test-runtime.test.ts' "$command_log"
  assert_not_contains 'src/index.test.ts' "$command_log"
  assert_not_contains 'inngest-dev-server 127.0.0.1:4200' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$inngest_pf2050_head_sha"
    printf '%s\n' '# unrelated workflow mutation' \
      >> .github/workflows/papersflow-fork-pr.yml
    git add .github/workflows/papersflow-fork-pr.yml
    git commit -q -m 'mutate unrelated workflow content'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-pf2050-unrelated-workflow-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'PF-2050 unrelated workflow mutation unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-2050 workflow may only remove the two legacy Inngest lifecycle steps.' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'PF-2050 unrelated workflow mutation executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$inngest_pf2050_head_sha"
    printf '%s\n' \
      '      # duplicate owner: docker run --detach --name mastra-inngest-test' \
      '      # MASTRA_INNGEST_TEST_DOCKER=1' \
      >> .github/workflows/papersflow-fork-pr.yml
    git add .github/workflows/papersflow-fork-pr.yml
    git commit -q -m 'reintroduce duplicate Inngest workflow owner'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-pf2050-duplicate-owner-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'PF-2050 duplicate workflow owner unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-2050 workflow retained duplicate Inngest lifecycle ownership' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'PF-2050 duplicate workflow owner executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  git -C "$fixture_repo" reset -q --hard "$inngest_trio_head_sha"
  head_sha="$inngest_trio_head_sha"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-invalid-compose-failure.log"
  set +e
  run_fixture "$head_sha" "$output" \
    PAPERSFLOW_PF2042_INNGEST_TEST_BLOB="$fixture_inngest_test_blob" \
    PAPERSFLOW_PF2042_INNGEST_TEST_SHA256="$fixture_inngest_test_sha" \
    PAPERSFLOW_PF2042_INNGEST_COMPOSE_BLOB="$fixture_inngest_compose_blob" \
    PAPERSFLOW_PF2042_INNGEST_COMPOSE_SHA256="$fixture_inngest_compose_sha" \
    PAPERSFLOW_PF2042_INNGEST_ADAPTER_BLOB="$fixture_inngest_adapter_blob" \
    PAPERSFLOW_PF2042_INNGEST_ADAPTER_SHA256="$fixture_inngest_adapter_sha" \
    MOCK_DOCKER_FAIL=1
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Invalid Inngest Compose fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'compose -f workflows/inngest/docker-compose.yaml config --quiet' "$docker_log"
  if [[ -s "$command_log" ]]; then
    echo 'Invalid Inngest Compose fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$inngest_trio_head_sha"
    sed -i \
      -e 's/dev -p 4200/dev -p 43123/' \
      -e "s/'4200:4200'/'43123:43123'/" \
      workflows/inngest/docker-compose.yaml
    git add .
    git commit -q -m 'misalign reviewed Inngest topology'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-misaligned-topology-failure.log"
  set +e
  run_fixture "$head_sha" "$output" \
    PAPERSFLOW_PF2042_INNGEST_TEST_BLOB="$fixture_inngest_test_blob" \
    PAPERSFLOW_PF2042_INNGEST_TEST_SHA256="$fixture_inngest_test_sha" \
    PAPERSFLOW_PF2042_INNGEST_COMPOSE_BLOB="$fixture_inngest_compose_blob" \
    PAPERSFLOW_PF2042_INNGEST_COMPOSE_SHA256="$fixture_inngest_compose_sha" \
    PAPERSFLOW_PF2042_INNGEST_ADAPTER_BLOB="$fixture_inngest_adapter_blob" \
    PAPERSFLOW_PF2042_INNGEST_ADAPTER_SHA256="$fixture_inngest_adapter_sha"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Misaligned PF-2042 Inngest topology unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Reviewed regular-file content mismatch: workflows/inngest/docker-compose.yaml' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'Misaligned PF-2042 Inngest topology executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' '    ports:' "      - '43123:43123'" \
      >> workflows/inngest/docker-compose.yaml
    git add .
    git commit -q -m 'unpaired Inngest Compose change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  : > "$service_log"
  output="$test_root/inngest-unpaired-compose-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unpaired Inngest Compose fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'self-hosting Inngest test, Compose topology, and adapter launcher must change together' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'Unpaired Inngest Compose fixture executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('ordinary index regression', () => {});" \
      >> workflows/inngest/src/index.test.ts
    git add .
    git commit -q -m 'ordinary Inngest index test change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  : > "$service_log"
  output="$test_root/inngest-index-test-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'compose -f workflows/inngest/docker-compose.yaml config --quiet' "$docker_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match build' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match lint' "$command_log"
  assert_contains 'src/index.test.ts' "$command_log"
  assert_contains 'inngest-dev-server 127.0.0.1:4200' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const adapterHandlerPort = 43124;' \
      >> workflows/inngest/src/__tests__/adapters/_utils.ts
    git add .
    git commit -q -m 'unpaired Inngest adapter launcher change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-unpaired-adapter-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unpaired Inngest adapter launcher fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'self-hosting Inngest test, Compose topology, and adapter launcher must change together' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'Unpaired Inngest adapter launcher fixture executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const atomicResumeConformance = "head";' \
      > stores/_test-utils/src/domains/workflows/atomic-resume.ts
    printf '%s\n' "export { atomicResumeConformance } from './domains/workflows/atomic-resume';" \
      'export const atomicResumeExport = "head";' \
      > stores/_test-utils/src/index.ts
    printf '%s\n' "it('libsql atomic resume head', () => {});" \
      >> stores/libsql/src/storage/domains/workflows/atomic-resume.test.ts
    printf '%s\n' "it('pg atomic resume head', () => {});" \
      >> stores/pg/src/storage/domains/workflows/atomic-resume.test.ts
    git add .
    git commit -q -m 'exercise atomic resume conformance adapters'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/atomic-resume-conformance-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--filter ./stores/libsql --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/pg --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_line_count 1 '--filter ./stores/pg --fail-if-no-match build:lib' "$command_log"
  assert_contains 'src/storage/domains/workflows/atomic-resume.test.ts' "$command_log"
  assert_contains 'postgres 127.0.0.1:5434' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const observationalMemoryConformance = "head";' \
      > stores/_test-utils/src/domains/memory/observational-memory.ts
    printf '%s\n' 'export const atomicResumeConformance = "with-observational-memory";' \
      > stores/_test-utils/src/domains/workflows/atomic-resume.ts
    git add .
    git commit -q -m 'exercise shared observational memory conformance'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/observational-memory-conformance-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  # PF-6182: the shared contract runs from the in-memory and libSQL suites.
  assert_contains 'stores/_test-utils/src/index.test.ts' "$output"
  assert_contains 'stores/libsql/src/storage/index.test.ts' "$output"

  # A changed _test-utils test alongside the helper does not stand in for the
  # helper's owner suites.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const observationalMemoryConformance = "with-test";' \
      > stores/_test-utils/src/domains/memory/observational-memory.ts
    printf '%s\n' "it('in-memory suite edit', () => {});" \
      >> stores/_test-utils/src/index.test.ts
    git add .
    git commit -q -m 'observational memory helper with a changed shared test'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/observational-memory-with-test-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'stores/libsql/src/storage/index.test.ts' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import '/src/storage/domains/memory/row-number-performance.test.ts';" \
      >> stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git add .
    git commit -q -m 'reject PostgreSQL unit imports of performance suite'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unit-hostile-import-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Hostile PostgreSQL unit import fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Unsupported fork-test runtime surface for stores/pg/src/storage/performance-indexes/performance-indexes.test.ts:' \
    "$output"
  assert_contains \
    'unreviewed external module /src/storage/domains/memory/row-number-performance.test.ts' \
    "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log" || [[ -s "$service_log" ]]; then
    echo 'Hostile PostgreSQL unit import reached a test runner or service probe.' >&2
    cat "$command_log" "$service_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('pg performance index head', () => {});" \
      >> stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    printf '%s\n' "it('pg external schema head', () => {});" \
      >> stores/pg/src/storage/db/external-schema.integration.test.ts
    git add .
    git commit -q -m 'exercise PostgreSQL performance and external schema routes'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-performance-and-external-schema-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--filter ./stores/pg --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/pg --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/pg --fail-if-no-match lint' "$command_log"
  assert_line_matches \
    '^--dir stores/pg exec vitest run --config \.pf4243-vitest\.perf\.config\.[^ ]+\.ts --reporter=dot --reporter=json .*src/storage/performance-indexes/performance-indexes\.test\.ts$' \
    "$command_log"
  assert_line_matches \
    '^--dir stores/pg exec vitest run --reporter=dot --reporter=json .*src/storage/db/external-schema\.integration\.test\.ts$' \
    "$command_log"
  assert_contains 'postgres 127.0.0.1:5434' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const pgConstraintHelper = "head";' \
      > stores/pg/src/storage/db/constraint-utils.ts
    git add .
    git commit -q -m 'exercise PostgreSQL unit dependency admission'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unit-helper-dependency-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--filter ./stores/pg --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/pg --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/pg --fail-if-no-match lint' "$command_log"
  assert_line_matches \
    '^--dir stores/pg exec vitest run --config \.pf4243-vitest\.perf\.config\.[^ ]+\.ts --reporter=dot --reporter=json .*src/storage/performance-indexes/performance-indexes\.test\.ts$' \
    "$command_log"
  assert_contains 'postgres 127.0.0.1:5434' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { defineConfig } from 'vitest/config';" \
      'export default defineConfig({ test: { pool: "forks" } });' \
      > stores/pg/vitest.perf.config.ts
    git add stores/pg/vitest.perf.config.ts
    git commit -q -m 'exercise PostgreSQL unit config selection'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unit-config-only-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_line_matches \
    '^--dir stores/pg exec vitest run --config \.pf4243-vitest\.perf\.config\.[^ ]+\.ts --reporter=dot --reporter=json .*src/storage/performance-indexes/performance-indexes\.test\.ts$' \
    "$command_log"
  assert_line_match_count 1 \
    '^--dir stores/pg exec vitest run --config \.pf4243-vitest\.perf\.config\.[^ ]+\.ts --reporter=dot --reporter=json .*src/storage/performance-indexes/performance-indexes\.test\.ts$' \
    "$command_log"
  assert_line_match_count 0 'pooler|row-number-performance|performance-indexes\.integration' "$command_log"
  assert_contains 'postgres 127.0.0.1:5434' "$service_log"

  actual_config_base_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    cat "$VALIDATOR_REPOSITORY_ROOT/stores/pg/vitest.perf.config.ts" \
      > stores/pg/vitest.perf.config.ts
    printf '%s\n' "import { it } from 'vitest';" \
      "it('unscreened performance-index payload must never run', () => { throw new Error('unscreened payload executed'); });" \
      > stores/pg/src/storage/performance-indexes/performance-indexes.test.ts.payload.ts
    git add stores/pg/vitest.perf.config.ts
    git add stores/pg/src/storage/performance-indexes/performance-indexes.test.ts.payload.ts
    git commit -q -m 'prepare actual PostgreSQL performance config fixture'
    git rev-parse HEAD
  )"
  head_sha="$(
    cd "$fixture_repo"
    printf '%s\n' "it('pg actual performance config head', () => {});" \
      >> stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git add stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git commit -q -m 'exercise actual PostgreSQL performance config'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$config_log"
  : > "$service_log"
  output="$test_root/pg-unit-actual-config-success.log"
  if ! run_fixture "$head_sha" "$output" BASE_SHA="$actual_config_base_sha"; then
    cat "$output" >&2
    exit 1
  fi
  assert_line_match_count 1 \
    '^--dir stores/pg exec vitest run --config \.pf4243-vitest\.perf\.config\.[^ ]+\.ts --reporter=dot --reporter=json .*src/storage/performance-indexes/performance-indexes\.test\.ts$' \
    "$command_log"
  assert_contains "include: ['src/storage/performance-indexes/performance-indexes.test.ts']" "$config_log"
  assert_not_contains 'performance-indexes.test.ts.payload.ts' "$config_log"
  if [[ -n "$(find "$fixture_repo/stores/pg" -maxdepth 1 -type f -name '.pf4243-vitest.perf.config.*.ts' -print -quit)" ]]; then
    echo 'Trusted PostgreSQL Vitest wrapper was not cleaned up after the unit run.' >&2
    find "$fixture_repo/stores/pg" -maxdepth 1 -type f -name '.pf4243-vitest.perf.config.*.ts' -print >&2
    exit 1
  fi
  assert_contains 'postgres 127.0.0.1:5434' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$actual_config_base_sha"
    printf '%s\n' "it('pg generated config mktemp failure', () => {});" \
      >> stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git add stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git commit -q -m 'fail closed when PostgreSQL wrapper creation fails'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$config_log"
  : > "$service_log"
  output="$test_root/pg-unit-generated-config-mktemp-failure.log"
  set +e
  run_fixture "$head_sha" "$output" BASE_SHA="$actual_config_base_sha" MOCK_FAIL_PF4243_CONFIG_MKTEMP=1
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'PostgreSQL generated-config mktemp failure unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Unable to create trusted PostgreSQL Vitest config; failing closed.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log"; then
    echo 'PostgreSQL generated-config mktemp failure reached a test runner.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$actual_config_base_sha"
    printf '%s\n' \
      "import { defineConfig } from 'vitest/config';" \
      'export default defineConfig({});' \
      > stores/pg/vitest.perf.config.ts
    printf '%s\n' "it('pg missing config test block', () => {});" \
      >> stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git add .
    git commit -q -m 'reject PostgreSQL config without test block'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unit-missing-config-test-failure.log"
  set +e
  run_fixture "$head_sha" "$output" BASE_SHA="$actual_config_base_sha"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'PostgreSQL config without test block unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'config test is not a direct object' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log" || [[ -s "$service_log" ]]; then
    echo 'PostgreSQL config without test block reached a test runner or service probe.' >&2
    cat "$command_log" "$service_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "fetch('https://invalid.example/pf4243-config-helper-hostile');" \
      > stores/pg/vitest.perf.config-helper.ts
    printf '%s\n' "it('pg performance index helper head', () => {});" \
      >> stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git add .
    git commit -q -m 'reject hostile PostgreSQL config helper'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unit-config-helper-hostile-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Hostile PostgreSQL unit config helper fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Unsupported fork-test runtime surface for stores/pg/vitest.perf.config.ts:' \
    "$output"
  assert_contains 'stores/pg/vitest.perf.config-helper.ts: fetch()' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log" || [[ -s "$service_log" ]]; then
    echo 'Hostile PostgreSQL unit config helper reached a test runner or service probe.' >&2
    cat "$command_log" "$service_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "fetch('https://invalid.example/pf4243-config-hostile');" \
      >> stores/pg/vitest.perf.config.ts
    git add stores/pg/vitest.perf.config.ts
    git commit -q -m 'reject hostile PostgreSQL unit config'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unit-config-hostile-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Hostile PostgreSQL unit config fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Unsupported fork-test runtime surface for stores/pg/vitest.perf.config.ts:' \
    "$output"
  assert_contains 'stores/pg/vitest.perf.config.ts: fetch()' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log" || [[ -s "$service_log" ]]; then
    echo 'Hostile PostgreSQL unit config reached a test runner or service probe.' >&2
    cat "$command_log" "$service_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { defineConfig } from 'vitest/config';" \
      "const loaderKey = 'setup' + 'Files';" \
      'const hooks = {};' \
        "export default defineConfig({ test: { globalSetup: ['./global-setup.ts'], runner: ['./runner.ts'], [loaderKey]: ['./setup.ts'], ...hooks } });" \
      > stores/pg/vitest.perf.config.ts
    printf '%s\n' "it('pg performance index loader hook', () => {});" \
      >> stores/pg/src/storage/performance-indexes/performance-indexes.test.ts
    git add .
    git commit -q -m 'reject PostgreSQL config loader hooks'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unit-config-loader-hook-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'PostgreSQL config loader-hook fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Unsupported fork-test runtime surface for stores/pg/vitest.perf.config.ts:' \
    "$output"
  assert_contains 'config test field globalSetup is unsupported' "$output"
  assert_contains 'config test field runner is unsupported' "$output"
  assert_contains 'config test computed properties are unsupported' "$output"
  assert_contains 'config test object spread is unsupported' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log" || [[ -s "$service_log" ]]; then
    echo 'PostgreSQL config loader-hook fixture reached a test runner or service probe.' >&2
    cat "$command_log" "$service_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('pg performance integration head', () => {});" \
      > stores/pg/src/storage/performance-indexes/performance-indexes.integration.test.ts
    printf '%s\n' "it('pg row-number performance head', () => {});" \
      > stores/pg/src/storage/domains/memory/row-number-performance.test.ts
    printf '%s\n' "it('pg pooler performance head', () => {});" \
      > stores/pg/src/storage/pooler-init.pooler.test.ts
    git add .
    git commit -q -m 'reject unowned PostgreSQL performance suites'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/pg-unowned-performance-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unowned PostgreSQL performance fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'stores/pg/src/storage/performance-indexes/performance-indexes.integration.test.ts' "$output"
  assert_contains 'stores/pg/src/storage/domains/memory/row-number-performance.test.ts' "$output"
  assert_contains 'stores/pg/src/storage/pooler-init.pooler.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log" || [[ -s "$service_log" ]]; then
    echo 'Unowned PostgreSQL performance fixture reached a test runner or service probe.' >&2
    cat "$command_log" "$service_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const resumeOperation = "head";' \
      > workflows/inngest/src/resume-operation.ts
    printf '%s\n' "it('create run contract head', () => {});" \
      >> workflows/inngest/src/create-run-contract.test.ts
    git add .
    git commit -q -m 'exercise owned Inngest resume operation'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-resume-operation-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'workflows/inngest/src/lifecycle-execution.test.ts' "$output"
  assert_contains 'workflows/inngest/src/resume-async.test.ts' "$output"
  assert_contains 'src/create-run-contract.test.ts' "$command_log"
  assert_contains 'src/lifecycle-execution.test.ts' "$command_log"
  assert_contains 'src/resume-async.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const inngest = "processor-traits-head";' \
      > workflows/inngest/src/index.ts
    git add .
    git commit -q -m 'exercise Inngest processor trait clone contract'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-index-contract-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'workflows/inngest/src/create-run-contract.test.ts' "$output"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains 'src/create-run-contract.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const temporalWorkflow = "transient-boundary-head";' \
      > workflows/temporal/src/workflow.ts
    git add .
    git commit -q -m 'exercise Temporal transient boundary contract'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/temporal-workflow-contract-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'workflows/temporal/src/workflow.test.ts' "$output"
  assert_contains '--filter ./workflows/temporal --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./workflows/temporal --fail-if-no-match build' "$command_log"
  assert_contains '--filter ./workflows/temporal --fail-if-no-match lint' "$command_log"
  assert_contains 'src/workflow.test.ts' "$command_log"
  temporal_build_line="$(
    awk -v command='--filter ./workflows/temporal --fail-if-no-match build' \
      '$0 == command { print NR; exit }' "$command_log"
  )"
  temporal_typecheck_line="$(
    awk -v command='--filter ./workflows/temporal --fail-if-no-match exec tsc --noEmit' \
      '$0 == command { print NR; exit }' "$command_log"
  )"
  if [[ -z "$temporal_build_line" || -z "$temporal_typecheck_line" ]] ||
    (( temporal_build_line >= temporal_typecheck_line )); then
    echo 'Temporal validation must build its self-imported dist types before typechecking a clean checkout.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const unreviewedTemporalSource = true;' \
      > workflows/temporal/src/unreviewed.ts
    git add .
    git commit -q -m 'add unreviewed Temporal source'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/temporal-unknown-source-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown Temporal source fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'workflows/temporal/src/unreviewed.ts' "$output"
  assert_contains 'outside the PF-2044 owned source-and-test maps' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown Temporal source fixture executed validation commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  # PF-7547: Schema Compat is an owned workspace. Every edit gets the package
  # build, typecheck, and lint plus each changed test file. The createSuite
  # helper and the compat layers it drives queue the seven non-e2e suites that
  # call it; the whole package suite never runs, and a live-provider e2e suite
  # still fails closed before any test runs.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const openaiCompat = "itemless-array";' \
      > packages/schema-compat/src/provider-compats/openai.ts
    printf '%s\n' "import { it } from 'vitest';" "it('openai itemless array', () => {});" \
      > packages/schema-compat/src/provider-compats/openai.test.ts
    git add .
    git commit -q -m 'exercise Schema Compat owned workspace'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/schema-compat-owned-workspace-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_not_contains 'do not have an owned fork-safe validation target' "$output"
  assert_contains 'Running changed test file in full: packages/schema-compat/src/provider-compats/openai.test.ts' "$output"
  assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match build' "$command_log"
  assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match lint' "$command_log"
  assert_line_matches \
    '^--dir packages/schema-compat exec vitest run --reporter=dot --reporter=json --outputFile\.json=[^ ]+ src/provider-compats/openai\.test\.ts$' \
    "$command_log"
  assert_line_match_count 7 '^--dir packages/schema-compat exec vitest run ' "$command_log"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  # Listed once as forced and once among the changed test files to run.
  assert_line_count 2 'packages/schema-compat/src/provider-compats/anthropic.test.ts' "$output"

  for schema_compat_mapped_source in test-suite anthropic; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$base_sha"
      printf '%s\n' "export const changedCompatSource = '${schema_compat_mapped_source}';" \
        > "packages/schema-compat/src/provider-compats/${schema_compat_mapped_source}.ts"
      git add .
      git commit -q -m "exercise Schema Compat ${schema_compat_mapped_source} source-only change"
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/schema-compat-${schema_compat_mapped_source}-forced-success.log"
    if ! run_fixture "$head_sha" "$output"; then
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
    assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match build' "$command_log"
    assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match exec tsc --noEmit' "$command_log"
    assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match lint' "$command_log"
    for schema_compat_suite in \
      anthropic deepseek google groq meta openai-reasoning openai; do
      assert_contains \
        "Running changed test file in full: packages/schema-compat/src/provider-compats/${schema_compat_suite}.test.ts" \
        "$output"
      assert_line_match_count 1 \
        "^--dir packages/schema-compat exec vitest run --reporter=dot --reporter=json --outputFile\\.json=[^ ]+ src/provider-compats/${schema_compat_suite}\\.test\\.ts\$" \
        "$command_log"
    done
    assert_line_match_count 7 '^--dir packages/schema-compat exec vitest run ' "$command_log"
    assert_not_contains 'e2e.test.ts' "$command_log"
  done

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const schemaCompatUtils = "unmapped";' \
      > packages/schema-compat/src/utils.ts
    git add .
    git commit -q -m 'exercise Schema Compat unmapped source-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/schema-compat-source-only-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'No changed test files detected. Build and type checks completed.' "$output"
  assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match build' "$command_log"
  assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match lint' "$command_log"
  assert_not_contains '--dir packages/schema-compat exec vitest run' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { it } from 'vitest';" "it('openai live compat snapshot', () => {});" \
      > packages/schema-compat/src/provider-compats/openai.e2e.test.ts
    git add .
    git commit -q -m 'edit Schema Compat live-provider suite'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/schema-compat-e2e-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Schema Compat live-provider e2e fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'require a dedicated fork-safe workflow or suite-specific infrastructure' "$output"
  assert_contains 'packages/schema-compat/src/provider-compats/openai.e2e.test.ts' "$output"
  assert_not_contains '--dir packages/schema-compat exec vitest run' "$command_log"

  # PF-7885: Editor is an owned workspace. Every edit builds the package with
  # its workspace dependency graph, compiles and lints only the changed Editor
  # files that exist at the head (the package-wide typecheck is broken on the
  # base), and runs each changed unit test file. The LibSQL integration suite
  # still fails closed before any test runs.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const composioProvider = "approval-catalog";' \
      > packages/editor/src/providers/composio.ts
    printf '%s\n' "import { it } from 'vitest';" "it('composio approval catalog', () => {});" \
      > packages/editor/src/providers/composio.test.ts
    git add .
    git commit -q -m 'exercise Editor owned workspace'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/editor-owned-workspace-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_not_contains 'do not have an owned fork-safe validation target' "$output"
  assert_contains 'Running changed test file in full: packages/editor/src/providers/composio.test.ts' "$output"
  assert_line_count 1 'turbo build --filter ./packages/editor' "$command_log"
  assert_line_count 1 \
    '--dir packages/editor exec tsc-files --noEmit src/providers/composio.test.ts src/providers/composio.ts' \
    "$command_log"
  assert_line_count 1 \
    'exec oxlint --no-error-on-unmatched-pattern packages/editor/src/providers/composio.test.ts packages/editor/src/providers/composio.ts' \
    "$command_log"
  assert_line_matches \
    '^--dir packages/editor exec vitest run --reporter=dot --reporter=json --outputFile\.json=[^ ]+ src/providers/composio\.test\.ts$' \
    "$command_log"
  assert_line_match_count 1 '^--dir packages/editor exec vitest run ' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const composioEntry = "approval-catalog";' > packages/editor/src/composio.ts
    git rm -q packages/editor/src/retired-helper.ts
    git add .
    git commit -q -m 'exercise Editor source-only change with a deletion'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/editor-source-only-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'No changed test files detected. Build and type checks completed.' "$output"
  assert_line_count 1 'turbo build --filter ./packages/editor' "$command_log"
  # The deleted file never reaches the compiler or the linter.
  assert_line_count 1 '--dir packages/editor exec tsc-files --noEmit src/composio.ts' "$command_log"
  assert_line_count 1 \
    'exec oxlint --no-error-on-unmatched-pattern packages/editor/src/composio.ts' \
    "$command_log"
  assert_not_contains 'retired-helper' "$command_log"
  assert_not_contains '--dir packages/editor exec vitest run' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { it } from 'vitest';" "it('editor libsql round trip', () => {});" \
      > packages/editor/src/editor-libsql.integration.test.ts
    git add .
    git commit -q -m 'edit Editor LibSQL integration suite'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/editor-integration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Editor LibSQL integration fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'require a dedicated fork-safe workflow or suite-specific infrastructure' "$output"
  assert_contains 'packages/editor/src/editor-libsql.integration.test.ts' "$output"
  assert_not_contains '--dir packages/editor exec vitest run' "$command_log"

  # PF-8105: the QuickJS Code Mode transport is an owned workspace. It builds,
  # typechecks and lints as a package, and each changed test file runs.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const quickJsTransport = "transpile-hook";' \
      > code-mode/quickjs/src/transport.ts
    printf '%s\n' "import { it } from 'vitest';" "it('quickjs transpile hook', () => {});" \
      > code-mode/quickjs/src/transport.test.ts
    git add .
    git commit -q -m 'exercise QuickJS owned workspace'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/quickjs-owned-workspace-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_not_contains 'do not have an owned fork-safe validation target' "$output"
  assert_contains 'Running changed test file in full: code-mode/quickjs/src/transport.test.ts' "$output"
  assert_line_count 1 '--filter ./code-mode/quickjs --fail-if-no-match build' "$command_log"
  assert_line_count 1 '--filter ./code-mode/quickjs --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_line_count 1 '--filter ./code-mode/quickjs --fail-if-no-match lint' "$command_log"
  assert_line_matches \
    '^--dir code-mode/quickjs exec vitest run --reporter=dot --reporter=json --outputFile\.json=[^ ]+ src/transport\.test\.ts$' \
    "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' '{"scripts":{"build":"true","lint":"true"}}' > code-mode/quickjs/package.json
    git add .
    git commit -q -m 'replace QuickJS package scripts'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/quickjs-manifest-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'QuickJS manifest edit fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'outside the PF-2044 owned source-and-test maps' "$output"
  assert_contains 'code-mode/quickjs/package.json' "$output"
  assert_not_contains '--filter ./code-mode/quickjs' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    node - <<'NODE'
const fs = require('node:fs');
const manifestPath = 'workflows/inngest/package.json';
const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
delete manifest.devDependencies['@ai-sdk/openai'];
delete manifest.devDependencies['inngest-cli'];
fs.writeFileSync(manifestPath, `${JSON.stringify(manifest)}\n`);
NODE
    printf '%s\n' \
      "lockfileVersion: '9.0'" \
      '' \
      'importers:' \
      '' \
      '  workflows/inngest:' \
      '    devDependencies:' \
      '      vitest:' \
      '        specifier: ^4.1.0' \
      '        version: 4.1.0' \
      '' \
      'packages:' \
      '' \
      '  vitest@4.1.0:' \
      '    resolution: {integrity: sha512-retained}' \
      '' \
      'snapshots:' \
      '' \
      '  vitest@4.1.0: {}' \
      '' \
      > pnpm-lock.yaml
    printf '%s\n' 'export const durableAgentTestUtils = "head";' \
      > workflows/inngest/src/__tests__/durable-agent.test.utils.ts
    printf '%s\n' "it('durable test utility head', () => {});" \
      >> workflows/inngest/src/__tests__/durable-agent.test.utils.test.ts
    printf '%s\n' "it('terminal index head', () => {});" \
      >> workflows/inngest/src/index.test.ts
    printf '%s\n' 'export const run = "terminal-head";' > workflows/inngest/src/run.ts
    printf '%s\n' 'export const workflow = "terminal-head";' > workflows/inngest/src/workflow.ts
    printf '%s\n' "it('stream terminal head', () => {});" \
      >> workflows/inngest/src/run-stream-terminal.test.ts
    printf '%s\n' "it('serve terminal head', () => {});" \
      >> workflows/inngest/src/serve.test.ts
    git add .
    git commit -q -m 'exercise deterministic terminal delivery'
    git rev-parse HEAD
  )"
  inngest_pf2057_head_sha="$head_sha"
  output="$test_root/inngest-pf2057-install-admission.log"
  if ! (
    cd "$fixture_repo"
    BASE_SHA="$base_sha" HEAD_SHA="$head_sha" GITHUB_OUTPUT= bash "$validator_path" --classify-install
  ) > "$output" 2>&1; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'lane=standard' "$output"
  : > "$command_log"
  : > "$docker_log"
  : > "$service_log"
  output="$test_root/inngest-pf2057-terminal-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains 'src/__tests__/durable-agent.test.utils.test.ts' "$command_log"
  assert_contains 'src/index.test.ts' "$command_log"
  assert_contains 'src/lifecycle-execution.test.ts' "$command_log"
  assert_contains 'src/resume-async.test.ts' "$command_log"
  assert_contains 'src/run-stream-terminal.test.ts' "$command_log"
  assert_contains 'src/serve.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$inngest_pf2057_head_sha"
    printf '%s\n' '# unreviewed lockfile mutation' >> pnpm-lock.yaml
    git add pnpm-lock.yaml
    git commit -q -m 'tamper deterministic terminal dependency cleanup'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-pf2057-lock-tamper-admission.log"
  if (
    cd "$fixture_repo"
    BASE_SHA="$base_sha" HEAD_SHA="$head_sha" GITHUB_OUTPUT= bash "$validator_path" --classify-install
  ) > "$output" 2>&1; then
    echo 'PF-2057 tampered lockfile unexpectedly passed install admission.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Lockfile-only changes require a reviewed dependency-graph lane.' "$output"
  output="$test_root/inngest-pf2057-lock-tamper-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'PF-2057 tampered lockfile fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-2057 pnpm-lock.yaml may only remove the reviewed Inngest importer and inngest-cli graph blocks.' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'PF-2057 tampered lockfile fixture executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  # PF-9666: PR 631 adds one reviewed devDependency to schema-compat. The
  # fixture base gains a schema-compat importer and cfworker 4.1.1 (as MCP pins
  # it); the head adds only the manifest key, its three importer lines and the
  # 4.1.6 package and snapshot.
  pf9666_base_sha="$(commit_pf9666_cfworker_base)"
  head_sha="$(
    cd "$fixture_repo"
    printf '%s\n' '{"devDependencies":{"@cfworker/json-schema":"^4.1.6"}}' \
      > packages/schema-compat/package.json
    node - <<'NODE'
const fs = require('node:fs');
const lines = fs.readFileSync('pnpm-lock.yaml', 'utf8').split('\n');
const importer = lines.indexOf('  packages/schema-compat:');
lines.splice(importer + 2, 0, "      '@cfworker/json-schema':", '        specifier: ^4.1.6', '        version: 4.1.6');
lines.splice(lines.indexOf("  '@cfworker/json-schema@4.1.1':") + 3, 0, "  '@cfworker/json-schema@4.1.6':",
  '    resolution: {integrity: sha512-YzVGTHXf4bzlyAL5KAvHYCdNbbt6zM5cYkAgxqxQPDQM6aZ4ShIIN5yJ+6q7YeonnevxT8k/LmD2tJi/jOiKkg==}', '');
lines.splice(lines.indexOf("  '@cfworker/json-schema@4.1.1': {}") + 1, 0, "  '@cfworker/json-schema@4.1.6': {}", '');
fs.writeFileSync('pnpm-lock.yaml', lines.join('\n'));
NODE
    git add packages/schema-compat/package.json pnpm-lock.yaml
    git commit -q -m 'add the reviewed cfworker devDependency'
    git rev-parse HEAD
  )"
  pf9666_head_sha="$head_sha"
  pf9666_env=(
    BASE_SHA="$pf9666_base_sha"
    PR_NUMBER=631
    HEAD_REPOSITORY=mbenhamd/mastra
    HEAD_REF=fix/pf-9666-schema-compat-no-codegen
    BASE_REF=main
    PAPERSFLOW_PF9666_PACKAGE_JSON_SHA256="$(cd "$fixture_repo" && git_blob_sha256 "$head_sha" packages/schema-compat/package.json)"
  )
  run_pf9666_admission() {
    local admission_head="$1"
    local admission_output="$2"
    shift 2
    (
      pf9666_fixture_head_pins "$fixture_repo" "$pf9666_base_sha" "$admission_head" || exit 1
      cd "$fixture_repo"
      env "${pf9666_env[@]}" "${pf9666_pins[@]}" HEAD_SHA="$admission_head" GITHUB_OUTPUT= "$@" \
        bash "$validator_path" --classify-install
    ) > "$admission_output" 2>&1
  }
  output="$test_root/pf9666-admission.log"
  if ! run_pf9666_admission "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-9666 exact schema-compat cfworker devDependency accepted from trusted base policy.' "$output"
  assert_contains 'lane=standard' "$output"
  : > "$command_log"
  output="$test_root/pf9666-success.log"
  pf9666_fixture_head_pins "$fixture_repo" "$pf9666_base_sha" "$head_sha" || exit 1
  if ! run_fixture "$head_sha" "$output" "${pf9666_env[@]}" "${pf9666_pins[@]}"; then
    cat "$output" >&2
    exit 1
  fi
  assert_line_count 1 '--filter ./packages/schema-compat --fail-if-no-match build' "$command_log"

  output="$test_root/pf9666-wrong-metadata.log"
  if run_pf9666_admission "$head_sha" "$output" PR_NUMBER=632; then
    echo 'PF-9666 admission unexpectedly passed for another pull request.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-9666 cfworker devDependency admission is bound to reviewed PR 631 metadata.' "$output"
  assert_contains 'Lockfile-only changes require a reviewed dependency-graph lane.' "$output"

  output="$test_root/pf9666-manifest-blob.log"
  if run_pf9666_admission "$head_sha" "$output" PAPERSFLOW_PF9666_PACKAGE_JSON_SHA256=0000; then
    echo 'PF-9666 admission unexpectedly passed an unreviewed manifest blob.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-9666 packages/schema-compat/package.json is not the reviewed blob.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$pf9666_head_sha"
    printf '%s\n' '{"devDependencies":{"@cfworker/json-schema":"^4.1.6"},"scripts":{"build":"true"}}' \
      > packages/schema-compat/package.json
    git add packages/schema-compat/package.json
    git commit -q -m 'add an unreviewed schema-compat script'
    git rev-parse HEAD
  )"
  output="$test_root/pf9666-manifest-tamper.log"
  if run_pf9666_admission "$head_sha" "$output" \
    PAPERSFLOW_PF9666_PACKAGE_JSON_SHA256="$(cd "$fixture_repo" && git_blob_sha256 "$head_sha" packages/schema-compat/package.json)"; then
    echo 'PF-9666 admission unexpectedly passed a manifest edit beyond the reviewed key.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-9666 package.json may only add the reviewed @cfworker/json-schema devDependency.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$pf9666_head_sha"
    printf '%s\n' '  left-pad@1.3.0: {}' >> pnpm-lock.yaml
    git add pnpm-lock.yaml
    git commit -q -m 'add an unreviewed lockfile package'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/pf9666-lock-tamper.log"
  if run_pf9666_admission "$head_sha" "$output"; then
    echo 'PF-9666 admission unexpectedly passed an unreviewed lockfile change.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'PF-9666 pnpm-lock.yaml may only add the reviewed schema-compat importer entry and the 4.1.6 package.' "$output"
  assert_contains 'Lockfile-only changes require a reviewed dependency-graph lane.' "$output"

  run_pf9666_owned_agent_sdk_and_factory_target_fixtures
  run_pf9666_patched_cfworker_planning_fixtures

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' '{"scripts":{"test":"echo unreviewed"}}' > workflows/inngest/package.json
    git add .
    git commit -q -m 'unreviewed Inngest manifest change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-manifest-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Inngest manifest fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'workflows/inngest/package.json' "$output"
  assert_contains 'require dedicated validation' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'Inngest manifest fixture executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { it } from 'vitest';" "it('unreviewed live Inngest', () => {});" \
      > workflows/inngest/src/unreviewed-live.test.ts
    git add .
    git commit -q -m 'unreviewed live Inngest test'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$docker_log"
  output="$test_root/inngest-unknown-live-test-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown live Inngest test fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'workflows/inngest/src/unreviewed-live.test.ts' "$output"
  assert_contains 'outside the PF-2044 owned service and runtime contracts' "$output"
  if [[ -s "$command_log" || -s "$docker_log" ]]; then
    echo 'Unknown live Inngest test fixture executed validation commands.' >&2
    cat "$command_log" "$docker_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      'export type InngestAgentResumeOptions = { requireToolPermissionPolicy?: true; head?: true };' \
      > workflows/inngest/src/durable-agent/create-inngest-agent.ts
    printf '%s\n' \
      "import { expectTypeOf, it } from 'vitest';" \
      "import type { InngestAgentResumeOptions } from './create-inngest-agent';" \
      "it('keeps resume permission monotonic', () => expectTypeOf<InngestAgentResumeOptions>().toBeObject());" \
      > workflows/inngest/src/durable-agent/create-inngest-agent.test-d.ts
    git add .
    git commit -q -m 'inngest resume type contract'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/inngest-resume-type-contract-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match build' "$command_log"
  assert_contains '--filter ./workflows/inngest --fail-if-no-match lint' "$command_log"
  assert_contains '--dir workflows/inngest exec vitest run --typecheck.only --reporter=dot --reporter=json --outputFile.json=' "$command_log"
  assert_contains 'src/durable-agent/create-inngest-agent.test-d.ts' "$command_log"
  assert_contains 'src/__tests__/create-inngest-agent.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      'export type InngestAgentResumeOptions = { requireToolPermissionPolicy?: true; head?: true };' \
      > workflows/inngest/src/durable-agent/create-inngest-agent.ts
    printf '%s\n' 'export type EmptyTypeContract = true;' \
      > workflows/inngest/src/durable-agent/create-inngest-agent.test-d.ts
    git add .
    git commit -q -m 'empty inngest resume type contract'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/inngest-empty-resume-type-contract-failure.log"
  set +e
  run_fixture "$head_sha" "$output" MOCK_TYPE_TEST_REPORT=zero
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Empty Inngest resume type contract unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'The changed type-test file did not execute a passing Vitest type test.' "$output"
  assert_contains 'workflows/inngest/src/durable-agent/create-inngest-agent.test-d.ts' "$output"

  for invalid_report in partial nonnumeric; do
    : > "$command_log"
    output="$test_root/inngest-${invalid_report}-resume-type-contract-failure.log"
    set +e
    run_fixture "$head_sha" "$output" MOCK_TYPE_TEST_REPORT="$invalid_report"
    status=$?
    set -e
    if (( status == 0 )); then
      echo "Invalid ${invalid_report} Inngest type-test report unexpectedly passed." >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'The changed type-test file did not execute a passing Vitest type test.' "$output"
    assert_contains 'workflows/inngest/src/durable-agent/create-inngest-agent.test-d.ts' "$output"
  done

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import type { HarnessRoute } from '../route-types.generated.js';" \
      'export type ClientHarnessRoute = HarnessRoute & { permissions: "durable" };' \
      > client-sdks/client-js/src/resources/harness.ts
    git add .
    git commit -q -m 'client harness contract'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-harness-production-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'client-sdks/client-js/src/resources/harness.test.ts' "$output"
  assert_contains '--filter ./client-sdks/client-js --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./client-sdks/client-js --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./client-sdks/client-js --fail-if-no-match lint' "$command_log"
  assert_contains '--dir client-sdks/client-js exec vitest run' "$command_log"
  assert_contains 'src/resources/harness.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export * from './tools';" \
      "export type { IndexOnlyRoute, RouteTypes } from './route-types.generated.js';" \
      "export type { ClientHarnessRoute, InboxResponseGeneration } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    git add .
    git commit -q -m 'client inbox response generation export'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-index-production-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'client-sdks/client-js/src/index.test.ts' "$output"
  assert_contains '--filter ./client-sdks/client-js --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./client-sdks/client-js --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./client-sdks/client-js --fail-if-no-match lint' "$command_log"
  assert_contains '--dir client-sdks/client-js exec vitest run' "$command_log"
  assert_contains 'src/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export * from './tools';" \
      "export type { IndexOnlyRoute } from './route-types.generated.js';" \
      "export type { ClientHarnessRoute, InboxResponseGeneration } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    git add .
    git commit -q -m 'remove one public client route export'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-index-route-export-removal-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Partial Client SDK route-export removal unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Client SDK public entrypoint changed outside the reviewed InboxResponseGeneration type re-export.' \
    "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Invalid Client SDK route-export fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export * from './tools';" \
      "export type { IndexOnlyRoute } from './route-types.generated.js';" \
      "export type { ClientHarnessRoute, InboxResponseGeneration } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    printf '%s\n' "it('unrelated server coverage', () => true);" \
      >> packages/server/src/server/handlers/favorites.integration.test.ts
    git add .
    git commit -q -m 'hide client route export removal behind unrelated server test'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-index-route-export-removal-with-server-test-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Client SDK route-export removal paired with an unrelated Server test unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Client SDK public entrypoint changed outside the reviewed InboxResponseGeneration type re-export.' \
    "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Invalid mixed Client SDK/Server route-export fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export * from './tools';" \
      "export type { IndexOnlyRoute, RouteTypes } from './route-types.generated.js';" \
      "export type * from './route-types.generated.js';" \
      "export type { ClientHarnessRoute, InboxResponseGeneration } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    git add .
    git commit -q -m 'add wildcard public client route exports'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-index-wildcard-route-export-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Wildcard Client SDK route export unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Client SDK public entrypoint changed outside the reviewed InboxResponseGeneration type re-export.' \
    "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Invalid wildcard Client SDK route-export fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export * from './tools';" \
      "export type { IndexOnlyRoute, RouteTypes } from './route-types.generated.js';" \
      "export type LeakedHarnessRoute = import('./route-types.generated.js').HarnessRoute;" \
      "export type { ClientHarnessRoute, InboxResponseGeneration } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    git add .
    git commit -q -m 'indirectly expose a generated client route type'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-index-indirect-route-export-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Indirect Client SDK generated route export unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Client SDK public entrypoint changed outside the reviewed InboxResponseGeneration type re-export.' \
    "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Invalid indirect Client SDK route-export fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export * from './tools';" \
      "export type { IndexOnlyRoute, RouteTypes } from './route-types.generated.js';" \
      "export type { HarnessRoute } from './resources/../route-types.generated.js';" \
      "export type { ClientHarnessRoute, InboxResponseGeneration } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    git add .
    git commit -q -m 'expose generated client route through an equivalent path'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-index-equivalent-route-path-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Equivalent-path Client SDK generated route export unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Client SDK public entrypoint changed outside the reviewed InboxResponseGeneration type re-export.' \
    "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Invalid equivalent-path Client SDK route-export fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export type { IndexOnlyRoute, RouteTypes } from './route-types.generated.js';" \
      "export type { ClientHarnessRoute, InboxResponseGeneration } from './resources/harness';" \
      > client-sdks/client-js/src/index.ts
    git add .
    git commit -q -m 'remove an unrelated client entrypoint export'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-index-unrelated-export-removal-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unrelated Client SDK entrypoint export removal unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'Client SDK public entrypoint changed outside the reviewed InboxResponseGeneration type re-export.' \
    "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Invalid unrelated Client SDK entrypoint-export fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const unreviewedClientSurface = true;' \
      > client-sdks/client-js/src/resources/unreviewed.ts
    git add .
    git commit -q -m 'unreviewed client source'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/client-unknown-source-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown Client SDK source unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'client-sdks/client-js/src/resources/unreviewed.ts' "$output"
  assert_contains 'outside the PF-2044 owned source-and-test maps' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown Client SDK source fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' '# Harness session contract' '' 'Durable approval coordinates are immutable.' \
      > harnessv1/sections/04-public-api/02-session/messages.md
    git add .
    git commit -q -m 'harness specification update'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/harness-spec-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains \
    'exec oxfmt --check --no-error-on-unmatched-pattern harnessv1/sections/04-public-api/02-session/messages.md' \
    "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    ln -s ../../../../outside.md \
      harnessv1/sections/04-public-api/02-session/messages-link.md
    git add .
    git commit -q -m 'symlink Harness specification input'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/harness-spec-symlink-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Symlink Harness specification input unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'harnessv1/sections/04-public-api/02-session/messages-link.md' "$output"
  assert_contains 'require dedicated validation' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Symlink Harness specification input executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'unreviewed binary specification input' \
      > harnessv1/sections/04-public-api/02-session/messages.bin
    git add .
    git commit -q -m 'unreviewed harness specification input'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/harness-spec-unknown-input-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown Harness specification input unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'harnessv1/sections/04-public-api/02-session/messages.bin' "$output"
  assert_contains 'require dedicated validation' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown Harness specification input executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  # PF-8318: the post-merge main workflow, its known-failure comparison script
  # and its baseline are admitted by exact path and only formatted here. Any
  # other new workflow under .github/ still fails closed.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    mkdir -p .github/papersflow .github/scripts
    printf '%s\n' 'name: Fork main validation fixture' 'on:' '  workflow_dispatch:' \
      > .github/workflows/papersflow-fork-main.yml
    printf '%s\n' 'export const knownFailures = true;' \
      > .github/scripts/papersflow-main-known-failures.mjs
    printf '%s\n' '[]' > .github/papersflow/main-known-failures.json
    git add .
    git commit -q -m 'post-merge main validation inputs'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/pf8318-main-validation-inputs-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_not_contains 'require dedicated validation' "$output"
  assert_line_count 1 \
    'exec oxfmt --check --no-error-on-unmatched-pattern .github/papersflow/main-known-failures.json .github/scripts/papersflow-main-known-failures.mjs .github/workflows/papersflow-fork-main.yml' \
    "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'name: Unreviewed fork workflow' 'on:' '  workflow_dispatch:' \
      > .github/workflows/x.yml
    git add .
    git commit -q -m 'unreviewed fork workflow'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/pf8318-unlisted-workflow-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unlisted fork workflow unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains '.github/workflows/x.yml' "$output"
  assert_contains 'require dedicated validation' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unlisted fork workflow fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      'export function buildObservationIndexInput(candidate: unknown) {' \
      '  return { candidate, recordId: "record-1" };' \
      '}' \
      > mastracode/sdk/src/utils/observation-index-input.ts
    printf '%s\n' \
      "import { it } from 'vitest';" \
      "import { buildObservationIndexInput } from '../observation-index-input';" \
      "it('authorizes observation indexing', () => buildObservationIndexInput);" \
      > mastracode/sdk/src/utils/__tests__/observation-index-input.test.ts
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'authorize mastracode observation indexing'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'turbo build --filter ./mastracode/sdk' "$command_log"
  assert_contains '--filter ./mastracode/sdk --fail-if-no-match check' "$command_log"
  assert_contains '--filter ./mastracode/sdk --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./mastracode/sdk --fail-if-no-match lint' "$command_log"
  assert_contains '--dir mastracode/sdk exec tsc-files --noEmit scripts/index-messages.ts' "$command_log"
  assert_contains '--dir mastracode/sdk exec vitest run' "$command_log"
  assert_contains 'src/utils/__tests__/observation-index-input.test.ts' "$command_log"

  # PF-2306: a guarded indexObservation call inside a for-of body is not
  # guaranteed to execute under the guard the analysis reasons about (the loop
  # runs zero or more times over an unbounded value), so the loop body counts as
  # a disallowed, statically unreachable position. Without the for-of rule this
  # migration passes; with it the call must be rejected and moved to
  # straight-line code.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidates: unknown[],' \
      ') {' \
      '  for (const candidate of candidates) {' \
      '    const input = buildObservationIndexInput(candidate);' \
      '    if (!input) continue;' \
      '    await memory.indexObservation(input);' \
      '  }' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, []);' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing inside a for-of loop body'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-for-of-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'for-of-hidden observation indexing unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'for-of-hidden observation indexing executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  # PF-2306: the same reasoning applies to a plain runtime-bounded for loop --
  # its body runs zero or more times, so a guarded call inside it is not
  # guaranteed to run and must be rejected just like a for-of body.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidates: unknown[],' \
      ') {' \
      '  for (let i = 0; i < candidates.length; i++) {' \
      '    const input = buildObservationIndexInput(candidates[i]);' \
      '    if (!input) continue;' \
      '    await memory.indexObservation(input);' \
      '  }' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, []);' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing inside a plain for loop body'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-for-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'for-loop-hidden observation indexing unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'for-loop-hidden observation indexing executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  # PF-2306: a missing-input guard whose body always exits through a try/finally
  # (cleanup before returning) is a valid guard. Without TryStatement handling in
  # statementAlwaysExits the guard is not recognized and this legitimate
  # migration is wrongly rejected; with it the guarded call is authorized and the
  # migration passes.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'declare function teardown(): void;' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) {' \
      '    try {' \
      '      return;' \
      '    } finally {' \
      '      teardown();' \
      '    }' \
      '  }' \
      '  await memory.indexObservation(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'guard observation indexing with a try/finally that always exits'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-try-finally-success.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status != 0 )); then
    echo 'try/finally-guarded observation indexing unexpectedly failed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains '--dir mastracode/sdk exec vitest run' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function* indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in a generator entrypoint'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-generator-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Generator-backed observation-index entrypoint unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Generator-backed observation-index entrypoint executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const fakeSink: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  void memory;' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await fakeSink.indexObservation(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(fakeSink, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'send observation input to an unrelated sink'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-fake-sink-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unrelated observation-index sink unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unrelated observation-index sink executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation?(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation?(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory?.indexObservation?.(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'make observation indexing optional'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-optional-call-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Optional observation-index invocation unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Optional observation-index invocation executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexMessages(candidate: unknown) {' \
      '  buildObservationIndexInput(candidate);' \
      '  await memory.indexObservation(candidate);' \
      '}' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'bypass observation index authorization helper'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-bypass-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Observation-index helper bypass unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Observation-index helper bypass executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexMessages(candidate: unknown) {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  input.recordId = "forged-record";' \
      '  await memory.indexObservation(input);' \
      '}' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'mutate observation index authorization input'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-mutation-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Mutated observation-index helper result unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Mutated observation-index helper result executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexMessages(candidate: unknown) {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '  await memory.indexObservation.call(memory, candidate);' \
      '}' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'invoke observation index authorization indirectly'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-indirect-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Indirect observation-index invocation unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Indirect observation-index invocation executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void>; [key: string]: any };' \
      'export async function indexMessages(candidate: unknown) {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      "  const method = ('indexObserv' + 'ation') as 'indexObservation';" \
      '  await memory[method](candidate);' \
      '}' \
      'void indexMessages({});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'invoke observation index through a computed method'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-computed-method-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Computed observation-index invocation unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Computed observation-index invocation executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void>; [key: string]: any };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void>; [key: string]: any },' \
      '  candidate: unknown,' \
      ') {' \
      "  const key = ['index', 'Observation'].join('');" \
      '  const hiddenSink = memory[key];' \
      '  await hiddenSink(candidate);' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'alias observation indexing through a computed memory member'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-computed-alias-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Computed observation-index alias unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Computed observation-index alias executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void>; valueOf(): any };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void>; valueOf(): any },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      "  await Reflect.get(memory.valueOf(), ['index', 'Observation'].join(''))(candidate);" \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'invoke observation indexing through reflection'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-reflective-call-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Reflective observation-index invocation unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Reflective observation-index invocation executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export function indexMessages(candidate: unknown) {' \
      '  const neverInvoked = async () => {' \
      '    const input = buildObservationIndexInput(candidate);' \
      '    if (!input) return;' \
      '    await memory.indexObservation(input);' \
      '  };' \
      '  void neverInvoked;' \
      '}' \
      'void indexMessages({});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in dormant closure'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-dormant-closure-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Dormant observation-index closure unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Dormant observation-index closure executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexMessages(candidate: unknown) {' \
      '  if (false) {' \
      '    const input = buildObservationIndexInput(candidate);' \
      '    if (!input) return;' \
      '    await memory.indexObservation(input);' \
      '  }' \
      '}' \
      'void indexMessages({});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in a static false branch'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-static-false-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Statically unreachable observation-index call unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Statically unreachable observation-index call executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  if (0) {' \
      '    const input = buildObservationIndexInput(candidate);' \
      '    if (!input) return;' \
      '    await memory.indexObservation(input);' \
      '  }' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in a numeric false branch'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-numeric-false-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Numeric-false observation-index branch unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Numeric-false observation-index branch executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  if (1 < 0) {' \
      '    const input = buildObservationIndexInput(candidate);' \
      '    if (!input) return;' \
      '    await memory.indexObservation(input);' \
      '  }' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in a constant-expression branch'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-constant-expression-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Constant-expression observation-index branch unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Constant-expression observation-index branch executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      "  switch ('skip' as string) {" \
      "    case 'run': {" \
      '      const input = buildObservationIndexInput(candidate);' \
      '      if (!input) return;' \
      '      await memory.indexObservation(input);' \
      '      break;' \
      '    }' \
      '  }' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in an unmatched switch case'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-switch-case-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unmatched switch-case observation-index branch unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unmatched switch-case observation-index branch executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      "  switch ('run' as string) {" \
      "    case 'run':" \
      '      break;' \
      '    default: {' \
      '      const input = buildObservationIndexInput(candidate);' \
      '      if (!input) return;' \
      '      await memory.indexObservation(input);' \
      '      break;' \
      '    }' \
      '  }' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in a shadowed switch default'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-switch-default-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Shadowed switch-default observation-index branch unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Shadowed switch-default observation-index branch executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexMessages(candidate: unknown) {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'false && indexMessages({});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing behind a short-circuited entrypoint'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-short-circuit-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Short-circuited observation-index entrypoint unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Short-circuited observation-index entrypoint executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'class DormantInvocation {' \
      '  result = indexObservationGroupsFromMessages(memory, {});' \
      '}' \
      'void DormantInvocation;' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing in an unconstructed class'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-dormant-class-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Dormant class observation-index entrypoint unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Dormant class observation-index entrypoint executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexMessages(candidate: unknown) {' \
      '  return;' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'void indexMessages({});' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'hide observation indexing after an unconditional return'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-post-return-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Post-return observation-index call unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Post-return observation-index call executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'void buildObservationIndexInput;' \
      'export async function indexMessages(candidate: unknown) {' \
      '  function buildObservationIndexInput(input: unknown) {' \
      '    return input;' \
      '  }' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  await memory.indexObservation(input);' \
      '}' \
      > mastracode/sdk/scripts/index-messages.ts
    git add .
    git commit -q -m 'shadow observation index authorization helper'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-index-shadow-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Shadowed observation-index helper unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must pass buildObservationIndexInput output to every indexObservation call' "$output"
  assert_contains 'mastracode/sdk/scripts/index-messages.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Shadowed observation-index helper executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      'export function buildObservationIndexInput(candidate: unknown) {' \
      '  return { candidate, recordId: "helper-only-record-id-change" };' \
      '}' \
      > mastracode/sdk/src/utils/observation-index-input.ts
    git add .
    git commit -q -m 'change observation index helper only'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/mastracode-observation-helper-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing owned MastraCode suites to run for source-only changes:' "$output"
  assert_contains 'mastracode/sdk/src/utils/__tests__/observation-index-input.test.ts' "$output"
  assert_contains 'turbo build --filter ./mastracode/sdk' "$command_log"
  assert_contains '--dir mastracode/sdk exec tsc-files --noEmit scripts/index-messages.ts' "$command_log"
  assert_contains '--dir mastracode/sdk exec vitest run' "$command_log"
  assert_contains 'src/utils/__tests__/observation-index-input.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const googleCloudPubSub = "source-only-head";' \
      > pubsub/google-cloud-pubsub/src/index.ts
    git add .
    git commit -q -m 'google pubsub production-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/google-pubsub-production-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'pubsub/google-cloud-pubsub/src/group.test.ts' "$output"
  assert_contains '--filter ./pubsub/google-cloud-pubsub --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./pubsub/google-cloud-pubsub --fail-if-no-match build' "$command_log"
  assert_contains '--filter ./pubsub/google-cloud-pubsub --fail-if-no-match lint' "$command_log"
  assert_contains '--dir pubsub/google-cloud-pubsub exec vitest run' "$command_log"
  assert_contains 'google-cloud-pubsub-emulator 127.0.0.1:8085' "$service_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('redis streams head', () => {});" \
      >> pubsub/redis-streams/src/pubsub.test.ts
    git add .
    git commit -q -m 'redis streams test-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/redis-streams-test-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains '--filter ./pubsub/redis-streams --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./pubsub/redis-streams --fail-if-no-match build' "$command_log"
  assert_contains '--filter ./pubsub/redis-streams --fail-if-no-match lint' "$command_log"
  assert_contains '--dir pubsub/redis-streams exec vitest run' "$command_log"
  assert_contains 'redis-streams 127.0.0.1:6381' "$service_log"

  : > "$command_log"
  : > "$service_log"
  output="$test_root/redis-streams-service-failure.log"
  set +e
  run_fixture "$head_sha" "$output" MOCK_UNAVAILABLE_SERVICE=redis-streams
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unavailable Redis Streams service unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Required redis-streams test service is unavailable at 127.0.0.1:6381.' "$output"
  if grep -Fq -- '--dir pubsub/redis-streams exec vitest run' "$command_log"; then
    echo 'Unavailable Redis Streams fixture executed its Vitest file.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessStorage = "source-only-head";' \
      > stores/libsql/src/storage/domains/harness/index.ts
    git add .
    git commit -q -m 'libsql harness production-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/libsql-harness-production-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/libsql/src/storage/domains/harness/index.test.ts' "$output"
  assert_contains '--filter ./stores/libsql --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/libsql --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/libsql --fail-if-no-match lint' "$command_log"
  assert_contains '--dir stores/libsql exec vitest run' "$command_log"
  assert_contains 'src/storage/domains/harness/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const libsqlStore = "transactional-harness-wiring";' \
      > stores/libsql/src/storage/index.ts
    git add .
    git commit -q -m 'libsql composite harness wiring'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/libsql-index-production-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/libsql/src/storage/index.test.ts' "$output"
  assert_line_count 1 '--filter ./observability/mastra --fail-if-no-match build' "$command_log"
  assert_line_count 1 '--filter ./stores/pg --fail-if-no-match build:lib' "$command_log"
  if ! awk '
    $0 == "--filter ./observability/mastra --fail-if-no-match build" { observability = 1 }
    $0 == "--filter ./stores/pg --fail-if-no-match build:lib" { pg = 1 }
    $0 == "--filter ./stores/libsql --fail-if-no-match exec tsc --noEmit" { exit !(observability && pg) }
  ' "$command_log"; then
    echo 'libSQL must build observability and PostgreSQL before checking the cross-process fixtures.' >&2
    cat "$command_log" >&2
    exit 1
  fi
  assert_contains '--filter ./stores/libsql --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/libsql --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/libsql --fail-if-no-match lint' "$command_log"
  assert_contains '--dir stores/libsql exec vitest run' "$command_log"
  assert_contains 'src/storage/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import type { HarnessRoute } from '../route-types.generated.js';" \
      'export type ClientHarnessRoute = HarnessRoute & { permissions: "durable" };' \
      > client-sdks/client-js/src/resources/harness.ts
    printf '%s\n' "import { it } from 'vitest';" "it('client harness head', () => {});" \
      > client-sdks/client-js/src/resources/harness.test.ts
    printf '%s\n' '# Harness session contract' '' 'PF-2246 aggregate contract.' \
      > harnessv1/sections/04-public-api/02-session/messages.md
    printf '%s\n' \
      'export function buildObservationIndexInput(candidate: unknown) {' \
      '  return { candidate, recordId: "record-1" };' \
      '}' \
      > mastracode/sdk/src/utils/observation-index-input.ts
    printf '%s\n' \
      "import { it } from 'vitest';" \
      "import { buildObservationIndexInput } from '../observation-index-input';" \
      "it('authorizes observation indexing', () => buildObservationIndexInput);" \
      > mastracode/sdk/src/utils/__tests__/observation-index-input.test.ts
    printf '%s\n' \
      "import { buildObservationIndexInput } from '../src/utils/observation-index-input';" \
      'declare const memory: { indexObservation(input: unknown): Promise<void> };' \
      'export async function indexObservationGroupsFromMessages(' \
      '  memory: { indexObservation(input: unknown): Promise<void> },' \
      '  candidate: unknown,' \
      ') {' \
      '  const input = buildObservationIndexInput(candidate);' \
      '  if (!input) return;' \
      '  await memory.indexObservation(input);' \
      '}' \
      'void indexObservationGroupsFromMessages(memory, {});' \
      > mastracode/sdk/scripts/index-messages.ts
    printf '%s\n' \
      "import { openai } from '@ai-sdk/openai-v5';" \
      "import { describe, expect, it } from 'vitest';" \
      "import { supervisorRuntime } from '../supervisor-runtime';" \
      "describe('Supervisor Pattern Integration Tests', () => {" \
      "  it('supervisor integration head', () => expect(supervisorRuntime).toBe('base'));" \
      '});' \
      "describe('Supervisor Pattern - Working memory forwarding', () => {" \
      '  it.skipIf(!process.env.OPENAI_API_KEY)(' \
      "    'keeps the reviewed provider smoke guarded'," \
      "    () => void openai('gpt-4o-mini')," \
      '  );' \
      '});' \
      > packages/core/src/agent/__tests__/supervisor-integration.test.ts
    printf '%s\n' \
      "import { createGatewayMock } from '@internal/test-utils';" \
      "import { afterAll, beforeAll, it } from 'vitest';" \
      'const mock = createGatewayMock({});' \
      'beforeAll(() => mock.start());' \
      'afterAll(() => mock.saveAndStop());' \
      'export function toolApprovalAndSuspensionTests() {' \
      "  it('tool approval head', () => {});" \
      '}' \
      > packages/core/src/agent/__tests__/tool-approval.e2e.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('permission gate head', () => {});" \
      > packages/core/src/harness/v1/session.permission-gate.e2e.test.ts
    printf '%s\n' "import { it } from 'vitest';" "it('plan task head', () => {});" \
      > packages/core/src/harness/v1/session.plan-task.e2e.test.ts
    printf '%s\n' 'export const harnessConformance = "pf-2246-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(storage: unknown) {' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      "  describe('Other domain', () => {});" \
      '}' \
      > stores/_test-utils/src/factory.ts
    printf '%s\n' 'export const libsqlStore = "transactional-harness-wiring";' \
      > stores/libsql/src/storage/index.ts
    printf '%s\n' "import { it } from 'vitest';" "it('libsql composite head', () => {});" \
      > stores/libsql/src/storage/index.test.ts
    printf '%s\n' \
      'export type InngestAgentResumeOptions = { requireToolPermissionPolicy?: true; head?: true };' \
      > workflows/inngest/src/durable-agent/create-inngest-agent.ts
    printf '%s\n' \
      "import { expectTypeOf, it } from 'vitest';" \
      "import type { InngestAgentResumeOptions } from './create-inngest-agent';" \
      "it('keeps resume permission monotonic', () => expectTypeOf<InngestAgentResumeOptions>().toBeObject());" \
      > workflows/inngest/src/durable-agent/create-inngest-agent.test-d.ts
    printf '%s\n' "import { it } from 'vitest';" "it('create inngest agent head', () => {});" \
      > workflows/inngest/src/__tests__/create-inngest-agent.test.ts
    git add .
    git commit -q -m 'PF-2246 aggregate validation footprint'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$command_environment_log"
  output="$test_root/pf2246-aggregate-success.log"
  run_fixture "$head_sha" "$output" OPENAI_API_KEY=fixture-secret
  assert_contains '--dir mastracode/sdk exec tsc-files --noEmit scripts/index-messages.ts' "$command_log"
  assert_contains 'exec tsc-files --noEmit stores/_test-utils/src/domains/harness/index.ts stores/_test-utils/src/factory.ts stores/_test-utils/src/index.test.ts' "$command_log"
  assert_contains '--dir stores/_test-utils exec vitest run' "$command_log"
  assert_contains 'src/index.test.ts' "$command_log"
  for expected_test in \
    packages/core/src/agent/__tests__/supervisor-integration.test.ts \
    packages/core/src/agent/__tests__/tool-approval.e2e.test.ts \
    packages/core/src/harness/v1/session.permission-gate.e2e.test.ts \
    packages/core/src/harness/v1/session.plan-task.e2e.test.ts; do
    assert_contains "Running changed test file in full: $expected_test" "$output"
    assert_contains "${expected_test#packages/core/}" "$command_log"
  done
  assert_contains \
    $'LLM_TEST_MODE=replay\t--dir packages/core exec vitest run' \
    "$command_environment_log"
  assert_contains \
    $'OPENAI_API_KEY=\t--dir packages/core exec vitest run' \
    "$command_environment_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "export const supervisorRuntime = 'base';" \
      "export const supervisorRuntimeRevision = 'dependency-head';" \
      > packages/core/src/agent/supervisor-runtime.ts
    git add .
    git commit -q -m 'change a supervisor runtime dependency'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$command_environment_log"
  output="$test_root/core-supervisor-dependency-success.log"
  run_fixture "$head_sha" "$output" OPENAI_API_KEY=fixture-secret
  assert_contains \
    'Verified the exact supervisor suite provider-safety boundary.' \
    "$output"
  assert_contains \
    'Running changed test file in full: packages/core/src/agent/__tests__/supervisor-integration.test.ts' \
    "$output"
  assert_line_match_count 1 \
    '^--dir packages/core exec vitest run ' \
    "$command_log"
  assert_line_match_count 1 \
    '^--dir packages/core exec vitest run --reporter=dot --reporter=json --outputFile\.json=[^[:space:]]+ src/agent/__tests__/supervisor-integration\.test\.ts$' \
    "$command_log"
  assert_contains \
    $'OPENAI_API_KEY=\t--dir packages/core exec vitest run' \
    "$command_environment_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { openai } from '@ai-sdk/openai-v5';" \
      "import { describe, expect, it } from 'vitest';" \
      "import { supervisorRuntime } from '../supervisor-runtime';" \
      "describe('Supervisor Pattern Integration Tests', () => {" \
      "  it('supervisor integration head', () => expect(supervisorRuntime).toBe('base'));" \
      '});' \
      "describe('Supervisor Pattern - Working memory forwarding', () => {" \
      '  it(' \
      "    'enable the provider smoke'," \
      "    () => void openai('gpt-4o-mini')," \
      '  );' \
      '});' \
      > packages/core/src/agent/__tests__/supervisor-integration.test.ts
    git add .
    git commit -q -m 'enable the supervisor provider smoke'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/core-supervisor-provider-gate-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Enabled supervisor provider smoke unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'may not modify the reviewed real-provider suite' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Enabled supervisor provider smoke executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { createGatewayMock } from '@internal/test-utils';" \
      "import { afterAll, beforeAll, it } from 'vitest';" \
      "const mock = createGatewayMock({ mode: 'live' });" \
      'beforeAll(() => mock.start());' \
      'afterAll(() => mock.saveAndStop());' \
      'export function toolApprovalAndSuspensionTests() {' \
      "  it('tool approval head', () => {});" \
      '}' \
      > packages/core/src/agent/__tests__/tool-approval.e2e.test.ts
    git add .
    git commit -q -m 'override the tool approval replay mode'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/core-tool-approval-live-mode-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Live tool-approval recorder mode unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'may not modify its reviewed recorder setup or lifecycle' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Live tool-approval recorder mode executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    rm packages/core/src/agent/__tests__/tool-approval.e2e.test.ts
    ln -s supervisor-integration.test.ts \
      packages/core/src/agent/__tests__/tool-approval.e2e.test.ts
    git add .
    git commit -q -m 'replace exact Core exception with a symlink'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/core-exact-test-symlink-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Symlinked exact Core exception unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/core/src/agent/__tests__/tool-approval.e2e.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log"; then
    echo 'Symlinked exact Core exception executed a test suite.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    rm packages/core/src/harness/v1/session.permission-gate.e2e.test.ts
    ln -s missing-target.ts \
      packages/core/src/harness/v1/session.permission-gate.e2e.test.ts
    git add .
    git commit -q -m 'replace exact Core exception with a dangling symlink'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/core-exact-test-dangling-symlink-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Dangling exact Core exception unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/core/src/harness/v1/session.permission-gate.e2e.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- 'exec vitest run' "$command_log"; then
    echo 'Dangling exact Core exception executed a test suite.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "detached-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "// import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(_storage: unknown) {' \
      "  describe('Harness', () => {" \
      '    // createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    printf '%s\n' "it('unrelated changed test', () => {});" \
      >> stores/_test-utils/src/index.test.ts
    git add .
    git commit -q -m 'detach shared Harness registration'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-detached-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Detached shared Harness registration unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'These files are outside the PF-2044 owned source-and-test maps:' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  assert_contains 'Failing closed instead of reporting Core-only validation as workspace coverage.' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Detached shared Harness registration executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "mocked-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe, vi } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      "vi.mock('./domains/' + 'harness', () => ({ createHarnessTest: () => undefined }));" \
      'export function createTestSuite(storage: unknown) {' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'mock shared Harness registration'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-mocked-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Mocked shared Harness registration unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Mocked shared Harness registration executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "mocked-entrypoint-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { MockStore } from '@mastra/core/storage';" \
      "import { vi } from 'vitest';" \
      "import { createTestSuite } from './factory';" \
      "vi.mock('./' + 'factory', () => ({ createTestSuite: () => undefined }));" \
      'createTestSuite(new MockStore());' \
      > stores/_test-utils/src/index.test.ts
    git add .
    git commit -q -m 'mock shared Harness entrypoint'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-mocked-entrypoint-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Mocked shared Harness entrypoint unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'must import createTestSuite and invoke it unconditionally at module scope with a new MockStore' \
    "$output"
  assert_contains 'stores/_test-utils/src/index.test.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Mocked shared Harness entrypoint executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "mocked-store-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { MockStore } from '@mastra/core/storage';" \
      "import { vi } from 'vitest';" \
      "import { createTestSuite } from './factory';" \
      "vi.mock('@mastra/core/storage', () => ({ MockStore: class {} }));" \
      'createTestSuite(new MockStore());' \
      > stores/_test-utils/src/index.test.ts
    git add .
    git commit -q -m 'mock the in-memory store behind the shared Harness entrypoint'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-mocked-store-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Mocked in-memory store unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'must import createTestSuite and invoke it unconditionally at module scope with a new MockStore' \
    "$output"
  assert_contains 'stores/_test-utils/src/index.test.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Mocked in-memory store executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  # PF-2306: a template-expression specifier whose substitutions are all constant
  # resolves to the same module identity as a literal. Mocking the in-memory
  # store through `@mastra/core/stora${`ge`}` must be caught the same way a
  # literal or concatenated specifier is, or the guard is evaded by obfuscation.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "mocked-store-template-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { MockStore } from '@mastra/core/storage';" \
      "import { vi } from 'vitest';" \
      "import { createTestSuite } from './factory';" \
      'vi.mock(`@mastra/core/stora${`ge`}`, () => ({ MockStore: class {} }));' \
      'createTestSuite(new MockStore());' \
      > stores/_test-utils/src/index.test.ts
    git add .
    git commit -q -m 'mock the in-memory store through a template-expression specifier'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-mocked-store-template-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Template-specifier store mock unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains \
    'must import createTestSuite and invoke it unconditionally at module scope with a new MockStore' \
    "$output"
  assert_contains 'stores/_test-utils/src/index.test.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Template-specifier store mock executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "shadowed-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'void describe;' \
      'void createHarnessTest;' \
      'export function createTestSuite(storage: unknown) {' \
      '  function describe(_name: string, callback: () => void) {' \
      '    callback();' \
      '  }' \
      '  function createHarnessTest(_options: { storage: unknown }) {}' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'shadow shared Harness registration imports'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-shadowed-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Shadowed shared Harness registration unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Shadowed shared Harness registration executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "generator-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(storage: unknown) {' \
      "  describe('Harness', function* () {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'hide shared Harness registration in a generator callback'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-generator-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Generator-backed shared Harness registration unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Generator-backed shared Harness registration executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "outer-generator-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function* createTestSuite(storage: unknown) {' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'hide shared Harness registration in a generator factory'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-outer-generator-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Generator-backed shared Harness factory unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Generator-backed shared Harness factory executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "async-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export async function createTestSuite(storage: unknown) {' \
      '  await Promise.resolve();' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'defer shared Harness registration in an async factory'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-async-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Async shared Harness factory unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Async shared Harness factory executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "guarded-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(storage: unknown) {' \
      "  describe('Harness', () => {" \
      '    if (storage) return;' \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'guard shared Harness registration'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-guarded-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Guarded shared Harness registration unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Guarded shared Harness registration executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "outer-guarded-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(storage: unknown) {' \
      '  if (storage) return;' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'guard outer shared Harness registration'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-outer-guarded-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Outer-guarded shared Harness registration unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Outer-guarded shared Harness registration executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "reassigned-storage-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(storage: unknown) {' \
      '  storage = undefined;' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'replace shared Harness storage before registration'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-reassigned-storage-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Reassigned shared Harness storage unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Reassigned shared Harness storage executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "overridden-storage-registration-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' \
      "import { describe } from 'vitest';" \
      "import { createHarnessTest } from './domains/harness';" \
      'export function createTestSuite(storage: unknown) {' \
      "  describe('Harness', () => {" \
      '    createHarnessTest({ storage, ...{ storage: undefined } });' \
      '  });' \
      '}' \
      > stores/_test-utils/src/factory.ts
    git add .
    git commit -q -m 'override shared Harness storage registration'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-overridden-storage-registration-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Overridden shared Harness storage registration unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createHarnessTest and register it unconditionally' "$output"
  assert_contains 'stores/_test-utils/src/factory.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Overridden shared Harness storage registration executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' \
      "import { MockStore } from '@mastra/core/storage';" \
      "import { createTestSuite } from './factory';" \
      'void MockStore;' \
      'void createTestSuite;' \
      > stores/_test-utils/src/index.test.ts
    git add .
    git commit -q -m 'detach shared Harness entrypoint'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-detached-entrypoint-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Detached shared Harness entrypoint unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'must import createTestSuite and invoke it unconditionally at module scope with a new MockStore' "$output"
  assert_contains 'stores/_test-utils/src/index.test.ts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Detached shared Harness entrypoint executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { it } from 'vitest';" "it('unknown Core E2E', () => {});" \
      > packages/core/src/harness/v1/session.unreviewed.e2e.test.ts
    git add .
    git commit -q -m 'unreviewed Core E2E'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/core-unknown-e2e-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown Core E2E fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'packages/core/src/harness/v1/session.unreviewed.e2e.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const harnessConformance = "owned-plus-unreviewed-head";' \
      > stores/_test-utils/src/domains/harness/index.ts
    printf '%s\n' 'export const unknownHarnessFixture = true;' \
      > stores/_test-utils/src/domains/harness/unreviewed.ts
    git add .
    git commit -q -m 'unreviewed shared Harness source'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-harness-unknown-source-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown shared Harness source fixture unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Storage test utility changes must include a changed Vitest file' "$output"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const unknownStorageHelper = true;' \
      > stores/_test-utils/src/unreviewed.ts
    ln -s missing-target.ts stores/_test-utils/src/authored.test.ts
    git add .
    git commit -q -m 'pair storage helper with dangling test symlink'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/storage-test-utils-dangling-test-symlink-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Dangling Storage Test Utils test symlink unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'stores/_test-utils/src/authored.test.ts' "$output"
  assert_contains 'Failing closed instead of reporting incomplete validation as successful.' "$output"
  if grep -Fq -- '--dir stores/_test-utils exec vitest run' "$command_log"; then
    echo 'Dangling Storage Test Utils test symlink executed the shared suite.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('libsql harness storage head', () => {});" \
      >> stores/libsql/src/storage/domains/harness/index.test.ts
    git add .
    git commit -q -m 'libsql harness test-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/libsql-harness-test-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains '--filter ./stores/libsql --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/libsql --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/libsql --fail-if-no-match lint' "$command_log"
  assert_contains '--dir stores/libsql exec vitest run' "$command_log"
  assert_contains 'src/storage/domains/harness/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const unreviewedHarnessStorage = true;' \
      > stores/libsql/src/storage/domains/harness/unreviewed.ts
    git add .
    git commit -q -m 'unreviewed libsql harness source'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/libsql-harness-unknown-source-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown LibSQL Harness source unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'stores/libsql/src/storage/domains/harness/unreviewed.ts' "$output"
  assert_contains 'outside the PF-2044 owned source-and-test maps' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown LibSQL Harness source fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { it } from 'vitest';" "it('unreviewed libsql harness', () => {});" \
      > stores/libsql/src/storage/domains/harness/unreviewed.test.ts
    git add .
    git commit -q -m 'unreviewed libsql harness test'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/libsql-harness-unknown-test-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown LibSQL Harness test unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'stores/libsql/src/storage/domains/harness/unreviewed.test.ts' "$output"
  assert_contains 'outside the PF-2044 owned service and runtime contracts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown LibSQL Harness test fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const unreviewed = true;' \
      > pubsub/google-cloud-pubsub/src/unreviewed.ts
    git add .
    git commit -q -m 'unreviewed owned-workspace source'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/unknown-owned-source-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown owned-workspace source unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'pubsub/google-cloud-pubsub/src/unreviewed.ts' "$output"
  assert_contains 'outside the PF-2044 owned source-and-test maps' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown owned-workspace source fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'services:' '  redis:' '    image: unreviewed:latest' \
      > pubsub/redis-streams/docker-compose.yaml
    git add .
    git commit -q -m 'unreviewed owned-workspace Compose change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/unknown-owned-compose-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown owned-workspace Compose change unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'pubsub/redis-streams/docker-compose.yaml' "$output"
  assert_contains 'outside the PF-2044 owned source-and-test maps' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown owned-workspace Compose fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    rm pubsub/google-cloud-pubsub/src/group.test.ts
    ln -s index.ts pubsub/google-cloud-pubsub/src/group.test.ts
    git add .
    git commit -q -m 'replace owned regression with symlink'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/owned-test-symlink-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Symlinked owned regression unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'pubsub/google-cloud-pubsub/src/group.test.ts' "$output"
  assert_contains 'outside the PF-2044 owned service and runtime contracts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Symlinked owned regression fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const clickhouseTableEngines = "conformance-head";' \
      > stores/clickhouse/src/storage/db/utils.ts
    git add .
    git commit -q -m 'clickhouse exhaustive engine-map conformance change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/clickhouse-engine-map-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/clickhouse/src/storage/db/index.test.ts' "$output"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match lint' "$command_log"
  assert_contains '--dir stores/clickhouse exec vitest run' "$command_log"
  assert_contains 'src/storage/db/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const clickhouseDdlHead = true;' \
      >> stores/clickhouse/src/storage/db/index.ts
    git add .
    git commit -q -m 'clickhouse ddl builder conformance change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/clickhouse-ddl-builder-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/clickhouse/src/storage/db/index.test.ts' "$output"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--dir stores/clickhouse exec vitest run' "$command_log"
  assert_contains 'src/storage/db/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const clickhouseWorkflowInitHead = true;' \
      >> stores/clickhouse/src/storage/domains/workflows/index.ts
    git add .
    git commit -q -m 'clickhouse workflow init conformance change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/clickhouse-workflow-init-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/clickhouse/src/storage/db/index.test.ts' "$output"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--dir stores/clickhouse exec vitest run' "$command_log"
  assert_contains 'src/storage/db/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export type CloudflareRecordTypes = { head: true };' \
      > stores/cloudflare/src/kv/storage/types.ts
    git add .
    git commit -q -m 'cloudflare exhaustive record-type conformance change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/cloudflare-record-types-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/cloudflare/src/kv/storage/db/index.test.ts' "$output"
  assert_contains '--filter ./stores/cloudflare --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/cloudflare --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/cloudflare --fail-if-no-match lint' "$command_log"
  assert_contains '--dir stores/cloudflare exec vitest run' "$command_log"
  assert_contains 'src/kv/storage/db/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { it } from 'vitest';" "it('clickhouse db ddl head', () => {});" \
      >> stores/clickhouse/src/storage/db/index.test.ts
    git add .
    git commit -q -m 'clickhouse owned test-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/clickhouse-owned-test-success.log"
  run_fixture "$head_sha" "$output"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/clickhouse --fail-if-no-match lint' "$command_log"
  assert_contains '--dir stores/clickhouse exec vitest run' "$command_log"
  assert_contains 'src/storage/db/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const unreviewedClickhouseHelper = true;' \
      > stores/clickhouse/src/storage/db/unreviewed.ts
    git add .
    git commit -q -m 'unreviewed clickhouse source'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/clickhouse-unknown-source-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown ClickHouse source unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'stores/clickhouse/src/storage/db/unreviewed.ts' "$output"
  assert_contains 'outside the PF-2044 owned source-and-test maps' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown ClickHouse source fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "import { it } from 'vitest';" "it('unreviewed cloudflare kv', () => {});" \
      > stores/cloudflare/src/kv/storage/db/unreviewed.test.ts
    git add .
    git commit -q -m 'unreviewed cloudflare test'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/cloudflare-unknown-test-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'Unknown Cloudflare test unexpectedly passed.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'stores/cloudflare/src/kv/storage/db/unreviewed.test.ts' "$output"
  assert_contains 'outside the PF-2044 owned service and runtime contracts' "$output"
  if [[ -s "$command_log" ]]; then
    echo 'Unknown Cloudflare test fixture executed package commands.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const mongoWorkflows = "guarded";' \
      > stores/mongodb/src/storage/domains/workflows/index.ts
    git add .
    git commit -q -m 'mongodb workflow guard source-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/mongodb-owned-source-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/mongodb/src/storage/index.test.ts' "$output"
  assert_contains '--filter ./stores/mongodb --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/mongodb --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/mongodb --fail-if-no-match lint' "$command_log"
  assert_contains 'mongodb 127.0.0.1:27017' "$service_log"
  assert_contains '--dir stores/mongodb exec vitest run' "$command_log"
  assert_contains 'src/storage/index.test.ts' "$command_log"

  : > "$command_log"
  : > "$service_log"
  output="$test_root/mongodb-missing-service-failure.log"
  set +e
  run_fixture "$head_sha" "$output" MOCK_UNAVAILABLE_SERVICE=mongodb
  status=$?
  set -e
  if (( status == 0 )); then
    echo 'MongoDB fixture unexpectedly passed without its service.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Required mongodb test service is unavailable at 127.0.0.1:27017.' "$output"
  if grep -Fq -- '--dir stores/mongodb exec vitest run' "$command_log"; then
    echo 'MongoDB fixture ran its suite without the service probe.' >&2
    cat "$command_log" >&2
    exit 1
  fi

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const upstashWorkflows = "guarded";' \
      > stores/upstash/src/storage/domains/workflows/index.ts
    git add .
    git commit -q -m 'upstash workflow guard source-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/upstash-owned-source-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/upstash/src/storage/index.test.ts' "$output"
  assert_contains '--filter ./stores/upstash --fail-if-no-match exec tsc --noEmit' "$command_log"
  assert_contains '--filter ./stores/upstash --fail-if-no-match build:lib' "$command_log"
  assert_contains '--filter ./stores/upstash --fail-if-no-match lint' "$command_log"
  assert_contains 'upstash-serverless-redis-http 127.0.0.1:8079' "$service_log"
  assert_contains '--dir stores/upstash exec vitest run' "$command_log"
  assert_contains 'src/storage/index.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' 'export const convexServerStorage = "guarded";' \
      > stores/convex/src/server/storage.ts
    git add .
    git commit -q -m 'convex server storage source-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$service_log"
  output="$test_root/convex-server-storage-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Forcing PF-2044 owned suites to run for source-only changes:' "$output"
  assert_contains 'stores/convex/src/server/storage.test.ts' "$output"
  assert_contains '--dir stores/convex exec vitest run' "$command_log"
  assert_contains 'src/server/storage.test.ts' "$command_log"

  # PF-4233 admits exactly one real-PostgreSQL suite from the nested,
  # separately locked memory integration package. It must run through the
  # trusted generated config against the job's PostgreSQL service, never the
  # package-native config whose global setup compiles LibSQL/Upstash workers.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('memory source-write fence head', () => {});" \
      >> packages/memory/integration-tests/src/source-write-fence-pg.test.ts
    git add .
    git commit -q -m 'exercise PF-4233 memory PostgreSQL suite'
    git rev-parse HEAD
  )"
  : > "$command_log"
  : > "$command_environment_log"
  : > "$config_log"
  : > "$service_log"
  output="$test_root/memory-source-fence-pg-success.log"
  if ! run_fixture "$head_sha" "$output"; then
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Running changed test file in full: packages/memory/integration-tests/src/source-write-fence-pg.test.ts' "$output"
  assert_line_match_count 1 \
    '^--dir packages/memory exec vitest run --config \.pf4233-vitest\.memory-pg\.config\.[^ ]+\.ts --reporter=dot --reporter=json .*integration-tests/src/source-write-fence-pg\.test\.ts$' \
    "$command_log"
  assert_not_contains '--dir packages/memory/integration-tests' "$command_log"
  assert_not_contains 'sibling.test.ts' "$command_log"
  assert_contains \
    $'DB_URL=postgresql://postgres:postgres@127.0.0.1:5434/mastra\t--dir packages/memory exec vitest run' \
    "$command_environment_log"
  assert_contains $'OPENAI_API_KEY=\t--dir packages/memory exec vitest run' "$command_environment_log"
  assert_contains "include: ['integration-tests/src/source-write-fence-pg.test.ts']" "$config_log"
  assert_contains 'globalSetup: []' "$config_log"
  assert_not_contains 'setup.ts' "$config_log"
  assert_contains 'postgres 127.0.0.1:5434' "$service_log"
  if [[ -n "$(find "$fixture_repo/packages/memory" -maxdepth 1 -type f -name '.pf4233-vitest.memory-pg.config.*.ts' -print -quit)" ]]; then
    echo 'Trusted memory PostgreSQL Vitest wrapper was not cleaned up after the suite run.' >&2
    exit 1
  fi

  : > "$command_log"
  output="$test_root/memory-source-fence-pg-unavailable-service.log"
  if run_fixture "$head_sha" "$output" MOCK_UNAVAILABLE_SERVICE=postgres; then
    echo 'PF-4233 memory PostgreSQL suite passed without its PostgreSQL service.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'Required postgres test service is unavailable at 127.0.0.1:5434.' "$output"
  assert_not_contains 'exec vitest run' "$command_log"

  : > "$command_log"
  output="$test_root/memory-source-fence-pg-zero-report.log"
  if run_fixture "$head_sha" "$output" \
    MOCK_ZERO_PACKAGE_CONTRACT_TEST=integration-tests/src/source-write-fence-pg.test.ts; then
    echo 'PF-4233 memory PostgreSQL suite passed with an empty Vitest report.' >&2
    cat "$output" >&2
    exit 1
  fi
  assert_contains 'The PF-4233 memory PostgreSQL suite did not record a passing run.' "$output"

  # Every other nested-package input, including the native config, global
  # setup, manifest, and sibling suites, remains outside the admitted target.
  for memory_integration_input in vitest.config.ts setup.ts package.json src/sibling.test.ts; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$base_sha"
      printf '%s\n' "it('memory source-write fence head', () => {});" \
        >> packages/memory/integration-tests/src/source-write-fence-pg.test.ts
      printf '%s\n' '// unreviewed nested change' \
        >> "packages/memory/integration-tests/$memory_integration_input"
      git add .
      git commit -q -m "reject PF-4233 nested input $memory_integration_input"
      git rev-parse HEAD
    )"
    : > "$command_log"
    : > "$service_log"
    output="$test_root/memory-integration-${memory_integration_input//\//-}-failure.log"
    if run_fixture "$head_sha" "$output"; then
      echo "PF-4233 nested memory input $memory_integration_input unexpectedly passed." >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'These memory integration-test files are outside the PF-4233 single-suite PostgreSQL target:' "$output"
    assert_contains "packages/memory/integration-tests/$memory_integration_input" "$output"
    if grep -Fq -- 'exec vitest run' "$command_log" || [[ -s "$service_log" ]]; then
      echo "PF-4233 nested memory input $memory_integration_input reached a test runner or service probe." >&2
      cat "$command_log" "$service_log" >&2
      exit 1
    fi
  done

  # Fixture typing repairs must run their existing behavior suite, as well as
  # the complete native package gates, without requiring a deployed Convex app.
  for convex_fixture_test in src/schema.test.ts src/server/observational-memory.test.ts; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$base_sha"
      printf '%s\n' "it('fixture typing repair', () => {});" \
        >> "stores/convex/$convex_fixture_test"
      git add .
      git commit -q -m 'convex fixture test-only change'
      git rev-parse HEAD
    )"
    : > "$command_log"
    : > "$service_log"
    output="$test_root/convex-fixture-${convex_fixture_test//\//-}-success.log"
    if ! run_fixture "$head_sha" "$output"; then cat "$output" >&2; exit 1; fi
    assert_contains '--filter ./stores/convex --fail-if-no-match exec tsc --noEmit' "$command_log"
    assert_contains '--filter ./stores/convex --fail-if-no-match build:lib' "$command_log"
    assert_contains '--filter ./stores/convex --fail-if-no-match lint' "$command_log"
    assert_contains '--dir stores/convex exec vitest run' "$command_log"
    assert_contains "$convex_fixture_test" "$command_log"
    if [[ -s "$service_log" ]]; then
      echo 'In-process Convex fixture validation requested a service.' >&2
      cat "$service_log" >&2
      exit 1
    fi

    : > "$command_log"
    output="$test_root/convex-fixture-${convex_fixture_test//\//-}-typecheck-failure.log"
    if run_fixture "$head_sha" "$output" \
      MOCK_FAIL_PACKAGE_CONTRACT_COMMAND='--filter ./stores/convex --fail-if-no-match exec tsc --noEmit'; then
      echo "Failed Convex fixture typecheck passed for $convex_fixture_test." >&2
      exit 1
    fi
    assert_contains '--filter ./stores/convex --fail-if-no-match exec tsc --noEmit' "$command_log"
    assert_not_contains '--dir stores/convex exec vitest run' "$command_log"
  done

  # Each newly owned pair must build/typecheck/lint and execute its public
  # no-network test even when only production source changes.
  for guard_adapter in dsql dynamodb elasticsearch mssql mysql oracledb spanner valkey convex; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$base_sha"
      printf '%s\n' 'export const workflowFixture = "reviewed-head";' \
        > "stores/$guard_adapter/src/storage/domains/workflows/index.ts"
      git add .
      git commit -q -m 'owned unsupported guard source'
      git rev-parse HEAD
    )"
    : > "$command_log"
    : > "$service_log"
    output="$test_root/$guard_adapter-public-guard-success.log"
    if ! run_fixture "$head_sha" "$output"; then cat "$output" >&2; exit 1; fi
    assert_contains "--filter ./stores/$guard_adapter --fail-if-no-match exec tsc --noEmit" "$command_log"
    guard_build=build:lib
    [[ "$guard_adapter" != dsql ]] || guard_build=build
    assert_contains "--filter ./stores/$guard_adapter --fail-if-no-match $guard_build" "$command_log"
    assert_contains "--filter ./stores/$guard_adapter --fail-if-no-match lint" "$command_log"
    assert_contains "--dir stores/$guard_adapter exec vitest run" "$command_log"
    assert_contains 'src/storage/domains/workflows/cancel-guard.test.ts' "$command_log"
    if [[ -s "$service_log" ]]; then
      echo 'No-network guard validation requested a service.' >&2
      cat "$service_log" >&2
      exit 1
    fi
  done

  # Admission must not turn these workspaces into blanket coverage. Unknown
  # source/test, absent/symlinked required test and native command failure all
  # remain red before unrelated green tests can substitute for coverage.
  for rejected_case in unknown-source unknown-test missing-test symlink-test; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$base_sha"
      printf '%s\n' 'export const workflowFixture = "reviewed-head";' \
        > stores/valkey/src/storage/domains/workflows/index.ts
      case "$rejected_case" in
        unknown-source) printf '%s\n' 'export const unreviewed = true;' > stores/valkey/src/unreviewed.ts ;;
        unknown-test) printf '%s\n' "it('unknown', () => {});" > stores/valkey/src/unreviewed.test.ts ;;
        missing-test) rm stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        symlink-test)
          rm stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts
          ln -s index.ts stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts
          ;;
      esac
      git add .
      git commit -q -m "guard policy $rejected_case"
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/guard-$rejected_case-failure.log"
    set +e
    run_fixture "$head_sha" "$output"
    status=$?
    set -e
    if (( status == 0 )); then
      echo "Guard policy $rejected_case unexpectedly passed." >&2
      cat "$output" >&2
      exit 1
    fi
    assert_contains 'stores/valkey/' "$output"
    if [[ -s "$command_log" ]]; then
      echo 'Rejected guard coverage executed package commands.' >&2
      cat "$command_log" >&2
      exit 1
    fi
  done

  # A test-only change must also execute the owning adapter's native gates.
  head_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$base_sha"
    printf '%s\n' "it('additional guard case', () => {});" \
      >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts
    git add .
    git commit -q -m 'guard test-only change'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/guard-test-only-success.log"
  if ! run_fixture "$head_sha" "$output"; then cat "$output" >&2; exit 1; fi
  assert_contains '--filter ./stores/valkey --fail-if-no-match build:lib' "$command_log"
  assert_contains '--dir stores/valkey exec vitest run' "$command_log"
  assert_contains 'src/storage/domains/workflows/cancel-guard.test.ts' "$command_log"

  for failed_command in \
    '--filter ./stores/valkey --fail-if-no-match exec tsc --noEmit' \
    '--filter ./stores/valkey --fail-if-no-match build:lib' \
    '--filter ./stores/valkey --fail-if-no-match lint'; do
    : > "$command_log"
    output="$test_root/guard-native-command-failure.log"
    set +e
    run_fixture "$head_sha" "$output" MOCK_FAIL_PACKAGE_CONTRACT_COMMAND="$failed_command"
    status=$?
    set -e
    if (( status == 0 )); then echo 'Failed native guard command passed.' >&2; exit 1; fi
    assert_contains "$failed_command" "$command_log"
    assert_not_contains '--dir stores/valkey exec vitest run' "$command_log"
  done

  for rejected_case in fetch environment network-import adapter-runtime manifest reflective-construction reflective-alias reflective-destructuring reflective-receiver-alias reflective-global reflective-computed-binding reflective-get; do
    head_sha="$(
      cd "$fixture_repo"
      git reset -q --hard "$base_sha"
      case "$rejected_case" in
        fetch) printf '%s\n' "void fetch('https://example.invalid');" >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        environment) printf '%s\n' 'void process.env.UNAPPROVED_PROVIDER_KEY;' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        network-import) printf '%s\n' "import { connect } from 'node:net';" >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        adapter-runtime)
          printf '%s\n' "import { workflowFixture } from './index';" >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts
          printf '%s\n' "void fetch('https://example.invalid');" >> stores/valkey/src/storage/domains/workflows/index.ts
          ;;
        manifest) printf '%s\n' '{"scripts":{"build:lib":"exit 0"}}' > stores/valkey/package.json ;;
        reflective-construction) printf '%s\n' 'Reflect.construct(WorkflowsValkey, [{}]);' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        reflective-alias) printf '%s\n' 'const construct = Reflect["construct"]; construct(WorkflowsValkey, [{}]);' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        reflective-destructuring) printf '%s\n' 'const { construct } = Reflect; construct(WorkflowsValkey, [{}]);' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        reflective-receiver-alias) printf '%s\n' 'const R = Reflect; R.construct(WorkflowsValkey, [{}]);' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        reflective-global) printf '%s\n' 'globalThis.Reflect.construct(WorkflowsValkey, [{}]);' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        reflective-computed-binding) printf '%s\n' 'const { ["Reflect"]: R } = globalThis; R.construct(WorkflowsValkey, [{}]);' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
        reflective-get) printf '%s\n' 'Reflect.get(globalThis, "Reflect").construct(WorkflowsValkey, [{}]);' >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts ;;
      esac
      git add .
      git commit -q -m "guard boundary $rejected_case"
      git rev-parse HEAD
    )"
    : > "$command_log"
    output="$test_root/guard-$rejected_case-failure.log"
    set +e
    run_fixture "$head_sha" "$output"
    status=$?
    set -e
    if (( status == 0 )); then echo "Guard $rejected_case unexpectedly passed." >&2; cat "$output" >&2; exit 1; fi
    assert_contains 'stores/valkey/' "$output"
    assert_not_contains '--dir stores/valkey exec vitest run' "$command_log"
  done

  # The feature PR introduces the refusal test for the first time. Exercise
  # that real BASE-absent path and a direct-helper attempt to borrow base trust.
  guard_complete_base_sha="$base_sha"
  base_sha="$(
    cd "$fixture_repo"
    git reset -q --hard "$guard_complete_base_sha"
    rm stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts
    printf '%s\n' "import { baseHelper } from './base-helper';" 'export const workflowFixture = true;' \
      > stores/valkey/src/storage/domains/workflows/index.ts
    printf '%s\n' 'export const baseHelper = () => process.env.UNAPPROVED_PROVIDER_KEY;' \
      > stores/valkey/src/storage/domains/workflows/base-helper.ts
    git add .
    git commit -q -m 'native adapter baseline without a guard test'
    git rev-parse HEAD
  )"
  head_sha="$(
    cd "$fixture_repo"
    git checkout "$guard_complete_base_sha" -- stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts
    git commit -q -m 'new guard test imports its mapped adapter'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/guard-new-at-base-success.log"
  if ! run_fixture "$head_sha" "$output"; then cat "$output" >&2; exit 1; fi
  assert_contains '--dir stores/valkey exec vitest run' "$command_log"
  assert_contains 'src/storage/domains/workflows/cancel-guard.test.ts' "$command_log"

  head_sha="$(
    cd "$fixture_repo"
    printf '%s\n' "import { baseHelper } from './base-helper';" "it('direct helper', () => baseHelper());" \
      >> stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts
    git add .
    git commit -q -m 'new guard test directly imports a trusted-base helper'
    git rev-parse HEAD
  )"
  : > "$command_log"
  output="$test_root/guard-direct-base-helper-failure.log"
  set +e
  run_fixture "$head_sha" "$output"
  status=$?
  set -e
  if (( status == 0 )); then echo 'Direct BASE helper bypassed guard provenance.' >&2; cat "$output" >&2; exit 1; fi
  assert_contains 'guard test imports outside the mapped public adapter: ./base-helper' "$output"
  assert_not_contains '--dir stores/valkey exec vitest run' "$command_log"
  base_sha="$guard_complete_base_sha"

  echo 'PapersFlow fork validator fixtures passed.'
}

if [[ "${1:-}" == "--self-test" ]]; then
  run_validator_self_tests
  exit 0
fi

if [[ "${1:-}" == "--self-test-package-contracts" ]]; then
  run_validator_self_tests --package-contracts-only
  exit 0
fi

if [[ "${1:-}" == "--self-test-pf9666-owned-targets" ]]; then
  run_validator_self_tests --pf9666-owned-targets-only
  exit 0
fi

if [[ "${1:-}" == "--print-pf9666-delta" ]]; then
  pf9666_delta_table "${2:?merge base required}" "${3:?head required}"
  exit
fi


run_stagehand_validation_self_test() {
  local script_path test_root test_repo stub_bin command_log base_sha head_sha deleted_test_sha deletion_log
  local restored_test_sha renamed_test_sha rename_log
  script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
  test_root="$(mktemp -d)"
  test_repo="$test_root/repo"
  stub_bin="$test_root/bin"
  command_log="$test_root/commands.log"
  trap 'rm -rf "$test_root"' RETURN

  mkdir -p "$test_repo/browser/stagehand/src/__tests__" "$test_repo/packages/core/src" "$stub_bin"
  cat > "$stub_bin/pnpm" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "${VALIDATION_COMMAND_LOG:?}"

if [[ "$*" == *'--dir packages/core exec vitest list '* ]]; then
  test_file="${!#}"
  absolute_file="$(pwd)/packages/core/$test_file"
  if [[ "$*" == *'duplicate leaf$'* ]]; then
    printf '[{"name":"passing sibling > duplicate leaf","file":"%s"},{"name":"second sibling > duplicate leaf","file":"%s"}]\n' \
      "$absolute_file" "$absolute_file"
  else
    printf '[{"name":"outer suite > inner suite > unique nested case","file":"%s"}]\n' "$absolute_file"
  fi
  exit 0
fi

if [[ "$*" == *'--dir packages/core exec vitest run '* ]]; then
  test_file="${!#}"
  absolute_file="$(pwd)/packages/core/$test_file"
  output_file=''
  for argument in "$@"; do
    if [[ "$argument" == --outputFile.json=* ]]; then
      output_file="${argument#--outputFile.json=}"
    fi
  done
  : "${output_file:?Vitest JSON output path is required}"
  printf '{"numPassedTests":1,"numFailedTests":0,"testResults":[{"name":"%s","assertionResults":[{"status":"passed","ancestorTitles":["outer suite","inner suite"],"title":"unique nested case"}]}]}\n' \
    "$absolute_file" > "$output_file"
fi
STUB
  chmod +x "$stub_bin/pnpm"

  git -C "$test_repo" init --quiet
  git -C "$test_repo" config user.email validator@example.invalid
  git -C "$test_repo" config user.name 'Fork validator self-test'
  printf '{"name":"@mastra/stagehand"}\n' > "$test_repo/browser/stagehand/package.json"
  printf '{"name":"@mastra/core"}\n' > "$test_repo/packages/core/package.json"
  printf 'export type BrowserConfig = {}\n' > "$test_repo/browser/stagehand/src/types.ts"
  printf 'export {}\n' > "$test_repo/browser/stagehand/src/__tests__/profile-lifecycle.test.ts"
  git -C "$test_repo" add .
  git -C "$test_repo" commit --quiet -m base
  base_sha="$(git -C "$test_repo" rev-parse HEAD)"
  printf 'export type BrowserConfig = { recording?: boolean }\n' > "$test_repo/browser/stagehand/src/types.ts"
  git -C "$test_repo" commit --quiet -am head
  head_sha="$(git -C "$test_repo" rev-parse HEAD)"

  (
    cd "$test_repo"
    PATH="$stub_bin:$PATH" VALIDATION_COMMAND_LOG="$command_log" BASE_SHA="$base_sha" HEAD_SHA="$head_sha" \
      bash "$script_path"
  )

  grep -Fx -- 'build:core' "$command_log"
  grep -Fx -- '--filter ./browser/stagehand --fail-if-no-match build' "$command_log"
  grep -Fx -- '--filter ./browser/stagehand --fail-if-no-match lint' "$command_log"
  grep -Fx -- \
    '--dir browser/stagehand exec vitest run --reporter=dot --exclude src/__tests__/profile-lifecycle.test.ts' \
    "$command_log"

  rm "$test_repo/browser/stagehand/src/__tests__/profile-lifecycle.test.ts"
  git -C "$test_repo" commit --quiet -am 'delete browser-dependent test'
  deleted_test_sha="$(git -C "$test_repo" rev-parse HEAD)"
  deletion_log="$test_root/deletion.log"
  if (
    cd "$test_repo"
    PATH="$stub_bin:$PATH" VALIDATION_COMMAND_LOG="$command_log" BASE_SHA="$head_sha" HEAD_SHA="$deleted_test_sha" \
      bash "$script_path"
  ) 2> "$deletion_log"; then
    echo 'Stagehand fork validation accepted deletion of profile-lifecycle.test.ts.' >&2
    return 1
  fi
  grep -Fx -- 'browser/stagehand/src/__tests__/profile-lifecycle.test.ts' "$deletion_log"
  grep -F -- 'Failing closed instead of' "$deletion_log"

  printf 'export {}\n' > "$test_repo/browser/stagehand/src/__tests__/profile-lifecycle.test.ts"
  git -C "$test_repo" add browser/stagehand/src/__tests__/profile-lifecycle.test.ts
  git -C "$test_repo" commit --quiet -m 'restore browser-dependent test'
  restored_test_sha="$(git -C "$test_repo" rev-parse HEAD)"
  git -C "$test_repo" mv \
    browser/stagehand/src/__tests__/profile-lifecycle.test.ts \
    browser/stagehand/src/profile-lifecycle.ts
  git -C "$test_repo" commit --quiet -m 'rename browser-dependent test'
  renamed_test_sha="$(git -C "$test_repo" rev-parse HEAD)"
  rename_log="$test_root/rename.log"
  if (
    cd "$test_repo"
    PATH="$stub_bin:$PATH" VALIDATION_COMMAND_LOG="$command_log" \
      BASE_SHA="$restored_test_sha" HEAD_SHA="$renamed_test_sha" bash "$script_path"
  ) 2> "$rename_log"; then
    echo 'Stagehand fork validation accepted renaming profile-lifecycle.test.ts.' >&2
    return 1
  fi
  grep -Fx -- 'browser/stagehand/src/__tests__/profile-lifecycle.test.ts' "$rename_log"
  grep -F -- 'Failing closed instead of' "$rename_log"
  echo 'Stagehand fork-validation self-test passed.'
}

validation_started_at=$SECONDS
validation_budget_seconds=$((50 * 60))
validation_reserve_seconds=120

remaining_validation_seconds() {
  local maximum_seconds="$1"
  local elapsed_seconds=$((SECONDS - validation_started_at))
  local available_seconds=$((validation_budget_seconds - elapsed_seconds - validation_reserve_seconds))

  if (( available_seconds <= 0 )); then
    return 1
  fi
  if (( available_seconds < maximum_seconds )); then
    printf '%s\n' "$available_seconds"
  else
    printf '%s\n' "$maximum_seconds"
  fi
}

run_with_validation_budget() {
  local maximum_seconds="$1"
  shift
  local timeout_seconds

  if ! timeout_seconds="$(remaining_validation_seconds "$maximum_seconds")"; then
    echo "Validation budget exhausted before: $*" >&2
    return 124
  fi
  timeout --kill-after=30s "${timeout_seconds}s" "$@"
}

run_isolated_vitest_case() {
  local test_workspace="$1"
  local vitest_file="$2"
  local test_name="$3"
  local test_pattern="$4"
  local expected_test=""
  local list_result=""
  local status=0
  local test_result=""
  local timeout_seconds=""

  list_result="$(mktemp)"
  expected_test="$(mktemp)"
  test_result="$(mktemp)"

  if ! timeout_seconds="$(remaining_validation_seconds 240)"; then
    echo "Validation budget exhausted before collecting Agent signal test: $test_name" >&2
    rm -f "$list_result" "$expected_test" "$test_result"
    return 124
  fi

  echo "Collecting changed Agent signal test: $test_name"
  if timeout --kill-after=30s "${timeout_seconds}s" \
    pnpm --dir "$test_workspace" exec vitest list \
      --json -t "$test_pattern" "$vitest_file" > "$list_result"; then
    status=0
  else
    status=$?
    echo "Vitest could not collect the selected Agent signal case: $test_name" >&2
    rm -f "$list_result" "$expected_test" "$test_result"
    return "$status"
  fi

  if ! node - "$list_result" "$expected_test" "$test_name" <<'NODE'
const fs = require('node:fs');
const path = require('node:path');

try {
  const listed = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const selectedTitle = process.argv[4];
  if (!Array.isArray(listed)) {
    throw new Error('Vitest list did not return an array.');
  }
  if (listed.length !== 1) {
    throw new Error(
      `Expected exactly one collected Vitest test for ${JSON.stringify(selectedTitle)}; found ${listed.length}.`,
    );
  }

  const [expected] = listed;
  if (!expected || typeof expected.name !== 'string' || typeof expected.file !== 'string') {
    throw new Error('Vitest list returned an entry without a test name and file.');
  }
  fs.writeFileSync(
    process.argv[3],
    JSON.stringify({
      file: path.resolve(expected.file),
      name: expected.name,
    }),
  );
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exit(1);
}
NODE
  then
    echo "The selected Agent signal case is not uniquely collectable; failing closed." >&2
    rm -f "$list_result" "$expected_test" "$test_result"
    return 1
  fi

  if ! timeout_seconds="$(remaining_validation_seconds 240)"; then
    echo "Validation budget exhausted before Agent signal test: $test_name" >&2
    rm -f "$list_result" "$expected_test" "$test_result"
    return 124
  fi

  echo "Running changed Agent signal test in isolation: $test_name"
  if timeout --kill-after=30s "${timeout_seconds}s" \
    pnpm --dir "$test_workspace" exec vitest run \
      --reporter=dot --reporter=json --outputFile.json="$test_result" \
      -t "$test_pattern" "$vitest_file"; then
    status=0
  else
    status=$?
  fi

  if (( status == 0 )); then
    if node - "$test_result" "$expected_test" "$test_name" <<'NODE'
const fs = require('node:fs');
const path = require('node:path');

try {
  const result = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const expected = JSON.parse(fs.readFileSync(process.argv[3], 'utf8'));
  const selectedTitle = process.argv[4];
  const passed = [];

  for (const testFile of result.testResults ?? []) {
    for (const assertion of testFile.assertionResults ?? []) {
      if (assertion.status === 'passed') passed.push({ assertion, file: testFile.name });
    }
  }

  if (result.numPassedTests !== 1 || result.numFailedTests !== 0 || passed.length !== 1) {
    throw new Error(
      `Expected exactly one passing Vitest assertion and no failures; reporter recorded ` +
        `${result.numPassedTests ?? 0} passed, ${result.numFailedTests ?? 0} failed, and ` +
        `${passed.length} passing assertion entries.`,
    );
  }

  const [{ assertion, file }] = passed;
  const reporterIdentity = [...(assertion.ancestorTitles ?? []), assertion.title].join(' > ');
  if (assertion.title !== selectedTitle) {
    throw new Error(
      `Vitest passed ${JSON.stringify(assertion.title)} instead of selected case ${JSON.stringify(selectedTitle)}.`,
    );
  }
  if (reporterIdentity !== expected.name) {
    throw new Error(
      `Vitest reporter identity ${JSON.stringify(reporterIdentity)} does not match collected identity ` +
        `${JSON.stringify(expected.name)}.`,
    );
  }
  if (typeof file !== 'string' || path.resolve(file) !== expected.file) {
    throw new Error(
      `Vitest reporter file ${JSON.stringify(file)} does not match collected file ${JSON.stringify(expected.file)}.`,
    );
  }
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exit(1);
}
NODE
    then
      status=0
    else
      status=$?
    fi
  fi

  rm -f "$list_result" "$expected_test" "$test_result"
  return "$status"
}

run_vitest_selection_regressions() (
  local duplicate_file=""
  local fixture_dir=""
  local test_log=""
  local test_workspace="packages/core"
  local unique_file=""

  if [[ ! -f "$test_workspace/package.json" ]]; then
    echo "Vitest selection self-test requires the packages/core workspace." >&2
    return 1
  fi

  fixture_dir="$(mktemp -d "$test_workspace/src/papersflow-vitest-selection.XXXXXX")"
  test_log="$(mktemp)"
  trap 'rm -rf "$fixture_dir"; rm -f "$test_log"' EXIT

  unique_file="$fixture_dir/unique-nested.test.ts"
  cat > "$unique_file" <<'TEST'
import { describe, expect, it } from 'vitest';

describe('outer suite', () => {
  describe('inner suite', () => {
    it('unique nested case', () => {
      expect(true).toBe(true);
    });
  });
});
TEST

  run_isolated_vitest_case \
    "$test_workspace" "${unique_file#"$test_workspace"/}" \
    'unique nested case' 'unique nested case$'

  duplicate_file="$fixture_dir/duplicate-leaf.test.ts"
  cat > "$duplicate_file" <<'TEST'
import { describe, expect, it } from 'vitest';

describe('passing sibling', () => {
  it('duplicate leaf', () => {
    expect(true).toBe(true);
  });
});

describe('second sibling', () => {
  it('duplicate leaf', () => {
    expect(true).toBe(true);
  });
});
TEST

  if run_isolated_vitest_case \
    "$test_workspace" "${duplicate_file#"$test_workspace"/}" \
    'duplicate leaf' 'duplicate leaf$' > "$test_log" 2>&1; then
    echo "Duplicate-leaf Vitest selection unexpectedly passed." >&2
    return 1
  fi
  if ! grep -Fq 'Expected exactly one collected Vitest test for "duplicate leaf"; found 2.' "$test_log"; then
    echo "Duplicate-leaf Vitest selection failed for an unexpected reason:" >&2
    cat "$test_log" >&2
    return 1
  fi

  echo "Vitest selection regressions passed: unique nested identity and duplicate-leaf fail-closed behavior."
  rm -rf "$fixture_dir"
  rm -f "$test_log"
  trap - EXIT
)

run_upstream_sync_validation() {
  local expected_lane="${1:?validation lane is required}"
  local issue_key="${2:?issue key is required}"
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  local admission_output merge_base_sha path
  admission_output="$(mktemp)"
  GITHUB_OUTPUT="$admission_output" classify_install_lane
  if ! grep -Fxq "lane=$expected_lane" "$admission_output"; then
    echo "$issue_key dedicated validation ran without exact admission." >&2
    rm -f "$admission_output"
    return 1
  fi
  rm -f "$admission_output"

  if [[ "$expected_lane" == pf4051-upstream-sync ]]; then
    # Exact admission already checked the trusted shared main commit.
    # Whitespace belongs to the current upstream delta from its source parent.
    merge_base_sha="$(git rev-parse "$HEAD_SHA^1")"
  elif [[ "$expected_lane" == pf6640-upstream-sync ]]; then
    # PF-6640: official upstream f3e1b23 itself carries whitespace errors in
    # generated provider docs and a vendored font license. Check only what the
    # reviewed merge adds on top of its official upstream parent.
    merge_base_sha="$(git rev-parse "$HEAD_SHA^2")"
  elif [[ "$expected_lane" == pf11637-upstream-sync ]]; then
    # The correction's only parent is the reviewed merge. Its second parent
    # is official upstream, so this covers both reconciliation and docs.
    merge_base_sha="$(git rev-parse "$HEAD_SHA^1^2")"
  else
    merge_base_sha="$(git merge-base "$BASE_SHA" "$HEAD_SHA")"
  fi
  git diff --check "${merge_base_sha}..${HEAD_SHA}"

  # The upstream AgentController surface is additive. These Harness v1 paths
  # are the fork-owned compatibility boundary and must remain real tracked
  # files in the proposed tree.
  while IFS= read -r path; do
    if ! git_regular_file_at_revision "$HEAD_SHA" "$path"; then
      echo "$issue_key removed or replaced a required Harness/AgentController boundary: $path" >&2
      return 1
    fi
  done <<'EOF'
packages/core/src/harness/v1/contracts.ts
packages/core/src/harness/v1/harness.ts
packages/core/src/harness/v1/index.ts
packages/core/src/harness/v1/session.ts
packages/core/src/agent-controller/agent-controller.ts
packages/core/src/agent-controller/index.ts
packages/server/src/server/handlers/harness.ts
packages/server/src/server/handlers/agent-controller.ts
packages/server/src/server/server-adapter/routes/harness.ts
packages/server/src/server/server-adapter/routes/agent-controller.ts
client-sdks/client-js/src/resources/harness.ts
client-sdks/client-js/src/resources/agent-controller.ts
docs/src/content/en/docs/harness/overview.mdx
EOF

  echo 'Building and typechecking the preserved and adopted runtime boundaries.'
  # Turbo builds the core package's internal workspace dependencies. A fresh
  # runner has no dist artifacts, so typechecking before this build produces
  # cascading false missing-module errors from @internal/* and schema-compat.
  run_with_validation_budget 900 pnpm run build:core
  run_with_validation_budget 900 pnpm --filter @mastra/core --fail-if-no-match check
  run_with_validation_budget 900 pnpm run build:server
  if [[ "$expected_lane" == pf11637-upstream-sync ]]; then
    # The JS and React clients import Factory's built exports. The server
    # build doesn't include this workspace or its icons dependency.
    run_with_validation_budget 600 pnpm turbo build --filter @internal/factory-contract
  fi
  run_with_validation_budget 900 pnpm --filter @mastra/client-js --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter @mastra/react --fail-if-no-match build:js
  # The split SDK imports workspace packages through their built exports.
  # Build the complete SDK/TUI dependency graph before either tsc invocation;
  # otherwise a clean runner has no dist declarations for packages such as
  # MCP, LibSQL, observability, DuckDB, and FastEmbed.
  run_with_validation_budget 900 pnpm run build:mastracode
  run_with_validation_budget 600 pnpm --filter @mastra/code-sdk --fail-if-no-match check
  run_with_validation_budget 600 pnpm --filter mastracode --fail-if-no-match check
  run_with_validation_budget 600 pnpm --filter @mastra/slack --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter @mastra/vercel --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter @mastra/core --fail-if-no-match lint
  run_with_validation_budget 600 pnpm --filter @mastra/server --fail-if-no-match lint
  run_with_validation_budget 600 pnpm --filter @mastra/client-js --fail-if-no-match lint
  run_with_validation_budget 600 pnpm --filter @mastra/react --fail-if-no-match lint
  run_with_validation_budget 600 pnpm --filter @mastra/code-sdk --fail-if-no-match lint
  run_with_validation_budget 600 pnpm --filter mastracode --fail-if-no-match lint
  run_with_validation_budget 600 pnpm --filter @mastra/slack --fail-if-no-match typecheck
  run_with_validation_budget 600 pnpm --filter @mastra/vercel --fail-if-no-match lint
  if [[ "$expected_lane" == pf4051-upstream-sync ]]; then
    run_with_validation_budget 600 pnpm run check:core-imports packages/server
  elif [[ "$expected_lane" == pf4163-upstream-sync || "$expected_lane" == pf4402-upstream-sync || "$expected_lane" == pf5928-upstream-sync || "$expected_lane" == pf6640-upstream-sync || "$expected_lane" == pf11637-upstream-sync ]]; then
    run_standard_server_core_imports_check 600 --filter @mastra/server --fail-if-no-match
  else
    run_with_validation_budget 600 pnpm --filter @mastra/server --fail-if-no-match check:core-imports
  fi
  run_with_validation_budget 600 pnpm --filter @mastra/server --fail-if-no-match check:permissions
  run_with_validation_budget 600 pnpm --filter @mastra/server --fail-if-no-match generate:route-types
  run_with_validation_budget 600 pnpm --filter @mastra/server --fail-if-no-match generate:api-cli-route-metadata
  if ! git diff --exit-code "$HEAD_SHA" -- \
    client-sdks/client-js/src/route-types.generated.ts \
    packages/cli/src/commands/api/route-metadata.generated.ts \
    packages/core/src/auth/ee/interfaces/permissions.generated.ts \
    packages/_internals/auth/src/ee/interfaces/permissions.generated.ts; then
    echo "$issue_key generated route or permission artifacts are stale." >&2
    return 1
  fi

  echo 'Running the Harness v1, AgentController, workflow, and reconciliation suites.'
  run_with_validation_budget 1200 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/harness/v1 src/agent-controller src/workflows/evented
  run_with_validation_budget 1200 pnpm run test:mastracode
  run_with_validation_budget 600 \
    pnpm --dir client-sdks/client-js exec vitest run --reporter=dot \
      src/resources/harness.test.ts src/resources/agent-controller.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/handlers/harness.test.ts src/server/handlers/agent-controller.test.ts \
      src/server/server-adapter/routes/agent-controller.test.ts
  run_with_validation_budget 600 \
    pnpm --dir client-sdks/react exec vitest run --reporter=dot \
      src/agent/hooks.test.ts src/voice/use-speech-recognition.test.ts
  run_with_validation_budget 600 \
    pnpm --dir channels/slack exec vitest run --reporter=dot \
      src/__tests__/legacy-tool-display.test.ts
  run_with_validation_budget 600 \
    pnpm --dir workspaces/vercel exec vitest run --reporter=dot src/serverless/index.test.ts

  if [[ -f scripts/affected-tests.test.ts ]]; then
    run_with_validation_budget 600 pnpm exec vitest run --reporter=dot scripts/affected-tests.test.ts
  fi
  run_with_validation_budget 60 node scripts/affected-tests.mjs --self-test-symbol-exports

  echo "$issue_key dedicated upstream-sync validation passed."
}

run_pf558_upstream_sync_validation() {
  run_upstream_sync_validation pf558-upstream-sync PF-558
}

run_pf2009_upstream_sync_validation() {
  run_upstream_sync_validation pf2009-upstream-sync PF-2009
}

run_pf4051_upstream_sync_validation() {
  run_upstream_sync_validation pf4051-upstream-sync PF-4051

  echo 'Building/linting the PF-4051 workspace and testing the selected reconciliation boundaries.'
  run_with_validation_budget 1200 pnpm run build
  run_with_validation_budget 300 pnpm exec node "$PACKED_DECLARATION_CHECK" --package packages/agent-builder
  run_with_validation_budget 900 pnpm run lint
  # The dedicated sync lane exits before generic changed-workspace ownership.
  # Execute the native package contracts explicitly against the frozen source.
  run_with_validation_budget 120 node --check packages/_types-builder/src/index.js
  run_with_validation_budget 120 node --check packages/_types-builder/src/replace-types.js
  run_with_validation_budget 300 pnpm exec oxlint packages/_types-builder/src/index.js packages/_types-builder/src/replace-types.js
  run_with_validation_budget 600 pnpm exec tsc --project scripts/tsconfig.json --noEmit
  run_with_validation_budget 600 pnpm exec vitest run --reporter=dot scripts/types-builder.test.ts
  run_with_validation_budget 600 pnpm --filter ./packages/agent-builder --fail-if-no-match check
  run_with_validation_budget 600 pnpm --filter ./packages/agent-builder --fail-if-no-match check:fixtures
  run_with_validation_budget 600 pnpm --dir packages/agent-builder exec vitest run --reporter=dot src/agent-builder.test.ts
  run_with_validation_budget 600 pnpm --filter ./packages/server --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --dir client-sdks/client-js exec tsc-files --noEmit \
    src/route-types.generated.ts src/types.ts src/resources/harness.ts src/resources/agent.test.ts
  run_with_validation_budget 600 pnpm --dir packages/cli exec tsc-files --noEmit \
    src/commands/api/route-metadata.generated.ts src/commands/api/index.ts src/commands/api/descriptors.test.ts
  run_with_validation_budget 600 pnpm --dir packages/cli exec vitest run --reporter=dot \
    src/commands/api/descriptors.test.ts src/services/service.file.test.ts
  run_with_validation_budget 600 pnpm --dir packages/playground-ui typecheck
  run_with_validation_budget 600 pnpm --dir packages/playground typecheck
  # The root lint task deliberately excludes the Playground application.
  run_with_validation_budget 600 pnpm --dir packages/playground lint
  run_with_validation_budget 600 pnpm --dir mastracode/factory-ui typecheck
  run_with_validation_budget 600 pnpm --dir mastracode/factory check
  # Web has its own pnpm root and lockfile, outside the monorepo install.
  run_with_validation_budget 600 pnpm --dir mastracode/web install --frozen-lockfile --ignore-scripts
  run_with_validation_budget 600 pnpm --dir mastracode/web check
  run_with_validation_budget 900 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/durable/__tests__/durable-agent-cross-process-abort.test.ts \
      src/agent/durable/__tests__/suspended-run-discovery.test.ts \
      src/agent/durable/run-registry.test.ts \
      src/agent/durable/workflows/steps/signal-drain.test.ts \
      src/agent/durable/workflows/steps/tool-approval-recall.test.ts \
      src/events/caching-pubsub.test.ts \
      src/agent/durable/workflows/steps/tool-call-approval-context.test.ts \
      src/agent/durable/utils/resolve-runtime-approval.test.ts \
      src/tools/approval.test.ts \
      src/stream/base/output.test.ts \
      src/storage/domains/workflows/inmemory-persist.test.ts \
      src/storage/types.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/storage/workflow-snapshot.test.ts \
      src/workflows/default.test.ts \
      src/workflows/dynamic/validate/index.test.ts \
      src/mastra/add-dynamic-workflows-bundle.test.ts \
      src/workflows/scheduler/definition-hash.test.ts \
      src/loop/workflows/prune-snapshot.test.ts \
      src/loop/test-utils/aimock/scenarios/optional-agent-stages.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/optional-stages-approval.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/optional-stages-cancellation.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/optional-stages-mutable.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/evented-sequential-approval.scenario.test.ts
  run_with_validation_budget 600 \
    pnpm --dir stores/convex exec vitest run --reporter=dot src/server/storage.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/memory exec vitest run --reporter=dot \
      src/processors/observational-memory/__tests__/sync-end-of-turn-observation.test.ts
  run_with_validation_budget 600 \
    pnpm --dir workspaces/platform-workspace exec vitest run --reporter=dot \
      src/sandbox.test.ts src/provider.test.ts
  run_with_validation_budget 600 \
    pnpm --filter @mastra/platform-workspace --fail-if-no-match test:types
  run_with_validation_budget 600 \
    pnpm --dir stores/valkey exec vitest run --reporter=dot src/index.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/schemas/dynamic-workflows.test.ts src/server/handlers/dynamic-workflows.test.ts
  run_with_validation_budget 600 \
    pnpm --dir stores/libsql exec vitest run --reporter=dot \
      src/storage/domains/workflows/atomic-resume.test.ts src/storage/index.test.ts \
      -t 'atomic.*resume|workflow-state guard|expected .* guard does not match|stale claim after suspended'
  run_with_validation_budget 600 \
    env POSTGRES_HOST="${POSTGRES_HOST:-127.0.0.1}" POSTGRES_PORT="${POSTGRES_PORT:-5434}" \
      pnpm --dir stores/pg exec vitest run --reporter=dot \
        src/storage/domains/workflows/atomic-resume.test.ts src/storage/index.test.ts \
        -t 'atomic.*resume|workflow-state guard|expected .* guard does not match|stale claim after suspended|read/write pools'
  run_with_validation_budget 600 \
    env POSTGRES_HOST="${POSTGRES_HOST:-127.0.0.1}" POSTGRES_PORT="${POSTGRES_PORT:-5434}" \
      pnpm --dir stores/pg exec vitest run --reporter=dot \
        src/storage/index.pinned-init.test.ts src/storage/enabled-domains.test.ts \
        src/storage/index.vnext.test.ts src/storage/domains/thread-state/index.test.ts \
        src/storage/domains/memory/read-fail-closed.test.ts \
        src/storage/domains/memory/working-memory-snapshot.test.ts \
        src/storage/domains/memory/lock-order.test.ts \
        src/storage/domains/memory/clone-rollback.test.ts
  run_with_validation_budget 900 \
    pnpm --dir workflows/inngest exec vitest run --no-isolate --reporter=dot \
      src/__tests__/create-inngest-agent.test.ts \
      src/durable-agent/create-inngest-agentic-workflow.test.ts \
      src/durable-agent/create-inngest-agentic-workflow.scorers.test.ts \
      src/workflow-failure-transport.test.ts
  run_with_validation_budget 600 \
    pnpm --dir pubsub/redis-streams exec vitest run --reporter=dot \
      src/connection-and-cleanup.test.ts \
      src/pubsub-ack-audit.test.ts

  echo 'Running incoming runtime, storage, Factory, and UI regressions.'
  run_with_validation_budget 900 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/agent-processor.test.ts src/processors/runner.test.ts \
      src/agent/__tests__/agent-response-cache.test.ts \
      src/agent/__tests__/processor-workflow-stream-capability.test.ts \
      src/agent/__tests__/workspace-tool-context.test.ts \
      src/agent/__tests__/agentic-loop-snapshot-lifecycle.test.ts \
      src/agent/durable/step-start-chunk-shape.test.ts \
      src/agent/message-list/tests/message-list-v6.test.ts \
      src/agent/message-list/utils/provider-compat.test.ts \
      src/browser/__tests__/cli-handler.test.ts \
      src/datasets/experiment/__tests__/executor.test.ts \
      src/datasets/experiment/__tests__/runExperiment.test.ts \
      src/llm/model/model.test.ts \
      src/loop/workflows/agentic-execution/llm-execution-step.test.ts \
      src/loop/workflows/stream.test.ts \
      src/tools/tool-builder/schema-compat-validation.test.ts \
      src/workspace/tools/__tests__/execute-command.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/a2a/tasks.test.ts src/server/handlers/a2a-memory.test.ts \
      src/server/handlers/a2a.test.ts src/server/server-adapter/api-schema-manifest.test.ts
  run_with_validation_budget 600 \
    pnpm --dir server-adapters/hono exec vitest run --reporter=dot \
      src/__tests__/hono-adapter.test.ts \
      -t 'should strip mastra__resourceId|should strip reserved keys'
  run_with_validation_budget 600 \
    pnpm --dir packages/rag exec vitest run --reporter=dot src/document/transformers/character.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/playground-ui exec vitest run --reporter=dot \
      src/domains/traces/components/__tests__/no-traces-info.test.tsx \
      src/ds/components/Combobox/combobox.test.tsx \
      src/ds/components/Section/section.test.tsx \
      src/ds/components/SettingsLayout/settings-layout.test.tsx \
      src/ds/components/ai/tool-call/tool-call.test.tsx
  run_with_validation_budget 600 \
    pnpm --dir packages/playground exec vitest run --reporter=dot \
      src/pages/agent-builder/__tests__/empty-collections.test.tsx \
      src/domains/experiments/components/__tests__/rerun-experiment-button.msw.test.tsx \
      src/pages/experiments/__tests__/experiments-compare.msw.test.tsx \
      src/pages/experiments/__tests__/experiments-run.msw.test.tsx \
      src/domains/experiments/__tests__/experiment-item-route.msw.test.tsx
  run_with_validation_budget 900 \
    pnpm --dir mastracode/factory-ui exec vitest run --reporter=dot \
      src/ui/domains/chat/components/__tests__/ChannelOriginBadge.msw.test.tsx \
      src/ui/domains/chat/components/__tests__/TranscriptMessageMeta.msw.test.tsx \
      src/ui/domains/chat/components/__tests__/TranscriptSender.msw.test.tsx \
      src/ui/domains/chat/components/__tests__/TranscriptToolRows.msw.test.tsx \
      src/ui/domains/chat/components/transcript-parts.test.ts \
      src/ui/domains/chat/services/__tests__/message-author.test.ts \
      src/ui/domains/chat/services/__tests__/transcript.test.ts \
      src/ui/domains/settings/components/__tests__/ModelPacksSection.msw.test.tsx \
      src/ui/domains/workspaces/components/__tests__/UserSessionFilters.msw.test.tsx \
      src/ui/domains/workspaces/services/__tests__/sessionFilters.test.ts
  run_with_validation_budget 900 \
    pnpm --dir mastracode/factory exec vitest run --reporter=dot \
      src/auth.test.ts src/auth-seam.test.ts src/boards/registry.test.ts src/boards/transition-policy.test.ts \
      src/factory.test.ts src/workspace.test.ts src/routes/work-items.test.ts \
      src/session/org-seed-fail-open.test.ts src/session/memory-settings-hydration.test.ts \
      src/integrations/github/default-rules.test.ts src/integrations/github/integration.test.ts \
      src/integrations/github/rules.test.ts src/integrations/issue-reconciler.test.ts \
      src/integrations/linear/default-rules.test.ts src/integrations/linear/integration.test.ts \
      src/integrations/linear/rules.test.ts src/integrations/platform/github/integration.test.ts \
      src/integrations/platform/linear/integration.test.ts src/integrations/slack/slack.test.ts \
      src/integrations/slack/integration.test.ts \
      src/rules/defaults.test.ts src/rules/dispatcher.test.ts src/rules/processor.test.ts \
      src/rules/resolve.test.ts src/rules/start-coordinator.test.ts src/rules/tools.test.ts \
      src/rules/transition-service.test.ts src/rules/validation.test.ts src/supervisor/read-tools.test.ts
  run_with_validation_budget 600 \
    pnpm --dir mastracode/web exec vitest run --reporter=dot src/mastra/index.test.ts
  # These voice suites mock hosted SDKs or connect only to their local WebSocket fixture.
  run_with_validation_budget 600 \
    pnpm --dir voice/google-gemini-live-api exec vitest run --reporter=dot src/index.test.ts
  run_with_validation_budget 600 \
    pnpm --dir voice/openai-realtime-api exec vitest run --reporter=dot \
      src/connection.test.ts src/connection.integration.test.ts

  echo 'PF-4051 workspace build/lint and selected reconciliation validation passed.'
}

run_reconciled_core_memory_mcp_inngest_validation() {
  local issue_key="${1:?issue key is required}"

  echo "Running ${issue_key} reconciled Core (durable, evented workflows, classifier, tool output validation), Memory, MCP, Server, client-js, and Inngest suites."
  run_with_validation_budget 900 pnpm --filter @mastra/server --fail-if-no-match lint
  run_with_validation_budget 900 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/server-adapter/fetch-pattern.test.ts \
      src/server/server-adapter/index.test.ts \
      src/server/server-adapter/routes/route-types-generation.test.ts \
      src/server/server-adapter/api-schema-manifest.test.ts \
      src/server/server-adapter/framework-public-matcher.test.ts \
      src/server/auth/helpers.test.ts \
      src/server/handlers/system.test.ts
  run_with_validation_budget 1800 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/classifier \
      src/agent/durable/__tests__/durable-agent-request-context.test.ts \
      src/agent/durable/__tests__/observe-detach.test.ts \
      src/agent/durable/__tests__/resume-api.test.ts \
      src/agent/durable/utils/serialize-state.test.ts \
      src/loop/workflows/agentic-execution/llm-execution-step.test.ts \
      src/tools/tool-builder/builder.e2e.test.ts \
      src/events/caching-pubsub.test.ts \
      src/workflows/concurrent-resume.test.ts \
      src/workflows/__tests__/classifier-workflow.test.ts
  run_with_validation_budget 900 pnpm run build:memory
  run_with_validation_budget 900 \
    pnpm --dir packages/memory exec vitest run --reporter=dot \
      src/clone-thread-om.test.ts \
      src/processors/observational-memory/__tests__/observational-memory-api.test.ts \
      src/processors/observational-memory/__tests__/marker-persistence.test.ts \
      src/processors/observational-memory/__tests__/om-error-and-persistence.test.ts \
      src/tools/om-tools.test.ts \
      src/tools/working-memory.test.ts \
      src/processors/observational-memory/__tests__/retry.test.ts \
      src/index.test.ts
  run_with_validation_budget 900 pnpm run build:mcp
  run_with_validation_budget 900 \
    pnpm --dir packages/mcp exec vitest run --reporter=dot \
      src/server/server-http.test.ts \
      src/server/server-resource-cache.test.ts \
      src/server/server-tracing.test.ts \
      src/client/client.test.ts \
      src/client/configuration.test.ts
  run_with_validation_budget 600 \
    pnpm --dir client-sdks/client-js exec vitest run --reporter=dot \
      src/resources/agent.client-tools.test.ts

  # Inngest e2e suites need a local dev-server binary; build the reconciled package.
  run_with_validation_budget 900 \
    pnpm --filter ./workflows/inngest --fail-if-no-match build

  echo "${issue_key} reconciled Core, Memory, MCP, Server, client-js, and Inngest validation passed."
}

run_pf6640_upstream_sync_validation() {
  run_upstream_sync_validation pf6640-upstream-sync PF-6640
  run_reconciled_core_memory_mcp_inngest_validation PF-6640
}

run_pf11637_upstream_sync_validation() {
  run_upstream_sync_validation pf11637-upstream-sync PF-11637
  run_reconciled_core_memory_mcp_inngest_validation PF-11637

  echo 'Running PF-11637 durable-agent, evented workflow, and PostgreSQL reconciliation suites.'
  run_with_validation_budget 2400 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/__tests__/thread-lease-loss-parked.test.ts \
      src/agent/__tests__/auto-resume-parked-run-release.test.ts \
      src/agent/__tests__/thread-stream-parked-abort.test.ts \
      src/agent/__tests__/thread-stream-resume-claim.test.ts \
      src/agent/__tests__/thread-stream-durable-continuation.test.ts \
      src/agent/__tests__/thread-shutdown-lease-release.test.ts \
      src/agent/durable/__tests__/durable-agent-execution-fence.test.ts \
      src/agent/durable/__tests__/durable-agent-stream.test.ts \
      src/agent/durable/__tests__/durable-agent-tool-hooks.test.ts \
      src/agent/durable/__tests__/resume-caller-tools-matrix.test.ts \
      src/agent/durable/__tests__/stream-generation.test.ts \
      src/agent/durable/__tests__/suspended-run-discovery.test.ts \
      src/agent/durable/evented-execution.test.ts \
      src/agent/durable/execution-stream-publisher.test.ts \
      src/agent/durable/workflows/steps/tool-call-permission-policy.test.ts \
      src/llm/model/gateways/meta-responses.test.ts \
      src/loop/workflows/agentic-execution/tool-call-step.test.ts \
      src/storage/domains/memory/observational-retraction.test.ts \
      src/storage/domains/workflows/inmemory-get-by-id.test.ts \
      src/storage/domains/workflows/inmemory-journal.test.ts \
      src/storage/domains/workflows/snapshot-handoff.test.ts \
      src/storage/domains/workflows/snapshot-handoff-release.test.ts \
      src/storage/domains/workflows/terminal-recovery.test.ts \
      src/tools/tool-builder/schema-compat-validation.test.ts \
      src/tools/validation.test.ts
  # The correction's merge-breakage fixes: test files it changed that pass in every core
  # project with the shared module cache. The rest are PF-11637 follow-up.
  run_with_validation_budget 1800 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/__tests__/delegation-source-write-fence.test.ts \
      src/agent/__tests__/goal.test.ts \
      src/agent/__tests__/input-step-tripwire-after-abort.test.ts \
      src/agent/__tests__/save-and-errors.test.ts \
      src/agent/__tests__/signals-pending-cancellation.test.ts \
      src/agent/__tests__/thread-lease-loss-tool-scope.test.ts \
      src/agent/durable/__tests__/channel-unsent-answer.test.ts \
      src/agent/durable/__tests__/durable-agent-snapshot-request-context.test.ts \
      src/agent/durable/__tests__/evented-processor-tool-split.test.ts \
      src/agent/durable/__tests__/wrapper-forwarding.test.ts \
      src/agent/durable/utils/resolve-runtime-background-tasks.test.ts \
      src/agent/durable/workflows/create-durable-agentic-workflow.test.ts \
      src/agent/durable/workflows/steps/background-task-check.test.ts \
      src/agent/durable/workflows/steps/llm-mapping-background-race.test.ts \
      src/agent/durable/workflows/steps/llm-mapping-pending-client-tool.test.ts \
      src/agent/durable/workflows/steps/signal-drain.test.ts \
      src/agent/durable/workflows/steps/tool-approval-recall.test.ts \
      src/agent/durable/workflows/steps/tool-call-result-processors.test.ts \
      src/agent/streams/__tests__/durable-shared-bus.test.ts \
      src/loop/test-utils/aimock/scenarios/abort-during-tool-execution.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/concurrent-task-tools.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/controller-tool-errors.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/evented-fail-publish-after-exhaustion.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/fresh-tool-call-approval.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/mcp-server-guidance.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/structured-output-validation-failure.scenario.test.ts \
      src/loop/test-utils/aimock/scenarios/subagent-tool-approval.scenario.test.ts \
      src/workflows/workflow-start-async.test.ts
  run_with_validation_budget 600 pnpm --dir packages/memory exec vitest run --reporter=dot \
    src/processors/observational-memory/__tests__/lineage-reset.test.ts
  run_with_validation_budget 600 pnpm --dir packages/mcp exec vitest run --reporter=dot \
    src/client/output-schema-no-codegen.test.ts src/server/server-no-codegen.test.ts
  run_with_validation_budget 600 pnpm --dir packages/schema-compat exec vitest run --reporter=dot \
    src/standard-schema/adapters/json-schema-no-codegen.test.ts
  run_with_validation_budget 600 pnpm --dir stores/pg run lint
  run_with_validation_budget 600 pnpm --dir stores/pg exec tsc --noEmit -p tsconfig.build.json
  # Use the job's disposable pgvector service. The package's global setup
  # recreates worker databases and also requires a second Timescale service.
  (
    : "${POSTGRES_PORT:?PF-11637 requires the disposable PostgreSQL service port}"
    export POSTGRES_HOST=127.0.0.1 POSTGRES_DB=mastra POSTGRES_USER=postgres POSTGRES_PASSWORD=postgres
    pg_config="$(mktemp "$VALIDATOR_REPOSITORY_ROOT/stores/pg/.pf11637-vitest.XXXXXX.ts")"
    trap 'rm -f -- "$pg_config"' EXIT
    printf '%s\n' \
      "export default { test: { fileParallelism: false, testTimeout: 60000, hookTimeout: 60000 } };" \
      > "$pg_config"
    run_with_validation_budget 900 \
      pnpm --dir stores/pg exec vitest run --reporter=dot --config "$pg_config" \
        src/storage/db/constraint-utils.test.ts \
        src/storage/db/constraint-names.integration.test.ts \
        src/storage/db/external-schema.integration.test.ts \
        src/storage/execution-closure.test.ts \
        src/storage/domains/harness/terminal-provider-result-recovery.test.ts \
        src/storage/domains/memory/fenced-thread-erasure.test.ts \
        src/storage/domains/memory/observational-retraction.test.ts \
        src/storage/domains/memory/working-memory-snapshot.test.ts \
        src/storage/domains/workflows/compact-execution-state.test.ts \
        src/storage/domains/workflows/list-workflow-runs-round-trips.test.ts \
        src/storage/domains/workflows/resume-restart-intent.test.ts \
        src/storage/domains/workflows/snapshot-handoff.test.ts \
        src/storage/domains/workflows/snapshot-handoff-release.test.ts \
        src/storage/domains/workflows/terminal-recovery.test.ts
  )

  echo 'PF-11637 durable-agent, evented workflow, and PostgreSQL reconciliation validation passed.'
}

run_pf5928_upstream_sync_validation() {
  run_upstream_sync_validation pf5928-upstream-sync PF-5928

  echo 'Running PF-5928 reconciled fetch-compiler, Core (durable observe, parked abort, tool spans, two-process refusal), Memory, Server, and MCP suites.'
  run_with_validation_budget 900 pnpm --filter @mastra/server --fail-if-no-match lint
  run_with_validation_budget 900 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/server-adapter/fetch-pattern.test.ts \
      src/server/server-adapter/index.test.ts \
      src/server/server-adapter/routes/route-types-generation.test.ts
  run_with_validation_budget 1500 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/durable/workflows/steps/signal-drain.test.ts \
      src/agent/durable/__tests__/durable-agent-signal-drain.test.ts \
      src/agent/durable/__tests__/deprecated-exports.test.ts \
      src/agent/durable/__tests__/durable-agent-owned-nested-resume.test.ts \
      src/agent/durable/__tests__/durable-awaited-background-suspend.test.ts \
      src/agent/durable/__tests__/evented-suspension-receipt.test.ts \
      src/processors/llm-request-response-spans.test.ts \
      src/observability/content-free-measurement.test.ts \
      src/stream/aisdk/v5/execute.test.ts \
      src/loop/workflows/agentic-execution/llm-execution-step.test.ts \
      src/agent/__tests__/suspended-run-discovery.test.ts \
      src/tools/tool-builder/builder.e2e.test.ts \
      src/agent/durable/__tests__/durable-agent-evented-two-process.test.ts \
      src/agent/durable/__tests__/resume-api.test.ts \
      src/agent/durable/__tests__/observe-detach.test.ts
  run_with_validation_budget 900 pnpm run build:memory
  run_with_validation_budget 900 \
    pnpm --dir packages/memory exec vitest run --reporter=dot \
      src/clone-thread-om.test.ts \
      src/processors/observational-memory/__tests__/observational-memory-api.test.ts \
      src/processors/observational-memory/__tests__/marker-persistence.test.ts \
      src/processors/observational-memory/__tests__/om-error-and-persistence.test.ts \
      src/tools/om-tools.test.ts \
      src/tools/working-memory.test.ts
  run_with_validation_budget 900 pnpm run build:mcp
  run_with_validation_budget 900 \
    pnpm --dir packages/mcp exec vitest run --reporter=dot \
      src/server/server-resource-cache.test.ts \
      src/server/server-tracing.test.ts

  # Inngest e2e suites need a local dev-server binary; build the reconciled package.
  run_with_validation_budget 900 \
    pnpm --filter ./workflows/inngest --fail-if-no-match build

  echo 'PF-5928 reconciled fetch-compiler, Core, Memory, Server, MCP, and Inngest validation passed.'
}

run_pf4402_upstream_sync_validation() {
  run_upstream_sync_validation pf4402-upstream-sync PF-4402

  echo 'Running PF-4402 reconciled fetch-compiler, Core, Memory, Server, and MCP suites.'
  run_with_validation_budget 900 pnpm --filter @mastra/server --fail-if-no-match lint
  run_with_validation_budget 900 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/server-adapter/fetch-pattern.test.ts \
      src/server/server-adapter/index.test.ts \
      src/server/server-adapter/routes/route-types-generation.test.ts
  run_with_validation_budget 1500 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/durable/workflows/steps/signal-drain.test.ts \
      src/agent/durable/__tests__/durable-agent-signal-drain.test.ts \
      src/agent/durable/__tests__/deprecated-exports.test.ts \
      src/agent/durable/__tests__/durable-agent-owned-nested-resume.test.ts \
      src/agent/durable/__tests__/durable-awaited-background-suspend.test.ts \
      src/agent/durable/__tests__/evented-suspension-receipt.test.ts \
      src/processors/llm-request-response-spans.test.ts \
      src/observability/content-free-measurement.test.ts \
      src/stream/aisdk/v5/execute.test.ts \
      src/loop/workflows/agentic-execution/llm-execution-step.test.ts
  run_with_validation_budget 900 pnpm run build:memory
  run_with_validation_budget 900 \
    pnpm --dir packages/memory exec vitest run --reporter=dot \
      src/clone-thread-om.test.ts \
      src/processors/observational-memory/__tests__/observational-memory-api.test.ts \
      src/processors/observational-memory/__tests__/marker-persistence.test.ts \
      src/processors/observational-memory/__tests__/om-error-and-persistence.test.ts \
      src/tools/om-tools.test.ts \
      src/tools/working-memory.test.ts
  run_with_validation_budget 900 pnpm run build:mcp
  run_with_validation_budget 900 \
    pnpm --dir packages/mcp exec vitest run --reporter=dot \
      src/server/server-resource-cache.test.ts \
      src/server/server-tracing.test.ts

  # Inngest e2e suites need a local dev-server binary; build the reconciled package.
  run_with_validation_budget 900 \
    pnpm --filter ./workflows/inngest --fail-if-no-match build

  echo 'PF-4402 reconciled fetch-compiler, Core, Memory, Server, MCP, and Inngest validation passed.'
}

run_pf3375_upstream_sync_validation() {
  run_upstream_sync_validation pf3375-upstream-sync PF-3375

  echo 'Validating the complete PF-3375 reconciled workspace and durable-runtime boundaries.'
  run_with_validation_budget 1200 pnpm run build
  run_with_validation_budget 900 pnpm run lint
  run_with_validation_budget 900 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/durable/__tests__/durable-agent-cross-process-abort.test.ts \
      src/agent/durable/__tests__/suspended-run-discovery.test.ts \
      src/agent/durable/run-registry.test.ts \
      src/agent/durable/workflows/steps/signal-drain.test.ts \
      src/agent/durable/workflows/steps/tool-approval-recall.test.ts \
      src/events/caching-pubsub.test.ts
  run_with_validation_budget 900 \
    pnpm --dir workflows/inngest exec vitest run --no-isolate --reporter=dot \
      src/__tests__/create-inngest-agent.test.ts \
      src/durable-agent/create-inngest-agentic-workflow.test.ts \
      src/durable-agent/create-inngest-agentic-workflow.scorers.test.ts \
      src/workflow-failure-transport.test.ts
  run_with_validation_budget 600 \
    pnpm --dir pubsub/redis-streams exec vitest run --reporter=dot \
      src/connection-and-cleanup.test.ts \
      src/pubsub-ack-audit.test.ts

  echo 'PF-3375 complete workspace and durable-runtime validation passed.'
}

run_pf4163_upstream_sync_validation() {
  run_upstream_sync_validation pf4163-upstream-sync PF-4163

  echo 'Running native PF-4163 Agent Builder and Fastify package validation.'
  run_with_validation_budget 600 \
    pnpm --filter ./packages/agent-builder --fail-if-no-match check
  run_with_validation_budget 900 \
    pnpm --filter ./packages/agent-builder --fail-if-no-match test
  run_with_validation_budget 900 \
    pnpm --filter ./server-adapters/fastify --fail-if-no-match build
  run_with_validation_budget 900 \
    pnpm --filter ./server-adapters/fastify --fail-if-no-match test

  echo 'Running native PF-4163 correction Core and CLI validation.'
  # The focused CLI deploy test imports the native deployer and logger package
  # exports. Build those exports (and the deployer's bundled Hono adapter)
  # after the generic lane has built Core and Server.
  run_with_validation_budget 900 \
    pnpm --filter ./server-adapters/hono --fail-if-no-match build
  run_with_validation_budget 900 \
    pnpm --filter ./packages/deployer --fail-if-no-match build:lib
  run_with_validation_budget 900 \
    pnpm --filter ./packages/loggers --fail-if-no-match build:lib
  run_with_validation_budget 900 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/__tests__/agent-signals.test.ts
  run_with_validation_budget 900 \
    pnpm --dir packages/cli exec vitest run --reporter=dot \
      src/commands/deploy/index.test.ts
}

run_pf3020_upstream_sync_validation() {
  run_upstream_sync_validation pf3020-upstream-sync PF-3020

  echo 'Validating the complete PF-3020 reconciled workspace and durable-runtime boundaries.'
  run_with_validation_budget 1200 pnpm run build
  run_with_validation_budget 900 pnpm run lint
  run_with_validation_budget 900 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/durable/__tests__/durable-agent-cross-process-abort.test.ts \
      src/agent/durable/__tests__/suspended-run-discovery.test.ts \
      src/agent/durable/run-registry.test.ts \
      src/agent/durable/workflows/steps/signal-drain.test.ts \
      src/agent/durable/workflows/steps/tool-approval-recall.test.ts \
      src/events/caching-pubsub.test.ts
  run_with_validation_budget 900 \
    pnpm --dir workflows/inngest exec vitest run --no-isolate --reporter=dot \
      src/__tests__/create-inngest-agent.test.ts \
      src/durable-agent/create-inngest-agentic-workflow.test.ts \
      src/durable-agent/create-inngest-agentic-workflow.scorers.test.ts \
      src/workflow-failure-transport.test.ts
  run_with_validation_budget 600 \
    pnpm --dir pubsub/redis-streams exec vitest run --reporter=dot \
      src/connection-and-cleanup.test.ts \
      src/pubsub-ack-audit.test.ts

  echo 'PF-3020 complete workspace and durable-runtime validation passed.'
}

run_pf2576_upstream_sync_validation() {
  run_upstream_sync_validation pf2576-upstream-sync PF-2576

  echo 'Validating the complete PF-2576 reconciled workspace and merge boundaries.'
  run_with_validation_budget 1200 pnpm run build
  run_with_validation_budget 900 pnpm run lint
  run_with_validation_budget 900 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/__tests__/agent-fga.test.ts \
      src/agent/durable/__tests__/suspended-run-discovery.test.ts \
      src/agent/durable/__tests__/durable-agent-tool-hooks.test.ts \
      src/agent/goal/activity.test.ts \
      src/background-tasks/manager.test.ts \
      src/workflows/terminal-continuation/graph-fingerprint.test.ts \
      src/workflows/terminal-continuation/graph-fingerprint-builder.test.ts
  run_with_validation_budget 900 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/__tests__/agent-signals.test.ts

  echo 'PF-2576 complete workspace and merge-boundary validation passed.'
}

run_pf2247_upstream_sync_validation() {
  run_upstream_sync_validation pf2247-upstream-sync PF-2247

  echo 'Validating the complete PF-2247 reconciled workspace and corrected merge boundaries.'
  run_with_validation_budget 1200 pnpm run build
  run_with_validation_budget 900 pnpm run lint
  run_with_validation_budget 600 \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/agent/durable/__tests__/agent-config-durable.test.ts \
      src/agent/durable/__tests__/durable-agent-memory.test.ts \
      src/mastra/recover-all-durable-agents.test.ts \
      src/workflows/default.test.ts
  run_with_validation_budget 600 \
    pnpm --dir workflows/inngest exec vitest run --no-isolate --reporter=dot \
      src/create-run-contract.test.ts \
      src/__tests__/create-inngest-agent.test.ts \
      src/__tests__/proxyref-verification.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/handlers/agents.test.ts -t RECOVER_ROUTE
  run_with_validation_budget 600 pnpm --dir deployers/sandbox test

  echo 'PF-2247 complete workspace and merge-boundary validation passed.'
}

run_pf2045_memory_transform_smoke() (
  : "${BASE_SHA:?BASE_SHA is required}"

  local smoke_file base_recording_file recording_path
  smoke_file="$(mktemp packages/memory/integration-tests/.pf2045-transform-request.XXXXXX.ts)"
  base_recording_file="$(mktemp)"
  recording_path='packages/memory/__recordings__/memory-integration-tests-src-agent-memory-v5.json'
  trap 'rm -f "$smoke_file" "$base_recording_file"' EXIT
  git show "$BASE_SHA:$recording_path" > "$base_recording_file"
  cat > "$smoke_file" <<'TS'
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { transformRequest } from './src/transform-request';

type Recording = {
  hash: string;
  request: { url: string; body: { messages?: Array<{ role?: string; content?: unknown }> } };
};

const readRecordings = (path: string): Recording[] => {
  const parsed = JSON.parse(fs.readFileSync(path, 'utf8')) as { recordings?: unknown };
  assert.ok(Array.isArray(parsed.recordings), `${path} must contain a recordings array`);
  return parsed.recordings as Recording[];
};

const findReasoningRequest = (recordings: Recording[]): Recording[] =>
  recordings.filter(
    recording =>
      recording.request.url === 'https://openrouter.ai/api/v1/chat/completions' &&
      recording.request.body.messages?.some(
        message => message.role === 'user' && message.content === 'What is 2+2? Think through this carefully.',
      ),
  );

const baseMatches = findReasoningRequest(readRecordings(process.argv[2]!));
const incomingMatches = findReasoningRequest(readRecordings(process.argv[3]!));
assert.equal(baseMatches.length, 1, 'base recording must contain exactly one reviewed OpenRouter reasoning request');
assert.equal(incomingMatches.length, 1, 'incoming recording must contain exactly one reviewed OpenRouter reasoning request');

const baseRecording = baseMatches[0]!;
const incomingRecording = incomingMatches[0]!;
assert.equal(typeof baseRecording.request.body.messages?.[0]?.content, 'string');
assert.ok(Array.isArray(incomingRecording.request.body.messages?.[0]?.content));
const transformedIncomingRecording = transformRequest({
  url: incomingRecording.request.url,
  body: incomingRecording.request.body,
});
assert.equal(transformedIncomingRecording.url, baseRecording.request.url);
assert.deepEqual(
  transformedIncomingRecording.body,
  baseRecording.request.body,
  'the incoming OpenRouter recording must normalize to the exact previously replayable request signature',
);

const textParts = [
  { type: 'text', text: 'You are a helpful assistant ' },
  { type: 'text', text: 'that thinks through problems.' },
];
const openRouter = transformRequest({
  url: 'https://openrouter.ai/api/v1/chat/completions',
  body: { messages: [{ role: 'system', content: textParts }] },
});
assert.equal(
  (openRouter.body as { messages: Array<{ content: unknown }> }).messages[0]?.content,
  'You are a helpful assistant that thinks through problems.',
);

const otherProvider = transformRequest({
  url: 'https://api.openai.com/v1/chat/completions',
  body: { messages: [{ role: 'system', content: textParts }] },
});
assert.deepEqual(
  (otherProvider.body as { messages: Array<{ content: unknown }> }).messages[0]?.content,
  textParts,
);

const mixedContent = [{ type: 'text', text: 'caption' }, { type: 'image_url', image_url: 'https://example.invalid' }];
const mixed = transformRequest({
  url: 'https://openrouter.ai/api/v1/chat/completions',
  body: { messages: [{ role: 'user', content: mixedContent }] },
});
assert.deepEqual((mixed.body as { messages: Array<{ content: unknown }> }).messages[0]?.content, mixedContent);
TS
  run_with_validation_budget 300 pnpm exec tsx "$smoke_file" "$base_recording_file" "$recording_path"
)

run_pf2045_resolution_semantic_assertions() {
  run_with_validation_budget 60 node - <<'NODE'
const fs = require('node:fs');
const approvalTest = fs.readFileSync('client-sdks/ai-sdk/src/__tests__/tool-call-approval.test.ts', 'utf8');
const approvalE2E = fs.readFileSync('client-sdks/ai-sdk/src/__tests__/tool-call-approval.e2e.test.ts', 'utf8');
const chatRoute = fs.readFileSync('client-sdks/ai-sdk/src/chat-route.ts', 'utf8');
const approvalChangeset = fs.readFileSync('.changeset/fresh-donuts-divide.md', 'utf8');

const requireFragments = (source, label, fragments) => {
  for (const fragment of fragments) {
    if (!source.includes(fragment)) {
      throw new Error(`PF-2053 ${label} is missing reviewed contract fragment: ${fragment}`);
    }
  }
};

requireFragments(chatRoute, 'AI SDK approval route', [
  "type V6NativeApprovalInspection =",
  "{ status: 'none' | 'historical-only' | 'invalid'; approvals: [] }",
  "{ status: 'valid'; approvals: V6NativeApprovalResponse[] }",
  'const trailingMessage = messages.at(-1);',
  'const respondedParts = (trailingMessage.parts ?? []).filter(claimsV6NativeApprovalResponse);',
  "part => isToolUIPart(part) && part.state === 'approval-requested'",
  '.slice(0, -1)',
  "status: hasPendingApproval && hasHistoricalResponse ? 'historical-only' : 'none'",
  'const approvalIds = new Set<string>();',
  'const toolCallIds = new Set<string>();',
  'if (approvalIds.has(part.approval.id) || toolCallIds.has(toolCallId))',
  'for (const approval of approvals)',
  'runId: approval.runId,',
  'toolCallId: approval.toolCallId,',
  "if (part.type === 'error' || part.type === 'abort') return;",
  "id !== 'AGENT_RESUME_TOOL_CALL_NOT_SUSPENDED'",
  "id !== 'AGENT_RESUME_NO_SNAPSHOT_FOUND'",
  "if (inspection.status === 'invalid')",
  "if (inspection.status === 'historical-only')",
  'approvals: inspection.approvals,',
]);
for (const forbidden of [
  'scanAllAssistantMessages',
  'new Map<string, V6NativeApprovalResponse>()',
  'approval responses are collected across all assistant messages',
]) {
  if (chatRoute.includes(forbidden)) {
    throw new Error(`PF-2053 AI SDK approval route reintroduced unsafe whole-history behavior: ${forbidden}`);
  }
}

requireFragments(approvalTest, 'approval regression suite', [
  'extracts only responses from the trailing assistant message',
  'rejects an earlier-only approval response when a pending card is trailing',
  'allows a normal assistant continuation when only history contains an approval response',
  'isolates a trailing approval from history that repeats the same toolCallId',
  'rejects a malformed trailing approval response without falling through',
  'rejects duplicate decisions for one trailing tool card without executing either',
  'resumes multiple exact targets sequentially and keeps one framed response',
  'readUIMessageStream({',
  'stops the trailing batch on a fatal resume error',
  "it.each(['error', 'abort'] as const)",
  'honors disabled start and finish framing for a trailing approval batch',
]);
requireFragments(approvalE2E, 'approval replay E2E', [
  "describe('v6 trailing-message tool approval extraction (e2e)'",
  "it('resumes multiple exact targets from one trailing assistant message'",
  "id: 'message-approval-batch'",
  "expect(executedValues).toEqual(['VALUE_A', 'VALUE_B']);",
]);
requireFragments(approvalChangeset, 'approval changeset', [
  'multiple exact approval responses on the trailing assistant message',
  'Unsafe earlier-message-only, malformed, and ambiguous approval responses now fail closed',
]);
if (approvalChangeset.includes('collected across all assistant messages')) {
  throw new Error('PF-2053 approval changeset still advertises unsafe whole-history collection.');
}

const agentUtils = fs.readFileSync('packages/core/src/agent/utils.ts', 'utf8');
const fallbackStart = agentUtils.indexOf("console.warn('Error in tryStreamWithJsonFallback. Attempting fallback.'");
const fallbackEnd = agentUtils.indexOf('\n    return result;', fallbackStart);
if (fallbackStart < 0 || fallbackEnd < 0) {
  throw new Error('PF-2045 agent utils does not contain the reviewed structured-output stream fallback.');
}
const fallback = agentUtils.slice(fallbackStart, fallbackEnd);
let previousIndex = -1;
for (const token of [
  'const result = await agent.stream(prompt, {',
  'notifyStreamObserver(onStream, result',
  'const object = await result.object;',
  'if (object === undefined)',
]) {
  const tokenIndex = fallback.indexOf(token);
  if (tokenIndex <= previousIndex) {
    throw new Error(
      'PF-2045 agent utils must preserve the fork stream observer before the upstream fallback object guard.',
    );
  }
  previousIndex = tokenIndex;
}
if (fallback.includes('void onStream?.(')) {
  throw new Error('PF-2045 agent utils reintroduced the unguarded stream observer in the fallback path.');
}

const agent = fs.readFileSync('packages/core/src/agent/agent.ts', 'utf8');
const agentTypes = fs.readFileSync('packages/core/src/agent/types.ts', 'utf8');
const skillsTypes = fs.readFileSync('packages/core/src/skills/types.ts', 'utf8');
const agentTypeTests = fs.readFileSync('packages/core/src/agent/agent-types.test-d.ts', 'utf8');
requireFragments(agent, 'dynamic skills request-context implementation', [
  '#skills?: AgentSkillsInput<TRequestContext>;',
  'resolvedInputs = await this.#skills({ requestContext: rc as RequestContext<TRequestContext> });',
]);
requireFragments(agentTypes, 'dynamic skills Agent configuration', [
  'skills?: AgentSkillsInput<TRequestContext>;',
]);
requireFragments(skillsTypes, 'dynamic skills request-context types', [
  'export interface AgentSkillsContext<TRequestContext extends Record<string, any> | unknown = unknown>',
  'requestContext: RequestContext<TRequestContext>;',
  'export type AgentSkillsInput<TRequestContext extends Record<string, any> | unknown = unknown>',
]);
requireFragments(agentTypeTests, 'dynamic skills request-context type regression', [
  'should type requestContext in skills function based on requestContextSchema',
  "requestContext.get('documentId')",
  "requestContext.get('nonexistentKey')",
]);

const agents = fs.readFileSync('packages/server/src/server/handlers/agents.ts', 'utf8');
if (!/\.\.\.params,\s*requestContext,\s*memory:\s*authorizedMemoryOption,/.test(agents)) {
  throw new Error('PF-2045 agents.ts does not preserve request context plus authorized memory in the network call.');
}

const workspace = fs.readFileSync('pnpm-workspace.yaml', 'utf8').split(/\r?\n/);
for (const version of ['3.0.25', '3.0.28']) {
  const key = `  '@ai-sdk/provider-utils@${version}':`;
  const start = workspace.indexOf(key);
  if (start < 0) throw new Error(`Missing ${key}`);
  let end = start + 1;
  while (end < workspace.length && !/^  '[^']+':/.test(workspace[end])) end += 1;
  if (!workspace.slice(start + 1, end).some(line => line.trim() === 'vitest: 4.1.10')) {
    throw new Error(`${key} must resolve the catalog-aligned Vitest 4.1.10.`);
  }
}
if (!workspace.some(line => line === '  inngest-cli: false')) {
  throw new Error('PF-2045 must preserve the fork allowBuilds policy for inngest-cli.');
}
NODE
}

run_pf2045_incoming_validation() {
  : "${BASE_SHA:?BASE_SHA is required}"
  : "${HEAD_SHA:?HEAD_SHA is required}"

  echo 'Validating every reviewed runtime surface across 313 incoming official-upstream paths and the 312-path reconciled first-parent merge result.'

  mapfile -t pf2045_format_files < <(
    git diff --no-renames --name-only "$BASE_SHA..$HEAD_SHA" |
      grep -E '\.(cjs|css|js|json|jsx|md|mdx|mjs|ts|tsx|ya?ml)$' || true
  )
  if (( ${#pf2045_format_files[@]} > 0 )); then
    run_with_validation_budget 600 pnpm exec prettier --check "${pf2045_format_files[@]}"
  fi

  run_with_validation_budget 600 pnpm --filter ./client-sdks/ai-sdk --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./client-sdks/ai-sdk --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./client-sdks/ai-sdk --fail-if-no-match lint

  run_with_validation_budget 600 pnpm --filter ./packages/mcp --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./packages/mcp --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./packages/mcp --fail-if-no-match lint

  run_with_validation_budget 600 pnpm --filter ./packages/memory --fail-if-no-match check
  run_with_validation_budget 900 pnpm --filter ./packages/memory --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./packages/memory --fail-if-no-match lint

  run_with_validation_budget 900 pnpm --filter ./packages/mcp-registry-registry --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./packages/mcp-registry-registry --fail-if-no-match build:cli
  run_with_validation_budget 600 pnpm --filter ./packages/mcp-registry-registry --fail-if-no-match lint

  run_with_validation_budget 900 pnpm --filter ./agent-sdks/acp --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./agent-sdks/acp --fail-if-no-match lint

  run_with_validation_budget 600 pnpm --dir docs validate
  run_with_validation_budget 600 pnpm --dir docs lint:remark

  run_with_validation_budget 1200 env LLM_TEST_MODE=replay \
    pnpm --dir packages/core exec vitest run --reporter=dot \
      src/a2a/a2a-agent.test.ts \
      src/agent/__tests__/goal.test.ts \
      src/agent/__tests__/scorers.test.ts \
      src/agent/__tests__/stream.e2e.test.ts \
      src/agent/__tests__/stream.test.ts \
      src/agent/__tests__/supervisor-integration.test.ts \
      src/agent/__tests__/tool-calls-finish-reason.e2e.test.ts \
      src/agent/__tests__/tool-handling.e2e.test.ts \
      src/agent/__tests__/tool-handling.test.ts \
      src/agent/__tests__/workspace-tools-openai.e2e.test.ts \
      src/agent/durable/__tests__/durable-agent-goal.test.ts \
      src/agent/goal/scorer.test.ts \
      src/agent/utils.test.ts \
      src/evals/base.test.ts \
      src/evals/run/index.test.ts \
      src/evals/run/multi-turn.scenario.test.ts \
      src/llm/model/cloudflare-workers-ai-url.test.ts \
      src/llm/model/embedding-router.e2e.test.ts \
      src/llm/model/gateways/models-dev.test.ts \
      src/llm/model/provider-registry.test.ts \
      src/llm/model/registry-generator.test.ts \
      src/llm/model/router-custom-provider.test.ts \
      src/loop/test-utils/aimock/scenarios/goal-default-scorer-json-fallback.scenario.test.ts \
      src/loop/workflows/agentic-execution/goal-step.test.ts \
      src/stream/aisdk/v5/execute.test.ts \
      src/stream/base/output-format-handlers.test.ts \
      src/tools/provider-tools.e2e.test.ts
  run_with_validation_budget 900 env LLM_TEST_MODE=replay \
    pnpm --dir client-sdks/ai-sdk exec vitest run --reporter=dot \
      src/__tests__/transform-agent-a2a-stream.test.ts \
      src/__tests__/tool-call-approval.test.ts \
      src/__tests__/tool-call-approval.e2e.test.ts \
      src/__tests__/harness-chat-stream.test.ts \
      src/__tests__/resume-stream.test.ts
  run_with_validation_budget 600 \
    pnpm --dir agent-sdks/acp exec vitest run --reporter=dot \
      src/__tests__/tool.test.ts
  run_with_validation_budget 600 pnpm --filter ./packages/mcp --fail-if-no-match test:client
  run_with_validation_budget 600 \
    pnpm --dir packages/server exec vitest run --reporter=dot \
      src/server/handlers/agents.test.ts
  run_with_validation_budget 600 \
    pnpm --dir packages/mcp-registry-registry exec vitest run --reporter=dot \
      src/registry/__tests__/list-registries.test.ts

  run_pf2045_resolution_semantic_assertions
  run_pf2045_memory_transform_smoke

  echo 'PF-2045 reviewed incoming runtime validation passed.'
}

run_standard_server_core_imports_check() {
  local maximum_seconds="$1"
  shift
  local root_owns_check

  # Read ownership as data; do not load a PR's check script to select its lane.
  root_owns_check="$(node - "$VALIDATOR_REPOSITORY_ROOT/package.json" <<'NODE'
const fs = require('node:fs');
const manifest = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
process.stdout.write(String(Object.hasOwn(manifest.scripts ?? {}, 'check:core-imports')));
NODE
)" || return

  if [[ "$root_owns_check" == true ]]; then
    run_with_validation_budget "$maximum_seconds" pnpm run check:core-imports packages/server
  else
    run_with_validation_budget "$maximum_seconds" pnpm "$@" check:core-imports
  fi
}

run_pf2045_upstream_sync_validation() {
  run_upstream_sync_validation pf2045-upstream-sync PF-2045
  run_pf2045_incoming_validation
}

case "${1:-}" in
  --self-test-stagehand)
    run_stagehand_validation_self_test
    exit
    ;;
  --self-test-vitest-selection)
    run_vitest_selection_regressions
    exit
    ;;
  --validate-pf558-upstream-sync)
    run_pf558_upstream_sync_validation
    exit
    ;;
  --validate-pf2009-upstream-sync)
    run_pf2009_upstream_sync_validation
    exit
    ;;
  --validate-pf2045-upstream-sync)
    run_pf2045_upstream_sync_validation
    exit
    ;;
  --validate-pf4051-upstream-sync)
    run_pf4051_upstream_sync_validation
    exit
    ;;
  --validate-pf6640-upstream-sync)
    run_pf6640_upstream_sync_validation
    exit
    ;;
  --validate-pf11637-upstream-sync)
    run_pf11637_upstream_sync_validation
    exit
    ;;
  --validate-pf5928-upstream-sync)
    run_pf5928_upstream_sync_validation
    exit
    ;;
  --validate-pf4402-upstream-sync)
    run_pf4402_upstream_sync_validation
    exit
    ;;
  --validate-pf3375-upstream-sync)
    run_pf3375_upstream_sync_validation
    exit
    ;;
  --validate-pf4163-upstream-sync)
    run_pf4163_upstream_sync_validation
    exit
    ;;
  --validate-pf3020-upstream-sync)
    run_pf3020_upstream_sync_validation
    exit
    ;;
  --validate-pf2576-upstream-sync)
    run_pf2576_upstream_sync_validation
    exit
    ;;
  --validate-pf2247-upstream-sync)
    run_pf2247_upstream_sync_validation
    exit
    ;;
  --validate-pf2045-resolution-contracts)
    run_pf2045_resolution_semantic_assertions
    run_pf2045_memory_transform_smoke
    exit
    ;;
  '') ;;
  *)
    echo "Unknown validator argument: $1" >&2
    exit 2
    ;;
esac

: "${BASE_SHA:?BASE_SHA is required}"
: "${HEAD_SHA:?HEAD_SHA is required}"

merge_base_sha="$(git merge-base "$BASE_SHA" "$HEAD_SHA")"

changed_files="$(mktemp)"
changed_lockfile_importers="$(mktemp)"
changed_workspaces="$(mktemp)"
changed_tests="$(mktemp)"
fastify_changed_tests="$(mktemp)"
fastify_test_result="$(mktemp)"
forced_mastracode_tests="$(mktemp)"
forced_workspace_tests="$(mktemp)"
delegated_docs_tests="$(mktemp)"
deleted_tests="$(mktemp)"
fixer_test_result="$(mktemp)"
root_vitest_config_list="$(mktemp)"
unowned_files="$(mktemp)"
unsupported_inputs="$(mktemp)"
missing_mastracode_tests="$(mktemp)"
unsupported_mastracode_tests="$(mktemp)"
unsupported_mastracode_sources="$(mktemp)"
unsupported_tests="$(mktemp)"
unsupported_owned_workspace_sources="$(mktemp)"
unsupported_owned_workspace_tests="$(mktemp)"
unsupported_owned_workspace_pairs="$(mktemp)"
unsupported_memory_integration_files="$(mktemp)"
unsupported_workspaces="$(mktemp)"
workspace_candidates="$(mktemp)"
trap 'rm -f "$changed_files" "$changed_lockfile_importers" "$changed_workspaces" "$changed_tests" "$fastify_changed_tests" "$fastify_test_result" "$forced_mastracode_tests" "$forced_workspace_tests" "$delegated_docs_tests" "$deleted_tests" "$fixer_test_result" "$root_vitest_config_list" "$unowned_files" "$unsupported_inputs" "$missing_mastracode_tests" "$unsupported_mastracode_sources" "$unsupported_mastracode_tests" "$unsupported_tests" "$unsupported_owned_workspace_sources" "$unsupported_owned_workspace_tests" "$unsupported_owned_workspace_pairs" "$unsupported_memory_integration_files" "$unsupported_workspaces" "$workspace_candidates"' EXIT

# Treat renames as a delete plus an add so both ownership boundaries are
# validated. Otherwise moving a generated artifact out of its canonical path
# can hide the source owner from a name-only diff.
git diff --no-renames --name-only --diff-filter=ACMRTD "${merge_base_sha}..${HEAD_SHA}" | sort > "$changed_files"

# Deleted Vitest files never reach the changed-test runner (it only enqueues
# files that exist at the proposed head), so removed coverage in owned
# workspaces would otherwise be accepted silently. Collect deletions here and
# fail closed on them below.
git diff --no-renames --name-only --diff-filter=D "${merge_base_sha}..${HEAD_SHA}" |
  grep -E '\.(test|spec)\.(ts|tsx|js|jsx|mjs|cjs|mts|cts)$|\.test-d\.ts$' |
  sort > "$deleted_tests" || true

echo "Changed files:"
cat "$changed_files"

# Recompute the PF-3553 semantic boundary in the main validator. The
# classifier's lane output is intentionally not consulted here: a spoofed or
# stale VALIDATION_LANE value must not suppress unsupported-manifest checks.
pf3553_config
pf3553_selected_route_exports=false
if grep -Eq \
  '^(packages/server/package\.json|server-adapters/fastify/package\.json)$' \
  "$changed_files"; then
  if verify_pf3553_selected_route_exports "$BASE_SHA" "$HEAD_SHA" &&
    verify_pf3553_reviewed_surface "$BASE_SHA" "$HEAD_SHA"; then
    pf3553_selected_route_exports=true
  fi
fi

# PF-9666 patched cfworker graph: recompute the install admission here rather
# than trusting the classifier's lane. Only PR 631's exact metadata reaches the
# shared verifier; any mismatch leaves the patch, pnpm-workspace.yaml and the
# lockfile on the fail-closed paths below.
pf9666_config
pf9666_patched_cfworker_graph=false
if pf9666_metadata_matches; then
  pf9666_watched_changes="$(mktemp)"
  if list_watched_dependency_graph_changes "$BASE_SHA" "$HEAD_SHA" > "$pf9666_watched_changes" &&
    verify_pf9666_patched_cfworker_graph "$merge_base_sha" "$HEAD_SHA" "$pf9666_watched_changes"; then
    pf9666_patched_cfworker_graph=true
    echo 'PF-9666 exact patched cfworker dependency graph admitted to planning from trusted base policy.'
  else
    echo 'PF-9666 patched cfworker dependency graph is not the exact reviewed graph.' >&2
  fi
  rm -f "$pf9666_watched_changes"
fi

git_regular_file_at_head() {
  git ls-tree "$HEAD_SHA" -- "$1" | grep -Eq '^100(644|755) blob '
}

core_supervisor_test_preserves_provider_gate() {
  if ! node - "$TYPESCRIPT_MODULE_PATH" "$merge_base_sha" "$HEAD_SHA" <<'NODE'
const { execFileSync } = require('node:child_process');
const ts = require(process.argv[2]);

const [baseSha, headSha] = process.argv.slice(3);
const file = 'packages/core/src/agent/__tests__/supervisor-integration.test.ts';
const read = sha => execFileSync('git', ['show', `${sha}:${file}`], { encoding: 'utf8' });
const parse = source => ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
const baseSource = read(baseSha);
const headSource = read(headSha);
const base = parse(baseSource);
const head = parse(headSource);

function importTexts(sourceFile) {
  return sourceFile.statements
    .filter(ts.isImportDeclaration)
    .map(statement => statement.getText(sourceFile));
}

if (JSON.stringify(importTexts(base)) !== JSON.stringify(importTexts(head))) {
  throw new Error(`${file} may not change imports while it is admitted as a provider-safe exact suite.`);
}

function rootIdentifier(expression) {
  let current = expression;
  while (
    ts.isPropertyAccessExpression(current) ||
    ts.isElementAccessExpression(current)
  ) {
    current = current.expression;
  }
  return ts.isIdentifier(current) ? current.text : undefined;
}

function providerSuites(sourceFile) {
  const suites = [];
  function visit(node) {
    if (
      ts.isCallExpression(node) &&
      rootIdentifier(node.expression) === 'describe' &&
      node.arguments[0] &&
      ts.isStringLiteralLike(node.arguments[0]) &&
      node.arguments[0].text === 'Supervisor Pattern - Working memory forwarding'
    ) {
      suites.push(node);
    }
    ts.forEachChild(node, visit);
  }
  visit(sourceFile);
  return suites;
}

const baseSuites = providerSuites(base);
const headSuites = providerSuites(head);
if (baseSuites.length !== 1 || headSuites.length !== 1) {
  throw new Error(`${file} must retain exactly one reviewed working-memory provider suite.`);
}
const baseSuiteText = baseSuites[0].getText(base);
const headSuite = headSuites[0];
const headSuiteText = headSuite.getText(head);
if (baseSuiteText !== headSuiteText) {
  throw new Error(`${file} may not modify the reviewed real-provider suite.`);
}
if (!headSuiteText.includes('it.skipIf(!process.env.OPENAI_API_KEY)')) {
  throw new Error(`${file} must keep its real-provider test behind the empty-key skip gate.`);
}

let openAiLocalName;
for (const statement of head.statements) {
  if (
    ts.isImportDeclaration(statement) &&
    ts.isStringLiteralLike(statement.moduleSpecifier) &&
    statement.moduleSpecifier.text === '@ai-sdk/openai-v5' &&
    statement.importClause?.namedBindings &&
    ts.isNamedImports(statement.importClause.namedBindings)
  ) {
    for (const element of statement.importClause.namedBindings.elements) {
      if ((element.propertyName ?? element.name).text === 'openai') {
        openAiLocalName = element.name.text;
      }
    }
  }
}
if (!openAiLocalName) {
  throw new Error(`${file} no longer has the reviewed OpenAI provider binding.`);
}

function insideProviderSuite(node) {
  return node.getStart(head) >= headSuite.getStart(head) && node.getEnd() <= headSuite.getEnd();
}

let invalidReference = false;
function visit(node) {
  if (
    ts.isIdentifier(node) &&
    (node.text === openAiLocalName || node.text === 'process') &&
    !insideProviderSuite(node)
  ) {
    const inReviewedImport =
      ts.isImportSpecifier(node.parent) ||
      (ts.isImportClause(node.parent) && node.parent.name === node);
    if (!inReviewedImport) invalidReference = true;
  }
  ts.forEachChild(node, visit);
}
visit(head);

if (invalidReference) {
  throw new Error(`${file} may not enable or reuse its real-provider binding outside the frozen skipped suite.`);
}
NODE
  then
    return 1
  fi
  echo 'Verified the exact supervisor suite provider-safety boundary.'
}

tool_approval_test_preserves_replay_harness() {
  node - "$TYPESCRIPT_MODULE_PATH" "$merge_base_sha" "$HEAD_SHA" <<'NODE'
const { execFileSync } = require('node:child_process');
const ts = require(process.argv[2]);

const [baseSha, headSha] = process.argv.slice(3);
const file = 'packages/core/src/agent/__tests__/tool-approval.e2e.test.ts';
const read = sha => execFileSync('git', ['show', `${sha}:${file}`], { encoding: 'utf8' });
const parse = source => ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
const baseSource = read(baseSha);
const headSource = read(headSha);
const base = parse(baseSource);
const head = parse(headSource);

function imports(sourceFile) {
  return sourceFile.statements
    .filter(ts.isImportDeclaration)
    .map(statement => statement.getText(sourceFile));
}
if (JSON.stringify(imports(base)) !== JSON.stringify(imports(head))) {
  throw new Error(`${file} may not change imports while using the recorder-backed exact-suite exception.`);
}

function entrypoint(sourceFile) {
  const matches = sourceFile.statements.filter(
    statement =>
      ts.isFunctionDeclaration(statement) &&
      statement.name?.text === 'toolApprovalAndSuspensionTests',
  );
  if (matches.length !== 1) {
    throw new Error(`${file} must retain exactly one toolApprovalAndSuspensionTests entrypoint.`);
  }
  return matches[0];
}

const baseEntrypoint = entrypoint(base);
const headEntrypoint = entrypoint(head);
const basePrelude = baseSource.slice(0, baseEntrypoint.getStart(base));
const headPrelude = headSource.slice(0, headEntrypoint.getStart(head));
if (basePrelude !== headPrelude) {
  throw new Error(`${file} may not modify its reviewed recorder setup or lifecycle.`);
}
for (const fragment of [
  'const mock = createGatewayMock(',
  'beforeAll(() => mock.start());',
  'afterAll(() => mock.saveAndStop());',
]) {
  if (!headPrelude.includes(fragment)) {
    throw new Error(`${file} is missing reviewed replay-harness fragment: ${fragment}`);
  }
}

let gatewayCalls = 0;
let unsafeGatewayOptions = false;
let unsafeSuffixReference = false;
function propertyName(name) {
  if (ts.isIdentifier(name) || ts.isStringLiteralLike(name)) return name.text;
}
function visit(node) {
  if (
    ts.isCallExpression(node) &&
    ts.isIdentifier(node.expression) &&
    node.expression.text === 'createGatewayMock'
  ) {
    gatewayCalls++;
    const options = node.arguments[0];
    if (!options || !ts.isObjectLiteralExpression(options)) {
      unsafeGatewayOptions = true;
    } else {
      for (const property of options.properties) {
        if (ts.isSpreadAssignment(property)) {
          unsafeGatewayOptions = true;
          continue;
        }
        if (!ts.isPropertyAssignment(property)) continue;
        const name = propertyName(property.name);
        if (
          name === 'mode' &&
          !(ts.isStringLiteralLike(property.initializer) && property.initializer.text === 'replay')
        ) {
          unsafeGatewayOptions = true;
        }
        if (
          name === 'forceRecord' &&
          property.initializer.kind !== ts.SyntaxKind.FalseKeyword
        ) {
          unsafeGatewayOptions = true;
        }
      }
    }
  }
  if (
    node.getStart(head) >= headEntrypoint.getStart(head) &&
    ((ts.isIdentifier(node) &&
      ['createGatewayMock', 'mock', 'process', 'recorder'].includes(node.text)) ||
      (ts.isStringLiteralLike(node) && ['LLM_TEST_MODE', 'recorder'].includes(node.text)))
  ) {
    unsafeSuffixReference = true;
  }
  ts.forEachChild(node, visit);
}
visit(head);

if (gatewayCalls !== 1 || unsafeGatewayOptions || unsafeSuffixReference) {
  throw new Error(`${file} must retain one immutable replay-only gateway harness with no in-test override.`);
}
NODE
}

storage_harness_factory_registers_suite() {
  node - "$TYPESCRIPT_MODULE_PATH" "$HEAD_SHA" <<'NODE'
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const ts = require(process.argv[2]);

const [headSha] = process.argv.slice(3);
const factoryPath = 'stores/_test-utils/src/factory.ts';
const sourceText = execFileSync('git', ['show', `${headSha}:${factoryPath}`], {
  encoding: 'utf8',
  maxBuffer: 8 * 1024 * 1024,
});

function createCheckedSource(filePath, text) {
  const options = {
    noLib: true,
    noResolve: true,
    target: ts.ScriptTarget.Latest,
  };
  const resolvedPath = path.resolve(filePath);
  const host = ts.createCompilerHost(options, true);
  const originalFileExists = host.fileExists.bind(host);
  const originalGetSourceFile = host.getSourceFile.bind(host);
  const originalReadFile = host.readFile.bind(host);
  host.fileExists = fileName =>
    path.resolve(fileName) === resolvedPath || originalFileExists(fileName);
  host.readFile = fileName =>
    path.resolve(fileName) === resolvedPath ? text : originalReadFile(fileName);
  host.getSourceFile = (fileName, languageVersion, onError, shouldCreateNewSourceFile) =>
    path.resolve(fileName) === resolvedPath
      ? ts.createSourceFile(fileName, text, languageVersion, true, ts.ScriptKind.TS)
      : originalGetSourceFile(fileName, languageVersion, onError, shouldCreateNewSourceFile);
  const program = ts.createProgram([filePath], options, host);
  const source = program
    .getSourceFiles()
    .find(candidate => path.resolve(candidate.fileName) === resolvedPath);
  if (!source) throw new Error(`Unable to parse ${filePath}.`);
  return { checker: program.getTypeChecker(), source };
}

const { checker, source } = createCheckedSource(factoryPath, sourceText);

function unwrap(expression) {
  let current = expression;
  while (
    ts.isParenthesizedExpression(current) ||
    ts.isAsExpression(current) ||
    ts.isTypeAssertionExpression(current) ||
    ts.isNonNullExpression(current)
  ) {
    current = current.expression;
  }
  return current;
}

function constantModuleName(expression) {
  const candidate = unwrap(expression);
  if (ts.isStringLiteralLike(candidate)) return candidate.text;
  if (ts.isTemplateExpression(candidate)) {
    // Fold a template whose every substitution is itself a constant string, so
    // `@mastra/core/stor${'age'}` resolves to the same module identity a plain
    // literal would. Matches the concatenation folding below and keeps the
    // guard from being evaded by template obfuscation.
    let text = candidate.head.text;
    for (const span of candidate.templateSpans) {
      const value = constantModuleName(span.expression);
      if (value === undefined) return undefined;
      text += value + span.literal.text;
    }
    return text;
  }
  if (
    ts.isBinaryExpression(candidate) &&
    candidate.operatorToken.kind === ts.SyntaxKind.PlusToken
  ) {
    const left = constantModuleName(candidate.left);
    const right = constantModuleName(candidate.right);
    if (left !== undefined && right !== undefined) return left + right;
  }
  if (
    ts.isCallExpression(candidate) &&
    candidate.expression.kind === ts.SyntaxKind.ImportKeyword &&
    candidate.arguments[0]
  ) {
    return constantModuleName(candidate.arguments[0]);
  }
}

function callMemberName(expression) {
  const candidate = unwrap(expression);
  if (ts.isIdentifier(candidate)) return candidate.text;
  if (ts.isPropertyAccessExpression(candidate)) return candidate.name.text;
  if (
    ts.isElementAccessExpression(candidate) &&
    candidate.argumentExpression
  ) {
    return constantModuleName(candidate.argumentExpression);
  }
}

function mocksModule(moduleName) {
  let mocked = false;
  const mockMembers = new Set(['mock', 'doMock', 'unstable_mockModule', 'module']);
  function visit(node) {
    if (mocked) return;
    if (
      ts.isCallExpression(node) &&
      node.arguments[0] &&
      constantModuleName(node.arguments[0]) === moduleName &&
      mockMembers.has(callMemberName(node.expression))
    ) {
      mocked = true;
      return;
    }
    ts.forEachChild(node, visit);
  }
  visit(source);
  return mocked;
}

function importedBinding(moduleName, exportedName) {
  for (const statement of source.statements) {
    if (
      !ts.isImportDeclaration(statement) ||
      !ts.isStringLiteralLike(statement.moduleSpecifier) ||
      statement.moduleSpecifier.text !== moduleName ||
      !statement.importClause ||
      statement.importClause.isTypeOnly ||
      !statement.importClause.namedBindings ||
      !ts.isNamedImports(statement.importClause.namedBindings)
    ) {
      continue;
    }
    for (const element of statement.importClause.namedBindings.elements) {
      if (!element.isTypeOnly && (element.propertyName ?? element.name).text === exportedName) {
        const symbol = checker.getSymbolAtLocation(element.name);
        if (symbol) return { symbol };
      }
    }
  }
}

function hasBinding(node, binding) {
  return (
    !!binding &&
    ts.isIdentifier(node) &&
    checker.getSymbolAtLocation(node) === binding.symbol
  );
}

function propertyName(node) {
  if (ts.isIdentifier(node) || ts.isStringLiteralLike(node)) return node.text;
}

function containsCallbackExit(statement) {
  let found = false;
  function visit(node) {
    if (found) return;
    if (node !== statement && ts.isFunctionLike(node)) return;
    if (ts.isReturnStatement(node) || ts.isThrowStatement(node)) {
      found = true;
      return;
    }
    ts.forEachChild(node, visit);
  }
  visit(statement);
  return found;
}

function writesSymbol(statement, symbol) {
  let found = false;

  function containsSymbol(node) {
    let contains = false;
    function visit(candidate) {
      if (contains) return;
      if (ts.isIdentifier(candidate) && checker.getSymbolAtLocation(candidate) === symbol) {
        contains = true;
        return;
      }
      ts.forEachChild(candidate, visit);
    }
    visit(node);
    return contains;
  }

  function visit(node) {
    if (found) return;
    if (node !== statement && ts.isFunctionLike(node)) return;
    if (
      ts.isBinaryExpression(node) &&
      node.operatorToken.kind >= ts.SyntaxKind.FirstAssignment &&
      node.operatorToken.kind <= ts.SyntaxKind.LastAssignment &&
      containsSymbol(node.left)
    ) {
      found = true;
      return;
    }
    if (
      (ts.isPrefixUnaryExpression(node) || ts.isPostfixUnaryExpression(node)) &&
      (node.operator === ts.SyntaxKind.PlusPlusToken ||
        node.operator === ts.SyntaxKind.MinusMinusToken) &&
      containsSymbol(node.operand)
    ) {
      found = true;
      return;
    }
    if (
      (ts.isForInStatement(node) || ts.isForOfStatement(node)) &&
      containsSymbol(node.initializer)
    ) {
      found = true;
      return;
    }
    if (
      ts.isDeleteExpression(node) &&
      containsSymbol(node.expression)
    ) {
      found = true;
      return;
    }
    ts.forEachChild(node, visit);
  }

  visit(statement);
  return found;
}

const describeBinding = importedBinding('vitest', 'describe');
const harnessBinding = importedBinding('./domains/harness', 'createHarnessTest');
const harnessModuleMocked = mocksModule('./domains/harness');
let registered = false;

for (const statement of source.statements) {
  if (
    registered ||
      !ts.isFunctionDeclaration(statement) ||
      statement.name?.text !== 'createTestSuite' ||
      !statement.modifiers?.some(modifier => modifier.kind === ts.SyntaxKind.ExportKeyword) ||
      statement.modifiers?.some(modifier => modifier.kind === ts.SyntaxKind.AsyncKeyword) ||
      !!statement.asteriskToken ||
      !statement.body
  ) {
    continue;
  }
  const storageParameter = statement.parameters[0]?.name;
  if (!storageParameter || !ts.isIdentifier(storageParameter)) continue;
  const storageSymbol = checker.getSymbolAtLocation(storageParameter);
  if (!storageSymbol) continue;

  for (const [bodyStatementIndex, bodyStatement] of statement.body.statements.entries()) {
    if (
      !ts.isExpressionStatement(bodyStatement) ||
      !ts.isCallExpression(bodyStatement.expression) ||
      !hasBinding(bodyStatement.expression.expression, describeBinding)
    ) {
      continue;
    }
    if (statement.body.statements.slice(0, bodyStatementIndex).some(containsCallbackExit)) {
      continue;
    }
    if (statement.body.statements.slice(0, bodyStatementIndex).some(candidate => writesSymbol(candidate, storageSymbol))) {
      continue;
    }
    const callback = bodyStatement.expression.arguments[1];
    if (
      !callback ||
      (!ts.isArrowFunction(callback) && !ts.isFunctionExpression(callback)) ||
      callback.modifiers?.some(modifier => modifier.kind === ts.SyntaxKind.AsyncKeyword) ||
      (ts.isFunctionExpression(callback) && !!callback.asteriskToken) ||
      !ts.isBlock(callback.body)
    ) {
      continue;
    }

    registered = registered || callback.body.statements.some((candidate, candidateIndex) => {
      if (
        !ts.isExpressionStatement(candidate) ||
        !ts.isCallExpression(candidate.expression) ||
        !hasBinding(candidate.expression.expression, harnessBinding)
      ) {
        return false;
      }
      if (callback.body.statements.slice(0, candidateIndex).some(containsCallbackExit)) {
        return false;
      }
      if (callback.body.statements.slice(0, candidateIndex).some(statement => writesSymbol(statement, storageSymbol))) {
        return false;
      }
      const options = candidate.expression.arguments[0];
      if (!options || !ts.isObjectLiteralExpression(options)) return false;
      if (options.properties.length !== 1) return false;
      const property = options.properties[0];
      if (ts.isShorthandPropertyAssignment(property)) {
        return (
          property.name.text === 'storage' &&
          checker.getShorthandAssignmentValueSymbol(property) === storageSymbol
        );
      }
      return (
        ts.isPropertyAssignment(property) &&
        propertyName(property.name) === 'storage' &&
        hasBinding(property.initializer, { symbol: storageSymbol })
      );
    });
  }
}

if (!describeBinding || !harnessBinding || harnessModuleMocked || !registered) {
  console.error(
    `${factoryPath} must import createHarnessTest and register it unconditionally in createTestSuite's describe block without mocking the module.`,
  );
  process.exit(1);
}
NODE
}

storage_harness_entrypoint_registers_suite() {
  node - "$TYPESCRIPT_MODULE_PATH" "$HEAD_SHA" <<'NODE'
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const ts = require(process.argv[2]);

const [headSha] = process.argv.slice(3);
const testPath = 'stores/_test-utils/src/index.test.ts';
const sourceText = execFileSync('git', ['show', `${headSha}:${testPath}`], {
  encoding: 'utf8',
  maxBuffer: 8 * 1024 * 1024,
});

function createCheckedSource(filePath, text) {
  const options = {
    noLib: true,
    noResolve: true,
    target: ts.ScriptTarget.Latest,
  };
  const resolvedPath = path.resolve(filePath);
  const host = ts.createCompilerHost(options, true);
  const originalFileExists = host.fileExists.bind(host);
  const originalGetSourceFile = host.getSourceFile.bind(host);
  const originalReadFile = host.readFile.bind(host);
  host.fileExists = fileName =>
    path.resolve(fileName) === resolvedPath || originalFileExists(fileName);
  host.readFile = fileName =>
    path.resolve(fileName) === resolvedPath ? text : originalReadFile(fileName);
  host.getSourceFile = (fileName, languageVersion, onError, shouldCreateNewSourceFile) =>
    path.resolve(fileName) === resolvedPath
      ? ts.createSourceFile(fileName, text, languageVersion, true, ts.ScriptKind.TS)
      : originalGetSourceFile(fileName, languageVersion, onError, shouldCreateNewSourceFile);
  const program = ts.createProgram([filePath], options, host);
  const source = program
    .getSourceFiles()
    .find(candidate => path.resolve(candidate.fileName) === resolvedPath);
  if (!source) throw new Error(`Unable to parse ${filePath}.`);
  return { checker: program.getTypeChecker(), source };
}

const { checker, source } = createCheckedSource(testPath, sourceText);

function unwrap(expression) {
  let current = expression;
  while (
    ts.isParenthesizedExpression(current) ||
    ts.isAsExpression(current) ||
    ts.isTypeAssertionExpression(current) ||
    ts.isNonNullExpression(current)
  ) {
    current = current.expression;
  }
  return current;
}

function constantModuleName(expression) {
  const candidate = unwrap(expression);
  if (ts.isStringLiteralLike(candidate)) return candidate.text;
  if (ts.isTemplateExpression(candidate)) {
    // Fold a template whose every substitution is itself a constant string, so
    // `@mastra/core/stor${'age'}` resolves to the same module identity a plain
    // literal would. Matches the concatenation folding below and keeps the
    // guard from being evaded by template obfuscation.
    let text = candidate.head.text;
    for (const span of candidate.templateSpans) {
      const value = constantModuleName(span.expression);
      if (value === undefined) return undefined;
      text += value + span.literal.text;
    }
    return text;
  }
  if (
    ts.isBinaryExpression(candidate) &&
    candidate.operatorToken.kind === ts.SyntaxKind.PlusToken
  ) {
    const left = constantModuleName(candidate.left);
    const right = constantModuleName(candidate.right);
    if (left !== undefined && right !== undefined) return left + right;
  }
  if (
    ts.isCallExpression(candidate) &&
    candidate.expression.kind === ts.SyntaxKind.ImportKeyword &&
    candidate.arguments[0]
  ) {
    return constantModuleName(candidate.arguments[0]);
  }
}

function callMemberName(expression) {
  const candidate = unwrap(expression);
  if (ts.isIdentifier(candidate)) return candidate.text;
  if (ts.isPropertyAccessExpression(candidate)) return candidate.name.text;
  if (
    ts.isElementAccessExpression(candidate) &&
    candidate.argumentExpression
  ) {
    return constantModuleName(candidate.argumentExpression);
  }
}

function mocksModule(moduleName) {
  let mocked = false;
  const mockMembers = new Set(['mock', 'doMock', 'unstable_mockModule', 'module']);
  function visit(node) {
    if (mocked) return;
    if (
      ts.isCallExpression(node) &&
      node.arguments[0] &&
      constantModuleName(node.arguments[0]) === moduleName &&
      mockMembers.has(callMemberName(node.expression))
    ) {
      mocked = true;
      return;
    }
    ts.forEachChild(node, visit);
  }
  visit(source);
  return mocked;
}

function importedBinding(moduleName, exportedName) {
  for (const statement of source.statements) {
    if (
      !ts.isImportDeclaration(statement) ||
      !ts.isStringLiteralLike(statement.moduleSpecifier) ||
      statement.moduleSpecifier.text !== moduleName ||
      !statement.importClause ||
      statement.importClause.isTypeOnly ||
      !statement.importClause.namedBindings ||
      !ts.isNamedImports(statement.importClause.namedBindings)
    ) {
      continue;
    }
    for (const element of statement.importClause.namedBindings.elements) {
      if (!element.isTypeOnly && (element.propertyName ?? element.name).text === exportedName) {
        const symbol = checker.getSymbolAtLocation(element.name);
        if (symbol) return { symbol };
      }
    }
  }
}

function hasBinding(node, binding) {
  return (
    !!binding &&
    ts.isIdentifier(node) &&
    checker.getSymbolAtLocation(node) === binding.symbol
  );
}

const suiteBinding = importedBinding('./factory', 'createTestSuite');
const mockStoreBinding = importedBinding('@mastra/core/storage', 'MockStore');
const factoryModuleMocked = mocksModule('./factory');
// Import bindings resolve to the same symbol whether or not the module is
// replaced at run time, so a mocked storage module would run the shared suite
// against a hand-written fake instead of the reviewed in-memory store.
const mockStoreModuleMocked = mocksModule('@mastra/core/storage');
const registered = source.statements.some(statement => {
  if (
    !ts.isExpressionStatement(statement) ||
    !ts.isCallExpression(statement.expression) ||
    !hasBinding(statement.expression.expression, suiteBinding)
  ) {
    return false;
  }
  const storage = statement.expression.arguments[0];
  return (
    !!storage &&
    ts.isNewExpression(storage) &&
    hasBinding(storage.expression, mockStoreBinding)
  );
});

if (
  !suiteBinding ||
  !mockStoreBinding ||
  factoryModuleMocked ||
  mockStoreModuleMocked ||
  !registered
) {
  console.error(
    `${testPath} must import createTestSuite and invoke it unconditionally at module scope with a new MockStore without mocking either module.`,
  );
  process.exit(1);
}
NODE
}

mastracode_observation_migration_uses_helper() {
  node - "$TYPESCRIPT_MODULE_PATH" "$HEAD_SHA" <<'NODE'
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const ts = require(process.argv[2]);

const [headSha] = process.argv.slice(3);
const scriptPath = 'mastracode/sdk/scripts/index-messages.ts';
const sourceText = execFileSync('git', ['show', `${headSha}:${scriptPath}`], {
  encoding: 'utf8',
  maxBuffer: 8 * 1024 * 1024,
});

function createCheckedSource(filePath, text) {
  const options = {
    noLib: true,
    noResolve: true,
    target: ts.ScriptTarget.Latest,
  };
  const resolvedPath = path.resolve(filePath);
  const host = ts.createCompilerHost(options, true);
  const originalFileExists = host.fileExists.bind(host);
  const originalGetSourceFile = host.getSourceFile.bind(host);
  const originalReadFile = host.readFile.bind(host);
  host.fileExists = fileName =>
    path.resolve(fileName) === resolvedPath || originalFileExists(fileName);
  host.readFile = fileName =>
    path.resolve(fileName) === resolvedPath ? text : originalReadFile(fileName);
  host.getSourceFile = (fileName, languageVersion, onError, shouldCreateNewSourceFile) =>
    path.resolve(fileName) === resolvedPath
      ? ts.createSourceFile(fileName, text, languageVersion, true, ts.ScriptKind.TS)
      : originalGetSourceFile(fileName, languageVersion, onError, shouldCreateNewSourceFile);
  const program = ts.createProgram([filePath], options, host);
  const source = program
    .getSourceFiles()
    .find(candidate => path.resolve(candidate.fileName) === resolvedPath);
  if (!source) throw new Error(`Unable to parse ${filePath}.`);
  return { checker: program.getTypeChecker(), source };
}

const { checker, source } = createCheckedSource(scriptPath, sourceText);

function importedBinding(moduleName, exportedName) {
  for (const statement of source.statements) {
    if (
      !ts.isImportDeclaration(statement) ||
      !ts.isStringLiteralLike(statement.moduleSpecifier) ||
      statement.moduleSpecifier.text !== moduleName ||
      !statement.importClause ||
      statement.importClause.isTypeOnly ||
      !statement.importClause.namedBindings ||
      !ts.isNamedImports(statement.importClause.namedBindings)
    ) {
      continue;
    }
    for (const element of statement.importClause.namedBindings.elements) {
      if (!element.isTypeOnly && (element.propertyName ?? element.name).text === exportedName) {
        const symbol = checker.getSymbolAtLocation(element.name);
        if (symbol) return { symbol };
      }
    }
  }
}

const helperBinding = importedBinding(
  '../src/utils/observation-index-input',
  'buildObservationIndexInput',
);

function unwrap(expression) {
  let current = expression;
  while (
    ts.isParenthesizedExpression(current) ||
    ts.isAsExpression(current) ||
    ts.isTypeAssertionExpression(current) ||
    ts.isNonNullExpression(current)
  ) {
    current = current.expression;
  }
  return current;
}

function isHelperCall(expression) {
  const candidate = unwrap(expression);
  const callee = ts.isCallExpression(candidate) ? unwrap(candidate.expression) : undefined;
  return (
    ts.isCallExpression(candidate) &&
    !!callee &&
    ts.isIdentifier(callee) &&
    !!helperBinding &&
    checker.getSymbolAtLocation(callee) === helperBinding.symbol
  );
}

function constantString(expression) {
  const candidate = unwrap(expression);
  if (ts.isStringLiteralLike(candidate)) return candidate.text;
  if (
    ts.isBinaryExpression(candidate) &&
    candidate.operatorToken.kind === ts.SyntaxKind.PlusToken
  ) {
    const left = constantString(candidate.left);
    const right = constantString(candidate.right);
    if (left !== undefined && right !== undefined) return left + right;
  }
}

function isIndexObservationMember(node) {
  if (ts.isPropertyAccessExpression(node)) return node.name.text === 'indexObservation';
  return (
    ts.isElementAccessExpression(node) &&
    !!node.argumentExpression &&
    constantString(node.argumentExpression) === 'indexObservation'
  );
}

function enclosingExpression(node) {
  let current = node;
  while (
    current.parent &&
    (ts.isParenthesizedExpression(current.parent) ||
      ts.isAsExpression(current.parent) ||
      ts.isTypeAssertionExpression(current.parent) ||
      ts.isNonNullExpression(current.parent)) &&
    current.parent.expression === current
  ) {
    current = current.parent;
  }
  return current;
}

function containingStatement(node) {
  let current = node;
  while (current.parent && !ts.isBlock(current.parent) && !ts.isSourceFile(current.parent)) {
    if (ts.isFunctionLike(current.parent)) return undefined;
    current = current.parent;
  }
  return current.parent && ts.isStatement(current) ? current : undefined;
}

function nearestFunction(node) {
  let current = node.parent;
  while (current) {
    if (ts.isFunctionLike(current)) return current;
    current = current.parent;
  }
}

function topLevelFunction(node) {
  const owner = nearestFunction(node);
  return (
    owner &&
    ts.isFunctionDeclaration(owner) &&
    !!owner.name &&
    ts.isSourceFile(owner.parent)
      ? owner
      : undefined
  );
}

function staticConstant(expression) {
  const candidate = unwrap(expression);
  if (candidate.kind === ts.SyntaxKind.TrueKeyword) return { known: true, value: true };
  if (candidate.kind === ts.SyntaxKind.FalseKeyword) return { known: true, value: false };
  if (candidate.kind === ts.SyntaxKind.NullKeyword) return { known: true, value: null };
  if (ts.isNumericLiteral(candidate)) return { known: true, value: Number(candidate.text) };
  if (ts.isBigIntLiteral(candidate)) {
    return { known: true, value: BigInt(candidate.text.slice(0, -1)) };
  }
  if (ts.isStringLiteralLike(candidate)) return { known: true, value: candidate.text };
  if (ts.isIdentifier(candidate)) {
    if (candidate.text === 'undefined') return { known: true, value: undefined };
    if (candidate.text === 'NaN') return { known: true, value: Number.NaN };
    if (candidate.text === 'Infinity') return { known: true, value: Infinity };
  }
  if (ts.isNoSubstitutionTemplateLiteral(candidate)) {
    return { known: true, value: candidate.text };
  }
  if (ts.isTemplateExpression(candidate)) {
    let value = candidate.head.text;
    for (const span of candidate.templateSpans) {
      const expressionValue = staticConstant(span.expression);
      if (!expressionValue.known) return { known: false };
      value += String(expressionValue.value) + span.literal.text;
    }
    return { known: true, value };
  }
  if (ts.isPrefixUnaryExpression(candidate)) {
    const operand = staticConstant(candidate.operand);
    if (!operand.known) return { known: false };
    try {
      switch (candidate.operator) {
        case ts.SyntaxKind.ExclamationToken:
          return { known: true, value: !operand.value };
        case ts.SyntaxKind.PlusToken:
          return { known: true, value: +operand.value };
        case ts.SyntaxKind.MinusToken:
          return { known: true, value: -operand.value };
        case ts.SyntaxKind.TildeToken:
          return { known: true, value: ~operand.value };
        default:
          return { known: false };
      }
    } catch {
      return { known: false };
    }
  }
  if (ts.isVoidExpression(candidate)) {
    return { known: true, value: undefined };
  }
  if (ts.isBinaryExpression(candidate)) {
    const left = staticConstant(candidate.left);
    const operator = candidate.operatorToken.kind;
    if (operator === ts.SyntaxKind.CommaToken) return staticConstant(candidate.right);
    if (operator === ts.SyntaxKind.AmpersandAmpersandToken && left.known) {
      return left.value ? staticConstant(candidate.right) : left;
    }
    if (operator === ts.SyntaxKind.BarBarToken && left.known) {
      return left.value ? left : staticConstant(candidate.right);
    }
    if (operator === ts.SyntaxKind.QuestionQuestionToken && left.known) {
      return left.value === null || left.value === undefined
        ? staticConstant(candidate.right)
        : left;
    }
    const right = staticConstant(candidate.right);
    if (!left.known || !right.known) return { known: false };
    try {
      switch (operator) {
        case ts.SyntaxKind.PlusToken:
          return { known: true, value: left.value + right.value };
        case ts.SyntaxKind.MinusToken:
          return { known: true, value: left.value - right.value };
        case ts.SyntaxKind.AsteriskToken:
          return { known: true, value: left.value * right.value };
        case ts.SyntaxKind.SlashToken:
          return { known: true, value: left.value / right.value };
        case ts.SyntaxKind.PercentToken:
          return { known: true, value: left.value % right.value };
        case ts.SyntaxKind.AsteriskAsteriskToken:
          return { known: true, value: left.value ** right.value };
        case ts.SyntaxKind.LessThanToken:
          return { known: true, value: left.value < right.value };
        case ts.SyntaxKind.LessThanEqualsToken:
          return { known: true, value: left.value <= right.value };
        case ts.SyntaxKind.GreaterThanToken:
          return { known: true, value: left.value > right.value };
        case ts.SyntaxKind.GreaterThanEqualsToken:
          return { known: true, value: left.value >= right.value };
        case ts.SyntaxKind.EqualsEqualsToken:
          return { known: true, value: left.value == right.value };
        case ts.SyntaxKind.ExclamationEqualsToken:
          return { known: true, value: left.value != right.value };
        case ts.SyntaxKind.EqualsEqualsEqualsToken:
          return { known: true, value: left.value === right.value };
        case ts.SyntaxKind.ExclamationEqualsEqualsToken:
          return { known: true, value: left.value !== right.value };
        case ts.SyntaxKind.AmpersandToken:
          return { known: true, value: left.value & right.value };
        case ts.SyntaxKind.BarToken:
          return { known: true, value: left.value | right.value };
        case ts.SyntaxKind.CaretToken:
          return { known: true, value: left.value ^ right.value };
        case ts.SyntaxKind.LessThanLessThanToken:
          return { known: true, value: left.value << right.value };
        case ts.SyntaxKind.GreaterThanGreaterThanToken:
          return { known: true, value: left.value >> right.value };
        case ts.SyntaxKind.GreaterThanGreaterThanGreaterThanToken:
          return { known: true, value: left.value >>> right.value };
        default:
          return { known: false };
      }
    } catch {
      return { known: false };
    }
  }
  return { known: false };
}

function staticBoolean(expression) {
  const constant = staticConstant(expression);
  return constant.known ? Boolean(constant.value) : undefined;
}

function isModuleInitialization(node) {
  let current = node.parent;
  while (current && !ts.isSourceFile(current)) {
    if (
      ts.isClassDeclaration(current) ||
      ts.isClassExpression(current)
    ) {
      return false;
    }
    current = current.parent;
  }
  return !!current;
}

function isStaticallyUnreachable(node, boundary) {
  let child = node;
  let parent = node.parent;
  while (parent) {
    if (
      (ts.isBlock(parent) || ts.isSourceFile(parent)) &&
      ts.isStatement(child)
    ) {
      const statementIndex = parent.statements.indexOf(child);
      if (
        statementIndex > 0 &&
        parent.statements
          .slice(0, statementIndex)
          .some(statementAlwaysExits)
      ) {
        return true;
      }
    }

    if (parent === boundary) break;

    // Switch dispatch is not modeled. A constant discriminant leaves a clause
    // body dead while every other authorization check still passes, and a
    // default clause is skipped whenever an earlier case matches, so every
    // clause body fails closed.
    if (ts.isCaseClause(parent) || ts.isDefaultClause(parent)) return true;

    // Loop bodies (for-of, for-in, and plain for) execute zero or more times
    // over a value the analysis cannot bound, so a guarded call inside one is
    // not guaranteed to run under the guard reasoned about in the enclosing
    // block. Treat the loop body as a disallowed position and fail closed,
    // mirroring the switch-clause rule; the loop head (iterable/initializer/
    // condition) still evaluates unconditionally and is left reachable.
    if (
      (ts.isForOfStatement(parent) || ts.isForInStatement(parent) || ts.isForStatement(parent)) &&
      child === parent.statement
    ) {
      return true;
    }

    if (ts.isBinaryExpression(parent) && child === parent.right) {
      const leftValue = staticBoolean(parent.left);
      if (
        (parent.operatorToken.kind === ts.SyntaxKind.AmpersandAmpersandToken &&
          leftValue === false) ||
        (parent.operatorToken.kind === ts.SyntaxKind.BarBarToken && leftValue === true)
      ) {
        return true;
      }
    }

    const condition =
      ts.isIfStatement(parent) ||
      ts.isConditionalExpression(parent) ||
      ts.isWhileStatement(parent) ||
      ts.isForStatement(parent)
        ? parent.expression
        : undefined;
    const value = condition ? staticBoolean(condition) : undefined;

    if (ts.isIfStatement(parent) && value !== undefined) {
      if ((child === parent.thenStatement && !value) || (child === parent.elseStatement && value)) {
        return true;
      }
    } else if (ts.isConditionalExpression(parent) && value !== undefined) {
      if ((child === parent.whenTrue && !value) || (child === parent.whenFalse && value)) {
        return true;
      }
    } else if (ts.isWhileStatement(parent) && child === parent.statement && value === false) {
      return true;
    } else if (
      ts.isForStatement(parent) &&
      child === parent.statement &&
      parent.condition &&
      staticBoolean(parent.condition) === false
    ) {
      return true;
    }

    child = parent;
    parent = parent.parent;
  }
  return false;
}

const topLevelFunctions = new Map();
for (const statement of source.statements) {
  if (ts.isFunctionDeclaration(statement) && statement.name && !statement.asteriskToken) {
    const symbol = checker.getSymbolAtLocation(statement.name);
    if (symbol) topLevelFunctions.set(symbol, statement);
  }
}

const topLevelCallGraph = new Map();
const rootCalls = new Set();

function directCalleeSymbol(call) {
  const callee = unwrap(call.expression);
  return ts.isIdentifier(callee) ? checker.getSymbolAtLocation(callee) : undefined;
}

function collectTopLevelCallGraph(node) {
  if (ts.isCallExpression(node)) {
    const targetSymbol = directCalleeSymbol(node);
    if (targetSymbol && topLevelFunctions.has(targetSymbol)) {
      const owner = topLevelFunction(node);
      if (owner && nearestFunction(node) === owner && !isStaticallyUnreachable(node, owner)) {
        const ownerSymbol = checker.getSymbolAtLocation(owner.name);
        if (ownerSymbol) {
          const callees = topLevelCallGraph.get(ownerSymbol) ?? new Set();
          callees.add(targetSymbol);
          topLevelCallGraph.set(ownerSymbol, callees);
        }
      } else if (
        !nearestFunction(node) &&
        isModuleInitialization(node) &&
        !isStaticallyUnreachable(node, source)
      ) {
        rootCalls.add(targetSymbol);
      }
    }
  }
  ts.forEachChild(node, collectTopLevelCallGraph);
}
collectTopLevelCallGraph(source);

const reachableTopLevelFunctions = new Set(rootCalls);
const pendingTopLevelFunctions = [...rootCalls];
while (pendingTopLevelFunctions.length > 0) {
  const owner = pendingTopLevelFunctions.pop();
  for (const callee of topLevelCallGraph.get(owner) ?? []) {
    if (!reachableTopLevelFunctions.has(callee)) {
      reachableTopLevelFunctions.add(callee);
      pendingTopLevelFunctions.push(callee);
    }
  }
}

function statementAlwaysExits(statement) {
  if (
    ts.isReturnStatement(statement) ||
    ts.isThrowStatement(statement) ||
    ts.isContinueStatement(statement) ||
    ts.isBreakStatement(statement)
  ) {
    return true;
  }
  if (ts.isBlock(statement)) {
    const last = statement.statements.at(-1);
    return !!last && statementAlwaysExits(last);
  }
  if (ts.isIfStatement(statement)) {
    const value = staticBoolean(statement.expression);
    if (value === true) return statementAlwaysExits(statement.thenStatement);
    if (value === false) {
      return !!statement.elseStatement && statementAlwaysExits(statement.elseStatement);
    }
    return (
      !!statement.elseStatement &&
      statementAlwaysExits(statement.thenStatement) &&
      statementAlwaysExits(statement.elseStatement)
    );
  }
  if (ts.isTryStatement(statement)) {
    // A finally that always exits dominates every other completion path.
    if (statement.finallyBlock && statementAlwaysExits(statement.finallyBlock)) {
      return true;
    }
    // Otherwise both the normal-completion path (the try block) and, when
    // present, the exception path (the catch block) must always exit. Required
    // conservatively so a catch that falls through is never mistaken for a
    // guard that always exits.
    if (!statementAlwaysExits(statement.tryBlock)) return false;
    return !statement.catchClause || statementAlwaysExits(statement.catchClause.block);
  }
  return false;
}

function missingInputGuardIdentifier(statement, symbol) {
  if (!ts.isIfStatement(statement)) return undefined;
  const condition = unwrap(statement.expression);
  if (
    !ts.isPrefixUnaryExpression(condition) ||
    condition.operator !== ts.SyntaxKind.ExclamationToken
  ) {
    return undefined;
  }
  const identifier = unwrap(condition.operand);
  if (
    !ts.isIdentifier(identifier) ||
    checker.getSymbolAtLocation(identifier) !== symbol ||
    !statementAlwaysExits(statement.thenStatement)
  ) {
    return undefined;
  }
  return identifier;
}

function helperBackedIdentifier(call, identifier) {
  const owner = topLevelFunction(call);
  const ownerSymbol = owner?.name ? checker.getSymbolAtLocation(owner.name) : undefined;
  const memoryParameter = owner?.parameters[0]?.name;
  const memoryMember = unwrap(call.expression);
  const memoryReceiver =
    (ts.isPropertyAccessExpression(memoryMember) || ts.isElementAccessExpression(memoryMember))
      ? unwrap(memoryMember.expression)
      : undefined;
  if (
    !owner ||
    owner.name?.text !== 'indexObservationGroupsFromMessages' ||
    !memoryParameter ||
    !ts.isIdentifier(memoryParameter) ||
    !memoryReceiver ||
    !ts.isIdentifier(memoryReceiver) ||
    checker.getSymbolAtLocation(memoryReceiver) !== checker.getSymbolAtLocation(memoryParameter) ||
    !ownerSymbol ||
    nearestFunction(call) !== owner ||
    !reachableTopLevelFunctions.has(ownerSymbol) ||
    isStaticallyUnreachable(call, owner)
  ) {
    return false;
  }

  const statement = containingStatement(call);
  const container = statement?.parent;
  if (!statement || (!ts.isBlock(container) && !ts.isSourceFile(container))) return false;
  const statementIndex = container.statements.indexOf(statement);
  if (statementIndex < 0) return false;
  const inputSymbol = checker.getSymbolAtLocation(identifier);
  if (!inputSymbol) return false;

  for (let declarationIndex = statementIndex - 1; declarationIndex >= 0; declarationIndex--) {
    const candidate = container.statements[declarationIndex];
    if (!ts.isVariableStatement(candidate) || !(candidate.declarationList.flags & ts.NodeFlags.Const)) {
      continue;
    }
    for (const declaration of candidate.declarationList.declarations) {
      if (
        ts.isIdentifier(declaration.name) &&
        checker.getSymbolAtLocation(declaration.name) === inputSymbol &&
        declaration.initializer &&
        isHelperCall(declaration.initializer)
      ) {
        let guardIdentifier;
        for (let index = declarationIndex + 1; index < statementIndex; index++) {
          guardIdentifier = missingInputGuardIdentifier(container.statements[index], inputSymbol);
          if (guardIdentifier) break;
        }
        if (!guardIdentifier) return false;

        const allowedReferences = new Set([declaration.name, guardIdentifier, identifier]);
        let hasUnexpectedReference = false;
        const visitReference = node => {
          if (hasUnexpectedReference) return;
          if (
            ts.isIdentifier(node) &&
            checker.getSymbolAtLocation(node) === inputSymbol &&
            !allowedReferences.has(node)
          ) {
            hasUnexpectedReference = true;
            return;
          }
          ts.forEachChild(node, visitReference);
        };
        for (let index = declarationIndex; index <= statementIndex; index++) {
          visitReference(container.statements[index]);
        }
        return !hasUnexpectedReference;
      }
    }
  }
  return false;
}

let indexReferences = 0;
let indexCalls = 0;
let invalidIndexReferences = 0;
let invalidMemoryReferences = 0;
const allowedMemoryMembers = new Set([
  'recall',
  'listMessagesByResourceId',
  'indexObservation',
]);

function isWithinTypeNode(node) {
  let current = node.parent;
  while (current && !ts.isStatement(current) && !ts.isSourceFile(current)) {
    if (ts.isTypeNode(current)) return true;
    current = current.parent;
  }
  return false;
}

function visit(node) {
  const owner = topLevelFunction(node);
  const memoryParameter =
    owner?.name?.text === 'indexObservationGroupsFromMessages'
      ? owner.parameters[0]?.name
      : undefined;
  const memorySymbol =
    memoryParameter && ts.isIdentifier(memoryParameter)
      ? checker.getSymbolAtLocation(memoryParameter)
      : undefined;

  if (
    memorySymbol &&
    ts.isElementAccessExpression(node) &&
    (!node.argumentExpression || constantString(node.argumentExpression) === undefined)
  ) {
    const receiver = unwrap(node.expression);
    if (
      ts.isIdentifier(receiver) &&
      checker.getSymbolAtLocation(receiver) === memorySymbol
    ) {
      invalidMemoryReferences++;
    }
  }

  if (
    memorySymbol &&
    ts.isIdentifier(node) &&
    checker.getSymbolAtLocation(node) === memorySymbol &&
    node !== memoryParameter
  ) {
    const expression = enclosingExpression(node);
    const parent = expression.parent;
    const memberName =
      ts.isPropertyAccessExpression(parent) && parent.expression === expression
        ? parent.name.text
        : ts.isElementAccessExpression(parent) &&
            parent.expression === expression &&
            parent.argumentExpression
          ? constantString(parent.argumentExpression)
          : undefined;
    if (!memberName || !allowedMemoryMembers.has(memberName)) {
      invalidMemoryReferences++;
    }
  }

  if (ts.isCallExpression(node)) {
    const callee = unwrap(node.expression);
    if (
      ts.isElementAccessExpression(callee) &&
      (!callee.argumentExpression ||
        constantString(callee.argumentExpression) === undefined)
    ) {
      // A computed call can synthesize "indexObservation" without ever
      // containing the reviewed member name in the source. This one-time
      // migration has no legitimate computed method calls, so fail closed.
      invalidIndexReferences++;
    }
  }

  if (isIndexObservationMember(node)) {
    indexReferences++;
    const expression = enclosingExpression(node);
    const call = expression.parent;
    if (!ts.isCallExpression(call) || call.expression !== expression) {
      invalidIndexReferences++;
    } else {
      indexCalls++;
      const input = call.arguments[0];
      const authorized =
        !expression.questionDotToken &&
        !call.questionDotToken &&
        !!input &&
        ts.isIdentifier(unwrap(input)) &&
        helperBackedIdentifier(call, unwrap(input));
      if (!authorized) invalidIndexReferences++;
    }
  } else if (
    ts.isIdentifier(node) &&
    node.text === 'indexObservation' &&
    !isWithinTypeNode(node) &&
    !(
      ts.isPropertyAccessExpression(node.parent) &&
      node.parent.name === node &&
      isIndexObservationMember(node.parent)
    )
  ) {
    invalidIndexReferences++;
  } else if (
    ts.isStringLiteralLike(node) &&
    node.text === 'indexObservation' &&
    !isWithinTypeNode(node) &&
    !(
      ts.isElementAccessExpression(node.parent) &&
      node.parent.argumentExpression === node &&
      isIndexObservationMember(node.parent)
    )
  ) {
    invalidIndexReferences++;
  }
  ts.forEachChild(node, visit);
}
visit(source);

if (
  !helperBinding ||
  indexCalls < 1 ||
  indexReferences !== indexCalls ||
  invalidIndexReferences > 0 ||
  invalidMemoryReferences > 0
) {
  console.error(
    `${scriptPath} must pass buildObservationIndexInput output to every indexObservation call. ` +
      `Switch dispatch is not modeled, so a case or default clause body counts as statically ` +
      `unreachable; move the call out of the switch.`,
  );
  process.exit(1);
}
NODE
}

supervisor_provider_gate_verified=false
if grep -Fxq 'packages/core/src/agent/__tests__/supervisor-integration.test.ts' "$changed_files"; then
  if git_regular_file_at_head 'packages/core/src/agent/__tests__/supervisor-integration.test.ts' &&
    ! core_supervisor_test_preserves_provider_gate; then
    echo 'The exact supervisor suite changed its frozen real-provider safety boundary.' >&2
    exit 1
  fi
  if git_regular_file_at_head 'packages/core/src/agent/__tests__/supervisor-integration.test.ts'; then
    supervisor_provider_gate_verified=true
  fi
fi

tool_approval_replay_harness_verified=false
if grep -Fxq 'packages/core/src/agent/__tests__/tool-approval.e2e.test.ts' "$changed_files"; then
  if git_regular_file_at_head 'packages/core/src/agent/__tests__/tool-approval.e2e.test.ts' &&
    ! tool_approval_test_preserves_replay_harness; then
    echo 'The exact tool-approval suite changed its frozen replay harness.' >&2
    exit 1
  fi
  if git_regular_file_at_head 'packages/core/src/agent/__tests__/tool-approval.e2e.test.ts'; then
    tool_approval_replay_harness_verified=true
  fi
fi

is_server_generated_artifact() {
  case "$1" in
    client-sdks/client-js/src/route-types.generated.ts | \
      packages/cli/src/commands/api/route-metadata.generated.ts | \
      packages/core/src/auth/ee/interfaces/permissions.generated.ts) return 0 ;;
    *) return 1 ;;
  esac
}

while IFS= read -r file; do
  if [[ "$file" == packages/agent-builder/integration-tests/README.md ]]; then
    # The root workspace owns fixture compilation; the nested integration
    # package remains outside the installed and runnable workspace graph.
    printf '%s\n' packages/agent-builder >> "$workspace_candidates"
    continue
  fi
  if is_server_generated_artifact "$file"; then
    # These exact generated consumers are owned by Server route/permission
    # sources. Their output can be committed without granting general fork
    # validation coverage to the Client SDK, CLI, or Core workspaces.
    printf '%s\n' "packages/server" >> "$workspace_candidates"
    continue
  fi

  workspace_found=false
  search_dir="$(dirname "$file")"
  while [[ "$search_dir" != "." && "$search_dir" != "/" ]]; do
    manifest_path="${search_dir}/package.json"
    if [[ "$manifest_path" == */__fixtures__/* ]]; then
      search_dir="$(dirname "$search_dir")"
      continue
    fi
    if [[ -f "$manifest_path" ]] ||
      git cat-file -e "${HEAD_SHA}:${manifest_path}" 2>/dev/null ||
      git cat-file -e "${BASE_SHA}:${manifest_path}" 2>/dev/null; then
      printf '%s\n' "$search_dir" >> "$workspace_candidates"
      workspace_found=true
      break
    fi
    search_dir="$(dirname "$search_dir")"
  done
  if [[ "$workspace_found" == false ]]; then
    printf '%s\n' "$file" >> "$unowned_files"
  fi
done < "$changed_files"

sort -u "$workspace_candidates" > "$changed_workspaces"

echo "Changed workspaces:"
cat "$changed_workspaces"

while IFS= read -r workspace; do
  if [[ ! -f "$workspace/package.json" ]]; then
    printf '%s\n' "$workspace" >> "$unsupported_workspaces"
    continue
  fi
  case "$workspace" in
    auth/okta | browser/stagehand | code-mode/quickjs | packages/_internal-core | packages/_types-builder | packages/agent-builder | packages/cli | packages/codemod | packages/core | packages/deployer | packages/editor | packages/mcp | packages/memory | packages/schema-compat | packages/server | client-sdks/ai-sdk | client-sdks/client-js | stores/_test-utils | stores/clickhouse | stores/cloudflare | stores/convex | stores/dsql | stores/dynamodb | stores/elasticsearch | stores/mssql | stores/mysql | stores/oracledb | stores/spanner | stores/valkey | stores/libsql | stores/mongodb | stores/pg | stores/redis | stores/upstash | mastracode | mastracode/sdk | mastracode/tui | pubsub/google-cloud-pubsub | pubsub/redis-streams | workflows/inngest | workflows/temporal | observability/mastra | docs) ;;
    agent-sdks/claude | agent-sdks/openai | mastracode/factory)
      # Admitted only with PR 631's exact reviewed graph and owned sources.
      if [[ "$pf9666_patched_cfworker_graph" == false ]]; then
        printf '%s\n' "$workspace" >> "$unsupported_workspaces"
      fi
      ;;
    packages/memory/integration-tests)
      # PF-4233 admits exactly one real-PostgreSQL suite from this nested,
      # separately locked package. Its manifest, lockfile, Vitest config,
      # global setup, workers, and every other suite stay outside the runnable
      # graph; they fail closed below instead of riding on this admission.
      ;;
    server-adapters/fastify)
      if [[ "$pf3553_selected_route_exports" == false ]]; then
        printf '%s\n' "$workspace" >> "$unsupported_workspaces"
      fi
      ;;
    *) printf '%s\n' "$workspace" >> "$unsupported_workspaces" ;;
  esac
done < "$changed_workspaces"

while IFS= read -r file; do
  if [[ "$file" == packages/memory/integration-tests/* && \
    "$file" != "$MEMORY_SOURCE_FENCE_PG_TEST" ]]; then
    printf '%s\n' "$file" >> "$unsupported_memory_integration_files"
  fi
done < "$changed_files"

while IFS= read -r file; do
  case "$file" in
    .changeset/* | \
      .github/papersflow/main-known-failures.json | \
      .github/scripts/run-papersflow-fork-pr-validation.bash | \
      .github/scripts/check-packed-declaration-fixture.mjs | \
      .github/scripts/papersflow-main-known-failures.mjs | \
      .github/workflows/README.md | \
      .github/workflows/e2e-docs.yml | \
      .github/workflows/labeler.yml | \
      .github/workflows/lint-docs.yml | \
      .github/workflows/lint.yml | \
      .github/workflows/mastracode-e2e.yml | \
      .github/workflows/papersflow-fork-main.yml | \
      .github/workflows/papersflow-fork-pr.yml | \
      .github/workflows/prebuild.yml | \
      pnpm-lock.yaml | \
      scripts/commonjs-tsc-fixer.js | \
      scripts/commonjs-tsc-fixer.test.ts | \
      scripts/types-builder.test.ts | \
      scripts/tsconfig.json | \
      scripts/vitest.config.ts | \
      vitest.config.ts) ;;
    harnessv1/sections/*.md)
      # A Markdown suffix is not enough: symlinks can escape the reviewed tree
      # or disappear on checkout, and deleted documents cannot be formatted.
      # Only immutable regular blobs at the proposed head enter the docs lane.
      git_regular_file_at_head "$file" ||
        printf '%s\n' "$file" >> "$unsupported_inputs"
      ;;
    pnpm-workspace.yaml | patches/@cfworker__json-schema@4.1.6.patch)
      # Admitted only by the exact PF-9666 patched cfworker graph above.
      [[ "$pf9666_patched_cfworker_graph" == true ]] ||
        printf '%s\n' "$file" >> "$unsupported_inputs"
      ;;
    *) printf '%s\n' "$file" >> "$unsupported_inputs" ;;
  esac
done < "$unowned_files"

grep -E '^(package\.json|pnpm-workspace\.yaml|patches/)' "$changed_files" |
  if [[ "$pf9666_patched_cfworker_graph" == true ]]; then
    grep -Fvx -e pnpm-workspace.yaml -e patches/@cfworker__json-schema@4.1.6.patch
  else
    cat
  fi >> "$unsupported_inputs" || true
# Server and Fastify validation invoke package-owned scripts. Admit their two
# manifests only after the exact PF-3553 semantic predicate above succeeds;
# every other edit fails before PR-controlled package commands can run.
if [[ "$pf3553_selected_route_exports" == false ]]; then
  grep -E \
    '^(packages/server/package\.json|server-adapters/fastify/package\.json)$' \
    "$changed_files" >> "$unsupported_inputs" || true
fi

agent_builder_fixture_dependency=false
if grep -Fxq packages/agent-builder/package.json "$changed_files"; then
  if verify_agent_builder_fixture_dependency "$merge_base_sha" "$HEAD_SHA"; then
    agent_builder_fixture_dependency=true
  else
    printf '%s\n' packages/agent-builder/package.json >> "$unsupported_inputs"
  fi
fi


inngest_pf2057_dependency_cleanup=false
inngest_manifest_changed=false
lockfile_changed=false
grep -Fxq 'workflows/inngest/package.json' "$changed_files" && inngest_manifest_changed=true
grep -Fxq 'pnpm-lock.yaml' "$changed_files" && lockfile_changed=true
if [[ "$inngest_manifest_changed" == true && "$lockfile_changed" == true ]] &&
  verify_pf2057_inngest_dependency_cleanup "$merge_base_sha" "$HEAD_SHA"; then
  inngest_pf2057_dependency_cleanup=true
fi

# PF-9666 admits one reviewed schema-compat devDependency, whose lockfile
# change adds a package and snapshot entry outside the importer sections.
schema_compat_pf9666_cfworker=false
if [[ "$lockfile_changed" == true ]] &&
  grep -Fxq 'packages/schema-compat/package.json' "$changed_files" &&
  verify_pf9666_cfworker_dependency "$merge_base_sha" "$HEAD_SHA"; then
  schema_compat_pf9666_cfworker=true
fi

# The PF-9666 patched cfworker graph pins the whole lockfile blob, including its
# peer-variant re-keys in importers whose manifests did not change.
if [[ "$lockfile_changed" == true && "$inngest_pf2057_dependency_cleanup" == false &&
  "$schema_compat_pf9666_cfworker" == false && "$pf9666_patched_cfworker_graph" == false ]]; then
  node - "$merge_base_sha" "$HEAD_SHA" > "$changed_lockfile_importers" <<'NODE'
const { execFileSync } = require('node:child_process');

function lockfileSections(sha) {
  const lockfile = execFileSync('git', ['show', `${sha}:pnpm-lock.yaml`], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
  const lines = lockfile.split('\n');
  const sections = new Map();
  const start = lines.indexOf('importers:');
  if (start < 0) return { importers: sections, nonImporterGraph: lockfile };

  let importer;
  let body = [];
  let end = lines.length;
  const flush = () => {
    if (importer !== undefined) sections.set(importer, body.join('\n'));
  };

  for (let index = start + 1; index < lines.length; index += 1) {
    const line = lines[index];
    if (line && !line.startsWith(' ')) {
      end = index;
      break;
    }
    const match = /^  (\S.*):$/.exec(line);
    if (match) {
      flush();
      importer = match[1].replace(/^'|'$/g, '').replace(/''/g, "'");
      body = [];
    } else if (importer !== undefined) {
      body.push(line);
    }
  }
  flush();
  return {
    importers: sections,
    nonImporterGraph: [...lines.slice(0, start), ...lines.slice(end)].join('\n'),
  };
}

const before = lockfileSections(process.argv[2]);
const after = lockfileSections(process.argv[3]);
if (before.nonImporterGraph !== after.nonImporterGraph) {
  console.log('__PAPERSFLOW_NON_IMPORTER_GRAPH__');
}
const importers = new Set([...before.importers.keys(), ...after.importers.keys()]);
for (const importer of [...importers].sort()) {
  if (before.importers.get(importer) !== after.importers.get(importer)) console.log(importer);
}
NODE

  lockfile_importers_match_manifests=true
  if [[ ! -s "$changed_lockfile_importers" ]]; then
    lockfile_importers_match_manifests=false
  fi
  while IFS= read -r importer; do
    if [[ "$importer" == "__PAPERSFLOW_NON_IMPORTER_GRAPH__" ]]; then
      lockfile_importers_match_manifests=false
      echo "Lockfile content outside importer sections changed without an owned validation target." >&2
      continue
    fi
    manifest="${importer}/package.json"
    if [[ "$importer" == "." ]]; then
      manifest="package.json"
    fi
    if ! grep -Fxq "$manifest" "$changed_files"; then
      lockfile_importers_match_manifests=false
      echo "Lockfile importer changed without its manifest: $importer" >&2
    fi
  done < "$changed_lockfile_importers"

  if [[ "$lockfile_importers_match_manifests" == false ]]; then
    printf '%s\n' 'pnpm-lock.yaml' >> "$unsupported_inputs"
  fi
fi

verify_pf2050_inngest_coordination() (
  local expected_paths actual_paths path
  expected_paths="$(mktemp)"
  actual_paths="$(mktemp)"
  trap 'rm -f "$expected_paths" "$actual_paths"' EXIT

  printf '%s\n' \
    .github/workflows/papersflow-fork-pr.yml \
    workflows/inngest/docker-compose.yaml \
    workflows/inngest/package.json \
    workflows/inngest/src/__tests__/adapters/_utils.ts \
    workflows/inngest/src/__tests__/inngest-test-runtime.test.ts \
    workflows/inngest/src/__tests__/inngest-test-runtime.ts \
    workflows/inngest/src/index.test.ts |
    LC_ALL=C sort > "$expected_paths"
  grep -E '^(\.github/workflows/|workflows/inngest/)' "$changed_files" |
    LC_ALL=C sort > "$actual_paths" || true

  if ! cmp -s "$expected_paths" "$actual_paths"; then
    echo 'PF-2050 manifest coordination must use exactly the seven reviewed workflow/manager paths.' >&2
    diff -u "$expected_paths" "$actual_paths" >&2 || true
    return 1
  fi
  if grep -Fxq 'pnpm-lock.yaml' "$changed_files"; then
    echo 'PF-2050 is a script-only manifest change; pnpm-lock.yaml must remain unchanged.' >&2
    return 1
  fi
  while IFS= read -r path; do
    if ! git_regular_file_at_head "$path"; then
      echo "PF-2050 reviewed coordination path is not a regular file: $path" >&2
      return 1
    fi
  done < "$expected_paths"

  node - "$merge_base_sha" "$HEAD_SHA" <<'NODE'
const { execFileSync } = require('node:child_process');
const { isDeepStrictEqual } = require('node:util');

const [baseSha, headSha] = process.argv.slice(2);
const readAt = (sha, path) => execFileSync('git', ['show', `${sha}:${path}`], { encoding: 'utf8' });

const manifestPath = 'workflows/inngest/package.json';
const baseManifest = JSON.parse(readAt(baseSha, manifestPath));
const headManifest = JSON.parse(readAt(headSha, manifestPath));
const removedScript = baseManifest.scripts?.['test:docker'];
if (
  removedScript !==
  "docker-compose up -d && vitest run --no-isolate --retry=1 --exclude='src/__tests__/adapters/**' && docker-compose down"
) {
  throw new Error('PF-2050 base no longer contains the reviewed failure-unsafe test:docker lifecycle.');
}
const expectedManifest = structuredClone(baseManifest);
delete expectedManifest.scripts['test:docker'];
if (!isDeepStrictEqual(headManifest, expectedManifest)) {
  throw new Error('PF-2050 package.json may only remove the reviewed test:docker script.');
}

const workflowPath = '.github/workflows/papersflow-fork-pr.yml';
const baseWorkflow = readAt(baseSha, workflowPath);
const headWorkflow = readAt(headSha, workflowPath);
const removeNamedStep = (source, name) => {
  const marker = `\n      - name: ${name}\n`;
  const start = source.indexOf(marker);
  if (start < 0 || source.indexOf(marker, start + marker.length) >= 0) {
    throw new Error(`PF-2050 base must contain exactly one legacy workflow step: ${name}`);
  }
  const nextStep = source.indexOf('\n      - name: ', start + marker.length);
  const end = nextStep < 0 ? source.length : nextStep;
  return {
    source: source.slice(0, start) + (nextStep < 0 ? '' : source.slice(end)),
    removed: source.slice(start, end),
  };
};

let expectedWorkflow = baseWorkflow;
const startStep = removeNamedStep(expectedWorkflow, 'Start pinned Inngest dev server when index suite is owned');
expectedWorkflow = startStep.source;
const stopStep = removeNamedStep(expectedWorkflow, 'Stop pinned Inngest dev server');
expectedWorkflow = stopStep.source;
for (const [fragment, removed] of [
  ['docker run --detach --name mastra-inngest-test', startStep.removed],
  ["echo 'MASTRA_INNGEST_TEST_DOCKER=1' >> \"$GITHUB_ENV\"", startStep.removed],
  ['docker rm --force mastra-inngest-test', stopStep.removed],
]) {
  if (!removed.includes(fragment)) {
    throw new Error(`PF-2050 legacy workflow step no longer contains the reviewed owner: ${fragment}`);
  }
}
for (const fragment of [
  'Start pinned Inngest dev server when index suite is owned',
  'Stop pinned Inngest dev server',
  'MASTRA_INNGEST_TEST_DOCKER=1',
  'docker run --detach --name mastra-inngest-test',
]) {
  if (headWorkflow.includes(fragment)) {
    throw new Error(`PF-2050 workflow retained duplicate Inngest lifecycle ownership: ${fragment}`);
  }
}
if (headWorkflow !== expectedWorkflow) {
  throw new Error('PF-2050 workflow may only remove the two legacy Inngest lifecycle steps.');
}
NODE
)

inngest_pf2050_coordination=false
if [[ "$inngest_manifest_changed" == true && "$inngest_pf2057_dependency_cleanup" == false ]]; then
  if verify_pf2050_inngest_coordination; then
    inngest_pf2050_coordination=true
  else
    printf '%s\n' \
      .github/workflows/papersflow-fork-pr.yml \
      workflows/inngest/package.json \
      >> "$unsupported_inputs"
  fi
fi

# PF-2044 owns source and test execution for these workspaces, not mutable
# package-command definitions. PF-2050 admits one script-only removal paired
# with its exact workflow/runtime-manager surface; PF-2057 admits only the
# reviewed unused dependency removals and their byte-exact lockfile cleanup.
while IFS= read -r path; do
  if [[ "$path" == 'workflows/inngest/package.json' ]] &&
    { [[ "$inngest_pf2050_coordination" == true ]] ||
      [[ "$inngest_pf2057_dependency_cleanup" == true ]]; }; then
    continue
  fi
  # The Agent SDK manifests are admitted only as the two blobs the exact PF-9666
  # patched cfworker graph pins.
  if [[ "$path" == agent-sdks/claude/package.json || "$path" == agent-sdks/openai/package.json ]] &&
    [[ "$pf9666_patched_cfworker_graph" == true ]]; then
    continue
  fi
  printf '%s\n' "$path" >> "$unsupported_inputs"
done < <(
  scan_status=0
  grep -E \
    '^(agent-sdks/(claude|openai)|client-sdks/client-js|mastracode/(factory|sdk|tui)|pubsub/(google-cloud-pubsub|redis-streams)|stores/(clickhouse|cloudflare|convex|dsql|dynamodb|elasticsearch|mssql|mysql|oracledb|spanner|valkey|libsql)|workflows/inngest)/package\.json$' \
    "$changed_files" || scan_status=$?
  # A read error refuses through an entry no exception admits.
  if (( scan_status > 1 )); then
    printf '%s\n' 'changed workspace manifests (scan failed)'
  fi
)

inngest_index_test_changed=false
inngest_compose_changed=false
inngest_adapter_utils_changed=false
inngest_pf2042_trio_only=false
grep -Fxq 'workflows/inngest/src/index.test.ts' "$changed_files" && inngest_index_test_changed=true
grep -Fxq 'workflows/inngest/docker-compose.yaml' "$changed_files" && inngest_compose_changed=true
grep -Fxq 'workflows/inngest/src/__tests__/adapters/_utils.ts' "$changed_files" && inngest_adapter_utils_changed=true
inngest_pf2042_changed_count=0
[[ "$inngest_index_test_changed" == true ]] && ((inngest_pf2042_changed_count += 1))
[[ "$inngest_compose_changed" == true ]] && ((inngest_pf2042_changed_count += 1))
[[ "$inngest_adapter_utils_changed" == true ]] && ((inngest_pf2042_changed_count += 1))
if {
  [[ "$inngest_compose_changed" == true || "$inngest_adapter_utils_changed" == true ]] &&
    (( inngest_pf2042_changed_count < 3 ));
} || {
  (( inngest_pf2042_changed_count == 3 )) &&
    { ! git_regular_file_at_head workflows/inngest/src/index.test.ts ||
      ! git_regular_file_at_head workflows/inngest/docker-compose.yaml ||
      ! git_regular_file_at_head workflows/inngest/src/__tests__/adapters/_utils.ts; }
}; then
  printf '%s\n' \
    workflows/inngest/src/index.test.ts \
    workflows/inngest/docker-compose.yaml \
    workflows/inngest/src/__tests__/adapters/_utils.ts \
    >> "$unsupported_owned_workspace_pairs"
fi
if (( inngest_pf2042_changed_count == 3 )) &&
  ! grep -E '^workflows/inngest/' "$changed_files" |
    grep -Ev '^(workflows/inngest/src/index\.test\.ts|workflows/inngest/docker-compose\.yaml|workflows/inngest/src/__tests__/adapters/_utils\.ts)$' |
    grep -q .; then
  inngest_pf2042_trio_only=true
fi
if [[ "$inngest_pf2042_trio_only" == true ]]; then
  verify_pf2042_inngest_topology
fi

inngest_manager_owns_runtime=false
if git_regular_file_at_head workflows/inngest/src/__tests__/inngest-test-runtime.ts &&
  git_regular_file_at_head workflows/inngest/src/__tests__/inngest-test-runtime.test.ts &&
  git show "$HEAD_SHA:workflows/inngest/src/index.test.ts" |
    grep -Fq 'new InngestTestRuntimeManager' &&
  ! git show "$HEAD_SHA:.github/workflows/papersflow-fork-pr.yml" |
    grep -Eq 'Start pinned Inngest dev server|MASTRA_INNGEST_TEST_DOCKER=1|docker run --detach --name mastra-inngest-test'; then
  inngest_manager_owns_runtime=true
fi

while IFS= read -r file; do
  if [[ "$file" =~ ^mastracode/.*\.(cjs|cts|js|jsx|mjs|mts|ts|tsx)$ ]]; then
    if grep -Eq '\.(test|spec)\.(cjs|cts|js|jsx|mjs|mts|ts|tsx)$|\.test-d\.ts$' <<< "$file"; then
      if ! git_regular_file_at_head "$file"; then
        printf '%s\n' "$file" >> "$missing_mastracode_tests"
      else
        case "$file" in
          mastracode/tui/src/tui/components/login-dialog.test.ts | \
            mastracode/tui/src/tui/event-dispatch.test.ts | \
            mastracode/tui/src/tui/notify.test.ts | \
            mastracode/tui/src/tui/__tests__/goal-manager.test.ts | \
            mastracode/sdk/src/headless/run-mc.test.ts | \
            mastracode/sdk/src/utils/__tests__/observation-index-input.test.ts | \
            mastracode/sdk/src/utils/__tests__/signals-pubsub.test.ts | \
            mastracode/factory/src/routes/projects.test.ts) ;;
          *) printf '%s\n' "$file" >> "$unsupported_mastracode_tests" ;;
        esac
      fi
      continue
    fi
    required_test=""
    case "$file" in
      mastracode/tui/src/tui/components/login-dialog.ts)
        required_test="mastracode/tui/src/tui/components/login-dialog.test.ts"
        ;;
      mastracode/tui/src/tui/event-dispatch.ts)
        required_test="mastracode/tui/src/tui/event-dispatch.test.ts"
        ;;
      mastracode/tui/src/tui/notify.ts)
        required_test="mastracode/tui/src/tui/notify.test.ts"
        ;;
      mastracode/tui/src/tui/goal-manager.ts)
        required_test="mastracode/tui/src/tui/__tests__/goal-manager.test.ts"
        ;;
      mastracode/sdk/src/goal-manager.ts)
        # The accepted upstream history moved the implementation into Code SDK;
        # the TUI regression exercises it through the package re-export.
        required_test="mastracode/tui/src/tui/__tests__/goal-manager.test.ts"
        ;;
      mastracode/sdk/src/headless/run-mc.ts)
        required_test="mastracode/sdk/src/headless/run-mc.test.ts"
        ;;
      mastracode/sdk/scripts/index-messages.ts | \
        mastracode/sdk/src/utils/observation-index-input.ts)
        required_test="mastracode/sdk/src/utils/__tests__/observation-index-input.test.ts"
        ;;
      mastracode/sdk/src/utils/signals-pubsub.ts)
        required_test="mastracode/sdk/src/utils/__tests__/signals-pubsub.test.ts"
        ;;
      mastracode/factory/src/routes/projects.ts)
        # The in-process route suite covers project settings validation; the
        # sibling concurrency suite needs FACTORY_TEST_POSTGRES_URL for its
        # PostgreSQL case and stays outside this pair.
        required_test="mastracode/factory/src/routes/projects.test.ts"
        ;;
      mastracode/sdk/src/index.ts | mastracode/tui/src/main.ts)
        # Composition roots: no single unit suite owns them; build:mastracode
        # compiles both packages and their owned suites exercise the wiring.
        # Restoration-only edits are accepted under the build gate.
        ;;
      *)
        printf '%s\n' "$file" >> "$unsupported_mastracode_sources"
        ;;
    esac
    if [[ -n "$required_test" ]]; then
      if ! git_regular_file_at_head "$file" || ! git_regular_file_at_head "$required_test"; then
        printf '%s\n' "$file" >> "$unsupported_mastracode_sources"
      elif ! grep -Fxq "$required_test" "$changed_files"; then
        # The paired suite exists but was not edited: force it to RUN so the
        # source change is still executed against its owned coverage instead
        # of failing closed on parse-only or restoration commits.
        printf '%s\n' "$required_test" >> "$forced_mastracode_tests"
      fi
    fi
  fi
done < "$changed_files"

if grep -Eq \
  '^(mastracode/sdk/scripts/index-messages\.ts|mastracode/sdk/src/utils/observation-index-input\.ts)$' \
  "$changed_files"; then
  if ! git_regular_file_at_head mastracode/sdk/scripts/index-messages.ts ||
    ! git_regular_file_at_head mastracode/sdk/src/utils/observation-index-input.ts ||
    ! mastracode_observation_migration_uses_helper; then
    printf '%s\n' mastracode/sdk/scripts/index-messages.ts \
      >> "$unsupported_mastracode_sources"
  fi
fi

queue_owned_workspace_test() {
  local source_file="$1"
  local test_file="$2"
  if ! git_regular_file_at_head "$source_file" || ! git_regular_file_at_head "$test_file"; then
    printf '%s\n' "$source_file" >> "$unsupported_owned_workspace_sources"
  elif ! grep -Fxq "$test_file" "$changed_files"; then
    printf '%s\n' "$test_file" >> "$forced_workspace_tests"
  fi
}

# PF-8105: the validator runs QuickJS's own build and lint scripts, so a PR may
# change only its TypeScript sources and tests under src/. A manifest, build or
# test config edit fails closed before any PR-controlled package command runs.
while IFS= read -r file; do
  if [[ "$file" == code-mode/quickjs/* && ! "$file" =~ ^code-mode/quickjs/src/.*\.ts$ ]]; then
    printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
  fi
done < "$changed_files"

types_builder_changed=false
while IFS= read -r file; do
  case "$file" in
    packages/_types-builder/src/index.js | packages/_types-builder/src/replace-types.js | \
      scripts/types-builder.test.ts)
      types_builder_changed=true
      queue_owned_workspace_test "$file" scripts/types-builder.test.ts
      ;;
    packages/_types-builder/*)
      printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
      ;;
    packages/agent-builder/tsdown.config.ts | packages/agent-builder/src/agent-builder.test.ts | \
      packages/agent-builder/integration-tests/README.md)
      queue_owned_workspace_test "$file" packages/agent-builder/src/agent-builder.test.ts
      ;;
    packages/agent-builder/tsconfig.fixtures.json)
      if verify_agent_builder_fixture_config "$HEAD_SHA"; then
        queue_owned_workspace_test "$file" packages/agent-builder/src/agent-builder.test.ts
      else
        printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
      fi
      ;;
    packages/agent-builder/package.json)
      if [[ "$agent_builder_fixture_dependency" == true ]]; then
        queue_owned_workspace_test "$file" packages/agent-builder/src/agent-builder.test.ts
      else
        printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
      fi
      ;;
    packages/agent-builder/*)
      printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
      ;;
  esac
done < "$changed_files"

if [[ "$types_builder_changed" == true ]]; then
  if ! node - "$TYPESCRIPT_MODULE_PATH" <<'NODE'
const path = require('node:path');
const ts = require(process.argv[2]);
const project = ts.getParsedCommandLineOfConfigFile('scripts/tsconfig.json', {}, {
  ...ts.sys,
  onUnRecoverableConfigFileDiagnostic(diagnostic) {
    console.error(ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n'));
  },
});
if (!project || project.errors.length > 0 ||
  !project.fileNames.includes(path.resolve('scripts/types-builder.test.ts'))) {
  console.error('Generator validation requires scripts/types-builder.test.ts in the resolved scripts TypeScript project.');
  process.exit(1);
}
NODE
  then
    printf '%s\n' 'scripts/tsconfig.json' >> "$unsupported_owned_workspace_sources"
  fi
fi

# The Client SDK is admitted only through exact source-and-test ownership.
# Generated route types remain owned by the Server generator path above.
# Direct Harness resource edits execute their request-contract regression;
# public entrypoint edits execute the package-export regression. Both paths
# also build, typecheck, and lint the complete Client SDK workspace.
while IFS= read -r file; do
  [[ "$file" == client-sdks/client-js/* ]] || continue

  if [[ "$file" == 'client-sdks/client-js/src/route-types.generated.ts' ]]; then
    continue
  fi
  if ! [[ "$file" =~ \.(cjs|cts|js|jsx|mjs|mts|ts|tsx)$ ]]; then
    printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
    continue
  fi
  if grep -Eq '\.(test|spec)\.(cjs|cts|js|jsx|mjs|mts|ts|tsx)$|\.test-d\.ts$' <<< "$file"; then
    case "$file" in
      client-sdks/client-js/src/index.test.ts | client-sdks/client-js/src/resources/harness.test.ts) ;;
      *) printf '%s\n' "$file" >> "$unsupported_owned_workspace_tests" ;;
    esac
    if ! git_regular_file_at_head "$file"; then
      printf '%s\n' "$file" >> "$unsupported_owned_workspace_tests"
    fi
    continue
  fi

  case "$file" in
    client-sdks/client-js/src/index.ts)
      queue_owned_workspace_test "$file" client-sdks/client-js/src/index.test.ts
      ;;
    client-sdks/client-js/src/resources/harness.ts)
      queue_owned_workspace_test "$file" client-sdks/client-js/src/resources/harness.test.ts
      ;;
    *) printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources" ;;
  esac
done < "$changed_files"

# Reviewed shared conformance helpers, each owned by the suites that execute
# it. A change confined to these helpers is owned; any other stores/_test-utils
# change still needs its own changed Vitest file below.
storage_conformance_helpers='^stores/_test-utils/src/(domains/workflows/atomic-resume\.ts|index\.ts|domains/memory/observational-memory\.ts)$'
storage_atomic_resume_conformance_owned=false
if grep -Eq "$storage_conformance_helpers" "$changed_files" &&
  ! grep -E '^stores/_test-utils/' "$changed_files" |
    grep -Ev "$storage_conformance_helpers" |
    grep -q .; then
  storage_atomic_resume_conformance_owned=true
fi
# Each changed helper's owner suites run whatever else changed with it, so a
# changed _test-utils Vitest file never stands in for them.
while IFS= read -r file; do
  queue_owned_workspace_test "$file" stores/libsql/src/storage/domains/workflows/atomic-resume.test.ts
  queue_owned_workspace_test "$file" stores/pg/src/storage/domains/workflows/atomic-resume.test.ts
done < <(
  grep -E '^stores/_test-utils/src/(domains/workflows/atomic-resume\.ts|index\.ts)$' "$changed_files"
)
# PF-6182: the shared observational-memory contract runs from the in-memory
# suite (createTestSuite over MockStore) and the libSQL store suite.
while IFS= read -r file; do
  queue_owned_workspace_test "$file" stores/_test-utils/src/index.test.ts
  queue_owned_workspace_test "$file" stores/libsql/src/storage/index.test.ts
done < <(
  grep -E '^stores/_test-utils/src/domains/memory/observational-memory\.ts$' "$changed_files"
)

storage_harness_factory_registered=false
if grep -Eq '^stores/_test-utils/src/(domains/harness/index\.ts|factory\.ts|index\.test\.ts)$' "$changed_files"; then
  storage_harness_factory_valid=false
  storage_harness_entrypoint_valid=false
  if git_regular_file_at_head stores/_test-utils/src/factory.ts &&
    storage_harness_factory_registers_suite; then
    storage_harness_factory_valid=true
  fi
  if git_regular_file_at_head stores/_test-utils/src/index.test.ts &&
    storage_harness_entrypoint_registers_suite; then
    storage_harness_entrypoint_valid=true
  fi

  if [[ "$storage_harness_factory_valid" == true &&
    "$storage_harness_entrypoint_valid" == true ]]; then
    storage_harness_factory_registered=true
    while IFS= read -r file; do
      # The package's in-memory suite invokes createTestSuite, whose exact
      # registration above installs the shared Harness conformance tests. This
      # validates both definitions and factory wiring without a networked
      # adapter.
      queue_owned_workspace_test "$file" stores/_test-utils/src/index.test.ts
    done < <(
      grep -E '^stores/_test-utils/src/(domains/harness/index\.ts|factory\.ts)$' "$changed_files"
    )
  else
    # Running src/index.test.ts is meaningful only when createTestSuite wires
    # the shared Harness suite into the in-memory entrypoint. Reject a detached
    # definition or entrypoint rather than accepting unrelated green tests.
    if [[ "$storage_harness_factory_valid" == false ]]; then
      printf '%s\n' stores/_test-utils/src/factory.ts \
        >> "$unsupported_owned_workspace_sources"
    fi
    if [[ "$storage_harness_entrypoint_valid" == false ]]; then
      printf '%s\n' stores/_test-utils/src/index.test.ts \
        >> "$unsupported_owned_workspace_tests"
    fi
  fi
fi

storage_harness_conformance_owned=false
if [[ "$storage_harness_factory_registered" == true ]] &&
  ! grep -E '^stores/_test-utils/' "$changed_files" |
    grep -Ev '^stores/_test-utils/src/(domains/harness/index\.ts|factory\.ts|index\.test\.ts)$' |
    grep -q .; then
  storage_harness_conformance_owned=true
fi

# These are executable ownership maps, not passive workspace allowlists. A
# production-only change forces its native regression file to run; an unknown
# source or test in a newly admitted workspace fails closed until its runtime
# and service contract are reviewed explicitly.
while IFS= read -r file; do
  if [[ "$file" =~ ^(pubsub/(google-cloud-pubsub|redis-streams)|stores/(clickhouse|cloudflare|convex|dsql|dynamodb|elasticsearch|mssql|mysql|oracledb|spanner|valkey|libsql)|workflows/(inngest|temporal))/ ]] &&
    ! [[ "$file" =~ \.(cjs|cts|js|jsx|mjs|mts|ts|tsx)$ ]]; then
    if [[ "$file" == 'workflows/inngest/package.json' ]] &&
      { [[ "$inngest_pf2050_coordination" == true ]] ||
        [[ "$inngest_pf2057_dependency_cleanup" == true ]]; }; then
      continue
    fi
    if [[ "$file" == 'workflows/inngest/docker-compose.yaml' ]] &&
      (( inngest_pf2042_changed_count == 3 )); then
      # The Compose topology is allowed only when its live index suite and
      # adapter endpoint contract change with it. An exact trio enters the
      # immutable PF-2042 lane; the broader PF-2050 surface replaces duplicate
      # workflow/CLI ownership with the manager-owned pinned Docker lifecycle
      # and runs the native package gates.
      continue
    fi
    printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
    continue
  fi

  if ! [[ "$file" =~ ^(pubsub/(google-cloud-pubsub|redis-streams)|stores/(clickhouse|cloudflare|convex|dsql|dynamodb|elasticsearch|mssql|mysql|oracledb|spanner|valkey|libsql)|workflows/(inngest|temporal))/.*\.(cjs|cts|js|jsx|mjs|mts|ts|tsx)$ ]]; then
    continue
  fi

  if grep -Eq '\.(test|spec)\.(cjs|cts|js|jsx|mjs|mts|ts|tsx)$|\.test-d\.ts$' <<< "$file"; then
    case "$file" in
      stores/dsql/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/dynamodb/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/elasticsearch/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/mssql/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/mysql/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/oracledb/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/spanner/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts | \
        stores/convex/src/storage/domains/workflows/cancel-guard.test.ts)
        queue_owned_workspace_test "${file%/cancel-guard.test.ts}/index.ts" "$file"
        ;;
      pubsub/google-cloud-pubsub/src/group.test.ts | \
        pubsub/redis-streams/src/pubsub.test.ts | \
        stores/clickhouse/src/storage/db/index.test.ts | \
        stores/cloudflare/src/kv/storage/db/index.test.ts | \
        stores/convex/src/cache/index.test.ts | \
        stores/convex/src/server/cache.test.ts | \
        stores/convex/src/server/storage.test.ts | \
        stores/convex/src/schema.test.ts | \
        stores/convex/src/server/observational-memory.test.ts | \
        stores/libsql/src/storage/index.test.ts | \
        stores/libsql/src/storage/domains/harness/index.test.ts | \
        stores/libsql/src/storage/domains/thread-state/index.test.ts | \
        stores/libsql/src/storage/domains/workflows/atomic-resume.test.ts | \
        workflows/inngest/src/__tests__/create-inngest-agent.test.ts | \
        workflows/inngest/src/__tests__/durable-agent.test.utils.test.ts | \
        workflows/inngest/src/__tests__/inngest-test-runtime.test.ts | \
        workflows/inngest/src/actor-signal.test.ts | \
        workflows/inngest/src/create-run-contract.test.ts | \
        workflows/inngest/src/durable-agent/create-inngest-agent.test-d.ts | \
        workflows/inngest/src/durable-agent/create-inngest-agentic-workflow.test.ts | \
        workflows/inngest/src/index.test.ts | \
        workflows/inngest/src/lifecycle-execution.test.ts | \
        workflows/inngest/src/pubsub.test.ts | \
        workflows/inngest/src/resume-async.test.ts | \
        workflows/inngest/src/run-stream-terminal.test.ts | \
        workflows/inngest/src/serve.test.ts | \
        workflows/temporal/src/workflow.test.ts) ;;
      *) printf '%s\n' "$file" >> "$unsupported_owned_workspace_tests" ;;
    esac
    if ! git_regular_file_at_head "$file"; then
      printf '%s\n' "$file" >> "$unsupported_owned_workspace_tests"
    fi
    continue
  fi

  case "$file" in
    pubsub/google-cloud-pubsub/src/index.ts)
      queue_owned_workspace_test "$file" pubsub/google-cloud-pubsub/src/group.test.ts
      ;;
    pubsub/redis-streams/src/index.ts)
      queue_owned_workspace_test "$file" pubsub/redis-streams/src/pubsub.test.ts
      ;;
    stores/clickhouse/src/storage/db/utils.ts | \
      stores/clickhouse/src/storage/db/index.ts | \
      stores/clickhouse/src/storage/domains/workflows/index.ts)
      # TABLE_ENGINES, the DDL builder, and workflow init are one CREATE TABLE
      # path. The fully mocked client suite exercises that emission in-process
      # and needs no ClickHouse service.
      queue_owned_workspace_test "$file" stores/clickhouse/src/storage/db/index.test.ts
      ;;
    stores/cloudflare/src/kv/storage/types.ts)
      # RecordTypes is indexed by TABLE_NAMES inside CloudflareKVDB; the
      # Miniflare binding suite exercises the consuming db module in-process
      # and needs no Cloudflare account or container.
      queue_owned_workspace_test "$file" stores/cloudflare/src/kv/storage/db/index.test.ts
      ;;
    stores/dsql/src/storage/domains/workflows/index.ts | \
      stores/dynamodb/src/storage/domains/workflows/index.ts | \
      stores/elasticsearch/src/storage/domains/workflows/index.ts | \
      stores/mssql/src/storage/domains/workflows/index.ts | \
      stores/mysql/src/storage/domains/workflows/index.ts | \
      stores/oracledb/src/storage/domains/workflows/index.ts | \
      stores/spanner/src/storage/domains/workflows/index.ts | \
      stores/valkey/src/storage/domains/workflows/index.ts | \
      stores/convex/src/storage/domains/workflows/index.ts)
      queue_owned_workspace_test "$file" "${file%/index.ts}/cancel-guard.test.ts"
      ;;
    stores/convex/src/cache/index.ts | stores/convex/src/cache/types.ts)
      queue_owned_workspace_test "$file" stores/convex/src/cache/index.test.ts
      ;;
    stores/convex/src/schema.ts)
      queue_owned_workspace_test "$file" stores/convex/src/cache/index.test.ts
      queue_owned_workspace_test "$file" stores/convex/src/server/cache.test.ts
      ;;
    stores/convex/src/server/cache.ts)
      queue_owned_workspace_test "$file" stores/convex/src/server/cache.test.ts
      ;;
    stores/convex/src/server/storage.ts)
      queue_owned_workspace_test "$file" stores/convex/src/server/storage.test.ts
      ;;
    stores/libsql/src/storage/domains/thread-state/index.ts)
      queue_owned_workspace_test "$file" stores/libsql/src/storage/domains/thread-state/index.test.ts
      ;;
    stores/libsql/src/storage/domains/harness/index.ts)
      queue_owned_workspace_test "$file" stores/libsql/src/storage/domains/harness/index.test.ts
      ;;
    stores/libsql/src/storage/index.ts)
      queue_owned_workspace_test "$file" stores/libsql/src/storage/index.test.ts
      ;;
    stores/libsql/src/storage/domains/workflows/index.ts)
      queue_owned_workspace_test "$file" stores/libsql/src/storage/domains/workflows/atomic-resume.test.ts
      ;;
    stores/libsql/src/storage/domains/memory/index.ts)
      # PF-6182: the shared observational-memory contract runs from the store suite.
      queue_owned_workspace_test "$file" stores/libsql/src/storage/index.test.ts
      ;;
    stores/libsql/src/__tests__/cross-process/fixtures/t79-peer.ts)
      # PF-6182: the T79 peer fixture runs only in the cross-process abort
      # harness's xproc cells, which stay skipped until PF-6165 reworks them
      # for binding-scoped control. Until then this job's stores/libsql
      # typecheck is its real validation; the harness test covers its imports.
      queue_owned_workspace_test "$file" stores/libsql/src/__tests__/cross-process/xproc-abort.test.ts
      ;;
    workflows/inngest/src/__tests__/durable-agent.test.utils.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/__tests__/durable-agent.test.utils.test.ts
      ;;
    workflows/inngest/src/durable-agent/create-inngest-agent.ts | \
      workflows/inngest/src/durable-agent/index.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/__tests__/create-inngest-agent.test.ts
      ;;
    workflows/inngest/src/durable-agent/create-inngest-agentic-workflow.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/durable-agent/create-inngest-agentic-workflow.test.ts
      ;;
    workflows/inngest/src/pubsub.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/pubsub.test.ts
      ;;
    workflows/inngest/src/index.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/create-run-contract.test.ts
      ;;
    workflows/inngest/src/execution-engine.ts | workflows/inngest/src/types.ts | workflows/inngest/src/workflow.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/lifecycle-execution.test.ts
      ;;
    workflows/inngest/src/run.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/lifecycle-execution.test.ts
      queue_owned_workspace_test "$file" workflows/inngest/src/resume-async.test.ts
      ;;
    workflows/inngest/src/resume-operation.ts)
      queue_owned_workspace_test "$file" workflows/inngest/src/lifecycle-execution.test.ts
      queue_owned_workspace_test "$file" workflows/inngest/src/resume-async.test.ts
      ;;
    workflows/inngest/src/__tests__/inngest-test-runtime.ts)
      # The runtime manager owns one pinned Docker lifecycle and has a focused
      # unit suite for startup, registration, interruption, and cleanup. The
      # live index suite remains independently owned by its own changed path.
      queue_owned_workspace_test "$file" workflows/inngest/src/__tests__/inngest-test-runtime.test.ts
      ;;
    workflows/inngest/src/__tests__/adapters/_utils.ts)
      # PF-2042 owns this launcher helper only as part of the atomic
      # index.test/Compose/adapter topology trio. A broader Inngest change may
      # include the same atomic trio, but then the normal package gates and
      # live index suite provide coverage instead of the immutable exception.
      if (( inngest_pf2042_changed_count != 3 )); then
        printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources"
      fi
      ;;
    workflows/temporal/src/workflow.ts)
      queue_owned_workspace_test "$file" workflows/temporal/src/workflow.test.ts
      ;;
    *) printf '%s\n' "$file" >> "$unsupported_owned_workspace_sources" ;;
  esac
done < "$changed_files"

# Existing PostgreSQL, Redis, MongoDB, and Upstash validation already owns
# their service-backed workspaces broadly. These exact PF-2026/PF-2007/PF-4395
# production paths additionally force the regressions that prove the newly
# introduced behavior, so a later source-only conflict resolution cannot
# silently degrade to compile coverage.
while IFS= read -r file; do
  case "$file" in
    stores/pg/src/storage/domains/thread-state/index.ts | stores/pg/src/storage/index.ts)
      queue_owned_workspace_test "$file" stores/pg/src/storage/domains/thread-state/index.test.ts
      ;;
    stores/redis/src/cache.ts)
      queue_owned_workspace_test "$file" stores/redis/src/index.test.ts
      queue_owned_workspace_test "$file" stores/redis/src/integration.test.ts
      ;;
    stores/mongodb/src/storage/domains/workflows/index.ts)
      queue_owned_workspace_test "$file" stores/mongodb/src/storage/index.test.ts
      ;;
    stores/upstash/src/storage/domains/workflows/index.ts)
      queue_owned_workspace_test "$file" stores/upstash/src/storage/index.test.ts
      ;;
    packages/schema-compat/src/provider-compats/test-suite.ts | \
      packages/schema-compat/src/provider-compats/anthropic.ts | \
      packages/schema-compat/src/provider-compats/deepseek.ts | \
      packages/schema-compat/src/provider-compats/google.ts | \
      packages/schema-compat/src/provider-compats/meta.ts | \
      packages/schema-compat/src/provider-compats/openai.ts | \
      packages/schema-compat/src/provider-compats/openai-reasoning.ts)
      # PF-7547: the shared createSuite helper and the compat layers it drives
      # have no test of their own. Queue every non-e2e suite that calls
      # createSuite; the live-provider e2e suites stay outside this map.
      for schema_compat_suite in \
        anthropic.test.ts deepseek.test.ts google.test.ts groq.test.ts \
        meta.test.ts openai-reasoning.test.ts openai.test.ts; do
        queue_owned_workspace_test "$file" \
          "packages/schema-compat/src/provider-compats/$schema_compat_suite"
      done
      ;;
  esac
done < "$changed_files"

sort -u -o "$unsupported_inputs" "$unsupported_inputs"
sort -u -o "$missing_mastracode_tests" "$missing_mastracode_tests"
sort -u -o "$unsupported_mastracode_tests" "$unsupported_mastracode_tests"
sort -u -o "$unsupported_mastracode_sources" "$unsupported_mastracode_sources"
sort -u -o "$unsupported_owned_workspace_sources" "$unsupported_owned_workspace_sources"
sort -u -o "$unsupported_owned_workspace_tests" "$unsupported_owned_workspace_tests"
sort -u -o "$unsupported_owned_workspace_pairs" "$unsupported_owned_workspace_pairs"

if [[ -s "$unsupported_workspaces" || -s "$unsupported_inputs" || -s "$deleted_tests" || -s "$missing_mastracode_tests" || -s "$unsupported_mastracode_tests" || -s "$unsupported_mastracode_sources" || -s "$unsupported_owned_workspace_sources" || -s "$unsupported_owned_workspace_tests" || -s "$unsupported_owned_workspace_pairs" || -s "$unsupported_memory_integration_files" ]]; then
  if [[ -s "$unsupported_workspaces" ]]; then
    echo "These changed workspaces do not have an owned fork-safe validation target:" >&2
    cat "$unsupported_workspaces" >&2
  fi
  if [[ -s "$unsupported_inputs" ]]; then
    echo "These non-workspace or root dependency-graph changes require dedicated validation:" >&2
    cat "$unsupported_inputs" >&2
  fi
  if [[ -s "$deleted_tests" ]]; then
    echo "These Vitest files are deleted at the proposed head, so this validator cannot re-run their coverage:" >&2
    cat "$deleted_tests" >&2
  fi
  if [[ -s "$unsupported_mastracode_sources" ]]; then
    echo "These MastraCode production sources are outside the owned source-and-test pairs:" >&2
    cat "$unsupported_mastracode_sources" >&2
  fi
  if [[ -s "$missing_mastracode_tests" ]]; then
    echo "These changed MastraCode tests do not exist as regular files at the proposed head and cannot run:" >&2
    cat "$missing_mastracode_tests" >&2
  fi
  if [[ -s "$unsupported_mastracode_tests" ]]; then
    echo "These MastraCode tests are outside the owned regression files:" >&2
    cat "$unsupported_mastracode_tests" >&2
  fi
  if [[ -s "$unsupported_owned_workspace_sources" ]]; then
    echo "These files are outside the PF-2044 owned source-and-test maps:" >&2
    cat "$unsupported_owned_workspace_sources" >&2
  fi
  if [[ -s "$unsupported_owned_workspace_tests" ]]; then
    echo "These tests are outside the PF-2044 owned service and runtime contracts:" >&2
    cat "$unsupported_owned_workspace_tests" >&2
  fi
  if [[ -s "$unsupported_owned_workspace_pairs" ]]; then
    echo "The PF-2042 self-hosting Inngest test, Compose topology, and adapter launcher must change together as regular files:" >&2
    cat "$unsupported_owned_workspace_pairs" >&2
  fi
  if [[ -s "$unsupported_memory_integration_files" ]]; then
    echo "These memory integration-test files are outside the PF-4233 single-suite PostgreSQL target:" >&2
    cat "$unsupported_memory_integration_files" >&2
  fi
  echo "Failing closed instead of reporting Core-only validation as workspace coverage." >&2
  exit 1
fi

workspace_changed() {
  grep -Fxq "$1" "$changed_workspaces"
}

server_route_source_changed() {
  grep -Eq \
    '^(packages/server/scripts/generate-(route-types|api-cli-route-metadata)\.ts|packages/server/src/server/(handlers|schemas|server-adapter/routes)/|packages/server/src/server/server-adapter/(api-schema-manifest|openapi-utils)\.ts)' \
    "$changed_files"
}

server_route_contract_changed() {
  server_route_source_changed ||
    grep -Eq \
      '^(client-sdks/client-js/src/route-types\.generated\.ts|packages/cli/src/commands/api/route-metadata\.generated\.ts)$' \
      "$changed_files"
}

check_client_route_consumers() {
  local timeout_seconds
  if ! timeout_seconds="$(remaining_validation_seconds 600)"; then
    echo 'Validation budget exhausted before Client SDK route-consumer typecheck.' >&2
    return 124
  fi

  timeout --kill-after=30s "${timeout_seconds}s" node - "$TYPESCRIPT_MODULE_PATH" <<'NODE'
const fs = require('node:fs');
const path = require('node:path');

const ts = require(process.argv[2]);
const formatHost = {
  getCanonicalFileName: file => file,
  getCurrentDirectory: () => process.cwd(),
  getNewLine: () => '\n',
};
const configPath = 'client-sdks/client-js/tsconfig.json';
const config = ts.readConfigFile(configPath, ts.sys.readFile);
if (config.error) {
  console.error(ts.formatDiagnosticsWithColorAndContext([config.error], formatHost));
  process.exit(1);
}

const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, path.dirname(configPath));
if (parsed.errors.length > 0) {
  console.error(ts.formatDiagnosticsWithColorAndContext(parsed.errors, formatHost));
  process.exit(1);
}

const rootNames = [
  'client-sdks/client-js/src/route-types.generated.ts',
  'client-sdks/client-js/src/types.ts',
  'client-sdks/client-js/src/resources/harness.ts',
].map(file => path.resolve(file));
const program = ts.createProgram({
  rootNames,
  options: {
    ...parsed.options,
    incremental: false,
    noEmit: true,
    tsBuildInfoFile: undefined,
  },
});
const diagnostics = ts.getPreEmitDiagnostics(program);
if (diagnostics.length > 0) {
  console.error(ts.formatDiagnosticsWithColorAndContext(diagnostics, formatHost));
  process.exit(1);
}

const generatedSource = program.getSourceFile(rootNames[0]);
const generatedModule = generatedSource && program.getTypeChecker().getSymbolAtLocation(generatedSource);
if (!generatedSource || !generatedModule) {
  console.error('Could not resolve the generated Client SDK route-type module.');
  process.exit(1);
}
const generatedExports = new Set(
  program
    .getTypeChecker()
    .getExportsOfModule(generatedModule)
    .map(symbol => symbol.getName()),
);
const indexPath = 'client-sdks/client-js/src/index.ts';
const absoluteIndexPath = path.resolve(indexPath);
const generatedRoutePath = rootNames[0];
const resolvesToGeneratedRouteModule = specifier => {
  if (specifier === './route-types.generated.js') return true;
  const resolution = ts.resolveModuleName(specifier, absoluteIndexPath, parsed.options, ts.sys).resolvedModule;
  return Boolean(resolution && path.resolve(resolution.resolvedFileName) === generatedRoutePath);
};
const indexSource = ts.createSourceFile(
  indexPath,
  fs.readFileSync(indexPath, 'utf8'),
  ts.ScriptTarget.Latest,
  true,
  ts.ScriptKind.TS,
);
if (indexSource.parseDiagnostics.length > 0) {
  console.error(ts.formatDiagnosticsWithColorAndContext(indexSource.parseDiagnostics, formatHost));
  process.exit(1);
}
const publicRouteExports = [];
for (const statement of indexSource.statements) {
  if (
    !ts.isExportDeclaration(statement) ||
    !statement.moduleSpecifier ||
    !ts.isStringLiteralLike(statement.moduleSpecifier) ||
    !resolvesToGeneratedRouteModule(statement.moduleSpecifier.text)
  ) {
    continue;
  }
  if (!statement.exportClause || !ts.isNamedExports(statement.exportClause)) {
    console.error('Client SDK index must use explicit named generated route-type exports.');
    process.exit(1);
  }
  for (const element of statement.exportClause.elements) {
    publicRouteExports.push(element.propertyName?.text ?? element.name.text);
  }
}
if (publicRouteExports.length === 0) {
  console.error('Client SDK index has no explicit generated route-type re-export contract.');
  process.exit(1);
}
const missingPublicExports = publicRouteExports.filter(name => !generatedExports.has(name));
if (missingPublicExports.length > 0) {
  console.error(`Client SDK index references missing generated exports: ${missingPublicExports.join(', ')}`);
  process.exit(1);
}
console.log('Client SDK route consumers accept generated route types.');
NODE
}

check_cli_route_consumers() {
  local timeout_seconds
  if ! timeout_seconds="$(remaining_validation_seconds 600)"; then
    echo 'Validation budget exhausted before CLI route-consumer typecheck.' >&2
    return 124
  fi

  timeout --kill-after=30s "${timeout_seconds}s" node - "$TYPESCRIPT_MODULE_PATH" <<'NODE'
const path = require('node:path');

const ts = require(process.argv[2]);
const formatHost = {
  getCanonicalFileName: file => file,
  getCurrentDirectory: () => process.cwd(),
  getNewLine: () => '\n',
};
const configPath = 'packages/cli/tsconfig.json';
const config = ts.readConfigFile(configPath, ts.sys.readFile);
if (config.error) {
  console.error(ts.formatDiagnosticsWithColorAndContext([config.error], formatHost));
  process.exit(1);
}

const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, path.dirname(configPath));
if (parsed.errors.length > 0) {
  console.error(ts.formatDiagnosticsWithColorAndContext(parsed.errors, formatHost));
  process.exit(1);
}

const rootNames = [
  'packages/cli/src/commands/api/route-metadata.generated.ts',
  'packages/cli/src/commands/api/index.ts',
].map(file => path.resolve(file));
const program = ts.createProgram({
  rootNames,
  options: {
    ...parsed.options,
    incremental: false,
    noEmit: true,
    tsBuildInfoFile: undefined,
  },
});
for (const rootName of rootNames) {
  if (!program.getSourceFile(rootName)) {
    console.error(`Could not load CLI route-consumer source file: ${rootName}`);
    process.exit(1);
  }
}
const apiDir = path.resolve('packages/cli/src/commands/api') + path.sep;
const diagnostics = ts
  .getPreEmitDiagnostics(program)
  .filter(diagnostic => !diagnostic.file || path.resolve(diagnostic.file.fileName).startsWith(apiDir));
if (diagnostics.length > 0) {
  console.error(ts.formatDiagnosticsWithColorAndContext(diagnostics, formatHost));
  process.exit(1);
}
console.log('CLI route consumers accept generated route metadata.');
NODE
}

check_client_index_entrypoint_contract() {
  local timeout_seconds
  if ! timeout_seconds="$(remaining_validation_seconds 60)"; then
    echo 'Validation budget exhausted before Client SDK public entrypoint comparison.' >&2
    return 124
  fi

  timeout --kill-after=30s "${timeout_seconds}s" \
    node - "$TYPESCRIPT_MODULE_PATH" "$merge_base_sha" "$HEAD_SHA" <<'NODE'
const { execFileSync } = require('node:child_process');

const ts = require(process.argv[2]);
const [baseSha, headSha] = process.argv.slice(3);
const indexPath = 'client-sdks/client-js/src/index.ts';
const reviewedModule = './resources/harness';
const reviewedExport = 'InboxResponseGeneration';
const readAt = revision =>
  execFileSync('git', ['show', `${revision}:${indexPath}`], { encoding: 'utf8' });
const printer = ts.createPrinter({ newLine: ts.NewLineKind.LineFeed });

function moduleExportName(name) {
  return name && typeof name.text === 'string' ? name.text : undefined;
}

function entrypointContract(source, revision, removeReviewedExport) {
  const parsed = ts.createSourceFile(indexPath, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  if (parsed.parseDiagnostics.length > 0) {
    throw new Error(`Could not parse Client SDK index at ${revision}.`);
  }

  const contract = [];
  let reviewedExportCount = 0;
  for (const statement of parsed.statements) {
    if (!ts.isExportDeclaration(statement)) {
      contract.push({
        kind: 'statement',
        syntaxKind: ts.SyntaxKind[statement.kind],
        text: printer.printNode(ts.EmitHint.Unspecified, statement, parsed),
      });
      continue;
    }

    const moduleSpecifier =
      statement.moduleSpecifier && ts.isStringLiteralLike(statement.moduleSpecifier)
        ? statement.moduleSpecifier.text
        : statement.moduleSpecifier
          ? printer.printNode(ts.EmitHint.Unspecified, statement.moduleSpecifier, parsed)
          : null;
    const attributes = statement.attributes
      ? printer.printNode(ts.EmitHint.Unspecified, statement.attributes, parsed)
      : null;

    if (!statement.exportClause) {
      contract.push({
        kind: 'export-all',
        typeOnly: statement.isTypeOnly,
        moduleSpecifier,
        attributes,
      });
      continue;
    }

    if (ts.isNamespaceExport(statement.exportClause)) {
      contract.push({
        kind: 'export-namespace',
        typeOnly: statement.isTypeOnly,
        moduleSpecifier,
        attributes,
        name: moduleExportName(statement.exportClause.name),
      });
      continue;
    }

    const elements = [];
    for (const element of statement.exportClause.elements) {
      const sourceName = moduleExportName(element.propertyName) ?? moduleExportName(element.name);
      const exportedName = moduleExportName(element.name);
      const typeOnly = statement.isTypeOnly || element.isTypeOnly;
      const isReviewedExport =
        moduleSpecifier === reviewedModule &&
        typeOnly &&
        sourceName === reviewedExport &&
        exportedName === reviewedExport;
      if (removeReviewedExport && isReviewedExport) {
        reviewedExportCount += 1;
        continue;
      }
      elements.push({
        typeOnly,
        sourceName,
        exportedName,
      });
    }

    contract.push({
      kind: 'export-named',
      typeOnly: statement.isTypeOnly,
      moduleSpecifier,
      attributes,
      elements,
    });
  }
  return { contract, reviewedExportCount };
}

const baseResult = entrypointContract(readAt(baseSha), baseSha, false);
const headResult = entrypointContract(readAt(headSha), headSha, true);
if (
  headResult.reviewedExportCount !== 1 ||
  JSON.stringify(baseResult.contract) !== JSON.stringify(headResult.contract)
) {
  console.error(
    'Client SDK public entrypoint changed outside the reviewed InboxResponseGeneration type re-export.',
  );
  console.error(
    "This lane permits exactly one added type-only named export from './resources/harness'.",
  );
  console.error(`Reviewed export occurrences at head: ${headResult.reviewedExportCount}`);
  console.error(`Base contract: ${JSON.stringify(baseResult.contract)}`);
  console.error(`Head contract without the reviewed export: ${JSON.stringify(headResult.contract)}`);
  process.exit(1);
}
NODE
}

if grep -Fxq 'client-sdks/client-js/src/index.ts' "$changed_files"; then
  # This narrow lane exists only for the reviewed Harness response type needed
  # by PF-2246. Compare the complete semantic entrypoint shape with the PR merge
  # base before running package work, remove exactly one type-only named
  # InboxResponseGeneration re-export from the proposed head, and require every
  # remaining statement and export to be unchanged. This prevents unrelated
  # exports, aliases, route surfaces, side effects, or removals from hitching a
  # ride on the admitted index source-and-test pair.
  check_client_index_entrypoint_contract
fi


agent_builder_prerequisites_built=false
ensure_agent_builder_prerequisites() {
  if [[ "$agent_builder_prerequisites_built" == true ]]; then
    return
  fi
  # Build the native dependency graph, including MCP's fixture declarations.
  run_with_validation_budget 900 pnpm exec turbo run build --filter=@mastra/agent-builder... --concurrency=2
  agent_builder_prerequisites_built=true
}

server_prerequisites_built=false
ensure_server_prerequisites() {
  if [[ "$server_prerequisites_built" == true ]]; then
    return
  fi

  ensure_agent_builder_prerequisites
  run_with_validation_budget 900 pnpm --filter ./packages/server --fail-if-no-match build:lib
  server_prerequisites_built=true
}

observability_built=false
ensure_observability_built() {
  if [[ "$observability_built" == true ]]; then
    return
  fi
  run_with_validation_budget 900 pnpm --filter ./observability/mastra --fail-if-no-match build
  observability_built=true
}

fastify_prerequisites_built=false
ensure_fastify_prerequisites() {
  if [[ "$fastify_prerequisites_built" == true ]]; then
    return
  fi

  # Fastify's TypeScript project includes examples that resolve LibSQL and
  # observability through their dist exports. Its complete Vitest suite loads
  # @mastra/mcp through the shared adapter test utilities. A clean install has
  # none of those generated trees, so build the exact runtime prerequisites.
  ensure_server_prerequisites
  run_with_validation_budget 900 pnpm --filter ./stores/libsql --fail-if-no-match build:lib
  ensure_observability_built
  run_with_validation_budget 900 pnpm --filter ./packages/mcp --fail-if-no-match build:lib
  fastify_prerequisites_built=true
}

deployer_prerequisites_built=false
ensure_deployer_prerequisites() {
  if [[ "$deployer_prerequisites_built" == true ]]; then
    return
  fi

  ensure_server_prerequisites
  run_with_validation_budget 900 pnpm --filter ./server-adapters/hono --fail-if-no-match build
  run_with_validation_budget 900 pnpm --filter ./packages/deployer --fail-if-no-match build:lib
  deployer_prerequisites_built=true
}

inngest_prerequisites_built=false
ensure_inngest_prerequisites() {
  if [[ "$inngest_prerequisites_built" == true ]]; then
    return
  fi

  # The Inngest suites runtime-import these workspace packages through their
  # published dist exports. A clean install has no generated dist tree, so
  # build the exact runtime prerequisites before typechecking or invoking any
  # admitted Inngest test file.
  ensure_deployer_prerequisites
  run_with_validation_budget 900 pnpm --filter ./stores/libsql --fail-if-no-match build:lib
  ensure_observability_built
  inngest_prerequisites_built=true
}

if [[ "$inngest_index_test_changed" == true ]]; then
  # PF-2042 owns one exact live-dev-server topology; PF-2050 moves that topology
  # under the package runtime manager. Validate Compose structure here without
  # creating a second lifecycle owner.
  run_with_validation_budget 120 docker compose -f workflows/inngest/docker-compose.yaml config --quiet
fi

# Formatter ownership. `oxfmt` is this repository's formatter for root-owned source: `pnpm run
# format` is `format:eslint && format:oxfmt`, there is no prettier format script, and
# `lint:format` runs `oxfmt --check .` over everything except docs/, examples/, explorations/ and
# observability/_examples/. Checking a root-owned file with BOTH tools is not redundancy but
# contradiction - they disagree on a union type whose declaration does not fit on one line while
# its members fit on a continuation line, so each rewrites what the other just wrote and a PR
# touching such a file cannot satisfy both gates. Nine files on `main` are in exactly that state.
# So: oxfmt checks what it owns, prettier keeps only the trees oxfmt excludes, and docs are left
# to their own package-owned oxfmt-mdx check in .github/workflows/lint-docs.yml.
mapfile -t oxfmt_files < <(
  while IFS= read -r file; do
    if [[ ! -f "$file" || -L "$file" ]]; then
      continue
    fi
    case "$file" in
      docs/* | examples/* | explorations/* | observability/_examples/*)
        continue
        ;;
    esac
    if [[ "$file" =~ \.(cjs|css|gql|graphql|js|json|json5|jsonc|jsx|less|md|mdx|mjs|scss|toml|ts|tsx|ya?ml)$ ]]; then
      printf '%s\n' "$file"
    fi
  done < "$changed_files"
)

if (( ${#oxfmt_files[@]} > 0 )); then
  run_with_validation_budget 300 pnpm exec oxfmt --check --no-error-on-unmatched-pattern "${oxfmt_files[@]}"
fi

mapfile -t prettier_files < <(
  while IFS= read -r file; do
    if [[ ! -f "$file" || -L "$file" ]]; then
      continue
    fi
    case "$file" in
      examples/* | explorations/* | observability/_examples/*) ;;
      *)
        continue
        ;;
    esac
    if [[ "$file" =~ \.(cjs|css|js|json|jsx|md|mdx|mjs|ts|tsx|ya?ml)$ ]]; then
      printf '%s\n' "$file"
    fi
  done < "$changed_files"
)

if (( ${#prettier_files[@]} > 0 )); then
  run_with_validation_budget 300 pnpm exec prettier --check "${prettier_files[@]}"
fi

run_with_validation_budget 900 pnpm build:core
if grep -Fxq 'client-sdks/client-js/src/index.ts' "$changed_files"; then
  # The consumer compiler resolves @mastra/core through its built package
  # exports. Run only after build:core so this guard also works in clean CI.
  check_client_route_consumers
fi
run_with_validation_budget 600 pnpm --filter ./packages/core --fail-if-no-match check
if workspace_changed packages/core; then
  run_with_validation_budget 600 pnpm --filter ./packages/core --fail-if-no-match lint
fi
if [[ -z "${MOCK_PNPM_LOG:-}" ]]; then
  # The Vitest selection self-check drives real pnpm/vitest processes. Inside
  # the validator's own fixture harness pnpm is a command-logging mock, so the
  # self-check cannot run there; production runs never set MOCK_PNPM_LOG.
  run_vitest_selection_regressions
fi

# Agent SDK packages resolve @mastra/core and @mastra/schema-compat through the
# dist outputs build:core produced above. Their Vitest suites are in-process
# with mocked provider SDKs; provider credentials are cleared regardless.
# Their Vitest configs collect every src/**/*.test.ts, so a test file the test
# classification refuses (end-to-end, integration or Playwright) would run in
# the whole-suite command. Refuse such a file, or one that cannot be read, and
# any tracked entry that is not a regular Git blob whatever its name (Vitest
# follows a directory symlink to tests Git does not list), before anything
# runs. A failed inventory returns non-zero.
agent_sdk_unsupported_tests() {
  local file playwright_status inventory expected_count read_count=0
  inventory="$(mktemp)" || return 1
  # Every entry must be read back: a failed reopen or a short read returns
  # non-zero rather than an empty refusal list.
  if ! git ls-files -z -- "$1" > "$inventory" ||
    ! expected_count="$(LC_ALL=C tr -cd '\0' < "$inventory" | wc -c)"; then
    rm -f "$inventory"
    return 1
  fi
  while IFS= read -r -d '' file; do
    read_count=$((read_count + 1))
    if ! git_regular_file_at_head "$file"; then
      printf '%s\n' "$file" || { rm -f "$inventory"; return 1; }
      continue
    fi
    [[ "$file" =~ \.(test|spec)\.(ts|tsx|js|jsx|mjs|cjs|mts|cts)$ ]] || continue
    if [[ "$file" == */integration-tests/* || "$file" == *$'\n'* || \
      "$file" =~ \.e2e\.(test|spec)\. || "$file" =~ integration\.(test|spec)\. ]]; then
      printf '%s\n' "$file" || { rm -f "$inventory"; return 1; }
      continue
    fi
    playwright_status=0
    grep -Eq "['\"]@playwright/test['\"]" "$file" || playwright_status=$?
    if (( playwright_status != 1 )); then
      printf '%s\n' "$file" || { rm -f "$inventory"; return 1; }
    fi
  done < "$inventory" || {
    rm -f "$inventory"
    return 1
  }
  rm -f "$inventory"
  (( read_count == expected_count ))
}

# Vitest collects src/**/*.test.ts from the working tree. Refuse any entry under
# src that Git does not track (ignored ones included), say one the build wrote,
# right before the suite runs. A failed listing returns non-zero.
agent_sdk_untracked_sources() {
  local listing
  listing="$(mktemp)" || return 1
  if ! git ls-files --others -z -- "$1/src" > "$listing" ||
    ! tr '\0' '\n' < "$listing"; then
    rm -f "$listing"
    return 1
  fi
  rm -f "$listing"
}
for agent_sdk in agent-sdks/claude agent-sdks/openai; do
  if workspace_changed "$agent_sdk"; then
    # Only sources and the pinned manifest may change: a changed Vitest or
    # TypeScript configuration could collect tests the inventory never saw.
    # Each scan's status is checked on its own: a pipeline reports only one.
    sdk_scan_status=0
    agent_sdk_changed="$(LC_ALL=C grep -E "^$agent_sdk/" "$changed_files")" || sdk_scan_status=$?
    agent_sdk_config_changes=""
    if (( sdk_scan_status <= 1 )) && [[ -n "$agent_sdk_changed" ]]; then
      agent_sdk_config_changes="$(printf '%s\n' "$agent_sdk_changed" |
        LC_ALL=C grep -Ev "^$agent_sdk/(src/|package\\.json\$)")" || sdk_scan_status=$?
    fi
    if (( sdk_scan_status > 1 )); then
      echo "The $agent_sdk changed-file scan failed, so fork PR validation stops." >&2
      exit 1
    fi
    if [[ -n "$agent_sdk_config_changes" ]]; then
      echo "These $agent_sdk files outside src are not supported by fork PR validation:" >&2
      printf '%s\n' "$agent_sdk_config_changes" >&2
      exit 1
    fi
    if ! agent_sdk_refused_tests="$(agent_sdk_unsupported_tests "$agent_sdk")"; then
      echo "The $agent_sdk file inventory could not be read, so fork PR validation stops." >&2
      exit 1
    fi
    if [[ -n "$agent_sdk_refused_tests" ]]; then
      echo "These $agent_sdk test files are not supported by fork PR validation:" >&2
      printf '%s\n' "$agent_sdk_refused_tests" >&2
      exit 1
    fi
    run_with_validation_budget 900 pnpm --filter "./$agent_sdk" --fail-if-no-match build
    run_with_validation_budget 600 pnpm --filter "./$agent_sdk" --fail-if-no-match exec tsc --noEmit
    run_with_validation_budget 600 pnpm --filter "./$agent_sdk" --fail-if-no-match lint
    if ! agent_sdk_untracked="$(agent_sdk_untracked_sources "$agent_sdk")"; then
      echo "The $agent_sdk untracked-file listing could not be read, so fork PR validation stops." >&2
      exit 1
    fi
    if [[ -n "$agent_sdk_untracked" ]]; then
      echo "These $agent_sdk source entries are not tracked by Git, so its suite does not run:" >&2
      printf '%s\n' "$agent_sdk_untracked" >&2
      exit 1
    fi
    # Tracked sources must still be the inspected HEAD_SHA content and types.
    if ! git diff --quiet "$HEAD_SHA" -- "$agent_sdk/src"; then
      echo "The $agent_sdk sources differ from HEAD_SHA after the build, so its suite does not run." >&2
      exit 1
    fi
    run_with_validation_budget 900 \
      env OPENAI_API_KEY= ANTHROPIC_API_KEY= GOOGLE_GENERATIVE_AI_API_KEY= \
      pnpm --dir "$agent_sdk" exec vitest run --reporter=dot
  fi
done

if workspace_changed auth/okta; then
  run_with_validation_budget 900 pnpm --filter ./auth/okta --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./auth/okta --fail-if-no-match lint
fi

if workspace_changed browser/stagehand; then
  run_with_validation_budget 900 pnpm --filter ./browser/stagehand --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./browser/stagehand --fail-if-no-match lint
  run_with_validation_budget 900 pnpm --dir browser/stagehand exec vitest run \
    --reporter=dot --exclude src/__tests__/profile-lifecycle.test.ts
fi

if workspace_changed packages/_internal-core; then
  run_with_validation_budget 600 pnpm --dir packages/_internal-core typecheck
fi

if [[ "$types_builder_changed" == true ]]; then
  # This private build tool has no package scripts. Check its two owned JS
  # sources with native tools; build:core above consumes the real declarations
  # and the queued generator regression exercises both source boundaries.
  run_with_validation_budget 120 node --check packages/_types-builder/src/index.js
  run_with_validation_budget 120 node --check packages/_types-builder/src/replace-types.js
  run_with_validation_budget 300 pnpm exec oxlint packages/_types-builder/src/index.js packages/_types-builder/src/replace-types.js
fi

if workspace_changed packages/agent-builder; then
  ensure_agent_builder_prerequisites
  # The workflow extracts this helper beside the validator from the same
  # trusted revision, so a source PR cannot replace its own archive checker.
  run_with_validation_budget 300 pnpm exec node "$PACKED_DECLARATION_CHECK" --package packages/agent-builder
  run_with_validation_budget 600 pnpm --filter ./packages/agent-builder --fail-if-no-match check
  run_with_validation_budget 600 pnpm --filter ./packages/agent-builder --fail-if-no-match check:fixtures
  run_with_validation_budget 600 pnpm --filter ./packages/agent-builder --fail-if-no-match lint
fi

if workspace_changed packages/server; then
  ensure_server_prerequisites
  run_with_validation_budget 600 pnpm --filter ./packages/server --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --filter ./packages/server --fail-if-no-match lint
  run_standard_server_core_imports_check 300 --filter ./packages/server --fail-if-no-match
fi

if workspace_changed packages/deployer; then
  ensure_deployer_prerequisites
  run_with_validation_budget 600 pnpm --filter ./packages/deployer --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --filter ./packages/deployer --fail-if-no-match lint
fi

if workspace_changed packages/cli; then
  ensure_deployer_prerequisites
  run_with_validation_budget 900 pnpm --filter ./packages/loggers --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./packages/cli --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --filter ./packages/cli --fail-if-no-match lint
fi

if workspace_changed packages/codemod; then
  run_with_validation_budget 600 pnpm --filter ./packages/codemod --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./packages/codemod --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./packages/codemod --fail-if-no-match lint
fi

if [[ "$types_builder_changed" == true ]] ||
  grep -Eq '^(scripts/(commonjs-tsc-fixer\.(js|test\.ts)|tsconfig\.json|vitest\.config\.ts)|vitest\.config\.ts)$' "$changed_files"; then
  # scripts/tsconfig.json includes the root vitest.config.ts, so this also
  # type-checks root Vitest config changes.
  run_with_validation_budget 600 pnpm exec tsc --project scripts/tsconfig.json --noEmit
fi

if grep -Fxq 'scripts/commonjs-tsc-fixer.js' "$changed_files"; then
  # The scripts tsconfig only type-checks the fixer's test and config, so a
  # changed JS fixer must run its Vitest regressions to be validated.
  echo "Running the CommonJS fixer Vitest regressions for the changed scripts/commonjs-tsc-fixer.js"
  run_with_validation_budget 600 pnpm exec vitest run \
    --config scripts/vitest.config.ts \
    --reporter=dot --reporter=json --outputFile.json="$fixer_test_result" \
    commonjs-tsc-fixer.test.ts
  node - "$fixer_test_result" <<'NODE'
const fs = require('node:fs');
const result = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
if (result.numPassedTests < 1 || result.numFailedTests !== 0) {
  console.error('The CommonJS fixer Vitest regressions did not record a passing run.');
  process.exit(1);
}
NODE
fi

if grep -Fxq 'vitest.config.ts' "$changed_files"; then
  # Type-checking alone does not execute the root config's project discovery.
  # Prove the changed root Vitest config still loads and resolves its
  # discovered projects by collecting the fixer suite through it.
  echo "Collecting the scripts project through the changed root vitest.config.ts"
  run_with_validation_budget 600 pnpm exec vitest list \
    --config vitest.config.ts --project scripts \
    --json="$root_vitest_config_list" commonjs-tsc-fixer.test.ts
  node - "$root_vitest_config_list" <<'NODE'
const fs = require('node:fs');
const listed = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
if (!Array.isArray(listed) || listed.length < 1) {
  console.error('The root Vitest config smoke did not collect any scripts-project tests.');
  process.exit(1);
}
NODE
fi

if workspace_changed packages/memory; then
  run_with_validation_budget 600 pnpm --filter ./packages/memory --fail-if-no-match check
  run_with_validation_budget 900 pnpm --filter ./packages/memory --fail-if-no-match build:lib
fi

if workspace_changed packages/mcp; then
  run_with_validation_budget 600 pnpm --filter ./packages/mcp --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./packages/mcp --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./packages/mcp --fail-if-no-match lint
fi

if workspace_changed packages/schema-compat; then
  # build:core above already builds this package as a Core dependency; the
  # explicit gates keep its own build, typecheck, and lint owned when Core's
  # turbo graph or cache would otherwise hide them. The package declares no
  # `typecheck` script, so typechecking goes through `exec tsc` like MCP's.
  run_with_validation_budget 900 pnpm --filter ./packages/schema-compat --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./packages/schema-compat --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --filter ./packages/schema-compat --fail-if-no-match lint
fi

if workspace_changed packages/editor; then
  # PF-7885: Editor's tsdown build, its typecheck, and its tests resolve Core,
  # Memory, Schema Compat, LibSQL, MCP, and Hono through their dist exports.
  # Build the package together with its complete workspace dependency graph
  # (turbo build depends on ^build) before compiling or testing it.
  run_with_validation_budget 900 pnpm turbo build --filter ./packages/editor
  # The package `typecheck` script (tsc --noEmit over src/**) fails on the
  # pinned base with TS2590 in src/ee/agent-builder-agent.ts, unrelated to any
  # PR that has reached this gate. Compile each changed Editor TypeScript file,
  # production and test alike, with its import closure through tsc-files under
  # the package compiler options instead. A changed file that reaches the
  # broken module still fails here; the error is never filtered or ignored.
  mapfile -t editor_typecheck_files < <(
    while IFS= read -r file; do
      if [[ "$file" =~ ^packages/editor/src/.*\.ts$ ]] && git_regular_file_at_head "$file"; then
        printf '%s\n' "${file#packages/editor/}"
      fi
    done < "$changed_files"
  )
  if (( ${#editor_typecheck_files[@]} > 0 )); then
    run_with_validation_budget 600 \
      pnpm --dir packages/editor exec tsc-files --noEmit "${editor_typecheck_files[@]}"
  fi
  # The package declares no `lint` script and is not lint-clean on the base
  # (mostly mastra(import-order)). Lint only the changed Editor sources with the
  # root oxlint configuration, as MastraCode's changed-file gate does: a touched
  # file must be clean, like the changed-file oxfmt check above, while untouched
  # files keep their existing findings.
  mapfile -t editor_lint_files < <(
    while IFS= read -r file; do
      if [[ "$file" =~ ^packages/editor/.*\.(ts|tsx|js|jsx|mjs|cjs)$ ]] && git_regular_file_at_head "$file"; then
        printf '%s\n' "$file"
      fi
    done < "$changed_files"
  )
  if (( ${#editor_lint_files[@]} > 0 )); then
    run_with_validation_budget 600 pnpm exec oxlint --no-error-on-unmatched-pattern "${editor_lint_files[@]}"
  fi
fi

if workspace_changed code-mode/quickjs; then
  # PF-8105: the QuickJS Code Mode transport builds, typechecks and lints as a
  # package against the Core build above; changed test files run below.
  run_with_validation_budget 900 pnpm --filter ./code-mode/quickjs --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./code-mode/quickjs --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --filter ./code-mode/quickjs --fail-if-no-match lint
fi

if workspace_changed packages/server; then
  run_with_validation_budget 900 pnpm build:server
  run_with_validation_budget 600 pnpm --filter @mastra/server lint
  run_standard_server_core_imports_check 600 --filter @mastra/server
  run_with_validation_budget 300 pnpm --filter @mastra/server check:permissions
  if grep -Fxq 'packages/server/src/server/server-adapter/routes/permissions.ts' "$changed_files" || \
    grep -Fxq 'packages/core/src/auth/ee/interfaces/permissions.generated.ts' "$changed_files"; then
    # check:permissions only proves the generated RBAC table is self-consistent
    # with getEffectivePermission. Permission-source changes must also pass the
    # semantics suite that encodes what callers rely on.
    run_with_validation_budget 600 \
      pnpm --dir packages/server exec vitest run src/server/server-adapter/routes/permissions.test.ts --reporter=dot
  fi
  # Anchor artifact freshness to the commit the workflow checked out. In CI
  # that is the pull_request merge commit, whose second parent must be the PR
  # head; local and fixture runs check out the head directly. Capturing the
  # anchor before the generators run means a PR-controlled generator that
  # stages or commits its own output still diffs against reviewed content.
  server_artifact_anchor="$(git rev-parse HEAD)"
  if [[ "$server_artifact_anchor" != "$HEAD_SHA" && \
    "$(git rev-parse --quiet --verify 'HEAD^2' 2>/dev/null || true)" != "$HEAD_SHA" ]]; then
    echo "Validation checkout matches neither the pull request head ${HEAD_SHA} nor a merge of it." >&2
    echo "Failing closed instead of validating unreviewed content." >&2
    exit 1
  fi
  run_with_validation_budget 300 pnpm --filter @mastra/server generate:route-types
  run_with_validation_budget 300 pnpm --filter @mastra/server generate:api-cli-route-metadata
  if [[ "$(git rev-parse HEAD)" != "$server_artifact_anchor" ]]; then
    echo "A generator or package script moved HEAD during Server validation; failing closed." >&2
    exit 1
  fi
  if ! git cat-file -e "${server_artifact_anchor}:client-sdks/client-js/src/route-types.generated.ts" 2>/dev/null || \
    ! git cat-file -e "${server_artifact_anchor}:packages/cli/src/commands/api/route-metadata.generated.ts" 2>/dev/null || \
    ! git diff --exit-code "$server_artifact_anchor" -- \
      client-sdks/client-js/src/route-types.generated.ts \
      packages/cli/src/commands/api/route-metadata.generated.ts; then
    echo "Generated Server route artifacts are stale or missing from the pull request." >&2
    echo "Run both @mastra/server route generators and commit their output." >&2
    exit 1
  fi
  if server_route_contract_changed; then
    # Byte-clean generated output is not sufficient if either native consumer
    # rejects it. Keep this scoped to the direct Client SDK and CLI type/test
    # consumers so unrelated package baselines cannot mask route compatibility.
    check_client_route_consumers
    check_cli_route_consumers
    run_with_validation_budget 600 \
      pnpm --dir client-sdks/client-js exec vitest run src/resources/harness.test.ts --reporter=dot
    run_with_validation_budget 600 \
      pnpm --dir packages/cli exec vitest run src/commands/api/descriptors.test.ts --reporter=dot
  fi
fi

if workspace_changed server-adapters/fastify; then
  # Fastify is admitted only for the exact PF-3553 reviewed file identities.
  # The pinned base's package tsconfig includes an unrelated example that does
  # not typecheck, so compile the complete reviewed production/test source set
  # directly. The package declaration build below independently compiles every
  # production source under tsconfig.build.json. The package suite runs later,
  # after changed-test admission.
  ensure_fastify_prerequisites
  run_with_validation_budget 600 \
    pnpm --dir server-adapters/fastify exec tsc-files --noEmit \
      src/index.ts \
      src/selected.ts \
      src/__tests__/selected-import-closure.test.ts \
      src/__tests__/selected-package-exports.test.ts \
      src/__tests__/selected-routes.test.ts
  run_with_validation_budget 900 \
    pnpm --filter ./server-adapters/fastify --fail-if-no-match build
  run_with_validation_budget 600 \
    pnpm --filter ./server-adapters/fastify --fail-if-no-match lint
  node <<'NODE'
const fs = require('node:fs');

const expectedOutputs = [
  'packages/server/dist/server/server-adapter/selected.d.ts',
  'packages/server/dist/server/server-adapter/selected.js',
  'packages/server/dist/server/server-adapter/selected.cjs',
  'packages/server/dist/server/server-adapter/routes/harness.d.ts',
  'packages/server/dist/server/server-adapter/routes/harness.js',
  'packages/server/dist/server/server-adapter/routes/harness.cjs',
  'server-adapters/fastify/dist/selected.d.ts',
  'server-adapters/fastify/dist/selected.js',
  'server-adapters/fastify/dist/selected.cjs',
];

for (const path of expectedOutputs) {
  let stat;
  try {
    stat = fs.lstatSync(path);
  } catch {
    console.error(`PF-3553 build did not emit reviewed export target: ${path}`);
    process.exit(1);
  }
  if (!stat.isFile() || stat.isSymbolicLink()) {
    console.error(`PF-3553 export target is not a regular build output: ${path}`);
    process.exit(1);
  }
}
NODE
fi

if workspace_changed client-sdks/ai-sdk; then
  run_with_validation_budget 600 pnpm --filter ./client-sdks/ai-sdk --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./client-sdks/ai-sdk --fail-if-no-match build:lib
fi

if workspace_changed client-sdks/client-js; then
  run_with_validation_budget 600 pnpm --filter ./client-sdks/client-js --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./client-sdks/client-js --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./client-sdks/client-js --fail-if-no-match lint
fi

if [[ "$storage_harness_factory_registered" == true ]]; then
  # Storage Test Utils has no package-wide TypeScript command. Compile the
  # shared Harness definition, factory, and in-memory entrypoint together so
  # the AST-proven wiring is also checked against the real types.
  run_with_validation_budget 600 pnpm exec tsc-files --noEmit \
    stores/_test-utils/src/domains/harness/index.ts \
    stores/_test-utils/src/factory.ts \
    stores/_test-utils/src/index.test.ts
fi

if workspace_changed stores/pg; then
  run_with_validation_budget 600 pnpm --filter ./stores/pg --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/pg --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/pg --fail-if-no-match lint
elif workspace_changed stores/libsql; then
  # The libSQL dead-claim fixture imports PostgresStore even on libSQL-only changes.
  run_with_validation_budget 900 pnpm --filter ./stores/pg --fail-if-no-match build:lib
fi

if workspace_changed stores/redis; then
  run_with_validation_budget 600 pnpm --filter ./stores/redis --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/redis --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/redis --fail-if-no-match lint
fi

# PF-5144 admits only the reviewed workflow source/refusal-test pair in these
# adapters. Compile the production package and run its native lint/type gates;
# the mandatory no-network public refusal test is executed below in full.
for guard_adapter in dsql dynamodb elasticsearch mssql mysql oracledb spanner valkey; do
  if workspace_changed "stores/$guard_adapter"; then
    run_with_validation_budget 600 pnpm --filter "./stores/$guard_adapter" --fail-if-no-match exec tsc --noEmit
    guard_build=build:lib
    [[ "$guard_adapter" != dsql ]] || guard_build=build
    run_with_validation_budget 900 pnpm --filter "./stores/$guard_adapter" --fail-if-no-match "$guard_build"
    run_with_validation_budget 600 pnpm --filter "./stores/$guard_adapter" --fail-if-no-match lint
  fi
done

if workspace_changed stores/clickhouse; then
  run_with_validation_budget 600 pnpm --filter ./stores/clickhouse --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/clickhouse --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/clickhouse --fail-if-no-match lint
fi

if workspace_changed stores/cloudflare; then
  run_with_validation_budget 600 pnpm --filter ./stores/cloudflare --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/cloudflare --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/cloudflare --fail-if-no-match lint
fi

if workspace_changed stores/convex; then
  run_with_validation_budget 600 pnpm --filter ./stores/convex --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/convex --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/convex --fail-if-no-match lint
fi

if workspace_changed stores/libsql; then
  # The cross-process fixtures import @mastra/observability through its dist
  # declarations, which a clean runner doesn't have until the package builds.
  ensure_observability_built
  run_with_validation_budget 600 pnpm --filter ./stores/libsql --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/libsql --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/libsql --fail-if-no-match lint
fi

if workspace_changed stores/mongodb; then
  run_with_validation_budget 600 pnpm --filter ./stores/mongodb --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/mongodb --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/mongodb --fail-if-no-match lint
fi

if workspace_changed stores/upstash; then
  run_with_validation_budget 600 pnpm --filter ./stores/upstash --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./stores/upstash --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./stores/upstash --fail-if-no-match lint
fi

if workspace_changed pubsub/google-cloud-pubsub; then
  run_with_validation_budget 600 pnpm --filter ./pubsub/google-cloud-pubsub --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./pubsub/google-cloud-pubsub --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./pubsub/google-cloud-pubsub --fail-if-no-match lint
fi

if workspace_changed pubsub/redis-streams; then
  run_with_validation_budget 600 pnpm --filter ./pubsub/redis-streams --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./pubsub/redis-streams --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./pubsub/redis-streams --fail-if-no-match lint
fi

if workspace_changed workflows/inngest; then
  ensure_inngest_prerequisites
fi

if workspace_changed workflows/inngest && [[ "$inngest_pf2042_trio_only" == false ]]; then
  run_with_validation_budget 600 pnpm --filter ./workflows/inngest --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 900 pnpm --filter ./workflows/inngest --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./workflows/inngest --fail-if-no-match lint
elif [[ "$inngest_pf2042_trio_only" == true ]]; then
  # PF-2051 owns the pre-existing createRun/RunWithRawInput type mismatch in
  # workflow.ts. Do not misreport the PF-2042 three-file infrastructure fix as
  # package-wide type coverage while that clean-base failure remains. The
  # reviewed test file is still formatted, linted directly, and run in full;
  # every other Inngest source/test continues through the normal owned map and
  # package gates above.
  echo 'PF-2042 exact Inngest test/Compose/adapter trio: deferring the package-wide typecheck and build baseline to PF-2051.'
  run_with_validation_budget 600 pnpm exec oxlint \
    workflows/inngest/src/index.test.ts \
    workflows/inngest/src/__tests__/adapters/_utils.ts
fi

if workspace_changed workflows/temporal; then
  # Temporal integration fixtures import @mastra/temporal through its dist
  # export. A clean runner therefore needs this package build before tsc.
  run_with_validation_budget 900 pnpm --filter ./workflows/temporal --fail-if-no-match build
  run_with_validation_budget 600 pnpm --filter ./workflows/temporal --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --filter ./workflows/temporal --fail-if-no-match lint
fi

if workspace_changed observability/mastra; then
  # @mastra/observability is consumed through its dist export - that is already why
  # ensure_inngest_prerequisites builds it before touching an Inngest suite - so a clean
  # runner needs the build before tsc can resolve the package's own emitted types.
  # The package declares no `typecheck` script, so typechecking goes through `exec tsc`
  # exactly as Temporal's does.
  ensure_observability_built
  run_with_validation_budget 600 pnpm --filter ./observability/mastra --fail-if-no-match exec tsc --noEmit
  run_with_validation_budget 600 pnpm --filter ./observability/mastra --fail-if-no-match lint
fi

mastracode_prerequisites_built=false
ensure_mastracode_prerequisites() {
  if [[ "$mastracode_prerequisites_built" == true ]]; then
    return
  fi

  # MastraCode resolves workspace packages through their published dist
  # exports during typechecking and before Vitest applies its mocks. Build the
  # complete Code SDK dependency graph so a clean runner has declarations for
  # storage, memory, MCP, embeddings, signals, and browser integrations.
  run_with_validation_budget 900 pnpm turbo build --filter ./mastracode/sdk
  mastracode_prerequisites_built=true
}

if workspace_changed mastracode || workspace_changed mastracode/sdk || workspace_changed mastracode/tui ||
  workspace_changed mastracode/factory; then
  ensure_mastracode_prerequisites
  mapfile -t mastracode_lint_files < <(
    while IFS= read -r file; do
      if [[ -f "$file" && "$file" =~ ^mastracode/.*\.(ts|tsx|js|jsx|mjs|cjs)$ ]]; then
        printf '%s\n' "$file"
      fi
    done < "$changed_files"
  )
  if (( ${#mastracode_lint_files[@]} > 0 )); then
    # Package configs ignore some admitted paths (for example the SDK's
    # scripts/**, which get their own typecheck below); a selection that is
    # entirely ignored is not a lint failure.
    run_with_validation_budget 600 pnpm exec oxlint --no-error-on-unmatched-pattern "${mastracode_lint_files[@]}"
  fi
fi

if workspace_changed mastracode/sdk; then
  run_with_validation_budget 600 pnpm --filter ./mastracode/sdk --fail-if-no-match check
  run_with_validation_budget 900 pnpm --filter ./mastracode/sdk --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./mastracode/sdk --fail-if-no-match lint
  if grep -Eq \
    '^(mastracode/sdk/scripts/index-messages\.ts|mastracode/sdk/src/utils/observation-index-input\.ts)$' \
    "$changed_files"; then
    # The SDK tsconfig and ESLint config intentionally exclude scripts/**.
    # Compile the executable migration entrypoint directly so its helper
    # import and indexObservation call cannot drift behind a green helper test.
    run_with_validation_budget 600 \
      pnpm --dir mastracode/sdk exec tsc-files --noEmit scripts/index-messages.ts
  fi
fi

if workspace_changed mastracode/tui; then
  # TUI imports the SDK package through its published entrypoints, so build the
  # exact direct workspace before compiling and testing the TUI.
  run_with_validation_budget 900 pnpm --filter ./mastracode/sdk --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./mastracode/tui --fail-if-no-match check
  run_with_validation_budget 900 pnpm --filter ./mastracode/tui --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./mastracode/tui --fail-if-no-match lint
fi

if workspace_changed mastracode/factory; then
  # Factory imports Code SDK, MCP, Slack, auth and storage packages through
  # their dist exports. The turbo build builds that workspace dependency graph
  # and, through factory's turbo.json, factory's own `build:lib`; the explicit
  # `build:lib` below runs it once more as its own step. Its owned suites run
  # through the MastraCode source-and-test pairs above. Its package.json is an
  # unsupported input like the SDK and TUI manifests, so a PR cannot redefine
  # the scripts this block runs.
  run_with_validation_budget 900 pnpm turbo build --filter ./mastracode/factory
  run_with_validation_budget 600 pnpm --filter ./mastracode/factory --fail-if-no-match check
  run_with_validation_budget 900 pnpm --filter ./mastracode/factory --fail-if-no-match build:lib
  run_with_validation_budget 600 pnpm --filter ./mastracode/factory --fail-if-no-match lint
fi

is_explicit_fork_safe_test() {
  case "$1" in
    stores/dsql/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/dynamodb/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/elasticsearch/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/mssql/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/mysql/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/oracledb/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/spanner/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/convex/src/storage/domains/workflows/cancel-guard.test.ts | \
    "$PG_PERFORMANCE_INDEX_UNIT_TEST" | \
    packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts | \
      packages/core/src/harness/v1/session.permission-gate.e2e.test.ts | \
      packages/core/src/harness/v1/session.plan-task.e2e.test.ts | \
    packages/core/src/harness/v1/session.real-agent.e2e.test.ts | \
      packages/server/src/server/handlers/favorites.integration.test.ts) return 0 ;;
    *) return 1 ;;
  esac
}

analyze_test_runtime_surface() {
  local mode="$1"
  local file="$2"

  node - \
    "$mode" \
    "$BASE_SHA" \
    "$file" \
    "$changed_files" \
    "$TYPESCRIPT_MODULE_PATH" <<'NODE'
const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const { builtinModules } = require('node:module');
const path = require('node:path');

const [mode, baseSha, entryFile, changedFilesPath, typescriptModulePath] = process.argv.slice(2);
const ts = require(typescriptModulePath);
const repositoryRoot = process.cwd();
const changedFiles = new Set(fs.readFileSync(changedFilesPath, 'utf8').split('\n').filter(Boolean));

function repositoryPath(file) {
  const relative = path.relative(repositoryRoot, file);
  if (relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
    throw new Error(`Resolved test dependency escapes the repository: ${file}`);
  }
  return relative.split(path.sep).join('/');
}

function scriptKind(file) {
  switch (path.extname(file)) {
    case '.js':
    case '.cjs':
    case '.mjs':
      return ts.ScriptKind.JS;
    case '.jsx':
      return ts.ScriptKind.JSX;
    case '.tsx':
      return ts.ScriptKind.TSX;
    case '.json':
      return ts.ScriptKind.JSON;
    default:
      return ts.ScriptKind.TS;
  }
}

function sourceFile(file, source) {
  return ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true, scriptKind(file));
}

function importDeclarationHasRuntimeValue(node) {
  const clause = node.importClause;
  if (!clause) return true;
  if (clause.isTypeOnly) return false;
  if (clause.name) return true;
  if (ts.isNamespaceImport(clause.namedBindings)) return true;
  return clause.namedBindings?.elements.some(element => !element.isTypeOnly) ?? false;
}

function exportDeclarationHasRuntimeValue(node) {
  if (node.isTypeOnly) return false;
  if (!node.exportClause || !ts.isNamedExports(node.exportClause)) return true;
  return node.exportClause.elements.some(element => !element.isTypeOnly);
}

function runtimeModuleSpecifiers(file, source, computedSpecifiers, runtimeOccurrences) {
  const specifiers = new Set();
  const addSpecifier = (specifier, node) => {
    specifiers.add(specifier);
    if (runtimeOccurrences) {
      const occurrences = runtimeOccurrences.get(specifier) ?? [];
      occurrences.push(node);
      runtimeOccurrences.set(specifier, occurrences);
    }
  };
  const parsed = sourceFile(file, source);
  const visit = node => {
    if (
      ts.isImportDeclaration(node) &&
      importDeclarationHasRuntimeValue(node) &&
      ts.isStringLiteralLike(node.moduleSpecifier)
    ) {
      addSpecifier(node.moduleSpecifier.text, node);
    } else if (
      ts.isExportDeclaration(node) &&
      exportDeclarationHasRuntimeValue(node) &&
      node.moduleSpecifier &&
      ts.isStringLiteralLike(node.moduleSpecifier)
    ) {
      addSpecifier(node.moduleSpecifier.text, node);
    } else if (
      ts.isImportEqualsDeclaration(node) &&
      !node.isTypeOnly &&
      ts.isExternalModuleReference(node.moduleReference) &&
      node.moduleReference.expression &&
      ts.isStringLiteralLike(node.moduleReference.expression)
    ) {
      addSpecifier(node.moduleReference.expression.text, node);
    } else if (
      ts.isCallExpression(node) &&
      (node.expression.kind === ts.SyntaxKind.ImportKeyword ||
        (ts.isIdentifier(node.expression) && node.expression.text === 'require'))
    ) {
      if (node.arguments.length >= 1 && ts.isStringLiteralLike(node.arguments[0])) {
        addSpecifier(node.arguments[0].text, node);
      } else if (computedSpecifiers) {
        // A computed specifier hides the loaded module from this literal-only
        // scan, so the caller must fail closed instead of trusting the graph.
        computedSpecifiers.add(node.getText(parsed).slice(0, 120));
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(parsed);
  return specifiers;
}

function loadCompilerOptions() {
  const fallback = {
    allowJs: true,
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    resolveJsonModule: true,
  };
  const configPath = ts.findConfigFile(path.dirname(path.resolve(entryFile)), ts.sys.fileExists, 'tsconfig.json');
  if (!configPath) return fallback;
  const config = ts.readConfigFile(configPath, ts.sys.readFile);
  if (config.error) throw new Error(ts.flattenDiagnosticMessageText(config.error.messageText, '\n'));
  return {
    ...fallback,
    ...ts.parseJsonConfigFileContent(config.config, ts.sys, path.dirname(configPath)).options,
  };
}

const compilerOptions = loadCompilerOptions();

function resolveLocalImport(importer, specifier, failOnUnresolved) {
  if (!specifier.startsWith('.')) return undefined;
  const resolved = ts.resolveModuleName(specifier, importer, compilerOptions, ts.sys).resolvedModule;
  if (!resolved) {
    if (failOnUnresolved) throw new Error(`Cannot resolve local test dependency ${specifier} from ${importer}`);
    return undefined;
  }
  const resolvedFile = path.resolve(resolved.resolvedFileName);
  repositoryPath(resolvedFile);
  return resolvedFile;
}

const baseSourceCache = new Map();
function readBaseSource(file) {
  const relative = repositoryPath(file);
  if (baseSourceCache.has(relative)) return baseSourceCache.get(relative);
  let source;
  try {
    source = execFileSync('git', ['show', `${baseSha}:${relative}`], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    });
  } catch {
    source = undefined;
  }
  baseSourceCache.set(relative, source);
  return source;
}

function collectGraph(readSource, failOnUnresolved, entryPath = entryFile) {
  const entry = path.resolve(entryPath);
  const queue = [entry];
  const visited = new Set();
  while (queue.length > 0) {
    const file = queue.shift();
    const relative = repositoryPath(file);
    if (visited.has(relative)) continue;
    const source = readSource(file);
    if (source === undefined) continue;
    visited.add(relative);
    for (const specifier of runtimeModuleSpecifiers(file, source)) {
      const dependency = resolveLocalImport(file, specifier, failOnUnresolved);
      if (dependency) queue.push(dependency);
    }
  }
  return visited;
}

const headGraph = collectGraph(file => fs.readFileSync(file, 'utf8'), true);
const baseGraph = collectGraph(readBaseSource, false);
const guardTest = /^stores\/(dsql|dynamodb|elasticsearch|mssql|mysql|oracledb|spanner|valkey|convex)\/src\/storage\/domains\/workflows\/cancel-guard\.test\.ts$/.test(entryFile);
if (guardTest && readBaseSource(path.resolve(entryFile)) === undefined) {
  // A new refusal test imports an existing native adapter. Its immutable base
  // closure is the reviewed production boundary, not a new test's empty graph.
  // Only that corresponding adapter seeds trust; changed and newly reachable
  // modules/global accesses still pass through the same fail-closed scanner.
  const adapterEntry = entryFile.replace(/cancel-guard\.test\.ts$/, 'index.ts');
  for (const file of collectGraph(readBaseSource, false, adapterEntry)) baseGraph.add(file);
}
const surface = new Set(
  [...headGraph].filter(file => file === entryFile || changedFiles.has(file) || !baseGraph.has(file)),
);
surface.add(entryFile);

const bannedMastraPackages = new Set([
  'astra',
  'chroma',
  'clickhouse',
  'cloudflare',
  'cloudflare-d1',
  'convex',
  'couchbase',
  'dsql',
  'duckdb',
  'dynamodb',
  'elasticsearch',
  'lance',
  'libsql',
  'mongodb',
  'mssql',
  'mysql',
  'openai',
  'opensearch',
  'pg',
  'pinecone',
  'qdrant',
  'redis',
  's3vectors',
  'spanner',
  'turbopuffer',
  'upstash',
  'vectorize',
]);
const bannedBuiltins = new Set([
  'child_process',
  'cluster',
  'dgram',
  'dns',
  'http',
  'http2',
  'https',
  'net',
  'tls',
  'worker_threads',
]);
const nodeBuiltins = new Set(builtinModules.map(specifier => specifier.replace(/^node:/, '').split('/')[0]));
const exactTestEntries = new Set([
  'stores/pg/src/storage/performance-indexes/performance-indexes.test.ts',
  'stores/pg/vitest.perf.config.ts',
  'packages/core/src/agent/__tests__/supervisor-integration.test.ts',
  'packages/core/src/agent/__tests__/tool-approval.e2e.test.ts',
  'packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts',
  'packages/core/src/harness/v1/session.permission-gate.e2e.test.ts',
  'packages/core/src/harness/v1/session.plan-task.e2e.test.ts',
  'packages/core/src/harness/v1/session.real-agent.e2e.test.ts',
  'packages/server/src/server/handlers/favorites.integration.test.ts',
]);

if (guardTest) exactTestEntries.add(entryFile);

function unsupportedModuleReason(specifier) {
  if (specifier === '@playwright/test' || specifier === 'testcontainers') return specifier;
  if (specifier.startsWith('@ai-sdk/')) return specifier;
  if (specifier.startsWith('@openai/')) return specifier;
  if (specifier === '@anthropic-ai/sdk' || specifier === '@google/generative-ai') return specifier;
  if (specifier === 'ollama' || specifier === 'openai') return specifier;
  if (specifier === '@mastra/openai' || specifier.startsWith('@mastra/openai/')) return specifier;
  if (specifier.startsWith('@mastra/voice-')) return specifier;
  if (specifier.startsWith('@mastra/')) {
    const packageName = specifier.slice('@mastra/'.length).split('/')[0];
    if (bannedMastraPackages.has(packageName)) return specifier;
  }
  const bareSpecifier = specifier.startsWith('node:') ? specifier.slice('node:'.length) : specifier;
  if (bannedBuiltins.has(bareSpecifier.split('/')[0])) return specifier;
  return undefined;
}

// Every runtime occurrence of the module must be an import declaration with
// only named bindings, each either type-only or importing the reviewed export
// (aliasing allowed), including repeated uses through another import or loader.
function onlyReviewedNamedImport(occurrences, importedName) {
  return Boolean(occurrences?.length && occurrences.every(node => {
    if (!ts.isImportDeclaration(node)) return false;
    const clause = node.importClause;
    return clause && !clause.name && clause.namedBindings && ts.isNamedImports(clause.namedBindings) &&
      clause.namedBindings.elements.every(element =>
        element.isTypeOnly || (element.propertyName ?? element.name).text === importedName);
  }));
}

// PF-7567: the v5 stream executor mirrors the pinned Anthropic adapter's
// jsonTool-to-native switch through its capability lookup. Approve that one
// export from that one importer; every other @ai-sdk/* module stays banned.
const ANTHROPIC_CAPABILITIES_SPECIFIER = '@ai-sdk/anthropic-v6/internal';
const ANTHROPIC_CAPABILITIES_IMPORTER = 'packages/core/src/stream/aisdk/v5/execute.ts';

function approvedAnthropicCapabilitiesImport(specifier, importer, occurrences) {
  return specifier === ANTHROPIC_CAPABILITIES_SPECIFIER &&
    repositoryPath(importer) === ANTHROPIC_CAPABILITIES_IMPORTER &&
    onlyReviewedNamedImport(occurrences, 'getModelCapabilities');
}

function approvedExactExternalSpecifier(specifier, importer, occurrences) {
  // Tool Builder's owning SDK supplies this schema constructor.
  if (specifier === '@internal/ai-v6' &&
    repositoryPath(importer) === 'packages/core/src/tools/tool-builder/builder.ts') {
    return onlyReviewedNamedImport(occurrences, 'jsonSchema');
  }
  if (specifier === ANTHROPIC_CAPABILITIES_SPECIFIER) {
    return approvedAnthropicCapabilitiesImport(specifier, importer, occurrences);
  }
  const bareSpecifier = specifier.startsWith('node:') ? specifier.slice('node:'.length) : specifier;
  return (
    specifier === 'vitest' ||
    (specifier === 'vitest/config' &&
      repositoryPath(importer) === 'stores/pg/vitest.perf.config.ts') ||
    specifier === 'zod' ||
    specifier.startsWith('zod/') ||
    specifier === '@internal/ai-sdk-v5/test' ||
    specifier === '@mastra/core' ||
    specifier.startsWith('@mastra/core/') ||
    nodeBuiltins.has(bareSpecifier.split('/')[0])
  );
}

function propertyName(node) {
  if (ts.isPropertyAccessExpression(node)) return node.name.text;
  if (ts.isElementAccessExpression(node) && node.argumentExpression && ts.isStringLiteralLike(node.argumentExpression)) {
    return node.argumentExpression.text;
  }
  return undefined;
}

function isTypePosition(node) {
  const parent = node.parent;
  return Boolean(parent && (ts.isTypeReferenceNode(parent) || ts.isTypeQueryNode(parent)));
}

function isDeclaredNamePosition(node) {
  const parent = node.parent;
  if (!parent) return false;
  if (ts.isPropertyAccessExpression(parent) && parent.name === node) return true;
  if (ts.isPropertyAssignment(parent) && parent.name === node) return true;
  if (ts.isPropertySignature(parent) && parent.name === node) return true;
  if (ts.isMethodDeclaration(parent) && parent.name === node) return true;
  if (ts.isBindingElement(parent) && parent.propertyName === node) return true;
  return false;
}

// Aliasing any of these globals (const request = fetch, const { env } = process,
// const load = require) strips the name this literal scanner keys on, so every
// value-position reference outside the directly supported shapes fails closed.
function runtimeGlobalFindings(file, source) {
  const parsed = sourceFile(file, source);
  const findings = [];
  const addFinding = (reason, node, name) => {
    let expression = node;
    const parent = node.parent;
    if (name === 'process' && reason === 'process.env' && parent) {
      expression = parent;
      const envConsumer = parent.parent;
      if (
        envConsumer &&
        (ts.isPropertyAccessExpression(envConsumer) || ts.isElementAccessExpression(envConsumer)) &&
        envConsumer.expression === parent
      ) {
        expression = envConsumer;
      }
    } else if (
      parent &&
      (ts.isCallExpression(parent) || ts.isNewExpression(parent)) &&
      parent.expression === node
    ) {
      expression = parent;
    }
    findings.push({ reason, fingerprint: `${reason}\u0000${expression.getText(parsed)}` });
  };
  const flagGlobalReference = (node, name) => {
    if (isDeclaredNamePosition(node) || isTypePosition(node)) return;
    const parent = node.parent;
    if (name === 'process') {
      const isMemberReceiver =
        parent &&
        (ts.isPropertyAccessExpression(parent) || ts.isElementAccessExpression(parent)) &&
        parent.expression === node;
      if (isMemberReceiver) {
        if (propertyName(parent) === 'env') addFinding('process.env', node, name);
        return;
      }
      addFinding('process alias', node, name);
      return;
    }
    if (name === 'require') {
      if (parent && ts.isCallExpression(parent) && parent.expression === node) return;
      addFinding('require alias', node, name);
      return;
    }
    if (name === 'createRequire') {
      addFinding('createRequire()', node, name);
      return;
    }
    const isDirectCall =
      parent && (ts.isCallExpression(parent) || ts.isNewExpression(parent)) && parent.expression === node;
    addFinding(isDirectCall ? `${name}()` : `${name} alias`, node, name);
  };
  const visit = node => {
    if (ts.isIdentifier(node) && ['process', 'require', 'createRequire', 'fetch', 'WebSocket'].includes(node.text)) {
      flagGlobalReference(node, node.text);
    } else if (ts.isPropertyAccessExpression(node) || ts.isElementAccessExpression(node)) {
      const accessedName = propertyName(node);
      if (['process', 'fetch', 'WebSocket'].includes(accessedName)) {
        // globalThis.process / globalThis['fetch'] and deeper receiver chains.
        flagGlobalReference(node, accessedName);
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(parsed);
  return findings;
}

function configLoaderHookFindings(file, source) {
  if (repositoryPath(file) !== 'stores/pg/vitest.perf.config.ts') return new Set();
  const parsed = sourceFile(file, source);
  const findings = new Set();
  const addFinding = (reason, node) => {
    const text = node && typeof node.getText === 'function' ? node.getText(parsed).slice(0, 120) : '';
    findings.add(text ? `${reason}: ${text}` : reason);
  };
  const propertyName = node => {
    if (ts.isIdentifier(node) || ts.isStringLiteralLike(node)) return node.text;
    return undefined;
  };
  const unwrap = node => {
    let current = node;
    while (
      current &&
      (ts.isParenthesizedExpression(current) ||
        ts.isAsExpression(current) ||
        ts.isTypeAssertionExpression(current) ||
        ts.isNonNullExpression(current) ||
        (ts.isSatisfiesExpression && ts.isSatisfiesExpression(current)))
    ) {
      current = current.expression;
    }
    return current;
  };
  const stringArray = node => {
    const candidate = unwrap(node);
    return (
      !!candidate &&
      ts.isArrayLiteralExpression(candidate) &&
      candidate.elements.every(element => ts.isStringLiteralLike(element))
    );
  };
  const topLevelArrayBinding = name =>
    parsed.statements.some(
      statement =>
        ts.isVariableStatement(statement) &&
        statement.declarationList.declarations.some(
          declaration =>
            ts.isIdentifier(declaration.name) &&
            declaration.name.text === name &&
            stringArray(declaration.initializer),
        ),
    );
  const supportedInclude = node => {
    const candidate = unwrap(node);
    return (
      stringArray(candidate) ||
      (!!candidate &&
        ts.isIdentifier(candidate) &&
        candidate.text === 'include' &&
        topLevelArrayBinding(candidate.text))
    );
  };
  const supportedExclude = node => {
    const candidate = unwrap(node);
    if (stringArray(candidate)) return true;
    return (
      !!candidate &&
      ts.isConditionalExpression(candidate) &&
      ts.isIdentifier(candidate.condition) &&
      candidate.condition.text === 'includePgPerfIntegration' &&
      stringArray(candidate.whenTrue) &&
      stringArray(candidate.whenFalse)
    );
  };
  const inspectObject = (node, label, allowedFields, allowedShorthandFields = new Set()) => {
    const object = unwrap(node);
    if (!object || !ts.isObjectLiteralExpression(object)) {
      addFinding(`${label} is not a direct object`, node);
      return undefined;
    }
    const properties = new Map();
    for (const property of object.properties) {
      if (ts.isSpreadAssignment(property)) {
        addFinding(`${label} object spread is unsupported`, property);
        continue;
      }
      if (ts.isShorthandPropertyAssignment(property)) {
        const name = propertyName(property.name);
        if (!name || !allowedShorthandFields.has(name)) {
          addFinding(`${label} methods and accessors are unsupported`, property);
          continue;
        }
        if (properties.has(name)) {
          addFinding(`${label} field ${name} is duplicated`, property.name);
          continue;
        }
        properties.set(name, { initializer: property.name, node: property });
        continue;
      }
      if (!ts.isPropertyAssignment(property)) {
        addFinding(`${label} methods and accessors are unsupported`, property);
        continue;
      }
      if (ts.isComputedPropertyName(property.name)) {
        addFinding(`${label} computed properties are unsupported`, property.name);
        continue;
      }
      const name = propertyName(property.name);
      if (!name || !allowedFields.has(name)) {
        addFinding(`${label} field ${name ?? '<unknown>'} is unsupported`, property);
        continue;
      }
      if (properties.has(name)) {
        addFinding(`${label} field ${name} is duplicated`, property.name);
        continue;
      }
      properties.set(name, { initializer: property.initializer, node: property });
    }
    return properties;
  };
  const defaultExport = parsed.statements.find(statement => ts.isExportAssignment(statement));
  const defaultExpression = defaultExport && unwrap(defaultExport.expression);
  const hasDefineConfigImport = parsed.statements.some(
    statement =>
      ts.isImportDeclaration(statement) &&
      ts.isStringLiteralLike(statement.moduleSpecifier) &&
      statement.moduleSpecifier.text === 'vitest/config' &&
      statement.importClause &&
      !statement.importClause.isTypeOnly &&
      statement.importClause.namedBindings &&
      ts.isNamedImports(statement.importClause.namedBindings) &&
      statement.importClause.namedBindings.elements.some(
        element =>
          !element.isTypeOnly &&
          (element.propertyName ?? element.name).text === 'defineConfig' &&
          element.name.text === 'defineConfig',
      ),
  );
  if (!hasDefineConfigImport) {
    findings.add('config must import defineConfig from vitest/config');
  }
  const configObject =
    defaultExpression &&
    ts.isCallExpression(defaultExpression) &&
    ts.isIdentifier(defaultExpression.expression) &&
    defaultExpression.expression.text === 'defineConfig' &&
    defaultExpression.arguments.length === 1
      ? unwrap(defaultExpression.arguments[0])
      : undefined;
  if (
    !configObject ||
    !ts.isObjectLiteralExpression(configObject)
  ) {
    findings.add('config export is not a direct defineConfig object');
  } else {
    const configProperties = inspectObject(configObject, 'config', new Set(['test']));
    const testProperty = configProperties?.get('test');
    const testProperties = inspectObject(
      testProperty?.initializer,
      'config test',
      new Set(['environment', 'fileParallelism', 'include', 'exclude', 'pool']),
      new Set(['include']),
    );
    if (!testProperties) {
      // inspectObject already reported the structural failure.
    } else {
      const validators = {
        environment: node => ts.isStringLiteralLike(unwrap(node)) && unwrap(node).text === 'node',
        fileParallelism: node => unwrap(node).kind === ts.SyntaxKind.FalseKeyword,
        include: supportedInclude,
        exclude: supportedExclude,
        pool: node => ts.isStringLiteralLike(unwrap(node)) && unwrap(node).text === 'forks',
      };
      for (const [name, property] of testProperties) {
        if (!validators[name](property.initializer)) {
          addFinding(`config test field ${name} has an unsupported value`, property.initializer);
        }
      }
    }
  }
  return findings;
}

function unsupportedRuntimeReasons(file, source) {
  const reasons = new Set();
  if (guardTest && repositoryPath(file) === entryFile) {
    // Guard tests exercise exactly the mapped public adapter with no
    // constructor/transport. Do not let a new test borrow baseline trust by
    // importing a helper directly from the adapter's production closure.
    const parsed = sourceFile(file, source);
    const guardExports = {
      dsql: 'WorkflowsDSQL', dynamodb: 'WorkflowStorageDynamoDB',
      elasticsearch: 'WorkflowsElasticSearch', mssql: 'WorkflowsMSSQL',
      mysql: 'WorkflowsMySQL', oracledb: 'WorkflowsOracle',
      spanner: 'WorkflowsSpanner', valkey: 'WorkflowsValkey', convex: 'WorkflowsConvex',
    };
    const adapter = entryFile.split('/')[1];
    let mappedImport = false;
    const imports = runtimeModuleSpecifiers(file, source);
    for (const specifier of imports) {
      if (specifier !== 'vitest' && specifier !== './index') {
        reasons.add(`guard test imports outside the mapped public adapter: ${specifier}`);
      }
    }
    for (const statement of parsed.statements) {
      if (!ts.isImportDeclaration(statement) || statement.moduleSpecifier.text !== './index') continue;
      const clause = statement.importClause;
      const bindings = clause?.namedBindings;
      if (clause && !clause.isTypeOnly && !clause.name && bindings && ts.isNamedImports(bindings) &&
          bindings.elements.length === 1 && !bindings.elements[0].isTypeOnly &&
          bindings.elements[0].name.text === guardExports[adapter] && !bindings.elements[0].propertyName) {
        mappedImport = true;
      } else {
        reasons.add('guard test must import only the mapped public workflow class');
      }
    }
    if (!mappedImport) reasons.add('guard test is missing its mapped public workflow class import');
    const visit = node => {
      // Only direct/static Reflect.apply is needed for method-only guards.
      // Reflect.get can recover a constructor without naming it as a member.
      const reflectiveConstruction =
        ((ts.isIdentifier(node) && node.text === 'Reflect') ||
          (ts.isBindingElement(node) && node.propertyName &&
            (ts.isStringLiteralLike(node.propertyName)
              ? node.propertyName.text === 'Reflect'
              : ts.isComputedPropertyName(node.propertyName) && ts.isStringLiteralLike(node.propertyName.expression) &&
                node.propertyName.expression.text === 'Reflect')) ||
          (ts.isElementAccessExpression(node) && ts.isStringLiteralLike(node.argumentExpression) &&
            node.argumentExpression.text === 'Reflect')) &&
        !(node.parent && node.parent.expression === node &&
          (ts.isPropertyAccessExpression(node.parent)
            ? node.parent.name.text === 'apply'
            : ts.isElementAccessExpression(node.parent) && ts.isStringLiteralLike(node.parent.argumentExpression) &&
              node.parent.argumentExpression.text === 'apply'));
      if (ts.isNewExpression(node) || reflectiveConstruction) {
        reasons.add('guard test must not construct the mapped adapter');
      }
      ts.forEachChild(node, visit);
    };
    visit(parsed);
  }
  const wasReachableFromExactTest = baseGraph.has(repositoryPath(file));
  const baseSource = readBaseSource(file);
  const baseSpecifiers = baseSource ? runtimeModuleSpecifiers(file, baseSource) : new Set();
  const computedSpecifiers = new Set();
  const runtimeOccurrences = new Map();
  for (const specifier of runtimeModuleSpecifiers(file, source, computedSpecifiers, runtimeOccurrences)) {
    const reason = unsupportedModuleReason(specifier);
    // A banned specifier that already existed in this file at the trusted
    // base commit is part of the reviewed production surface (e.g. a server
    // handler's SSRF-guarded fetch); editing unrelated lines of that file
    // must not retroactively reject it. Only NEWLY ADDED banned imports in
    // the changed surface fail closed.
    if (reason && !(baseSource !== undefined && baseSpecifiers.has(specifier)) &&
      !approvedAnthropicCapabilitiesImport(specifier, file, runtimeOccurrences.get(specifier))) {
      reasons.add(`module ${reason}`);
    }
    // The Tool Builder and Anthropic capability approvals each name one
    // export, so they remain scoped after that import reaches the trusted base.
    if (
      exactTestEntries.has(entryFile) &&
      !specifier.startsWith('.') &&
      (!wasReachableFromExactTest || !baseSpecifiers.has(specifier) ||
        (specifier === '@internal/ai-v6' &&
          repositoryPath(file) === 'packages/core/src/tools/tool-builder/builder.ts') ||
        (specifier === ANTHROPIC_CAPABILITIES_SPECIFIER &&
          repositoryPath(file) === ANTHROPIC_CAPABILITIES_IMPORTER)) &&
      !approvedExactExternalSpecifier(specifier, file, runtimeOccurrences.get(specifier))
    ) {
      reasons.add(`unreviewed external module ${specifier}`);
    }
  }
  for (const occurrence of computedSpecifiers) {
    reasons.add(`computed module specifier ${occurrence}`);
  }

  // Exact-path tests re-run when a reviewed runtime dependency changes. Keep
  // pre-existing global accesses trusted by fingerprint and count, while any
  // newly added or changed process/network access still fails closed.
  const baseGlobalCounts = new Map();
  if (wasReachableFromExactTest && baseSource !== undefined) {
    for (const finding of runtimeGlobalFindings(file, baseSource)) {
      baseGlobalCounts.set(finding.fingerprint, (baseGlobalCounts.get(finding.fingerprint) ?? 0) + 1);
    }
  }
  for (const finding of runtimeGlobalFindings(file, source)) {
    const trustedCount = baseGlobalCounts.get(finding.fingerprint) ?? 0;
    if (trustedCount > 0) {
      baseGlobalCounts.set(finding.fingerprint, trustedCount - 1);
    } else {
      reasons.add(finding.reason);
    }
  }
  for (const finding of configLoaderHookFindings(file, source)) {
    reasons.add(finding);
  }
  return reasons;
}

if (mode === 'surface') {
  process.stdout.write([...surface].sort().join('\n'));
} else if (mode === 'unsupported') {
  const findings = [];
  for (const file of [...surface].sort()) {
    const absoluteFile = path.resolve(file);
    for (const reason of unsupportedRuntimeReasons(absoluteFile, fs.readFileSync(absoluteFile, 'utf8'))) {
      findings.push(`${file}: ${reason}`);
    }
  }
  process.stdout.write(findings.join('\n'));
} else {
  throw new Error(`Unknown test-runtime analysis mode: ${mode}`);
}
NODE
}

list_test_runtime_surface() {
  analyze_test_runtime_surface surface "$1"
}

test_runtime_surface_has_unsupported_runtime() {
  local file="$1"
  local findings=""

  if ! findings="$(analyze_test_runtime_surface unsupported "$file")"; then
    echo "Could not inspect the local runtime dependency surface for test: $file" >&2
    return 0
  fi
  if [[ -n "$findings" ]]; then
    echo "Unsupported fork-test runtime surface for $file:" >&2
    printf '%s\n' "$findings" >&2
    return 0
  fi
  return 1
}

is_pf3553_reviewed_server_test() {
  local file="$1"
  [[ "$pf3553_selected_route_exports" == true ]] || return 1
  case "$file" in
    packages/server/src/server/server-adapter/http-logging.test.ts | \
      packages/server/src/server/server-adapter/index.test.ts | \
      packages/server/src/server/server-adapter/selected-import-closure.test.ts | \
      packages/server/src/server/server-adapter/selected.test.ts) return 0 ;;
    *) return 1 ;;
  esac
}

# Collection is by path alone, because -f follows symlinks: a changed suite
# replaced by a dangling symlink would drop out of validation entirely instead
# of failing closed. git_regular_file_at_head below is the mode-aware existence
# check, and deleted suites already failed closed through "$deleted_tests".
mapfile -t detected_tests < <(
  while IFS= read -r file; do
    if [[ "$file" == browser/stagehand/src/__tests__/profile-lifecycle.test.ts ]] ||
      grep -Eq \
        '\.(test|spec)\.(ts|tsx|js|jsx|mjs|cjs|mts|cts)$|\.test-d\.ts$' \
        <<< "$file"; then
      printf '%s\n' "$file"
    fi
  done < "$changed_files"
)

# Forced source-only guard tests need the same runtime scan as changed tests.
while IFS= read -r forced_test; do
  case "$forced_test" in
    stores/dsql/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/dynamodb/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/elasticsearch/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/mssql/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/mysql/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/oracledb/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/spanner/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts | \
    stores/convex/src/storage/domains/workflows/cancel-guard.test.ts) detected_tests+=("$forced_test") ;;
  esac
done < "$forced_workspace_tests"

# A changed or newly reachable local dependency of an exact-path exception
# changes the runtime contract of that test even when the test file is untouched.
# tool-approval.e2e.test.ts remains an exact changed-file exception, but is not
# dependency-triggered until its committed replay baseline is repaired.
for explicit_test in \
  stores/pg/src/storage/performance-indexes/performance-indexes.test.ts \
  packages/core/src/agent/__tests__/supervisor-integration.test.ts \
  packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts \
  packages/core/src/harness/v1/session.permission-gate.e2e.test.ts \
  packages/core/src/harness/v1/session.plan-task.e2e.test.ts \
  packages/core/src/harness/v1/session.real-agent.e2e.test.ts \
  packages/server/src/server/handlers/favorites.integration.test.ts; do
  git_regular_file_at_head "$explicit_test" || continue
  if surface="$(list_test_runtime_surface "$explicit_test")"; then
    while IFS= read -r source_file; do
      if grep -Fxq "$source_file" "$changed_files"; then
        detected_tests+=("$explicit_test")
        break
      fi
    done <<< "$surface"
  else
    printf '%s\n' "$explicit_test" >> "$unsupported_tests"
  fi
done

# The native performance configuration is part of the exact unit's execution
# contract, but it is not imported by the test file. A config-only change must
# therefore enqueue this unit explicitly; the config entrypoint and its local
# dependency closure are scanned after exact-unit selection below.
if grep -Fxq "$PG_PERFORMANCE_INDEX_UNIT_CONFIG" "$changed_files"; then
  if ! git_regular_file_at_head "$PG_PERFORMANCE_INDEX_UNIT_CONFIG"; then
    printf '%s\n' "$PG_PERFORMANCE_INDEX_UNIT_CONFIG" >> "$unsupported_tests"
  elif git_regular_file_at_head "$PG_PERFORMANCE_INDEX_UNIT_TEST"; then
    detected_tests+=("$PG_PERFORMANCE_INDEX_UNIT_TEST")
  else
    printf '%s\n' "$PG_PERFORMANCE_INDEX_UNIT_TEST" >> "$unsupported_tests"
  fi
fi

if (( ${#detected_tests[@]} > 0 )); then
  mapfile -t detected_tests < <(printf '%s\n' "${detected_tests[@]}" | sort -u)
fi

# The native performance configuration is part of the exact unit's execution
# contract even when the config file itself is unchanged. Scan it after exact
# unit selection so a changed local config dependency cannot bypass the
# runtime-surface policy.
pg_performance_index_unit_selected=false
for file in "${detected_tests[@]}"; do
  if [[ "$file" == "$PG_PERFORMANCE_INDEX_UNIT_TEST" ]]; then
    pg_performance_index_unit_selected=true
    break
  fi
done
if [[ "$pg_performance_index_unit_selected" == true ]] &&
  (! git_regular_file_at_head "$PG_PERFORMANCE_INDEX_UNIT_CONFIG" ||
    test_runtime_surface_has_unsupported_runtime "$PG_PERFORMANCE_INDEX_UNIT_CONFIG"); then
  printf '%s\n' "$PG_PERFORMANCE_INDEX_UNIT_CONFIG" >> "$unsupported_tests"
fi

if (( ${#detected_tests[@]} > 0 )) && [[ "$supervisor_provider_gate_verified" != true ]]; then
  for file in "${detected_tests[@]}"; do
    if [[ "$file" != packages/core/src/agent/__tests__/supervisor-integration.test.ts ]]; then
      continue
    fi
    if ! git_regular_file_at_head "$file"; then
      break
    fi
    if ! core_supervisor_test_preserves_provider_gate; then
      echo 'The exact supervisor suite changed its frozen real-provider safety boundary.' >&2
      exit 1
    fi
    supervisor_provider_gate_verified=true
    break
  done
fi

if (( ${#detected_tests[@]} > 0 )); then
  for file in "${detected_tests[@]}"; do
    if ! git_regular_file_at_head "$file"; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == docs/* ]] && grep -Eq "['\"]@playwright/test['\"]" "$file"; then
      printf '%s\n' "$file" >> "$delegated_docs_tests"
    elif [[ "$file" == packages/core/src/agent/__tests__/supervisor-integration.test.ts ]] &&
      [[ "$supervisor_provider_gate_verified" == true ]] &&
      test_runtime_surface_has_unsupported_runtime "$file"; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == packages/core/src/agent/__tests__/supervisor-integration.test.ts ]] &&
      [[ "$supervisor_provider_gate_verified" == true ]]; then
      # The deterministic supervisor suite is admitted only after its imports,
      # real-provider subtree, provider binding, and empty-key skip boundary
      # match the trusted base exactly.
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == packages/core/src/agent/__tests__/tool-approval.e2e.test.ts ]] &&
      [[ "$tool_approval_replay_harness_verified" == true ]] &&
      test_runtime_surface_has_unsupported_runtime "$file"; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == packages/core/src/agent/__tests__/tool-approval.e2e.test.ts ]] &&
      [[ "$tool_approval_replay_harness_verified" == true ]]; then
      # Recorder-backed approval coverage is admitted only after imports and
      # the gateway setup/lifecycle match the trusted replay harness exactly.
      printf '%s\n' "$file" >> "$changed_tests"
    elif is_explicit_fork_safe_test "$file" &&
      test_runtime_surface_has_unsupported_runtime "$file"; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif is_pf3553_reviewed_server_test "$file"; then
      # These exact Server suites and their complete local dependency closure
      # are frozen by PF-3553's reviewed changed-path set and Git-object
      # digests. Their current closure contains conservative fetch()/process.env
      # markers but the reviewed tests make no provider or external-service
      # calls. Keep the generic runtime scanner fail-closed for every other PR.
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == packages/server/* ]] &&
      test_runtime_surface_has_unsupported_runtime "$file"; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == packages/core/src/agent/durable/__tests__/durable-agent-background-tasks.e2e.test.ts || \
      "$file" == packages/core/src/harness/v1/session.permission-gate.e2e.test.ts || \
      "$file" == packages/core/src/harness/v1/session.plan-task.e2e.test.ts || \
      "$file" == packages/core/src/harness/v1/session.real-agent.e2e.test.ts ]]; then
      # These exact Core suites are deterministic and fork-safe. They use
      # in-process stores and mock language models or the frozen recorder
      # harness with committed replay fixtures.
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == packages/server/src/server/handlers/favorites.integration.test.ts ]]; then
      # This exact cross-layer Server suite is deterministic and fork-safe: it
      # exercises real route handlers against InMemoryStore without credentials,
      # provider calls, containers, or other external infrastructure.
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == server-adapters/fastify/* ]]; then
      # The complete Fastify suite is deferred until every changed test has
      # been admitted. PF-3553 freezes the complete file surface by Git object
      # identity, so only these three reviewed suites may enter that run.
      case "$file" in
        server-adapters/fastify/src/__tests__/selected-import-closure.test.ts | \
          server-adapters/fastify/src/__tests__/selected-package-exports.test.ts | \
          server-adapters/fastify/src/__tests__/selected-routes.test.ts)
          printf '%s\n' "$file" >> "$fastify_changed_tests"
          ;;
        *) printf '%s\n' "$file" >> "$unsupported_tests" ;;
      esac
    elif [[ "$file" == browser/stagehand/src/__tests__/profile-lifecycle.test.ts ]]; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == "$MEMORY_SOURCE_FENCE_PG_TEST" ]]; then
      # The exact PF-4233 suite runs against the job's disposable PostgreSQL
      # service through a trusted generated config (see
      # run_memory_source_fence_pg_test); every sibling suite stays unsupported.
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == e2e-tests/* || "$file" == */integration-tests/* || \
      "$file" == mastracode/tui/e2e/* || \
      "$file" =~ \.e2e\.(test|spec)\.(ts|tsx|js|jsx|mjs|cjs|mts|cts)$ ]] || \
      grep -Eq "['\"]@playwright/test['\"]" "$file"; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == mastracode/* && \
      "$file" != mastracode/tui/src/tui/components/login-dialog.test.ts && \
      "$file" != mastracode/tui/src/tui/event-dispatch.test.ts && \
      "$file" != mastracode/tui/src/tui/notify.test.ts && \
      "$file" != mastracode/tui/src/tui/__tests__/goal-manager.test.ts && \
      "$file" != mastracode/sdk/src/headless/run-mc.test.ts && \
      "$file" != mastracode/sdk/src/utils/__tests__/observation-index-input.test.ts && \
      "$file" != mastracode/sdk/src/utils/__tests__/signals-pubsub.test.ts && \
      "$file" != mastracode/factory/src/routes/projects.test.ts ]]; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" =~ integration\.(test|spec)\. && \
      "$file" != packages/cli/src/services/service.deps.integration.test.ts && \
      "$file" != packages/codemod/src/lib/transform.integration.test.ts && \
      "$file" != packages/deployer/src/deploy/log.integration.test.ts && \
      "$file" != stores/pg/* && "$file" != stores/redis/* && \
      "$file" != stores/mongodb/* && "$file" != stores/upstash/* ]]; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == stores/dsql/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/dynamodb/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/elasticsearch/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/mssql/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/mysql/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/oracledb/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/spanner/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/valkey/src/storage/domains/workflows/cancel-guard.test.ts || \
      "$file" == stores/convex/src/storage/domains/workflows/cancel-guard.test.ts ]]; then
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == stores/clickhouse/src/storage/db/index.test.ts || \
      "$file" == stores/cloudflare/src/kv/storage/db/index.test.ts || \
      "$file" == stores/convex/src/cache/index.test.ts || \
      "$file" == stores/convex/src/server/cache.test.ts || \
      "$file" == stores/convex/src/server/storage.test.ts || \
      "$file" == stores/convex/src/schema.test.ts || \
      "$file" == stores/convex/src/server/observational-memory.test.ts || \
      "$file" == stores/libsql/src/storage/index.test.ts || \
      "$file" == stores/libsql/src/storage/domains/harness/index.test.ts || \
      "$file" == stores/libsql/src/storage/domains/thread-state/index.test.ts || \
      "$file" == stores/libsql/src/storage/domains/workflows/atomic-resume.test.ts ]]; then
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == stores/* && "$file" != stores/_test-utils/* && \
      "$file" != stores/pg/* && "$file" != stores/redis/* && \
      "$file" != stores/mongodb/* && "$file" != stores/upstash/* ]]; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    elif [[ "$file" == "$PG_PERFORMANCE_INDEX_UNIT_TEST" ]]; then
      printf '%s\n' "$file" >> "$changed_tests"
    elif [[ "$file" == stores/pg/* && \
      ( "$file" =~ \.pooler\.test\. || "$file" =~ \.performance\.test\. || \
        "$file" == */performance-indexes/* || "$file" == */row-number-performance.test.* ) ]]; then
      printf '%s\n' "$file" >> "$unsupported_tests"
    else
      printf '%s\n' "$file" >> "$changed_tests"
    fi
  done
fi

if server_route_source_changed; then
  # Route generators prove artifact freshness; these canonical suites prove
  # the serving tuple remains collision-free and the public manifest remains
  # derivable from it even when the PR does not edit a test file.
  printf '%s\n' \
    'packages/server/src/server/server-adapter/schema-consistency.test.ts' \
    'packages/server/src/server/server-adapter/api-schema-manifest.test.ts' \
    >> "$changed_tests"
fi

if [[ -s "$forced_mastracode_tests" ]]; then
  echo "Forcing owned MastraCode suites to run for source-only changes:"
  sort -u "$forced_mastracode_tests"
  sort -u "$forced_mastracode_tests" >> "$changed_tests"
fi
if [[ -s "$forced_workspace_tests" ]]; then
  echo "Forcing PF-2044 owned suites to run for source-only changes:"
  sort -u "$forced_workspace_tests"
  sort -u "$forced_workspace_tests" >> "$changed_tests"
fi
sort -u -o "$changed_tests" "$changed_tests"

if [[ -s "$delegated_docs_tests" ]]; then
  echo "Delegating docs Playwright files to the fork-enabled Docs E2E workflow:"
  cat "$delegated_docs_tests"
fi

if [[ -s "$unsupported_tests" ]]; then
  echo "These changed tests require a dedicated fork-safe workflow or suite-specific infrastructure:" >&2
  cat "$unsupported_tests" >&2
  echo "Failing closed instead of reporting incomplete validation as successful." >&2
  exit 1
fi

if [[ -s "$fastify_changed_tests" ]]; then
  LC_ALL=C sort -u -o "$fastify_changed_tests" "$fastify_changed_tests"
  : > "$fastify_test_result"
  run_with_validation_budget 900 \
    env OPENAI_API_KEY= ANTHROPIC_API_KEY= GOOGLE_GENERATIVE_AI_API_KEY= \
    pnpm --dir server-adapters/fastify exec vitest run \
      --reporter=dot --reporter=json --outputFile.json="$fastify_test_result"
  node - "$fastify_test_result" "$fastify_changed_tests" <<'NODE'
const fs = require('node:fs');

const [reportPath, requiredPathsFile] = process.argv.slice(2);
const report = JSON.parse(fs.readFileSync(reportPath, 'utf8'));
const requiredPaths = fs.readFileSync(requiredPathsFile, 'utf8').split('\n').filter(Boolean);
if (requiredPaths.length !== 3) {
  console.error(`PF-3553 expected exactly three reviewed Fastify suites; found ${requiredPaths.length}.`);
  process.exit(1);
}
if (!Number.isSafeInteger(report.numFailedTests) || report.numFailedTests !== 0) {
  console.error('The complete Fastify suite reported failed tests.');
  process.exit(1);
}
for (const requiredPath of requiredPaths) {
  const testResult = report.testResults?.find(result => {
    const normalizedName = String(result.name ?? '').replaceAll('\\', '/');
    return normalizedName === requiredPath || normalizedName.endsWith(`/${requiredPath}`);
  });
  const passedAssertions = testResult?.assertionResults?.filter(result => result.status === 'passed') ?? [];
  if (!testResult || testResult.status !== 'passed' || passedAssertions.length < 1) {
    console.error(`The complete Fastify suite did not collect and pass ${requiredPath}.`);
    process.exit(1);
  }
}
NODE
fi

storage_test_utils_runnable_test=false
while IFS= read -r file; do
  if [[ "$file" =~ ^stores/_test-utils/.*\.(test|spec)\.(ts|tsx|js|jsx|mjs|cjs|mts|cts)$ ]] &&
    grep -Fxq "$file" "$changed_files" &&
    git_regular_file_at_head "$file"; then
    storage_test_utils_runnable_test=true
    break
  fi
done < "$changed_tests"

if workspace_changed stores/_test-utils &&
  [[ "$storage_atomic_resume_conformance_owned" == false ]] &&
  [[ "$storage_harness_conformance_owned" == false ]] &&
  [[ "$storage_test_utils_runnable_test" == false ]]; then
  echo "Storage test utility changes must include a changed Vitest file in stores/_test-utils." >&2
  echo "Failing closed instead of accepting unexecuted shared conformance helpers." >&2
  exit 1
fi

require_test_service() {
  local service_name="$1"
  local host="$2"
  local port="$3"

  if [[ -n "${MOCK_SERVICE_LOG:-}" ]]; then
    printf '%s %s:%s\n' "$service_name" "$host" "$port" >> "$MOCK_SERVICE_LOG"
    if [[ "${MOCK_UNAVAILABLE_SERVICE:-}" == "$service_name" ]]; then
      echo "Required ${service_name} test service is unavailable at ${host}:${port}." >&2
      return 1
    fi
    return
  fi

  node - "$service_name" "$host" "$port" <<'NODE'
const net = require('node:net');

const [serviceName, host, rawPort] = process.argv.slice(2);
const port = Number(rawPort);
const deadline = Date.now() + 20_000;

function probe() {
  const socket = net.createConnection({ host, port });
  let settled = false;
  const finish = success => {
    if (settled) return;
    settled = true;
    socket.destroy();
    if (success) process.exit(0);
    if (Date.now() >= deadline) {
      console.error(`Required ${serviceName} test service is unavailable at ${host}:${port}.`);
      process.exit(1);
    }
    setTimeout(probe, 500);
  };
  socket.setTimeout(1_000);
  socket.once('connect', () => finish(true));
  socket.once('timeout', () => finish(false));
  socket.once('error', () => finish(false));
}

probe();
NODE
}

# The serverless-redis-http proxy accepts TCP connections before its Redis
# backend is usable — it only connects when a command arrives. A bare socket
# probe can therefore report availability for a suite that cannot actually run;
# require an authenticated PING through the proxy instead.
require_upstash_service() {
  local service_name="upstash-serverless-redis-http"
  local host="$1"
  local port="$2"

  if [[ -n "${MOCK_SERVICE_LOG:-}" ]]; then
    printf '%s %s:%s\n' "$service_name" "$host" "$port" >> "$MOCK_SERVICE_LOG"
    if [[ "${MOCK_UNAVAILABLE_SERVICE:-}" == "$service_name" ]]; then
      echo "Required ${service_name} test service is unavailable at ${host}:${port}." >&2
      return 1
    fi
    return
  fi

  node - "$service_name" "$host" "$port" <<'NODE'
const http = require('node:http');

const [serviceName, host, rawPort] = process.argv.slice(2);
const port = Number(rawPort);
const deadline = Date.now() + 20_000;

function probe() {
  let settled = false;
  let deadlineTimer;
  const finish = success => {
    if (settled) return;
    settled = true;
    clearTimeout(deadlineTimer);
    if (success) process.exit(0);
    if (Date.now() >= deadline) {
      console.error(`Required ${serviceName} test service is unavailable at ${host}:${port}.`);
      process.exit(1);
    }
    setTimeout(probe, 500);
  };
  const request = http.request(
    {
      headers: {
        Authorization: 'Bearer test_token',
        'Content-Type': 'application/json',
      },
      host,
      method: 'POST',
      path: '/',
      port,
      timeout: 1_000,
    },
    response => {
      let body = '';
      response.once('error', () => finish(false));
      response.on('data', chunk => (body += chunk));
      response.on('end', () =>
        finish(response.statusCode === 200 && body.includes('PONG')),
      );
    },
  );
  request.once('timeout', () => {
    request.destroy();
    finish(false);
  });
  request.once('error', () => finish(false));
  // The request timeout only fires on socket inactivity; a proxy that trickles
  // data without ending the response would keep the probe alive past the
  // retry deadline. Bound each attempt absolutely instead.
  deadlineTimer = setTimeout(() => {
    request.destroy();
    finish(false);
  }, Math.max(0, deadline - Date.now()));
  request.end(JSON.stringify(['ping']));
}

probe();
NODE
}

# A service-backed test is never treated as coverage merely because Vitest can
# be invoked. Prove the exact disposable endpoint is reachable before running
# any package command that might retry, skip, or hang when infrastructure is
# missing. In-process Convex/LibSQL/Inngest tests deliberately need no probe, and
# the owned ClickHouse/Cloudflare suites run entirely against a mocked client or
# an in-process Miniflare binding.
if grep -Eq '^stores/pg/.*\.(test|spec)\.' "$changed_tests" ||
  grep -Fxq "$MEMORY_SOURCE_FENCE_PG_TEST" "$changed_tests"; then
  require_test_service postgres 127.0.0.1 5434
fi
if grep -Eq '^stores/redis/.*\.(test|spec)\.' "$changed_tests"; then
  require_test_service redis-store 127.0.0.1 6380
fi
if grep -Eq '^stores/mongodb/.*\.(test|spec)\.' "$changed_tests"; then
  require_test_service mongodb 127.0.0.1 27017
fi
if grep -Eq '^stores/upstash/.*\.(test|spec)\.' "$changed_tests"; then
  require_upstash_service 127.0.0.1 8079
fi
if grep -Fxq 'pubsub/google-cloud-pubsub/src/group.test.ts' "$changed_tests"; then
  require_test_service google-cloud-pubsub-emulator 127.0.0.1 8085
fi
if grep -Fxq 'pubsub/redis-streams/src/pubsub.test.ts' "$changed_tests"; then
  require_test_service redis-streams 127.0.0.1 6381
fi
if grep -Fxq 'workflows/inngest/src/index.test.ts' "$changed_tests" &&
  [[ "$inngest_manager_owns_runtime" == false ]]; then
  require_test_service inngest-dev-server 127.0.0.1 4200
elif grep -Fxq 'workflows/inngest/src/index.test.ts' "$changed_tests"; then
  echo 'PF-2050 Inngest runtime manager owns pinned Docker startup, readiness, and cleanup for the live index suite.'
fi

if [[ ! -s "$changed_tests" ]]; then
  echo "No changed test files detected. Build and type checks completed."
  exit 0
fi

echo "Changed test files:"
cat "$changed_tests"

select_changed_agent_signal_tests() {
  local file="$1"
  local output_file="$2"

  node - "$TYPESCRIPT_MODULE_PATH" "$merge_base_sha" "$HEAD_SHA" "$file" > "$output_file" <<'NODE'
const { execFileSync } = require('node:child_process');
const ts = require(process.argv[2]);

const [baseSha, headSha, file] = process.argv.slice(3);
const readSource = sha => execFileSync('git', ['show', `${sha}:${file}`], { encoding: 'utf8' });
const diff = execFileSync('git', ['diff', '--unified=0', '--no-color', baseSha, headSha, '--', file], {
  encoding: 'utf8',
});

const oldRanges = [];
const newRanges = [];
for (const line of diff.split('\n')) {
  const match = /^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/.exec(line);
  if (!match) continue;
  const oldCount = match[2] === undefined ? 1 : Number(match[2]);
  const newCount = match[4] === undefined ? 1 : Number(match[4]);
  if (oldCount > 0) oldRanges.push([Number(match[1]), Number(match[1]) + oldCount - 1]);
  if (newCount > 0) newRanges.push([Number(match[3]), Number(match[3]) + newCount - 1]);
}

function rootIdentifier(expression) {
  let current = expression;
  while (ts.isPropertyAccessExpression(current) || ts.isCallExpression(current)) {
    current = current.expression;
  }
  return ts.isIdentifier(current) ? current.text : undefined;
}

function collectTests(source) {
  const sourceFile = ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  const tests = [];
  function visit(node) {
    if (ts.isCallExpression(node) && ['it', 'test'].includes(rootIdentifier(node.expression))) {
      const name = node.arguments[0];
      if (name && (ts.isStringLiteral(name) || ts.isNoSubstitutionTemplateLiteral(name))) {
        tests.push({
          name: name.text,
          start: sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile)).line + 1,
          end: sourceFile.getLineAndCharacterOfPosition(node.getEnd()).line + 1,
        });
      }
    }
    ts.forEachChild(node, visit);
  }
  visit(sourceFile);
  return tests;
}

const knownSharedFixtureTests = new Map([
  [
    'DeliverThenRejectRegistrationPubSub',
    ['does not reject a partially delivered registration until its enqueued stream is drained'],
  ],
  [
    'RejectFirstRunCompletedPubSub',
    ['removes a failed terminal without a drain waiter before the same run id is reused'],
  ],
]);

function collectKnownSharedFixtures(source) {
  const sourceFile = ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  const fixtures = [];
  function visit(node) {
    if (ts.isClassDeclaration(node) && node.name && knownSharedFixtureTests.has(node.name.text)) {
      fixtures.push({
        name: node.name.text,
        start: sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile)).line + 1,
        end: sourceFile.getLineAndCharacterOfPosition(node.getEnd()).line + 1,
      });
    }
    ts.forEachChild(node, visit);
  }
  visit(sourceFile);
  return fixtures;
}

function namesForRanges(source, tests, ranges, revision) {
  const names = new Set();
  const fixtures = collectKnownSharedFixtures(source);
  const sourceLines = source.split('\n');
  for (const [start, end] of ranges) {
    for (let line = start; line <= end; line += 1) {
      if ((sourceLines[line - 1] ?? '').trim() === '') continue;
      const containing = tests.filter(test => test.start <= line && test.end >= line);
      if (containing.length > 0) {
        containing.sort((left, right) => left.end - left.start - (right.end - right.start));
        names.add(containing[0].name);
        continue;
      }
      const fixture = fixtures.find(candidate => candidate.start <= line && candidate.end >= line);
      if (!fixture) {
        throw new Error(
          `${file} changes lines ${start}-${end} outside a named it()/test() case or owned shared fixture in ` +
            `${revision}; the fork validator cannot safely select coverage for this shared setup change.`,
        );
      }
      for (const testName of knownSharedFixtureTests.get(fixture.name) ?? []) names.add(testName);
    }
  }
  return names;
}

const baseSource = readSource(baseSha);
const headSource = readSource(headSha);
const baseTests = collectTests(baseSource);
const headTests = collectTests(headSource);
const headNameCounts = new Map();
for (const test of headTests) headNameCounts.set(test.name, (headNameCounts.get(test.name) ?? 0) + 1);
const headNames = new Set(headTests.map(test => test.name));
const selected = new Set(namesForRanges(headSource, headTests, newRanges, headSha));
for (const name of namesForRanges(baseSource, baseTests, oldRanges, baseSha)) {
  if (headNames.has(name)) selected.add(name);
}
for (const name of selected) {
  if (!headNames.has(name)) throw new Error(`Selected Agent signal test does not exist at ${headSha}: ${name}`);
  if (headNameCounts.get(name) !== 1) {
    throw new Error(
      `Selected Agent signal test name is not unique at ${headSha}: ${name}; ` +
        `found ${headNameCounts.get(name)} declarations.`,
    );
  }
}
if (selected.size === 0) {
  throw new Error(`No runnable changed test cases were selected for ${file}.`);
}

const escapeRegex = value => value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
for (const name of [...selected].sort()) {
  process.stdout.write(`${name}\t${escapeRegex(name)}$\n`);
}
NODE
}

type_test_report_has_passing_test() {
  local report_path="$1"
  node - "$report_path" <<'NODE'
const fs = require('node:fs');
const result = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const passed = result.numPassedTests;
const failed = result.numFailedTests;
if (
  !Number.isSafeInteger(passed) ||
  passed < 1 ||
  !Number.isSafeInteger(failed) ||
  failed !== 0
) {
  console.error('The changed type-test file did not execute a passing Vitest type test.');
  process.exit(1);
}
NODE
}

run_pg_performance_index_unit() (
  local test_dir="$1"
  local relative_file="$2"
  local timeout_seconds="$3"
  local test_result="$4"
  local generated_config=''

  # The native config and its local runtime closure have already passed the
  # literal scanner before this trusted wrapper is created. Keep the wrapper
  # in the package root so its import resolves through that screened config,
  # then constrain Vitest discovery to the one admitted file.
  trap 'if [[ -n "$generated_config" ]]; then rm -f -- "$generated_config"; fi' EXIT
  if ! generated_config="$(mktemp "$test_dir/.pf4243-vitest.perf.config.XXXXXX.ts")"; then
    echo 'Unable to create trusted PostgreSQL Vitest config; failing closed.' >&2
    return 1
  fi
  if ! cat > "$generated_config" <<'EOF'
import nativeConfig from './vitest.perf.config.ts';

const nativeTest = nativeConfig.test ?? {};

export default {
  ...nativeConfig,
  test: {
    ...nativeTest,
    include: ['src/storage/performance-indexes/performance-indexes.test.ts'],
    exclude: nativeTest.exclude ?? [],
  },
};
EOF
  then
    echo 'Unable to write trusted PostgreSQL Vitest config; failing closed.' >&2
    return 1
  fi
  echo "Running the admitted PostgreSQL unit with a trusted generated config (screened native config; exact include): $(basename "$generated_config")"
  timeout --kill-after=30s "${timeout_seconds}s" \
    "${vitest_environment[@]}" pnpm --dir "$test_dir" exec vitest run \
      --config "$(basename "$generated_config")" \
      --reporter=dot --reporter=json --outputFile.json="$test_result" \
      "$relative_file"
)

run_memory_source_fence_pg_test() (
  local timeout_seconds="$1"
  local test_result="$2"
  local generated_config=''

  # The nested memory integration package is separately locked and is not part
  # of the installed root workspace. Its native config also runs a global setup
  # that compiles workers needing LibSQL/Upstash and downloads embedding models.
  # Run the one admitted suite from the installed packages/memory workspace
  # instead, with a trusted config that never loads PR-controlled config,
  # declares no global setup, resolves the suite's three workspace imports to
  # reviewed sources in this checkout, and constrains discovery to that file.
  trap 'if [[ -n "$generated_config" ]]; then rm -f -- "$generated_config"; fi' EXIT
  if [[ ! -f packages/memory/package.json || -L packages/memory/package.json ]]; then
    echo 'The PF-4233 memory PostgreSQL route requires packages/memory/package.json; failing closed.' >&2
    return 1
  fi
  if ! generated_config="$(mktemp packages/memory/.pf4233-vitest.memory-pg.config.XXXXXX.ts)"; then
    echo 'Unable to create trusted memory PostgreSQL Vitest config; failing closed.' >&2
    return 1
  fi
  if ! cat > "$generated_config" <<'EOF'
import { fileURLToPath } from 'node:url';

const fromMemoryPackage = (path: string) => fileURLToPath(new URL(path, import.meta.url));

export default {
  test: {
    environment: 'node',
    globals: true,
    testTimeout: 60000,
    hookTimeout: 30000,
    globalSetup: [],
    setupFiles: [],
    include: ['integration-tests/src/source-write-fence-pg.test.ts'],
  },
  resolve: {
    alias: [
      { find: /^@mastra\/memory$/, replacement: fromMemoryPackage('./src/index.ts') },
      { find: /^@mastra\/pg$/, replacement: fromMemoryPackage('../../stores/pg/src/index.ts') },
      { find: /^execa$/, replacement: fromMemoryPackage('../core/node_modules/execa') },
    ],
  },
};
EOF
  then
    echo 'Unable to write trusted memory PostgreSQL Vitest config; failing closed.' >&2
    return 1
  fi
  echo "Running the admitted PF-4233 memory PostgreSQL suite with a trusted generated config (no global setup; exact include): $(basename "$generated_config")"
  # DB_URL points the suite at the job's disposable pgvector service, which
  # also keeps its docker-compose fallback from running.
  timeout --kill-after=30s "${timeout_seconds}s" \
    env DB_URL=postgresql://postgres:postgres@127.0.0.1:5434/mastra \
      OPENAI_API_KEY= ANTHROPIC_API_KEY= GOOGLE_GENERATIVE_AI_API_KEY= \
    pnpm --dir packages/memory exec vitest run \
      --config "$(basename "$generated_config")" \
      --reporter=dot --reporter=json --outputFile.json="$test_result" \
      integration-tests/src/source-write-fence-pg.test.ts
)

test_status=0
while IFS= read -r file; do
  status=0
  test_dir=""
  test_workspace=""
  vitest_environment=()
  if [[ "$file" == packages/core/src/agent/__tests__/tool-approval.e2e.test.ts ]]; then
    # Never let this recorder-backed exception fall back from a missing replay
    # fixture to auto-recording against a provider.
    vitest_environment=(env LLM_TEST_MODE=replay)
  elif [[ "$file" == packages/core/src/agent/__tests__/supervisor-integration.test.ts ]]; then
    # The frozen provider subtree remains skipped even if the runner happens to
    # carry an ambient OpenAI credential.
    vitest_environment=(env OPENAI_API_KEY=)
  elif [[ "$file" == agent-sdks/claude/* || "$file" == agent-sdks/openai/* ]]; then
    # The same cleared provider keys as the whole-suite Agent SDK run.
    vitest_environment=(env OPENAI_API_KEY= ANTHROPIC_API_KEY= GOOGLE_GENERATIVE_AI_API_KEY=)
  elif is_pf3553_reviewed_server_test "$file"; then
    # Keep accidental hosted-runner provider credentials out of these exact
    # local Server suites even though the reviewed tests do not call providers.
    vitest_environment=(env OPENAI_API_KEY= ANTHROPIC_API_KEY= GOOGLE_GENERATIVE_AI_API_KEY=)
  fi
  search_dir="$(dirname "$file")"

  workspace_search_dir="$search_dir"
  while [[ "$workspace_search_dir" != "/" ]]; do
    if [[ "$workspace_search_dir" != "." && -f "$workspace_search_dir/package.json" && \
      "$workspace_search_dir" != */__fixtures__/* ]]; then
      test_workspace="$workspace_search_dir"
      break
    fi
    if [[ "$workspace_search_dir" == "." ]]; then
      break
    fi
    workspace_search_dir="$(dirname "$workspace_search_dir")"
  done

  while [[ "$search_dir" != "/" ]]; do
    if [[ -f "$search_dir/vitest.config.ts" || -f "$search_dir/vitest.config.mts" || \
      -f "$search_dir/vitest.config.js" || -f "$search_dir/vitest.config.mjs" || \
      -f "$search_dir/vitest.config.cjs" || -f "$search_dir/vite.config.ts" || \
      -f "$search_dir/vite.config.mts" || -f "$search_dir/vite.config.js" || \
      -f "$search_dir/vite.config.mjs" || -f "$search_dir/vite.config.cjs" ]]; then
      if [[ "$search_dir" == "." || -f "$search_dir/package.json" ]]; then
        test_dir="$search_dir"
        break
      fi
    fi
    if [[ "$search_dir" == "." ]]; then
      break
    fi
    search_dir="$(dirname "$search_dir")"
  done

  if [[ "$test_dir" == "." ]]; then
    test_dir=""
  fi

  vitest_config_args=()
  if [[ "$file" == "$PG_PERFORMANCE_INDEX_UNIT_TEST" ]]; then
    if [[ "$test_dir" != "stores/pg" || ! -f "$test_dir/vitest.perf.config.ts" ]]; then
      echo "The exact PostgreSQL performance-index unit route requires stores/pg/vitest.perf.config.ts; failing closed." >&2
      test_status=1
      continue
    fi
  fi

  if [[ "$file" == "$MEMORY_SOURCE_FENCE_PG_TEST" ]]; then
    if ! timeout_seconds="$(remaining_validation_seconds 900)"; then
      echo "Validation budget exhausted before $file; failing predictably before the workflow timeout." >&2
      test_status=124
      break
    fi
    echo "Running changed test file in full: $file"
    test_result="$(mktemp)"
    set +e
    run_memory_source_fence_pg_test "$timeout_seconds" "$test_result"
    status=$?
    if (( status == 0 )); then
      node - "$test_result" <<'NODE'
const fs = require('node:fs');
const result = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
if (!(result.numPassedTests >= 1) || result.numFailedTests !== 0) {
  console.error('The PF-4233 memory PostgreSQL suite did not record a passing run.');
  process.exit(1);
}
NODE
      status=$?
    fi
    set -e
    rm -f "$test_result"
    if (( status != 0 )); then
      test_status=$status
    fi
    continue
  fi

  if [[ "$file" == packages/core/src/agent/__tests__/agent-signals.test.ts ]]; then
    selected_tests="$(mktemp)"
    set +e
    select_changed_agent_signal_tests "$file" "$selected_tests"
    status=$?
    set -e
    if (( status != 0 )); then
      echo "Unable to select isolated Agent signal tests; failing closed." >&2
      rm -f "$selected_tests"
      test_status=$status
      continue
    fi

    while IFS=$'\t' read -r test_name test_pattern; do
      set +e
      run_isolated_vitest_case \
        "$test_workspace" "${file#"$test_workspace"/}" "$test_name" "$test_pattern"
      status=$?
      set -e
      if (( status != 0 )); then
        break
      fi
    done < "$selected_tests"
    rm -f "$selected_tests"
    if (( status != 0 )); then
      test_status=$status
    fi
    continue
  fi

  if [[ -n "$test_dir" ]]; then
    relative_file="${file#"$test_dir"/}"
    if [[ "$file" == *.test-d.ts ]]; then
      if ! timeout_seconds="$(remaining_validation_seconds 600)"; then
        echo "Validation budget exhausted before $file; failing predictably before the workflow timeout." >&2
        test_status=124
        break
      fi
      test_result="$(mktemp)"
      set +e
      timeout --kill-after=30s "${timeout_seconds}s" \
        pnpm --dir "$test_dir" exec vitest run --typecheck.only \
          --reporter=dot --reporter=json --outputFile.json="$test_result" "$relative_file"
      status=$?
      set -e
      if (( status == 0 )); then
        set +e
        type_test_report_has_passing_test "$test_result"
        status=$?
        set -e
      fi
      rm -f "$test_result"
    else
      if ! timeout_seconds="$(remaining_validation_seconds 900)"; then
        echo "Validation budget exhausted before $file; failing predictably before the workflow timeout." >&2
        test_status=124
        break
      fi
      echo "Running changed test file in full: $file"
      test_result="$(mktemp)"
      set +e
      if [[ "$file" == "$PG_PERFORMANCE_INDEX_UNIT_TEST" ]]; then
        run_pg_performance_index_unit "$test_dir" "$relative_file" "$timeout_seconds" "$test_result"
      else
        timeout --kill-after=30s "${timeout_seconds}s" \
          "${vitest_environment[@]}" pnpm --dir "$test_dir" exec vitest run \
            "${vitest_config_args[@]}" \
            --reporter=dot --reporter=json --outputFile.json="$test_result" \
            "$relative_file"
      fi
      status=$?
      set -e

      if (( status == 0 )); then
        set +e
        node - "$test_result" <<'NODE'
const fs = require('node:fs');
const result = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
if (result.numPassedTests < 1) {
  console.error('The changed test file did not execute a passing Vitest test.');
  process.exit(1);
}
NODE
        status=$?
        set -e
      fi
      rm -f "$test_result"
    fi
  elif [[ "$file" == *.test-d.ts ]]; then
    if ! timeout_seconds="$(remaining_validation_seconds 600)"; then
      echo "Validation budget exhausted before $file; failing predictably before the workflow timeout." >&2
      test_status=124
      break
    fi
    set +e
    vitest_command=(pnpm exec vitest)
    vitest_file="$file"
    if [[ -n "$test_workspace" ]]; then
      vitest_command=(pnpm --dir "$test_workspace" exec vitest)
      vitest_file="${file#"$test_workspace"/}"
    fi
    test_result="$(mktemp)"
    timeout --kill-after=30s "${timeout_seconds}s" \
      "${vitest_command[@]}" run --typecheck.only \
        --reporter=dot --reporter=json --outputFile.json="$test_result" "$vitest_file"
    status=$?
    set -e
    if (( status == 0 )); then
      set +e
      type_test_report_has_passing_test "$test_result"
      status=$?
      set -e
    fi
    rm -f "$test_result"
  else
    if ! timeout_seconds="$(remaining_validation_seconds 900)"; then
      echo "Validation budget exhausted before $file; failing predictably before the workflow timeout." >&2
      test_status=124
      break
    fi
    echo "Running changed test file in full: $file"
    test_result="$(mktemp)"
    set +e
    vitest_command=(pnpm exec vitest)
    vitest_file="$file"
    if [[ -n "$test_workspace" ]]; then
      vitest_command=(pnpm --dir "$test_workspace" exec vitest)
      vitest_file="${file#"$test_workspace"/}"
    fi
    timeout --kill-after=30s "${timeout_seconds}s" \
      "${vitest_environment[@]}" "${vitest_command[@]}" run \
        --reporter=dot --reporter=json --outputFile.json="$test_result" \
        "$vitest_file"
    status=$?
    set -e

    if (( status == 0 )); then
      set +e
      node - "$test_result" <<'NODE'
const fs = require('node:fs');
const result = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
if (result.numPassedTests < 1) {
  console.error('The changed test file did not execute a passing Vitest test.');
  process.exit(1);
}
NODE
      status=$?
      set -e
    fi

    rm -f "$test_result"
  fi

  if (( status != 0 )); then
    test_status=$status
  fi
done < "$changed_tests"

exit "$test_status"
