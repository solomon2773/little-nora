# Little Nora — Design Document

**Status:** Phase 0 + Phase 1 (scaffold, end-to-end wired)
**Document version:** 1.0
**Scope:** What is built today, how the pieces fit together, what slots in next, and why.

This document is the single canonical reference for Little Nora's design. It consolidates the README, the eight architecture documents, the rendered diagrams, and the actual Phase 0 + 1 implementation into one place. If anything in the codebase conflicts with this document, the codebase wins and this document needs an update.

---

## 1. Executive summary

Little Nora is an open-source, multi-tenant, enterprise-grade AI agent platform. One paragraph of what is built today:

> A Python agent core that classifies each request, routes it to a model from a registry (local Ollama or cloud), and streams typed events back through a FastAPI WebSocket. Every request runs in a Postgres session bound to the caller's `tenant_id` via row-level security. JWT auth happens at the edge, OPA evaluates each action, DLP scans payloads, and a hash-chained audit log captures the result. A Rust CLI and a Next.js dashboard talk to the same public API, with no special access. Docker Compose brings up Postgres, OPA, Ollama, and the API; the schema migration is idempotent and seeds a dev tenant + user.

The architecture is roughly 80% complete on paper. The product is roughly 30% complete in shipped surface area. The pieces that exist today have stable interfaces so that the missing pieces (ACL-aware retrieval, workflow execution, vetted MCP connectors, voice, eval dashboard) slot in without rewrites.

### 1.1 Design pillars

1. **Multi-tenancy is database-enforced, not application-enforced.** Every tenant-scoped table has `tenant_id` and an RLS policy. The application sets `current_setting('app.tenant_id')` per session; Postgres filters. "Secure" vs "provably secure."
2. **The brain is three tiers.** Classifier → Policy → Executor, each behind a Protocol. Phase 1 ships rule-based classifier + simple routing policy + solo executor with cascade fallback. KNN classifier, council/race/verify modes, and learned policies slot in behind the same shapes.
3. **The agent loop is a generator of typed events.** REST, WebSocket, CLI, and dashboard all consume the same `LoopEvent` stream. New event types are additive.
4. **The security pipeline is a series of independent gates.** request-ID → auth → OPA → DLP → handler → audit. Each gate is a middleware or dependency; failure modes are explicit.
5. **The audit log is hash-chained.** Modifying any historical entry invalidates every entry after it. Daily head publishing (Phase 10) makes this externally verifiable.
6. **Languages match the workload.** Python for the agent core, API, and workers (iteration speed + ML ecosystem). Rust for the CLI today, and for hot paths later via PyO3/maturin. TypeScript for the dashboard. Go only if/when a K8s operator is needed.
7. **Protocols are settled.** MCP for tools, A2A for peer agents. Both directions — Nora as client and as server.

### 1.2 Non-goals (today)

- Custom inference runtime. We call Ollama or OpenAI-compatible endpoints.
- Custom auth provider. JWT for now; OIDC/SAML/SCIM in Phase 9.
- Vector store rewrite. Postgres + `pgvector` when retrieval shows up; we are not building a new vector DB.
- "Best framework." We are building a product, not a framework. LangChain/AutoGen/CrewAI compete in a market we are not entering.
- Mobile clients in v0.

---

## 2. System overview

### 2.1 The boxes and arrows

```
                     ┌────────────────────────────────────────┐
                     │            User-facing surfaces        │
                     │                                        │
                     │   Next.js dashboard      Rust CLI      │
                     │   (frontend/apps/user)   (nora-cli)    │
                     └────────────┬───────────────┬───────────┘
                                  │ REST + WS     │ REST + WS
                                  ▼               ▼
                     ┌────────────────────────────────────────┐
                     │           nora_api (FastAPI)           │
                     │                                        │
                     │ CORS → RequestID → AuditMiddleware     │
                     │ Routes:                                │
                     │   /v1/health   /v1/auth                │
                     │   /v1/conversations                    │
                     │   /ws/conversations/{id}               │
                     │                                        │
                     │ Per-route deps: HTTPBearer → JWT →     │
                     │   OPA → DLP → handler → record_audit   │
                     └────────────┬───────────────────────────┘
                                  │
                ┌─────────────────┼─────────────────────┐
                ▼                 ▼                     ▼
     ┌─────────────────┐  ┌──────────────┐  ┌──────────────────┐
     │  nora_core      │  │  Postgres 16 │  │  OPA sidecar     │
     │                 │  │              │  │                  │
     │  agent_loop  →  │  │  RLS on      │  │  policies/       │
     │  classifier  →  │  │  every       │  │   nora.rego      │
     │  policy      →  │  │  tenant      │  │  fail-closed in  │
     │  executor    →  │  │  table       │  │  prod, allow-all │
     │  registry       │  │              │  │  in dev          │
     └────────┬────────┘  └──────────────┘  └──────────────────┘
              │
              ▼
     ┌─────────────────┐
     │  Ollama         │  ← Phase 1 default; OpenAI-compatible
     │  (local LLM)    │     endpoint clients alongside.
     └─────────────────┘
```

### 2.2 Per-request life cycle (WebSocket chat turn)

1. **Client connects** to `/ws/conversations/{conv_id}?token=<JWT>` (Rust CLI or Next.js dashboard).
2. **Server validates JWT** before `accept()` — invalid tokens get `1008 POLICY_VIOLATION` without a connection.
3. **Conversation is verified** under tenant-scoped session; RLS filters mismatched tenants.
4. **Client sends** `{"type":"user_message","content":"…"}`.
5. **History is loaded** from `steps` table (per-conversation, ordered by `seq`).
6. **The user turn is persisted** as a `Step` row before the model is called.
7. **`agent_loop` runs:**
   - `classifier.classify(messages)` → `ClassifierOutput` → emit `ClassifiedEvent`.
   - `policy.decide(classification)` → `RoutingDecision` → emit `RoutedEvent`.
   - Emit `TurnStartedEvent(model=...)`.
   - `executor.execute(messages, decision)` yields chunks; each `chunk.delta_text` is wrapped as `TokenEvent`.
   - Emit `TurnCompleteEvent(usage=...)`.
8. **Each event** is serialized to JSON and sent to the WebSocket.
9. **The assistant turn is persisted** with model + token counts.
10. **AuditMiddleware** records the request as an audit entry with the hash-chained envelope.

The same loop is used by REST (one-shot, returns final response) and by future channels (Slack, Discord, Telegram).

---

## 3. Repository layout

The repository is a three-language workspace: Python via `uv`, Rust via Cargo, TypeScript via pnpm. Each language is in a clear, dedicated place; nobody is asked to context-switch within a single file. Languages meet at process boundaries (HTTP, IPC, Python C extension), never inside files.

```
little-nora/
├── pyproject.toml                Python workspace root
├── Cargo.toml                    Rust workspace root
├── package.json                  TypeScript workspace root (frontend)
├── docker-compose.yml            postgres · opa · ollama · api
├── Makefile                      operator surface (`make help`)
├── DESIGN.md                     this document
│
├── nora_core/                    Python — agent loop, brain, providers, protocols
│   └── nora_core/
│       ├── messages.py           Message · Chunk · ClassifierOutput · RoutingDecision · Usage
│       ├── loop.py               agent_loop generator + typed LoopEvent classes
│       ├── brain/
│       │   ├── classifier.py     Tier 1 — rule-based; KNN later
│       │   ├── policy.py         Tier 2 — privacy → caps → complexity → cost
│       │   ├── executor.py       Tier 3 — solo mode; cascade fallback
│       │   └── registry.py       ModelEntry + ModelRegistry
│       └── providers/            OpenAI-compatible + native Ollama clients
│
├── nora_api/                     Python — FastAPI app
│   └── nora_api/
│       ├── main.py               create_app() factory + middleware order
│       ├── config.py             pydantic-settings, NORA_ prefix
│       ├── db/
│       │   ├── engine.py         tenant_scoped_session() context manager
│       │   └── models.py         SQLAlchemy 2.0 models + RLS-aware sessions
│       ├── auth/
│       │   ├── jwt.py            encode/decode access tokens
│       │   └── principal.py      Principal (id, tenant_id, roles, type)
│       ├── middleware/
│       │   ├── request_id.py     correlation id (X-Request-ID)
│       │   ├── audit.py          AuditMiddleware + record_audit()
│       │   ├── opa.py            OPAClient.evaluate()
│       │   └── dlp.py            DLPScanner protocol + regex implementation
│       ├── api/
│       │   ├── health.py         /v1/health/* — liveness, readiness
│       │   ├── auth.py           /v1/auth/login, /v1/auth/me
│       │   ├── conversations.py  /v1/conversations CRUD
│       │   └── ws.py             /ws/conversations/{conv_id}
│       ├── brain_factory.py      builds classifier+policy+executor for the app
│       └── migrate.py            `nora-migrate` console script
│
├── crates/
│   └── nora-cli/                 Rust 1.85+ — `nora` single binary
│       └── src/main.rs           login · whoami · chat (interactive + one-shot)
│
├── frontend/apps/user/           Next.js 15 — end-user dashboard
│   └── src/
│       ├── app/
│       │   ├── layout.tsx        Fraunces · Bricolage · JetBrains Mono
│       │   ├── login/            editorial asymmetric login
│       │   └── chat/             streaming WebSocket chat UI (page.tsx)
│       └── lib/
│           ├── api.ts            typed REST client (generated from OpenAPI)
│           └── auth.ts           zustand auth store
│
├── policies/
│   └── nora.rego                 OPA policy (Phase 1 dev defaults; package nora.authz)
│
├── infra/
│   └── sql/
│       └── 001_schema.sql        multi-tenant schema · RLS policies · seed data
│
├── docker/
│   └── Dockerfile.api            multi-stage build for the API
│
├── scripts/
│   └── gen-openapi.sh            emit OpenAPI spec for client codegen
│
└── docs/
    ├── openapi.json              generated spec (commit to lock client contracts)
    ├── build_plan.md             original phased build plan
    ├── multi_llm_architecture.md three-tier brain, modes, escalation
    ├── memory_architecture.md    layered memory + temporal KG
    ├── self_improvement_architecture.md   two flywheels
    ├── enterprise_architecture.md         multi-tenant, OPA, DLP, audit, KMS
    ├── api_and_dashboard.md      REST + WS surface + dashboards
    ├── protocols.md              MCP and A2A, both directions
    ├── language_choice.md        Python primary + Rust at the edges
    ├── competitive_summary.md    honest gap analysis
    └── diagrams_*/               rendered architecture diagrams (35+)
```

---

## 4. The three-tier brain

### 4.1 Why three tiers

A monolithic "model = `gpt-4o`" decision is a bug. A real router needs three independent choices:

1. **What is this request?** (classification — task class, capability needs, complexity, privacy)
2. **Where should it run?** (policy — given the classification, which model and what mode)
3. **How is it executed?** (executor — call the chosen model, handle streaming, fall back on failure)

Each tier is a `Protocol` with a single async method. Each is independently swappable. Phase 1 ships the cheapest correct implementation of all three; later phases replace them without touching the agent loop.

### 4.2 Tier 1 — Classifier (`nora_core/brain/classifier.py`)

**Protocol:**

```python
class Classifier(Protocol):
    async def classify(self, messages: list[Message]) -> ClassifierOutput: ...
```

**Output shape:**

```python
class ClassifierOutput:
    task_class: TaskClass          # CHAT, CODE, REASONING, LONG_DOC
    required_capabilities: set[str] # {"chat","code","long_context","vision",…}
    complexity: int                 # 1–5
    confidence: float               # 0.0–1.0
    privacy_sensitive: bool
    estimated_input_tokens: int
    rationale: str
```

**Phase 1 implementation: `RuleBasedClassifier`.**

- Looks at the most recent user turn (earlier turns inform context but classification reflects current intent).
- Four regexes scan content:
  - `_CODE_HINTS` — code/function/class/bug/error/stacktrace/refactor/deploy/build/compile/test/debug/merge/PR
  - `_REASONING_HINTS` — prove/analyze/compare/evaluate/design/architect/trade-off/explain-why/step-by-step
  - `_LONG_DOC_HINTS` — summarize/abstract/tldr/extract from
  - `_PRIVACY_PATTERNS` — SSN, credit-card-like 16-digit, password, api_key, secret, social security, ssh paths, "private"
- Token estimate is `sum(len(msg.content)) // 4` — coarse but fine for routing.
- Complexity escalates with hints and length (>500 chars implies ≥3; <30 chars resets to 1).
- Confidence is fixed at `0.7` because rules are deterministic but not infallible.

**Phase 5+ replacement:** KNN classifier over labeled exemplars (~30ms vs the rule-based ~1ms). Same output shape.

**Phase 8+ replacement:** fine-tuned 1B model trained on accumulated trajectories. Same output shape.

The protocol stays the same across all three. Nothing downstream needs to change to upgrade.

### 4.3 Tier 2 — RoutingPolicy (`nora_core/brain/policy.py`)

**Protocol:**

```python
class RoutingPolicy(Protocol):
    async def decide(
        self,
        classification: ClassifierOutput,
        *,
        user_pref: Literal["local_only", "best_quality", "balanced"] = "balanced",
    ) -> RoutingDecision: ...
```

**Output shape:**

```python
class RoutingDecision:
    mode: RoutingMode            # SOLO, VERIFY, RACE, COUNCIL
    primary_model: str           # registry id
    fallback_chain: list[str]    # ordered registry ids
    escalation_budget: int       # how many fallbacks the executor may try
    reason: str
```

**Phase 1 implementation: `SimpleRoutingPolicy`.**

The filter chain is `privacy → capabilities → complexity → cost`:

1. **Capabilities gate.** `registry.matching(classification.required_capabilities)` returns the subset whose `capabilities` superset the classification's requirements.
2. **Privacy gate.** If the request is privacy-sensitive *or* the user explicitly asked for `local_only`, drop every cloud candidate. If nothing remains, raise — better to fail loudly than to leak.
3. **Complexity routing.** For `complexity ≥ 4` (and not `local_only`), prefer cloud (more capable). Otherwise prefer local (cheaper, faster, more private). If the preferred tier is empty, fall through to the full set.
4. **Latency sort.** Within the primary pool, sort by `avg_latency_ms_p50`. Pick the head.
5. **Fallback chain.** Take everything else matching the capability set, push cloud first (escalation path) then local, cap at three. The executor walks this on failure.
6. **Escalation budget.** `2` if `complexity ≥ 3`, else `1`. Caps the cascade.

Mode is always `SOLO` in Phase 1. `VERIFY` (run twice, compare), `RACE` (run N in parallel, take first to finish), and `COUNCIL` (multiple opinions + judge) hook in later — the `RoutingMode` enum is already in the wire shape.

### 4.4 Tier 3 — Executor (`nora_core/brain/executor.py`)

**Protocol:**

```python
class Executor(Protocol):
    async def execute(
        self,
        messages: list[Message],
        decision: RoutingDecision,
    ) -> AsyncIterator[Chunk]: ...
```

**Chunk shape:**

```python
class Chunk:
    delta_text: str | None
    usage: Usage | None      # only on the final chunk
    finish_reason: str | None
```

Phase 1 ships `SoloExecutor` with cascade fallback: call `primary_model` first; if the provider errors, walk `fallback_chain` up to `escalation_budget`. Stream chunks through unchanged.

Future modes (verify/race/council) implement the same protocol; the loop never knows the difference.

### 4.5 Model registry (`nora_core/brain/registry.py`)

The registry is the policy's universe. Each entry captures what a model can do and what it costs.

```python
class ModelEntry:
    id: str                          # "ollama/llama3.2:3b"
    provider: str                    # "ollama" | "openai" | …
    tier: Literal["local", "cloud"]
    capabilities: set[str]           # {"chat","code","long_context","vision",…}
    context_window: int
    avg_latency_ms_p50: int
    cost_per_input_token_usd: float
    cost_per_output_token_usd: float
```

Loaded at app startup by `brain_factory.build_brain()` with Ollama defaults (`llama3.2:3b`) and a stub cloud entry that's disabled in dev.

---

## 5. Agent loop and event model (`nora_core/loop.py`)

`agent_loop` is one short async generator. Its value is in what it doesn't do: no state, no persistence, no transport. State lives with the caller; persistence is the API layer's job; transport is REST or WebSocket.

```python
async def agent_loop(
    messages: list[Message],
    *,
    classifier: Classifier,
    policy: RoutingPolicy,
    executor: Executor,
) -> AsyncIterator[LoopEvent]:
    try:
        classification = await classifier.classify(messages)
        yield ClassifiedEvent(classification=classification)

        decision = await policy.decide(classification)
        yield RoutedEvent(decision=decision)

        yield TurnStartedEvent(model=decision.primary_model)

        usage: Usage | None = None
        async for chunk in executor.execute(messages, decision):
            if chunk.delta_text:
                yield TokenEvent(delta=chunk.delta_text)
            if chunk.usage is not None:
                usage = chunk.usage
            if chunk.finish_reason is not None:
                break

        yield TurnCompleteEvent(usage=usage)
    except Exception as e:
        log.exception("agent_loop.error")
        yield ErrorEvent(code=type(e).__name__, message=str(e), recoverable=False)
```

### 5.1 Event types

All events inherit from `LoopEvent` (Pydantic `BaseModel` with `extra="forbid"`):

| Event | When | Carries |
|---|---|---|
| `ClassifiedEvent` | After classification | `classification: ClassifierOutput` |
| `RoutedEvent` | After policy decides | `decision: RoutingDecision` |
| `TurnStartedEvent` | Before first token | `model: str` |
| `TokenEvent` | Per delta | `delta: str` |
| `TurnCompleteEvent` | After last chunk | `usage: Usage \| None` |
| `ErrorEvent` | On exception | `code: str`, `message: str`, `recoverable: bool` |

Future events (`ToolCallEvent`, `ToolResultEvent`, `SubagentDeferredEvent`, `EscalationEvent`) are added by subclassing `LoopEvent`; the wire shape is open by `type` discriminator.

### 5.2 Why a generator

- The loop yields events as they occur — the WebSocket pumps each one to the client immediately. No buffering, no batching, no pull semantics.
- REST one-shot collects events and returns the final response; the same loop is reused.
- Trajectory logging (Phase 5+) is a `tee` consumer: every event written to durable storage for the autoresearch flywheel.
- Tests assert sequences of events without mocking transports.

---

## 6. API surface

The OpenAPI 3.1 spec is canonical and lives at `/.well-known/openapi.json`. Client SDKs (Next.js dashboard, Rust CLI, future Python SDK) are generated from it. Today's surface:

### 6.1 Health (`/v1/health/*`) — unauthenticated

| Method | Path | Purpose |
|---|---|---|
| GET | `/v1/health/live` | Liveness — process is up |
| GET | `/v1/health/ready` | Readiness — deps reachable |
| GET | `/v1/health` | Combined |

Each returns `{ status: "ok" }`. Audit-skipped (`SKIP_PATHS`).

### 6.2 Auth (`/v1/auth/*`)

| Method | Path | Auth | Body | Response |
|---|---|---|---|---|
| POST | `/v1/auth/login` | none | `LoginRequest(email, password, tenant_slug)` | `LoginResponse(access_token, expires_in)` |
| GET | `/v1/auth/me` | bearer | — | `MeResponse(id, tenant_id, email, display_name, roles)` |

`/v1/auth/login` resolves email + password against the `users` table in *platform scope* (we don't yet know the tenant). Once authenticated, every subsequent request runs in *tenant scope* set from the JWT.

`tenant_slug` defaults to `"dev"` so the dashboard's local login form works out of the box. Production deployments override this.

### 6.3 Conversations (`/v1/conversations`)

All endpoints require `HTTPBearer`.

| Method | Path | Purpose |
|---|---|---|
| GET | `/v1/conversations?workspace_id=&limit=` | List (default 20, max 100) |
| POST | `/v1/conversations` | Create — body `ConversationCreate(workspace_id?, title?, extra)` |
| GET | `/v1/conversations/{conv_id}` | Fetch one |
| GET | `/v1/conversations/{conv_id}/steps` | List steps (ordered by seq) |
| POST | `/v1/conversations/{conv_id}/close` | Close — sets `status='closed', closed_at=now()` |

Schemas (Pydantic, used as request and response bodies, regenerated as TypeScript via the OpenAPI emitter):

```python
class ConversationOut:
    id: UUID
    workspace_id: UUID
    user_id: UUID
    title: str | None
    status: str
    created_at: datetime
    closed_at: datetime | None

class StepOut:
    seq: int
    role: str
    message: dict             # raw Message JSON
    model: str | None
    classification: str | None
    input_tokens: int
    output_tokens: int
    created_at: datetime
```

### 6.4 WebSocket (`/ws/conversations/{conv_id}`)

Inbound and outbound frames are JSON. There is no REST prefix on the WS router.

**Auth:** JWT via `?token=…` query param. Validated before `accept()` so unauthenticated peers never get a 101.

**Inbound:**

```json
{ "type": "user_message", "content": "…" }
{ "type": "ping" }
```

**Outbound:**

The same `LoopEvent` wire shapes as the agent loop, plus:

```json
{ "type": "pong" }
{ "type": "error", "code": "BAD_JSON" | "EMPTY_CONTENT" | "UNKNOWN_TYPE", "message": "…", "recoverable": false }
```

**Error code semantics:**

| Code | Cause |
|---|---|
| `BAD_JSON` | inbound frame is not valid JSON |
| `EMPTY_CONTENT` | `user_message` with no non-whitespace content |
| `UNKNOWN_TYPE` | `type` is not `user_message` or `ping` |
| (loop errors) | propagated as `ErrorEvent` from the loop — `code` is the exception class name |

Close codes: `1008 POLICY_VIOLATION` on JWT failure or conversation-not-accessible.

---

## 7. Multi-tenancy

### 7.1 The model

Three nested scopes:

- **Platform** — the operator. Sets `app.platform_scope = 'true'` to bypass RLS. Used for tenant creation, cross-tenant analytics, the chain verifier.
- **Tenant** — the customer. `tenant_id` in JWT; set as `app.tenant_id` on every request session.
- **Workspace** — a unit inside a tenant. Just a row, no GUC; queries filter by `workspace_id`.

### 7.2 Row-level security

Every tenant-scoped table has:

```sql
ALTER TABLE foo ENABLE ROW LEVEL SECURITY;

CREATE POLICY foo_tenant_iso ON foo
    USING (
        current_setting('app.platform_scope', true) = 'true'
        OR tenant_id = current_setting('app.tenant_id', true)::uuid
    );
```

Tables with RLS today: `workspaces`, `users`, `conversations`, `steps`, `audit_log`. The `tenants` table itself is platform-scoped (which tenant am I in? — answered by the JWT, not by a query against `tenants`).

Audit log adds one more rule:

```sql
OR tenant_id IS NULL  -- platform-level events visible to all (read-only)
```

so tenants can see system-level events that don't pertain to a specific tenant.

### 7.3 `tenant_scoped_session()`

`nora_api/db/engine.py` exposes an async context manager:

```python
async with tenant_scoped_session(principal.tenant_id) as session:
    # Inside this block, every query is automatically tenant-filtered by RLS.
    # The session SETs app.tenant_id from the GUC, then unsets on exit.
    ...
```

The middleware layer never touches the database directly; handlers always go through this context manager. There is no `unsafe_session()`; platform operations are explicit (`platform_scoped_session()`) and audit-logged.

### 7.4 Why RLS and not application-layer filters

Application-layer filters require every query author to remember `WHERE tenant_id = …`. Forget once and a tenant sees another tenant's data. RLS makes it impossible: Postgres rejects the row before the application sees it. The cost is a few extra SET LOCALs per request. The benefit is "provably secure" instead of "secure if every developer is careful."

---

## 8. Security pipeline

Middleware order (outermost first; added in this order in `nora_api/main.py`):

1. **CORS** (`s.cors_origins` from settings; defaults to `http://localhost:3000`).
2. **RequestIDMiddleware** — generates or accepts `X-Request-ID`; stored on `request.state.request_id`.
3. **AuditMiddleware** — wraps every non-skipped request.

Per-route dependencies (run inside the routes, not as middleware, because they need typed access to body/params):

4. **`HTTPBearer`** — extracts `Authorization: Bearer <token>`.
5. **`decode_access_token(token)`** — JWT decode + signature check; populates `Principal`.
6. **OPA evaluation** — `OPAClient.evaluate(action, resource, principal, context)`. Allow-all in dev; fail-closed in prod (`NORA_OPA_URL` unset → bypass; set → enforce).
7. **DLP scan** — inbound request body scanned for sensitive patterns; outbound responses scanned for leakage.
8. **Handler runs.**
9. **AuditMiddleware** records the envelope on the way out.

### 8.1 JWT (`nora_api/auth/jwt.py`)

- HS256 with `NORA_JWT_SECRET` (dev default; **MUST change for prod**).
- Claims: `sub` (user id), `tenant_id`, `roles`, `type`, `iat`, `exp`.
- Decoded into `Principal(id, tenant_id, roles, type, email, display_name)`.

### 8.2 OPA (`nora_api/middleware/opa.py` + `policies/nora.rego`)

Input contract:

```json
{
  "action":   "conversation.create",
  "resource": { "path": "...", "method": "...", "tenant_id": "..." },
  "principal":{ "id": "...", "tenant_id": "...", "roles": [...], "type": "..." },
  "context":  { "request_id": "...", "ip": "..." }
}
```

Output:

```json
{ "allow": true|false, "reason": "..." }
```

The Phase 1 Rego (`package nora.authz`) is intentionally permissive:

- `tenant_admin` and `workspace_admin` roles → allowed.
- Any authenticated principal → allowed for `conversation.{list,read,create,message,close}`.
- Health and auth paths → allowed.
- Default → `{ "allow": false, "reason": "no rule matched" }`.

Phase 9 layers full RBAC on top without code changes — Rego hot-reloads in OPA.

### 8.3 DLP (`nora_api/middleware/dlp.py`)

Protocol:

```python
class DLPScanner(Protocol):
    async def scan(self, text: str) -> DLPResult: ...

class DLPResult:
    findings: list[Finding]      # {pattern, span, severity}
    redacted: str                # text with redactions applied
    block: bool                  # severity reaches block threshold
```

Phase 1 implementation: regex-based — SSN, credit cards, AWS keys, API keys, password markers. Phase 11 swaps in Microsoft Presidio behind the same protocol.

### 8.4 Audit (`nora_api/middleware/audit.py`)

`AuditMiddleware` logs every non-skipped request as a request-envelope entry:

```python
{
  "tenant_id":    "uuid|null",
  "actor_id":     "uuid|null",
  "actor_type":   "user|service|platform",
  "action":       "http.post" | overridden by `request.state.authz_action`,
  "resource_type":"http_request",
  "resource_id":  "/v1/conversations",
  "outcome":      "allow|deny|error",
  "details":      { "method": "POST", "status": 201, "latency_ms": 142 },
  "request_id":   "..."
}
```

Skip-paths (no audit noise without value): `/v1/health`, `/v1/health/live`, `/v1/health/ready`, `/.well-known/openapi.json`, `/openapi.json`, `/docs`, `/redoc`.

Handlers that touch sensitive data emit additional fine-grained audit entries via `record_audit(...)` directly (e.g., `memory.read`, `model.call`).

**Failure handling:** audit failures must not break requests but must be observable. The middleware catches everything and logs at `exception` level — visible to operators, invisible to users.

---

## 9. Hash-chained audit log

The audit log is the system's source of truth for "what happened." It is append-only and tamper-evident.

### 9.1 The chain

Each entry's `hash` is:

```
SHA-256( prev_hash || 0x00 || canonical_json(entry) )
```

Canonical JSON uses sorted keys, no whitespace, `default=str` for non-JSON-native types. The seed `audit_chain_seed` is config; production deployments set it to a known constant per tenant chain (or per-tenant from KMS) and publish daily.

```python
def _compute_hash(prev_hash: str, entry: dict[str, Any]) -> str:
    h = hashlib.sha256()
    h.update(prev_hash.encode())
    h.update(b"\x00")
    h.update(_canonical(entry).encode())
    return h.hexdigest()
```

Each tenant has its own chain (filtered by `tenant_id`); the platform has another (`tenant_id IS NULL`). Tampering with any historical entry invalidates every entry after it.

### 9.2 `record_audit()`

Called from middleware and from handlers. Reads the previous entry's hash for the appropriate chain (tenant or platform), computes the new hash, inserts. **Caller commits.** This is deliberate: audit entries are part of the same transaction as the operation they describe, so a rolled-back request doesn't leave a phantom audit entry.

### 9.3 `verify_chain()`

Walks a chain in order. For each row:

1. `row.prev_hash` must equal the expected previous hash.
2. Recomputed hash from `row.prev_hash` and the entry data must equal `row.hash`.

Returns `{ valid, checked_count, bad_entry_id, head_hash }`.

Called by:
- The dashboard's audit explorer (Phase 7+) — verifies on read.
- The periodic chain verifier service (Phase 10) — verifies once per hour per tenant, alerts on mismatch.

### 9.4 Stores and consumers (per the audit chain diagram)

```
                   ┌──────────────────────────┐
                   │  audit sources           │
                   │  (auth, authz, data ops, │
                   │   model calls, tools,    │
                   │   admin)                 │
                   └────────────┬─────────────┘
                                ▼
                   ┌──────────────────────────┐
                   │  Audit Service            │
                   │  • schema validation      │
                   │  • hash-chain entry       │
                   │  • optional HSM sign      │
                   └────────────┬─────────────┘
                                ▼
                   ┌──────────────────────────┐
                   │  Audit Stores             │
                   │                           │
                   │  PostgreSQL audit_log    │
                   │  ───────────────────────  │
                   │  • restricted access      │
                   │  • RLS-protected          │
                   │                           │
                   │  S3 + Object Lock         │
                   │  ───────────────────────  │
                   │  • KMS-encrypted          │
                   │  • 7y retention default   │
                   │                           │
                   │  Daily head publish       │
                   │  ───────────────────────  │
                   │  • external store         │
                   │  • tamper detection       │
                   └────────────┬─────────────┘
                                ▼
                   ┌──────────────────────────┐
                   │  Consumers                │
                   │  • chain verifier         │
                   │  • SIEM stream (Splunk,   │
                   │    Datadog, Sentinel, ELK)│
                   │  • tenant auditor export  │
                   └──────────────────────────┘
```

Phase 1 only has the Postgres store. S3 + Object Lock and the daily head publisher are Phase 10.

---

## 10. Data model

The Phase 0 + 1 schema lives in `infra/sql/001_schema.sql`. It is idempotent (`IF NOT EXISTS` everywhere; `DO $$ ... $$` for policies). Real production uses Alembic on top of this baseline.

### 10.1 Tables

```
tenants          (id, slug, name, created_at, deleted_at)
workspaces       (id, tenant_id, name, created_at)               [RLS]
users            (id, tenant_id, email, display_name,            [RLS]
                  password_hash, roles JSONB,
                  created_at, deleted_at)
                 UNIQUE (tenant_id, email)

conversations    (id, tenant_id, workspace_id, user_id,          [RLS]
                  title, status, extra JSONB,
                  created_at, closed_at)

steps            (id BIGSERIAL, tenant_id, conversation_id,      [RLS]
                  seq, role, message JSONB,
                  model, classification,
                  input_tokens, output_tokens, created_at)
                 UNIQUE (conversation_id, seq)

audit_log        (id BIGSERIAL, tenant_id NULL,                  [RLS]
                  timestamp, actor_id, actor_type,
                  action, resource_type, resource_id,
                  outcome, details JSONB, request_id,
                  prev_hash, hash)
```

### 10.2 Indexes

- `*_tenant_idx` on every RLS table.
- `conversations_user_idx`, `conversations_workspace_idx`.
- `steps_conv_idx`.
- `audit_action_idx`, `audit_actor_idx`, `audit_timestamp_idx DESC`.

### 10.3 Seed data

A dev tenant, workspace, and user are inserted on first migrate:

- Tenant: `00000000-0000-0000-0000-000000000001` slug `dev`.
- Workspace: `00000000-0000-0000-0000-000000000002` named `Default`.
- User: `alice@example.com` / `password` (bcrypt rounds=4 — fast dev startup; production uses 12+) with roles `[workspace_admin, tenant_admin]`.

### 10.4 What's not modeled yet (deliberately)

- **Memory KG** — Phase 4. Stable interface (`MemoryBackend` protocol) is already designed; will be implemented over Postgres + pgvector with temporal validity windows.
- **Skills** — Phase 5. Markdown files in a versioned bundle; hybrid retrieval against memory.
- **Tasks** — async resource for long-running operations; foundation for the workflow execution layer.
- **Trajectories** — durable record of every loop run, for the autoresearch flywheel.
- **Costs** — token-and-dollar ledger per (tenant, conversation, model).

Each of these is a sibling table or pair of tables; none requires changes to what's there.

---

## 11. Frontend dashboard

### 11.1 Stack

- **Next.js 15** (App Router) — chosen over Remix/Astro because the App Router model maps cleanly to per-route auth gates and our Server Component path is shallow today.
- **TypeScript** — generated types come from the OpenAPI spec.
- **Tailwind** + **shadcn**-flavored primitives.
- **Zustand** for the auth store (lighter than Redux, no provider boilerplate).
- **Fraunces** (display serif), **Bricolage Grotesque** (UI sans), **JetBrains Mono** (mono). Warm-neutral dark theme; amber accent.

### 11.2 Pages

- `/login` — email + password + tenant slug (defaulted to `dev`). On success, JWT is stored in zustand + `localStorage` and the user is bounced to `/chat`.
- `/chat` — the main surface. See below.

### 11.3 Chat page (`frontend/apps/user/src/app/chat/page.tsx`)

Three responsibilities:

1. **Authentication gate.** On mount, hydrate auth from `localStorage`. If no token after a tick, redirect to `/login`.
2. **Conversation bootstrap.** Once we have a token, POST `/v1/conversations` to create a new conversation (the dashboard starts a fresh one per session; persistence comes from the API). If creation fails, bounce to `/login` — almost certainly auth.
3. **WebSocket session.** Open `chatWebSocketUrl(conv.id, token)`. Handle five inbound event types:
   - `routed` — attach the routing decision to the pending assistant bubble.
   - `token` — append `delta` to the bubble's text.
   - `turn_complete` — mark not pending; attach usage.
   - `error` — mark not pending; show error.
   - default — ignore.

Bubble rendering:

- User bubbles: simple two-column with a small monospace `you` label.
- Assistant bubbles: monospace `nora` label; routing pill shows `primary_model · mode`; the in-flight bubble has a CSS `stream-caret` blinking cursor; usage tokens appear after `turn_complete`; errors render in a tinted block.

Composer:

- Textarea with Enter-to-send, Shift+Enter for newline.
- Disabled while disconnected; placeholder swaps to "Connecting…".

### 11.4 What the dashboard does *not* do yet

Per the design docs: workspace admin, governance/audit explorer, cost ledger, eval dashboards. These are separate apps under `frontend/apps/{workspace,governance}` (not in Phase 0+1).

---

## 12. CLI (`crates/nora-cli`)

A single static binary, ~400 lines of Rust. The CLI is a plain HTTP/WS client of the public API — no special access, no embedded secrets, no shared types beyond the JSON wire format.

### 12.1 Commands

```
nora login   [--email <e>] [--tenant <slug>]   # prompts password
nora whoami                                    # uses stored creds
nora chat    [--conversation <uuid>] [<msg>]   # one-shot or interactive
```

### 12.2 Credentials

Stored at `~/.nora/credentials` as JSON: `{ api, token, email, display_name, tenant_id }`. Best-effort `chmod 0600` on Unix. No keyring integration yet; trade-off accepted for v0.

### 12.3 Chat flow

- If `--conversation` not supplied, POSTs `/v1/conversations` to create one.
- Builds the WS URL: scheme transform (`http`→`ws`, `https`→`wss`), path `/ws/conversations/{conv_id}`, query `?token=<jwt>`.
- One-shot: send the message, run one turn, exit.
- Interactive: read lines from stdin, send each, render the turn. `exit` or `quit` to leave.

Rendering uses `colored`:

- `→ <model> (<mode>)` on `routed`.
- `✱ ` prefix once on first token; print deltas as they arrive.
- `✓ in: <n> · out: <m>` summary on `turn_complete`.
- `✗ <code> <message>` on `error`.

### 12.4 Why Rust, why now

Per `language_choice.md`: ops people install CLIs in jump boxes, Docker images, Lambda functions. Python CLIs are notoriously fragile (version mismatches, virtualenv leakage). A 5MB single binary is worth the ~2000 lines of Rust. It also gives the team a low-risk Rust surface to learn on before the larger committal (audit verifier, PyO3 hot paths) lands.

---

## 13. Protocols — MCP and A2A

Phase 1 does not yet ship MCP or A2A clients/servers — the docs ahead of code describe what slots in next, behind the same governance pipeline as everything else.

### 13.1 Protocol stack

```
                User-facing API
                   REST + WS
                       │
       ┌───────────────┼───────────────┐
       ▼               ▼               ▼
   A2A (in)        Agent Loop      A2A (out)
   Agent Card      Brain · Mem      → peer agents
   + /a2a/v1/*     Skills · Tools
                       │
              MCP (in) │ MCP (out)
              Nora as  │ → 10,000+
              server   │   public servers
```

Two protocols, both governed by the Linux Foundation Agentic AI Foundation:

- **MCP (Model Context Protocol)** — agent ↔ tool. JSON-RPC over Streamable HTTP. OAuth 2.1 + URL elicitation. MCP Tasks (SEP-1686) for async. Both directions: Nora as client (10,000+ external servers like Stripe/GitHub/Postgres) and Nora as server (exposes memory + skills to Claude Desktop, Cursor, Goose, VS Code Copilot).
- **A2A (Agent-to-Agent)** — agent ↔ agent. JSON-RPC over HTTPS; SSE for streaming. Signed Agent Cards (v1.0). Both directions: Nora as coordinator (`defer_to(specialist)` may dispatch local or remote), Nora as peer (exposes its own Agent Card at `.well-known/agent-card.json`).
- **ACP** (IBM) — merged into A2A in August 2025; no separate implementation.

### 13.2 Unified integration registry

LLM providers, MCP servers, and A2A peer agents are all governed through one approval flow at `/v1/integrations`:

1. **Discovery sources** — public MCP Registry, A2A agent directories, LLM provider endpoints, customer-uploaded private servers/cards.
2. **Registry** — Model Cards · MCP Server Cards (with tool allowlists) · A2A Agent Cards (with skill allowlists and trust verification).
3. **Approval workflow** — `tenant_admin` or `workspace_admin` submits → `model_governance_approver` reviews → signature verification (A2A v1.0) → approved/rejected. Hot-reloads the per-tenant OPA Rego allowlist.
4. **Runtime consumers (read-only)** — Multi-LLM router, MCP client, A2A client, OPA Rego.

Three protocols, one registry, one approval flow.

### 13.3 Tool call resolution

When the model emits a tool call, one decision tree:

```
            model emits { name, arguments }
                       ▼
              OPA capability gate
                       ▼
                DLP scan args
                       ▼
                 cost budget?
                       ▼
        tool registry lookup by name
                       ▼
        ┌──────────────┼──────────────┐
   no prefix       mcp:server.tool   specialist name
        │              │              │
        ▼              ▼              ▼
   Internal       MCPClient       A2AClient
   Python         .call_tool      .submit_task
   function       (HTTP+OAuth)    (JSON-RPC+SSE
                                   + mTLS/OAuth)
        └──────────────┼──────────────┘
                       ▼
                  tool result
                       ▼
              DLP scan response
                       ▼
              feed back into loop
                       ▼
              audit entry (all paths)
```

Three transports; one governance pipeline; one audit log.

---

## 14. Deployment

### 14.1 Docker Compose stack (`docker-compose.yml`)

Four services:

| Service | Image | Purpose | Ports | Healthcheck |
|---|---|---|---|---|
| `postgres` | `postgres:16-alpine` | DB | 5432 | `pg_isready` |
| `opa` | `openpolicyagent/opa:1.6.0` | authz | 8181 | `/health` |
| `ollama` | `ollama/ollama:latest` | local LLM | 11434 | `ollama list` |
| `api` | built from `docker/Dockerfile.api` | the app | 8765 | implicit |

Volumes: `postgres-data`, `ollama-data`. The API mounts `./infra/sql:/app/infra/sql:ro` for the migration script.

Environment for the API (set in compose; overridable):

```
NORA_ENV=dev
NORA_HOST=0.0.0.0
NORA_PORT=8765
NORA_DB_DSN=postgresql+asyncpg://nora:nora@postgres:5432/nora
NORA_OPA_URL=http://opa:8181/v1/data/nora/authz/result
NORA_OLLAMA_BASE_URL=http://ollama:11434/v1
NORA_JWT_SECRET=dev-secret-change-me-in-production
NORA_CORS_ORIGINS=["http://localhost:3000"]
```

### 14.2 Quickstart

```bash
docker compose up -d postgres opa ollama
docker compose run --rm api nora-migrate
docker compose up -d api
docker exec nora-ollama ollama pull llama3.2:3b
```

That's the entire developer onboarding for the backend.

### 14.3 The `Makefile` operator surface

```
test          run all Python tests (28 expected)
test-core     nora_core only
test-api      nora_api only
api-dev       run the API with reload
dashboard-dev pnpm dev under frontend/apps/user
cli-build     cargo build --release -p nora-cli
stack-up      bring up the full Docker stack + migrate
stack-down    stop, preserve volumes
stack-nuke    stop and delete data
stack-logs    tail logs
stack-pull-llm pull the default model into Ollama
openapi       emit OpenAPI 3.1 to docs/openapi.json
lint          ruff + tsc + cargo check
fmt           ruff format + cargo fmt
clean         remove caches and build artifacts
```

### 14.4 Future topologies (per `enterprise_architecture.md`)

Three intended deployment shapes:

1. **SaaS multi-tenant.** Operator-managed, one Postgres, RLS isolates tenants. Time-to-value: hours.
2. **Customer-managed VPC.** Customer-owned infrastructure; same stack via Terraform/Helm. Time-to-value: 2–4 weeks today, target: 4 hours after Tier B work.
3. **Air-gapped.** No outbound network. Local models only; cloud routing disabled at the registry layer.

Phase 1 ships option 1 (in spec) and a development variant of option 2 (the Compose stack).

---

## 15. Language strategy

Per `docs/language_choice.md`:

| Subsystem | Language | Why |
|---|---|---|
| Agent core (`nora_core`) | **Python** | ML ecosystem + iteration speed |
| API (`nora_api`) | **Python (FastAPI)** | best-in-class for this shape |
| Workers / training | **Python** | PyTorch/peft/trl/vLLM/MLX are non-negotiable |
| Performance hot paths | **Rust via PyO3/maturin** | tokenization, embeddings, hash-verifier — *later* |
| CLI (`nora-cli`) | **Rust** | single static binary, distribution |
| Frontend | **TypeScript + Next.js** | settled |
| K8s operator | **Go** (if/when) | community convention |

Five commitments to keep the strategy honest:

1. **Set up `maturin` from day one** so future Rust adoption is a 2-day decision, not a 2-week project.
2. **Every cross-cutting interface is a `Protocol`** (Python `Protocol`, not `ABC`). Provider, MemoryBackend, Tool, Channel, Classifier, RoutingPolicy, Executor, DLPScanner, etc. — these are the seams.
3. **Profile before rewriting.** Don't move code to Rust because it "feels slow." Move it because production traces show it's the bottleneck.
4. **The agent loop itself stays Python forever, probably.** Agent loops are I/O-bound; GIL is fine.
5. **No mixed-language single subsystem.** Each subsystem is one language end-to-end. Languages meet at process boundaries.

---

## 16. Testing

### 16.1 What runs today

```
PYTHONPATH=nora_core:nora_api python -m pytest -q
# → 28 passed (15 nora_core + 13 nora_api smoke)
```

Plus:

```
cargo check -p nora-cli                          # Rust 1.85+
cd frontend/apps/user && pnpm typecheck          # TypeScript
```

### 16.2 What's covered

- **`nora_core/tests/`** — classifier (rules fire on expected text), policy (privacy gate, complexity routing, capability filter, fallback chain ordering), loop (event ordering, error handling, generator semantics).
- **`nora_api/tests/`** — auth (JWT round-trip, login happy path), middleware (RequestID populates state, audit middleware skips health), schemas (OpenAPI snapshot, conversation request/response).

DB-touching tests are *not* in Phase 1's smoke tier. Integration tests come in Phase 3.

### 16.3 What's missing

- Property tests for the audit chain (random tampers should always fail verify).
- WebSocket end-to-end tests (real WS client → real loop → real persistence).
- Frontend snapshot/component tests.
- Cargo unit tests for the CLI's URL building.

---

## 17. Configuration

All settings come from environment variables prefixed `NORA_`, loaded by `pydantic-settings` in `nora_api/config.py`.

| Variable | Default | Meaning |
|---|---|---|
| `NORA_ENV` | `dev` | `dev` enables hot reload, dev-only routes |
| `NORA_HOST` / `NORA_PORT` | `0.0.0.0:8765` | bind address |
| `NORA_DB_DSN` | `postgresql+asyncpg://nora:nora@localhost/nora` | Postgres async DSN |
| `NORA_OPA_URL` | unset | if set, every request goes through OPA |
| `NORA_OLLAMA_BASE_URL` | `http://localhost:11434/v1` | local inference |
| `NORA_JWT_SECRET` | dev default | **MUST change for prod** |
| `NORA_CORS_ORIGINS` | `["http://localhost:3000"]` | dashboard origins |
| `NORA_AUDIT_CHAIN_SEED` | `"genesis"` | seed of every audit chain |

The `.env.example` file enumerates the full set. The settings object is cached (`@lru_cache`); tests can override it via `get_settings.cache_clear()`.

---

## 18. Observability

### 18.1 Logging

`structlog` with JSON output in prod and pretty rendering in dev. Every log line carries:

- `request_id` (populated by `RequestIDMiddleware` and propagated through `request.state`).
- `tenant_id`, `actor_id` (populated by the auth dependency).
- `event` — short verb (`auth.login.ok`, `ws.connected`, `agent_loop.error`).

### 18.2 Metrics (planned)

Prometheus endpoint at `/metrics` (Phase 3). Initial metrics:

- `nora_request_duration_seconds{path,method,status}`
- `nora_agent_loop_duration_seconds{model,mode}`
- `nora_model_tokens_total{model,direction=in|out}`
- `nora_audit_chain_verify_total{tenant,result}`

### 18.3 Tracing (planned)

OpenTelemetry export (Phase 6). Per-request spans:

- HTTP envelope (FastAPI auto-instrumentation).
- `classifier.classify`, `policy.decide`, `executor.execute` as named spans.
- Provider calls as child spans with `peer.service=<provider>`.

### 18.4 Trajectory log (planned)

Phase 5. Every loop run is durable as a trajectory record (compressed, KMS-encrypted at rest):

```
{
  conversation_id, turn_index, classification, decision,
  messages_in, events, usage,
  outcome: "delivered|error|escalated|cancelled",
  duration_ms, model_calls: [{model, ms, in_tokens, out_tokens}]
}
```

This is the substrate for the autoresearch flywheel and the LoRA fine-tuning pipeline.

---

## 19. Roadmap

Per `docs/build_plan.md` and the gaps in `competitive_summary.md`:

### Phase 0 — Scaffold ✅
Repo, workspaces, CI skeleton, dev tools.

### Phase 1 — End-to-end thin slice ✅
Everything described in this document.

### Phase 2 — Production hardening
Real OIDC adapter (placeholder JWT today), refresh tokens, password reset, observability, Helm chart, Terraform AWS module.

### Phase 3 — Tools and async tasks
Internal tool registry, `Task` resource, durable workers (Celery → Temporal if needed), tool call resolution decision tree as code.

### Phase 4 — Memory KG
Temporal facts with validity windows; pgvector for embeddings; `MemoryBackend` protocol with Postgres and (future) Memgraph implementations.

### Phase 5 — Skills + autoresearch flywheel
Skill markdown bundles; hybrid retrieval; eval harness; KNN classifier; trajectory ingestion.

### Phase 6 — Verifier mode
`RoutingMode.VERIFY` lights up. Cheap model proposes; expensive model verifies destructive ops. Race and council follow.

### Phase 7 — Governance dashboards
Audit explorer (with chain verification), cost ledger, OPA policy editor with simulation.

### Phase 8 — LoRA fine-tuning
Trajectory distillation; PEFT/TRL pipeline; LoRA adapters promoted via the autoresearch loop's A/B holdout.

### Phase 9 — Enterprise identity
OIDC (Auth.js / Authentik), SAML, SCIM 2.0; RBAC catalog (~30 roles).

### Phase 10 — Audit-grade
S3 + Object Lock for audit, KMS encryption keys per tenant, daily head publish to external store, periodic chain verifier service.

### Phase 11 — DLP via Presidio
Swap regex `DLPScanner` for Presidio + custom recognizers.

### Phase 12+ — MCP / A2A (full)
Inbound and outbound MCP. A2A agent card + client. Integration registry as a real surface with approval workflow.

### Phase 15–16 — Workspace + governance apps
The other two Next.js apps under `frontend/apps/`.

### Phase 17–20 — Protocol ecosystem
Vetted-server marketplace; signed agent cards; A2A discovery directory; the K8s operator (Go).

---

## 20. Competitive position (honest)

Per `docs/competitive_summary.md` — the honest version.

### 20.1 Where Little Nora is genuinely competitive

1. **Two-flywheel self-improvement.** Most "self-improving agent" claims are vibes. Ours produces git commits with metric deltas, A/B holdouts, multi-party promotion approval, and LoRA fine-tuning. Engineering, not marketing.
2. **Multi-LLM routing as a brain.** Classifier–policy–executor that routes per-turn with verifier mode for destructive ops, race for urgent, council for hard reasoning. Defensible *if* we ship verifier mode early.
3. **Temporal knowledge graph as the user model.** "Where did Sarah work in 2024?" being answerable forever, with validity windows so facts can be invalidated without deletion.
4. **Privacy-by-default with policy-routed cloud escalation.** DLP sandwich + classification-aware routing. Healthcare, financial services, government deployments where "SSNs never leave the building" closes deals.
5. **Open-source + enterprise-grade.** Most enterprise-grade is closed-source; most open-source is personal-grade. The narrow band of both has Letta, OpenHands, Goose — and Goose is the closest cousin.
6. **Sandboxed-by-default via OpenShell.** Kernel-level isolation from day one.

### 20.2 Where Little Nora is *not* yet competitive

1. **Connectors.** Glean ships 100+; we ship 4 channels + whatever public MCP servers exist. The MCP server pool varies wildly in quality.
2. **Permission-aware retrieval.** No ACL sync from source systems (Drive, Confluence, etc.). This kills internal-knowledge use cases.
3. **Workflow execution depth.** We chat; Sana/Sierra/Decagon execute multi-step business processes with approval routing and rollback.
4. **No-code agent builder.** YAML + markdown skill = engineers only. CrewAI/Sana/Microsoft Copilot Studio have visual builders.
5. **Voice and real-time.** 2026 enterprise agents speak. We're text-only.
6. **Evaluation infrastructure.** LangSmith/Galileo/PromptFoo/Patronus exist; we have logs.
7. **Onboarding time-to-value.** Self-host is always slower than vendor SaaS; we need Terraform/Helm + one-command bootstrap.

### 20.3 Strategic recommendation

**Path A — Vertical specialist.** Pick one vertical (DevOps or customer support). Build Tier A features (ACL retrieval, workflow execution, 30 vetted connectors, voice, eval) specifically for it. Ship "Little Nora for X" to three design partners in 12 weeks. The horizontal platform vision is the next funding round, not this one.

Architecture is the part we have over-invested in relative to where we are. The remaining work is product and go-to-market. The most useful thing to do next is *not* write more architecture documents.

---

## 21. Decision records

The architecturally-significant decisions, with their rationale.

### DR-001 — Python primary, Rust at the edges
Iteration speed and ML ecosystem dominate at our stage. Rust earns its place where the workload is CPU-bound, concurrent, distributable as a binary, and free of ML deps: CLI today; audit verifier and PyO3 hot paths later. `maturin` is set up from day one so the ramp is incremental.

### DR-002 — Postgres + RLS for multi-tenancy
"Provably secure" > "secure if every developer is careful." The cost of `SET LOCAL` per request is negligible. RLS makes cross-tenant leaks structurally impossible.

### DR-003 — Three-tier brain with Protocols at each seam
Classifier, policy, executor are independent decisions. Protocols, not subclasses — duck-typing keeps the seams thin. Each tier ships its cheapest correct implementation in Phase 1; learned versions slot in later.

### DR-004 — Agent loop as an async generator of typed events
One loop; many consumers (WebSocket, REST, CLI, trajectory log). New event types are additive. State stays with the caller — the loop is pure orchestration.

### DR-005 — Hash-chained audit log
Tamper-evidence is a property of the data structure, not the storage system. Daily head publishing (Phase 10) makes the property externally verifiable.

### DR-006 — OPA for authorization (not in-app rules)
Authorization changes faster than code. Rego hot-reloads in OPA; deploying a new policy doesn't require a service restart. Phase 9's RBAC catalog adds rules without code changes.

### DR-007 — JWT for v0, OIDC later
JWT is the cheapest correct auth for v0. OIDC/SAML/SCIM (Phase 9) replaces the auth router; the `Principal` shape is stable.

### DR-008 — MCP + A2A, both directions, governed identically
Being only a client halves our reach (other agents can't compose with us). Being only a server halves our usefulness (we can't use the 10k+ MCP ecosystem). All three protocols (MCP, A2A, internal tools) route through the same OPA + DLP + audit + cost pipeline.

### DR-009 — Rule-based classifier first
Rules are cheap, predictable, debuggable, and work without ML deps. The output shape is identical to the eventual KNN/learned classifiers, so we can upgrade without changing the loop, the policy, or the executor.

### DR-010 — One Next.js app per audience, not per role
End-user, workspace admin, governance. Different deploy targets, different routing roots, different brand surfaces. Avoids the "one app with feature flags" failure mode at the dashboard layer.

### DR-011 — OpenAPI is canonical for client contracts
The Python types are the source; the OpenAPI spec is generated; client SDKs (TypeScript, Rust, future Python) are generated from the spec. Hand-written client types are forbidden — they drift.

### DR-012 — One language per subsystem
No mixed-language files. Languages meet at process boundaries: HTTP, IPC, Python C extension. This is the rule that keeps the polyglot codebase from becoming chaos.

---

## 22. Open questions

Honest list of things that aren't decided yet.

1. **Pricing model.** Per seat? Per token? Per agent? Per task? This shapes packaging, billing, sales motion. No design.
2. **Open-source license.** Apache 2 vs SSPL vs dual-license. Has implications for trademark, patents, contribution agreements. No decision.
3. **Customer-managed vs SaaS as the v1 GTM.** Both are technically possible; only one is the first revenue play.
4. **Vertical to pick** for Path A. DevOps and customer support are both viable; the choice is about which design partners we can find first.
5. **Whether to maintain our own MCP server quality bar** or contribute to the broader vetted-server effort that the Linux Foundation is forming.
6. **How to handle model recalls and deprecations** automatically — the registry needs to know when a provider deprecates a model and what fallback to use.
7. **Cross-tenant collective intelligence** with differential privacy on trajectory deltas — this is a Tier C differentiator, but the privacy math hasn't been done.

---

## 23. Glossary

| Term | Meaning |
|---|---|
| **Agent loop** | The one function that classifies → routes → executes → streams events |
| **Brain** | The three-tier router: Classifier, Policy, Executor |
| **Classifier** | Tier 1; turns messages into a `ClassifierOutput` |
| **Policy** | Tier 2; turns a classification into a `RoutingDecision` |
| **Executor** | Tier 3; runs the decision and yields `Chunk`s |
| **LoopEvent** | Typed event yielded by `agent_loop`; what clients consume |
| **Principal** | Authenticated identity: `id`, `tenant_id`, `roles`, `type` |
| **Tenant scope** | Postgres session with `app.tenant_id` set; RLS filters everything |
| **Platform scope** | Postgres session with `app.platform_scope = 'true'`; bypasses RLS |
| **MCP** | Model Context Protocol — agent ↔ tool, JSON-RPC over Streamable HTTP |
| **A2A** | Agent-to-Agent — peer agents, JSON-RPC over HTTPS, signed Agent Cards |
| **OPA** | Open Policy Agent — Rego-based authorization sidecar |
| **DLP** | Data Loss Prevention — scans payloads for sensitive content |
| **Audit chain** | The SHA-256 hash chain of audit log entries |
| **Skill** | A markdown-defined capability with retrievable instructions |
| **Trajectory** | Durable record of one loop run; substrate for autoresearch |
| **Two flywheels** | Trajectory→LoRA distillation; autoresearch ratchet against held-out evals |

---

## 24. Pointer index — where the actual code is

| Concept | File |
|---|---|
| Agent loop | `nora_core/nora_core/loop.py` |
| Classifier | `nora_core/nora_core/brain/classifier.py` |
| Policy | `nora_core/nora_core/brain/policy.py` |
| Executor | `nora_core/nora_core/brain/executor.py` |
| Model registry | `nora_core/nora_core/brain/registry.py` |
| Wire types | `nora_core/nora_core/messages.py` |
| App factory | `nora_api/nora_api/main.py` |
| WebSocket route | `nora_api/nora_api/api/ws.py` |
| Audit | `nora_api/nora_api/middleware/audit.py` |
| OPA | `nora_api/nora_api/middleware/opa.py` |
| DLP | `nora_api/nora_api/middleware/dlp.py` |
| Tenant-scoped DB session | `nora_api/nora_api/db/engine.py` |
| ORM models | `nora_api/nora_api/db/models.py` |
| JWT | `nora_api/nora_api/auth/jwt.py` |
| Schema | `infra/sql/001_schema.sql` |
| Rego | `policies/nora.rego` |
| Compose | `docker-compose.yml` |
| Make | `Makefile` |
| CLI | `crates/nora-cli/src/main.rs` |
| Dashboard chat | `frontend/apps/user/src/app/chat/page.tsx` |
| OpenAPI | `docs/openapi.json` |

---

*End of design document.*
