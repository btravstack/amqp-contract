# amqp-contract

Type-safe contracts for AMQP/RabbitMQ messaging with automatic runtime validation. TypeScript ESM monorepo using pnpm catalogs and Turbo.

## Rules

| Rule                                                    | Read this when…                                                 |
| ------------------------------------------------------- | --------------------------------------------------------------- |
| [Project Overview](.agents/rules/project-overview.md)   | Orienting yourself in the repo, looking up which package owns X |
| [Commands](.agents/rules/commands.md)                   | Running anything (`pnpm`, turbo filters, integration tests)     |
| [Contract Patterns](.agents/rules/contract-patterns.md) | Defining or modifying a contract (publishers/consumers/RPCs)    |
| [Handlers](.agents/rules/handlers.md)                   | Writing worker handlers, dealing with `AsyncResult` / unthrown  |
| [Runtime](.agents/rules/runtime.md)                     | Touching connections, telemetry, compression                    |
| [Code Style](.agents/rules/code-style.md)               | Reviewing or writing TS — composition, anti-patterns            |
| [Testing](.agents/rules/testing.md)                     | Adding unit or integration tests, using the testing fixtures    |
| [Build & Release](.agents/rules/build-and-release.md)   | Adding a package, modifying tsdown config, shipping a release   |
| [Dependencies](.agents/rules/dependencies.md)           | Adding a dep, picking a schema lib, catalog questions           |
| [Recipes](.agents/rules/recipes.md)                     | "How do I add a new consumer / RPC / publishable package?"      |

## Key Constraints

This is the canonical list — sub-files reference these rather than restating them.

### Language and types

- No `any` — use `unknown` and narrow (enforced by oxlint).
- Type aliases over interfaces — `type Foo = {}`, not `interface Foo {}`.
- `.js` extensions required in all imports (ESM).
- Standard Schema v1 for validation (Zod, Valibot, ArkType — anything that implements the spec).

### Handlers and error handling

- Error handling uses [`unthrown`](https://github.com/btravstack/unthrown) (not neverthrow). It adds a third **`Defect`** channel for unexpected throws alongside `Ok` / `Err`.
- Handlers return `AsyncResult<void, HandlerError>` (regular consumer) or `AsyncResult<TResponse, HandlerError>` (RPC). No `async`/`await` in handler signatures.
- `await asyncResult` resolves to a `Result<T, E>` — it does **not** throw on `Err`.
- `result.match({ ok, errCases, defect })` is **boxed and has three branches**. The middle key is `errCases` and takes an exhaustive matcher, not a blanket callback: `errCases: (matcher) => matcher.with(P.tag("@amqp-contract/MessageValidationError"), (e) => …)`. Return the un-terminated builder — unthrown calls `.exhaustive()` itself. Use `.with(P._, …)` for a catch-all. Positional `match(okFn, errFn)` is the old neverthrow shape and is not supported; a bare `err:` key was the pre-5.0 shape and no longer compiles.
- The bare error combinators carry the same `*Cases` suffix and matcher shape: `mapErrCases` / `flatMapErrCases` / `tapErrCases` / `recoverErrCases` / `flatTapErrCases`.
- Build async results with `OkAsync(value)` / `ErrAsync(error)` (added in unthrown 4.1). They are the canonical shorthand for the long form — constructing a sync `Ok`/`Err` and lifting it with `.toAsync()` — which remains valid but is no longer used in this codebase. The lowercase neverthrow forms `okAsync` / `errAsync` do not exist.
- Extractors go directly on the `AsyncResult` when terminal — `await client.close().get()`, not `(await client.close()).get()` (the extractor family is mirrored on `AsyncResult` and returns promises). Use `.get()` on `close()` (its modeled channel is empty, `E = never` — a failure is a defect that `.get()` still panics on); reach for `.getOrThrow()` on a still-fallible result like `create()` (`ConnectionError`), `publish()` or `call()`. `await` an `AsyncResult` down to a `Result` only when you need the Result itself: matchers (`expect(result).toBeErr()`), `isOk()`/`isErr()` branching, `.match(...)`, or passing it around.
- Wrap promises with the free function `fromPromise(promise, qualify)` (not a static `ResultAsync.fromPromise`); `qualify(cause, defect)` maps the rejection reason to `E` (or, for an unexpected failure, a defect via the `defect` callback it receives — `defect(cause)`) and is required. There is no standalone `Defect` constructor export — the `defect` callback is the only way to route a cause to the defect channel.
- `.isOk()` / `.isErr()` / `.isDefect()` are type guards that **narrow `this`** (since unthrown 0.2.0), so `if (result.isErr()) result.error` works. **Prefer the method form** — the standalone `isOk(result)` / `isErr(result)` / `isDefect(result)` functions narrow identically but are not used in this codebase.

### Topology and contract authoring

- Quorum queues by default. Classic queues only for features quorum doesn't support (`exclusive`, `autoDelete`, `maxPriority`).
- Every **consumed** queue needs a `deadLetter` or an explicit `onPoison: "drop"` — `defineContract` throws otherwise. Declared-but-unconsumed queues (dead-letter queues included) are exempt.
- Composition pattern — define resources first, then reference; never inline inside `defineContract`.

### Tooling and process

- Catalog dependencies via `pnpm-workspace.yaml` — never hardcode versions in `package.json`.
- Conventional commits required (feat, fix, docs, chore, test, refactor, ci, build, perf, revert, style). Enforced by commitlint on `commit-msg`.
- Git hooks: lefthook runs `oxfmt` and `oxlint` on `pre-commit`; commitlint on `commit-msg`. `pnpm typecheck` is **not** in the hook, so run it before pushing if you changed types.

## Safety / blast radius

Before doing any of the following, confirm with the user:

- Pushing to `main`, force-pushing, or rewriting history (main is protected, but local mistakes happen — see [Build & Release](.agents/rules/build-and-release.md) for the release flow).
- Running `git reset --hard`, `git clean -fdx`, or any destructive `git` operation when the working tree contains uncommitted state.
- Closing or merging a PR.
- Anything that publishes to npm or pushes to GitHub Releases (the changeset/release pipeline owns publishing — never run `pnpm release` or `npm publish` manually).
- Skipping commit hooks (`--no-verify`) or signing flags. If a hook fails, fix the underlying issue.
- Editing `.github/workflows/*.yml` — release uses Trusted Publishing OIDC; small changes can break npm auth. Read [Build & Release](.agents/rules/build-and-release.md) first.

These do **not** need confirmation:

- Local commits, branches, file edits, running `pnpm build`/`test`/`lint`.
- Pushing a feature branch to origin.
- Creating a PR (always go via PR — never push directly to `main`).

## Common mistakes

These have been re-introduced more than once across recent migrations / reviews — flag them in self-review:

- **Treating `await TypedAmqp(Client|Worker).create(...)` as a client/worker.** It returns `AsyncResult<Client, ConnectionError>` (an unreachable broker is modeled; a bug during start-up is still a defect); `await` gives you a `Result`. Unwrap with `.getOrThrow()` (or match on `errCases` + `defect`) before calling instance methods.
- **Wrapping `client.publish(...)` in `fromPromise(...)`.** `publish` already returns an `AsyncResult` — wrap it again and you get `AsyncResult<AsyncResult<...>>`. Chain `.map` / `.mapErrCases` / `.flatMap` directly.
- **Calling `fromPromise(p)` without the `qualify` mapper.** The mapper is a required second argument with signature `(cause, defect) => E | defect(cause)` — return a modeled error, or call the `defect` callback for an unexpected failure. The fix to the opaque "expected 2 arguments, got 1" error is always: pass the mapper — or better, use the `qualifyRetryable(message)` / `qualifyNonRetryable(message)` factories from `@amqp-contract/worker` instead of hand-writing it.
- **Using positional `result.match(okFn, errFn)`, or a blanket `err:` key.** Positional is the old neverthrow shape; `err:` was the pre-5.0 unthrown shape. Both are gone — it is `result.match({ ok, errCases, defect })`, where `errCases` receives an exhaustive matcher.
- **Reaching for `okAsync` / `errAsync` or `ResultAsync` / `_unsafeUnwrap`.** Those are neverthrow. Use `OkAsync(v)` / `ErrAsync(e)`, the `AsyncResult` type, and `.getOrThrow()` (tests/scripts/examples only — prefer `.match` / `.recoverErrCases` / `.flatMapErrCases` in real code; `.get()` compiles only when `E = never`).
- **Using lowercase `ok` / `err` / `defect` constructors.** unthrown 1.0 renamed them to **`Ok` / `Err` / `Defect`** (the lowercase forms are removed). The `.match({ ok, errCases, defect })` handler keys stay lowercase, though — those are case branches, not constructors.
- **Adding a publishable package without `repository`, `homepage`, `bugs`, `author`, `license`** — npm will reject with a 422 on provenance validation under Trusted Publishing.
- **Hardcoding a dep version in a `package.json`.** Use `"catalog:"` and add the actual version once in `pnpm-workspace.yaml`.
- **Forgetting to add a changeset** when changing public API. The release will silently skip your change.

## Load-bearing invariants

Each invariant maps to a named guarding test — extend the mapping when you add one (org DNA: unthrown's `invariants.spec.ts` pattern).

1. **Retry publishes before ack** (a failed retry-publish must not lose the message; a _confirmed_ one — including one that leaves the write buffer full — acks the original, never duplicates it) — `packages/worker/src/dispatch.spec.ts` (through the consume path: "the original is acked only AFTER the retry copy's publish is confirmed", "acks the original after a confirmed retry publish even when the write buffer is full", a retry publish failing with a transient `PublishError` — `timeout` / `channel-closed` — requeues the original — `nack(requeue=true)` — never dead-letters it; one the broker `nacked` dead-letters the original — `nack(requeue=false)` — because the broker would refuse every copy and a requeued classic-queue original is never counted, an unbounded handler loop).
2. **NonRetryableError → exactly one `nack(requeue=false)`** (DLQ, never republished/acked) — `packages/worker/src/invariants.spec.ts`.
3. **Retryable without retry config → DLQ, not infinite requeue** — `packages/worker/src/invariants.spec.ts`.
4. **Immediate-requeue honors the retry budget** (requeue below, DLQ at) — `packages/worker/src/invariants.spec.ts`.
5. **Validation failures bypass the retry pipeline** (deterministic poison → DLQ on first delivery, zero retry publishes) — `packages/worker/src/__tests__/worker-retry.spec.ts` ("an invalid payload on a retry-configured queue goes straight to the DLQ with zero retries").
6. **A message is acked/nacked exactly once** (every dispatch path ends in one modeled `Outcome`, settled once by `settle`; defects are reserved for genuine bugs) — `packages/worker/src/__tests__/worker-double-ack.spec.ts` + `packages/worker/src/outcome.spec.ts` + `packages/worker/src/dispatch.spec.ts`.
7. **Middleware short-circuit skips the handler; its result routes like a handler result** — `packages/worker/src/middleware.spec.ts` + `tests/src/__tests__/middleware.spec.ts`.
8. **Middleware-substituted payloads are re-validated before the handler** — `packages/worker/src/middleware.spec.ts` ("threads substituted payloads…") + `tests/src/__tests__/middleware.spec.ts` ("blocks handler execution when the substitution fails the schema").
   8a. **A middleware's injected context merges over the `createContext` seed — bare and array middleware forms are observably identical** — `packages/worker/src/__tests__/worker-middleware-context.spec.ts`.
9. **RPC replies require `replyTo` + `correlationId`; undeclared error codes/invalid error data → DLQ, never a malformed reply** — `tests/src/__tests__/rpc.spec.ts` (undeclared-code/invalid-error-data timeout tests + "RPC DLQ routing" describe: DLQ delivery for undeclared codes and reply-less requests) A reply publish the broker refuses (`PublishError`) routes the request to the DLQ through the modeled `NonRetryableError`, never the defensive defect fallback; a confirmed reply with a full write buffer acks — `packages/worker/src/rpc-reply-failure.spec.ts`.
10. **Worker creation fails fast on missing or non-callable handlers and on a tuple that is not `[handler, options]`, before any connection is acquired** — `packages/worker/src/worker-cleanup.spec.ts`.
11. **`createContext` failure routes to DLQ; the handler never runs** — `tests/src/__tests__/middleware.spec.ts` ("routes a throwing createContext…").
12. **Compressed and plain payloads survive the wire byte-for-byte** (the channel must never JSON-serialize a Buffer) — `tests/src/__tests__/compression.spec.ts`.
13. **`worker.close()` drains in-flight handlers before closing the channel** (their acks land; no redelivery of completed work), **and a second `close()` never closes it ahead of the first call's consumer cancel** — `packages/worker/src/__tests__/worker-close-drain.spec.ts` + `packages/worker/src/dispatch.spec.ts` ("close() called twice").
14. **A classic-queue immediate-requeue retry republishes to THIS queue via the default exchange** (never the original exchange — sibling queues must not see duplicates) — `packages/worker/src/invariants.spec.ts`.
15. **Connection-pool leases are idempotent and close/create-race-safe** (double release never underflows; an acquire racing the last release gets a fresh connection) — `packages/core/src/connection-manager.spec.ts`.
16. **Telemetry never throws into the data path** (a buggy provider degrades to "no telemetry") — `packages/core/src/telemetry.spec.ts` ("throwing telemetry providers") + `packages/client/src/interceptors.spec.ts` (sync-throwing interceptor → Defect).
17. **A short-delay ttl-backoff retry is never blocked by a long-delay retry parked ahead of it** (per-delay-tier wait queues; RabbitMQ only expires at the queue head) — `packages/worker/src/__tests__/worker-retry-head-of-line.spec.ts`.
18. **`defineContract`'s runtime output has exactly the keys `ContractOutput` types** (no runtime-injected topology invisible to the type level) — `packages/contract/src/contract-output-parity.spec.ts`.
19. **A publisher whose routing key reaches no queue is rejected at define time** (RabbitMQ confirms an unroutable message and discards it, so the runtime signal is indistinguishable from success) — `tests/src/__tests__/unroutable-publish.spec.ts` (the paired prove-the-loss / prove-the-guard tests) + `packages/contract/src/builder/routability-define-time.spec.ts`.
20. **A consumer's unacked deliveries are bounded by the default prefetch** (unset prefetch used to mean AMQP unlimited — the whole ready backlog in one consumer's memory, all of it redelivered on a crash) — `tests/src/__tests__/safe-defaults.spec.ts` ("default prefetch" describe: the paired unbounded-vs-default tests) + `packages/core/src/amqp-client.spec.ts` (the `DEFAULT_PREFETCH` / `"unbounded"` → `basic.qos` mapping).
21. **A consumed queue that would silently discard its poison messages is rejected at define time** (no DLX means `nack(requeue: false)` drops the message with no record; declared-but-unconsumed queues, including dead-letter queues, are correctly exempt) — `packages/contract/src/builder/poison-loss.spec.ts` + `tests/src/__tests__/safe-defaults.spec.ts`.
22. **A queue whose dead-letter exchange routes nowhere is rejected at define time** (RabbitMQ discards a message routed to zero queues, so an unbound DLX loses every rejected message exactly as silently as having no DLX — while the worker logs a reassuring hand-off) — `tests/src/__tests__/dlx-routability.spec.ts` (the paired broker-proof / guard tests, plus the measurement that `#` on a **direct** DLX receives nothing, paired with "the same '#' binding on a direct exchange is rejected at define time") + `packages/contract/src/builder/dead-letter-routability.spec.ts`. The routability check cannot see a `#` / `*` binding on a direct DLX (any binding satisfies it when the arriving key is unknowable), so the binding builders reject a wildcard segment on a direct exchange instead — `packages/contract/src/builder.spec.ts` ("should reject the wildcard key … on a direct exchange", "should reject a wildcard key on a direct source exchange").
23. **Every documented `defineContract` example constructs, using only the imports it shows** (a snippet that needs anything the reader would not copy is a broken example; three shipped broken before this ran in CI) — `tests/src/snippets/snippet-execution.spec.ts`.
24. **A quorum queue's immediate-requeue retry budget is spent by the worker, never cut short by the broker** (RabbitMQ 4 caps quorum redeliveries at `x-delivery-limit`, default 20, and dead-letters past it by itself; `defineQueue` sets it to `maxRetries + 1`, keeps an explicit value that leaves room, and rejects one that does not) — `tests/src/__tests__/quorum-delivery-limit.spec.ts` (the paired broker-proof / guard tests: the broker dead-letters with reason `delivery_limit` short of 25 retries; the contract's worker makes exactly `maxRetries + 1` attempts and dead-letters with reason `rejected`) + `packages/contract/src/builder.spec.ts` ("x-delivery-limit alignment" describe).
25. **A broker-side publish failure is a modeled `PublishError`, classified once in core** (timeout / nacked / channel-closed / headers-too-large on the `E` channel; an unclassifiable rejection stays a defect; a confirmed publish that leaves the write buffer full is `Ok`) — `packages/core/src/publish-error.spec.ts` + `packages/client/src/rpc-timeout.spec.ts` ("a request the broker side refuses resolves Err(PublishError)…").
26. **An RPC request expires at the caller's `timeoutMs`** (a request no worker picked up before the caller gave up is dead-lettered by the broker with `x-death` reason `expired` — discarded only on an `onPoison: "drop"` queue — never answered for nobody; a fractional `timeoutMs` is rounded up, since the broker closes the channel over a non-integer `expiration`; the `expiration` is what is left of the budget when the message is written — amqplib stringifies it in `channel.publish` — so a request that waited in the client's buffer does not get a fresh `timeoutMs`) — `packages/client/src/rpc-timeout.spec.ts` ("the request expires at the caller's timeoutMs…", "rounds a fractional timeoutMs up…") + `packages/client/src/__tests__/client.spec.ts` ("a request that waited in the client's buffer expires at the caller's deadline…", against a broker) + `packages/core/src/publish-error.spec.ts` ("refuses a non-integer expiration…").
27. **Trace context crosses the broker, and telemetry still never throws into the data path** (publish injects the active context, consume runs each delivery inside the extracted one; no SDK → headers untouched; a throwing propagator is swallowed; `traceContext: "ignore"` never reads the headers, for queues fed by untrusted publishers) — `packages/core/src/trace-propagation.spec.ts` + `packages/worker/src/dispatch.spec.ts` ("trace context from an untrusted publisher").
28. **A client and a worker never share a pooled connection by default** (RabbitMQ blocks publishing connections under resource alarms; a consumer on the same connection would stop acking) — `packages/core/src/connection-manager.spec.ts` ("never shares a connection across pools…").
29. **The inbound size cap bounds plain bodies as well as decompressed ones** (16 MiB default; over-cap is a defect → DLQ, never parsed) — `packages/core/src/codec.spec.ts` ("a plain body over the cap…", "a payload expanding past the cap…").
30. **A failed `create()` start-up closes the instance before reporting** (no leaked pooled connection or registered consumer), **and reports within `connectTimeoutMs` whatever the peer does** (a peer that accepts TCP and never answers the handshake fails with its `connect ETIMEDOUT` cause; under the default socket timeout its socket is closed too, while a longer timeout the caller set keeps the dial open past the failure until it fires) — `packages/core/src/lifecycle.spec.ts` + `packages/core/src/silent-peer.spec.ts` + `packages/core/src/connection-manager.spec.ts` ("the last release of a connection that is not connected…").
31. **A message published before any worker exists is retained, not dropped** (the client declares every queue its publishes route to, with the worker's exact arguments, plus each one's dead-letter path — DLX, the DLQs bound to it, those bindings — so a TTL expiry or overflow before any worker starts is dead-lettered, not discarded at a missing exchange; never the retry wait queues, never an exclusive queue), and the worker re-declares such a queue without `PRECONDITION_FAILED` (the define-time `x-delivery-limit` travels in both roles' arguments) — `tests/src/__tests__/publisher-topology.spec.ts` (incl. "a quorum immediate-requeue queue declared first by the client…", "a message the broker dead-letters before any worker exists reaches the DLQ…") + `packages/core/src/setup.spec.ts` ("publisherTopology" describe).
32. **The worker declares its consumers' slice, dead-lettering included** (consumed queues with their wait queues and bindings, plus their DLXs and DLQs; never publisher-only topology) — `packages/core/src/setup.spec.ts` ("workerTopology") + `packages/worker/src/dispatch.spec.ts` ("honours topology").
33. **Retry headers from the wire can neither bypass the retry budget nor pick an undeclared wait queue** (malformed `x-retry-count` / `x-delivery-count` count as 0; malformed `x-first-failure-timestamp` / `x-original-routing-key` are replaced; `x-last-error` is bounded below `frame_max`; headers too large to carry the retry headers dead-letter the message: core refuses a publish amqplib cannot encode as `PublishError` reason `headers-too-large`, measured after trace injection, where it used to come back as a timeout that requeues forever) — `packages/core/src/publish-error.spec.ts` ("headers amqplib cannot encode…") + `packages/core/src/trace-propagation.spec.ts` ("counts the injected trace headers…") + `packages/worker/src/invariants.spec.ts` ("a malformed x-retry-count…", "the x-last-error header is bounded", "headers too large to carry the retry headers…") + `packages/worker/src/__tests__/worker-retry.spec.ts` ("a message whose headers leave no room for the retry headers…").
34. **An RPC reply is published only to an allowed `replyTo`, and an RPC request is never retried** (default: direct reply-to only; a refused address or a `RetryableError` dead-letters the request) — `packages/worker/src/rpc-reply-failure.spec.ts` ("RPC replyTo allowlist", "RPC requests are not retried") + `tests/src/__tests__/rpc.spec.ts` (real direct reply-to addresses pass).
35. **The consume span is the active span inside the handler** (so handler spans and the messages a handler publishes continue the trace) — `packages/worker/src/dispatch.spec.ts` ("trace context").
36. **A handler type error names the resolved message, never the contract type** — `packages/worker/src/handler-diagnostics.spec.ts`.
37. **A closed client answers at once** (the channel wrapper queues a post-close publish and never sends it: `publish` / `sendToQueue` are `Err(PublishError)` reason `channel-closed` without touching the channel; `consume` / `waitForConnect` are defects) — `packages/core/src/publish-error.spec.ts` ("a publish issued after close()…") + `packages/core/src/amqp-client.spec.ts` ("a closed client refuses consume and waitForConnect…").
38. **`client.close()` settles every in-flight RPC call, whichever phase it is in** (a call whose reply is still being validated is cancelled too, and its timer cleared) — `packages/client/src/rpc-timeout.spec.ts` ("close() cancels a call whose reply is still being validated…").
39. **A retry copy carries neither the sender's `CC` / `BCC` nor its `userId`** (the worker publishes it through the default exchange: `CC` would route a copy into any queue the sender names, and a foreign `userId` gets the channel closed with 406) — `packages/worker/src/invariants.spec.ts` ("a retry copy carries neither…").
40. **A channel the broker closed is reopened, whether or not the connection went with it** (amqplib tears the connection down unless something listens for the channel's `error`; when it survives, amqp-connection-manager never reopens the channel, so the client logs it, reads `isConnected() === false` and reconnects the connection with a 1s→30s backoff — again if the replacement channel is closed before it connects) — `packages/core/src/__tests__/amqp-client.spec.ts` (the paired broker tests: "isConnected reads false after the broker closes the channel…", "a channel the broker closed under a live connection is reopened by the client") + `packages/core/src/amqp-client.spec.ts` ("a channel the broker closed on its own…").
41. **Wire data and credentials do not ride into logs through error text** (a validation issue is capped at 256 characters; an unparseable URL is never logged or kept as a cause) — `packages/contract/src/issues.spec.ts` ("formatIssue length cap") + `packages/core/src/connect-diagnostics.spec.ts` ("never passes an unparseable URL…").
42. **An RPC call ends at `timeoutMs` even while its request is still buffered, and a request is never handed to the broker after its call ended** (the publish carries the call's remaining budget, so a buffered request is dropped at the deadline; a call that ended during validation publishes nothing) — `packages/client/src/rpc-timeout.spec.ts` ("timeoutMs is honoured while the request publish is still buffered", "the request publish is given the caller's remaining budget…") + `packages/client/src/header-validation.spec.ts` ("a call that timed out while its request was being validated…").
43. **A runtime dependency bump cannot merge without a changeset, and the `unthrown` peer range is the one the bundled `@unthrown/standard-schema` needs** (the catalog pins exact versions outside `packages/`, so a bump would otherwise pass the Changeset job and never be released) — `packages/core/src/runtime-dependencies.spec.ts`.
44. **A declared `headers` schema is enforced where the message is published, not only where it is consumed** (a publish or an RPC request with headers the schema rejects is `Err(MessageValidationError)` and nothing is sent; the broker would confirm it and every worker dead-letter it) — `packages/client/src/header-validation.spec.ts`.
45. **Every `$ref` in a generated AsyncAPI document resolves, and every RPC is in it** (a queue and an exchange, or a publisher and a consumer, sharing a name keep both entries, as do message names that come out equal; an RPC is a `receive` operation with a `reply`, whose success message excludes the error-code header) — `packages/asyncapi/src/index.spec.ts` ("RPCs", "names shared across namespaces").

## Workflow rules for agents

- **Lifecycle state is one discriminated union per object, changed in one place** — `Lifecycle` + `transition()` in `packages/core/src/amqp-client.ts`, `PendingCall["phase"]` + `settle` in `packages/client/src/client.ts`, `lifecycle` in `packages/worker/src/worker.ts`, `Outcome` in `packages/worker/src/outcome.ts`. Add a state to the union; never a second boolean beside it. The diagrams are in `docs/reference/lifecycles.md` — update them with the type.
- **One command validates a change: `pnpm check`** (format, lint, typecheck, knip, unit tests, publint + attw). CI adds the integration tests (`pnpm test:integration`, needs Docker) and the docs build (`pnpm build:docs`).
- **Before claiming a refactor is done**, run `pnpm typecheck` (it isn't in the pre-commit hook). If you changed a public type in package A, also rebuild it (`pnpm --filter @amqp-contract/<a> build`) before typechecking package B that depends on it — workspace packages are typed against their `dist/` output.
- **Public API changes need a changeset** (`pnpm changeset`). The six publishable packages are in a `fixed` group — they all bump together; you only add one entry.
- **Don't claim integration tests "pass" if they didn't run.** They require Docker; if you can't run them locally, say so explicitly rather than implying coverage.
- **When deferring to a doc**, link to a specific `path/to/file.ts` line rather than restating it. Stale duplication is the dominant failure mode of these rule files.
