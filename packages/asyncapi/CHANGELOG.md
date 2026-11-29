# @amqp-contract/asyncapi

## 3.1.0

### Patch Changes

- @amqp-contract/contract@3.1.0

## 3.0.1

### Patch Changes

- @amqp-contract/contract@3.0.1

## 3.0.0

### Major Changes

- 9222c06: Adopt unthrown v5 (beta): error combinators and `match`'s `err` handler now take a ts-pattern matcher callback; peer bumped to `^5.0.0-beta.3`. _(Written during the beta. As released: the handler key is `errCases` — see the error-model reference — and the peer is a stable `unthrown` 5.x.)_
- cb1a120: **Contract**

  - `defineQueueBinding` / `defineExchangeBinding` now throw when a binding on a
    **direct** exchange uses a `*` or `#` segment. A direct exchange matches keys
    literally, so such a binding receives nothing — on a direct dead-letter
    exchange it passed the DLX routability guard while every rejected message was
    discarded. Bind the exact key, or make the exchange `topic`.
  - Quorum queues with `retry: { mode: "immediate-requeue" }` now get
    `x-delivery-limit: maxRetries + 1` in their queue arguments. RabbitMQ 4.x
    defaults the quorum delivery limit to 20 and dead-letters past it, so with
    `maxRetries >= 20` the broker used to dead-letter before the worker's retry
    budget was spent. An explicit `x-delivery-limit` is kept; one below
    `maxRetries + 1` is rejected at define time. **Migration:** an existing quorum
    queue declared without the argument fails redeclaration with
    `PRECONDITION_FAILED - inequivalent arg 'x-delivery-limit'` — recreate the
    queue. A queue already declared with an explicit `x-delivery-limit` keeps
    working when `arguments` pins that value and it is at least `maxRetries + 1`.
  - Queue option errors name the queue and the remedy, e.g.
    `Queue "orders": exclusive is not supported on quorum queues (the default type). Set type: "classic" on this queue.`
    `maxPriority` must now be an integer. The `maxPriority`-on-quorum error and the
    type docs no longer claim quorum queues cannot prioritise: they honor the
    per-message `priority` natively on RabbitMQ 4.0+ with no queue argument
    (`x-max-priority` is classic-only).
  - `defineEventPublisher`, `defineEventConsumer`, `defineCommandConsumer` and
    `defineCommandPublisher` are single generic signatures instead of overload sets,
    so a mistake is reported against the options (`Property 'routingKey' is
    missing`, `'routingKey' does not exist in type …`) instead of "DirectExchangeDefinition
    is not assignable to FanoutExchangeDefinition | HeadersExchangeDefinition".
    Every valid call keeps its inferred type. Explicit type arguments, if you passed
    any, follow the new parameter order.
  - New `defineDeadLetterQueue(dlx, name, options?)` returns `{ queue, binding }`:
    it binds `#` on a topic dead-letter exchange, no key on fanout/headers, and
    requires the exact key on direct.
  - `extractConsumer`, `isBridgedPublisherConfig`, `isCommandConsumerConfig`,
    `isEventConsumerResult`, `isEventPublisherConfig`,
    `deriveTtlBackoffInfrastructure`, `ttlBackoffBaseDelay` and
    `ttlBackoffWaitQueueName` are available from `@amqp-contract/contract/internal`;
    the root exports are deprecated aliases.

  **AsyncAPI**

  - New `vhost` generator option (default `"/"`, previously hardcoded).
  - Schemas implementing Standard JSON Schema (`~standard.jsonSchema` — Zod 4,
    ArkType) are converted natively (draft-07) and need no converter; they take
    precedence over `schemaConverters`, which remain the fallback (e.g. Valibot).
    Generated payloads can differ slightly (Zod adds a `pattern` for `datetime()`,
    ArkType drops its `$schema` marker).
  - `@orpc/openapi` is no longer a dependency. `schemaConverters` is typed with
    the package's own structural `SchemaConverter`, which oRPC converters satisfy.

- 7f406c6: Pre-3.0 API review: breaking changes taken while the major window is open.

  - **`defineHandler` / `defineHandlers` / `defineMiddleware` → `declareHandler` / `declareHandlers` / `declareMiddleware`.** The family convention (shared with temporal-contract) is `define*` for contract authoring and `declare*` for implementation-side APIs, making the contract boundary visible in the name.
  - **`defineRpc` error map entries are now `{ data: schema, message? }`** instead of `defineMessage(schema)`. `data` is the raw Standard Schema for the error payload; the optional `message` is a default human-readable message used when the handler constructs the error without one (and as the client-side fallback when a reply carries none).
  - **`defineContract` accepts standalone topology**: top-level `exchanges`, `queues`, and `bindings` entries declare resources with no publisher/consumer attached (a DLQ bound to the auto-extracted DLX, audit queues). Dead-letter exchanges are auto-extracted for standalone queues exactly as for consumer queues.
  - **Worker `middleware` accepts an array** (first = outermost), composed like `composeMiddleware(...)`. Pre-compose with `composeMiddleware` when you want stepwise context types inferred.
  - **`worker.close()` now drains in-flight handlers** before closing the channel (their acks land; completed work is not redelivered), bounded by a new `drainTimeoutMs` option (default `DEFAULT_DRAIN_TIMEOUT_MS` = 30 s; `null` waits forever).
  - **Worker `ConsumerOptions` is now a curated subset** (`prefetch`, `priority`, `arguments`, `consumerTag`, `exclusive`). `noAck` is gone — it silently broke the ack-exactly-once and retry/DLQ invariants.
  - **RPC handler response types use the schema's _input_** (defaults optional, transforms not yet applied) — the worker validates before replying, matching the existing RPC error-data convention.
  - **Invalid `connectTimeoutMs`** (NaN, 0, negative, Infinity) now surfaces as a Defect from `create()` instead of silently disabling the timeout. Pass `null` to disable.
  - **Testing fixture wait options renamed**: `{ nbEvents, timeout }` → `{ count, timeoutMs }`, aligning with the library-wide `timeoutMs` convention. The fixture record is exported as `AmqpTestFixtures`, the wait options as `WaitForMessagesOptions`; the package now exposes `./package.json`.
  - **`@amqp-contract/asyncapi`: `failOnMissingConverter` defaults to `true`** — a spec that silently degrades schemas to `{ type: "object" }` placeholders lies to its consumers. It generates AsyncAPI 3.1 (docs previously claimed 3.0).
  - **Deprecated `_*ForTesting` aliases removed** from `@amqp-contract/core` (`_resetConnectionsForTesting`, `_getConnectionCountForTesting`, `_resetTelemetryCacheForTesting`) — use the `_internal_*` forms.
  - **Export hygiene**: `RetryOptions`, `NoneRetryOptions`, `DefineQueueOptionsWithDeadLetterExchange`, `QueueDefinitionWithDeadLetterExchange`, `RpcErrorDefinition`, `InferSchemaInput`, `InferSchemaOutput` (contract); `PublishError`, `CallError`, `ClientInferCallError` (client); `AnyWorkerMiddleware`, `DEFAULT_DRAIN_TIMEOUT_MS` (worker); `isTechnicalError`, `isMessageValidationError` guards (core). Client and worker re-export `Logger`, `LoggerContext`, `TelemetryProvider`, and `TechnicalError` so naming an option type never forces a direct dependency on core. `defineCommandPublisher` now preserves literal routing-key types. All packages declare `sideEffects: false`.

- 8b50784: Pre-3.0 audit: one decision point for a full write buffer, and Deno-style exported signatures.

  - **`AmqpClient.publish` / `sendToQueue` return `AsyncResult<void, never>`** (was `AsyncResult<boolean, never>`). The channel wrapper's boolean `false` (write buffer full) used to be re-triaged four different ways downstream; it is now absorbed inside core and surfaces as a Defect with a `TechnicalError` cause ("channel write buffer full"), like every other publish-side infrastructure failure. The worker's RPC reply publish is the one site that still needs a modeled error: it recovers the defect into a `NonRetryableError`, so a failed reply publish keeps routing the request to the DLQ.
  - **Exported signatures follow the [Deno style rule](https://docs.deno.com/runtime/contributing/style_guide/)** — max two positional arguments, trailing options object, no positional booleans:
    - `client.ack(msg, allUpTo?, options?)` → `client.ack(msg, { allUpTo?, deliveryEpoch? })`
    - `client.nack(msg, allUpTo?, requeue?, options?)` → `client.nack(msg, { allUpTo?, requeue?, deliveryEpoch? })` (requeue still defaults to true)
    - `client.publish(exchange, routingKey, content, options?)` → `client.publish({ exchange, routingKey }, content, options?)`
    - `@amqp-contract/testing`'s `publishMessage(exchange, routingKey, content, options?)` fixture → `publishMessage({ exchange, routingKey }, content, options?)`

    The typed client's `client.publish(name, message, options?)` is unaffected.

  - **`defineExchangeBinding` requires a non-empty routing key for direct/topic source exchanges.** It was the last builder still defaulting a missing key to `""` (silently unroutable); it now throws the same actionable define-time error as `definePublisher` and `defineQueueBinding`. Fanout/headers sources remain exempt.

- 6d8593b: Uniform `QueueDefinition` + per-delay-tier TTL-backoff wait queues: the `QueueEntry`/`extractQueue` split is gone and the retry schedule no longer degrades to the longest in-flight delay.

  - **`defineQueue` always returns a single uniform `QueueDefinition`** — with TTL-backoff retry it no longer returns a branded wrapper carrying wait-queue/exchange infrastructure. Access `queue.name` / `queue.type` directly. Deleted exports: `extractQueue`, `isQueueWithTtlBackoffInfrastructure`, and the `QueueEntry`, `QueueWithTtlBackoffInfrastructure`, `QueueEntryWithDeadLetterExchange` (renamed to `QueueDefinitionWithDeadLetterExchange`), `TtlBackoffRetryInfrastructure` types, plus the `__brand` machinery on queues.
  - **TTL-backoff topology is derived, never stored.** The new pure helpers `deriveTtlBackoffInfrastructure(queue)`, `ttlBackoffBaseDelay(retry, retryCount)`, and `ttlBackoffWaitQueueName(queueName, delayMs)` (with the `TtlBackoffInfrastructure` / `TtlBackoffWaitQueueDefinition` types) compute everything from `queue.retry`; `setupAmqpTopology` declares the wait queues at channel-setup time and the worker's retry pipeline publishes to them. `ContractOutput` now matches the runtime `defineContract` object exactly — no more runtime-injected `wait-exchange` / wait-queue entries that failed to typecheck.
  - **One wait queue per distinct backoff delay** (`{queue}-wait-{delayMs}ms`) fixes head-of-line blocking: RabbitMQ only dead-letters expired messages at the head of a queue, so the old single shared wait queue let a parked 60s retry block a later 1s retry — the configured schedule silently degraded to the longest in-flight delay. Each tier queue is declared with a queue-level `x-message-ttl` backstop (the jitter ceiling, `ceil(base * 1.5)`) and dead-letters back to the main queue via the default exchange; the per-message `expiration` carries the jittered delay. Within a tier, head-of-line skew is bounded by the jitter spread and is zero with `jitter: false`.
  - **The wait/retry headers exchanges are gone.** The retry copy is published straight to the tier queue via the default exchange, so the `x-wait-queue` / `x-retry-queue` routing headers are no longer stamped. Retried deliveries arrive with `fields.routingKey` set to the queue name; the original routing key is preserved in the new `x-original-routing-key` header (also stamped by classic-queue immediate-requeue republishes). The `x-retry-count` / `x-last-error` / `x-first-failure-timestamp` accounting is unchanged.
  - **`TtlBackoffRetryOptions` lost `waitQueueName` / `waitExchangeName` / `retryExchangeName`** — tier wait-queue names are derived and no longer configurable.
  - **Migration**: broker-side wait-queue names change. The old `{queue}-wait` queues and the `wait-exchange` / `retry-exchange` headers exchanges become unused after upgrading — drain them (any parked retries will still dead-letter back to their main queue when their TTL expires, as long as you leave the old topology in place until empty), then delete them.

- e479a35: Pre-3.0 audit: routing-key safety and naming/export hygiene, taken while the major window is open.

  - **`defineEventConsumer` topic routing-key overrides are now checked against the publisher's routing key at compile time.** A pattern that can never match — `defineEventConsumer(orderCreatedEvent, queue, { routingKey: "user.*" })` against a publisher on `order.created` — used to compile and silently receive nothing at runtime; it is now a type error whose message names both sides (`"Error: binding pattern 'user.*' can never match the publisher routing key 'order.created'"`). The new `MatchingBindingPattern<Pattern, PublisherKey>` type is exported; pattern matching also learned that a trailing `#` matches zero words (`order.created.#` now accepts `order.created`).
  - **Direct/topic publishers and queue bindings require a non-empty routing key at define time.** `definePublisher` silently defaulted a missing routing key to `""` and `defineQueueBinding` left it `undefined` — both silently misroute. `definePublisher`, `defineQueueBinding`, `defineEventPublisher`, and `defineCommandConsumer` (via its binding) now throw an actionable error at define time for JavaScript callers and casts. Fanout/headers exchanges are exempt (they ignore routing keys).
  - **`@amqp-contract/core`'s option types renamed**: `ConsumerOptions` → `AmqpConsumeOptions`, `PublishOptions` → `AmqpPublishOptions`. They collided with the user-facing `ConsumerOptions` (worker) and `PublishOptions` (client), which keep their names and shapes.
  - **`_internal_*` helpers moved off `@amqp-contract/core`'s root** to a new `@amqp-contract/core/internal` subpath: `_internal_getConnectionCount`, `_internal_resetConnections`, `_internal_resetTelemetryCache`. They are test-lifecycle helpers with no semver guarantee and no longer clutter the public root.
  - **`defineEventPublisher`'s `arguments` option renamed to `bindingArguments`.** It never was a publish argument — it is forwarded as the default AMQP binding arguments for that event's consumers' queue bindings (a consumer's own `arguments` option overrides it). The name now says so; `EventPublisherConfig`/`EventPublisherConfigBase` carry `bindingArguments` accordingly.
  - **Builder-result brands are now a non-exported `unique symbol`** instead of `__brand: "EventConsumerResult"`-style string fields on `EventPublisherConfig`, `EventConsumerResult`, `CommandConsumerConfig`, and `BridgedPublisherConfig` (and their `*Base` types). The brand no longer shows up in IDE hovers and cannot be forged by user code; nominal separation and the `is*` type guards behave as before. Code that constructed these config objects by hand (rather than via `defineEvent*` / `defineCommand*`) no longer compiles — use the builders.

### Minor Changes

- 5493fdb: Remove redundant API surface and collapse duplicated definitions.

  **Breaking — removed exports**

  Each removal below has an exact, equal-effort replacement already in the public
  API. Anything without one was kept, whether or not the library itself used it.

  - `@amqp-contract/worker`: `isRetryableError` and `isNonRetryableError` were
    1:1 with `error instanceof RetryableError` / `instanceof NonRetryableError`,
    and both classes are exported. `retryable(message, cause)` and
    `nonRetryable(message, cause)` were 1:1 with `new RetryableError(...)` /
    `new NonRetryableError(...)`. `isHandlerError` is **kept** — `HandlerError` is
    a union type with no runtime counterpart, so no `instanceof` can replace it.
  - `@amqp-contract/core`: `AmqpClient._resetConnectionCacheForTesting()`, a
    second path to `_internal_resetConnections` from `@amqp-contract/core/internal`.
    Both are `@internal` with no semver guarantee.

  **Non-breaking**

  - `defineExchange` collapses four near-identical overloads into one generic
    signature; the return type still narrows on `type`.
  - `defineEventPublisher`, `defineEventConsumer`, `defineCommandConsumer` and
    `defineCommandPublisher` merge their byte-identical fanout and headers
    overloads into a single keyless-exchange signature. `defineCommandPublisher`
    now returns the caller's exact exchange type rather than the widened union.
  - `AmqpClient.waitForConnect` uses `Promise.race` with `AbortSignal.timeout`
    instead of a hand-rolled `setTimeout` race, so a pending connect timer no
    longer holds the event loop open.
  - The AsyncAPI generator converts each message schema once per channel instead
    of twice.
  - Internal cleanups with no API impact: shared `settleAll` helper in
    `setupAmqpTopology`, shared publish-instrumentation helper in the client,
    encoding lookup table in the worker's decompressor, one shared vhost request
    helper in the testing fixture, and removal of a redundant `try`/`catch` around
    telemetry calls that already swallow internally.

### Patch Changes

- f59fc23: Update the AsyncAPI package for compatibility with zod 4.6.5's datetime schema
  output.
- 519c670: Internal cleanup from enabling all `@unthrown/oxlint` rules (`no-throw` and `prefer-ensure` on top of the recommended set): redundant `Promise<Result<...>>` return annotations dropped in favor of inference, and every deliberate `throw` site now carries a targeted lint disable naming its reason. No runtime behavior change.
- a7f8d54: Apply the formatter output required by `oxfmt` 0.65.0, keeping the generated mapped-type layout in sync with the updated toolchain and preventing CI drift.
- 502156c: Pin runtime dependencies to exact versions and bump `amqplib` to 2.2.0.
- Updated dependencies [9222c06]
- Updated dependencies [a80a3d7]
- Updated dependencies [22ea72b]
- Updated dependencies [cb1a120]
- Updated dependencies [519c670]
- Updated dependencies [a7f8d54]
- Updated dependencies [502156c]
- Updated dependencies [5493fdb]
- Updated dependencies [7f406c6]
- Updated dependencies [8b50784]
- Updated dependencies [6d8593b]
- Updated dependencies [d30cbf3]
- Updated dependencies [7f406c6]
- Updated dependencies [e479a35]
- Updated dependencies [9729fa6]
- Updated dependencies [aab360d]
- Updated dependencies [5a43c93]
- Updated dependencies [783f6f9]
- Updated dependencies [9aae6a2]
  - @amqp-contract/contract@3.0.0

## 3.0.0-beta.13

### Patch Changes

- @amqp-contract/contract@3.0.0-beta.13

## 3.0.0-beta.12

### Patch Changes

- Updated dependencies [5a43c93]
  - @amqp-contract/contract@3.0.0-beta.12

## 3.0.0-beta.11

### Patch Changes

- 502156c: Pin runtime dependencies to exact versions and bump `amqplib` to 2.2.0.
- Updated dependencies [502156c]
  - @amqp-contract/contract@3.0.0-beta.11

## 3.0.0-beta.10

### Patch Changes

- f59fc23: Update the AsyncAPI package for compatibility with zod 4.6.5's datetime schema
  output.
- @amqp-contract/contract@3.0.0-beta.10

## 3.0.0-beta.9

### Patch Changes

- @amqp-contract/contract@3.0.0-beta.9

## 3.0.0-beta.8

### Major Changes

- cb1a120: **Contract**

  - `defineQueueBinding` / `defineExchangeBinding` now throw when a binding on a
    **direct** exchange uses a `*` or `#` segment. A direct exchange matches keys
    literally, so such a binding receives nothing — on a direct dead-letter
    exchange it passed the DLX routability guard while every rejected message was
    discarded. Bind the exact key, or make the exchange `topic`.
  - Quorum queues with `retry: { mode: "immediate-requeue" }` now get
    `x-delivery-limit: maxRetries + 1` in their queue arguments. RabbitMQ 4.x
    defaults the quorum delivery limit to 20 and dead-letters past it, so with
    `maxRetries >= 20` the broker used to dead-letter before the worker's retry
    budget was spent. An explicit `x-delivery-limit` is kept; one below
    `maxRetries + 1` is rejected at define time. **Migration:** an existing quorum
    queue declared without the argument fails redeclaration with
    `PRECONDITION_FAILED - inequivalent arg 'x-delivery-limit'` — recreate the
    queue, or pin `arguments: { "x-delivery-limit": … }` to match what the broker
    holds.
  - Queue option errors name the queue and the remedy, e.g.
    `Queue "orders": exclusive is not supported on quorum queues (the default type). Set type: "classic" on this queue.`
    `maxPriority` must now be an integer. The `maxPriority`-on-quorum error and the
    type docs no longer claim quorum queues cannot prioritise: they honor the
    per-message `priority` natively on RabbitMQ 4.0+ with no queue argument
    (`x-max-priority` is classic-only).
  - `defineEventPublisher`, `defineEventConsumer`, `defineCommandConsumer` and
    `defineCommandPublisher` are single generic signatures instead of overload sets,
    so a mistake is reported against the options (`Property 'routingKey' is
    missing`, `'routingKey' does not exist in type …`) instead of "DirectExchangeDefinition
    is not assignable to FanoutExchangeDefinition | HeadersExchangeDefinition".
    Every valid call keeps its inferred type. Explicit type arguments, if you passed
    any, follow the new parameter order.
  - New `defineDeadLetterQueue(dlx, name, options?)` returns `{ queue, binding }`:
    it binds `#` on a topic dead-letter exchange, no key on fanout/headers, and
    requires the exact key on direct.
  - `extractConsumer`, `isBridgedPublisherConfig`, `isCommandConsumerConfig`,
    `isEventConsumerResult`, `isEventPublisherConfig`,
    `deriveTtlBackoffInfrastructure`, `ttlBackoffBaseDelay` and
    `ttlBackoffWaitQueueName` are available from `@amqp-contract/contract/internal`;
    the root exports are deprecated aliases.

  **AsyncAPI**

  - New `vhost` generator option (default `"/"`, previously hardcoded).
  - Schemas implementing Standard JSON Schema (`~standard.jsonSchema` — Zod 4,
    ArkType) are converted natively (draft-07) and need no converter; they take
    precedence over `schemaConverters`, which remain the fallback (e.g. Valibot).
    Generated payloads can differ slightly (Zod adds a `pattern` for `datetime()`,
    ArkType drops its `$schema` marker).
  - `@orpc/openapi` is no longer a dependency. `schemaConverters` is typed with
    the package's own structural `SchemaConverter`, which oRPC converters satisfy.

### Patch Changes

- Updated dependencies [cb1a120]
- Updated dependencies [aab360d]
  - @amqp-contract/contract@3.0.0-beta.8

## 3.0.0-beta.7

### Patch Changes

- a7f8d54: Apply the formatter output required by `oxfmt` 0.65.0, keeping the generated mapped-type layout in sync with the updated toolchain and preventing CI drift.
- Updated dependencies [a7f8d54]
  - @amqp-contract/contract@3.0.0-beta.7

## 3.0.0-beta.6

### Minor Changes

- 5493fdb: Remove redundant API surface and collapse duplicated definitions.

  **Breaking — removed exports**

  Each removal below has an exact, equal-effort replacement already in the public
  API. Anything without one was kept, whether or not the library itself used it.

  - `@amqp-contract/worker`: `isRetryableError` and `isNonRetryableError` were
    1:1 with `error instanceof RetryableError` / `instanceof NonRetryableError`,
    and both classes are exported. `retryable(message, cause)` and
    `nonRetryable(message, cause)` were 1:1 with `new RetryableError(...)` /
    `new NonRetryableError(...)`. `isHandlerError` is **kept** — `HandlerError` is
    a union type with no runtime counterpart, so no `instanceof` can replace it.
  - `@amqp-contract/core`: `AmqpClient._resetConnectionCacheForTesting()`, a
    second path to `_internal_resetConnections` from `@amqp-contract/core/internal`.
    Both are `@internal` with no semver guarantee.

  **Non-breaking**

  - `defineExchange` collapses four near-identical overloads into one generic
    signature; the return type still narrows on `type`.
  - `defineEventPublisher`, `defineEventConsumer`, `defineCommandConsumer` and
    `defineCommandPublisher` merge their byte-identical fanout and headers
    overloads into a single keyless-exchange signature. `defineCommandPublisher`
    now returns the caller's exact exchange type rather than the widened union.
  - `AmqpClient.waitForConnect` uses `Promise.race` with `AbortSignal.timeout`
    instead of a hand-rolled `setTimeout` race, so a pending connect timer no
    longer holds the event loop open.
  - The AsyncAPI generator converts each message schema once per channel instead
    of twice.
  - Internal cleanups with no API impact: shared `settleAll` helper in
    `setupAmqpTopology`, shared publish-instrumentation helper in the client,
    encoding lookup table in the worker's decompressor, one shared vhost request
    helper in the testing fixture, and removal of a redundant `try`/`catch` around
    telemetry calls that already swallow internally.

### Patch Changes

- Updated dependencies [5493fdb]
  - @amqp-contract/contract@3.0.0-beta.6

## 3.0.0-beta.5

### Major Changes

- 8b50784: Pre-3.0 audit: one decision point for a full write buffer, and Deno-style exported signatures.

  - **`AmqpClient.publish` / `sendToQueue` return `AsyncResult<void, never>`** (was `AsyncResult<boolean, never>`). The channel wrapper's boolean `false` (write buffer full) used to be re-triaged four different ways downstream; it is now absorbed inside core and surfaces as a Defect with a `TechnicalError` cause ("channel write buffer full"), like every other publish-side infrastructure failure. The worker's RPC reply publish is the one site that still needs a modeled error: it recovers the defect into a `NonRetryableError`, so a failed reply publish keeps routing the request to the DLQ.
  - **Exported signatures follow the [Deno style rule](https://docs.deno.com/runtime/contributing/style_guide/)** — max two positional arguments, trailing options object, no positional booleans:

    - `client.ack(msg, allUpTo?, options?)` → `client.ack(msg, { allUpTo?, deliveryEpoch? })`
    - `client.nack(msg, allUpTo?, requeue?, options?)` → `client.nack(msg, { allUpTo?, requeue?, deliveryEpoch? })` (requeue still defaults to true)
    - `client.publish(exchange, routingKey, content, options?)` → `client.publish({ exchange, routingKey }, content, options?)`
    - `@amqp-contract/testing`'s `publishMessage(exchange, routingKey, content, options?)` fixture → `publishMessage({ exchange, routingKey }, content, options?)`

    The typed client's `client.publish(name, message, options?)` is unaffected.

  - **`defineExchangeBinding` requires a non-empty routing key for direct/topic source exchanges.** It was the last builder still defaulting a missing key to `""` (silently unroutable); it now throws the same actionable define-time error as `definePublisher` and `defineQueueBinding`. Fanout/headers sources remain exempt.

- 6d8593b: Uniform `QueueDefinition` + per-delay-tier TTL-backoff wait queues: the `QueueEntry`/`extractQueue` split is gone and the retry schedule no longer degrades to the longest in-flight delay.

  - **`defineQueue` always returns a single uniform `QueueDefinition`** — with TTL-backoff retry it no longer returns a branded wrapper carrying wait-queue/exchange infrastructure. Access `queue.name` / `queue.type` directly. Deleted exports: `extractQueue`, `isQueueWithTtlBackoffInfrastructure`, and the `QueueEntry`, `QueueWithTtlBackoffInfrastructure`, `QueueEntryWithDeadLetterExchange` (renamed to `QueueDefinitionWithDeadLetterExchange`), `TtlBackoffRetryInfrastructure` types, plus the `__brand` machinery on queues.
  - **TTL-backoff topology is derived, never stored.** The new pure helpers `deriveTtlBackoffInfrastructure(queue)`, `ttlBackoffBaseDelay(retry, retryCount)`, and `ttlBackoffWaitQueueName(queueName, delayMs)` (with the `TtlBackoffInfrastructure` / `TtlBackoffWaitQueueDefinition` types) compute everything from `queue.retry`; `setupAmqpTopology` declares the wait queues at channel-setup time and the worker's retry pipeline publishes to them. `ContractOutput` now matches the runtime `defineContract` object exactly — no more runtime-injected `wait-exchange` / wait-queue entries that failed to typecheck.
  - **One wait queue per distinct backoff delay** (`{queue}-wait-{delayMs}ms`) fixes head-of-line blocking: RabbitMQ only dead-letters expired messages at the head of a queue, so the old single shared wait queue let a parked 60s retry block a later 1s retry — the configured schedule silently degraded to the longest in-flight delay. Each tier queue is declared with a queue-level `x-message-ttl` backstop (the jitter ceiling, `ceil(base * 1.5)`) and dead-letters back to the main queue via the default exchange; the per-message `expiration` carries the jittered delay. Within a tier, head-of-line skew is bounded by the jitter spread and is zero with `jitter: false`.
  - **The wait/retry headers exchanges are gone.** The retry copy is published straight to the tier queue via the default exchange, so the `x-wait-queue` / `x-retry-queue` routing headers are no longer stamped. Retried deliveries arrive with `fields.routingKey` set to the queue name; the original routing key is preserved in the new `x-original-routing-key` header (also stamped by classic-queue immediate-requeue republishes). The `x-retry-count` / `x-last-error` / `x-first-failure-timestamp` accounting is unchanged.
  - **`TtlBackoffRetryOptions` lost `waitQueueName` / `waitExchangeName` / `retryExchangeName`** — tier wait-queue names are derived and no longer configurable.
  - **Migration**: broker-side wait-queue names change. The old `{queue}-wait` queues and the `wait-exchange` / `retry-exchange` headers exchanges become unused after upgrading — drain them (any parked retries will still dead-letter back to their main queue when their TTL expires, as long as you leave the old topology in place until empty), then delete them.

- e479a35: Pre-3.0 audit: routing-key safety and naming/export hygiene, taken while the major window is open.

  - **`defineEventConsumer` topic routing-key overrides are now checked against the publisher's routing key at compile time.** A pattern that can never match — `defineEventConsumer(orderCreatedEvent, queue, { routingKey: "user.*" })` against a publisher on `order.created` — used to compile and silently receive nothing at runtime; it is now a type error whose message names both sides (`"Error: binding pattern 'user.*' can never match the publisher routing key 'order.created'"`). The new `MatchingBindingPattern<Pattern, PublisherKey>` type is exported; pattern matching also learned that a trailing `#` matches zero words (`order.created.#` now accepts `order.created`).
  - **Direct/topic publishers and queue bindings require a non-empty routing key at define time.** `definePublisher` silently defaulted a missing routing key to `""` and `defineQueueBinding` left it `undefined` — both silently misroute. `definePublisher`, `defineQueueBinding`, `defineEventPublisher`, and `defineCommandConsumer` (via its binding) now throw an actionable error at define time for JavaScript callers and casts. Fanout/headers exchanges are exempt (they ignore routing keys).
  - **`@amqp-contract/core`'s option types renamed**: `ConsumerOptions` → `AmqpConsumeOptions`, `PublishOptions` → `AmqpPublishOptions`. They collided with the user-facing `ConsumerOptions` (worker) and `PublishOptions` (client), which keep their names and shapes.
  - **`_internal_*` helpers moved off `@amqp-contract/core`'s root** to a new `@amqp-contract/core/internal` subpath: `_internal_getConnectionCount`, `_internal_resetConnections`, `_internal_resetTelemetryCache`. They are test-lifecycle helpers with no semver guarantee and no longer clutter the public root.
  - **`defineEventPublisher`'s `arguments` option renamed to `bindingArguments`.** It never was a publish argument — it is forwarded as the default AMQP binding arguments for that event's consumers' queue bindings (a consumer's own `arguments` option overrides it). The name now says so; `EventPublisherConfig`/`EventPublisherConfigBase` carry `bindingArguments` accordingly.
  - **Builder-result brands are now a non-exported `unique symbol`** instead of `__brand: "EventConsumerResult"`-style string fields on `EventPublisherConfig`, `EventConsumerResult`, `CommandConsumerConfig`, and `BridgedPublisherConfig` (and their `*Base` types). The brand no longer shows up in IDE hovers and cannot be forged by user code; nominal separation and the `is*` type guards behave as before. Code that constructed these config objects by hand (rather than via `defineEvent*` / `defineCommand*`) no longer compiles — use the builders.

### Patch Changes

- Updated dependencies [a80a3d7]
- Updated dependencies [22ea72b]
- Updated dependencies [8b50784]
- Updated dependencies [6d8593b]
- Updated dependencies [d30cbf3]
- Updated dependencies [e479a35]
- Updated dependencies [9729fa6]
- Updated dependencies [783f6f9]
- Updated dependencies [9aae6a2]
  - @amqp-contract/contract@3.0.0-beta.5

## 3.0.0-beta.4

### Major Changes

- 7f406c6: Pre-3.0 API review: breaking changes taken while the major window is open.

  - **`defineHandler` / `defineHandlers` / `defineMiddleware` → `declareHandler` / `declareHandlers` / `declareMiddleware`.** The family convention (shared with temporal-contract) is `define*` for contract authoring and `declare*` for implementation-side APIs, making the contract boundary visible in the name.
  - **`defineRpc` error map entries are now `{ data: schema, message? }`** instead of `defineMessage(schema)`. `data` is the raw Standard Schema for the error payload; the optional `message` is a default human-readable message used when the handler constructs the error without one (and as the client-side fallback when a reply carries none).
  - **`defineContract` accepts standalone topology**: top-level `exchanges`, `queues`, and `bindings` entries declare resources with no publisher/consumer attached (a DLQ bound to the auto-extracted DLX, audit queues). Dead-letter exchanges and TTL-backoff infrastructure are auto-extracted for standalone queues exactly as for consumer queues.
  - **Worker `middleware` accepts an array** (first = outermost), composed like `composeMiddleware(...)`. Pre-compose with `composeMiddleware` when you want stepwise context types inferred.
  - **`worker.close()` now drains in-flight handlers** before closing the channel (their acks land; completed work is not redelivered), bounded by a new `drainTimeoutMs` option (default `DEFAULT_DRAIN_TIMEOUT_MS` = 30 s; `null` waits forever).
  - **Worker `ConsumerOptions` is now a curated subset** (`prefetch`, `priority`, `arguments`, `consumerTag`, `exclusive`). `noAck` is gone — it silently broke the ack-exactly-once and retry/DLQ invariants.
  - **RPC handler response types use the schema's _input_** (defaults optional, transforms not yet applied) — the worker validates before replying, matching the existing RPC error-data convention.
  - **Invalid `connectTimeoutMs`** (NaN, 0, negative, Infinity) now surfaces as a Defect from `create()` instead of silently disabling the timeout. Pass `null` to disable.
  - **Testing fixture wait options renamed**: `{ nbEvents, timeout }` → `{ count, timeoutMs }`, aligning with the library-wide `timeoutMs` convention. The fixture record is exported as `AmqpTestFixtures`, the wait options as `WaitForMessagesOptions`; the package now exposes `./package.json`.
  - **`@amqp-contract/asyncapi`: `failOnMissingConverter` defaults to `true`** — a spec that silently degrades schemas to `{ type: "object" }` placeholders lies to its consumers. It generates AsyncAPI 3.1 (docs previously claimed 3.0).
  - **Deprecated `_*ForTesting` aliases removed** from `@amqp-contract/core` (`_resetConnectionsForTesting`, `_getConnectionCountForTesting`, `_resetTelemetryCacheForTesting`) — use the `_internal_*` forms.
  - **Export hygiene**: `RetryOptions`, `NoneRetryOptions`, `DefineQueueOptionsWithDeadLetterExchange`, `QueueEntryWithDeadLetterExchange`, `RpcErrorDefinition`, `InferSchemaInput`, `InferSchemaOutput` (contract); `PublishError`, `CallError`, `ClientInferCallError` (client); `AnyWorkerMiddleware`, `DEFAULT_DRAIN_TIMEOUT_MS` (worker); `isTechnicalError`, `isMessageValidationError` guards (core). Client and worker re-export `Logger`, `LoggerContext`, `TelemetryProvider`, and `TechnicalError` so naming an option type never forces a direct dependency on core. `defineCommandPublisher` now preserves literal routing-key types. All packages declare `sideEffects: false`.

### Patch Changes

- 519c670: Internal cleanup from enabling all `@unthrown/oxlint` rules (`no-throw` and `prefer-ensure` on top of the recommended set): redundant `Promise<Result<...>>` return annotations dropped in favor of inference, and every deliberate `throw` site now carries a targeted lint disable naming its reason. No runtime behavior change.
- Updated dependencies [519c670]
- Updated dependencies [7f406c6]
- Updated dependencies [7f406c6]
  - @amqp-contract/contract@3.0.0-beta.4

## 3.0.0-beta.3

### Patch Changes

- @amqp-contract/contract@3.0.0-beta.3

## 3.0.0-beta.2

### Patch Changes

- @amqp-contract/contract@3.0.0-beta.2

## 3.0.0-beta.1

### Patch Changes

- @amqp-contract/contract@3.0.0-beta.1

## 3.0.0-beta.0

### Major Changes

- 9222c06: Adopt unthrown v5 (beta): error combinators and `match`'s `err` handler now take a ts-pattern matcher callback; peer bumped to `^5.0.0-beta.3`.

### Patch Changes

- Updated dependencies [9222c06]
  - @amqp-contract/contract@3.0.0-beta.0

## 2.4.0

### Patch Changes

- Updated dependencies [7dda7f4]
- Updated dependencies [8b69031]
  - @amqp-contract/contract@2.4.0

## 2.3.0

### Patch Changes

- @amqp-contract/contract@2.3.0

## 2.2.0

### Patch Changes

- Updated dependencies [bfc138c]
  - @amqp-contract/contract@2.2.0

## 2.1.0

### Patch Changes

- Updated dependencies [a8628d5]
  - @amqp-contract/contract@2.1.0

## 2.0.0

### Patch Changes

- Updated dependencies [8707df1]
  - @amqp-contract/contract@2.0.0

## 1.0.0

### Minor Changes

- 4d574c6: Declare `engines.node: ">=22.19"` on all publishable packages. `undici@8.4.1` (transitively required via `@amqp-contract/testing` → `testcontainers`) requires Node `>=22.19.0`; consumers now see this constraint at install time instead of silently inheriting it.

### Patch Changes

- Updated dependencies [d5fec7e]
- Updated dependencies [4ed4abe]
  - @amqp-contract/contract@1.0.0

## 0.25.0

### Minor Changes

- abc6de3: Correctness fixes from a project audit. All six packages bump together
  (`fixed` group) — most changes land in `core` and `worker`, but the version
  move covers the whole release.

  **Worker — retry message safety (`packages/worker/src/retry.ts`)**

  - `publishForRetry` now publishes the retry copy _first_ and only acks the
    original delivery if the publish is confirmed. Previously the original was
    ack'd before the publish was attempted: a publish failure (channel buffer
    full, channel error, etc.) would lose the message — the broker had already
    discarded the delivery and no retry copy was ever sent. On a publish
    failure the original is now left un-ack'd so amqp-connection-manager (or
    the broker on channel close) can redeliver it.

  **Worker — jitter range (`packages/worker/src/retry.ts`)**

  - The TTL-backoff retry jitter formula is now `delay * (0.5 + Math.random())`
    giving a symmetric `[0.5x, 1.5x]` range with mean 1.0x. The previous
    formula `0.5 + Math.random() * 0.5` produced `[0.5x, 1.0x]` (mean 0.75x)
    and never overshot — a one-sided bias, not real jitter. The clamp against
    `maxDelayMs` now runs _after_ jitter so the upper jitter bound cannot push
    the calculated delay past the configured maximum. **User-visible change**:
    the average retry delay under jitter increases by ~33% (0.75x → 1.0x of
    the configured base) and individual delays may now exceed the
    pre-clamp base by up to 50%.

  **Worker — double-ack guard (`packages/worker/src/worker.ts`)**

  - The defensive `nack(requeue=false)` in the consume callback's catch-all is
    now skipped if the message has already been ack'd or nack'd by the
    dispatch path. Previously a throw from anywhere _after_ the success-path
    `ack` (most notably the telemetry tail) would land in the catch-all and
    nack the same delivery tag — RabbitMQ then closed the channel with
    `406 PRECONDITION_FAILED`. Telemetry calls in the dispatch tail are also
    now wrapped in a try/catch so an instrumentation bug cannot crash the
    consume loop.

  **Core — `PublishOptions.timeout` removed (`packages/core/src/amqp-client.ts`)**

  - **Breaking-shaped change** (shipped as minor under 0.x): the `timeout`
    field on `PublishOptions` has been removed. It was a stale type-level
    declaration that suggested a publish-level timeout this library does not
    meaningfully provide. Code passing `timeout` will now fail to typecheck;
    remove the option (or move to `amqp-connection-manager`'s channel-level
    `publishTimeout` if you actually need it).

  **Core — `ConsumerOptions.prefetch` now wired up (`packages/core/src/amqp-client.ts`)**

  - `AmqpClient.consume(...)` now applies `options.prefetch` via
    `channel.prefetch(count, false)` registered on the channel wrapper _before_
    the consume call (so the value is in effect when the consumer starts and
    is reapplied on channel reconnect). The value is also stripped from the
    options handed to `channelWrapper.consume(...)` since `prefetch` is not a
    valid `amqplib` `Options.Consume` field. The `prefetch` option advertised
    on the worker's per-handler tuple form is now actually applied.

  **Core — connection key URL ordering (`packages/core/src/connection-manager.ts`)**

  - Added an inline comment confirming that URL list order is intentionally
    part of the pooled-connection key. `['a','b']` and `['b','a']` continue to
    get different pooled connections because the URL list is a failover list
    with the first entry as the preferred broker — sorting would silently
    merge those into one connection and pin one caller's preference onto the
    other. No behaviour change.

- bf08a27: Close public-API gaps surfaced by the audit:
  - `defineHandler` / `defineHandlers` now accept RPC names in addition to consumer names. The handler type for `defineHandler` is inferred from the contract — consumer names yield `WorkerInferConsumerHandler`, RPC names yield `WorkerInferRpcHandler`. `defineHandlers` is typed against `WorkerInferHandlers<TContract>`, which already spans `consumers ∪ rpcs`. Runtime validation walks both sets and the error message lists both.
  - The RPC-side `Infer*` helpers and the unified handlers type are now re-exported from `@amqp-contract/worker`: `WorkerInferHandlers`, `WorkerInferRpcHandler`, `WorkerInferRpcHandlerEntry`, `WorkerInferRpcConsumedMessage`, `WorkerInferRpcRequest`, `WorkerInferRpcResponse`, `WorkerInferRpcHeaders`. This makes the worker package symmetrical with the client package's RPC-side exports.
  - `HandlerError` is now an abstract base class (`error instanceof HandlerError` works). `RetryableError` and `NonRetryableError` extend it, and the `name` property still discriminates so exhaustive narrowing in user code keeps working. Public type signature is unchanged (a class can be used as a type).
  - **Removed** `WorkerInferConsumerHandlers` (was `@deprecated` for one cycle). Use `WorkerInferHandlers` instead — same shape, accurate name.

### Patch Changes

- Updated dependencies [abc6de3]
- Updated dependencies [bf08a27]
  - @amqp-contract/contract@0.25.0

## 0.24.0

### Minor Changes

- 91a9d47: Replace `@swan-io/boxed` with `neverthrow` for the public Result/async API.

  **Breaking.** Public method signatures change from `Future<Result<T, E>>` to `ResultAsync<T, E>`. Handlers must now return `ResultAsync<void, HandlerError>` (regular consumers) or `ResultAsync<TResponse, HandlerError>` (RPCs).

  Migration cheat-sheet:

  | Before (`@swan-io/boxed`)             | After (`neverthrow`)                  |
  | ------------------------------------- | ------------------------------------- |
  | `Future.value(Result.Ok(x))`          | `okAsync(x)`                          |
  | `Future.value(Result.Error(e))`       | `errAsync(e)`                         |
  | `Result.Ok(x)` / `Result.Error(e)`    | `ok(x)` / `err(e)`                    |
  | `Future.fromPromise(p).mapError(fn)`  | `ResultAsync.fromPromise(p, fn)`      |
  | `f.mapOk(fn)` / `f.mapError(fn)`      | `f.map(fn)` / `f.mapErr(fn)`          |
  | `f.flatMapOk(fn)` / `f.flatMapError`  | `f.andThen(fn)` / `f.orElse(fn)`      |
  | `f.tapOk(fn)` / `f.tapError(fn)`      | `f.andTee(fn)` / `f.orTee(fn)`        |
  | `r.match({ Ok, Error })`              | `r.match(okFn, errFn)` (positional)   |
  | `Future.all([...])` of Result-Futures | `ResultAsync.combine([...])`          |
  | `await x.resultToPromise()` (unwrap)  | `(await x)._unsafeUnwrap()`           |
  | `await x.toPromise()` (Result wrap)   | `await x` (`ResultAsync` is thenable) |
  | `result.isError()`                    | `result.isErr()`                      |

  `Future` semantics that are not preserved: laziness and cancellation. `ResultAsync` is eager and Promise-backed. None of the library internals depended on Future-side cancel.

### Patch Changes

- Updated dependencies [91a9d47]
  - @amqp-contract/contract@0.24.0

## 0.23.1

### Patch Changes

- 1cf3b2d: Pin `amqplib` back to the `0.10.x` line (was `1.0.3`). The `1.x` series ships breaking API changes that the worker and client paths haven't been validated against; staying on `0.10.9` keeps runtime behaviour aligned with what's covered by the integration tests and what `amqp-connection-manager@5` expects.

  Workspace housekeeping with no user-visible impact: top-level `pnpm` settings in `pnpm-workspace.yaml` are now under the correct keys (the previous `settings:` nested block was silently ignored by pnpm 9+), and a `peerDependencyRules.ignoreMissing` entry is added for `search-insights` — VitePress bundles `@docsearch/react` even when the docs site uses `provider: "local"`, and the missing peer was tripping `strictPeerDependencies` once the settings actually took effect.

- Updated dependencies [1cf3b2d]
  - @amqp-contract/contract@0.23.1

## 0.23.0

### Minor Changes

- 91959fb: Harden the worker dispatch loop, surface AMQP topology details in the AsyncAPI generator, and tighten a few public defaults.

  **Worker**

  - The consume callback is now wrapped in a defensive try/catch — a handler that throws synchronously (or an unexpected fault inside the dispatch chain) no longer leaves messages neither acked nor nacked. The message is logged and nacked with `requeue=false` so a configured DLX still receives it.
  - Schema validation and parse errors take an explicit DLQ path and never enter the queue's retry pipeline. Retrying a malformed payload cannot succeed, so the previous behaviour wasted retry budget on guaranteed failures.
  - RPC reply-side failures (missing `replyTo`, missing `correlationId`, response schema failure, reply publish failure) now return `NonRetryableError` instead of being swallowed or surfacing as `RetryableError`. The original message lands in the DLQ for inspection rather than being silently retried against a caller that has already gone away.
  - The retry re-publish path respects `properties.contentType`: only round-trip JSON payloads, pass binary content through unchanged.

  **Contract**

  - `defineContract` now throws when two publishers/consumers reference the same exchange or queue _name_ with conflicting definitions (e.g. different `type`, `durable`, or `retry` settings). Identical re-declarations continue to deduplicate silently — the common pattern of one exchange flowing into the contract through both a publisher and a consumer is unaffected.

  **Core**

  - `AmqpClient.connectTimeoutMs` defaults to 30 s (`DEFAULT_CONNECT_TIMEOUT_MS`). Pass `null` to opt back into the legacy "wait forever" behaviour. Avoids hangs on misconfigured URLs or down brokers.
  - `ConnectionManagerSingleton` is no longer part of the public API. Use the underscore-prefixed `_resetConnectionsForTesting` and `_getConnectionCountForTesting` helpers instead.
  - New `recordLateRpcReply` telemetry helper and `amqp.client.rpc.late_reply` counter. The client uses it whenever a reply arrives without a matching pending call (caller already timed out / cancelled / unknown correlationId), and elevates the corresponding log from `debug` to `warn`.
  - The OpenTelemetry instrumentation scope version is now sourced from `package.json` instead of a hardcoded constant.

  **AsyncAPI**

  - Queue channels surface dead-lettering via `x-dead-letter-exchange` / `x-dead-letter-routing-key` in the AMQP binding's `arguments`, the queue description summarises DLX + retry mode, and an `x-amqp-retry` extension carries the structured retry config.
  - Exchange channels surface bridge / e2e bindings via the description (`forwards to '…'`, `receives from '…'`) and an `x-amqp-exchange-bindings` extension so cross-domain topology is visible in the generated spec.
  - New `failOnMissingConverter` generator option throws when a payload schema cannot be converted instead of falling back to a generic `{ type: "object" }` placeholder. Recommended for CI pipelines.

  **Docs**

  - New guide pages: `error-model`, `retry-strategies`, `bridge-exchanges`. New example: `command-pattern`. `worker-usage` now leads with `defineHandler`. `CONTRIBUTING` documents the changesets-driven release workflow.

### Patch Changes

- Updated dependencies [91959fb]
  - @amqp-contract/contract@0.23.0

## 0.22.0

### Patch Changes

- Updated dependencies [203ad3a]
  - @amqp-contract/contract@0.22.0

## 0.21.0

### Minor Changes

- Retry system and configuration normalization

  ### **Changes Overview**

  #### 🔄 **Retry System Overhaul**
  1. **None retry**
  - Introduced new `none` retry option to represent the "no retry" mode
  - Changed queue builder default from `ttl-backoff` retry to `none` retry
  - Removed implicit TTL-backoff infrastructure creation when no retry config specified
  - Worker error handler now detects `none` retry mode and rejects failed messages without retry
  - Aligns with "explicit over implicit" configuration philosophy
  2. **Immediate-requeue retry**
  - Migrated from `quorum-native` (quorum-only) to `immediate-requeue` (universal)
  - Now works with both quorum and classic queues
  - Improved handling: quorum uses native `x-delivery-count`, classic uses custom headers
  - Simplified API: `maxRetries` parameter replaces `deliveryLimit`
  3. **TTL-backoff via headers exchanges**
  - Replaced DLX routing with headers exchange infrastructure
  - Preserves original routing keys through retry flow
  - Eliminates dangerous infinite retry loop behavior
  - Configurable infrastructure names (`waitQueueName`, `waitExchangeName`, `retryExchangeName`)

  #### ⚙️ **Configuration Normalization**
  4. **Exchange configuration normalization**
  - Exchange `type` defaults to `topic` (most used)
  - `durable` defaults to `true` (production-friendly)
  - Added support for headers exchange types
  - Reduced verbosity while supporting all exchange types
  5. **Queue configuration normalization**
  - Queue `type` defaults to `quorum` (modern choice)
  - `durable` defaults to `true` (production-friendly)
  - `autoDelete` mode restricted to classic queues only (like `exclusive` and `maxPriority`)
  - Better type safety and runtime validation of queue options
  - Removed over-specific queue definition helpers: `defineQuorumQueue()`, `defineTtlBackoffQueue()`
  - Removed `deliveryLimit` in favor of `maxRetries`
  - Retry config consolidated at queue level

  #### 🎯 **New Features**
  6. **Default publish/consumer options**
  - Added `defaultPublishOptions` to `TypedAmqpClient`
    - Set once, applies to all publishes (can be overridden per-call)
    - `persistent` defaults to `true` (production-friendly)
  - Added `defaultConsumerOptions` to `TypedAmqpWorker`
    - Set once, applies to all consumers (can be overridden per-consumer handler)
  - Removed custom prefetch implementation in favor of built-in configuration in `amqp-connection-manager`
  - Eliminates configuration repetition across codebase

  #### 🐛 **Type Safety Improvements**
  7. **Handler type safety fix**
  - Consumer handler payloads and headers now properly typed from schema output types
  - Removed unnecessary type extraction utilities

  ***

  ### **Breaking Changes**

  ⚠️ **Users upgrading will need to:**

  1. Configure TTL-backoff explicitly, since queues now default to no retry
  2. Migrate TTL-backoff queue names if using custom infrastructure naming
  3. Change `mode: "quorum-native"` to `mode: "immediate-requeue"`
  4. Replace `deliveryLimit` with `maxRetries` in retry config
  5. Replace `type` parameter from `defineExchange()` calls with `type` options property (defaults to `topic`)
  6. Replace `defineQuorumQueue()` and `defineTtlBackoffQueue()` helpers with generic `defineQueue()`

  ***

  ### **Before/After Examples**

  **Exchange Definition**

  ```typescript
  // Before
  defineExchange("orders", "topic", { durable: true });

  // After
  defineExchange("orders"); // topic + durable by default
  ```

  **Queue Definition**

  ```typescript
  // Before
  defineQueue("orders", { durable: true });

  // After
  defineQueue("orders"); // quorum + durable by default
  ```

  **Retry Configuration**

  ```typescript
  // Before: TTL-backoff created automatically
  defineQueue("orders"); // Had retry: ttl-backoff by default

  // After: No retry by default
  defineQueue("orders"); // Now has no retry by default

  // To enable TTL-backoff retry, explicitly opt-in:
  defineQueue("orders", {
    retry: { mode: "ttl-backoff", maxRetries: 3 },
  });

  // Before: "quorum-native" with deliveryLimit (for quorum queues only)
  defineQueue("orders", {
    type: "quorum",
    deliveryLimit: 3,
    retry: { mode: "quorum-native" },
  });

  // After: "immediate-requeue" with maxRetries (for any queue)
  defineQueue("orders", {
    retry: { mode: "immediate-requeue", maxRetries: 3 },
  });
  ```

  **Default Publish/Consumer Options**

  ```typescript
  // Default publish options in client
  const client = await TypedAmqpClient.create({
    contract,
    urls: ["amqp://localhost"],
    defaultPublishOptions: { priority: 5 },
  });

  // Default consumer options in worker
  const worker = await TypedAmqpWorker.create({
    contract,
    handlers,
    urls: ["amqp://localhost"],
    defaultConsumerOptions: { prefetch: 10 },
  });
  ```

  ***

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.21.0

## 0.20.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.20.0

## 0.19.0

### Patch Changes

- @amqp-contract/contract@0.19.0

## 0.18.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.18.0

## 0.17.0

### Patch Changes

- Updated dependencies [22242a4]
  - @amqp-contract/contract@0.17.0

## 0.16.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.16.0

## 0.15.0

### Minor Changes

- Simplify contract definition API and preserve literal types in ContractOutput

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.15.0

## 0.14.0

### Minor Changes

- feat: add Event/Command Pattern API for intuitive messaging patterns

  ### New Features

  **Event Pattern** - For broadcasting events to multiple consumers:

  - `defineEventPublisher(exchange, message, options)` - Define an event publisher
  - `defineEventConsumer(eventPublisher, queue, options)` - Subscribe to an event (auto-generates binding)

  **Command Pattern** - For task queues with single consumer:

  - `defineCommandConsumer(queue, exchange, message, options)` - Define a command consumer (auto-generates binding)
  - `defineCommandPublisher(commandConsumer, options)` - Create a publisher for a command

  **Helper Functions**:

  - `extractConsumer(entry)` - Extract ConsumerDefinition from any ConsumerEntry type

  ### Breaking Changes
  - Removed `definePublisherFirst` and `defineConsumerFirst` (replaced by Event/Command patterns)

  ### Example

  ```typescript
  // Event pattern: one publisher, many consumers
  const orderCreated = defineEventPublisher(ordersExchange, orderMessage, {
    routingKey: "order.created",
  });

  const processOrder = defineEventConsumer(orderCreated, orderQueue);
  const notifyOrder = defineEventConsumer(orderCreated, notificationQueue);

  // Command pattern: many publishers, one consumer
  const shipOrder = defineCommandConsumer(shippingQueue, ordersExchange, shipMessage, {
    routingKey: "order.ship",
  });

  const sendShipOrder = defineCommandPublisher(shipOrder);

  // Use in contract - bindings are auto-generated
  const contract = defineContract({
    exchanges: { orders: ordersExchange },
    queues: { orderQueue, notificationQueue, shippingQueue },
    publishers: { orderCreated, sendShipOrder },
    consumers: { processOrder, notifyOrder, shipOrder },
  });
  ```

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.14.0

## 0.13.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.13.0

## 0.12.0

### Minor Changes

- ## New Features

  ### Testing Package Exports
  - Added main export entry point for `@amqp-contract/testing` - users can now `import { it, globalSetup } from '@amqp-contract/testing'`

  ### OpenTelemetry Documentation
  - Added comprehensive OpenTelemetry observability guide covering traces, metrics, and configuration

  ### CI Improvements
  - Added security audit job to CI pipeline
  - Added bundle size monitoring with GitHub Step Summary reporting

  ## Improvements

  ### Contract Package Refactoring
  - Split `builder.ts` (1,911 lines) into modular files for better maintainability:
    - `builder/exchange.ts` - defineExchange
    - `builder/queue.ts` - defineQueue, extractQueue
    - `builder/message.ts` - defineMessage
    - `builder/binding.ts` - defineQueueBinding, defineExchangeBinding
    - `builder/publisher.ts` - definePublisher
    - `builder/consumer.ts` - defineConsumer
    - `builder/contract.ts` - defineContract
    - `builder/publisher-first.ts` - definePublisherFirst
    - `builder/consumer-first.ts` - defineConsumerFirst
    - `builder/ttl-backoff.ts` - defineTtlBackoffRetryInfrastructure
    - `builder/routing-types.ts` - RoutingKey, BindingPattern types
  - All existing imports continue to work (backward compatible)

  ### Worker Package
  - Improved compression validation error messages with helpful context:
    - Shows received encoding
    - Lists supported encodings (gzip, deflate)
    - Suggests checking publisher configuration

  ## Security
  - Fixed high severity vulnerability in `preact` dependency (CVE in vitepress transitive dependency)

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.12.0

## 0.11.0

### Minor Changes

- feat: move retry configuration from worker to contract level

  **Breaking Change:** Retry configuration has moved from handler-level to queue-level.

  ### Before (0.10.x)

  ```typescript
  const worker = await TypedAmqpWorker.create({
    contract,
    handlers: {
      processOrder: [handler, { retry: { maxRetries: 3, initialDelayMs: 1000 } }],
    },
    urls: ["amqp://localhost"],
  });
  ```

  ### After (0.11.0)

  ```typescript
  // Configure retry at queue level in the contract
  const orderQueue = defineQueue("order-processing", {
    deadLetter: { exchange: dlx },
    retry: {
      mode: "ttl-backoff",
      maxRetries: 3,
      initialDelayMs: 1000,
    },
  });

  // Worker no longer specifies retry options
  const worker = await TypedAmqpWorker.create({
    contract,
    handlers: {
      processOrder: handler,
    },
    urls: ["amqp://localhost"],
  });
  ```

  ### Key Changes
  - **Retry types moved to contract package**: `RetryOptions`, `TtlBackoffRetryOptions`, `QuorumNativeRetryOptions` are now exported from `@amqp-contract/contract`
  - **Queue-level retry configuration**: Use `retry` option in `defineQueue()` instead of handler tuples
  - **Automatic TTL-backoff infrastructure**: `defineContract()` automatically generates wait queues and bindings for TTL-backoff mode
  - **`extractQueue()` helper**: Use this to access queue properties from `QueueWithTtlBackoffInfrastructure` wrapper
  - **Removed `setupWaitQueues`**: Wait queues are now created by `setupAmqpTopology` like any other queue

  ### Migration Guide
  1. Move `retry` configuration from handler options to queue definition
  2. Add `mode: "ttl-backoff"` or `mode: "quorum-native"` to your retry config
  3. Remove handler tuple syntax `[handler, { retry: ... }]` - just use `handler` directly
  4. Use `extractQueue()` when accessing queue properties if using TTL-backoff mode

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.11.0

## 0.10.0

### Patch Changes

- Automatically bind main queue to DLX for retry flow

  The worker now automatically creates a binding from the Dead Letter Exchange (DLX) to the main queue using the queue name as the routing key. This completes the retry flow: DLX → wait queue → DLX → main queue.

  Users no longer need to manually create a `waitBinding` in their contracts when implementing retry logic. The binding is now handled automatically by the worker setup process.

- Updated dependencies
  - @amqp-contract/contract@0.10.0

## 0.9.0

### Minor Changes

- Add OpenTelemetry instrumentation for spans and metrics

  This release adds comprehensive OpenTelemetry instrumentation support for AMQP operations:

  - **Automatic tracing**: Distributed tracing spans for publish and consume operations with semantic conventions following OpenTelemetry standards
  - **Metrics collection**: Counters and histograms for message throughput and latency monitoring
  - **Optional dependency**: OpenTelemetry is an optional peer dependency that is gracefully loaded when available
  - **Zero configuration**: Instrumentation automatically integrates with your existing OpenTelemetry setup
  - **Semantic conventions**: Follows OpenTelemetry messaging semantic conventions for AMQP/RabbitMQ

  Key features:

  - Producer and consumer spans with proper span kinds
  - Message metadata tracking (message ID, routing key, delivery tag, payload size)
  - Error tracking with error types and attributes
  - Performance metrics for publish and consume operations
  - Compatible with any OpenTelemetry-compliant APM solution

  See the documentation for configuration details and usage examples.

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.9.0

## 0.8.0

### Patch Changes

- @amqp-contract/contract@0.8.0

## 0.7.0

### Minor Changes

- Release version 0.7.0 with runtime message compression support for AMQP payloads.

  This release adds the ability to compress messages at runtime using gzip or deflate algorithms. Key features include:

  - Added `CompressionAlgorithm` type supporting 'gzip' and 'deflate'
  - Added optional `compression` parameter to the `publish()` method for runtime compression
  - Automatic decompression in workers based on content-encoding header
  - Backward compatible - no compression by default
  - New sample demonstrating compression usage

  See PR #225 for complete details.

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.7.0

## 0.6.0

### Minor Changes

- Restructure repository to follow vitest pattern with docs as workspace package

  This release includes a major refactoring of the repository structure:

  - Move documentation to workspace package for better integration
  - Simplify docs build workflow
  - Remove orchestration scripts in favor of turbo
  - Improve overall project organization following vitest pattern

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.6.0

## 0.5.0

### Minor Changes

- Add routing key parameters with type validation for all exchange types

  This release introduces comprehensive routing key parameter support with compile-time type validation:

  **New Features:**

  - Added routing key parameter support for topic and direct exchanges
  - Implemented type-level validation for routing keys and binding patterns
    - `RoutingKey<T>` type validates routing key format and character set
    - `BindingPattern<T>` type validates AMQP pattern syntax (\*, #)
    - `MatchingRoutingKey<Pattern, Key>` validates key matches pattern
  - Enhanced `definePublisherFirst` and `defineConsumerFirst` functions:
    - `createPublisher()` accepts routing key parameter for topic exchanges
    - `createConsumer()` accepts optional routing key pattern
  - Routing key validation ensures AMQP compliance at compile-time:
    - Validates allowed characters (a-z, A-Z, 0-9, -, \_)
    - Validates proper segment formatting with dot separators
    - Implements AMQP topic exchange pattern matching logic

  **Type Safety Improvements:**

  - When consumer uses pattern with wildcards (e.g., "order.\*"), publishers can use any matching string
  - When consumer uses concrete key, publishers must use exact same key
  - When publisher uses concrete key, consumers can use any pattern
  - Pattern matching logic:
    - `*` matches exactly one word
    - `#` matches zero or more words

  **Usage Example:**

  ```typescript
  // Topic exchange with routing key parameters
  const consumer = defineConsumerFirst(
    topicExchange,
    "order.*", // Pattern with wildcard
    orderSchema,
  );

  // Publishers can specify concrete keys matching the pattern
  const publisher = consumer.createPublisher("order.created");

  // Or define publisher first with concrete key
  const publisher2 = definePublisherFirst(
    topicExchange,
    "order.updated", // Concrete routing key
    orderSchema,
  );

  // Consumers can subscribe with any pattern
  const consumer2 = publisher2.createConsumer("order.*");
  ```

  This feature provides end-to-end type safety for routing keys and binding patterns, catching configuration errors at compile time rather than runtime.

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.5.0

## 0.4.0

### Minor Changes

- Release version 0.4.0

  This release includes stability improvements and prepares the packages for wider adoption.

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.4.0

## 0.3.5

### Patch Changes

- @amqp-contract/contract@0.3.5

## 0.3.4

### Patch Changes

- Add generic type parameters to NestJS module forRoot/forRootAsync methods

  This change replaces ConfigurableModuleBuilder with manual forRoot/forRootAsync implementations that support generic type parameters. This enables full type safety for worker handlers and client publishers based on the specific contract type.

  **BREAKING CHANGE**: MODULE_OPTIONS_TOKEN is now a Symbol instead of string|symbol union

- Updated dependencies
  - @amqp-contract/contract@0.3.4

## 0.3.3

### Patch Changes

- @amqp-contract/contract@0.3.3

## 0.3.2

### Patch Changes

- Add optional Logger interface for message publishing and consumption

  This release introduces an optional Logger interface that allows users to integrate their preferred logging framework with amqp-contract:

  **New Features:**

  - Added `Logger` interface in `@amqp-contract/core` with debug, info, warn, and error methods
  - Added `LoggerContext` type for structured logging context
  - Client and Worker now accept an optional `logger` option to enable message logging
  - NestJS modules support logger injection

  **Usage:**

  ```typescript
  // Simple console logger implementation
  const logger: Logger = {
    debug: (message, context) => console.debug(message, context),
    info: (message, context) => console.info(message, context),
    warn: (message, context) => console.warn(message, context),
    error: (message, context) => console.error(message, context),
  };

  // Use with client
  const client = await TypedAmqpClient.create({
    contract,
    urls,
    logger,
  });

  // Use with worker
  const worker = await TypedAmqpWorker.create({
    contract,
    urls,
    logger,
  });
  ```

- Updated dependencies
  - @amqp-contract/contract@0.3.2

## 0.3.1

### Patch Changes

- @amqp-contract/contract@0.3.1

## 0.3.0

### Minor Changes

- Add waitForConnectionReady feature

  This release introduces connection readiness handling with the following changes:

  **Breaking Changes:**

  - `TypedAmqpClient.create()` now returns `Future<Result<TypedAmqpClient, TechnicalError>>` instead of directly returning the client instance
  - `TypedAmqpWorker.create()` now returns `Future<Result<TypedAmqpWorker, TechnicalError>>` instead of directly returning the worker instance

  **New Features:**

  - Added `waitForConnectionReady()` method to ensure AMQP connection is established before operations
  - Improved error handling with explicit Result types for connection failures

  **Migration Guide:**
  Update your client/worker creation code to handle the new async Result type:

  Before:

  ```typescript
  const client = TypedAmqpClient.create({ contract, urls });
  ```

  After:

  ```typescript
  const result = await TypedAmqpClient.create({ contract, urls });
  if (result.isError()) {
    // Handle connection error
    console.error("Failed to create client:", result.getError());
    return;
  }
  const client = result.get();
  ```

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.3.0

## 0.2.1

### Patch Changes

- Documentation improvements including TypeDoc-generated API documentation and standardized package READMEs with badges and documentation links.
- Updated dependencies
  - @amqp-contract/contract@0.2.1

## 0.2.0

### Minor Changes

- Extract AMQP setup logic into core package

  This release introduces a new `@amqp-contract/core` package that centralizes AMQP infrastructure setup logic. The core package provides a `setupInfra` function that handles the creation of exchanges, queues, and bindings, eliminating code duplication across client and worker packages.

  **New Features:**

  - New `@amqp-contract/core` package with centralized AMQP setup logic
  - `setupInfra` function for creating exchanges, queues, and bindings from contract definitions

  **Changes:**

  - Updated `@amqp-contract/client` to use core setup function
  - Updated `@amqp-contract/worker` to use core setup function
  - All packages are now versioned together as a fixed group

  **Migration:**
  No breaking changes. Existing code will continue to work as before. The core package is used internally by client and worker packages.

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.2.0

## 0.1.4

### Patch Changes

- @amqp-contract/contract@0.1.4

## 0.1.3

### Patch Changes

- Add exchange-to-exchange binding support
- Updated dependencies
  - @amqp-contract/contract@0.1.3

## 0.1.2

### Patch Changes

- Fix: configurable module type
- Updated dependencies
  - @amqp-contract/contract@0.1.2

## 0.1.1

### Patch Changes

- 498358d: Patch version bump for all packages
- Updated dependencies [498358d]
  - @amqp-contract/contract@0.1.1

## 0.1.0

### Patch Changes

- @amqp-contract/contract@0.1.0

## 0.0.6

### Patch Changes

- Release version 0.0.6 for all packages
- Updated dependencies
  - @amqp-contract/contract@0.0.6

## 0.0.5

### Patch Changes

- Refactor to use factory pattern with static create() methods. Remove unnecessary type casts and improve internal implementation.
- Updated dependencies
  - @amqp-contract/contract@0.0.5

## 0.0.4

### Patch Changes

- Release version 0.0.4
- Updated dependencies
  - @amqp-contract/contract@0.0.4

## 0.0.3

### Patch Changes

- Documentation updates and API improvements for 0.0.4 release
- Updated dependencies
  - @amqp-contract/contract@0.0.3

## 0.0.2

### Patch Changes

- Release version 0.0.2
- Updated dependencies
  - @amqp-contract/contract@0.0.2
