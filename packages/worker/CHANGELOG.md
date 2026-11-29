# @amqp-contract/worker

## 3.1.0

### Patch Changes

- Updated dependencies [593d27f]
  - @amqp-contract/core@3.1.0
  - @amqp-contract/contract@3.1.0

## 3.0.1

### Patch Changes

- 7f31b42: `TypedAmqpClient.create` and `TypedAmqpWorker.create` now answer `Err(ConnectionError)` within `connectTimeoutMs` against a broker that accepts the TCP connection but never answers the AMQP handshake. They used to hang for as long as the peer kept the socket open.

  - With `urls`, each dial gets amqplib's socket timeout (`connectionOptions.connectionOptions.timeout`) of half `connectTimeoutMs`, so the dial fails with `connect ETIMEDOUT` before the deadline and that is the error's cause. A timeout you set yourself is kept; `connectTimeoutMs: null` sets none. The effective socket timeout is part of the options a pooled connection is keyed on, so clients (or workers) share one only when theirs agree.
  - Releasing the last lease on a pooled connection that is not connected no longer waits for its in-flight dial and the reconnect delay after it. `close()` on a client or worker that is still dialing, for example with `connectTimeoutMs: null`, now returns at once.

- Updated dependencies [7f31b42]
  - @amqp-contract/core@3.0.1
  - @amqp-contract/contract@3.0.1

## 3.0.0

### Major Changes

- 9222c06: Adopt unthrown v5 (beta): error combinators and `match`'s `err` handler now take a ts-pattern matcher callback; peer bumped to `^5.0.0-beta.3`. _(Written during the beta. As released: the handler key is `errCases` — see the error-model reference — and the peer is a stable `unthrown` 5.x.)_
- 2667b75: `TypedAmqpWorker.create` and `TypedAmqpClient.create` report an unreachable
  broker as a typed `Err` — the new `ConnectionError` — where it used to arrive as
  a `Defect` carrying a `TechnicalError`.

  An unreachable broker is the **anticipated** failure of dialing one: a wrong
  URL, a rotated credential, a cluster that has not come up yet. Every one of
  those is an operator's business rather than a bug in the caller, which is the
  definition of this library's `Err` channel. The defect channel keeps its
  meaning — the failures nobody anticipated — and a connection LOST later, during
  a publish or a delivery, is still one of those.

  What it buys a start-up path is the triage it could not have before. Reaching
  this failure used to mean recovering EVERY defect, which also swallowed genuine
  bugs raised while the graph was being built (the `@btravstack/amqp-worker`
  starter, in the btravstack/start repository, carries exactly that blanket
  `recoverDefect` and can now drop it):

  ```ts
  const started = await TypedAmqpWorker.create({ contract, handlers, urls }).match({
    ok: (worker) => worker,
    errCases: (matcher) =>
      matcher.with(P.tag("@amqp-contract/ConnectionError"), (error) => {
        logger.error({ error }, "broker unreachable");
        process.exitCode = 1;
        return undefined;
      }),
    defect: (cause) => {
      logger.error({ cause }, "bug while starting up");
      process.exitCode = 70;
      return undefined;
    },
  });
  ```

  **The compiler catches every call site**: `create(...)` no longer has an empty
  error channel, so `.get()` stops compiling on it — `.getOrThrow()` is the
  mechanical migration, and a `match` is the point. `close()` is unchanged and
  keeps `.get()`.

  `ConnectionError` and `isConnectionError` are exported from
  `@amqp-contract/core` and re-exported by both the client and the worker.

  Closes #645.

- a297dfd: Consumers now prefetch 10 messages by default instead of AMQP's unlimited,
  bounding in-flight memory and the redelivery burst on a worker crash. Set
  `prefetch` to a number to tune it, or `"unbounded"` to restore the previous
  behavior.
- ef447ed: Channels now set a 30s `publishTimeout` by default. Publishes issued during a
  broker outage previously buffered without bound and their promises never
  settled. Set `publishTimeoutMs` to tune it, or `publishTimeoutMs: null` to
  disable.

  The timeout surfaces on the **defect** channel, not as a modelled error: publish
  models only `MessageValidationError`, so a timed-out publish will not appear in
  `errCases` and will panic `.get()` / `.getOrThrow()`. Code with a `defect` arm it
  believed unreachable should expect to reach it during an outage.

  Note also that a timed-out publish may still have reached the broker — the
  timeout drops the message from the unconfirmed set locally, it does not recall
  it. Retrying in response can therefore duplicate.

- ea015ac: Handlers take **one record** — `{ input, context, errors, raw, retryable,
  nonRetryable }`, where `input` is the validated `{ payload, headers }` — with
  that message repeated as a second positional parameter. It was
  `({ payload, headers }, rawMessage, { context, errors })`: the raw amqplib
  delivery moved onto the record as `raw`, and the message is reachable from
  either place.

  oRPC is the reference shape for this family, being the most widely used of the
  three transports a `@btravstack/*` application composes: a developer arriving
  here has more likely seen `({ errors, input })` than either of the others —
  down to the word, since oRPC's `ProcedureHandlerOptions` carries `input` and
  its handler still takes it positionally, which is exactly the pair of spellings
  offered here. The mint and compose calls already agreed across the three; the leaf a
  developer types by hand did not, and it is the one they relearn per transport.
  `@temporal-contract`'s activity leaf moves with it.

  It is also what makes the AMQP triage site the same SHAPE as the other two, and
  that half is not cosmetic: `retryable` and `nonRetryable` ride the helpers
  record beside `errors`, so a handler that wants "infrastructure comes back"
  reaches for the constructor it was handed instead of importing `RetryableError`
  and constructing it by hand.

  ```ts
  processOrder: ({ retryable, input: { payload } }) =>
    fromPromise(save(payload), (cause) => retryable("database unavailable", cause)),
  ```

  They sit BESIDE `errors` rather than inside it: `errors` is the
  contract-declared error map — `errors.ORDER_NOT_FOUND({ orderId })` — which is
  what it means on the other two transports, and folding the framework's own two
  into that namespace would both break the mirror and collide with a declared code
  called `retryable`.

  ```diff
  - processOrder: ({ payload }) => save(payload),
  + processOrder: ({ input: { payload } }) => save(payload),
  - handleFailed: ({ payload }, rawMessage) => log(rawMessage.properties.headers),
  + handleFailed: ({ raw, input: { payload } }) => log(raw.properties.headers),
  - getOrder: ({ payload }, _raw, { errors }) => lookup(payload, errors),
  + getOrder: ({ errors, input: { payload } }) => lookup(payload, errors),
  ```

  The message is on the helpers record as well as in the second parameter, which
  is oRPC's own shape — `ProcedureHandlerOptions` carries `input` and the handler
  still takes it positionally — so both spellings are the same call:

  ```ts
  getOrder: ({ errors, input }) => lookup(input.payload, errors),
  getOrder: ({ errors, input: { payload } }) => lookup(payload, errors),
  ```

  A handler that reads its payload fails to compile until it is swapped, since
  the first parameter is the helpers record now; one that ignores its message
  keeps compiling with a parameter whose name lies — grep the handlers object for
  a leaf whose first parameter is neither `_` nor a helpers destructuring. A
  handler that wants only its message is `({ input: { payload } }) => ...`, with no placeholder to spell.

  Closes #670.

- eddd1b0: One message codec, in core. JSON encoding, compression, decompression and the
  inbound size guard now live in a single module that the client (publish and
  RPC replies) and the worker (consume) share, instead of three copies that could
  drift apart.

  Breaking: the inbound size cap drops from 64 MiB to **16 MiB**
  (`DEFAULT_MAX_MESSAGE_BYTES`, exported from core — RabbitMQ 4's own default
  `max_message_size`), and it now applies to **uncompressed** bodies too, not
  only to what a compressed body inflates to. An over-cap message is a defect and
  follows the poison-message DLQ path. Raise it with the worker's
  `maxMessageBytes` option if you publish larger messages (`maxDecompressedBytes`
  still works as a deprecated alias).

  RPC replies are decoded through the same codec, so a reply carrying a
  `contentEncoding` is now decompressed rather than failing to parse.

- 1acd68b: The DLX-less poison-message log changed text, and a _declared_ drop moved from
  `warn` to `info`. **If you alert on the old string, that alert will silently
  stop firing** — the new `warn` uses different wording and fires in strictly
  fewer cases.

  Old — two outcomes, level `warn`:

  - `Queue does not have DLX configured - message will be lost on nack` —
    `retry.ts`, terminal nack after retries are exhausted or skipped
  - `Queue does not have DLX configured - poison message will be lost on nack` —
    `worker.ts`, payload/header validation failure

  New — **three** outcomes, because "no DLX" now splits into declared and
  undeclared:

  | Queue                      | Level  | Message                                                                                                                                                                                                                            |
  | -------------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | has a DLX                  | `info` | `Sending message to DLQ` (`retry.ts` only; the validation path nacks without logging and lets the DLX do its job)                                                                                                                  |
  | no DLX, `onPoison: "drop"` | `info` | `Discarding message: queue is declared onPoison: "drop" and has no DLX` (`retry.ts`)<br>`Discarding poison message: queue is declared onPoison: "drop" and has no DLX` (`worker.ts`)                                               |
  | no DLX, no `onPoison`      | `warn` | `Queue has no dead-letter exchange and no onPoison declaration - message will be lost on nack` (`retry.ts`)<br>`Queue has no dead-letter exchange and no onPoison declaration - poison message will be lost on nack` (`worker.ts`) |

  "Has a DLX" means what `defineContract`'s poison-loss check means by it —
  `deadLetter: { exchange: … }` **or** an `x-dead-letter-exchange` set through the
  raw `arguments` passthrough. Both sites ask one shared predicate, so a queue the
  builder accepts as dead-lettering is never logged as an undeclared loss and
  never described as discarded.

  Structured fields are unchanged (`queueName`, `deliveryTag`; plus
  `consumerName` on the validation path).

  Why the split: `defineContract` now rejects any consumed queue that has neither
  a `deadLetter` nor `onPoison: "drop"`, so the `info` lines are reachable only on
  a queue whose author declared the drop. A warning that fires on correct,
  intentional configuration is noise, and noise is how real warnings get ignored.
  The `warn` survives for the case that is still a genuine accident: a hand-built
  `ContractDefinition` that bypassed `defineContract` and carries neither. The
  event is always logged, because a directly-nacked message carries no `x-death`
  header and this line is the only record it ever arrived.

  Also: `sendToDLQ` no longer logs `Sending message to DLQ` on a queue that has no
  DLQ. The three outcomes are mutually exclusive log lines.

  **If you migrated by broker policy** (`rabbitmqctl set_policy … dead-letter-exchange`)
  rather than by a `deadLetter` queue argument, your contract still declares
  `onPoison: "drop"`, so the worker logs the _discard_ line while the broker is in
  fact dead-lettering the message correctly. The log describes what the contract
  knows, not what the broker does. Nothing is lost; the line is expected.

  To keep an alert on genuine unexpected loss, alert on the new `warn` wording, or
  better on the `defineContract` throw at deploy time — it fires before a message
  is ever published.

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

- 770811e: A broker-side publish failure is now a modeled `Err` — the new `PublishError` —
  where it used to arrive as a `Defect` carrying a `TechnicalError`.

  `AmqpClient.publish` / `sendToQueue`, `TypedAmqpClient.publish` and
  `TypedAmqpClient.call` report `PublishError` on the `E` channel, with a
  `reason` discriminant naming what core observed:

  - `"timeout"` — the message sat buffered past `publishTimeoutMs`;
  - `"nacked"` — the broker refused it (`basic.nack`);
  - `"channel-closed"` — the channel closed before the message was confirmed.

  A full write buffer is **not** a failure: amqp-connection-manager resolves a
  confirm-channel publish with `false` only after the broker confirmed the
  message, so `publish` answers `Ok` (and logs the backpressure at `debug`)
  instead of inviting a duplicate republish. The worker acks the original after
  a confirmed retry publish, and acks an RPC request after a confirmed reply, in
  that case too.

  A broker that is down or overloaded is an operational condition a publisher is
  expected to handle, not a bug. Genuine bugs (an unencodable payload, a
  rejection core cannot classify) stay on the defect channel.

  Migration: every exhaustive matcher over `publish()` / `call()` errors gains a
  case — `P.tag(PublishError.tag)` — and `.get()` on core's `AmqpClient.publish`
  / `sendToQueue` result no longer compiles (its `E` is no longer `never`; use
  `.getOrThrow()` or handle the error). The client's interceptor error union formerly exported as
  `PublishError` (then just `MessageValidationError`) is renamed
  `ClientPublishError` (`MessageValidationError | PublishError`); `CallError`
  gains `PublishError`. `PublishError` and `PublishFailureReason` are exported
  from core and re-exported by the client.

- 0c5b3c6: RPC servers only reply to allowed addresses, and never retry a request.

  - **`replyTo` allowlist.** By default the worker publishes a reply only to
    RabbitMQ direct reply-to (`amq.rabbitmq.reply-to`, delivered as
    `amq.rabbitmq.reply-to.<token>`) — what `client.call()` uses. A request with
    any other `replyTo` is dead-lettered with the reason logged instead of being
    answered, so a forged request can no longer make the worker publish into an
    arbitrary queue through the default exchange. Allow other reply queues with
    `TypedAmqpWorker.create({ rpc: { allowReplyTo: (replyTo) => boolean } })`.
  - **No retry for RPC requests.** A `RetryableError` from an RPC handler now
    dead-letters the request even when its queue has a `retry` config: the
    caller waits on a `timeoutMs` shorter than most backoffs, so a retry re-ran
    the handler for nobody.

- afc5ddc: A client and a worker no longer share a TCP connection by default.

  The process-wide connection pool is now partitioned: `TypedAmqpClient` draws
  from a `"client"` pool and `TypedAmqpWorker` from a `"worker"` pool, so the
  same URLs give a publisher and a consumer two connections. RabbitMQ blocks a
  publishing connection under a memory or disk alarm; a consumer sharing it
  would stop acking along with it. Clients still share among themselves, and
  workers among themselves.

  - `AmqpClient` gains `connectionPool` (the pool partition, default
    `"default"`) and `connection` — an `AmqpConnectionManager` you own, which
    the client only opens a channel on and never closes. `urls` becomes
    optional: pass exactly one of `urls` or `connection`.
  - `TypedAmqpClient.create` accepts `connection` too (the new
    `ConnectionSource` type, exported from core and client). Hand the same
    connection to a client and a worker to share one explicitly.

- 55a66e3: The worker adopts the core client's options and lifecycle.

  - **Role-scoped topology.** The worker declares only what its consumers need —
    the queues it consumes (with their retry wait queues, the bindings into them
    and the exchanges those bind to) plus their dead-letter exchanges and DLQs —
    instead of the whole contract (core's new `workerTopology`, from
    `@amqp-contract/core/internal`). A `topology` option takes the same
    `TopologyMode` as the client: `"assert"` (default), `"passive"` or `"none"`.
  - **`connection`** — pass a caller-owned `AmqpConnectionManager` instead of
    `urls` (`ConnectionSource`, like the client). It is borrowed, never closed.
  - **`worker.isConnected()`** for readiness probes.
  - **`maxMessageBytes`** replaces `maxDecompressedBytes` (it caps plain bodies
    too); the old name still works and is deprecated.
  - **Trace context.** Handlers (and `createContext`, middleware) run with the
    consume span active, so their own spans and any message they publish nest
    under it.
  - `RetryableError` / `NonRetryableError` expose a static `tag`
    (`P.tag(RetryableError.tag)`) and a stack headed by their name and message.
  - The worker re-exports `PublishError`, `PublishFailureReason`,
    `TopologyMode` and `ConnectionSource`.

- 2a79b8a: Every delivery now ends in one modeled outcome — acked, retried, requeued or
  dead-lettered — settled exactly once and read by telemetry, instead of routing
  failures through the defect channel.

  - An inbound message that fails its schema is the modeled
    `MessageValidationError` (as on the client), no longer a defect wrapping it
    in a `TechnicalError`: the consume span records `MessageValidationError` as
    its exception. It is still dead-lettered on first delivery, never retried.
  - A handler failure that was routed (retried or dead-lettered) records a
    failed consume with the handler's own error class, without a defect.
  - Defects are reserved for genuine bugs (a handler or middleware that throws)
    and are still dead-lettered.
  - Retry routing logs one decision line — `Retrying message (requeue)`,
    `Retrying message (republish)` or `Sending to DLQ: <reason>` — replacing the
    per-mode wording.

### Minor Changes

- a5ab97c: Error diagnostics:

  - A connect timeout's `ConnectionError` now carries the last `connectFailed`
    error from amqp-connection-manager as its `cause` (and names it in the
    message) — `ECONNREFUSED` or `ACCESS_REFUSED` instead of only "timed out".
    The first failed dial is also logged at `warn`, so a wrong URL shows up
    immediately rather than when the connect timeout expires.
  - Every amqp-contract error class (`TechnicalError`, `ConnectionError`,
    `MessageValidationError`, `RpcError`, `RpcTimeoutError`,
    `RpcCancelledError`) now prints its own `Name: message` at the top of its
    stack instead of a bare `Error`.
  - Each of those classes exposes its `_tag` as a static, so a matcher can write
    `P.tag(ConnectionError.tag)` instead of the raw `"@amqp-contract/…"` string.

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

- 92a1445: Handler type errors are short. A handler is checked against a small named
  alias over its resolved message — `ConsumerHandler<{ to: string; }, …>` or
  `RpcHandler<TRequest, TResponse, …>` — so an async handler, a missing return
  or a wrong payload field reports a few lines instead of the whole contract
  type (`WorkerInferConsumerHandlerEntry<ContractOutput<{ publishers: … }>>`).
  `ConsumerHandler`, `ConsumerHandlerEntry`, `RpcHandler` and `RpcHandlerEntry`
  are exported for typing a handler by its payload directly.

### Patch Changes

- 02a37eb: The `x-last-error` header stamped on a retry copy is truncated to 1024
  characters. A handler error carrying a stack or payload dump could exceed the
  broker's `frame_max` — a connection error on every retry attempt, a poison
  loop.
- e039d82: Move the `@unthrown/standard-schema` runtime dependency from 5.0.0 to 5.1.0.

  The `unthrown` peer range is unchanged (`^5.0.0`), which 5.1.0 already satisfies,
  so consumers pinned to any 5.x need no action. The bump is a minor on a
  first-party package with no API removal: the full type-test suite, unit suite and
  integration suite pass unmodified against it.

- 82c1b21: Move the `@unthrown/standard-schema` runtime dependency from 5.1.0 to 5.5.0.

  The `unthrown` peer range on `@amqp-contract/worker` is unchanged (`^5.0.0`),
  which 5.5.0 already satisfies. 5.4.0 removes four matcher patterns (`P.any` /
  `P.string` / `P.number` / `P.union`), none of which this codebase used; the full
  type-test suite, unit suite and integration suite pass unmodified against it.

- faa74f7: Bump `unthrown` to the stable `5.0.0` and raise the peer range to `^5.0.0`.

  The betas between `5.0.0-beta.7` and the release carried one change that reaches
  call sites:

  - **`tag(t)` is gone; the pattern is `P.tag(t)`** (`5.0.0-beta.9`). It was the
    only pattern constructor living loose on the root export while `P._` / `P.any`
    / `P.instanceOf` / `P.when` / `P.union` sat on the namespace, so it moved onto
    `P`. There is no alias. The pattern's type and runtime behaviour are
    unchanged — it still produces `{ _tag: t }`, still narrows to the matching
    variant with its payload, and still composes in grouped patterns and inside
    `P.union`.

    Every matcher example in these packages' TSDoc, READMEs and the docs site is
    updated. In your own code the migration is mechanical — swap `tag` for `P` in
    the `unthrown` import and prefix the call sites:

    ```diff
    - import { tag } from "unthrown";
    + import { P } from "unthrown";

      result.match({
        ok: () => {/* … */},
        errCases: (matcher) =>
    -     matcher.with(tag("@amqp-contract/MessageValidationError"), (error) => {/* … */}),
    +     matcher.with(P.tag("@amqp-contract/MessageValidationError"), (error) => {/* … */}),
        defect: (cause) => { throw cause; },
      });
    ```

  `5.0.0-beta.10` also stopped shipping sourcemaps and declaration maps (`files`
  already excluded `src/`, so the published maps were dead-ends); `beta.8`,
  `beta.11` and `beta.12` were no-ops for core, and the `5.0.0` release itself
  added nothing beyond `beta.12`. `@unthrown/vitest` moves to `5.0.0` alongside.

  The peer floor is raised to the release rather than left at a beta so consumers
  resolve the same copy these packages were built and tested against — the point
  of the peer dependency is a single shared `unthrown`.

- 4124750: Bump `unthrown` to `5.0.0-beta.5`. This tracks two beta breaking changes:
  `match`'s error handler key is renamed `err` → `errCases`, and the bare error
  combinators gained the `*Cases` suffix (`mapErr` → `mapErrCases`, `flatMapErr` →
  `flatMapErrCases`, `tapErr` → `tapErrCases`). `unthrown` also now declares
  `ts-pattern` as a peer dependency, so `ts-pattern` (`^5`) is added to the
  packages that build against unthrown. The peer range is raised to
  `^5.0.0-beta.5`.
- 7e458e0: Bump `unthrown` to `5.0.0-beta.6`, whose exhaustive matcher is now built-in
  (same `.with(…)` / `tag` / `P` call-site shape). The compression helper's
  `match` import moves from `ts-pattern` to `unthrown`; with that, `ts-pattern`
  is removed entirely (catalog entry, dependencies, devDependencies, and the
  peerDependencies added for beta.5's peer requirement) — `unthrown` has zero
  runtime dependencies, so nothing needs installing alongside it. The `unthrown`
  peer range is raised to `^5.0.0-beta.6`.
- 3c6f4ae: Bump `unthrown` to `5.0.0-beta.7` and raise the peer range to `^5.0.0-beta.7`.

  Two upstream changes, neither of which alters amqp-contract's own surface:

  - The built-in matcher gains `returnType<R>()`, pinning a match's output type so
    every branch is checked against it rather than the result widening to the
    union of the branch returns. It reaches every surface that hands out a
    matcher, including `match`'s `errCases` handler and the five `*ErrCases`
    combinators — so it is available on any amqp-contract result, but nothing here
    requires it.
  - `tapErrCases` no longer silently drops a `defect(…)` branch: it now produces a
    `Defect` whose cause is an `AggregateError` of the branch's cause and the
    observed error, matching what a `throw` in the same position already did.
    This codebase has no `tapErrCases` call sites, so nothing changed here — but a
    consumer relying on that branch being dropped will now see a `Defect` surface
    where the pipeline previously carried on with the original `Err`.

  The peer floor is raised rather than left at `beta.6` (which the caret range
  would already have admitted) so consumers resolve the same beta these packages
  were built and tested against — behaviour has shifted between betas on this
  line, and a single shared copy is the point of the peer dependency.

- 519c670: Internal cleanup from enabling all `@unthrown/oxlint` rules (`no-throw` and `prefer-ensure` on top of the recommended set): redundant `Promise<Result<...>>` return annotations dropped in favor of inference, and every deliberate `throw` site now carries a targeted lint disable naming its reason. No runtime behavior change.
- a7f8d54: Apply the formatter output required by `oxfmt` 0.65.0, keeping the generated mapped-type layout in sync with the updated toolchain and preventing CI drift.
- 61c1220: A middleware's `next({ payload: undefined })` is a substitution now, and reaches
  the payload schema like any other — where it used to be indistinguishable from
  `next({})` and silently dropped, leaving the handler running on the original
  message.

  Both the dispatcher and `composeMiddleware` used the VALUE as the sentinel
  (`opts?.payload === undefined` meaning "nothing substituted"), so the one
  payload a middleware could not substitute was `undefined` — and it failed
  quietly, in the direction that keeps processing rather than the direction that
  stops. Presence is the sentinel now: `Object.hasOwn(opts, "payload")` in the
  dispatcher, and a boxed `{ payload }` threaded through the chain.

  **Behaviour change, in the one case that was already broken.** A middleware
  calling `next({ payload: undefined })` today gets a no-op; after this it
  substitutes `undefined` and the consumer's payload schema decides — a schema
  that demands a shape rejects it and the message is dead-lettered as a
  `NonRetryableError`, the same route any other invalid substitution takes, while
  a schema admitting `undefined` hands it to the handler. `next({})` and `next()`
  are unaffected: they substitute nothing, as before.

  Closes #672.

- 502156c: Pin runtime dependencies to exact versions and bump `amqplib` to 2.2.0.
- d30cbf3: Second robustness pass from the pre-3.0 audit — correctness fixes, resource-safety guards, and internal idiom alignment. All additive or bug-fix; no further breaking changes beyond those already listed in the other pre-3.0 changesets.

  **Correctness fixes**

  - **A channel `error` event no longer crashes the process.** amqp-connection-manager's `ChannelWrapper` emits plain `'error'` events for conditions it recovers from by reconnecting (topology setup failure on connect/reconnect, publish-worker faults, consumer re-establishment). With no listener attached, Node escalated the emit to `ERR_UNHANDLED_ERROR` and the process died. `AmqpClient` now always attaches a listener that degrades the event to `logger.error`; the typed client/worker thread their logger down, and user `on('error', …)` listeners still fire. (`AmqpClientOptions` gains an optional `logger`.)
  - **A single un-composed middleware now merges its context over the `createContext` seed** instead of replacing it, so `middleware: mw` and `middleware: [mw]` behave identically (previously the bare form silently dropped every seed field).
  - **`client.publish(...)` / `client.call(...)` with a name the contract does not declare** now resolve to a `Defect` (a `TechnicalError` naming the culprit and the declared names) instead of throwing a raw `TypeError`, honoring the client's "nothing in the public API throws" contract.
  - **Reconnect-safe settles.** Delivery tags are per-channel, but a buffered retry publish or RPC reply can confirm on a _new_ channel; the follow-up ack/nack then targeted a foreign tag (channel-closing 406, or settling an unrelated delivery whose own DLQ nack was lost). `AmqpClient` now tracks a channel epoch (`currentChannelEpoch`) and skips a settle stamped with a stale epoch — the broker's redelivery preserves at-least-once.
  - **The RPC timeout stays armed through async reply validation**, so a slow or never-settling response validator can no longer leave the caller hanging past `timeoutMs`.

  **Resource-safety guards**

  - **`publishTimeoutMs`** (client and worker `create` options): bounds how long a publish may sit buffered during a broker outage before its promise settles as a `Defect`, instead of buffering unboundedly forever.
  - **`maxDecompressedBytes`** (worker `create` option, default 64 MiB): caps inbound decompression so a decompression bomb follows the poison-message DLQ path instead of exhausting memory.
  - **Connection-pool keys distinguish function-valued options** (`findServers`, amqplib `credentials`), which `JSON.stringify` dropped — two clients differing only in a callback no longer collapse onto one shared connection.
  - **`TypedAmqpWorker.create` fails fast on a handler key that names no contract entry** (a stale key from a spread, or a missed rename), before any connection is acquired, instead of silently leaving that message class unprocessed.
  - **A poison message nacked on a queue with no DLX is now logged on the validation path too**, matching the retry path's existing diagnostic. (Superseded within this same release: see the `@amqp-contract/worker` entry for the final wording and level — a _declared_ `onPoison: "drop"` is recorded at `info`, and only an undeclared loss warns.)

  **Internal idiom alignment (no observable behavior change)**

  - Adopt `@unthrown/standard-schema`'s `fromSchemaAsync` at the six hand-rolled Standard Schema validation boundaries in the client and worker.
  - Hoist the `technicalDefect` defect-mint seam into `@amqp-contract/core` (deleting the three copies), and give `safeJsonParse` the full `(cause, defect)` qualify signature so callers no longer model-then-defect.

- 7f406c6: Robustness fixes from the pre-3.0 full review.

  - **Compression was broken end-to-end**: the channel's JSON mode serialized the compressed Buffer into `'{"type":"Buffer","data":[...]}'` on the wire, so every compressed publish was DLQ'd on arrival. The client now encodes content itself (JSON for plain values, byte-for-byte for Buffers) and JSON mode is off. Retry republishing now passes the original bytes through untouched for all content types.
  - **Per-consumer `prefetch` no longer bleeds across consumers**: it now maps to amqp-connection-manager's native per-consumer prefetch, applied immediately before each `basic.consume` and re-applied per-consumer on reconnect (previously, any reconnect applied one consumer's QoS to all).
  - **Classic-queue immediate-requeue retries republish to the failing queue via the default exchange** instead of the original exchange — a fanout/topic topology no longer delivers retry duplicates (and foreign retry headers) to sibling queues.
  - **Closing a worker under load can no longer crash the process**: the defensive nack in the consume boundary is guarded (a nack racing channel teardown was an unhandled rejection), and `close()` drains in-flight handlers first.
  - **Connection pool races fixed**: releases are idempotent per-lease (a double `close()` can no longer close a shared connection under another live client), the last release removes the pool entry _before_ closing (an acquire racing it gets a fresh connection instead of a dead one), and a rejecting close no longer poisons the pool key. `AmqpClient.close()` is memoized (idempotent).
  - **Sync-throw escape hatches closed on the client**: a synchronously-throwing publish/call interceptor now resolves to a Defect instead of escaping `publish()`/`call()` as a raw throw, and all telemetry helpers swallow provider/span throws (a buggy TelemetryProvider degrades to "no telemetry" instead of poisoning the data path or converting a successful publish into a Defect). `create()` routes synchronous constructor throws to the defect channel.
  - **`handlers: { name: undefined }` now fails fast** at `create()` / `declareHandlers` with a clear error instead of defecting on every delivery.

- e076f98: Retry headers read from the wire are validated. A malformed `x-retry-count` /
  `x-delivery-count` (a string, NaN, a negative, a fraction, a table) counts as 0
  instead of bypassing the retry budget (`"abc" >= 3` is never true) or
  computing an undeclared ttl-backoff wait-queue name — which silently lost the
  retry copy, published via the default exchange without `mandatory`. A retry is
  only ever published to a declared wait-queue tier; anything else is
  dead-lettered with the reason logged. A malformed `x-first-failure-timestamp`
  or `x-original-routing-key` is replaced instead of propagated.
- d233062: A retry publish that times out or loses its channel (`PublishError` `timeout`
  / `channel-closed`) now requeues the original delivery (`nack(requeue: true)`)
  instead of flowing on as a defect that dead-lettered it — or dropped it on an
  `onPoison: "drop"` queue. The retry headers are unchanged, so the retry budget
  is intact. The log line is now `Publish for retry failed; requeueing the
  original for redelivery`.

  A retry copy the broker **nacks** (e.g. a wait queue at `x-max-length` with
  `x-overflow: reject-publish`) still dead-letters the original: the broker would
  refuse every copy, and a requeued classic-queue original is never counted, so
  requeueing would re-run the handler in an unbounded loop. The log line is
  `Publish for retry was nacked by the broker; dead-lettering the original`.

- aab360d: Publish runtime dependencies (`amqplib`, `amqp-connection-manager`, `@standard-schema/spec`, `@unthrown/standard-schema`, `testcontainers`) with caret ranges instead of exact versions, so consumers can pick up upstream patch and security releases without waiting for an amqp-contract release.
- bcbe3dc: Move `TechnicalError` out of the modeled error channel and into the **defect**
  channel. Infrastructure/transport failures (connection, publish, consume,
  cancel, close, compression/decompression, JSON parse, and thrown/rejected
  schema validators) are unexpected, so they now surface as an unthrown `Defect`
  (with a `TechnicalError` as the defect's `cause` for logging), never as a
  modeled `Err`. The `TechnicalError` class is still exported and used as the
  defect cause. Only _anticipated domain_ failures remain in `E`:
  `MessageValidationError`, `RpcError`, `RpcTimeoutError`, `RpcCancelledError`,
  and the worker's `RetryableError`/`NonRetryableError`.

  **Breaking.** Consumers that matched `P.tag("@amqp-contract/TechnicalError")` in
  an error matcher (`match`'s `errCases`, `mapErrCases`, `tapErrCases`, …) must
  move that handling to the `defect` arm of `match` (or `recoverDefect` /
  `tapDefect`). Error channels narrow accordingly: `client.publish(...)` is now
  `AsyncResult<void, MessageValidationError>`; `client.call(...)` drops
  `TechnicalError` from its union; and `create()`/`close()`/the `AmqpClient`
  operations now have an empty modeled channel (`E = never`) — extract their
  success with `.get()` (a failed one still panics on the defect) instead of
  `.getOrThrow()`.

- 0d15886: The `unthrown` peer range is now `^5.3.0` on core, client and worker alike.
  Client already required 5.3 (`fromExecutor`), and the three packages are
  installed together, so the looser `^5.0.0` on core and worker advertised a
  combination that could not run.
- Updated dependencies [fa87d3f]
- Updated dependencies [9222c06]
- Updated dependencies [a80a3d7]
- Updated dependencies [faa74f7]
- Updated dependencies [4124750]
- Updated dependencies [7e458e0]
- Updated dependencies [3c6f4ae]
- Updated dependencies [498daa7]
- Updated dependencies [a5ab97c]
- Updated dependencies [2667b75]
- Updated dependencies [32895df]
- Updated dependencies [22ea72b]
- Updated dependencies [cb1a120]
- Updated dependencies [52ae0fb]
- Updated dependencies [7c78dc0]
- Updated dependencies [a297dfd]
- Updated dependencies [ef447ed]
- Updated dependencies [519c670]
- Updated dependencies [eddd1b0]
- Updated dependencies [a7f8d54]
- Updated dependencies [502156c]
- Updated dependencies [5493fdb]
- Updated dependencies [7f406c6]
- Updated dependencies [8b50784]
- Updated dependencies [6d8593b]
- Updated dependencies [d30cbf3]
- Updated dependencies [7f406c6]
- Updated dependencies [e479a35]
- Updated dependencies [770811e]
- Updated dependencies [9729fa6]
- Updated dependencies [132b2a1]
- Updated dependencies [aab360d]
- Updated dependencies [5a43c93]
- Updated dependencies [afc5ddc]
- Updated dependencies [5e4e234]
- Updated dependencies [bcbe3dc]
- Updated dependencies [0874596]
- Updated dependencies [578f958]
- Updated dependencies [783f6f9]
- Updated dependencies [9aae6a2]
- Updated dependencies [0d15886]
- Updated dependencies [55a66e3]
  - @amqp-contract/core@3.0.0
  - @amqp-contract/contract@3.0.0

## 3.0.0-beta.13

### Patch Changes

- @amqp-contract/contract@3.0.0-beta.13
  - @amqp-contract/core@3.0.0-beta.13

## 3.0.0-beta.12

### Patch Changes

- Updated dependencies [5a43c93]
  - @amqp-contract/contract@3.0.0-beta.12
  - @amqp-contract/core@3.0.0-beta.12

## 3.0.0-beta.11

### Patch Changes

- 502156c: Pin runtime dependencies to exact versions and bump `amqplib` to 2.2.0.
- Updated dependencies [502156c]
  - @amqp-contract/contract@3.0.0-beta.11
  - @amqp-contract/core@3.0.0-beta.11

## 3.0.0-beta.10

### Patch Changes

- @amqp-contract/core@3.0.0-beta.10
  - @amqp-contract/contract@3.0.0-beta.10

## 3.0.0-beta.9

### Major Changes

- eddd1b0: One message codec, in core. JSON encoding, compression, decompression and the
  inbound size guard now live in a single module that the client (publish and
  RPC replies) and the worker (consume) share, instead of three copies that could
  drift apart.

  Breaking: the inbound size cap drops from 64 MiB to **16 MiB**
  (`DEFAULT_MAX_MESSAGE_BYTES`, exported from core — RabbitMQ 4's own default
  `max_message_size`), and it now applies to **uncompressed** bodies too, not
  only to what a compressed body inflates to. An over-cap message is a defect and
  follows the poison-message DLQ path. Raise it with the worker's
  `maxMessageBytes` option if you publish larger messages (`maxDecompressedBytes`
  still works as a deprecated alias).

  RPC replies are decoded through the same codec, so a reply carrying a
  `contentEncoding` is now decompressed rather than failing to parse.

- 770811e: A broker-side publish failure is now a modeled `Err` — the new `PublishError` —
  where it used to arrive as a `Defect` carrying a `TechnicalError`.

  `AmqpClient.publish` / `sendToQueue`, `TypedAmqpClient.publish` and
  `TypedAmqpClient.call` report `PublishError` on the `E` channel, with a
  `reason` discriminant naming what core observed:

  - `"timeout"` — the message sat buffered past `publishTimeoutMs`;
  - `"nacked"` — the broker refused it (`basic.nack`);
  - `"channel-closed"` — the channel closed before the message was confirmed.

  A full write buffer is **not** a failure: amqp-connection-manager resolves a
  confirm-channel publish with `false` only after the broker confirmed the
  message, so `publish` answers `Ok` (and logs the backpressure at `debug`)
  instead of inviting a duplicate republish. The worker acks the original after
  a confirmed retry publish, and acks an RPC request after a confirmed reply, in
  that case too.

  A broker that is down or overloaded is an operational condition a publisher is
  expected to handle, not a bug. Genuine bugs (an unencodable payload, a
  rejection core cannot classify) stay on the defect channel.

  Migration: every exhaustive matcher over `publish()` / `call()` errors gains a
  case — `P.tag(PublishError.tag)` — and `.get()` on core's `AmqpClient.publish`
  / `sendToQueue` result no longer compiles (its `E` is no longer `never`; use
  `.getOrThrow()` or handle the error). The client's interceptor error union formerly exported as
  `PublishError` (then just `MessageValidationError`) is renamed
  `ClientPublishError` (`MessageValidationError | PublishError`); `CallError`
  gains `PublishError`. `PublishError` and `PublishFailureReason` are exported
  from core and re-exported by the client.

- 0c5b3c6: RPC servers only reply to allowed addresses, and never retry a request.

  - **`replyTo` allowlist.** By default the worker publishes a reply only to
    RabbitMQ direct reply-to (`amq.rabbitmq.reply-to`, delivered as
    `amq.rabbitmq.reply-to.<token>`) — what `client.call()` uses. A request with
    any other `replyTo` is dead-lettered with the reason logged instead of being
    answered, so a forged request can no longer make the worker publish into an
    arbitrary queue through the default exchange. Allow other reply queues with
    `TypedAmqpWorker.create({ rpc: { allowReplyTo: (replyTo) => boolean } })`.
  - **No retry for RPC requests.** A `RetryableError` from an RPC handler now
    dead-letters the request even when its queue has a `retry` config: the
    caller waits on a `timeoutMs` shorter than most backoffs, so a retry re-ran
    the handler for nobody.

- afc5ddc: A client and a worker no longer share a TCP connection by default.

  The process-wide connection pool is now partitioned: `TypedAmqpClient` draws
  from a `"client"` pool and `TypedAmqpWorker` from a `"worker"` pool, so the
  same URLs give a publisher and a consumer two connections. RabbitMQ blocks a
  publishing connection under a memory or disk alarm; a consumer sharing it
  would stop acking along with it. Clients still share among themselves, and
  workers among themselves.

  - `AmqpClient` gains `connectionPool` (the pool partition, default
    `"default"`) and `connection` — an `AmqpConnectionManager` you own, which
    the client only opens a channel on and never closes. `urls` becomes
    optional: pass exactly one of `urls` or `connection`.
  - `TypedAmqpClient.create` accepts `connection` too (the new
    `ConnectionSource` type, exported from core and client). Hand the same
    connection to a client and a worker to share one explicitly.

- 55a66e3: The worker adopts the core client's options and lifecycle.

  - **Role-scoped topology.** The worker declares only what its consumers need —
    the queues it consumes (with their retry wait queues, the bindings into them
    and the exchanges those bind to) plus their dead-letter exchanges and DLQs —
    instead of the whole contract (core's new `workerTopology`, from
    `@amqp-contract/core/internal`). A `topology` option takes the same
    `TopologyMode` as the client: `"assert"` (default), `"passive"` or `"none"`.
  - **`connection`** — pass a caller-owned `AmqpConnectionManager` instead of
    `urls` (`ConnectionSource`, like the client). It is borrowed, never closed.
  - **`worker.isConnected()`** for readiness probes.
  - **`maxMessageBytes`** replaces `maxDecompressedBytes` (it caps plain bodies
    too); the old name still works and is deprecated.
  - **Trace context.** Handlers (and `createContext`, middleware) run with the
    consume span active, so their own spans and any message they publish nest
    under it.
  - `RetryableError` / `NonRetryableError` expose a static `tag`
    (`P.tag(RetryableError.tag)`) and a stack headed by their name and message.
  - The worker re-exports `PublishError`, `PublishFailureReason`,
    `TopologyMode` and `ConnectionSource`.

- 2a79b8a: Every delivery now ends in one modeled outcome — acked, retried, requeued or
  dead-lettered — settled exactly once and read by telemetry, instead of routing
  failures through the defect channel.

  - An inbound message that fails its schema is the modeled
    `MessageValidationError` (as on the client), no longer a defect wrapping it
    in a `TechnicalError`: the consume span records `MessageValidationError` as
    its exception. It is still dead-lettered on first delivery, never retried.
  - A handler failure that was routed (retried or dead-lettered) records a
    failed consume with the handler's own error class, without a defect.
  - Defects are reserved for genuine bugs (a handler or middleware that throws)
    and are still dead-lettered.
  - Retry routing logs one decision line — `Retrying message (requeue)`,
    `Retrying message (republish)` or `Sending to DLQ: <reason>` — replacing the
    per-mode wording.

### Minor Changes

- a5ab97c: Error diagnostics:

  - A connect timeout's `ConnectionError` now carries the last `connectFailed`
    error from amqp-connection-manager as its `cause` (and names it in the
    message) — `ECONNREFUSED` or `ACCESS_REFUSED` instead of only "timed out".
    The first failed dial is also logged at `warn`, so a wrong URL shows up
    immediately rather than when the connect timeout expires.
  - Every amqp-contract error class (`TechnicalError`, `ConnectionError`,
    `MessageValidationError`, `RpcError`, `RpcTimeoutError`,
    `RpcCancelledError`) now prints its own `Name: message` at the top of its
    stack instead of a bare `Error`.
  - Each of those classes exposes its `_tag` as a static, so a matcher can write
    `P.tag(ConnectionError.tag)` instead of the raw `"@amqp-contract/…"` string.

- 92a1445: Handler type errors are short. A handler is checked against a small named
  alias over its resolved message — `ConsumerHandler<{ to: string; }, …>` or
  `RpcHandler<TRequest, TResponse, …>` — so an async handler, a missing return
  or a wrong payload field reports a few lines instead of the whole contract
  type (`WorkerInferConsumerHandlerEntry<ContractOutput<{ publishers: … }>>`).
  `ConsumerHandler`, `ConsumerHandlerEntry`, `RpcHandler` and `RpcHandlerEntry`
  are exported for typing a handler by its payload directly.

### Patch Changes

- 02a37eb: The `x-last-error` header stamped on a retry copy is truncated to 1024
  characters. A handler error carrying a stack or payload dump could exceed the
  broker's `frame_max` — a connection error on every retry attempt, a poison
  loop.
- e076f98: Retry headers read from the wire are validated. A malformed `x-retry-count` /
  `x-delivery-count` (a string, NaN, a negative, a fraction, a table) counts as 0
  instead of bypassing the retry budget (`"abc" >= 3` is never true) or
  computing an undeclared ttl-backoff wait-queue name — which silently lost the
  retry copy, published via the default exchange without `mandatory`. A retry is
  only ever published to a declared wait-queue tier; anything else is
  dead-lettered with the reason logged. A malformed `x-first-failure-timestamp`
  or `x-original-routing-key` is replaced instead of propagated.
- d233062: A retry publish that times out or loses its channel (`PublishError` `timeout`
  / `channel-closed`) now requeues the original delivery (`nack(requeue: true)`)
  instead of flowing on as a defect that dead-lettered it — or dropped it on an
  `onPoison: "drop"` queue. The retry headers are unchanged, so the retry budget
  is intact. The log line is now `Publish for retry failed; requeueing the
  original for redelivery`.

  A retry copy the broker **nacks** (e.g. a wait queue at `x-max-length` with
  `x-overflow: reject-publish`) still dead-letters the original: the broker would
  refuse every copy, and a requeued classic-queue original is never counted, so
  requeueing would re-run the handler in an unbounded loop. The log line is
  `Publish for retry was nacked by the broker; dead-lettering the original`.

- 0d15886: The `unthrown` peer range is now `^5.3.0` on core, client and worker alike.
  Client already required 5.3 (`fromExecutor`), and the three packages are
  installed together, so the looser `^5.0.0` on core and worker advertised a
  combination that could not run.
- Updated dependencies [498daa7]
- Updated dependencies [a5ab97c]
- Updated dependencies [52ae0fb]
- Updated dependencies [eddd1b0]
- Updated dependencies [770811e]
- Updated dependencies [132b2a1]
- Updated dependencies [afc5ddc]
- Updated dependencies [0874596]
- Updated dependencies [578f958]
- Updated dependencies [0d15886]
- Updated dependencies [55a66e3]
  - @amqp-contract/core@3.0.0-beta.9
  - @amqp-contract/contract@3.0.0-beta.9

## 3.0.0-beta.8

### Patch Changes

- aab360d: Publish runtime dependencies (`amqplib`, `amqp-connection-manager`, `@standard-schema/spec`, `@unthrown/standard-schema`, `testcontainers`) with caret ranges instead of exact versions, so consumers can pick up upstream patch and security releases without waiting for an amqp-contract release.
- Updated dependencies [cb1a120]
- Updated dependencies [aab360d]
  - @amqp-contract/contract@3.0.0-beta.8
  - @amqp-contract/core@3.0.0-beta.8

## 3.0.0-beta.7

### Major Changes

- 2667b75: `TypedAmqpWorker.create` and `TypedAmqpClient.create` report an unreachable
  broker as a typed `Err` — the new `ConnectionError` — where it used to arrive as
  a `Defect` carrying a `TechnicalError`.

  An unreachable broker is the **anticipated** failure of dialing one: a wrong
  URL, a rotated credential, a cluster that has not come up yet. Every one of
  those is an operator's business rather than a bug in the caller, which is the
  definition of this library's `Err` channel. The defect channel keeps its
  meaning — the failures nobody anticipated — and a connection LOST later, during
  a publish or a delivery, is still one of those.

  What it buys a start-up path is the triage it could not have before. Reaching
  this failure used to mean recovering EVERY defect, which also swallowed genuine
  bugs raised while the graph was being built (the `@btravstack/amqp-worker`
  starter, in the btravstack/start repository, carries exactly that blanket
  `recoverDefect` and can now drop it):

  ```ts
  const started = await TypedAmqpWorker.create({ contract, handlers, urls }).match({
    ok: (worker) => worker,
    errCases: (matcher) =>
      matcher.with(P.tag("@amqp-contract/ConnectionError"), (error) => {
        logger.error({ error }, "broker unreachable");
        process.exitCode = 1;
        return undefined;
      }),
    defect: (cause) => {
      logger.error({ cause }, "bug while starting up");
      process.exitCode = 70;
      return undefined;
    },
  });
  ```

  **The compiler catches every call site**: `create(...)` no longer has an empty
  error channel, so `.get()` stops compiling on it — `.getOrThrow()` is the
  mechanical migration, and a `match` is the point. `close()` is unchanged and
  keeps `.get()`.

  `ConnectionError` and `isConnectionError` are exported from
  `@amqp-contract/core` and re-exported by both the client and the worker.

  Closes #645.

- ea015ac: Handlers take **one record** — `{ input, context, errors, raw, retryable,
  nonRetryable }`, where `input` is the validated `{ payload, headers }` — with
  that message repeated as a second positional parameter. It was
  `({ payload, headers }, rawMessage, { context, errors })`: the raw amqplib
  delivery moved onto the record as `raw`, and the message is reachable from
  either place.

  oRPC is the reference shape for this family, being the most widely used of the
  three transports a `@btravstack/*` application composes: a developer arriving
  here has more likely seen `({ errors, input })` than either of the others —
  down to the word, since oRPC's `ProcedureHandlerOptions` carries `input` and
  its handler still takes it positionally, which is exactly the pair of spellings
  offered here. The mint and compose calls already agreed across the three; the leaf a
  developer types by hand did not, and it is the one they relearn per transport.
  `@temporal-contract`'s activity leaf moves with it.

  It is also what makes the AMQP triage site the same SHAPE as the other two, and
  that half is not cosmetic: `retryable` and `nonRetryable` ride the helpers
  record beside `errors`, so a handler that wants "infrastructure comes back"
  reaches for the constructor it was handed instead of importing `RetryableError`
  and constructing it by hand.

  ```ts
  processOrder: ({ retryable, input: { payload } }) =>
    fromPromise(save(payload), (cause) => retryable("database unavailable", cause)),
  ```

  They sit BESIDE `errors` rather than inside it: `errors` is the
  contract-declared error map — `errors.ORDER_NOT_FOUND({ orderId })` — which is
  what it means on the other two transports, and folding the framework's own two
  into that namespace would both break the mirror and collide with a declared code
  called `retryable`.

  ```diff
  - processOrder: ({ payload }) => save(payload),
  + processOrder: ({ input: { payload } }) => save(payload),
  - handleFailed: ({ payload }, rawMessage) => log(rawMessage.properties.headers),
  + handleFailed: ({ raw, input: { payload } }) => log(raw.properties.headers),
  - getOrder: ({ payload }, _raw, { errors }) => lookup(payload, errors),
  + getOrder: ({ errors, input: { payload } }) => lookup(payload, errors),
  ```

  The message is on the helpers record as well as in the second parameter, which
  is oRPC's own shape — `ProcedureHandlerOptions` carries `input` and the handler
  still takes it positionally — so both spellings are the same call:

  ```ts
  getOrder: ({ errors, input }) => lookup(input.payload, errors),
  getOrder: ({ errors, input: { payload } }) => lookup(payload, errors),
  ```

  A handler that reads its payload fails to compile until it is swapped, since
  the first parameter is the helpers record now; one that ignores its message
  keeps compiling with a parameter whose name lies — grep the handlers object for
  a leaf whose first parameter is neither `_` nor a helpers destructuring. A
  handler that wants only its message is `({ input: { payload } }) => ...`, with no placeholder to spell.

  Closes #670.

### Patch Changes

- a7f8d54: Apply the formatter output required by `oxfmt` 0.65.0, keeping the generated mapped-type layout in sync with the updated toolchain and preventing CI drift.
- 61c1220: A middleware's `next({ payload: undefined })` is a substitution now, and reaches
  the payload schema like any other — where it used to be indistinguishable from
  `next({})` and silently dropped, leaving the handler running on the original
  message.

  Both the dispatcher and `composeMiddleware` used the VALUE as the sentinel
  (`opts?.payload === undefined` meaning "nothing substituted"), so the one
  payload a middleware could not substitute was `undefined` — and it failed
  quietly, in the direction that keeps processing rather than the direction that
  stops. Presence is the sentinel now: `Object.hasOwn(opts, "payload")` in the
  dispatcher, and a boxed `{ payload }` threaded through the chain.

  **Behaviour change, in the one case that was already broken.** A middleware
  calling `next({ payload: undefined })` today gets a no-op; after this it
  substitutes `undefined` and the consumer's payload schema decides — a schema
  that demands a shape rejects it and the message is dead-lettered as a
  `NonRetryableError`, the same route any other invalid substitution takes, while
  a schema admitting `undefined` hands it to the handler. `next({})` and `next()`
  are unaffected: they substitute nothing, as before.

  Closes #672.

- Updated dependencies [2667b75]
- Updated dependencies [a7f8d54]
- Updated dependencies [5e4e234]
  - @amqp-contract/core@3.0.0-beta.7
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

- 82c1b21: Move the `@unthrown/standard-schema` runtime dependency from 5.1.0 to 5.5.0.

  The `unthrown` peer range on `@amqp-contract/worker` is unchanged (`^5.0.0`),
  which 5.5.0 already satisfies. 5.4.0 removes four matcher patterns (`P.any` /
  `P.string` / `P.number` / `P.union`), none of which this codebase used; the full
  type-test suite, unit suite and integration suite pass unmodified against it.

- Updated dependencies [5493fdb]
  - @amqp-contract/contract@3.0.0-beta.6
  - @amqp-contract/core@3.0.0-beta.6

## 3.0.0-beta.5

### Major Changes

- a297dfd: Consumers now prefetch 10 messages by default instead of AMQP's unlimited,
  bounding in-flight memory and the redelivery burst on a worker crash. Set
  `prefetch` to a number to tune it, or `"unbounded"` to restore the previous
  behavior.
- ef447ed: Channels now set a 30s `publishTimeout` by default. Publishes issued during a
  broker outage previously buffered without bound and their promises never
  settled. Set `publishTimeoutMs` to tune it, or `publishTimeoutMs: null` to
  disable.

  The timeout surfaces on the **defect** channel, not as a modelled error: publish
  models only `MessageValidationError`, so a timed-out publish will not appear in
  `errCases` and will panic `.get()` / `.getOrThrow()`. Code with a `defect` arm it
  believed unreachable should expect to reach it during an outage.

  Note also that a timed-out publish may still have reached the broker — the
  timeout drops the message from the unconfirmed set locally, it does not recall
  it. Retrying in response can therefore duplicate.

- 1acd68b: The DLX-less poison-message log changed text, and a _declared_ drop moved from
  `warn` to `info`. **If you alert on the old string, that alert will silently
  stop firing** — the new `warn` uses different wording and fires in strictly
  fewer cases.

  Old — two outcomes, level `warn`:

  - `Queue does not have DLX configured - message will be lost on nack` —
    `retry.ts`, terminal nack after retries are exhausted or skipped
  - `Queue does not have DLX configured - poison message will be lost on nack` —
    `worker.ts`, payload/header validation failure

  New — **three** outcomes, because "no DLX" now splits into declared and
  undeclared:

  | Queue                      | Level  | Message                                                                                                                                                                                                                            |
  | -------------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | has a DLX                  | `info` | `Sending message to DLQ` (`retry.ts` only; the validation path nacks without logging and lets the DLX do its job)                                                                                                                  |
  | no DLX, `onPoison: "drop"` | `info` | `Discarding message: queue is declared onPoison: "drop" and has no DLX` (`retry.ts`)<br>`Discarding poison message: queue is declared onPoison: "drop" and has no DLX` (`worker.ts`)                                               |
  | no DLX, no `onPoison`      | `warn` | `Queue has no dead-letter exchange and no onPoison declaration - message will be lost on nack` (`retry.ts`)<br>`Queue has no dead-letter exchange and no onPoison declaration - poison message will be lost on nack` (`worker.ts`) |

  "Has a DLX" means what `defineContract`'s poison-loss check means by it —
  `deadLetter: { exchange: … }` **or** an `x-dead-letter-exchange` set through the
  raw `arguments` passthrough. Both sites ask one shared predicate, so a queue the
  builder accepts as dead-lettering is never logged as an undeclared loss and
  never described as discarded.

  Structured fields are unchanged (`queueName`, `deliveryTag`; plus
  `consumerName` on the validation path).

  Why the split: `defineContract` now rejects any consumed queue that has neither
  a `deadLetter` nor `onPoison: "drop"`, so the `info` lines are reachable only on
  a queue whose author declared the drop. A warning that fires on correct,
  intentional configuration is noise, and noise is how real warnings get ignored.
  The `warn` survives for the case that is still a genuine accident: a hand-built
  `ContractDefinition` that bypassed `defineContract` and carries neither. The
  event is always logged, because a directly-nacked message carries no `x-death`
  header and this line is the only record it ever arrived.

  Also: `sendToDLQ` no longer logs `Sending message to DLQ` on a queue that has no
  DLQ. The three outcomes are mutually exclusive log lines.

  **If you migrated by broker policy** (`rabbitmqctl set_policy … dead-letter-exchange`)
  rather than by a `deadLetter` queue argument, your contract still declares
  `onPoison: "drop"`, so the worker logs the _discard_ line while the broker is in
  fact dead-lettering the message correctly. The log describes what the contract
  knows, not what the broker does. Nothing is lost; the line is expected.

  To keep an alert on genuine unexpected loss, alert on the new `warn` wording, or
  better on the `defineContract` throw at deploy time — it fires before a message
  is ever published.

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

- e039d82: Move the `@unthrown/standard-schema` runtime dependency from 5.0.0 to 5.1.0.

  The `unthrown` peer range is unchanged (`^5.0.0`), which 5.1.0 already satisfies,
  so consumers pinned to any 5.x need no action. The bump is a minor on a
  first-party package with no API removal: the full type-test suite, unit suite and
  integration suite pass unmodified against it.

- d30cbf3: Second robustness pass from the pre-3.0 audit — correctness fixes, resource-safety guards, and internal idiom alignment. All additive or bug-fix; no further breaking changes beyond those already listed in the other pre-3.0 changesets.

  **Correctness fixes**

  - **A channel `error` event no longer crashes the process.** amqp-connection-manager's `ChannelWrapper` emits plain `'error'` events for conditions it recovers from by reconnecting (topology setup failure on connect/reconnect, publish-worker faults, consumer re-establishment). With no listener attached, Node escalated the emit to `ERR_UNHANDLED_ERROR` and the process died. `AmqpClient` now always attaches a listener that degrades the event to `logger.error`; the typed client/worker thread their logger down, and user `on('error', …)` listeners still fire. (`AmqpClientOptions` gains an optional `logger`.)
  - **A single un-composed middleware now merges its context over the `createContext` seed** instead of replacing it, so `middleware: mw` and `middleware: [mw]` behave identically (previously the bare form silently dropped every seed field).
  - **`client.publish(...)` / `client.call(...)` with a name the contract does not declare** now resolve to a `Defect` (a `TechnicalError` naming the culprit and the declared names) instead of throwing a raw `TypeError`, honoring the client's "nothing in the public API throws" contract.
  - **Reconnect-safe settles.** Delivery tags are per-channel, but a buffered retry publish or RPC reply can confirm on a _new_ channel; the follow-up ack/nack then targeted a foreign tag (channel-closing 406, or settling an unrelated delivery whose own DLQ nack was lost). `AmqpClient` now tracks a channel epoch (`currentChannelEpoch`) and skips a settle stamped with a stale epoch — the broker's redelivery preserves at-least-once.
  - **The RPC timeout stays armed through async reply validation**, so a slow or never-settling response validator can no longer leave the caller hanging past `timeoutMs`.

  **Resource-safety guards**

  - **`publishTimeoutMs`** (client and worker `create` options): bounds how long a publish may sit buffered during a broker outage before its promise settles as a `Defect`, instead of buffering unboundedly forever.
  - **`maxDecompressedBytes`** (worker `create` option, default 64 MiB): caps inbound decompression so a decompression bomb follows the poison-message DLQ path instead of exhausting memory.
  - **Connection-pool keys distinguish function-valued options** (`findServers`, amqplib `credentials`), which `JSON.stringify` dropped — two clients differing only in a callback no longer collapse onto one shared connection.
  - **`TypedAmqpWorker.create` fails fast on a handler key that names no contract entry** (a stale key from a spread, or a missed rename), before any connection is acquired, instead of silently leaving that message class unprocessed.
  - **A poison message nacked on a queue with no DLX is now logged on the validation path too**, matching the retry path's existing diagnostic. (Superseded within this same release: see the `@amqp-contract/worker` entry for the final wording and level — a _declared_ `onPoison: "drop"` is recorded at `info`, and only an undeclared loss warns.)

  **Internal idiom alignment (no observable behavior change)**

  - Adopt `@unthrown/standard-schema`'s `fromSchemaAsync` at the six hand-rolled Standard Schema validation boundaries in the client and worker.
  - Hoist the `technicalDefect` defect-mint seam into `@amqp-contract/core` (deleting the three copies), and give `safeJsonParse` the full `(cause, defect)` qualify signature so callers no longer model-then-defect.

- Updated dependencies [a80a3d7]
- Updated dependencies [22ea72b]
- Updated dependencies [7c78dc0]
- Updated dependencies [a297dfd]
- Updated dependencies [ef447ed]
- Updated dependencies [8b50784]
- Updated dependencies [6d8593b]
- Updated dependencies [d30cbf3]
- Updated dependencies [e479a35]
- Updated dependencies [9729fa6]
- Updated dependencies [783f6f9]
- Updated dependencies [9aae6a2]
  - @amqp-contract/contract@3.0.0-beta.5
  - @amqp-contract/core@3.0.0-beta.5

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
- 7f406c6: Robustness fixes from the pre-3.0 full review.

  - **Compression was broken end-to-end**: the channel's JSON mode serialized the compressed Buffer into `'{"type":"Buffer","data":[...]}'` on the wire, so every compressed publish was DLQ'd on arrival. The client now encodes content itself (JSON for plain values, byte-for-byte for Buffers) and JSON mode is off. Retry republishing now passes the original bytes through untouched for all content types.
  - **Per-consumer `prefetch` no longer bleeds across consumers**: it now maps to amqp-connection-manager's native per-consumer prefetch, applied immediately before each `basic.consume` and re-applied per-consumer on reconnect (previously, any reconnect applied one consumer's QoS to all).
  - **Classic-queue immediate-requeue retries republish to the failing queue via the default exchange** instead of the original exchange — a fanout/topic topology no longer delivers retry duplicates (and foreign retry headers) to sibling queues.
  - **Closing a worker under load can no longer crash the process**: the defensive nack in the consume boundary is guarded (a nack racing channel teardown was an unhandled rejection), and `close()` drains in-flight handlers first.
  - **Connection pool races fixed**: releases are idempotent per-lease (a double `close()` can no longer close a shared connection under another live client), the last release removes the pool entry _before_ closing (an acquire racing it gets a fresh connection instead of a dead one), and a rejecting close no longer poisons the pool key. `AmqpClient.close()` is memoized (idempotent).
  - **Sync-throw escape hatches closed on the client**: a synchronously-throwing publish/call interceptor now resolves to a Defect instead of escaping `publish()`/`call()` as a raw throw, and all telemetry helpers swallow provider/span throws (a buggy TelemetryProvider degrades to "no telemetry" instead of poisoning the data path or converting a successful publish into a Defect). `create()` routes synchronous constructor throws to the defect channel.
  - **`handlers: { name: undefined }` now fails fast** at `create()` / `declareHandlers` with a clear error instead of defecting on every delivery.

- Updated dependencies [519c670]
- Updated dependencies [7f406c6]
- Updated dependencies [7f406c6]
  - @amqp-contract/contract@3.0.0-beta.4
  - @amqp-contract/core@3.0.0-beta.4

## 3.0.0-beta.3

### Patch Changes

- faa74f7: Bump `unthrown` to the stable `5.0.0` and raise the peer range to `^5.0.0`.

  The betas between `5.0.0-beta.7` and the release carried one change that reaches
  call sites:

  - **`tag(t)` is gone; the pattern is `P.tag(t)`** (`5.0.0-beta.9`). It was the
    only pattern constructor living loose on the root export while `P._` / `P.any`
    / `P.instanceOf` / `P.when` / `P.union` sat on the namespace, so it moved onto
    `P`. There is no alias. The pattern's type and runtime behaviour are
    unchanged — it still produces `{ _tag: t }`, still narrows to the matching
    variant with its payload, and still composes in grouped patterns and inside
    `P.union`.

    Every matcher example in these packages' TSDoc, READMEs and the docs site is
    updated. In your own code the migration is mechanical — swap `tag` for `P` in
    the `unthrown` import and prefix the call sites:

    ```diff
    - import { tag } from "unthrown";
    + import { P } from "unthrown";

      result.match({
        ok: () => {/* … */},
        errCases: (matcher) =>
    -     matcher.with(tag("@amqp-contract/MessageValidationError"), (error) => {/* … */}),
    +     matcher.with(P.tag("@amqp-contract/MessageValidationError"), (error) => {/* … */}),
        defect: (cause) => { throw cause; },
      });
    ```

  `5.0.0-beta.10` also stopped shipping sourcemaps and declaration maps (`files`
  already excluded `src/`, so the published maps were dead-ends); `beta.8`,
  `beta.11` and `beta.12` were no-ops for core, and the `5.0.0` release itself
  added nothing beyond `beta.12`. `@unthrown/vitest` moves to `5.0.0` alongside.

  The peer floor is raised to the release rather than left at a beta so consumers
  resolve the same copy these packages were built and tested against — the point
  of the peer dependency is a single shared `unthrown`.

- Updated dependencies [faa74f7]
  - @amqp-contract/core@3.0.0-beta.3
  - @amqp-contract/contract@3.0.0-beta.3

## 3.0.0-beta.2

### Patch Changes

- 3c6f4ae: Bump `unthrown` to `5.0.0-beta.7` and raise the peer range to `^5.0.0-beta.7`.

  Two upstream changes, neither of which alters amqp-contract's own surface:

  - The built-in matcher gains `returnType<R>()`, pinning a match's output type so
    every branch is checked against it rather than the result widening to the
    union of the branch returns. It reaches every surface that hands out a
    matcher, including `match`'s `errCases` handler and the five `*ErrCases`
    combinators — so it is available on any amqp-contract result, but nothing here
    requires it.
  - `tapErrCases` no longer silently drops a `defect(…)` branch: it now produces a
    `Defect` whose cause is an `AggregateError` of the branch's cause and the
    observed error, matching what a `throw` in the same position already did.
    This codebase has no `tapErrCases` call sites, so nothing changed here — but a
    consumer relying on that branch being dropped will now see a `Defect` surface
    where the pipeline previously carried on with the original `Err`.

  The peer floor is raised rather than left at `beta.6` (which the caret range
  would already have admitted) so consumers resolve the same beta these packages
  were built and tested against — behaviour has shifted between betas on this
  line, and a single shared copy is the point of the peer dependency.

- Updated dependencies [3c6f4ae]
  - @amqp-contract/core@3.0.0-beta.2
  - @amqp-contract/contract@3.0.0-beta.2

## 3.0.0-beta.1

### Patch Changes

- 4124750: Bump `unthrown` to `5.0.0-beta.5`. This tracks two beta breaking changes:
  `match`'s error handler key is renamed `err` → `errCases`, and the bare error
  combinators gained the `*Cases` suffix (`mapErr` → `mapErrCases`, `flatMapErr` →
  `flatMapErrCases`, `tapErr` → `tapErrCases`). `unthrown` also now declares
  `ts-pattern` as a peer dependency, so `ts-pattern` (`^5`) is added to the
  packages that build against unthrown. The peer range is raised to
  `^5.0.0-beta.5`.
- 7e458e0: Bump `unthrown` to `5.0.0-beta.6`, whose exhaustive matcher is now built-in
  (same `.with(…)` / `tag` / `P` call-site shape). The compression helper's
  `match` import moves from `ts-pattern` to `unthrown`; with that, `ts-pattern`
  is removed entirely (catalog entry, dependencies, devDependencies, and the
  peerDependencies added for beta.5's peer requirement) — `unthrown` has zero
  runtime dependencies, so nothing needs installing alongside it. The `unthrown`
  peer range is raised to `^5.0.0-beta.6`.
- bcbe3dc: Move `TechnicalError` out of the modeled error channel and into the **defect**
  channel. Infrastructure/transport failures (connection, publish, consume,
  cancel, close, compression/decompression, JSON parse, and thrown/rejected
  schema validators) are unexpected, so they now surface as an unthrown `Defect`
  (with a `TechnicalError` as the defect's `cause` for logging), never as a
  modeled `Err`. The `TechnicalError` class is still exported and used as the
  defect cause. Only _anticipated domain_ failures remain in `E`:
  `MessageValidationError`, `RpcError`, `RpcTimeoutError`, `RpcCancelledError`,
  and the worker's `RetryableError`/`NonRetryableError`.

  **Breaking.** Consumers that matched `tag("@amqp-contract/TechnicalError")` in
  an error matcher (`match`'s `errCases`, `mapErrCases`, `tapErrCases`, …) must
  move that handling to the `defect` arm of `match` (or `recoverDefect` /
  `tapDefect`). Error channels narrow accordingly: `client.publish(...)` is now
  `AsyncResult<void, MessageValidationError>`; `client.call(...)` drops
  `TechnicalError` from its union; and `create()`/`close()`/the `AmqpClient`
  operations now have an empty modeled channel (`E = never`) — extract their
  success with `.get()` (a failed one still panics on the defect) instead of
  `.getOrThrow()`.

- Updated dependencies [4124750]
- Updated dependencies [7e458e0]
- Updated dependencies [bcbe3dc]
  - @amqp-contract/core@3.0.0-beta.1
  - @amqp-contract/contract@3.0.0-beta.1

## 3.0.0-beta.0

### Major Changes

- 9222c06: Adopt unthrown v5 (beta): error combinators and `match`'s `err` handler now take a ts-pattern matcher callback; peer bumped to `^5.0.0-beta.3`.

### Patch Changes

- Updated dependencies [fa87d3f]
- Updated dependencies [9222c06]
- Updated dependencies [32895df]
  - @amqp-contract/core@3.0.0-beta.0
  - @amqp-contract/contract@3.0.0-beta.0

## 2.4.0

### Minor Changes

- 0dbf274: Add worker middleware and client interceptors for cross-cutting concerns (trace propagation, auth, idempotency, logging) without handler wrapping.

  **Worker middleware** — wraps every handler invocation (consumers and RPCs) after message validation, with oRPC-style typed context injection:

  ```typescript
  const auth = defineMiddleware<EmptyContext, { tenantId: string }>((args, next) => {
    const tenantId = args.rawMessage.properties.headers?.["x-tenant-id"];
    if (typeof tenantId !== "string") return ErrAsync(nonRetryable("unauthenticated"));
    return next({ context: { tenantId } });
  });

  TypedAmqpWorker.create({
    contract,
    middleware: composeMiddleware(auth, timing),
    handlers: {
      // third argument is typed as { tenantId: string }
      processOrder: ({ payload }, _raw, context) => ...,
    },
    urls,
  });
  ```

  Short-circuit results route exactly like handler results: `retryable`/`nonRetryable` → retry/DLQ, `rpcError(code, data)` → typed RPC error reply, `Ok(value)` → skips the handler (RPC reply validated as usual). New exports: `defineMiddleware`, `composeMiddleware`, `WorkerMiddleware`, `WorkerMiddlewareArgs`, `WorkerMiddlewareNext`, `EmptyContext`.

  **Client interceptors** — `publishInterceptors` wrap validation + publish (patched messages are re-validated), `callInterceptors` wrap the full RPC round trip; both can patch args, observe outcomes, retry by calling `next` again, or short-circuit. First array entry is outermost. New exports: `PublishInterceptor`, `CallInterceptor` (+ args/next types).

  **Note:** handlers now always receive a third `context` argument (an empty object when no middleware is configured). Existing two-parameter handlers are unaffected; only tests asserting exact handler call arity need a third `expect.anything()`.

- a89f978: Add `qualifyRetryable(message)` / `qualifyNonRetryable(message)` qualifier factories: they build the `fromPromise` mapper instead of hand-writing `(e) => retryable(message, e)` — the most re-introduced mistake in handler code. `fromPromise(work(), qualifyRetryable("upstream failed"))`.
- 8b69031: Add typed RPC error maps: declare per-RPC business errors in the contract and get them typed end-to-end.

  `defineRpc` now accepts an optional `errors` map (error code → `defineMessage(...)` for the error's `data` payload):

  ```typescript
  const getOrder = defineRpc(queue, {
    request: defineMessage(z.object({ orderId: z.string() })),
    response: defineMessage(z.object({ orderId: z.string(), status: z.string() })),
    errors: {
      ORDER_NOT_FOUND: defineMessage(z.object({ orderId: z.string() })),
    },
  });
  ```

  - **Worker**: RPC handlers can return `Err(rpcError(code, data))` for declared codes — the handler's error channel widens to `HandlerError | RpcError<code, data>`. The worker validates `data` against the declared schema, publishes an error reply, and acks the request (business errors are never retried). Undeclared codes or invalid data route to the DLQ.
  - **Client**: `client.call(...)` error union gains the declared `RpcError<code, data>` members; error data is re-validated on arrival. Discriminate with `isRpcError(error)` and narrow on `error.code`.
  - New exports: `RpcError`, `isRpcError`, `rpcError` (worker), `RpcErrorMap` (contract), `ClientInferRpcErrors` / `WorkerInferRpcErrors` inference helpers, `RPC_ERROR_CODE_HEADER` (core).

  The wire format is backward compatible: success replies are unchanged; error replies are marked by the `x-amqp-contract-error-code` AMQP header with a `{ message, data }` JSON body. RPCs that declare no errors behave exactly as before.

- bc2d5a0: Unified context model (org DNA alignment, #549 — counterpart of temporal-contract#302):

  - **`createContext` factory** on `TypedAmqpWorker.create`: builds the per-message dependency context that _seeds_ the middleware chain (and reaches handlers directly when no middleware is configured). Runs once per message after validation; a throw/rejection routes to the DLQ as `NonRetryableError`. demesne's `Layer.forkScope` is the recommended implementation for DI graphs.
  - **Handler helpers**: the third handler argument is now `{ context, errors }` — `context` from `createContext` + middleware accumulation, `errors` a bag of typed constructors for the RPC's declared errors (`ErrAsync(errors.ORDER_NOT_FOUND({ orderId }))`, per-code data inference; the free `rpcError(code, data)` form remains). This reshapes the (unreleased) plain-context third argument introduced with the middleware feature.
  - **Payload substitution**: middleware `next({ payload })` substitutes the message payload downstream; the dispatcher re-validates it against the consumer's schema before the handler runs — invalid substitutions fail terminally (DLQ).
  - `composeMiddleware` overloads generalized to arbitrary chain-input context (so chains compose over the `createContext` seed type). New exports: `WorkerCreateContextInfo`, `WorkerHandlerHelpers`, `WorkerInferRpcErrorConstructors`.

- 56c1973: Upgrade `unthrown` to `4.1.0` and require it as the peer version (`^4.1.0`). All internal usage of the operators unthrown 4.1 deprecates has been migrated to the renamed forms — `.orElse` → `.flatMapErr`, `.recover` → `.recoverErr`, `.unwrap` → `.get` (or `.getOrThrow()` on fallible results — the throw-on-failure escape hatch), `.unwrapErr` → `.getErr`, `.unwrapOr` → `.getOr`, `.unwrapOrElse` → `.getOrElse` — and all documentation and examples now use the new names. No amqp-contract API changes; the deprecated unthrown aliases keep working in your own code until the next unthrown major.

### Patch Changes

- dc21686: Validate handler completeness at startup (reverse check). `TypedAmqpWorker.create` now fails fast with `Err(TechnicalError)` — before any connection is acquired — when a contract `consumers`/`rpcs` entry has no handler, and `defineHandlers` throws with the list of missing names. Previously the type system was the only guard; a JavaScript caller or a cast could pass an incomplete handlers object, and the failure surfaced later as an opaque `TypeError` inside the consume loop.
- Updated dependencies [7dda7f4]
- Updated dependencies [8b69031]
- Updated dependencies [56c1973]
  - @amqp-contract/contract@2.4.0
  - @amqp-contract/core@2.4.0

## 2.3.0

### Minor Changes

- 6690ffc: Adopt [`unthrown`](https://github.com/btravstack/unthrown) 4, and make it a **peer dependency** (`^4.0.0`) of `@amqp-contract/core`, `@amqp-contract/client`, and `@amqp-contract/worker`.

  `unthrown`'s types (`AsyncResult`, `Result`, `HandlerError`) are part of the public API and are nominal (keyed on a `unique symbol`), so two copies do not unify — as a peer dependency a single copy is shared between your app and amqp-contract.

  **Action required:** ensure `unthrown@^4` is a direct dependency of your project. Package managers that auto-install peers (npm 7+, pnpm 8+) handle this; otherwise:

  ```bash
  pnpm add unthrown@^4
  ```

  unthrown 4 also changes two things you may rely on when consuming results:

  - **`.unwrap()` is type-gated** — it compiles only on an infallible result (`E = never`). `(await client.publish(...)).unwrap()` and `(await TypedAmqpClient.create(...)).unwrap()` no longer compile. Use `.match()`, or clear the error channel first with `.recover((e) => { throw e })` before `.unwrap()`.
  - **`TaggedError` reserves `message`** — only relevant if you subclass `TaggedError` yourself; move the message out of the payload into `override message = "…"`.

  See the [Upgrading guide](https://btravstack.github.io/amqp-contract/guide/upgrading) for details. amqp-contract's own public API shape is unchanged.

### Patch Changes

- Updated dependencies [578fea6]
- Updated dependencies [6690ffc]
  - @amqp-contract/core@2.3.0
  - @amqp-contract/contract@2.3.0

## 2.2.0

### Patch Changes

- Updated dependencies [bfc138c]
  - @amqp-contract/contract@2.2.0
  - @amqp-contract/core@2.2.0

## 2.1.0

### Patch Changes

- Updated dependencies [a8628d5]
  - @amqp-contract/contract@2.1.0
  - @amqp-contract/core@2.1.0

## 2.0.0

### Patch Changes

- Updated dependencies [8707df1]
  - @amqp-contract/contract@2.0.0
  - @amqp-contract/core@2.0.0

## 1.0.0

### Patch Changes

- Updated dependencies [d5fec7e]
- Updated dependencies [4ed4abe]
  - @amqp-contract/contract@1.0.0
  - @amqp-contract/core@1.0.0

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
- Updated dependencies [72d37af]
  - @amqp-contract/contract@0.25.0
  - @amqp-contract/core@0.25.0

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
  - @amqp-contract/core@0.24.0

## 0.23.1

### Patch Changes

- 1cf3b2d: Pin `amqplib` back to the `0.10.x` line (was `1.0.3`). The `1.x` series ships breaking API changes that the worker and client paths haven't been validated against; staying on `0.10.9` keeps runtime behaviour aligned with what's covered by the integration tests and what `amqp-connection-manager@5` expects.

  Workspace housekeeping with no user-visible impact: top-level `pnpm` settings in `pnpm-workspace.yaml` are now under the correct keys (the previous `settings:` nested block was silently ignored by pnpm 9+), and a `peerDependencyRules.ignoreMissing` entry is added for `search-insights` — VitePress bundles `@docsearch/react` even when the docs site uses `provider: "local"`, and the missing peer was tripping `strictPeerDependencies` once the settings actually took effect.

- Updated dependencies [1cf3b2d]
  - @amqp-contract/contract@0.23.1
  - @amqp-contract/core@0.23.1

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
  - @amqp-contract/core@0.23.0

## 0.22.0

### Minor Changes

- 61d1af9: Add `connectTimeoutMs` option to `TypedAmqpClient.create()`, `TypedAmqpWorker.create()`, and `AmqpClient`, and fix a connection leak on the failure path.

  `amqp-connection-manager` retries connections indefinitely and never rejects `waitForConnect` on its own. Without a timeout, a misconfigured URL or unreachable broker pinned the call forever. The new `connectTimeoutMs` option races `waitForConnect` against a timer so `create()` can fail fast.

  The same code path also fixes a connection leak: when `create()` failed (timeout, or `consumeAll` erroring after some consumers had registered), the connection's reference count in `ConnectionManagerSingleton` stayed incremented and any registered consumers stayed running. Both factories now invoke `close()` before propagating the error.

- 203ad3a: Add RPC pattern: typed request/response over RabbitMQ via a single
  `defineRpc` builder and a dedicated `rpcs` slot on the contract.

  ```typescript
  import { defineContract, defineMessage, defineQueue, defineRpc } from "@amqp-contract/contract";
  import { z } from "zod";

  const calculate = defineRpc(defineQueue("rpc.calculate"), {
    request: defineMessage(z.object({ a: z.number(), b: z.number() })),
    response: defineMessage(z.object({ sum: z.number() })),
  });

  const contract = defineContract({
    rpcs: { calculate },
  });
  ```

  The worker handler returns the response payload (validated against the
  response schema before being published back to the caller's `replyTo`):

  ```typescript
  TypedAmqpWorker.create({
    contract,
    handlers: {
      calculate: ({ payload }) => Future.value(Result.Ok({ sum: payload.a + payload.b })),
    },
    urls: ["amqp://localhost"],
  });
  ```

  The client calls with a required timeout and receives a typed `Result`:

  ```typescript
  const result = await client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 5_000 }).toPromise();
  // Result<{ sum: number }, TechnicalError | MessageValidationError | RpcTimeoutError | RpcCancelledError>
  ```

  **Design notes:**

  - RPC is bidirectional on both ends (server consumes requests + publishes
    responses; client publishes requests + consumes responses), so it has
    its own `rpcs` slot rather than being shoehorned into `publishers` or
    `consumers`.
  - A single `defineRpc(queue, { request, response })` produces one
    definition shared by both ends — no client/server split, no risk of
    schema drift.
  - Worker handler keys live in the same object as `consumers` handlers;
    RPC handlers return the typed response payload, regular consumers
    return `void`.
  - Uses RabbitMQ direct reply-to (`amq.rabbitmq.reply-to`) — no reply
    queue declaration needed.
  - A single reply consumer demultiplexes responses by `correlationId`;
    the client manages an in-memory pending-call map.
  - Closing the client rejects every in-flight call with `RpcCancelledError`.
  - Response-schema validation failures on the server map to
    `NonRetryableError` (handler bug → DLQ).
  - AsyncAPI generation does not yet emit dedicated requestReply pairs for
    RPCs — tracked as a follow-up.

### Patch Changes

- Updated dependencies [61d1af9]
- Updated dependencies [203ad3a]
  - @amqp-contract/core@0.22.0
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
  - @amqp-contract/core@0.21.0

## 0.20.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.20.0
  - @amqp-contract/core@0.20.0

## 0.19.0

### Minor Changes

- acfd949: **BREAKING:** `MessageValidationError` is now defined in `@amqp-contract/core` and re-exported from `@amqp-contract/client` and `@amqp-contract/worker`.

  The `publisherName` (client) and `consumerName` (worker) properties have been replaced with a unified `source` property. Update any code that accesses these properties:

  ```diff
  - error.publisherName
  - error.consumerName
  + error.source
  ```

### Patch Changes

- Updated dependencies [acfd949]
  - @amqp-contract/core@0.19.0
  - @amqp-contract/contract@0.19.0

## 0.18.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.18.0
  - @amqp-contract/core@0.18.0

## 0.17.0

### Patch Changes

- Updated dependencies [22242a4]
  - @amqp-contract/contract@0.17.0
  - @amqp-contract/core@0.17.0

## 0.16.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.16.0
  - @amqp-contract/core@0.16.0

## 0.15.0

### Minor Changes

- Simplify contract definition API and preserve literal types in ContractOutput

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.15.0
  - @amqp-contract/core@0.15.0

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
  - @amqp-contract/core@0.14.0

## 0.13.0

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.13.0
  - @amqp-contract/core@0.13.0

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
  - @amqp-contract/core@0.12.0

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
  - @amqp-contract/core@0.11.0

## 0.10.0

### Minor Changes

- Automatically bind main queue to DLX for retry flow

  The worker now automatically creates a binding from the Dead Letter Exchange (DLX) to the main queue using the queue name as the routing key. This completes the retry flow: DLX → wait queue → DLX → main queue.

  Users no longer need to manually create a `waitBinding` in their contracts when implementing retry logic. The binding is now handled automatically by the worker setup process.

### Patch Changes

- Updated dependencies
  - @amqp-contract/core@0.10.0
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
  - @amqp-contract/core@0.9.0
  - @amqp-contract/contract@0.9.0

## 0.8.0

### Patch Changes

- @amqp-contract/contract@0.8.0
- @amqp-contract/core@0.8.0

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
  - @amqp-contract/core@0.7.0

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
  - @amqp-contract/core@0.6.0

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
  - @amqp-contract/core@0.5.0

## 0.4.0

### Minor Changes

- Release version 0.4.0

  This release includes stability improvements and prepares the packages for wider adoption.

### Patch Changes

- Updated dependencies
  - @amqp-contract/contract@0.4.0
  - @amqp-contract/core@0.4.0

## 0.3.5

### Patch Changes

- @amqp-contract/contract@0.3.5
- @amqp-contract/core@0.3.5

## 0.3.4

### Patch Changes

- Add generic type parameters to NestJS module forRoot/forRootAsync methods

  This change replaces ConfigurableModuleBuilder with manual forRoot/forRootAsync implementations that support generic type parameters. This enables full type safety for worker handlers and client publishers based on the specific contract type.

  **BREAKING CHANGE**: MODULE_OPTIONS_TOKEN is now a Symbol instead of string|symbol union

- Updated dependencies
  - @amqp-contract/contract@0.3.4
  - @amqp-contract/core@0.3.4

## 0.3.3

### Patch Changes

- @amqp-contract/contract@0.3.3
- @amqp-contract/core@0.3.3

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
  - @amqp-contract/core@0.3.2
  - @amqp-contract/contract@0.3.2

## 0.3.1

### Patch Changes

- @amqp-contract/contract@0.3.1
- @amqp-contract/core@0.3.1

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
  - @amqp-contract/core@0.3.0

## 0.2.1

### Patch Changes

- Documentation improvements including TypeDoc-generated API documentation and standardized package READMEs with badges and documentation links.
- Updated dependencies
  - @amqp-contract/contract@0.2.1
  - @amqp-contract/core@0.2.1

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
  - @amqp-contract/core@0.2.0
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

- Refactor createClient and createWorker to accept options object and auto-connect

  - createClient now accepts { contract, connection } and auto-connects
  - createWorker now accepts { contract, handlers, connection } and auto-connects/consumeAll
  - Updated all tests and samples to use new API

- Documentation updates and API improvements for 0.0.4 release
- Updated dependencies
  - @amqp-contract/contract@0.0.3

## 0.0.2

### Patch Changes

- Release version 0.0.2
- Updated dependencies
  - @amqp-contract/contract@0.0.2
