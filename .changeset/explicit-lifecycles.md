---
"@amqp-contract/core": minor
---

Fixes and two additions from a full audit. Each object's lifecycle is now one explicit state — see the new [Lifecycles](https://btravstack.github.io/amqp-contract/reference/lifecycles) reference.

**Behaviour you may notice**

- **`publish()` and `call()` validate declared headers.** A message's `headers` schema was enforced by the worker only: a publish missing a required header was confirmed by the broker and then dead-lettered by every consumer. It is now `Err(MessageValidationError)` before anything is sent. The headers are checked, not rewritten.
- **`defineConsumer` takes two arguments.** Its third, `options`, was typed `{}` and did nothing: `{ exchange, routingKey }` compiled and bound nothing. Passing it is now a type error — bind with `defineQueueBinding`, or use `defineEventConsumer`.
- **`defineQueue` rejects a negative or `NaN` `initialDelayMs`, `maxDelayMs` or `backoffMultiplier`.** They used to define a wait queue the broker refused at `create()`.
- **A retry copy no longer carries the sender's `CC` / `BCC` headers or its `userId`.** The worker republishes through the default exchange under its own identity: `CC` made RabbitMQ route a copy into any queue the sender named, and a `userId` other than the worker's made the broker close the channel (406) on every redelivery. A handler no longer sees `CC` or `userId` on a retried delivery.
- **The `unthrown` peer range is `^5.12.2`** in core, client and worker — what the bundled `@unthrown/standard-schema` already required. The packages now pin `amqplib` 2.4.0.

**Additions**

- **`traceContext: "ignore"`** — a consumer option (`defaultConsumerOptions`, or the `[handler, options]` tuple) that does not read `traceparent` / `baggage` from a delivery, for queues fed by publishers you do not trust. `"continue"` stays the default.
- **AsyncAPI documents RPCs.** Each `rpcs` entry is a `receive` operation with a `reply`: the response, plus one message per declared error. `WorkerInferConsumerPayload` is exported.

**Shutdown**

- **A publish after `close()` fails at once**, as `Err(PublishError)` with reason `"channel-closed"`. It used to sit in the closed channel's buffer until `publishTimeoutMs` and report a misleading `"timeout"` — or never settle with `publishTimeoutMs: null`. On the core `AmqpClient`, `consume()` and `waitForConnect()` on a closed client are defects instead of never answering.
- **`client.close()` cancels an RPC call whose reply is still being validated.** It was skipped, and its timer held the process open for up to `timeoutMs`.
- **A second `worker.close()` no longer closes the channel under the first.** It skipped the consumer cancel, so a finished handler's ack could be lost and its message redelivered.

**Recovery**

- **A channel the broker closed under a live connection is reopened.** amqplib takes the connection down with a broker-closed channel only while nothing listens for the channel's `error` event; with a listener (a `channelOptions.setup` that logs channel errors) the connection survived with no channel, and the client published and consumed nothing until a restart. It now logs at `error`, reads `isConnected() === false`, and reconnects the connection after 1s, backing off to 30s.
- **A message whose headers leave no room for the retry headers is dead-lettered.** amqplib cannot encode more than 64 KiB of headers; the failed retry publish came back 30 seconds later as a timeout and requeued the original, forever on a classic queue.
- **`client.call()` honours `timeoutMs` while its request is still buffered.** With the broker unreachable, a call settled only when the publish timed out, whatever its `timeoutMs`.
- **An error built by the package's other module format is classified correctly.** Guards and the retry decision compare `_tag` instead of `instanceof`, so a `NonRetryableError` from the CJS copy is no longer retried by the ESM one.
- **A consumer the broker cancelled is logged** (`warn`). The connection library re-subscribes it silently.

**Logs**

- **An unparseable AMQP URL is no longer logged.** Node attaches the whole URL, password included, to the error; the log line and `ConnectionError.cause` now carry "Invalid AMQP URL" instead.
- **A validation issue is capped at 256 characters** in `MessageValidationError.message`. Validators quote the offending input, so a large invalid payload used to be copied into logs and spans.

**Other**

- **A handler tuple that is not exactly `[handler, options]` is refused by `TypedAmqpWorker.create()`.** `[handler]` passed the start-up check and made every delivery fail.
- **AsyncAPI: entries that share a name are both kept.** A queue and an exchange called the same, or a publisher and a consumer, overwrote each other and left dangling `$ref`s; the later one now gets a suffix (`orders.exchange`, `orderCreated.consume`). The document also reports the dead-letter exchange the broker is declared with when a raw `x-dead-letter-exchange` argument disagrees with the typed `deadLetter`.
- **`@amqp-contract/testing`: `publishMessage` no longer throws on backpressure.** `channel.publish` returning `false` means the message is queued behind a full buffer, not lost.
