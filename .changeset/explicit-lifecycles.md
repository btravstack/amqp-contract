---
"@amqp-contract/core": patch
---

Fixes found by an audit that turned each object's lifecycle into one explicit state.

**Shutdown**

- **A publish after `close()` now fails at once.** It used to sit in the closed channel's buffer until `publishTimeoutMs` (30s by default) and then report a misleading `PublishError` with reason `"timeout"` — or never settle with `publishTimeoutMs: null`. It is now `Err(PublishError)` with reason `"channel-closed"` immediately, for `client.publish()`, `client.call()` and the worker's own retry and reply publishes. On the core `AmqpClient`, `consume()` and `waitForConnect()` on a closed client are defects instead of never answering.
- **`client.close()` now cancels an RPC call whose reply is still being validated.** Such a call was skipped: it kept its timer, which held the process open for up to `timeoutMs` after `close()` returned.
- **A second `worker.close()` no longer closes the channel under the first.** Called twice (a signal handler plus a `finally`), the second call skipped the consumer cancel and could close the channel while the broker was still delivering, so a handler's ack was lost and its message redelivered.

**Retry republish (security)**

- **A retry copy no longer carries the sender's `CC` / `BCC` headers or its `userId`.** The worker republishes through the default exchange under its own identity: a `CC` header made RabbitMQ route a copy into any queue the sender named, and a `userId` other than the worker's made the broker close the worker's channel (406), after which it consumed nothing. A handler no longer sees `CC` or `userId` on a retried delivery.

**Observability**

- **A channel the broker closes by itself is now visible.** amqp-connection-manager reopens a channel only when the connection reconnects, so a worker whose channel was closed (a consumer timeout, a 406) stayed connected and silent. It now logs at `error` and `isConnected()` returns `false` until the channel is back, so a probe can restart the process.
- **An unparseable AMQP URL is no longer logged.** Node attaches the whole URL, password included, to the error; the log line and `ConnectionError.cause` now carry "Invalid AMQP URL" instead.
- **A validation issue is capped at 256 characters** in `MessageValidationError.message`. Validators quote the offending input, so a large invalid payload used to be copied into logs and spans.

**Other**

- **`client.call()` honours `timeoutMs` while its request is still buffered.** With the broker unreachable, a call settled only when the publish timed out (30s), whatever its `timeoutMs`.
- **A handler tuple that is not exactly `[handler, options]` is refused by `TypedAmqpWorker.create()`.** `[handler]` passed the start-up check, was stored whole, and made every delivery fail as a defect and be dead-lettered. Only reachable from JavaScript or through a cast.
- **The AsyncAPI document reports the dead-letter exchange the broker is declared with.** When a queue had both a typed `deadLetter` and a raw `x-dead-letter-exchange` argument, the document showed the raw one while the broker got the typed one.

New reference page: [Lifecycles](https://btravstack.github.io/amqp-contract/reference/lifecycles).
