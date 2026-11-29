---
title: Add logging - amqp-contract
description: Wire a Logger into the client and worker, adapt Pino or Winston, and know what the library logs.
---

# Add logging

The library emits structured logs through a small framework-agnostic interface. Nothing is logged until you supply a logger.

## Wire in a logger

```typescript
const client = await TypedAmqpClient.create({
  contract,
  urls: ["amqp://localhost"],
  logger,
}).getOrThrow();

const worker = await TypedAmqpWorker.create({
  contract,
  handlers,
  urls: ["amqp://localhost"],
  logger,
}).getOrThrow();
```

The interface is four methods, each taking a message and an optional structured context:

```typescript
// Both are exported from "@amqp-contract/core"; this is their shape:
type LoggerContext = Record<string, unknown> & { error?: unknown };

type Logger = {
  debug(message: string, context?: LoggerContext): void;
  info(message: string, context?: LoggerContext): void;
  warn(message: string, context?: LoggerContext): void;
  error(message: string, context?: LoggerContext): void;
};
```

## Adapt Pino

Pino takes the object first and the message second, so the arguments swap:

```typescript
import type { Logger } from "@amqp-contract/core";
import pino from "pino";

const base = pino();

const logger: Logger = {
  debug: (message, context) => base.debug(context ?? {}, message),
  info: (message, context) => base.info(context ?? {}, message),
  warn: (message, context) => base.warn(context ?? {}, message),
  error: (message, context) => base.error(context ?? {}, message),
};
```

## Adapt Winston

Winston's signature matches directly:

```typescript
import type { Logger } from "@amqp-contract/core";
import winston from "winston";

const base = winston.createLogger({ transports: [new winston.transports.Console()] });

const logger: Logger = {
  debug: (message, context) => base.debug(message, context),
  info: (message, context) => base.info(message, context),
  warn: (message, context) => base.warn(message, context),
  error: (message, context) => base.error(message, context),
};
```

## Log to the console

For a script or a local run:

```typescript
const logger: Logger = {
  debug: (m, c) => console.debug(m, c ?? ""),
  info: (m, c) => console.info(m, c ?? ""),
  warn: (m, c) => console.warn(m, c ?? ""),
  error: (m, c) => console.error(m, c ?? ""),
};
```

## Get a per-message logger in handlers

The library's logger covers its own operations, not your handler's. For a logger carrying per-message correlation, build one in `createContext`:

```typescript
const worker = await TypedAmqpWorker.create({
  contract,
  createContext: (info) => ({
    log: base.child({
      handler: info.handlerName,
      correlationId: info.rawMessage.properties.correlationId,
    }),
  }),
  handlers: {
    processOrder: ({ context, input: { payload } }) => {
      context.log.info({ orderId: payload.orderId }, "processing");
      return OkAsync(undefined);
    },
  },
  urls: ["amqp://localhost"],
}).getOrThrow();
```

See [add middleware](/how-to/add-middleware#inject-dependencies-per-message).

## Know what gets logged

The client logs one thing: a successful publish, at `info`, with `publisherName`, `exchange`, `routingKey` and `compressed`.

The worker is where the useful output is:

| Level   | Covers                                                                                                                                                                                                                                                                                                                                                                      |
| ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `info`  | Successful consume; the retry decision (`Retrying message (requeue)` / `(republish)`, with `retryCount`); message published for retry (`delayMs` under `ttl-backoff`); `Sending to DLQ: <reason>` (non-retryable error, retry disabled, max retries exceeded, RPC requests are not retried) followed by the DLQ hand-off; discarding on a queue declared `onPoison: "drop"` |
| `warn`  | Consumer cancelled by the server; a settle the closing channel refused; **queue has neither a dead-letter exchange nor an `onPoison` declaration — message will be lost on nack**                                                                                                                                                                                           |
| `error` | Payload or header validation failed, or the body could not be decoded (`Failed to parse/validate message; sending to DLQ`); error processing message; retry publish failed (publish timeout or channel closed: original requeued; broker nack: original dead-lettered); an RPC request with a disallowed `replyTo`; a defect (a handler or middleware that threw)           |

`Publish for retry failed; requeueing the original for redelivery` deserves an alert rather than a dashboard: the broker is not confirming retry copies (the original is requeued, so nothing is lost, but it is redelivered until the publish succeeds), and the logged cause names the fault (e.g. `timed out waiting for the broker`). So does `Publish for retry was nacked by the broker; dead-lettering the original`: the broker refused the copy outright (typically a full wait queue), and the original went to the DLQ.

`Queue has no dead-letter exchange and no onPoison declaration - message will be lost on nack` is the line to alert on for genuine, undeclared loss. It has two wordings from two code paths — `message` from the retry pipeline, `poison message` when the payload never reached the handler — so match on the shared prefix `Queue has no dead-letter exchange and no onPoison declaration`. Since 3.0 `defineContract` rejects that queue shape, so this can only reach a running worker through a hand-built `ContractDefinition` that bypassed the builder: treat it as a bug report, not a tuning signal.

The worker and `defineContract` answer "does this queue have a dead-letter exchange?" with the same predicate, so the two cannot disagree: **a DLX set through the raw `arguments` passthrough** (`arguments: { "x-dead-letter-exchange": "orders-dlx" }`) counts as configured everywhere. Such a queue passes the builder and logs the ordinary DLQ hand-off — it never trips this warning, and it is never described as discarded. What the worker still cannot see is a DLX applied as a **broker policy**: the contract carries no declaration, so it needs `onPoison: "drop"` to pass the builder and will log the discard line while the broker dead-letters correctly (see the `@amqp-contract/worker` changelog entry for the poison-log split).

`Discarding message: queue is declared onPoison: "drop" and has no DLX` is data loss, but declared data loss — since 3.0 `defineContract` rejects any other consumed queue without a DLX, so the line can only appear on a queue whose author asked for it. It is an `info` for that reason. Alert on it only if you want to know how often the deliberate drop actually fires.

This is also where dead-letter failure reasons live. Messages nacked directly carry no `x-last-error` header, so the log line is the only record of _why_ — see [retry failed messages](/how-to/retry-failed-messages#inspect-retry-state).

## Choose between logging and tracing

Logging answers "what happened to this message"; the built-in OpenTelemetry instrumentation answers "where did the time go across services". They are complementary, and the library emits both independently — see [instrument with OpenTelemetry](/how-to/instrument-with-opentelemetry).

## Where next

- [Instrument with OpenTelemetry](/how-to/instrument-with-opentelemetry) — spans and metrics.
- [Troubleshoot](/how-to/troubleshoot) — diagnosing from these log lines.
