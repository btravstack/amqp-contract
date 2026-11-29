import {
  type ConsumerDefinition,
  type QueueDefinition,
  type ResolvedTtlBackoffRetryOptions,
} from "@amqp-contract/contract";
import {
  _internal_queueHasDeadLetterExchange,
  ttlBackoffBaseDelay,
  ttlBackoffWaitQueueName,
} from "@amqp-contract/contract/internal";
import { type AmqpClient, type Logger, PublishError } from "@amqp-contract/core";
import type { ConsumeMessage } from "amqplib";
import { OkAsync, P, type AsyncResult } from "unthrown";

import { NonRetryableError, isHandlerError } from "./errors.js";
import type { Outcome } from "./outcome.js";

type RetryContext = {
  amqpClient: AmqpClient;
  logger?: Logger | undefined;
};

/** Cap on the `x-last-error` header, in characters (≤ 4 KiB of UTF-8). */
export const MAX_LAST_ERROR_LENGTH = 1024;

/** amqplib encodes a headers table into a buffer of this size and throws past it. */
const MAX_ENCODED_HEADERS_BYTES = 65_536;

/**
 * An upper bound on the AMQP field-table encoding of `value`: a type byte,
 * then a length prefix and the bytes for strings, buffers and containers, and
 * at most 8 bytes for anything else. Never under the real size, so headers
 * that pass fit; ones that barely would have are refused a few bytes early.
 */
function encodedSizeUpperBound(value: unknown): number {
  if (typeof value === "string") return 5 + Buffer.byteLength(value);
  if (value instanceof Uint8Array) return 5 + value.byteLength;
  if (Array.isArray(value)) {
    return value.reduce((size: number, item) => size + encodedSizeUpperBound(item), 5);
  }
  if (typeof value === "object" && value !== null) {
    return Object.entries(value).reduce(
      (size, [key, item]) => size + 1 + Buffer.byteLength(key) + encodedSizeUpperBound(item),
      5,
    );
  }
  return 9;
}

/**
 * What to do with a delivery whose handler failed — decided by
 * {@link decideRetry} without touching the broker, carried out by
 * {@link handleError} (which returns the resulting {@link Outcome}; the
 * dispatch path settles the delivery from it).
 *
 * - `dead-letter` — `nack(requeue: false)`: the queue's DLX gets it.
 * - `requeue` — `nack(requeue: true)`: a quorum queue's native retry, counted
 *   by the broker in `x-delivery-count`.
 * - `republish` — publish a retry copy via the default exchange to
 *   `routingKey` (the queue itself, or a ttl-backoff wait-queue tier), then
 *   ack the original. `retryCount` is the copy's new `x-retry-count`.
 */
export type RetryAction =
  | { kind: "dead-letter"; reason: string }
  | { kind: "requeue"; retryCount: number }
  | { kind: "republish"; routingKey: string; retryCount: number; delayMs?: number | undefined };

/** By tag, not `instanceof`: see {@link isHandlerError}. */
const isNonRetryable = (error: Error): boolean =>
  isHandlerError(error) && error._tag === NonRetryableError.tag;

/**
 * A delivery's retry counter header, as a count. Headers arrive from the wire:
 * anything but a non-negative safe integer (a string, NaN, a negative, a
 * table — a producer bug or a forged header) counts as 0, so it can neither
 * bypass the retry budget (`"abc" >= 3` is false forever) nor compute an
 * undeclared wait-queue tier (`initialDelay * 2 ** NaN`).
 */
export function readCount(headers: Record<string, unknown> | undefined, name: string): number {
  const value = headers?.[name];
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

/**
 * Decide what a handler failure does to its delivery. Pure: the same error,
 * queue, headers and random source always give the same action.
 *
 * - A `NonRetryableError`, or a queue without retry (`mode: "none"`), dead-letters.
 * - A spent retry budget dead-letters.
 * - **immediate-requeue**: a quorum queue requeues (the broker counts
 *   deliveries in `x-delivery-count`); a classic queue republishes to ITSELF
 *   via the default exchange with an incremented `x-retry-count` —
 *   republishing to the original exchange would fan the copy out to every
 *   sibling queue bound to it.
 * - **ttl-backoff**: republish to the wait-queue tier of the attempt's base
 *   delay ({@link ttlBackoffBaseDelay}); the jittered delay rides on the
 *   copy's per-message `expiration`.
 *
 * @param rand - Random source for jitter, `[0, 1)`; defaults to `Math.random`.
 */
export function decideRetry(
  error: Error,
  queue: QueueDefinition,
  headers: Record<string, unknown> | undefined,
  rand: () => number = Math.random,
): RetryAction {
  if (isNonRetryable(error)) {
    return { kind: "dead-letter", reason: "non-retryable error" };
  }
  const config = queue.retry;
  if (config.mode === "none") {
    return { kind: "dead-letter", reason: "retry disabled (none mode)" };
  }

  if (config.mode === "immediate-requeue") {
    const retryCount =
      queue.type === "quorum"
        ? readCount(headers, "x-delivery-count")
        : readCount(headers, "x-retry-count");
    if (retryCount >= config.maxRetries) {
      return { kind: "dead-letter", reason: "max retries exceeded" };
    }
    return queue.type === "quorum"
      ? { kind: "requeue", retryCount }
      : { kind: "republish", routingKey: queue.name, retryCount: retryCount + 1 };
  }

  const retryCount = readCount(headers, "x-retry-count");
  if (retryCount >= config.maxRetries) {
    return { kind: "dead-letter", reason: "max retries exceeded" };
  }
  // The copy goes through the default exchange without `mandatory`, so the
  // tier must be one setup declared — and it is: `deriveTtlBackoffInfrastructure`
  // declares the base delay of every attempt in `[0, maxRetries)`, and
  // `readCount` plus the budget check above keep `retryCount` in that range.
  return {
    kind: "republish",
    routingKey: ttlBackoffWaitQueueName(queue.name, ttlBackoffBaseDelay(config, retryCount)),
    retryCount: retryCount + 1,
    delayMs: calculateRetryDelay(retryCount, config, rand),
  };
}

/**
 * Route a handler failure: {@link decideRetry}, then carry the action out —
 * publishing the retry copy when there is one — and answer the
 * {@link Outcome} the delivery must be settled with. It never settles the
 * delivery itself. The caller already logged the original error; this logs
 * only the routing decision.
 *
 * An RPC request is never retried, whatever its queue's retry config: the
 * caller is waiting on a `timeoutMs` shorter than most backoffs, so a retry
 * would re-run the handler for nobody (and the request's own `expiration`
 * would dead-letter the copy anyway). A failed RPC request is dead-lettered.
 */
export function handleError(
  ctx: RetryContext,
  error: Error,
  msg: ConsumeMessage,
  consumerName: string,
  consumer: ConsumerDefinition,
  options?: { isRpc?: boolean | undefined },
): AsyncResult<Outcome, never> {
  const queue = consumer.queue;
  const action: RetryAction =
    options?.isRpc && !isNonRetryable(error)
      ? { kind: "dead-letter", reason: "RPC requests are not retried" }
      : decideRetry(error, queue, msg.properties.headers);
  const fields = { consumerName, queueName: queue.name };

  switch (action.kind) {
    case "dead-letter":
      ctx.logger?.info(`Sending to DLQ: ${action.reason}`, fields);
      logDeadLetter(ctx, msg, queue);
      return OkAsync({ kind: "dead-lettered", error, reason: action.reason });
    case "requeue":
      ctx.logger?.info("Retrying message (requeue)", {
        ...fields,
        retryCount: action.retryCount,
      });
      return OkAsync({ kind: "requeued", error, reason: "immediate requeue" });
    case "republish":
      ctx.logger?.info("Retrying message (republish)", {
        ...fields,
        routingKey: action.routingKey,
        retryCount: action.retryCount,
        ...(action.delayMs !== undefined ? { delayMs: action.delayMs } : {}),
      });
      return publishForRetry(ctx, {
        msg,
        exchange: "",
        routingKey: action.routingKey,
        queueName: queue.name,
        delayMs: action.delayMs,
        error,
      });
  }
}

/**
 * Calculate the per-message retry delay: the attempt's base delay
 * ({@link ttlBackoffBaseDelay}) with optional jitter applied.
 *
 * The jittered value only spreads messages WITHIN their delay tier — tier
 * selection uses the base delay, so all copies of an attempt land in the same
 * wait queue and the tier's queue-level TTL (the jitter ceiling) bounds the
 * head-of-line skew.
 */
function calculateRetryDelay(
  retryCount: number,
  config: ResolvedTtlBackoffRetryOptions,
  rand: () => number = Math.random,
): number {
  const { maxDelayMs, jitter } = config;

  let delay: number = ttlBackoffBaseDelay(config, retryCount);

  if (jitter) {
    // ± 50% jitter, centred on the calculated delay (range: [0.5x, 1.5x],
    // mean 1.0x).
    delay = delay * (0.5 + rand());
  }

  // Clamp AFTER jitter so the upper jitter bound cannot push the delay past
  // `maxDelayMs`.
  return Math.floor(Math.min(delay, maxDelayMs));
}

/**
 * Publish message with an incremented x-retry-count header and optional TTL.
 *
 * The retry copy republishes `msg.content` — the exact bytes the broker
 * delivered. `AmqpClient.publish` passes Buffers through untouched, so JSON,
 * compressed, and binary payloads all survive the retry hop byte-for-byte.
 *
 * Retry republish paths route via the default exchange (classic-queue
 * immediate-requeue republishes to the queue itself; ttl-backoff publishes to
 * the tier wait queue), so the redelivered `fields.routingKey` is no longer
 * the original one. The first republish stamps it into
 * `x-original-routing-key`, and subsequent republishes preserve that header.
 */
function publishForRetry(
  ctx: RetryContext,
  {
    msg,
    exchange,
    routingKey,
    queueName,
    delayMs,
    error,
  }: {
    msg: ConsumeMessage;
    exchange: string;
    routingKey: string;
    queueName: string;
    delayMs?: number | undefined;
    error: Error;
  },
): AsyncResult<Outcome, never> {
  // The copy is published by the WORKER, through the default exchange. Two
  // things the sender set must not ride along: `CC` / `BCC` route a copy to
  // every key they list — a queue name, here — and a `userId` that is not
  // this connection's gets the channel closed (406), on every redelivery.
  const { CC: _cc, BCC: _bcc, ...headers } = msg.properties.headers ?? {};
  const { userId: _userId, ...properties } = msg.properties;
  const newRetryCount = readCount(headers, "x-retry-count") + 1;
  const firstFailure = headers["x-first-failure-timestamp"];
  const originalRoutingKey = headers["x-original-routing-key"];

  const retryHeaders = {
    ...headers,
    "x-retry-count": newRetryCount,
    // Bounded: headers ride in one AMQP frame, and a handler error
    // carrying a stack or payload dump could exceed frame_max — a
    // connection error on every retry, a poison loop.
    "x-last-error": error.message.slice(0, MAX_LAST_ERROR_LENGTH),
    // Carried over only when well-formed; a forged or corrupt value is
    // replaced, never propagated down the retry chain.
    "x-first-failure-timestamp":
      typeof firstFailure === "number" && Number.isSafeInteger(firstFailure) && firstFailure > 0
        ? firstFailure
        : Date.now(),
    "x-original-routing-key":
      typeof originalRoutingKey === "string" ? originalRoutingKey : msg.fields.routingKey,
  };

  // A copy amqplib cannot encode is never sent: its throw lands in
  // amqp-connection-manager's publish loop and comes back, `publishTimeoutMs`
  // later, as a timeout — which requeues the original, forever on a classic
  // queue. The delivered headers already filled the buffer, so no retry can
  // ever be published: dead-letter it.
  if (encodedSizeUpperBound(retryHeaders) > MAX_ENCODED_HEADERS_BYTES) {
    ctx.logger?.error(
      "Message headers leave no room for the retry headers; dead-lettering instead of retrying",
      { queueName, retryCount: newRetryCount, maxHeadersBytes: MAX_ENCODED_HEADERS_BYTES },
    );
    return OkAsync({
      kind: "dead-lettered",
      error,
      reason: "headers too large to carry the retry headers",
    });
  }

  // Publish FIRST; the original is acked (outcome `retried`) only once the
  // broker confirmed the copy.
  //
  // Acking before publishing would lose the message if the publish then fails:
  // the broker has already discarded the original delivery and the retry copy
  // never made it out. By publishing first and acking on success, we ensure the
  // message is not lost on a publish failure — see the `PublishError` branch
  // below for what happens to the original instead.
  return ctx.amqpClient
    .publish({ exchange, routingKey }, msg.content, {
      ...properties,
      ...(delayMs !== undefined ? { expiration: delayMs.toString() } : {}), // Per-message TTL
      headers: retryHeaders,
    })
    .map((): Outcome => {
      // Publish confirmed by the broker — safe to ack the original now.
      ctx.logger?.info("Message published for retry", {
        queueName,
        retryCount: newRetryCount,
        ...(delayMs !== undefined ? { delayMs } : {}),
      });
      return { kind: "retried", error, delayMs };
    })
    .recoverErrCases((matcher) =>
      matcher.with(P.tag(PublishError.tag), (publishError): Outcome => {
        const fields = {
          queueName,
          retryCount: newRetryCount,
          ...(delayMs !== undefined ? { delayMs } : {}),
          error: publishError,
        };
        // A nack is the broker's definitive refusal of the copy (e.g. the
        // target at `x-max-length` with `x-overflow: reject-publish`), and it
        // would refuse the next one too. Requeueing would loop: the original
        // comes back with its retry headers unchanged, and on a classic queue
        // nothing counts those redeliveries. Dead-letter it instead.
        if (publishError.reason === "nacked") {
          ctx.logger?.error(
            "Publish for retry was nacked by the broker; dead-lettering the original",
            fields,
          );
          return { kind: "dead-lettered", error, reason: "retry publish nacked by the broker" };
        }
        // A timeout or a closed channel is transient. Requeue the ORIGINAL:
        // it is redelivered with its retry headers unchanged, so the retry
        // budget is intact and nothing is lost or dead-lettered for an
        // infrastructure hiccup. (After a timeout the copy may still have
        // landed late, so the handler can run twice — at-least-once.)
        ctx.logger?.error(
          "Publish for retry failed; requeueing the original for redelivery",
          fields,
        );
        return { kind: "requeued", error, reason: "retry publish failed" };
      }),
    );
}

/**
 * Log where a dead-lettered message goes — `nack(requeue: false)` relies on
 * the queue's DLX configuration. Three cases, logged as distinct facts:
 *
 * - a DLX is configured — the message is handed off, `info`;
 * - no DLX but `onPoison: "drop"` — the author declared the loss, `info`;
 * - neither — an undeclared loss. `defineContract` rejects such a queue, so
 *   this is only reachable via a hand-built `ContractDefinition` that bypassed
 *   it. That is exactly the accident the guard exists to catch, so it keeps the
 *   `warn`.
 *
 * The branch must test what the message claims: asserting a declaration the
 * queue does not carry would be a lie in the operator's logs. "Is there a DLX?"
 * is therefore the guard's own question, asked through the shared
 * {@link _internal_queueHasDeadLetterExchange} — a queue dead-lettering through
 * the raw `arguments` passthrough is handed off, not reported as lost.
 */
function logDeadLetter(ctx: RetryContext, msg: ConsumeMessage, queue: QueueDefinition): void {
  const queueName = queue.name;
  const fields = { queueName, deliveryTag: msg.fields.deliveryTag };

  if (_internal_queueHasDeadLetterExchange(queue)) {
    ctx.logger?.info("Sending message to DLQ", fields);
  } else if (queue.onPoison === "drop") {
    ctx.logger?.info(
      'Discarding message: queue is declared onPoison: "drop" and has no DLX',
      fields,
    );
  } else {
    ctx.logger?.warn(
      "Queue has no dead-letter exchange and no onPoison declaration - message will be lost on nack",
      fields,
    );
  }
}

/**
 * Internal helpers exposed for unit testing only. Not part of the public API.
 *
 * @internal
 */
export const _internalForTesting = {
  calculateRetryDelay,
  publishForRetry,
};
