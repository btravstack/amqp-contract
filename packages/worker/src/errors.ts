import { recaptureStack } from "@amqp-contract/core/internal";
import { TaggedError } from "unthrown";

export { isRpcError, MessageValidationError, RpcError, rpcError } from "@amqp-contract/core";

/**
 * Retryable errors - transient failures that may succeed on retry
 * Examples: network timeouts, rate limiting, temporary service unavailability
 *
 * Use this error type when the operation might succeed if retried.
 * The worker will apply exponential backoff and retry the message.
 *
 * Built on unthrown's {@link TaggedError}, so it carries a namespaced `_tag` of
 * `"@amqp-contract/RetryableError"` (to avoid colliding with other libraries'
 * tags in a shared error matcher) for exhaustive dispatch via
 * `result.match({ ok, defect, errCases: (matcher) =>
 * matcher.with(P.tag("@amqp-contract/RetryableError"), …) })`; the `Error.name` is
 * kept bare (`"RetryableError"`).
 */
export class RetryableError extends TaggedError("@amqp-contract/RetryableError", {
  name: "RetryableError",
})<{
  cause?: unknown;
}> {
  /** The `_tag`, for `P.tag(RetryableError.tag)` without a raw string. */
  static readonly tag = "@amqp-contract/RetryableError";

  constructor(message: string, cause?: unknown) {
    super({ cause });
    this.message = message;
    recaptureStack(this);
  }
}

/**
 * Non-retryable errors - permanent failures that should not be retried
 * Examples: invalid data, business rule violations, permanent external failures
 *
 * Use this error type when retrying would not help - the message will be
 * immediately sent to the dead letter queue (DLQ) if configured. Carries a
 * namespaced `_tag` of `"@amqp-contract/NonRetryableError"`; the `Error.name` is
 * kept bare (`"NonRetryableError"`).
 */
export class NonRetryableError extends TaggedError("@amqp-contract/NonRetryableError", {
  name: "NonRetryableError",
})<{
  cause?: unknown;
}> {
  /** The `_tag`, for `P.tag(NonRetryableError.tag)` without a raw string. */
  static readonly tag = "@amqp-contract/NonRetryableError";

  constructor(message: string, cause?: unknown) {
    super({ cause });
    this.message = message;
    recaptureStack(this);
  }
}

/**
 * Any handler-signalled error — the union a handler may put in the `Err`
 * channel of its `AsyncResult`. Discriminate on `_tag`
 * (`"@amqp-contract/RetryableError"` / `"@amqp-contract/NonRetryableError"`),
 * e.g. with the error matcher (`matcher.with(P.tag("@amqp-contract/RetryableError"),
 * …)`).
 *
 * Previously an abstract base class; now a tagged union, because unthrown's
 * `TaggedError` mints a distinct base class per tag. Use {@link isHandlerError}
 * for runtime narrowing instead of `instanceof HandlerError`.
 */
export type HandlerError = RetryableError | NonRetryableError;

// =============================================================================
// Type Guards
// =============================================================================

/**
 * Narrow an unknown value to {@link HandlerError}.
 *
 * `HandlerError` is a union type with no runtime counterpart, so there is no
 * `instanceof HandlerError` to reach for — this guard is the only one-step way
 * to ask "is this either of the two handler errors?".
 *
 * For the per-class question, compare the tag: `error._tag ===
 * NonRetryableError.tag`. Like this guard, that also recognises an error built
 * by the package's other module format (ESM vs CJS), which `instanceof` does
 * not.
 *
 * @param error - The error to check
 * @returns True if the error is a RetryableError or a NonRetryableError
 *
 * @example
 * ```typescript
 * import { isHandlerError } from '@amqp-contract/worker';
 *
 * function report(error: unknown) {
 *   if (isHandlerError(error)) {
 *     // error is RetryableError | NonRetryableError
 *     console.log('Handler error:', error.name, error.message);
 *   }
 * }
 * ```
 */
export function isHandlerError(error: unknown): error is HandlerError {
  const tag = error instanceof Error ? (error as { _tag?: unknown })._tag : undefined;
  return tag === RetryableError.tag || tag === NonRetryableError.tag;
}

// =============================================================================
// Qualifier Factories
// =============================================================================

/**
 * Build a `fromPromise` qualifier that wraps the rejection cause in a
 * {@link RetryableError} with the given message.
 *
 * `fromPromise` requires a qualify mapper as its second argument; writing it
 * by hand every time (`(e) => retryable("...", e)`) is the most re-introduced
 * mistake in this codebase. The factory removes the boilerplate:
 *
 * @example
 * ```typescript
 * import { qualifyRetryable } from '@amqp-contract/worker';
 * import { fromPromise } from 'unthrown';
 *
 * const handler = ({ input: { payload } }) =>
 *   fromPromise(processPayment(payload), qualifyRetryable('Payment service unavailable'))
 *     .map(() => undefined);
 *
 * // Equivalent to:
 * // fromPromise(processPayment(payload), (e) => retryable('Payment service unavailable', e))
 * ```
 */
export function qualifyRetryable(message: string): (cause: unknown) => RetryableError {
  return (cause) => new RetryableError(message, cause);
}

/**
 * Build a `fromPromise` qualifier that wraps the rejection cause in a
 * {@link NonRetryableError} with the given message — the permanent-failure
 * counterpart of {@link qualifyRetryable}.
 *
 * @example
 * ```typescript
 * import { qualifyNonRetryable } from '@amqp-contract/worker';
 * import { fromPromise } from 'unthrown';
 *
 * const handler = ({ input: { payload } }) =>
 *   fromPromise(chargeCard(payload), qualifyNonRetryable('Card permanently declined'))
 *     .map(() => undefined);
 * ```
 */
export function qualifyNonRetryable(message: string): (cause: unknown) => NonRetryableError {
  return (cause) => new NonRetryableError(message, cause);
}
