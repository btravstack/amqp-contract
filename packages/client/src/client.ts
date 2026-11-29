import { randomUUID } from "node:crypto";

import {
  type CompressionAlgorithm,
  type ContractDefinition,
  type InferPublisherNames,
  type InferRpcNames,
  type RpcDefinition,
  type RpcErrorMap,
} from "@amqp-contract/contract";
import {
  AmqpClient,
  type ConnectionError,
  type AmqpPublishOptions,
  type ConnectionSource,
  type Logger,
  MessagingSemanticConventions,
  PublishError,
  RPC_ERROR_CODE_HEADER,
  RpcError,
  TechnicalError,
  type TelemetryProvider,
  type TopologyMode,
  defaultTelemetryProvider,
} from "@amqp-contract/core";
import {
  decodeMessage,
  encodeMessage,
  endSpanError,
  endSpanSuccess,
  publisherTopology,
  recordLateRpcReply,
  recordPublishMetric,
  recordRpcCallMetric,
  runWithTraceContext,
  startOrClose,
  startPublishSpan,
  technicalDefect,
} from "@amqp-contract/core/internal";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import { fromSchemaAsync } from "@unthrown/standard-schema";
import {
  Err,
  fromExecutor,
  Ok,
  OkAsync,
  P,
  type AsyncResult,
  type Result,
  type Settle,
} from "unthrown";

import { MessageValidationError, RpcCancelledError, RpcTimeoutError } from "./errors.js";
import { chainInterceptors } from "./interceptors.js";
import type {
  CallError as InterceptorCallError,
  CallInterceptor,
  CallInterceptorArgs,
  ClientPublishError,
  PublishInterceptor,
  PublishInterceptorArgs,
} from "./interceptors.js";
import type {
  ClientInferPublisherInput,
  ClientInferRpcErrors,
  ClientInferRpcRequestInput,
  ClientInferRpcResponseOutput,
} from "./types.js";

/**
 * The RabbitMQ direct-reply-to pseudo-queue. Publishing with `replyTo` set to
 * this value tells the server to deliver the response back to the consumer
 * subscribed on this queue on the same channel — no real queue is created and
 * no setup is required beyond consuming from it once with `noAck: true`.
 *
 * @see https://www.rabbitmq.com/docs/direct-reply-to
 */
const DIRECT_REPLY_TO = "amq.rabbitmq.reply-to";

/**
 * In-flight RPC call tracked by `TypedAmqpClient`. The reply consumer
 * looks up entries by `correlationId` when responses arrive.
 *
 * ```text
 * awaiting-reply ──reply──▶ validating-reply ──validated──┐
 *       │                          │                      ├──▶ settled
 *       └── timeout · close() · request invalid or unsent ─┘
 * ```
 *
 * An entry stays in the map for both live phases and leaves it only when
 * settled, so `close()` and the timeout reach a call in either one.
 */
type PendingCall = {
  rpcName: string;
  responseSchema: StandardSchemaV1;
  /**
   * The RPC's declared `errors` map (code → message definition), used to
   * validate the `data` of a typed error reply. Undefined when the RPC
   * declares no errors — any error reply then resolves to a `Defect` (a
   * {@link TechnicalError} cause).
   */
  rpcErrorSchemas?: RpcErrorMap | undefined;
  /** A reply is accepted only while `awaiting-reply`; a second one is late. */
  phase: "awaiting-reply" | "validating-reply";
  /**
   * The one way a call ends: clear its timer, drop its entry, resolve the
   * caller. Only the first call has an effect.
   */
  settle: (result: Result<unknown, InterceptorCallError>) => void;
};

/**
 * Publish options that extend core's AmqpPublishOptions with optional compression support.
 */
export type PublishOptions = AmqpPublishOptions & {
  /**
   * Optional compression algorithm to use for the message payload.
   * When specified, the message will be compressed using the chosen algorithm
   * and the contentEncoding header will be set automatically.
   */
  compression?: CompressionAlgorithm | undefined;
};

/**
 * Options for creating a client. The connection comes from `urls` (dialled
 * and pooled — in a pool of its own, never shared with a worker) or from an
 * explicit, caller-owned `connection` (see {@link ConnectionSource}).
 */
export type CreateClientOptions<TContract extends ContractDefinition> = ConnectionSource & {
  contract: TContract;
  logger?: Logger | undefined;
  /**
   * Optional telemetry provider for tracing and metrics.
   * If not provided, uses the default provider which attempts to load OpenTelemetry.
   * OpenTelemetry instrumentation is automatically enabled if @opentelemetry/api is installed.
   */
  telemetry?: TelemetryProvider | undefined;
  /**
   * Default publish options that will be applied to all publish operations.
   * These can be overridden by options passed to the publish method.
   * By default, persistent is set to true for message durability.
   */
  defaultPublishOptions?: PublishOptions | undefined;
  /**
   * Maximum time in ms to wait for the AMQP connection to become ready before
   * `create()` answers `Err(ConnectionError)`. Defaults
   * to 30s (the {@link AmqpClient}'s `DEFAULT_CONNECT_TIMEOUT_MS`). Pass `null`
   * to disable the timeout and let amqp-connection-manager retry indefinitely.
   *
   * With `urls`, each dial is also bounded by amqplib's socket timeout, half
   * this value unless `connectionOptions.connectionOptions.timeout` is set, so
   * the deadline holds even against a peer that accepts TCP and never answers
   * the AMQP handshake (the error's cause is then `connect ETIMEDOUT`).
   */
  connectTimeoutMs?: number | null | undefined;
  /**
   * Maximum time in ms a publish may sit buffered waiting for the broker
   * before it fails with `PublishError` (reason `"timeout"`, on the `E`
   * channel). Maps to amqp-connection-manager's channel-level
   * `publishTimeout`. Defaults to 30s (the {@link AmqpClient}'s
   * `DEFAULT_PUBLISH_TIMEOUT_MS`). Pass `null` to disable, restoring
   * unbounded buffering — a publish issued during an outage then never
   * settles. Applies to `publish(...)` and to the request publish of
   * `call(...)` alike.
   */
  publishTimeoutMs?: number | null | undefined;
  /**
   * Interceptors wrapping every `publish(...)`: the first entry is the
   * outermost. Each can patch the message/options, observe the outcome,
   * retry by calling `next` again, or short-circuit. A patched message is
   * validated exactly like the caller's original.
   */
  publishInterceptors?: readonly PublishInterceptor[] | undefined;
  /**
   * Interceptors wrapping every `call(...)` round trip (request validation,
   * publish, reply await): the first entry is the outermost.
   */
  callInterceptors?: readonly CallInterceptor[] | undefined;
  /**
   * What the client does with its topology on every (re)connect. The client
   * only touches what its publishes need to be routed AND retained: its
   * publishers' exchanges, everything they route to (exchange-to-exchange
   * bindings, transitively), every queue reachable that way with its binding,
   * and the RPC request queues — so a message published before the worker
   * started is kept, not dropped. Those queues get the worker's exact
   * arguments and their dead-letter path (the dead-letter exchange, the
   * queues bound to it and those bindings), but no retry wait queues;
   * unrelated and exclusive queues are never touched.
   *
   * - `"assert"` (default) — declare them.
   * - `"passive"` — only check they exist; `create()` fails if one is missing.
   * - `"none"` — touch nothing (topology is provisioned elsewhere).
   */
  topology?: TopologyMode | undefined;
};

/**
 * Per-call options for `client.call()`.
 */
export type CallOptions = {
  /**
   * Maximum time in ms to wait for an RPC reply. If exceeded, the call resolves
   * to `Err(RpcTimeoutError)` and the in-memory correlation entry is cleared.
   * A late reply arriving after the timeout is silently dropped.
   *
   * Required: RPC without a timeout is a footgun.
   */
  timeoutMs: number;

  /**
   * Optional AMQP message properties to merge into the request. `replyTo` and
   * `correlationId` are managed by the client and cannot be overridden.
   */
  publishOptions?: Omit<AmqpPublishOptions, "replyTo" | "correlationId">;
};

/**
 * Type-safe AMQP client for publishing messages
 */
export class TypedAmqpClient<TContract extends ContractDefinition> {
  /**
   * In-flight RPC calls keyed by `correlationId`. An entry is removed when
   * its call settles: reply validated, timeout, failed publish, or `close()`.
   */
  private readonly pendingCalls = new Map<string, PendingCall>();

  /**
   * Consumer tag of the reply consumer subscribed on `amq.rabbitmq.reply-to`.
   * Set when the contract has at least one entry in `rpcs`; undefined otherwise.
   */
  private replyConsumerTag?: string;

  private constructor(
    private readonly contract: TContract,
    private readonly amqpClient: AmqpClient,
    private readonly defaultPublishOptions: PublishOptions,
    private readonly logger?: Logger,
    private readonly telemetry: TelemetryProvider = defaultTelemetryProvider,
    private readonly publishInterceptors: readonly PublishInterceptor[] = [],
    private readonly callInterceptors: readonly CallInterceptor[] = [],
  ) {}

  /**
   * Create a type-safe AMQP client from a contract.
   *
   * Connection management (including automatic reconnection) is handled internally
   * by amqp-connection-manager via the {@link AmqpClient}. The client establishes
   * infrastructure asynchronously in the background once the connection is ready.
   *
   * Connections are shared across clients with the same URLs and connection
   * options — but never with a worker, which draws from a separate pool. Pass
   * `connection` to use (and share) a connection you own instead.
   */
  static create<TContract extends ContractDefinition>(
    options: CreateClientOptions<TContract>,
  ): AsyncResult<TypedAmqpClient<TContract>, ConnectionError> {
    const {
      contract,
      defaultPublishOptions,
      logger,
      telemetry,
      connectTimeoutMs,
      publishTimeoutMs,
      publishInterceptors,
      callInterceptors,
      topology,
    } = options;
    return startOrClose(
      () =>
        new TypedAmqpClient(
          contract,
          // Scoped to what a publisher needs to route and retain a message.
          new AmqpClient(publisherTopology(contract), {
            urls: options.urls,
            connectionOptions: options.connectionOptions,
            connection: options.connection,
            // A pool of its own: never share a TCP connection with a worker.
            connectionPool: "client",
            connectTimeoutMs,
            publishTimeoutMs,
            logger,
            topology,
          }),
          { persistent: true, ...defaultPublishOptions },
          logger,
          telemetry ?? defaultTelemetryProvider,
          publishInterceptors ?? [],
          callInterceptors ?? [],
        ),
      (client) =>
        client.amqpClient.waitForConnect().flatMap(() => client.setupReplyConsumerIfNeeded()),
      { name: "client", logger },
    );
  }

  /**
   * If the contract has any RPC entry, subscribe to `amq.rabbitmq.reply-to`
   * once. Replies for every in-flight call arrive on this single consumer and
   * are demultiplexed by `correlationId`.
   */
  private setupReplyConsumerIfNeeded(): AsyncResult<void, never> {
    const rpcs = this.contract.rpcs ?? {};
    if (Object.keys(rpcs).length === 0) {
      return OkAsync(undefined);
    }

    return this.amqpClient
      .consume(DIRECT_REPLY_TO, (msg) => this.handleRpcReply(msg), { noAck: true })
      .tap((tag) => {
        this.replyConsumerTag = tag;
      })
      .map(() => undefined);
  }

  /**
   * Demultiplex an RPC reply by `correlationId`, validate the body against the
   * call's response schema, and resolve the awaiting caller. Replies with no
   * matching pending call (the call already timed out, was cancelled, or the
   * correlationId is unknown) are logged at warn — a non-zero rate of these
   * usually indicates a tuning problem (handler latency exceeds caller
   * timeout). The `messaging.rpc.late_reply` counter lets dashboards alert on
   * sustained drift without parsing logs.
   */
  private handleRpcReply(msg: Parameters<Parameters<AmqpClient["consume"]>[1]>[0]): void {
    if (!msg) return;
    const correlationId = msg.properties.correlationId;
    if (typeof correlationId !== "string") {
      this.logger?.warn("Received RPC reply without correlationId; dropping", {
        deliveryTag: msg.fields.deliveryTag,
      });
      recordLateRpcReply(this.telemetry, "missing-correlation-id");
      return;
    }
    const pending = this.pendingCalls.get(correlationId);
    if (!pending || pending.phase !== "awaiting-reply") {
      this.logger?.warn(
        "Received RPC reply for unknown correlationId (caller already timed out or cancelled)",
        { correlationId },
      );
      recordLateRpcReply(this.telemetry, "unknown-correlation-id");
      return;
    }
    // Move on a phase so a duplicate reply is treated as late, but keep the
    // entry and its timer: the schema validation below is asynchronous, and
    // a slow (or never-settling) validator must not extend the caller's
    // `timeoutMs` budget, nor outlive `close()`. If either ends the call
    // first, the eventual validation outcome is dropped (`settle` is
    // idempotent).
    pending.phase = "validating-reply";

    // The same codec as the worker's inbound path: an undecodable or
    // oversized reply is an unexpected infrastructure fault (a Defect).
    const errorCode = msg.properties.headers?.[RPC_ERROR_CODE_HEADER];
    void decodeMessage(msg.content, msg.properties.contentEncoding)
      .flatMap((parsed) =>
        // A reply carrying the error-code header is a typed error reply: its
        // body is `{ message, data }` rather than the response payload.
        typeof errorCode === "string"
          ? this.resolveRpcErrorReply(pending, errorCode, parsed)
          : // `fromSchemaAsync` owns the validation boundary: schema issues
            // surface as the modeled error, a validator that throws or rejects
            // becomes a Defect — nothing can escape the consume callback and
            // crash the reply consumer. The timer stays armed until `settle`.
            fromSchemaAsync(pending.responseSchema)(parsed).mapErrCases((matcher) =>
              // oxlint-disable-next-line unthrown/no-catch-all-pattern -- SchemaIssues is a single non-union error type
              matcher.with(P._, (issues) => new MessageValidationError(pending.rpcName, issues)),
            ),
      )
      .then((result) => pending.settle(result));
  }

  /**
   * Resolve a pending call with a typed error reply: look up the error's
   * schema in the RPC's declared `errors` map, validate the reply's `data`
   * against it, and resolve the caller with `Err(RpcError<code, data>)`.
   *
   * An error code the contract does not declare resolves to a `Defect` (a
   * {@link TechnicalError} cause) — it means the two sides run different
   * contract versions (or the worker bypassed the type system), and the client
   * has no schema to give the data a type under.
   */
  private resolveRpcErrorReply(
    pending: PendingCall,
    errorCode: string,
    parsed: unknown,
  ): AsyncResult<never, MessageValidationError | RpcError> {
    // `Object.hasOwn` rather than plain indexing so prototype properties
    // (e.g. "toString") are not misclassified as declared error codes.
    const errorSchema =
      pending.rpcErrorSchemas && Object.hasOwn(pending.rpcErrorSchemas, errorCode)
        ? pending.rpcErrorSchemas[errorCode]
        : undefined;
    if (!errorSchema) {
      return technicalDefect(
        new TechnicalError(
          `RPC "${pending.rpcName}" replied with undeclared error code "${errorCode}"`,
        ),
      ).toAsync();
    }

    const body =
      typeof parsed === "object" && parsed !== null
        ? (parsed as { message?: unknown; data?: unknown })
        : {};
    // Wire message wins; the contract's declared default message (if any)
    // fills in when the reply carries none.
    const message = typeof body.message === "string" ? body.message : errorSchema.message;

    // `fromSchemaAsync` owns the validation boundary: schema issues surface as
    // the modeled error (mapped to MessageValidationError), a validator that
    // throws or rejects becomes a Defect — nothing can escape the consume
    // callback. A validated `data` resolves the caller with the typed
    // `Err(RpcError)`.
    return fromSchemaAsync(errorSchema.data)(body.data)
      .mapErrCases((matcher) =>
        // oxlint-disable-next-line unthrown/no-catch-all-pattern -- SchemaIssues is a single non-union error type
        matcher.with(P._, (issues) => new MessageValidationError(pending.rpcName, issues)),
      )
      .flatMap((validatedData) => Err(new RpcError(errorCode, validatedData, message)));
  }

  /**
   * Publish a message using a defined publisher.
   *
   * @param publisherName - The name of the publisher to use
   * @param message - The message to publish
   * @param options - Optional publish options including compression, headers, priority, etc.
   *
   * @remarks
   * If `options.compression` is specified, the message will be compressed before publishing
   * and the `contentEncoding` property will be set automatically. Any `contentEncoding`
   * value already in options will be overwritten by the compression algorithm.
   */
  publish<TName extends InferPublisherNames<TContract>>(
    publisherName: TName,
    message: ClientInferPublisherInput<TContract, TName>,
    options?: PublishOptions,
  ): AsyncResult<void, MessageValidationError | PublishError> {
    const startTime = Date.now();
    // TypeScript constrains TName to declared publisher names, but a JS caller
    // (or a stale name surviving a contract change behind a cast) reaches this
    // at runtime — that must surface as a Defect, never escape as a raw
    // TypeError from the destructuring below.
    const publisher = this.contract.publishers?.[publisherName as string];
    if (publisher === undefined) {
      const declared = Object.keys(this.contract.publishers ?? {}).join(", ") || "(none)";
      return technicalDefect(
        new TechnicalError(
          `Unknown publisher "${String(publisherName)}". Declared publishers: ${declared}.`,
        ),
      ).toAsync();
    }
    const { exchange, routingKey } = publisher;

    // Start telemetry span
    const span = startPublishSpan(this.telemetry, exchange.name, routingKey, {
      [MessagingSemanticConventions.AMQP_PUBLISHER_NAME]: String(publisherName),
    });

    // `fromSchemaAsync` owns the validation boundary: schema issues surface as
    // the modeled MessageValidationError, while a validator that throws
    // synchronously or rejects is an unexpected infrastructure fault and
    // becomes a Defect — it can never escape `publish()` as a raw throw.
    const validateMessage = (rawMessage: unknown): AsyncResult<unknown, MessageValidationError> =>
      fromSchemaAsync(publisher.message.payload)(rawMessage).mapErrCases((matcher) =>
        // oxlint-disable-next-line unthrown/no-catch-all-pattern -- SchemaIssues is a single non-union error type
        matcher.with(P._, (issues) => new MessageValidationError(String(publisherName), issues)),
      );

    const publishMessage = (
      validatedMessage: unknown,
      callOptions: PublishOptions,
    ): AsyncResult<void, PublishError> => {
      // Merge default options with provided options
      const mergedOptions = { ...this.defaultPublishOptions, ...callOptions };

      // Compression is a codec concern, not an AMQP property: strip it, and
      // let the codec set `contentEncoding` to match what it produced.
      const { compression, ...restOptions } = mergedOptions;

      // A broker-side failure is AmqpClient's modeled PublishError already.
      return encodeMessage(validatedMessage, compression).flatMap(({ body, contentEncoding }) =>
        // The producer span is active while core stamps the trace headers.
        runWithTraceContext(undefined, span, () =>
          this.amqpClient.publish(
            { exchange: publisher.exchange.name, routingKey: publisher.routingKey ?? "" },
            body,
            contentEncoding ? { ...restOptions, contentEncoding } : restOptions,
          ),
        ).tap(() => {
          this.logger?.info("Message published successfully", {
            publisherName: String(publisherName),
            exchange: publisher.exchange.name,
            routingKey: publisher.routingKey,
            compressed: !!compression,
          });
        }),
      );
    };

    // Interceptors wrap validation + publish; telemetry stays outermost so
    // the span covers interceptor work too.
    const terminal = (args: PublishInterceptorArgs): AsyncResult<void, ClientPublishError> =>
      validateMessage(args.message)
        .flatTap(() =>
          this.validateHeaders(
            publisher.message.headers,
            { ...this.defaultPublishOptions, ...args.options }.headers,
            String(publisherName),
          ),
        )
        .flatMap((validatedMessage) => publishMessage(validatedMessage, args.options));

    // Explicit type arguments: TArgs must be the wire-level interceptor shape
    // (message: unknown), not the narrower type inferred from this literal.
    return this.instrument(
      chainInterceptors<
        PublishInterceptorArgs,
        { message?: unknown; options?: PublishOptions },
        void,
        ClientPublishError
      >(
        this.publishInterceptors,
        { publisherName: String(publisherName), message, options: options ?? {} },
        terminal,
      ),
      span,
      startTime,
      (success, durationMs) =>
        recordPublishMetric(this.telemetry, exchange.name, routingKey, success, durationMs),
    );
  }

  /**
   * Invoke an RPC defined via `defineRpc` and await the typed response.
   *
   * The request payload is validated against the RPC's request schema, then
   * published to the AMQP default exchange with the server's queue name as
   * routing key, `replyTo` set to `amq.rabbitmq.reply-to`, and a fresh UUID
   * `correlationId`. The returned AsyncResult resolves once a matching reply
   * arrives and validates against the response schema, or once `timeoutMs`
   * elapses (whichever comes first).
   *
   * @example
   * ```typescript
   * const result = await client.call('calculate', { a: 1, b: 2 }, { timeoutMs: 5_000 });
   * result.match({
   *   ok: (value) => console.log(value.sum), // 3
   *   errCases: (matcher) =>
   *     matcher.with(
   *       P.tag("@amqp-contract/MessageValidationError"),
   *       P.tag("@amqp-contract/PublishError"),
   *       P.tag("@amqp-contract/RpcTimeoutError"),
   *       P.tag("@amqp-contract/RpcCancelledError"),
   *       P.tag("@amqp-contract/RpcError"),
   *       (error) => console.error(error),
   *     ),
   *   // Transport/infrastructure failures surface here, never in `errCases`.
   *   defect: (cause) => console.error(cause),
   * });
   * ```
   */
  call<TName extends InferRpcNames<TContract>>(
    rpcName: TName,
    request: ClientInferRpcRequestInput<TContract, TName>,
    options: CallOptions,
  ): AsyncResult<
    ClientInferRpcResponseOutput<TContract, TName>,
    | MessageValidationError
    | PublishError
    | RpcTimeoutError
    | RpcCancelledError
    | ClientInferRpcErrors<TContract, TName>
  > {
    type ResponseType = ClientInferRpcResponseOutput<TContract, TName>;
    type CallError =
      | MessageValidationError
      | PublishError
      | RpcTimeoutError
      | RpcCancelledError
      | ClientInferRpcErrors<TContract, TName>;

    const startTime = Date.now();
    // Same runtime guard as `publish()`: an undeclared RPC name from a JS
    // caller must become a Defect, not a raw TypeError.
    const rpc = this.contract.rpcs?.[rpcName as string];
    if (rpc === undefined) {
      const declared = Object.keys(this.contract.rpcs ?? {}).join(", ") || "(none)";
      return technicalDefect(
        new TechnicalError(`Unknown RPC "${String(rpcName)}". Declared RPCs: ${declared}.`),
      ).toAsync();
    }
    const queueName = rpc.queue.name;

    // RPC publishes to the default exchange with the queue name as routing key.
    const span = startPublishSpan(this.telemetry, "", queueName, {
      [MessagingSemanticConventions.AMQP_PUBLISHER_NAME]: String(rpcName),
    });

    // Interceptors wrap the full round trip (request validation, publish,
    // reply await) so they can adjust timeouts, stamp headers, or retry by
    // calling `next` again; telemetry stays outermost. Error/value types are
    // erased through the chain and restored at this public boundary; TArgs is
    // pinned to the wire-level interceptor shape (request: unknown).
    const chained = chainInterceptors<
      CallInterceptorArgs,
      { request?: unknown; options?: CallOptions },
      unknown,
      InterceptorCallError
    >(this.callInterceptors, { rpcName: String(rpcName), request, options }, (args) =>
      this.executeCall(String(rpcName), rpc, args, span),
    );

    // The round trip is recorded on its own histogram: folded into the publish
    // histogram, a slow handler would read as a slow broker.
    const instrumented = this.instrument(chained, span, startTime, (success, durationMs) =>
      recordRpcCallMetric(this.telemetry, queueName, String(rpcName), success, durationMs),
    );

    // Safe: executeCall resolves with the schema-validated response, and its
    // wire-level error union is the widened form of CallError.
    return instrumented as AsyncResult<ResponseType, CallError>;
  }

  /**
   * The uninstrumented RPC round trip: timeout validation, correlation
   * bookkeeping, request validation, publish, and reply await. Runs as the
   * terminal of the call-interceptor chain — `call()` owns telemetry and the
   * typed public signature.
   */
  private executeCall(
    rpcName: string,
    rpc: RpcDefinition,
    { request, options }: { request: unknown; options: CallOptions },
    span: ReturnType<typeof startPublishSpan>,
  ): AsyncResult<unknown, InterceptorCallError> {
    // setTimeout truncates fractional ms and clamps anything outside the
    // 32-bit signed integer range (~24.8 days) to 1ms, so reject those up
    // front as user errors rather than producing surprising behavior.
    const TIMEOUT_MAX_MS = 2_147_483_647;
    if (
      typeof options.timeoutMs !== "number" ||
      !Number.isFinite(options.timeoutMs) ||
      options.timeoutMs <= 0 ||
      options.timeoutMs > TIMEOUT_MAX_MS
    ) {
      return technicalDefect(
        new TechnicalError(
          `Invalid timeoutMs for RPC call to "${rpcName}": expected a finite positive number ≤ ${TIMEOUT_MAX_MS}, got ${String(options.timeoutMs)}`,
        ),
      ).toAsync();
    }

    const requestSchema = rpc.request.payload;
    const responseSchema = rpc.response.payload;
    const queueName = rpc.queue.name;

    const correlationId = randomUUID();

    // Set up the reply future + pending entry up front so a reply that arrives
    // racing the publish round-trip can find a slot. Cleanup on preflight
    // failure happens in the `.tapFailure` below.
    let resolveCall!: Settle<unknown, InterceptorCallError>;
    const callResultAsync = fromExecutor<unknown, InterceptorCallError>((settle) => {
      resolveCall = settle;
    });

    const settle: PendingCall["settle"] = (result) => {
      clearTimeout(timer);
      this.pendingCalls.delete(correlationId);
      resolveCall(result);
    };
    // The caller's hard budget, whichever phase the call is in when it fires.
    // On the monotonic clock: a wall-clock step (NTP) must not stretch it.
    const deadline = performance.now() + options.timeoutMs;
    const timer = setTimeout(
      () => settle(Err(new RpcTimeoutError(rpcName, options.timeoutMs))),
      options.timeoutMs,
    );

    this.pendingCalls.set(correlationId, {
      rpcName,
      responseSchema,
      rpcErrorSchemas: rpc.errors,
      phase: "awaiting-reply",
      settle,
    });

    // `fromSchemaAsync` owns the validation boundary: schema issues surface as
    // the modeled MessageValidationError, while a validator that throws
    // synchronously or rejects becomes a Defect — a sync throw can therefore
    // never escape the chain and leave the pending-call entry/timer dangling.
    const validateRequest = (): AsyncResult<unknown, MessageValidationError> =>
      fromSchemaAsync(requestSchema)(request).mapErrCases((matcher) =>
        // oxlint-disable-next-line unthrown/no-catch-all-pattern -- SchemaIssues is a single non-union error type
        matcher.with(P._, (issues) => new MessageValidationError(rpcName, issues)),
      );

    const publishRequest = (validatedRequest: unknown): AsyncResult<void, PublishError> => {
      // Validation is asynchronous: the call may have timed out or been
      // cancelled meanwhile. Its caller is gone — and may already be retrying.
      if (!this.pendingCalls.has(correlationId)) return OkAsync(undefined);
      // Merge `defaultPublishOptions` (persistent, priority, headers, …) with
      // the per-call options, then layer the RPC-managed fields on top so they
      // cannot be overridden. `compression` is intentionally dropped: RPCs
      // stay uncompressed in both directions by convention (worker replies
      // are never compressed), even though both sides could decode it.
      const { compression: _ignoredCompression, ...defaultsWithoutCompression } =
        this.defaultPublishOptions;
      const publishOptions: AmqpPublishOptions = {
        ...defaultsWithoutCompression,
        // A request nobody consumed before the caller gave up is dead weight:
        // let it expire rather than have a worker answer a caller that is
        // gone. The broker dead-letters it (x-death reason `expired`) — every
        // consumed queue has a DLX unless it is `onPoison: "drop"`. Per-call
        // `publishOptions.expiration` still wins.
        // What is left of the budget, read when the message is WRITTEN:
        // amqplib calls `expiration.toString()` in `channel.publish`, which
        // the channel wrapper only reaches once the connection is up. A
        // request that waited out an outage in the buffer therefore expires
        // at the caller's deadline, not a whole `timeoutMs` after it was sent.
        // AMQP wants an integer string: a fractional one gets the channel
        // closed with 406. Rounded up so the request never expires before
        // the caller gives up.
        expiration: {
          toString: () => String(Math.max(0, Math.ceil(deadline - performance.now()))),
        } as unknown as string,
        ...options.publishOptions,
        replyTo: DIRECT_REPLY_TO,
        correlationId,
        contentType: "application/json",
        // A request still buffered when the budget ends (the broker is
        // unreachable) is dropped from the buffer, never sent late.
        timeoutMs: Math.max(1, deadline - performance.now()),
      };
      // A broker-side failure is AmqpClient's modeled PublishError already.
      // The producer span is active while core stamps the trace headers, so
      // the RPC handler's span joins the caller's trace.
      return runWithTraceContext(undefined, span, () =>
        this.amqpClient.publish(
          { exchange: "", routingKey: queueName },
          validatedRequest,
          publishOptions,
        ),
      );
    };

    // A request that fails its schema or is not confirmed ends the call; a
    // confirmed one leaves it waiting for its reply. Either way the answer is
    // `callResultAsync`, so `timeoutMs` and `close()` end a call whose request
    // is still sitting in the channel's buffer (up to `publishTimeoutMs`).
    void validateRequest()
      .flatTap(() =>
        this.validateHeaders(
          rpc.request.headers,
          { ...this.defaultPublishOptions, ...options.publishOptions }.headers,
          rpcName,
        ),
      )
      .flatMap((validated) => publishRequest(validated))
      .then((sent) => {
        if (sent.isOk()) return;
        // The request's publish timeout is the call's remaining budget, so it
        // can fire in the same instant as `timer`: that is the call timing
        // out, not a broker-side failure for the caller to triage.
        const outOfBudget =
          sent.isErr() &&
          sent.error._tag === PublishError.tag &&
          sent.error.reason === "timeout" &&
          performance.now() >= deadline;
        settle(outOfBudget ? Err(new RpcTimeoutError(rpcName, options.timeoutMs)) : sent);
      });
    return callResultAsync;
  }

  /**
   * Whether the broker connection is up and the client is not closed — for a
   * readiness/health probe. `false` while reconnecting; publishes issued then
   * are buffered up to `publishTimeoutMs`.
   */
  isConnected(): boolean {
    return this.amqpClient.isConnected();
  }

  /**
   * Close the channel and connection. Cancels the reply consumer (if any) and
   * rejects every in-flight RPC call with `RpcCancelledError`.
   */
  close(): AsyncResult<void, never> {
    // Reject pending calls first — once close() runs, no reply will arrive.
    for (const pending of this.pendingCalls.values()) {
      pending.settle(Err(new RpcCancelledError(pending.rpcName)));
    }

    const cancelReply: AsyncResult<void, never> = this.replyConsumerTag
      ? // Swallow a cancel failure during close — it is best-effort cleanup and
        // surfaces as a `Defect` now, so recover it back to `Ok`.
        this.amqpClient.cancel(this.replyConsumerTag).recoverDefect((cause) => {
          this.logger?.warn("Failed to cancel RPC reply consumer during close", { error: cause });
          return Ok(undefined);
        })
      : OkAsync(undefined);

    return cancelReply.flatMap(() => this.amqpClient.close());
  }

  /**
   * Check the headers a publish is about to send against the message's
   * `headers` schema, when it declares one — the worker enforces the same
   * schema on arrival, where a mismatch can only dead-letter the message. The
   * headers are checked, not replaced: what the caller gave is what is sent.
   */
  private validateHeaders(
    schema: StandardSchemaV1 | undefined,
    headers: unknown,
    name: string,
  ): AsyncResult<unknown, MessageValidationError> {
    if (schema === undefined) return OkAsync(undefined);
    return fromSchemaAsync(schema)(headers ?? {}).mapErrCases((matcher) =>
      // oxlint-disable-next-line unthrown/no-catch-all-pattern -- SchemaIssues is a single non-union error type
      matcher.with(P._, (issues) => new MessageValidationError(name, issues)),
    );
  }

  /**
   * Attach the span and a duration metric to a chain, recording success on
   * `Ok` and failure on both `Err` and `Defect`. `publish()` records on the
   * publish histogram, `call()` on the RPC round-trip histogram.
   */
  private instrument<T, E>(
    chain: AsyncResult<T, E>,
    span: ReturnType<typeof startPublishSpan>,
    startTime: number,
    record: (success: boolean, durationMs: number) => void,
  ): AsyncResult<T, E> {
    return chain
      .tap(() => {
        endSpanSuccess(span);
        record(true, Date.now() - startTime);
      })
      .tapFailure((failure) => {
        // Both channels count as failures for metrics: a modeled `Err` and an
        // infrastructure `Defect` alike.
        const reported = failure.tag === "Err" ? failure.error : failure.cause;
        endSpanError(span, reported instanceof Error ? reported : new Error(String(reported)));
        record(false, Date.now() - startTime);
      });
  }
}
