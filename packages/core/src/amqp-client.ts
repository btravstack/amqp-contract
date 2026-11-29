import type { EventEmitter } from "node:events";

import type { ContractDefinition } from "@amqp-contract/contract";
import type {
  AmqpConnectionManager,
  AmqpConnectionManagerOptions,
  ChannelWrapper,
  ConnectionUrl,
  CreateChannelOpts,
} from "amqp-connection-manager";
import type { Channel, ConsumeMessage, Options } from "amqplib";
import {
  ErrAsync,
  fromPromise,
  fromSafePromise,
  fromSafeThrowable,
  Ok,
  OkAsync,
  type AsyncResult,
} from "unthrown";

import { encodeBody } from "./codec.js";
import { ConnectionManagerSingleton, type ConnectionLease } from "./connection-manager.js";
import { technicalDefect } from "./defect.js";
import {
  ConnectionError,
  PublishError,
  type PublishFailureReason,
  TechnicalError,
} from "./errors.js";
import type { Logger } from "./logger.js";
import { setupAmqpTopology, type TopologyMode } from "./setup.js";
import { injectTraceContext, runWithTraceContext } from "./telemetry.js";

/**
 * Invoke a SetupFunc, handling both callback-based and promise-based signatures.
 * Uses Function.length to distinguish (same approach as promise-breaker).
 * @internal
 */
function callSetupFunc(
  setup: NonNullable<CreateChannelOpts["setup"]>,
  channel: Channel,
): Promise<void> {
  if (setup.length >= 2) {
    return new Promise<void>((resolve, reject) => {
      (setup as (channel: Channel, callback: (error?: Error) => void) => void)(
        channel,
        (error?: Error) => {
          if (error) reject(error);
          else resolve();
        },
      );
    });
  }
  return (setup as (channel: Channel) => Promise<void>)(channel);
}

/**
 * The rejections amqp-connection-manager / amqplib settle a confirm-channel
 * publish with, keyed by their (stable, library-owned) messages. Anything else
 * is not a broker-side condition core can name, so it stays a defect.
 *
 * A channel close has three spellings, matched case-insensitively by prefix:
 * the wrapper's own `Channel closed` (its `close()`), amqplib's `channel
 * closed` (its `close` listener rejects every unconfirmed publish — and it
 * runs BEFORE the wrapper learns the channel is gone, so the wrapper passes
 * it through) and amqplib's `Channel closed by server: …`.
 */
const PUBLISH_REJECTIONS = new Map<string, PublishFailureReason>([
  ["timeout", "timeout"],
  ["message nacked", "nacked"],
]);

function classifyPublishRejection(error: unknown, target: string): PublishError | undefined {
  if (!(error instanceof Error)) return undefined;
  const reason = error.message.toLowerCase().startsWith("channel closed")
    ? "channel-closed"
    : PUBLISH_REJECTIONS.get(error.message);
  return reason === undefined ? undefined : new PublishError({ reason, target, cause: error });
}

/**
 * Default time `waitForConnect` will wait for the broker before erroring out.
 * Defaulting to a finite value (rather than waiting forever) means a fail-fast
 * developer experience: a misconfigured URL, a down broker, or wrong
 * credentials surface as an `err` within 30 seconds. Pass `null`
 * explicitly to disable the timeout.
 */
export const DEFAULT_CONNECT_TIMEOUT_MS = 30_000;

/**
 * Default per-consumer prefetch.
 *
 * Bounds in-flight messages per consumer, which bounds both memory and the
 * redelivery burst when a worker crashes. Throughput-bound consumers raise it
 * explicitly; `"unbounded"` restores AMQP's unlimited behavior.
 */
export const DEFAULT_PREFETCH = 10;

/**
 * Default `publishTimeout` for the channel, in milliseconds.
 *
 * Without a bound, publishes issued while the broker is unreachable buffer
 * indefinitely and their promises never settle — a caller awaiting one waits
 * forever. 30s is long enough that a brief reconnect does not fail healthy
 * publishes, short enough that a real outage surfaces as an error.
 *
 * Pass `publishTimeoutMs: null` to disable, matching the `connectTimeoutMs`
 * convention.
 */
export const DEFAULT_PUBLISH_TIMEOUT_MS = 30_000;

/**
 * Normalise the user-supplied connect timeout to either a positive finite
 * number of milliseconds, or `null` (no timeout). An invalid numeric value
 * (`NaN`, `Infinity`, zero, negative) throws a {@link TechnicalError} rather
 * than silently disabling the timeout — a typo'd value must not turn a
 * 30-second fail-fast into an indefinite wait. The throw surfaces as a
 * `Defect` from the typed `create()` factories.
 */
function resolveConnectTimeoutMs(input: number | null | undefined): number | null {
  if (input === null) return null;
  if (input === undefined) return DEFAULT_CONNECT_TIMEOUT_MS;
  if (!Number.isFinite(input) || input <= 0) {
    // oxlint-disable-next-line unthrown/no-throw -- fail-fast config error; surfaces as a Defect from the typed create() factories (see doc above)
    throw new TechnicalError(
      `Invalid connectTimeoutMs: expected a positive finite number of milliseconds, got ${String(input)}. Pass null to disable the timeout.`,
    );
  }
  return input;
}

/**
 * Where a client's connection comes from — exactly one of (checked at
 * construction; passing both or neither is a defect):
 *
 * - `urls` (+ optional `connectionOptions`): a connection dialled and pooled
 *   by amqp-contract, released when the last client using it closes.
 *   Multiple URLs provide failover.
 * - `connection`: an `AmqpConnectionManager` the caller created and owns. The
 *   client only opens a channel on it; `close()` never closes it. Pass the
 *   same one to a client and a worker to share a TCP connection explicitly.
 *
 * A flat type rather than a union so `Omit<…>`-style wrappers keep working.
 */
export type ConnectionSource = {
  urls?: ConnectionUrl[] | undefined;
  connectionOptions?: AmqpConnectionManagerOptions | undefined;
  connection?: AmqpConnectionManager | undefined;
};

/**
 * Bound each dial with amqplib's socket timeout, which it arms only when
 * `connectionOptions.timeout` is set. Without one, a peer that accepts TCP
 * but never answers the AMQP handshake holds the dial open for as long as it
 * keeps the socket, and the manager neither fails it nor retries. Half the
 * connect timeout, so a silent peer's `connect ETIMEDOUT` lands before
 * `waitForConnect` gives up and is reported as its cause. amqplib clears the
 * timeout once the connection opens. A caller's own timeout is kept.
 */
function withDialTimeout(
  options: AmqpConnectionManagerOptions | undefined,
  connectTimeoutMs: number | null,
): AmqpConnectionManagerOptions | undefined {
  if (connectTimeoutMs === null || options?.connectionOptions?.timeout !== undefined) {
    return options;
  }
  return {
    ...options,
    connectionOptions: { ...options?.connectionOptions, timeout: Math.ceil(connectTimeoutMs / 2) },
  };
}

function leaseConnection(
  options: AmqpClientOptions,
  connectTimeoutMs: number | null,
): ConnectionLease {
  const { urls, connection } = options;
  if (connection !== undefined && urls === undefined) {
    // Borrowed, never released: the caller owns it.
    return { connection, release: () => Promise.resolve() };
  }
  if (connection === undefined && urls !== undefined) {
    return ConnectionManagerSingleton.getInstance().acquire(urls, {
      connectionOptions: withDialTimeout(options.connectionOptions, connectTimeoutMs),
      pool: options.connectionPool,
    });
  }
  // oxlint-disable-next-line unthrown/no-throw -- fail-fast config error; surfaces as a Defect from the typed create() factories
  throw new TechnicalError(
    "Pass exactly one of `urls` (a pooled connection) or `connection` (one you own).",
  );
}

/**
 * Options for creating an AMQP client.
 *
 * @property channelOptions - Optional channel configuration options.
 * @property connectTimeoutMs - Maximum time in ms to wait for the channel to
 *   become ready in `waitForConnect`. Defaults to {@link DEFAULT_CONNECT_TIMEOUT_MS}.
 *   Pass `null` to disable the timeout entirely (amqp-connection-manager will
 *   retry indefinitely). With `urls`, each dial also gets amqplib's socket
 *   timeout of half this value, unless `connectionOptions.connectionOptions.timeout`
 *   is set, so a peer that never answers the handshake fails before the
 *   deadline. The effective socket timeout is part of the connection options
 *   a pooled connection is keyed on, so clients share a connection only when
 *   theirs agree.
 * @property publishTimeoutMs - Maximum time in ms a publish may sit buffered
 *   waiting for the broker before its promise settles with a failure.
 *   Defaults to {@link DEFAULT_PUBLISH_TIMEOUT_MS}. Pass `null` to disable,
 *   restoring unbounded buffering. See the field's own doc comment for the
 *   precedence against `channelOptions.publishTimeout`.
 * @property logger - Optional logger. Channel-level `'error'` events (topology
 *   setup failures on connect/reconnect, publish-worker faults) are routed
 *   here — they are recoverable-by-reconnect conditions, never thrown.
 */
export type AmqpClientOptions = ConnectionSource & {
  /**
   * Partition of the connection pool this client draws from (ignored with an
   * explicit `connection`). Clients with the same URLs, options AND pool share
   * one TCP connection. `TypedAmqpClient` uses `"client"` and
   * `TypedAmqpWorker` uses `"worker"`, so a publisher and a consumer in the
   * same process never share a connection by default — RabbitMQ blocks a
   * publishing connection under memory/disk alarms, and a consumer sharing it
   * would stop acking with it. Defaults to `"default"`.
   */
  connectionPool?: string | undefined;
  channelOptions?: Partial<CreateChannelOpts> | undefined;
  connectTimeoutMs?: number | null | undefined;
  /**
   * Maximum time in ms a publish may sit buffered waiting for the broker
   * before its promise settles with a failure. Defaults to
   * {@link DEFAULT_PUBLISH_TIMEOUT_MS}. Pass `null` to disable, restoring
   * unbounded buffering — a publish issued during an outage then never
   * settles. Same convention as `connectTimeoutMs`.
   *
   * Precedence against `channelOptions.publishTimeout` (most specific wins):
   * 1. This option, when explicitly set to a number or `null` — always
   *    authoritative.
   * 2. Otherwise `channelOptions.publishTimeout`, if the caller set one on
   *    the passthrough bag — respected, not silently overwritten.
   * 3. Otherwise {@link DEFAULT_PUBLISH_TIMEOUT_MS}.
   *
   * `null` here disables the timeout outright, even when
   * `channelOptions.publishTimeout` is also set — it is the more specific
   * expression of intent.
   */
  publishTimeoutMs?: number | null | undefined;
  logger?: Logger | undefined;
  /**
   * What the channel's setup does with the contract's topology on every
   * (re)connect — see {@link TopologyMode}. Defaults to `"assert"`. The
   * contract passed to the constructor is the scope: hand it a slice (e.g.
   * `publisherTopology(contract)`) to declare only what one role needs.
   */
  topology?: TopologyMode | undefined;
};

/**
 * Callback type for consuming messages.
 */
export type ConsumeCallback = (msg: ConsumeMessage) => void | Promise<void>;

/**
 * Publish options for `AmqpClient.publish` / `AmqpClient.sendToQueue`.
 *
 * Named `AmqpPublishOptions` (not `PublishOptions`) so it never collides with
 * the user-facing `PublishOptions` of `@amqp-contract/client`.
 *
 * amqplib's `Options.Publish`, plus `timeoutMs`.
 */
export type AmqpPublishOptions = Options.Publish & {
  /**
   * Give up on this publish after this long, when that is sooner than the
   * client's `publishTimeoutMs`. A publish still buffered then (the broker is
   * unreachable) is dropped, never sent late; the answer is
   * `Err(PublishError)`, reason `"timeout"`. Not an AMQP property — it is not
   * sent to the broker.
   */
  timeoutMs?: number | undefined;
};

/** amqplib encodes a headers table into a buffer of this size and throws past it. */
const MAX_ENCODED_HEADERS_BYTES = 65_536;

/**
 * The size of `value` in an AMQP field table as amqplib encodes it: a type
 * byte, then a length prefix and the bytes for strings, buffers and
 * containers, 1 to 8 bytes for a number by magnitude, 1 for a boolean. Exact
 * for those; for anything else (a bigint, an explicitly typed value) 8 bytes,
 * which is never under the real size — so headers that pass always fit.
 */
function encodedSize(value: unknown): number {
  if (typeof value === "string") return 5 + Buffer.byteLength(value);
  if (typeof value === "boolean") return 2;
  if (value === null) return 1;
  if (typeof value === "number") {
    if (!Number.isInteger(value)) return 9;
    if (value >= -0x80 && value < 0x80) return 2;
    if (value >= -0x8000 && value < 0x8000) return 3;
    return value >= -0x80000000 && value < 0x80000000 ? 5 : 9;
  }
  if (value instanceof Uint8Array) return 5 + value.byteLength;
  if (Array.isArray(value)) {
    return value.reduce((size: number, item) => size + encodedSize(item), 5);
  }
  if (typeof value === "object") {
    return Object.entries(value).reduce(
      (size, [key, item]) => size + 1 + Buffer.byteLength(key) + encodedSize(item),
      5,
    );
  }
  return 9;
}

/**
 * Consume options that extend amqplib's `Options.Consume` with an optional
 * per-consumer prefetch count.
 *
 * Named `AmqpConsumeOptions` (not `ConsumerOptions`) so it never collides with
 * the user-facing `ConsumerOptions` of `@amqp-contract/worker`.
 *
 * `prefetch` maps to amqp-connection-manager's native per-consumer prefetch:
 * it is applied via `basic.qos(count, global=false)` immediately before this
 * consumer's `basic.consume` — and re-applied the same way when the consumer
 * is re-established after a reconnect — so the value never bleeds onto other
 * consumers sharing the channel.
 */
export type AmqpConsumeOptions = Omit<Options.Consume, "prefetch"> & {
  /**
   * Per-consumer prefetch count, applied before `channel.consume(...)`.
   *
   * Defaults to {@link DEFAULT_PREFETCH}. Pass `"unbounded"` to opt out and
   * let the broker push the entire ready backlog — AMQP's original default,
   * and a memory hazard on any queue that can build a backlog.
   *
   * `"unbounded"` rather than `0` because AMQP's `0` means *unlimited*, which
   * reads at a call site as its opposite.
   */
  prefetch?: number | "unbounded";
  /**
   * What to do with the trace context a delivery's headers carry
   * (`traceparent`, `baggage`).
   *
   * - `"continue"` (default) — the callback runs inside it, so its spans join
   *   the publisher's trace.
   * - `"ignore"` — the headers are not read: each delivery starts a new trace
   *   and inbound baggage is dropped. For queues fed by publishers you do not
   *   trust, who could otherwise attach your spans to a trace of their
   *   choosing and push baggage into the calls your handler makes.
   */
  traceContext?: "continue" | "ignore";
};

/**
 * Where an {@link AmqpClient} is in its life — one field, so a combination
 * like "closed, and still waiting on its first setup" cannot be written down.
 *
 * ```text
 * connecting ──channel 'connect'──▶ ready ◀──channel 'connect'── channel-lost ◀─┐
 *     │                              │ └────broker closed the channel────▲  │    │
 *     │                                   the replacement channel closed too └────┘
 *     └──channel 'error' (setup)──▶ setup-failed
 *
 * any state but closed ──close()──▶ closed
 * ```
 *
 * - `connecting` — no channel yet; `setup` is the only thing that has run.
 * - `setup-failed` — the broker refused the topology before the first
 *   connect. Sticky: amqp-connection-manager announces `'connect'` anyway, and
 *   the first `waitForConnect()` must still fail.
 * - `ready` — the channel has connected at least once. A later outage is the
 *   manager's to recover; `isConnected()` reports it. `since` and `losses`
 *   pace the recovery below.
 * - `channel-lost` — the broker closed the channel (a 406, a consumer
 *   timeout) and the connection stayed up. amqplib normally takes the
 *   connection down with it — it throws on a channel 'error' nobody listens
 *   for — but one listener (a `setup` that logs channel errors) keeps the
 *   connection, and amqp-connection-manager opens a channel only when the
 *   CONNECTION (re)connects. `recovery` is the timer that reconnects it;
 *   `isConnected()` is `false` meanwhile.
 * - `closed` — terminal. `result` is the one teardown every `close()` shares.
 */
type Lifecycle =
  | { kind: "connecting" }
  | { kind: "setup-failed"; cause: unknown }
  | { kind: "ready"; since: number; losses: number }
  | { kind: "channel-lost"; losses: number; recovery: NodeJS.Timeout }
  | { kind: "closed"; result: AsyncResult<void, never> };

/**
 * Delay before reconnecting for a lost channel: 1s, doubling for each loss
 * that follows a channel younger than {@link CHANNEL_STABLE_MS} (whatever
 * closed it is still there), capped at 30s.
 */
const CHANNEL_STABLE_MS = 60_000;
const channelRecoveryDelayMs = (losses: number): number => Math.min(30_000, 1_000 * 2 ** losses);

/** Every move {@link Lifecycle} may make; anything else is ignored. */
const LIFECYCLE_MOVES: Record<Lifecycle["kind"], readonly Lifecycle["kind"][]> = {
  connecting: ["ready", "setup-failed", "closed"],
  "setup-failed": ["closed"],
  ready: ["channel-lost", "closed"],
  // To itself: the replacement channel was closed before it ever connected.
  "channel-lost": ["ready", "channel-lost", "closed"],
  closed: [],
};

/**
 * AMQP client that manages connections and channels with automatic topology setup.
 *
 * This class handles:
 * - Connection management with automatic reconnection via amqp-connection-manager
 * - Connection pooling and sharing across instances with the same URLs
 * - Automatic AMQP topology setup (exchanges, queues, bindings) from contract
 * - Content encoding: non-Buffer payloads are JSON-encoded at publish time,
 *   Buffers go on the wire byte-for-byte
 *
 * Two failures are modeled: an unreachable broker (`waitForConnect` →
 * {@link ConnectionError}) and a broker-side publish failure (`publish` /
 * `sendToQueue` → {@link PublishError}). Every other infrastructure failure is
 * **unexpected**, so it surfaces through the `Defect` channel (with a
 * {@link TechnicalError} as the defect's `cause` for logging).
 *
 * @example
 * ```typescript
 * const client = new AmqpClient(contract, {
 *   urls: ['amqp://localhost'],
 *   connectionOptions: { heartbeatIntervalInSeconds: 30 }
 * });
 *
 * // Wait for connection (AsyncResult is thenable)
 * await client.waitForConnect();
 *
 * // Publish a message
 * const result = await client.publish(
 *   { exchange: 'exchange', routingKey: 'routingKey' },
 *   { data: 'value' },
 * );
 *
 * // Close when done
 * await client.close().get();
 * ```
 */
export class AmqpClient {
  private readonly connection: AmqpConnectionManager;
  private readonly channelWrapper: ChannelWrapper;
  /** Lease on the pooled connection; released (idempotently) by {@link close}. */
  private readonly connectionLease: ConnectionLease;
  /** Resolved timeout in ms; `null` means "wait forever". */
  private readonly connectTimeoutMs: number | null;
  /** The channel's publish timeout; `undefined` when disabled (`publishTimeoutMs: null`). */
  private readonly publishTimeoutMs: number | undefined;
  private readonly logger?: Logger | undefined;
  /** See {@link Lifecycle}. Every transition is in {@link transition}. */
  private lifecycle: Lifecycle = { kind: "connecting" };
  /**
   * Bumped on every channel `'connect'` (initial connect included). Delivery
   * tags are per-channel, so a settle stamped with an older epoch targets a
   * channel that no longer exists — see {@link ack} / {@link nack}.
   */
  private channelEpoch = 0;

  /**
   * Settles with the `setup-failed` cause, so `waitForConnect` can lose the
   * race to it instead of sitting out the connect timeout. A refused topology
   * closes the channel, and the manager then retries forever behind it —
   * without this, "the broker refused your queue declaration" reaches the
   * caller thirty seconds later wearing a connect timeout's clothes.
   */
  private readonly initialSetupFailure: Promise<unknown>;
  private announceInitialSetupFailure!: (error: unknown) => void;

  /**
   * The most recent `connectFailed` error from amqp-connection-manager since
   * the last successful connect (cleared by it, so a later outage warns
   * again and never reports a stale cause). A connect timeout reports THIS as
   * its cause — "ECONNREFUSED" or "403 ACCESS_REFUSED" is the diagnosis,
   * "timed out" is only the symptom.
   */
  private lastConnectError: unknown = undefined;
  private readonly onConnectFailed: (event: { err: Error }) => void;
  private readonly onConnect = (): void => {
    this.lastConnectError = undefined;
  };

  /**
   * Create a new AMQP client instance.
   *
   * The client will automatically:
   * - Get or create a shared connection using the singleton pattern
   * - Set up AMQP topology (exchanges, queues, bindings) from the contract
   * - Create a confirm channel that encodes content at publish time (JSON for
   *   plain values, byte-for-byte for Buffers)
   *
   * @param contract - The contract definition specifying the AMQP topology
   * @param options - Client configuration options
   */
  constructor(
    private readonly contract: ContractDefinition,
    options: AmqpClientOptions,
  ) {
    // Resolve connect timeout: explicit null disables it; undefined (the
    // common case) gets the fail-fast default; an invalid numeric value
    // throws (routed to the defect channel by the typed create() factories).
    this.connectTimeoutMs = resolveConnectTimeoutMs(options.connectTimeoutMs);

    this.connectionLease = leaseConnection(options, this.connectTimeoutMs);
    this.connection = this.connectionLease.connection;

    // Create default setup function that calls setupAmqpTopology
    const defaultSetup = (channel: Channel) => {
      // Deferred a turn so a dropped connection is known to the manager first.
      channel.once("close", () => setImmediate(() => this.onChannelClosed()));
      // The wrapper re-subscribes a cancelled consumer itself and tells no one.
      channel.on("cancel", (fields: { consumerTag?: string }) =>
        this.logger?.warn("Consumer cancelled by the broker (queue deleted?); re-subscribing", {
          consumerTag: fields?.consumerTag,
        }),
      );
      return setupAmqpTopology(channel, this.contract, { mode: options.topology });
    };

    // Destructure setup from channelOptions to handle it separately
    const { setup: userSetup, ...otherChannelOptions } = options.channelOptions ?? {};

    // Merge user-provided channel options with defaults. `json` is forced off
    // (after the spread, so user options cannot re-enable it):
    // amqp-connection-manager's JSON mode stringifies EVERY payload —
    // including Buffers, which reach the broker as the literal text
    // '{"type":"Buffer","data":[...]}' and corrupt compressed messages and
    // retry republishing. This client encodes content itself in
    // {@link publish} / {@link sendToQueue}: Buffers pass through untouched,
    // everything else is JSON-encoded.
    const channelOpts: CreateChannelOpts = {
      confirm: true,
      setup: defaultSetup,
      ...otherChannelOptions,
      json: false,
    };

    // If user provided a custom setup, wrap it to call both
    if (userSetup) {
      channelOpts.setup = async (channel: Channel) => {
        await defaultSetup(channel);
        await callSetupFunc(userSetup, channel);
      };
    }

    // Resolved here, at the single point where every caller's channel is
    // created, so client, worker, and direct core users all inherit it.
    // Precedence (most specific wins):
    //   1. `publishTimeoutMs` explicitly set (number or `null`) — the
    //      library-owned option is always authoritative.
    //   2. otherwise `channelOptions.publishTimeout`, if the caller set one
    //      via the passthrough bag — respected, not silently overwritten.
    //   3. otherwise {@link DEFAULT_PUBLISH_TIMEOUT_MS}.
    // `null` means "no timeout at all" and wins even over an explicit
    // `channelOptions.publishTimeout` — it is the more specific expression of
    // intent (see connectTimeoutMs for the same null-means-disabled convention).
    if (options.publishTimeoutMs === null) {
      delete channelOpts.publishTimeout;
    } else if (options.publishTimeoutMs !== undefined) {
      channelOpts.publishTimeout = options.publishTimeoutMs;
    } else if (channelOpts.publishTimeout === undefined) {
      channelOpts.publishTimeout = DEFAULT_PUBLISH_TIMEOUT_MS;
    }
    this.publishTimeoutMs = channelOpts.publishTimeout;

    this.initialSetupFailure = new Promise<unknown>((resolve) => {
      this.announceInitialSetupFailure = resolve;
    });

    this.channelWrapper = this.connection.createChannel(channelOpts);

    // amqp-connection-manager's ChannelWrapper emits plain 'error' events for
    // conditions it recovers from by reconnecting (topology setup failure on
    // connect/reconnect, publish-worker faults, consumer re-establishment
    // failures). A Node 'error' emit with zero listeners throws
    // ERR_UNHANDLED_ERROR — inside the manager's async connect listener that
    // becomes an unhandled rejection and crashes the process. This listener
    // must therefore always exist: it degrades the event to a log line while
    // still letting callers attach their own observers via `on('error', …)`.
    this.channelWrapper.on("connect", () => {
      this.channelEpoch += 1;
      const losses = this.lifecycle.kind === "channel-lost" ? this.lifecycle.losses : 0;
      this.transition({ kind: "ready", since: Date.now(), losses });
    });

    const logger = options.logger;
    this.logger = logger;

    // The manager retries a failed dial forever and silently; without this the
    // first sign of a wrong URL is the connect timeout, 30 seconds later.
    this.onConnectFailed = ({ err: raw }) => {
      // Node's ERR_INVALID_URL carries the whole URL — password included — as
      // an enumerable `input`, which any structured logger would print.
      const err =
        (raw as { code?: unknown }).code === "ERR_INVALID_URL"
          ? new Error("Invalid AMQP URL in `urls` (not shown: it may hold credentials)")
          : raw;
      if (this.lastConnectError === undefined) {
        logger?.warn("AMQP connection attempt failed; retrying", {
          error: err.message,
          cause: err,
        });
      }
      this.lastConnectError = err;
    };
    this.connection.on("connectFailed", this.onConnectFailed);
    this.connection.on("connect", this.onConnect);

    this.channelWrapper.on("error", (error, info) => {
      // Before the first 'connect', the only thing that has run is `setup` —
      // so this is the topology failing, and somebody is still waiting on
      // `waitForConnect()`. Only the first one moves the state; after that
      // the caller has its client and a reconnect can only be logged.
      if (this.transition({ kind: "setup-failed", cause: error })) {
        this.announceInitialSetupFailure(error);
      }
      logger?.error("AMQP channel error", {
        error: error instanceof Error ? error.message : String(error),
        cause: error,
        channel: info?.name,
      });
    });
  }

  /**
   * The only place {@link lifecycle} changes, and only along
   * {@link LIFECYCLE_MOVES} (a late `'connect'` after a setup failure or a
   * close is ignored, so neither can be undone). Returns whether the move
   * happened.
   */
  private transition(next: Lifecycle): boolean {
    const from = this.lifecycle;
    const allowed = LIFECYCLE_MOVES[from.kind].includes(next.kind);
    if (!allowed) return false;
    if (from.kind === "channel-lost") clearTimeout(from.recovery);
    this.lifecycle = next;
    return true;
  }

  /**
   * A channel closed. When the connection went with it the manager recovers
   * by itself. When it did not, nothing will ever reopen the channel, so this
   * client reconnects the connection — every channel on it, which is the
   * price of the only recovery amqp-connection-manager offers.
   */
  private onChannelClosed(): void {
    const from = this.lifecycle;
    if ((from.kind !== "ready" && from.kind !== "channel-lost") || !this.connection.isConnected()) {
      return;
    }
    // A close while already lost is the replacement channel dying during its
    // setup (a topology the broker refuses, say): the wrapper announces no
    // 'connect' for it, so without another attempt this client stays down.
    const losses =
      from.kind === "channel-lost" || Date.now() - from.since < CHANNEL_STABLE_MS ? from.losses : 0;
    const delayMs = channelRecoveryDelayMs(losses);
    const recovery = setTimeout(() => {
      // Still lost, and the connection has not dropped by itself meanwhile.
      if (this.lifecycle.kind === "channel-lost" && this.connection.isConnected()) {
        this.connection.reconnect();
      }
    }, delayMs);
    recovery.unref();
    this.transition({ kind: "channel-lost", losses: losses + 1, recovery });
    this.logger?.error(
      "AMQP channel closed by the broker while the connection is up: nothing is consumed or published until the connection is reconnected",
      { reconnectInMs: delayMs, consecutiveLosses: losses + 1 },
    );
  }

  /**
   * The underlying connection manager.
   *
   * The connection is shared across every `AmqpClient` created with the same
   * URLs and connection options, so two clients that pool together return the
   * identical instance — which is how the connection-sharing suite asserts
   * pooling.
   */
  getConnection(): AmqpConnectionManager {
    return this.connection;
  }

  /**
   * Whether the broker connection is up right now, this client has not been
   * closed and its channel has not been closed under it by the broker — the
   * answer a readiness probe wants. `false` while amqp-connection-manager is
   * reconnecting.
   */
  isConnected(): boolean {
    const { kind } = this.lifecycle;
    return kind !== "closed" && kind !== "channel-lost" && this.connection.isConnected();
  }

  /**
   * Wait for the channel to be connected and ready.
   *
   * The returned AsyncResult resolves to `Err({@link ConnectionError})` once
   * `connectTimeoutMs` elapses — modeled, because a broker that will not answer
   * is an operator's business rather than a bug. That timeout defaults to
   * {@link DEFAULT_CONNECT_TIMEOUT_MS} when the option is omitted; only an
   * explicit `null` disables it, and then this waits forever —
   * amqp-connection-manager retries connections indefinitely and never errors on
   * its own.
   *
   * NOTE: When using `AmqpClient` directly (not via `TypedAmqpClient` /
   * `TypedAmqpWorker`), the constructor has already incremented the pooled
   * connection's reference count. Callers must invoke `close()` on the failure
   * path to release the connection — `waitForConnect` does not do this
   * automatically. The typed factories handle this cleanup for you.
   */
  waitForConnect(): AsyncResult<void, ConnectionError> {
    // The wrapper never announces a connection after its close(): waiting
    // would end in a connect timeout blaming the broker.
    if (this.lifecycle.kind === "closed") {
      return technicalDefect(
        new TechnicalError("Cannot wait for a connection: this client is closed"),
      ).toAsync();
    }
    const timeoutMs = this.connectTimeoutMs;

    // Three outcomes, and the setup failure has to be one of them rather than
    // something noticed afterwards: a refused topology closes the channel, so
    // waiting for `connect` would mean waiting out the whole connect timeout
    // and reporting the wrong failure at the end of it.
    const connected = this.channelWrapper
      .waitForConnect()
      .then(() => ({ kind: "connected" }) as const);
    const setupFailed = this.initialSetupFailure.then(
      (cause) => ({ kind: "setup-failed", cause }) as const,
    );

    // `AbortSignal.timeout` rather than a hand-rolled `setTimeout` race: its
    // timer does not hold the event loop open, so a settled connect needs no
    // paired `clearTimeout` to avoid keeping the process alive.
    const racedPromise =
      timeoutMs === null
        ? Promise.race([connected, setupFailed])
        : Promise.race([
            connected,
            setupFailed,
            new Promise<never>((_resolve, reject) => {
              AbortSignal.timeout(timeoutMs).addEventListener("abort", () => {
                reject(new Error(`Timed out waiting for AMQP connection after ${timeoutMs}ms`));
              });
            }),
          ]);

    // MODELED, not a defect: an unreachable broker is what a wrong URL, a
    // rotated credential or a cluster still coming up look like — an
    // operator's business, and the anticipated failure of dialing one.
    return fromPromise(racedPromise, (error: unknown) => {
      const lastConnectError = this.lastConnectError;
      const detail = lastConnectError instanceof Error ? `: ${lastConnectError.message}` : "";
      return new ConnectionError(
        `Failed to connect to AMQP broker — verify the broker is running and reachable at the configured \`urls\`${detail}`,
        lastConnectError ?? error,
      );
    }).flatMap((outcome) => {
      // A DEFECT rather than a modeled error: a topology the broker refuses (a
      // mismatched queue declaration, a missing exchange, a permission the
      // credentials lack) is a broken contract, which is a bug rather than an
      // operator's business — unlike the dial above. The lifecycle is checked
      // on the connected arm too, since the manager announces the connection
      // even when setup failed on the way.
      const failure =
        outcome.kind === "setup-failed"
          ? outcome
          : this.lifecycle.kind === "setup-failed"
            ? this.lifecycle
            : undefined;
      return failure === undefined
        ? OkAsync()
        : technicalDefect(
            new TechnicalError(
              "AMQP topology setup failed — the broker refused the contract's exchanges, queues or bindings",
              failure.cause,
            ),
          ).toAsync();
    });
  }

  /**
   * Publish a message to an exchange.
   *
   * Non-Buffer content is JSON-encoded; Buffers are published byte-for-byte.
   *
   * A broker-side failure core can name — publish timeout, broker nack,
   * channel closed — is the modeled {@link PublishError}. A confirmed publish
   * that leaves the write buffer full is a success (logged at `debug`). An
   * unencodable payload or an unrecognised rejection is a Defect with a
   * {@link TechnicalError} cause.
   *
   * @param target - The exchange and routing key to publish to
   * @param content - The message payload
   * @param options - AMQP publish options
   */
  publish(
    target: { exchange: string; routingKey: string },
    content: Buffer | unknown,
    options?: AmqpPublishOptions,
  ): AsyncResult<void, PublishError> {
    const { exchange, routingKey } = target;
    const description = `exchange "${exchange}" (routing key "${routingKey}")`;
    return this.send(description, content, options, (encoded, traced) =>
      this.channelWrapper.publish(exchange, routingKey, encoded, traced),
    );
  }

  /**
   * Publish a message directly to a queue.
   *
   * Non-Buffer content is JSON-encoded; Buffers are published byte-for-byte.
   * Failures are reported exactly as for {@link publish}.
   */
  sendToQueue(
    queue: string,
    content: Buffer | unknown,
    options?: AmqpPublishOptions,
  ): AsyncResult<void, PublishError> {
    return this.send(`queue "${queue}"`, content, options, (encoded, traced) =>
      this.channelWrapper.sendToQueue(queue, encoded, traced),
    );
  }

  /**
   * Stamp the trace context, encode, hand to the channel wrapper, and triage
   * its outcome. The context is injected synchronously, on entry: the caller's
   * active span (e.g. the client's producer span) is the one to propagate.
   */
  private send(
    description: string,
    content: Buffer | unknown,
    options: AmqpPublishOptions | undefined,
    write: (encoded: Buffer, options: Options.Publish & { timeout?: number }) => Promise<boolean>,
  ): AsyncResult<void, PublishError> {
    // After its close() the wrapper queues the message and never sends it:
    // the caller would wait out the publish timeout for a misleading
    // "timeout" — forever with `publishTimeoutMs: null`.
    if (this.lifecycle.kind === "closed") {
      return ErrAsync(
        new PublishError({
          reason: "channel-closed",
          target: description,
          cause: new Error("The client was closed before this publish"),
        }),
      );
    }
    // The broker closes the channel (406) over an `expiration` that is not an
    // integer string, and amqp-connection-manager only reopens a channel on
    // reconnect — one bad value would leave this client unable to publish.
    const expiration = options?.expiration;
    if (expiration !== undefined && !/^\d+$/.test(String(expiration))) {
      return technicalDefect(
        new TechnicalError(
          `Invalid expiration for a publish to ${description}: expected a non-negative integer number of milliseconds, got ${String(expiration)}`,
        ),
      ).toAsync();
    }
    const { timeoutMs, ...amqpOptions } = options ?? {};
    const headers = injectTraceContext(amqpOptions.headers);
    // A table amqplib cannot encode throws inside the wrapper's publish loop:
    // the message is never sent, and the caller hears of it `publishTimeoutMs`
    // later, as a timeout — which reads as "try again". Checked on the final
    // headers: the propagator's fields count too.
    // (Headers nested too deep to measure are too deep to encode.)
    const headersSize = fromSafeThrowable(() => encodedSize(headers ?? {}))();
    if (!headersSize.isOk() || headersSize.value > MAX_ENCODED_HEADERS_BYTES) {
      return ErrAsync(new PublishError({ reason: "headers-too-large", target: description }));
    }
    // The wrapper's own per-message timeout; a buffered message it expires is
    // removed from the buffer, so it cannot be sent after the caller gave up.
    const timeout =
      timeoutMs === undefined ? undefined : Math.min(timeoutMs, this.publishTimeoutMs ?? timeoutMs);
    const traced = {
      ...amqpOptions,
      ...(headers !== undefined && { headers }),
      ...(timeout !== undefined && { timeout }),
    };
    return fromSafeThrowable(() => encodeBody(content))()
      .toAsync()
      .flatMap((encoded) =>
        fromPromise(
          write(encoded, traced),
          (error: unknown, defect) =>
            classifyPublishRejection(error, description) ??
            defect(new TechnicalError(`Failed to publish message to ${description}`, error)),
        ),
      )
      .map((published) => {
        // On a confirm channel the wrapper resolves only AFTER the broker
        // confirmed the message; `false` merely says the write buffer is now
        // full (backpressure). The message IS delivered — reporting it as a
        // failure would make callers republish it (duplicates).
        if (!published) {
          this.logger?.debug("Channel write buffer full after a confirmed publish (backpressure)", {
            target: description,
          });
        }
      });
  }

  /**
   * Start consuming messages from a queue.
   *
   * `options.prefetch` maps to amqp-connection-manager's native per-consumer
   * prefetch: applied via `basic.qos(count, global=false)` immediately before
   * this consumer's `basic.consume`, and re-applied the same way when the
   * consumer is re-established after a reconnect — so the value never bleeds
   * onto other consumers sharing the channel.
   *
   * @returns AsyncResult resolving to the consumer tag.
   */
  consume(
    queue: string,
    callback: ConsumeCallback,
    options?: AmqpConsumeOptions,
  ): AsyncResult<string, never> {
    // After its close() the wrapper accepts the consumer and never starts it.
    if (this.lifecycle.kind === "closed") {
      return technicalDefect(
        new TechnicalError(`Cannot consume from queue "${queue}": this client is closed`),
      ).toAsync();
    }

    // Validate the prefetch value before forwarding to RabbitMQ. AMQP
    // basic.qos prefetch-count is an unsigned 16-bit short (0–65535); 0
    // means unlimited. NaN, negatives, fractions, and out-of-range numbers
    // would travel to the broker, which either rejects or interprets them
    // unexpectedly.
    //
    // Resolve before validating so the range check sees the real value that
    // will reach the broker. `"unbounded"` maps to AMQP's 0 (unlimited).
    const requested = options?.prefetch;
    const prefetch =
      requested === undefined ? DEFAULT_PREFETCH : requested === "unbounded" ? 0 : requested;

    if (!Number.isInteger(prefetch) || prefetch < 0 || prefetch > 65_535) {
      // A misconfigured prefetch is a programming fault, not a modeled
      // failure — surface it through the defect channel.
      return fromSafeThrowable((): string => {
        // oxlint-disable-next-line unthrown/no-throw -- deliberate defect-channel routing inside the fromSafeThrowable thunk
        throw new TechnicalError(
          `Invalid prefetch: expected a non-negative integer ≤ 65535 or "unbounded", got ${String(requested)}`,
        );
      })().toAsync();
    }

    const { traceContext, ...consumeOptions } = options ?? {};
    return fromPromise(
      this.channelWrapper.consume(
        queue,
        // Each delivery runs inside the trace context its publisher stamped,
        // so a span the consumer opens is parented on the producer's — unless
        // the caller does not trust what the publisher stamped.
        traceContext === "ignore"
          ? callback
          : (msg) => runWithTraceContext(msg.properties.headers, undefined, () => callback(msg)),
        { ...consumeOptions, prefetch },
      ),
      (error: unknown, defect) =>
        defect(new TechnicalError("Failed to start consuming messages", error)),
    ).map((reply: { consumerTag: string }) => reply.consumerTag);
  }

  /**
   * Cancel a consumer by its consumer tag.
   */
  cancel(consumerTag: string): AsyncResult<void, never> {
    return fromPromise(this.channelWrapper.cancel(consumerTag), (error: unknown, defect) =>
      defect(new TechnicalError("Failed to cancel consumer", error)),
    ).map(() => undefined);
  }

  /**
   * The current channel epoch — bumped on every channel `'connect'` (initial
   * connect included). Consumers stamp deliveries with this value and pass it
   * back via {@link ack} / {@link nack} so a settle can never target a tag
   * from a previous channel incarnation.
   */
  get currentChannelEpoch(): number {
    return this.channelEpoch;
  }

  /**
   * Refuse a settle whose delivery predates the current channel: delivery tags
   * are per-channel, so forwarding it would either close the channel with 406
   * PRECONDITION_FAILED or — worse — settle an unrelated in-flight delivery on
   * the new channel. Skipping is safe: the broker already redelivered the
   * message when the old channel died (at-least-once holds).
   */
  private isStaleDelivery(
    operation: "ack" | "nack",
    msg: ConsumeMessage,
    deliveryEpoch: number | undefined,
  ): boolean {
    if (deliveryEpoch === undefined || deliveryEpoch === this.channelEpoch) {
      return false;
    }
    this.logger?.warn(`Skipping ${operation} for a delivery from a previous channel incarnation`, {
      deliveryTag: msg.fields.deliveryTag,
      deliveryEpoch,
      currentEpoch: this.channelEpoch,
    });
    return true;
  }

  /**
   * Acknowledge a message.
   *
   * @param msg - The message to acknowledge
   * @param options - Settle options:
   *   - `allUpTo` — if true, acknowledge all messages up to and including
   *     this one (defaults to false).
   *   - `deliveryEpoch` — pass the epoch captured when the message was
   *     delivered ({@link currentChannelEpoch}) to make the ack
   *     reconnect-safe: a stale epoch skips the ack (logged) instead of
   *     settling a foreign tag.
   */
  ack(
    msg: ConsumeMessage,
    options?: { allUpTo?: boolean | undefined; deliveryEpoch?: number | undefined },
  ): void {
    if (this.isStaleDelivery("ack", msg, options?.deliveryEpoch)) {
      return;
    }
    this.channelWrapper.ack(msg, options?.allUpTo ?? false);
  }

  /**
   * Negative acknowledge a message.
   *
   * @param msg - The message to nack
   * @param options - Settle options:
   *   - `allUpTo` — if true, nack all messages up to and including this one
   *     (defaults to false).
   *   - `requeue` — if true, requeue the message(s) (defaults to true).
   *   - `deliveryEpoch` — pass the epoch captured at delivery time to make
   *     the nack reconnect-safe (see {@link ack}).
   */
  nack(
    msg: ConsumeMessage,
    options?: {
      allUpTo?: boolean | undefined;
      requeue?: boolean | undefined;
      deliveryEpoch?: number | undefined;
    },
  ): void {
    if (this.isStaleDelivery("nack", msg, options?.deliveryEpoch)) {
      return;
    }
    this.channelWrapper.nack(msg, options?.allUpTo ?? false, options?.requeue ?? true);
  }

  /**
   * Add a setup function to be called when the channel is created or
   * reconnected.
   *
   * The only way to register channel-level setup *after* construction —
   * `channelOptions.setup` is fixed at construction time — so it is what a
   * caller holding an already-built client reaches for.
   *
   * @param setup - The setup function to add
   */
  addSetup(setup: (channel: Channel) => void | Promise<void>): void {
    this.channelWrapper.addSetup(setup);
  }

  /**
   * Register an event listener on the channel wrapper.
   *
   * Available events:
   * - 'connect': Emitted when the channel is (re)connected
   * - 'close': Emitted when the channel is closed
   * - 'error': Emitted when an error occurs
   *
   * @param event - The event name
   * @param listener - The event listener
   */
  on(event: string, listener: (...args: unknown[]) => void): void {
    // Preserve the public string-event API across the manager's typed event map.
    (this.channelWrapper as EventEmitter).on(event, listener);
  }

  /**
   * Close the channel and release the connection lease.
   *
   * This will:
   * - Close the channel wrapper
   * - Release this client's lease on the shared connection
   * - Close the connection if this was the last client using it
   *
   * Idempotent: a second `close()` returns the same in-flight (or settled)
   * result instead of double-releasing the shared connection.
   *
   * Both steps run regardless of each other's outcome; if both fail, the
   * errors are wrapped in an AggregateError.
   */
  close(): AsyncResult<void, never> {
    if (this.lifecycle.kind === "closed") return this.lifecycle.result;

    // The connection may be pooled and outlive this client.
    this.connection.removeListener("connectFailed", this.onConnectFailed);
    this.connection.removeListener("connect", this.onConnect);

    const inner = (async () => {
      const channelResult = await fromPromise(
        this.channelWrapper.close(),
        (error: unknown, defect) => defect(new TechnicalError("Failed to close channel", error)),
      );
      const releaseResult = await fromPromise(
        this.connectionLease.release(),
        (error: unknown, defect) =>
          defect(new TechnicalError("Failed to release connection", error)),
      );

      if (channelResult.isDefect() && releaseResult.isDefect()) {
        // Both steps failed — combine their defect causes. The throw is
        // adopted by `fromSafePromise` below and re-emerges as a single Defect.
        // oxlint-disable-next-line unthrown/no-throw -- deliberate defect-channel routing — adopted by the fromSafePromise boundary below
        throw new TechnicalError(
          "Failed to close channel and release connection",
          new AggregateError(
            [channelResult.cause, releaseResult.cause],
            "Failed to close channel and release connection",
          ),
        );
      }

      if (channelResult.isDefect()) return channelResult;
      if (releaseResult.isDefect()) return releaseResult;
      return Ok(undefined);
    })();

    // `inner` is structured to never reject, so lift it with `fromSafePromise`
    // and collapse the nested `Result` it resolves to back into the channel.
    const result = fromSafePromise(inner).flatMap((closed) => closed);
    this.transition({ kind: "closed", result });
    return result;
  }
}
