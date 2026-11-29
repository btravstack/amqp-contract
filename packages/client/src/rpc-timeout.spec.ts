import type { EventEmitter } from "node:events";

import {
  defineContract,
  defineExchange,
  defineMessage,
  defineQueue,
  defineQueueBinding,
  defineRpc,
} from "@amqp-contract/contract";
import { _internal_resetConnections } from "@amqp-contract/core/internal";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { AmqpConnectionManager } from "amqp-connection-manager";
import type { ConsumeMessage } from "amqplib";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { z } from "zod";

import { TypedAmqpClient } from "./client.js";

/**
 * Guard for the audit's RPC-timeout finding: `handleRpcReply` used to delete
 * the pending entry and clear the caller's timer BEFORE the async response
 * validation ran. A reply whose schema validates slowly (or never settles)
 * therefore left the caller hanging past `timeoutMs` — the timer was already
 * gone. The timeout must keep running until the final result is delivered:
 * a never-settling validator resolves the call with Err(RpcTimeoutError) at
 * the budget.
 */

type FakeWrapper = EventEmitter & {
  waitForConnect: () => Promise<void>;
  close: () => Promise<void>;
  consume: ReturnType<typeof vi.fn>;
  cancel: ReturnType<typeof vi.fn>;
  publish: ReturnType<typeof vi.fn>;
};
const fakes = vi.hoisted(() => ({ wrapper: undefined as unknown }));
const wrapper = (): FakeWrapper => fakes.wrapper as FakeWrapper;

vi.mock("amqp-connection-manager", async () => {
  const { EventEmitter: Emitter } = await import("node:events");
  const w = new Emitter() as FakeWrapper;
  w.waitForConnect = () => Promise.resolve();
  w.close = () => Promise.resolve();
  w.consume = vi.fn(() => Promise.resolve({ consumerTag: "reply-tag" }));
  w.cancel = vi.fn(() => Promise.resolve());
  w.publish = vi.fn(() => Promise.resolve(true));
  fakes.wrapper = w;
  return {
    default: {
      connect: vi.fn(() => ({
        createChannel: vi.fn(() => w),
        on: vi.fn(),
        removeListener: vi.fn(),
        isConnected: () => true,
        close: vi.fn(() => Promise.resolve()),
      })),
    },
  };
});

/** A Standard Schema whose async validation never settles. */
const neverSettlingSchema: StandardSchemaV1 = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: () => new Promise(() => {}),
  },
};

const rpcDlx = defineExchange("rpc-dlx");
const rpcDlq = defineQueue("rpc.calculate-dlq", { type: "classic", durable: false });
const requestSchema = z.object({ a: z.number(), b: z.number() });

function makeContract(responseSchema: StandardSchemaV1) {
  return defineContract({
    rpcs: {
      calculate: defineRpc(
        defineQueue("rpc.calculate", {
          type: "classic",
          durable: false,
          deadLetter: { exchange: rpcDlx },
        }),
        {
          request: defineMessage(requestSchema),
          response: defineMessage(responseSchema),
        },
      ),
    },
    queues: { rpcDlq },
    // `rpc-dlx` is topic and the queue sets no dead-letter routing key, so `#`
    // catches whatever key the rejected request arrived with.
    bindings: { rpcDlqBinding: defineQueueBinding(rpcDlq, rpcDlx, { routingKey: "#" }) },
  });
}

function replyMessage(correlationId: string, body: unknown): ConsumeMessage {
  return {
    content: Buffer.from(JSON.stringify(body)),
    fields: { consumerTag: "reply-tag", deliveryTag: 1, redelivered: false },
    properties: { correlationId, headers: {} },
  } as unknown as ConsumeMessage;
}

/** The consume callback registered on the direct-reply-to pseudo-queue. */
function replyCallback(): (msg: ConsumeMessage | null) => void {
  const call = wrapper().consume.mock.calls[0] as unknown[];
  return call[1] as (msg: ConsumeMessage | null) => void;
}

/** The correlationId stamped on the published RPC request. */
function publishedCorrelationId(): string {
  const call = wrapper().publish.mock.calls[0] as unknown[];
  return (call[3] as { correlationId: string }).correlationId;
}

describe("RPC timeout vs slow reply validation", () => {
  beforeEach(async () => {
    wrapper().removeAllListeners();
    wrapper().consume.mockClear();
    wrapper().publish.mockClear();
    await _internal_resetConnections();
  });

  it("INVARIANT: a reply whose response validation never settles still resolves Err(RpcTimeoutError) at timeoutMs", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(neverSettlingSchema),
      urls: ["amqp://localhost"],
    }).getOrThrow();

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 200 });

    // Wait for the request publish, then deliver a reply that will hang in
    // the (never-settling) response validator.
    await vi.waitFor(() => expect(wrapper().publish).toHaveBeenCalledTimes(1));
    replyCallback()(replyMessage(publishedCorrelationId(), { sum: 3 }));

    const startedAt = Date.now();
    const result = await pending;
    expect(result).toBeErrTagged("@amqp-contract/RpcTimeoutError");
    // Settled via the still-armed timer, not some other (later) mechanism.
    expect(Date.now() - startedAt).toBeLessThan(2_000);

    await client.close().get();
  });

  it("close() cancels a call whose reply is still being validated, and leaves no timer behind", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(neverSettlingSchema),
      urls: ["amqp://localhost"],
    }).getOrThrow();

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 60_000 });
    await vi.waitFor(() => expect(wrapper().publish).toHaveBeenCalledTimes(1));
    replyCallback()(replyMessage(publishedCorrelationId(), { sum: 3 }));

    const clearTimeoutSpy = vi.spyOn(globalThis, "clearTimeout");
    await client.close().get();

    // Without the cancel this would sit until the 60s budget, and the armed
    // timer would hold the process open that long after close().
    expect(await pending).toBeErrTagged("@amqp-contract/RpcCancelledError");
    expect(clearTimeoutSpy).toHaveBeenCalled();
    clearTimeoutSpy.mockRestore();
  });

  // With the broker unreachable the request sits in the channel's buffer up
  // to publishTimeoutMs (30s by default): the caller's own budget must win.
  it("INVARIANT: timeoutMs is honoured while the request publish is still buffered", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
    }).getOrThrow();
    wrapper().publish.mockImplementationOnce(() => new Promise(() => {}));

    const startedAt = Date.now();
    const result = await client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 100 });

    expect(result).toBeErrTagged("@amqp-contract/RpcTimeoutError");
    expect(Date.now() - startedAt).toBeLessThan(2_000);

    await client.close().get();
  });

  // A request still in the channel's buffer when the caller gives up must not
  // be sent later: a worker would run it for nobody, and a caller that retried
  // would have it run twice.
  it("INVARIANT: the request publish is given the caller's remaining budget, so a buffered request is dropped at timeoutMs", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
    }).getOrThrow();

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 400 });
    await vi.waitFor(() => expect(wrapper().publish).toHaveBeenCalledTimes(1));

    const { timeout } = (wrapper().publish.mock.calls[0] as unknown[])[3] as { timeout: number };
    expect(timeout).toBeGreaterThan(0);
    expect(timeout).toBeLessThanOrEqual(400);

    await client.close().get();
    await pending;
  });

  // That publish timeout and the call's own timer end in the same instant.
  it("a request publish that times out as the caller's budget ends is the call's timeout, not a PublishError", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
    }).getOrThrow();
    // The budget is read off the monotonic clock: a wall-clock step (NTP)
    // must not stretch it. Timers are frozen so only the publish can end the call.
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    onTestFinished(() => void vi.useRealTimers());
    const now = vi.spyOn(performance, "now");
    onTestFinished(() => now.mockRestore());
    let rejectPublish!: (reason: Error) => void;
    wrapper().publish.mockImplementationOnce(
      () => new Promise((_, reject) => (rejectPublish = reject)),
    );

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 100 });
    while (wrapper().publish.mock.calls.length === 0) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    now.mockReturnValue(performance.now() + 100);
    rejectPublish(new Error("timeout"));

    expect(await pending).toBeErrTagged("@amqp-contract/RpcTimeoutError");
    vi.useRealTimers();
    await client.close().get();
  });

  it("resolves Ok when the reply validates normally (control)", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
    }).getOrThrow();

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 1_000 });

    await vi.waitFor(() => expect(wrapper().publish).toHaveBeenCalledTimes(1));
    replyCallback()(replyMessage(publishedCorrelationId(), { sum: 3 }));

    const result = await pending;
    expect(result).toBeOkWith({ sum: 3 });

    await client.close().get();
  });
});

describe("health", () => {
  beforeEach(async () => {
    await _internal_resetConnections();
  });

  it("isConnected() reports the connection state of an explicit, caller-owned connection", async () => {
    let up = true;
    const connection = {
      createChannel: () => wrapper(),
      on: vi.fn(),
      removeListener: vi.fn(),
      isConnected: () => up,
      close: vi.fn(() => Promise.resolve()),
    } as unknown as AmqpConnectionManager;
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      connection,
    }).getOrThrow();

    const whileUp = client.isConnected();
    up = false;

    expect([whileUp, client.isConnected()]).toEqual([true, false]);
    await client.close().get();
    expect(connection.close).not.toHaveBeenCalled();
  });
});

describe("RPC request publish failures", () => {
  beforeEach(async () => {
    wrapper().removeAllListeners();
    wrapper().consume.mockClear();
    wrapper().publish.mockClear();
    await _internal_resetConnections();
  });

  it("INVARIANT: a request the broker side refuses resolves Err(PublishError) at once, not a timeout", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
    }).getOrThrow();
    wrapper().publish.mockRejectedValueOnce(new Error("message nacked"));

    const result = await client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 60_000 });

    expect(result).toBeErrWith(
      expect.objectContaining({ _tag: "@amqp-contract/PublishError", reason: "nacked" }),
    );

    await client.close().get();
  });

  it("INVARIANT: the request expires at the caller's timeoutMs, so an unconsumed request is dead-lettered by the broker, never answered for nobody", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
    }).getOrThrow();

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 1_234 });
    await vi.waitFor(() => expect(wrapper().publish).toHaveBeenCalledTimes(1));

    // What is left of the budget when the message is written, read then: a
    // request that waited in the buffer gets less, never a fresh timeoutMs.
    const { expiration } = (wrapper().publish.mock.calls[0] as unknown[])[3] as {
      expiration: object;
    };
    const atPublish = Number(String(expiration));
    expect(atPublish).toBeGreaterThan(1_100);
    expect(atPublish).toBeLessThanOrEqual(1_234);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(Number(String(expiration))).toBeLessThan(atPublish - 50);

    await client.close().get();
    await pending;
  });

  it("rounds a fractional timeoutMs up to an integer expiration (the broker closes the channel over a fractional one)", async () => {
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
    }).getOrThrow();

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 1_500.5 });
    await vi.waitFor(() => expect(wrapper().publish).toHaveBeenCalledTimes(1));

    const { expiration } = (wrapper().publish.mock.calls[0] as unknown[])[3] as {
      expiration: object;
    };
    expect(String(expiration)).toMatch(/^\d+$/);
    expect(Number(String(expiration))).toBeLessThanOrEqual(1_501);

    await client.close().get();
    await pending;
  });

  it("records the round trip on the RPC histogram, not the publish histogram", async () => {
    const publishHistogram = { record: vi.fn() };
    const rpcHistogram = { record: vi.fn() };
    const telemetry = {
      getTracer: () => undefined,
      getPublishCounter: () => undefined,
      getConsumeCounter: () => undefined,
      getPublishLatencyHistogram: () => publishHistogram as never,
      getConsumeLatencyHistogram: () => undefined,
      getLateRpcReplyCounter: () => undefined,
      getRpcCallLatencyHistogram: () => rpcHistogram as never,
    };
    const client = await TypedAmqpClient.create({
      contract: makeContract(z.object({ sum: z.number() })),
      urls: ["amqp://localhost"],
      telemetry,
    }).getOrThrow();

    const pending = client.call("calculate", { a: 1, b: 2 }, { timeoutMs: 1_000 });
    await vi.waitFor(() => expect(wrapper().publish).toHaveBeenCalledTimes(1));
    replyCallback()(replyMessage(publishedCorrelationId(), { sum: 3 }));
    await pending;

    expect(rpcHistogram.record).toHaveBeenCalledTimes(1);
    expect(rpcHistogram.record).toHaveBeenCalledWith(
      expect.any(Number),
      expect.objectContaining({ success: true, "messaging.destination.name": "rpc.calculate" }),
    );
    expect(publishHistogram.record).not.toHaveBeenCalled();

    await client.close().get();
  });
});
