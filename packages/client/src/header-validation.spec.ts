import type { EventEmitter } from "node:events";

import {
  defineContract,
  defineEventPublisher,
  defineExchange,
  defineMessage,
  defineQueue,
  defineRpc,
} from "@amqp-contract/contract";
import { MessageValidationError } from "@amqp-contract/core";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { z } from "zod";

import { TypedAmqpClient } from "./client.js";

/**
 * A message's `headers` schema used to be enforced by the consumer only: a
 * publish without a required header was confirmed by the broker and then
 * dead-lettered by every worker — a loss the publisher never heard about.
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

const tenantHeaders = z.object({ "x-tenant-id": z.string() });
/** Accepts anything, after 150ms. */
const slowHeaders: StandardSchemaV1<Record<string, unknown>> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (value) =>
      new Promise((resolve) =>
        setTimeout(() => resolve({ value: value as Record<string, unknown> }), 150),
      ),
  },
};
const contract = defineContract({
  publishers: {
    orderCreated: defineEventPublisher(
      defineExchange("orders-x", { durable: false }),
      defineMessage(z.object({ id: z.string() }), { headers: tenantHeaders }),
      { routingKey: "order.created", externalConsumers: true },
    ),
  },
  rpcs: {
    getOrder: defineRpc(
      defineQueue("rpc.get-order", { type: "classic", durable: false, onPoison: "drop" }),
      {
        request: defineMessage(z.object({ id: z.string() }), { headers: tenantHeaders }),
        response: defineMessage(z.object({ id: z.string() })),
      },
    ),
    slowOrder: defineRpc(
      defineQueue("rpc.slow-order", { type: "classic", durable: false, onPoison: "drop" }),
      {
        request: defineMessage(z.object({ id: z.string() }), { headers: slowHeaders }),
        response: defineMessage(z.object({ id: z.string() })),
      },
    ),
  },
});

async function createClient(defaultHeaders?: Record<string, string>) {
  const { _internal_resetConnections } = await import("@amqp-contract/core/internal");
  await _internal_resetConnections();
  return TypedAmqpClient.create({
    contract,
    urls: ["amqp://localhost"],
    ...(defaultHeaders && { defaultPublishOptions: { headers: defaultHeaders } }),
  }).getOrThrow();
}

describe("headers schema on the publishing side", () => {
  beforeEach(() => {
    wrapper().removeAllListeners();
    wrapper().publish.mockClear();
  });

  it("INVARIANT: publish() refuses headers the message's schema rejects, before anything is sent", async () => {
    const client = await createClient();

    const result = await client.publish("orderCreated", { id: "1" });

    expect(result).toBeErr();
    expect(result.isErr() && result.error).toBeInstanceOf(MessageValidationError);
    expect(result.isErr() && result.error.message).toContain("x-tenant-id");
    expect(wrapper().publish).not.toHaveBeenCalled();
    await client.close().get();
  });

  it("sends the headers as given — unknown ones included — when they satisfy the schema", async () => {
    const client = await createClient();
    const headers = { "x-tenant-id": "acme", "x-request-id": "r-1" };

    const result = await client.publish("orderCreated", { id: "1" }, { headers });

    expect(result).toBeOk();
    expect(wrapper().publish).toHaveBeenCalledWith(
      "orders-x",
      "order.created",
      expect.anything(),
      expect.objectContaining({ headers: expect.objectContaining(headers) }),
    );
    await client.close().get();
  });

  it("counts defaultPublishOptions.headers", async () => {
    const client = await createClient({ "x-tenant-id": "acme" });

    expect(await client.publish("orderCreated", { id: "1" })).toBeOk();
    await client.close().get();
  });

  it("INVARIANT: call() refuses request headers the schema rejects, before anything is sent", async () => {
    const client = await createClient();

    const result = await client.call("getOrder", { id: "1" }, { timeoutMs: 1_000 });

    expect(result.isErr() && result.error).toBeInstanceOf(MessageValidationError);
    expect(wrapper().publish).not.toHaveBeenCalled();
    await client.close().get();
  });

  it("INVARIANT: a call that timed out while its request was being validated never publishes it", async () => {
    const client = await createClient();

    const result = await client.call("slowOrder", { id: "1" }, { timeoutMs: 20 });
    await new Promise((resolve) => setTimeout(resolve, 250));

    expect(result).toBeErrTagged("@amqp-contract/RpcTimeoutError");
    expect(wrapper().publish).not.toHaveBeenCalled();
    await client.close().get();
  });
});
