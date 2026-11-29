import type { EventEmitter } from "node:events";

import type { ContractDefinition } from "@amqp-contract/contract";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { AmqpClient } from "./amqp-client.js";
import { ConnectionManagerSingleton } from "./connection-manager.js";
import { PublishError, TechnicalError } from "./errors.js";

/**
 * A broker-side publish failure is an operational condition a publisher must
 * be able to branch on, so `AmqpClient.publish` / `sendToQueue` report it as
 * the modeled `PublishError` — classified ONCE, here, from what the channel
 * wrapper settles with (its timeout / nack / channel-closed rejections).
 * Anything core cannot name stays a Defect. A `false` resolution is NOT a
 * failure: amqp-connection-manager resolves a confirm-channel publish only
 * after the broker's ack, and `false` just signals a full write buffer.
 */

type FakeWrapper = EventEmitter & {
  waitForConnect: () => Promise<void>;
  close: () => Promise<void>;
  publish: ReturnType<typeof vi.fn>;
  sendToQueue: ReturnType<typeof vi.fn>;
};
const fakes = vi.hoisted(() => ({ wrapper: undefined as unknown }));
const wrapper = (): FakeWrapper => fakes.wrapper as FakeWrapper;

vi.mock("amqp-connection-manager", async () => {
  const { EventEmitter: Emitter } = await import("node:events");
  const w = new Emitter() as FakeWrapper;
  w.waitForConnect = () => Promise.resolve();
  w.close = () => Promise.resolve();
  w.publish = vi.fn();
  w.sendToQueue = vi.fn();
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

const contract = {} as ContractDefinition;

describe("AmqpClient publish failures", () => {
  beforeEach(async () => {
    wrapper().publish.mockReset();
    wrapper().sendToQueue.mockReset();
    await ConnectionManagerSingleton.getInstance()._resetForTesting();
  });

  const target = { exchange: "orders", routingKey: "order.created" };

  it("publish resolves to Ok(void) when the channel accepts the message", async () => {
    wrapper().publish.mockResolvedValue(true);
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    expect(await client.publish(target, { id: "1" })).toBeOkWith(undefined);

    void client.close();
  });

  it("INVARIANT: a confirmed publish that leaves the write buffer full is Ok, not a failure (no duplicate on retry)", async () => {
    wrapper().publish.mockResolvedValue(false);
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    expect(await client.publish(target, { id: "1" })).toBeOkWith(undefined);

    void client.close();
  });

  it.for([
    { rejection: "timeout", reason: "timeout" },
    { rejection: "message nacked", reason: "nacked" },
    // The wrapper's own close(), amqplib's close listener (a real channel or
    // connection drop) and amqplib's server-initiated close.
    { rejection: "Channel closed", reason: "channel-closed" },
    { rejection: "channel closed", reason: "channel-closed" },
    { rejection: "Channel closed by server: 406 (PRECONDITION-FAILED)", reason: "channel-closed" },
  ] as const)(
    "INVARIANT: a '$rejection' rejection is Err(PublishError $reason), never a defect",
    async ({ rejection, reason }) => {
      const cause = new Error(rejection);
      wrapper().publish.mockRejectedValue(cause);
      const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

      const result = await client.publish(target, { id: "1" });

      expect(result).toBeErrWith(
        expect.objectContaining({ constructor: PublishError, reason, cause }),
      );

      void client.close();
    },
  );

  it("keeps an unrecognised rejection on the defect channel (TechnicalError cause)", async () => {
    wrapper().publish.mockRejectedValue(new Error("something nobody anticipated"));
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    const result = await client.publish(target, { id: "1" });

    expect(result).toBeDefectWith(expect.objectContaining({ constructor: TechnicalError }));

    void client.close();
  });

  it.for([1500.5, "1500.5", -1, "soon"])(
    "refuses a non-integer expiration (%s) before it reaches the broker, which would close the channel",
    async (expiration) => {
      const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

      const result = await client.publish(target, { id: "1" }, { expiration });

      expect([result.isDefect(), wrapper().publish.mock.calls.length]).toEqual([true, 0]);
      expect(result).toBeDefectWith(expect.objectContaining({ constructor: TechnicalError }));

      void client.close();
    },
  );

  it("passes an integer expiration through", async () => {
    wrapper().publish.mockResolvedValue(true);
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    expect(await client.publish(target, { id: "1" }, { expiration: 1500 })).toBeOkWith(undefined);
    expect(await client.publish(target, { id: "1" }, { expiration: "0" })).toBeOkWith(undefined);

    void client.close();
  });

  it("INVARIANT: sendToQueue treats a confirmed send with a full write buffer as Ok", async () => {
    wrapper().sendToQueue.mockResolvedValue(false);
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    expect(await client.sendToQueue("replies", { id: "1" })).toBeOkWith(undefined);

    void client.close();
  });

  // The channel wrapper queues a publish issued after its close() and never
  // sends it: the caller used to wait out publishTimeoutMs (30s) for a
  // misleading "timeout" — forever with `publishTimeoutMs: null`.
  it("a publish issued after close() is Err(PublishError channel-closed) at once, never handed to the channel", async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });
    await client.close().get();

    const published = await client.publish(target, { id: "1" });
    const sent = await client.sendToQueue("replies", { id: "1" });

    const closed = expect.objectContaining({ constructor: PublishError, reason: "channel-closed" });
    expect(published).toBeErrWith(closed);
    expect(sent).toBeErrWith(closed);
    expect(wrapper().publish).not.toHaveBeenCalled();
    expect(wrapper().sendToQueue).not.toHaveBeenCalled();
  });

  // amqplib encodes a headers table into a 64 KiB buffer and throws past it —
  // inside the wrapper's publish loop, which never sends the message and
  // reports it `publishTimeoutMs` later as a timeout.
  it("INVARIANT: headers amqplib cannot encode are Err(PublishError headers-too-large) at once", async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });
    wrapper().publish.mockClear();

    const tooLarge = await client.publish(target, {}, { headers: { big: "a".repeat(65_530) } });
    // 8,000 booleans encode to 16 KiB (two bytes each): they must still pass.
    const fits = await client.publish(target, {}, { headers: { flags: Array(8_000).fill(true) } });

    expect(tooLarge).toBeErrWith(
      expect.objectContaining({ constructor: PublishError, reason: "headers-too-large" }),
    );
    expect(fits).toBeOk();
    expect(wrapper().publish).toHaveBeenCalledTimes(1);
    void client.close();
  });

  // amqplib moves `CC` and `BCC` into the headers table before encoding it.
  it("counts CC and BCC against the headers size limit", async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });
    wrapper().publish.mockClear();

    const result = await client.publish(target, {}, { CC: Array(400).fill("x".repeat(200)) });

    expect(result.isErr() && result.error.reason).toBe("headers-too-large");
    expect(wrapper().publish).not.toHaveBeenCalled();
    void client.close();
  });

  it("a per-publish timeoutMs reaches the channel, never above publishTimeoutMs, and is not sent as an AMQP property", async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"], publishTimeoutMs: 500 });
    wrapper().publish.mockClear();

    await client.publish(target, {}, { timeoutMs: 100 });
    await client.publish(target, {}, { timeoutMs: 60_000 });

    expect(wrapper().publish.mock.calls.map((call) => call[3] as unknown)).toEqual([
      { timeout: 100 },
      { timeout: 500 },
    ]);
    void client.close();
  });
});
