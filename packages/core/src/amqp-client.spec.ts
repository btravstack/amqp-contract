import { EventEmitter } from "node:events";

import type { ContractDefinition } from "@amqp-contract/contract";
import amqp, { type AmqpConnectionManager } from "amqp-connection-manager";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";

import { AmqpClient, DEFAULT_PREFETCH } from "./amqp-client.js";
import { ConnectionManagerSingleton } from "./connection-manager.js";

type FakeWrapper = EventEmitter & {
  waitForConnect: () => Promise<void>;
  close: () => Promise<void>;
  consume: ReturnType<typeof vi.fn>;
};
const fakes = vi.hoisted(() => ({ wrapper: undefined as unknown }));
const wrapper = (): FakeWrapper => fakes.wrapper as FakeWrapper;

vi.mock("amqp-connection-manager", async () => {
  const { EventEmitter: Emitter } = await import("node:events");
  const w = new Emitter() as FakeWrapper;
  w.waitForConnect = () => Promise.resolve();
  w.close = () => Promise.resolve();
  w.consume = vi.fn(() => Promise.resolve({ consumerTag: "tag-1" }));
  fakes.wrapper = w;
  return {
    default: {
      connect: vi.fn(() => ({
        createChannel: vi.fn(() => w),
        on: vi.fn(),
        removeListener: vi.fn(),
        isConnected: () => true,
        reconnect: vi.fn(),
        close: vi.fn(() => Promise.resolve()),
      })),
    },
  };
});

const contract = {} as ContractDefinition;

describe("AmqpClient.consume prefetch default", () => {
  beforeEach(async () => {
    wrapper().consume.mockClear();
    await ConnectionManagerSingleton.getInstance()._resetForTesting();
  });

  it("is 10 — the number the docs and the changeset promise", () => {
    // Pinned to a literal on purpose. Every other assertion here compares the
    // constant to itself, so without this line the suite stays green if the
    // default silently changes.
    expect(DEFAULT_PREFETCH).toBe(10);
  });

  it(`defaults an unset prefetch to ${String(DEFAULT_PREFETCH)} rather than AMQP's unlimited`, async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    await client.consume("orders", () => {});

    expect(wrapper().consume).toHaveBeenCalledWith(
      "orders",
      expect.any(Function),
      expect.objectContaining({ prefetch: DEFAULT_PREFETCH }),
    );

    void client.close();
  });

  it("honors an explicit numeric prefetch", async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    await client.consume("orders", () => {}, { prefetch: 42 });

    expect(wrapper().consume).toHaveBeenCalledWith(
      "orders",
      expect.any(Function),
      expect.objectContaining({ prefetch: 42 }),
    );

    void client.close();
  });

  it('maps the "unbounded" opt-out to AMQP 0 (unlimited)', async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    await client.consume("orders", () => {}, { prefetch: "unbounded" });

    expect(wrapper().consume).toHaveBeenCalledWith(
      "orders",
      expect.any(Function),
      expect.objectContaining({ prefetch: 0 }),
    );

    void client.close();
  });

  it("still rejects an out-of-range prefetch as a defect", async () => {
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });

    const result = await client.consume("orders", () => {}, { prefetch: 70_000 });

    expect(result).toBeDefect();

    void client.close();
  });
});

describe("AmqpClient connection source", () => {
  beforeEach(async () => {
    await ConnectionManagerSingleton.getInstance()._resetForTesting();
  });

  it("borrows an explicit connection: no pooled connection is acquired, and close() leaves it open", async () => {
    const close = vi.fn(() => Promise.resolve());
    const connection = {
      createChannel: vi.fn(() => wrapper()),
      on: vi.fn(),
      removeListener: vi.fn(),
      close,
    };

    const client = new AmqpClient(contract, {
      connection: connection as unknown as AmqpConnectionManager,
    });
    await client.close();

    expect([
      client.getConnection() === (connection as unknown),
      ConnectionManagerSingleton.getInstance()._getConnectionCountForTesting(),
      close.mock.calls.length,
    ]).toEqual([true, 0, 0]);
  });

  it("isConnected reflects the connection, and is false once the client is closed", async () => {
    let up = false;
    const connection = {
      createChannel: vi.fn(() => wrapper()),
      on: vi.fn(),
      removeListener: vi.fn(),
      isConnected: () => up,
      close: vi.fn(() => Promise.resolve()),
    } as unknown as AmqpConnectionManager;
    const client = new AmqpClient(contract, { connection });

    const before = client.isConnected();
    up = true;
    const connected = client.isConnected();
    await client.close();

    expect([before, connected, client.isConnected()]).toEqual([false, true, false]);
  });

  it("a closed client refuses consume and waitForConnect as defects instead of never answering", async () => {
    wrapper().consume.mockClear();
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"] });
    await client.close().get();

    expect(await client.consume("orders", () => {})).toBeDefectWith(
      expect.objectContaining({ message: expect.stringContaining("closed") }),
    );
    expect(await client.waitForConnect()).toBeDefectWith(
      expect.objectContaining({ message: expect.stringContaining("closed") }),
    );
    expect(wrapper().consume).not.toHaveBeenCalled();
  });

  // amqp-connection-manager opens a channel only when the CONNECTION
  // (re)connects: one the broker closed by itself (a 406, a consumer timeout)
  // stays gone while the connection is up — nothing is consumed or published.
  it("INVARIANT: a channel the broker closed on its own reads as not connected until a channel reconnects", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    onTestFinished(() => void vi.useRealTimers());
    const logger = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"], logger });
    const pooled = vi.mocked(amqp.connect).mock.results.at(-1)?.value as unknown as {
      createChannel: ReturnType<typeof vi.fn>;
      reconnect: ReturnType<typeof vi.fn>;
    };
    const [{ setup }] = pooled.createChannel.mock.calls[0] as [
      { setup: (channel: unknown) => Promise<void> },
    ];
    const channel = new EventEmitter();
    await setup(channel);
    wrapper().emit("connect");
    expect(client.isConnected()).toBe(true);

    channel.emit("close");
    await new Promise((resolve) => setImmediate(resolve));

    expect(client.isConnected()).toBe(false);
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining("closed by the broker"),
      expect.anything(),
    );

    // The client reconnects the connection itself, after a pause...
    expect(pooled.reconnect).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1_000);
    expect(pooled.reconnect).toHaveBeenCalledTimes(1);

    wrapper().emit("connect");
    expect(client.isConnected()).toBe(true);

    // ...a longer one when the new channel is closed straight away...
    await setup(channel);
    channel.emit("close");
    await new Promise((resolve) => setImmediate(resolve));
    vi.advanceTimersByTime(1_000);
    expect(pooled.reconnect).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(1_000);
    expect(pooled.reconnect).toHaveBeenCalledTimes(2);

    // ...again when the replacement channel is closed before it ever connects
    // (a setup the broker refuses): no 'connect' comes, so nothing else would.
    await setup(channel);
    channel.emit("close");
    await new Promise((resolve) => setImmediate(resolve));
    vi.advanceTimersByTime(4_000);
    expect(pooled.reconnect).toHaveBeenCalledTimes(3);

    // ...and never after close().
    wrapper().emit("connect");
    await setup(channel);
    channel.emit("close");
    await new Promise((resolve) => setImmediate(resolve));
    await client.close().get();
    vi.advanceTimersByTime(60_000);
    expect(pooled.reconnect).toHaveBeenCalledTimes(3);
  });

  // The wrapper re-subscribes a cancelled consumer by itself and tells no one:
  // a deleted queue would otherwise show up only as a silent consumer.
  it("logs a consumer the broker cancelled", async () => {
    const logger = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };
    const client = new AmqpClient(contract, { urls: ["amqp://localhost"], logger });
    const pooled = vi.mocked(amqp.connect).mock.results.at(-1)?.value as unknown as {
      createChannel: ReturnType<typeof vi.fn>;
    };
    const [{ setup }] = pooled.createChannel.mock.calls[0] as [
      { setup: (channel: unknown) => Promise<void> },
    ];
    const channel = new EventEmitter();
    await setup(channel);

    channel.emit("cancel", { consumerTag: "tag-1" });

    expect(logger.warn).toHaveBeenCalledWith(
      expect.stringContaining("cancelled by the broker"),
      expect.objectContaining({ consumerTag: "tag-1" }),
    );
    await client.close().get();
  });

  it("refuses both or neither of urls / connection", () => {
    const connection = {} as AmqpConnectionManager;

    expect(() => new AmqpClient(contract, {})).toThrow(/exactly one of `urls`/);
    expect(() => new AmqpClient(contract, { urls: ["amqp://localhost"], connection })).toThrow(
      /exactly one of `urls`/,
    );
  });
});
