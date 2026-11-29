import type { EventEmitter } from "node:events";

import type { ContractDefinition } from "@amqp-contract/contract";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { AmqpClient } from "./amqp-client.js";
import { ConnectionManagerSingleton } from "./connection-manager.js";
import { ConnectionError } from "./errors.js";

/**
 * A connect timeout used to report only "Timed out waiting for AMQP
 * connection" — the manager's `connectFailed` events, which carry the actual
 * reason (ECONNREFUSED, ACCESS_REFUSED, …), were never observed.
 */

const fakes = vi.hoisted(() => ({ connection: undefined as unknown }));
const connection = (): EventEmitter => fakes.connection as EventEmitter;

vi.mock("amqp-connection-manager", async () => {
  const { EventEmitter: Emitter } = await import("node:events");
  return {
    default: {
      connect: vi.fn(() => {
        const wrapper = Object.assign(new Emitter(), {
          // Never connects: the broker is unreachable.
          waitForConnect: () => new Promise(() => {}),
          close: () => Promise.resolve(),
        });
        const conn = Object.assign(new Emitter(), {
          createChannel: () => wrapper,
          isConnected: () => false,
          close: () => Promise.resolve(),
        });
        fakes.connection = conn;
        return conn;
      }),
    },
  };
});

const contract = {} as ContractDefinition;

describe("AmqpClient connect diagnostics", () => {
  beforeEach(async () => {
    await ConnectionManagerSingleton.getInstance()._resetForTesting();
  });

  it("reports the last connectFailed error as the ConnectionError cause, and warns once on the first failure", async () => {
    const logger = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };
    const client = new AmqpClient(contract, {
      urls: ["amqp://localhost"],
      connectTimeoutMs: 20,
      logger,
    });
    const refused = new Error("connect ECONNREFUSED 127.0.0.1:5672");
    connection().emit("connectFailed", { err: new Error("first attempt"), url: "amqp://x" });
    connection().emit("connectFailed", { err: refused, url: "amqp://x" });

    const result = await client.waitForConnect();

    expect(result).toBeErrWith(expect.objectContaining({ constructor: ConnectionError }));
    if (result.isErr()) {
      expect(result.error.cause).toBe(refused);
      expect(result.error.message).toContain("ECONNREFUSED");
    }
    expect(logger.warn).toHaveBeenCalledTimes(1);
    expect(logger.warn).toHaveBeenCalledWith(
      "AMQP connection attempt failed; retrying",
      expect.objectContaining({ error: "first attempt" }),
    );

    await client.close();
    expect(connection().listenerCount("connectFailed")).toBe(0);
  });

  // Node's ERR_INVALID_URL carries the whole URL as an enumerable `input`,
  // so a password with an unescaped `#` / `/` / `?` would be serialized into
  // the warn log and into `ConnectionError.cause`.
  it("never passes an unparseable URL (credentials included) to the logger or the error cause", async () => {
    const logger = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };
    const client = new AmqpClient(contract, {
      urls: ["amqp://localhost"],
      connectTimeoutMs: 20,
      logger,
    });
    let invalid: unknown;
    try {
      new URL("amqp://user:sec#ret@localhost");
    } catch (error) {
      invalid = error;
    }
    connection().emit("connectFailed", { err: invalid, url: "amqp://user:sec#ret@localhost" });

    const result = await client.waitForConnect();

    expect(result).toBeErrWith(expect.objectContaining({ constructor: ConnectionError }));
    const cause = result.isErr() ? result.error.cause : undefined;
    expect(JSON.stringify([logger.warn.mock.calls, cause, (cause as Error).message])).not.toContain(
      "sec#ret",
    );
    expect((cause as Error).message).toContain("Invalid AMQP URL");

    await client.close();
  });

  it("forgets a failure once a connect succeeds: a later outage warns again and never reports the stale cause", async () => {
    const logger = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };
    const client = new AmqpClient(contract, {
      urls: ["amqp://localhost"],
      connectTimeoutMs: 20,
      logger,
    });
    const stale = new Error("connect ECONNREFUSED (yesterday)");
    connection().emit("connectFailed", { err: stale, url: "amqp://x" });
    connection().emit("connect", { url: "amqp://x" });

    // A later wait that times out without any new dial failure.
    const result = await client.waitForConnect();
    connection().emit("connectFailed", { err: new Error("second outage"), url: "amqp://x" });

    expect(result).toBeErrWith(expect.objectContaining({ constructor: ConnectionError }));
    if (result.isErr()) expect(result.error.cause).not.toBe(stale);
    expect(logger.warn.mock.calls.map((call) => (call[1] as { error: string }).error)).toEqual([
      stale.message,
      "second outage",
    ]);

    await client.close();
    expect(connection().listenerCount("connect")).toBe(0);
  });
});
