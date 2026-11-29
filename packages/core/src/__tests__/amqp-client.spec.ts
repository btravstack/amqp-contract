import type { ContractDefinition } from "@amqp-contract/contract";
import {
  defineContract,
  defineEventConsumer,
  defineEventPublisher,
  defineExchange,
  defineExchangeBinding,
  defineMessage,
  defineQueue,
  defineQueueBinding,
} from "@amqp-contract/contract";
import { it } from "@amqp-contract/testing/extension";
import { beforeEach, describe, expect, vi } from "vitest";
import { z } from "zod";

import { AmqpClient } from "../amqp-client.js";
import { _internal_resetConnections } from "../connection-manager.js";

const bridgeDlx = defineExchange("bridge-dlx", { durable: false });
// `bridge-dlx` is topic and the queue sets no dead-letter routing key, so `#`
// catches whatever key the rejected message arrived with. Without a queue bound
// here, defineContract rejects the contract.
const bridgeDlq = defineQueue("local-processing-dlq", { type: "classic", durable: false });

describe("AmqpClient Integration", () => {
  beforeEach(async () => {
    // Reset connection cache between tests
    await _internal_resetConnections();
  });

  it("should setup exchanges from contract", async ({ amqpConnectionUrl, amqpChannel }) => {
    // GIVEN
    const contract: ContractDefinition = {
      exchanges: {
        orders: defineExchange("orders", { durable: false }),
        notifications: defineExchange("notifications", { type: "fanout", durable: false }),
      },
    };

    // WHEN
    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    // Wait for setup to complete
    await client.waitForConnect().getOrThrow();

    // THEN - Verify exchanges exist by checking them
    await expect(amqpChannel.checkExchange("orders")).resolves.toBeDefined();
    await expect(amqpChannel.checkExchange("notifications")).resolves.toBeDefined();

    // CLEANUP
    await client.close().get();
  });

  it("should setup queues from contract", async ({ amqpConnectionUrl, amqpChannel }) => {
    // GIVEN
    const contract: ContractDefinition = {
      queues: {
        orderProcessing: defineQueue("order-processing", { type: "classic", durable: false }),
        notifications: defineQueue("notifications", { type: "classic", durable: false }),
      },
    };

    // WHEN
    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // THEN - Verify queues exist by checking them
    await expect(amqpChannel.checkQueue("order-processing")).resolves.toBeDefined();
    await expect(amqpChannel.checkQueue("notifications")).resolves.toBeDefined();

    // CLEANUP
    await client.close().get();
  });

  it("should setup queue bindings from contract", async ({
    amqpConnectionUrl,
    publishMessage,
    initConsumer,
  }) => {
    // GIVEN
    const ordersExchange = defineExchange("orders", { durable: false });
    const orderQueue = defineQueue("order-processing", { type: "classic", durable: false });
    const contract: ContractDefinition = {
      exchanges: {
        orders: ordersExchange,
      },
      queues: {
        orderProcessing: orderQueue,
      },
      bindings: {
        orderBinding: defineQueueBinding(orderQueue, ordersExchange, {
          routingKey: "order.created",
        }),
      },
    };

    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // Setup consumer before publishing
    const waitForMessages = await initConsumer("orders", "order.created");

    // WHEN - Publish a message
    publishMessage({ exchange: "orders", routingKey: "order.created" }, { orderId: "123" });

    // THEN - Message should be routed through binding to queue
    await expect(waitForMessages()).resolves.toEqual([
      expect.objectContaining({
        content: Buffer.from(JSON.stringify({ orderId: "123" })),
      }),
    ]);

    // CLEANUP
    await client.close().get();
  });

  it("should setup exchange-to-exchange bindings", async ({
    amqpConnectionUrl,
    publishMessage,
    initConsumer,
  }) => {
    // GIVEN
    const sourceExchange = defineExchange("source", { durable: false });
    const destExchange = defineExchange("destination", { durable: false });
    const contract: ContractDefinition = {
      exchanges: {
        source: sourceExchange,
        destination: destExchange,
      },
      bindings: {
        exchangeBinding: defineExchangeBinding(destExchange, sourceExchange, {
          routingKey: "*.important",
        }),
      },
    };

    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // Setup consumer on destination exchange
    const waitForMessages = await initConsumer("destination", "test.important");

    // WHEN - Publish to source exchange
    publishMessage(
      { exchange: "source", routingKey: "test.important" },
      { data: "important message" },
    );

    // THEN - Message should be routed through exchange binding
    await expect(waitForMessages()).resolves.toEqual([
      expect.objectContaining({
        content: Buffer.from(JSON.stringify({ data: "important message" })),
      }),
    ]);

    // CLEANUP
    await client.close().get();
  });

  it("should setup complete contract with all resources", async ({
    amqpConnectionUrl,
    publishMessage,
    initConsumer,
  }) => {
    // GIVEN
    const ordersExchange = defineExchange("orders", { durable: false });
    const analyticsExchange = defineExchange("analytics", { type: "fanout", durable: false });
    const orderQueue = defineQueue("order-processing", { type: "classic", durable: false });
    const analyticsQueue = defineQueue("analytics-processing", { type: "classic", durable: false });

    const contract: ContractDefinition = {
      exchanges: {
        orders: ordersExchange,
        analytics: analyticsExchange,
      },
      queues: {
        orderProcessing: orderQueue,
        analyticsProcessing: analyticsQueue,
      },
      bindings: {
        orderBinding: defineQueueBinding(orderQueue, ordersExchange, {
          routingKey: "order.#",
        }),
        analyticsBinding: defineQueueBinding(analyticsQueue, analyticsExchange),
        exchangeBinding: defineExchangeBinding(analyticsExchange, ordersExchange, {
          routingKey: "order.created",
        }),
      },
    };

    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // Setup consumers
    const waitForOrderMessages = await initConsumer("orders", "order.created");
    const waitForAnalyticsMessages = await initConsumer("analytics", "");

    // WHEN - Publish to orders exchange
    publishMessage({ exchange: "orders", routingKey: "order.created" }, { orderId: "456" });

    // THEN - Both queues should receive messages
    await expect(waitForOrderMessages()).resolves.toEqual([
      expect.objectContaining({
        content: Buffer.from(JSON.stringify({ orderId: "456" })),
      }),
    ]);

    await expect(waitForAnalyticsMessages()).resolves.toEqual([
      expect.objectContaining({
        content: Buffer.from(JSON.stringify({ orderId: "456" })),
      }),
    ]);

    // CLEANUP
    await client.close().get();
  });

  it("should handle empty contract", async ({ amqpConnectionUrl }) => {
    // GIVEN
    const contract: ContractDefinition = {};

    // WHEN
    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // THEN - Should not throw and client should be usable
    expect(client.getConnection()).toBeDefined();

    // CLEANUP
    await client.close().get();
  });

  it("should handle fanout exchange binding without routing key", async ({
    amqpConnectionUrl,
    publishMessage,
    initConsumer,
  }) => {
    // GIVEN
    const fanoutExchange = defineExchange("fanout", { type: "fanout", durable: false });
    const orderQueue = defineQueue("order-queue", { type: "classic", durable: false });
    const contract: ContractDefinition = {
      exchanges: {
        fanout: fanoutExchange,
      },
      queues: {
        orderQueue: orderQueue,
      },
      bindings: {
        fanoutBinding: defineQueueBinding(orderQueue, fanoutExchange),
      },
    };

    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // Setup consumer
    const waitForMessages = await initConsumer("fanout", "");

    // WHEN - Publish to fanout exchange
    publishMessage({ exchange: "fanout", routingKey: "any-key" }, { message: "broadcast" });

    // THEN - Message should be delivered
    await expect(waitForMessages()).resolves.toEqual([
      expect.objectContaining({
        content: Buffer.from(JSON.stringify({ message: "broadcast" })),
      }),
    ]);

    // CLEANUP
    await client.close().get();
  });

  it("should pass custom arguments to exchanges", async ({ amqpConnectionUrl, amqpChannel }) => {
    // GIVEN
    const contract: ContractDefinition = {
      exchanges: {
        orders: defineExchange("orders", {
          durable: false,
          arguments: { "x-custom": "value" },
        }),
      },
    };

    // WHEN
    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // THEN - Exchange should exist (arguments would have been passed to RabbitMQ)
    await expect(amqpChannel.checkExchange("orders")).resolves.toBeDefined();

    // CLEANUP
    await client.close().get();
  });

  it("should pass custom arguments to queues", async ({ amqpConnectionUrl, amqpChannel }) => {
    // GIVEN
    const contract: ContractDefinition = {
      queues: {
        orders: defineQueue("orders", {
          type: "classic",
          durable: false,
          arguments: { "x-max-length": 1000 },
        }),
      },
    };

    // WHEN
    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // THEN - Queue should exist with custom arguments
    await expect(amqpChannel.checkQueue("orders")).resolves.toBeDefined();

    // CLEANUP
    await client.close().get();
  });

  it("should setup bridged exchange-to-exchange bindings from contract", async ({
    amqpConnectionUrl,
    publishMessage,
    initConsumer,
  }) => {
    // GIVEN - Cross-domain: source exchange → (e2e) → bridge exchange → queue
    const sourceExchange = defineExchange("source-domain", { durable: false });
    const bridgeExchange = defineExchange("local-domain", { durable: false });
    const localQueue = defineQueue("local-processing", {
      type: "classic",
      durable: false,
      deadLetter: { exchange: bridgeDlx },
    });
    const orderMessage = defineMessage(z.object({ orderId: z.string() }));

    const orderCreated = defineEventPublisher(sourceExchange, orderMessage, {
      routingKey: "order.created",
    });

    const contract = defineContract({
      consumers: {
        processOrder: defineEventConsumer(orderCreated, localQueue, {
          bridgeExchange,
        }),
      },
      queues: { bridgeDlq },
      bindings: { bridgeDlqBinding: defineQueueBinding(bridgeDlq, bridgeDlx, { routingKey: "#" }) },
    });

    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // Setup consumer on the local queue via bridge exchange
    const waitForMessages = await initConsumer(bridgeExchange.name, "order.created");

    // WHEN - Publish to source exchange (simulating remote domain)
    publishMessage(
      { exchange: sourceExchange.name, routingKey: "order.created" },
      { orderId: "bridge-test-123" },
    );

    // THEN - Message flows: source → (e2e) → bridge → queue → consumer
    await expect(waitForMessages()).resolves.toEqual([
      expect.objectContaining({
        content: Buffer.from(JSON.stringify({ orderId: "bridge-test-123" })),
      }),
    ]);

    // CLEANUP
    await client.close().get();
  });

  it("should close channel and connection properly", async ({ amqpConnectionUrl }) => {
    // GIVEN
    const contract: ContractDefinition = {
      exchanges: {
        test: defineExchange("test", { durable: false }),
      },
    };

    const client = new AmqpClient(contract, {
      urls: [amqpConnectionUrl],
    });

    await client.waitForConnect().getOrThrow();

    // WHEN
    await client.close().get();

    // THEN - Client should have been properly closed
    // Note: We can't easily verify connection closure in isolation due to singleton
    expect(client.getConnection()).toBeDefined();
  });

  it("isConnected reads false after the broker closes the channel, and true again once the client recovers", async ({
    amqpConnectionUrl,
  }) => {
    // With amqplib 2 a broker channel close takes the connection with it:
    // nothing listens for the channel's 'error', so amqplib's emit throws, its
    // frame loop treats that as a socket error, and the whole connection is
    // torn down — then re-established, channel included. The next test is the
    // case where the connection survives.
    const client = new AmqpClient({}, { urls: [amqpConnectionUrl] });
    await client.waitForConnect().getOrThrow();

    // A publish to a missing exchange: the broker closes the channel with 404.
    const result = await client.publish({ exchange: "no-such-exchange", routingKey: "k" }, {});
    const whileDown = client.isConnected();
    await vi.waitFor(() => expect(client.isConnected()).toBe(true), { timeout: 15_000 });

    expect([result.isErr(), whileDown]).toEqual([true, false]);
    await client.close().get();
  });

  // The test above recovers by accident: nobody listens for the channel's
  // 'error'. One listener — a `setup` that logs channel errors is ordinary
  // amqplib advice — and the connection survives the close with no channel on
  // it, which amqp-connection-manager never reopens by itself.
  it("INVARIANT: a channel the broker closed under a live connection is reopened by the client", async ({
    amqpConnectionUrl,
  }) => {
    const logger = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() };
    const client = new AmqpClient(
      { exchanges: { orders: defineExchange("recover-x", { durable: false }) } },
      {
        urls: [amqpConnectionUrl],
        logger,
        channelOptions: {
          setup: (channel: { on: (event: string, listener: () => void) => void }) =>
            Promise.resolve(channel.on("error", () => {})),
        },
      },
    );
    await client.waitForConnect().getOrThrow();
    const disconnected = vi.fn();
    client.getConnection().on("disconnect", disconnected);

    await client.publish({ exchange: "no-such-exchange", routingKey: "k" }, {});
    await vi.waitFor(() => expect(client.isConnected()).toBe(false), { timeout: 5_000 });
    const connectionSurvived = disconnected.mock.calls.length === 0;

    await vi.waitFor(() => expect(client.isConnected()).toBe(true), { timeout: 15_000 });
    const published = await client.publish({ exchange: "recover-x", routingKey: "k" }, {});

    expect([connectionSurvived, published.isOk()]).toEqual([true, true]);
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining("closed by the broker"),
      expect.anything(),
    );
    await client.close().get();
  }, 30_000);
});
