import {
  type ContractDefinition,
  defineConsumer,
  defineContract,
  defineExchange,
  defineExchangeBinding,
  defineMessage,
  definePublisher,
  defineQueue,
  defineQueueBinding,
  defineRpc,
} from "@amqp-contract/contract";
import { RPC_ERROR_CODE_HEADER } from "@amqp-contract/core";
import { Parser } from "@asyncapi/parser";
import { experimental_ArkTypeToJsonSchemaConverter } from "@orpc/arktype";
import { experimental_ValibotToJsonSchemaConverter } from "@orpc/valibot";
import { ZodToJsonSchemaConverter } from "@orpc/zod/zod4";
import { type } from "arktype";
import * as v from "valibot";
import { beforeAll, describe, expect, it } from "vitest";
import { z } from "zod";

import { AsyncAPIGenerator } from "./index.js";

describe("AsyncAPIGenerator", () => {
  // The parser's first parse loads and compiles its rulesets (module-level,
  // cached afterwards), which takes seconds on a cold CI runner. Pay it once
  // here with its own budget instead of inside whichever test runs first.
  beforeAll(async () => {
    await new Parser().parse(
      JSON.stringify({ asyncapi: "3.0.0", info: { title: "warm-up", version: "1.0.0" } }),
    );
  }, 30_000);

  describe("with Zod schemas", () => {
    it("should generate valid AsyncAPI 3.0 document with Zod schemas", async () => {
      // GIVEN
      const orderExchange = defineExchange("orders");
      const orderQueue = defineQueue("order-processing", { onPoison: "drop" });

      const orderSchema = z.object({
        orderId: z.string(),
        customerId: z.string(),
        amount: z.number().positive(),
        createdAt: z.string().datetime(),
      });

      const orderMessage = defineMessage(orderSchema, {
        summary: "Order created event",
        description: "Event published when a new order is created",
      });

      const contract = defineContract({
        publishers: {
          orderCreated: definePublisher(orderExchange, orderMessage, {
            routingKey: "order.created",
          }),
        },
        consumers: {
          processOrder: defineConsumer(orderQueue, orderMessage),
        },
        bindings: {
          orderProcessing: defineQueueBinding(orderQueue, orderExchange, {
            routingKey: "order.created",
          }),
        },
      });

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: {
          title: "Order Processing API",
          version: "1.0.0",
          description: "Order processing messaging API",
        },
        servers: {
          development: {
            host: "localhost:5672",
            protocol: "amqp",
            description: "Development RabbitMQ server",
          },
        },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "order-processing": {
              "address": "order-processing",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "is": "queue",
                  "queue": {
                    "durable": true,
                    "name": "order-processing",
                    "type": "quorum",
                    "vhost": "/",
                  },
                },
              },
              "description": "AMQP Queue: order-processing (bound to exchange 'orders' with routing key 'order.created')",
              "messages": {
                "processOrderMessage": {
                  "contentType": "application/json",
                  "description": "Event published when a new order is created",
                  "payload": {
                    "properties": {
                      "amount": {
                        "exclusiveMinimum": 0,
                        "type": "number",
                      },
                      "createdAt": {
                        "format": "date-time",
                        "pattern": "^(?:(?:\\d\\d[2468][048]|\\d\\d[13579][26]|\\d\\d0[48]|[02468][048]00|[13579][26]00)-02-29|\\d{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12]\\d|3[01])|(?:0[469]|11)-(?:0[1-9]|[12]\\d|30)|(?:02)-(?:0[1-9]|1\\d|2[0-8])))T(?:(?:[01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d(?:\\.\\d+)?(?:Z))$",
                        "type": "string",
                      },
                      "customerId": {
                        "type": "string",
                      },
                      "orderId": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "orderId",
                      "customerId",
                      "amount",
                      "createdAt",
                    ],
                    "type": "object",
                  },
                  "summary": "Order created event",
                },
              },
              "title": "order-processing",
            },
            "orders": {
              "address": "orders",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "orders",
                    "type": "topic",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: orders (topic)",
              "messages": {
                "orderCreatedMessage": {
                  "contentType": "application/json",
                  "description": "Event published when a new order is created",
                  "payload": {
                    "properties": {
                      "amount": {
                        "exclusiveMinimum": 0,
                        "type": "number",
                      },
                      "createdAt": {
                        "format": "date-time",
                        "pattern": "^(?:(?:\\d\\d[2468][048]|\\d\\d[13579][26]|\\d\\d0[48]|[02468][048]00|[13579][26]00)-02-29|\\d{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12]\\d|3[01])|(?:0[469]|11)-(?:0[1-9]|[12]\\d|30)|(?:02)-(?:0[1-9]|1\\d|2[0-8])))T(?:(?:[01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d(?:\\.\\d+)?(?:Z))$",
                        "type": "string",
                      },
                      "customerId": {
                        "type": "string",
                      },
                      "orderId": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "orderId",
                      "customerId",
                      "amount",
                      "createdAt",
                    ],
                    "type": "object",
                  },
                  "summary": "Order created event",
                },
              },
              "title": "orders",
            },
          },
          "components": {
            "messages": {
              "orderCreatedMessage": {
                "contentType": "application/json",
                "description": "Event published when a new order is created",
                "payload": {
                  "properties": {
                    "amount": {
                      "exclusiveMinimum": 0,
                      "type": "number",
                    },
                    "createdAt": {
                      "format": "date-time",
                      "pattern": "^(?:(?:\\d\\d[2468][048]|\\d\\d[13579][26]|\\d\\d0[48]|[02468][048]00|[13579][26]00)-02-29|\\d{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12]\\d|3[01])|(?:0[469]|11)-(?:0[1-9]|[12]\\d|30)|(?:02)-(?:0[1-9]|1\\d|2[0-8])))T(?:(?:[01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d(?:\\.\\d+)?(?:Z))$",
                      "type": "string",
                    },
                    "customerId": {
                      "type": "string",
                    },
                    "orderId": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "orderId",
                    "customerId",
                    "amount",
                    "createdAt",
                  ],
                  "type": "object",
                },
                "summary": "Order created event",
              },
              "processOrderMessage": {
                "contentType": "application/json",
                "description": "Event published when a new order is created",
                "payload": {
                  "properties": {
                    "amount": {
                      "exclusiveMinimum": 0,
                      "type": "number",
                    },
                    "createdAt": {
                      "format": "date-time",
                      "pattern": "^(?:(?:\\d\\d[2468][048]|\\d\\d[13579][26]|\\d\\d0[48]|[02468][048]00|[13579][26]00)-02-29|\\d{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12]\\d|3[01])|(?:0[469]|11)-(?:0[1-9]|[12]\\d|30)|(?:02)-(?:0[1-9]|1\\d|2[0-8])))T(?:(?:[01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d(?:\\.\\d+)?(?:Z))$",
                      "type": "string",
                    },
                    "customerId": {
                      "type": "string",
                    },
                    "orderId": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "orderId",
                    "customerId",
                    "amount",
                    "createdAt",
                  ],
                  "type": "object",
                },
                "summary": "Order created event",
              },
            },
          },
          "info": {
            "description": "Order processing messaging API",
            "title": "Order Processing API",
            "version": "1.0.0",
          },
          "operations": {
            "orderCreated": {
              "action": "send",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "cc": [
                    "order.created",
                  ],
                  "deliveryMode": 2,
                },
              },
              "channel": {
                "$ref": "#/channels/orders",
              },
              "description": "Routing key: order.created",
              "messages": [
                {
                  "$ref": "#/channels/orders/messages/orderCreatedMessage",
                },
              ],
              "summary": "Publish to orders",
            },
            "processOrder": {
              "action": "receive",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                },
              },
              "channel": {
                "$ref": "#/channels/order-processing",
              },
              "messages": [
                {
                  "$ref": "#/channels/order-processing/messages/processOrderMessage",
                },
              ],
              "summary": "Consume from order-processing",
            },
          },
          "servers": {
            "development": {
              "description": "Development RabbitMQ server",
              "host": "localhost:5672",
              "protocol": "amqp",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    it("should handle message with headers", async () => {
      // GIVEN
      const exchange = defineExchange("events", { type: "fanout" });

      const payloadSchema = z.object({
        eventId: z.string(),
        data: z.string(),
      });

      const headersSchema = z.object({
        correlationId: z.string(),
        timestamp: z.number(),
      });

      const message = defineMessage(payloadSchema, {
        headers: headersSchema,
        summary: "Event with headers",
      });

      const contract = defineContract({
        publishers: {
          // Publish-only fixture: this document describes what the service
          // emits; the consumers are owned elsewhere.
          sendEvent: definePublisher(exchange, message, { externalConsumers: true }),
        },
      });

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: { title: "Events API", version: "1.0.0" },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "events": {
              "address": "events",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "events",
                    "type": "fanout",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: events (fanout)",
              "messages": {
                "sendEventMessage": {
                  "contentType": "application/json",
                  "headers": {
                    "properties": {
                      "correlationId": {
                        "type": "string",
                      },
                      "timestamp": {
                        "type": "number",
                      },
                    },
                    "required": [
                      "correlationId",
                      "timestamp",
                    ],
                    "type": "object",
                  },
                  "payload": {
                    "properties": {
                      "data": {
                        "type": "string",
                      },
                      "eventId": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "eventId",
                      "data",
                    ],
                    "type": "object",
                  },
                  "summary": "Event with headers",
                },
              },
              "title": "events",
            },
          },
          "components": {
            "messages": {
              "sendEventMessage": {
                "contentType": "application/json",
                "headers": {
                  "properties": {
                    "correlationId": {
                      "type": "string",
                    },
                    "timestamp": {
                      "type": "number",
                    },
                  },
                  "required": [
                    "correlationId",
                    "timestamp",
                  ],
                  "type": "object",
                },
                "payload": {
                  "properties": {
                    "data": {
                      "type": "string",
                    },
                    "eventId": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "eventId",
                    "data",
                  ],
                  "type": "object",
                },
                "summary": "Event with headers",
              },
            },
          },
          "info": {
            "title": "Events API",
            "version": "1.0.0",
          },
          "operations": {
            "sendEvent": {
              "action": "send",
              "channel": {
                "$ref": "#/channels/events",
              },
              "messages": [
                {
                  "$ref": "#/channels/events/messages/sendEventMessage",
                },
              ],
              "summary": "Publish to events",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("with Valibot schemas", () => {
    it("should generate valid AsyncAPI 3.0 document with Valibot schemas", async () => {
      // GIVEN
      const notificationExchange = defineExchange("notifications", {
        type: "direct",
      });
      const notificationQueue = defineQueue("notification-queue", { onPoison: "drop" });

      const notificationSchema = v.object({
        notificationId: v.string(),
        userId: v.string(),
        message: v.string(),
        type: v.picklist(["email", "sms", "push"]),
      });

      const notificationMessage = defineMessage(notificationSchema, {
        summary: "Notification event",
      });

      const contract = defineContract({
        publishers: {
          sendNotification: definePublisher(notificationExchange, notificationMessage, {
            routingKey: "notification.send",
          }),
        },
        consumers: {
          processNotification: defineConsumer(notificationQueue, notificationMessage),
        },
        bindings: {
          notifications: defineQueueBinding(notificationQueue, notificationExchange, {
            routingKey: "notification.send",
          }),
        },
      });

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new experimental_ValibotToJsonSchemaConverter()],
      });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: {
          title: "Notification API",
          version: "1.0.0",
        },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "notification-queue": {
              "address": "notification-queue",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "is": "queue",
                  "queue": {
                    "durable": true,
                    "name": "notification-queue",
                    "type": "quorum",
                    "vhost": "/",
                  },
                },
              },
              "description": "AMQP Queue: notification-queue (bound to exchange 'notifications' with routing key 'notification.send')",
              "messages": {
                "processNotificationMessage": {
                  "contentType": "application/json",
                  "payload": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "properties": {
                      "message": {
                        "type": "string",
                      },
                      "notificationId": {
                        "type": "string",
                      },
                      "type": {
                        "enum": [
                          "email",
                          "sms",
                          "push",
                        ],
                        "type": "string",
                      },
                      "userId": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "notificationId",
                      "userId",
                      "message",
                      "type",
                    ],
                    "type": "object",
                  },
                  "summary": "Notification event",
                },
              },
              "title": "notification-queue",
            },
            "notifications": {
              "address": "notifications",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "notifications",
                    "type": "direct",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: notifications (direct)",
              "messages": {
                "sendNotificationMessage": {
                  "contentType": "application/json",
                  "payload": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "properties": {
                      "message": {
                        "type": "string",
                      },
                      "notificationId": {
                        "type": "string",
                      },
                      "type": {
                        "enum": [
                          "email",
                          "sms",
                          "push",
                        ],
                        "type": "string",
                      },
                      "userId": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "notificationId",
                      "userId",
                      "message",
                      "type",
                    ],
                    "type": "object",
                  },
                  "summary": "Notification event",
                },
              },
              "title": "notifications",
            },
          },
          "components": {
            "messages": {
              "processNotificationMessage": {
                "contentType": "application/json",
                "payload": {
                  "$schema": "http://json-schema.org/draft-07/schema#",
                  "properties": {
                    "message": {
                      "type": "string",
                    },
                    "notificationId": {
                      "type": "string",
                    },
                    "type": {
                      "enum": [
                        "email",
                        "sms",
                        "push",
                      ],
                      "type": "string",
                    },
                    "userId": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "notificationId",
                    "userId",
                    "message",
                    "type",
                  ],
                  "type": "object",
                },
                "summary": "Notification event",
              },
              "sendNotificationMessage": {
                "contentType": "application/json",
                "payload": {
                  "$schema": "http://json-schema.org/draft-07/schema#",
                  "properties": {
                    "message": {
                      "type": "string",
                    },
                    "notificationId": {
                      "type": "string",
                    },
                    "type": {
                      "enum": [
                        "email",
                        "sms",
                        "push",
                      ],
                      "type": "string",
                    },
                    "userId": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "notificationId",
                    "userId",
                    "message",
                    "type",
                  ],
                  "type": "object",
                },
                "summary": "Notification event",
              },
            },
          },
          "info": {
            "title": "Notification API",
            "version": "1.0.0",
          },
          "operations": {
            "processNotification": {
              "action": "receive",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                },
              },
              "channel": {
                "$ref": "#/channels/notification-queue",
              },
              "messages": [
                {
                  "$ref": "#/channels/notification-queue/messages/processNotificationMessage",
                },
              ],
              "summary": "Consume from notification-queue",
            },
            "sendNotification": {
              "action": "send",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "cc": [
                    "notification.send",
                  ],
                  "deliveryMode": 2,
                },
              },
              "channel": {
                "$ref": "#/channels/notifications",
              },
              "description": "Routing key: notification.send",
              "messages": [
                {
                  "$ref": "#/channels/notifications/messages/sendNotificationMessage",
                },
              ],
              "summary": "Publish to notifications",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("with ArkType schemas", () => {
    it("should generate valid AsyncAPI 3.0 document with ArkType schemas", async () => {
      // GIVEN
      const paymentExchange = defineExchange("payments");
      const paymentQueue = defineQueue("payment-processing", { onPoison: "drop" });

      const paymentSchema = type({
        paymentId: "string",
        orderId: "string",
        amount: "number",
        currency: "'USD' | 'EUR' | 'GBP'",
        status: "'pending' | 'completed' | 'failed'",
      });

      const paymentMessage = defineMessage(paymentSchema, {
        summary: "Payment event",
        description: "Event for payment processing",
      });

      const contract = defineContract({
        publishers: {
          paymentCreated: definePublisher(paymentExchange, paymentMessage, {
            routingKey: "payment.created",
          }),
        },
        consumers: {
          processPayment: defineConsumer(paymentQueue, paymentMessage),
        },
        bindings: {
          payments: defineQueueBinding(paymentQueue, paymentExchange, {
            routingKey: "payment.created",
          }),
        },
      });

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new experimental_ArkTypeToJsonSchemaConverter()],
      });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: {
          title: "Payment API",
          version: "1.0.0",
        },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "payment-processing": {
              "address": "payment-processing",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "is": "queue",
                  "queue": {
                    "durable": true,
                    "name": "payment-processing",
                    "type": "quorum",
                    "vhost": "/",
                  },
                },
              },
              "description": "AMQP Queue: payment-processing (bound to exchange 'payments' with routing key 'payment.created')",
              "messages": {
                "processPaymentMessage": {
                  "contentType": "application/json",
                  "description": "Event for payment processing",
                  "payload": {
                    "properties": {
                      "amount": {
                        "type": "number",
                      },
                      "currency": {
                        "enum": [
                          "EUR",
                          "GBP",
                          "USD",
                        ],
                      },
                      "orderId": {
                        "type": "string",
                      },
                      "paymentId": {
                        "type": "string",
                      },
                      "status": {
                        "enum": [
                          "completed",
                          "failed",
                          "pending",
                        ],
                      },
                    },
                    "required": [
                      "amount",
                      "currency",
                      "orderId",
                      "paymentId",
                      "status",
                    ],
                    "type": "object",
                  },
                  "summary": "Payment event",
                },
              },
              "title": "payment-processing",
            },
            "payments": {
              "address": "payments",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "payments",
                    "type": "topic",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: payments (topic)",
              "messages": {
                "paymentCreatedMessage": {
                  "contentType": "application/json",
                  "description": "Event for payment processing",
                  "payload": {
                    "properties": {
                      "amount": {
                        "type": "number",
                      },
                      "currency": {
                        "enum": [
                          "EUR",
                          "GBP",
                          "USD",
                        ],
                      },
                      "orderId": {
                        "type": "string",
                      },
                      "paymentId": {
                        "type": "string",
                      },
                      "status": {
                        "enum": [
                          "completed",
                          "failed",
                          "pending",
                        ],
                      },
                    },
                    "required": [
                      "amount",
                      "currency",
                      "orderId",
                      "paymentId",
                      "status",
                    ],
                    "type": "object",
                  },
                  "summary": "Payment event",
                },
              },
              "title": "payments",
            },
          },
          "components": {
            "messages": {
              "paymentCreatedMessage": {
                "contentType": "application/json",
                "description": "Event for payment processing",
                "payload": {
                  "properties": {
                    "amount": {
                      "type": "number",
                    },
                    "currency": {
                      "enum": [
                        "EUR",
                        "GBP",
                        "USD",
                      ],
                    },
                    "orderId": {
                      "type": "string",
                    },
                    "paymentId": {
                      "type": "string",
                    },
                    "status": {
                      "enum": [
                        "completed",
                        "failed",
                        "pending",
                      ],
                    },
                  },
                  "required": [
                    "amount",
                    "currency",
                    "orderId",
                    "paymentId",
                    "status",
                  ],
                  "type": "object",
                },
                "summary": "Payment event",
              },
              "processPaymentMessage": {
                "contentType": "application/json",
                "description": "Event for payment processing",
                "payload": {
                  "properties": {
                    "amount": {
                      "type": "number",
                    },
                    "currency": {
                      "enum": [
                        "EUR",
                        "GBP",
                        "USD",
                      ],
                    },
                    "orderId": {
                      "type": "string",
                    },
                    "paymentId": {
                      "type": "string",
                    },
                    "status": {
                      "enum": [
                        "completed",
                        "failed",
                        "pending",
                      ],
                    },
                  },
                  "required": [
                    "amount",
                    "currency",
                    "orderId",
                    "paymentId",
                    "status",
                  ],
                  "type": "object",
                },
                "summary": "Payment event",
              },
            },
          },
          "info": {
            "title": "Payment API",
            "version": "1.0.0",
          },
          "operations": {
            "paymentCreated": {
              "action": "send",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "cc": [
                    "payment.created",
                  ],
                  "deliveryMode": 2,
                },
              },
              "channel": {
                "$ref": "#/channels/payments",
              },
              "description": "Routing key: payment.created",
              "messages": [
                {
                  "$ref": "#/channels/payments/messages/paymentCreatedMessage",
                },
              ],
              "summary": "Publish to payments",
            },
            "processPayment": {
              "action": "receive",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                },
              },
              "channel": {
                "$ref": "#/channels/payment-processing",
              },
              "messages": [
                {
                  "$ref": "#/channels/payment-processing/messages/processPaymentMessage",
                },
              ],
              "summary": "Consume from payment-processing",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("with multiple schema libraries", () => {
    it("should handle contract with mixed schema types", async () => {
      // GIVEN
      const exchange = defineExchange("mixed");

      const zodSchema = z.object({
        id: z.string(),
        value: z.number(),
      });

      const valibotSchema = v.object({
        id: v.string(),
        data: v.string(),
      });

      const zodMessage = defineMessage(zodSchema);
      const valibotMessage = defineMessage(valibotSchema);

      const contract = defineContract({
        publishers: {
          // Publish-only fixture: consumers are owned elsewhere.
          publishZod: definePublisher(exchange, zodMessage, {
            routingKey: "zod.event",
            externalConsumers: true,
          }),
          publishValibot: definePublisher(exchange, valibotMessage, {
            routingKey: "valibot.event",
            externalConsumers: true,
          }),
        },
      });

      const generator = new AsyncAPIGenerator({
        schemaConverters: [
          new ZodToJsonSchemaConverter(),
          new experimental_ValibotToJsonSchemaConverter(),
        ],
      });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: {
          title: "Mixed Schema API",
          version: "1.0.0",
        },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "mixed": {
              "address": "mixed",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "mixed",
                    "type": "topic",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: mixed (topic)",
              "messages": {
                "publishValibotMessage": {
                  "contentType": "application/json",
                  "payload": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "properties": {
                      "data": {
                        "type": "string",
                      },
                      "id": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "id",
                      "data",
                    ],
                    "type": "object",
                  },
                },
                "publishZodMessage": {
                  "contentType": "application/json",
                  "payload": {
                    "properties": {
                      "id": {
                        "type": "string",
                      },
                      "value": {
                        "type": "number",
                      },
                    },
                    "required": [
                      "id",
                      "value",
                    ],
                    "type": "object",
                  },
                },
              },
              "title": "mixed",
            },
          },
          "components": {
            "messages": {
              "publishValibotMessage": {
                "contentType": "application/json",
                "payload": {
                  "$schema": "http://json-schema.org/draft-07/schema#",
                  "properties": {
                    "data": {
                      "type": "string",
                    },
                    "id": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "id",
                    "data",
                  ],
                  "type": "object",
                },
              },
              "publishZodMessage": {
                "contentType": "application/json",
                "payload": {
                  "properties": {
                    "id": {
                      "type": "string",
                    },
                    "value": {
                      "type": "number",
                    },
                  },
                  "required": [
                    "id",
                    "value",
                  ],
                  "type": "object",
                },
              },
            },
          },
          "info": {
            "title": "Mixed Schema API",
            "version": "1.0.0",
          },
          "operations": {
            "publishValibot": {
              "action": "send",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "cc": [
                    "valibot.event",
                  ],
                  "deliveryMode": 2,
                },
              },
              "channel": {
                "$ref": "#/channels/mixed",
              },
              "description": "Routing key: valibot.event",
              "messages": [
                {
                  "$ref": "#/channels/mixed/messages/publishValibotMessage",
                },
              ],
              "summary": "Publish to mixed",
            },
            "publishZod": {
              "action": "send",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "cc": [
                    "zod.event",
                  ],
                  "deliveryMode": 2,
                },
              },
              "channel": {
                "$ref": "#/channels/mixed",
              },
              "description": "Routing key: zod.event",
              "messages": [
                {
                  "$ref": "#/channels/mixed/messages/publishZodMessage",
                },
              ],
              "summary": "Publish to mixed",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("without schema converters", () => {
    it("should throw by default when no converter matches (faithful-spec default)", async () => {
      // GIVEN — Valibot does not implement Standard JSON Schema, so without a
      // converter nothing can convert it.
      const exchange = defineExchange("generic", { type: "fanout" });
      const message = defineMessage(v.object({ id: v.string() }));
      const contract = defineContract({
        publishers: {
          publish: definePublisher(exchange, message, { externalConsumers: true }),
        },
      });

      const generator = new AsyncAPIGenerator();

      // WHEN / THEN — a spec that silently degrades schemas to placeholders
      // lies to its consumers; failing is the default.
      await expect(
        generator.generate(contract, {
          info: { title: "Generic API", version: "1.0.0" },
        }),
      ).rejects.toThrow(/No schema converter matched/);
    });

    it("should generate document with generic object schemas when opted out", async () => {
      // GIVEN
      const exchange = defineExchange("generic", { type: "fanout" });

      const schema = v.object({
        id: v.string(),
      });

      const message = defineMessage(schema);

      const contract = defineContract({
        publishers: {
          publish: definePublisher(exchange, message, { externalConsumers: true }),
        },
      });

      const generator = new AsyncAPIGenerator({ failOnMissingConverter: false });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: {
          title: "Generic API",
          version: "1.0.0",
        },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "generic": {
              "address": "generic",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "generic",
                    "type": "fanout",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: generic (fanout)",
              "messages": {
                "publishMessage": {
                  "contentType": "application/json",
                  "payload": {
                    "type": "object",
                  },
                },
              },
              "title": "generic",
            },
          },
          "components": {
            "messages": {
              "publishMessage": {
                "contentType": "application/json",
                "payload": {
                  "type": "object",
                },
              },
            },
          },
          "info": {
            "title": "Generic API",
            "version": "1.0.0",
          },
          "operations": {
            "publish": {
              "action": "send",
              "channel": {
                "$ref": "#/channels/generic",
              },
              "messages": [
                {
                  "$ref": "#/channels/generic/messages/publishMessage",
                },
              ],
              "summary": "Publish to generic",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("channel and operation generation", () => {
    it("should generate correct AMQP bindings for queues", async () => {
      // GIVEN - Use classic queue to test all explicit options
      const queue = defineQueue("test-queue", {
        type: "classic",
        durable: false,
        exclusive: true,
        autoDelete: true,
        maxPriority: 10,
      });

      const contract: ContractDefinition = {
        queues: { testQueue: queue },
      };

      const generator = new AsyncAPIGenerator();

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: { title: "Test", version: "1.0.0" },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "testQueue": {
              "address": "test-queue",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "is": "queue",
                  "queue": {
                    "autoDelete": true,
                    "durable": false,
                    "exclusive": true,
                    "maxPriority": 10,
                    "name": "test-queue",
                    "type": "classic",
                    "vhost": "/",
                  },
                },
              },
              "description": "AMQP Queue: test-queue",
              "title": "test-queue",
            },
          },
          "components": {
            "messages": {},
          },
          "info": {
            "title": "Test",
            "version": "1.0.0",
          },
          "operations": {},
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    it("should generate correct AMQP bindings for exchanges", async () => {
      // GIVEN
      const exchange = defineExchange("test-exchange");

      const contract: ContractDefinition = {
        exchanges: { testExchange: exchange },
      };

      const generator = new AsyncAPIGenerator();

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: { title: "Test", version: "1.0.0" },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "testExchange": {
              "address": "test-exchange",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "test-exchange",
                    "type": "topic",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: test-exchange (topic)",
              "title": "test-exchange",
            },
          },
          "components": {
            "messages": {},
          },
          "info": {
            "title": "Test",
            "version": "1.0.0",
          },
          "operations": {},
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    it("should include routing keys in operation descriptions", async () => {
      // GIVEN
      const exchange = defineExchange("orders");
      const schema = z.object({ id: z.string() });
      const message = defineMessage(schema);

      const contract = defineContract({
        publishers: {
          orderCreated: definePublisher(exchange, message, {
            routingKey: "order.created",
            externalConsumers: true,
          }),
        },
      });

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: { title: "Test", version: "1.0.0" },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "orders": {
              "address": "orders",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "orders",
                    "type": "topic",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: orders (topic)",
              "messages": {
                "orderCreatedMessage": {
                  "contentType": "application/json",
                  "payload": {
                    "properties": {
                      "id": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "id",
                    ],
                    "type": "object",
                  },
                },
              },
              "title": "orders",
            },
          },
          "components": {
            "messages": {
              "orderCreatedMessage": {
                "contentType": "application/json",
                "payload": {
                  "properties": {
                    "id": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "id",
                  ],
                  "type": "object",
                },
              },
            },
          },
          "info": {
            "title": "Test",
            "version": "1.0.0",
          },
          "operations": {
            "orderCreated": {
              "action": "send",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "cc": [
                    "order.created",
                  ],
                  "deliveryMode": 2,
                },
              },
              "channel": {
                "$ref": "#/channels/orders",
              },
              "description": "Routing key: order.created",
              "messages": [
                {
                  "$ref": "#/channels/orders/messages/orderCreatedMessage",
                },
              ],
              "summary": "Publish to orders",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("edge cases", () => {
    it("should handle empty contract", async () => {
      // GIVEN
      const contract = defineContract({});

      const generator = new AsyncAPIGenerator();

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: { title: "Empty", version: "1.0.0" },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {},
          "components": {
            "messages": {},
          },
          "info": {
            "title": "Empty",
            "version": "1.0.0",
          },
          "operations": {},
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    it("should handle fanout exchanges without routing keys", async () => {
      // GIVEN
      const exchange = defineExchange("fanout-exchange", { type: "fanout" });
      const schema = z.object({ id: z.string() });
      const message = defineMessage(schema);

      const contract = defineContract({
        publishers: {
          broadcast: definePublisher(exchange, message, { externalConsumers: true }),
        },
      });

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      });

      // WHEN
      const asyncapiDoc = await generator.generate(contract, {
        info: { title: "Fanout Test", version: "1.0.0" },
      });

      // THEN
      expect(asyncapiDoc).toMatchInlineSnapshot(`
        {
          "asyncapi": "3.1.0",
          "channels": {
            "fanout-exchange": {
              "address": "fanout-exchange",
              "bindings": {
                "amqp": {
                  "bindingVersion": "0.3.0",
                  "exchange": {
                    "durable": true,
                    "name": "fanout-exchange",
                    "type": "fanout",
                    "vhost": "/",
                  },
                  "is": "routingKey",
                },
              },
              "description": "AMQP Exchange: fanout-exchange (fanout)",
              "messages": {
                "broadcastMessage": {
                  "contentType": "application/json",
                  "payload": {
                    "properties": {
                      "id": {
                        "type": "string",
                      },
                    },
                    "required": [
                      "id",
                    ],
                    "type": "object",
                  },
                },
              },
              "title": "fanout-exchange",
            },
          },
          "components": {
            "messages": {
              "broadcastMessage": {
                "contentType": "application/json",
                "payload": {
                  "properties": {
                    "id": {
                      "type": "string",
                    },
                  },
                  "required": [
                    "id",
                  ],
                  "type": "object",
                },
              },
            },
          },
          "info": {
            "title": "Fanout Test",
            "version": "1.0.0",
          },
          "operations": {
            "broadcast": {
              "action": "send",
              "channel": {
                "$ref": "#/channels/fanout-exchange",
              },
              "messages": [
                {
                  "$ref": "#/channels/fanout-exchange/messages/broadcastMessage",
                },
              ],
              "summary": "Publish to fanout-exchange",
            },
          },
        }
      `);

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(asyncapiDoc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("DLX, retry, and bridge surfacing", () => {
    it("emits DLX arguments and retry summary on the queue channel", async () => {
      const dlx = defineExchange("orders-dlx", { type: "direct" });
      const exchange = defineExchange("orders");
      const queue = defineQueue("orders-q", {
        deadLetter: { exchange: dlx, routingKey: "orders.dead" },
        retry: { mode: "ttl-backoff", maxRetries: 5, initialDelayMs: 1000 },
      });
      const message = defineMessage(z.object({ id: z.string() }));
      const consumer = defineConsumer(queue, message);
      const dlq = defineQueue("orders-dlq");

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      });

      const doc = await generator.generate(
        defineContract({
          publishers: { sent: definePublisher(exchange, message, { routingKey: "order.created" }) },
          consumers: { processOrder: consumer },
          queues: { dlq },
          bindings: {
            ordersQ: defineQueueBinding(queue, exchange, { routingKey: "order.created" }),
            // `orders-dlx` is direct, so bind the dead-letter routing key
            // verbatim — `#` would be a literal key matching nothing.
            ordersDlq: defineQueueBinding(dlq, dlx, { routingKey: "orders.dead" }),
          },
        }) as unknown as ContractDefinition,
        { info: { title: "DLX Test", version: "1.0.0" } },
      );

      const queueChannel = doc.channels?.["orders-q"] as unknown as Record<string, unknown>;
      const queueBinding = (queueChannel["bindings"] as Record<string, unknown>)["amqp"] as Record<
        string,
        unknown
      >;
      const queueMeta = queueBinding["queue"] as Record<string, unknown>;
      const args = queueMeta["arguments"] as Record<string, unknown>;

      expect(args["x-dead-letter-exchange"]).toBe("orders-dlx");
      expect(args["x-dead-letter-routing-key"]).toBe("orders.dead");
      expect(queueChannel["description"]).toMatch(/Dead-letters to 'orders-dlx'/);
      expect(queueChannel["description"]).toMatch(/Retry: ttl-backoff, max 5 attempts/);
      expect(queueChannel["x-amqp-retry"]).toMatchObject({
        mode: "ttl-backoff",
        maxRetries: 5,
        initialDelayMs: 1000,
      });

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    // The broker is declared with the typed `deadLetter` over a raw
    // `x-dead-letter-exchange` argument (core's setup): the document must
    // describe that queue, not the one the raw argument asked for.
    it("documents the dead-letter exchange the broker is declared with when a raw argument disagrees", async () => {
      const dlx = defineExchange("orders-dlx");
      const queue = defineQueue("orders-q", {
        deadLetter: { exchange: dlx },
        arguments: { "x-dead-letter-exchange": "somewhere-else", "x-max-length": 10 },
      });
      const dlq = defineQueue("orders-dlq");
      const message = defineMessage(z.object({ id: z.string() }));

      const doc = await new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      }).generate(
        defineContract({
          consumers: { processOrder: defineConsumer(queue, message) },
          queues: { dlq },
          bindings: { ordersDlq: defineQueueBinding(dlq, dlx, { routingKey: "#" }) },
        }) as unknown as ContractDefinition,
        { info: { title: "DLX precedence", version: "1.0.0" } },
      );

      const channel = doc.channels?.["orders-q"] as unknown as {
        description: string;
        bindings: { amqp: { queue: { arguments: Record<string, unknown> } } };
      };
      expect(channel.bindings.amqp.queue.arguments).toMatchObject({
        "x-dead-letter-exchange": "orders-dlx",
        "x-max-length": 10,
      });
      expect(channel.description).toMatch(/Dead-letters to 'orders-dlx'/);
    });

    it("represents exchange-to-exchange bindings in source and destination channels", async () => {
      const orders = defineExchange("orders");
      const billing = defineExchange("billing");
      const billingDlx = defineExchange("billing-dlx");
      const billingQueue = defineQueue("billing-orders", {
        deadLetter: { exchange: billingDlx },
      });
      const billingDlq = defineQueue("billing-orders-dlq");
      const message = defineMessage(z.object({ id: z.string() }));

      // Declared by hand to avoid pulling in defineEventConsumer's bridge
      // wiring — we just want a binding of type "exchange" between the two
      // exchanges, plus the queue binding that makes `sent` routable
      // (orders → billing → billing-orders).
      const contract = defineContract({
        publishers: { sent: definePublisher(orders, message, { routingKey: "order.created" }) },
        consumers: {
          process: defineConsumer(billingQueue, message),
        },
        exchanges: { billing },
        queues: { billingDlq },
        bindings: {
          ordersToBilling: defineExchangeBinding(billing, orders, { routingKey: "order.#" }),
          billingOrders: defineQueueBinding(billingQueue, billing, { routingKey: "order.#" }),
          // `billing-dlx` is topic and the queue sets no dead-letter routing
          // key, so `#` catches whatever key the message arrived with.
          billingDlqBinding: defineQueueBinding(billingDlq, billingDlx, { routingKey: "#" }),
        },
      }) as unknown as ContractDefinition;

      const generator = new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      });

      const doc = await generator.generate(contract, {
        info: { title: "Bridge Test", version: "1.0.0" },
      });

      const ordersChannel = doc.channels?.["orders"] as unknown as Record<string, unknown>;
      const billingChannel = doc.channels?.["billing"] as unknown as Record<string, unknown>;

      expect(ordersChannel["description"]).toMatch(/forwards to 'billing'/);
      expect(ordersChannel["x-amqp-exchange-bindings"]).toMatchObject({
        forwardsTo: [{ destination: "billing", routingKey: "order.#" }],
      });

      expect(billingChannel["description"]).toMatch(/receives from 'orders'/);
      expect(billingChannel["x-amqp-exchange-bindings"]).toMatchObject({
        receivesFrom: [{ source: "orders", routingKey: "order.#" }],
      });

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("queue bindings", () => {
    /**
     * Until 3.0 a `ttl-backoff` queue stored its own wait-queue binding inside
     * the contract, so every fixture using retry exercised the queue-binding
     * rendering for free. That infrastructure is now derived at setup time and
     * no longer appears in `contract.bindings`, which left the rendering of a
     * *user-declared* `defineQueueBinding` — a perfectly ordinary contract —
     * with no test at all. This pins both arms: a keyed binding (direct/topic)
     * and a keyless one (fanout).
     */
    it("renders user-declared queue bindings in the channel description", async () => {
      // GIVEN a queue bound to a topic exchange with a routing key, and to a
      // fanout exchange without one.
      const auditQueue = defineQueue("audit-log");
      const ordersExchange = defineExchange("orders", { type: "topic" });
      const broadcastExchange = defineExchange("broadcast", { type: "fanout" });

      const contract = defineContract({
        queues: { auditQueue },
        exchanges: { ordersExchange, broadcastExchange },
        bindings: {
          auditOrders: defineQueueBinding(auditQueue, ordersExchange, {
            routingKey: "order.#",
          }),
          auditBroadcast: defineQueueBinding(auditQueue, broadcastExchange),
        },
      });

      // WHEN
      const generator = new AsyncAPIGenerator({
        schemaConverters: [new ZodToJsonSchemaConverter()],
      });
      const doc = await generator.generate(contract, {
        info: { title: "Audit", version: "1.0.0" },
      });

      // THEN both bindings appear, and only the keyed one names a routing key.
      const channel = doc.channels?.["audit-log"] as unknown as Record<string, unknown>;
      expect(channel["description"]).toContain(
        "bound to exchange 'orders' with routing key 'order.#'",
      );
      expect(channel["description"]).toContain("bound to exchange 'broadcast'");
      expect(channel["description"]).not.toContain(
        "bound to exchange 'broadcast' with routing key",
      );

      const parser = new Parser();
      await expect(parser.parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("strict converter mode", () => {
    it("throws when a payload schema cannot be converted and failOnMissingConverter=true", async () => {
      const exchange = defineExchange("orders");
      const message = defineMessage(v.object({ id: v.string() }));
      const generator = new AsyncAPIGenerator({
        schemaConverters: [],
        failOnMissingConverter: true,
      });

      await expect(
        generator.generate(
          defineContract({
            publishers: {
              sent: definePublisher(exchange, message, {
                routingKey: "x",
                externalConsumers: true,
              }),
            },
          }),
          { info: { title: "Strict", version: "1.0.0" } },
        ),
      ).rejects.toThrow(/No schema converter matched/);
    });
  });

  describe("native Standard JSON Schema", () => {
    const exchange = defineExchange("orders");
    const contractFor = (message: ReturnType<typeof defineMessage>) =>
      defineContract({
        publishers: {
          sent: definePublisher(exchange, message, { routingKey: "x", externalConsumers: true }),
        },
      });
    const payloadOf = (doc: Awaited<ReturnType<AsyncAPIGenerator["generate"]>>) =>
      (doc.components?.messages?.["sentMessage"] as { payload: unknown } | undefined)?.payload;

    it("converts a Zod 4 schema with no converter configured", async () => {
      const generator = new AsyncAPIGenerator();

      const doc = await generator.generate(
        contractFor(defineMessage(z.object({ id: z.string() }))),
        { info: { title: "Native", version: "1.0.0" } },
      );

      // draft-07 output with the `$schema` dialect marker dropped.
      expect(payloadOf(doc)).toEqual({
        type: "object",
        properties: { id: { type: "string" } },
        required: ["id"],
      });
      await expect(new Parser().parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    it("converts an ArkType schema with no converter configured", async () => {
      const generator = new AsyncAPIGenerator();

      const doc = await generator.generate(contractFor(defineMessage(type({ id: "string" }))), {
        info: { title: "Native", version: "1.0.0" },
      });

      expect(payloadOf(doc)).toEqual({
        type: "object",
        properties: { id: { type: "string" } },
        required: ["id"],
      });
    });

    it("prefers the schema's own JSON Schema over a configured converter", async () => {
      const converter = {
        condition: () => true,
        convert: (): [boolean, object] => [true, { description: "from the converter" }],
      };
      const generator = new AsyncAPIGenerator({ schemaConverters: [converter] });

      const doc = await generator.generate(
        contractFor(defineMessage(z.object({ id: z.string() }))),
        { info: { title: "Native", version: "1.0.0" } },
      );

      expect(payloadOf(doc)).toEqual(expect.objectContaining({ type: "object" }));
    });

    it("falls back to the converters when the library cannot produce draft-07", async () => {
      const schema = {
        "~standard": {
          version: 1,
          vendor: "test",
          validate: (value: unknown) => ({ value }),
          jsonSchema: {
            input: () => {
              throw new Error("draft-07 unsupported");
            },
            output: () => ({}),
          },
        },
      } as const;
      const converter = {
        condition: () => true,
        convert: (): [boolean, object] => [true, { description: "from the converter" }],
      };
      const generator = new AsyncAPIGenerator({ schemaConverters: [converter] });

      const doc = await generator.generate(contractFor(defineMessage(schema)), {
        info: { title: "Native", version: "1.0.0" },
      });

      expect(payloadOf(doc)).toEqual({ description: "from the converter" });
    });
  });

  describe("vhost", () => {
    const exchange = defineExchange("orders");
    const queue = defineQueue("audit");
    const contract = defineContract({
      exchanges: { orders: exchange },
      queues: { audit: queue },
      bindings: { audit: defineQueueBinding(queue, exchange, { routingKey: "#" }) },
    });
    const vhostsOf = (doc: Awaited<ReturnType<AsyncAPIGenerator["generate"]>>) => {
      const channels = doc.channels as Record<
        string,
        { bindings: { amqp: { queue?: { vhost: string }; exchange?: { vhost: string } } } }
      >;
      return {
        queue: channels["audit"]?.bindings.amqp.queue?.vhost,
        exchange: channels["orders"]?.bindings.amqp.exchange?.vhost,
      };
    };

    it('defaults to "/"', async () => {
      const doc = await new AsyncAPIGenerator().generate(contract, {
        info: { title: "Vhost", version: "1.0.0" },
      });

      expect(vhostsOf(doc)).toEqual({ queue: "/", exchange: "/" });
    });

    it("writes the configured vhost into every channel binding", async () => {
      const doc = await new AsyncAPIGenerator({ vhost: "orders-prod" }).generate(contract, {
        info: { title: "Vhost", version: "1.0.0" },
      });

      expect(vhostsOf(doc)).toEqual({ queue: "orders-prod", exchange: "orders-prod" });
    });
  });

  /** Every `$ref` in the document, checked against the document itself. */
  function danglingRefs(doc: unknown): string[] {
    const refs: string[] = [];
    const walk = (node: unknown): void => {
      if (typeof node !== "object" || node === null) return;
      for (const [key, value] of Object.entries(node)) {
        if (key === "$ref" && typeof value === "string") refs.push(value);
        else walk(value);
      }
    };
    walk(doc);
    return refs.filter((ref) => {
      let node: unknown = doc;
      for (const segment of ref.slice(2).split("/")) {
        // A JSON Pointer token (RFC 6901): `~1` is `/`, `~0` is `~`.
        const key = segment.replaceAll("~1", "/").replaceAll("~0", "~");
        node = (node as Record<string, unknown> | undefined)?.[key];
      }
      return node === undefined;
    });
  }

  describe("RPCs", () => {
    // The generator used to read `publishers` and `consumers` only: an RPC
    // left a queue channel with no message, no operation, and no schema.
    it("documents an RPC as a receive operation with its reply, response and declared errors", async () => {
      const queue = defineQueue("rpc.get-order", { onPoison: "drop" });
      const contract = defineContract({
        rpcs: {
          getOrder: defineRpc(queue, {
            request: defineMessage(z.object({ orderId: z.string() })),
            response: defineMessage(z.object({ total: z.number() })),
            errors: { NOT_FOUND: { data: z.object({ orderId: z.string() }) } },
          }),
        },
      });

      const doc = await new AsyncAPIGenerator().generate(
        contract as unknown as ContractDefinition,
        { info: { title: "RPC", version: "1.0.0" } },
      );

      expect(doc.operations?.["getOrder"]).toEqual({
        action: "receive",
        channel: { $ref: "#/channels/rpc.get-order" },
        messages: [{ $ref: "#/channels/rpc.get-order/messages/getOrderRequest" }],
        summary: "RPC on rpc.get-order",
        bindings: { amqp: { bindingVersion: "0.3.0" } },
        reply: {
          address: { location: "$message.header#/replyTo" },
          channel: { $ref: "#/channels/getOrder.reply" },
          messages: [
            { $ref: "#/channels/getOrder.reply/messages/getOrderResponse" },
            { $ref: "#/channels/getOrder.reply/messages/getOrderError.NOT_FOUND" },
          ],
        },
      });
      const channels = doc.channels as unknown as Record<
        string,
        { address: string | null; messages: Record<string, Record<string, unknown>> }
      >;
      expect(channels["rpc.get-order"]?.messages["getOrderRequest"]?.["payload"]).toMatchObject({
        properties: { orderId: { type: "string" } },
      });
      expect(channels["getOrder.reply"]?.address).toBeNull();
      expect(channels["getOrder.reply"]?.messages["getOrderResponse"]?.["payload"]).toMatchObject({
        properties: { total: { type: "number" } },
      });
      expect(channels["getOrder.reply"]?.messages["getOrderError.NOT_FOUND"]).toMatchObject({
        // Core's constant, not a literal: the generator repeats the value.
        headers: { properties: { [RPC_ERROR_CODE_HEADER]: { const: "NOT_FOUND" } } },
        payload: {
          properties: {
            message: { type: "string" },
            data: { properties: { orderId: { type: "string" } } },
          },
        },
      });
      expect(Object.keys(doc.components?.messages ?? {})).toEqual([
        "getOrderRequest",
        "getOrderResponse",
        "getOrderError.NOT_FOUND",
      ]);
      expect(danglingRefs(doc)).toEqual([]);
      // A reply must match exactly one message: only an error carries the code.
      expect(channels["getOrder.reply"]?.messages["getOrderResponse"]?.["headers"]).toEqual({
        type: "object",
        not: { required: [RPC_ERROR_CODE_HEADER] },
      });
      await expect(new Parser().parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    // RabbitMQ and the contract take any name; a `$ref` is a JSON Pointer, where
    // `/` separates tokens, and AsyncAPI restricts the keys under `components`.
    it("escapes names a reference or a component key cannot hold", async () => {
      const contract = defineContract({
        rpcs: {
          "get order": defineRpc(defineQueue("rpc/orders~v1", { onPoison: "drop" }), {
            request: defineMessage(z.object({ id: z.string() })),
            response: defineMessage(z.object({ id: z.string() })),
          }),
        },
      });

      const doc = await new AsyncAPIGenerator().generate(
        contract as unknown as ContractDefinition,
        { info: { title: "RPC", version: "1.0.0" } },
      );

      expect(doc.operations?.["get order"]).toMatchObject({
        channel: { $ref: "#/channels/rpc~1orders~0v1" },
        messages: [{ $ref: "#/channels/rpc~1orders~0v1/messages/get_orderRequest" }],
      });
      expect(Object.keys(doc.components?.messages ?? {})).toEqual([
        "get_orderRequest",
        "get_orderResponse",
      ]);
      expect(danglingRefs(doc)).toEqual([]);
      await expect(new Parser().parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });

    // Message names are derived (`<operation>Response`, `<operation>Error.<code>`)
    // and share one map: two that come out equal must not overwrite each other.
    it("keeps every reply message when derived names collide", async () => {
      const data = z.object({});
      // Both of the first two are written `NOT_FOUND` in a message name.
      const errors = { "NOT FOUND": { data }, "NOT/FOUND": { data }, NOT_FOUNDResponse: { data } };
      const rpc = (queueName: string, withErrors: boolean) =>
        defineRpc(defineQueue(queueName, { onPoison: "drop" }), {
          request: defineMessage(z.object({ id: z.string() })),
          response: defineMessage(z.object({ id: z.string() })),
          ...(withErrors && { errors }),
        });
      const contract = defineContract({
        rpcs: { lookup: rpc("rpc.lookup", true), "lookupError.NOT_FOUND": rpc("rpc.other", false) },
      });

      const doc = await new AsyncAPIGenerator().generate(
        contract as unknown as ContractDefinition,
        { info: { title: "RPC", version: "1.0.0" } },
      );

      const replies = Object.keys(
        (doc.channels as Record<string, { messages?: object }>)["lookup.reply"]?.messages ?? {},
      );
      expect(replies).toHaveLength(4);
      // 2 requests, 2 responses, 3 errors — none lost in the shared map.
      expect(Object.keys(doc.components?.messages ?? {})).toHaveLength(7);
      expect(danglingRefs(doc)).toEqual([]);
      await expect(new Parser().parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });

  describe("names shared across namespaces", () => {
    // RabbitMQ keeps queues and exchanges apart, and a contract its publishers
    // and consumers; an AsyncAPI document has one map of channels and one of
    // operations. The second of two same-named entries used to overwrite the
    // first, leaving `$ref`s that pointed at nothing.
    it("keeps both a queue and an exchange called the same, and a publisher and a consumer", async () => {
      const exchange = defineExchange("orders");
      const queue = defineQueue("orders", { onPoison: "drop" });
      const message = defineMessage(z.object({ id: z.string() }));
      const contract = defineContract({
        publishers: {
          orderCreated: definePublisher(exchange, message, { routingKey: "order.created" }),
        },
        consumers: { orderCreated: defineConsumer(queue, message) },
        bindings: {
          orders: defineQueueBinding(queue, exchange, { routingKey: "order.created" }),
        },
      });

      const doc = await new AsyncAPIGenerator().generate(
        contract as unknown as ContractDefinition,
        { info: { title: "Shared names", version: "1.0.0" } },
      );

      const channels = doc.channels as unknown as Record<
        string,
        { bindings: { amqp: { is: string } } }
      >;
      expect(
        Object.fromEntries(Object.entries(channels).map(([key, c]) => [key, c.bindings.amqp.is])),
      ).toEqual({ orders: "queue", "orders.exchange": "routingKey" });
      expect(
        Object.fromEntries(
          Object.entries(doc.operations ?? {}).map(([key, operation]) => [
            key,
            (operation as { action: string }).action,
          ]),
        ),
      ).toEqual({ orderCreated: "send", "orderCreated.consume": "receive" });
      expect(Object.keys(doc.components?.messages ?? {}).toSorted()).toEqual([
        "orderCreated.consumeMessage",
        "orderCreatedMessage",
      ]);
      expect(danglingRefs(doc)).toEqual([]);
      await expect(new Parser().parse(JSON.stringify(doc))).resolves.toEqual(
        expect.objectContaining({ diagnostics: [] }),
      );
    });
  });
});
