import type {
  BindingDefinition,
  ContractDefinition,
  ExchangeBindingDefinition,
  ExchangeDefinition,
  MessageDefinition,
  QueueBindingDefinition,
  QueueDefinition,
  RpcErrorDefinition,
} from "@amqp-contract/contract";
import { extractConsumer } from "@amqp-contract/contract/internal";
import {
  type AsyncAPIObject,
  type ChannelObject,
  type ChannelsObject,
  type MessageObject,
  type MessagesObject,
  type OperationsObject,
} from "@asyncapi/parser/esm/spec-types/v3.js";
import type { StandardJSONSchemaV1, StandardSchemaV1 } from "@standard-schema/spec";

/**
 * The header a worker's RPC error reply carries its code in. Core owns it
 * (`RPC_ERROR_CODE_HEADER`); this package depends on the contract only, so the
 * value is repeated here and the RPC test in `index.spec.ts` keeps the two
 * equal.
 */
const RPC_ERROR_CODE_HEADER = "x-amqp-contract-error-code";

/** A JSON Schema document (or boolean schema), as produced by a schema converter. */
type JSONSchema = object | boolean;

/**
 * Converts a Standard Schema to JSON Schema for libraries that do not expose
 * `~standard.jsonSchema` themselves (e.g. Valibot).
 *
 * Structurally the oRPC `ConditionalSchemaConverter`, so the `@orpc/zod`,
 * `@orpc/valibot` and `@orpc/arktype` converters plug in directly — without
 * this package depending on `@orpc/openapi`.
 */
export type SchemaConverter = {
  /** Whether this converter handles `schema`. */
  condition(
    schema: StandardSchemaV1 | undefined,
    options: { strategy: "input" },
  ): boolean | Promise<boolean>;
  /** Convert `schema`; the second tuple element is the JSON Schema. */
  convert(
    schema: StandardSchemaV1 | undefined,
    options: { strategy: "input" },
  ):
    | [required: boolean, jsonSchema: JSONSchema]
    | Promise<[required: boolean, jsonSchema: JSONSchema]>;
};

/**
 * Options for configuring the AsyncAPI generator.
 *
 * @example
 * ```typescript
 * import { AsyncAPIGenerator } from '@amqp-contract/asyncapi';
 * import { experimental_ValibotToJsonSchemaConverter } from '@orpc/valibot';
 *
 * // Zod 4 and ArkType schemas convert natively; Valibot needs a converter.
 * const generator = new AsyncAPIGenerator({
 *   schemaConverters: [new experimental_ValibotToJsonSchemaConverter()]
 * });
 * ```
 */
export type AsyncAPIGeneratorOptions = {
  /**
   * Schema converters for schemas that do not convert themselves.
   *
   * A schema implementing Standard JSON Schema (`~standard.jsonSchema`, e.g.
   * Zod 4 and ArkType) is converted natively and needs none. The converters
   * are the fallback for the rest (e.g. Valibot via `@orpc/valibot`), tried in
   * order until one's `condition` matches.
   */
  schemaConverters?: SchemaConverter[];
  /**
   * The RabbitMQ virtual host written into every channel's AMQP binding
   * (`bindings.amqp.queue.vhost` / `bindings.amqp.exchange.vhost`).
   *
   * @default "/"
   */
  vhost?: string;
  /**
   * Optional logger for warnings during generation (e.g. unmatched schema
   * converters). Structurally compatible with `@amqp-contract/core`'s
   * `Logger` — pass the same instance you hand to the client/worker.
   */
  logger?: { warn: (message: string) => void };
  /**
   * If true (the default), the generator throws when a payload schema cannot
   * be converted by any of the configured `schemaConverters` — a spec that
   * silently degrades schemas to `{ type: "object" }` placeholders lies to
   * every consumer of the document (docs, codegen, tooling).
   *
   * Set to `false` to fall back to the generic placeholder with a warning
   * instead.
   */
  failOnMissingConverter?: boolean;
};

/**
 * Options for generating an AsyncAPI document.
 * These correspond to the top-level AsyncAPI document fields.
 */
export type AsyncAPIGeneratorGenerateOptions = Pick<AsyncAPIObject, "info"> &
  Partial<Pick<AsyncAPIObject, "id" | "servers">>;

/**
 * Generator for creating AsyncAPI 3.1 documentation from AMQP contracts.
 *
 * This class converts contract definitions into AsyncAPI 3.1 specification documents,
 * which can be used for API documentation, code generation, and tooling integration.
 *
 * @example
 * ```typescript
 * import { AsyncAPIGenerator } from '@amqp-contract/asyncapi';
 * import { defineExchange, defineMessage, defineContract, definePublisher } from '@amqp-contract/contract';
 * import { z } from 'zod';
 *
 * const ordersExchange = defineExchange('orders');
 * const orderMessage = defineMessage(z.object({
 *   orderId: z.string(),
 *   amount: z.number()
 * }));
 *
 * const contract = defineContract({
 *   publishers: {
 *     orderCreated: definePublisher(ordersExchange, orderMessage, {
 *       routingKey: 'order.created'
 *     })
 *   }
 * });
 *
 * // Zod 4 converts itself (Standard JSON Schema): no schemaConverters needed.
 * const generator = new AsyncAPIGenerator();
 *
 * const asyncapi = await generator.generate(contract, {
 *   id: 'urn:com:example:order-service',
 *   info: {
 *     title: 'Order Service API',
 *     version: '1.0.0',
 *     description: 'Async API for order processing'
 *   },
 *   servers: {
 *     production: {
 *       host: 'rabbitmq.example.com',
 *       protocol: 'amqp',
 *       protocolVersion: '0.9.1'
 *     }
 *   }
 * });
 * ```
 */
export class AsyncAPIGenerator {
  private readonly converters: SchemaConverter[];
  private readonly logger?: { warn: (message: string) => void } | undefined;
  private readonly failOnMissingConverter: boolean;
  private readonly vhost: string;

  /**
   * Create a new AsyncAPI generator instance.
   *
   * @param options - Configuration options including schema converters
   */
  constructor(options: AsyncAPIGeneratorOptions = {}) {
    this.converters = options.schemaConverters ?? [];
    this.logger = options.logger;
    this.failOnMissingConverter = options.failOnMissingConverter ?? true;
    this.vhost = options.vhost ?? "/";
  }

  /**
   * Generate an AsyncAPI 3.1 document from a contract definition.
   *
   * Converts AMQP exchanges, queues, publishers, and consumers into
   * AsyncAPI channels, operations, and messages with proper JSON Schema
   * validation definitions.
   *
   * @param contract - The AMQP contract definition to convert
   * @param options - AsyncAPI document metadata (id, info, servers)
   * @returns Promise resolving to a complete AsyncAPI 3.1 document
   *
   * @example
   * ```typescript
   * const asyncapi = await generator.generate(contract, {
   *   id: 'urn:com:example:api',
   *   info: {
   *     title: 'My API',
   *     version: '1.0.0'
   *   },
   *   servers: {
   *     dev: {
   *       host: 'localhost:5672',
   *       protocol: 'amqp'
   *     }
   *   }
   * });
   * ```
   */
  async generate(
    contract: ContractDefinition,
    options: AsyncAPIGeneratorGenerateOptions,
  ): Promise<AsyncAPIObject> {
    const convertedChannels: ChannelsObject = {};
    const convertedOperations: OperationsObject = {};
    const convertedMessages: MessagesObject = {};

    // An AsyncAPI document has one map of channels and one of operations,
    // while RabbitMQ keeps queues and exchanges — and a contract its
    // publishers, consumers and RPCs — in separate namespaces. The first to
    // claim a name keeps it; a later one gets a suffix, so nothing is
    // overwritten and every `$ref` resolves.
    const claimIn =
      (taken: Set<string>) =>
      (name: string, suffix: string): string => {
        let key = name;
        while (taken.has(key)) key = `${key}.${suffix}`;
        taken.add(key);
        return key;
      };
    const claimChannel = claimIn(new Set());
    const claimOperation = claimIn(new Set());
    const keysOf = (
      entries: Record<string, unknown> | undefined,
      claim: (name: string, suffix: string) => string,
      suffix: string,
    ): Map<string, string> =>
      new Map(Object.keys(entries ?? {}).map((name) => [name, claim(name, suffix)]));
    const queueChannels = keysOf(contract.queues, claimChannel, "queue");
    const exchangeChannels = keysOf(contract.exchanges, claimChannel, "exchange");
    const publisherOperations = keysOf(contract.publishers, claimOperation, "publish");
    const consumerOperations = keysOf(contract.consumers, claimOperation, "consume");
    const rpcOperations = keysOf(contract.rpcs, claimOperation, "rpc");
    // Message names are derived from operation keys and share one map
    // (`components.messages`), so they are claimed too.
    // AsyncAPI restricts the keys under `components` to these characters.
    const claimRawMessage = claimIn(new Set());
    const claimMessage = (name: string, suffix: string): string =>
      claimRawMessage(name.replace(/[^\w.-]/g, "_"), suffix);
    // A `$ref` is a JSON Pointer (RFC 6901): `/` separates its tokens, so a
    // queue named `rpc/orders` has to be written `rpc~1orders`.
    const ref = (...tokens: Array<string | undefined>): string =>
      `#/${tokens.map((token) => String(token).replaceAll("~", "~0").replaceAll("/", "~1")).join("/")}`;
    const messagesOf = (operations: Map<string, string>, suffix: string): Map<string, string> =>
      new Map(
        [...operations].map(([name, key]) => [name, claimMessage(`${key}${suffix}`, "message")]),
      );
    const publisherMessages = messagesOf(publisherOperations, "Message");
    const consumerMessages = messagesOf(consumerOperations, "Message");
    const rpcRequests = messagesOf(rpcOperations, "Request");
    const channelOfQueue = (queue: QueueDefinition): string => {
      const name = this.getQueueName(queue, contract);
      return queueChannels.get(name) ?? name;
    };
    const channelOfExchange = (exchange: ExchangeDefinition): string => {
      const name = this.getExchangeName(exchange, contract);
      return exchangeChannels.get(name) ?? name;
    };

    // What each channel carries: a queue its consumers' messages and its RPCs'
    // requests, an exchange its publishers' messages.
    const messagesByChannel = new Map<string, Array<[string, MessageDefinition]>>();
    const carry = (channel: string, messageName: string, message: MessageDefinition): void => {
      messagesByChannel.set(channel, [
        ...(messagesByChannel.get(channel) ?? []),
        [messageName, message],
      ]);
    };
    for (const [name, publisher] of Object.entries(contract.publishers ?? {})) {
      carry(
        channelOfExchange(publisher.exchange),
        publisherMessages.get(name) ?? name,
        publisher.message,
      );
    }
    for (const [name, consumerEntry] of Object.entries(contract.consumers ?? {})) {
      const consumer = extractConsumer(consumerEntry);
      carry(channelOfQueue(consumer.queue), consumerMessages.get(name) ?? name, consumer.message);
    }
    for (const [name, rpc] of Object.entries(contract.rpcs ?? {})) {
      carry(channelOfQueue(rpc.queue), rpcRequests.get(name) ?? name, rpc.request);
    }
    const addChannel = async (key: string, channel: ChannelObject): Promise<void> => {
      const channelMessages: MessagesObject = {};
      for (const [messageName, message] of messagesByChannel.get(key) ?? []) {
        // Convert once and share: the channel entry and the components entry
        // are the same document.
        const converted = await this.convertMessage(message);
        channelMessages[messageName] = converted;
        convertedMessages[messageName] = converted;
      }
      if (Object.keys(channelMessages).length > 0) {
        channel.messages = channelMessages;
      }
      convertedChannels[key] = channel;
    };

    for (const [queueName, queue] of Object.entries(contract.queues ?? {})) {
      await addChannel(
        queueChannels.get(queueName) ?? queueName,
        this.queueToChannel(queue, this.getQueueBindings(queue, contract)),
      );
    }
    for (const [exchangeName, exchange] of Object.entries(contract.exchanges ?? {})) {
      await addChannel(
        exchangeChannels.get(exchangeName) ?? exchangeName,
        this.exchangeToChannel(exchange, contract),
      );
    }

    // Generate publish operations from publishers
    for (const [publisherName, publisher] of Object.entries(contract.publishers ?? {})) {
      const operation = publisherOperations.get(publisherName) ?? publisherName;
      const channel = channelOfExchange(publisher.exchange);
      convertedOperations[operation] = {
        action: "send",
        channel: { $ref: ref("channels", channel) },
        messages: [
          { $ref: ref("channels", channel, "messages", publisherMessages.get(publisherName)) },
        ],
        summary: `Publish to ${publisher.exchange.name}`,
        ...(publisher.routingKey && {
          description: `Routing key: ${publisher.routingKey}`,
          bindings: {
            amqp: {
              cc: [publisher.routingKey],
              deliveryMode: 2, // Persistent by default
              bindingVersion: "0.3.0",
            } as Record<string, unknown>,
          },
        }),
      };
    }

    // Generate receive operations from consumers
    for (const [consumerName, consumerEntry] of Object.entries(contract.consumers ?? {})) {
      const { queue } = extractConsumer(consumerEntry);
      const operation = consumerOperations.get(consumerName) ?? consumerName;
      const channel = channelOfQueue(queue);
      convertedOperations[operation] = {
        action: "receive",
        channel: { $ref: ref("channels", channel) },
        messages: [
          { $ref: ref("channels", channel, "messages", consumerMessages.get(consumerName)) },
        ],
        summary: `Consume from ${queue.name}`,
        bindings: {
          amqp: {
            bindingVersion: "0.3.0",
          } as Record<string, unknown>,
        },
      };
    }

    // An RPC is a receive operation with a reply. The reply has no address of
    // its own: the worker publishes it to the request's `replyTo` (RabbitMQ
    // direct reply-to), so the reply channel is address-less and the operation
    // says where the address comes from.
    for (const [rpcName, rpc] of Object.entries(contract.rpcs ?? {})) {
      const operation = rpcOperations.get(rpcName) ?? rpcName;
      const channel = channelOfQueue(rpc.queue);
      const replyChannel = claimChannel(`${operation}.reply`, "channel");
      const response = await this.convertMessage(rpc.response);
      const replyMessages: MessagesObject = {
        // A reply is an error exactly when it carries the code header. Said on
        // the response too: a reply must match one message only, and an error
        // body also fits a loose response schema.
        [claimMessage(`${operation}Response`, "message")]: {
          ...response,
          headers: {
            type: "object",
            ...(response.headers as Record<string, unknown> | undefined),
            not: { required: [RPC_ERROR_CODE_HEADER] },
          },
        } as MessageObject,
      };
      for (const [code, definition] of Object.entries(rpc.errors ?? {})) {
        replyMessages[claimMessage(`${operation}Error.${code}`, "error")] =
          await this.convertRpcError(code, definition);
      }
      Object.assign(convertedMessages, replyMessages);
      convertedChannels[replyChannel] = {
        address: null,
        description: `Replies to ${rpcName}: published to the request's replyTo address (RabbitMQ direct reply-to) and matched to it by correlationId.`,
        messages: replyMessages,
      };
      convertedOperations[operation] = {
        action: "receive",
        channel: { $ref: ref("channels", channel) },
        messages: [{ $ref: ref("channels", channel, "messages", rpcRequests.get(rpcName)) }],
        summary: `RPC on ${rpc.queue.name}`,
        bindings: {
          amqp: {
            bindingVersion: "0.3.0",
          } as Record<string, unknown>,
        },
        reply: {
          address: { location: "$message.header#/replyTo" },
          channel: { $ref: ref("channels", replyChannel) },
          messages: Object.keys(replyMessages).map((name) => ({
            $ref: ref("channels", replyChannel, "messages", name),
          })),
        },
      };
    }

    return {
      ...options,
      asyncapi: "3.1.0",
      channels: convertedChannels,
      operations: convertedOperations,
      components: {
        messages: convertedMessages,
      },
    };
  }

  /**
   * The reply a worker publishes for a declared RPC error: the code in the
   * `x-amqp-contract-error-code` header, `{ message, data }` as the body.
   */
  private async convertRpcError(
    code: string,
    definition: RpcErrorDefinition,
  ): Promise<MessageObject> {
    const data = definition.data ? await this.convertSchema(definition.data) : undefined;
    return {
      contentType: "application/json",
      headers: {
        type: "object",
        properties: { [RPC_ERROR_CODE_HEADER]: { type: "string", const: code } },
        required: [RPC_ERROR_CODE_HEADER],
      },
      payload: {
        type: "object",
        properties: { message: { type: "string" }, ...(data && { data }) },
        required: ["message"],
      },
      ...(definition.message && { summary: definition.message }),
    } as MessageObject;
  }

  /**
   * Convert a message definition to AsyncAPI MessageObject
   */
  private async convertMessage(message: MessageDefinition): Promise<MessageObject> {
    const payload = message.payload;

    // Convert payload schema
    const payloadJsonSchema = await this.convertSchema(payload);

    // Build result with required properties
    const result: Record<string, unknown> = {
      payload: payloadJsonSchema,
      contentType: "application/json",
    };

    // Add optional properties only if they exist
    if (message.headers) {
      const headersJsonSchema = await this.convertSchema(message.headers);
      if (headersJsonSchema) {
        result["headers"] = headersJsonSchema;
      }
    }

    if (message.summary) {
      result["summary"] = message.summary;
    }

    if (message.description) {
      result["description"] = message.description;
    }

    return result as MessageObject;
  }

  /**
   * Convert a queue definition to AsyncAPI ChannelObject.
   *
   * The AMQP binding spec doesn't have first-class fields for dead-lettering
   * or retry policy, so we surface them in two places:
   *
   * 1. The `arguments` map carries the canonical RabbitMQ keys
   *    (`x-dead-letter-exchange`, `x-dead-letter-routing-key`) — these are
   *    what a consumer of the spec would actually use to recreate the queue.
   * 2. The channel description summarises DLX + retry policy in human-readable
   *    form so the topology is visible without reading the binding details.
   */
  private queueToChannel(
    queue: QueueDefinition,
    bindings: QueueBindingDefinition[] = [],
  ): ChannelObject {
    // Merge user-provided arguments with derived RabbitMQ args. The typed
    // `deadLetter` wins on collision, exactly as in core's `setupAmqpTopology`
    // — the document must describe the queue the broker is declared with.
    // The DLX description below is built from the merged result so the
    // human-readable summary cannot drift from the structured `arguments`.
    const derivedArgs: Record<string, unknown> = {};
    if (queue.deadLetter?.exchange) {
      derivedArgs["x-dead-letter-exchange"] = queue.deadLetter.exchange.name;
      if (queue.deadLetter.routingKey) {
        derivedArgs["x-dead-letter-routing-key"] = queue.deadLetter.routingKey;
      }
    }
    const mergedArgs = { ...queue.arguments, ...derivedArgs };

    let description = `AMQP Queue: ${queue.name}`;
    if (bindings.length > 0) {
      const bindingDescriptions = bindings
        .map((binding) => {
          const exchangeName = binding.exchange.name;
          const routingKey = "routingKey" in binding ? binding.routingKey : undefined;
          return routingKey
            ? `bound to exchange '${exchangeName}' with routing key '${routingKey}'`
            : `bound to exchange '${exchangeName}'`;
        })
        .join(", ");
      description += ` (${bindingDescriptions})`;
    }

    const effectiveDlx = mergedArgs["x-dead-letter-exchange"];
    if (typeof effectiveDlx === "string" && effectiveDlx.length > 0) {
      description += `. Dead-letters to '${effectiveDlx}'`;
      const effectiveDlxRoutingKey = mergedArgs["x-dead-letter-routing-key"];
      if (typeof effectiveDlxRoutingKey === "string" && effectiveDlxRoutingKey.length > 0) {
        description += ` (routing key '${effectiveDlxRoutingKey}')`;
      }
      description += ".";
    }

    if (queue.retry && queue.retry.mode !== "none") {
      const retry = queue.retry;
      if (retry.mode === "immediate-requeue") {
        description += ` Retry: immediate-requeue, max ${retry.maxRetries} attempts.`;
      } else if (retry.mode === "ttl-backoff") {
        const initial = retry.initialDelayMs;
        description += ` Retry: ttl-backoff, max ${retry.maxRetries} attempts`;
        if (initial !== undefined) {
          description += `, initial delay ${initial}ms`;
        }
        description += ".";
      }
    }

    const result: Record<string, unknown> = {
      address: queue.name,
      title: queue.name,
      description,
      bindings: {
        amqp: {
          is: "queue",
          queue: {
            name: queue.name,
            type: queue.type,
            durable: queue.durable,
            ...(queue.exclusive !== undefined && { exclusive: queue.exclusive }),
            ...(queue.autoDelete !== undefined && { autoDelete: queue.autoDelete }),
            ...(queue.maxPriority !== undefined && { maxPriority: queue.maxPriority }),
            ...(Object.keys(mergedArgs).length > 0 ? { arguments: mergedArgs } : {}),
            vhost: this.vhost,
          },
          bindingVersion: "0.3.0",
        },
      },
    };

    if (queue.retry && queue.retry.mode !== "none") {
      // Spec extension: retry policy is non-standard but useful for tooling
      // that wants to inspect it programmatically. Prefixing with `x-` keeps
      // the spec valid for strict parsers.
      (result as Record<string, unknown>)["x-amqp-retry"] = {
        mode: queue.retry.mode,
        ...("maxRetries" in queue.retry && queue.retry.maxRetries !== undefined
          ? { maxRetries: queue.retry.maxRetries }
          : {}),
        ...(queue.retry.mode === "ttl-backoff"
          ? {
              ...(queue.retry.initialDelayMs !== undefined
                ? { initialDelayMs: queue.retry.initialDelayMs }
                : {}),
              ...(queue.retry.maxDelayMs !== undefined
                ? { maxDelayMs: queue.retry.maxDelayMs }
                : {}),
              ...(queue.retry.backoffMultiplier !== undefined
                ? { backoffMultiplier: queue.retry.backoffMultiplier }
                : {}),
              ...(queue.retry.jitter !== undefined ? { jitter: queue.retry.jitter } : {}),
            }
          : {}),
      };
    }

    return result as ChannelObject;
  }

  /**
   * Convert an exchange definition to AsyncAPI ChannelObject.
   *
   * Exchange-to-exchange bindings — used for bridge exchanges, fanout
   * fan-in/out, and other cross-domain routing — are surfaced both as a
   * line in the description and via the non-standard `x-amqp-exchange-bindings`
   * extension so tooling can recreate the topology.
   */
  private exchangeToChannel(
    exchange: ExchangeDefinition,
    contract: ContractDefinition,
  ): ChannelObject {
    const exchangeBindings = this.exchangeBindings(contract);
    const sourceBindings = exchangeBindings.filter((b) => b.source.name === exchange.name);
    const destinationBindings = exchangeBindings.filter(
      (b) => b.destination.name === exchange.name,
    );

    let description = `AMQP Exchange: ${exchange.name} (${exchange.type})`;
    if (sourceBindings.length > 0) {
      const summaries = sourceBindings
        .map((binding) => {
          const target = binding.destination.name;
          const routingKey = "routingKey" in binding ? binding.routingKey : undefined;
          return routingKey
            ? `forwards to '${target}' (routing key '${routingKey}')`
            : `forwards to '${target}'`;
        })
        .join(", ");
      description += `. ${summaries}.`;
    }
    if (destinationBindings.length > 0) {
      const summaries = destinationBindings
        .map((binding) => {
          const source = binding.source.name;
          const routingKey = "routingKey" in binding ? binding.routingKey : undefined;
          return routingKey
            ? `receives from '${source}' (routing key '${routingKey}')`
            : `receives from '${source}'`;
        })
        .join(", ");
      description += ` ${summaries}.`;
    }

    const result: Record<string, unknown> = {
      address: exchange.name,
      title: exchange.name,
      description,
      bindings: {
        amqp: {
          is: "routingKey",
          exchange: {
            name: exchange.name,
            type: exchange.type,
            durable: exchange.durable,
            ...(exchange.autoDelete !== undefined && { autoDelete: exchange.autoDelete }),
            ...(exchange.internal !== undefined && { internal: exchange.internal }),
            ...(exchange.arguments !== undefined && { arguments: exchange.arguments }),
            vhost: this.vhost,
          },
          bindingVersion: "0.3.0",
        },
      },
    };

    if (sourceBindings.length > 0 || destinationBindings.length > 0) {
      const e2eBindings: Record<string, unknown> = {};
      if (sourceBindings.length > 0) {
        e2eBindings["forwardsTo"] = sourceBindings.map((b) => ({
          destination: b.destination.name,
          ...("routingKey" in b && b.routingKey !== undefined ? { routingKey: b.routingKey } : {}),
          ...(b.arguments !== undefined ? { arguments: b.arguments } : {}),
        }));
      }
      if (destinationBindings.length > 0) {
        e2eBindings["receivesFrom"] = destinationBindings.map((b) => ({
          source: b.source.name,
          ...("routingKey" in b && b.routingKey !== undefined ? { routingKey: b.routingKey } : {}),
          ...(b.arguments !== undefined ? { arguments: b.arguments } : {}),
        }));
      }
      (result as Record<string, unknown>)["x-amqp-exchange-bindings"] = e2eBindings;
    }

    return result as ChannelObject;
  }

  private exchangeBindings(contract: ContractDefinition): ExchangeBindingDefinition[] {
    return (Object.values(contract.bindings ?? {}) as BindingDefinition[]).filter(
      (binding): binding is ExchangeBindingDefinition => binding.type === "exchange",
    );
  }

  /**
   * Get the name/key of an exchange from the contract
   */
  private getExchangeName(exchange: ExchangeDefinition, contract: ContractDefinition): string {
    if (contract.exchanges) {
      for (const [name, ex] of Object.entries(contract.exchanges)) {
        if (ex === exchange || ex.name === exchange.name) {
          return name;
        }
      }
    }
    return exchange.name;
  }

  /**
   * Get the name/key of a queue from the contract
   */
  private getQueueName(queue: QueueDefinition, contract: ContractDefinition): string {
    if (contract.queues) {
      for (const [name, qEntry] of Object.entries(contract.queues)) {
        const q = qEntry;
        if (q === queue || q.name === queue.name) {
          return name;
        }
      }
    }
    return queue.name;
  }

  /**
   * Get all bindings for a queue from the contract
   */
  private getQueueBindings(
    queue: QueueDefinition,
    contract: ContractDefinition,
  ): QueueBindingDefinition[] {
    return Object.values(contract.bindings ?? {}).filter(
      (binding): binding is QueueBindingDefinition =>
        binding.type === "queue" && binding.queue.name === queue.name,
    );
  }

  /**
   * Convert a Standard Schema to JSON Schema: natively through Standard JSON
   * Schema when the schema implements it, else through the configured
   * converters.
   *
   * Always the input shape: an AsyncAPI message payload documents what goes
   * on the wire, which is the schema's input.
   */
  private async convertSchema(schema: StandardSchemaV1): Promise<JSONSchema> {
    const native = nativeJsonSchema(schema);
    if (native !== undefined) {
      return native;
    }

    const strategy = "input" as const;
    // Try each converter until one matches
    for (const converter of this.converters) {
      const matches = await converter.condition(schema, { strategy });
      if (matches) {
        const [_required, jsonSchema] = await converter.convert(schema, { strategy });
        return jsonSchema;
      }
    }

    const message =
      `No schema converter matched for schema, and it does not implement Standard JSON ` +
      `Schema (\`~standard.jsonSchema\`). Configure schemaConverters (e.g. ` +
      `experimental_ValibotToJsonSchemaConverter from @orpc/valibot) to generate accurate schemas.`;

    if (this.failOnMissingConverter) {
      // oxlint-disable-next-line unthrown/no-throw -- deliberate fail-fast the caller opted into via failOnMissingConverter
      throw new Error(`AsyncAPIGenerator: ${message}`);
    }

    // No converter matched — the output will contain a generic { type: "object" } placeholder.
    this.logger?.warn(
      `${message} The generated spec will use a generic { type: "object" } placeholder.`,
    );
    return { type: "object" };
  }
}

/**
 * The schema's own JSON Schema, when it implements Standard JSON Schema
 * (`~standard.jsonSchema`, Standard Schema v1.1 — Zod 4, ArkType).
 *
 * Targets draft-07: AsyncAPI 3's default schema format is a superset of JSON
 * Schema draft-07. The `$schema` dialect marker is dropped — inside an AsyncAPI
 * document the message's schema format governs, not a per-payload dialect.
 * A library that cannot produce draft-07 throws by contract; that is treated
 * as "not native" so the configured converters still get their turn.
 */
function nativeJsonSchema(schema: StandardSchemaV1): Record<string, unknown> | undefined {
  const standard: Partial<StandardJSONSchemaV1.Props> = schema["~standard"];
  const converter = standard.jsonSchema;
  if (typeof converter?.input !== "function") {
    return undefined;
  }
  try {
    const { $schema: _dialect, ...jsonSchema } = converter.input({ target: "draft-07" });
    return jsonSchema;
  } catch {
    return undefined;
  }
}
