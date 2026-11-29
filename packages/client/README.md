# @amqp-contract/client

**Type-safe AMQP client for publishing messages using amqp-contract with explicit error handling via `Result` types.**

[![CI](https://github.com/btravstack/amqp-contract/actions/workflows/ci.yml/badge.svg)](https://github.com/btravstack/amqp-contract/actions/workflows/ci.yml)
[![npm version](https://img.shields.io/npm/v/@amqp-contract/client.svg?logo=npm)](https://www.npmjs.com/package/@amqp-contract/client)
[![npm downloads](https://img.shields.io/npm/dm/@amqp-contract/client.svg)](https://www.npmjs.com/package/@amqp-contract/client)
[![TypeScript](https://img.shields.io/badge/TypeScript-7.0-blue?logo=typescript)](https://www.typescriptlang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

📖 **[Full documentation →](https://btravstack.github.io/amqp-contract/api/client)**

## Installation

```bash
pnpm add @amqp-contract/client
```

## Usage

```typescript
import { TypedAmqpClient } from "@amqp-contract/client";
import { P } from "unthrown";

import { contract } from "./contract.js";

// Create client from contract (automatically connects and waits for connection)
const client = await TypedAmqpClient.create({
  contract,
  urls: ["amqp://localhost"],
}).getOrThrow();

// Publish message with explicit error handling
const result = await client.publish("orderCreated", {
  orderId: "ORD-123",
  amount: 99.99,
});
result.match({
  ok: () => console.log("Published successfully"),
  errCases: (matcher) =>
    matcher
      .with(P.tag("@amqp-contract/MessageValidationError"), (error) =>
        console.error("Invalid payload, never sent:", error.issues),
      )
      .with(P.tag("@amqp-contract/PublishError"), (error) =>
        // timeout, nacked or channel-closed: the broker did not take it
        console.error("Broker did not take the message:", error.reason),
      ),
  defect: (cause) => {
    // only unclassifiable failures (a TechnicalError cause) arrive here
    throw cause;
  },
});

// Clean up
await client.close().get();
```

## Error Handling

The client uses `Result` types from [unthrown](https://github.com/btravstack/unthrown) for explicit error handling. Runtime errors are part of the type signature:

```typescript
publish(): AsyncResult<void, MessageValidationError | PublishError>
```

**Error Types:**

- `MessageValidationError` - Message fails schema validation (a modeled `Err` in `E`)
- `PublishError` - The broker side of a publish failed (`reason`: `timeout`, `nacked` or `channel-closed`), a modeled `Err` in `E`
- `TechnicalError` - Unclassifiable runtime failures (an unencodable payload, an unknown rejection), surfaced as a **defect** (handled in the `defect` arm of `match`, or via `recoverDefect` / `tapDefect`), never a modeled error

**Programming Errors** (an undeclared publisher or RPC name — reachable from JS callers, a stale name after a contract change, or a cast) are caught by TypeScript at compile time. At runtime they resolve to a **defect** carrying a `TechnicalError` that names the culprit and lists the declared names; nothing in the public API throws.

## API

For complete API documentation, see the [Client API Reference](https://btravstack.github.io/amqp-contract/api/client).

## Documentation

📖 **[Read the full documentation →](https://btravstack.github.io/amqp-contract)**

## License

MIT
