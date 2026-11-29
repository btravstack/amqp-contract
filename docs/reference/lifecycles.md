---
title: Lifecycles - amqp-contract
description: Every state a client, a worker, an RPC call and a delivery can be in, what moves it to the next one, and what each call answers in each state.
---

# Lifecycles

Four things in amqp-contract have a life: a client, a worker, an RPC call, and a delivery. Each is one state at a time, and each state is one named value in the source — the diagrams below are those types, not a summary of them.

## Client

`TypedAmqpClient.create()` starts in `connecting` and answers once the state has left it.

```mermaid
stateDiagram-v2
  [*] --> connecting: create()
  connecting --> ready: channel connected
  ready --> channel_lost: broker closed the channel, connection still up
  channel_lost --> ready: the client reconnected the connection
  channel_lost --> channel_lost: the new channel was closed before it connected
  channel_lost --> closed: close()
  connecting --> setup_failed: broker refused the topology
  ready --> closed: close()
  setup_failed --> closed: create() closes it
  connecting --> closed: connectTimeoutMs elapsed, create() closes it
  closed --> [*]
```

| State          | How you get there                                                            | `publish()` / `call()`                                                           | `isConnected()`      |
| -------------- | ---------------------------------------------------------------------------- | -------------------------------------------------------------------------------- | -------------------- |
| `connecting`   | `create()` is pending                                                        | you have no instance yet                                                         | —                    |
| `setup-failed` | `create()` answers `Defect(TechnicalError)`, after closing it                | you have no instance                                                             | —                    |
| `ready`        | `create()` answered `Ok(client)`                                             | sent; buffered up to `publishTimeoutMs` while the connection is down             | the connection's own |
| `channel-lost` | the broker closed the channel and the connection stayed up                   | buffered up to `publishTimeoutMs`, then `Err(PublishError)`; nothing is consumed | `false`              |
| `closed`       | `close()`, or a `create()` that failed (`Err(ConnectionError)` on a timeout) | `Err(PublishError)`, reason `"channel-closed"`, at once                          | `false`              |

The broker closes a channel for a protocol error (a `406`, a publish to a missing exchange) or a handler that outlives `consumer_timeout`. Usually the connection goes down with it and is re-established, channel included — the client stays `ready` throughout. `channel-lost` is the other case: something listens for the channel's `error` event (a `channelOptions.setup` that logs it, say), so the connection survives with no channel on it, and amqp-connection-manager opens a channel only when the connection (re)connects. The client logs it at `error` and reconnects the connection itself — after 1 second, doubling up to 30 while new channels keep being closed. Every channel on that connection reconnects with it.

`ready` covers an outage: amqp-connection-manager reconnects on its own, `isConnected()` reports `false` meanwhile, and the client stays `ready`. `closed` is terminal — a closed client is never reopened, and a second `close()` returns the first one's result. Create a new client instead.

A failed `create()` never hands you an instance: it closes what it built first, so there is no pooled connection to release.

## RPC call

One `client.call()` is one entry, keyed by its `correlationId`, from the moment the call starts until it settles.

```mermaid
stateDiagram-v2
  [*] --> awaiting_reply: call()
  awaiting_reply --> validating_reply: reply arrives
  validating_reply --> [*]: Ok(response) · Err(RpcError) · Err(MessageValidationError)
  awaiting_reply --> [*]: Err(MessageValidationError) — the request failed its schema
  awaiting_reply --> [*]: Err(PublishError) — the broker refused the request, or the publish timed out first
  awaiting_reply --> [*]: Err(RpcTimeoutError) — timeoutMs
  validating_reply --> [*]: Err(RpcTimeoutError) — timeoutMs
  awaiting_reply --> [*]: Err(RpcCancelledError) — close()
  validating_reply --> [*]: Err(RpcCancelledError) — close()
```

The entry exists before the request is validated and published, so a reply that races the publisher confirm still finds it. `timeoutMs` and `close()` reach a call in either state: a request still buffered behind an outage, or a reply whose schema validates slowly, does not extend the budget and does not outlive `close()`. A request still buffered when its call times out is dropped from the buffer, not published when the connection returns. One written to the broker before the deadline carries what was left of the budget as its `expiration`, so it expires when the call does; a reply that arrives after the call ended is counted as late. A call settles once; a second reply for the same `correlationId` is logged as late and counted on `amqp.client.rpc.late_reply`.

See [client-side RPC errors](/reference/error-model#client-side-rpc-errors) for each error.

## Worker

```mermaid
stateDiagram-v2
  [*] --> consuming: create()
  consuming --> closing: close()
  state closing {
    [*] --> cancelling: basic.cancel for every consumer
    cancelling --> draining: every cancel-ok received
    draining --> channel_closed: handlers done, or drainTimeoutMs elapsed
  }
  closing --> [*]
```

`close()` is safe to call twice — from a signal handler and a `finally`, say. Every call waits for the same consumer cancellation, so none of them closes the channel while the broker can still deliver. Each call then drains with its own `drainTimeoutMs`, which is how a later call shortens the wait of an earlier one. See [shut down without dropping messages](/how-to/consume-messages#shut-down-without-dropping-messages).

## Delivery

Every delivery ends in exactly one `Outcome`, and the outcome alone decides how the delivery is settled.

```mermaid
stateDiagram-v2
  [*] --> decoding: delivery
  decoding --> dead_lettered: undecodable, over the size cap, or fails its schema
  decoding --> handling: valid
  handling --> acked: Ok (an RPC's reply, or its declared error, is published first)
  handling --> deciding: RetryableError
  handling --> dead_lettered: NonRetryableError · a throw (Defect)
  deciding --> retried: retry copy published and confirmed
  deciding --> requeued: quorum immediate-requeue · retry copy timed out or lost its channel
  deciding --> dead_lettered: budget spent · retry mode none · RPC request · retry copy nacked
  acked --> [*]: ack
  retried --> [*]: ack
  requeued --> [*]: nack, requeue
  dead_lettered --> [*]: nack, no requeue
```

`dead-lettered` means `nack(requeue: false)`: the queue's dead-letter exchange receives the message, or — on a queue declared `onPoison: "drop"` — the broker discards it. [The retry model](/explanation/the-retry-model) explains why each branch goes where it does.

## Where the states live

| Lifecycle     | Type                            | Source                                                                                                                       |
| ------------- | ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| Client        | `Lifecycle`                     | [`packages/core/src/amqp-client.ts`](https://github.com/btravstack/amqp-contract/blob/main/packages/core/src/amqp-client.ts) |
| RPC call      | `PendingCall["phase"]`          | [`packages/client/src/client.ts`](https://github.com/btravstack/amqp-contract/blob/main/packages/client/src/client.ts)       |
| Worker        | `TypedAmqpWorker`'s `lifecycle` | [`packages/worker/src/worker.ts`](https://github.com/btravstack/amqp-contract/blob/main/packages/worker/src/worker.ts)       |
| Delivery      | `Outcome`                       | [`packages/worker/src/outcome.ts`](https://github.com/btravstack/amqp-contract/blob/main/packages/worker/src/outcome.ts)     |
| Retry routing | `RetryAction`                   | [`packages/worker/src/retry.ts`](https://github.com/btravstack/amqp-contract/blob/main/packages/worker/src/retry.ts)         |

All five are internal: read them to understand the library, do not depend on them.

## Where next

- [Error model](/reference/error-model) — every error named above.
- [Delivery guarantees](/explanation/delivery-guarantees) — what at-least-once leaves you responsible for.
- [Run in production](/how-to/run-in-production) — graceful shutdown and health checks.
