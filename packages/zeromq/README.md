# @qified/zeromq

ZeroMQ message and task provider for [Qified](https://github.com/jaredwray/qified).

This package implements a message provider and a task provider backed by ZeroMQ. The message provider uses pub/sub sockets for publish/subscribe operations, and the task provider uses a Router/Dealer pair for reliable task queue processing with retries, timeouts, and dead-letter queues.

> **No external broker required.** Both providers bind to a local URI (default `tcp://localhost:5555` for messages, `tcp://localhost:5559` for tasks). ZeroMQ's `tcp` transport supports intra-process loopback, so the publisher's own messages are delivered to the subscriber it just connected. This works for local development and testing; for multi-process or multi-host deployments, point both sides at the same URI.

> **Task provider is single-process only.** `ZmqTaskProvider` keeps task state, retry counts, deadlines, and the dead-letter queue in process-local memory. Pending tasks, retry attempts, and dead-letter entries do **not** survive a process restart, and they are not visible to other processes or hosts. The message provider (`ZmqMessageProvider`) is pub/sub only and is safe to use across processes — but the task provider must run in the same Node process that both `enqueue`s and `dequeue`s the queue. For shared, durable task queues across processes or hosts, use a broker-backed provider such as `@qified/rabbitmq`, `@qified/redis`, `@qified/valkey`, or `@qified/nats`.

## Table of Contents

- [Installation](#installation)
- [Usage with Qified](#usage-with-qified)
  - [Message Provider](#message-provider)
  - [Task Provider](#task-provider)
- [API](#api)
  - [ZmqMessageProviderOptions](#zmqmessageprovideroptions)
  - [defaultZmqUri](#defaultzmquri)
  - [ZmqMessageProvider](#zmqmessageprovider)
    - [constructor](#constructor)
    - [publish](#publish)
    - [subscribe](#subscribe)
    - [unsubscribe](#unsubscribe)
    - [disconnect](#disconnect)
  - [createQified](#createqified)
  - [ZmqTaskProviderOptions](#zmqtaskprovideroptions)
  - [ZmqTaskProvider](#zmqtaskprovider)
    - [constructor](#constructor-1)
    - [enqueue](#enqueue)
    - [dequeue](#dequeue)
    - [unsubscribe](#unsubscribe-1)
    - [disconnect](#disconnect-1)
    - [getDeadLetterTasks](#getdeadlettertasks)
- [Contributing](#contributing)
- [License](#license)

## Installation

```bash
pnpm add @qified/zeromq
```

## Usage with Qified

### Message Provider

```ts
import { createQified } from "@qified/zeromq";
import type { Message } from "qified";

const qified = createQified({ uri: "tcp://localhost:5555" });

await qified.subscribe("example-topic", {
        async handler(message: Message) {
                console.log(message);
        },
});

await qified.publish("example-topic", { id: "1", data: "Hello from ZeroMQ!" });

await qified.disconnect();
```

### Task Provider

```ts
import { ZmqTaskProvider } from "@qified/zeromq";

const taskProvider = new ZmqTaskProvider({ uri: "tcp://localhost:5559" });

// Enqueue a task
await taskProvider.enqueue("my-queue", {
        data: { action: "send-email", to: "user@example.com" },
});

// Dequeue and process tasks
await taskProvider.dequeue("my-queue", {
        id: "email-handler",
        handler: async (task, ctx) => {
                console.log("Processing task:", task.data);

                // Access attempt metadata
                console.log(`Attempt ${ctx.metadata.attempt} of ${ctx.metadata.maxRetries}`);

                // Extend the deadline if needed
                await ctx.extend(10_000);

                // Acknowledge the task on success
                await ctx.ack();
        },
});

// Get dead-letter tasks for inspection
const deadLetters = taskProvider.getDeadLetterTasks("my-queue");

// Clean up
await taskProvider.disconnect();
```

## API

### ZmqMessageProviderOptions

Configuration options for the ZeroMQ message provider.

- `uri?`: ZeroMQ connection URI. Defaults to [`defaultZmqUri`](#defaultzmquri).
- `id?`: Unique identifier for this provider instance. Defaults to `"@qified/zeromq"`.

### defaultZmqUri

Default ZeroMQ connection string (`"tcp://localhost:5555"`).

### ZmqMessageProvider

Implements the `MessageProvider` interface using ZeroMQ pub/sub sockets.

#### constructor(options?: ZmqMessageProviderOptions)

Creates a new provider.

Options:

- `uri`: ZeroMQ connection URI (defaults to `"tcp://localhost:5555"`).
- `id`: Unique identifier for this provider instance (defaults to `"@qified/zeromq"`).

#### publish(topic: string, message: Message)

Publishes a message to a topic.

#### subscribe(topic: string, handler: TopicHandler)

Subscribes a handler to a topic.

#### unsubscribe(topic: string, id?: string)

Unsubscribes a handler by id or all handlers for a topic.

#### disconnect()

Cancels all subscriptions and closes the underlying ZeroMQ Publisher/Subscriber. `close()` is synchronous in zeromq v6 (`Socket.close()` returns `this`); the returned `Promise<void>` resolves immediately after both socket closes return.

### createQified(options?: ZmqMessageProviderOptions)

Convenience factory that returns a `Qified` instance configured with `ZmqMessageProvider`.

### ZmqTaskProviderOptions

Configuration options for the ZeroMQ task provider. Extends `TaskProviderOptions`.

- `uri?`: ZeroMQ connection URI. Defaults to `"tcp://localhost:5559"`.
- `id?`: Unique identifier for this provider instance. Defaults to `"@qified/zeromq-task"`.
- `timeout?`: Default timeout in milliseconds for task processing. Defaults to `30000`.
- `retries?`: Default maximum retry attempts before a task is moved to the dead-letter queue. Defaults to `3`.
- `linger?`: `ZMQ_LINGER` value in milliseconds passed to the Router/Dealer sockets. Useful in tests with rapid re-bind (set to `0` to release the port immediately).
- `deadLetterQueue?`: Name of the dead-letter queue. Failed tasks are routed here after max retries.

### ZmqTaskProvider

Implements the `TaskProvider` interface using a ZeroMQ Router/Dealer pair for reliable task processing. Features include:

- Automatic retries with configurable max attempts
- Task timeouts with automatic rejection on expiry
- Dead-letter queue for failed tasks
- `waitForConnect()` readiness gate that resolves on the dealer's first `connect`, `connect:delay`, `handshake`, or `accept` event (with a 2-second fallback timeout); under `inproc://` the gate resolves immediately because no handshake events fire on the synchronous in-process transport

#### constructor(options?: ZmqTaskProviderOptions)

Creates a new task provider instance.

#### enqueue(queue: string, taskData: EnqueueTask)

Enqueues a task to the specified queue. Returns a `Promise<string>` with the generated task ID (`task-<uuid>`).

Task data options:

- `data`: The task payload (any serializable value).
- `headers?`: Per-task headers (forwarded to the dead-letter queue on failure).
- `timeout?`: Per-task timeout override in milliseconds.
- `maxRetries?`: Per-task max retry override.

#### dequeue(queue: string, handler: TaskHandler)

Registers a handler to process tasks from the specified queue. The handler receives a `Task` and a `TaskContext`. Multiple handlers may register on the same queue; each task is delivered to one handler per attempt.

`TaskContext` methods:

- `ack()`: Acknowledge the task (removes it from the queue).
- `reject(requeue?: boolean)`: Reject the task. If `requeue` is `true` (default), re-enqueues for retry. After max retries, moves to the dead-letter queue (when configured).
- `extend(ms: number)`: Extend the processing deadline by the given milliseconds.
- `metadata`: Object with `{ attempt, maxRetries }` for the current task.

#### unsubscribe(queue: string, id?: string)

Removes a handler by id, or all handlers for the queue if no id is provided. Note: this mutates the local handler map only; the underlying Dealer is closed when the queue has no remaining handlers.

#### disconnect()

Closes the Router, all Dealers, and clears pending tasks and handlers. Safe to call multiple times.

#### getDeadLetterTasks(queue: string)

Returns the tasks currently in the dead-letter queue that originated from the given queue. Each entry is decorated with an `x-qified-source-queue` header.

## Contributing

Contributions are welcome! Please read the [CONTRIBUTING.md](../../CONTRIBUTING.md) and [CODE_OF_CONDUCT.md](../../CODE_OF_CONDUCT.md) for details on our process.

## License

MIT © Jared Wray. See [LICENSE](../../LICENSE) for details.